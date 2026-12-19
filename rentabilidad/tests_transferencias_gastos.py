from datetime import date, datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import SimpleTestCase, TestCase

from core.models import Sucursal
from logistica.models import (
    DiscrepanciaLogistica,
    ParadaRuta,
    PuntoLogistico,
    RutaCargaChecklist,
    RutaCargaChecklistLinea,
    RutaEntrega,
)
from maestros.models import Insumo
from pos_bridge.models import PointBranch, PointTransferLine

from .services_transferencias_gastos import (
    CONCEPTO_DOMO, CONCEPTO_EMPAQUE_MATRIZ, _valorar_limpieza, acreditar_limpieza_en_cierre,
    leer_domo_recibido, leer_empaque_matriz_recibido, leer_limpieza_recibida,
)


class LimpiezaRecibidaTests(SimpleTestCase):
    periodo = date(2026, 10, 1)

    def linea(self, pk, destino=17, costo="3.10", recibido="2", insumo=11):
        return SimpleNamespace(
            pk=pk, origin_branch_id=45, erp_destination_branch_id=destino,
            transfer_external_id="1003", detail_external_id=str(pk), insumo_id=insumo,
            received_quantity=Decimal(recibido), sent_quantity=Decimal("3"), unit_cost=Decimal(costo),
        )

    def test_usa_cantidad_recibida_y_destino_en_vez_de_enviada_u_origen(self):
        salida = _valorar_limpieza([self.linea(1), self.linea(2, destino=8)], self.periodo, set(), set())
        self.assertEqual({r["sucursal_id"]: r["monto_mensual"] for r in salida["filas"]},
                         {8: Decimal("6.20"), 17: Decimal("6.20")})
        self.assertEqual(salida["pendientes"], [])
        self.assertEqual(salida["filas"][1]["soporte"], {"lineas_point": [1]})

    def test_no_carga_dos_veces_un_folio_o_un_gasto_ya_reconocido(self):
        lineas = [self.linea(1), self.linea(1), self.linea(2, insumo=4),
                  self.linea(3, costo="0"), self.linea(4, destino=8)]
        salida = _valorar_limpieza(lineas, self.periodo, {4}, {8})
        self.assertEqual(salida["filas"], [])
        incidencias = {i for r in salida["pendientes"] for i in r["soporte"]["incidencias_point"]}
        self.assertEqual(incidencias, {
            (1, "RECEPCION_SIN_VALOR_UNICO"), (2, "POSIBLE_COSTO_YA_RECONOCIDO"),
            (3, "RECEPCION_SIN_VALOR_UNICO"), (4, "POSIBLE_COSTO_YA_RECONOCIDO"),
        })

    def test_reconoce_una_partida_exacta_y_respeta_captura_ambigua(self):
        transferencias = _valorar_limpieza(
            [self.linea(1), self.linea(2, destino=8)], self.periodo, set(), set())
        fila = dict(
            id=16, clave="gastos-venta", area="gastos-venta", concepto="Artículos para aseo y limpieza",
            sucursal_id=17, estado_real="SIN_FUENTE", real_observado=None,
            real_documentado=None, enlaces_reales=[], pendientes_fuentes=0,
        )
        filas = [fila, {**fila, "sucursal_id": 8}, {**fila, "sucursal_id": 8}]
        fondo = dict(reales_pendientes=3, reales_documentados=0, real_documentado=None, real_erp=None)
        acreditar_limpieza_en_cierre(filas, {"gastos-venta": fondo}, transferencias)
        self.assertEqual(fila["real_documentado"], Decimal("6.20"))
        self.assertEqual(fila["evidencia_integral"]["lineas_point"], [1])
        self.assertIsNone(filas[1]["real_documentado"])
        self.assertIsNone(filas[2]["real_documentado"])
        self.assertEqual(fondo["reales_pendientes"], 2)


    def test_acredita_recepciones_validas_con_incidencia_o_sin_partida(self):
        transferencias = _valorar_limpieza(
            [self.linea(1), self.linea(2, recibido="4"), self.linea(3, destino=8)],
            self.periodo, set(), set(),
        )
        fila = dict(
            id=16, clave="gastos-venta", area="gastos-venta", concepto="Artículos para aseo y limpieza",
            sucursal_id=17, estado_real="SIN_FUENTE", real_observado=None, real_documentado=None,
            enlaces_reales=[], pendientes_fuentes=0,
        )
        fondo = dict(reales_pendientes=1, reales_documentados=0, real_documentado=None, real_erp=None)

        resultado = acreditar_limpieza_en_cierre([fila], {"gastos-venta": fondo}, transferencias)

        leyva, plaza = resultado
        self.assertIsNone(leyva["partida_id"])
        self.assertEqual(leyva["monto"], Decimal("6.20"))
        self.assertEqual(leyva["lineas_point"], [3])
        self.assertEqual(plaza["partida_id"], 16)
        self.assertTrue(plaza["incidencia_pendiente"])
        self.assertEqual(plaza["lineas_point"], [1])
        self.assertEqual(fila["evidencia_integral"]["monto"], Decimal("6.20"))
        self.assertIsNone(fila["real_documentado"])
        self.assertEqual(fondo["reales_pendientes"], 1)

    def test_empaque_usa_identidad_verificada_y_evita_costos_repetidos(self):
        modulo = "rentabilidad.services_transferencias_gastos."
        linea = self.linea(3, destino=1, insumo=173)
        with (
            patch(modulo + "_recepciones", return_value=[linea]) as recepciones,
            patch(modulo + "LineaReceta.objects.filter") as recetas,
            patch(modulo + "ConsumoInsumoMensual.objects.filter") as consumos,
            patch(modulo + "GastoOperativoMensual.objects.filter") as gastos,
            patch(modulo + "LineaPresupuestoMensual.objects.filter") as rubros,
        ):
            fuentes = (recetas, consumos, gastos, rubros)
            for fuente in fuentes:
                fuente.return_value.exists.return_value = False
            resultado = leer_empaque_matriz_recibido(self.periodo, {99})
            recepciones.assert_called_once_with(
                self.periodo, {99}, insumo_id=173, insumo__codigo_point="8058",
                insumo__tipo_item="EMPAQUE", erp_destination_branch__codigo="MATRIZ",
            )
            fila, = resultado["filas"]
            self.assertEqual((fila["concepto"], fila["monto_mensual"], fila["soporte"]),
                             (CONCEPTO_EMPAQUE_MATRIZ, Decimal("6.20"), {"lineas_point": [3]}))
            for fuente in fuentes:
                with self.subTest(fuente=fuente):
                    fuente.return_value.exists.return_value = True
                    bloqueo = leer_empaque_matriz_recibido(self.periodo, {99})
                    self.assertFalse(bloqueo["filas"])
                    self.assertEqual(bloqueo["pendientes"][0]["soporte"],
                                     {"incidencias_point": [(3, "POSIBLE_COSTO_YA_RECONOCIDO")]})
                    fuente.return_value.exists.return_value = False

    def test_empaque_queda_acotado_a_los_meses_revisados(self):
        self.assertEqual(leer_empaque_matriz_recibido(date(2026, 9, 1), set()),
                         {"filas": [], "pendientes": []})


    def test_domo_solo_imputa_el_movimiento_point_y_coteja_ambas_claves_de_catalogo(self):
        modulo = "rentabilidad.services_transferencias_gastos."
        linea = self.linea(3, destino=1, insumo=426)
        with (
            patch(modulo + "_recepciones", return_value=[linea]) as recepciones,
            patch(modulo + "LineaReceta.objects.filter") as recetas,
            patch(modulo + "ConsumoInsumoMensual.objects.filter") as consumos,
            patch(modulo + "GastoOperativoMensual.objects.filter") as gastos,
            patch(modulo + "LineaPresupuestoMensual.objects.filter") as rubros,
        ):
            recetas.return_value.exists.return_value = False
            consumos.return_value.exclude.return_value.exists.return_value = False
            gastos.return_value.exists.return_value = False
            rubros.return_value.exists.return_value = False
            filas = leer_domo_recibido(self.periodo, {99})["filas"]
            recepciones.assert_called_once_with(
                self.periodo, {99}, insumo_id=426, insumo__codigo_point="M2416", insumo__tipo_item="EMPAQUE",
            )
            recetas.assert_called_once_with(cantidad__gt=0, insumo_id__in={192, 426})
            consumos.return_value.exclude.assert_called_once_with(alerta="SIN_DATOS")
            self.assertEqual([(f["concepto"], f["monto_mensual"]) for f in filas],
                             [(CONCEPTO_DOMO, Decimal("6.20"))])

            consumos.return_value.exclude.return_value.exists.return_value = True
            lectura = leer_domo_recibido(self.periodo, {99})
            self.assertEqual(lectura["filas"], [])
            self.assertEqual(lectura["pendientes"][0]["soporte"]["incidencias_point"],
                             [(3, "POSIBLE_COSTO_YA_RECONOCIDO")])


class LimpiezaRecepcionConciliadaTests(TestCase):
    periodo = date(2026, 10, 1)

    @classmethod
    def setUpTestData(cls):
        origen = Sucursal.objects.create(codigo="ALM-F40019", nombre="Almacén")
        cls.destino = Sucursal.objects.create(codigo="NIO-F40019", nombre="Plaza Nío")
        actor = get_user_model().objects.create_user(username="valida-40019")
        branch_origen = PointBranch.objects.create(external_id="ORIGEN-40019", name="Almacén", erp_branch=origen)
        branch_destino = PointBranch.objects.create(external_id="DESTINO-40019", name="Plaza Nío", erp_branch=cls.destino)
        cls.insumo = Insumo.objects.create(nombre="Jabón para loza", categoria="LIMPIEZA")
        fecha = datetime(2026, 10, 13, 2, tzinfo=timezone.utc)
        cls.point = PointTransferLine.objects.create(
            origin_branch=branch_origen, destination_branch=branch_destino, erp_origin_branch=origen,
            erp_destination_branch=cls.destino, insumo=cls.insumo, transfer_external_id="40019",
            detail_external_id="554514", source_hash="40019-554514", registered_at=fecha,
            sent_at=fecha, received_at=fecha, item_name=cls.insumo.nombre, unit="GLI",
            unit_cost=Decimal("127.110001"), sent_quantity=Decimal("1"), received_quantity=Decimal("2"),
            is_insumo=True, is_received=True, is_finalized=True,
        )
        ruta = RutaEntrega.objects.create(
            pk=225, folio="RUTA-40019", nombre="Ruta Plaza Nío", fecha_ruta=fecha.date(),
            estatus=RutaEntrega.ESTATUS_COMPLETADA,
        )
        punto = PuntoLogistico.objects.create(
            sucursal=cls.destino, nombre=cls.destino.nombre, tipo=PuntoLogistico.TIPO_SUCURSAL,
            latitud=Decimal("25.570000"), longitud=Decimal("-108.470000"),
        )
        parada = ParadaRuta.objects.create(pk=1057, ruta=ruta, punto=punto)
        checklist = RutaCargaChecklist.objects.create(pk=222, ruta=ruta)
        cls.carga = RutaCargaChecklistLinea.objects.create(
            pk=39996, checklist=checklist, parada=parada, point_transfer_line=cls.point,
            transfer_external_id=cls.point.transfer_external_id, detail_external_id=cls.point.detail_external_id,
            source_hash=cls.point.source_hash, item_name=cls.point.item_name, unit=cls.point.unit,
            erp_origin_branch=origen, erp_destination_branch=cls.destino,
            cantidad_enviada_esperada=Decimal("1"), cantidad_cargada=Decimal("1"),
            estatus=RutaCargaChecklistLinea.ESTATUS_CARGADA, validado_por=actor, validado_en=fecha,
        )

    def test_reconoce_127_11_con_carga_validada_sin_modificar_point(self):
        salida = leer_limpieza_recibida(self.periodo, [])

        self.assertEqual(salida["pendientes"], [])
        fila, = salida["filas"]
        self.assertEqual(fila["sucursal_id"], self.destino.pk)
        self.assertEqual(fila["monto_mensual"], Decimal("127.11"))
        prueba, = fila["soporte"]["cargas_conciliadas"]
        self.assertEqual(prueba["linea_checklist_id"], self.carga.pk)
        self.assertEqual(Decimal(prueba["cantidad_valorada"]), Decimal("1"))
        self.assertEqual(Decimal(prueba["cantidad_recibida_point"]), Decimal("2"))
        self.point.refresh_from_db()
        self.assertEqual(self.point.received_quantity, Decimal("2"))

    def test_sin_validacion_individual_mantiene_incidencia(self):
        for cambio in ({"validado_por": None}, {"client_event_id": "manual-carga-225-39996"}):
            with self.subTest(cambio=cambio):
                RutaCargaChecklistLinea.objects.filter(pk=self.carga.pk).update(
                    **({"validado_por": self.carga.validado_por, "client_event_id": ""} | cambio),
                )
                self._assert_incidencia()

    def test_discrepancia_logistica_impide_valorar_despacho(self):
        DiscrepanciaLogistica.objects.create(
            ruta=self.carga.checklist.ruta, parada=self.carga.parada, linea_carga=self.carga,
            origen=DiscrepanciaLogistica.ORIGEN_RECEPCION, cantidad_enviada=Decimal("1"),
            cantidad_cargada=Decimal("1"), cantidad_recibida=Decimal("2"),
            motivo="diferencia", creado_por=self.carga.validado_por,
        )
        self._assert_incidencia()

    def _assert_incidencia(self):
        salida = leer_limpieza_recibida(self.periodo, [])
        self.assertEqual(salida["filas"], [])
        pendiente, = salida["pendientes"]
        self.assertEqual(pendiente["soporte"]["incidencias_point"], [(self.point.pk, "RECEPCION_SIN_VALOR_UNICO")])
