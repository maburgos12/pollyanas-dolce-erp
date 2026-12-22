"""Lectura económica de gastos: pruebas contra PostgreSQL, sin mocks de fuentes."""
from datetime import date
from decimal import Decimal
import hashlib
import importlib.util
from io import BytesIO
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase
from django.db import connection
from django.test.utils import CaptureQueriesContext
from django.utils import timezone
from core.models import AuditLog, Sucursal
from .models import (AreaPresupuesto, CategoriaGasto, CentroCosto, GastoOperativoMensual,
                     GastoRecurrente, GastoRecurrenteVersion, LineaPresupuestoMensual,
                     ObligacionGasto, PagoObligacionGasto, ReglaFuenteRubro, RubroPresupuesto)


class ContratoLectorGastosTests(SimpleTestCase):
    def test_existe_lector_mensual_independiente_de_la_consolidacion(self):
        self.assertIsNotNone(importlib.util.find_spec("reportes.services_rentabilidad_gastos"))

    def test_importe_mensual_reserva_centavo_para_ultimo_mes(self):
        from . import services_rentabilidad_gastos as servicio
        self.assertTrue(callable(getattr(servicio, "_importe_mensual", None)))
        self.assertEqual(servicio._importe_mensual(Decimal("100.01"), date(2026, 1, 1), date(2026, 2, 1), date(2026, 1, 1)), Decimal("50.00"))
        self.assertEqual(servicio._importe_mensual(Decimal("100.01"), date(2026, 1, 1), date(2026, 2, 1), date(2026, 2, 1)), Decimal("50.01"))


class LectorGastosMensualesTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.mes = date(2026, 1, 1)
        cls.sucursal = Sucursal.objects.create(codigo="LECTOR", nombre="Sucursal lector")
        cls.area = AreaPresupuesto.objects.create(codigo="gastos-venta", nombre="Venta lector")
        cls.produccion = AreaPresupuesto.objects.create(codigo="produccion", nombre="Producción lector")
        cls.categoria = CategoriaGasto.objects.create(codigo="RENTA", nombre="Renta", capa_objetivo="SUCURSAL")
        cls.centro = CentroCosto.objects.create(codigo="LECTOR", nombre="Sucursal", tipo="SUCURSAL_VENTA", sucursal=cls.sucursal)
        cls.compartido = CentroCosto.objects.create(codigo="LECTOR-COM", nombre="Compartido", tipo="COMPARTIDO")
        cls.rubro = RubroPresupuesto.objects.create(area=cls.area, concepto="Arrendamiento local", tipo="EGRESO", sucursal=cls.sucursal)

    def leer(self, mes=None, **opciones):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        return leer_gastos_mensuales(mes or self.mes, **opciones)

    def gasto(self, **extra):
        datos = dict(periodo=self.mes, centro_costo=self.centro, categoria_gasto=self.categoria,
                     monto=Decimal("13242.00"), archivo_soporte="recibos/renta.pdf")
        datos.update(extra)
        return GastoOperativoMensual.objects.create(**datos)

    def regla(self, **extra):
        datos = dict(rubro=self.rubro, tipo_fuente="GASTO_OPERATIVO", categoria_gasto=self.categoria,
                     filtros={"desde": "2026-01"})
        datos.update(extra)
        return ReglaFuenteRubro.objects.create(**datos)

    def obligacion(self, gasto=None, **extra):
        datos = dict(origen="VARIABLE", area=self.area, rubro=self.rubro, centro_costo=self.centro,
                     categoria_gasto=self.categoria, concepto="Renta", periodo=self.mes,
                     fecha_gasto=self.mes, fecha_vencimiento=date(2026, 3, 1),
                     monto_reconocido=Decimal("13242.00"), gasto_operativo=gasto,
                     archivo_soporte="recibos/renta.pdf")
        datos.update(extra)
        return ObligacionGasto.objects.create(**datos)

    def test_real_directo_no_reaplica_porcentaje(self):
        gasto = self.gasto()
        self.regla(modo_asignacion="DISTRIBUCION", filtros={"desde": "2026-01", "porcentaje": 20})
        resultado = self.leer()
        self.assertEqual(len(resultado["filas"]), 1)
        fila = resultado["filas"][0]
        self.assertEqual(fila["registro_id"], gasto.pk)
        self.assertEqual(fila["monto_mensual"], Decimal("13242.00"))
        self.assertEqual(fila["familia"], "renta")

    def test_empaque_point_capturado_acredita_solo_el_recibo_integro(self):
        self._verificar_empaque_point_capturado(date(2026, 10, 1))

    def test_empaque_point_noviembre_reutiliza_la_validacion_del_recibo(self):
        self._verificar_empaque_point_capturado(date(2026, 11, 1))

    def test_empaque_point_agosto_valida_recibo_en_lector_historico(self):
        self._verificar_empaque_point_capturado(date(2026, 8, 1), usar_reparto_consolidado=True)

    def _verificar_empaque_point_capturado(self, periodo, **opciones):
        categoria = CategoriaGasto.objects.create(
            codigo="EMPAQUE", nombre="Empaques", capa_objetivo="FABRICACION", bucket="EMPAQUE_PROD",
        )
        rubro = RubroPresupuesto.objects.create(
            area=self.area, concepto="Etiquetas, bolsas, cajas y empaques",
            tipo="EGRESO", sucursal=self.sucursal,
        )
        regla = self.regla(rubro=rubro, categoria_gasto=categoria)
        contenido = b'{"detalles":[{"pk":100}]}'
        huella = hashlib.sha256(contenido).hexdigest()
        gasto = self.gasto(
            periodo=periodo, categoria_gasto=categoria, monto=Decimal("25.00"),
            external_key=f"POINT-EMPAQUE-{periodo:%Y-%m}-SUC-{self.sucursal.pk}",
            archivo_soporte=f"reportes/soportes/{periodo:%Y-%m}/point-empaque-{huella[:22]}.json",
        )
        bitacora = AuditLog.objects.create(
            action="CREATE", model="reportes.GastoOperativoMensual", object_id=str(gasto.pk),
            payload={"tipo": "TRANSFERENCIA_POINT_EMPAQUE_CONFIRMADA", "point": [100],
                     "periodo": periodo.isoformat(), "importe": "25.00", "sha256": huella,
                     "recibo": gasto.archivo_soporte,
                     "regla": regla.pk, "rubro": rubro.pk},
        )
        with (
            patch("reportes.services_rentabilidad_gastos.default_storage.open", side_effect=lambda *a: BytesIO(contenido)),
            patch("reportes.services_rentabilidad_gastos._archivo_disponible", return_value=True),
        ):
            filas = self.leer(periodo, **opciones)["filas"]
        self.assertEqual([(f["monto_mensual"], f["estado"], f["soporte"]["lineas_point_empaque"])
                          for f in filas], [(Decimal("25.00"), "COMPLETO", [100])])
        regla.delete()
        bitacora.payload.update(regla=None, rubro=None, destino_directo=self.sucursal.pk)
        bitacora.save(update_fields=["payload"])
        with (
            patch("reportes.services_rentabilidad_gastos.default_storage.open", return_value=BytesIO(contenido)),
            patch("reportes.services_rentabilidad_gastos._archivo_disponible", return_value=True),
        ):
            fila, = self.leer(periodo, **opciones)["filas"]
        self.assertEqual((fila["monto_mensual"], fila["estado"], fila["sucursal_id"]),
                         (Decimal("25.00"), "COMPLETO", self.sucursal.pk))
        with patch("reportes.services_rentabilidad_gastos.default_storage.open", return_value=BytesIO(b"alterado")):
            self.assertFalse(self.leer(periodo, **opciones)["filas"])
        if periodo.month == 11:
            gasto.archivo_soporte = gasto.archivo_soporte.replace("2026-11", "2026-10")
            gasto.save(update_fields=["archivo_soporte"])
            with patch("reportes.services_rentabilidad_gastos.default_storage.open", return_value=BytesIO(contenido)):
                self.assertFalse(self.leer(periodo, **opciones)["filas"])

    def test_recibo_compartido_20_80_conserva_centavos_y_area(self):
        self.gasto(centro_costo=self.compartido, monto=Decimal("66210.12"))
        rubro_prod = RubroPresupuesto.objects.create(area=self.produccion, concepto="Renta complejo", tipo="EGRESO")
        self.regla(centro_costo=self.compartido, modo_asignacion="DISTRIBUCION", filtros={"desde": "2026-01", "porcentaje": 20})
        self.regla(rubro=rubro_prod, centro_costo=self.compartido, modo_asignacion="DISTRIBUCION", filtros={"desde": "2026-01", "porcentaje": 80})
        filas = self.leer()["filas"]
        self.assertEqual(sorted(f["monto_mensual"] for f in filas), [Decimal("13242.02"), Decimal("52968.10")])
        self.assertIsNone(next(f for f in filas if f["area"] == "produccion")["sucursal_id"])

    def test_cobertura_bimestral_devenga_con_residuo_no_fecha_pago(self):
        self.regla()
        self.gasto(periodo=date(2026, 3, 1), monto=Decimal("100.01"),
                   cobertura_mes_inicio=self.mes, cobertura_mes_fin=date(2026, 2, 1))
        self.assertEqual(self.leer()["filas"][0]["monto_mensual"], Decimal("50.00"))
        self.assertEqual(self.leer(date(2026, 2, 1))["filas"][0]["monto_mensual"], Decimal("50.01"))
        self.assertEqual(self.leer(date(2026, 3, 1))["filas"], [])

    def test_sin_cobertura_preserva_mes_capturado(self):
        self.regla()
        self.gasto(periodo=date(2026, 3, 1))
        self.assertFalse(self.leer()["filas"])
        self.assertEqual(self.leer(date(2026, 3, 1))["filas"][0]["monto_mensual"], Decimal("13242.00"))

    def test_obligacion_y_gasto_vinculado_son_una_fuente(self):
        self.regla(tipo_fuente="OBLIGACION_GASTO", categoria_gasto=None)
        gasto = self.gasto()
        obligacion = self.obligacion(gasto)
        filas = self.leer()["filas"]
        self.assertEqual(len(filas), 1)
        self.assertEqual(filas[0]["monto_original"], obligacion.monto_reconocido)
        self.assertIn(str(obligacion.pk), str(filas[0]["soporte"]))

    def test_cancelada_excluye_tambien_gasto_vinculado(self):
        self.regla()
        self.obligacion(self.gasto(), estado="CANCELADO")
        self.assertEqual(self.leer()["filas"], [])

    def test_estimada_presupuesto_y_nomina_no_suman(self):
        self.regla()
        self.gasto(es_estimado=True)
        self.gasto(tipo_dato="PRESUPUESTO")
        categoria = CategoriaGasto.objects.create(codigo="NOMINA_SUC", nombre="Nómina", capa_objetivo="SUCURSAL")
        self.gasto(categoria_gasto=categoria, fuente="IMPORTADA")
        self.assertEqual(self.leer()["filas"], [])

    def test_control_no_se_suma_y_espejo_automatico_no_duplica(self):
        self.regla()
        self.regla(modo_asignacion="CONTROL")
        self.gasto()
        LineaPresupuestoMensual.objects.create(rubro=self.rubro, periodo=self.mes, monto_real=Decimal("13242.00"), fuente_real="AUTO:GASTO_OPERATIVO")
        self.assertEqual(len(self.leer()["filas"]), 1)

    def test_categoria_desconocida_no_se_convierte_en_otros(self):
        categoria = CategoriaGasto.objects.create(codigo="DESCONOCIDO", nombre="Desconocido", capa_objetivo="SUCURSAL")
        gasto = self.gasto(categoria_gasto=categoria)
        resultado = self.leer()
        self.assertFalse(resultado["filas"])
        self.assertEqual(resultado["pendientes"][0]["registro_id"], gasto.pk)

    def test_gasto_sin_regla_queda_pendiente(self):
        gasto = self.gasto(centro_costo=self.compartido)
        resultado = self.leer()
        self.assertFalse(resultado["filas"])
        self.assertEqual(resultado["pendientes"][0]["registro_id"], gasto.pk)

    def test_reparto_sin_historia_no_retroaplica(self):
        self.regla(centro_costo=self.compartido, modo_asignacion="DISTRIBUCION", filtros={"porcentaje": 20})
        self.gasto(centro_costo=self.compartido)
        resultado = self.leer()
        self.assertFalse(resultado["filas"])
        self.assertTrue(any("hist" in f["detalle"].lower() for f in resultado["pendientes"]))

    def test_regla_faltante_genera_pendiente_aunque_no_haya_recibo(self):
        regla = self.regla()
        resultado = self.leer()
        self.assertFalse(resultado["filas"])
        self.assertTrue(any(f["regla_id"] == regla.pk and f["monto_mensual"] is None for f in resultado["pendientes"]))

    def test_manual_inequivoco_solo_original(self):
        self.rubro.metadata = {"familia": "renta"}
        self.rubro.save(update_fields=["metadata"])
        for version, monto in [("ORIGINAL", "111.00"), ("REVISADO", "222.00")]:
            LineaPresupuestoMensual.objects.create(rubro=self.rubro, periodo=self.mes, version=version, monto_real=Decimal(monto), fuente_real="MANUAL:responsable")
        self.assertEqual([f["monto_mensual"] for f in self.leer()["filas"]], [Decimal("111.00")])

    def test_manual_posible_espejo_queda_pendiente(self):
        self.regla()
        self.gasto()
        self.rubro.metadata = {"familia": "renta"}
        self.rubro.save(update_fields=["metadata"])
        LineaPresupuestoMensual.objects.create(rubro=self.rubro, periodo=self.mes, monto_real=Decimal("13242.00"), fuente_real="MANUAL:responsable")
        resultado = self.leer()
        self.assertEqual(len(resultado["filas"]), 1)
        manual, = [f for f in resultado["pendientes"] if f["origen"] == "LINEA_PRESUPUESTO"]
        self.assertEqual(manual["motivo_revision"], "MISMO_RUBRO")

    def test_coincidencia_por_familia_queda_para_confirmar_el_origen(self):
        self.regla()
        self.gasto()
        otro = RubroPresupuesto.objects.create(
            area=self.area, sucursal=self.rubro.sucursal, concepto="Renta equipo",
            tipo="EGRESO", metadata={"familia": "renta"},
        )
        LineaPresupuestoMensual.objects.create(
            rubro=otro, periodo=self.mes, monto_real=Decimal("111.00"), fuente_real="MANUAL:responsable",
        )

        resultado = self.leer()

        self.assertEqual(len(resultado["filas"]), 1)
        manual, = [f for f in resultado["pendientes"] if f["origen"] == "LINEA_PRESUPUESTO"]
        self.assertEqual(manual["motivo_revision"], "MISMA_FAMILIA")
        self.assertEqual(manual["monto_original"], Decimal("111.00"))

    def test_cero_manual_con_motivo_no_duplica_el_gasto_nativo(self):
        self.regla()
        self.gasto()
        for rubro in (self.rubro, RubroPresupuesto.objects.create(
            area=self.area, sucursal=self.rubro.sucursal, concepto="Renta equipo",
            tipo="EGRESO", metadata={"familia": "renta"},
        )):
            LineaPresupuestoMensual.objects.create(
                rubro=rubro, periodo=self.mes, monto_real=Decimal("0.00"), fuente_real="MANUAL:responsable",
                metadata={"capturas": [{"usuario": "responsable", "monto": "0.00", "motivo": "Sin cargo adicional"}]},
            )
        resultado = self.leer()
        self.assertEqual(len(resultado["filas"]), 1)
        self.assertFalse([f for f in resultado["pendientes"] if f["origen"] == "LINEA_PRESUPUESTO"])

    def test_bimestral_conocido_sin_cobertura_queda_pendiente(self):
        recurrente = GastoRecurrente.objects.create(area=self.area, rubro=self.rubro, centro_costo=self.centro,
                                                   categoria_gasto=self.categoria, concepto="Servicio bimestral")
        version = GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente, vigencia_inicio=self.mes,
                                                       monto=Decimal("100.01"), periodicidad_meses=2)
        self.obligacion(self.gasto(monto=Decimal("100.01")), gasto_recurrente=recurrente,
                        version_recurrente=version, monto_reconocido=Decimal("100.01"))
        resultado = self.leer()
        self.assertFalse(resultado["filas"])
        self.assertTrue(any("cobertura" in f["detalle"].lower() for f in resultado["pendientes"]))

    def test_lectura_sin_ninguna_escritura_y_sin_soporte_no_completa(self):
        self.regla()
        self.gasto(archivo_soporte="", fuente="IMPORTADA")
        with CaptureQueriesContext(connection) as capturas:
            resultado = self.leer()
        self.assertFalse(any(q["sql"].lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE")) for q in capturas))
        self.assertNotEqual(resultado["filas"][0]["estado"], "COMPLETO")

    def test_centro_sucursal_inequivoco_no_requiere_regla_extra(self):
        self.gasto()
        filas = self.leer()["filas"]
        self.assertEqual(len(filas), 1)
        self.assertEqual(filas[0]["sucursal_id"], self.sucursal.pk)
        self.assertEqual(filas[0]["area"], "gastos-venta")

    def test_fabricacion_y_empaque_no_se_vuelven_gasto_fijo_sucursal(self):
        self.categoria.capa_objetivo = "FABRICACION"
        self.categoria.save(update_fields=["capa_objetivo"])
        self.gasto()
        empaque = CategoriaGasto.objects.create(codigo="EMPAQUE", nombre="Empaque", capa_objetivo="SUCURSAL", bucket="EMPAQUE_PROD")
        self.gasto(categoria_gasto=empaque)
        resultado = self.leer()
        self.assertEqual(resultado, {"filas": [], "pendientes": [], "previstos": []})

    def test_consolidado_incluye_indirecto_planta_sin_sumar_fabricacion_y_empaque(self):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        centro = CentroCosto.objects.create(codigo="PLANTA", nombre="Planta", tipo="PRODUCCION")
        indirecto = CategoriaGasto.objects.create(codigo="INDIRECTO_PROD", nombre="Indirecto planta",
            capa_objetivo="FABRICACION", bucket="INDIRECTO_PROD")
        rubro = RubroPresupuesto.objects.create(area=self.produccion,
            concepto="Fumigación y sanitización", tipo="EGRESO")
        self.regla(rubro=rubro, centro_costo=centro, categoria_gasto=indirecto)
        gasto = self.gasto(centro_costo=centro, categoria_gasto=indirecto, monto=Decimal("511.56"))
        self.categoria.capa_objetivo = "FABRICACION"
        self.categoria.save(update_fields=["capa_objetivo"])
        self.gasto()
        empaque = CategoriaGasto.objects.create(codigo="EMPAQUE", nombre="Empaque",
            capa_objetivo="FABRICACION", bucket="EMPAQUE_PROD")
        self.gasto(categoria_gasto=empaque)
        self.assertFalse(self.leer()["filas"])
        filas = leer_gastos_mensuales(self.mes, incluir_indirectos_produccion=True)["filas"]
        self.assertEqual([(f["registro_id"], f["monto_mensual"], f["area"], f["sucursal_id"])
            for f in filas], [(gasto.pk, Decimal("511.56"), "produccion", None)])

    def test_referencia_por_dias_no_modifica_importe_real(self):
        gasto = self.gasto(monto=Decimal("12060.20"), servicio_desde=date(2026, 8, 17),
            servicio_hasta=date(2026, 10, 19), periodo=date(2026, 10, 1))
        fila = self.leer(date(2026, 10, 1))["filas"][0]
        self.assertEqual(fila["monto_mensual"], Decimal("12060.20"))
        referencia = fila['referencia_servicio']
        self.assertEqual(referencia['dias'], 63)
        self.assertEqual(referencia['dias_mes'], 31)
        self.assertEqual(referencia['referencia_mensual'], Decimal('5934.38'))
        gasto.refresh_from_db()
        self.assertEqual(gasto.monto, Decimal('12060.20'))

    def test_periodo_servicio_exige_dos_fechas_y_duracion_positiva(self):
        from django.core.exceptions import ValidationError
        from django.db import IntegrityError, transaction
        gasto = self.gasto()
        for desde, hasta in [(self.mes, None), (None, self.mes), (self.mes, self.mes),
                              (date(2026, 2, 1), self.mes)]:
            gasto.servicio_desde, gasto.servicio_hasta = desde, hasta
            with self.assertRaises(ValidationError):
                gasto.full_clean()
            with self.assertRaises(IntegrityError), transaction.atomic():
                gasto.save(update_fields=['servicio_desde', 'servicio_hasta'])

    def test_rutas_alternativas_no_exigen_segundo_recibo_del_mismo_rubro(self):
        from django.core.files.base import ContentFile
        from django.core.files.storage import default_storage
        archivo = default_storage.save('test/ruta-alternativa.txt', ContentFile(b'soporte'))
        self.addCleanup(default_storage.delete, archivo)
        self.gasto(archivo_soporte=archivo)
        self.regla(centro_costo=self.centro)
        self.regla(centro_costo=self.compartido, modo_asignacion='DISTRIBUCION',
            filtros={'desde':'2026-01','porcentaje':100})
        resultado = self.leer()
        self.assertEqual(len(resultado['filas']), 1)
        self.assertEqual(resultado['pendientes'], [])
        otro = RubroPresupuesto.objects.create(area=self.area, concepto='Otro arrendamiento',
            tipo='EGRESO', sucursal=self.sucursal)
        contrato = GastoRecurrente.objects.create(area=self.area, rubro=otro,
            centro_costo=self.centro, categoria_gasto=self.categoria, concepto='Otro contrato')
        version = GastoRecurrenteVersion.objects.create(gasto_recurrente=contrato,
            vigencia_inicio=self.mes, monto=Decimal('300'))
        self.assertTrue(any(f['origen']=='GASTO_RECURRENTE_VERSION' and f['registro_id']==version.pk
            for f in self.leer()['pendientes']))

    def test_categoria_generica_usa_rubro_exacto_no_keyword(self):
        categoria = CategoriaGasto.objects.create(codigo="SERVICIOS", nombre="Servicios", capa_objetivo="SUCURSAL")
        self.gasto(categoria_gasto=categoria)
        self.regla(categoria_gasto=categoria)
        self.assertEqual([f["familia"] for f in self.leer()["filas"]], ["renta"])

    def test_sistemas_y_alarmas_por_conceptos_exactos_observados(self):
        categoria = CategoriaGasto.objects.create(codigo="SERVICIOS", nombre="Servicios", capa_objetivo="SUCURSAL")
        self.gasto(categoria_gasto=categoria)
        self.regla(categoria_gasto=categoria)
        for concepto, familia in [("Licencias y servicios de sistemas", "sistemas"),
                                   ("Servicio de monitoreo de alarmas y seguridad", "alarmas")]:
            with self.subTest(concepto=concepto):
                self.rubro.concepto = concepto
                self.rubro.save(update_fields=["concepto"])
                self.assertEqual([f["familia"] for f in self.leer()["filas"]], [familia])

    def test_pago_es_evidencia_y_no_otro_gasto(self):
        gasto = self.gasto()
        obligacion = self.obligacion(gasto)
        pago = PagoObligacionGasto.objects.create(obligacion=obligacion, fecha_pago=date(2026, 3, 1), monto=Decimal("13242.00"), metodo_pago="TRANSFERENCIA", referencia="RECIBO")
        filas = self.leer()["filas"]
        self.assertEqual(len(filas), 1)
        self.assertEqual(filas[0]["soporte"]["pagos"][0]["id"], pago.pk)
        self.assertEqual(filas[0]["soporte"]["pagos"][0]["fecha_pago"], date(2026, 3, 1))

    def test_regla_centro_explicito_precede_tipo_y_sucursal_heredada(self):
        self.gasto(centro_costo=self.compartido)
        self.regla(centro_costo=self.compartido, filtros={"desde": "2026-01", "centro_tipo": "NO_COINCIDE"})
        filas = self.leer()["filas"]
        self.assertEqual(len(filas), 1)
        self.assertEqual(filas[0]["sucursal_id"], self.sucursal.pk)

    def test_contrato_sin_recibo_no_extrapola_su_monto(self):
        recurrente = GastoRecurrente.objects.create(area=self.area, rubro=self.rubro, centro_costo=self.centro,
                                                   categoria_gasto=self.categoria, concepto="Renta mensual")
        version = GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente, vigencia_inicio=self.mes, monto=Decimal("100.00"))
        resultado = self.leer()
        self.assertEqual(resultado["filas"], [])
        self.assertTrue(any(f["registro_id"] == version.pk and f["monto_mensual"] is None for f in resultado["pendientes"]))

    def test_reparto_incompleto_no_certifica_importe_completo(self):
        self.gasto(centro_costo=self.compartido)
        self.regla(centro_costo=self.compartido, modo_asignacion="DISTRIBUCION", filtros={"desde": "2026-01", "porcentaje": 20})
        resultado = self.leer()
        self.assertTrue(resultado["pendientes"])
        self.assertEqual(resultado["filas"][0]["estado"], "PARCIAL")

    def test_primero_reparte_por_sucursal_despues_mensualiza(self):
        self.gasto(centro_costo=self.compartido, monto=Decimal("100.03"), cobertura_mes_inicio=self.mes, cobertura_mes_fin=date(2026, 2, 1))
        rubro_prod = RubroPresupuesto.objects.create(area=self.produccion, concepto="Renta complejo", tipo="EGRESO")
        self.regla(centro_costo=self.compartido, modo_asignacion="DISTRIBUCION", filtros={"desde": "2026-01", "porcentaje": 20})
        self.regla(rubro=rubro_prod, centro_costo=self.compartido, modo_asignacion="DISTRIBUCION", filtros={"desde": "2026-01", "porcentaje": 80})
        enero, febrero = self.leer()["filas"], self.leer(date(2026, 2, 1))["filas"]
        renta_branch = [f["monto_mensual"] for f in enero + febrero if f["sucursal_id"] == self.sucursal.pk]
        self.assertEqual(renta_branch, [Decimal("10.00"), Decimal("10.01")])
        self.assertEqual(sum(f["monto_mensual"] for f in enero + febrero), Decimal("100.03"))

    def test_cobertura_se_divide_por_vigencias_historicas_explicitas(self):
        self.gasto(centro_costo=self.compartido, monto=Decimal("100.03"),
                   cobertura_mes_inicio=self.mes, cobertura_mes_fin=date(2026, 2, 1))
        rubro_prod = RubroPresupuesto.objects.create(area=self.produccion, concepto="Renta complejo", tipo="EGRESO")
        for desde, hasta, venta in [("2026-01", "2026-01", 20), ("2026-02", "2026-02", 40)]:
            for rubro, porcentaje in [(self.rubro, venta), (rubro_prod, 100 - venta)]:
                self.regla(rubro=rubro, centro_costo=self.compartido, modo_asignacion="DISTRIBUCION",
                           filtros={"desde": desde, "hasta": hasta, "porcentaje": porcentaje})
        enero = self.leer()
        febrero = self.leer(date(2026, 2, 1))
        self.assertEqual(len(enero["filas"]), 2)
        self.assertEqual(len(febrero["filas"]), 2)
        self.assertEqual(next(f["monto_mensual"] for f in enero["filas"] if f["sucursal_id"]), Decimal("10.00"))
        self.assertEqual(next(f["monto_mensual"] for f in febrero["filas"] if f["sucursal_id"]), Decimal("20.01"))
        self.assertEqual(sum(f["monto_mensual"] for f in enero["filas"] + febrero["filas"]), Decimal("100.03"))
        self.assertEqual(enero["pendientes"] + febrero["pendientes"], [])

    def test_recibo_ambiguo_no_satisface_dos_contratos_distintos(self):
        versiones = []
        for numero in (1, 2):
            recurrente = GastoRecurrente.objects.create(area=self.area, rubro=self.rubro,
                                                       centro_costo=self.centro, categoria_gasto=self.categoria,
                                                       concepto=f"Contrato {numero}")
            versiones.append(GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente,
                              vigencia_inicio=self.mes, monto=Decimal("100.00")))
        self.gasto()
        resultado = self.leer()
        self.assertEqual({f["registro_id"] for f in resultado["pendientes"]
                          if f["origen"] == "GASTO_RECURRENTE_VERSION"}, {v.pk for v in versiones})

    def test_version_enlazada_solo_satisface_su_contrato(self):
        versiones = []
        for numero in (1, 2):
            recurrente = GastoRecurrente.objects.create(area=self.area, rubro=self.rubro,
                                                       centro_costo=self.centro, categoria_gasto=self.categoria,
                                                       concepto=f"Contrato {numero}")
            versiones.append(GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente,
                              vigencia_inicio=self.mes, monto=Decimal("100.00")))
        self.obligacion(self.gasto(), gasto_recurrente=versiones[0].gasto_recurrente,
                        version_recurrente=versiones[0])
        resultado = self.leer()
        self.assertEqual({f["registro_id"] for f in resultado["pendientes"]
                          if f["origen"] == "GASTO_RECURRENTE_VERSION"}, {versiones[1].pk})

    def test_version_sustituida_no_se_exige_como_otro_gasto_del_mismo_mes(self):
        recurrente = GastoRecurrente.objects.create(area=self.area, rubro=self.rubro,
            centro_costo=self.centro, categoria_gasto=self.categoria, concepto="Renta vigente")
        GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente,
            vigencia_inicio=date(2025, 1, 1), monto=Decimal("90.00"))
        vigente = GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente,
            vigencia_inicio=self.mes, monto=Decimal("100.00"))
        self.obligacion(self.gasto(monto=Decimal("100.00")), gasto_recurrente=recurrente,
            version_recurrente=vigente, monto_reconocido=Decimal("100.00"))
        resultado = self.leer()
        self.assertEqual(sum(f["monto_mensual"] for f in resultado["filas"]), Decimal("100.00"))
        self.assertFalse(any(f["origen"] == "GASTO_RECURRENTE_VERSION" for f in resultado["pendientes"]))

    def test_facturas_globales_acreditan_contratos_solo_con_reparto_e_importe_completos(self):
        from django.core.files.base import ContentFile
        from django.core.files.storage import default_storage
        archivo = default_storage.save("test/factura-global.txt", ContentFile(b"soporte de prueba"))
        self.addCleanup(default_storage.delete, archivo)
        otra = Sucursal.objects.create(codigo="LECTOR-GLOBAL", nombre="Otra")
        otro_centro = CentroCosto.objects.create(codigo="LECTOR-GLOBAL", nombre="Otra",
            tipo="SUCURSAL_VENTA", sucursal=otra)
        otro_rubro = RubroPresupuesto.objects.create(area=self.area, concepto="Arrendamiento local",
            tipo="EGRESO", sucursal=otra)
        for rubro, centro, monto in [(self.rubro, self.centro, 20), (otro_rubro, otro_centro, 80)]:
            recurrente = GastoRecurrente.objects.create(area=self.area, rubro=rubro,
                centro_costo=centro, categoria_gasto=self.categoria, concepto="Contrato mensual")
            GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente,
                vigencia_inicio=self.mes, monto=Decimal(monto))
            self.regla(rubro=rubro, centro_costo=self.compartido, modo_asignacion="DISTRIBUCION",
                filtros={"desde":"2026-01", "porcentaje":monto})
            self.regla(rubro=rubro, tipo_fuente="OBLIGACION_GASTO", categoria_gasto=None)
            self.regla(rubro=rubro, centro_costo=centro)
        for monto in (40, 60):
            self.gasto(centro_costo=self.compartido, monto=Decimal(monto), archivo_soporte=archivo)
        resultado = self.leer()
        self.assertEqual(sum(f["monto_mensual"] for f in resultado["filas"]), Decimal(100))
        self.assertEqual(resultado["pendientes"], [])
        default_storage.delete(archivo)
        self.assertEqual(sum(f["origen"] == "GASTO_RECURRENTE_VERSION"
            for f in self.leer()["pendientes"]), 2)

    def test_factura_indirecta_compartida_acredita_contrato_planta_por_rubro_exacto(self):
        from django.core.files.base import ContentFile
        from django.core.files.storage import default_storage
        archivo = default_storage.save("test/fumigacion-global.txt", ContentFile(b"soporte"))
        self.addCleanup(default_storage.delete, archivo)
        origen = CategoriaGasto.objects.create(codigo="INDIRECTO_SUC", nombre="Indirecto sucursal")
        destino = CategoriaGasto.objects.create(codigo="INDIRECTO_PROD", nombre="Indirecto planta",
            bucket="INDIRECTO_PROD", capa_objetivo="FABRICACION", metadata={"familia":"otros"})
        centro = CentroCosto.objects.create(codigo="PLANTA", nombre="Planta", tipo="PRODUCCION")
        rubro = RubroPresupuesto.objects.create(area=self.produccion, concepto="Fumigación", tipo="EGRESO")
        recurrente = GastoRecurrente.objects.create(area=self.produccion, rubro=rubro,
            centro_costo=centro, categoria_gasto=destino, concepto="Fumigación planta")
        version = GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente,
            vigencia_inicio=self.mes, monto=Decimal("100"))
        self.regla(rubro=rubro, categoria_gasto=origen, centro_costo=self.compartido,
            modo_asignacion="DISTRIBUCION", filtros={"desde":"2026-01", "porcentaje":100})
        self.regla(rubro=rubro, tipo_fuente="OBLIGACION_GASTO", categoria_gasto=None)
        self.gasto(centro_costo=self.compartido, categoria_gasto=origen,
            monto=Decimal("100"), archivo_soporte=archivo)
        resultado = self.leer()
        self.assertEqual(resultado["pendientes"], [])
        self.assertEqual(sum(f["monto_mensual"] for f in resultado["filas"]), Decimal("100"))
        destino.codigo = "SERVICIO_DISTINTO"
        destino.save(update_fields=["codigo"])
        self.assertTrue(any(f["registro_id"] == version.pk and f["origen"] == "GASTO_RECURRENTE_VERSION"
            for f in self.leer()["pendientes"]))

    def test_regla_sin_historia_deja_pendiente_especifico_sucursal(self):
        regla = self.regla(centro_costo=self.compartido, modo_asignacion="DISTRIBUCION",
                           filtros={"porcentaje": 20})
        self.gasto(centro_costo=self.compartido)
        resultado = self.leer()
        self.assertEqual(resultado["filas"], [])
        self.assertTrue(any(f["sucursal_id"] == self.sucursal.pk and f["regla_id"] == regla.pk
                            for f in resultado["pendientes"]))

    def test_total_compartido_100_sin_historia_no_certifica_mes_anterior(self):
        self.gasto(centro_costo=self.compartido)
        self.regla(centro_costo=self.compartido, filtros={"porcentaje": 100})
        resultado = self.leer()
        self.assertFalse(resultado["filas"])
        self.assertTrue(any("historia" in f["detalle"] for f in resultado["pendientes"]))

    def test_cobertura_anual_no_bloquea_mes_con_reparto_ya_registrado(self):
        self.gasto(centro_costo=self.compartido, monto=Decimal("120.01"),
                   cobertura_mes_inicio=self.mes, cobertura_mes_fin=date(2026, 12, 1))
        regla = self.regla(centro_costo=self.compartido, filtros={"porcentaje": 100})
        ReglaFuenteRubro.objects.filter(pk=regla.pk).update(
            actualizado_en=timezone.now().replace(year=2026, month=9, day=1))
        octubre = self.leer(date(2026, 10, 1))
        diciembre = self.leer(date(2026, 12, 1))
        self.assertEqual([f["monto_mensual"] for f in octubre["filas"]], [Decimal("10.00")])
        self.assertEqual([f["monto_mensual"] for f in diciembre["filas"]], [Decimal("10.01")])
        self.assertEqual(octubre["pendientes"], [])
        self.assertEqual(self.leer()["filas"], [])

    def test_fila_contrato_conserva_version_vigencia_y_base_asignada(self):
        recurrente = GastoRecurrente.objects.create(area=self.area, rubro=self.rubro,
                                                   centro_costo=self.centro, categoria_gasto=self.categoria,
                                                   concepto="Contrato documentado")
        version = GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente,
                                                        vigencia_inicio=self.mes, monto=Decimal("100.00"))
        self.obligacion(self.gasto(monto=Decimal("100.00")), gasto_recurrente=recurrente,
                        version_recurrente=version, monto_reconocido=Decimal("100.00"))
        filas = self.leer()["filas"]
        self.assertEqual(len(filas), 1)
        self.assertEqual(filas[0].get("version_recurrente_id"), version.pk)
        self.assertEqual(filas[0].get("vigencia_inicio"), self.mes)
        self.assertEqual(filas[0].get("base_asignada"), Decimal("100.00"))

    def test_fila_regla_conserva_vigencia_y_base_asignada(self):
        self.gasto(centro_costo=self.compartido, monto=Decimal("100.03"),
                   cobertura_mes_inicio=self.mes, cobertura_mes_fin=date(2026, 2, 1))
        self.regla(centro_costo=self.compartido, filtros={"desde": "2026-01", "hasta": "2026-02", "porcentaje": 100})
        fila = self.leer()["filas"][0]
        self.assertEqual(fila.get("base_asignada"), Decimal("100.03"))
        self.assertEqual(fila.get("vigencia_inicio"), self.mes)
        self.assertEqual(fila.get("vigencia_fin"), date(2026, 2, 1))

    def test_otro_recibo_valido_no_oculta_pendiente_compartido_en_sucursal(self):
        otra = Sucursal.objects.create(codigo="LECTOR-2", nombre="Otra sucursal")
        centro = CentroCosto.objects.create(codigo="LECTOR-2", nombre="Otra", tipo="SUCURSAL_VENTA", sucursal=otra)
        rubro = RubroPresupuesto.objects.create(area=self.area, concepto="Arrendamiento local", tipo="EGRESO", sucursal=otra)
        self.regla(centro_costo=self.compartido, modo_asignacion="DISTRIBUCION", filtros={"desde": "2026-01", "porcentaje": 20})
        regla_otra = self.regla(rubro=rubro, centro_costo=self.compartido, modo_asignacion="DISTRIBUCION", filtros={"desde": "2026-01", "porcentaje": 80})
        recurrente = GastoRecurrente.objects.create(area=self.area, rubro=self.rubro, centro_costo=self.compartido,
                                                   categoria_gasto=self.categoria, concepto="Contrato compartido")
        version = GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente, vigencia_inicio=self.mes,
                                                        monto=Decimal("100.00"), periodicidad_meses=2)
        self.obligacion(self.gasto(centro_costo=self.compartido), centro_costo=self.compartido,
                        gasto_recurrente=recurrente, version_recurrente=version)
        self.obligacion(self.gasto(centro_costo=centro), centro_costo=centro, rubro=rubro)
        resultado = self.leer()
        self.assertTrue(any(f["sucursal_id"] == otra.pk for f in resultado["filas"]))
        self.assertTrue(any(f["sucursal_id"] == otra.pk and f["regla_id"] == regla_otra.pk
                            and "cobertura" in f["detalle"].lower() for f in resultado["pendientes"]))

    def test_rubro_compuesto_no_oculta_regla_sin_su_fuente(self):
        from django.core.files.base import ContentFile
        from django.core.files.storage import default_storage
        archivo = default_storage.save('test/rubro-compuesto.txt', ContentFile(b'soporte'))
        self.addCleanup(default_storage.delete, archivo)
        self.regla()
        self.gasto(archivo_soporte=archivo)
        telefono = CategoriaGasto.objects.create(codigo="TELEFONO_SUC", nombre="Teléfono", capa_objetivo="SUCURSAL")
        regla_faltante = self.regla(categoria_gasto=telefono)
        resultado = self.leer()
        self.assertEqual(len(resultado["filas"]), 1)
        self.assertTrue(any(f["regla_id"] == regla_faltante.pk and f["sucursal_id"] == self.sucursal.pk
                            for f in resultado["pendientes"]))

    def test_regla_obligacion_y_regla_gasto_del_mismo_origen_no_exigen_otro_recibo(self):
        self.regla()
        self.regla(tipo_fuente="OBLIGACION_GASTO", categoria_gasto=None)
        self.obligacion(self.gasto())
        resultado = self.leer()
        self.assertEqual(len(resultado["filas"]), 1)
        self.assertEqual(resultado["pendientes"], [])


class PrevistoMensualTests(TestCase):
    """PREVISTOS: derivados de contratos/versiones recurrentes vigentes, nunca
    de un GastoOperativoMensual REAL ni de generar_obligacion_recurrente."""

    @classmethod
    def setUpTestData(cls):
        cls.sucursal = Sucursal.objects.create(codigo="PREV", nombre="Sucursal previsto")
        cls.area = AreaPresupuesto.objects.create(codigo="gastos-venta", nombre="Venta previsto")
        cls.categoria = CategoriaGasto.objects.create(codigo="RENTA", nombre="Renta", capa_objetivo="SUCURSAL")
        cls.centro = CentroCosto.objects.create(
            codigo="PREV", nombre="Sucursal previsto", tipo="SUCURSAL_VENTA", sucursal=cls.sucursal)
        cls.rubro = RubroPresupuesto.objects.create(
            area=cls.area, concepto="Arrendamiento previsto", tipo="EGRESO", sucursal=cls.sucursal)

    def leer(self, mes):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        return leer_gastos_mensuales(mes)

    def contrato(self, **extra):
        recurrente = GastoRecurrente.objects.create(
            area=self.area, rubro=self.rubro, centro_costo=self.centro,
            categoria_gasto=self.categoria, concepto="Renta previsto")
        datos = dict(gasto_recurrente=recurrente, vigencia_inicio=date(2026, 1, 1),
                     periodicidad_meses=1, monto=Decimal("1200.00"))
        datos.update(extra)
        return GastoRecurrenteVersion.objects.create(**datos)

    def gasto(self, mes, **extra):
        datos = dict(periodo=mes, centro_costo=self.centro, categoria_gasto=self.categoria,
                     monto=Decimal("1200.00"), archivo_soporte="recibos/previsto.pdf")
        datos.update(extra)
        return GastoOperativoMensual.objects.create(**datos)

    def previstos_de(self, resultado):
        return [p for p in resultado["previstos"] if p["sucursal_id"] == self.sucursal.pk]

    def test_previsto_sin_real_aparece_con_monto_util(self):
        self.contrato()
        resultado = self.leer(date(2026, 2, 1))
        previstos = self.previstos_de(resultado)
        self.assertEqual(len(previstos), 1)
        self.assertEqual(previstos[0]["monto_previsto"], Decimal("1200.00"))
        self.assertEqual(previstos[0]["familia"], "renta")
        self.assertEqual(previstos[0]["concepto"], "Renta previsto")

    def test_cadencia_bimestral_prorratea_el_previsto_mensual(self):
        self.contrato(periodicidad_meses=2, monto=Decimal("1000.00"))
        resultado = self.leer(date(2026, 2, 1))
        previstos = self.previstos_de(resultado)
        self.assertEqual(previstos[0]["monto_previsto"], Decimal("500.00"))

    def test_mes_fuera_de_vigencia_no_aparece(self):
        self.contrato(vigencia_inicio=date(2026, 3, 1))
        resultado = self.leer(date(2026, 2, 1))
        self.assertEqual(self.previstos_de(resultado), [])

    def test_cambiar_mes_recalcula_vigencia_sin_persistir_nada(self):
        self.contrato(vigencia_inicio=date(2026, 3, 1))
        self.assertEqual(self.previstos_de(self.leer(date(2026, 2, 1))), [])
        antes = GastoRecurrenteVersion.objects.count()
        self.assertEqual(len(self.previstos_de(self.leer(date(2026, 3, 1)))), 1)
        self.assertEqual(len(self.previstos_de(self.leer(date(2026, 4, 1)))), 1)
        self.assertEqual(GastoRecurrenteVersion.objects.count(), antes)  # nada se persistió

    def test_real_sustituye_previsto_del_mismo_destino_sin_doble_conteo(self):
        mes = date(2026, 2, 1)
        self.contrato()
        self.gasto(mes)
        resultado = self.leer(mes)
        self.assertEqual(self.previstos_de(resultado), [])
        reales = [f for f in resultado["filas"] if f["sucursal_id"] == self.sucursal.pk]
        self.assertTrue(reales)

    def test_real_de_otro_mes_no_apaga_el_previsto_del_mes_sin_recibo(self):
        self.contrato()
        self.gasto(date(2026, 1, 1))
        resultado = self.leer(date(2026, 2, 1))
        self.assertEqual(len(self.previstos_de(resultado)), 1)

    def test_real_parcial_sustituye_previsto_del_mismo_destino(self):
        """Un real sin soporte (PARCIAL) ya es un registro de ese destino:
        sustituye el previsto aunque no cuente como cobertura documental."""
        mes = date(2026, 2, 1)
        version = self.contrato()
        self.gasto(mes, archivo_soporte="")  # sin soporte -> PARCIAL
        resultado = self.leer(mes)
        reales = [f for f in resultado["filas"] if f["sucursal_id"] == self.sucursal.pk]
        self.assertEqual([f["estado"] for f in reales], ["PARCIAL"])
        self.assertEqual(self.previstos_de(resultado), [])

    def test_reparto_ambiguo_no_inventa_destino_al_100(self):
        """Ante reglas superpuestas (``_repartir`` lanza ValueError), el
        previsto no inventa el destino único del contrato al 100%."""
        mes = date(2026, 2, 1)
        self.contrato()
        ReglaFuenteRubro.objects.create(
            rubro=self.rubro, tipo_fuente="GASTO_OPERATIVO", categoria_gasto=self.categoria,
            centro_costo=self.centro, modo_asignacion="DISTRIBUCION")
        ReglaFuenteRubro.objects.create(
            rubro=self.rubro, tipo_fuente="GASTO_OPERATIVO", categoria_gasto=self.categoria,
            centro_costo=self.centro, modo_asignacion="DISTRIBUCION")
        resultado = self.leer(mes)
        self.assertEqual(self.previstos_de(resultado), [])

    def test_candidatas_no_mezclan_reglas_de_otro_contrato_mismo_centro_y_categoria(self):
        """Dos contratos distintos comparten centro compartido y categoría;
        cada uno reparte sólo con la regla de SU rubro, no con la del otro."""
        mes = date(2026, 2, 1)
        compartido = CentroCosto.objects.create(codigo="PREV-COMP2", nombre="Compartido previsto 2", tipo="CORPORATIVO")
        tienda_y = Sucursal.objects.create(codigo="PREV-Y", nombre="Tienda Y")
        rubro_x = RubroPresupuesto.objects.create(area=self.area, concepto="Contrato X", tipo="EGRESO", sucursal=self.sucursal)
        rubro_y = RubroPresupuesto.objects.create(area=self.area, concepto="Contrato Y", tipo="EGRESO", sucursal=tienda_y)
        recurrente_x = GastoRecurrente.objects.create(
            area=self.area, rubro=rubro_x, centro_costo=compartido,
            categoria_gasto=self.categoria, concepto="Contrato X")
        GastoRecurrenteVersion.objects.create(
            gasto_recurrente=recurrente_x, vigencia_inicio=date(2026, 1, 1),
            periodicidad_meses=1, monto=Decimal("600.00"))
        recurrente_y = GastoRecurrente.objects.create(
            area=self.area, rubro=rubro_y, centro_costo=compartido,
            categoria_gasto=self.categoria, concepto="Contrato Y")
        GastoRecurrenteVersion.objects.create(
            gasto_recurrente=recurrente_y, vigencia_inicio=date(2026, 1, 1),
            periodicidad_meses=1, monto=Decimal("900.00"))
        ReglaFuenteRubro.objects.create(
            rubro=rubro_x, tipo_fuente="GASTO_OPERATIVO", categoria_gasto=self.categoria,
            centro_costo=compartido, sucursal=self.sucursal, modo_asignacion="DISTRIBUCION",
            filtros={"porcentaje": 100})
        ReglaFuenteRubro.objects.create(
            rubro=rubro_y, tipo_fuente="GASTO_OPERATIVO", categoria_gasto=self.categoria,
            centro_costo=compartido, sucursal=tienda_y, modo_asignacion="DISTRIBUCION",
            filtros={"porcentaje": 100})
        resultado = self.leer(mes)
        previstos_x = [p for p in resultado["previstos"]
                       if p["sucursal_id"] == self.sucursal.pk and p["concepto"] == "Contrato X"]
        previstos_y = [p for p in resultado["previstos"]
                       if p["sucursal_id"] == tienda_y.pk and p["concepto"] == "Contrato Y"]
        self.assertEqual(len(previstos_x), 1)
        self.assertEqual(previstos_x[0]["monto_previsto"], Decimal("600.00"))
        self.assertEqual(len(previstos_y), 1)
        self.assertEqual(previstos_y[0]["monto_previsto"], Decimal("900.00"))

    def test_renovar_version_no_duplica_el_previsto_del_contrato(self):
        version_vieja = self.contrato(monto=Decimal("1000.00"))
        GastoRecurrenteVersion.objects.create(
            gasto_recurrente=version_vieja.gasto_recurrente, vigencia_inicio=date(2026, 3, 1),
            periodicidad_meses=1, monto=Decimal("1100.00"))
        version_vieja.vigencia_fin = date(2026, 2, 28)
        version_vieja.save(update_fields=["vigencia_fin"])
        resultado = self.leer(date(2026, 3, 1))
        previstos = self.previstos_de(resultado)
        self.assertEqual(len(previstos), 1)
        self.assertEqual(previstos[0]["monto_previsto"], Decimal("1100.00"))


class RepartoDocumentadoCosteoTests(LectorGastosMensualesTests):
    def test_septiembre_lee_reparto_guardado_y_conserva_el_total_compartido(self):
        from .services_rentabilidad_mensual import leer_costos_mensuales, costos_de_sucursal
        self.mes = date(2026, 9, 1)
        monto = Decimal('100.03')
        venta = self.regla(centro_costo=self.compartido, modo_asignacion='DISTRIBUCION',
                           filtros={'porcentaje': 35})
        rubro_prod = RubroPresupuesto.objects.create(
            area=self.produccion, concepto='Arrendamiento compartido', tipo='EGRESO')
        produccion = self.regla(rubro=rubro_prod, centro_costo=self.compartido,
                               modo_asignacion='DISTRIBUCION', filtros={'porcentaje': 65})
        for mes in (self.mes, date(2026, 10, 1)):
            self.gasto(periodo=mes, centro_costo=self.compartido, monto=monto)
            for regla, parte in ((venta, '35.01'), (produccion, '65.02')):
                LineaPresupuestoMensual.objects.create(
                    periodo=mes, rubro=regla.rubro, monto_real=Decimal(parte),
                    fuente_real='AUTO:GASTO_OPERATIVO', metadata={'real_breakdown': [
                        {'regla_id': regla.pk, 'tipo_fuente': 'GASTO_OPERATIVO', 'monto': parte}]})
        antes = list(LineaPresupuestoMensual.objects.order_by('pk').values())
        resultado = leer_costos_mensuales(self.mes)
        renta = [f for f in resultado['filas'] if f['familia'] == 'renta']
        self.assertEqual(sum((f['monto_mensual'] for f in renta), Decimal(0)), monto)
        self.assertEqual(costos_de_sucursal(resultado, self.sucursal.pk)['totales']['renta'], Decimal('35.01'))
        self.assertEqual(next(f['monto_mensual'] for f in renta if f['area'] == 'produccion'), Decimal('65.02'))
        octubre = leer_costos_mensuales(date(2026, 10, 1))
        self.assertFalse(any(f['familia'] == 'renta' for f in octubre['filas']))
        self.assertEqual(list(LineaPresupuestoMensual.objects.order_by('pk').values()), antes)

    def test_costeo_acepta_reparto_guardado_sin_inventar_vigencia(self):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        self.gasto(centro_costo=self.compartido, monto=Decimal('100'))
        regla = self.regla(centro_costo=self.compartido, filtros={'porcentaje': 100})
        linea = LineaPresupuestoMensual.objects.create(
            periodo=self.mes, rubro=self.rubro, version='ORIGINAL', monto_real=100,
            fuente_real='AUTO:GASTO_OPERATIVO', metadata={'real_breakdown': [
                {'regla_id': regla.pk, 'tipo_fuente': 'GASTO_OPERATIVO', 'monto': '100'}]})
        self.assertEqual(self.leer()['filas'], [])
        filas = leer_gastos_mensuales(self.mes, usar_reparto_consolidado=True)['filas']
        self.assertEqual(sum(f['monto_mensual'] for f in filas), Decimal('100'))
        linea.metadata['sin_datos_fuente'] = True
        linea.save(update_fields=['metadata'])
        self.assertEqual(leer_gastos_mensuales(self.mes, usar_reparto_consolidado=True)['filas'], [])


class RepartoAlcePostgreSQLTests(TestCase):
    def test_lector_distribuye_cuentas_facturadas_y_preserva_total(self):
        from uuid import uuid4

        from sat_client.models import CfdiDescargado
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        from .services_reparto_alce import ALCE_RFC
        from .tests_reparto_alce import _xml

        mes = date(2026, 10, 1)
        folio = str(uuid4()).upper()
        receptor = 'AAA010101AAA'
        xml = _xml('2382', '2130', '2416').replace(
            '</Comprobante>',
            f'<Receptor Rfc="{receptor}"/><Complemento>'
            f'<TimbreFiscalDigital xmlns="http://www.sat.gob.mx/TimbreFiscalDigital" UUID="{folio}"/>'
            '</Complemento></Comprobante>')
        cfdi = CfdiDescargado.objects.create(
            uuid=folio, rfc_emisor=ALCE_RFC, rfc_receptor=receptor, subtotal=1200, total=1392,
            tipo_comprobante='I', tipo_cfdi='recibido', fecha_emision=timezone.now(), xml_raw=xml)
        centro = CentroCosto.objects.create(codigo='TEST-ALCE', nombre='ALCE', tipo='COMPARTIDO')
        categoria = CategoriaGasto.objects.create(codigo='RENTA', nombre='ALCE', capa_objetivo='SUCURSAL')
        adm = AreaPresupuesto.objects.create(codigo='administracion', nombre='Administración')
        ventas = AreaPresupuesto.objects.create(codigo='gastos-venta', nombre='Ventas')
        colosio = Sucursal.objects.create(codigo='TEST-COLOSIO', nombre='Colosio')
        sinaloa = Sucursal.objects.create(codigo='TEST-SINALOA', nombre='Sinaloa')
        sin_cargo = None
        rubro_sinaloa = None
        centro_sinaloa_venta = CentroCosto.objects.create(
            codigo='TEST-SINALOA-V', nombre='Sinaloa venta', tipo='SUCURSAL_VENTA', sucursal=sinaloa)
        for cuenta, area, sucursal, concepto in (
            ('2382', ventas, colosio, 'Alarmas Colosio'),
            ('2130', adm, None, 'Alarmas oficina'),
            ('2416', adm, None, 'Gastos personales'),
            ('2496', ventas, sinaloa, 'Alarmas Sinaloa'),
        ):
            rubro = RubroPresupuesto.objects.create(area=area, sucursal=sucursal, concepto=concepto, tipo='EGRESO')
            regla = ReglaFuenteRubro(
                rubro=rubro, modo_asignacion='DISTRIBUCION', tipo_fuente='GASTO_OPERATIVO',
                centro_costo=centro, categoria_gasto=categoria,
                filtros={'desde': '2026-10', 'cuenta_alce': cuenta})
            regla.full_clean()
            regla.save()
            if cuenta == '2496':
                sin_cargo = rubro.pk
                rubro_sinaloa = rubro
        # Contrato plano "obsoleto" del mismo rubro de Sinaloa: el real de
        # ALCE ya determinó este mes que esa cuenta no se facturó/excluyó, así
        # que no debe resucitar como previsto (no se hardcodean montos/IDs: se
        # usa el mismo rubro que ``rubros_alce_sin_cargo`` detectó).
        recurrente_obsoleto = GastoRecurrente.objects.create(
            area=ventas, rubro=rubro_sinaloa, centro_costo=centro_sinaloa_venta,
            categoria_gasto=categoria, concepto='Alarmas Sinaloa (plano obsoleto)')
        version_obsoleta = GastoRecurrenteVersion.objects.create(
            gasto_recurrente=recurrente_obsoleto, vigencia_inicio=date(2026, 1, 1),
            periodicidad_meses=1, monto=Decimal('489.78'))
        rubro_sin_cuenta = RubroPresupuesto.objects.create(
            area=ventas, sucursal=sinaloa, concepto='Alarma sin cuenta', tipo='EGRESO')
        sin_cuenta = GastoRecurrente.objects.create(
            area=ventas, rubro=rubro_sin_cuenta, centro_costo=centro_sinaloa_venta,
            categoria_gasto=categoria, concepto='Contrato sin cuenta mapeada')
        version_sin_cuenta = GastoRecurrenteVersion.objects.create(
            gasto_recurrente=sin_cuenta, vigencia_inicio=date(2026, 1, 1),
            periodicidad_meses=1, monto=Decimal('123.45'))
        otra_categoria = CategoriaGasto.objects.create(
            codigo='TELEFONO_SUC', nombre='Telefonía', capa_objetivo='SUCURSAL')
        otro_servicio = GastoRecurrente.objects.create(
            area=ventas, rubro=rubro_sin_cuenta, centro_costo=centro_sinaloa_venta,
            categoria_gasto=otra_categoria, concepto='Telefonía independiente')
        otra_version = GastoRecurrenteVersion.objects.create(
            gasto_recurrente=otro_servicio, vigencia_inicio=date(2026, 1, 1),
            periodicidad_meses=1, monto=Decimal('321.09'))
        gasto = GastoOperativoMensual.objects.create(
            periodo=mes, centro_costo=centro, categoria_gasto=categoria,
            monto=1392, cfdi_soporte=cfdi)
        resultado = leer_gastos_mensuales(mes)
        filas = {f['cuenta_servicio_alce']: f for f in resultado['filas'] if f['registro_id'] == gasto.pk}
        self.assertEqual(set(filas), {'2382', '2130', '2416'})
        self.assertEqual(sum(f['monto_mensual'] for f in filas.values()), Decimal('1392'))
        self.assertTrue(all(f['estado'] == 'COMPLETO' for f in filas.values()))
        self.assertEqual(filas['2382']['sucursal_id'], colosio.pk)
        self.assertEqual((filas['2130']['area'], filas['2130']['sucursal_id']), ('administracion', None))
        self.assertEqual((filas['2416']['area'], filas['2416']['sucursal_id'], filas['2416']['concepto']),
                         ('administracion', None, 'Gastos personales'))
        self.assertEqual(resultado['rubros_alce_sin_cargo'], [sin_cargo])
        # El previsto del contrato obsoleto de Sinaloa no resucita: el real de
        # ALCE ya respondió (sin cargo) por ese rubro este mes.
        previstos_sinaloa = [p for p in resultado['previstos'] if p['sucursal_id'] == sinaloa.pk]
        self.assertEqual(
            {p['version_recurrente_id'] for p in previstos_sinaloa}, {otra_version.pk})
        self.assertFalse(ReglaFuenteRubro.objects.filter(rubro=rubro_sin_cuenta).exists())
        self.assertNotIn(version_sin_cuenta.pk,
                         {p['version_recurrente_id'] for p in resultado['previstos']})
        # La ausencia documentada (cuenta 2496 sin cargo en la factura global)
        # sustituye la exigencia de recibo de ese contrato puntual: no genera
        # pendiente ALCE ni fila económica/importe $0, y trae su referencia.
        pendientes_contrato_sinaloa = {
            p['registro_id'] for p in resultado['pendientes']
            if p['origen'] == 'GASTO_RECURRENTE_VERSION' and p['sucursal_id'] == sinaloa.pk}
        self.assertNotIn(version_obsoleta.pk, pendientes_contrato_sinaloa)
        self.assertFalse(any(f.get('version_recurrente_id') == version_obsoleta.pk for f in resultado['filas']))
        ausencia = next(a for a in resultado['ausencias_documentadas'] if a['sucursal_id'] == sinaloa.pk)
        self.assertEqual((ausencia['cuenta_alce'], ausencia['referencia_cfdi'], ausencia['registro_id']),
                         ('2496', folio, gasto.pk))
        # Un contrato sin cuenta ALCE mapeada (ausencia no acreditada) y un
        # servicio de otra categoría no quedan eximidos por esa misma factura.
        self.assertIn(version_sin_cuenta.pk, pendientes_contrato_sinaloa)
        self.assertIn(otra_version.pk, {p['registro_id'] for p in resultado['pendientes']
                                        if p['origen'] == 'GASTO_RECURRENTE_VERSION'})
        # Sin factura global en el mes siguiente, ambos contratos se proyectan
        # y el contrato de Sinaloa vuelve a quedar pendiente (no hay ausencia
        # documentada ese mes).
        noviembre = leer_gastos_mensuales(date(2026, 11, 1))
        self.assertTrue({version_sin_cuenta.pk, otra_version.pk}.issubset(
            {p['version_recurrente_id'] for p in noviembre['previstos']}))
        self.assertIn(version_obsoleta.pk, {
            p['registro_id'] for p in noviembre['pendientes']
            if p['origen'] == 'GASTO_RECURRENTE_VERSION' and p['sucursal_id'] == sinaloa.pk})
        self.assertFalse(noviembre.get('ausencias_documentadas'))
        from .services_presupuesto_real import PresupuestoRealConsolidacionService

        regla = ReglaFuenteRubro.objects.get(pk=filas['2416']['regla_id'])
        self.assertEqual(PresupuestoRealConsolidacionService()._monto_regla(regla, mes, {}),
                         (Decimal('464'), True))
        # Diciembre: la cuenta 2496 sí se factura; el real conserva su importe
        # y ya no hay ausencia documentada ni rubro "sin cargo" para ella.
        diciembre = date(2026, 12, 1)
        folio_dic = str(uuid4()).upper()
        xml_dic = (
            f'<Comprobante xmlns="http://www.sat.gob.mx/cfd/4" TipoDeComprobante="I" Moneda="MXN" '
            f'SubTotal="400" Total="464"><Emisor Rfc="{ALCE_RFC}"/><Receptor Rfc="{receptor}"/>'
            '<Conceptos><Concepto Descripcion="MONITOREO DE ALARMA # 2496 DEL MES DE DICIEMBRE DE 2026" '
            'Importe="400"><Impuestos><Traslados><Traslado Impuesto="002" TipoFactor="Tasa" '
            'Base="400" TasaOCuota="0.16" Importe="64"/></Traslados></Impuestos></Concepto></Conceptos>'
            '<Impuestos TotalImpuestosTrasladados="64"/><Complemento>'
            f'<TimbreFiscalDigital xmlns="http://www.sat.gob.mx/TimbreFiscalDigital" UUID="{folio_dic}"/>'
            '</Complemento></Comprobante>')
        cfdi_dic = CfdiDescargado.objects.create(
            uuid=folio_dic, rfc_emisor=ALCE_RFC, rfc_receptor=receptor, subtotal=400, total=464,
            tipo_comprobante='I', tipo_cfdi='recibido', fecha_emision=timezone.now(), xml_raw=xml_dic)
        gasto_dic = GastoOperativoMensual.objects.create(
            periodo=diciembre, centro_costo=centro, categoria_gasto=categoria, monto=464, cfdi_soporte=cfdi_dic)
        resultado_dic = leer_gastos_mensuales(diciembre)
        fila_dic = next(f for f in resultado_dic['filas'] if f['registro_id'] == gasto_dic.pk)
        self.assertEqual((fila_dic['monto_mensual'], fila_dic['sucursal_id'], fila_dic['estado']),
                         (Decimal('464'), sinaloa.pk, 'COMPLETO'))
        self.assertNotIn(rubro_sinaloa.pk, resultado_dic.get('rubros_alce_sin_cargo', []))
        self.assertFalse(any(a['sucursal_id'] == sinaloa.pk for a in resultado_dic.get('ausencias_documentadas', [])))


class MantenimientoEquipoRealTests(TestCase):
    """Real nativo de mantenimiento de equipo (órdenes cerradas), reutilizando
    la política de ``PresupuestoRealConsolidacionService`` — nunca el espejo
    ``AUTO:`` como prueba por sí mismo."""

    def test_refacciones_manual_acredita_unicamente_las_dos_fuentes_canonicas(self):
        from uuid import uuid4
        from activos.models import Activo, OrdenMantenimiento
        from sat_client.models import CfdiDescargado
        from .services_rentabilidad_gastos import leer_gastos_mensuales

        mes = date(2026, 11, 1)
        produccion = AreaPresupuesto.objects.create(codigo='produccion', nombre='Producción')
        rubro = RubroPresupuesto.objects.create(
            area=produccion, concepto='Mantenimiento equipo/maquinaria', tipo='EGRESO')
        centro = CentroCosto.objects.create(codigo='PLANTA-REF', nombre='Planta', tipo='PRODUCCION')
        categoria = CategoriaGasto.objects.create(
            codigo='INDIRECTO_PROD', nombre='Indirecto planta',
            capa_objetivo='FABRICACION', bucket='INDIRECTO_PROD')
        regla_gasto = ReglaFuenteRubro.objects.create(
            rubro=rubro, tipo_fuente='GASTO_OPERATIVO', centro_costo=centro,
            categoria_gasto=categoria, filtros={'desde': '2026-11'})
        regla_equipo = ReglaFuenteRubro.objects.create(
            rubro=rubro, tipo_fuente='MANTENIMIENTO_EQUIPO',
            filtros={'ubicaciones_produccion': True, 'desde': '2026-06'})
        uuid = str(uuid4()).upper()
        emisor, receptor = 'AAA010101AAA', 'BBB010101BBB'
        monto_gasto, monto_equipo = Decimal('4292.00'), Decimal('2482.40')
        xml = (
            '<Comprobante xmlns="http://www.sat.gob.mx/cfd/4" Total="4292.00" '
            'TipoDeComprobante="I" Moneda="MXN">'
            f'<Emisor Rfc="{emisor}"/><Receptor Rfc="{receptor}"/><Complemento>'
            f'<TimbreFiscalDigital xmlns="http://www.sat.gob.mx/TimbreFiscalDigital" UUID="{uuid}"/>'
            '</Complemento></Comprobante>')
        cfdi = CfdiDescargado.objects.create(
            uuid=uuid, rfc_emisor=emisor, rfc_receptor=receptor, subtotal=monto_gasto,
            total=monto_gasto, moneda='MXN', estatus='vigente', tipo_comprobante='I',
            tipo_cfdi='recibido', fecha_emision=timezone.now(), xml_raw=xml)
        gasto = GastoOperativoMensual.objects.create(
            periodo=mes, centro_costo=centro, categoria_gasto=categoria, monto=monto_gasto,
            cfdi_soporte=cfdi)
        horno = Activo.objects.create(nombre='Horno planta', ubicacion='HORNOS')
        orden = OrdenMantenimiento.objects.create(
            activo_ref=horno, tipo='CORRECTIVO', prioridad='MEDIA', estatus='CERRADA',
            fecha_cierre=mes, descripcion='Trabajo de mantenimiento en planta',
            costo_repuestos=monto_equipo)
        soporte = {'gasto_id': gasto.pk, 'cfdi_id': cfdi.pk}
        metadata = {
            'soporte_refacciones_batidora': soporte,
            'reclasificacion_real': {'orden_id': orden.pk + 1},
            'real_breakdown': [
                {'regla_id': regla.pk, 'tipo_fuente': regla.tipo_fuente,
                 'monto': str(monto), 'filtros': regla.filtros}
                for regla, monto in ((regla_gasto, monto_gasto), (regla_equipo, monto_equipo))
            ],
        }
        monto_manual = monto_gasto + monto_equipo
        linea = LineaPresupuestoMensual.objects.create(
            rubro=rubro, periodo=mes, version='ORIGINAL', monto_real=monto_manual,
            fuente_real='MANUAL:conciliado', metadata=metadata)
        esperado = {
            ('GASTO_OPERATIVO', regla_gasto.pk, gasto.pk, monto_gasto),
            ('MANTENIMIENTO_EQUIPO', regla_equipo.pk, regla_equipo.pk, monto_equipo),
        }

        resultado = leer_gastos_mensuales(mes, incluir_indirectos_produccion=True)
        self.assertCountEqual(
            [(f['origen'], f['regla_id'], f['registro_id'], f['monto_mensual'])
             for f in resultado['filas']], esperado)
        self.assertFalse(resultado['pendientes'])
        espejo, = resultado['espejos_acreditados']
        self.assertEqual((espejo['linea_id'], espejo['cfdi_id'], espejo['monto']),
                         (linea.pk, cfdi.pk, monto_manual))
        self.assertCountEqual(
            [(f['origen'], f['regla_id'], f['registro_id'], f['monto'])
             for f in espejo['fuentes']], esperado)

        for evidencia in ({}, {**metadata, 'soporte_refacciones_batidora': {
                **soporte, 'cfdi_id': cfdi.pk + 1}},
                {**metadata, 'reclasificacion_real': {'orden_id': orden.pk}}):
            with self.subTest(evidencia=evidencia):
                linea.metadata = evidencia
                linea.save(update_fields=['metadata'])
                resultado = leer_gastos_mensuales(mes, incluir_indirectos_produccion=True)
                self.assertFalse(resultado.get('espejos_acreditados'))
                self.assertCountEqual(
                    [(f['origen'], f['regla_id'], f['registro_id'], f['monto_mensual'])
                     for f in resultado['filas']], esperado)
                pendiente, = [f for f in resultado['pendientes']
                              if f['origen'] == 'LINEA_PRESUPUESTO']
                self.assertEqual((pendiente['registro_id'], pendiente['motivo_revision']),
                                 (linea.pk, 'MISMO_RUBRO'))

    def _fixture(self, *, sucursal_codigo='MANT-SUC'):
        from activos.models import Activo

        mes = date(2026, 11, 1)
        area = AreaPresupuesto.objects.create(
            codigo='gastos-venta-%s' % sucursal_codigo, nombre='Venta mant %s' % sucursal_codigo)
        sucursal = Sucursal.objects.create(codigo=sucursal_codigo, nombre='Sucursal %s' % sucursal_codigo)
        rubro = RubroPresupuesto.objects.create(
            area=area, concepto='Mantenimiento equipo/maquinaria', sucursal=sucursal, tipo='EGRESO')
        regla_equipo = ReglaFuenteRubro.objects.create(
            rubro=rubro, tipo_fuente=ReglaFuenteRubro.FUENTE_MANTENIMIENTO_EQUIPO,
            filtros={'por_sucursal': True, 'desde': '2026-06'})
        centro = CentroCosto.objects.create(
            codigo='%s-C' % sucursal_codigo, nombre='Centro %s' % sucursal_codigo,
            tipo='SUCURSAL_VENTA', sucursal=sucursal)
        categoria = CategoriaGasto.objects.create(
            codigo='MANTENIMIENTO-%s' % sucursal_codigo, nombre='Mantenimiento', capa_objetivo='SUCURSAL')
        # Regla GASTO_OPERATIVO "vacía" del mismo rubro (sin recibo propio del
        # mes): el real nativo de mantenimiento no debe exigirle un segundo
        # recibo para el mismo destino.
        regla_vacia = ReglaFuenteRubro.objects.create(
            rubro=rubro, tipo_fuente='GASTO_OPERATIVO', categoria_gasto=categoria,
            centro_costo=centro, filtros={'desde': '2026-10'})
        activo = Activo.objects.create(nombre='Activo %s' % sucursal_codigo, ubicacion=sucursal.nombre, sucursal=sucursal)
        return mes, sucursal, rubro, regla_equipo, regla_vacia, activo

    def test_ordenes_cerradas_respaldan_real_sin_duplicar_regla_vacia_ni_espejo_auto(self):
        from activos.models import OrdenMantenimiento
        from .services_rentabilidad_gastos import leer_gastos_mensuales

        mes, sucursal, rubro, regla_equipo, regla_vacia, activo = self._fixture()
        for i, fecha in enumerate((date(2026, 11, 5), date(2026, 11, 20))):
            OrdenMantenimiento.objects.create(
                activo_ref=activo, tipo='CORRECTIVO', prioridad='MEDIA', estatus='CERRADA',
                fecha_cierre=fecha, descripcion='orden%s' % i,
                costo_repuestos=Decimal('400.00'), costo_mano_obra=0, costo_otros=0)
        # Espejo AUTO ya consolidado (como en producción): no debe tomarse
        # como prueba por sí mismo, pero tampoco debe quedar pendiente si el
        # real nativo ya respalda el mismo rubro.
        linea_auto = LineaPresupuestoMensual.objects.create(
            rubro=rubro, periodo=mes, version='ORIGINAL',
            monto_real=Decimal('800.00'), fuente_real='AUTO:MANTENIMIENTO_EQUIPO')

        resultado = leer_gastos_mensuales(mes)
        filas = [f for f in resultado['filas'] if f['sucursal_id'] == sucursal.pk]
        self.assertEqual(len(filas), 1)
        fila = filas[0]
        self.assertEqual(
            (fila['origen'], fila['registro_id'], fila['monto_mensual'], fila['estado'], fila['familia']),
            ('MANTENIMIENTO_EQUIPO', regla_equipo.pk, Decimal('800.00'), 'COMPLETO', 'mantenimiento'))
        self.assertFalse(any(p['regla_id'] == regla_vacia.pk for p in resultado['pendientes']))
        self.assertFalse(any(p['registro_id'] == linea_auto.pk for p in resultado['pendientes']))

    def test_distribucion_sin_reparto_acreditado_no_suma_importe_completo(self):
        from activos.models import OrdenMantenimiento
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        mes, sucursal, _, regla, _, activo = self._fixture()
        regla.modo_asignacion = 'DISTRIBUCION'
        regla.filtros = {**regla.filtros, 'porcentaje': 35}
        regla.save()
        OrdenMantenimiento.objects.create(
            activo_ref=activo, tipo='CORRECTIVO', prioridad='MEDIA', estatus='CERRADA',
            fecha_cierre=mes, descripcion='Trabajo con reparto no acreditado',
            costo_otros=Decimal('1000.00'))
        resultado = leer_gastos_mensuales(mes)
        self.assertFalse(any(f['origen'] == 'MANTENIMIENTO_EQUIPO'
                             and f['sucursal_id'] == sucursal.pk for f in resultado['filas']))
        self.assertTrue(any(p['origen'] == 'REGLA_FUENTE' and p['regla_id'] == regla.pk
                            for p in resultado['pendientes']))

    def test_reparto_produccion_no_acreditado_conserva_pendiente_central(self):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        from .services_rentabilidad_mensual import costos_de_sucursal
        mes, sucursal, rubro, regla, _, _ = self._fixture(sucursal_codigo='MANT-PROD-PEND')
        produccion = AreaPresupuesto.objects.create(codigo='produccion', nombre='Producción pendiente')
        rubro.area = produccion
        rubro.save()
        regla.sucursal = sucursal
        regla.modo_asignacion = 'DISTRIBUCION'
        regla.save()
        resultado = leer_gastos_mensuales(mes)
        pendiente = next(p for p in resultado['pendientes'] if p['regla_id'] == regla.pk)
        self.assertEqual(pendiente['area'], 'produccion')
        self.assertIsNone(pendiente['sucursal_id'])
        corte = costos_de_sucursal(resultado, sucursal.pk)
        # Producción conserva el pendiente en su fuente; el adaptador de tienda
        # excluye áreas centrales de sus dos listas comerciales.
        self.assertFalse(any(p.get('regla_id') == regla.pk for p in corte['pendientes_globales']))
        self.assertFalse(any(p.get('regla_id') == regla.pk for p in corte['pendientes']))

    def test_mes_sin_ordenes_cerradas_conserva_pendientes(self):
        from .services_rentabilidad_gastos import leer_gastos_mensuales

        mes, sucursal, rubro, regla_equipo, regla_vacia, activo = self._fixture(sucursal_codigo='MANT-SIN')
        linea_auto = LineaPresupuestoMensual.objects.create(
            rubro=rubro, periodo=mes, version='ORIGINAL',
            monto_real=Decimal('0.00'), fuente_real='AUTO:MANTENIMIENTO_EQUIPO',
            metadata={'sin_datos_fuente': True})

        resultado = leer_gastos_mensuales(mes)
        self.assertFalse([f for f in resultado['filas'] if f['sucursal_id'] == sucursal.pk])
        self.assertIn(regla_vacia.pk, {p['regla_id'] for p in resultado['pendientes']})

    def test_orden_abierta_no_cuenta_como_real(self):
        from activos.models import OrdenMantenimiento
        from .services_rentabilidad_gastos import leer_gastos_mensuales

        mes, sucursal, rubro, regla_equipo, regla_vacia, activo = self._fixture(sucursal_codigo='MANT-ABIERTA')
        OrdenMantenimiento.objects.create(
            activo_ref=activo, tipo='CORRECTIVO', prioridad='MEDIA', estatus='EN_PROCESO',
            fecha_cierre=None, descripcion='orden abierta',
            costo_repuestos=Decimal('400.00'), costo_mano_obra=0, costo_otros=0)

        resultado = leer_gastos_mensuales(mes)
        self.assertFalse([f for f in resultado['filas'] if f['sucursal_id'] == sucursal.pk])
        self.assertIn(regla_vacia.pk, {p['regla_id'] for p in resultado['pendientes']})

    def test_area_produccion_no_asigna_sucursal(self):
        from activos.models import Activo, OrdenMantenimiento
        from .services_rentabilidad_gastos import leer_gastos_mensuales

        mes = date(2026, 11, 1)
        produccion = AreaPresupuesto.objects.create(codigo='produccion', nombre='Producción mant')
        rubro_prod = RubroPresupuesto.objects.create(
            area=produccion, concepto='Mantenimiento equipo/maquinaria', tipo='EGRESO')
        ReglaFuenteRubro.objects.create(
            rubro=rubro_prod, tipo_fuente=ReglaFuenteRubro.FUENTE_MANTENIMIENTO_EQUIPO,
            filtros={'ubicaciones_produccion': True, 'desde': '2026-06'})
        horno = Activo.objects.create(nombre='Horno mant', ubicacion='HORNOS')
        OrdenMantenimiento.objects.create(
            activo_ref=horno, tipo='CORRECTIVO', prioridad='MEDIA', estatus='CERRADA',
            fecha_cierre=date(2026, 11, 10), descripcion='orden horno',
            costo_repuestos=Decimal('500.00'), costo_mano_obra=0, costo_otros=0)

        resultado = leer_gastos_mensuales(mes)
        fila = next(f for f in resultado['filas'] if f['registro_id'] == rubro_prod.pk
                    or f['area'] == 'produccion')
        self.assertIsNone(fila['sucursal_id'])
        self.assertEqual(fila['monto_mensual'], Decimal('500.00'))

    def test_falla_cerrada_solo_estimado_no_cuenta_como_real(self):
        from datetime import datetime
        from django.contrib.auth import get_user_model
        from fallas.models import CategoriaFalla, ReporteFalla
        from .services_rentabilidad_gastos import leer_gastos_mensuales

        mes, sucursal, rubro, regla_equipo, regla_vacia, activo = self._fixture(sucursal_codigo='MANT-EST')
        categoria_falla = CategoriaFalla.objects.create(nombre='Refrigeración MANT-EST')
        usuario = get_user_model().objects.create_user('mant-est-usuario')
        falla = ReporteFalla.objects.create(
            sucursal=sucursal, categoria=categoria_falla, activo_relacionado=activo,
            titulo='Solo estimado', descripcion='Sin costo real capturado',
            estatus=ReporteFalla.ESTATUS_CERRADO, costo_estimado=Decimal('500.00'),
            reportado_por=usuario)
        ReporteFalla.objects.filter(pk=falla.pk).update(
            fecha_cierre=timezone.make_aware(datetime(2026, 11, 12, 12, 0)))

        resultado = leer_gastos_mensuales(mes)
        # El lector REAL excluye estimado sin costo_real: no se marca COMPLETO.
        self.assertFalse([f for f in resultado['filas'] if f['sucursal_id'] == sucursal.pk])
        self.assertIn(regla_vacia.pk, {p['regla_id'] for p in resultado['pendientes']})

    def test_orden_ya_capturada_por_external_key_no_se_duplica(self):
        from activos.models import OrdenMantenimiento
        from .services_rentabilidad_gastos import leer_gastos_mensuales

        mes, sucursal, rubro, regla_equipo, regla_vacia, activo = self._fixture(sucursal_codigo='MANT-CAP')
        orden_capturada = OrdenMantenimiento.objects.create(
            activo_ref=activo, tipo='CORRECTIVO', prioridad='MEDIA', estatus='CERRADA',
            fecha_cierre=date(2026, 11, 5), descripcion='orden ya capturada',
            costo_repuestos=Decimal('2900.00'), costo_mano_obra=0, costo_otros=0)
        orden_nueva = OrdenMantenimiento.objects.create(
            activo_ref=activo, tipo='CORRECTIVO', prioridad='MEDIA', estatus='CERRADA',
            fecha_cierre=date(2026, 11, 20), descripcion='orden nueva',
            costo_repuestos=Decimal('400.00'), costo_mano_obra=0, costo_otros=0)
        # El bucle de GastoOperativoMensual ya reconoció esta orden con su
        # propio recibo/CFDI, bajo la referencia canónica usada en producción.
        centro_ajeno = CentroCosto.objects.create(
            codigo='MANT-CAP-GASTO-C', nombre='Centro gasto capturado', tipo='COMPARTIDO')
        categoria_ajena = CategoriaGasto.objects.create(
            codigo='MANT-CAP-CAT', nombre='Mantenimiento capturado', capa_objetivo='SUCURSAL')
        GastoOperativoMensual.objects.create(
            periodo=mes, centro_costo=centro_ajeno, categoria_gasto=categoria_ajena,
            monto=Decimal('2900.00'),
            external_key='cierre_test_mantenimiento_fuentes_canonicas:orden:%s' % orden_capturada.pk)

        resultado = leer_gastos_mensuales(mes)
        fila = next(f for f in resultado['filas']
                    if f['sucursal_id'] == sucursal.pk and f['origen'] == 'MANTENIMIENTO_EQUIPO')
        # Sólo la orden NO capturada entra al real nativo; la ya capturada no se suma otra vez.
        self.assertEqual(fila['monto_mensual'], Decimal('400.00'))
        fuentes_ids = {f['id'] for f in fila['soporte']['fuentes']}
        self.assertEqual(fuentes_ids, {orden_nueva.pk})

    def test_varias_ordenes_con_cfdi_compartido_no_se_duplican(self):
        from activos.models import OrdenMantenimiento
        from mantenimiento.models import DocumentoFinancieroTrabajo
        from django.contrib.auth import get_user_model
        from .services_rentabilidad_gastos import leer_gastos_mensuales

        mes, sucursal, rubro, regla_equipo, regla_vacia, activo = self._fixture(sucursal_codigo='MANT-M2M')
        orden_a = OrdenMantenimiento.objects.create(
            activo_ref=activo, tipo='CORRECTIVO', prioridad='MEDIA', estatus='CERRADA',
            fecha_cierre=date(2026, 11, 3), descripcion='orden A factura compartida',
            costo_repuestos=Decimal('1000.00'), costo_mano_obra=0, costo_otros=0)
        orden_b = OrdenMantenimiento.objects.create(
            activo_ref=activo, tipo='CORRECTIVO', prioridad='MEDIA', estatus='CERRADA',
            fecha_cierre=date(2026, 11, 4), descripcion='orden B factura compartida',
            costo_repuestos=Decimal('1200.00'), costo_mano_obra=0, costo_otros=0)
        orden_c_no_compartida = OrdenMantenimiento.objects.create(
            activo_ref=activo, tipo='CORRECTIVO', prioridad='MEDIA', estatus='CERRADA',
            fecha_cierre=date(2026, 11, 22), descripcion='orden C distinta',
            costo_repuestos=Decimal('300.00'), costo_mano_obra=0, costo_otros=0)
        centro_ajeno = CentroCosto.objects.create(
            codigo='MANT-M2M-GASTO-C', nombre='Centro factura compartida', tipo='COMPARTIDO')
        categoria_ajena = CategoriaGasto.objects.create(
            codigo='MANT-M2M-CAT', nombre='Mantenimiento compartido', capa_objetivo='SUCURSAL')
        gasto_compartido = GastoOperativoMensual.objects.create(
            periodo=mes, centro_costo=centro_ajeno, categoria_gasto=categoria_ajena, monto=Decimal('2200.00'))
        usuario = get_user_model().objects.create_user('mant-m2m-usuario')
        for orden in (orden_a, orden_b):
            DocumentoFinancieroTrabajo.objects.create(
                tipo_trabajo='orden', trabajo_original_id=orden.pk, orden=orden, orden_original_id=orden.pk,
                tipo_documento='gasto', documento_original_id=gasto_compartido.pk,
                gasto=gasto_compartido, gasto_original_id=gasto_compartido.pk,
                motivo='Factura compartida ya capturada', evidencia='test',
                autor=usuario, autor_original_id=usuario.pk)

        resultado = leer_gastos_mensuales(mes)
        fila = next(f for f in resultado['filas']
                    if f['sucursal_id'] == sucursal.pk and f['origen'] == 'MANTENIMIENTO_EQUIPO')
        # Ni orden_a ni orden_b (ligadas a la MISMA factura) se vuelven a
        # sumar: sólo la orden distinta, no compartida, entra al real nativo.
        self.assertEqual(fila['monto_mensual'], Decimal('300.00'))
        self.assertEqual({f['id'] for f in fila['soporte']['fuentes']}, {orden_c_no_compartida.pk})

    def test_documento_solo_cfdi_ya_registrado_no_duplica_trabajo(self):
        from uuid import uuid4
        from activos.models import OrdenMantenimiento
        from mantenimiento.models import DocumentoFinancieroTrabajo
        from sat_client.models import CfdiDescargado
        from django.contrib.auth import get_user_model
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        mes, sucursal, _, _, regla_gasto, activo = self._fixture(sucursal_codigo='MANT-CFDI')
        orden = OrdenMantenimiento.objects.create(
            activo_ref=activo, tipo='CORRECTIVO', prioridad='MEDIA', estatus='CERRADA',
            fecha_cierre=mes, descripcion='Trabajo ya contenido en factura', costo_otros=100)
        cfdi = CfdiDescargado.objects.create(
            uuid=str(uuid4()).upper(), rfc_emisor='AAA010101AAA', rfc_receptor='BBB010101BBB',
            subtotal=100, total=100, tipo_comprobante='I', tipo_cfdi='recibido', fecha_emision=timezone.now())
        gasto = GastoOperativoMensual.objects.create(
            periodo=mes, centro_costo=regla_gasto.centro_costo,
            categoria_gasto=regla_gasto.categoria_gasto, monto=100, cfdi_soporte=cfdi)
        actor = get_user_model().objects.create_user('mant-cfdi-actor')
        DocumentoFinancieroTrabajo.objects.create(
            tipo_trabajo='orden', trabajo_original_id=orden.pk, orden=orden, orden_original_id=orden.pk,
            tipo_documento='cfdi', documento_original_id=cfdi.pk, cfdi=cfdi, cfdi_original_id=cfdi.pk,
            motivo='Mismo CFDI ya capturado', evidencia='test', autor=actor, autor_original_id=actor.pk)
        resultado = leer_gastos_mensuales(mes)
        filas = [f for f in resultado['filas'] if f['sucursal_id'] == sucursal.pk]
        self.assertEqual(sum(f['monto_mensual'] for f in filas), Decimal('100'))
        self.assertFalse(any(f['origen'] == 'MANTENIMIENTO_EQUIPO' for f in filas))
        self.assertTrue(any(f['origen'] == 'GASTO_OPERATIVO' and f['registro_id'] == gasto.pk for f in filas))

    def test_documento_con_estimado_o_cancelado_no_hace_desaparecer_costo_real(self):
        from activos.models import OrdenMantenimiento
        from mantenimiento.models import DocumentoFinancieroTrabajo
        from django.contrib.auth import get_user_model
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        actor = get_user_model().objects.create_user('mant-no-real-actor')
        for caso in ('estimado', 'cancelado'):
            with self.subTest(caso=caso):
                mes, sucursal, rubro, _, regla_gasto, activo = self._fixture(sucursal_codigo='MANT-' + caso)
                orden = OrdenMantenimiento.objects.create(
                    activo_ref=activo, tipo='CORRECTIVO', prioridad='MEDIA', estatus='CERRADA',
                    fecha_cierre=mes, descripcion='Costo real del trabajo', costo_otros=100)
                gasto = GastoOperativoMensual.objects.create(
                    periodo=mes, centro_costo=regla_gasto.centro_costo,
                    categoria_gasto=regla_gasto.categoria_gasto, monto=100, es_estimado=caso == 'estimado')
                if caso == 'cancelado':
                    ObligacionGasto.objects.create(
                        area=rubro.area, rubro=rubro, centro_costo=gasto.centro_costo,
                        categoria_gasto=gasto.categoria_gasto, concepto='Obligación cancelada',
                        periodo=mes, fecha_gasto=mes, fecha_vencimiento=mes,
                        monto_reconocido=100, gasto_operativo=gasto, estado='CANCELADO')
                DocumentoFinancieroTrabajo.objects.create(
                    tipo_trabajo='orden', trabajo_original_id=orden.pk, orden=orden, orden_original_id=orden.pk,
                    tipo_documento='gasto', documento_original_id=gasto.pk, gasto=gasto,
                    gasto_original_id=gasto.pk, motivo='Documento sin real vigente', evidencia='test',
                    autor=actor, autor_original_id=actor.pk)
                resultado = leer_gastos_mensuales(mes)
                filas = [f for f in resultado['filas'] if f['sucursal_id'] == sucursal.pk
                         and f['origen'] == 'MANTENIMIENTO_EQUIPO']
                self.assertEqual(sum(f['monto_mensual'] for f in filas), Decimal('100'))

    def test_exclusion_de_una_sucursal_no_afecta_a_otra(self):
        from activos.models import OrdenMantenimiento
        from .services_rentabilidad_gastos import leer_gastos_mensuales

        mes, sucursal_a, rubro_a, regla_equipo_a, regla_vacia_a, activo_a = self._fixture(sucursal_codigo='MANT-X-A')
        mes, sucursal_b, rubro_b, regla_equipo_b, regla_vacia_b, activo_b = self._fixture(sucursal_codigo='MANT-X-B')
        orden_capturada_a = OrdenMantenimiento.objects.create(
            activo_ref=activo_a, tipo='CORRECTIVO', prioridad='MEDIA', estatus='CERRADA',
            fecha_cierre=date(2026, 11, 5), descripcion='orden A ya capturada',
            costo_repuestos=Decimal('900.00'), costo_mano_obra=0, costo_otros=0)
        OrdenMantenimiento.objects.create(
            activo_ref=activo_b, tipo='CORRECTIVO', prioridad='MEDIA', estatus='CERRADA',
            fecha_cierre=date(2026, 11, 6), descripcion='orden B normal',
            costo_repuestos=Decimal('600.00'), costo_mano_obra=0, costo_otros=0)
        centro_ajeno = CentroCosto.objects.create(
            codigo='MANT-X-GASTO-C', nombre='Centro gasto A', tipo='COMPARTIDO')
        categoria_ajena = CategoriaGasto.objects.create(
            codigo='MANT-X-CAT', nombre='Mantenimiento A capturado', capa_objetivo='SUCURSAL')
        GastoOperativoMensual.objects.create(
            periodo=mes, centro_costo=centro_ajeno, categoria_gasto=categoria_ajena, monto=Decimal('900.00'),
            external_key='cierre_test_mantenimiento_fuentes_canonicas:orden:%s' % orden_capturada_a.pk)

        resultado = leer_gastos_mensuales(mes)
        self.assertFalse([f for f in resultado['filas']
                           if f['sucursal_id'] == sucursal_a.pk and f['origen'] == 'MANTENIMIENTO_EQUIPO'])
        fila_b = next(f for f in resultado['filas']
                      if f['sucursal_id'] == sucursal_b.pk and f['origen'] == 'MANTENIMIENTO_EQUIPO')
        self.assertEqual(fila_b['monto_mensual'], Decimal('600.00'))


class ObligacionRecurrenteNativaTests(TestCase):
    """Reproduce la forma real de las reglas OBLIGACION_GASTO de rentas
    (categoria_gasto=None, centro_costo=None, filtros sólo con ``desde``; el
    rubro identifica el contrato) y confirma que un real inequívoco del MISMO
    rubro/destino (vía ``ObligacionGasto.version_recurrente``) no exige una
    obligación adicional, aunque el real no tenga CFDI/archivo (PARCIAL) ni
    coincida su monto con el contrato plano."""

    def setUp(self):
        self.mes = date(2026, 11, 1)
        self.area = AreaPresupuesto.objects.create(codigo='gastos-venta', nombre='Venta renta nativa')
        self.sucursal = Sucursal.objects.create(codigo='RENTA-NAT', nombre='Sucursal renta nativa')
        self.centro = CentroCosto.objects.create(
            codigo='RENTA-NAT-C', nombre='Centro renta nativa', tipo='SUCURSAL_VENTA', sucursal=self.sucursal)
        self.rubro = RubroPresupuesto.objects.create(
            area=self.area, concepto='Arrendamiento local', sucursal=self.sucursal, tipo='EGRESO')
        self.categoria = CategoriaGasto.objects.create(
            codigo='RENTA-NAT', nombre='Renta', capa_objetivo='SUCURSAL')
        # Forma real de las reglas OBLI del lote: sin categoría ni centro
        # propios, sólo vigencia; el rubro identifica el contrato.
        self.regla = ReglaFuenteRubro.objects.create(
            rubro=self.rubro, tipo_fuente='OBLIGACION_GASTO', categoria_gasto=None,
            centro_costo=None, filtros={'desde': '2026-10'})
        self.recurrente = GastoRecurrente.objects.create(
            area=self.area, rubro=self.rubro, centro_costo=self.centro,
            categoria_gasto=self.categoria, concepto='Arrendamiento local')
        # El contrato plano (monto fijo) difiere del real variable a propósito.
        self.version = GastoRecurrenteVersion.objects.create(
            gasto_recurrente=self.recurrente, vigencia_inicio=date(2026, 1, 1),
            periodicidad_meses=1, monto=Decimal('4000.00'))

    def leer(self):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        return leer_gastos_mensuales(self.mes)

    def test_real_sin_cfdi_de_la_misma_version_no_exige_obligacion_doble(self):
        gasto = GastoOperativoMensual.objects.create(
            periodo=self.mes, centro_costo=self.centro, categoria_gasto=self.categoria,
            monto=Decimal('3960.00'))  # variable: no coincide con el monto plano del contrato
        ObligacionGasto.objects.create(
            origen='RECURRENTE', area=self.area, rubro=self.rubro, centro_costo=self.centro,
            categoria_gasto=self.categoria, concepto='Arrendamiento local', periodo=self.mes,
            fecha_gasto=self.mes, fecha_vencimiento=date(2026, 12, 1),
            monto_reconocido=Decimal('3960.00'), gasto_operativo=gasto,
            version_recurrente=self.version)

        resultado = self.leer()
        filas = [f for f in resultado['filas'] if f['sucursal_id'] == self.sucursal.pk]
        self.assertEqual(len(filas), 1)
        self.assertEqual((filas[0]['estado'], filas[0]['monto_mensual'], filas[0]['familia']),
                         ('PARCIAL', Decimal('3960.00'), 'renta'))
        self.assertFalse(any(p['origen'] == 'GASTO_RECURRENTE_VERSION' and p['registro_id'] == self.version.pk
                              for p in resultado['pendientes']))
        self.assertFalse(any(p['origen'] == 'REGLA_FUENTE' and p['regla_id'] == self.regla.pk
                              for p in resultado['pendientes']))

    def test_sin_real_vinculado_el_contrato_sigue_pendiente(self):
        # Control negativo: sin obligación/real enlazado, el mismo contrato
        # sigue exigiendo su obligación — no se exime por existir el mapeo.
        resultado = self.leer()
        self.assertTrue(any(p['origen'] == 'GASTO_RECURRENTE_VERSION' and p['registro_id'] == self.version.pk
                             for p in resultado['pendientes']))

    def test_otra_sucursal_con_contrato_propio_no_se_exime_por_la_primera(self):
        otra_sucursal = Sucursal.objects.create(codigo='RENTA-NAT-2', nombre='Otra sucursal renta nativa')
        otro_centro = CentroCosto.objects.create(
            codigo='RENTA-NAT-2-C', nombre='Centro otra', tipo='SUCURSAL_VENTA', sucursal=otra_sucursal)
        otro_rubro = RubroPresupuesto.objects.create(
            area=self.area, concepto='Arrendamiento local', sucursal=otra_sucursal, tipo='EGRESO')
        ReglaFuenteRubro.objects.create(
            rubro=otro_rubro, tipo_fuente='OBLIGACION_GASTO', categoria_gasto=None,
            centro_costo=None, filtros={'desde': '2026-10'})
        otro_recurrente = GastoRecurrente.objects.create(
            area=self.area, rubro=otro_rubro, centro_costo=otro_centro,
            categoria_gasto=self.categoria, concepto='Arrendamiento local')
        otra_version = GastoRecurrenteVersion.objects.create(
            gasto_recurrente=otro_recurrente, vigencia_inicio=date(2026, 1, 1),
            periodicidad_meses=1, monto=Decimal('4000.00'))
        gasto = GastoOperativoMensual.objects.create(
            periodo=self.mes, centro_costo=self.centro, categoria_gasto=self.categoria, monto=Decimal('3960.00'))
        ObligacionGasto.objects.create(
            origen='RECURRENTE', area=self.area, rubro=self.rubro, centro_costo=self.centro,
            categoria_gasto=self.categoria, concepto='Arrendamiento local', periodo=self.mes,
            fecha_gasto=self.mes, fecha_vencimiento=date(2026, 12, 1),
            monto_reconocido=Decimal('3960.00'), gasto_operativo=gasto, version_recurrente=self.version)

        resultado = self.leer()
        self.assertFalse(any(p['origen'] == 'GASTO_RECURRENTE_VERSION' and p['registro_id'] == self.version.pk
                              for p in resultado['pendientes']))
        self.assertTrue(any(p['origen'] == 'GASTO_RECURRENTE_VERSION' and p['registro_id'] == otra_version.pk
                             for p in resultado['pendientes']))


class ObligacionVaciaSinVinculoRealTests(TestCase):
    """Defecto real (hallado por revisión del coordinador): los gastos de
    renta capturados (CFDI 2710–2716) NO tienen ``ObligacionGasto`` ni
    ``version_recurrente`` — llegan por una regla GASTO_OPERATIVO corriente
    (categoría/centro). La regla OBLIGACION_GASTO del MISMO rubro, vacía
    (``categoria_gasto=None``, ``centro_costo=None``), no debe exigir un
    recibo adicional cuando ese rubro/área/sucursal ya tiene un real
    COMPLETO — ni aunque el importe real difiera del monto plano del
    contrato o no exista contrato alguno."""

    def setUp(self):
        self.mes = date(2026, 11, 1)
        self.area = AreaPresupuesto.objects.create(codigo='gastos-venta', nombre='Venta OBLI vacía')
        self.sucursal = Sucursal.objects.create(codigo='OBLI-VACIA', nombre='Sucursal OBLI vacía')
        self.centro = CentroCosto.objects.create(
            codigo='OBLI-VACIA-C', nombre='Centro OBLI vacía', tipo='SUCURSAL_VENTA', sucursal=self.sucursal)
        self.rubro = RubroPresupuesto.objects.create(
            area=self.area, concepto='Arrendamiento local', sucursal=self.sucursal, tipo='EGRESO')
        self.categoria = CategoriaGasto.objects.create(
            codigo='OBLI-VACIA-RENTA', nombre='Renta', capa_objetivo='SUCURSAL')
        self.regla_obligacion_vacia = ReglaFuenteRubro.objects.create(
            rubro=self.rubro, tipo_fuente='OBLIGACION_GASTO', categoria_gasto=None,
            centro_costo=None, filtros={'desde': '2026-10'})
        self.regla_gasto_operativo = ReglaFuenteRubro.objects.create(
            rubro=self.rubro, tipo_fuente='GASTO_OPERATIVO', categoria_gasto=self.categoria,
            centro_costo=self.centro, modo_asignacion='DISTRIBUCION', filtros={'desde': '2026-10'})

    def leer(self):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        return leer_gastos_mensuales(self.mes)

    def test_real_completo_sin_obligacion_no_exige_obli_vacia(self):
        from django.core.files.base import ContentFile
        from django.core.files.storage import default_storage
        archivo = default_storage.save('test/obli-vacia-real.txt', ContentFile(b'soporte'))
        self.addCleanup(default_storage.delete, archivo)
        GastoOperativoMensual.objects.create(
            periodo=self.mes, centro_costo=self.centro, categoria_gasto=self.categoria,
            monto=Decimal('4665.87'), archivo_soporte=archivo)  # sin ObligacionGasto

        resultado = self.leer()
        filas = [f for f in resultado['filas'] if f['sucursal_id'] == self.sucursal.pk]
        self.assertEqual(len(filas), 1)
        self.assertEqual((filas[0]['estado'], filas[0]['monto_mensual'], filas[0]['origen']),
                         ('COMPLETO', Decimal('4665.87'), 'GASTO_OPERATIVO'))
        self.assertFalse(any(p['origen'] == 'REGLA_FUENTE' and p['regla_id'] == self.regla_obligacion_vacia.pk
                              for p in resultado['pendientes']))

    def test_real_parcial_no_exime_la_obli_vacia(self):
        # Sin soporte (ni CFDI ni archivo): el real queda PARCIAL y el
        # faltante de soporte no se oculta exentando la regla OBLI.
        GastoOperativoMensual.objects.create(
            periodo=self.mes, centro_costo=self.centro, categoria_gasto=self.categoria,
            monto=Decimal('4665.87'))

        resultado = self.leer()
        filas = [f for f in resultado['filas'] if f['sucursal_id'] == self.sucursal.pk]
        self.assertEqual(filas[0]['estado'], 'PARCIAL')
        self.assertTrue(any(p['origen'] == 'REGLA_FUENTE' and p['regla_id'] == self.regla_obligacion_vacia.pk
                             for p in resultado['pendientes']))

    def test_otro_rubro_no_se_exime_por_este_real(self):
        otra_sucursal = Sucursal.objects.create(codigo='OBLI-VACIA-2', nombre='Otra sucursal OBLI vacía')
        otro_centro = CentroCosto.objects.create(
            codigo='OBLI-VACIA-2-C', nombre='Centro otra', tipo='SUCURSAL_VENTA', sucursal=otra_sucursal)
        otro_rubro = RubroPresupuesto.objects.create(
            area=self.area, concepto='Arrendamiento local', sucursal=otra_sucursal, tipo='EGRESO')
        otra_regla_obligacion_vacia = ReglaFuenteRubro.objects.create(
            rubro=otro_rubro, tipo_fuente='OBLIGACION_GASTO', categoria_gasto=None,
            centro_costo=None, filtros={'desde': '2026-10'})
        from django.core.files.base import ContentFile
        from django.core.files.storage import default_storage
        archivo = default_storage.save('test/obli-vacia-otro-rubro.txt', ContentFile(b'soporte'))
        self.addCleanup(default_storage.delete, archivo)
        GastoOperativoMensual.objects.create(
            periodo=self.mes, centro_costo=self.centro, categoria_gasto=self.categoria,
            monto=Decimal('4665.87'), archivo_soporte=archivo)

        resultado = self.leer()
        self.assertTrue(any(p['origen'] == 'REGLA_FUENTE' and p['regla_id'] == otra_regla_obligacion_vacia.pk
                             for p in resultado['pendientes']))


    def test_obligacion_con_categoria_propia_no_se_exime_por_otro_real(self):
        from django.core.files.base import ContentFile
        from django.core.files.storage import default_storage
        otra_categoria = CategoriaGasto.objects.create(
            codigo='TELEFONO_SUC', nombre='Telefonía propia', capa_objetivo='SUCURSAL')
        self.regla_obligacion_vacia.categoria_gasto = otra_categoria
        self.regla_obligacion_vacia.centro_costo = self.centro
        self.regla_obligacion_vacia.save()
        archivo = default_storage.save('test/obli-otra-categoria.txt', ContentFile(b'soporte'))
        self.addCleanup(default_storage.delete, archivo)
        GastoOperativoMensual.objects.create(
            periodo=self.mes, centro_costo=self.centro, categoria_gasto=self.categoria,
            monto=Decimal('4665.87'), archivo_soporte=archivo)
        resultado = self.leer()
        self.assertTrue(any(p['origen'] == 'REGLA_FUENTE'
                            and p['regla_id'] == self.regla_obligacion_vacia.pk
                            for p in resultado['pendientes']))


class ObligacionVaciaConVersionNativaSinReglaTests(TestCase):
    """Reproduce rentas2710–2715: el real tiene CFDI, no está enlazado a
    ``ObligacionGasto`` y ninguna regla GASTO_OPERATIVO coincide en su
    categoría/centro (``regla_id`` sale ``None``). El único vínculo es el
    contrato recurrente nativo inequívoco (``GastoRecurrenteVersion`` único
    para esa categoría/centro). La regla OBLIGACION_GASTO vacía del MISMO
    rubro (``categoria_gasto=None``, ``centro_costo=None``) debe considerarse
    satisfecha, aunque el importe del CFDI difiera del monto plano del
    contrato — sin comparar nombre ni importe."""

    def setUp(self):
        self.mes = date(2026, 11, 1)
        self.area = AreaPresupuesto.objects.create(codigo='gastos-venta', nombre='Venta renta CFDI nativa')
        self.sucursal = Sucursal.objects.create(codigo='RENTA-CFDI-NAT', nombre='Sucursal renta CFDI nativa')
        self.centro = CentroCosto.objects.create(
            codigo='RENTA-CFDI-NAT-C', nombre='Centro renta CFDI nativa', tipo='SUCURSAL_VENTA', sucursal=self.sucursal)
        self.rubro = RubroPresupuesto.objects.create(
            area=self.area, concepto='Arrendamiento local', sucursal=self.sucursal, tipo='EGRESO')
        self.categoria = CategoriaGasto.objects.create(
            codigo='RENTA', nombre='Renta', capa_objetivo='SUCURSAL')
        self.regla_obligacion_vacia = ReglaFuenteRubro.objects.create(
            rubro=self.rubro, tipo_fuente='OBLIGACION_GASTO', categoria_gasto=None,
            centro_costo=None, filtros={'desde': '2026-10'})
        self.recurrente = GastoRecurrente.objects.create(
            area=self.area, rubro=self.rubro, centro_costo=self.centro,
            categoria_gasto=self.categoria, concepto='Arrendamiento local')
        # Contrato plano (monto fijo); el CFDI real difiere a propósito.
        self.version = GastoRecurrenteVersion.objects.create(
            gasto_recurrente=self.recurrente, vigencia_inicio=date(2026, 1, 1),
            periodicidad_meses=1, monto=Decimal('4000.00'))

    def leer(self):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        return leer_gastos_mensuales(self.mes)

    def _gasto_con_cfdi(self, *, centro=None, categoria=None, monto, rfc_receptor='GEF211230KR2'):
        from uuid import uuid4
        from sat_client.models import CfdiDescargado
        folio = str(uuid4()).upper()
        rfc_emisor = 'AAA010101AAA'
        xml = (f'<Comprobante xmlns="http://www.sat.gob.mx/cfd/4" TipoDeComprobante="I" Moneda="MXN" '
               f'SubTotal="{monto}" Total="{monto}">'
               f'<Emisor Rfc="{rfc_emisor}"/><Receptor Rfc="{rfc_receptor}"/>'
               f'<Complemento><TimbreFiscalDigital xmlns="http://www.sat.gob.mx/TimbreFiscalDigital" '
               f'UUID="{folio}"/></Complemento></Comprobante>')
        cfdi = CfdiDescargado.objects.create(
            uuid=folio, rfc_emisor=rfc_emisor, rfc_receptor=rfc_receptor, subtotal=monto, total=monto,
            tipo_comprobante='I', tipo_cfdi='recibido', fecha_emision=timezone.now(), xml_raw=xml)
        return GastoOperativoMensual.objects.create(
            periodo=self.mes, centro_costo=centro or self.centro, categoria_gasto=categoria or self.categoria,
            monto=monto, cfdi_soporte=cfdi)

    def test_real_con_cfdi_y_version_nativa_unica_exime_obligacion_vacia(self):
        # Monto CFDI distinto al contrato plano ($4000.00): no se compara importe.
        self._gasto_con_cfdi(monto=Decimal('4665.87'))

        resultado = self.leer()
        filas = [f for f in resultado['filas'] if f['sucursal_id'] == self.sucursal.pk]
        self.assertEqual(len(filas), 1)
        self.assertEqual((filas[0]['estado'], filas[0]['regla_id'], filas[0]['version_recurrente_id']),
                         ('COMPLETO', None, self.version.pk))
        self.assertFalse(any(p['origen'] == 'REGLA_FUENTE' and p['regla_id'] == self.regla_obligacion_vacia.pk
                              for p in resultado['pendientes']))

    def test_sin_real_el_contrato_sigue_pendiente(self):
        # Control: sin el real nativo enlazado, la regla OBLI sigue exigiendo.
        resultado = self.leer()
        self.assertTrue(any(p['origen'] == 'REGLA_FUENTE' and p['regla_id'] == self.regla_obligacion_vacia.pk
                             for p in resultado['pendientes']))

    def test_dos_contratos_aplicables_no_exime_obligacion_vacia(self):
        # Negativo: una segunda versión vigente para la MISMA categoría/centro
        # vuelve ambiguo el contrato (``contratos`` ya no es único); no se
        # amplía la equivalencia con un vínculo ambiguo.
        otro_rubro = RubroPresupuesto.objects.create(
            area=self.area, concepto='Otro concepto', sucursal=self.sucursal, tipo='EGRESO')
        otro_recurrente = GastoRecurrente.objects.create(
            area=self.area, rubro=otro_rubro, centro_costo=self.centro,
            categoria_gasto=self.categoria, concepto='Otro concepto')
        GastoRecurrenteVersion.objects.create(
            gasto_recurrente=otro_recurrente, vigencia_inicio=date(2026, 1, 1),
            periodicidad_meses=1, monto=Decimal('500.00'))
        self._gasto_con_cfdi(monto=Decimal('4665.87'))

        resultado = self.leer()
        self.assertTrue(any(p['origen'] == 'REGLA_FUENTE' and p['regla_id'] == self.regla_obligacion_vacia.pk
                             for p in resultado['pendientes']))

    def test_otro_rubro_no_se_exime_por_el_contrato_de_este(self):
        # Negativo: destino incompatible. El real de ESTE rubro no exime la
        # regla OBLI vacía de OTRO rubro, aunque comparta familia/concepto.
        otra_sucursal = Sucursal.objects.create(codigo='RENTA-CFDI-NAT-2', nombre='Otra sucursal CFDI nativa')
        otro_centro = CentroCosto.objects.create(
            codigo='RENTA-CFDI-NAT-2-C', nombre='Centro otra', tipo='SUCURSAL_VENTA', sucursal=otra_sucursal)
        otro_rubro = RubroPresupuesto.objects.create(
            area=self.area, concepto='Arrendamiento local', sucursal=otra_sucursal, tipo='EGRESO')
        otra_regla_obligacion_vacia = ReglaFuenteRubro.objects.create(
            rubro=otro_rubro, tipo_fuente='OBLIGACION_GASTO', categoria_gasto=None,
            centro_costo=None, filtros={'desde': '2026-10'})
        self._gasto_con_cfdi(monto=Decimal('4665.87'))

        resultado = self.leer()
        self.assertFalse(any(p['origen'] == 'REGLA_FUENTE' and p['regla_id'] == self.regla_obligacion_vacia.pk
                              for p in resultado['pendientes']))
        self.assertTrue(any(p['origen'] == 'REGLA_FUENTE' and p['regla_id'] == otra_regla_obligacion_vacia.pk
                             for p in resultado['pendientes']))

    def test_regla_con_categoria_propia_no_se_exime_por_version_nativa(self):
        # Negativo: una regla OBLIGACION_GASTO con categoría/centro propios
        # (no vacía) no se exime por este mecanismo, aunque coincida el rubro.
        self.regla_obligacion_vacia.categoria_gasto = self.categoria
        self.regla_obligacion_vacia.centro_costo = self.centro
        self.regla_obligacion_vacia.save()
        self._gasto_con_cfdi(monto=Decimal('4665.87'))

        resultado = self.leer()
        self.assertTrue(any(p['origen'] == 'REGLA_FUENTE' and p['regla_id'] == self.regla_obligacion_vacia.pk
                             for p in resultado['pendientes']))

    def test_real_parcial_no_exime_obligacion_vacia(self):
        # Negativo: sin CFDI ni archivo el real queda PARCIAL; no exime.
        GastoOperativoMensual.objects.create(
            periodo=self.mes, centro_costo=self.centro, categoria_gasto=self.categoria,
            monto=Decimal('4665.87'))

        resultado = self.leer()
        filas = [f for f in resultado['filas'] if f['sucursal_id'] == self.sucursal.pk]
        self.assertEqual(filas[0]['estado'], 'PARCIAL')
        self.assertTrue(any(p['origen'] == 'REGLA_FUENTE' and p['regla_id'] == self.regla_obligacion_vacia.pk
                             for p in resultado['pendientes']))

    def test_contrato_con_area_distinta_del_rubro_no_exime(self):
        # Negativo: misma sucursal/rubro, pero el contrato (``GastoRecurrente.area``)
        # tiene un área distinta de ``RubroPresupuesto.area``. El real queda
        # COMPLETO con su soporte intacto, pero el destino que identifica (área
        # del contrato) no coincide con el área del rubro que exige la
        # regla OBLI vacía; no se amplía la equivalencia.
        otra_area = AreaPresupuesto.objects.create(codigo='administracion-area-x', nombre='Área distinta')
        otra_categoria = CategoriaGasto.objects.create(
            codigo='RENTA-AREA-X', nombre='Renta área distinta', capa_objetivo='SUCURSAL',
            metadata={'familia': 'renta'})
        otro_recurrente = GastoRecurrente.objects.create(
            area=otra_area, rubro=self.rubro, centro_costo=self.centro,
            categoria_gasto=otra_categoria, concepto='Arrendamiento local')
        GastoRecurrenteVersion.objects.create(
            gasto_recurrente=otro_recurrente, vigencia_inicio=date(2026, 1, 1),
            periodicidad_meses=1, monto=Decimal('4000.00'))
        self._gasto_con_cfdi(categoria=otra_categoria, monto=Decimal('4665.87'))

        resultado = self.leer()
        self.assertTrue(any(p['origen'] == 'REGLA_FUENTE' and p['regla_id'] == self.regla_obligacion_vacia.pk
                             for p in resultado['pendientes']))

    def test_otra_familia_con_version_unica_no_se_exime(self):
        # Negativo: el alcance es sólo familia "renta" (los seis enlaces de
        # este cambio); un servicio de OTRA familia con contrato único y sin
        # obligación/regla sigue pendiente. ``codigo='TELEFONO_SUC'`` está en
        # ``FAMILIA_CODIGO``: la familia se reconoce sin ambigüedad.
        sucursal = Sucursal.objects.create(codigo='TEL-CFDI-NAT', nombre='Sucursal teléfono CFDI nativa')
        centro = CentroCosto.objects.create(
            codigo='TEL-CFDI-NAT-C', nombre='Centro teléfono CFDI nativa', tipo='SUCURSAL_VENTA', sucursal=sucursal)
        rubro = RubroPresupuesto.objects.create(
            area=self.area, concepto='Teléfono e internet', sucursal=sucursal, tipo='EGRESO')
        categoria = CategoriaGasto.objects.create(
            codigo='TELEFONO_SUC', nombre='Teléfono', capa_objetivo='SUCURSAL')
        regla_obligacion_vacia_tel = ReglaFuenteRubro.objects.create(
            rubro=rubro, tipo_fuente='OBLIGACION_GASTO', categoria_gasto=None,
            centro_costo=None, filtros={'desde': '2026-10'})
        recurrente = GastoRecurrente.objects.create(
            area=self.area, rubro=rubro, centro_costo=centro,
            categoria_gasto=categoria, concepto='Teléfono e internet')
        GastoRecurrenteVersion.objects.create(
            gasto_recurrente=recurrente, vigencia_inicio=date(2026, 1, 1),
            periodicidad_meses=1, monto=Decimal('500.00'))
        self._gasto_con_cfdi(centro=centro, categoria=categoria, monto=Decimal('538.40'))

        resultado = self.leer()
        self.assertTrue(any(p['origen'] == 'REGLA_FUENTE' and p['regla_id'] == regla_obligacion_vacia_tel.pk
                             for p in resultado['pendientes']))


class AlceExclusionDocumentadaTests(TestCase):
    """Exclusión de servicio ALCE ya aprobada (DG) y acreditada contra
    ``core.AuditLog`` — contrato mínimo en ``RubroPresupuesto.metadata``,
    nunca por nombre/motivo en texto libre. Sólo exime cuando la factura
    GLOBAL ALCE del PROPIO periodo ya fue validada y coincide exactamente
    con los IDs/UUID/hash de la prueba auditada."""

    mes = date(2026, 10, 1)

    def leer(self):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        return leer_gastos_mensuales(self.mes)

    def _factura_global(self, *, suffix='A'):
        import hashlib
        from uuid import uuid4
        from sat_client.models import CfdiDescargado
        from .services_reparto_alce import ALCE_RFC
        from .tests_reparto_alce import _xml
        folio = str(uuid4()).upper()
        receptor = 'AAA010101AAA'
        xml = _xml('2130').replace(
            '</Comprobante>',
            f'<Receptor Rfc="{receptor}"/><Complemento>'
            f'<TimbreFiscalDigital xmlns="http://www.sat.gob.mx/TimbreFiscalDigital" UUID="{folio}"/>'
            '</Complemento></Comprobante>')
        cfdi = CfdiDescargado.objects.create(
            uuid=folio, rfc_emisor=ALCE_RFC, rfc_receptor=receptor, subtotal=400, total=464,
            tipo_comprobante='I', tipo_cfdi='recibido', fecha_emision=timezone.now(), xml_raw=xml)
        centro = CentroCosto.objects.create(codigo='ALCE-EXCL-C-%s' % suffix, nombre='ALCE', tipo='COMPARTIDO')
        categoria = CategoriaGasto.objects.create(
            codigo='ALCE-EXCL-CAT-%s' % suffix, nombre='ALCE', capa_objetivo='SUCURSAL')
        # ``asignaciones_alce`` exige el código de área EXACTO 'administracion'
        # para cuentas administrativas (2130/2416); una sola vez por test.
        admin_area, _ = AreaPresupuesto.objects.get_or_create(
            codigo='administracion', defaults={'nombre': 'Administración ALCE'})
        rubro_admin = RubroPresupuesto.objects.create(
            area=admin_area, concepto='Servicio de monitoreo de alarmas y seguridad', tipo='EGRESO')
        ReglaFuenteRubro.objects.create(
            rubro=rubro_admin, modo_asignacion='DISTRIBUCION', tipo_fuente='GASTO_OPERATIVO',
            centro_costo=centro, categoria_gasto=categoria,
            filtros={'desde': '2026-10', 'cuenta_alce': '2130'})
        gasto = GastoOperativoMensual.objects.create(
            periodo=self.mes, centro_costo=centro, categoria_gasto=categoria, monto=464, cfdi_soporte=cfdi)
        xml_sha256 = hashlib.sha256(xml.encode('utf-8')).hexdigest()
        return {'gasto_operativo_id': gasto.pk, 'cfdi_id': cfdi.pk, 'cfdi_uuid': folio, 'xml_sha256': xml_sha256}

    def _exclusion_fixture(self, *, suffix='TUNEL'):
        area = AreaPresupuesto.objects.create(codigo='gastos-venta-%s' % suffix, nombre='Venta %s' % suffix)
        sucursal = Sucursal.objects.create(codigo='ALCE-EXCL-%s' % suffix, nombre='Sucursal %s' % suffix)
        centro = CentroCosto.objects.create(
            codigo='ALCE-EXCL-%s-C' % suffix, nombre='Centro %s' % suffix, tipo='SUCURSAL_VENTA', sucursal=sucursal)
        rubro = RubroPresupuesto.objects.create(
            area=area, concepto='Servicio de monitoreo de alarmas y seguridad', sucursal=sucursal, tipo='EGRESO')
        categoria = CategoriaGasto.objects.create(
            codigo='ALARMAS_SUC-%s' % suffix, nombre='Alarmas', capa_objetivo='SUCURSAL')
        regla_obli = ReglaFuenteRubro.objects.create(
            rubro=rubro, tipo_fuente='OBLIGACION_GASTO', categoria_gasto=None, centro_costo=None,
            filtros={'desde': '2026-10'})
        recurrente = GastoRecurrente.objects.create(
            area=area, rubro=rubro, centro_costo=centro, categoria_gasto=categoria,
            concepto='Servicio de monitoreo de alarmas y seguridad')
        version = GastoRecurrenteVersion.objects.create(
            gasto_recurrente=recurrente, vigencia_inicio=date(2026, 1, 1),
            periodicidad_meses=1, monto=Decimal('489.78'))
        return sucursal, rubro, regla_obli, version

    def _marcar_exclusion(self, rubro, *, periodos, estado='SIN_SERVICIO', rubro_id=None,
                           model='reportes.RubroPresupuesto', object_id=None, action='UPDATE'):
        from core.models import AuditLog
        audit = AuditLog.objects.create(
            action=action, model=model, object_id=object_id if object_id is not None else str(rubro.pk),
            payload={'alce_exclusion_documentada': {
                'estado': estado, 'rubro_id': rubro_id if rubro_id is not None else rubro.pk,
                'periodos': periodos, 'motivo': 'Prueba sintética de exclusión ALCE.',
            }, 'authority_ref': {'artifact': 'test', 'sha256': 'x', 'field': 'x', 'value': ['x']}})
        rubro.metadata = {**(rubro.metadata or {}), 'alce_exclusion_documentada': {'audit_id': audit.pk}}
        rubro.save(update_fields=['metadata'])
        return audit

    def test_exclusion_valida_suprime_pendientes_sin_economico(self):
        factura = self._factura_global()
        sucursal, rubro, regla_obli, version = self._exclusion_fixture()
        audit = self._marcar_exclusion(rubro, periodos={'2026-10': factura})

        resultado = self.leer()
        self.assertFalse(any(f['sucursal_id'] == sucursal.pk for f in resultado['filas']))
        self.assertFalse(any(p['origen'] == 'GASTO_RECURRENTE_VERSION' and p['registro_id'] == version.pk
                              for p in resultado['pendientes']))
        self.assertFalse(any(p['origen'] == 'REGLA_FUENTE' and p['regla_id'] == regla_obli.pk
                              for p in resultado['pendientes']))
        ausencia = next(a for a in resultado['ausencias_documentadas'] if a['sucursal_id'] == sucursal.pk)
        self.assertEqual(ausencia['origen'], 'ALCE_EXCLUSION_DOCUMENTADA')
        self.assertEqual(ausencia['audit_id'], audit.pk)
        self.assertEqual(ausencia['referencia_cfdi'], factura['cfdi_uuid'])
        self.assertEqual(ausencia['familia'], 'alarmas')
        # Cobertura del consumidor mensual: sólo cubre la familia del propio
        # rubro, sin marcar completo con pendientes genuinos de otra familia.
        from .services_rentabilidad_mensual import costos_de_sucursal
        resultado['sucursales_centrales'] = set()
        resumen = costos_de_sucursal(resultado, sucursal.pk)
        self.assertNotIn('alarmas', resumen['familias_faltantes'])
        self.assertIn('alarmas', resumen['familias_cubiertas'])
        self.assertEqual(resumen['total'], Decimal('0'))
        self.assertIn('telefono', resumen['familias_faltantes'])
        self.assertFalse(resumen['completo'])

    def test_decision_alce_no_exime_otra_familia_del_mismo_rubro(self):
        factura = self._factura_global()
        sucursal, rubro, regla, version = self._exclusion_fixture()
        rubro.metadata = {'familia': 'telefono'}
        self._marcar_exclusion(rubro, periodos={'2026-10': factura})
        resultado = self.leer()
        self.assertFalse(any(a['sucursal_id'] == sucursal.pk
                             for a in resultado.get('ausencias_documentadas', [])))
        self.assertTrue(any(p['origen'] == 'GASTO_RECURRENTE_VERSION'
                            and p['registro_id'] == version.pk for p in resultado['pendientes']))

    def test_audit_id_malformado_conserva_pendiente_sin_error_sql(self):
        self._factura_global()
        _, rubro, _, version = self._exclusion_fixture()
        for valor in [10**100, True, -1, '1', [], {}]:
            with self.subTest(audit_id=valor):
                rubro.metadata = {'alce_exclusion_documentada': {'audit_id': valor}}
                rubro.save(update_fields=['metadata'])
                resultado = self.leer()
                self.assertTrue(any(p['origen'] == 'GASTO_RECURRENTE_VERSION'
                                    and p['registro_id'] == version.pk for p in resultado['pendientes']))

    def test_rubro_id_alterado_en_payload_no_exime(self):
        factura = self._factura_global(suffix='B')
        sucursal, rubro, regla_obli, version = self._exclusion_fixture(suffix='TUNEL-B')
        self._marcar_exclusion(rubro, periodos={'2026-10': factura}, rubro_id=rubro.pk + 999999)

        resultado = self.leer()
        self.assertTrue(any(p['origen'] == 'GASTO_RECURRENTE_VERSION' and p['registro_id'] == version.pk
                             for p in resultado['pendientes']))

    def test_estado_alterado_no_exime(self):
        factura = self._factura_global(suffix='C')
        sucursal, rubro, regla_obli, version = self._exclusion_fixture(suffix='TUNEL-C')
        self._marcar_exclusion(rubro, periodos={'2026-10': factura}, estado='OTRO')

        resultado = self.leer()
        self.assertTrue(any(p['origen'] == 'GASTO_RECURRENTE_VERSION' and p['registro_id'] == version.pk
                             for p in resultado['pendientes']))

    def test_uuid_alterado_no_exime(self):
        factura = self._factura_global(suffix='D')
        factura_alterada = {**factura, 'cfdi_uuid': 'UUID-DISTINTO-NO-COINCIDE'}
        sucursal, rubro, regla_obli, version = self._exclusion_fixture(suffix='TUNEL-D')
        self._marcar_exclusion(rubro, periodos={'2026-10': factura_alterada})

        resultado = self.leer()
        self.assertTrue(any(p['origen'] == 'GASTO_RECURRENTE_VERSION' and p['registro_id'] == version.pk
                             for p in resultado['pendientes']))

    def test_hash_alterado_no_exime(self):
        factura = self._factura_global(suffix='E')
        factura_alterada = {**factura, 'xml_sha256': 'x' * 64}
        sucursal, rubro, regla_obli, version = self._exclusion_fixture(suffix='TUNEL-E')
        self._marcar_exclusion(rubro, periodos={'2026-10': factura_alterada})

        resultado = self.leer()
        self.assertTrue(any(p['origen'] == 'GASTO_RECURRENTE_VERSION' and p['registro_id'] == version.pk
                             for p in resultado['pendientes']))

    def test_model_object_id_action_alterados_no_eximen(self):
        factura = self._factura_global(suffix='F')
        casos = (('M', dict(model='reportes.OtroModelo')), ('O', dict(object_id='999999')),
                 ('C', dict(action='CREATE')))
        for etiqueta, kwargs in casos:
            with self.subTest(kwargs=kwargs):
                sucursal_i, rubro_i, regla_obli_i, version_i = self._exclusion_fixture(suffix='TUNEL-F%s' % etiqueta)
                self._marcar_exclusion(rubro_i, periodos={'2026-10': factura}, **kwargs)
                resultado = self.leer()
                self.assertTrue(any(p['origen'] == 'GASTO_RECURRENTE_VERSION' and p['registro_id'] == version_i.pk
                                     for p in resultado['pendientes']))

    def test_mes_sin_prueba_en_payload_mantiene_pendiente(self):
        factura = self._factura_global(suffix='G')
        sucursal, rubro, regla_obli, version = self._exclusion_fixture(suffix='TUNEL-G')
        # El payload sólo documenta noviembre; octubre (el mes leído) no tiene prueba.
        self._marcar_exclusion(rubro, periodos={'2026-11': factura})

        resultado = self.leer()
        self.assertTrue(any(p['origen'] == 'GASTO_RECURRENTE_VERSION' and p['registro_id'] == version.pk
                             for p in resultado['pendientes']))

    def test_sin_factura_global_validada_del_mes_mantiene_pendiente(self):
        # Prueba auditada correcta, pero este mes no hay ninguna factura
        # global ALCE validada: no hay nada contra qué cotejarla.
        sucursal, rubro, regla_obli, version = self._exclusion_fixture(suffix='TUNEL-H')
        self._marcar_exclusion(rubro, periodos={'2026-10': {
            'gasto_operativo_id': 1, 'cfdi_id': 1, 'cfdi_uuid': 'X', 'xml_sha256': 'y' * 64}})

        resultado = self.leer()
        self.assertTrue(any(p['origen'] == 'GASTO_RECURRENTE_VERSION' and p['registro_id'] == version.pk
                             for p in resultado['pendientes']))

    def test_audit_inexistente_mantiene_pendiente(self):
        sucursal, rubro, regla_obli, version = self._exclusion_fixture(suffix='TUNEL-I')
        self._factura_global(suffix='I')
        rubro.metadata = {**(rubro.metadata or {}), 'alce_exclusion_documentada': {'audit_id': 999999999}}
        rubro.save(update_fields=['metadata'])

        resultado = self.leer()
        self.assertTrue(any(p['origen'] == 'GASTO_RECURRENTE_VERSION' and p['registro_id'] == version.pk
                             for p in resultado['pendientes']))

    def test_otra_sucursal_sin_prueba_no_se_exime(self):
        factura = self._factura_global(suffix='J')
        sucursal, rubro, regla_obli, version = self._exclusion_fixture(suffix='TUNEL-J')
        self._marcar_exclusion(rubro, periodos={'2026-10': factura})
        otra_sucursal, otro_rubro, otra_regla_obli, otra_version = self._exclusion_fixture(suffix='SINALOA-J')
        # Sin metadata de exclusión propia: el rubro de otra sucursal sigue pendiente.

        resultado = self.leer()
        self.assertFalse(any(p['registro_id'] == version.pk for p in resultado['pendientes']))
        self.assertTrue(any(p['origen'] == 'GASTO_RECURRENTE_VERSION' and p['registro_id'] == otra_version.pk
                             for p in resultado['pendientes']))

    def test_cuenta_facturada_mantiene_real_y_no_oculta_telefono(self):
        # La cuenta de Sinaloa SÍ se facturó en la factura global: su real se
        # conserva y la ausencia de otra sucursal no lo afecta ni oculta un
        # faltante genuino de otra familia (teléfono).
        from uuid import uuid4
        from sat_client.models import CfdiDescargado
        from .services_reparto_alce import ALCE_RFC
        from .tests_reparto_alce import _xml

        folio = str(uuid4()).upper()
        receptor = 'AAA010101AAA'
        xml = _xml('2130', '2496').replace(
            '</Comprobante>',
            f'<Receptor Rfc="{receptor}"/><Complemento>'
            f'<TimbreFiscalDigital xmlns="http://www.sat.gob.mx/TimbreFiscalDigital" UUID="{folio}"/>'
            '</Complemento></Comprobante>')
        cfdi = CfdiDescargado.objects.create(
            uuid=folio, rfc_emisor=ALCE_RFC, rfc_receptor=receptor, subtotal=800, total=928,
            tipo_comprobante='I', tipo_cfdi='recibido', fecha_emision=timezone.now(), xml_raw=xml)
        centro = CentroCosto.objects.create(codigo='ALCE-EXCL-C-K', nombre='ALCE', tipo='COMPARTIDO')
        categoria = CategoriaGasto.objects.create(codigo='ALCE-EXCL-CAT-K', nombre='ALCE', capa_objetivo='SUCURSAL')
        # ``asignaciones_alce`` exige los códigos de área EXACTOS
        # 'administracion' / 'gastos-venta'.
        admin_area, _ = AreaPresupuesto.objects.get_or_create(
            codigo='administracion', defaults={'nombre': 'Administración ALCE'})
        ventas_area, _ = AreaPresupuesto.objects.get_or_create(
            codigo='gastos-venta', defaults={'nombre': 'Venta ALCE'})
        rubro_admin = RubroPresupuesto.objects.create(
            area=admin_area, concepto='Servicio de monitoreo de alarmas y seguridad', tipo='EGRESO')
        sinaloa = Sucursal.objects.create(codigo='ALCE-EXCL-SINALOA-K', nombre='Sinaloa K')
        rubro_sinaloa = RubroPresupuesto.objects.create(
            area=ventas_area, concepto='Servicio de monitoreo de alarmas y seguridad',
            sucursal=sinaloa, tipo='EGRESO')
        ReglaFuenteRubro.objects.create(
            rubro=rubro_admin, modo_asignacion='DISTRIBUCION', tipo_fuente='GASTO_OPERATIVO',
            centro_costo=centro, categoria_gasto=categoria,
            filtros={'desde': '2026-10', 'cuenta_alce': '2130'})
        ReglaFuenteRubro.objects.create(
            rubro=rubro_sinaloa, modo_asignacion='DISTRIBUCION', tipo_fuente='GASTO_OPERATIVO',
            centro_costo=centro, categoria_gasto=categoria,
            filtros={'desde': '2026-10', 'cuenta_alce': '2496'})
        gasto = GastoOperativoMensual.objects.create(
            periodo=self.mes, centro_costo=centro, categoria_gasto=categoria, monto=928, cfdi_soporte=cfdi)
        # Teléfono: faltante genuino de otra familia que no debe ocultarse.
        centro_sinaloa_venta = CentroCosto.objects.create(
            codigo='ALCE-EXCL-SINALOA-K-C', nombre='Sinaloa venta K', tipo='SUCURSAL_VENTA', sucursal=sinaloa)
        categoria_tel = CategoriaGasto.objects.create(
            codigo='ALCE-EXCL-TEL-K', nombre='Teléfono', capa_objetivo='SUCURSAL')
        rubro_tel = RubroPresupuesto.objects.create(
            area=ventas_area, concepto='Teléfono e internet', sucursal=sinaloa, tipo='EGRESO')
        ReglaFuenteRubro.objects.create(
            rubro=rubro_tel, tipo_fuente='GASTO_OPERATIVO', categoria_gasto=categoria_tel,
            centro_costo=centro_sinaloa_venta, filtros={'desde': '2026-10'})

        sucursal, rubro, regla_obli, version = self._exclusion_fixture(suffix='TUNEL-K')
        factura = {'gasto_operativo_id': gasto.pk, 'cfdi_id': cfdi.pk, 'cfdi_uuid': folio,
                   'xml_sha256': __import__('hashlib').sha256(xml.encode('utf-8')).hexdigest()}
        self._marcar_exclusion(rubro, periodos={'2026-10': factura})

        resultado = self.leer()
        fila_sinaloa = next(f for f in resultado['filas'] if f['sucursal_id'] == sinaloa.pk)
        self.assertEqual((fila_sinaloa['estado'], fila_sinaloa['monto_mensual']), ('COMPLETO', Decimal('464')))
        self.assertTrue(any(p['origen'] == 'REGLA_FUENTE' and p['regla_id'] == ReglaFuenteRubro.objects.get(
            rubro=rubro_tel).pk for p in resultado['pendientes']))
        # La exclusión de Túnel sí se acredita con esta misma factura.
        self.assertFalse(any(p['registro_id'] == version.pk for p in resultado['pendientes']))
