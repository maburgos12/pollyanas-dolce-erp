from datetime import date
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import patch

from django.test import SimpleTestCase

from .services_transferencias_gastos import (
    CONCEPTO_EMPAQUE_MATRIZ, _valorar_limpieza, acreditar_limpieza_en_cierre,
    leer_empaque_matriz_recibido,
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
            clave="gastos-venta", area="gastos-venta", concepto="Artículos para aseo y limpieza",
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
