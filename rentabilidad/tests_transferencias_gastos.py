from datetime import date
from decimal import Decimal
from types import SimpleNamespace

from django.test import SimpleTestCase

from .services_transferencias_gastos import _valorar_limpieza, acreditar_limpieza_en_cierre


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
