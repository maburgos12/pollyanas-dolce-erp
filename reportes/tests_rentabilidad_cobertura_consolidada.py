"""Cobertura consolidada oct/nov: el desglose real supera al contrato plano y un
centro central no exige las familias minoristas. Fixtures sintéticos, sin tocar
datos de producción ni usar nombres/IDs fijos."""
from datetime import date
from decimal import Decimal

from django.core.files.base import ContentFile
from django.core.files.storage import default_storage
from django.test import SimpleTestCase, TestCase

from core.models import Sucursal
from .models import (AreaPresupuesto, CategoriaGasto, CentroCosto,
                     GastoOperativoMensual, GastoRecurrente,
                     GastoRecurrenteVersion, ReglaFuenteRubro, RubroPresupuesto)
from .services_rentabilidad_gastos import leer_gastos_mensuales
from .services_rentabilidad_mensual import REQUERIDAS, _sucursales_centrales, costos_de_sucursal


class CoberturaConsolidadaTests(TestCase):
    mes = date(2026, 10, 1)

    @classmethod
    def setUpTestData(cls):
        cls.area = AreaPresupuesto.objects.create(codigo="gastos-venta", nombre="Ventas")
        cls.alarmas = CategoriaGasto.objects.create(
            codigo="ALARMAS_SUC", nombre="Alarmas", capa_objetivo="SUCURSAL")
        # A y B son tiendas (centro de venta); el centro de distribución es central.
        cls.tienda_a = Sucursal.objects.create(codigo="A", nombre="Tienda A")
        cls.tienda_b = Sucursal.objects.create(codigo="B", nombre="Tienda B")
        cls.cedis = Sucursal.objects.create(codigo="CEN", nombre="Centro de distribucion")
        cls.centro_a = CentroCosto.objects.create(
            codigo="CA", nombre="A", tipo=CentroCosto.TIPO_SUCURSAL, sucursal=cls.tienda_a)
        CentroCosto.objects.create(
            codigo="CB", nombre="B", tipo=CentroCosto.TIPO_SUCURSAL, sucursal=cls.tienda_b)
        CentroCosto.objects.create(
            codigo="CCEN", nombre="Central", tipo=CentroCosto.TIPO_CEDIS, sucursal=cls.cedis)
        # La factura global (desglose por cuenta) vive en un centro compartido; el
        # contrato plano, en otro. Así el real no queda ligado a la versión y sólo
        # lo cubre la equivalencia por rubro/categoría del desglose.
        cls.centro_alce = CentroCosto.objects.create(
            codigo="CALCE", nombre="Desglose", tipo=CentroCosto.TIPO_CORPORATIVO)
        cls.centro_contrato = CentroCosto.objects.create(
            codigo="CCON", nombre="Contrato", tipo=CentroCosto.TIPO_CORPORATIVO)

    def _rubro(self, sucursal, concepto="Monitoreo de alarma"):
        return RubroPresupuesto.objects.create(
            area=self.area, concepto=concepto, tipo="EGRESO", sucursal=sucursal)

    def _real_desglosado(self, rubro, categoria=None):
        """Gasto real COMPLETO repartido a ``rubro`` vía regla (como el ALCE)."""
        ruta = default_storage.save("test/desglose-%s.txt" % rubro.pk, ContentFile(b"soporte"))
        self.addCleanup(default_storage.delete, ruta)
        ReglaFuenteRubro.objects.create(
            rubro=rubro, tipo_fuente="GASTO_OPERATIVO", categoria_gasto=categoria or self.alarmas,
            centro_costo=self.centro_alce, modo_asignacion="DISTRIBUCION",
            filtros={"desde": "2026-10", "porcentaje": 100})
        return GastoOperativoMensual.objects.create(
            periodo=self.mes, centro_costo=self.centro_alce,
            categoria_gasto=categoria or self.alarmas, monto=Decimal("464.00"), archivo_soporte=ruta)

    def _contrato(self, rubro, categoria=None):
        recurrente = GastoRecurrente.objects.create(
            area=self.area, rubro=rubro, centro_costo=self.centro_contrato,
            categoria_gasto=categoria or self.alarmas, concepto=rubro.concepto)
        return GastoRecurrenteVersion.objects.create(
            gasto_recurrente=recurrente, vigencia_inicio=self.mes, monto=Decimal("489.78"))

    def _versiones_pendientes(self, resultado):
        return {f["registro_id"] for f in resultado["pendientes"]
                if f["origen"] == "GASTO_RECURRENTE_VERSION"}

    def test_desglose_real_supera_contrato_plano_sin_recibo(self):
        rubro_a = self._rubro(self.tienda_a)
        self._real_desglosado(rubro_a)              # A: cubierta por el desglose real
        version_a = self._contrato(rubro_a)
        version_b = self._contrato(self._rubro(self.tienda_b))  # B: excluida, sin real

        resultado = leer_gastos_mensuales(self.mes)
        reales_a = [f for f in resultado["filas"] if f["sucursal_id"] == self.tienda_a.pk]
        self.assertEqual([(f["familia"], f["estado"]) for f in reales_a], [("alarmas", "COMPLETO")])
        pendientes = self._versiones_pendientes(resultado)
        self.assertNotIn(version_a.pk, pendientes)   # contrato plano superado
        self.assertIn(version_b.pk, pendientes)      # sucursal excluida sigue exigible
        resumen_a = costos_de_sucursal(resultado, self.tienda_a.pk)
        self.assertNotIn("alarmas", {p["familia"] for p in resumen_a["pendientes"]})
        self.assertNotIn("alarmas", resumen_a["familias_faltantes"])

    def test_otro_servicio_del_mismo_rubro_no_se_cubre(self):
        # El real de alarmas no debe silenciar un contrato de OTRO servicio
        # aunque comparta el mismo rubro: la categoría distingue el servicio.
        rubro = self._rubro(self.tienda_a)
        self._real_desglosado(rubro)  # alarmas, COMPLETO, sobre `rubro`
        telefono = CategoriaGasto.objects.create(
            codigo="TELEFONO_SUC", nombre="Telefono", capa_objetivo="SUCURSAL")
        version_tel = self._contrato(rubro, categoria=telefono)  # mismo rubro
        resultado = leer_gastos_mensuales(self.mes)
        self.assertIn(version_tel.pk, self._versiones_pendientes(resultado))

    def test_build_gastos_panel_no_pierde_costo_central_y_cobertura_tienda(self):
        # Consumidor real: omitir el central de la tabla por tienda no debe
        # perder su costo real (área central con monto significativo) ni
        # alterar la cobertura minorista correcta de la tienda.
        from rentabilidad.views_rentabilidad import _build_gastos_panel
        central_monto = Decimal("58000.00")
        filas = [{
            "sucursal_id": self.cedis.pk, "area": "gastos-venta", "familia": "otros",
            "monto_mensual": central_monto, "estado": "COMPLETO", "soporte": {},
        }]
        for familia in REQUERIDAS:
            filas.append({
                "sucursal_id": self.tienda_a.pk, "area": "gastos-venta", "familia": familia,
                "monto_mensual": Decimal("1000.00"), "estado": "COMPLETO", "soporte": {},
            })
        resultado = {"filas": filas, "pendientes": [], "ciclos_facturacion": [],
                     "sucursales_centrales": _sucursales_centrales()}
        panel = _build_gastos_panel(resultado, [self.tienda_a.pk, self.cedis.pk])

        tienda_total = Decimal("1000.00") * len(REQUERIDAS)
        self.assertEqual(panel["total"], central_monto + tienda_total)  # costo central no se pierde
        self.assertEqual(panel["registros"], 1 + len(REQUERIDAS))
        self.assertEqual(
            {f["centro_costo__sucursal__nombre"] for f in panel["por_sucursal"]},
            {self.tienda_a.nombre},
        )  # el central no aparece como fila de tienda
        tienda_row = panel["por_sucursal"][0]
        self.assertTrue(tienda_row["completo"])
        self.assertEqual(tienda_row["cobertura_pct"], 100)
        otros = next(c for c in panel["por_categoria"] if c["categoria_gasto__codigo"] == "otros")
        self.assertEqual(otros["total"], central_monto)  # costo central preservado por categoría
        self.assertTrue(panel["completo"])  # la cobertura minorista no depende del central

    def test_centro_central_no_exige_familias_minoristas(self):
        # El catálogo de centrales viaja como metadato del resultado (el que
        # entrega `leer_costos_mensuales`); `costos_de_sucursal` no lo consulta.
        resultado = {"filas": [], "pendientes": [], "ciclos_facturacion": [],
                     "sucursales_centrales": _sucursales_centrales()}
        central = costos_de_sucursal(resultado, self.cedis.pk)
        self.assertFalse(central["es_comercial"])
        self.assertEqual(central["familias_faltantes"], [])
        self.assertEqual(central["cobertura_pct"], 100)
        self.assertEqual([p for p in central["pendientes"] if p["origen"] == "COBERTURA"], [])

    def test_tienda_sin_fuente_no_pasa_a_completo(self):
        resultado = {"filas": [], "pendientes": [], "ciclos_facturacion": [],
                     "sucursales_centrales": _sucursales_centrales()}
        tienda = costos_de_sucursal(resultado, self.tienda_a.pk)
        self.assertTrue(tienda["es_comercial"])
        self.assertEqual(set(tienda["familias_faltantes"]), REQUERIDAS)
        self.assertFalse(tienda["completo"])


class CostosDeSucursalPurezaTests(SimpleTestCase):
    """Reproduce el contrato que rompió el CI: consumidores como
    `services_costeo_etapas.calcular_etapas` llaman a `costos_de_sucursal` con
    un `resultado` sintético dentro de un `SimpleTestCase` (sin BD). El
    adaptador debe seguir siendo puro aunque falte el metadato de centrales.
    """

    def test_sin_metadato_de_centrales_no_consulta_bd_y_es_conservador(self):
        resultado = {"filas": [], "pendientes": []}  # sin 'sucursales_centrales'
        resumen = costos_de_sucursal(resultado, 999999)  # sucursal inexistente; no debe tocar BD
        self.assertTrue(resumen["es_comercial"])
        self.assertEqual(set(resumen["familias_faltantes"]), REQUERIDAS)

    def test_con_metadato_explicito_respeta_centrales_sin_consultar(self):
        resultado = {"filas": [], "pendientes": [], "sucursales_centrales": {42}}
        self.assertFalse(costos_de_sucursal(resultado, 42)["es_comercial"])
        self.assertTrue(costos_de_sucursal(resultado, 7)["es_comercial"])
