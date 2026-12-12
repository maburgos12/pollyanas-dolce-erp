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

    def _real_desglosado_parcial(self, rubro, categoria=None):
        """Mismo real repartido, pero sin soporte: estado PARCIAL."""
        ReglaFuenteRubro.objects.create(
            rubro=rubro, tipo_fuente="GASTO_OPERATIVO", categoria_gasto=categoria or self.alarmas,
            centro_costo=self.centro_alce, modo_asignacion="DISTRIBUCION",
            filtros={"desde": "2026-10", "porcentaje": 100})
        return GastoOperativoMensual.objects.create(
            periodo=self.mes, centro_costo=self.centro_alce,
            categoria_gasto=categoria or self.alarmas, monto=Decimal("464.00"))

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
        # Previsto: el real sustituye el previsto de A sin duplicar, pero el
        # previsto de B sigue visible — distintos destinos no se ocultan entre sí.
        previstos_a = [p for p in resultado["previstos"] if p["sucursal_id"] == self.tienda_a.pk]
        previstos_b = [p for p in resultado["previstos"] if p["sucursal_id"] == self.tienda_b.pk]
        self.assertEqual(previstos_a, [])
        self.assertEqual(len(previstos_b), 1)
        self.assertEqual(previstos_b[0]["monto_previsto"], version_b.monto)
        self.assertEqual(previstos_b[0]["familia"], "alarmas")

    def test_real_parcial_sustituye_previsto_sin_ocultar_otro_destino(self):
        rubro_a = self._rubro(self.tienda_a)
        self._real_desglosado_parcial(rubro_a)       # A: real sin soporte -> PARCIAL
        version_a = self._contrato(rubro_a)
        version_b = self._contrato(self._rubro(self.tienda_b))

        resultado = leer_gastos_mensuales(self.mes)
        reales_a = [f for f in resultado["filas"] if f["sucursal_id"] == self.tienda_a.pk]
        self.assertEqual([(f["familia"], f["estado"]) for f in reales_a], [("alarmas", "PARCIAL")])
        previstos_a = [p for p in resultado["previstos"] if p["sucursal_id"] == self.tienda_a.pk]
        previstos_b = [p for p in resultado["previstos"] if p["sucursal_id"] == self.tienda_b.pk]
        self.assertEqual(previstos_a, [])    # el real PARCIAL ya sustituye el previsto de su destino
        self.assertEqual(len(previstos_b), 1)  # distinto destino sigue visible
        # El pendiente documental se conserva: el real no acredita soporte.
        pendientes = self._versiones_pendientes(resultado)
        self.assertIn(version_a.pk, pendientes)
        self.assertIn(version_b.pk, pendientes)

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

    def test_panel_muestra_previsto_de_sucursal_sin_ventas_ni_real_en_el_mes(self):
        # `registros_del_mes` excluye sucursales sin ventas ni real del mes
        # (p. ej. un mes futuro); su previsto (contrato vigente) debe seguir
        # visible en el panel sin inventar ventas ni costos reales para ella.
        from rentabilidad.views_rentabilidad import _build_gastos_panel
        solo_previsto = Sucursal.objects.create(codigo="SOLO-PREV", nombre="Solo previsto")
        resultado = {
            "filas": [], "pendientes": [], "ciclos_facturacion": [],
            "previstos": [{"sucursal_id": solo_previsto.pk, "area": "gastos-venta", "familia": "renta",
                           "concepto": "Renta solo previsto", "monto_previsto": Decimal("511.56")}],
        }
        # `solo_previsto` NO está en sucursal_ids: así la excluiría registros_del_mes.
        panel = _build_gastos_panel(resultado, [self.tienda_a.pk])
        self.assertEqual(panel["total"], Decimal("0"))
        self.assertEqual(panel["registros"], 0)
        # No se inventa una fila financiera/de cobertura para la sucursal sin
        # ventas ni real; sólo aparece en la lectura de previstos.
        self.assertNotIn(
            "Solo previsto",
            [row["centro_costo__sucursal__nombre"] for row in panel["por_sucursal"]],
        )
        self.assertEqual(panel["total_previsto"], Decimal("511.56"))
        self.assertEqual([p["sucursal_nombre"] for p in panel["previstos"]], ["Solo previsto"])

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

    def test_previstos_ausentes_no_rompen_el_adaptador_puro(self):
        resultado = {"filas": [], "pendientes": []}
        resumen = costos_de_sucursal(resultado, 999999)
        self.assertEqual(resumen["previstos"], [])
        self.assertEqual(resumen["total_previsto"], Decimal("0"))

    def test_ausencia_documentada_cubre_familia_sin_fila_ni_pendiente(self):
        # Evidencia nativa de "sin cargo/no aplica" (p. ej. ALCE sin cuenta):
        # cubre la familia para cobertura sin generar fila económica ni
        # importe $0, y sin ocultar otra familia genuinamente faltante.
        resultado = {
            "filas": [], "pendientes": [], "sucursales_centrales": set(),
            "ausencias_documentadas": [{
                "sucursal_id": 1, "area": "gastos-venta", "familia": "alarmas",
                "concepto": "Monitoreo de alarma", "origen": "ALCE_SIN_CARGO",
                "registro_id": 55, "referencia_cfdi": "UUID-CFDI-55", "cuenta_alce": "2496",
                "detalle": "Cuenta ALCE sin cargo en la factura global validada del periodo.",
            }],
        }
        resumen = costos_de_sucursal(resultado, 1)
        self.assertNotIn("alarmas", resumen["familias_faltantes"])
        self.assertIn("alarmas", resumen["familias_cubiertas"])
        self.assertEqual([p for p in resumen["pendientes"] if p["familia"] == "alarmas"], [])
        self.assertEqual(resumen["total"], Decimal("0"))  # sin fila económica ni importe $0
        self.assertEqual(resumen["filas"], [])
        self.assertEqual(resumen["ausencias_documentadas"][0]["referencia_cfdi"], "UUID-CFDI-55")
        # Otra familia genuinamente faltante sigue exigida: la ausencia no
        # oculta comprobantes verdaderamente faltantes de otro servicio.
        self.assertIn("telefono", resumen["familias_faltantes"])

    def test_ausencia_documentada_de_otra_sucursal_no_exime_esta(self):
        resultado = {
            "filas": [], "pendientes": [], "sucursales_centrales": set(),
            "ausencias_documentadas": [{
                "sucursal_id": 2, "area": "gastos-venta", "familia": "alarmas",
                "concepto": "Monitoreo de alarma", "origen": "ALCE_SIN_CARGO", "registro_id": 55,
            }],
        }
        resumen = costos_de_sucursal(resultado, 1)
        self.assertIn("alarmas", resumen["familias_faltantes"])

    def test_previstos_se_filtran_por_sucursal_y_no_se_suman_al_confirmado(self):
        resultado = {
            "filas": [], "pendientes": [],
            "previstos": [
                {"sucursal_id": 1, "area": "gastos-venta", "familia": "renta",
                 "concepto": "Renta local 1", "monto_previsto": Decimal("1000.00")},
                {"sucursal_id": 2, "area": "gastos-venta", "familia": "renta",
                 "concepto": "Renta local 2", "monto_previsto": Decimal("2000.00")},
            ],
        }
        resumen = costos_de_sucursal(resultado, 1)
        self.assertEqual(resumen["total_previsto"], Decimal("1000.00"))
        self.assertEqual([p["concepto"] for p in resumen["previstos"]], ["Renta local 1"])
        self.assertEqual(resumen["total"], Decimal("0"))  # previsto nunca es confirmado


class CedisLegadoTests(TestCase):
    """PR#1927 no reconocía CEDIS porque su centro de costo quedó tipado
    ``SUCURSAL_VENTA`` por legado (``SUC_CEDIS``). La identidad canónica es
    ``core.Sucursal.codigo == "CEDIS"``, no el tipo de ese centro ni su ID."""

    def test_centro_legado_sucursal_venta_con_codigo_cedis_es_central(self):
        # "CEDIS" ya existe como identidad canónica seedeada por migración
        # (core 0007); se reutiliza en vez de duplicarla.
        cedis, _ = Sucursal.objects.get_or_create(codigo="CEDIS", defaults={"nombre": "Centro de distribución"})
        CentroCosto.objects.create(
            codigo="SUC_CEDIS", nombre="CEDIS (legado)", tipo=CentroCosto.TIPO_SUCURSAL, sucursal=cedis)
        self.assertIn(cedis.pk, _sucursales_centrales())

    def test_tienda_comercial_normal_no_se_vuelve_central(self):
        tienda = Sucursal.objects.create(codigo="TND-NORMAL", nombre="Tienda normal")
        CentroCosto.objects.create(
            codigo="C-TND-NORMAL", nombre="Tienda", tipo=CentroCosto.TIPO_SUCURSAL, sucursal=tienda)
        self.assertNotIn(tienda.pk, _sucursales_centrales())

    def test_costos_de_cedis_se_conservan_pese_a_ser_central(self):
        # "CEDIS" ya existe como identidad canónica seedeada por migración
        # (core 0007); se reutiliza en vez de duplicarla.
        cedis, _ = Sucursal.objects.get_or_create(codigo="CEDIS", defaults={"nombre": "Centro de distribución"})
        CentroCosto.objects.create(
            codigo="SUC_CEDIS", nombre="CEDIS (legado)", tipo=CentroCosto.TIPO_SUCURSAL, sucursal=cedis)
        resultado = {
            "filas": [{"sucursal_id": cedis.pk, "area": "gastos-venta", "familia": "otros",
                       "monto_mensual": Decimal("500.00"), "estado": "COMPLETO", "soporte": {}}],
            "pendientes": [], "ciclos_facturacion": [],
            "sucursales_centrales": _sucursales_centrales(),
        }
        resumen = costos_de_sucursal(resultado, cedis.pk)
        self.assertFalse(resumen["es_comercial"])
        self.assertEqual(resumen["total"], Decimal("500.00"))  # costo CEDIS conservado
        self.assertEqual(resumen["familias_faltantes"], [])    # sin exigir familias de piso de venta
