from datetime import date
from decimal import Decimal

from django.contrib.auth import get_user_model
from django.db import connection
from django.test import TestCase
from django.test.utils import CaptureQueriesContext

from .models import AreaPresupuesto, LineaPresupuestoMensual, RubroPresupuesto
from .services_estado_resultados import leer_estado_resultados
from .views_presupuesto_real import _er_fila, _er_resta, _er_suma


class EstadoResultadosCoberturaTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.area = AreaPresupuesto.objects.create(codigo="administracion", nombre="Administración")
        cls.user = get_user_model().objects.create_superuser("cobertura_dg", "cobertura@test.mx", "test")

    def linea(self, monto, fuente="AUTO:LEGADO", mes=2):
        rubro = RubroPresupuesto.objects.create(area=self.area, concepto="Renta", tipo="EGRESO")
        return LineaPresupuestoMensual.objects.create(
            rubro=rubro, periodo=date(2027, mes, 1), monto_presupuesto=100,
            monto_real=monto, fuente_real=fuente,
        )

    def leer(self):
        return leer_estado_resultados(2027, "ORIGINAL")

    def ingreso(self, mes, monto):
        area, _ = AreaPresupuesto.objects.get_or_create(codigo="resultados", defaults={"nombre": "Resultados"})
        rubro = RubroPresupuesto.objects.create(area=area, concepto="Ingresos", tipo="INGRESO")
        return LineaPresupuestoMensual.objects.create(
            rubro=rubro, periodo=date(2027, mes, 1), monto_presupuesto=1000,
            monto_real=monto, fuente_real="AUTO:LEGADO",
        )

    def pantalla(self):
        self.client.force_login(self.user)
        return self.client.get("/reportes/estado-resultados/?year=2027")

    def test_fuente_sin_monto_no_confirma_cero(self):
        self.linea(None)
        buckets, detalle, _ = self.leer()
        for bucket in (buckets["administracion"], detalle[("administracion", "Renta")]):
            self.assertFalse(bucket[2]["con_real"])
            self.assertEqual(bucket[2]["pendientes"], 1)
            self.assertIsNone(_er_fila("Renta", bucket)["meses"][1]["real"])

    def test_cero_documentado_es_real(self):
        self.linea(Decimal("0"))
        buckets, _, _ = self.leer()
        self.assertTrue(buckets["administracion"][2]["con_real"])
        self.assertEqual(buckets["administracion"][2]["pendientes"], 0)
        self.assertEqual(_er_fila("Renta", buckets["administracion"])["anual_real"], Decimal("0"))

    def test_monto_sin_fuente_queda_fuera_del_real_documentado(self):
        self.linea(Decimal("90"), fuente="  ")
        buckets, _, _ = self.leer()
        self.assertFalse(buckets["administracion"][2]["con_real"])
        self.assertEqual(buckets["administracion"][2]["pendientes"], 0)
        self.assertEqual(buckets["administracion"][2]["sin_fuente"], 1)
        self.assertIsNone(_er_fila("Renta", buckets["administracion"])["meses"][1]["real"])

    def test_sin_fuente_no_invalida_fondo_documentado_y_expone_cobertura(self):
        self.ingreso(2, Decimal("1000"))
        self.linea(Decimal("90"))
        self.linea(Decimal("999"), fuente="")
        response = self.pantalla()
        fila = next(f for f in response.context["filas"] if f["label"] == "Administración")
        self.assertEqual(fila["anual_real"], Decimal("90"))
        self.assertEqual(fila["sin_fuente"], 1)
        self.assertEqual(fila["meses"][1]["sin_fuente"], 1)
        self.assertContains(response, "1 sin fuente")

    def test_mezcla_conserva_subtotal_sin_publicarlo_completo(self):
        self.linea(Decimal("90"))
        self.linea(None)
        buckets, detalle, _ = self.leer()
        for bucket in (buckets["administracion"], detalle[("administracion", "Renta")]):
            self.assertEqual(bucket[2]["real"], Decimal("90"))
            self.assertTrue(bucket[2]["con_real"])
            fila = _er_fila("Renta", bucket)
            self.assertIsNone(fila["meses"][1]["real"])
            self.assertIsNone(fila["meses"][1]["var"])
            self.assertEqual(fila["meses"][1]["real_parcial"], Decimal("90"))
            self.assertIsNone(fila["anual_real"])
            self.assertIsNone(fila["anual_var"])
        suma = _er_suma(buckets["administracion"], buckets["produccion"])
        self.assertEqual(suma[2]["pendientes"], 1)
        ingresos = buckets["ingresos"]
        ingresos[2].update(real=Decimal("1000"), con_real=True)
        utilidad = _er_fila("Utilidad", _er_resta(ingresos, suma))
        self.assertIsNone(utilidad["meses"][1]["real"])
        self.assertIsNone(utilidad["anual_real"])

    def test_lectura_no_escribe(self):
        self.linea(None)
        before = list(LineaPresupuestoMensual.objects.values())
        with CaptureQueriesContext(connection) as queries:
            buckets, detalle, lineas = self.leer()
            list(lineas)
        self.assertFalse([q for q in queries if q["sql"].split()[0].upper() in {"INSERT", "UPDATE", "DELETE"}])
        self.assertEqual(list(LineaPresupuestoMensual.objects.values()), before)

    def test_utilidad_acumula_meses_con_ingresos_sin_incluir_presupuesto_futuro(self):
        self.linea(Decimal("90"))
        self.linea(None, mes=3)
        buckets, _, _ = self.leer()
        buckets["ingresos"][2].update(real=Decimal("1000"), con_real=True)
        fila = _er_fila("Utilidad", _er_resta(buckets["ingresos"], buckets["administracion"]), hasta_mes=2)
        self.assertEqual(fila["anual_real"], Decimal("910"))
        self.assertIsNone(fila["meses"][2]["real"])

    def test_ingreso_futuro_pendiente_no_invalida_cohorte_documentada(self):
        self.ingreso(1, Decimal("1000"))
        self.ingreso(2, None)
        self.linea(Decimal("90"), mes=1)
        self.linea(None, mes=2)
        response = self.pantalla()
        filas = {f["label"]: f for f in response.context["filas"]}
        self.assertEqual(filas["Resultado final"]["anual_real"], Decimal("910"))
        self.assertEqual(filas["Administración"]["anual_real"], Decimal("90"))
        self.assertEqual(filas["Administración"]["anual_ppto"], Decimal("200"))
        self.assertIsNone(filas["Administración"]["anual_var"])
        self.assertEqual(filas["Administración"]["meses"][1]["pendientes"], 1)
        conceptos = {f["label"]: f for b in response.context["desglose"] for f in b["conceptos"]}
        self.assertEqual(conceptos["Renta"]["anual_real"], Decimal("90"))
        self.assertEqual(response.context["hasta_mes_real"], 1)
        self.assertContains(response, "Acumulado real hasta")
        self.assertContains(response, "presupuesto de 12 meses")

    def test_hueco_intermedio_de_ingresos_bloquea_anual(self):
        self.ingreso(1, Decimal("1000"))
        self.ingreso(2, None)
        self.ingreso(3, Decimal("1000"))
        response = self.pantalla()
        self.assertIsNone(response.context["kpis"]["ingresos_real"])
        self.assertIsNone(response.context["kpis"]["resultado_final_real"])
        self.assertEqual(response.context["hasta_mes_real"], 3)

    def test_egreso_pendiente_sin_ingreso_del_mes_bloquea_utilidad_dentro_corte(self):
        self.ingreso(1, Decimal("1000"))
        self.ingreso(3, Decimal("1000"))
        self.linea(None, mes=2)
        response = self.pantalla()
        filas = {f["label"]: f for f in response.context["filas"]}
        self.assertIsNone(filas["Administración"]["anual_real"])
        self.assertIsNone(filas["Utilidad operativa"]["anual_real"])
        self.assertIsNone(filas["Resultado final"]["anual_real"])
        self.assertEqual(filas["Utilidad operativa"]["meses"][1]["pendientes"], 1)
        self.assertIsNone(response.context["kpis"]["utilidad_operativa_real"])
        self.assertIsNone(response.context["kpis"]["resultado_final_real"])
        self.assertIsNone(response.context["kpis"]["margen_operativo_pct"])
        self.assertEqual(response.context["hasta_mes_real"], 3)
