from datetime import date
from decimal import Decimal
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from core.models import Sucursal

from .agente_rentabilidad import diagnostico_vigente
from .models_rentabilidad import SucursalRentabilidad


class DiagnosticoVigenteTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.periodo = date(2026, 10, 1)
        cls.sucursal = Sucursal.objects.create(codigo="T-MAT", nombre="Matriz")
        cls.legado = "Rentabilidad insostenible del 33.79%, muy por debajo de 15%."
        cls.rent = SucursalRentabilidad.objects.create(
            periodo=cls.periodo, sucursal=cls.sucursal,
            diagnostico_ia=cls.legado, recomendaciones_ia=["Recomendación obsoleta"],
        )
        cls.usuario = get_user_model().objects.create_superuser(
            username="auditoria-diagnostico", password="solo-pruebas",
        )

    def hidratar(self, rent, _fuente=None):
        rent.ventas_brutas = Decimal("1117652.49")
        rent.costo_materia_prima = Decimal("503333.31")
        rent.renta = Decimal("240723.16")
        rent.central_registrado = Decimal("800552.39")
        rent.resultado_integral_pendiente = True
        rent.costos_pendientes = []
        rent.gastos_mensuales = {"completo": True, "cobertura_pct": 100}
        rent._fuente_gastos_completa = True
        rent.calcular_estado()

    def test_excedente_y_margen_operativo_sin_comparar_con_objetivo_neto(self):
        self.hidratar(self.rent)
        with self.assertNumQueries(0):
            resultado = diagnostico_vigente(self.rent)
        texto = resultado["diagnostico"]
        self.assertIn("54.97%", texto)
        self.assertIn("$373,596.02 (33.43% de ventas netas)", texto)
        self.assertIn("Las ventas lo superan por $679,696.38", texto)
        self.assertIn("a nivel empresa suman $800,552.39", texto)
        self.assertNotIn("15%", texto)
        self.assertNotIn("Faltan", texto)
        self.assertEqual(resultado["alerta_nivel"], 0)

    def test_faltante_equilibrio_exacto_y_sin_ventas(self):
        self.hidratar(self.rent)
        self.rent.ventas_brutas = Decimal("100")
        self.rent.costo_materia_prima = Decimal("50")
        self.rent.renta = Decimal("60")
        self.rent._fuente_gastos_completa = False
        resultado = diagnostico_vigente(self.rent)
        self.assertIn("Faltan $20.00 de ventas", resultado["diagnostico"])
        self.assertIn("la sucursal es parcial", resultado["diagnostico"])
        self.assertGreater(resultado["alerta_nivel"], 0)
        self.rent.renta = Decimal("50")
        self.assertIn("alcanzan exactamente", diagnostico_vigente(self.rent)["diagnostico"])
        self.rent.ventas_brutas = Decimal("0")
        texto = diagnostico_vigente(self.rent)["diagnostico"]
        self.assertIn("Punto de equilibrio no calculable", texto)
        self.assertNotIn("Faltan", texto)
        self.assertNotIn("Las ventas lo superan", texto)

    def test_ficha_oculta_texto_guardado_y_actualizacion_devuelve_mismo_diagnostico(self):
        self.client.force_login(self.usuario)
        url = reverse("rentabilidad_detalle", args=[self.rent.pk])
        with (
            patch("rentabilidad.views_rentabilidad.leer_costos_mensuales", return_value={}),
            patch("rentabilidad.views_rentabilidad.aplicar_costos_en_memoria", side_effect=self.hidratar),
        ):
            respuesta = self.client.get(url)
        self.assertContains(respuesta, "Las ventas lo superan por $679,696.38")
        self.assertNotContains(respuesta, self.legado)
        self.assertNotContains(respuesta, "Recomendación obsoleta")
        self.rent.refresh_from_db()
        self.assertEqual(self.rent.diagnostico_ia, self.legado)
        SucursalRentabilidad.objects.filter(pk=self.rent.pk).update(alerta_nivel=2)

        with (
            patch("reportes.services_rentabilidad_mensual.leer_costos_mensuales", return_value={}),
            patch("reportes.services_rentabilidad_mensual.aplicar_costos_en_memoria", side_effect=self.hidratar),
        ):
            respuesta = self.client.post(f"{url}analizar/")
        self.assertEqual(respuesta.status_code, 200)
        resultado = respuesta.json()["resultado"]
        self.assertEqual(set(resultado), {"diagnostico", "resumen_ejecutivo", "recomendaciones", "alerta_nivel"})
        self.assertIn("Las ventas lo superan por $679,696.38", resultado["diagnostico"])
        self.rent.refresh_from_db()
        self.assertEqual(self.rent.diagnostico_ia, resultado["diagnostico"])
        self.assertEqual(self.rent.alerta_nivel, 1)
        self.assertEqual(self.rent.ventas_brutas, 0)

    def test_admin_remite_a_la_ficha_vigente(self):
        self.client.force_login(self.usuario)
        respuesta = self.client.get(reverse("admin:rentabilidad_sucursalrentabilidad_change", args=[self.rent.pk]))
        self.assertContains(respuesta, reverse("rentabilidad_detalle", args=[self.rent.pk]))
        self.assertNotContains(respuesta, self.legado)
