"""El tope de reparto corresponde al mes, no a la suma de toda su historia."""
from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from django.core.exceptions import ValidationError
from django.test import TestCase, override_settings

from core.models import Sucursal
from .models import (AreaPresupuesto, CategoriaGasto, CentroCosto,
                     GastoOperativoMensual, ReglaFuenteRubro, RubroPresupuesto)
from .services_rentabilidad_gastos import leer_gastos_mensuales


class RepartosPorVigenciaTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.area = AreaPresupuesto.objects.create(codigo="gastos-venta", nombre="Venta")
        cls.categoria = CategoriaGasto.objects.create(codigo="SISTEMAS-VIG", nombre="Sistemas", metadata={"familia": "sistemas"})
        cls.centro = CentroCosto.objects.create(codigo="VIG-COM", nombre="Compartido", tipo="COMPARTIDO")
        cls.rubros = []
        for n in range(2):
            suc = Sucursal.objects.create(codigo=f"VIG{n}", nombre=f"Sucursal {n}")
            cls.rubros.append(RubroPresupuesto.objects.create(area=cls.area, concepto="Licencia de punto de venta", sucursal=suc, tipo="EGRESO"))

    def regla(self, porcentaje, desde=None, hasta=None, destino=0, guardar=True, **extra):
        filtros = {"porcentaje": porcentaje}
        if desde is not None:
            filtros["desde"] = desde
        if hasta is not None:
            filtros["hasta"] = hasta
        r = ReglaFuenteRubro(rubro=self.rubros[destino], tipo_fuente="GASTO_OPERATIVO",
                             categoria_gasto=self.categoria, centro_costo=self.centro,
                             modo_asignacion="DISTRIBUCION", filtros=filtros, **extra)
        r.full_clean()
        if guardar:
            r.save()
        return r

    def test_cien_en_octubre_y_cien_en_noviembre_son_periodos_distintos(self):
        octubre = self.regla(100, "2026-10", "2026-10")
        noviembre = self.regla(100, "2026-11", "2026-11")
        self.assertEqual(octubre.clave_fuente, noviembre.clave_fuente)
        self.assertEqual(octubre.filtros, {"porcentaje": 100, "desde": "2026-10", "hasta": "2026-10"})

    def test_rechaza_exceso_en_un_mes_compartido_y_hasta_es_inclusivo(self):
        self.regla(65, "2026-09", "2026-10")
        with self.assertRaisesMessage(ValidationError, "supera 100%"):
            self.regla(40, "2026-10", "2026-11")

    def test_suma_por_mes_y_no_todos_los_intervalos_que_rozan_el_nuevo(self):
        self.regla(40, "2026-01", "2026-01")
        self.regla(40, "2026-02", "2026-02")
        self.regla(60, "2026-01", "2026-02")
        with self.assertRaisesMessage(ValidationError, "supera 100%"):
            self.regla(1, "2026-02", "2026-02")

    def test_sin_limites_conserva_proteccion_y_editar_no_se_suma_a_si_misma(self):
        r = self.regla(65)
        r.full_clean()
        self.regla(35, "2026-11")
        with self.assertRaisesMessage(ValidationError, "supera 100%"):
            self.regla(1, "2026-12")

    def test_inactivas_no_consumen_porcentaje(self):
        self.regla(100, activa=False)
        self.regla(100)

    def test_fechas_completas_respetan_evaluacion_el_primer_dia_del_mes(self):
        self.regla(100, "2026-10-01", "2026-10-31")
        self.regla(100, "2026-11-01", "2026-11-30")
        # El lector evalúa el 1 de cada mes: esta ventana no incluye ninguno.
        self.regla(100, "2026-11-02", "2026-11-30")

    def test_fechas_invalidas_o_invertidas_no_ocultan_un_exceso(self):
        for desde, hasta in [("no-fecha", "2026-11"), ("2026-12", "2026-11")]:
            with self.subTest(desde=desde), self.assertRaises(ValidationError):
                self.regla(100, desde, hasta)

    def test_porcentajes_no_finitos_se_rechazan(self):
        for valor in ["NaN", "Infinity", "-Infinity"]:
            with self.subTest(valor=valor), self.assertRaises(ValidationError):
                self.regla(valor)

    def test_lector_conserva_factura_y_reparto_de_cada_mes_sin_duplicarlos(self):
        for pct, destino in [(65, 0), (35, 1)]:
            self.regla(pct, "2026-10", "2026-10", destino)
        for pct, destino in [(50, 0), (50, 1)]:
            self.regla(pct, "2026-11", "2026-11", destino)
        with TemporaryDirectory() as tmp, override_settings(MEDIA_ROOT=tmp):
            Path(tmp, "soporte.pdf").write_bytes(b"soporte sintetico del test")
            for mes, monto, esperados in [(10, "100.01", ["65.01", "35.00"]), (11, "120.00", ["60.00", "60.00"])]:
                gasto = GastoOperativoMensual.objects.create(periodo=date(2026, mes, 1), centro_costo=self.centro,
                    categoria_gasto=self.categoria, monto=Decimal(monto), archivo_soporte="soporte.pdf", tipo_dato="REAL")
                resultado = leer_gastos_mensuales(date(2026, mes, 1))
                filas = [f for f in resultado["filas"] if f["registro_id"] == gasto.pk and f["origen"] == "GASTO_OPERATIVO"]
                self.assertEqual(len(filas), 2)
                self.assertEqual([f["monto_mensual"] for f in filas], list(map(Decimal, esperados)))
                self.assertEqual(sum(f["monto_mensual"] for f in filas), Decimal(monto))
