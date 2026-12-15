"""
Obligación histórica registrada tras su periodo.

Bug: ReglaFuenteRubro OBLIGACION_GASTO creada en diciembre sin filtros["desde"]
     bloqueaba el lector con "Sin historia verificable" al leer noviembre.
Fix: _asegurar_fuente_rubro guarda filtros={"desde": periodo} en la regla nueva;
     _asignar_cobertura omite la comprobación histórica cuando "desde" está presente.

Reglas NO modificadas: controles de fuente conflictiva, evidencia, porcentajes,
modelos, APIs, retroactividad de reglas existentes.
"""
from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError
from django.test import TestCase, override_settings

from core.models import Sucursal, UserModuleAccess
from reportes.models import (
    AreaPresupuesto,
    AreaPresupuestoResponsable,
    CategoriaGasto,
    CentroCosto,
    GastoOperativoMensual,
    ObligacionGasto,
    ReglaFuenteRubro,
    RubroPresupuesto,
)
from reportes.services_gastos_compromisos import crear_gasto_variable
from reportes.services_rentabilidad_gastos import leer_gastos_mensuales

NOVIEMBRE = date(2026, 11, 1)
MAYO = date(2026, 5, 1)
DICIEMBRE = date(2026, 12, 1)
IMPORTE = Decimal("4500.00")


class FuenteObligacionHistoricaTests(TestCase):
    """
    Crear obligación de noviembre en diciembre; el lector debe reconocerla en
    noviembre como real COMPLETO del rubro exacto y conservarla sin pago.
    """

    @classmethod
    def setUpTestData(cls):
        User = get_user_model()
        cls.usuario = User.objects.create_user("capturista_hist", password="x")
        # Dos sucursales distintas: rubro → suc_a, centro → suc_b.
        # Esto fuerza directo=False en _asignar_cobertura y ejercita el bug real.
        cls.suc_a = Sucursal.objects.create(codigo="SUC-HA", nombre="Sucursal A Hist")
        cls.suc_b = Sucursal.objects.create(codigo="SUC-HB", nombre="Sucursal B Hist")
        cls.area = AreaPresupuesto.objects.create(codigo="gastos-venta", nombre="Gastos de Venta")
        AreaPresupuestoResponsable.objects.create(area=cls.area, usuario=cls.usuario)
        cls.rubro = RubroPresupuesto.objects.create(
            area=cls.area,
            concepto="Renta local histórica",
            codigo_cuenta="RENTA-HIST",
            tipo=RubroPresupuesto.TIPO_EGRESO,
            sucursal=cls.suc_a,
        )
        # Centro de tipo SUCURSAL_VENTA con sucursal diferente a la del rubro
        # → directo=False en _asignar_cobertura → la comprobación histórica se
        # alcanza y el bug se manifiesta sin el fix.
        cls.centro = CentroCosto.objects.create(
            codigo="CC-HIST-01",
            nombre="Centro Histórico",
            tipo=CentroCosto.TIPO_SUCURSAL,
            sucursal=cls.suc_b,
        )
        cls.categoria = CategoriaGasto.objects.create(
            codigo="RENTA-HIST-CAT",
            nombre="Renta local histórica",
            capa_objetivo=CategoriaGasto.CAPA_EMPRESA,
            metadata={"familia": "renta"},
        )

    def _obligacion(self, periodo, archivo_soporte=""):
        return crear_gasto_variable(
            usuario=self.usuario,
            area=self.area,
            rubro=self.rubro,
            centro_costo=self.centro,
            categoria_gasto=self.categoria,
            concepto=f"Renta {periodo:%Y-%m} capturada en dic",
            periodo=periodo,
            fecha_gasto=periodo,
            fecha_vencimiento=DICIEMBRE,
            monto=IMPORTE,
            archivo_soporte=archivo_soporte,
        )

    # ── Test 1: la regla nueva lleva filtros["desde"] ────────────────────────

    def test_regla_nueva_guarda_vigencia_desde_periodo_de_la_obligacion(self):
        """
        Al registrar una obligación de noviembre en diciembre, la regla
        OBLIGACION_GASTO recién creada debe tener filtros["desde"]="2026-11-01".
        Reglas preexistentes no se modifican (aquí no hay ninguna → la condición
        vacía ya quedaba correcta antes del fix).
        """
        self._obligacion(NOVIEMBRE)
        regla = self.rubro.reglas_fuente.get(tipo_fuente=ReglaFuenteRubro.FUENTE_OBLIGACION_GASTO)
        self.assertEqual(regla.filtros.get("desde"), "2026-11-01")

    # ── Test 2: leer_gastos_mensuales reconoce el real COMPLETO en noviembre ─

    def test_lector_reconoce_real_completo_del_rubro_en_noviembre(self):
        """
        Después de registrar la obligación, leer_gastos_mensuales(noviembre)
        devuelve exactamente una fila COMPLETO con el importe correcto y sin pago.
        """
        with TemporaryDirectory() as tmp, override_settings(MEDIA_ROOT=tmp):
            Path(tmp, "soporte_hist.pdf").write_bytes(b"soporte sintetico del test")
            obligacion = self._obligacion(NOVIEMBRE, archivo_soporte="soporte_hist.pdf")
            resultado = leer_gastos_mensuales(NOVIEMBRE)

        gasto_pk = obligacion.gasto_operativo_id
        filas = [
            f for f in resultado["filas"]
            if f["origen"] == "GASTO_OPERATIVO" and f["registro_id"] == gasto_pk
        ]
        self.assertEqual(len(filas), 1, "Exactamente una fila para el rubro en noviembre")
        fila = filas[0]
        self.assertEqual(fila["estado"], "COMPLETO")
        self.assertEqual(fila["monto_mensual"], IMPORTE)
        # Obligación conservada sin pago
        self.assertEqual(fila["soporte"]["estado_pago"], ObligacionGasto.ESTADO_PENDIENTE)

    # ── Test 3: no inventa gasto en diciembre ────────────────────────────────

    def test_obligacion_de_noviembre_no_aparece_en_diciembre(self):
        """
        La obligación tiene periodo=noviembre; leer_gastos_mensuales(diciembre)
        no debe incluirla porque inicio=fin=nov y nov no cubre dic.
        """
        obligacion = self._obligacion(NOVIEMBRE)
        gasto_pk = obligacion.gasto_operativo_id
        resultado = leer_gastos_mensuales(DICIEMBRE)
        filas_dic = [
            f for f in resultado["filas"] + resultado["pendientes"]
            if f.get("registro_id") == gasto_pk
        ]
        self.assertEqual(len(filas_dic), 0, "La obligación de noviembre no debe aparecer en diciembre")

    # ── Test 4: mismo comportamiento para mayo ───────────────────────────────

    def test_obligacion_de_mayo_capturada_tarde_guarda_desde_mayo(self):
        """
        El bug afectaba a cualquier mes registrado fuera de plazo; mayo también
        debe quedar con filtros["desde"]="2026-05-01".
        """
        self._obligacion(MAYO)
        regla = self.rubro.reglas_fuente.get(tipo_fuente=ReglaFuenteRubro.FUENTE_OBLIGACION_GASTO)
        self.assertEqual(regla.filtros.get("desde"), "2026-05-01")

    # ── Test 5: fuente conflictiva sigue siendo rechazada ────────────────────

    def test_fuente_de_otra_fuente_automatica_sigue_rechazada(self):
        """
        El control que impide registrar obligaciones en rubros de otra fuente
        automática permanece intacto.  El fix no relaja ninguna validación.
        """
        rubro_nomina = RubroPresupuesto.objects.create(
            area=self.area,
            concepto="Nómina sucursal hist",
            codigo_cuenta="NOM-HIST-01",
            tipo=RubroPresupuesto.TIPO_EGRESO,
        )
        ReglaFuenteRubro.objects.create(
            rubro=rubro_nomina,
            tipo_fuente=ReglaFuenteRubro.FUENTE_NOMINA,
            filtros={"campo_monto": "salario_base"},
        )
        with self.assertRaisesMessage(ValidationError, "otra fuente automática"):
            crear_gasto_variable(
                usuario=self.usuario,
                area=self.area,
                rubro=rubro_nomina,
                centro_costo=self.centro,
                categoria_gasto=self.categoria,
                concepto="Duplicar nómina no permitido",
                periodo=NOVIEMBRE,
                fecha_gasto=NOVIEMBRE,
                fecha_vencimiento=DICIEMBRE,
                monto=IMPORTE,
            )

    def test_regla_existente_conserva_filtros_y_vigencia_originales(self):
        regla = ReglaFuenteRubro.objects.create(
            rubro=self.rubro,
            tipo_fuente=ReglaFuenteRubro.FUENTE_OBLIGACION_GASTO,
            filtros={"desde": "2026-01-01", "scope": "revisado"},
            notas="Fuente vigente revisada",
        )
        antes = self.rubro.reglas_fuente.values().get(pk=regla.pk)
        self._obligacion(NOVIEMBRE)
        self.assertEqual(self.rubro.reglas_fuente.values().get(pk=regla.pk), antes)
        self.assertEqual(self.rubro.reglas_fuente.count(), 1)

    def test_vigencia_no_convierte_gasto_sin_soporte_en_completo(self):
        obligacion = self._obligacion(NOVIEMBRE)
        resultado = leer_gastos_mensuales(NOVIEMBRE)
        filas = [f for f in resultado["filas"] + resultado["pendientes"]
                 if f.get("origen") == "GASTO_OPERATIVO"
                 and f.get("registro_id") == obligacion.gasto_operativo_id]
        self.assertTrue(filas)
        self.assertTrue(all(f["estado"] != "COMPLETO" for f in filas))
