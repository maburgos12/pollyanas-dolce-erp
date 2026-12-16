"""Octubre 2026: la nómina de Cuartos Fríos (destino CEDIS) no tenía regla
central que la reconociera. Montos sintéticos; no se toca nómina real."""
from calendar import monthrange
from datetime import date
from decimal import Decimal as D

from django.test import TestCase

from core.models import Sucursal
from rrhh.models import Empleado, NominaConceptoLinea, NominaLinea, NominaPeriodo
from reportes.models import AreaPresupuesto, LineaPresupuestoMensual, ReglaFuenteRubro, RubroPresupuesto

from .services_resultado import leer_resultado_mensual

MES = date(2026, 10, 1)


def crear_cedis_nomina(*, mes=MES, monto=D("9000"), despensa=D("230"), incluida=False):
    codigo = "CEDIS-NOM"
    sucursal = Sucursal.objects.create(codigo=codigo, nombre=codigo.title())
    periodo = NominaPeriodo.objects.create(
        fecha_inicio=mes, fecha_fin=mes.replace(day=monthrange(mes.year, mes.month)[1]), estatus="PAGADA")
    empleado = Empleado.objects.create(codigo=codigo, nombre="Sin nombre a exportar",
        departamento="PRODUCCION", puesto_operativo="CUARTOS_FRIOS", sucursal_ref=sucursal)
    linea = NominaLinea.objects.create(empleado=empleado, periodo=periodo,
        salario_base=monto + despensa if incluida else monto)
    NominaConceptoLinea.objects.create(linea=linea, tipo="PERCEPCION",
        codigo_concepto="1", nombre="Sueldo", importe=monto)
    if despensa:
        NominaConceptoLinea.objects.create(linea=linea, tipo="PERCEPCION",
            codigo_concepto="32", nombre="Despensa", importe=despensa)
    return linea


def crear_regla_produccion(*, destino="", desde=None):
    area, _ = AreaPresupuesto.objects.get_or_create(codigo="produccion", defaults={"nombre": "Producción"})
    rubro = RubroPresupuesto.objects.create(area=area, concepto="Mano de obra de producción", tipo="EGRESO")
    LineaPresupuestoMensual.objects.create(
        rubro=rubro, periodo=MES, monto_real=D("12000"), fuente_real="AUTO:NOMINA")
    filtros = {"departamento": "PRODUCCION"}
    if desde:
        filtros["desde"] = desde
    if destino:
        filtros["destino"] = destino
    return ReglaFuenteRubro.objects.create(rubro=rubro, tipo_fuente=ReglaFuenteRubro.FUENTE_NOMINA, filtros=filtros)


def fila_cedis(resultado):
    return [f for f in resultado["centrales"] if f.get("personal_clave") == "nomina"
            and "Cuartos Fríos" in f["concepto"]]


class NominaCedisCentralMensualTests(TestCase):
    def test_suma_la_nomina_de_cedis_una_vez_sin_regla_central_que_la_cubra(self):
        crear_cedis_nomina(monto=D("9000"))
        resultado = leer_resultado_mensual(MES)
        filas = fila_cedis(resultado)
        self.assertEqual(len(filas), 1)
        self.assertEqual(filas[0]["monto"], D("9230"))
        self.assertFalse(filas[0]["pendiente"])
        self.assertEqual(filas[0]["area"], "Producción")
        self.assertIn(D("9230"), [f["monto"] for f in resultado["centrales"] if not f["pendiente"]])
        # No se duplica al releer el mismo mes otra vez.
        self.assertEqual(len(fila_cedis(leer_resultado_mensual(MES))), 1)

    def test_regla_central_amplia_de_produccion_ya_cubre_cedis_y_no_se_duplica(self):
        crear_cedis_nomina(monto=D("9000"))
        crear_regla_produccion()  # sin destino: departamento PRODUCCION completo, incluye Cuartos Fríos
        resultado = leer_resultado_mensual(MES)
        self.assertEqual(fila_cedis(resultado), [])
        self.assertEqual(resultado["central_registrado"], D("12000"))

    def test_regla_central_acotada_a_destino_produccion_no_cubre_cedis(self):
        crear_cedis_nomina(monto=D("9000"))
        crear_regla_produccion(destino="PRODUCCION")  # acota el destino: Cuartos Fríos queda fuera
        resultado = leer_resultado_mensual(MES)
        filas = fila_cedis(resultado)
        self.assertEqual(len(filas), 1)
        self.assertEqual(filas[0]["monto"], D("9230"))

    def test_otro_periodo_sin_nomina_de_cedis_no_cambia(self):
        otro_mes = date(2026, 9, 1)
        crear_cedis_nomina(mes=otro_mes)
        resultado = leer_resultado_mensual(otro_mes)
        self.assertEqual(fila_cedis(resultado), [])

    def test_despensa_incluida_en_percepciones_no_se_suma_dos_veces(self):
        crear_cedis_nomina(incluida=True)
        self.assertEqual(fila_cedis(leer_resultado_mensual(MES))[0]["monto"], D("9230"))

    def test_regla_fuera_de_vigencia_no_bloquea_nomina(self):
        crear_cedis_nomina()
        crear_regla_produccion(desde="2026-11")
        self.assertEqual(fila_cedis(leer_resultado_mensual(MES))[0]["monto"], D("9230"))
