"""Regresiones de conciliación de nómina y lectura patronal documentada."""
from datetime import date
from decimal import Decimal as D

from django.test import TestCase

from core.models import Sucursal
from reportes.models import (
    AreaPresupuesto,
    ExpedienteCedulaIMSS,
    LineaPresupuestoMensual,
    ReglaFuenteRubro,
    RubroPresupuesto,
)
from reportes.services_fuentes_nativas import (
    CoberturaIncompletaFuente, SinConfiguracionFuente,
    conciliar_total_percepciones, leer_imss_rcv_patronal,
)
from reportes.services_rentabilidad_personal import REGISTRO_PATRONAL_AUTORIZADO
from rentabilidad.services_historial import digest


class ConciliacionNominaTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        from rrhh.models import Empleado

        cls.sucursal = Sucursal.objects.create(codigo='FUENTE01', nombre='Fuente nativa')
        cls.empleado = Empleado.objects.create(
            codigo='FTE-1', nombre='Conciliación', departamento=Empleado.DEP_VENTAS,
            sucursal_ref=cls.sucursal)

    def _nomina(self, *, fecha_fin, salario_base, estatus='PAGADA'):
        from rrhh.models import NominaLinea, NominaPeriodo

        periodo = NominaPeriodo.objects.create(
            folio=f'FTE-{fecha_fin:%Y%m}', fecha_inicio=fecha_fin.replace(day=1), fecha_fin=fecha_fin,
            estatus=estatus)
        return NominaLinea.objects.create(periodo=periodo, empleado=self.empleado, salario_base=salario_base)

    def test_ausencia_total_de_periodo_no_es_cero(self):
        with self.assertRaises(SinConfiguracionFuente):
            conciliar_total_percepciones(date(2026, 12, 1))

    def test_residual_detectado_cuando_los_conceptos_no_suman_el_control(self):
        from rrhh.models import NominaConceptoLinea

        linea = self._nomina(fecha_fin=date(2026, 8, 31), salario_base=D('1000'))
        NominaConceptoLinea.objects.create(
            linea=linea, tipo=NominaConceptoLinea.TIPO_PERCEPCION, codigo_concepto='1',
            nombre='Sueldo', importe=D('900'))
        resultado = conciliar_total_percepciones(date(2026, 8, 1))
        self.assertEqual(resultado['total_percepciones_control'], D('1000'))
        self.assertEqual(resultado['suma_conceptos_percepcion'], D('900'))
        self.assertEqual(resultado['residual'], D('100'))
        self.assertEqual(resultado['estado'], 'RESIDUAL_DETECTADO')

    def test_concilia_cuando_los_conceptos_suman_exactamente_el_control(self):
        from rrhh.models import NominaConceptoLinea

        linea = self._nomina(fecha_fin=date(2026, 11, 30), salario_base=D('1000'))
        NominaConceptoLinea.objects.create(
            linea=linea, tipo=NominaConceptoLinea.TIPO_PERCEPCION, codigo_concepto='1',
            nombre='Sueldo', importe=D('1000'))
        resultado = conciliar_total_percepciones(date(2026, 11, 1))
        self.assertEqual(resultado['residual'], D('0'))
        self.assertEqual(resultado['estado'], 'CONCILIA')


class ImssRcvPatronalTests(TestCase):
    def test_sin_cedula_aplicada_no_es_cero(self):
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_imss_rcv_patronal(date(2026, 8, 1), 21)

    def test_solo_aplica_a_b21_y_b22(self):
        with self.assertRaises(ValueError):
            leer_imss_rcv_patronal(date(2026, 8, 1), 14)

    def test_mensual_imss_toma_el_total_patronal_completo(self):
        ExpedienteCedulaIMSS.objects.create(
            tipo=ExpedienteCedulaIMSS.TIPO_MENSUAL, periodo=date(2026, 8, 1),
            registro_patronal=REGISTRO_PATRONAL_AUTORIZADO, estado=ExpedienteCedulaIMSS.ESTADO_APLICADO,
            total_patronal=D('1000'))
        self.assertEqual(leer_imss_rcv_patronal(date(2026, 8, 1), 21), D('1000.00'))

    def test_bimestral_rcv_reparte_entre_el_mes_que_abre_y_el_que_cierra(self):
        ExpedienteCedulaIMSS.objects.create(
            tipo=ExpedienteCedulaIMSS.TIPO_BIMESTRAL, periodo=date(2026, 8, 1),
            registro_patronal=REGISTRO_PATRONAL_AUTORIZADO, estado=ExpedienteCedulaIMSS.ESTADO_APLICADO,
            total_patronal=D('400.01'))
        julio = leer_imss_rcv_patronal(date(2026, 7, 1), 22)
        agosto = leer_imss_rcv_patronal(date(2026, 8, 1), 22)
        self.assertEqual(julio, D('200.01'))
        self.assertEqual(agosto, D('200.00'))
        self.assertEqual(julio + agosto, D('400.01'))

    def test_bimestral_ignora_registro_patronal_no_autorizado(self):
        ExpedienteCedulaIMSS.objects.create(
            tipo=ExpedienteCedulaIMSS.TIPO_BIMESTRAL, periodo=date(2026, 8, 1),
            registro_patronal='OTRO0000000', estado=ExpedienteCedulaIMSS.ESTADO_APLICADO,
            total_patronal=D('400'))
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_imss_rcv_patronal(date(2026, 8, 1), 22)
