"""Conciliación parcial ERP: registros sintéticos, sin reasignar fondos."""
import importlib
import importlib.util
from datetime import date
from decimal import Decimal as D

from django.contrib.auth import get_user_model
from django.db import connection
from django.test import TestCase
from django.test.utils import CaptureQueriesContext

from core.models import Sucursal
from reportes.models import AreaPresupuesto, LineaPresupuestoMensual, RubroPresupuesto, ReglaFuenteRubro


class ConciliacionFuentesTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.periodo = date(2027, 2, 1)
        cls.a = Sucursal.objects.create(codigo='CF-A', nombre='Centro A')
        cls.b = Sucursal.objects.create(codigo='CF-B', nombre='Centro B')
        cls.user = get_user_model().objects.create_superuser('conciliacion', password='fixture')

    def linea(self, monto='10.01', *, centro=None, area='administracion', concepto='Renta',
              real=None, fuente='', metadata=None, version='ORIGINAL', periodo=None, activo=True):
        area, _ = AreaPresupuesto.objects.get_or_create(codigo=area, defaults={'nombre': area})
        rubro = RubroPresupuesto.objects.create(area=area, concepto=concepto,
            tipo='CAPEX' if area.codigo == 'capex' else 'EGRESO', sucursal=centro, activo=activo)
        return LineaPresupuestoMensual.objects.create(rubro=rubro,
            periodo=periodo or self.periodo, version=version, monto_presupuesto=D(monto),
            monto_real=real, fuente_real=fuente, metadata=metadata or {})

    def leer(self, **kwargs):
        self.assertIsNotNone(importlib.util.find_spec('rentabilidad.services_conciliacion_fuentes'),
                             'Falta lector de conciliación ERP')
        return importlib.import_module('rentabilidad.services_conciliacion_fuentes').leer_conciliacion(
            self.periodo, kwargs.pop('version', 'ORIGINAL'), **kwargs)

    def fondo(self, data, clave='administracion'):
        return next(f for f in data['fondos'] if f['clave'] == clave)

    def test_centavos_negativos_y_filtro_conservan_fondo_empresa(self):
        self.linea('100.01', centro=self.a)
        self.linea('-10.02', centro=self.b)
        self.linea('30.03')
        data = self.leer(sucursal_id=self.a.pk)
        f = self.fondo(data)
        self.assertEqual(f['origen'], D('120.02'))
        self.assertEqual(f['directo_todas'], D('89.99'))
        self.assertEqual(f['directo_seleccionado'], D('100.01'))
        self.assertEqual(f['directo_otras'], D('-10.02'))
        self.assertEqual(f['residual'], D('30.03'))
        self.assertEqual(f['diferencia_control'], D('0'))
        self.assertEqual(f['diferencia_erp'], D('0'))
        self.assertIsNone(f['diferencia_fuente_externa'])
        self.assertEqual(len(data['lineas']), 3)

    def test_version_periodo_y_ausencia_sin_fallback(self):
        self.linea('1.01')
        self.linea('2.02', version='REVISADO')
        self.linea('99', periodo=date(2026, 2, 1))
        self.assertEqual(self.fondo(self.leer(version='REVISADO'))['origen'], D('2.02'))
        self.assertIsNone(self.fondo(self.leer(), 'produccion')['origen'])
        self.assertEqual(self.fondo(self.leer(), 'produccion')['estado'], 'SIN_LINEAS')
        self.assertIsNone(self.fondo(self.leer(), 'capex_equipo')['origen'])

    def test_exclusion_canonica_control_ventas_detalle_mp_y_agregado_inactivo(self):
        self.linea('15')
        self.linea('999', area='nomina')
        self.linea('999', area='ventas')
        self.linea('999', area='produccion', concepto='Costo de producción')
        self.linea('999', activo=False, concepto='Agregado desactivado')
        self.linea('2', area='capex', concepto='CAPEX nueva sucursal')
        data = self.leer()
        self.assertEqual(self.fondo(data)['origen'], D('15'))
        self.assertEqual(len(data['excluidas']), 3)
        self.assertEqual(self.fondo(data, 'capex_proyectos')['origen'], D('2'))
        self.assertIsNone(self.fondo(data, 'produccion')['origen'])

    def test_real_observado_cero_null_sin_fuente_y_sin_datos_no_certifican_vigencia(self):
        vigente = self.linea(real=D('0'), fuente='MANUAL')
        pendiente = self.linea(real=None, fuente='AUTO:GASTO')
        huerfano = self.linea(real=D('8'), fuente='')
        viejo = self.linea(real=D('7.77'), fuente='AUTO:LEGADO', metadata={'sin_datos_fuente': True})
        data = self.leer()
        filas = {f['id']: f for f in data['lineas']}
        self.assertEqual(filas[vigente.pk]['real_documentado'], D('0'))
        self.assertEqual(filas[pendiente.pk]['estado_real'], 'PENDIENTE_MONTO')
        self.assertEqual(filas[huerfano.pk]['estado_real'], 'SIN_FUENTE')
        self.assertIsNone(filas[viejo.pk]['real_documentado'])
        self.assertEqual(filas[viejo.pk]['real_observado'], D('7.77'))
        self.assertEqual(filas[viejo.pk]['estado_real'], 'SIN_DATOS_FUENTE')
        f = self.fondo(data)
        self.assertEqual(f['real_documentado'], D('0'))
        self.assertEqual(f['real_erp'], D('7.77'))
        self.assertEqual(f['diferencia_real_erp'], D('-7.77'))
        self.assertFalse(data['completo'])

    def test_control_explicito_no_sumable_y_diferencia_con_er_visible(self):
        linea = self.linea('90')
        ReglaFuenteRubro.objects.bulk_create([ReglaFuenteRubro(rubro=linea.rubro,
            tipo_fuente='MANUAL', modo_asignacion='CONTROL', clave_fuente='control-explicito')])
        data = self.leer()
        f = self.fondo(data)
        self.assertIsNone(f['origen'])
        self.assertEqual(f['presupuesto_erp'], D('90'))
        self.assertEqual(f['diferencia_erp'], D('-90'))
        self.assertEqual(data['excluidas'][0]['motivo'], 'CONTROL_NO_SUMABLE')

    def test_solapamiento_canonica_distribucion_no_se_certifica(self):
        canonica = self.linea('100', centro=self.a)
        distribuida = self.linea('25', centro=self.b)
        ReglaFuenteRubro.objects.bulk_create([
            ReglaFuenteRubro(rubro=canonica.rubro, tipo_fuente='MANUAL',
                modo_asignacion='CANONICA', clave_fuente='fondo-compartido'),
            ReglaFuenteRubro(rubro=distribuida.rubro, tipo_fuente='MANUAL',
                modo_asignacion='DISTRIBUCION', clave_fuente='fondo-compartido'),
        ])
        data = self.leer()
        self.assertIsNone(self.fondo(data)['origen'])
        self.assertEqual(self.fondo(data)['presupuesto_erp'], D('125'))
        self.assertEqual({f['motivo'] for f in data['excluidas']}, {'SOLAPAMIENTO_PENDIENTE'})

    def test_desglose_real_debe_cuadrar_y_usar_reglas_del_rubro(self):
        linea = self.linea(real=D('10.01'), fuente='AUTO:OBLIGACION_GASTO')
        regla = ReglaFuenteRubro.objects.create(rubro=linea.rubro, tipo_fuente='OBLIGACION_GASTO')
        for partes, estado in [
            ([{'regla_id': regla.pk, 'tipo_fuente': 'OBLIGACION_GASTO', 'monto': '10.01', 'filtros': {}}], 'REGISTRADO_CON_FUENTE'),
            ([{'regla_id': regla.pk, 'tipo_fuente': 'OBLIGACION_GASTO', 'monto': '10.00', 'filtros': {}}], 'DESGLOSE_NO_CONCILIA'),
            ([{'regla_id': regla.pk + 100, 'tipo_fuente': 'OBLIGACION_GASTO', 'monto': '10.01', 'filtros': {}}], 'DESGLOSE_FUERA_ALCANCE'),
            ([{'regla_id': regla.pk, 'tipo_fuente': 'OBLIGACION_GASTO', 'monto': 'NaN', 'filtros': {}}], 'DESGLOSE_NO_CONCILIA'),
        ]:
            with self.subTest(estado=estado):
                linea.metadata = {'real_breakdown': partes}
                linea.save(update_fields=['metadata'])
                fila = self.leer()['lineas'][0]
                self.assertEqual(fila['estado_real'], estado)
                self.assertEqual(fila['real_observado'], D('10.01'))
                if estado != 'REGISTRADO_CON_FUENTE':
                    self.assertIsNone(fila['real_documentado'])

    def test_desglose_exige_todas_las_reglas_del_escritor_incluido_control(self):
        linea = self.linea(real=D('10.01'), fuente='AUTO:OBLIGACION_GASTO')
        regla = ReglaFuenteRubro.objects.create(rubro=linea.rubro, tipo_fuente='OBLIGACION_GASTO')
        parte = {'regla_id': regla.pk, 'tipo_fuente': regla.tipo_fuente, 'monto': '10.01', 'filtros': {}}
        linea.metadata = {'real_breakdown': [parte]}
        linea.save(update_fields=['metadata'])
        self.assertEqual(self.leer()['lineas'][0]['real_documentado'], D('10.01'))
        control = ReglaFuenteRubro(rubro=linea.rubro, tipo_fuente='NOMINA_CONCEPTO',
            modo_asignacion='CONTROL', clave_fuente='control-desglose')
        ReglaFuenteRubro.objects.bulk_create([control])
        fila = self.leer()['lineas'][0]
        self.assertEqual(fila['estado_real'], 'DESGLOSE_INCOMPLETO')
        self.assertIsNone(fila['real_documentado'])
        linea.metadata['real_breakdown'].append({'regla_id': control.pk,
            'tipo_fuente': control.tipo_fuente, 'monto': '0.00', 'filtros': {}})
        linea.save(update_fields=['metadata'])
        ReglaFuenteRubro.objects.bulk_create([
            ReglaFuenteRubro(rubro=linea.rubro, tipo_fuente='MANUAL', clave_fuente='manual-no-consolidada'),
            ReglaFuenteRubro(rubro=linea.rubro, tipo_fuente='NOMINA', activa=False, clave_fuente='inactiva'),
        ])
        self.assertEqual(self.leer()['lineas'][0]['real_documentado'], D('10.01'))

    def test_solo_real_retenido_sin_fuente_vigente_no_genera_diferencia_numerica(self):
        self.linea(real=D('7.77'), fuente='AUTO:LEGADO', metadata={'sin_datos_fuente': True})
        fondo = self.fondo(self.leer())
        self.assertIsNone(fondo['real_documentado'])
        self.assertEqual(fondo['real_erp'], D('7.77'))
        self.assertIsNone(fondo['diferencia_real_erp'])

    def test_lectura_get_y_permisos_sin_escrituras_ni_cambiar_snapshot(self):
        self.linea()
        before = list(LineaPresupuestoMensual.objects.values())
        self.client.force_login(self.user)
        with CaptureQueriesContext(connection) as queries:
            response = self.client.get('/rentabilidad/gestion-precios/?ejercicio=2027&mes=2')
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, 'Conciliación parcial de fuentes ERP')
        self.assertIsNotNone(response.context['conciliacion'])
        self.assertNotIn('conciliacion', response.context['base'])
        self.assertFalse([q for q in queries if q['sql'].lstrip().split()[0] in {'INSERT', 'UPDATE', 'DELETE'}])
        self.assertEqual(list(LineaPresupuestoMensual.objects.values()), before)
        self.client.logout()
        self.assertEqual(self.client.get('/rentabilidad/gestion-precios/').status_code, 302)
        user = get_user_model().objects.create_user('sin_permiso', password='fixture')
        self.client.force_login(user)
        self.assertEqual(self.client.get('/rentabilidad/gestion-precios/').status_code, 403)
