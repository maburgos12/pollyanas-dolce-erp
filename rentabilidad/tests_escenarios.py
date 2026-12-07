"""Fuentes sintéticas: sensibilidad de ingresos sin escrituras ni costos inventados."""
import importlib
import importlib.util
from datetime import date
from decimal import Decimal as D

from django.contrib.auth import get_user_model
from django.db import connection
from django.test import TestCase, RequestFactory
from django.test.utils import CaptureQueriesContext

from core.models import Sucursal
from pos_bridge.models import PointBranch, PointProduct, PointDailySale
from reportes.models import AreaPresupuesto, RubroPresupuesto, LineaPresupuestoMensual, ProductoCostoOperativoMensual
from recetas.models import Receta


class EscenariosTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.periodo = date(2026, 10, 1)
        cls.sucursal = Sucursal.objects.create(codigo='ESC-A', nombre='Sucursal A')
        cls.otra = Sucursal.objects.create(codigo='ESC-B', nombre='Sucursal B')
        cls.receta = Receta.objects.create(nombre='Presentación fixture')
        cls.producto = PointProduct.objects.create(external_id='ESC-A', sku='SKU-A', name='Pastel A')
        cls.ventas = []
        for i, suc in enumerate((cls.sucursal, cls.otra)):
            point = PointBranch.objects.create(external_id=f'ESC-{i}', name=suc.nombre, erp_branch=suc)
            cls.ventas.append(PointDailySale.objects.create(branch=point, product=cls.producto,
                receta=cls.receta, sale_date=cls.periodo, quantity=2, gross_amount=1160,
                tax_amount=160, discount_amount=50, total_amount=1110,
                source_endpoint='/Report/PrintReportes?idreporte=3'))
        cls.snapshot = ProductoCostoOperativoMensual.objects.create(periodo=cls.periodo,
            receta=cls.receta, costo_fabricacion_unit=0,
            metadata={'guardrail_applied': True, 'guardrail_reason': 'COSTO_FABRICACION_UNIT_GT_2X_ASP'})
        area = AreaPresupuesto.objects.create(codigo='administracion', nombre='Administración escenario')
        rubro = RubroPresupuesto.objects.create(area=area, concepto='Renta central', tipo='EGRESO')
        cls.linea = LineaPresupuestoMensual.objects.create(rubro=rubro, periodo=cls.periodo,
            monto_presupuesto=100, monto_real=None, fuente_real='AUTO:GASTO_OPERATIVO')
        nomina = AreaPresupuesto.objects.create(codigo='nomina', nombre='Control nómina escenario')
        control = RubroPresupuesto.objects.create(area=nomina, concepto='Control', tipo='EGRESO')
        LineaPresupuestoMensual.objects.create(rubro=control, periodo=cls.periodo, monto_presupuesto=100)
        cls.user = get_user_model().objects.create_superuser('escenarios', password='fixture')

    def service(self):
        self.assertIsNotNone(importlib.util.find_spec('rentabilidad.services_escenarios'), 'Falta lector y simulador de escenarios')
        return importlib.import_module('rentabilidad.services_escenarios')

    def base(self, **kwargs):
        return self.service().leer_base(self.periodo, **kwargs)

    def test_base_neta_identidad_guardrail_y_solo_lectura(self):
        with CaptureQueriesContext(connection) as queries:
            base = self.base()
        self.assertEqual(len(base['filas']), 2)
        self.assertEqual({f['sucursal_id'] for f in base['filas']}, {self.sucursal.pk, self.otra.pk})
        for fila in base['filas']:
            self.assertEqual(fila['venta_neta'], D('950'))
            self.assertEqual(fila['cantidad'], D('2'))
            self.assertFalse(fila['costo_confiable'])
            self.assertIn('GT_2X_ASP', fila['motivo_costo'])
            self.assertTrue(fila['origen_ids'])
        self.assertFalse([q for q in queries if q['sql'].lstrip().split()[0] in {'INSERT','UPDATE','DELETE'}])

    def test_sin_fallback_y_filtro_sucursal(self):
        self.assertEqual(self.service().leer_base(date(2028, 1, 1))['filas'], [])
        self.assertEqual(len(self.base(sucursal_id=self.sucursal.pk)['filas']), 1)

    def test_cobertura_presupuesto_parcial_real_null_no_es_cero_y_nomina_control(self):
        base = self.base(sucursal_id=self.sucursal.pk)
        linea = next(l for l in base['lineas'] if l['id'] == self.linea.pk)
        self.assertIsNone(linea['real'])
        self.assertIsNone(linea['sucursal_id'])
        self.assertTrue(next(l for l in base['lineas'] if l['area'] == 'nomina')['es_control'])
        self.assertIn('produccion', {f['area'] for f in base['cobertura'] if f['lineas'] == 0})
        self.linea.monto_real = 0
        self.linea.save()
        self.assertEqual(next(l for l in self.base()['lineas'] if l['id'] == self.linea.pk)['real'], D('0'))

    def test_cambio_cero_reproduce_y_interaccion_una_sola_vez(self):
        base = self.base()
        keys = [base['filas'][0]['clave']]
        original = repr(base)
        cero = self.service().simular(base, keys, D('0'), D('0'))
        self.assertEqual(cero['venta1'], D('950'))
        self.assertEqual(cero['delta_venta'], 0)
        escenario = self.service().simular(base, keys, D('10'), D('-20'))
        self.assertEqual(escenario['cantidad1'], D('1.6'))
        self.assertEqual(escenario['delta_venta'], D('-114'))
        self.assertEqual(escenario['efecto_precio'] + escenario['efecto_volumen'], escenario['delta_venta'])
        self.assertIsNone(escenario['contribucion'])
        self.assertEqual(repr(base), original)
        self.snapshot.refresh_from_db()
        self.assertEqual(self.snapshot.costo_fabricacion_unit, 0)

    def test_rechaza_claves_ajenas_duplicados_nan_infinito_y_limites(self):
        base = self.base()
        key = base['filas'][0]['clave']
        for keys, p, q in [(['ajena'], 0, 0), ([key, key], 0, 0), ([], 0, 0),
                ([key], '-100.01', 0), ([key], 0, '-100.01'), ([key], 'NaN', 0),
                ([key], 'Infinity', 0), ([key], 1001, 0)]:
            with self.subTest(keys=keys, p=p, q=q), self.assertRaises(ValueError):
                self.service().simular(base, keys, D(str(p)), D(str(q)))
        resultado = self.service().simular(base, [key], D('-100'), D('-100'))
        self.assertEqual(resultado['venta1'], 0)

    def test_get_post_no_escrituras_y_base_cambiada_rechazada(self):
        self.client.force_login(self.user)
        url = '/rentabilidad/gestion-precios/?ejercicio=2026&mes=10&version=ORIGINAL'
        with CaptureQueriesContext(connection) as queries:
            response = self.client.get(url)
        self.assertEqual(response.status_code, 200)
        base = response.context['base']
        payload = {'filas': [base['filas'][0]['clave']], 'precio_pct': '10',
                   'volumen_pct': '-20', 'huella': response.context['huella']}
        with CaptureQueriesContext(connection) as post_queries:
            simulated = self.client.post(url, payload)
        self.assertEqual(simulated.status_code, 200)
        self.assertContains(simulated, 'Simulación transitoria')
        self.assertEqual(simulated.context['resultado']['delta_venta'], D('-114'))
        self.assertFalse([q for q in [*queries, *post_queries] if q['sql'].lstrip().split()[0] in {'INSERT','UPDATE','DELETE'}])
        self.ventas[0].gross_amount = 1200
        self.ventas[0].save()
        changed = self.client.post(url, payload)
        self.assertEqual(changed.status_code, 400)
        self.assertContains(changed, 'La base cambió', status_code=400)

    def test_formulario_invalido_conserva_inputs_y_no_sustituye_2027(self):
        self.client.force_login(self.user)
        response = self.client.get('/rentabilidad/gestion-precios/', {'ejercicio': 2027, 'mes': 10})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.context['base']['filas'], [])
        self.assertContains(response, 'Sin base de ventas')
        self.assertEqual(self.client.get('/rentabilidad/gestion-precios/', {'ejercicio': 'NaN'}).status_code, 400)

    def test_permisos_anonimo_fuera_inactivo_y_csrf(self):
        url = '/rentabilidad/gestion-precios/'
        self.assertEqual(self.client.get(url).status_code, 302)
        fuera = get_user_model().objects.create_user('sin-alcance')
        self.client.force_login(fuera)
        self.assertEqual(self.client.get(url).status_code, 403)
        module = importlib.import_module('rentabilidad.views_escenarios')
        inactive = get_user_model().objects.create_superuser('inactivo', is_active=False)
        request = RequestFactory().get(url)
        request.user = inactive
        from django.core.exceptions import PermissionDenied
        with self.assertRaises(PermissionDenied):
            module.gestion_precios(request)
        from django.test import Client
        csrf = Client(enforce_csrf_checks=True)
        csrf.force_login(self.user)
        self.assertRedirects(csrf.post(url, {}), '/login/', fetch_redirect_response=False)

    def test_precision_identidad_tres_unidades_y_sku_separado(self):
        venta = self.ventas[0]
        venta.quantity = 3
        venta.gross_amount = 1
        venta.tax_amount = venta.discount_amount = 0
        venta.save()
        base = self.base(sucursal_id=self.sucursal.pk)
        result = self.service().simular(base, [base['filas'][0]['clave']], D('0'), D('0'))
        self.assertEqual(result['venta1'], D('1'))
        self.assertEqual(result['delta_venta'], D('0'))
        other = PointProduct.objects.create(external_id='ESC-SKU', sku='SKU-B', name='Otra presentación')
        PointDailySale.objects.create(branch=venta.branch, product=other, sale_date=self.periodo,
            quantity=1, gross_amount=100, source_endpoint='/Report/PrintReportes?idreporte=3')
        self.assertEqual(len(self.base(sucursal_id=self.sucursal.pk)['filas']), 2)

    def test_post_invalidos_conserva_inputs_y_no_acepta_dinero_cliente(self):
        self.client.force_login(self.user)
        url = '/rentabilidad/gestion-precios/?ejercicio=2026&mes=10'
        response = self.client.get(url)
        base = response.context['base']
        payload = {'filas': [base['filas'][0]['clave']], 'precio_pct': '0',
            'volumen_pct': '0', 'huella': response.context['huella'], 'venta0': '999999'}
        result = self.client.post(url, payload)
        self.assertEqual(result.context['resultado']['venta0'], D('950'))
        payload['precio_pct'] = 'NaN'
        invalid = self.client.post(url, payload)
        self.assertEqual(invalid.status_code, 400)
        self.assertEqual(invalid.context['form']['precio_pct'].value(), 'NaN')
        payload['precio_pct'] = '0'
        payload['huella'] = 'falsificada'
        self.assertEqual(self.client.post(url, payload).status_code, 400)

    def test_costo_registrado_cero_sin_guardrail_no_acredita_componentes(self):
        self.snapshot.metadata = {}
        self.snapshot.save()
        fila = self.base()['filas'][0]
        self.assertFalse(fila['costo_confiable'])
        self.assertEqual(fila['estado_costo'], 'REGISTRADO_SIN_ACREDITACION')
        self.assertIn('sin acreditar', fila['motivo_costo'])

    def test_fallback_fiscal_conserva_neto_del_lector_y_fuente_identificada(self):
        from reportes.models import FactVentaDiaria
        periodo = date(2028, 2, 1)
        fact = FactVentaDiaria.objects.create(fecha=periodo, sucursal=self.sucursal,
            producto_clave='FISCAL-SKU', producto_nombre='Presentación fiscal', cantidad=3,
            venta_neta=100, descuento=5, venta_total=999, source_kind='AUTHORITATIVE')
        base = self.service().leer_base(periodo)
        self.assertEqual(len(base['filas']), 1)
        fila = base['filas'][0]
        self.assertEqual(fila['venta_neta'], D('100'))
        self.assertEqual(fila['origen_ids'], [fact.pk])
        self.assertEqual(fila['origen'], 'reportes.FactVentaDiaria')

    def test_cobertura_centros_no_asigna_corporativo_a_sucursal(self):
        base = self.base(sucursal_id=self.sucursal.pk)
        self.assertTrue(all('sucursal_id' in c for c in base['cobertura']))
        central = next(c for c in base['cobertura'] if c['area'] == 'administracion' and c['sucursal_id'] is None)
        directa = next(c for c in base['cobertura'] if c['area'] == 'administracion' and c['sucursal_id'] == self.sucursal.pk)
        self.assertEqual(central['lineas'], 1)
        self.assertEqual(directa['lineas'], 0)

    def test_presentacion_distingue_base_fiscal_y_residual_no_calculado(self):
        self.client.force_login(self.user)
        response = self.client.get('/rentabilidad/gestion-precios/', {'ejercicio': 2027, 'mes': 10, 'version': 'REVISADO'})
        self.assertContains(response, 'Ventas en MXN, netas de impuestos y descuentos según fuente')
        self.assertContains(response, 'tratamiento fiscal de origen')
        self.assertContains(response, 'Residual y diferencia: no calculables')
        self.assertContains(response, 'year=2027&amp;version=REVISADO')

    def test_areas_gastos_venta_y_capex_sin_lineas_permanecen_visibles(self):
        base = self.service().leer_base(date(2027, 10, 1), sucursal_id=self.sucursal.pk)
        areas = {c['area'] for c in base['cobertura']}
        self.assertTrue({'gastos-venta', 'capex'} <= areas)
        for area in ('gastos-venta', 'capex'):
            filas = [c for c in base['cobertura'] if c['area'] == area]
            self.assertEqual({c['sucursal_id'] for c in filas}, {None, self.sucursal.pk})
            self.assertTrue(all(c['lineas'] == 0 and c['reales'] == 0 for c in filas))
        self.assertIn('inversión', next(c['nombre'] for c in base['cobertura'] if c['area'] == 'capex'))

    def test_nombre_descriptivo_no_cambia_identidad_presentacion(self):
        base = self.base()
        claves = {f['clave'] for f in base['filas']}
        self.producto.name = 'Etiqueta actualizada de la misma presentación'
        self.producto.save(update_fields=['name'])
        nueva = self.base()
        self.assertEqual({f['clave'] for f in nueva['filas']}, claves)
        self.assertNotEqual(nueva['fingerprint'], base['fingerprint'])

    def test_historial_conserva_nombre_point_de_255_caracteres(self):
        import uuid
        from django.core import signing
        from .services_historial import guardar_escenario, reproducir
        self.producto.name = 'P' * 255
        self.producto.save(update_fields=['name'])
        base = self.base(sucursal_id=self.sucursal.pk)
        escenario = guardar_escenario(self.user, dict(nombre='Nombre completo', intento=uuid.uuid4(),
            periodo=self.periodo, sucursal_id=self.sucursal.pk, version='ORIGINAL', anterior_id=None,
            filas=[base['filas'][0]['clave']], precio_pct=D('0'), volumen_pct=D('0'),
            huella=signing.dumps(base['fingerprint'], salt='rentabilidad-escenario')))
        self.assertEqual(escenario.base['filas'][0]['producto'], self.producto.name)
        self.assertEqual(reproducir(escenario)['venta1'], D('950'))
