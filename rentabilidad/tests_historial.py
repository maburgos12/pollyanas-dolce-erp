"""Historial con base sintética, sin conectores ni datos operativos."""
from datetime import date
from decimal import Decimal as D
import uuid
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.core import signing
from django.core.exceptions import ValidationError
from django.test import TestCase

from .services_escenarios import CONTRATO, BLOQUEO


def base_fixture():
    return dict(contrato=CONTRATO, fingerprint='a' * 64, periodo=date(2026,10,1),
        hasta=date(2026,10,31), version='ORIGINAL', sucursal_id=None,
        filas=[dict(clave='a'*24, sucursal_id=1, sucursal='Sucursal sintética',
            producto_id=2, producto='Pastel', sku='A', receta_id=3, cantidad=D('3'),
            venta_neta=D('10'), simulable=True, origen='pos_bridge.PointDailySale',
            origen_ids=[4], corte=date(2026,10,1), origen_filas=[])],
        lineas=[], cobertura=[], contribuciones=[], costos_operativos=0, bloqueo=BLOQUEO)


class HistorialTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.user = get_user_model().objects.create_superuser('historial', password='fixture')

    def entrada(self, **extra):
        return dict(nombre='Alternativa A', intento=uuid.uuid4(), periodo=date(2026,10,1),
            version='ORIGINAL', sucursal_id=None, anterior_id=None, filas=['a'*24],
            precio_pct=D('10'), volumen_pct=D('0'),
            huella=signing.dumps('a'*64, salt='rentabilidad-escenario'), **extra)

    def guardar(self, entrada=None):
        from .services_historial import guardar_escenario
        with patch('rentabilidad.services_historial.leer_base', return_value=base_fixture()):
            return guardar_escenario(self.user, entrada or self.entrada())

    def test_coexisten_reproducen_sin_lector_y_son_inmutables(self):
        from .models import EscenarioRentabilidad
        from .services_historial import reproducir
        a = self.guardar()
        self.guardar()
        self.assertEqual(EscenarioRentabilidad.objects.count(), 2)
        with patch('rentabilidad.services_historial.leer_base', side_effect=AssertionError('live')):
            self.assertEqual(reproducir(a)['venta1'], D('11'))
        for mutate in (lambda: a.save(), lambda: a.delete(),
                lambda: EscenarioRentabilidad.objects.filter(pk=a.pk).update(nombre='otro'),
                lambda: EscenarioRentabilidad.objects.all().delete(),
                lambda: EscenarioRentabilidad.objects.bulk_update([a], ['nombre'])):
            with self.assertRaises(ValidationError):
                mutate()

    def test_idempotencia_primero_y_conflicto_de_intento(self):
        from .services_historial import guardar_escenario, ConflictoIntento
        entrada = self.entrada()
        a = self.guardar(entrada)
        with patch('rentabilidad.services_historial.leer_base', side_effect=AssertionError('live')):
            self.assertEqual(guardar_escenario(self.user, entrada).pk, a.pk)
            with self.assertRaises(ConflictoIntento):
                guardar_escenario(self.user, {**entrada, 'nombre':'cambiado'})

    def test_stale_y_firma_manipulada_no_guardan(self):
        for huella in ('invalid', signing.dumps('b'*64, salt='rentabilidad-escenario')):
            data = self.entrada()
            data['huella'] = huella
            with self.assertRaises(ValidationError):
                self.guardar(data)

    def test_actos_append_only_y_revision_no_se_copia(self):
        from .services_historial import registrar_acto
        a = self.guardar()
        data = dict(intento=uuid.uuid4(), tipo='REVISION', nota='Fuentes parciales.',
                    vigente_hasta=None, proxima_revision=None)
        acto = registrar_acto(self.user, a, data)
        self.assertEqual(registrar_acto(self.user, a, data).pk, acto.pk)
        self.assertFalse(acto.autor_distinto)
        with self.assertRaises(ValidationError):
            acto.delete()
        entrada = self.entrada()
        entrada['anterior_id'] = a.pk
        b = self.guardar(entrada)
        self.assertEqual(b.actos.count(), 0)

    def test_snapshot_invalido_rechazado_y_resultado_no_se_falsifica(self):
        a = self.guardar()
        a.pk = None
        a.intento = uuid.uuid4()
        a.base['secreto'] = 'x'
        with self.assertRaises(ValidationError):
            a.save()

    def test_seguimiento_no_asume_ausentes_cero(self):
        from .services_historial import seguimiento
        a = self.guardar()
        actual = base_fixture()
        actual['filas'] = []
        with patch('rentabilidad.services_historial.leer_base', return_value=actual):
            r = seguimiento(a)
        self.assertEqual(r['comparables'], [])
        self.assertEqual(len(r['no_comparables']), 1)
        self.assertIsNone(r['delta_venta'])

    def test_http_guarda_servidor_json_reintenta_y_conflicto409(self):
        from .models import EscenarioRentabilidad
        self.client.force_login(self.user)
        entrada = self.entrada()
        import json
        data = {'guardar-'+k: (json.dumps(v) if k=='filas' else '' if v is None else str(v)) for k,v in entrada.items()}
        data.update(base='falsa', resultado='9999999')
        url = '/rentabilidad/escenarios/guardar/'
        with patch('rentabilidad.services_historial.leer_base', return_value=base_fixture()):
            r = self.client.post(url, data, HTTP_ACCEPT='application/json')
        self.assertEqual(r.status_code, 200, r.content)
        self.assertTrue(r.json()['ok'])
        self.assertEqual(D(EscenarioRentabilidad.objects.get().resultado['venta1']), D('11'))
        with patch('rentabilidad.services_historial.leer_base', side_effect=AssertionError('live')):
            self.assertEqual(self.client.post(url, data).status_code, 200)
            data['guardar-nombre'] = 'Otro'
            self.assertEqual(self.client.post(url, data, HTTP_ACCEPT='application/json').status_code, 409)
        self.assertEqual(EscenarioRentabilidad.objects.count(), 1)
        self.assertEqual(self.client.get(url).status_code, 405)

    def test_http_lectura_no_relee_fuentes_y_actos_json(self):
        from .models import DecisionEscenarioRentabilidad
        self.client.force_login(self.user)
        a = self.guardar()
        with patch('rentabilidad.services_historial.leer_base', side_effect=AssertionError('live')):
            self.assertEqual(self.client.get('/rentabilidad/escenarios/').status_code, 200)
            r = self.client.get(f'/rentabilidad/escenarios/{a.pk}/')
            self.assertContains(r, 'Mismo', count=0)
            self.assertContains(r, 'no acredita cobertura completa')
        url = f'/rentabilidad/escenarios/{a.pk}/actos/'
        data = {'acto-intento':str(uuid.uuid4()), 'acto-tipo':'REVISION', 'acto-nota':'Limitaciones conservadas.'}
        r = self.client.post(url, data, HTTP_ACCEPT='application/json')
        self.assertEqual(r.status_code,200,r.content)
        self.assertIn('revisión propia', r.json()['html'])
        self.assertNotIn('revisión independiente', r.json()['html'])
        self.assertEqual(self.client.post(url, data).status_code,200)
        data['acto-nota']='Cambiado'
        self.assertEqual(self.client.post(url,data,HTTP_ACCEPT='application/json').status_code,409)
        self.assertEqual(DecisionEscenarioRentabilidad.objects.count(),1)
        self.assertEqual(self.client.get(url).status_code,405)

    def test_permisos_lectura_escritura_anonimo_y_csrf(self):
        from django.test import Client
        from .models import EscenarioRentabilidad
        self.assertEqual(self.client.get('/rentabilidad/escenarios/').status_code,302)
        self.client.force_login(self.user)
        with patch('rentabilidad.views_rentabilidad.can_view_rentabilidad', return_value=False):
            self.assertEqual(self.client.get('/rentabilidad/escenarios/').status_code,403)
        with patch('rentabilidad.views_rentabilidad.can_manage_rentabilidad', return_value=False):
            self.assertEqual(self.client.post('/rentabilidad/escenarios/guardar/',{}).status_code,403)
        csrf = Client(enforce_csrf_checks=True)
        csrf.force_login(self.user)
        response = csrf.post('/rentabilidad/escenarios/guardar/', {})
        self.assertNotEqual(response.status_code,200)
        self.assertEqual(EscenarioRentabilidad.objects.count(),0)

    def test_validacion_json_fecha_limite_y_resultados(self):
        from copy import deepcopy
        a = self.guardar()
        for mutate in (
                lambda e: e.base.update(periodo='2026-02-31'),
                lambda e: e.base['filas'][0].update(cantidad=3.0),
                lambda e: e.base['filas'][0].update(venta_neta='NaN'),
                lambda e: e.base['filas'][0].update(producto='x'*251),
                lambda e: e.resultado.update(venta1='999'),
                lambda e: e.hipotesis.update(extra='x'),
                lambda e: e.base.update(alcance='x'*2000001)):
            e = deepcopy(a)
            e.pk=None
            e._state.adding=True
            e.intento=uuid.uuid4()
            mutate(e)
            with self.assertRaises(ValidationError):
                e.save()

    def test_actos_fechas_invalidas_y_mutaciones_queryset(self):
        from .models import DecisionEscenarioRentabilidad
        from .services_historial import registrar_acto
        a = self.guardar()
        datos=dict(intento=uuid.uuid4(), tipo='DECISION', nota='Pendiente de revisión.',
            vigente_hasta=date(2000,1,1), proxima_revision=None)
        with self.assertRaises(ValidationError):
            registrar_acto(self.user,a,datos)
        datos.update(intento=uuid.uuid4(),vigente_hasta=None)
        acto=registrar_acto(self.user,a,datos)
        for mutate in (lambda: acto.save(), lambda: DecisionEscenarioRentabilidad.objects.all().update(nota='otro'),
            lambda: DecisionEscenarioRentabilidad.objects.all().delete(),
            lambda: DecisionEscenarioRentabilidad.objects.bulk_update([acto],['nota']),
            lambda: DecisionEscenarioRentabilidad.objects.bulk_create([acto])):
            with self.assertRaises(ValidationError):
                mutate()

    def test_seguimiento_comparable_exactitud_y_sin_escrituras(self):
        from django.db import connection
        from django.test.utils import CaptureQueriesContext
        from .services_historial import seguimiento
        a = self.guardar()
        actual=base_fixture()
        actual['filas'][0].update(cantidad=D('6'),venta_neta=D('30'))
        with patch('rentabilidad.services_historial.leer_base',return_value=actual), CaptureQueriesContext(connection) as q:
            r=seguimiento(a)
        row=r['comparables'][0]
        self.assertEqual(row['delta_venta'], D('19'))
        self.assertEqual(row['efecto_precio']+row['efecto_volumen'],row['delta_venta'])
        self.assertIn('Mezcla, costos',r['bloqueo'])
        self.assertFalse([x for x in q if x['sql'].lstrip().split()[0] in {'INSERT','UPDATE','DELETE'}])

    def test_snapshot_fiscal_sin_point_id_conserva_neto_y_origen(self):
        from .services_historial import guardar_escenario, reproducir
        b=base_fixture()
        b['filas'][0].update(producto_id=None,origen='contabilidad.FactVentaDiaria',
            venta_neta=D('100'),cantidad=D('1'),origen_ids=[11],origen_filas=[dict(id=11,
            sale_date=date(2026,10,1),sucursal_historica_id=1,receta_id=3,product_id=None,
            gross_amount=D('116'),tax_amount=D('16'),discount_amount=D('0'),quantity=D('1'),
            source_kind='fiscal')])
        entrada=self.entrada()
        entrada['precio_pct']=D('0')
        with patch('rentabilidad.services_historial.leer_base',return_value=b):
            a=guardar_escenario(self.user,entrada)
        self.assertEqual(reproducir(a)['venta1'],D('100'))
        fila=a.base['filas'][0]
        self.assertIsNone(fila['producto_id'])
        self.assertEqual(fila['origen_ids'],[11])
        self.assertEqual(fila['origen_filas'][0]['source_kind'],'fiscal')
        self.assertEqual(len(fila['origen_filas'][0]['source_hash']),64)

    def test_predecesor_inexistente_json_tipo_y_errores_async(self):
        import json
        from copy import deepcopy
        self.client.force_login(self.user)
        entrada=self.entrada()
        entrada['anterior_id']=999999999
        datos={'guardar-'+k:(json.dumps(v) if k=='filas' else '' if v is None else str(v)) for k,v in entrada.items()}
        with patch('rentabilidad.services_historial.leer_base',return_value=base_fixture()):
            r=self.client.post('/rentabilidad/escenarios/guardar/',datos,HTTP_ACCEPT='application/json')
        self.assertEqual(r.status_code,400,r.content)
        from .models import EscenarioRentabilidad
        self.assertEqual(EscenarioRentabilidad.objects.count(),0)
        a=self.guardar()
        for value in (None, [], 'texto'):
            e=deepcopy(a)
            e.pk=None
            e._state.adding=True
            e.intento=uuid.uuid4()
            e.base=value
            with self.assertRaises(ValidationError):
                e.save()
        r=self.client.post(f'/rentabilidad/escenarios/{a.pk}/actos/',
            {'acto-intento':str(uuid.uuid4()),'acto-tipo':'invalid','acto-nota':'Parcial'},HTTP_ACCEPT='application/json')
        self.assertEqual(r.status_code,400)
        self.assertIn('Tipo de acto',r.json()['toast']['message'])

    def test_guardar_solo_inserta_historial_y_simulacion_genera_uuid(self):
        from django.db import connection
        from django.test.utils import CaptureQueriesContext
        with CaptureQueriesContext(connection) as queries:
            self.guardar()
        writes=[q['sql'] for q in queries if q['sql'].lstrip().split()[0] in {'INSERT','UPDATE','DELETE'}]
        self.assertEqual(len(writes),1)
        self.assertIn('rentabilidad_escenariorentabilidad',writes[0])
        self.client.force_login(self.user)
        url='/rentabilidad/gestion-precios/?ejercicio=2026&mes=10&version=ORIGINAL'
        with patch('rentabilidad.views_escenarios.leer_base',return_value=base_fixture()):
            r=self.client.get(url)
            intento=r.context['form'].initial['intento']
            self.assertContains(r,'name="intento"')
            datos=dict(huella=r.context['form'].initial['huella'],intento=str(intento),
                filas=['a'*24],precio_pct='0',volumen_pct='0')
            r=self.client.post(url,datos)
            self.assertEqual(r.status_code,200,r.content)
            self.assertContains(r,'name="guardar-intento"')
            self.assertEqual(r.context['guardar_form'].initial['intento'],intento)
            self.assertNotEqual(r.context['form']['intento'].value(),str(intento))


    def test_seguimiento_identifica_sucursales_comparables_faltantes_y_fuera_de_seleccion(self):
        from copy import deepcopy
        from .services_historial import guardar_escenario, seguimiento
        original=base_fixture()
        original['filas'].append({**deepcopy(original['filas'][0]),'clave':'b'*24,
            'sucursal_id':2,'sucursal':'Sucursal segunda'})
        entrada=self.entrada()
        entrada['filas']=['a'*24,'b'*24]
        with patch('rentabilidad.services_historial.leer_base',return_value=original):
            escenario=guardar_escenario(self.user,entrada)
            resultado=seguimiento(escenario)
        self.assertEqual([(r['sucursal_id'],r['sucursal'],r['producto'],r['sku']) for r in resultado['comparables']],
            [(1,'Sucursal sintética','Pastel','A'),(2,'Sucursal segunda','Pastel','A')])
        actual=deepcopy(original)
        actual['filas'][1].update(clave='c'*24,sucursal_id=3,sucursal='Sucursal nueva')
        with patch('rentabilidad.services_historial.leer_base',return_value=actual):
            resultado=seguimiento(escenario)
            self.client.force_login(self.user)
            pagina=self.client.get(f'/rentabilidad/escenarios/{escenario.pk}/seguimiento/')
        faltante=resultado['no_comparables'][0]
        self.assertEqual((faltante['sucursal_id'],faltante['sucursal'],faltante['producto'],faltante['sku']),
            (2,'Sucursal segunda','Pastel','A'))
        nueva=resultado['fuera_seleccion'][0]
        self.assertEqual((nueva['sucursal_id'],nueva['sucursal'],nueva['sku']),(3,'Sucursal nueva','A'))
        self.assertContains(pagina,'Sucursal sintética')
        self.assertContains(pagina,'Sucursal segunda')
        self.assertContains(pagina,'Sucursal nueva')
        self.assertContains(pagina,'SKU')
        self.assertEqual(len(resultado['comparables']),1)



from django.test import TransactionTestCase


class HistorialConcurrenciaTests(TransactionTestCase):
    def test_guardados_y_actos_concurrentes_mismo_intento_no_duplican(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier
        from django.db import connections
        from . import services_historial as servicio
        from .models import EscenarioRentabilidad, DecisionEscenarioRentabilidad
        user = get_user_model().objects.create_superuser('hist-concurrente',password='fixture')
        entrada = dict(nombre='Concurrente',intento=uuid.uuid4(),periodo=date(2026,10,1),version='ORIGINAL',
            sucursal_id=None,anterior_id=None,filas=['a'*24],precio_pct=D('0'),volumen_pct=D('0'),
            huella=signing.dumps('a'*64,salt='rentabilidad-escenario'))
        crear_original=servicio._crear

        def correr(operacion):
            barrera=Barrier(2)
            def crear(*args,**kwargs):
                barrera.wait(timeout=10)
                return crear_original(*args,**kwargs)
            def trabajo(_):
                try:
                    autor=get_user_model().objects.get(pk=user.pk)
                    return operacion(autor).pk
                finally:
                    connections.close_all()
            with patch('rentabilidad.services_historial._crear',side_effect=crear), ThreadPoolExecutor(max_workers=2) as pool:
                ids=list(pool.map(trabajo,range(2)))
            self.assertEqual(ids[0],ids[1])
            return ids[0]

        with patch('rentabilidad.services_historial.leer_base',return_value=base_fixture()):
            ident=correr(lambda autor:servicio.guardar_escenario(autor,entrada))
        self.assertEqual(EscenarioRentabilidad.objects.count(),1)
        escenario=EscenarioRentabilidad.objects.get(pk=ident)
        datos=dict(intento=uuid.uuid4(),tipo='REVISION',nota='Sólo evidencia parcial.',vigente_hasta=None,proxima_revision=None)
        correr(lambda autor:servicio.registrar_acto(autor,escenario,datos))
        self.assertEqual(DecisionEscenarioRentabilidad.objects.count(),1)
