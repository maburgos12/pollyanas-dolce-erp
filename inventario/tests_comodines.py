import json
from datetime import date
from uuid import uuid4
from django.contrib.auth import get_user_model
from django.test import TestCase
from core.models import Sucursal, UserProfile
from inventario.conteos_access import sucursales_app
from inventario.models_conteos import AccesoConteoSucursal, ConteoSucursal
from inventario.services_conteos import preparar_conteo
from pos_bridge.models import PointProduct
from pos_bridge.services.product_count_units import COUNT_UNIT_KEY, catalog_count_unit


class AppComodinesTests(TestCase):
    def setUp(self):
        U = get_user_model()
        self.user = U.objects.create_user('comodin-app')
        self.other = U.objects.create_user('responsable-app')
        self.main = Sucursal.objects.create(codigo='AC-M', nombre='Principal')
        self.extra = Sucursal.objects.create(codigo='AC-E', nombre='Cobertura')
        self.denied = Sucursal.objects.create(codigo='AC-D', nombre='Ajena')
        UserProfile.objects.update_or_create(user=self.user, defaults={'sucursal': self.main})
        UserProfile.objects.update_or_create(user=self.other, defaults={'sucursal': self.extra})
        self.grant = AccesoConteoSucursal.objects.create(user=self.user, sucursal=self.extra, capturar=True)
        self.product = PointProduct.objects.create(external_id='AC100', sku='AC100', name='Producto', metadata={COUNT_UNIT_KEY: catalog_count_unit({'Codigo': 'AC100', 'Unidad': 'PZA'})})
        self.client.force_login(self.user)

    def prepare(self, **extra):
        body = {'fecha': date.today().isoformat(), 'titulo': 'Cobertura', 'request_id': str(uuid4()), 'articulos_json': json.dumps([{'producto_id': self.product.pk}]), 'sucursal_inventario': self.extra.pk}
        body.update(extra)
        return self.client.post('/app/conteos/preparar/', body, HTTP_ACCEPT='application/json')

    def test_selector_solo_contiene_autorizadas_y_no_modifica_perfil(self):
        r = self.client.get('/app/conteos/', {'sucursal': self.extra.pk})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.context['sucursal_asignada'], self.extra)
        self.assertEqual(set(r.context['sucursales_autorizadas']), {self.main, self.extra})
        self.assertContains(r, f'?sucursal={self.extra.pk}')
        self.assertEqual(UserProfile.objects.get(user=self.user).sucursal, self.main)

    def test_preparar_iniciar_y_guardar_en_cobertura(self):
        r = self.prepare()
        self.assertEqual(r.status_code, 200, r.content)
        self.assertTrue(r.json()['ok'])
        count = ConteoSucursal.objects.get(sucursal=self.extra, responsable=self.user)
        detail = self.client.get(r.json()['redirect'])
        self.assertEqual(detail.status_code, 200)
        self.assertTrue(detail.context['editable'])
        self.assertIn(f'?sucursal={self.extra.pk}', detail.context['lista_url'])
        for action in ('iniciar', 'guardar'):
            count.refresh_from_db()
            body = {'action': action, 'version': count.version, 'request_id': str(uuid4())}
            if action == 'guardar':
                body['lecturas_json'] = json.dumps({str(count.lineas.get().pk): {'cantidad': '2'}})
            response = self.client.post(f'/app/conteos/{count.pk}/accion/', body, HTTP_ACCEPT='application/json')
            self.assertEqual(response.status_code, 200, response.content)
        self.assertEqual(count.lineas.get().lecturas.get().cantidad, 2)

    def test_revocar_bloquea_detalle_catalogo_y_guardado(self):
        self.prepare()
        count = ConteoSucursal.objects.get(responsable=self.user)
        self.grant.capturar = False
        self.grant.save()
        for suffix in ('', 'catalogo/?q=Producto'):
            self.assertEqual(self.client.get(f'/app/conteos/{count.pk}/{suffix}').status_code, 404)
        self.assertEqual(self.client.post(f'/app/conteos/{count.pk}/accion/', {'action': 'iniciar', 'version': 1, 'request_id': str(uuid4())}).status_code, 404)
        revoked = self.prepare()
        self.assertEqual(revoked.status_code, 403)
        self.assertFalse(revoked.json()['ok'])
        self.assertIn('acceso', revoked.json()['toast']['message'])

    def test_no_se_puede_elegir_sucursal_ajena_ni_responsable(self):
        self.assertEqual(self.client.get('/app/conteos/', {'sucursal': self.denied.pk}).status_code, 403)
        self.assertEqual(self.prepare(sucursal_inventario=self.denied.pk).status_code, 403)
        self.assertEqual(self.prepare(responsable=self.other.pk).status_code, 403)
        self.assertEqual(self.prepare(sucursal=self.extra.pk).status_code, 403)
        self.assertFalse(ConteoSucursal.objects.filter(responsable=self.user).exists())

    def test_permiso_solo_revision_no_habilita_captura_app(self):
        self.grant.capturar = False
        self.grant.revisar = True
        self.grant.save()
        self.assertEqual(set(sucursales_app(self.user)), {self.main})
        self.assertEqual(self.prepare().status_code, 403)

    def test_comodin_sin_principal_puede_usar_cobertura(self):
        UserProfile.objects.filter(user=self.user).update(sucursal=None)
        r = self.client.get('/app/conteos/')
        self.assertEqual(r.context['sucursal_asignada'], self.extra)
        self.assertEqual(self.prepare().status_code, 200)

    def test_inactiva_o_en_preparacion_desaparece_y_no_acepta_post(self):
        self.extra.en_preparacion = True
        self.extra.save()
        self.assertEqual(set(sucursales_app(self.user)), {self.main})
        self.assertEqual(self.prepare().status_code, 403)

    def test_usuario_sin_coberturas_conserva_flujo_principal(self):
        self.grant.activo = False
        self.grant.save()
        r = self.client.get('/app/conteos/')
        self.assertNotContains(r, 'id="sucursal-inventario"')
        body = {'fecha': date.today().isoformat(), 'titulo': 'Principal', 'request_id': str(uuid4()), 'articulos_json': json.dumps([{'producto_id': self.product.pk}])}
        r = self.client.post('/app/conteos/preparar/', body, HTTP_ACCEPT='application/json')
        self.assertTrue(r.json()['ok'])
        self.assertEqual(ConteoSucursal.objects.get(responsable=self.user).sucursal, self.main)
