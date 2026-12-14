from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse
from core.models import Sucursal, UserProfile
from inventario.models_conteos import AccesoConteoSucursal


class CapitalHumanoComodinesTests(TestCase):
    def setUp(self):
        U = get_user_model()
        self.admin = U.objects.create_superuser('rh-admin', 'rh@example.invalid', 'test')
        self.user = U.objects.create_user('comodin')
        self.main = Sucursal.objects.create(codigo='RH-M', nombre='Principal')
        self.extra = Sucursal.objects.create(codigo='RH-E', nombre='Cobertura')
        self.profile, _ = UserProfile.objects.update_or_create(user=self.user, defaults={'sucursal': self.main})
        self.url = reverse('rrhh:usuario_inventarios', args=[self.user.pk])
        self.client.force_login(self.admin)

    def test_rh_guarda_y_muestra_cobertura_sin_ampliar_otros_permisos(self):
        r = self.client.post(self.url, {'comodin': 'on', 'sucursales': [self.extra.pk]}, HTTP_ACCEPT='application/json')
        self.assertEqual(r.status_code, 200, r.content)
        self.assertTrue(r.json()['ok'])
        grant = AccesoConteoSucursal.objects.get(user=self.user, sucursal=self.extra)
        self.assertTrue(grant.activo and grant.capturar)
        self.assertFalse(grant.revisar)
        self.profile.refresh_from_db()
        self.assertEqual(self.profile.sucursal, self.main)
        self.assertFalse(self.user.is_staff or self.user.is_superuser)
        self.assertFalse(self.user.groups.exists())
        page = self.client.get(self.url)
        self.assertEqual(set(page.context['form'].initial['sucursales']), {self.extra.pk})
        self.assertContains(page, 'Comodín de inventarios')

    def test_desactivar_retira_captura_y_conserva_revision_existente(self):
        grant = AccesoConteoSucursal.objects.create(user=self.user, sucursal=self.extra, capturar=True, revisar=True)
        self.assertEqual(self.client.post(self.url, {}).status_code, 302)
        grant.refresh_from_db()
        self.assertFalse(grant.capturar)
        self.assertTrue(grant.revisar and grant.activo)

    def test_retiro_sin_revision_desactiva_acceso_y_conserva_historial(self):
        grant = AccesoConteoSucursal.objects.create(user=self.user, sucursal=self.extra, capturar=True)
        self.client.post(self.url, {})
        grant.refresh_from_db()
        self.assertFalse(grant.activo or grant.capturar)

    def test_sucursal_invalida_no_guarda_parcialmente(self):
        r = self.client.post(self.url, {'comodin': 'on', 'sucursales': [self.extra.pk, 9999999]}, HTTP_ACCEPT='application/json')
        self.assertEqual(r.status_code, 400)
        self.assertFalse(AccesoConteoSucursal.objects.filter(user=self.user).exists())

    def test_sucursal_en_preparacion_no_se_autoriza(self):
        self.extra.en_preparacion = True
        self.extra.save()
        r = self.client.post(self.url, {'comodin': 'on', 'sucursales': [self.extra.pk]})
        self.assertEqual(r.status_code, 400)
        self.assertFalse(AccesoConteoSucursal.objects.filter(user=self.user).exists())

    def test_comodin_exige_cobertura(self):
        self.assertEqual(self.client.post(self.url, {'comodin': 'on'}).status_code, 400)

    def test_sin_permiso_rh_no_puede_consultar_ni_ampliar_acceso(self):
        self.client.force_login(self.user)
        self.assertEqual(self.client.get(self.url).status_code, 403)
        self.assertEqual(self.client.post(self.url, {'comodin': 'on', 'sucursales': [self.extra.pk]}).status_code, 403)
        self.assertFalse(AccesoConteoSucursal.objects.filter(user=self.user).exists())
