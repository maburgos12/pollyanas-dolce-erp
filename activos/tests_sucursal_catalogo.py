from io import BytesIO
from urllib.parse import parse_qs, urlsplit
from html.parser import HTMLParser

from django.contrib.auth import get_user_model
from django.contrib.auth.models import Group
from django.test import TestCase
from django.urls import reverse
from openpyxl import load_workbook

from core.access import ROLE_ALMACEN
from core.models import Sucursal
from .models import Activo


class CatalogoSucursalTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.admin = get_user_model().objects.create_superuser('catalogo_admin', password='test')
        cls.lector = get_user_model().objects.create_user('catalogo_lector')
        Group.objects.get_or_create(name=ROLE_ALMACEN)[0].user_set.add(cls.lector)
        cls.matriz = Sucursal.objects.create(codigo='MAT', nombre='Matriz')
        cls.cedis = Sucursal.objects.create(codigo='CED', nombre='CEDIS')
        cls.horno = Activo.objects.create(codigo='MAT-1', nombre='Horno Matriz', sucursal=cls.matriz, ubicacion='Cocina')
        cls.otro = Activo.objects.create(codigo='CED-1', nombre='Horno CEDIS', sucursal=cls.cedis, ubicacion='Cocina')
        cls.sin_sucursal = Activo.objects.create(codigo='SIN-1', nombre='Equipo pendiente', ubicacion='Matriz')
        cls.inactivo = Activo.objects.create(codigo='MAT-2', nombre='Horno inactivo', sucursal=cls.matriz, activo=False)

    def consulta(self, **filters):
        return self.client.get(reverse('activos:activos'), filters)

    def test_sucursal_filtra_para_gestor_y_lector_y_se_combina_con_busqueda(self):
        for user in (self.admin, self.lector):
            self.client.force_login(user)
            response = self.consulta(sucursal=str(self.matriz.pk), q='Horno')
            self.assertEqual([r['activo'].pk for r in response.context['activos_rows']], [self.horno.pk])
            self.assertContains(response, f'<option value="{self.matriz.pk}" selected>Matriz</option>', html=True)
            self.assertContains(response, '<div>Sucursal: Matriz</div>', html=True)
            response = self.consulta(sucursal=str(self.matriz.pk), solo_activos='0')
            self.assertEqual({r['activo'].pk for r in response.context['activos_rows']}, {self.horno.pk, self.inactivo.pk})

    def test_sin_sucursal_no_infiere_desde_ubicacion(self):
        self.client.force_login(self.admin)
        response = self.consulta(sucursal='SIN_SUCURSAL')
        self.assertEqual([r['activo'].pk for r in response.context['activos_rows']], [self.sin_sucursal.pk])
        self.assertContains(response, 'Sucursal: Sin sucursal asignada')

    def test_filtro_invalido_no_muestra_todas_las_sucursales(self):
        self.client.force_login(self.admin)
        for value in ('inexistente', '-1', '9' * 100, '١'):
            with self.subTest(value=value):
                response = self.consulta(sucursal=value)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.context['activos_rows'], [])

    def test_exportaciones_conservan_la_sucursal_y_su_detalle(self):
        self.client.force_login(self.admin)
        response = self.consulta(sucursal=str(self.matriz.pk))
        class Links(HTMLParser):
            urls = []
            def handle_starttag(self, tag, attrs):
                if tag == 'a':
                    self.urls.extend(value for key, value in attrs if key == 'href' and 'export=depuracion_' in value)
        links = Links()
        links.feed(response.content.decode())
        self.assertEqual(len(links.urls), 2)
        for url in links.urls:
            self.assertEqual(parse_qs(urlsplit(url).query)['sucursal'], [str(self.matriz.pk)])
            exported = self.client.get(url)
            if 'depuracion_csv' in url:
                content = exported.content.decode('utf-8-sig')
                self.assertIn(self.horno.codigo, content)
                self.assertNotIn(self.otro.codigo, content)
            else:
                rows = list(load_workbook(BytesIO(exported.content), read_only=True).active.values)
                self.assertEqual(len(rows), 2)
                self.assertIn(self.horno.codigo, rows[1])
