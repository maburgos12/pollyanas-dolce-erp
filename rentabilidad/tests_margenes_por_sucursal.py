"""
Tests: márgenes por sucursal y exclusión de CEDIS del panel comercial.

Criterios de aceptación verificados:
  (1) CEDIS no aparece como tienda comercial en la tabla de filas;
      su costo/merma sí suma al total empresa.
  (2) Margen por sucursal usa validez de SU propia fuente/costo;
      sucursal sin pendientes muestra margen aunque otras sí los tengan.
  (3) Global permanece N/D cuando hay pendientes comerciales.
  (4) Septiembre (legacySep): CEDIS excluido de la tabla, nota de trazabilidad presente.
"""
from datetime import date
from decimal import Decimal as D
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import TestCase

from core.models import Sucursal
from reportes.models import CentroCosto, FactVentaDiaria
from reportes.services_rentabilidad_mensual import _sucursales_centrales


# ── 1. Clasificación de centrales ──────────────────────────────────────────

class TestCedisClassification(TestCase):
    """_sucursales_centrales() identifica CEDIS por código canónico."""

    @classmethod
    def setUpTestData(cls):
        cls.suc_cedis, _ = Sucursal.objects.get_or_create(
            codigo='CEDIS', defaults={'nombre': 'CEDIS', 'activa': True},
        )
        cls.suc_a, _ = Sucursal.objects.get_or_create(
            codigo='TIENDA-A-MPS', defaults={'nombre': 'Tienda A', 'activa': True},
        )
        # CentroCosto CEDIS → tipo CEDIS → no es TIPO_SUCURSAL → queda en centrales
        CentroCosto.objects.get_or_create(
            codigo='CC-CEDIS-MPS',
            defaults=dict(nombre='CEDIS', tipo=CentroCosto.TIPO_CEDIS,
                          sucursal=cls.suc_cedis, activo=True),
        )
        # CentroCosto comercial → TIPO_SUCURSAL → queda en comerciales
        CentroCosto.objects.get_or_create(
            codigo='CC-A-MPS',
            defaults=dict(nombre='Tienda A', tipo=CentroCosto.TIPO_SUCURSAL,
                          sucursal=cls.suc_a, activo=True),
        )

    def test_cedis_canonico_es_central(self):
        centrales = _sucursales_centrales()
        self.assertIn(self.suc_cedis.pk, centrales)

    def test_tienda_comercial_no_es_central(self):
        centrales = _sucursales_centrales()
        self.assertNotIn(self.suc_a.pk, centrales)


# ── 2. Per-branch sales confidence (sucursal_id param) ─────────────────────

class TestPerBranchSalesConfidence(TestCase):
    """build_sales_confidence(sucursal_id=X) scopes missing-row check to that branch.

    Scenario: Tienda A has a sale with a known recipe cost (Nov 2026);
    Tienda B has a sale with no cost evidence.
    Expected: A margin != None, B margin = None, global margin = None.
    """

    @classmethod
    def setUpTestData(cls):
        from recetas.models import Receta
        from reportes.models import RecetaCostoHistoricoMensual

        cls.suc_a, _ = Sucursal.objects.get_or_create(
            codigo='TIENDA-A-PBS', defaults={'nombre': 'Tienda A PBS', 'activa': True},
        )
        cls.suc_b, _ = Sucursal.objects.get_or_create(
            codigo='TIENDA-B-PBS', defaults={'nombre': 'Tienda B PBS', 'activa': True},
        )
        cls.recipe = Receta.objects.create(
            nombre='Pastel PBS test', hash_contenido='pastel_pbs_test_mps_nov26',
        )
        RecetaCostoHistoricoMensual.objects.create(
            receta=cls.recipe, periodo=date(2026, 11, 1),
            costo_total=D('30.00'), coverage_pct=100,
        )
        # Tienda A: sale backed by a recipe with a known monthly cost
        FactVentaDiaria.objects.create(
            fecha=date(2026, 11, 15), sucursal=cls.suc_a,
            producto_clave=f'receta:{cls.recipe.pk}',
            producto_nombre='Pastel PBS',
            receta=cls.recipe, source_kind='V2_FACT',
            cantidad=D('10'), venta_neta=D('1000'), venta_total=D('1000'),
        )
        # Tienda B: sale with no product cost registered anywhere
        FactVentaDiaria.objects.create(
            fecha=date(2026, 11, 15), sucursal=cls.suc_b,
            producto_clave='unknown-product-pbs-mps',
            producto_nombre='Sin costo PBS',
            source_kind='V2_FACT',
            cantidad=D('5'), venta_neta=D('500'), venta_total=D('500'),
        )

    def _conf(self, sucursal_id=None):
        from reportes.sales_confidence import build_sales_confidence
        return build_sales_confidence(
            start_date=date(2026, 11, 1), end_date=date(2026, 11, 30),
            sucursal_id=sucursal_id,
        )

    def test_tienda_a_con_costo_muestra_margen(self):
        result = self._conf(self.__class__.suc_a.pk)
        self.assertIsNotNone(result['margin'], 'Tienda A debe tener margen calculado')

    def test_tienda_b_sin_costo_oculta_margen(self):
        result = self._conf(self.__class__.suc_b.pk)
        self.assertIsNone(result['margin'], 'Tienda B sin costo: margin debe ser None')
        self.assertGreater(result['missing_cost_rows'], 0)

    def test_global_bloqueado_por_pendientes_de_b(self):
        """El margen global es None cuando alguna sucursal tiene costos faltantes."""
        result = self._conf()
        self.assertIsNone(result['margin'], 'Global debe ser None mientras B tenga pendientes')

    def _dashboard(self):
        from control.models import MermaMensualSucursal
        self.client.force_login(get_user_model().objects.create_superuser('margen-native-get'))
        central, _ = Sucursal.objects.get_or_create(codigo='CEDIS', defaults={'nombre': 'CEDIS'})
        MermaMensualSucursal.objects.get_or_create(
            periodo=date(2026, 11, 1), sucursal=central,
            nombre_producto='Merma del centro',
            defaults={'unidades_merma': 1, 'costo_merma': D('19')},
        )
        return self.client.get('/rentabilidad/?periodo=2026-11')

    def test_get_conserva_margen_individual_y_merma_central_una_vez(self):
        response = self._dashboard()
        self.assertEqual(response.status_code, 200)
        ctx = response.context
        items = {i['obj'].sucursal_id: i for i in ctx['sucursales_data']}
        self.assertTrue(items[self.suc_a.pk]['margen_disponible'])
        self.assertEqual(items[self.suc_a.pk]['obj'].porcentaje_margen_bruto, D('70'))
        self.assertFalse(items[self.suc_b.pk]['margen_disponible'])
        self.assertFalse(ctx['totales']['margen_disponible'])
        self.assertEqual(ctx['totales']['costo_variable'], D('319'))
        self.assertEqual(ctx['sucursales_count'], 2)
        self.assertEqual(sum(ctx['conteo_estados'].values()), 2)
        self.assertEqual([i['obj'].sucursal_id for i in ctx['diagnostico']['ranking_margen']], [self.suc_a.pk])
        self.assertContains(response, '70.00%')
        self.assertContains(response, 'class="central-row"', count=1)
        # La única mención central en la tabla es la fila explicativa, no una tienda.
        from html.parser import HTMLParser
        class Rows(HTMLParser):
            def __init__(self):
                super().__init__(); self.central = False; self.rows = []; self.current = []
            def handle_starttag(self, tag, attrs):
                if tag == 'tr':
                    self.central = dict(attrs).get('class') == 'central-row'; self.current = []
            def handle_data(self, data):
                self.current.append(data)
            def handle_endtag(self, tag):
                if tag == 'tr': self.rows.append((self.central, ''.join(self.current)))
        parsed = Rows(); parsed.feed(response.content.decode())
        self.assertFalse([text for central, text in parsed.rows if not central and 'CEDIS' in text])

    def test_get_merma_central_sin_costo_bloquea_solo_total(self):
        from control.models import MermaMensualSucursal
        FactVentaDiaria.objects.filter(sucursal=self.suc_b).delete()
        central, _ = Sucursal.objects.get_or_create(codigo='CEDIS', defaults={'nombre': 'CEDIS'})
        MermaMensualSucursal.objects.create(periodo=date(2026, 11, 1), sucursal=central,
            nombre_producto='Merma desconocida', unidades_merma=1, costo_merma=0)
        response = self._dashboard()
        self.assertEqual(response.status_code, 200)
        self.assertFalse(response.context['totales']['margen_disponible'])
        tienda = next(i for i in response.context['sucursales_data'] if i['obj'].sucursal_id == self.suc_a.pk)
        self.assertTrue(tienda['margen_disponible'])
        self.assertContains(response, 'Merma sin costo: Merma desconocida')

    def test_get_discrepancia_ajena_no_oculta_margen_respaldado(self):
        # Sólo se sustituye la conciliación externa: ventas/costos siguen siendo nativos.
        from reportes.sales_confidence import reconcile_branch_sales
        def diferencia_b(**kwargs):
            rows = [dict(row) for row in kwargs['snapshot_rows']]
            for row in rows:
                if row['branch_id'] == self.suc_b.pk: row['total'] += 1
            return reconcile_branch_sales(source_rows=kwargs['source_rows'], snapshot_rows=rows)
        with patch('rentabilidad.views_rentabilidad.reconcile_branch_sales', side_effect=diferencia_b):
            response = self._dashboard()
        self.assertEqual(response.status_code, 200)
        self.assertFalse(response.context['fuente_estado']['cuadra'])
        items = {i['obj'].sucursal_id: i for i in response.context['sucursales_data']}
        self.assertTrue(items[self.suc_a.pk]['margen_disponible'])
        self.assertFalse(items[self.suc_b.pk]['margen_disponible'])

    def test_get_conserva_guarda_de_ventas_antes_de_apertura(self):
        Sucursal.objects.filter(pk=self.suc_a.pk).update(fecha_apertura=date(2026, 12, 1))
        response = self._dashboard()
        self.assertEqual(response.status_code, 200)
        item = next(i for i in response.context['sucursales_data'] if i['obj'].sucursal_id == self.suc_a.pk)
        self.assertFalse(item['margen_disponible'])


# ── 3. Dashboard septiembre legacy: CEDIS excluido de tabla comercial ───────

class TestDashboardSepLegacyCedis(TestCase):
    """GET /rentabilidad/?periodo=2026-09 con cierre patched: CEDIS no en tabla comercial."""

    @classmethod
    def setUpTestData(cls):
        cls.user = get_user_model().objects.create_superuser(
            'test_sep_mps', password='pass',
        )
        cls.suc_cedis, _ = Sucursal.objects.get_or_create(
            codigo='CEDIS', defaults={'nombre': 'CEDIS', 'activa': True},
        )
        cls.suc_t, _ = Sucursal.objects.get_or_create(
            codigo='TIENDA-T-MPS', defaults={'nombre': 'Tienda Test', 'activa': True},
        )
        CentroCosto.objects.get_or_create(
            codigo='CC-CEDIS-SEP',
            defaults=dict(nombre='CEDIS', tipo=CentroCosto.TIPO_CEDIS,
                          sucursal=cls.suc_cedis, activo=True),
        )
        CentroCosto.objects.get_or_create(
            codigo='CC-T-SEP',
            defaults=dict(nombre='Tienda Test', tipo=CentroCosto.TIPO_SUCURSAL,
                          sucursal=cls.suc_t, activo=True),
        )

    def setUp(self):
        self.client.force_login(self.user)

    def _cierre(self):
        return {
            'detalle': [
                {
                    'mes': 9, 'sucursal_id': self.suc_t.pk, 'nombre': 'Tienda Test',
                    'etapa': 'Rentable',
                    'ventas': D('100000'), 'costos': D('44000'), 'produccion': D('0'),
                    'gasto_directo': D('15000'), 'administracion': D('5000'),
                    'logistica': D('3000'), 'utilidad': D('33000'),
                    'combustible': D('1000'), 'desglose_directo': [],
                },
                {
                    'mes': 9, 'sucursal_id': self.suc_cedis.pk, 'nombre': 'CEDIS',
                    'etapa': 'Centro central',
                    'ventas': D('0'), 'costos': D('2000'), 'produccion': D('0'),
                    'gasto_directo': D('0'), 'administracion': D('0'),
                    'logistica': D('0'), 'utilidad': D('-2000'),
                    'combustible': None, 'desglose_directo': [],
                },
            ],
            'errores': [],
        }

    def _get(self, qs=''):
        with patch('rentabilidad.views_rentabilidad.leer_cierre_conciliado',
                   return_value=self._cierre()):
            return self.client.get(f'/rentabilidad/?periodo=2026-09{qs}')

    def test_cedis_excluido_de_tabla_commercial_filas(self):
        """CEDIS marcado como es_central; Tienda Test visible y no es central."""
        resp = self._get()
        self.assertEqual(resp.status_code, 200)
        filas = resp.context['filas']
        tienda = next((f for f in filas if f['sucursal_id'] == self.suc_t.pk), None)
        self.assertIsNotNone(tienda, 'Tienda Test debe estar en filas')
        self.assertFalse(tienda.get('es_central'), 'Tienda Test no debe ser central')
        cedis = next((f for f in filas if f['sucursal_id'] == self.suc_cedis.pk), None)
        self.assertIsNotNone(cedis, 'CEDIS debe estar en filas (para el total)')
        self.assertTrue(cedis.get('es_central'), 'CEDIS debe ser central')
        self.assertContains(resp, f'href="/rentabilidad/?periodo=2026-09&amp;sucursal={self.suc_t.pk}"')
        self.assertNotContains(resp, f'href="/rentabilidad/?periodo=2026-09&amp;sucursal={self.suc_cedis.pk}"')

    def test_total_incluye_costos_cedis(self):
        """Los costos de CEDIS ($2000) siguen sumando al total empresa."""
        resp = self._get()
        total = resp.context['total']
        # Total costos = 44000 (tienda) + 2000 (CEDIS)
        self.assertEqual(total['costos'], D('46000'))

    def test_nota_trazabilidad_cedis_presente(self):
        """La nota de trazabilidad del centro central aparece en el HTML."""
        resp = self._get()
        self.assertContains(resp, 'Centro central')

    def test_cedis_visible_cuando_se_filtra_directamente(self):
        """Si el usuario filtra por CEDIS, su fila aparece en contexto."""
        resp = self._get(f'&sucursal={self.suc_cedis.pk}')
        self.assertEqual(resp.status_code, 200)
        filas = resp.context['filas']
        self.assertEqual(len(filas), 1)
        self.assertEqual(filas[0]['sucursal_id'], self.suc_cedis.pk)
        self.assertContains(resp, f'href="/rentabilidad/?periodo=2026-09&amp;sucursal={self.suc_cedis.pk}"')
