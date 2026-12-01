from datetime import date
from decimal import Decimal

from django.core.cache import cache
from django.test import TestCase

from core.models import Sucursal
from pos_bridge.models import PointBranch, PointDailySale, PointProduct
from reportes.analytics_service import mark_analytics_dirty
from reportes.models import AnalyticRefreshWindow, FactVentaDiaria
from ventas.services.sales_read_service import get_daily_sales_bulk, get_sales_range, get_sales_range_grouped


class DirtySalesReadTests(TestCase):
    day = date(2026, 11, 30)

    def setUp(self):
        cache.clear()
        self.branch = Sucursal.objects.create(codigo='YOY', nombre='Matriz', activa=True)
        self.point = PointBranch.objects.create(external_id='YOY', name='Matriz', erp_branch=self.branch)
        self.product = PointProduct.objects.create(external_id='YOY', name='Pastel')
        FactVentaDiaria.objects.create(fecha=self.day, sucursal=self.branch,
            producto_clave='YOY', cantidad=99, venta_total=999,
            source_kind=FactVentaDiaria.SOURCE_V2)
        mark_analytics_dirty(dataset=AnalyticRefreshWindow.DATASET_SALES,
            date_from=self.day, date_to=self.day, reason='Official sales changed')

    def test_dirty_copy_cannot_replace_current_official_rows_in_range_or_bars(self):
        PointDailySale.objects.create(branch=self.point, product=self.product,
            sale_date=self.day, quantity=2, total_amount=120,
            source_endpoint='/Report/PrintReportes?idreporte=3')
        selected = get_sales_range(start_date=self.day, end_date=self.day)
        self.assertEqual(selected['monto'], Decimal('120'))
        self.assertEqual(selected['source'], 'legacy')
        for dimension in ('branch', 'product'):
            with self.subTest(dimension=dimension):
                day = get_daily_sales_bulk(fechas=[self.day], dimension=dimension)['dates'][self.day.isoformat()]
                self.assertEqual(sum(row['amount'] for row in day['rows']), Decimal('120'))
                self.assertTrue(day['coverage_accepted'])
        for dimension in ('branch', 'product', 'month'):
            with self.subTest(grouped_dimension=dimension):
                grouped = get_sales_range_grouped(start_date=self.day, end_date=self.day, dimension=dimension)
                self.assertEqual(sum(row['total_sales'] for row in grouped['rows']), Decimal('120'))

    def test_dirty_copy_without_source_data_is_unavailable(self):
        selected = get_sales_range(start_date=self.day, end_date=self.day)
        self.assertFalse(selected['coverage_accepted'])
        self.assertEqual(selected['source'], 'none')
        for dimension in ('branch', 'product'):
            day = get_daily_sales_bulk(fechas=[self.day], dimension=dimension)['dates'][self.day.isoformat()]
            self.assertEqual(day['rows'], [])
            self.assertFalse(day['coverage_accepted'])

    def test_november_card_and_chart_keep_both_years_with_dirty_analytics(self):
        from reportes.executive_panels import build_closed_yoy_panel
        mark_analytics_dirty(dataset=AnalyticRefreshWindow.DATASET_SALES,
            date_from=date(2026, 11, 1), date_to=self.day, reason='November refreshed')
        for year, amount in ((2025, 100), (2026, 90)):
            for day in range(1, 31):
                PointDailySale.objects.create(branch=self.point, product=self.product,
                    sale_date=date(year, 11, day), quantity=1, total_amount=amount,
                    source_endpoint='/Report/PrintReportes?idreporte=3')
        panel = build_closed_yoy_panel(cutoff=self.day, months=6)
        for row in (panel['hero_row'], panel['rows'][-1]):
            self.assertEqual(row['amount'], Decimal('2700'))
            self.assertEqual(row['prev_amount'], Decimal('3000'))
            self.assertEqual(row['amount_delta_pct'], Decimal('-10'))
        self.assertEqual(panel['prev_year'], 2025)
