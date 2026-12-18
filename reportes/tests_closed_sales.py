from datetime import date, datetime, timedelta
from decimal import Decimal
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import RequestFactory, TestCase
from django.urls import reverse
from django.utils import timezone

from core.models import Sucursal
from pos_bridge.models import PointBranch, PointDailyBranchIndicator, PointExtractionLog, PointSyncJob
from reportes.dashboard_sales_dataset import get_dashboard_sales_dataset
from reportes.models import ConfirmacionOperacionSucursal, CorteOficialDiario


class ClosedSalesTests(TestCase):
    today = date(2026, 9, 7)

    def setUp(self):
        self.branches = []
        for code in ('MATRIZ', 'COLOSIO'):
            branch = Sucursal.objects.create(codigo=code, nombre=code, activa=True)
            self.branches.append(PointBranch.objects.create(
                external_id=f"TEST-{code}", name=code, erp_branch=branch,
                status=PointBranch.STATUS_ACTIVE,
            ))

    def close_day(self, day, branches=None, status=PointSyncJob.STATUS_SUCCESS, started_day=None):
        start = timezone.make_aware(datetime.combine(started_day or day + timedelta(days=1), datetime.min.time()))
        job = PointSyncJob.objects.create(job_type=PointSyncJob.JOB_TYPE_SALES,
            status=status, started_at=start, finished_at=start + timedelta(minutes=5))
        for branch in branches if branches is not None else self.branches:
            PointDailyBranchIndicator.objects.create(branch=branch, sync_job=job,
                indicator_date=day, total_amount=Decimal('100'), total_tickets=1)
        return job

    def cutoff(self):
        from reportes.closed_sales import latest_closed_sales_date
        return latest_closed_sales_date(today=self.today)

    def test_prepared_branch_preserves_cutoff_amount_and_tickets(self):
        day = date(2026,9,6)
        self.close_day(day)
        before = get_dashboard_sales_dataset(today=self.today, daily_only=True)['daily_sales_snapshot']
        branch = Sucursal.objects.create(codigo='NARANJO', nombre='Sucursal Naranjo', en_preparacion=True)
        after = get_dashboard_sales_dataset(today=self.today, daily_only=True)['daily_sales_snapshot']
        self.assertEqual(self.cutoff(), day)
        for key in ('date','total_amount','total_tickets','avg_ticket'):
            self.assertEqual(before[key], after[key])
        self.assertFalse(PointDailyBranchIndicator.objects.filter(branch__erp_branch=branch).exists())
        branch.en_preparacion = False
        branch.fecha_apertura = self.today
        branch.save()
        self.assertEqual(self.cutoff(), day)
        self.close_day(self.today)
        from reportes.closed_sales import latest_closed_sales_date
        self.assertEqual(latest_closed_sales_date(today=self.today + timedelta(days=1)),day)

    def test_today_never_advances_closed_cutoff(self):
        self.close_day(date(2026, 9, 6))
        self.close_day(self.today)
        self.assertEqual(self.cutoff(), date(2026, 9, 6))

    def test_missing_branch_retains_previous_complete_day(self):
        self.close_day(date(2026, 9, 5))
        self.close_day(date(2026, 9, 6), self.branches[:1])
        self.assertEqual(self.cutoff(), date(2026, 9, 5))

    def official_report(self, day, branch, *, status=PointSyncJob.STATUS_SUCCESS, downloaded=1, started_day=None, rows_imported=0):
        start = timezone.make_aware(datetime.combine(started_day or day + timedelta(days=1), datetime.min.time()))
        job = PointSyncJob.objects.create(job_type=PointSyncJob.JOB_TYPE_SALES,
            status=status, started_at=start, finished_at=start + timedelta(minutes=1))
        PointExtractionLog.objects.create(sync_job=job, level=PointExtractionLog.LEVEL_INFO,
            message=f'Backfill oficial {branch.external_id} {day.isoformat()}', context={
                'branch_external_id': branch.external_id, 'sale_date': day.isoformat(),
                'rows_imported': rows_imported, 'reports_downloaded': downloaded,
            })
        return job

    def test_official_report_with_sales_without_indicator_keeps_tickets_pending(self):
        day = date(2026, 9, 6)
        self.close_day(day, self.branches[:1])
        self.official_report(day, self.branches[1], rows_imported=1)
        self.assertEqual(self.cutoff(), day)
        snapshot = get_dashboard_sales_dataset(today=self.today, months=1)['daily_sales_snapshot']
        self.assertFalse(snapshot['tickets_available'])
        self.assertIsNone(snapshot['avg_ticket'])
        self.assertIsNone(snapshot['total_tickets'])
        self.assertIn(self.branches[1].erp_branch.nombre, snapshot['detail'])
        self.assertFalse(PointDailyBranchIndicator.objects.filter(branch=self.branches[1], indicator_date=day).exists())
        with patch('reportes.dashboard_sales_dataset.point_sales_month_total') as monthly:
            daily = get_dashboard_sales_dataset(today=self.today, daily_only=True)
        monthly.assert_not_called()
        self.assertEqual(daily['monthly_sales_rows'], [])
        self.assertEqual(daily['latest_date'], day)
        self.assertEqual(
            {field: value for field, value in daily['daily_sales_snapshot'].items() if not field.startswith('month_')},
            {field: value for field, value in snapshot.items() if not field.startswith('month_')},
        )

    def test_incomplete_indicator_amount_cannot_replace_official_sales(self):
        from reportes.models import FactVentaDiaria
        day = date(2026, 9, 6)
        self.close_day(day, self.branches[:1])
        self.official_report(day, self.branches[1])
        for branch in self.branches:
            FactVentaDiaria.objects.create(fecha=day, sucursal=branch.erp_branch,
                producto_clave="TEST", cantidad=1, venta_total=Decimal("100"),
                source_kind=FactVentaDiaria.SOURCE_AUTHORITATIVE)
        snapshot = get_dashboard_sales_dataset(today=self.today, months=1)['daily_sales_snapshot']
        self.assertEqual(snapshot['total_amount'], Decimal('200'))
        self.assertIsNone(snapshot['avg_ticket'])
        CorteOficialDiario.objects.create(corte_date=day, total_amount=250)
        snapshot = get_dashboard_sales_dataset(today=self.today, months=1)['daily_sales_snapshot']
        self.assertEqual(snapshot['total_amount'], Decimal('250'))
        self.assertIsNone(snapshot['total_tickets'])

    def test_empty_official_reports_close_the_day_as_zero_without_showing_nd(self):
        day = date(2026, 9, 6)
        for branch in self.branches:
            self.official_report(day, branch)
        self.assertEqual(self.cutoff(), day)
        snapshot = get_dashboard_sales_dataset(today=self.today, daily_only=True)["daily_sales_snapshot"]
        self.assertEqual(snapshot["total_amount"], Decimal("0.00"))
        self.assertEqual(snapshot["total_tickets"], 0)
        self.assertTrue(snapshot["zero_ticket_cut"])
        self.assertIsNone(snapshot["avg_ticket"])
        from django.template.loader import render_to_string
        html = render_to_string("core/partials/dashboard_cut_tickets.html", {"daily_sales_snapshot": snapshot})
        self.assertIn("Sin tickets", html)
        self.assertNotIn("N/D", html)

    def test_official_zero_recovers_ticket_average_before_operational_confirmation(self):
        day = self.today - timedelta(days=1)
        branch = self.branches[1]
        self.close_day(day, self.branches[:1])
        PointDailyBranchIndicator.objects.update(total_amount=Decimal("136185.00"), total_tickets=429)
        self.official_report(day, branch)
        snapshot = get_dashboard_sales_dataset(today=self.today, daily_only=True)["daily_sales_snapshot"]
        self.assertEqual(snapshot["avg_ticket"], Decimal("317.45"))
        self.assertEqual(snapshot["total_tickets"], 429)
        self.assertEqual(snapshot["missing_ticket_branches"], [])
        self.assertFalse(ConfirmacionOperacionSucursal.objects.exists())

        user = get_user_model().objects.create_superuser(username="direccion", password=None)
        self.client.force_login(user)
        form = {"action": "confirm_branch_operation", "fecha": day.isoformat(),
                "sucursal": branch.erp_branch_id, "cerrada": "si"}
        url = reverse("dashboard") + "?months=9"
        with patch("core.views.timezone.localdate", return_value=self.today):
            # Preserve explicit dates used to validate the Point job.
            with patch("reportes.closed_sales.timezone.localdate", side_effect=lambda value=None: value.date() if value else self.today):
                first = self.client.post(url, form, HTTP_ACCEPT="application/json")
                retry = self.client.post(url, form, HTTP_ACCEPT="application/json")
                conflict = self.client.post(url, {**form, "cerrada": "no"}, HTTP_ACCEPT="application/json")
        self.assertEqual(first.status_code, 200)
        self.assertTrue(first.json()["redirect"].endswith("?months=9#dashboard-ticket-confirmacion"))
        self.assertEqual(retry.status_code, 200)
        self.assertEqual(conflict.status_code, 409)
        receipt = ConfirmacionOperacionSucursal.objects.get()
        self.assertEqual((receipt.fecha, receipt.sucursal_id, receipt.autor_id), (day, branch.erp_branch_id, user.pk))
        self.assertTrue(receipt.cerrada)
        snapshot = get_dashboard_sales_dataset(today=self.today, daily_only=True)["daily_sales_snapshot"]
        self.assertEqual(snapshot["total_amount"], Decimal("136185.00"))
        self.assertEqual(snapshot["total_tickets"], 429)
        self.assertEqual(snapshot["avg_ticket"], Decimal("317.45"))
        self.assertFalse(PointDailyBranchIndicator.objects.filter(branch=branch).exists())

    def test_confirmed_closure_cannot_replace_missing_report_or_report_with_sales(self):
        day = self.today - timedelta(days=1)
        branch = self.branches[1]
        self.close_day(day, self.branches[:1])
        user = get_user_model().objects.create_superuser(username="direccion", password=None)
        ConfirmacionOperacionSucursal.objects.create(fecha=day, sucursal=branch.erp_branch, cerrada=True, autor=user)
        self.assertIsNone(self.cutoff())
        self.official_report(day, branch)
        self.assertTrue(get_dashboard_sales_dataset(today=self.today, daily_only=True)["daily_sales_snapshot"]["tickets_available"])
        from reportes.models import FactVentaDiaria
        FactVentaDiaria.objects.create(
            fecha=day, sucursal=branch.erp_branch, producto_clave="TEST", cantidad=1, venta_total=Decimal("45"),
            source_kind=FactVentaDiaria.SOURCE_AUTHORITATIVE,
        )
        self.assertIsNone(get_dashboard_sales_dataset(today=self.today, daily_only=True)["daily_sales_snapshot"]["avg_ticket"])

    def test_pending_questions_show_branch_and_date_without_inventing_a_zero(self):
        from django.template.loader import render_to_string
        from reportes.branch_operation_confirmation import branch_operation_questions

        day = self.today - timedelta(days=1)
        self.close_day(day, self.branches[:1])
        rows = branch_operation_questions(today=self.today, visible_cutoff=None)
        self.assertEqual([(row["branch_id"], row["date"], row["official_empty"]) for row in rows],
                         [(self.branches[1].erp_branch_id, day, False)])
        html = render_to_string("core/partials/dashboard_cut_tickets.html", {
            "branch_operation_questions": rows, "cut_return_url": reverse("dashboard"),
        }, request=RequestFactory().get(reverse("dashboard")))
        self.assertIn("COLOSIO · 06/09/2026. ¿Estuvo cerrada todo el día?", html)
        self.assertNotIn('value="sin_ventas"', html)
        self.assertNotIn("MATRIZ", html)

    def test_scheduled_closure_is_shown_for_operational_confirmation(self):
        from horarios_especiales.models import HorarioEspecialDetalle, SolicitudHorarioEspecial

        day = self.today - timedelta(days=1)
        branch = self.branches[1]
        self.close_day(day, self.branches[:1])
        self.official_report(day, branch)
        schedule = SolicitudHorarioEspecial.objects.create(
            status=SolicitudHorarioEspecial.STATUS_APROBADO, approved_at=timezone.now(),
        )
        HorarioEspecialDetalle.objects.create(
            request=schedule, sucursal=branch.erp_branch, target_date=day, closed_all_day=True,
        )
        snapshot = get_dashboard_sales_dataset(today=self.today, daily_only=True)["daily_sales_snapshot"]
        self.assertEqual(snapshot["avg_ticket"], Decimal("100.00"))
        self.assertFalse(snapshot["month_tickets_available"])

        from reportes.branch_operation_confirmation import branch_operation_questions
        rows = branch_operation_questions(today=self.today, visible_cutoff=day)
        self.assertEqual([(row["branch_id"], row["scheduled_closed"]) for row in rows],
                         [(branch.erp_branch_id, True)])

    def test_failed_undownloaded_or_intraday_official_report_cannot_close_day(self):
        day = date(2026, 9, 6)
        self.close_day(date(2026, 9, 5))
        self.close_day(day, self.branches[:1])
        for kwargs in ({'status': PointSyncJob.STATUS_FAILED}, {'downloaded': 0}, {'started_day': day}):
            with self.subTest(kwargs=kwargs):
                job = self.official_report(day, self.branches[1], **kwargs)
                self.assertEqual(self.cutoff(), date(2026, 9, 5))
                job.delete()

    def test_intraday_capture_is_not_a_closure_next_morning(self):
        self.close_day(date(2026, 9, 5))
        self.close_day(date(2026, 9, 6), started_day=date(2026, 9, 6))
        self.assertEqual(self.cutoff(), date(2026, 9, 5))

    def test_failed_sync_does_not_publish_a_partial_day(self):
        self.close_day(date(2026, 9, 6), status=PointSyncJob.STATUS_FAILED)
        self.assertIsNone(self.cutoff())

    def test_confirmed_zero_is_present_not_missing(self):
        self.close_day(date(2026, 9, 6))
        PointDailyBranchIndicator.objects.update(total_amount=0, total_tickets=0)
        self.assertEqual(self.cutoff(), date(2026, 9, 6))

    def test_new_branch_without_point_mapping_blocks_closure(self):
        self.close_day(date(2026, 9, 6))
        Sucursal.objects.create(codigo='PAYAN', nombre='Payan', activa=True)
        self.assertIsNone(self.cutoff())

    def test_daily_snapshot_cannot_use_today_official_cut_or_canonical_fallback(self):
        self.close_day(date(2026, 9, 6))
        CorteOficialDiario.objects.create(corte_date=self.today, total_amount=9999)
        dataset = get_dashboard_sales_dataset(today=self.today, months=1)
        self.assertEqual(dataset['daily_sales_snapshot']['date'], date(2026, 9, 6))

    def test_no_closed_day_is_unavailable_not_zero_sales(self):
        dataset = get_dashboard_sales_dataset(today=self.today, months=1)
        self.assertIsNone(dataset['daily_sales_snapshot']['date'])
        self.assertIsNone(dataset['daily_sales_snapshot']['total_amount'])

    def yoy(self, day, days):
        from reportes.closed_sales import closed_month_comparison
        with patch('reportes.closed_sales.get_daily_sales_bulk', return_value={'dates': days}):
            return closed_month_comparison(cutoff=day)

    def day_payload(self, amount, branches=None):
        return {'coverage_accepted': True, 'rows': [
            {'branch_id': b.erp_branch_id, 'amount': Decimal(amount), 'units': 1}
            for b in (branches if branches is not None else self.branches)
        ], 'indicator_map': {}}

    def test_comparison_preserves_negative_sign_and_exact_dates(self):
        row = self.yoy(date(2026, 9, 1), {
            '2026-09-01': self.day_payload('90'),
            '2025-09-01': self.day_payload('100'),
        })
        self.assertEqual(row['amount'], Decimal('180'))
        self.assertEqual(row['prev_amount'], Decimal('200'))
        self.assertEqual(row['amount_delta_pct'], Decimal('-10'))
        self.assertEqual(row['comparison_tone'], 'danger')
        self.assertIn('1–1 sep 2026 vs 1–1 sep 2025', row['comparison_note'])

    def test_missing_previous_branch_is_pending_not_positive_or_zero(self):
        row = self.yoy(date(2026, 9, 1), {
            '2026-09-01': self.day_payload('90'),
            '2025-09-01': self.day_payload('100', self.branches[:1]),
        })
        self.assertIsNone(row['prev_amount'])
        self.assertIsNone(row['amount_delta_pct'])
        self.assertEqual(row['comparison_label'], 'N/D')
        self.assertIn('COLOSIO', row['coverage_note'])

    def test_missing_middle_day_is_not_a_complete_month(self):
        row = self.yoy(date(2026, 9, 3), {
            f'{year}-09-{day:02d}': self.day_payload('100')
            for year in (2025, 2026) for day in (1, 3)
        })
        self.assertIsNone(row['amount_delta_pct'])
        self.assertIn('2025-09-02', row['coverage_note'])

    def test_unclosed_zero_indicator_does_not_fill_historical_gap(self):
        previous = date(2025, 9, 1)
        self.close_day(previous, started_day=previous)
        PointDailyBranchIndicator.objects.update(total_amount=0)
        row = self.yoy(date(2026, 9, 1), {
            '2026-09-01': self.day_payload('90'),
            '2025-09-01': {'rows': [], 'indicator_map': {
                b.erp_branch_id: {'amount': 0} for b in self.branches}},
        })
        self.assertIsNone(row['prev_amount'])
        self.assertIsNone(row['amount_delta_pct'])

    def test_closed_zero_indicator_is_valid_but_has_no_percentage_base(self):
        self.close_day(date(2025, 9, 1))
        PointDailyBranchIndicator.objects.update(total_amount=0)
        row = self.yoy(date(2026, 9, 1), {'2026-09-01': self.day_payload('90')})
        self.assertEqual(row['prev_amount'], Decimal('0'))
        self.assertIsNone(row['amount_delta_pct'])
        self.assertIn('venta cero', row['coverage_note'])

    def test_official_zero_row_backfill_completes_current_month_coverage(self):
        current = date(2026, 9, 1)
        sync_job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_SALES,
            status=PointSyncJob.STATUS_SUCCESS,
        )
        PointExtractionLog.objects.create(
            sync_job=sync_job,
            level=PointExtractionLog.LEVEL_INFO,
            message=f'Backfill oficial {self.branches[1].external_id} {current.isoformat()}',
            context={
                'branch_external_id': self.branches[1].external_id,
                'sale_date': current.isoformat(),
                'rows_imported': 0,
                'reports_downloaded': 1,
            },
        )

        from reportes.closed_sales import closed_month_comparison
        with patch('reportes.closed_sales.get_daily_sales_bulk', return_value={'dates': {
            current.isoformat(): self.day_payload('90', self.branches[:1]),
        }}):
            row = closed_month_comparison(
                cutoff=current,
                previous_totals={'amount': Decimal('100'), 'quantity': Decimal('2')},
            )

        self.assertEqual(row['amount'], Decimal('90'))
        self.assertEqual(row['quantity'], Decimal('1'))
        self.assertNotIn(self.branches[1].name, row['coverage_note'])

    def test_official_log_without_downloaded_report_does_not_invent_zero_sales(self):
        current = date(2026, 9, 1)
        sync_job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_SALES,
            status=PointSyncJob.STATUS_PARTIAL,
        )
        PointExtractionLog.objects.create(
            sync_job=sync_job,
            level=PointExtractionLog.LEVEL_INFO,
            message=f'Backfill oficial {self.branches[1].external_id} {current.isoformat()}',
            context={
                'branch_external_id': self.branches[1].external_id,
                'sale_date': current.isoformat(),
                'rows_imported': 0,
                'reports_downloaded': 0,
            },
        )

        from reportes.closed_sales import closed_month_comparison
        with patch('reportes.closed_sales.get_daily_sales_bulk', return_value={'dates': {
            current.isoformat(): self.day_payload('90', self.branches[:1]),
        }}):
            row = closed_month_comparison(
                cutoff=current,
                previous_totals={'amount': Decimal('100'), 'quantity': Decimal('2')},
            )

        self.assertIsNone(row['amount'])
        self.assertIn(self.branches[1].name, row['coverage_note'])

    def test_downloaded_nonempty_report_cannot_turn_missing_detail_into_zero(self):
        from reportes.closed_sales import closed_month_comparison
        current = date(2026, 11, 1)
        for branch in self.branches:
            job = self.official_report(current, branch)
            job.logs.update(context={
                'branch_external_id': branch.external_id, 'sale_date': current.isoformat(),
                'rows_imported': 10, 'reports_downloaded': 1,
            })
        with patch('reportes.closed_sales.get_daily_sales_bulk', return_value={'dates': {}}):
            row = closed_month_comparison(cutoff=current,
                previous_totals={'amount': Decimal('100'), 'quantity': Decimal('2')})
        self.assertIsNone(row['amount'])
        self.assertIsNone(row['amount_delta_pct'])
        self.assertEqual(row['comparison_label'], 'N/D')

    def test_old_empty_report_cannot_override_latest_nonempty_report(self):
        from reportes.closed_sales import official_backfill_evidence
        current = date(2026, 11, 1)
        branch = self.branches[0]
        self.official_report(current, branch)
        job = self.official_report(current, branch)
        job.logs.update(context={
            'branch_external_id': branch.external_id, 'sale_date': current.isoformat(),
            'rows_imported': 10, 'reports_downloaded': 1,
        })
        from reportes.closed_sales import closed_month_comparison
        with patch('reportes.closed_sales.get_daily_sales_bulk', return_value={'dates': {}}):
            row = closed_month_comparison(cutoff=current,
                previous_totals={'amount': Decimal('100'), 'quantity': Decimal('2')})
        self.assertIsNone(row['amount'])
        self.assertIn(branch.name, row['coverage_note'])
        self.assertIn((current, branch.erp_branch_id),
            official_backfill_evidence([current], {branch.erp_branch_id}))

    def test_leap_day_uses_equal_days_in_both_years(self):
        from reportes.closed_sales import closed_month_comparison
        with patch('reportes.closed_sales.get_daily_sales_bulk', return_value={'dates': {}}) as bulk:
            row = closed_month_comparison(cutoff=date(2024, 2, 29))
        self.assertEqual(row['period_end'], date(2024, 2, 28))
        self.assertEqual(row['prev_period_end'], date(2023, 2, 28))
        self.assertNotIn(date(2024, 2, 29), bulk.call_args.kwargs['fechas'])

    def test_new_month_uses_last_closed_month(self):
        self.close_day(date(2026, 8, 31))
        from reportes.closed_sales import latest_closed_sales_date
        self.assertEqual(latest_closed_sales_date(today=date(2026, 9, 1)), date(2026, 8, 31))

    def test_materialized_dashboard_does_not_reuse_an_old_sales_cutoff(self):
        from reportes.dashboard_full_dataset import _hydrate_dashboard_full_payload
        from reportes.dashboard_sales_dataset import get_dashboard_sales_dataset
        self.close_day(date(2026, 9, 6))
        with patch('reportes.dashboard_sales_dataset.timezone.localdate', return_value=self.today):
            dataset = get_dashboard_sales_dataset(today=self.today, months=1)
            with patch('reportes.dashboard_full_dataset.get_dashboard_sales_dataset', return_value=dataset):
                payload = _hydrate_dashboard_full_payload({
                    'months_window': 6,
                    'daily_sales_snapshot': {'date': '2026-09-07'},
                    'yoy_panel': {'hero_row': {'amount_delta_pct': 7.2}},
                })
        self.assertEqual(payload['daily_sales_snapshot']['date'], date(2026, 9, 6))
        self.assertEqual(payload['yoy_panel']['cutoff_date'], date(2026, 9, 6))
        self.assertIsNone(payload['yoy_panel']['hero_row']['amount_delta_pct'])

    def test_comparison_reads_real_persisted_sales_and_excludes_today(self):
        from reportes.models import FactVentaDiaria
        from reportes.executive_panels import build_closed_yoy_panel
        for year, amount in [(2025, '100'), (2026, '90')]:
            for branch in self.branches:
                FactVentaDiaria.objects.create(fecha=date(year, 9, 1), sucursal=branch.erp_branch,
                    producto_clave='TEST', cantidad=1, venta_total=Decimal(amount),
                    source_kind=FactVentaDiaria.SOURCE_AUTHORITATIVE)
        FactVentaDiaria.objects.create(fecha=self.today, sucursal=self.branches[0].erp_branch,
            producto_clave='TODAY', cantidad=1, venta_total=9999,
            source_kind=FactVentaDiaria.SOURCE_AUTHORITATIVE)
        panel = build_closed_yoy_panel(cutoff=date(2026, 9, 1), months=1)
        self.assertEqual(panel['hero_row']['amount_delta_pct'], Decimal('-10'))
        self.assertEqual(panel['hero_row']['amount'], Decimal('180'))
        self.assertEqual(panel['rows'][-1], panel['hero_row'])

    @patch('reportes.views.task_visible_cut_refresh_cycle.delay')
    def test_refresh_cannot_request_today(self, queue):
        from django.contrib.auth import get_user_model
        from django.core.cache import cache
        from django.urls import reverse
        cache.clear()
        user = get_user_model().objects.create_user(username='closed-sales-admin', is_superuser=True)
        self.client.force_login(user)
        with patch('reportes.views.timezone.localdate', return_value=self.today):
            self.client.post(reverse('reportes:bi_force_refresh'),
                {'refresh_scope': 'cutoff', 'reference_date': self.today.isoformat()})
        self.assertEqual(queue.call_args.kwargs['reference_date_iso'], '2026-09-06')

    def test_sales_page_uses_same_closed_comparison_as_dashboard(self):
        from django.contrib.auth import get_user_model
        from django.urls import reverse
        from reportes.models import FactVentaDiaria, AnalyticRefreshWindow
        self.close_day(date(2026, 9, 1))
        for year, amount in [(2025, 100), (2026, 90)]:
            for branch in self.branches:
                FactVentaDiaria.objects.create(fecha=date(year, 9, 1), sucursal=branch.erp_branch,
                    producto_clave='TEST', cantidad=1, venta_total=amount,
                    source_kind=FactVentaDiaria.SOURCE_AUTHORITATIVE)
        AnalyticRefreshWindow.objects.filter(dataset=AnalyticRefreshWindow.DATASET_SALES).update(
            status=AnalyticRefreshWindow.STATUS_DONE)
        user = get_user_model().objects.create_user(username='closed-view-admin', is_superuser=True)
        self.client.force_login(user)
        with patch('reportes.views.timezone.localdate', return_value=self.today):
            response = self.client.get(reverse('reportes:ventas'))
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.context['yoy_panel']['cutoff_date'], date(2026, 9, 1))
        self.assertContains(response, '1–1 sep 2026 vs 1–1 sep 2025')
        self.assertContains(response, '-10.0%')

    def test_total_network_keeps_history_when_current_branch_has_no_prior_sales(self):
        from reportes.models import FactVentaDiaria
        from reportes.executive_panels import build_closed_yoy_panel
        for year, branch, amount in [(2025, self.branches[0], 100),
                                     (2026, self.branches[0], 90),
                                     (2026, self.branches[1], 20)]:
            FactVentaDiaria.objects.create(fecha=date(year, 9, 1), sucursal=branch.erp_branch,
                producto_clave='TOTAL', cantidad=1, venta_total=amount,
                source_kind=FactVentaDiaria.SOURCE_AUTHORITATIVE)
        panel = build_closed_yoy_panel(cutoff=date(2026, 9, 1), months=1)
        self.assertEqual(panel['hero_row']['prev_amount'], Decimal('100'))
        self.assertEqual(panel['hero_row']['amount'], Decimal('110'))
        self.assertEqual(panel['hero_row']['amount_delta_pct'], Decimal('10'))
        self.assertEqual(panel['rows'][-1]['prev_amount'], Decimal('100'))
        self.assertFalse(panel['coverage_note'])

    def october_sales_with_new_branch(self):
        from reportes.models import FactVentaDiaria
        branch = Sucursal.objects.create(
            codigo='SINALOA_LEYVA', nombre='Sucursal Sinaloa de Leyva',
            activa=True, fecha_apertura=date(2026, 10, 3),
        )
        new_point = PointBranch.objects.create(
            external_id='14', name=branch.nombre, erp_branch=branch,
            status=PointBranch.STATUS_ACTIVE,
        )
        for year, amount in [(2025, 100), (2026, 90)]:
            for day in (1, 2, 3):
                for point_branch in self.branches:
                    FactVentaDiaria.objects.create(
                        fecha=date(year, 10, day), sucursal=point_branch.erp_branch,
                        producto_clave='OPENING', cantidad=1, venta_total=amount,
                        source_kind=FactVentaDiaria.SOURCE_AUTHORITATIVE,
                    )
        FactVentaDiaria.objects.create(
            fecha=date(2026, 10, 3), sucursal=branch,
            producto_clave='OPENING', cantidad=1, venta_total=20,
            source_kind=FactVentaDiaria.SOURCE_AUTHORITATIVE,
        )
        return new_point

    def test_month_comparison_counts_new_branch_only_from_its_opening_day(self):
        from reportes.executive_panels import build_closed_yoy_panel
        new_point = self.october_sales_with_new_branch()
        self.close_day(date(2026, 10, 1))
        self.close_day(date(2026, 10, 2))
        self.close_day(date(2026, 10, 3), self.branches + [new_point])
        from reportes.closed_sales import latest_closed_sales_date
        cutoff = latest_closed_sales_date(today=date(2026, 10, 4))
        self.assertEqual(cutoff, date(2026, 10, 3))
        panel = build_closed_yoy_panel(cutoff=cutoff, months=1)
        row = panel['hero_row']
        self.assertEqual(row['amount'], Decimal('560'))
        self.assertEqual(row['prev_amount'], Decimal('600'))
        self.assertEqual(row['quantity'], Decimal('7'))
        self.assertEqual(row['prev_quantity'], Decimal('6'))
        self.assertEqual(row['amount_delta'], Decimal('-40'))
        self.assertEqual(row['period_end'], date(2026, 10, 3))
        self.assertEqual(row['prev_period_end'], date(2025, 10, 3))
        self.assertEqual(panel['rows'][-1], row)
        self.assertFalse(panel['coverage_note'])

    def test_missing_sale_on_opening_day_still_blocks_month_comparison(self):
        from reportes.closed_sales import closed_month_comparison
        from reportes.models import FactVentaDiaria
        new_point = self.october_sales_with_new_branch()
        FactVentaDiaria.objects.filter(sucursal=new_point.erp_branch).delete()
        row = closed_month_comparison(
            cutoff=date(2026, 10, 3),
            previous_totals={'amount': Decimal('600'), 'quantity': Decimal('6')},
        )
        self.assertIsNone(row['amount'])
        self.assertIsNone(row['amount_delta_pct'])
        self.assertIn('Sinaloa de Leyva (2026-10-03)', row['coverage_note'])
        self.assertNotIn('2026-10-01', row['coverage_note'])
        self.assertNotIn('2026-10-02', row['coverage_note'])

    def test_daily_history_fallback_respects_branch_opening_date(self):
        from reportes.closed_sales import closed_month_comparison
        self.october_sales_with_new_branch()
        row = closed_month_comparison(cutoff=date(2026, 10, 3))
        self.assertEqual(row['amount'], Decimal('560'))
        self.assertEqual(row['prev_amount'], Decimal('600'))
        self.assertFalse(row['coverage_note'])


    def test_unavailable_network_history_is_not_reported_as_zero(self):
        from reportes.closed_sales import closed_month_comparison
        with patch('reportes.closed_sales.get_daily_sales_bulk', return_value={'dates': {
            '2026-09-01': self.day_payload('90'),
        }}):
            row = closed_month_comparison(cutoff=date(2026, 9, 1),
                previous_totals={'amount': None, 'quantity': None})
        self.assertIsNone(row['prev_amount'])
        self.assertIsNone(row['amount_delta_pct'])
        self.assertEqual(row['comparison_label'], 'N/D')
        self.assertNotIn('venta cero', row['coverage_note'])


class DashboardSalesQueryPlanTests(TestCase):
    def test_daily_query_plan_excludes_monthly_sales_source(self):
        from django.db import connection
        from reportes.dashboard_sales_dataset import _fetch_dashboard_sales_dataset

        for months in (0, 1):
            with self.subTest(months=months):
                queries = []

                def capture(execute, sql, params, many, context):
                    queries.append((sql, params))
                    return execute(sql, params, many, context)

                with connection.execute_wrapper(capture):
                    _fetch_dashboard_sales_dataset(
                        today=date(2026, 9, 7), months=months, visible_cutoff=date(2026, 9, 6),
                    )
                self.assertEqual(len(queries), 1)
                sql, params = queries[0]
                with connection.cursor() as cursor:
                    cursor.execute('EXPLAIN (FORMAT JSON) ' + sql, params)
                    plan = cursor.fetchone()[0][0]['Plan']
                nodes = [plan]
                relations = set()
                while nodes:
                    node = nodes.pop()
                    relations.add(node.get('Relation Name'))
                    nodes.extend(node.get('Plans', []))
                self.assertEqual('pos_bridge_monthly_sales_official' in relations, months > 0)
