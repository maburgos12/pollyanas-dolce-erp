from datetime import date
from importlib import import_module, util
from unittest.mock import patch

from django.core.cache import cache
from django.test import TestCase, override_settings
from django.db import transaction

from recetas.models import ProductoMonthClosure
from reportes.tests_inventory_traceability_materializer import TraceabilityTestFixtures


class InventoryAuditRefreshTests(TestCase):
    def setUp(self):
        cache.clear()

    def service(self):
        name = "reportes.services_inventory_audit_refresh"
        self.assertIsNotNone(util.find_spec(name), "Falta coordinación automática del auditor")
        return import_module(name)

    def test_locked_month_is_never_rebuilt(self):
        ProductoMonthClosure.objects.create(month_start=date(2026, 8, 1), month_end=date(2026, 8, 31), is_locked=True)
        result = self.service().refresh_inventory_audit_month("2026-08")
        self.assertEqual(result["status"], "locked")

    def test_daily_months_use_operational_timezone_and_pending_only(self):
        service = self.service()
        with patch.object(service.timezone, "localdate", return_value=date(2026, 10, 1)):
            self.assertEqual(service.inventory_audit_review_months(), [date(2026, 9, 1), date(2026, 10, 1)])

    def test_publish_occurs_after_commit_and_coalesces_same_month(self):
        service = self.service()
        with patch("reportes.tasks.refresh_inventory_audit_month_task.apply_async") as send:
            with self.captureOnCommitCallbacks(execute=True):
                service.enqueue_inventory_audit_months([date(2026, 8, 1)] * 3)
                service.enqueue_inventory_audit_months([date(2026, 8, 1)])
                send.assert_not_called()
            self.assertEqual(send.call_count, 1)
            self.assertEqual(send.call_args.kwargs["countdown"], 180)
            self.assertEqual(cache.get("inventory-audit:queued:2026-08-01"), send.call_args.kwargs["kwargs"]["token"])
            self.assertNotEqual(cache.get("inventory-audit:dirty:2026-08-01"), send.call_args.kwargs["kwargs"]["token"])
            self.assertTrue(send.call_args.kwargs["retry"])
            self.assertEqual(send.call_args.kwargs["retry_policy"]["max_retries"], 0)

    def test_refresh_requeues_changes_received_during_the_rebuild(self):
        from reportes.tasks import refresh_inventory_audit_month_task

        service = self.service()
        month = date(2026, 8, 1)

        def rebuild(_month):
            service.enqueue_inventory_audit_months([month])
            service.enqueue_inventory_audit_months([month])
            send.assert_called_once()

        with (
            patch.object(transaction, "on_commit", side_effect=lambda callback: callback()),
            patch.object(refresh_inventory_audit_month_task, "apply_async") as send,
        ):
            service.enqueue_inventory_audit_months([month])
            first_job = send.call_args.kwargs["kwargs"]
            with patch.object(service, "refresh_inventory_audit_month", side_effect=rebuild):
                refresh_inventory_audit_month_task.run(**first_job)

            self.assertEqual(send.call_count, 2)
            self.assertEqual(send.call_args.kwargs["countdown"], 180)
            next_job = send.call_args.kwargs["kwargs"]
            self.assertEqual(next_job["month"], first_job["month"])
            self.assertNotEqual(next_job["token"], first_job["token"])

    def test_rollback_does_not_enqueue(self):
        service = self.service()
        with patch("reportes.tasks.refresh_inventory_audit_month_task.apply_async") as send:
            with self.captureOnCommitCallbacks(execute=True):
                try:
                    with transaction.atomic():
                        service.enqueue_inventory_audit_months([date(2026, 8, 1)])
                        raise ValueError("rollback de prueba")
                except ValueError:
                    pass
            send.assert_not_called()

    def test_logistics_uses_loaded_checklist_and_normalizes_written_date_without_queries(self):
        from logistica.models import RutaEntrega, RutaCargaChecklist, RutaCargaChecklistLinea
        from reportes.signals import _audit_logistics_changed
        route = RutaEntrega(fecha_ruta="2026-08-17")
        line = RutaCargaChecklistLinea(checklist=RutaCargaChecklist(ruta=route))
        with patch("reportes.signals.enqueue_inventory_audit_months") as send:
            with self.assertNumQueries(0):
                _audit_logistics_changed(line)
        send.assert_called_once_with([date(2026, 8, 1)])

    def test_incomplete_sources_do_not_replace_previous_success_or_create_point_jobs(self):
        from pos_bridge.models import PointSyncJob
        from reportes.models import ProductInventoryAuditRun
        from django.utils import timezone
        stamp = timezone.now()
        run = ProductInventoryAuditRun.objects.create(month=date(2026, 8, 1), last_successful_rebuild_at=stamp)
        result = self.service().refresh_inventory_audit_month("2026-08")
        self.assertEqual(result["status"], "incomplete")
        self.assertEqual(PointSyncJob.objects.count(), 0)
        run.refresh_from_db()
        self.assertEqual(run.last_successful_rebuild_at, stamp)

    def test_active_source_job_defers_without_rebuilding(self):
        from pos_bridge.models import PointSyncJob
        from reportes.models import ProductInventoryAuditRun
        PointSyncJob.objects.create(job_type="production", status="RUNNING", parameters={"start_date": "2026-08-01", "end_date": "2026-08-31"})
        result = self.service().refresh_inventory_audit_month("2026-08")
        self.assertEqual(result["status"], "deferred")
        self.assertFalse(ProductInventoryAuditRun.objects.exists())

    def test_timestamp_inputs_are_normalized_to_operational_month(self):
        from datetime import datetime, timezone
        service = self.service()
        self.assertEqual(service._month(datetime(2026, 9, 1, 1, tzinfo=timezone.utc)), date(2026, 8, 1))

    def test_abandoned_running_job_does_not_block_audit_or_get_modified(self):
        from django.utils import timezone
        from datetime import timedelta
        from pos_bridge.models import PointSyncJob
        from pos_bridge.tasks.retry_failed_jobs import MAX_RUNNING_HOURS
        job = PointSyncJob.objects.create(job_type="production", status="RUNNING",
            parameters={"start_date": "2026-08-01", "end_date": "2026-08-31"})
        PointSyncJob.objects.filter(pk=job.pk).update(updated_at=timezone.now() - timedelta(hours=MAX_RUNNING_HOURS + 1))
        result = self.service().refresh_inventory_audit_month("2026-08")
        self.assertEqual(result["status"], "incomplete")
        job.refresh_from_db()
        self.assertEqual(job.status, "RUNNING")


class InventoryAuditRefreshMaterializationTests(TraceabilityTestFixtures, TestCase):
    def setUp(self):
        cache.clear()

    def test_routine_refresh_preserves_authorized_partial_publication(self):
        from pos_bridge.services.branch_inventory_traceability_service import TraceSourceIssue
        from reportes.models import ProductInventoryAuditRun
        from reportes.services_inventory_audit_refresh import refresh_inventory_audit_month

        ProductInventoryAuditRun.objects.create(month=date(2026, 8, 1), partial_published=True)
        missing = TraceSourceIssue(code="SOURCE_INCOMPLETE", message="Falta frontera",
            branch_id=self.branch.pk, product_id=self.product.pk)
        with patch("reportes.services_inventory_traceability.BranchInventoryTraceabilityService") as source:
            source.return_value.build.return_value = self._result(
                self._line(issues=(missing,)), source_complete=False,
                global_issues=(TraceSourceIssue(code="SOURCE_INCOMPLETE", message="Falta fuente"),),
            )
            result = refresh_inventory_audit_month("2026-08")

        source.return_value.build.assert_called_once_with(date(2026, 8, 1), allow_partial=True)
        self.assertEqual(result["status"], "partial")
        self.assertTrue(ProductInventoryAuditRun.objects.get(month=date(2026, 8, 1)).partial_published)

    def test_signature_tracks_snapshot_document_and_capture_without_save_signals(self):
        from datetime import datetime, timedelta, timezone
        from pos_bridge.models import PointInventorySnapshot, PointSyncJob
        from reportes.services_inventory_audit_refresh import _source_signature
        job = PointSyncJob.objects.create(job_type="inventory", status="SUCCESS")
        snapshot = PointInventorySnapshot.objects.create(
            branch=self.branch, product=self.product, stock=1, sync_job=job,
            captured_at=datetime(2026, 10, 1, 9, tzinfo=timezone.utc),
            raw_payload={"row": ["116", "0116", "Bollo", "Bollo", "1", "PZA",
                                 "10", "10", "2026-10-01T02:18:44", "false"]})
        before = _source_signature(date(2026, 9, 1))
        from pos_bridge.services.sync_service import _share_inventory_payloads

        _share_inventory_payloads([snapshot])
        PointInventorySnapshot.objects.filter(pk=snapshot.pk).update(
            shared_payload=snapshot.shared_payload, raw_payload={})
        self.assertEqual(before, _source_signature(date(2026, 9, 1)))
        PointInventorySnapshot.objects.filter(pk=snapshot.pk).update(
            shared_payload=None, raw_payload=snapshot.effective_raw_payload)
        snapshot.refresh_from_db()
        payload = dict(snapshot.raw_payload)
        payload["row"] = list(payload["row"])
        payload["row"][8] = "2026-10-01T08:18:44"
        PointInventorySnapshot.objects.filter(pk=snapshot.pk).update(raw_payload=payload)
        changed_document = _source_signature(date(2026, 9, 1))
        self.assertNotEqual(before, changed_document)
        PointInventorySnapshot.objects.filter(pk=snapshot.pk).update(
            captured_at=snapshot.captured_at + timedelta(minutes=1))
        changed_capture = _source_signature(date(2026, 9, 1))
        self.assertNotEqual(changed_document, changed_capture)
        type(self.product).objects.filter(pk=self.product.pk).update(external_id="other-exact")
        self.assertNotEqual(changed_capture, _source_signature(date(2026, 9, 1)))

    def test_signature_tracks_snapshot_job_and_branch_provenance_without_save_signals(self):
        from datetime import datetime, timezone
        from pos_bridge.models import PointInventorySnapshot, PointExtractionLog, PointSyncJob
        from reportes.services_inventory_audit_refresh import _source_signature
        job = PointSyncJob.objects.create(job_type="inventory", status="SUCCESS")
        PointInventorySnapshot.objects.create(branch=self.branch, product=self.product,
            stock=1, sync_job=job, captured_at=datetime(2026, 10, 1, 9, tzinfo=timezone.utc))
        log = PointExtractionLog.objects.create(sync_job=job, message="Sucursal procesada 5.",
            context={"branch_id": self.branch.pk, "branch_external_id": self.branch.external_id})
        before = _source_signature(date(2026, 9, 1))
        PointSyncJob.objects.filter(pk=job.pk).update(status="FAILED")
        changed_job = _source_signature(date(2026, 9, 1))
        self.assertNotEqual(before, changed_job)
        PointExtractionLog.objects.filter(pk=log.pk).update(context={"branch_id": -1})
        self.assertNotEqual(changed_job, _source_signature(date(2026, 9, 1)))

    @override_settings(PRODUCT_MONTH_CLOSURE_SNAPSHOT_TOLERANCE_DAYS=0)
    def test_signature_always_covers_documentary_snapshot_three_day_window(self):
        from datetime import datetime, timezone
        from pos_bridge.models import PointInventorySnapshot, PointSyncJob
        from reportes.services_inventory_audit_refresh import _source_signature
        job = PointSyncJob.objects.create(job_type="inventory", status="SUCCESS")
        snapshot = PointInventorySnapshot.objects.create(branch=self.branch, product=self.product,
            stock=1, sync_job=job, captured_at=datetime(2026, 10, 3, 9, tzinfo=timezone.utc),
            raw_payload={"row": ["original"]})
        before = _source_signature(date(2026, 9, 1))
        PointInventorySnapshot.objects.filter(pk=snapshot.pk).update(raw_payload={"row": ["changed"]})
        self.assertNotEqual(before, _source_signature(date(2026, 9, 1)))

    def _legacy_october_history(self):
        from datetime import datetime, timezone
        from pos_bridge.models import PointProductHistoryRow
        from pos_bridge.services.audit_stock_history_service import AuditStockHistoryService
        record = AuditStockHistoryService()._canonical_import(self.branch, self.product)
        record.report_date = date(2026, 10, 1)
        record.save()
        row = PointProductHistoryRow.objects.create(import_record=record, row_number=1686312,
            movement_at=datetime(2026, 10, 1, 9, tzinfo=timezone.utc),
            quantity=2, raw_payload={"Fecha": "2026-10-01T02:00:00"})
        return record, row

    def test_signature_includes_legacy_rows_whose_raw_utc_belongs_to_previous_month(self):
        from pos_bridge.models import PointProductHistoryRow
        from reportes.services_inventory_audit_refresh import _source_signature
        record, row = self._legacy_october_history()
        before = _source_signature(date(2026, 9, 1))
        PointProductHistoryRow.objects.filter(pk=row.pk).update(quantity=3)
        self.assertNotEqual(before, _source_signature(date(2026, 9, 1)))

    def test_history_signal_invalidates_effective_and_legacy_months(self):
        from reportes.models import ProductInventoryAuditRun
        from reportes.signals import _audit_history_finished
        record, row = self._legacy_october_history()
        ProductInventoryAuditRun.objects.create(month=date(2026, 9, 1))
        with patch("reportes.signals.enqueue_inventory_audit_months") as send:
            _audit_history_finished(record)
        self.assertEqual(set(send.call_args.args[0]), {date(2026, 9, 1), date(2026, 10, 1)})

    def test_repeat_refresh_preserves_approved_quantities_and_does_not_create_point_jobs(self):
        from pos_bridge.models import PointSyncJob
        from reportes.models import ProductInventoryAuditCase, ProductInventoryAuditRun
        from reportes.services_inventory_audit_refresh import refresh_inventory_audit_month
        with patch("reportes.services_inventory_traceability.BranchInventoryTraceabilityService") as source:
            source.return_value.build.return_value = self._result(self._line())
            with self.captureOnCommitCallbacks(execute=True):
                first = refresh_inventory_audit_month("2026-08")
            case = ProductInventoryAuditCase.objects.get()
            self._approve_case(case)
            before = ProductInventoryAuditRun.objects.get().last_successful_rebuild_at
            second = refresh_inventory_audit_month("2026-08")
            case.refresh_from_db()
            self.assertEqual(first["status"], "updated")
            self.assertEqual(second["status"], "unchanged")
            self.assertEqual(case.movement_status, "RESOLVED")
            self.assertEqual(case.expected_closing, 10)
            self.assertEqual(case.point_closing, 11)
            self.assertEqual(ProductInventoryAuditRun.objects.get().last_successful_rebuild_at, before)
            self.assertEqual(PointSyncJob.objects.count(), 0)
            self.assertEqual(source.return_value.build.call_count, 1)

    def test_close_snapshot_enqueues_both_closing_and_opening_months(self):
        from datetime import datetime
        from django.utils import timezone
        from pos_bridge.models import PointInventorySnapshot, PointSyncJob
        job = PointSyncJob.objects.create(job_type="inventory", status="SUCCESS")
        with patch("reportes.tasks.refresh_inventory_audit_month_task.apply_async") as broker:
            with self.captureOnCommitCallbacks(execute=True):
                PointInventorySnapshot.objects.create(branch=self.branch, product=self.product, stock=5, sync_job=job,
                    captured_at=timezone.make_aware(datetime(2026, 9, 1, 1, 1)))
            months = {call.kwargs["kwargs"]["month"] for call in broker.call_args_list}
        self.assertEqual(months, {"2026-08", "2026-09"})
