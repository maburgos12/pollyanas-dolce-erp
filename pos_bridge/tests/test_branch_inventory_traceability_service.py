from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from collections.abc import Mapping
from types import SimpleNamespace
from unittest.mock import patch

from django.core.exceptions import ValidationError
from django.db import connection, models
from django.test import TestCase
from django.test.utils import CaptureQueriesContext
from django.utils import timezone

from core.models import Sucursal
from maestros.models import Insumo
from pos_bridge.models import (
    PointBranch,
    PointConversionLine,
    PointDailySale,
    PointExtractionLog,
    PointHistoricalInventoryClosing,
    PointHistoricalInventoryClosingLine,
    PointOpenTransferSnapshot,
    PointOpenTransferSnapshotMember,
    PointProduct,
    PointProductHistoryImport,
    PointProductHistoryRow,
    PointProductionLine,
    PointSyncJob,
    PointTransferLine,
    PointWasteLine,
)
from pos_bridge.services.branch_inventory_traceability_service import (
    BranchInventoryTraceabilityService,
)
from pos_bridge.services.open_transfer_sync_service import (
    persist_open_transfer_snapshot,
)
from pos_bridge.utils.dates import iter_business_dates
from recetas.models import Receta, RecetaEquivalencia, RecetaPresentacionDerivada
from ventas.services.sales_canonical_source import (
    OFFICIAL_POINT_SOURCE,
    RECENT_POINT_SOURCE,
)


class BranchInventoryTraceabilityServiceTests(TestCase):
    def test_november_official_bollo_and_alfajores_keep_sales_on_stock_identity(self):
        for sku, external, name in (("11203", "383", "Bollo Mini Chocolate"),
                                    ("0131", "131", "Alfajores")):
            official = PointProduct.objects.create(external_id=f"official:{sku}", sku=sku, name=name)
            stock = PointProduct.objects.create(external_id=external, sku=sku, name=name)
            indexes = self.service._build_product_indexes(list(PointProduct.objects.all()))
            row = SimpleNamespace(product_id=official.pk, sale_date=date(2026, 11, 1),
                source_endpoint="/Report/PrintReportes?idreporte=3",
                raw_payload={"source": "POINT_OFFICIAL_REPORT", "sku": sku})
            with self.subTest(sku=sku):
                self.assertEqual(self.service._resolve_sales_product(row, indexes), (stock.pk, None))
                for changes in ({"sale_date": date(2026, 10, 31)},
                                {"source_endpoint": "/other"},
                                {"raw_payload": {"source": "POINT_OFFICIAL_REPORT", "sku": "OTHER"}}):
                    changed = SimpleNamespace(**{**vars(row), **changes})
                    self.assertEqual(self.service._resolve_sales_product(changed, indexes), (official.pk, None))
                self.assertEqual(row.product_id, official.pk)
                PointProduct.objects.create(external_id=f"other:{sku}", sku=sku, name=name)
                ambiguous = self.service._build_product_indexes(list(PointProduct.objects.all()))
                self.assertEqual(self.service._resolve_sales_product(row, ambiguous), (official.pk, None))

    def test_ambiguous_waste_requires_unique_original_history_identity(self):
        mirror = PointProduct.objects.create(
            external_id="official:PASTEL-001", sku=self.product.sku,
            name=self.product.name,
        )
        indexes = self.service._build_product_indexes([self.product, mirror])
        record = PointProductHistoryImport.objects.create(
            file_hash="waste-proof", source_filename="original.json",
            product_name=self.product.name, point_product=self.product,
            point_branch=self.centro,
        )
        instant = datetime(2026, 8, 12, 12, tzinfo=UTC)
        raw = {"Fecha": "2026-08-12T12:00:00", "FK_Movimiento": 700,
               "Movimiento": "MERMA", "FK_Tipo_Movimiento": 5,
               "Cancelado": False, "Unidad": "PZA", "Cantidad": 2,
               "Existencia_anterior": 3, "Existencia_nueva": 1}
        original = PointProductHistoryRow.objects.create(
            import_record=record, row_number=700,
            movement_at=instant + timedelta(hours=7), raw_payload=raw,
        )
        history = SimpleNamespace(
            coverage_status="COMPLETE", unknown_movement_ids=(),
            movement_ids_by_category={"waste": (700,)},
            original_batch_evidence={"contract": "POINT_ORIGINAL_BATCH_MEMBERSHIP_V1",
                                     "import_id": record.pk},
        )
        month = date(2026, 8, 1)
        self.service._historical_boundary_cache = {
            month: {(self.centro.pk, self.product.pk): history}}
        waste = SimpleNamespace(
            item_code="", item_name=self.product.name, quantity=Decimal("2"),
            unit="PZA", branch_id=self.centro.pk,
            movement_external_id="700", movement_at=instant,
        )
        resolve = lambda: self.service._resolve_waste_product(waste, indexes, month=month)
        self.assertEqual(resolve(), (self.product.pk, None))
        for field, invalid in (("quantity", Decimal("1")), ("unit", "KG"),
                               ("movement_at", instant + timedelta(hours=7)),
                               ("movement_external_id", "701")):
            with self.subTest(field=field):
                old = getattr(waste, field)
                setattr(waste, field, invalid)
                self.assertEqual(resolve(), (None, "AMBIGUOUS_PRODUCT"))
                setattr(waste, field, old)
        history.coverage_status = "INCOMPLETE"
        self.assertEqual(resolve(), (None, "AMBIGUOUS_PRODUCT"))
        history.coverage_status = "COMPLETE"
        history.unknown_movement_ids = (701,)
        self.assertEqual(resolve(), (None, "AMBIGUOUS_PRODUCT"))
        history.unknown_movement_ids = ()
        history.original_batch_evidence = {}
        self.assertEqual(resolve(), (None, "AMBIGUOUS_PRODUCT"))
        from pos_bridge.services.audit_stock_history_service import AuditStockHistoryService
        record.file_hash = AuditStockHistoryService._file_hash(self.centro, self.product)
        record.raw_metadata = {
            "source": "POINT_STOCK_HISTORY_API", "fetched_rows": 1,
            "history_limit": 500, "fetched_movement_ids": [700],
            "fetched_at": "2026-09-01T07:00:00+00:00",
        }
        record.save(update_fields=["file_hash", "raw_metadata"])
        self.assertEqual(resolve(), (self.product.pk, None))
        record.raw_metadata["fetched_movement_ids"] = [701]
        record.save(update_fields=["raw_metadata"])
        self.assertEqual(resolve(), (None, "AMBIGUOUS_PRODUCT"))
        history.original_batch_evidence = {
            "contract": "POINT_ORIGINAL_BATCH_MEMBERSHIP_V1", "import_id": record.pk}
        second = PointProductHistoryImport.objects.create(
            file_hash="other-waste-proof", source_filename="other.json",
            product_name=mirror.name, point_product=mirror, point_branch=self.centro,
        )
        PointProductHistoryRow.objects.create(
            import_record=second, row_number=700, movement_at=instant, raw_payload=raw)
        self.service._historical_boundary_cache[month][(self.centro.pk, mirror.pk)] = SimpleNamespace(
            coverage_status="COMPLETE", unknown_movement_ids=(),
            movement_ids_by_category={"waste": (700,)},
            original_batch_evidence={"contract": "POINT_ORIGINAL_BATCH_MEMBERSHIP_V1",
                                     "import_id": second.pk},
        )
        self.assertEqual(resolve(), (None, "AMBIGUOUS_PRODUCT"))
        del self.service._historical_boundary_cache[month][(self.centro.pk, mirror.pk)]
        original.raw_payload = {**raw, "Cancelado": True}
        original.save(update_fields=["raw_payload"])
        self.assertEqual(resolve(), (None, "AMBIGUOUS_PRODUCT"))

    def setUp(self):
        self.service = BranchInventoryTraceabilityService()
        self.centro_erp = Sucursal.objects.create(codigo="CENTRO", nombre="Centro")
        self.plaza_erp = Sucursal.objects.create(codigo="PLAZA", nombre="Plaza")
        self.centro = PointBranch.objects.create(
            external_id="CENTRO", name="Centro", erp_branch=self.centro_erp
        )
        self.plaza = PointBranch.objects.create(
            external_id="PLAZA", name="Plaza", erp_branch=self.plaza_erp
        )
        self.product = PointProduct.objects.create(
            external_id="PASTEL-001",
            sku="PASTEL-001",
            name="Pastel de prueba",
        )
        self.sales_job = self._sales_job()
        self.production_job = self._movement_job("production")
        self.waste_job = self._movement_job("waste")
        self.transfer_job = self._movement_job("transfers")
        self.open_transfer_job = self._movement_job("open_transfers")
        self.conversion_job = self._movement_job("conversions")

    def _movement_job(
        self,
        family,
        *,
        status=PointSyncJob.STATUS_SUCCESS,
        branch_filter="",
        rows_seen=0,
    ):
        job_type, count_key = {
            "production": (
                PointSyncJob.JOB_TYPE_PRODUCTION,
                "production_lines_seen",
            ),
            "waste": (PointSyncJob.JOB_TYPE_WASTE, "waste_lines_seen"),
            "transfers": (
                PointSyncJob.JOB_TYPE_TRANSFERS,
                "transfer_lines_seen",
            ),
            "open_transfers": (
                PointSyncJob.JOB_TYPE_TRANSFERS,
                "transfer_lines_seen",
            ),
            "conversions": (
                PointSyncJob.JOB_TYPE_INVENTORY,
                "total_rows",
            ),
        }[family]
        parameters = {
            "start_date": "2026-08-01",
            "end_date": "2026-08-31",
            "branch_filter": branch_filter,
        }
        result_summary = {count_key: rows_seen}
        if family == "transfers":
            result_summary.update(
                {
                    "transfer_lines_created": rows_seen,
                    "transfer_lines_updated": 0,
                }
            )
        if family == "open_transfers":
            parameters = {
                "mode": "open_transfers",
                "fecha": "2026-08-31",
                "branch_filter": branch_filter,
            }
            result_summary.update(
                {
                    "transfer_lines_created": rows_seen,
                    "transfer_lines_updated": 0,
                    "lineas_nuevas": rows_seen,
                    "lineas_actualizadas": 0,
                    "open_transfer_manifest": {
                        "sha256": "a" * 64,
                        "row_count": rows_seen,
                        "operational_date": "2026-08-31",
                        "captured_at": "2026-09-01T02:04:00-07:00",
                    },
                }
            )
        if family == "conversions":
            parameters = {
                "source": "point_conversion_lines",
                "date_from": "2026-08-01",
                "date_to": "2026-08-31",
                "branch_filter": branch_filter,
            }
            result_summary.update(
                {
                    "created": rows_seen,
                    "skipped": 0,
                    "relinked": 0,
                    "skipped_unmatched_branch": 0,
                    "invalid_rows": 0,
                    "report_pk": f"report-{PointSyncJob.objects.count() + 1}",
                }
            )
        job = PointSyncJob.objects.create(
            job_type=job_type,
            status=status,
            parameters=parameters,
            result_summary=result_summary,
        )
        if family == "open_transfers":
            local_tz = timezone.get_current_timezone()
            job.started_at = datetime(2026, 9, 1, 2, 0, tzinfo=local_tz)
            job.finished_at = datetime(2026, 9, 1, 2, 5, tzinfo=local_tz)
            job.save(update_fields=["started_at", "finished_at"])
            _snapshot, manifest = persist_open_transfer_snapshot(
                sync_job=job,
                lines=[],
                operational_date=date(2026, 8, 31),
                captured_at=datetime(2026, 9, 1, 2, 4, tzinfo=local_tz),
            )
            job.result_summary = {
                **job.result_summary,
                "open_transfer_manifest": manifest,
            }
            job.save(update_fields=["result_summary", "updated_at"])
        return job

    def _sales_job(self, *, status=PointSyncJob.STATUS_SUCCESS, branch_filter=""):
        job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_SALES,
            status=status,
            parameters={
                "source": "POINT_OFFICIAL_REPORT",
                "start_date": "2026-08-01",
                "end_date": "2026-08-31",
                "branch_filter": branch_filter,
                "credito_scopes": ["null"],
                "excluded_ranges": [],
                "max_days": None,
            },
            result_summary={},
        )
        self._refresh_sales_evidence(job)
        return job

    def _refresh_sales_evidence(self, job):
        month_days = iter_business_dates(date(2026, 8, 1), date(2026, 8, 31))
        branches = (self.centro, self.plaza)
        rows = PointDailySale.objects.filter(
            sync_job=job,
            source_endpoint=OFFICIAL_POINT_SOURCE,
            sale_date__gte=date(2026, 8, 1),
            sale_date__lte=date(2026, 8, 31),
        )
        counts = {
            (branch_id, sale_date): count
            for branch_id, sale_date, count in rows.values_list(
                "branch_id", "sale_date"
            ).annotate(count=models.Count("id"))
        }
        PointExtractionLog.objects.filter(sync_job=job).delete()
        logs = []
        for sale_date in month_days:
            for branch in branches:
                logs.append(
                    PointExtractionLog(
                        sync_job=job,
                        level=PointExtractionLog.LEVEL_INFO,
                        message=(
                            f"Backfill oficial {branch.external_id} "
                            f"{sale_date.isoformat()}"
                        ),
                        context={
                            "branch": branch.name,
                            "branch_external_id": branch.external_id,
                            "sale_date": sale_date.isoformat(),
                            "rows_imported": counts.get((branch.id, sale_date), 0),
                            "rows_deleted": 0,
                            "reports_downloaded": 1,
                        },
                    )
                )
        PointExtractionLog.objects.bulk_create(logs)
        job.result_summary = {
            "branch_days_processed": len(logs),
            "failed_branch_days": 0,
            "rows_imported": rows.count(),
            "rows_deleted": 0,
            "indicator_rows_created": 0,
            "indicator_rows_updated": 0,
            "reports_downloaded": len(logs),
            "raw_exports": [],
            "failures": [],
        }
        job.save(update_fields=["result_summary", "updated_at"])

    @staticmethod
    def _increment_movement_job(job, count_key):
        summary = dict(job.result_summary or {})
        summary[count_key] = int(summary.get(count_key) or 0) + 1
        job.result_summary = summary
        job.save(update_fields=["result_summary", "updated_at"])

    def _refresh_open_transfer_snapshot(self):
        previous_job = self.open_transfer_job
        self.open_transfer_job = PointSyncJob.objects.create(
            job_type=previous_job.job_type,
            status=previous_job.status,
            started_at=previous_job.started_at,
            finished_at=previous_job.finished_at,
            parameters=dict(previous_job.parameters),
            result_summary=dict(previous_job.result_summary),
        )
        PointTransferLine.objects.filter(sync_job=previous_job).update(
            sync_job=self.open_transfer_job
        )
        snapshot, manifest = persist_open_transfer_snapshot(
            sync_job=self.open_transfer_job,
            lines=PointTransferLine.objects.filter(sync_job=self.open_transfer_job)
            .select_related("origin_branch", "destination_branch")
            .order_by("id"),
            operational_date=date(2026, 8, 31),
            captured_at=datetime(
                2026, 9, 1, 2, 4, tzinfo=timezone.get_current_timezone()
            ),
        )
        self.open_transfer_job.result_summary = {
            **self.open_transfer_job.result_summary,
            "open_transfer_manifest": manifest,
        }
        self.open_transfer_job.save(update_fields=["result_summary", "updated_at"])
        return snapshot

    def _closing(
        self,
        operational_date,
        stocks,
        *,
        fingerprint_suffix="",
        expected_branch_ids=None,
        expected_product_ids=None,
    ):
        return self._closing_lines(
            operational_date,
            {(branch, self.product): stock for branch, stock in stocks.items()},
            fingerprint_suffix=fingerprint_suffix,
            expected_branch_ids=expected_branch_ids,
            expected_product_ids=expected_product_ids,
        )

    def test_consumption_movements_remain_stored_but_not_in_sold_product_audit(self):
        consumed = [PointProduct.objects.create(external_id=code, sku=code, name=name)
            for code, name in (("EMP", "Empaque Pastel"), ("TOP", "TOPPING FRESA"))]
        self._closing(date(2026, 7, 31), {self.centro: "2", self.plaza: "0"})
        self._closing(date(2026, 8, 31), {self.centro: "2", self.plaza: "0"})
        for product in consumed:
            self._sale(branch=self.centro, quantity="1", sale_date=date(2026, 8, 3), product=product)
        self._refresh_sales_evidence(self.sales_job)
        result = self.service.build(date(2026, 8, 1))
        self.assertTrue(result.source_complete, result.global_issues)
        self.assertEqual({line.product.id for line in result.lines}, {self.product.id})
        self.assertEqual(PointDailySale.objects.filter(product__in=consumed).count(), 2)

    def test_partial_read_keeps_proven_pair_without_weakening_monthly_guard(self):
        other = PointProduct.objects.create(
            external_id="PASTEL-002", sku="PASTEL-002", name="Otro pastel"
        )
        self._closing_lines(
            date(2026, 7, 31),
            {(self.centro, self.product): "3", (self.centro, other): "2"},
        )
        self._closing_lines(
            date(2026, 8, 31),
            {(self.centro, self.product): "3"},
            expected_product_ids=[self.product.id, other.id],
        )
        monthly = self.service.build(date(2026, 8, 1))
        self.assertFalse(monthly.source_complete)
        self.assertEqual(monthly.lines, ())

        partial = self.service.build(date(2026, 8, 1), allow_partial=True)
        self.assertFalse(partial.source_complete)
        by_product = {line.product.id: line for line in partial.lines}
        self.assertEqual(by_product[self.product.id].difference, Decimal("0"))
        self.assertEqual(by_product[self.product.id].issues, ())
        self.assertTrue(by_product[other.id].issues)

    def test_partial_stock_draft_keeps_independently_proven_rows_without_promoting_batch(self):
        self._closing(date(2026, 7, 31), {self.centro: "3"})
        closing = self._closing(date(2026, 8, 31), {self.centro: "3"})
        closing.status = PointHistoricalInventoryClosing.STATUS_DRAFT
        closing.source = PointHistoricalInventoryClosing.SOURCE_STOCK_HISTORY
        closing.save(update_fields=["status", "source"])
        self.assertEqual(self.service.build(date(2026, 8, 1)).lines, ())
        # The shared documentary reader, rather than the draft's stored stock, supplies proof.
        with patch("pos_bridge.services.branch_inventory_traceability_service.documentary_historical_boundary",
                   side_effect=lambda batch, lines, **kwargs: (
                       {line.id: Decimal("3") for line in lines}, {}, ())):
            result = self.service.build(date(2026, 8, 1), allow_partial=True)
        self.assertTrue(result.lines)
        self.assertFalse(result.source_complete)
        self.assertTrue(result.global_issues)
        closing.refresh_from_db()
        self.assertEqual(closing.status, PointHistoricalInventoryClosing.STATUS_DRAFT)

    def test_partial_draft_without_independent_boundary_does_not_expose_stored_stock(self):
        self._closing(date(2026, 7, 31), {self.centro: "3"})
        closing = self._closing(date(2026, 8, 31), {self.centro: "999"})
        closing.status = PointHistoricalInventoryClosing.STATUS_DRAFT
        closing.source = PointHistoricalInventoryClosing.SOURCE_STOCK_HISTORY
        closing.save(update_fields=["status", "source"])
        result = self.service.build(date(2026, 8, 1), allow_partial=True)
        self.assertFalse(result.source_complete)
        self.assertTrue(all(line.point_closing != Decimal("999") for line in result.lines))
        self.assertTrue(result.global_issues)

    def test_partial_selection_prefers_verified_and_rejects_draft_official_report(self):
        closing = self._closing(date(2026, 8, 31), {self.centro: "3"})
        self.assertEqual(self.service._select_closing(closing.operational_date, allow_partial=True), closing)
        closing.status = PointHistoricalInventoryClosing.STATUS_DRAFT
        closing.save(update_fields=["status"])
        self.assertIsNone(self.service._select_closing(closing.operational_date, allow_partial=True))

    def _closing_lines(
        self,
        operational_date,
        stocks,
        *,
        fingerprint_suffix="",
        expected_branch_ids=None,
        expected_product_ids=None,
    ):
        closing = PointHistoricalInventoryClosing.objects.create(
            operational_date=operational_date,
            status=PointHistoricalInventoryClosing.STATUS_VERIFIED,
            source=PointHistoricalInventoryClosing.SOURCE_OFFICIAL_REPORT,
            source_fingerprint=f"closing-{operational_date.isoformat()}{fingerprint_suffix}",
            expected_branch_ids=(
                sorted({branch.id for branch, _product in stocks})
                if expected_branch_ids is None
                else expected_branch_ids
            ),
            expected_product_ids=(
                sorted({product.id for _branch, product in stocks})
                if expected_product_ids is None
                else expected_product_ids
            ),
        )
        for (branch, product), stock in stocks.items():
            PointHistoricalInventoryClosingLine.objects.create(
                closing=closing,
                branch=branch,
                product=product,
                stock=stock,
            )
        return closing

    def _sale(
        self,
        *,
        branch=None,
        product=None,
        quantity="1",
        sale_date=None,
        source_endpoint=OFFICIAL_POINT_SOURCE,
        sync_job=...,
    ):
        sale_date = sale_date or date(2026, 8, PointDailySale.objects.count() + 1)
        if sync_job is ...:
            sync_job = (
                self.sales_job
                if source_endpoint == OFFICIAL_POINT_SOURCE
                and date(2026, 8, 1) <= sale_date <= date(2026, 8, 31)
                else None
            )
        row = PointDailySale.objects.create(
            branch=branch or self.centro,
            product=product or self.product,
            sync_job=sync_job,
            sale_date=sale_date,
            quantity=Decimal(quantity),
            source_endpoint=source_endpoint,
        )
        if sync_job == self.sales_job:
            self._refresh_sales_evidence(self.sales_job)
        return row

    def _production(
        self,
        *,
        branch=None,
        item_code=None,
        item_name=None,
        quantity="1",
        production_date=date(2026, 8, 11),
        is_insumo=False,
        sync_job=...,
    ):
        if sync_job is ...:
            sync_job = (
                self.production_job
                if date(2026, 8, 1) <= production_date <= date(2026, 8, 31)
                else None
            )
        row = PointProductionLine.objects.create(
            branch=branch or self.centro,
            sync_job=sync_job,
            production_external_id=f"production-{PointProductionLine.objects.count() + 1}",
            detail_external_id=f"detail-{PointProductionLine.objects.count() + 1}",
            source_hash=f"production-hash-{PointProductionLine.objects.count() + 1}",
            production_date=production_date,
            item_code=self.product.external_id if item_code is None else item_code,
            item_name=self.product.name if item_name is None else item_name,
            produced_quantity=Decimal(quantity),
            is_insumo=is_insumo,
        )
        if sync_job == self.production_job:
            self._increment_movement_job(self.production_job, "production_lines_seen")
        return row

    def _waste(
        self,
        *,
        branch=None,
        item_code=None,
        item_name=None,
        quantity="1",
        responsible="",
        movement_at=None,
        receta=None,
        insumo=None,
        sync_job=...,
    ):
        sequence = PointWasteLine.objects.count() + 1
        movement_at = movement_at or datetime(
            2026, 8, 12, 12, 0, tzinfo=timezone.get_current_timezone()
        )
        local_date = timezone.localtime(movement_at).date()
        if sync_job is ...:
            sync_job = (
                self.waste_job
                if date(2026, 8, 1) <= local_date <= date(2026, 8, 31)
                else None
            )
        row = PointWasteLine.objects.create(
            branch=branch or self.centro,
            sync_job=sync_job,
            receta=receta,
            insumo=insumo,
            movement_external_id=f"waste-{sequence}",
            source_hash=f"waste-hash-{sequence}",
            movement_at=movement_at,
            item_code=self.product.external_id if item_code is None else item_code,
            item_name=self.product.name if item_name is None else item_name,
            quantity=Decimal(quantity),
            responsible=responsible,
        )
        if sync_job == self.waste_job:
            self._increment_movement_job(self.waste_job, "waste_lines_seen")
        return row

    def _transfer(
        self,
        *,
        origin=None,
        destination=None,
        sent_quantity="4",
        received_quantity="4",
        sent_at=...,
        received_at=...,
        registered_at=None,
        is_received=True,
        is_cancelled=False,
        is_finalized=True,
        is_open=None,
        is_current_snapshot=True,
        is_insumo=False,
        item_code=None,
        item_name=None,
        raw_payload=None,
        sync_job=...,
        transfer_external_id=None,
    ):
        sequence = PointTransferLine.objects.count() + 1
        registered_at = registered_at or datetime(
            2026, 8, 10, 8, 0, tzinfo=timezone.get_current_timezone()
        )
        if sent_at is ...:
            sent_at = datetime(
                2026, 8, 10, 9, 0, tzinfo=timezone.get_current_timezone()
            )
        if received_at is ...:
            received_at = (
                datetime(2026, 8, 10, 12, 0, tzinfo=timezone.get_current_timezone())
                if is_received
                else None
            )
        if sync_job is ...:
            sync_job = (
                self.open_transfer_job
                if received_at is None
                else self.transfer_job
            )
        if is_open is None:
            is_open = received_at is None
        row = PointTransferLine.objects.create(
            origin_branch=origin or self.centro,
            destination_branch=destination or self.plaza,
            sync_job=sync_job,
            transfer_external_id=transfer_external_id or f"transfer-{sequence}",
            detail_external_id=f"transfer-detail-{sequence}",
            source_hash=f"transfer-hash-{sequence}",
            registered_at=registered_at,
            sent_at=sent_at,
            received_at=received_at,
            item_name=self.product.name if item_name is None else item_name,
            item_code=self.product.external_id if item_code is None else item_code,
            sent_quantity=Decimal(sent_quantity),
            received_quantity=Decimal(received_quantity),
            is_received=is_received,
            is_cancelled=is_cancelled,
            is_finalized=is_finalized,
            is_open=is_open,
            is_current_snapshot=is_current_snapshot,
            is_insumo=is_insumo,
            raw_payload={} if raw_payload is None else raw_payload,
        )
        if sync_job == self.transfer_job:
            self._increment_movement_job(self.transfer_job, "transfer_lines_seen")
            self._increment_movement_job(self.transfer_job, "transfer_lines_created")
        elif sync_job == self.open_transfer_job:
            for count_key in (
                "transfer_lines_seen",
                "transfer_lines_created",
                "lineas_nuevas",
            ):
                self._increment_movement_job(self.open_transfer_job, count_key)
            self._refresh_open_transfer_snapshot()
        return row

    def _conversion(
        self,
        *,
        branch=None,
        product=None,
        quantity="12",
        source_item_code="",
        source_item_name="",
        movement_at=None,
        sync_job=...,
    ):
        sequence = PointConversionLine.objects.count() + 1
        product = product or self.product
        movement_at = movement_at or datetime(
            2026, 8, 15, 12, 0, tzinfo=timezone.get_current_timezone()
        )
        if sync_job is ...:
            sync_job = self.conversion_job
        row = PointConversionLine.objects.create(
            branch=branch or self.centro,
            sync_job=sync_job,
            movement_external_id=f"conversion-{sequence}",
            source_hash=f"conversion-hash-{sequence}",
            movement_at=movement_at,
            item_name=product.name,
            item_code=product.external_id,
            quantity=Decimal(quantity),
            source_item_code=source_item_code,
            source_item_name=source_item_name,
        )
        if sync_job == self.conversion_job:
            summary = dict(self.conversion_job.result_summary)
            summary["total_rows"] += 1
            summary["created"] += 1
            self.conversion_job.result_summary = summary
            self.conversion_job.save(update_fields=["result_summary", "updated_at"])
        return row

    def test_latest_verified_closing_is_selected_without_summing_older_batches(self):
        older = self._closing(
            date(2026, 7, 31),
            {self.centro: Decimal("4")},
            fingerprint_suffix="-older",
        )
        latest = self._closing(
            date(2026, 7, 31),
            {self.centro: Decimal("10")},
            fingerprint_suffix="-latest",
        )
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})

        result = self.service.build(month=date(2026, 8, 1))

        line = result.lines[0]
        self.assertEqual(line.opening, Decimal("10"))
        self.assertEqual(line.difference, Decimal("0"))
        self.assertEqual(
            line.source_trace["opening"],
            tuple(latest.lines.values_list("id", flat=True)),
        )
        self.assertNotIn(older.lines.get().id, line.source_trace["opening"])

    def test_incomplete_opening_manifest_stops_calculation(self):
        self._closing(
            date(2026, 7, 31),
            {self.centro: Decimal("4")},
            expected_branch_ids=[self.centro.id, self.plaza.id],
        )
        self._closing(date(2026, 8, 31), {self.centro: Decimal("4")})

        result = self.service.build(month=date(2026, 8, 1))

        self.assertFalse(result.source_complete)
        self.assertEqual(result.lines, ())
        self.assertIn("2026-07-31", result.global_issues[0].message)

    def test_incomplete_closing_manifest_stops_calculation(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("4")})
        self._closing(
            date(2026, 8, 31),
            {self.centro: Decimal("4")},
            expected_product_ids=[self.product.id, self.product.id + 999],
        )

        result = self.service.build(month=date(2026, 8, 1))

        self.assertFalse(result.source_complete)
        self.assertEqual(result.lines, ())
        self.assertIn("2026-08-31", result.global_issues[0].message)

    def test_equal_company_total_does_not_hide_branch_differences(self):
        self._closing(
            date(2026, 7, 31),
            {self.centro: Decimal("10"), self.plaza: Decimal("10")},
        )
        self._closing(
            date(2026, 8, 31),
            {self.centro: Decimal("9"), self.plaza: Decimal("11")},
        )

        result = self.service.build(month=date(2026, 8, 1))

        by_branch = {
            (line.branch.external_id, line.product.external_id): line
            for line in result.lines
        }
        self.assertEqual(by_branch[("CENTRO", "PASTEL-001")].difference, Decimal("-1"))
        self.assertEqual(by_branch[("PLAZA", "PASTEL-001")].difference, Decimal("1"))
        self.assertEqual(result.company_difference, Decimal("0"))
        self.assertEqual(result.exception_count, 2)

    def test_point_aliases_for_same_erp_branch_are_reconciled_as_one_location(self):
        centro_alias = self.centro
        centro_canonical = PointBranch.objects.create(
            external_id="1",
            name="Centro",
            erp_branch=self.centro_erp,
        )
        self.centro = centro_canonical
        self._refresh_sales_evidence(self.sales_job)
        self._closing(date(2026, 7, 31), {centro_canonical: Decimal("10")})
        self._closing(date(2026, 8, 31), {centro_canonical: Decimal("12")})
        production = self._production(branch=centro_alias, quantity="2")

        result = self.service.build(month=date(2026, 8, 1))

        product_lines = [line for line in result.lines if line.product == self.product]
        self.assertEqual(len(product_lines), 1)
        line = product_lines[0]
        self.assertEqual(line.branch, centro_canonical)
        self.assertEqual(line.opening, Decimal("10"))
        self.assertEqual(line.production, Decimal("2"))
        self.assertEqual(line.point_closing, Decimal("12"))
        self.assertEqual(line.difference, Decimal("0"))
        self.assertEqual(line.source_trace["production"], (production.id,))
        self.assertNotIn("SOURCE_INCOMPLETE", {issue.code for issue in line.issues})

    def test_canonical_branch_matches_shared_point_recency_selection(self):
        older = self.centro
        older.external_id = "1"
        older.last_seen_at = timezone.now() - timedelta(days=1)
        older.save(update_fields=["external_id", "last_seen_at", "updated_at"])
        recent = PointBranch.objects.create(
            external_id="01",
            name="Centro vigente",
            erp_branch=self.centro_erp,
            last_seen_at=timezone.now(),
        )
        self.centro = recent
        self._refresh_sales_evidence(self.sales_job)
        self._closing(date(2026, 7, 31), {recent: Decimal("10")})
        self._closing(date(2026, 8, 31), {recent: Decimal("12")})
        self._production(branch=older, quantity="2")

        result = self.service.build(month=date(2026, 8, 1))

        product_lines = [line for line in result.lines if line.product == self.product]
        self.assertEqual(len(product_lines), 1)
        self.assertEqual(product_lines[0].branch, recent)
        self.assertEqual(product_lines[0].difference, Decimal("0"))

    def test_build_normalizes_month_to_first_day(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("3")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("3")})

        result = self.service.build(month=date(2026, 8, 19))

        self.assertEqual(result.month, date(2026, 8, 1))

    def test_only_verified_closings_on_exact_operational_dates_are_accepted(self):
        self._closing(date(2026, 7, 30), {self.centro: Decimal("3")})
        draft = self._closing(date(2026, 8, 31), {self.centro: Decimal("3")})
        draft.status = PointHistoricalInventoryClosing.STATUS_DRAFT
        draft.save(update_fields=["status"])

        result = self.service.build(month=date(2026, 8, 1))

        self.assertFalse(result.source_complete)
        self.assertEqual(result.lines, ())
        self.assertEqual(
            [issue.code for issue in result.global_issues],
            ["SOURCE_INCOMPLETE", "SOURCE_INCOMPLETE"],
        )
        self.assertIn("2026-07-31", result.global_issues[0].message)
        self.assertIn("2026-08-31", result.global_issues[1].message)

    def test_missing_required_close_stops_before_loading_balances(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("3")})

        with patch.object(self.service, "_load_closing") as load_closing:
            result = self.service.build(month=date(2026, 8, 1))

        self.assertFalse(result.source_complete)
        self.assertEqual(result.lines, ())
        self.assertEqual(result.company_difference, Decimal("0"))
        self.assertEqual(result.exception_count, 0)
        load_closing.assert_not_called()

    def test_decimal_values_and_closing_line_evidence_are_preserved(self):
        opening = self._closing(date(2026, 7, 31), {self.centro: Decimal("1.125")})
        closing = self._closing(date(2026, 8, 31), {self.centro: Decimal("2.375")})

        result = self.service.build(month=date(2026, 8, 1))

        line = result.lines[0]
        self.assertEqual(line.opening, Decimal("1.125"))
        self.assertEqual(line.point_closing, Decimal("2.375"))
        self.assertEqual(line.expected_closing, Decimal("1.125"))
        self.assertEqual(line.difference, Decimal("1.250"))
        self.assertEqual(
            line.source_trace,
            {
                "opening": tuple(opening.lines.values_list("id", flat=True)),
                "closing": tuple(closing.lines.values_list("id", flat=True)),
                "sales": (),
                "production": (),
                "waste": (),
                "transfers": (),
                "conversions": (),
                "transfer_in": (),
                "transfer_out": (),
                "open_transfer_snapshot_in": (),
                "open_transfer_snapshot_out": (),
                "conversion_in": (),
                "conversion_out": (),
                "adjustments": (),
                "conversion_in_impacts": {},
                "conversion_out_impacts": {},
            },
        )

    def test_source_trace_rejects_runtime_mutation(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("1")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("1")})

        line = self.service.build(month=date(2026, 8, 1)).lines[0]

        with self.assertRaises(TypeError):
            line.source_trace["opening"] = ()
        with self.assertRaises(TypeError):
            line.source_trace["conversion_in_impacts"][999] = Decimal("1")

    def test_key_universe_keeps_opening_only_and_closing_only_products(self):
        closing_only_product = PointProduct.objects.create(
            external_id="PASTEL-002",
            sku="PASTEL-002",
            name="Pastel sólo cierre",
        )
        self._closing(date(2026, 7, 31), {self.centro: Decimal("2")})
        self._closing_lines(
            date(2026, 8, 31),
            {(self.centro, closing_only_product): Decimal("5")},
        )

        result = self.service.build(month=date(2026, 8, 1))

        by_product = {line.product.external_id: line for line in result.lines}
        self.assertEqual(by_product["PASTEL-001"].opening, Decimal("2"))
        self.assertEqual(by_product["PASTEL-001"].point_closing, Decimal("0"))
        self.assertEqual(by_product["PASTEL-001"].difference, Decimal("-2"))
        self.assertEqual(by_product["PASTEL-002"].opening, Decimal("0"))
        self.assertEqual(by_product["PASTEL-002"].point_closing, Decimal("5"))
        self.assertEqual(by_product["PASTEL-002"].difference, Decimal("5"))

    def test_multiple_products_remain_isolated_by_location(self):
        second_product = PointProduct.objects.create(
            external_id="PASTEL-002",
            sku="PASTEL-002",
            name="Pastel adicional",
        )
        opening_stocks = {
            (self.centro, self.product): Decimal("10"),
            (self.centro, second_product): Decimal("20"),
            (self.plaza, self.product): Decimal("30"),
            (self.plaza, second_product): Decimal("40"),
        }
        closing_stocks = {
            key: stock + Decimal("1") for key, stock in opening_stocks.items()
        }
        self._closing_lines(date(2026, 7, 31), opening_stocks)
        self._closing_lines(date(2026, 8, 31), closing_stocks)

        result = self.service.build(month=date(2026, 8, 1))

        self.assertEqual(len(result.lines), 4)
        self.assertTrue(all(line.difference == Decimal("1") for line in result.lines))
        self.assertEqual(result.company_difference, Decimal("4"))
        self.assertEqual(result.exception_count, 4)

    def test_sale_decreases_only_the_branch_where_it_occurred(self):
        stocks = {
            (self.centro, self.product): Decimal("10"),
            (self.plaza, self.product): Decimal("10"),
        }
        self._closing_lines(date(2026, 7, 31), stocks)
        self._closing_lines(date(2026, 8, 31), stocks)
        sale = self._sale(branch=self.centro, quantity="3")

        result = self.service.build(month=date(2026, 8, 1))

        by_branch = {line.branch.external_id: line for line in result.lines}
        self.assertEqual(by_branch["CENTRO"].sales, Decimal("3"))
        self.assertEqual(by_branch["CENTRO"].expected_closing, Decimal("7"))
        self.assertEqual(by_branch["PLAZA"].sales, Decimal("0"))
        self.assertEqual(by_branch["PLAZA"].expected_closing, Decimal("10"))
        self.assertEqual(by_branch["CENTRO"].source_trace["sales"], (sale.id,))
        self.assertEqual(by_branch["PLAZA"].source_trace["sales"], ())

    def test_production_increases_only_the_recorded_location(self):
        stocks = {
            (self.centro, self.product): Decimal("10"),
            (self.plaza, self.product): Decimal("10"),
        }
        self._closing_lines(date(2026, 7, 31), stocks)
        self._closing_lines(date(2026, 8, 31), stocks)
        production = self._production(branch=self.plaza, quantity="4")

        result = self.service.build(month=date(2026, 8, 1))

        by_branch = {line.branch.external_id: line for line in result.lines}
        self.assertEqual(by_branch["CENTRO"].production, Decimal("0"))
        self.assertEqual(by_branch["CENTRO"].expected_closing, Decimal("10"))
        self.assertEqual(by_branch["PLAZA"].production, Decimal("4"))
        self.assertEqual(by_branch["PLAZA"].expected_closing, Decimal("14"))
        self.assertEqual(
            by_branch["PLAZA"].source_trace["production"], (production.id,)
        )

    def test_waste_decreases_recorded_location_regardless_of_responsible_text(self):
        stocks = {
            (self.centro, self.product): Decimal("10"),
            (self.plaza, self.product): Decimal("10"),
        }
        self._closing_lines(date(2026, 7, 31), stocks)
        self._closing_lines(date(2026, 8, 31), stocks)
        waste = self._waste(
            branch=self.plaza,
            quantity="2.5",
            responsible="Vendedora de Centro",
        )

        result = self.service.build(month=date(2026, 8, 1))

        by_branch = {line.branch.external_id: line for line in result.lines}
        self.assertEqual(by_branch["CENTRO"].waste, Decimal("0"))
        self.assertEqual(by_branch["PLAZA"].waste, Decimal("2.5"))
        self.assertEqual(by_branch["PLAZA"].expected_closing, Decimal("7.5"))
        self.assertEqual(by_branch["PLAZA"].source_trace["waste"], (waste.id,))

    def test_production_input_row_is_excluded_without_product_issue(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        production_input = self._production(
            item_code=self.product.external_id,
            item_name=self.product.name,
            quantity="7",
            is_insumo=True,
        )

        result = self.service.build(month=date(2026, 8, 1))

        self.assertTrue(result.source_complete)
        self.assertEqual(result.global_issues, ())
        self.assertEqual(result.lines[0].production, Decimal("0"))
        self.assertNotIn(
            production_input.id, result.lines[0].source_trace["production"]
        )

    def test_ingredient_waste_is_excluded_but_finished_product_waste_is_applied(self):
        recipe = Receta.objects.create(
            nombre=self.product.name,
            codigo_point=self.product.external_id,
            tipo=Receta.TIPO_PRODUCTO_FINAL,
            hash_contenido="traceability-finished-product",
        )
        ingredient = Insumo.objects.create(
            nombre="Ingrediente interno",
            nombre_point=self.product.name,
            codigo_point=self.product.external_id,
            tipo_item=Insumo.TIPO_INTERNO,
        )
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        ingredient_waste = self._waste(
            item_code=self.product.external_id,
            item_name=self.product.name,
            quantity="6",
            insumo=ingredient,
        )
        finished_waste = self._waste(
            item_code=self.product.external_id,
            item_name=self.product.name,
            quantity="2",
            receta=recipe,
        )

        result = self.service.build(month=date(2026, 8, 1))

        line = result.lines[0]
        self.assertTrue(result.source_complete)
        self.assertEqual(result.global_issues, ())
        self.assertEqual(line.waste, Decimal("2"))
        self.assertEqual(line.source_trace["waste"], (finished_waste.id,))
        self.assertNotIn(ingredient_waste.id, line.source_trace["waste"])

    def test_preparation_waste_cannot_borrow_finished_product_identity(self):
        recipe = Receta.objects.create(nombre=self.product.name, tipo=Receta.TIPO_PREPARACION,
            hash_contenido="traceability-preparation")
        insumo = Insumo.objects.create(nombre=self.product.name, tipo_item=Insumo.TIPO_INTERNO)
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        for code in ("", self.product.external_id):
            self._waste(item_code=code, receta=recipe, insumo=insumo, quantity="42")
        result = self.service.build(month=date(2026, 8, 1))
        self.assertTrue(result.source_complete)
        self.assertEqual(result.lines[0].waste, Decimal("0"))
        self.assertEqual(result.lines[0].source_trace["waste"], ())
        self.assertEqual(result.lines[0].difference, Decimal("0"))
        self.assertEqual(PointWasteLine.objects.filter(receta=recipe).count(), 2)

    def test_dual_mapped_waste_uses_exact_point_product_evidence(self):
        recipe = Receta.objects.create(
            nombre=self.product.name,
            codigo_point=self.product.external_id,
            tipo=Receta.TIPO_PRODUCTO_FINAL,
            hash_contenido="traceability-dual-mapped-product",
        )
        synchronizer_input = Insumo.objects.create(
            nombre=self.product.name,
            nombre_point=self.product.name,
            codigo_point=self.product.external_id,
            tipo_item=Insumo.TIPO_INTERNO,
        )
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("8")})
        dual_mapped_waste = self._waste(
            item_code=self.product.external_id,
            item_name=self.product.name,
            quantity="2",
            receta=recipe,
            insumo=synchronizer_input,
        )

        result = self.service.build(month=date(2026, 8, 1))

        line = result.lines[0]
        self.assertTrue(result.source_complete)
        self.assertEqual(result.global_issues, ())
        self.assertEqual(line.waste, Decimal("2"))
        self.assertEqual(line.expected_closing, Decimal("8"))
        self.assertEqual(line.difference, Decimal("0"))
        self.assertEqual(line.source_trace["waste"], (dual_mapped_waste.id,))

    def test_unresolved_product_is_global_issue_and_not_added_to_product_lines(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        unresolved = self._production(
            item_code="UNKNOWN-999",
            item_name="Producto que no existe",
            quantity="6",
        )

        result = self.service.build(month=date(2026, 8, 1))

        self.assertTrue(result.source_complete)
        self.assertEqual(len(result.lines), 1)
        self.assertEqual(result.lines[0].production, Decimal("0"))
        issue = result.global_issues[0]
        self.assertEqual(issue.code, "UNRESOLVED_PRODUCT")
        self.assertEqual(issue.branch_id, self.centro.id)
        self.assertEqual(issue.source_ids, (unresolved.id,))

    def test_ambiguous_normalized_name_is_explicit_and_not_assigned(self):
        PointProduct.objects.create(
            external_id="PASTEL-DUPLICADO-1",
            sku="DUPLICADO-1",
            name="Pastel Único",
        )
        PointProduct.objects.create(
            external_id="PASTEL-DUPLICADO-2",
            sku="DUPLICADO-2",
            name="  pastel unico  ",
        )
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        ambiguous = self._waste(
            item_code="",
            item_name="PASTEL UNICO",
            quantity="2",
        )

        result = self.service.build(month=date(2026, 8, 1))

        self.assertTrue(result.source_complete)
        self.assertEqual(len(result.lines), 1)
        self.assertEqual(result.lines[0].waste, Decimal("0"))
        issue = result.global_issues[0]
        self.assertEqual(issue.code, "AMBIGUOUS_PRODUCT")
        self.assertEqual(issue.branch_id, self.centro.id)
        self.assertEqual(issue.source_ids, (ambiguous.id,))

    def test_cheesecake_official_sale_resolves_to_documented_point_pk_from_historical_snapshot(self):
        official = PointProduct.objects.create(
            external_id="official:CHEESECAKEINDL", sku="CHEESECAKEINDL", name="Nombre comercial",
        )
        stock = PointProduct.objects.create(external_id="913", sku="CHEESECAKEINDL", name="Nombre Stock")
        indexes = self.service._build_product_indexes(list(PointProduct.objects.all()))
        row = SimpleNamespace(
            product_id=official.pk, sale_date=date(2026, 10, 14),
            branch=SimpleNamespace(external_id="13"),
            source_endpoint="/Report/PrintReportes?idreporte=3",
            raw_payload={"source": "POINT_OFFICIAL_REPORT", "sku": "CHEESECAKEINDL"},
        )

        self.assertEqual(self.service._resolve_sales_product(row, indexes), (stock.pk, None))
        self.assertEqual(row.product_id, official.pk)
        self.assertEqual(PointProduct.objects.get(pk=official.pk).external_id, "official:CHEESECAKEINDL")

        for changes in (
            {"sale_date": date(2026, 6, 4)},
            {"source_endpoint": "/otra-fuente"},
            {"raw_payload": {"source": "POINT_OFFICIAL_REPORT", "sku": "OTRO"}},
            {"raw_payload": {"source": "OTRA_FUENTE", "sku": "CHEESECAKEINDL"}},
        ):
            with self.subTest(changes=changes):
                changed = SimpleNamespace(**{**vars(row), **changes})
                self.assertEqual(self.service._resolve_sales_product(changed, indexes), (official.pk, None))

        for branch, when in (("11", date(2026, 9, 30)), ("13", date(2026, 11, 1))):
            historical = SimpleNamespace(**{
                **vars(row), "branch": SimpleNamespace(external_id=branch), "sale_date": when,
            })
            self.assertEqual(self.service._resolve_sales_product(historical, indexes), (stock.pk, None))

        PointProduct.objects.create(external_id="OTRO", sku="CHEESECAKEINDL", name="Mismo nombre")
        ambiguous = self.service._build_product_indexes(list(PointProduct.objects.all()))
        self.assertEqual(self.service._resolve_sales_product(row, ambiguous), (official.pk, None))

        stock.sku = "OTRO"
        stock.save()
        wrong_sku = self.service._build_product_indexes([official, stock])
        self.assertEqual(self.service._resolve_sales_product(row, wrong_sku), (official.pk, None))

    def test_current_product_name_resolves_when_historical_key_is_stale(self):
        PointProduct.objects.filter(pk=self.product.pk).update(
            normalized_name="nombre historico"
        )
        self.product.refresh_from_db()
        indexes = self.service._build_product_indexes(list(PointProduct.objects.all()))

        resolved = self.service._resolve_product(
            SimpleNamespace(
                product_id=None,
                item_code="",
                item_name=self.product.name,
            ),
            indexes,
        )

        self.assertEqual(resolved, (self.product.id, "PRODUCT_RESOLVED_BY_NAME"))

    def test_unique_name_disambiguates_duplicate_sku(self):
        target = PointProduct.objects.create(
            external_id="818",
            sku="0160",
            name="Bollo Lotus",
        )
        PointProduct.objects.create(
            external_id="160",
            sku="0160",
            name="Producto distinto",
        )
        indexes = self.service._build_product_indexes(list(PointProduct.objects.all()))

        resolved = self.service._resolve_product(
            SimpleNamespace(
                product_id=None,
                item_code="0160",
                item_name="Bollo Lotus",
            ),
            indexes,
        )

        self.assertEqual(resolved, (target.id, "PRODUCT_RESOLVED_BY_NAME"))

    def test_production_original_product_pk_resolves_ambiguous_sku(self):
        target = PointProduct.objects.create(external_id="112", sku="0112", name="Ciruela")
        PointProduct.objects.create(external_id="948", sku="0112", name="Otro producto")
        indexes = self.service._build_product_indexes(list(PointProduct.objects.all()))
        row = SimpleNamespace(
            product_id=None,
            item_code="0112",
            item_name="Ciruela",
            is_insumo=False,
            raw_payload={"detail": {"PK_Producto": 112, "IsInsumo": False}},
        )

        self.assertEqual(
            self.service._resolve_production_product(row, indexes),
            (target.id, None),
        )

    def test_production_original_product_pk_fails_closed_on_invalid_identity(self):
        PointProduct.objects.create(external_id="112", sku="0112", name="Ciruela")
        indexes = self.service._build_product_indexes(list(PointProduct.objects.all()))
        row = SimpleNamespace(
            product_id=None,
            item_code="0112",
            item_name="Ciruela",
            is_insumo=False,
            raw_payload={"detail": {"PK_Producto": 112, "IsInsumo": True}},
        )

        self.assertEqual(
            self.service._resolve_production_product(row, indexes),
            (None, "PRODUCTION_PRODUCT_DOMAIN_CONFLICT"),
        )
        row.raw_payload["detail"] = {"PK_Producto": 999, "IsInsumo": False}
        self.assertEqual(
            self.service._resolve_production_product(row, indexes),
            (None, "PRODUCTION_PRODUCT_FK_UNKNOWN"),
        )
        row.raw_payload["detail"] = {"PK_Producto": True, "IsInsumo": False}
        self.assertEqual(
            self.service._resolve_production_product(row, indexes),
            (None, "PRODUCTION_PRODUCT_FK_INVALID"),
        )

    def test_production_original_pk_flows_into_monthly_pair(self):
        target = PointProduct.objects.create(external_id="112", sku="0112", name="Ciruela")
        duplicate = PointProduct.objects.create(external_id="948", sku="0112", name="Otro")
        opening = {(self.centro, product): "0" for product in (self.product, target, duplicate)}
        closing = dict(opening)
        closing[(self.centro, target)] = "2"
        self._closing_lines(date(2026, 7, 31), opening)
        self._closing_lines(date(2026, 8, 31), closing)
        row = self._production(item_code="0112", item_name="Ciruela", quantity="2")
        row.raw_payload = {"detail": {"PK_Producto": 112, "IsInsumo": False}}
        row.save(update_fields=["raw_payload"])

        result = self.service.build(date(2026, 8, 1), allow_partial=True)

        self.assertFalse(any(issue.code == "AMBIGUOUS_PRODUCT" for issue in result.global_issues))
        line = next(line for line in result.lines if line.product.id == target.id)
        self.assertEqual(line.production, Decimal("2"))
        self.assertEqual(line.difference, Decimal("0"))
        self.assertEqual(line.source_trace["production"], (row.id,))

    def test_resolution_precedence_does_not_bypass_missing_closing_evidence(self):
        sku_product = PointProduct.objects.create(
            external_id="EXTERNAL-SKU-TARGET",
            sku="ONLY-SKU-MATCH",
            name="Producto por SKU",
        )
        name_product = PointProduct.objects.create(
            external_id="EXTERNAL-NAME-TARGET",
            sku="NAME-TARGET-SKU",
            name="Producto Único por Nombre",
        )
        misleading_name_product = PointProduct.objects.create(
            external_id="MISLEADING-NAME",
            sku="MISLEADING-NAME-SKU",
            name="Nombre que no debe ganar",
        )
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        external_match = self._production(
            item_code=self.product.external_id,
            item_name=misleading_name_product.name,
            quantity="2",
        )
        sku_match = self._waste(
            item_code=sku_product.sku,
            item_name="Nombre sin coincidencia",
            quantity="3",
        )
        name_match = self._production(
            item_code="",
            item_name=" producto unico por nombre ",
            quantity="4",
        )

        result = self.service.build(month=date(2026, 8, 1))

        self.assertTrue(result.source_complete)
        all_issues = [
            issue
            for line in result.lines
            for issue in line.issues
        ] + list(result.global_issues)
        missing_product_ids = {
            issue.product_id
            for issue in all_issues
            if issue.code == "SOURCE_INCOMPLETE"
        }
        self.assertEqual(missing_product_ids, {sku_product.id, name_product.id})
        sku_issue = next(
            issue
            for issue in all_issues
            if issue.code == "PRODUCT_RESOLVED_BY_SKU"
        )
        self.assertEqual(sku_issue.code, "PRODUCT_RESOLVED_BY_SKU")
        self.assertEqual(sku_issue.branch_id, self.centro.id)
        self.assertEqual(sku_issue.product_id, sku_product.id)
        self.assertEqual(sku_issue.source_ids, (sku_match.id,))
        name_issue = next(
            issue
            for issue in all_issues
            if issue.code == "PRODUCT_RESOLVED_BY_NAME"
        )
        self.assertEqual(name_issue.code, "PRODUCT_RESOLVED_BY_NAME")
        self.assertEqual(name_issue.branch_id, self.centro.id)
        self.assertEqual(name_issue.product_id, name_product.id)
        self.assertEqual(name_issue.source_ids, (name_match.id,))
        self.assertNotIn(misleading_name_product.id, missing_product_ids)
        self.assertEqual(external_match.item_code, self.product.external_id)

    def test_noncanonical_sales_row_makes_required_sales_source_incomplete(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        self._sale(
            quantity="50",
            sale_date=date(2026, 8, 11),
            source_endpoint=RECENT_POINT_SOURCE,
        )

        result = self.service.build(month=date(2026, 8, 1))

        self.assertFalse(result.source_complete)
        self.assertEqual(result.lines, ())
        self.assertEqual(result.global_issues[0].code, "SOURCE_INCOMPLETE")
        self.assertIn("SALES_SOURCE_MIXED", result.global_issues[0].message)

    def test_rows_outside_requested_month_are_excluded(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        included_sale = self._sale(quantity="2", sale_date=date(2026, 8, 10))
        self._sale(quantity="60", sale_date=date(2026, 7, 31))
        self._sale(quantity="70", sale_date=date(2026, 9, 1))
        included_production = self._production(
            quantity="3", production_date=date(2026, 8, 1)
        )
        self._production(quantity="80", production_date=date(2026, 7, 31))
        self._production(quantity="90", production_date=date(2026, 9, 1))
        included_waste = self._waste(
            quantity="1",
            movement_at=datetime(
                2026, 8, 31, 23, 59, tzinfo=timezone.get_current_timezone()
            ),
        )
        self._waste(
            quantity="100",
            movement_at=datetime(
                2026, 7, 31, 23, 59, tzinfo=timezone.get_current_timezone()
            ),
        )
        self._waste(
            quantity="110",
            movement_at=datetime(
                2026, 9, 1, 0, 0, tzinfo=timezone.get_current_timezone()
            ),
        )

        line = self.service.build(month=date(2026, 8, 1)).lines[0]

        self.assertEqual(line.sales, Decimal("2"))
        self.assertEqual(line.production, Decimal("3"))
        self.assertEqual(line.waste, Decimal("1"))
        self.assertEqual(line.source_trace["sales"], (included_sale.id,))
        self.assertEqual(line.source_trace["production"], (included_production.id,))
        self.assertEqual(line.source_trace["waste"], (included_waste.id,))

    def test_missing_required_movement_authority_stops_calculation(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        PointSyncJob.objects.all().update(parameters={})

        result = self.service.build(month=date(2026, 8, 1))

        self.assertFalse(result.source_complete)
        self.assertEqual(result.lines, ())
        self.assertTrue(result.global_issues)
        self.assertTrue(
            all(issue.code == "SOURCE_INCOMPLETE" for issue in result.global_issues)
        )
        messages = " ".join(issue.message for issue in result.global_issues)
        self.assertIn("SALES_SYNC_JOB_MISSING", messages)
        self.assertIn("PRODUCTION_SYNC_JOB_MISSING", messages)
        self.assertIn("WASTE_SYNC_JOB_MISSING", messages)

    def test_failed_partial_restricted_and_count_mismatched_sources_are_rejected(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        cases = (
            (
                self.sales_job,
                "status",
                PointSyncJob.STATUS_FAILED,
                "SALES_SYNC_JOB_FAILED",
            ),
            (
                self.production_job,
                "status",
                PointSyncJob.STATUS_PARTIAL,
                "PRODUCTION_SYNC_JOB_PARTIAL",
            ),
            (
                self.waste_job,
                "branch_filter",
                self.centro.external_id,
                "WASTE_SYNC_JOB_RESTRICTED",
            ),
            (
                self.production_job,
                "rows_seen",
                1,
                "PRODUCTION_SYNC_COUNT_MISMATCH",
            ),
        )
        for job, field, value, expected_issue in cases:
            with self.subTest(expected_issue=expected_issue):
                original_status = job.status
                original_parameters = dict(job.parameters or {})
                original_summary = dict(job.result_summary or {})
                if field == "status":
                    job.status = value
                elif field == "branch_filter":
                    job.parameters = {**original_parameters, "branch_filter": value}
                else:
                    job.result_summary = {
                        **original_summary,
                        "production_lines_seen": value,
                    }
                job.save()

                result = self.service.build(month=date(2026, 8, 1))

                self.assertFalse(result.source_complete)
                self.assertEqual(result.lines, ())
                self.assertIn(
                    expected_issue,
                    " ".join(issue.message for issue in result.global_issues),
                )
                job.status = original_status
                job.parameters = original_parameters
                job.result_summary = original_summary
                job.save()

    def test_incomplete_sales_coverage_and_mixed_production_jobs_are_rejected(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        PointExtractionLog.objects.filter(sync_job=self.sales_job).first().delete()

        incomplete_sales = self.service.build(month=date(2026, 8, 1))

        self.assertFalse(incomplete_sales.source_complete)
        self.assertIn(
            "SALES_SYNC_COVERAGE_UNPROVEN",
            " ".join(issue.message for issue in incomplete_sales.global_issues),
        )

        self._refresh_sales_evidence(self.sales_job)
        foreign_job = self._movement_job("production", rows_seen=1)
        self._production(quantity="1", sync_job=self.production_job)
        foreign_job.started_at = timezone.now() + timedelta(seconds=1)
        foreign_job.save(update_fields=["started_at", "updated_at"])

        mixed_production = self.service.build(month=date(2026, 8, 1))

        self.assertFalse(mixed_production.source_complete)
        self.assertIn(
            "PRODUCTION_SYNC_JOB_MIXED",
            " ".join(issue.message for issue in mixed_production.global_issues),
        )

    def test_authoritative_zero_month_requires_and_accepts_canonical_evidence(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})

        result = self.service.build(month=date(2026, 8, 1))

        self.assertTrue(result.source_complete)
        self.assertEqual(result.global_issues, ())
        self.assertEqual(result.lines[0].sales, Decimal("0"))
        self.assertEqual(result.lines[0].production, Decimal("0"))
        self.assertEqual(result.lines[0].waste, Decimal("0"))

    def test_high_volume_source_evidence_is_frozen_once_as_tuple(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        rows = PointProductionLine.objects.bulk_create(
            [
                PointProductionLine(
                    branch=self.centro,
                    sync_job=self.production_job,
                    production_external_id=f"bulk-{number}",
                    detail_external_id=f"bulk-detail-{number}",
                    source_hash=f"bulk-hash-{number}",
                    production_date=date(2026, 8, 15),
                    item_code=self.product.external_id,
                    item_name=self.product.name,
                    produced_quantity=Decimal("1"),
                )
                for number in range(250)
            ]
        )
        self.production_job.result_summary = {"production_lines_seen": len(rows)}
        self.production_job.save(update_fields=["result_summary", "updated_at"])

        line = self.service.build(month=date(2026, 8, 1)).lines[0]

        self.assertEqual(line.production, Decimal("250"))
        self.assertEqual(line.source_trace["production"], tuple(row.id for row in rows))

    def test_direct_source_ids_and_empty_future_sources_are_immutable_tuples(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        sale = self._sale(quantity="2")
        production = self._production(quantity="5")
        waste = self._waste(quantity="1")

        line = self.service.build(month=date(2026, 8, 1)).lines[0]

        self.assertEqual(line.sales, Decimal("2"))
        self.assertEqual(line.production, Decimal("5"))
        self.assertEqual(line.waste, Decimal("1"))
        self.assertEqual(line.expected_closing, Decimal("12"))
        self.assertEqual(line.difference, Decimal("-2"))
        self.assertEqual(line.source_trace["sales"], (sale.id,))
        self.assertEqual(line.source_trace["production"], (production.id,))
        self.assertEqual(line.source_trace["waste"], (waste.id,))
        self.assertEqual(
            set(line.source_trace),
            {
                "opening",
                "closing",
                "sales",
                "production",
                "waste",
                "transfers",
                "conversions",
                "transfer_in",
                "transfer_out",
                "open_transfer_snapshot_in",
                "open_transfer_snapshot_out",
                "conversion_in",
                "conversion_out",
                "adjustments",
                "conversion_in_impacts",
                "conversion_out_impacts",
            },
        )
        for source_name, source_ids in line.source_trace.items():
            if source_name.endswith("_impacts"):
                self.assertIsInstance(source_ids, Mapping)
                continue
            self.assertIsInstance(source_ids, tuple)

    def test_complete_transfer_moves_stock_between_point_locations_without_company_change(self):
        stocks = {
            (self.centro, self.product): Decimal("10"),
            (self.plaza, self.product): Decimal("10"),
        }
        self._closing_lines(date(2026, 7, 31), stocks)
        self._closing_lines(
            date(2026, 8, 31),
            {
                (self.centro, self.product): Decimal("6"),
                (self.plaza, self.product): Decimal("14"),
            },
        )
        transfer = self._transfer(
            origin=self.centro,
            destination=self.plaza,
            sent_quantity="4",
            received_quantity="4",
        )

        result = self.service.build(month=date(2026, 8, 1))

        by_branch = {line.branch.external_id: line for line in result.lines}
        self.assertEqual(by_branch["CENTRO"].transfer_out, Decimal("4"))
        self.assertEqual(by_branch["CENTRO"].transfer_in, Decimal("0"))
        self.assertEqual(by_branch["CENTRO"].expected_closing, Decimal("6"))
        self.assertEqual(by_branch["PLAZA"].transfer_in, Decimal("4"))
        self.assertEqual(by_branch["PLAZA"].transfer_out, Decimal("0"))
        self.assertEqual(by_branch["PLAZA"].expected_closing, Decimal("14"))
        self.assertEqual(by_branch["CENTRO"].source_trace["transfers"], (transfer.id,))
        self.assertEqual(by_branch["PLAZA"].source_trace["transfers"], (transfer.id,))
        self.assertEqual(by_branch["CENTRO"].source_trace["transfer_out"], (transfer.id,))
        self.assertEqual(by_branch["CENTRO"].source_trace["transfer_in"], ())
        self.assertEqual(by_branch["PLAZA"].source_trace["transfer_in"], (transfer.id,))
        self.assertEqual(by_branch["PLAZA"].source_trace["transfer_out"], ())
        self.assertEqual(result.company_difference, Decimal("0"))

    def test_devoluciones_remains_auditable_point_location_and_is_not_waste(self):
        devoluciones = PointBranch.objects.create(
            external_id="DEVOLUCIONES",
            name="  Devoluciónes  ",
        )
        self._closing_lines(
            date(2026, 7, 31),
            {
                (self.centro, self.product): Decimal("10"),
                (devoluciones, self.product): Decimal("0"),
            },
        )
        self._closing_lines(
            date(2026, 8, 31),
            {
                (self.centro, self.product): Decimal("8"),
                (devoluciones, self.product): Decimal("2"),
            },
        )
        transfer = self._transfer(
            origin=self.centro,
            destination=devoluciones,
            sent_quantity="2",
            received_quantity="2",
        )

        result = self.service.build(month=date(2026, 8, 1))

        by_branch = {line.branch.external_id: line for line in result.lines}
        self.assertEqual(by_branch["CENTRO"].transfer_out, Decimal("2"))
        self.assertEqual(by_branch["DEVOLUCIONES"].transfer_in, Decimal("2"))
        self.assertEqual(by_branch["DEVOLUCIONES"].waste, Decimal("0"))
        self.assertEqual(by_branch["DEVOLUCIONES"].source_trace["transfers"], (transfer.id,))
        self.assertIsNone(by_branch["DEVOLUCIONES"].branch.erp_branch_id)

    def test_transfer_fk_articulo_resolves_external_id_despite_ambiguous_sku(self):
        target = PointProduct.objects.create(
            external_id="901",
            sku="SKU-REPETIDO",
            name="Producto identificado por FK",
        )
        for suffix in ("A", "B"):
            PointProduct.objects.create(
                external_id=f"AMBIGUOUS-{suffix}",
                sku="SKU-REPETIDO",
                name=f"Producto ambiguo {suffix}",
            )
        stocks = {
            (self.centro, target): Decimal("10"),
            (self.plaza, target): Decimal("0"),
        }
        self._closing_lines(date(2026, 7, 31), stocks)
        self._closing_lines(
            date(2026, 8, 31),
            {
                (self.centro, target): Decimal("6"),
                (self.plaza, target): Decimal("4"),
            },
        )
        transfer = self._transfer(
            item_code="SKU-REPETIDO",
            item_name="Nombre que tampoco identifica",
            raw_payload={
                "detail": {"FK_articulo": "901", "isInsumo": False}
            },
        )

        result = self.service.build(month=date(2026, 8, 1))

        by_branch = {line.branch.external_id: line for line in result.lines}
        self.assertEqual(by_branch["CENTRO"].product, target)
        self.assertEqual(by_branch["CENTRO"].transfer_out, Decimal("4"))
        self.assertEqual(by_branch["PLAZA"].transfer_in, Decimal("4"))
        self.assertEqual(by_branch["CENTRO"].source_trace["transfer_out"], (transfer.id,))
        self.assertFalse(
            any(issue.code == "AMBIGUOUS_PRODUCT" for issue in result.global_issues)
        )

    def test_transfer_without_fk_articulo_preserves_legacy_fallback(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("6")})
        transfer = self._transfer(
            item_code=self.product.external_id,
            raw_payload={"detail": {"isInsumo": False}},
        )

        result = self.service.build(month=date(2026, 8, 1))

        line = next(item for item in result.lines if item.branch == self.centro)
        self.assertEqual(line.product, self.product)
        self.assertEqual(line.transfer_out, Decimal("4"))
        self.assertEqual(line.source_trace["transfer_out"], (transfer.id,))

    def test_transfer_invalid_fk_articulo_does_not_fallback(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})

        for invalid_fk in (None, False, True, 0, -1, 1.5, "abc"):
            with self.subTest(invalid_fk=invalid_fk):
                transfer = self._transfer(
                    item_code=self.product.external_id,
                    raw_payload={
                        "detail": {
                            "FK_articulo": invalid_fk,
                            "isInsumo": False,
                        }
                    },
                )
                result = self.service.build(month=date(2026, 8, 1))
                issue_codes = [
                    issue.code
                    for issue in result.global_issues
                    if transfer.id in issue.source_ids
                ]
                self.assertEqual(issue_codes, ["TRANSFER_PRODUCT_FK_INVALID"])
                self.assertEqual(result.lines[0].transfer_out, Decimal("0"))

    def test_transfer_unknown_fk_articulo_does_not_fallback(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        transfer = self._transfer(
            item_code=self.product.external_id,
            raw_payload={
                "detail": {"FK_articulo": 999999, "isInsumo": False}
            },
        )

        result = self.service.build(month=date(2026, 8, 1))

        issue_codes = [
            issue.code
            for issue in result.global_issues
            if transfer.id in issue.source_ids
        ]
        self.assertEqual(issue_codes, ["TRANSFER_PRODUCT_FK_UNKNOWN"])
        self.assertEqual(result.lines[0].transfer_out, Decimal("0"))

    def test_future_transfer_identity_issue_does_not_block_prior_month(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        transfer = self._transfer(
            item_code=self.product.external_id,
            sent_at=datetime(
                2026, 9, 2, 9, 0, tzinfo=timezone.get_current_timezone()
            ),
            received_at=datetime(
                2026, 9, 2, 12, 0, tzinfo=timezone.get_current_timezone()
            ),
            raw_payload={"detail": {"FK_articulo": 999999, "isInsumo": False}},
        )

        result = self.service.build(month=date(2026, 8, 1))

        self.assertFalse(
            any(transfer.id in issue.source_ids for issue in result.global_issues)
        )

    def test_future_open_transfer_snapshot_member_does_not_block_prior_month(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        transfer = self._transfer(
            registered_at=datetime(
                2026, 9, 2, 9, 0, tzinfo=timezone.get_current_timezone()
            ),
            sent_at=None,
            received_at=None,
            is_received=False,
            is_finalized=False,
            is_open=True,
            item_code="unresolved",
            raw_payload={"detail": {"FK_articulo": 999999, "isInsumo": False}},
            sync_job=self.open_transfer_job,
        )

        result = self.service.build(month=date(2026, 8, 1))

        self.assertFalse(
            any(
                "transferencia" in issue.message
                and transfer.detail_external_id in issue.message
                for issue in result.global_issues
            )
        )

    def test_transfer_fk_articulo_requires_explicit_product_domain(self):
        fk_product = PointProduct.objects.create(
            external_id="903",
            sku="FK-903",
            name="Producto FK para dominio",
        )
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})

        for detail in (
            {"FK_articulo": int(fk_product.external_id), "isInsumo": True},
            {"FK_articulo": int(fk_product.external_id)},
            {"FK_articulo": int(fk_product.external_id), "isInsumo": "false"},
        ):
            with self.subTest(detail=detail):
                transfer = self._transfer(
                    item_code=self.product.external_id,
                    raw_payload={"detail": detail},
                )
                result = self.service.build(month=date(2026, 8, 1))
                issue_codes = [
                    issue.code
                    for issue in result.global_issues
                    if transfer.id in issue.source_ids
                ]
                self.assertEqual(
                    issue_codes, ["TRANSFER_PRODUCT_DOMAIN_CONFLICT"]
                )
                self.assertEqual(result.lines[0].transfer_out, Decimal("0"))

    def test_transfer_row_domain_conflict_is_audited_before_ingredient_skip(self):
        fk_product = PointProduct.objects.create(
            external_id="909",
            sku="FK-909",
            name="Producto FK en conflicto de dominio",
        )
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        transfer = self._transfer(
            is_insumo=True,
            item_code=self.product.external_id,
            raw_payload={
                "detail": {
                    "FK_articulo": int(fk_product.external_id),
                    "isInsumo": False,
                }
            },
        )

        result = self.service.build(month=date(2026, 8, 1))

        issue_codes = [
            issue.code
            for issue in result.global_issues
            if transfer.id in issue.source_ids
        ]
        self.assertEqual(issue_codes, ["TRANSFER_PRODUCT_DOMAIN_CONFLICT"])
        self.assertEqual(result.lines[0].transfer_out, Decimal("0"))

    def test_coherent_ingredient_and_inactive_transfer_rows_remain_silent(self):
        fk_product = PointProduct.objects.create(
            external_id="910",
            sku="FK-910",
            name="Insumo coherente",
        )
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        raw_product = {
            "detail": {
                "FK_articulo": int(fk_product.external_id),
                "isInsumo": False,
            }
        }
        rows = (
            self._transfer(
                is_insumo=True,
                raw_payload={
                    "detail": {
                        "FK_articulo": int(fk_product.external_id),
                        "isInsumo": True,
                    }
                },
            ),
            self._transfer(is_cancelled=True, raw_payload=raw_product),
            self._transfer(is_current_snapshot=False, raw_payload=raw_product),
            self._transfer(
                is_insumo=True,
                is_received=False,
                received_at=None,
            ),
        )

        result = self.service.build(month=date(2026, 8, 1))

        source_ids = {
            source_id
            for issue in result.global_issues
            for source_id in issue.source_ids
        }
        self.assertTrue(all(row.id not in source_ids for row in rows))
        self.assertEqual(result.lines[0].transfer_out, Decimal("0"))

    def test_transfer_fk_articulo_rejects_unique_sku_for_another_product(self):
        fk_product = PointProduct.objects.create(
            external_id="904",
            sku="FK-904",
            name="Producto señalado por FK",
        )
        conflicting_product = PointProduct.objects.create(
            external_id="902",
            sku="SKU-OTRO-PRODUCTO",
            name="Otro producto",
        )
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        transfer = self._transfer(
            item_code=conflicting_product.sku,
            raw_payload={
                "detail": {
                    "FK_articulo": int(fk_product.external_id),
                    "isInsumo": False,
                }
            },
        )

        result = self.service.build(month=date(2026, 8, 1))

        issue_codes = [
            issue.code
            for issue in result.global_issues
            if transfer.id in issue.source_ids
        ]
        self.assertEqual(issue_codes, ["TRANSFER_PRODUCT_IDENTITY_CONFLICT"])
        self.assertEqual(result.lines[0].transfer_out, Decimal("0"))

    def test_transfer_fk_rules_do_not_change_other_movement_domains(self):
        target = PointProduct.objects.create(
            external_id="907",
            sku="SKU-AMBIGUO-OTRO-DOMINIO",
            name="Objetivo FK fuera de transferencias",
        )
        PointProduct.objects.create(
            external_id="908",
            sku=target.sku,
            name="Segundo producto del mismo SKU",
        )
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        production = self._production(
            item_code=target.sku,
            item_name="Sin coincidencia por nombre",
        )
        PointProductionLine.objects.filter(pk=production.pk).update(
            raw_payload={
                "detail": {
                    "FK_articulo": int(target.external_id),
                    "isInsumo": False,
                }
            }
        )
        sale = self._sale(product=self.product, quantity="2")
        PointDailySale.objects.filter(pk=sale.pk).update(
            raw_payload={
                "detail": {
                    "FK_articulo": int(target.external_id),
                    "isInsumo": False,
                }
            }
        )

        result = self.service.build(month=date(2026, 8, 1))

        issue = next(
            issue for issue in result.global_issues if production.id in issue.source_ids
        )
        self.assertEqual(issue.code, "AMBIGUOUS_PRODUCT")
        self.assertEqual(result.lines[0].production, Decimal("0"))
        own_line = next(item for item in result.lines if item.product == self.product)
        self.assertEqual(own_line.sales, Decimal("2"))
        self.assertFalse(
            any(item.product == target and item.sales for item in result.lines)
        )

    def test_movement_location_missing_from_closings_becomes_auditable_source_issue(self):
        devoluciones = PointBranch.objects.create(
            external_id="DEVOLUCIONES-MISSING",
            name="Devoluciones",
        )
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("8")})
        transfer = self._transfer(
            destination=devoluciones,
            sent_quantity="2",
            received_quantity="2",
        )

        result = self.service.build(month=date(2026, 8, 1))

        self.assertTrue(result.source_complete)
        line = next(item for item in result.lines if item.branch == devoluciones)
        self.assertEqual(line.transfer_in, Decimal("2"))
        self.assertEqual(line.difference, Decimal("-2"))
        missing = next(
            issue
            for issue in line.issues
            if issue.code == "SOURCE_INCOMPLETE"
        )
        self.assertEqual(missing.code, "SOURCE_INCOMPLETE")
        self.assertEqual(missing.product_id, self.product.id)
        self.assertEqual(missing.source_ids, (transfer.id,))

    def test_incomplete_transfer_records_only_origin_and_auditable_issue(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("6")})
        transfer = self._transfer(
            sent_quantity="4",
            received_quantity="0",
            is_received=False,
            received_at=None,
        )

        result = self.service.build(month=date(2026, 8, 1))

        by_branch = {line.branch.external_id: line for line in result.lines}
        self.assertEqual(by_branch["CENTRO"].transfer_out, Decimal("4"))
        self.assertNotIn("PLAZA", by_branch)
        issue = by_branch["CENTRO"].issues[0]
        member = self.open_transfer_job.open_transfer_snapshot.members.get(
            source_line_id=transfer.id
        )
        self.assertEqual(issue.code, "INCOMPLETE_TRANSFER")
        self.assertEqual(issue.source_ids, (member.id,))
        self.assertIn(transfer.transfer_external_id, issue.message)
        self.assertIn(transfer.detail_external_id, issue.message)

    def test_finalized_transfer_without_sent_date_uses_registered_date_with_issue(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("7")})
        transfer = self._transfer(
            sent_quantity="3",
            received_quantity="0",
            sent_at=None,
            received_at=None,
            is_received=False,
            is_finalized=True,
        )

        line = self.service.build(month=date(2026, 8, 1)).lines[0]

        self.assertEqual(line.transfer_out, Decimal("3"))
        self.assertEqual(
            {issue.code for issue in line.issues},
            {"INCOMPLETE_TRANSFER", "TRANSFER_DATE_FALLBACK"},
        )
        member = self.open_transfer_job.open_transfer_snapshot.members.get(
            source_line_id=transfer.id
        )
        self.assertTrue(all(issue.source_ids == (member.id,) for issue in line.issues))

    def test_cancelled_stale_and_ingredient_transfer_rows_only_count_for_authority(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        rows = (
            self._transfer(is_cancelled=True),
            self._transfer(is_current_snapshot=False),
            self._transfer(is_insumo=True),
        )

        result = self.service.build(month=date(2026, 8, 1))

        self.assertTrue(result.source_complete)
        self.assertEqual(result.lines[0].transfer_in, Decimal("0"))
        self.assertEqual(result.lines[0].transfer_out, Decimal("0"))
        self.assertTrue(
            all(row.id not in result.lines[0].source_trace["transfers"] for row in rows)
        )

    def test_transfer_legs_use_their_own_operational_month(self):
        september_job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_TRANSFERS,
            status=PointSyncJob.STATUS_SUCCESS,
            parameters={
                "start_date": "2026-09-01",
                "end_date": "2026-09-30",
                "branch_filter": "",
            },
            result_summary={
                "transfer_lines_seen": 1,
                "transfer_lines_created": 0,
                "transfer_lines_updated": 1,
            },
        )
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("6")})
        transfer = self._transfer(
            sent_quantity="4",
            received_quantity="4",
            sent_at=datetime(2026, 8, 31, 23, 0, tzinfo=timezone.get_current_timezone()),
            received_at=datetime(2026, 9, 1, 0, 5, tzinfo=timezone.get_current_timezone()),
            sync_job=september_job,
        )

        august = self.service.build(month=date(2026, 8, 1))

        by_branch = {line.branch.external_id: line for line in august.lines}
        self.assertEqual(by_branch["CENTRO"].transfer_out, Decimal("4"))
        self.assertNotIn("PLAZA", by_branch)
        self.assertEqual(by_branch["CENTRO"].source_trace["transfers"], (transfer.id,))

    def test_partial_transfer_return_uses_received_month(self):
        local_tz = timezone.get_current_timezone()
        transfer = self._transfer(
            sent_quantity="4",
            received_quantity="3",
            is_finalized=False,
            sent_at=datetime(2026, 8, 31, 23, 0, tzinfo=local_tz),
            received_at=datetime(2026, 9, 1, 0, 5, tzinfo=local_tz),
        )
        product_indexes = self.service._build_product_indexes([self.product])

        def apply_for_month(lower_bound, upper_bound):
            transfer_in = {}
            transfer_out = {}
            issues = []
            self.service._apply_transfers(
                rows=[transfer],
                lower_bound=lower_bound,
                upper_bound=upper_bound,
                product_indexes=product_indexes,
                transfer_in=transfer_in,
                transfer_out=transfer_out,
                issues=issues,
            )
            return transfer_in, transfer_out, issues

        august_in, august_out, _august_issues = apply_for_month(
            datetime(2026, 8, 1, tzinfo=local_tz),
            datetime(2026, 9, 1, tzinfo=local_tz),
        )
        september_in, september_out, september_issues = apply_for_month(
            datetime(2026, 9, 1, tzinfo=local_tz),
            datetime(2026, 10, 1, tzinfo=local_tz),
        )

        self.assertEqual(
            august_out[(self.centro.id, self.product.id)][0], Decimal("4")
        )
        self.assertNotIn((self.centro.id, self.product.id), august_in)
        self.assertFalse(september_out)
        self.assertEqual(
            september_in[(self.centro.id, self.product.id)][0], Decimal("1")
        )
        self.assertEqual(
            september_in[(self.plaza.id, self.product.id)][0], Decimal("3")
        )
        self.assertEqual(
            {issue.branch_id for issue in september_issues},
            {self.centro.id, self.plaza.id},
        )

    def test_received_zero_returns_sent_quantity_without_finalization(self):
        transfer = self._transfer(sent_quantity="2", received_quantity="0", is_finalized=False)
        transfer_in, transfer_out, issues = {}, {}, []
        local_tz = timezone.get_current_timezone()
        self.service._apply_transfers(
            rows=[transfer], lower_bound=datetime(2026, 8, 1, tzinfo=local_tz),
            upper_bound=datetime(2026, 9, 1, tzinfo=local_tz),
            product_indexes=self.service._build_product_indexes([self.product]),
            transfer_in=transfer_in, transfer_out=transfer_out, issues=issues)
        key = (self.centro.id, self.product.id)
        self.assertEqual(transfer_out[key][0], Decimal("2"))
        self.assertEqual(transfer_in[key][0], Decimal("2"))
        transfer.is_received = False
        transfer_in.clear()
        transfer_out.clear()
        self.service._apply_transfers(
            rows=[transfer], lower_bound=datetime(2026, 8, 1, tzinfo=local_tz),
            upper_bound=datetime(2026, 9, 1, tzinfo=local_tz),
            product_indexes=self.service._build_product_indexes([self.product]),
            transfer_in=transfer_in, transfer_out=transfer_out, issues=[])
        self.assertFalse(transfer_in)

    def test_exact_month_transfer_contract_is_independent_of_later_operational_legs(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        self._transfer(
            sent_at=datetime(2026, 9, 2, 9, 0, tzinfo=timezone.get_current_timezone()),
            received_at=datetime(2026, 9, 2, 12, 0, tzinfo=timezone.get_current_timezone()),
        )

        result = self.service.build(month=date(2026, 8, 1))

        self.assertTrue(result.source_complete)
        self.assertEqual(result.lines[0].transfer_in, Decimal("0"))
        self.assertEqual(result.lines[0].transfer_out, Decimal("0"))

    def test_cross_month_origin_accepts_row_rebound_to_another_full_transfer_job(self):
        september_job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_TRANSFERS,
            status=PointSyncJob.STATUS_SUCCESS,
            parameters={
                "start_date": "2026-09-01",
                "end_date": "2026-09-30",
                "branch_filter": "",
            },
            result_summary={
                "transfer_lines_seen": 1,
                "transfer_lines_created": 0,
                "transfer_lines_updated": 1,
            },
        )
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("6")})
        transfer = self._transfer(
            sent_at=datetime(2026, 8, 31, 23, 0, tzinfo=timezone.get_current_timezone()),
            received_at=datetime(2026, 9, 1, 0, 5, tzinfo=timezone.get_current_timezone()),
            sync_job=september_job,
        )

        result = self.service.build(month=date(2026, 8, 1))

        self.assertTrue(result.source_complete)
        line = result.lines[0]
        self.assertEqual(line.transfer_out, Decimal("4"))
        self.assertEqual(line.source_trace["transfers"], (transfer.id,))

    def test_operational_transfer_without_sync_provenance_blocks_calculation(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("6")})
        transfer = self._transfer(sync_job=None)

        result = self.service.build(month=date(2026, 8, 1))

        self.assertFalse(result.source_complete)
        self.assertEqual(result.lines, ())
        issue = next(
            issue
            for issue in result.global_issues
            if "TRANSFER_ROW_PROVENANCE_MISSING" in issue.message
        )
        self.assertEqual(issue.source_ids, (transfer.id,))

    def test_daily_open_transfer_provenance_uses_its_own_operational_date(self):
        local_tz = timezone.get_current_timezone()
        daily_job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_TRANSFERS,
            status=PointSyncJob.STATUS_SUCCESS,
            started_at=datetime(2026, 8, 11, 2, 0, tzinfo=local_tz),
            finished_at=datetime(2026, 8, 11, 2, 5, tzinfo=local_tz),
            parameters={
                "mode": "open_transfers",
                "fecha": "2026-08-10",
                "branch_filter": "",
            },
            result_summary={
                "transfer_lines_seen": 1,
                "transfer_lines_created": 1,
                "transfer_lines_updated": 0,
                "lineas_nuevas": 1,
                "lineas_actualizadas": 0,
            },
        )
        transfer = self._transfer(
            sync_job=daily_job,
            is_received=False,
            is_finalized=False,
            received_at=None,
        )
        _snapshot, manifest = persist_open_transfer_snapshot(
            sync_job=daily_job,
            lines=[transfer],
            operational_date=date(2026, 8, 10),
            captured_at=datetime(2026, 8, 11, 2, 4, tzinfo=local_tz),
        )
        daily_job.result_summary = {
            **daily_job.result_summary,
            "open_transfer_manifest": manifest,
        }
        daily_job.save(update_fields=["result_summary", "updated_at"])

        authority = self.service._validate_transfer_authority(
            month_start=date(2026, 8, 1),
            month_end=date(2026, 8, 31),
            rows=[transfer],
        )

        self.assertTrue(authority["authoritative"])
        self.assertEqual(authority["mutable_rows"], (transfer,))

    def test_received_flag_without_received_date_keeps_origin_incomplete(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("6")})
        transfer = self._transfer(
            is_received=True,
            received_at=None,
            sent_quantity="4",
            received_quantity="4",
        )

        result = self.service.build(month=date(2026, 8, 1))

        by_branch = {line.branch.external_id: line for line in result.lines}
        self.assertEqual(by_branch["CENTRO"].transfer_out, Decimal("4"))
        self.assertNotIn("PLAZA", by_branch)
        issue = next(
            issue
            for issue in by_branch["CENTRO"].issues
            if issue.code == "INCOMPLETE_TRANSFER"
        )
        member = self.open_transfer_job.open_transfer_snapshot.members.get(
            source_line_id=transfer.id
        )
        self.assertEqual(issue.source_ids, (member.id,))

    def test_open_transfer_snapshot_is_required_for_month_close(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        PointSyncJob.objects.filter(pk=self.open_transfer_job.pk).update(
            parameters={
                **self.open_transfer_job.parameters,
                "fecha": "2026-07-31",
            }
        )

        result = self.service.build(month=date(2026, 8, 1))

        self.assertFalse(result.source_complete)
        self.assertIn(
            "OPEN_TRANSFER_SYNC_JOB_MISSING",
            " ".join(issue.message for issue in result.global_issues),
        )

    def test_open_transfer_snapshot_contract_rejects_failed_restricted_and_mismatched(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        cases = (
            ("status", PointSyncJob.STATUS_FAILED, "OPEN_TRANSFER_SYNC_JOB_FAILED"),
            ("branch_filter", "CENTRO", "OPEN_TRANSFER_SYNC_JOB_RESTRICTED"),
            ("seen", 1, "OPEN_TRANSFER_SYNC_COUNT_MISMATCH"),
        )
        for field, value, expected in cases:
            with self.subTest(expected=expected):
                original_status = self.open_transfer_job.status
                original_parameters = dict(self.open_transfer_job.parameters)
                original_summary = dict(self.open_transfer_job.result_summary)
                if field == "status":
                    self.open_transfer_job.status = value
                elif field == "branch_filter":
                    self.open_transfer_job.parameters = {
                        **original_parameters,
                        "branch_filter": value,
                    }
                else:
                    self.open_transfer_job.result_summary = {
                        **original_summary,
                        "transfer_lines_seen": value,
                    }
                self.open_transfer_job.save()

                result = self.service.build(month=date(2026, 8, 1))

                self.assertFalse(result.source_complete)
                self.assertIn(
                    expected,
                    " ".join(issue.message for issue in result.global_issues),
                )
                self.open_transfer_job.status = original_status
                self.open_transfer_job.parameters = original_parameters
                self.open_transfer_job.result_summary = original_summary
                self.open_transfer_job.save()

    def test_open_transfer_snapshot_rejects_same_day_capture_before_close_cutoff(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        local_tz = timezone.get_current_timezone()
        self.open_transfer_job.started_at = datetime(2026, 8, 31, 22, 5, tzinfo=local_tz)
        self.open_transfer_job.finished_at = datetime(2026, 8, 31, 22, 10, tzinfo=local_tz)
        self.open_transfer_job.save(update_fields=["started_at", "finished_at"])

        result = self.service.build(month=date(2026, 8, 1))

        self.assertFalse(result.source_complete)
        self.assertIn(
            "OPEN_TRANSFER_SYNC_CAPTURE_WINDOW_INVALID",
            " ".join(issue.message for issue in result.global_issues),
        )

    def test_open_transfer_snapshot_rejects_late_rerun_and_missing_manifest(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        local_tz = timezone.get_current_timezone()
        cases = (
            (
                datetime(2026, 9, 2, 2, 0, tzinfo=local_tz),
                dict(self.open_transfer_job.result_summary),
                "OPEN_TRANSFER_SYNC_CAPTURE_WINDOW_INVALID",
            ),
            (
                datetime(2026, 9, 1, 2, 0, tzinfo=local_tz),
                {
                    key: value
                    for key, value in self.open_transfer_job.result_summary.items()
                    if key != "open_transfer_manifest"
                },
                "OPEN_TRANSFER_SYNC_MANIFEST_INCOMPLETE",
            ),
        )
        for started_at, summary, expected in cases:
            with self.subTest(expected=expected):
                self.open_transfer_job.started_at = started_at
                self.open_transfer_job.finished_at = started_at + timedelta(minutes=5)
                self.open_transfer_job.result_summary = summary
                self.open_transfer_job.save(
                    update_fields=["started_at", "finished_at", "result_summary"]
                )

                result = self.service.build(month=date(2026, 8, 1))

                self.assertFalse(result.source_complete)
                self.assertIn(
                    expected,
                    " ".join(issue.message for issue in result.global_issues),
                )

    def test_open_transfer_snapshot_accepts_bounded_post_cutoff_manifest(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})

        result = self.service.build(month=date(2026, 8, 1))

        self.assertTrue(result.source_complete)

    def test_legacy_month_close_reuses_persisted_transfer_dates_without_new_manifest(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("6")})
        PointSyncJob.objects.filter(pk=self.open_transfer_job.pk).update(
            parameters={
                **self.open_transfer_job.parameters,
                "fecha": "2026-07-31",
            }
        )
        legacy_open_job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_TRANSFERS,
            status=PointSyncJob.STATUS_SUCCESS,
            parameters={
                "mode": "open_transfers",
                "fecha": "2026-08-31",
                "branch_filter": "",
            },
            result_summary={
                "transfer_lines_seen": 1,
                "transfer_lines_created": 0,
                "transfer_lines_updated": 1,
                "lineas_nuevas": 0,
                "lineas_actualizadas": 1,
            },
        )
        transfer = self._transfer(
            sent_at=datetime(
                2026, 8, 31, 23, 0, tzinfo=timezone.get_current_timezone()
            ),
            received_at=datetime(
                2026, 9, 1, 8, 0, tzinfo=timezone.get_current_timezone()
            ),
            sync_job=legacy_open_job,
        )

        result = self.service.build(month=date(2026, 8, 1))

        self.assertTrue(result.source_complete)
        line = next(item for item in result.lines if item.branch == self.centro)
        self.assertEqual(line.transfer_out, Decimal("4"))
        self.assertEqual(line.transfer_in, Decimal("0"))
        self.assertIn(transfer.id, line.source_trace["transfer_out"])
        self.assertTrue(
            any(issue.code == "INCOMPLETE_TRANSFER" for issue in line.issues)
        )

    def test_historical_open_transfer_uses_immutable_snapshot_after_live_row_changes(self):
        later_product = PointProduct.objects.create(
            external_id="905",
            sku="LATER-905",
            name="Producto mutable posterior",
        )
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("6")})
        transfer = self._transfer(is_received=False, received_at=None)
        snapshot = self.open_transfer_job.open_transfer_snapshot
        member = snapshot.members.get()

        PointTransferLine.objects.filter(pk=transfer.pk).update(
            sent_quantity=Decimal("99"),
            is_cancelled=True,
            is_open=False,
            is_current_snapshot=False,
            item_code=later_product.sku,
            raw_payload={
                "detail": {
                    "FK_articulo": int(later_product.external_id),
                    "isInsumo": False,
                }
            },
        )

        result = self.service.build(month=date(2026, 8, 1))

        self.assertTrue(result.source_complete)
        line = next(item for item in result.lines if item.branch.id == self.centro.id)
        self.assertEqual(line.transfer_out, Decimal("4"))
        self.assertEqual(line.source_trace["transfer_out"], ())
        self.assertEqual(
            line.source_trace["open_transfer_snapshot_out"], (member.id,)
        )
        self.assertFalse(
            any(
                item.product.id == later_product.id and item.transfer_out
                for item in result.lines
            )
        )

    def test_branch_tampering_is_blocked_and_hash_mismatch_fails_closed(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("6")})
        self._transfer(is_received=False, received_at=None)
        snapshot = self.open_transfer_job.open_transfer_snapshot
        member = snapshot.members.get()

        with self.assertRaises(ValidationError):
            PointOpenTransferSnapshotMember.objects.filter(pk=member.pk).update(
                origin_branch=self.plaza
            )

        from pos_bridge.services.open_transfer_sync_service import (
            canonical_open_transfer_payload,
        )

        def branch_tampered_payload(row):
            payload = canonical_open_transfer_payload(row)
            payload["origin_branch_id"] = self.plaza.id
            return payload

        with patch(
            "pos_bridge.services.branch_inventory_traceability_service."
            "canonical_open_transfer_payload",
            side_effect=branch_tampered_payload,
        ):
            tampered = self.service.build(month=date(2026, 8, 1))
        self.assertFalse(tampered.source_complete)
        self.assertIn(
            "OPEN_TRANSFER_SYNC_SNAPSHOT_MEMBER_HASH_MISMATCH",
            " ".join(issue.message for issue in tampered.global_issues),
        )

    def test_late_rerun_does_not_hide_qualifying_close_snapshot(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        late_job = self._movement_job("open_transfers")
        local_tz = timezone.get_current_timezone()
        late_job.started_at = datetime(2026, 9, 2, 2, 0, tzinfo=local_tz)
        late_job.finished_at = datetime(2026, 9, 2, 2, 5, tzinfo=local_tz)
        late_job.result_summary = {
            **late_job.result_summary,
            "open_transfer_manifest": {
                **late_job.result_summary["open_transfer_manifest"],
                "captured_at": "2026-09-02T02:04:00-07:00",
            },
        }
        late_job.save(update_fields=["started_at", "finished_at", "result_summary"])

        result = self.service.build(month=date(2026, 8, 1))

        self.assertTrue(result.source_complete)

    def test_last_sync_date_does_not_replace_transfer_operational_dates(self):
        unrelated_job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_TRANSFERS,
            status=PointSyncJob.STATUS_SUCCESS,
            parameters={
                "start_date": "2026-10-01",
                "end_date": "2026-10-31",
                "branch_filter": "",
            },
            result_summary={
                "transfer_lines_seen": 1,
                "transfer_lines_created": 0,
                "transfer_lines_updated": 1,
            },
        )
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("6")})
        transfer = self._transfer(
            sent_at=datetime(2026, 8, 31, 23, 0, tzinfo=timezone.get_current_timezone()),
            received_at=datetime(2026, 9, 1, 0, 5, tzinfo=timezone.get_current_timezone()),
            sync_job=unrelated_job,
        )

        result = self.service.build(month=date(2026, 8, 1))

        self.assertTrue(result.source_complete)
        origin = next(line for line in result.lines if line.branch == self.centro)
        self.assertEqual(origin.transfer_out, Decimal("4"))
        self.assertIn(transfer.id, origin.source_trace["transfer_out"])

    def test_arrival_only_secondary_product_resolution_issue_attaches_to_destination(self):
        self._closing_lines(
            date(2026, 7, 31),
            {(self.centro, self.product): Decimal("0"), (self.plaza, self.product): Decimal("0")},
        )
        self._closing_lines(
            date(2026, 8, 31),
            {(self.centro, self.product): Decimal("0"), (self.plaza, self.product): Decimal("4")},
        )
        transfer = self._transfer(
            sent_at=datetime(2026, 7, 31, 23, 0, tzinfo=timezone.get_current_timezone()),
            received_at=datetime(2026, 8, 1, 8, 0, tzinfo=timezone.get_current_timezone()),
            item_code="",
            item_name=self.product.name,
        )

        result = self.service.build(month=date(2026, 8, 1))

        destination = next(line for line in result.lines if line.branch == self.plaza)
        issue = next(
            issue
            for issue in destination.issues
            if issue.code == "PRODUCT_RESOLVED_BY_NAME"
        )
        self.assertEqual(issue.source_ids, (transfer.id,))

    def test_completed_transfer_quantity_mismatch_is_explicit_on_both_legs(self):
        stocks = {
            (self.centro, self.product): Decimal("10"),
            (self.plaza, self.product): Decimal("10"),
        }
        self._closing_lines(date(2026, 7, 31), stocks)
        self._closing_lines(
            date(2026, 8, 31),
            {
                (self.centro, self.product): Decimal("6"),
                (self.plaza, self.product): Decimal("13"),
            },
        )
        transfer = self._transfer(sent_quantity="4", received_quantity="3")

        result = self.service.build(month=date(2026, 8, 1))

        by_branch = {line.branch.external_id: line for line in result.lines}
        self.assertEqual(by_branch["CENTRO"].transfer_out, Decimal("4"))
        self.assertEqual(by_branch["CENTRO"].transfer_in, Decimal("1"))
        self.assertEqual(by_branch["PLAZA"].transfer_in, Decimal("3"))
        for branch_code in ("CENTRO", "PLAZA"):
            issue = next(
                issue
                for issue in by_branch[branch_code].issues
                if issue.code == "TRANSFER_QUANTITY_MISMATCH"
            )
            self.assertEqual(issue.source_ids, (transfer.id,))
            self.assertIn("Point retornó 1", issue.message)

    def test_blank_conversion_origin_keeps_destination_without_parent_outflow(self):
        whole = PointProduct.objects.create(
            external_id="WHOLE-001", sku="WHOLE-001", name="Pastel entero"
        )
        slice_product = PointProduct.objects.create(
            external_id="SLICE-001", sku="SLICE-001", name="Rebanada de pastel"
        )
        whole_recipe = Receta.objects.create(
            nombre=whole.name,
            codigo_point=whole.external_id,
            tipo=Receta.TIPO_PRODUCTO_FINAL,
            hash_contenido="trace-whole",
        )
        slice_recipe = Receta.objects.create(
            nombre=slice_product.name,
            codigo_point=slice_product.external_id,
            tipo=Receta.TIPO_PRODUCTO_FINAL,
            hash_contenido="trace-slice",
        )
        RecetaEquivalencia.objects.create(
            receta_porcion=slice_recipe,
            receta_padre=whole_recipe,
            factor_conversion=Decimal("12"),
            tipo_relacion=RecetaEquivalencia.TIPO_CONVERSION,
            activo=True,
        )
        self._closing_lines(
            date(2026, 7, 31),
            {
                (self.centro, whole): Decimal("5"),
                (self.centro, slice_product): Decimal("0"),
            },
        )
        self._closing_lines(
            date(2026, 8, 31),
            {
                (self.centro, whole): Decimal("4"),
                (self.centro, slice_product): Decimal("12"),
            },
        )
        conversion = self._conversion(
            product=slice_product,
            quantity="12",
            source_item_code="",
            source_item_name="",
        )

        result = self.service.build(month=date(2026, 8, 1))

        by_product = {line.product.external_id: line for line in result.lines}
        self.assertEqual(by_product["WHOLE-001"].conversion_out, Decimal("0"))
        self.assertEqual(by_product["SLICE-001"].conversion_in, Decimal("12"))
        self.assertEqual(by_product["WHOLE-001"].source_trace["conversions"], ())
        self.assertEqual(by_product["SLICE-001"].source_trace["conversions"], (conversion.id,))
        self.assertEqual(by_product["WHOLE-001"].source_trace["conversion_out"], ())
        self.assertEqual(by_product["WHOLE-001"].source_trace["conversion_in"], ())
        self.assertEqual(by_product["SLICE-001"].source_trace["conversion_in"], (conversion.id,))
        self.assertEqual(by_product["SLICE-001"].source_trace["conversion_out"], ())
        self.assertIn(
            "MISSING_CONVERSION_ORIGIN",
            {issue.code for issue in by_product["SLICE-001"].issues},
        )
        self.assertEqual(result.company_difference, Decimal("-1"))

    def test_blank_origin_does_not_use_active_derived_presentation_parent(self):
        whole = PointProduct.objects.create(
            external_id="WHOLE-PRESENTATION",
            sku="WHOLE-PRESENTATION",
            name="Pastel presentación entero",
        )
        slice_product = PointProduct.objects.create(
            external_id="SLICE-PRESENTATION",
            sku="SLICE-PRESENTATION",
            name="Rebanada presentación",
        )
        whole_recipe = Receta.objects.create(
            nombre=whole.name,
            codigo_point=whole.external_id,
            tipo=Receta.TIPO_PRODUCTO_FINAL,
            hash_contenido="trace-presentation-whole",
        )
        slice_recipe = Receta.objects.create(
            nombre=slice_product.name,
            codigo_point=slice_product.external_id,
            tipo=Receta.TIPO_PRODUCTO_FINAL,
            hash_contenido="trace-presentation-slice",
        )
        RecetaPresentacionDerivada.objects.create(
            receta_padre=whole_recipe,
            receta_derivada=slice_recipe,
            codigo_point_derivado=slice_product.external_id,
            nombre_derivado=slice_product.name,
            unidades_por_padre=Decimal("10"),
            activo=True,
        )
        self._closing_lines(
            date(2026, 7, 31),
            {
                (self.centro, whole): Decimal("3"),
                (self.centro, slice_product): Decimal("0"),
            },
        )
        self._closing_lines(
            date(2026, 8, 31),
            {
                (self.centro, whole): Decimal("2"),
                (self.centro, slice_product): Decimal("10"),
            },
        )
        conversion = self._conversion(product=slice_product, quantity="10")

        result = self.service.build(month=date(2026, 8, 1))

        by_product = {line.product.external_id: line for line in result.lines}
        self.assertEqual(
            by_product[whole.external_id].conversion_out,
            Decimal("0"),
        )
        self.assertEqual(
            by_product[slice_product.external_id].conversion_in,
            Decimal("10"),
        )
        self.assertEqual(
            by_product[whole.external_id].source_trace["conversions"],
            (),
        )
        self.assertEqual(
            by_product[slice_product.external_id].source_trace["conversion_in"],
            (conversion.id,),
        )
        self.assertIn(
            "MISSING_CONVERSION_ORIGIN",
            {issue.code for issue in by_product[slice_product.external_id].issues},
        )

    def test_supplied_origin_name_matches_parent_and_preserves_secondary_resolution(self):
        whole = PointProduct.objects.create(
            external_id="WHOLE-NAME",
            sku="",
            name="Pastel origen por nombre",
        )
        slice_product = PointProduct.objects.create(
            external_id="SLICE-NAME",
            sku="",
            name="Rebanada origen por nombre",
        )
        whole_recipe = Receta.objects.create(
            nombre=whole.name,
            codigo_point=whole.external_id,
            tipo=Receta.TIPO_PRODUCTO_FINAL,
            hash_contenido="trace-name-whole",
        )
        slice_recipe = Receta.objects.create(
            nombre=slice_product.name,
            codigo_point=slice_product.external_id,
            tipo=Receta.TIPO_PRODUCTO_FINAL,
            hash_contenido="trace-name-slice",
        )
        RecetaEquivalencia.objects.create(
            receta_porcion=slice_recipe,
            receta_padre=whole_recipe,
            factor_conversion=Decimal("12"),
            activo=True,
        )
        stocks = {
            (self.centro, whole): Decimal("5"),
            (self.centro, slice_product): Decimal("0"),
        }
        self._closing_lines(date(2026, 7, 31), stocks)
        self._closing_lines(
            date(2026, 8, 31),
            {
                (self.centro, whole): Decimal("4"),
                (self.centro, slice_product): Decimal("12"),
            },
        )
        conversion = self._conversion(
            product=slice_product,
            source_item_code="",
            source_item_name=whole.name,
        )

        result = self.service.build(month=date(2026, 8, 1))

        origin = next(line for line in result.lines if line.product == whole)
        destination = next(
            line for line in result.lines if line.product == slice_product
        )
        self.assertEqual(origin.conversion_out, Decimal("1"))
        self.assertEqual(destination.conversion_in, Decimal("12"))
        issue = next(
            issue
            for issue in origin.issues
            if issue.code == "PRODUCT_RESOLVED_BY_NAME"
        )
        self.assertEqual(issue.source_ids, (conversion.id,))
        self.assertEqual(origin.source_trace["conversion_out"], (conversion.id,))
        self.assertEqual(destination.source_trace["conversion_in"], (conversion.id,))
        self.assertEqual(
            origin.source_trace["conversion_out_impacts"],
            {conversion.id: Decimal("1")},
        )
        self.assertEqual(
            destination.source_trace["conversion_in_impacts"],
            {conversion.id: Decimal("12")},
        )

    def test_ambiguous_supplied_conversion_origin_is_preserved_without_quantities(self):
        for suffix in ("A", "B"):
            PointProduct.objects.create(
                external_id=f"WHOLE-AMBIGUOUS-{suffix}",
                sku=f"WHOLE-AMBIGUOUS-{suffix}",
                name="Pastel origen ambiguo",
            )
        slice_product = PointProduct.objects.create(
            external_id="SLICE-AMBIGUOUS",
            sku="SLICE-AMBIGUOUS",
            name="Rebanada origen ambiguo",
        )
        parent_recipe = Receta.objects.create(
            nombre="Pastel origen ambiguo",
            codigo_point="RECIPE-AMBIGUOUS-PARENT",
            tipo=Receta.TIPO_PRODUCTO_FINAL,
            hash_contenido="trace-ambiguous-whole",
        )
        slice_recipe = Receta.objects.create(
            nombre=slice_product.name,
            codigo_point=slice_product.external_id,
            tipo=Receta.TIPO_PRODUCTO_FINAL,
            hash_contenido="trace-ambiguous-slice",
        )
        RecetaEquivalencia.objects.create(
            receta_porcion=slice_recipe,
            receta_padre=parent_recipe,
            factor_conversion=Decimal("12"),
            activo=True,
        )
        self._closing_lines(
            date(2026, 7, 31),
            {
                (self.centro, self.product): Decimal("0"),
                (self.centro, slice_product): Decimal("0"),
            },
        )
        self._closing_lines(
            date(2026, 8, 31),
            {
                (self.centro, self.product): Decimal("0"),
                (self.centro, slice_product): Decimal("0"),
            },
        )
        conversion = self._conversion(
            product=slice_product,
            source_item_name=parent_recipe.nombre,
        )

        result = self.service.build(month=date(2026, 8, 1))

        line = next(line for line in result.lines if line.product == slice_product)
        self.assertEqual(line.conversion_in, Decimal("12"))
        self.assertEqual(line.conversion_out, Decimal("0"))
        self.assertEqual(
            {issue.code for issue in line.issues},
            {"AMBIGUOUS_PRODUCT", "MISSING_CONVERSION_ORIGIN"},
        )
        self.assertTrue(all(issue.source_ids == (conversion.id,) for issue in line.issues))

    def test_non_derived_conversion_keeps_destination_without_origin_leg(self):
        slice_product = PointProduct.objects.create(
            external_id="SLICE-002", sku="SLICE-002", name="Rebanada sin origen"
        )
        slice_recipe = Receta.objects.create(
            nombre=slice_product.name,
            codigo_point=slice_product.external_id,
            tipo=Receta.TIPO_PRODUCTO_FINAL,
            hash_contenido="trace-slice-no-origin",
        )
        self._closing_lines(
            date(2026, 7, 31),
            {(self.centro, self.product): Decimal("0"), (self.centro, slice_product): Decimal("0")},
        )
        self._closing_lines(
            date(2026, 8, 31),
            {(self.centro, self.product): Decimal("0"), (self.centro, slice_product): Decimal("0")},
        )
        conversion = self._conversion(product=slice_product, quantity="12")

        result = self.service.build(month=date(2026, 8, 1))

        line = next(line for line in result.lines if line.product == slice_product)
        self.assertEqual(line.conversion_in, Decimal("12"))
        self.assertEqual(line.conversion_out, Decimal("0"))
        self.assertEqual(line.issues[0].code, "NON_DERIVED_CONVERSION")
        self.assertEqual(line.issues[0].source_ids, (conversion.id,))
        self.assertEqual(
            sum((item.conversion_out for item in result.lines), Decimal("0")),
            Decimal("0"),
        )

    def test_conversion_equivalence_mismatch_keeps_destination_without_origin_leg(self):
        configured_whole = PointProduct.objects.create(
            external_id="WHOLE-CONFIGURED",
            sku="WHOLE-CONFIGURED",
            name="Entero configurado",
        )
        reported_whole = PointProduct.objects.create(
            external_id="WHOLE-REPORTED",
            sku="WHOLE-REPORTED",
            name="Entero reportado",
        )
        slice_product = PointProduct.objects.create(
            external_id="SLICE-MISMATCH",
            sku="SLICE-MISMATCH",
            name="Rebanada con conflicto",
        )
        configured_recipe = Receta.objects.create(
            nombre=configured_whole.name,
            codigo_point=configured_whole.external_id,
            tipo=Receta.TIPO_PRODUCTO_FINAL,
            hash_contenido="trace-configured-whole",
        )
        Receta.objects.create(
            nombre=reported_whole.name,
            codigo_point=reported_whole.external_id,
            tipo=Receta.TIPO_PRODUCTO_FINAL,
            hash_contenido="trace-reported-whole",
        )
        slice_recipe = Receta.objects.create(
            nombre=slice_product.name,
            codigo_point=slice_product.external_id,
            tipo=Receta.TIPO_PRODUCTO_FINAL,
            hash_contenido="trace-mismatched-slice",
        )
        RecetaEquivalencia.objects.create(
            receta_porcion=slice_recipe,
            receta_padre=configured_recipe,
            factor_conversion=Decimal("12"),
            activo=True,
        )
        self._closing_lines(
            date(2026, 7, 31),
            {
                (self.centro, self.product): Decimal("0"),
                (self.centro, slice_product): Decimal("0"),
            },
        )
        self._closing_lines(
            date(2026, 8, 31),
            {
                (self.centro, self.product): Decimal("0"),
                (self.centro, slice_product): Decimal("0"),
            },
        )
        conversion = self._conversion(
            product=slice_product,
            source_item_code=reported_whole.external_id,
            source_item_name=reported_whole.name,
        )

        result = self.service.build(month=date(2026, 8, 1))

        line = next(line for line in result.lines if line.product == slice_product)
        self.assertEqual(line.conversion_in, Decimal("12"))
        self.assertEqual(line.issues[0].code, "CONVERSION_EQUIVALENCE_MISMATCH")
        self.assertEqual(line.issues[0].source_ids, (conversion.id,))
        self.assertEqual(
            sum((item.conversion_out for item in result.lines), Decimal("0")),
            Decimal("0"),
        )

    def test_conversion_missing_destination_is_auditable_without_inventory_leg(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        unknown = PointProduct(
            external_id="UNKNOWN-CONVERSION",
            sku="UNKNOWN-CONVERSION",
            name="Resultado desconocido",
        )
        conversion = self._conversion(product=unknown, quantity="9")

        result = self.service.build(month=date(2026, 8, 1))

        self.assertEqual(len(result.lines), 1)
        self.assertEqual(result.lines[0].conversion_in, Decimal("0"))
        issue = result.global_issues[0]
        self.assertEqual(issue.code, "MISSING_CONVERSION_DESTINATION")
        self.assertEqual(issue.source_ids, (conversion.id,))

    def test_transfer_and_conversion_authority_failures_stop_calculation(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("10")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("10")})
        self.transfer_job.result_summary = {
            "transfer_lines_seen": 1,
            "transfer_lines_created": 0,
            "transfer_lines_updated": 0,
        }
        self.transfer_job.save(update_fields=["result_summary", "updated_at"])
        self.conversion_job.status = PointSyncJob.STATUS_PARTIAL
        self.conversion_job.save(update_fields=["status", "updated_at"])

        result = self.service.build(month=date(2026, 8, 1))

        self.assertFalse(result.source_complete)
        self.assertEqual(result.lines, ())
        messages = " ".join(issue.message for issue in result.global_issues)
        self.assertIn("TRANSFER_SYNC_COUNT_MISMATCH", messages)
        self.assertIn("CONVERSION_SYNC_JOB_PARTIAL", messages)

    def test_query_count_does_not_grow_with_product_location_lines(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("1")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("1")})
        self._sale()
        self._production()
        self._waste()
        with CaptureQueriesContext(connection) as baseline_queries:
            baseline = self.service.build(month=date(2026, 8, 1))

        extra_products = [
            PointProduct.objects.create(
                external_id=f"PASTEL-{number:03d}",
                sku=f"PASTEL-{number:03d}",
                name=f"Pastel {number}",
            )
            for number in range(2, 8)
        ]
        products = [self.product, *extra_products]
        stocks = {
            (branch, product): Decimal("1")
            for branch in (self.centro, self.plaza)
            for product in products
        }
        self._closing_lines(date(2026, 7, 31), stocks, fingerprint_suffix="-expanded")
        self._closing_lines(date(2026, 8, 31), stocks, fingerprint_suffix="-expanded")
        for branch in (self.centro, self.plaza):
            for product in products:
                self._sale(branch=branch, product=product)
                self._production(
                    branch=branch,
                    item_code=product.external_id,
                    item_name=product.name,
                )
                self._waste(
                    branch=branch,
                    item_code=product.external_id,
                    item_name=product.name,
                )

        with CaptureQueriesContext(connection) as expanded_queries:
            expanded = self.service.build(month=date(2026, 8, 1))

        self.assertEqual(len(baseline.lines), 1)
        self.assertEqual(len(expanded.lines), 14)
        self.assertEqual(len(expanded_queries), len(baseline_queries))
        self.assertLessEqual(len(expanded_queries), 25)

    def test_query_count_does_not_grow_with_open_snapshot_members(self):
        self._closing(date(2026, 7, 31), {self.centro: Decimal("20")})
        self._closing(date(2026, 8, 31), {self.centro: Decimal("19")})
        self._transfer(
            sent_quantity="1",
            received_quantity="0",
            is_received=False,
            received_at=None,
        )
        with CaptureQueriesContext(connection) as baseline_queries:
            baseline = self.service.build(month=date(2026, 8, 1))

        for sequence in range(2, 12):
            self._transfer(
                sent_quantity="1",
                received_quantity="0",
                is_received=False,
                received_at=None,
                transfer_external_id=f"open-query-{sequence}",
            )
        with CaptureQueriesContext(connection) as expanded_queries:
            expanded = self.service.build(month=date(2026, 8, 1))

        self.assertTrue(baseline.source_complete)
        self.assertTrue(expanded.source_complete)
        self.assertEqual(len(expanded_queries), len(baseline_queries))
        self.assertLessEqual(len(expanded_queries), 25)

    def test_query_count_does_not_grow_with_transfer_raw_payloads(self):
        target = PointProduct.objects.create(
            external_id="906",
            sku="TRANSFER-906",
            name="Producto transferido por FK",
        )
        stocks = {
            (self.centro, target): Decimal("20"),
            (self.plaza, target): Decimal("0"),
        }
        self._closing_lines(date(2026, 7, 31), stocks)
        self._closing_lines(date(2026, 8, 31), stocks)
        raw_payload = {
            "detail": {"FK_articulo": int(target.external_id), "isInsumo": False}
        }
        self._transfer(item_code=target.sku, raw_payload=raw_payload)
        with CaptureQueriesContext(connection) as baseline_queries:
            baseline = self.service.build(month=date(2026, 8, 1))

        for sequence in range(2, 12):
            self._transfer(
                item_code=target.sku,
                raw_payload=raw_payload,
                transfer_external_id=f"raw-query-{sequence}",
            )
        with CaptureQueriesContext(connection) as expanded_queries:
            expanded = self.service.build(month=date(2026, 8, 1))

        self.assertTrue(baseline.source_complete)
        self.assertTrue(expanded.source_complete)
        self.assertEqual(len(expanded_queries), len(baseline_queries))
        self.assertLessEqual(len(expanded_queries), 25)

    def test_direct_loader_omits_unused_job_and_product_payload_joins(self):
        self._sale()
        self._production()
        self._waste()
        indexes = self.service._build_product_indexes([self.product])
        with CaptureQueriesContext(connection) as queries:
            self.service._load_direct_movements(month_start=date(2026, 8, 1),
                closing_date=date(2026, 8, 31), product_indexes=indexes)
        for table in ("pos_bridge_daily_sales", "pos_bridge_production_lines", "pos_bridge_waste_lines"):
            sql = next(q["sql"] for q in queries if f'FROM "{table}"' in q["sql"])
            self.assertNotIn('JOIN "pos_bridge_sync_jobs"', sql)
            self.assertNotIn('JOIN "pos_bridge_products"', sql)

    def test_direct_loader_branch_scope_preserves_global_coverage_and_local_quantities(self):
        self._sale(branch=self.centro, quantity="2")
        self._sale(branch=self.plaza, quantity="3")
        self._production(branch=self.centro, quantity="4")
        self._production(branch=self.plaza, quantity="5")
        self._waste(branch=self.centro, quantity="1")
        self._waste(branch=self.plaza, quantity="2")
        indexes = self.service._build_product_indexes([self.product])
        kwargs = dict(month_start=date(2026, 8, 1), closing_date=date(2026, 8, 31), product_indexes=indexes)
        full = self.service._load_direct_movements(**kwargs)
        scoped = self.service._load_direct_movements(**kwargs, branch_ids=(self.centro.pk,))
        for global_map, scoped_map in zip(full[:11], scoped[:11]):
            self.assertEqual({key: value for key, value in global_map.items() if key[0] == self.centro.pk}, scoped_map)
        self.assertEqual(full[-1], scoped[-1])
        self.assertEqual(scoped[-1], ())
        self.production_job.status = PointSyncJob.STATUS_FAILED
        self.production_job.save(update_fields=["status"])
        self.assertTrue(self.service._load_direct_movements(**kwargs, branch_ids=(self.centro.pk,))[-1])
