from __future__ import annotations

import inspect
import json
import logging
from datetime import date
from decimal import Decimal

from django.conf import settings
from django.db import transaction
from django.db.models import Q
from django.utils import timezone

from core.cache_versions import bump_cache_scopes
from core.audit import log_event
from core.branch_catalog import resolver_sucursal_por_texto
from core.models import Sucursal
from pos_bridge.config import load_point_bridge_settings
from pos_bridge.models import (
    PointBranch,
    PointDailyBranchIndicator,
    PointDailySale,
    PointExtractionLog,
    PointInventorySnapshot,
    PointProduct,
    PointSyncJob,
)
from pos_bridge.services.inventory_payload_store import store_exact_inventory_payloads
from pos_bridge.services.alert_service import PointAlertService
from pos_bridge.services.inventory_extractor import PointInventoryExtractor
from pos_bridge.services.point_account_session_lock import point_account_session_lock
from pos_bridge.services.point_http_client import PointHttpSessionClient
from pos_bridge.services.point_inventory_cost_capture_service import PointInventoryCostCaptureService
from pos_bridge.services.product_recipe_sync_service import PointProductRecipeSyncService
from pos_bridge.services.product_month_source_mutex import lock_product_month_sources, snapshot_affected_months
from pos_bridge.services.recipe_gap_audit_service import PointRecipeGapAuditService
from pos_bridge.services.sales_branch_indicator_service import PointSalesBranchIndicatorService
from pos_bridge.services.sales_extractor import PointSalesExtractor
from pos_bridge.services.sales_matching_service import PointSalesMatchingService
from pos_bridge.utils.exceptions import ExtractionError, PersistenceError, PosBridgeError
from pos_bridge.utils.helpers import normalize_text, sanitize_sensitive_data
from pos_bridge.utils.logger import get_job_logger, get_pos_bridge_logger
from pos_bridge.utils.source_retry import source_error_metadata
from reportes.analytics_service import mark_analytics_dirty_for_range
from recetas.models import VentaHistorica


LOG_LEVELS = {
    PointExtractionLog.LEVEL_DEBUG: logging.DEBUG,
    PointExtractionLog.LEVEL_INFO: logging.INFO,
    PointExtractionLog.LEVEL_WARNING: logging.WARNING,
    PointExtractionLog.LEVEL_ERROR: logging.ERROR,
}


def _share_inventory_payloads(snapshots):
    references = [snapshot for snapshot in snapshots if snapshot.raw_payload not in ({}, None)]
    for start in range(0, len(references), 500):
        batch = references[start:start + 500]
        documents = [json.dumps(snapshot.raw_payload, allow_nan=False) for snapshot in batch]
        payload_ids = store_exact_inventory_payloads(documents)
        for snapshot, payload_id in zip(batch, payload_ids, strict=True):
            snapshot.shared_payload_id = payload_id
            snapshot.raw_payload = {}


class PointSyncService:
    SALES_HISTORY_SOURCE = "POINT_BRIDGE_SALES"

    def __init__(
        self,
        extractor: PointInventoryExtractor | None = None,
        inventory_cost_capture_service: PointInventoryCostCaptureService | None = None,
        sales_extractor: PointSalesExtractor | None = None,
        sales_matcher: PointSalesMatchingService | None = None,
        recipe_sync_service: PointProductRecipeSyncService | None = None,
        recipe_gap_audit_service: PointRecipeGapAuditService | None = None,
    ):
        self.settings = load_point_bridge_settings()
        self.extractor = extractor or PointInventoryExtractor(self.settings)
        self.inventory_cost_capture_service = inventory_cost_capture_service or PointInventoryCostCaptureService(self.settings)
        self.sales_extractor = sales_extractor or PointSalesExtractor(self.settings)
        self.sales_matcher = sales_matcher or PointSalesMatchingService()
        self.recipe_sync_service = recipe_sync_service or PointProductRecipeSyncService(self.settings)
        self.recipe_gap_audit_service = recipe_gap_audit_service or PointRecipeGapAuditService(self.settings)
        self.sales_indicator_service = PointSalesBranchIndicatorService(self.settings)
        self.logger = get_pos_bridge_logger()
        self.alert_service = PointAlertService()

    def _resolve_erp_branch(self, branch_payload: dict):
        external_id = str(branch_payload.get("external_id") or "").strip()
        name = str(branch_payload.get("name") or "").strip()
        match = None
        if external_id:
            match = Sucursal.objects.filter(codigo__iexact=external_id).first()
        if match is None and name:
            # Resolver canónico (FASE 2): nombre/código normalizado, tolerante a prefijo 'Sucursal ' y acentos.
            match = resolver_sucursal_por_texto(name)
        if match is None and name:
            # Respaldo difuso: coincidencia parcial única (comportamiento previo preservado).
            normalized = normalize_text(name)
            matches = [
                branch
                for branch in Sucursal.objects.all().only("id", "nombre")
                if normalized and normalized in normalize_text(branch.nombre)
            ]
            if len(matches) == 1:
                match = matches[0]
        if match is None and name:
            alias_ids = set(
                PointBranch.objects.filter(
                    normalized_name=normalize_text(name),
                    erp_branch_id__isnull=False,
                ).values_list("erp_branch_id", flat=True)
            )
            if len(alias_ids) == 1:
                match = Sucursal.objects.filter(id=alias_ids.pop()).first()
        return match

    def record_log(self, sync_job: PointSyncJob, level: str, message: str, *, context: dict | None = None) -> None:
        context = sanitize_sensitive_data(context or {})
        PointExtractionLog.objects.create(sync_job=sync_job, level=level, message=message, context=context)
        logger = get_job_logger(sync_job.id)
        logger.log(LOG_LEVELS.get(level, logging.INFO), "%s | %s", message, context)

    def create_job(
        self,
        *,
        job_type: str = PointSyncJob.JOB_TYPE_INVENTORY,
        triggered_by=None,
        parameters: dict | None = None,
        attempt_count: int = 1,
    ) -> PointSyncJob:
        return PointSyncJob.objects.create(
            job_type=job_type,
            status=PointSyncJob.STATUS_RUNNING,
            started_at=timezone.now(),
            triggered_by=triggered_by,
            parameters=parameters or {},
            attempt_count=attempt_count,
        )

    def _upsert_branch(self, payload: dict) -> PointBranch:
        defaults = {
            "name": payload["name"],
            "status": payload["status"],
            "metadata": payload.get("metadata") or {},
            "erp_branch": self._resolve_erp_branch(payload),
            "last_seen_at": timezone.now(),
        }
        branch, _ = PointBranch.objects.update_or_create(
            external_id=payload["external_id"],
            defaults=defaults,
        )
        return branch

    def _point_health_counters(self, sync_job: PointSyncJob) -> dict[str, int]:
        warning_logs = PointExtractionLog.objects.filter(
            sync_job=sync_job,
            level=PointExtractionLog.LEVEL_WARNING,
        )
        return {
            "point_retry_events": warning_logs.filter(context__event="point_http_retry").count(),
            "point_relogin_events": warning_logs.filter(context__event="point_relogin").count(),
        }

    @transaction.atomic
    def _upsert_product(self, payload: dict) -> PointProduct:
        from pos_bridge.services.product_count_units import COUNT_UNIT_KEY
        existing = PointProduct.objects.select_for_update().filter(external_id=payload['external_id']).first()
        metadata = dict(payload.get('metadata') or {})
        if existing and COUNT_UNIT_KEY in (existing.metadata or {}):
            metadata[COUNT_UNIT_KEY] = existing.metadata[COUNT_UNIT_KEY]
        defaults = {
            "sku": payload["sku"],
            "name": payload["name"],
            "category": payload["category"],
            "active": True,
            "metadata": metadata,
        }
        product, _ = PointProduct.objects.update_or_create(
            external_id=payload["external_id"],
            defaults=defaults,
        )
        return product

    @transaction.atomic
    def persist_branch_inventory(self, sync_job: PointSyncJob, branch_result) -> dict:
        lock_product_month_sources(snapshot_affected_months(branch_result.captured_at))
        branch = self._upsert_branch(branch_result.branch)
        snapshots_to_create = []
        products_seen = 0

        for row in branch_result.inventory_rows:
            product = self._upsert_product(row)
            products_seen += 1
            snapshots_to_create.append(
                PointInventorySnapshot(
                    branch=branch,
                    product=product,
                    stock=row["stock"],
                    min_stock=row["min_stock"],
                    max_stock=row["max_stock"],
                    captured_at=branch_result.captured_at,
                    sync_job=sync_job,
                    raw_payload=row["raw_payload"],
                )
            )

        if settings.POINT_INVENTORY_SHARE_PAYLOADS:
            _share_inventory_payloads(snapshots_to_create)
        PointInventorySnapshot.objects.bulk_create(snapshots_to_create, batch_size=500)
        from reportes.services_inventory_audit_refresh import enqueue_inventory_audit_months
        enqueue_inventory_audit_months(snapshot_affected_months(branch_result.captured_at))
        if snapshots_to_create:
            bump_cache_scopes("dashboard")
            captured_days = [timezone.localtime(row.captured_at).date() if timezone.is_aware(row.captured_at) else row.captured_at.date() for row in snapshots_to_create]
            mark_analytics_dirty_for_range(
                start_date=min(captured_days),
                end_date=max(captured_days),
                include_production=True,
                reason="point_inventory_sync_service",
            )
        return {
            "branch_id": branch.id,
            "branch_external_id": branch.external_id,
            "products_seen": products_seen,
            "snapshots_created": len(snapshots_to_create),
        }

    def _upsert_sales_product(self, payload: dict) -> PointProduct:
        metadata = payload.get("metadata") or {}
        family = str(payload.get("family") or "").strip()
        if family:
            metadata = {**metadata, "family": family}
        return self._upsert_product(
            {
                "external_id": payload["external_id"],
                "sku": payload["sku"],
                "name": payload["name"],
                "category": payload["category"],
                "metadata": metadata,
            }
        )

    def _upsert_sales_materialization(
        self,
        *,
        receta,
        sucursal,
        sale_date: date,
        quantity,
        tickets: int,
        total_amount,
    ) -> tuple[int, int]:
        existing_qs = VentaHistorica.objects.filter(
            receta=receta,
            fecha=sale_date,
            fuente=self.SALES_HISTORY_SOURCE,
        )
        if sucursal is not None:
            existing_qs = existing_qs.filter(sucursal=sucursal)
        else:
            existing_qs = existing_qs.filter(sucursal__isnull=True)

        existing = existing_qs.order_by("id").first()
        duplicates = existing_qs.exclude(id=existing.id).count() if existing is not None else 0
        if duplicates:
            existing_qs.exclude(id=existing.id).delete()

        payload = {
            "cantidad": quantity,
            "tickets": max(0, int(tickets or 0)),
            "monto_total": total_amount,
            "fuente": self.SALES_HISTORY_SOURCE,
        }
        if existing is None:
            VentaHistorica.objects.create(receta=receta, sucursal=sucursal, fecha=sale_date, **payload)
            return 1, 0

        for field, value in payload.items():
            setattr(existing, field, value)
        existing.save(update_fields=["cantidad", "tickets", "monto_total", "fuente", "actualizado_en"])
        return 0, 1

    @transaction.atomic
    def persist_daily_sales(self, sync_job: PointSyncJob, sales_result) -> dict:
        lock_product_month_sources([sales_result.sale_date])
        branch = self._upsert_branch(sales_result.branch)
        created_sales = 0
        updated_sales = 0
        created_history = 0
        updated_history = 0
        unresolved_recipe_rows = 0
        unresolved_branch_rows = 0
        point_identity_synced = 0
        history_accumulator: dict[tuple[int, int | None, date], dict[str, object]] = {}

        for row in sales_result.sales_rows:
            product = self._upsert_sales_product(row)
            receta = None
            if not self.sales_matcher.is_non_recipe_sale_row(row):
                receta = self.sales_matcher.resolve_receta(codigo_point=row["sku"], point_name=row["name"])
                if receta is not None:
                    point_identity_synced += self.sales_matcher.sync_point_identity(
                        receta=receta,
                        codigo_point=row["sku"],
                        nombre_point=row["name"],
                    )
                else:
                    unresolved_recipe_rows += 1

            defaults = {
                "receta": receta,
                "sync_job": sync_job,
                "quantity": row["quantity"],
                "tickets": max(0, int(row.get("tickets") or 0)),
                "gross_amount": row["gross_amount"],
                "discount_amount": row["discount_amount"],
                "total_amount": row["total_amount"],
                "tax_amount": row["tax_amount"],
                "net_amount": row["net_amount"],
                "source_endpoint": row.get("source_endpoint") or "/Report/VentasCategorias",
                "raw_payload": row["raw_payload"],
            }
            _, created = PointDailySale.objects.update_or_create(
                sale_date=sales_result.sale_date,
                branch=branch,
                product=product,
                defaults=defaults,
            )
            if created:
                created_sales += 1
            else:
                updated_sales += 1

            if receta is None:
                continue
            if branch.erp_branch is None:
                unresolved_branch_rows += 1
                continue
            key = (receta.id, branch.erp_branch.id if branch.erp_branch_id else None, sales_result.sale_date)
            bucket = history_accumulator.setdefault(
                key,
                {
                    "receta": receta,
                    "sucursal": branch.erp_branch,
                    "sale_date": sales_result.sale_date,
                    "quantity": Decimal("0"),
                    "tickets": 0,
                    "total_amount": Decimal("0"),
                },
            )
            bucket["quantity"] = Decimal(str(bucket["quantity"])) + Decimal(str(row["quantity"] or 0))
            bucket["tickets"] = int(bucket["tickets"] or 0) + max(0, int(row.get("tickets") or 0))
            bucket["total_amount"] = Decimal(str(bucket["total_amount"])) + Decimal(
                str(row["total_amount"] or row["gross_amount"] or row["net_amount"] or 0)
            )

        for payload in history_accumulator.values():
            vh_created, vh_updated = self._upsert_sales_materialization(
                receta=payload["receta"],
                sucursal=payload["sucursal"],
                sale_date=payload["sale_date"],
                quantity=payload["quantity"],
                tickets=payload["tickets"],
                total_amount=payload["total_amount"],
            )
            created_history += vh_created
            updated_history += vh_updated

        return {
            "branch_id": branch.id,
            "branch_external_id": branch.external_id,
            "sale_date": sales_result.sale_date.isoformat(),
            "sales_rows": len(sales_result.sales_rows),
            "daily_sales_created": created_sales,
            "daily_sales_updated": updated_sales,
            "historical_sales_created": created_history,
            "historical_sales_updated": updated_history,
            "unresolved_recipe_rows": unresolved_recipe_rows,
            "unresolved_branch_rows": unresolved_branch_rows,
            "point_identity_synced": point_identity_synced,
        }

    def persist_daily_branch_indicator(self, *, sync_job: PointSyncJob, branch: PointBranch, sale_date: date) -> dict:
        try:
            indicator_payload = self.sales_indicator_service.fetch_branch_day(branch=branch, indicator_date=sale_date)
        except PointDailyBranchIndicator.DoesNotExist as exc:
            self.record_log(
                sync_job,
                PointExtractionLog.LEVEL_WARNING,
                "Indicador diario Point no disponible; ventas quedan cargadas sin tickets para este branch-day.",
                context={
                    "branch_external_id": branch.external_id,
                    "branch_name": branch.name,
                    "sale_date": sale_date.isoformat(),
                    "error": str(exc),
                },
            )
            return {
                "indicator_created": 0,
                "indicator_updated": 0,
                "indicator_missing": 1,
                "total_tickets": 0,
                "total_amount": "0",
            }

        _, created = self.sales_indicator_service.persist_branch_day(indicator_payload=indicator_payload, sync_job=sync_job)
        return {
            "indicator_created": 1 if created else 0,
            "indicator_updated": 0 if created else 1,
            "indicator_missing": 0,
            "total_tickets": indicator_payload.total_tickets,
            "total_amount": indicator_payload.total_amount,
        }

    def mark_success(self, sync_job: PointSyncJob, summary: dict) -> PointSyncJob:
        summary = sanitize_sensitive_data(summary)
        sync_job.status = PointSyncJob.STATUS_SUCCESS
        sync_job.finished_at = timezone.now()
        sync_job.result_summary = summary
        sync_job.error_message = ""
        sync_job.save(update_fields=["status", "finished_at", "result_summary", "error_message", "updated_at"])
        log_event(sync_job.triggered_by, "POS_BRIDGE_SYNC_SUCCESS", "pos_bridge.PointSyncJob", str(sync_job.id), payload=summary)
        return sync_job

    def mark_partial(self, sync_job: PointSyncJob, summary: dict, *, warning_message: str = "") -> PointSyncJob:
        summary = sanitize_sensitive_data(summary)
        sync_job.status = PointSyncJob.STATUS_PARTIAL
        sync_job.finished_at = timezone.now()
        sync_job.result_summary = summary
        sync_job.error_message = warning_message
        sync_job.save(update_fields=["status", "finished_at", "result_summary", "error_message", "updated_at"])
        if warning_message:
            self.record_log(sync_job, PointExtractionLog.LEVEL_WARNING, warning_message, context=summary)
        log_event(sync_job.triggered_by, "POS_BRIDGE_SYNC_PARTIAL", "pos_bridge.PointSyncJob", str(sync_job.id), payload=summary)
        return sync_job

    def mark_failure(self, sync_job: PointSyncJob, exc: Exception) -> PointSyncJob:
        context = sanitize_sensitive_data(getattr(exc, "context", {}) or {})
        sync_job.status = PointSyncJob.STATUS_FAILED
        sync_job.finished_at = timezone.now()
        sync_job.error_message = str(exc)
        retry_metadata = source_error_metadata(exc)
        if "retryable" in context:
            retry_metadata["retryable"] = bool(context["retryable"])
        if context.get("error_type"):
            retry_metadata["error_type"] = context["error_type"]
        sync_job.result_summary = {**(sync_job.result_summary or {}), **retry_metadata}
        sync_job.artifacts = {**sync_job.artifacts, **context}
        sync_job.save(update_fields=["status", "finished_at", "error_message", "result_summary", "artifacts", "updated_at"])
        self.record_log(sync_job, PointExtractionLog.LEVEL_ERROR, str(exc), context=context)
        self.alert_service.emit_failure(job_id=sync_job.id, message=str(exc), context=context)
        log_event(
            sync_job.triggered_by,
            "POS_BRIDGE_SYNC_FAILED",
            "pos_bridge.PointSyncJob",
            str(sync_job.id),
            payload={"error": str(exc), "context": context},
        )
        return sync_job

    def _validate_inventory_cut(self, branch_results, *, full_scope: bool) -> list[dict]:
        observed = {
            branch_result.branch["external_id"]: {
                (row["external_id"], row["sku"]) for row in branch_result.inventory_rows
            }
            for branch_result in branch_results
        }
        published = PointInventorySnapshot.objects.filter(
            Q(sync_job__result_summary__inventory_cut_published=True)
            | Q(sync_job__status=PointSyncJob.STATUS_SUCCESS)
            | Q(sync_job__status=PointSyncJob.STATUS_PARTIAL, sync_job__result_summary__inventory_cost_status="FAILED"),
            sync_job__job_type=PointSyncJob.JOB_TYPE_INVENTORY,
        ).order_by("-captured_at", "-pk")
        # Match the audited run by timestamp as well as ID to avoid collisions in other databases.
        initial_cut = Q(
            sync_job_id=147041,
            sync_job__started_at="2026-11-16T04:05:18.676533Z",
            sync_job__status=PointSyncJob.STATUS_SUCCESS,
        )
        if published.filter(initial_cut).exists():
            published = published.filter(initial_cut | Q(sync_job__result_summary__inventory_cut_published=True))

        if full_scope:
            # Compare equivalent cuts. A one-branch refresh cannot replace the reference for all stores.
            full_cut = published.filter(
                Q(sync_job__parameters__branch_filter="") | Q(sync_job__parameters__branch_filter__isnull=True),
                Q(sync_job__parameters__limit_branches=None) | Q(sync_job__parameters__limit_branches__isnull=True),
            )
            reference_job = full_cut.values_list("sync_job_id", flat=True).first()
            expected = published.filter(sync_job_id=reference_job)
        else:
            expected_scope = Q(pk__in=[])
            for branch_id in observed:
                reference_job = published.filter(branch__external_id=branch_id).values_list("sync_job_id", flat=True).first()
                expected_scope |= Q(branch__external_id=branch_id, sync_job_id=reference_job)
            expected = published.filter(expected_scope)

        excluded = {name.strip().casefold() for name in self.settings.sales_excluded_branches} if full_scope else set()
        missing_by_branch = {}
        for branch_id, branch_name, job_id, product_id, sku, name in expected.filter(
            branch__status=PointBranch.STATUS_ACTIVE, product__active=True,
        ).order_by("branch__external_id", "product__external_id").values_list(
            "branch__external_id", "branch__name", "sync_job_id", "product__external_id", "product__sku", "product__name",
        ).distinct():
            if branch_name.strip().casefold() in excluded or (product_id, sku) in observed.get(branch_id, ()):
                continue
            missing_branch = missing_by_branch.setdefault(branch_id, {
                "branch_external_id": branch_id, "branch_name": branch_name, "reference_job_id": job_id, "products": [],
            })
            missing_branch["products"].append({"product_external_id": product_id, "sku": sku, "name": name})

        transitions = self._confirm_inventory_catalog_changes(observed, missing_by_branch)
        if missing_by_branch:
            missing_count = sum(len(branch["products"]) for branch in missing_by_branch.values())
            raise ExtractionError(
                f"Corte Point incompleto ({missing_count} faltantes por sucursal y producto). "
                "Se conserva el último corte publicado.",
                context={"missing_inventory_products": list(missing_by_branch.values()), "retryable": True},
            )

        return transitions

    def _confirm_inventory_catalog_changes(self, observed, missing_by_branch) -> list[dict]:
        # The caller holds the Point account lock. A missing warehouse still fails
        # validation, even when the missing product happens to be discontinued.
        candidates = {
            product["product_external_id"]
            for branch_id, branch in missing_by_branch.items()
            if branch_id in observed
            for product in branch["products"]
            if product["product_external_id"].isascii() and product["product_external_id"].isdigit()
        }
        if not candidates:
            return []

        codes_by_id = {}
        for items in observed.values():
            for product_id, sku in items:
                if product_id in candidates:
                    codes_by_id.setdefault(product_id, set()).add(sku)

        with PointHttpSessionClient(self.settings) as client:
            client.login()
            details = {product_id: client.get_product_detail(product_id) for product_id in sorted(candidates)}

        transitions = []
        for branch_id, branch in list(missing_by_branch.items()):
            if branch_id not in observed:
                continue
            pending = []
            for product in branch["products"]:
                product_id = product["product_external_id"]
                previous_sku = product["sku"]
                detail = details.get(product_id, {})
                official_sku = str(detail.get("Codigo") or "").strip()
                same_identity = str(detail.get("PK_Producto") or "") == product_id and bool(official_sku)
                observed_codes = codes_by_id.get(product_id, set())
                retired = (
                    detail.get("Activo") is False and bool(detail.get("Fecha_baja"))
                    and official_sku == previous_sku and not observed_codes
                )
                renamed = (
                    detail.get("Activo") is True and official_sku != previous_sku
                    and observed_codes == {official_sku} and (product_id, official_sku) in observed[branch_id]
                )
                if not same_identity or not (retired or renamed):
                    pending.append(product)
                    continue
                transitions.append({
                    "branch_external_id": branch_id,
                    "product_external_id": product_id,
                    "previous_sku": previous_sku,
                    "catalog_sku": official_sku,
                    "state": "DISCONTINUED" if retired else "SKU_UPDATED",
                    "discontinued_at": detail.get("Fecha_baja") if retired else None,
                })
            if pending:
                branch["products"] = pending
            else:
                del missing_by_branch[branch_id]
        return transitions

    def _validate_requested_inventory_branches(self, branch_results, branch_filter: str, limit_branches: int | None) -> None:
        catalog = [
            {"value": external_id, "label": name}
            for external_id, name in PointBranch.objects.values_list("external_id", "name")
        ]
        requested = PointInventoryExtractor._apply_branch_filter(catalog, branch_filter)
        observed = [result.branch["external_id"] for result in branch_results]
        expected = {branch["value"] for branch in requested}
        if not expected:
            # Allow the first capture for a branch when Point returns an exact ID or name.
            token = branch_filter.strip().casefold()
            expected = {
                result.branch["external_id"]
                for result in branch_results
                if token in {
                    result.branch["external_id"].strip().casefold(),
                    result.branch["name"].strip().casefold(),
                }
            }

        observed_ids = set(observed)
        if (
            len(observed) == len(observed_ids)
            and observed_ids <= expected
            and len(observed_ids) == (len(expected) if limit_branches is None else min(limit_branches, len(expected)))
        ):
            return

        raise ExtractionError(
            "El corte Point devolvió sucursales distintas de las solicitadas. Se conserva el último corte publicado.",
            context={
                "requested_inventory_branch_ids": sorted(expected),
                "observed_inventory_branch_ids": sorted(observed),
                "retryable": True,
            },
        )

    @transaction.atomic
    def _publish_inventory_cut(self, sync_job, branch_results, summary, *, full_scope: bool) -> None:
        branch_filter = sync_job.parameters["branch_filter"]
        if branch_filter:
            self._validate_requested_inventory_branches(branch_results, branch_filter, sync_job.parameters["limit_branches"])
        transitions = self._validate_inventory_cut(branch_results, full_scope=full_scope)
        if transitions:
            summary["inventory_catalog_changes"] = transitions
        for branch_result in branch_results:
            branch_summary = self.persist_branch_inventory(sync_job, branch_result)
            summary["branches_processed"] += 1
            summary["products_seen"] += branch_summary["products_seen"]
            summary["snapshots_created"] += branch_summary["snapshots_created"]
            summary["raw_exports"].append(branch_result.raw_export_path)
            self.record_log(
                sync_job,
                PointExtractionLog.LEVEL_INFO,
                f"Sucursal procesada {branch_result.branch['external_id']}.",
                context=branch_summary,
            )
        # Inventory is already visible while optional cost capture runs separately.
        summary["inventory_cut_published"] = True
        sync_job.result_summary = sanitize_sensitive_data(summary)
        sync_job.save(update_fields=["result_summary", "updated_at"])

    def run_inventory_sync(
        self,
        *,
        triggered_by=None,
        branch_filter: str | None = None,
        limit_branches: int | None = None,
        capture_costs: bool | None = None,
        attempt_count: int = 1,
    ) -> PointSyncJob:
        should_capture_costs = bool(
            self.settings.inventory_cost_capture_enabled
            if capture_costs is None
            else capture_costs
        ) and branch_filter is None and limit_branches is None
        parameters = {
            "branch_filter": branch_filter or "",
            "limit_branches": limit_branches,
            "capture_costs": should_capture_costs,
            "inventory_cost_capture_branch": self.settings.inventory_cost_capture_branch,
            "settings": self.settings.safe_dict(),
        }
        sync_job = self.create_job(triggered_by=triggered_by, parameters=parameters, attempt_count=attempt_count)
        self.record_log(sync_job, PointExtractionLog.LEVEL_INFO, "Inicio de sincronización Point inventario.", context=parameters)

        try:
            summary = {
                "branches_processed": 0,
                "products_seen": 0,
                "snapshots_created": 0,
                "raw_exports": [],
                "inventory_cost_capture_enabled": should_capture_costs,
                "inventory_cost_capture_branch": self.settings.inventory_cost_capture_branch,
                "inventory_cost_rows_seen": 0,
                "inventory_cost_costs_created": 0,
                "inventory_cost_costs_existing": 0,
                "inventory_cost_resale_costs_created": 0,
                "inventory_cost_resale_costs_existing": 0,
                "inventory_cost_unresolved_matches": 0,
                "inventory_cost_zero_cost_matches": 0,
                "inventory_cost_rejected_matches": 0,
                "inventory_cost_status": "SKIPPED" if not should_capture_costs else "PENDING",
                "inventory_cost_unresolved_samples": [],
                "inventory_cost_zero_cost_samples": [],
                "inventory_cost_rejected_samples": [],
            }
            with point_account_session_lock(wait=True):
                branch_results = self.extractor.extract(branch_filter=branch_filter, limit_branches=limit_branches)
                if not branch_results:
                    raise PersistenceError("La extracción no devolvió sucursales ni inventario. Ajusta selectores/configuración.")
                self._publish_inventory_cut(
                    sync_job, branch_results, summary, full_scope=not branch_filter and limit_branches is None,
                )
            if should_capture_costs:
                try:
                    with point_account_session_lock(wait=True):
                        cost_result = self.inventory_cost_capture_service.capture_and_persist_all(
                            branch_hint=self.settings.inventory_cost_capture_branch,
                        )
                except PosBridgeError as exc:
                    summary.update(
                        {
                            "inventory_cost_status": "FAILED",
                            "inventory_cost_error": str(exc),
                        }
                    )
                    return self.mark_partial(
                        sync_job,
                        summary,
                        warning_message="Inventario Point sincronizado, pero la captura de costos unitarios falló.",
                    )

                summary.update(
                    {
                        "inventory_cost_rows_seen": cost_result.rows_seen,
                        "inventory_cost_supply_rows": cost_result.supply_rows_seen,
                        "inventory_cost_product_rows": cost_result.product_rows_seen,
                        "inventory_cost_costs_created": cost_result.costs_created,
                        "inventory_cost_costs_existing": cost_result.costs_existing,
                        "inventory_cost_resale_costs_created": cost_result.resale_costs_created,
                        "inventory_cost_resale_costs_existing": cost_result.resale_costs_existing,
                        "inventory_cost_unresolved_matches": cost_result.unresolved_matches,
                        "inventory_cost_zero_cost_matches": cost_result.zero_cost_matches,
                        "inventory_cost_rejected_matches": cost_result.rejected_matches,
                        "inventory_cost_status": "SUCCESS",
                        "inventory_cost_unresolved_samples": cost_result.unresolved_samples,
                        "inventory_cost_zero_cost_samples": cost_result.zero_cost_samples,
                        "inventory_cost_rejected_samples": cost_result.rejected_samples or [],
                    }
                )
                self.record_log(
                    sync_job,
                    PointExtractionLog.LEVEL_INFO,
                    "Captura de costos unitarios desde Point/Existencias completada.",
                    context={
                        "branch_name": cost_result.branch_name,
                        "rows_seen": cost_result.rows_seen,
                        "costs_created": cost_result.costs_created,
                        "costs_existing": cost_result.costs_existing,
                        "resale_costs_created": cost_result.resale_costs_created,
                        "resale_costs_existing": cost_result.resale_costs_existing,
                        "unresolved_matches": cost_result.unresolved_matches,
                        "zero_cost_matches": cost_result.zero_cost_matches,
                        "rejected_matches": cost_result.rejected_matches,
                    },
                )
                if cost_result.unresolved_matches or cost_result.zero_cost_matches or cost_result.rejected_matches:
                    self.record_log(
                        sync_job,
                        PointExtractionLog.LEVEL_WARNING,
                        "La captura de costos Point dejó filas sin costo persistido.",
                        context={
                            "unresolved_matches": cost_result.unresolved_matches,
                            "zero_cost_matches": cost_result.zero_cost_matches,
                            "rejected_matches": cost_result.rejected_matches,
                            "unresolved_samples": cost_result.unresolved_samples,
                            "zero_cost_samples": cost_result.zero_cost_samples,
                            "rejected_samples": cost_result.rejected_samples or [],
                        },
                    )
            return self.mark_success(sync_job, summary)
        except PosBridgeError as exc:
            return self.mark_failure(sync_job, exc)
        except Exception as exc:
            wrapped = PersistenceError(f"Error no controlado en sync Point: {exc}")
            return self.mark_failure(sync_job, wrapped)

    def retry_failed_jobs(self, *, limit: int = 5, max_attempts: int | None = None, triggered_by=None) -> list[PointSyncJob]:
        max_attempts = self.settings.retry_attempts if max_attempts is None else max_attempts
        with transaction.atomic():
            failed_jobs = list(
                PointSyncJob.objects.select_for_update(skip_locked=True)
                .filter(
                    Q(parameters__retry_scheduled=False) | Q(parameters__retry_scheduled__isnull=True),
                    job_type=PointSyncJob.JOB_TYPE_INVENTORY,
                    status=PointSyncJob.STATUS_FAILED,
                    attempt_count__lt=max_attempts,
                )
                .order_by("started_at")[:limit]
            )
            claimed_at = timezone.now().isoformat()
            for failed_job in failed_jobs:
                parameters = dict(failed_job.parameters or {})
                parameters.update(
                    {
                        "retry_scheduled": True,
                        "retry_scheduled_at": claimed_at,
                    }
                )
                failed_job.parameters = parameters
                failed_job.save(update_fields=["parameters", "updated_at"])

        retried_jobs: list[PointSyncJob] = []
        for failed_job in failed_jobs:
            parameters = failed_job.parameters or {}
            retried_jobs.append(
                self.run_inventory_sync(
                    triggered_by=triggered_by or failed_job.triggered_by,
                    branch_filter=parameters.get("branch_filter") or None,
                    limit_branches=parameters.get("limit_branches"),
                    capture_costs=parameters.get("capture_costs"),
                    attempt_count=failed_job.attempt_count + 1,
                )
            )
        return retried_jobs

    def run_sales_sync(
        self,
        *,
        start_date: date,
        end_date: date,
        excluded_ranges: list[tuple[date, date]] | None = None,
        triggered_by=None,
        branch_filter: str | None = None,
        max_days: int | None = None,
        attempt_count: int = 1,
    ) -> PointSyncJob:
        parameters = {
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "excluded_ranges": [(start.isoformat(), end.isoformat()) for start, end in (excluded_ranges or [])],
            "branch_filter": branch_filter or "",
            "max_days": max_days,
            "settings": self.settings.safe_dict(),
        }
        sync_job = self.create_job(
            job_type=PointSyncJob.JOB_TYPE_SALES,
            triggered_by=triggered_by,
            parameters=parameters,
            attempt_count=attempt_count,
        )
        self.record_log(sync_job, PointExtractionLog.LEVEL_INFO, "Inicio de sincronización Point ventas.", context=parameters)

        try:
            sales_results = self.sales_extractor.extract(
                start_date=start_date,
                end_date=end_date,
                branch_filter=branch_filter,
                excluded_ranges=excluded_ranges,
                max_days=max_days,
            )
            if not sales_results:
                raise PersistenceError("La extracción de ventas no devolvió filas ni ventanas procesadas.")

            summary = {
                "days_processed": 0,
                "branches_processed": 0,
                "sales_rows_seen": 0,
                "daily_sales_created": 0,
                "daily_sales_updated": 0,
                "daily_indicators_created": 0,
                "daily_indicators_updated": 0,
                "historical_sales_created": 0,
                "historical_sales_updated": 0,
                "unresolved_recipe_rows": 0,
                "unresolved_branch_rows": 0,
                "point_identity_synced": 0,
                "raw_exports": [],
            }
            seen_branch_days: set[tuple[str, str]] = set()
            for sales_result in sales_results:
                sales_summary = self.persist_daily_sales(sync_job, sales_result)
                branch = PointBranch.objects.get(external_id=sales_result.branch["external_id"])
                indicator_summary = self.persist_daily_branch_indicator(
                    sync_job=sync_job,
                    branch=branch,
                    sale_date=sales_result.sale_date,
                )
                branch_day_key = (sales_result.branch["external_id"], sales_result.sale_date.isoformat())
                seen_branch_days.add(branch_day_key)
                summary["sales_rows_seen"] += sales_summary["sales_rows"]
                summary["daily_sales_created"] += sales_summary["daily_sales_created"]
                summary["daily_sales_updated"] += sales_summary["daily_sales_updated"]
                summary["daily_indicators_created"] += indicator_summary["indicator_created"]
                summary["daily_indicators_updated"] += indicator_summary["indicator_updated"]
                summary["daily_indicators_missing"] = summary.get("daily_indicators_missing", 0) + indicator_summary.get("indicator_missing", 0)
                summary["historical_sales_created"] += sales_summary["historical_sales_created"]
                summary["historical_sales_updated"] += sales_summary["historical_sales_updated"]
                summary["unresolved_recipe_rows"] += sales_summary["unresolved_recipe_rows"]
                summary["unresolved_branch_rows"] += sales_summary["unresolved_branch_rows"]
                summary["point_identity_synced"] += sales_summary["point_identity_synced"]
                summary["raw_exports"].append(sales_result.raw_export_path)
                self.record_log(
                    sync_job,
                    PointExtractionLog.LEVEL_INFO,
                    f"Ventas procesadas {sales_result.branch['external_id']} {sales_result.sale_date.isoformat()}.",
                    context={**sales_summary, **indicator_summary},
                )
            summary["branches_processed"] = len({branch for branch, _ in seen_branch_days})
            summary["days_processed"] = len({day for _, day in seen_branch_days})
            return self.mark_success(sync_job, summary)
        except PosBridgeError as exc:
            return self.mark_failure(sync_job, exc)
        except Exception as exc:
            wrapped = PersistenceError(f"Error no controlado en sync histórico de ventas Point: {exc}")
            return self.mark_failure(sync_job, wrapped)

    def run_product_recipe_sync(
        self,
        *,
        triggered_by=None,
        branch_hint: str | None = None,
        product_codes: list[str] | None = None,
        articulo_codes: list[str] | None = None,
        limit: int | None = None,
        include_without_recipe: bool = False,
        attempt_count: int = 1,
    ) -> PointSyncJob:
        parameters = {
            "branch_hint": branch_hint or "",
            "product_codes": product_codes or [],
            "articulo_codes": articulo_codes or [],
            "limit": limit,
            "include_without_recipe": include_without_recipe,
            "settings": self.settings.safe_dict(),
        }
        sync_job = self.create_job(
            job_type=PointSyncJob.JOB_TYPE_RECIPES,
            triggered_by=triggered_by,
            parameters=parameters,
            attempt_count=attempt_count,
        )
        self.record_log(sync_job, PointExtractionLog.LEVEL_INFO, "Inicio de sincronización Point recetas de productos.", context=parameters)

        try:
            result = self.recipe_sync_service.sync(
                branch_hint=branch_hint,
                product_codes=product_codes,
                articulo_codes=articulo_codes,
                limit=limit,
                include_without_recipe=include_without_recipe,
                sync_job=sync_job,
            )
            summary = {
                **result.summary,
                "raw_exports": [result.raw_export_path],
                **self._point_health_counters(sync_job),
            }
            self.record_log(
                sync_job,
                PointExtractionLog.LEVEL_INFO,
                "Sincronización de recetas Point completada.",
                context=summary,
            )
            return self.mark_success(sync_job, summary)
        except PosBridgeError as exc:
            return self.mark_failure(sync_job, exc)
        except Exception as exc:
            wrapped = PersistenceError(f"Error no controlado en sync de recetas Point: {exc}")
            return self.mark_failure(sync_job, wrapped)

    def run_recipe_gap_audit(
        self,
        *,
        triggered_by=None,
        branch_hint: str | None = None,
        product_codes: list[str] | None = None,
        limit: int | None = None,
        attempt_count: int = 1,
    ) -> PointSyncJob:
        parameters = {
            "mode": "recipe_gap_audit",
            "branch_hint": branch_hint or "",
            "product_codes": product_codes or [],
            "limit": limit,
            "settings": self.settings.safe_dict(),
        }
        sync_job = self.create_job(
            job_type=PointSyncJob.JOB_TYPE_RECIPES,
            triggered_by=triggered_by,
            parameters=parameters,
            attempt_count=attempt_count,
        )
        self.record_log(sync_job, PointExtractionLog.LEVEL_INFO, "Inicio de auditoría Point de recetas faltantes.", context=parameters)

        try:
            audit_kwargs = {
                "branch_hint": branch_hint,
                "product_codes": product_codes,
                "limit": limit,
            }
            if "sync_job" in inspect.signature(self.recipe_gap_audit_service.audit).parameters:
                audit_kwargs["sync_job"] = sync_job
            result = self.recipe_gap_audit_service.audit(**audit_kwargs)
            summary = {
                **result.summary,
                "report_path": result.report_path,
                "raw_exports": [result.raw_export_path],
                **self._point_health_counters(sync_job),
            }
            self.record_log(
                sync_job,
                PointExtractionLog.LEVEL_INFO,
                "Auditoría Point de recetas faltantes completada.",
                context=summary,
            )
            return self.mark_success(sync_job, summary)
        except PosBridgeError as exc:
            return self.mark_failure(sync_job, exc)
        except Exception as exc:
            wrapped = PersistenceError(f"Error no controlado en auditoría Point de recetas faltantes: {exc}")
            return self.mark_failure(sync_job, wrapped)
