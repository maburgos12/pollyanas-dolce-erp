from __future__ import annotations

from calendar import monthrange
import hashlib
import json
import math
import re
import unicodedata
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone as datetime_timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from fractions import Fraction
from types import MappingProxyType, SimpleNamespace
from typing import Any, Mapping

from django.apps import apps
from django.conf import settings
from django.db import connection, transaction
from django.db.models import Count, Q, Subquery
from django.db.models.functions import Trim, Upper
from django.utils import timezone
from django.utils.dateparse import parse_datetime

from pos_bridge.models import (
    PointConversionLine,
    PointExtractionLog,
    PointHistoricalInventoryClosing,
    PointInventorySnapshot,
    PointProductionLine,
    PointProductHistoryImport,
    PointProductHistoryRow,
    PointRecipeNode,
    PointSyncJob,
    PointWasteLine,
)
from pos_bridge.services.recipe_identity_service import PointRecipeIdentityService
from pos_bridge.services.audit_stock_history_service import (
    AuditStockHistoryService, AuditStockHistoryError, BOUNDARY_ONLY_SOURCE_NAME,
)
from pos_bridge.services.product_month_source_mutex import POINT_BUSINESS_TIMEZONE, lock_product_month_sources
from pos_bridge.services.historical_inventory_capture import (
    HistoricalInventoryCaptureError,
    historical_waste_effect, point_stock_history_instant, resolve_stock_at_close,
)
from pos_bridge.models.product import inventory_consumption_filter
from pos_bridge.services.sales_branch_indicator_service import PointSalesBranchIndicatorService
from pos_bridge.services.sales_category_report_service import PointSalesCategoryReportService
from pos_bridge.services.sales_matching_service import PointSalesMatchingService
from pos_bridge.config import load_point_bridge_settings
from pos_bridge.utils.dates import iter_business_dates
from recetas.models import (
    ProductoMonthClosure,
    Receta,
    RecetaCodigoPointAlias,
    RecetaEquivalencia,
    RecetaPresentacionDerivada,
    VentaHistorica,
)
from recetas.utils.normalizacion import normalizar_nombre
from ventas.models import VentaAutoritativaPoint
from reportes.models import ProductBusinessRule
from ventas.services.sales_canonical_source import (
    legacy_point_sales_row_count_for_range,
    official_point_sales_rows_for_range,
)

ZERO = Decimal("0")
DIFFERENCE_TOLERANCE = Decimal("0.01")

ORIGIN_POINT = "POINT"
ORIGIN_INDEPENDENT_POINT_STOCK = "POINT_STOCK_INDEPENDENT"
ORIGIN_CONFIGURED_EQUIVALENCE = "EQUIVALENCIA_CONFIGURADA"
ORIGIN_UNRESOLVED = "UNRESOLVED"
ORIGIN_MIXED = "MIXED"
ISSUE_CONVERSION_ORIGIN_UNRESOLVED = "CONVERSION_ORIGIN_UNRESOLVED"
ISSUE_CONVERSION_STOCK_HISTORY_INCOMPLETE = "CONVERSION_STOCK_HISTORY_INCOMPLETE"
ISSUE_POINT_SOURCE_UNRESOLVED = "POINT_CONVERSION_SOURCE_UNRESOLVED"
ISSUE_SOURCE_FACTOR_MISMATCH = "CONVERSION_SOURCE_FACTOR_MISMATCH"
ISSUE_FACTOR_MISSING = "CONVERSION_FACTOR_MISSING"
ISSUE_FACTOR_INVALID = "CONVERSION_FACTOR_INVALID"
ISSUE_DESTINATION_UNRESOLVED = "CONVERSION_DESTINATION_UNRESOLVED"
ISSUE_SNAPSHOT_UNRESOLVED = "SNAPSHOT_RECIPE_UNRESOLVED"
ISSUE_SALE_UNRESOLVED = "OFFICIAL_SALE_RECIPE_UNRESOLVED"
ISSUE_DAILY_SALE_UNRESOLVED = "SALES_DESTINATION_UNRESOLVED"
ISSUE_PRODUCTION_UNRESOLVED = "PRODUCTION_RECIPE_UNRESOLVED"
ISSUE_WASTE_UNRESOLVED = "WASTE_RECIPE_UNRESOLVED"
ISSUE_FACT_UNRESOLVED = "FACT_RECIPE_UNRESOLVED"
ISSUE_OFFICIAL_REPORT_EMPTY = "OFFICIAL_SALES_REPORT_EMPTY"
ISSUE_OFFICIAL_REPORT_INVALID = "OFFICIAL_SALES_REPORT_INVALID"
ISSUE_MONTH_SOURCE_INCOMPLETE = "MONTH_SOURCE_INCOMPLETE"
ISSUE_SNAPSHOT_BRANCH_COVERAGE_INCOMPLETE = "SNAPSHOT_BRANCH_COVERAGE_INCOMPLETE"
ISSUE_SNAPSHOT_PRODUCT_COVERAGE_INCOMPLETE = "SNAPSHOT_PRODUCT_COVERAGE_INCOMPLETE"
ISSUE_SNAPSHOT_BRANCH_ALIAS_AMBIGUOUS = "SNAPSHOT_BRANCH_ALIAS_AMBIGUOUS"
ISSUE_SNAPSHOT_BRANCH_UNMAPPED = "SNAPSHOT_BRANCH_UNMAPPED"
ISSUE_SNAPSHOT_BRANCH_OUT_OF_SCOPE = "SNAPSHOT_BRANCH_OUT_OF_SCOPE"
ISSUE_SNAPSHOT_EFFECTIVE_DATE_MIXED = "SNAPSHOT_EFFECTIVE_DATE_MIXED"
ISSUE_OFFICIAL_SALES_REFRESH_REQUIRED = "OFFICIAL_SALES_REFRESH_REQUIRED"
ISSUE_SALES_SOURCE_REQUIRES_REVIEW = "SALES_SOURCE_REQUIRES_REVIEW"
ISSUE_SALES_SYNC_JOB_MISSING = "SALES_SYNC_JOB_MISSING"
ISSUE_SALES_SYNC_JOB_PARTIAL = "SALES_SYNC_JOB_PARTIAL"
ISSUE_SALES_SYNC_JOB_FAILED = "SALES_SYNC_JOB_FAILED"
ISSUE_SALES_SOURCE_MIXED = "SALES_SOURCE_MIXED"
ISSUE_SALES_SYNC_JOB_MIXED = "SALES_SYNC_JOB_MIXED"
ISSUE_SALES_SYNC_JOB_RESTRICTED = "SALES_SYNC_JOB_RESTRICTED"
ISSUE_SALES_SYNC_COVERAGE_UNPROVEN = "SALES_SYNC_COVERAGE_UNPROVEN"
ISSUE_BRIDGE_UNRESOLVED = "BRIDGE_UNRESOLVED"
ISSUE_OPENING_MISSING = "OPENING_SNAPSHOT_MISSING"
ISSUE_CLOSING_MISSING = "CLOSING_SNAPSHOT_MISSING"
ISSUE_CALCULATED_CLOSING_MISSING = "CALCULATED_CLOSING_MISSING"
ISSUE_SALES_SOURCE_MISSING = "SALES_SOURCE_MISSING"
ISSUE_PRODUCTION_SOURCE_MISSING = "PRODUCTION_SOURCE_MISSING"
ISSUE_WASTE_SOURCE_MISSING = "WASTE_SOURCE_MISSING"
ISSUE_CONVERSION_SOURCE_MISSING = "CONVERSION_SOURCE_MISSING"

OFFICIAL_CATEGORY_REPORT_SOURCE = "POINT_OFFICIAL_MONTHLY_CATEGORY_REPORT"
OFFICIAL_POINT_DAILY_SOURCE = "/Report/PrintReportes?idreporte=3"
POINT_BRIDGE_SALES_SOURCE = "POINT_BRIDGE_SALES"
SNAPSHOT_BOUNDARY_WINDOW = timedelta(days=3)
SNAPSHOT_BOUNDARY_CONTRACT = "POINT_PRODUCT_SNAPSHOT_LAST_MOVEMENT_UTC_V1"
SNAPSHOT_BOUNDARY_FRONTEND_SHA = "8a0516c8bd2b2d3735ec8f65d92ca5305ebab8fb902fc9b7270bd218bfb829a4"


def _snapshot_historical_boundaries(lines, *, cutoff, cache):
    """Read existing product snapshots with no movement after the UTC frontier.

    Ult_Mov is a timestamp, never a movement identifier. The selected inventory
    branch is preserved by the snapshot FK and its original successful job log.
    Contradictory eligible quantities leave the frontier unproven.
    """
    cutoff = cutoff.astimezone(datetime_timezone.utc)
    resolutions = cache.setdefault(("snapshot_boundaries", cutoff), {})
    keys = {(line.branch_id, line.product_id) for line in lines} - resolutions.keys()
    if not keys:
        return resolutions
    by_branch = {}
    for branch_id, product_id in keys:
        by_branch.setdefault(branch_id, set()).add(product_id)
    pair_filter = Q(pk__in=[])
    for branch_id, product_ids in by_branch.items():
        pair_filter |= Q(branch_id=branch_id, product_id__in=product_ids)
    snapshots = list(PointInventorySnapshot.objects.filter(
        pair_filter, captured_at__gt=cutoff,
        captured_at__lte=cutoff + SNAPSHOT_BOUNDARY_WINDOW,
        sync_job__status=PointSyncJob.STATUS_SUCCESS,
        sync_job__job_type=PointSyncJob.JOB_TYPE_INVENTORY,
    ).select_related("branch", "product", "sync_job", "shared_payload").order_by("captured_at", "id"))
    provenance = {}
    for log in PointExtractionLog.objects.filter(
        sync_job_id__in={snapshot.sync_job_id for snapshot in snapshots},
        level=PointExtractionLog.LEVEL_INFO, message__startswith="Sucursal procesada ",
    ).order_by("id"):
        context = log.context
        if isinstance(context, dict) and type(context.get("branch_id")) is int:
            provenance.setdefault((log.sync_job_id, context["branch_id"]), []).append(log)
    candidates = {key: [] for key in keys}
    for snapshot in snapshots:
        logs = provenance.get((snapshot.sync_job_id, snapshot.branch_id), [])
        if not logs or any(
            log.context.get("branch_external_id") != snapshot.branch.external_id
            or log.message != f"Sucursal procesada {snapshot.branch.external_id}."
            for log in logs
        ):
            continue
        raw = snapshot.effective_raw_payload
        if not isinstance(raw, dict):
            continue
        row, headers = raw.get("row"), raw.get("headers")
        if not isinstance(row, list) or len(row) != 10 or not isinstance(headers, list):
            continue
        normalized_headers = [" ".join("".join(
            char for char in unicodedata.normalize("NFKD", str(header))
            if not unicodedata.combining(char)
        ).casefold().split()) for header in headers]
        if (normalized_headers[:3] != ["codigo", "producto", "cantidad"]
                or "ultimo movimiento" not in normalized_headers
                or row[0] != snapshot.product.external_id
                or not (row[9] is False or isinstance(row[9], str) and row[9].casefold() == "false")
                or not isinstance(row[8], str) or not re.fullmatch(
                    r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?", row[8])):
            continue
        try:
            raw_stock = Decimal(str(row[4]))
            stamp = datetime.fromisoformat(row[8])
            if (not raw_stock.is_finite() or raw_stock != snapshot.stock
                    or timezone.is_aware(stamp)):
                continue
            last_movement = stamp.replace(tzinfo=datetime_timezone.utc)
            if last_movement >= cutoff or last_movement > snapshot.captured_at:
                continue
        except (InvalidOperation, TypeError, ValueError):
            continue
        proof = {
            "contract": SNAPSHOT_BOUNDARY_CONTRACT,
            "snapshot_id": snapshot.pk, "sync_job_id": snapshot.sync_job_id,
            "branch_id": snapshot.branch_id, "product_id": snapshot.product_id,
            "branch_external_id": snapshot.branch.external_id,
            "product_external_id": snapshot.product.external_id,
            "captured_at": snapshot.captured_at.isoformat(),
            "last_movement_at": last_movement.isoformat(),
            "effective_at": cutoff.isoformat(), "stock": str(snapshot.stock),
            "raw_signature": hashlib.sha256(json.dumps(
                raw, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
            ).encode()).hexdigest(),
            "branch_provenance_log_ids": tuple(log.pk for log in logs),
            "provenance_signature": hashlib.sha256(json.dumps({
                "job": {"id": snapshot.sync_job_id, "status": snapshot.sync_job.status,
                        "type": snapshot.sync_job.job_type, "parameters": snapshot.sync_job.parameters},
                "logs": [{"id": log.pk, "message": log.message, "context": log.context} for log in logs],
            }, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest(),
            "branch_provenance": "POINT_INVENTORY_SELECTED_BRANCH_FK",
            "table": "tablaProductosPA", "field": "Ult_Mov",
            "frontend_sha256": SNAPSHOT_BOUNDARY_FRONTEND_SHA,
        }
        candidates[(snapshot.branch_id, snapshot.product_id)].append((snapshot.stock, proof))
    for key, qualified in candidates.items():
        resolutions[key] = qualified[0] if qualified and len({
            (stock, proof["last_movement_at"]) for stock, proof in qualified
        }) == 1 else None
        if resolutions[key]:
            stock, proof = resolutions[key]
            proof = {**proof, "qualified_snapshot_signature": hashlib.sha256(json.dumps(
                [candidate[1] for candidate in qualified], sort_keys=True,
                separators=(",", ":"), ensure_ascii=False,
            ).encode()).hexdigest()}
            resolutions[key] = stock, proof
    return resolutions


def _empty_month_captured_boundaries(lines, *, month, reconciliations, cache):
    """Resolve no-month-movement products using only the last documented batch."""
    resolutions = cache.setdefault(("captured_boundaries", month), {})
    eligible = {(line.branch_id, line.product_id) for line in lines
                if (history := reconciliations.get((line.branch_id, line.product_id)))
                and history.coverage_status == "COMPLETE" and not history.unknown_movement_ids
                and not history.movement_ids and history.documentary_opening is None
                and (line.branch_id, line.product_id) not in resolutions}
    if not eligible:
        return resolutions
    records = list(PointProductHistoryImport.objects.filter(
        point_branch_id__in={key[0] for key in eligible},
        point_product_id__in={key[1] for key in eligible},
        raw_metadata__source="POINT_STOCK_HISTORY_API",
    ).select_related("point_branch", "point_product"))
    batches = {}
    row_filter = Q(pk__in=[])
    for record in records:
        key = (record.point_branch_id, record.point_product_id)
        if key not in eligible:
            continue
        resolutions[key] = {}
        metadata = record.raw_metadata or {}
        try:
            original_batch = AuditStockHistoryService._original_batch(record)
            count = int(metadata["fetched_rows"])
            limit = int(metadata.get("history_limit", 500))
            ids = metadata.get("fetched_movement_ids")
            if ids is not None:
                if not isinstance(ids, list) or any(isinstance(value, bool) for value in ids):
                    continue
                ids = {int(value) for value in ids}
                if len(ids) != (len(original_batch["unique_ids"]) if original_batch is not None else count):
                    continue
            elif count >= limit or record.row_count != count:
                continue
            if count <= 0 or limit <= 0 or count > limit:
                continue
        except (AuditStockHistoryError, HistoricalInventoryCaptureError, InvalidOperation, KeyError, TypeError, ValueError):
            continue
        batches[record.pk] = (record, key, count, ids, limit, original_batch)
        selected = Q(import_record_id=record.pk)
        if ids is not None:
            selected &= Q(row_number__in=ids)
        row_filter |= selected
    grouped = {record_id: [] for record_id in batches}
    for row in PointProductHistoryRow.objects.filter(row_filter).only(
        "import_record_id", "row_number", "raw_payload", "movement_at",
    ):
        grouped[row.import_record_id].append(row)
    for record_id, (record, key, count, ids, limit, original_batch) in batches.items():
        rows = grouped[record_id]
        if len(rows) != (len(ids) if ids is not None else count) or (ids is not None and {row.row_number for row in rows} != ids):
            continue
        if not AuditStockHistoryService._covers_month(record, month, boundary_rows=rows):
            continue
        try:
            raw = [row.raw_payload for row in rows]
            if original_batch is not None:
                expected = {payload["FK_Movimiento"]: payload for payload in original_batch["unique_rows"]}
                if any(json.dumps(row.raw_payload, sort_keys=True) != json.dumps(expected[row.row_number], sort_keys=True)
                       for row in rows):
                    continue
                opening_cut = datetime.combine(month, time.min, tzinfo=POINT_BUSINESS_TIMEZONE)
                closing_cut = datetime.combine(date(month.year, month.month,
                    monthrange(month.year, month.month)[1]) + timedelta(days=1), time.min,
                    tzinfo=POINT_BUSINESS_TIMEZONE)
                if any(datetime.fromisoformat(gap["previous_movement_at"]) < cut
                        <= datetime.fromisoformat(gap["movement_at"])
                        for gap in original_batch["stock_chain_gaps"] for cut in (opening_cut, closing_cut)):
                    continue
                raw = original_batch["rows"]
            fetched_at = datetime.fromisoformat(str(record.raw_metadata["fetched_at"]).replace("Z", "+00:00"))
            if any(point_stock_history_instant(payload) > fetched_at for payload in raw):
                continue
            opening = resolve_stock_at_close(raw, operational_date=month - timedelta(days=1), history_limit=limit)
            closing = resolve_stock_at_close(raw, operational_date=date(
                month.year, month.month, monthrange(month.year, month.month)[1]), history_limit=limit)
            resolutions[key] = {"opening": opening, "closing": closing}
        except (HistoricalInventoryCaptureError, TypeError, ValueError):
            continue
    return resolutions


def _original_cut_boundaries(lines, *, month, cutoff, reconciliations, cache, independent_month_chain=False):
    """Prove one cut from adjacent movements of an intact original response."""
    proofs = cache.setdefault(("original_cut_boundaries", month, cutoff, independent_month_chain), {})
    keys = {(line.branch_id, line.product_id) for line in lines
            if (history := reconciliations.get((line.branch_id, line.product_id)))
            and history.coverage_status == ("COMPLETE" if independent_month_chain else "INCOMPLETE")
            and not history.unknown_movement_ids
            and (line.branch_id, line.product_id) not in proofs}
    if not keys:
        return proofs
    records = list(PointProductHistoryImport.objects.filter(
        point_branch_id__in={key[0] for key in keys},
        point_product_id__in={key[1] for key in keys},
        raw_metadata__source="POINT_STOCK_HISTORY_API",
    ).select_related("point_branch", "point_product"))
    if not any((record.point_branch_id, record.point_product_id) in keys
               and isinstance((record.raw_metadata or {}).get("original_responses"), dict)
               and (independent_month_chain or len(record.raw_metadata["original_responses"]) == 1)
               for record in records):
        proofs.update(dict.fromkeys(keys))
        return proofs
    by_key = {}
    for record in records:
        by_key.setdefault((record.point_branch_id, record.point_product_id), []).append(record)
    stored = {record.pk: [] for record in records}
    for row in PointProductHistoryRow.objects.filter(import_record_id__in=stored):
        stored[row.import_record_id].append(row)
    month_start = datetime.combine(month, time.min, tzinfo=POINT_BUSINESS_TIMEZONE)
    month_end = datetime.combine(month + timedelta(days=monthrange(month.year, month.month)[1]),
                                 time.min, tzinfo=POINT_BUSINESS_TIMEZONE)
    for key in keys:
        proofs[key] = None
        if len(by_key.get(key, ())) != 1:
            continue
        record = by_key[key][0]
        try:
            archives = (record.raw_metadata or {}).get("original_responses")
            if not isinstance(archives, dict) or not archives or (not independent_month_chain and len(archives) != 1):
                continue
            batch = AuditStockHistoryService._original_batch(record, fingerprint=(
                None if independent_month_chain else next(iter(archives))))
            if batch is None or record.row_count != len(stored[record.pk]):
                continue
            receipt = datetime.fromisoformat(batch["evidence"]["retrieved_at"])
            if receipt < cutoff:
                continue
            canonical = {row.row_number: row.raw_payload for row in stored[record.pk]}
            original = {raw["FK_Movimiento"]: raw for raw in batch["unique_rows"]}
            canonical_rows = {row.row_number: row for row in stored[record.pk]}
            if (not original.keys() <= canonical.keys()
                    or any(json.dumps(canonical[movement_id], sort_keys=True) != json.dumps(raw, sort_keys=True)
                           for movement_id, raw in original.items())
                    or any((not independent_month_chain and month_start <= datetime.fromisoformat(gap["movement_at"]) < cutoff)
                           or datetime.fromisoformat(gap["previous_movement_at"]) < cutoff
                           <= datetime.fromisoformat(gap["movement_at"])
                           for gap in batch["stock_chain_gaps"])):
                continue
            for movement_id, raw in original.items():
                parsed_id, parsed = AuditStockHistoryService._parse_row(raw)
                row = canonical_rows[movement_id]
                for field in ("previous_existence", "quantity", "new_existence", "total_cost", "unit_cost"):
                    scale = PointProductHistoryRow._meta.get_field(field).decimal_places
                    parsed[field] = parsed[field].quantize(Decimal(1).scaleb(-scale), rounding=ROUND_HALF_UP)
                if (parsed_id != row.row_number or row.movement_at != parsed["movement_at"]
                        or any(getattr(row, field) != parsed[field] for field in (
                            "movement_type", "previous_existence", "quantity", "new_existence", "cancelled",
                            "total_cost", "unit_cost"))):
                    raise ValueError("Canonical movement contradicts archived original")
            effective = sorted((raw for raw in batch["unique_rows"]
                                if raw.get("Cancelado") in (False, "false", "False")
                                or historical_waste_effect(raw).status == "VALID"),
                               key=lambda raw: (point_stock_history_instant(raw), raw["FK_Movimiento"]))
            earlier = [raw for raw in effective if point_stock_history_instant(raw) < cutoff]
            later = [raw for raw in effective if point_stock_history_instant(raw) >= cutoff]
            if not earlier or not later:
                continue
            before, after = earlier[-1], later[0]
            before_key = point_stock_history_instant(before), before["FK_Movimiento"]
            after_key = point_stock_history_instant(after), after["FK_Movimiento"]
            if any(before_key < (point_stock_history_instant(row.raw_payload), row.row_number) < after_key
                   for row in stored[record.pk] if row.row_number not in original
                   and (not row.cancelled or historical_waste_effect(row.raw_payload).status == "VALID")):
                continue
            stock = Decimal(str(before["Existencia_nueva"]))
            if stock != Decimal(str(after["Existencia_anterior"])):
                continue
            proof = {"contract": "POINT_ORIGINAL_CUT_BOUNDARY_V1", "cutoff": cutoff.isoformat(),
                     "stock": str(stock), "before_movement_id": before["FK_Movimiento"],
                     "after_movement_id": after["FK_Movimiento"],
                     "original_batch_evidence": batch["evidence"],
                     "stock_chain_gaps": batch["stock_chain_gaps"],
                     "monthly_stock_chain_gaps": [gap for gap in batch["stock_chain_gaps"]
                         if month_start <= datetime.fromisoformat(gap["movement_at"]) < month_end],
                     "coverage_promoted": False, "physical_count_verified": False}
            proof["source_signature"] = hashlib.sha256(json.dumps({
                "proof": proof, "canonical": [(row.row_number, row.raw_payload)
                                               for row in sorted(stored[record.pk], key=lambda row: row.row_number)],
            }, sort_keys=True, default=str).encode()).hexdigest()
            proofs[key] = stock, proof
        except (AuditStockHistoryError, HistoricalInventoryCaptureError, InvalidOperation, TypeError, ValueError, KeyError):
            continue
    return proofs


def _original_stock_delta_matches(raw, *, direction):
    """Validate the original equation; float-only uncertainty is representational.

    Binary centers and ULP radii are exact fractions, not decimal rounding or an
    epsilon. A radius significant at the persisted model scale fails closed.
    """
    fields = ("Existencia_anterior", "Existencia_nueva", "Cantidad")
    values = tuple(raw.get(field) for field in fields)
    if any(value is None or value == "" or type(value) is bool for value in values):
        return False
    try:
        decimals = tuple(Decimal(str(value)) for value in values)
        if not all(value.is_finite() for value in decimals):
            return False
        previous, new, quantity = map(Fraction, decimals)
        if new - previous == direction * abs(quantity):
            return True
        if quantity == 0 or direction * (new - previous) <= 0:
            return False
    except (InvalidOperation, ValueError, TypeError):
        return False
    if not all(type(value) is float and math.isfinite(value) for value in values):
        return False
    previous, new, quantity = map(Fraction.from_float, values)
    radius = sum((Fraction.from_float(math.ulp(value)) / 2 for value in values), Fraction())
    finest_scale = max(PointProductHistoryRow._meta.get_field(field).decimal_places
                       for field in ("previous_existence", "new_existence", "quantity"))
    if radius >= Fraction(1, 10 ** finest_scale) / 10:
        return False
    return abs(new - previous - direction * abs(quantity)) <= radius


def _snapshot_canonical_consistency(lines, *, snapshots, reconciliations, cutoff, cache, empty_history=False, month=None):
    """Retained facts may veto an independent frontier, not prove batch membership."""
    results = cache.setdefault(("snapshot_canonical_consistency", cutoff, empty_history, month), {})
    keys = {(line.branch_id, line.product_id) for line in lines
            if (history := reconciliations.get((line.branch_id, line.product_id)))
            and history.coverage_status in {"INCOMPLETE", "COMPLETE"}
            and snapshots.get((line.branch_id, line.product_id))
            and ((line.branch_id, line.product_id) not in results
                 or empty_history and results[(line.branch_id, line.product_id)].get("independent_source_signature")
                 != snapshots[(line.branch_id, line.product_id)][1]["source_signature"])}
    if not keys:
        return results
    records = list(PointProductHistoryImport.objects.filter(
        point_branch_id__in={key[0] for key in keys}, point_product_id__in={key[1] for key in keys},
        raw_metadata__source="POINT_STOCK_HISTORY_API",
    ).select_related("point_branch", "point_product"))
    records = [record for record in records if (record.point_branch_id, record.point_product_id) in keys]
    grouped = {record.pk: [] for record in records}
    pair_records = {}
    for record in records:
        pair_records.setdefault((record.point_branch_id, record.point_product_id), []).append(record)
    for row in PointProductHistoryRow.objects.filter(import_record_id__in=grouped).order_by("row_number"):
        grouped[row.import_record_id].append(row)
    for record in records:
        key = (record.point_branch_id, record.point_product_id)
        if key not in keys:
            continue
        rows, metadata = grouped[record.pk], record.raw_metadata
        signature = hashlib.sha256(json.dumps({
            "import_id": record.pk, "updated_at": record.updated_at.isoformat(),
            "metadata": metadata, "row_count": record.row_count,
            "rows": [{"id": row.pk, "movement_id": row.row_number, "raw": row.raw_payload,
                      "stored": [row.movement_at.isoformat(), row.movement_type,
                                 str(row.previous_existence), str(row.quantity),
                                 str(row.new_existence), row.cancelled,
                                 str(row.total_cost), str(row.unit_cost)]}
                     for row in rows],
        }, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()
        results[key] = {"valid": False, "import_id": record.pk, "source_signature": signature,
                        "independent_source_signature": snapshots[key][1].get("source_signature"),
                        "canonical_membership_verified": False,
                        "canonical_coverage_status": reconciliations[key].coverage_status,
                        "reason": "UNKNOWN_MOVEMENT_OR_RETAINED_COUNT_MISMATCH"}
        if len(pair_records[key]) != 1:
            results[key].update(reason="AMBIGUOUS_CANONICAL_IMPORTS", import_ids=tuple(sorted(
                candidate.pk for candidate in pair_records[key])), source_signature=hashlib.sha256(json.dumps([
                    {"id": candidate.pk, "metadata": candidate.raw_metadata, "row_count": candidate.row_count,
                     "updated_at": candidate.updated_at.isoformat(),
                     "rows": [{"movement_id": row.row_number, "raw": row.raw_payload,
                               "stored": [row.movement_at.isoformat(), row.movement_type,
                                          str(row.quantity), str(row.previous_existence), str(row.new_existence),
                                          row.cancelled, str(row.total_cost), str(row.unit_cost)]}
                              for row in grouped[candidate.pk]]}
                    for candidate in sorted(pair_records[key], key=lambda candidate: candidate.pk)
                ], sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest())
            continue
        if reconciliations[key].unknown_movement_ids or len(rows) != record.row_count:
            continue
        results[key]["reason"] = "INVALID_BATCH_METADATA"
        if not isinstance(metadata, dict):
            continue
        try:
            original_batch = AuditStockHistoryService._original_batch(record)
        except (AuditStockHistoryError, HistoricalInventoryCaptureError, InvalidOperation, TypeError, ValueError):
            continue
        if original_batch is not None:
            expected = {raw["FK_Movimiento"]: raw for raw in original_batch["unique_rows"]}
            if (not set(expected) <= {row.row_number for row in rows}
                    or any(json.dumps(row.raw_payload, sort_keys=True) != json.dumps(expected[row.row_number], sort_keys=True)
                           for row in rows if row.row_number in expected)):
                continue
        count, limit, ids = metadata.get("fetched_rows"), metadata.get("history_limit"), metadata.get("fetched_movement_ids")
        if ("fetched_rows" in metadata and (type(count) is not int or count < 0)
                or "history_limit" in metadata and (type(limit) is not int or limit <= 0)
                or count is not None and limit is not None and count > limit):
            continue
        if "fetched_movement_ids" in metadata and (not isinstance(ids, list)
                or any(type(value) is not int or value <= 0 for value in ids)
                or count is not None and len(ids) != count
                or original_batch is None and len(set(ids)) != len(ids)
                or not set(ids) <= {row.row_number for row in rows}):
            continue
        try:
            fetched_at = (datetime.fromisoformat(str(metadata["fetched_at"]).replace("Z", "+00:00"))
                          if "fetched_at" in metadata else None)
            if fetched_at is not None and timezone.is_naive(fetched_at):
                continue
            results[key]["reason"] = "RAW_OR_DOCUMENTARY_CONTRADICTION"
            stock, snapshot = snapshots[key]
            last_movement = None if empty_history else datetime.fromisoformat(snapshot["last_movement_at"])
            captured_at = datetime.fromisoformat(snapshot["captured_at"])
            parsed = []
            for row in rows:
                raw = row.raw_payload
                raw_id = raw.get("FK_Movimiento") if isinstance(raw, dict) else None
                if not ((type(raw_id) is int and raw_id > 0)
                        or isinstance(raw_id, str) and re.fullmatch(r"[0-9]+", raw_id) and int(raw_id) > 0):
                    raise ValueError("Invalid original movement identity")
                if not isinstance(raw.get("Movimiento"), str) or not raw["Movimiento"].strip():
                    raise ValueError("Missing original movement type")
                for field in ("Cantidad", "Existencia_anterior", "Existencia_nueva"):
                    value = raw.get(field)
                    if value is None or value == "" or type(value) is bool or not Decimal(str(value)).is_finite():
                        raise ValueError("Missing or invalid original quantity/stock")
                if "isInsumo" in raw and not (raw["isInsumo"] is False
                        or isinstance(raw["isInsumo"], str) and raw["isInsumo"].casefold() == "false"):
                    raise ValueError("Original movement belongs to a different domain")
                for field in ("FK_Producto", "PK_Producto", "FK_articulo", "FK_Articulo"):
                    if field in raw and str(raw[field]) != snapshots[key][1]["product_external_id"]:
                        raise ValueError("Original product identity contradicts selected product")
                for field in ("FK_Sucursal", "PK_Sucursal"):
                    if field in raw and str(raw[field]) != snapshots[key][1]["branch_external_id"]:
                        raise ValueError("Original branch identity contradicts selected branch")
                flag = raw.get("Cancelado")
                if not (type(flag) is bool or isinstance(flag, str) and flag.casefold() in {"true", "false"}):
                    raise ValueError("Invalid original cancellation flag")
                movement_id, defaults = AuditStockHistoryService._parse_row(raw)
                instant = point_stock_history_instant(raw)
                raw_quantity = defaults["quantity"]
                raw_new_existence = defaults["new_existence"]
                raw_delta = defaults["new_existence"] - defaults["previous_existence"]
                for field in ("previous_existence", "quantity", "new_existence", "total_cost", "unit_cost"):
                    scale = PointProductHistoryRow._meta.get_field(field).decimal_places
                    defaults[field] = defaults[field].quantize(Decimal(1).scaleb(-scale), rounding=ROUND_HALF_UP)
                stored_stamp, parsed_stamp = row.movement_at, defaults["movement_at"]
                if (not timezone.is_aware(stored_stamp) or not timezone.is_aware(parsed_stamp)
                        or stored_stamp.astimezone(datetime_timezone.utc) != parsed_stamp.astimezone(datetime_timezone.utc)
                        or movement_id != row.row_number or any(getattr(row, field) != defaults[field] for field in (
                    "movement_type", "previous_existence", "quantity", "new_existence", "cancelled",
                    "total_cost", "unit_cost",
                ))):
                    raise ValueError("Canonical/raw contradiction")
                if not all(value.is_finite() for value in (row.quantity, row.previous_existence, row.new_existence)):
                    raise ValueError("Nonfinite stock")
                if fetched_at is not None and instant > fetched_at:
                    raise ValueError("Movement newer than original retrieval")
                if empty_history and instant <= captured_at:
                    raise ValueError("Retained movement contradicts original empty history")
                effect = AuditStockHistoryService._validated_waste_effect(row, record)
                if effect.status == "INVALID":
                    raise ValueError("Invalid original historical waste effect")
                if instant <= captured_at and (not row.cancelled or effect.status == "VALID"):
                    category = "waste" if effect.status == "VALID" else AuditStockHistoryService._category(row.movement_type, raw_quantity)
                    if category is None:
                        raise ValueError("Unresolved movement or reversal")
                    words = " ".join("".join(char for char in unicodedata.normalize(
                        "NFKD", row.movement_type) if not unicodedata.combining(char)).upper().split())
                    delta = raw_delta
                    if words == "CANCELACION VENTA" and not _original_stock_delta_matches(raw, direction=1):
                        raise ValueError("Invalid effective sale reversal")
                    if category in {"sales", "waste"} and effect.status != "VALID" and words != "CANCELACION VENTA" and not _original_stock_delta_matches(raw, direction=-1):
                        raise ValueError("Invalid effective sale/waste stock delta")
                    if category in {"production", "transfer_in", "conversion_in"} and not _original_stock_delta_matches(raw, direction=1):
                        raise ValueError("Invalid effective incoming stock delta")
                    if category in {"transfer_out", "conversion_out"} and not _original_stock_delta_matches(raw, direction=-1):
                        raise ValueError("Invalid effective outgoing stock delta")
                    if category == "identified_adjustment" and (
                        not _original_stock_delta_matches(raw, direction=1 if delta >= 0 else -1)
                        or "SALIDA" in words.split() and delta > 0
                        or "ENTRADA" in words.split() and delta < 0
                    ):
                        raise ValueError("Invalid effective stock adjustment")
                    if instant > last_movement or (instant == last_movement and raw_new_existence != stock):
                        raise ValueError("Original movement contradicts snapshot")
                    parsed.append((instant, row.row_number, row))
            ordered = sorted(parsed, key=lambda item: item[:2])
            # A retained-history gap is not a demonstrated contradiction.
            # Retained facts can veto a snapshot, never lend coverage to it.
            results[key] = {"valid": True, "reason": "NO_KNOWN_DOCUMENTARY_CONTRADICTION",
                            "independent_source_signature": snapshots[key][1].get("source_signature"),
                            "import_id": record.pk, "source_signature": signature,
                            "canonical_membership_verified": False,
                            "canonical_coverage_status": reconciliations[key].coverage_status,
                            "checked_movement_ids": tuple(row.row_number for _, _, row in ordered),
                            "latest_batch_movement_ids": tuple(sorted(ids)) if ids is not None else None,
                            "coverage_promoted": False, "contradiction_detected": False}
        except (AuditStockHistoryError, HistoricalInventoryCaptureError, InvalidOperation, TypeError, ValueError) as exc:
            results[key]["reason"] = "RAW_OR_DOCUMENTARY_CONTRADICTION"
            results[key]["detail"] = str(exc)
            continue
    return results


def _original_zero_boundaries(closing, lines, *, cutoff):
    """An original empty-history/live-zero result proves a frontier, not coverage."""
    method = (closing.metadata or {}).get("method")
    sources = [closing]
    if method == "consolidated_point_stock_history_attempts":
        ids = (closing.metadata or {}).get("source_closing_ids")
        if (not isinstance(ids, list) or not ids
                or any(type(pk) is not int or pk <= 0 or pk == closing.pk for pk in ids)
                or len(ids) != len(set(ids))):
            return {}
        sources = list(PointHistoricalInventoryClosing.objects.filter(pk__in=ids).prefetch_related("lines"))
        if len(sources) != len(ids):
            return {}
    elif method != "point_stock_history_boundary":
        return {}
    original_lines, source_signatures = {}, {}
    for source in sources:
        if (source.source != PointHistoricalInventoryClosing.SOURCE_STOCK_HISTORY
                or source.status not in {"DRAFT", "VERIFIED"}
                or source.operational_date != closing.operational_date
                or (source.metadata or {}).get("method") != "point_stock_history_boundary"
                or source.retrieved_at is None or not timezone.is_aware(source.retrieved_at)
                or source.retrieved_at < cutoff):
            return {}
        source_signatures[source.pk] = hashlib.sha256(json.dumps({
            "id": source.pk, "source": source.source, "status": source.status,
            "operational_date": source.operational_date.isoformat(),
            "retrieved_at": source.retrieved_at.isoformat(), "source_fingerprint": source.source_fingerprint,
            "expected_branch_ids": source.expected_branch_ids, "expected_product_ids": source.expected_product_ids,
            "metadata": source.metadata,
        }, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()
        for original in (lines if source.pk == closing.pk else source.lines.all()):
            original_lines.setdefault((original.branch_id, original.product_id), []).append((source, original))
    proofs = {}
    for line in lines:
        key = (line.branch_id, line.product_id)
        originals = original_lines.get(key, [])
        line_evidence = line.evidence or {}
        if (not originals or line.stock != ZERO
                or line_evidence.get("method") != "no_history_current_zero"
                or type(line_evidence.get("history_rows")) is not int or line_evidence["history_rows"] != 0
                or type(line_evidence.get("history_limit")) is not int or line_evidence["history_limit"] != 500):
            continue
        provenance = []
        for source, original in originals:
            evidence = original.evidence or {}
            if (original.branch_id not in source.expected_branch_ids
                    or original.product_id not in source.expected_product_ids
                    or original.stock != ZERO or evidence != line_evidence
                    or evidence.get("method") != "no_history_current_zero"
                    or type(evidence.get("history_rows")) is not int or evidence["history_rows"] != 0
                    or type(evidence.get("history_limit")) is not int or evidence["history_limit"] != 500
                    or original.created_at is None or not timezone.is_aware(original.created_at)
                    or original.created_at < cutoff or line.created_at is None
                    or not timezone.is_aware(line.created_at) or original.created_at > line.created_at):
                break
            provenance.append({"closing_id": source.pk, "line_id": original.pk,
                "source_fingerprint": source.source_fingerprint, "status": source.status,
                "operational_date": source.operational_date.isoformat(),
                "retrieved_at": source.retrieved_at.isoformat(), "created_at": original.created_at.isoformat(),
                "stock": str(original.stock), "evidence": dict(evidence),
                "source_manifest_signature": source_signatures[source.pk]})
        else:
            proofs[key] = (ZERO, {"branch_external_id": str(line.branch.external_id),
                "product_external_id": str(line.product.external_id),
                "captured_at": max(original.created_at for _, original in originals).isoformat(),
                "original_sources": provenance,
                "source_signature": hashlib.sha256(json.dumps(provenance, sort_keys=True,
                    separators=(",", ":"), ensure_ascii=False).encode()).hexdigest(),
                "coverage_promoted": False, "physical_count_verified": False})
    return proofs


def _bracketed_original_empty_boundaries(lines, *, cutoff):
    """Prove a zero cut without treating an empty response as canonical history."""
    candidates = [line for line in lines if Decimal(line.stock) == ZERO
                  and (line.evidence or {}).get("method") == "two_independent_no_history_current_zero"
                  and (line.evidence or {}).get("history_rows") == 0
                  and line.created_at is not None and timezone.is_aware(line.created_at)
                  and line.created_at >= cutoff
                  and type((line.evidence or {}).get("independent_attempts")) is int
                  and line.evidence["independent_attempts"] >= 2
                  and str(line.evidence.get("observed_current_stock")) in {"0", "0.0", "0.000", "0.0000"}]
    if not candidates:
        return {}
    cutoff = cutoff.astimezone(datetime_timezone.utc)
    bounds = (cutoff - timedelta(hours=3), cutoff + timedelta(hours=3))
    keys = {(line.branch_id, line.product_id) for line in candidates}
    records = list(PointProductHistoryImport.objects.filter(
        point_branch_id__in={key[0] for key in keys},
        point_product_id__in={key[1] for key in keys},
        raw_metadata__source=BOUNDARY_ONLY_SOURCE_NAME,
        raw_metadata__cutoff=cutoff.isoformat(),
    ).select_related("point_branch", "point_product"))
    originals = {}
    for record in records:
        key = (record.point_branch_id, record.point_product_id)
        if key not in keys:
            continue
        expected_hash = hashlib.sha256(
            f"point-boundary-only:{key[0]}:{key[1]}:{cutoff.isoformat()}".encode()
        ).hexdigest()
        try:
            batch = AuditStockHistoryService._original_batch(record)
            receipt = datetime.fromisoformat(batch["evidence"]["retrieved_at"])
            if (record.file_hash != expected_hash or record.row_count != 0 or record.rows.exists()
                    or batch["rows"] or batch["original_count"] != 0
                    or batch["evidence"]["history_limit"] != 500
                    or receipt <= cutoff or not timezone.is_aware(receipt)):
                continue
        except (AuditStockHistoryError, HistoricalInventoryCaptureError, KeyError, TypeError, ValueError):
            continue
        originals[key] = batch["evidence"]
    if not originals:
        return {}
    pair_filter = Q(pk__in=[])
    for branch_id, product_id in originals:
        pair_filter |= Q(branch_id=branch_id, product_id=product_id)
    snapshots = list(PointInventorySnapshot.objects.filter(
        pair_filter, captured_at__gte=bounds[0], captured_at__lte=bounds[1],
        sync_job__status=PointSyncJob.STATUS_SUCCESS,
        sync_job__job_type=PointSyncJob.JOB_TYPE_INVENTORY,
    ).select_related("branch", "product", "sync_job", "shared_payload").order_by("captured_at", "id"))
    provenance = {}
    for log in PointExtractionLog.objects.filter(
        sync_job_id__in={snapshot.sync_job_id for snapshot in snapshots},
        level=PointExtractionLog.LEVEL_INFO, message__startswith="Sucursal procesada ",
    ).order_by("id"):
        context = log.context
        if isinstance(context, dict) and type(context.get("branch_id")) is int:
            provenance.setdefault((log.sync_job_id, context["branch_id"]), []).append(log)
    grouped = {key: [] for key in originals}
    invalid = set()
    for snapshot in snapshots:
        key = (snapshot.branch_id, snapshot.product_id)
        if key not in originals:
            continue
        logs = provenance.get((snapshot.sync_job_id, snapshot.branch_id), [])
        raw = snapshot.effective_raw_payload
        row = raw.get("row") if isinstance(raw, dict) else None
        headers = raw.get("headers") if isinstance(raw, dict) else None
        try:
            normalized = [" ".join("".join(char for char in unicodedata.normalize(
                "NFKD", str(header)) if not unicodedata.combining(char)).casefold().split())
                for header in headers]
            valid = (logs and all(log.context.get("branch_external_id") == snapshot.branch.external_id
                                  and log.message == f"Sucursal procesada {snapshot.branch.external_id}."
                                  for log in logs)
                     and normalized[:3] == ["codigo", "producto", "cantidad"]
                     and "ultimo movimiento" in normalized
                     and isinstance(row, list) and len(row) == 10
                     and row[0] == snapshot.product.external_id
                     and row[8] == ""
                     and (row[9] is False or type(row[9]) is str and row[9].casefold() == "false")
                     and Decimal(str(row[4])).is_finite()
                     and Decimal(str(row[4])) == snapshot.stock == ZERO)
        except (InvalidOperation, TypeError, ValueError):
            valid = False
        if not valid:
            invalid.add(key)
            continue
        grouped[key].append({"snapshot_id": snapshot.pk, "job_id": snapshot.sync_job_id,
                             "captured_at": snapshot.captured_at.isoformat(), "stock": str(snapshot.stock),
                             "raw_signature": hashlib.sha256(json.dumps(
                                 raw, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                             ).encode()).hexdigest(),
                             "provenance_log_ids": tuple(log.pk for log in logs),
                             "provenance_signature": hashlib.sha256(json.dumps({
                                 "job": {"id": snapshot.sync_job_id, "status": snapshot.sync_job.status,
                                         "type": snapshot.sync_job.job_type, "parameters": snapshot.sync_job.parameters},
                                 "logs": [{"id": log.pk, "message": log.message, "context": log.context}
                                          for log in logs],
                             }, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()})
    proofs = {}
    for key, rows in grouped.items():
        if key in invalid or not rows or not any(
            datetime.fromisoformat(row["captured_at"]) < cutoff for row in rows
        ) or not any(datetime.fromisoformat(row["captured_at"]) >= cutoff for row in rows):
            continue
        proof = {"contract": "POINT_ORIGINAL_EMPTY_BRACKETED_SNAPSHOTS_V1",
                 "effective_at": cutoff.isoformat(), "original_batch_evidence": originals[key],
                 "bracketing_snapshots": rows, "coverage_promoted": False,
                 "physical_count_verified": False}
        proof["source_signature"] = hashlib.sha256(json.dumps(
            proof, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
        ).encode()).hexdigest()
        proofs[key] = ZERO, proof
    return proofs


def has_documentary_boundary(trace, boundary):
    if trace.get(boundary):
        return True
    proof = trace.get("historical_boundary_evidence", {}).get(boundary, {})
    batch = proof.get("original_batch_evidence", {})
    if proof.get("contract") == "POINT_CANONICAL_HISTORY_BOUNDARY_V1":
        capture = proof.get("canonical_capture_evidence", {})
        return bool(proof.get("boundary") == boundary and proof.get("canonical_history_verified")
                    and proof.get("coverage_status") == "COMPLETE"
                    and proof.get("effective_stock") is not None
                    and capture.get("import_id") and capture.get("file_hash")
                    and capture.get("source_signature") and capture.get("fetched_at"))
    if proof.get("contract") == SNAPSHOT_BOUNDARY_CONTRACT:
        snapshot = proof.get("snapshot_boundary_evidence", {})
        consistency = snapshot.get("canonical_consistency", {})
        return bool(
            proof.get("boundary") == boundary and proof.get("snapshot_boundary_verified")
            and snapshot.get("contract") == SNAPSHOT_BOUNDARY_CONTRACT
            and snapshot.get("snapshot_id") and snapshot.get("sync_job_id")
            and snapshot.get("branch_provenance_log_ids") and snapshot.get("raw_signature")
            and snapshot.get("provenance_signature") and snapshot.get("qualified_snapshot_signature")
            and snapshot.get("branch_id") == proof.get("branch_id")
            and snapshot.get("product_id") == proof.get("product_id")
            and snapshot.get("effective_at") == proof.get("cutoff")
            and snapshot.get("stock") == proof.get("effective_stock")
            and consistency.get("valid") and consistency.get("source_signature")
            and consistency.get("coverage_promoted") is False
        )
    return bool(proof.get("contract") == "POINT_ORIGINAL_HISTORY_BOUNDARY_V1"
                and proof.get("boundary") == boundary and proof.get("canonical_history_verified")
                and proof.get("effective_stock") is not None and proof.get("movement_ids")
                and batch.get("contract") == "POINT_ORIGINAL_BATCH_MEMBERSHIP_V1"
                and batch.get("import_id") and batch.get("source_signature"))


@transaction.atomic(savepoint=False)
def documentary_original_boundaries(lines, *, month, boundary, excluded_keys, cache):
    """Supplement absent manifest pairs from verified original evidence."""
    if boundary not in {"opening", "closing"}:
        raise ValueError("Frontera documental inválida.")
    lock_product_month_sources([month])
    if cache.get("source_transaction_scope") is not connection.run_on_commit:
        cache.clear()
        cache["source_transaction_scope"] = connection.run_on_commit
    candidates = {
        (line.branch.id, line.product.id): SimpleNamespace(
            branch=line.branch, product=line.product,
            branch_id=line.branch.id, product_id=line.product.id, difference=ZERO,
            stock=getattr(line, "stock", None), evidence=getattr(line, "evidence", {}),
        )
        for line in lines if (line.branch.id, line.product.id) not in excluded_keys
    }
    monthly = cache.setdefault(month, {})
    requested = [SimpleNamespace(branch=line.branch, product=line.product, difference=ZERO)
                 for key, line in candidates.items() if key not in monthly]
    monthly.update(AuditStockHistoryService().reconcile_many(
        requested, month, include_zero_difference=True))
    cutoff_date = month if boundary == "opening" else month + timedelta(days=monthrange(month.year, month.month)[1])
    cutoff = datetime.combine(cutoff_date, time.min, tzinfo=POINT_BUSINESS_TIMEZONE)
    result = {}
    for key in candidates:
        history = monthly.get(key)
        batch = getattr(history, "original_batch_evidence", None) or {}
        quantity = getattr(history, f"documentary_{boundary}", None)
        retrieved = parse_datetime(batch.get("retrieved_at", ""))
        if (not history or history.coverage_status != "COMPLETE" or history.unknown_movement_ids
                or quantity is None or not history.documentary_boundary_movement_ids
                or batch.get("contract") != "POINT_ORIGINAL_BATCH_MEMBERSHIP_V1"
                or not retrieved or not timezone.is_aware(retrieved) or retrieved < cutoff):
            continue
        result[key] = (Decimal(quantity), {
            "contract": "POINT_ORIGINAL_HISTORY_BOUNDARY_V1", "line_id": None,
            "branch_id": key[0], "product_id": key[1], "month": month.isoformat(),
            "boundary": boundary, "cutoff": cutoff.isoformat(),
            "effective_stock": str(quantity), "movement_ids": history.documentary_boundary_movement_ids,
            "original_batch_evidence": dict(batch), "coverage_status": history.coverage_status,
            "canonical_history_verified": True, "physical_count_verified": False,
        })
    missing = [line for key, line in candidates.items()
               if key not in result and not str(line.product.external_id).startswith("official:")]
    snapshots = _snapshot_historical_boundaries(missing, cutoff=cutoff, cache=cache)
    consistency = _snapshot_canonical_consistency(
        missing, snapshots=snapshots, reconciliations=monthly,
        cutoff=cutoff, cache=cache, month=month,
    )
    for line in missing:
        key = (line.branch_id, line.product_id)
        snapshot = snapshots.get(key)
        check = consistency.get(key, {})
        if snapshot and check.get("valid"):
            stock, snapshot_proof = snapshot
            result[key] = (Decimal(stock), {
                "contract": SNAPSHOT_BOUNDARY_CONTRACT, "line_id": None,
                "branch_id": key[0], "product_id": key[1], "month": month.isoformat(),
                "boundary": boundary, "cutoff": snapshot_proof["effective_at"],
                "effective_stock": str(stock),
                "snapshot_boundary_verified": True,
                "snapshot_boundary_evidence": {**snapshot_proof, "canonical_consistency": dict(check)},
                "coverage_status": monthly[key].coverage_status,
                "canonical_history_verified": False, "physical_count_verified": False,
            })
    # A complete canonical capture can prove a missing manifest pair on its own.
    captured = _empty_month_captured_boundaries(
        list(candidates.values()), month=month, reconciliations=monthly, cache=cache)
    cuts = _original_cut_boundaries([line for key, line in candidates.items()
        if key not in result and (history := monthly.get(key)) and history.movement_ids
        and getattr(history, f"documentary_{boundary}", None) is None], month=month, cutoff=cutoff,
        reconciliations=monthly, cache=cache, independent_month_chain=True)
    records = {}
    for record in PointProductHistoryImport.objects.filter(
            point_branch_id__in={key[0] for key in candidates},
            point_product_id__in={key[1] for key in candidates},
            raw_metadata__source="POINT_STOCK_HISTORY_API"):
        records.setdefault((record.point_branch_id, record.point_product_id), []).append(record)
    for key, line in candidates.items():
        history = monthly.get(key)
        matches = records.get(key, ())
        if (key in result or len(matches) != 1 or not history
                or history.coverage_status != "COMPLETE" or history.unknown_movement_ids
                or str(line.product.external_id).startswith("official:")):
            continue
        record = matches[0]
        if (record.file_hash != AuditStockHistoryService._file_hash(line.branch, line.product)
                or not AuditStockHistoryService._covers_month(record, month)):
            continue
        quantity = getattr(history, f"documentary_{boundary}", None)
        resolved = captured.get(key, {}).get(boundary)
        if quantity is None and resolved:
            quantity = resolved.stock
        cut = cuts.get(key)
        if quantity is None and cut:
            quantity = cut[0]
        if (quantity is None and record.raw_metadata.get("fetched_rows") == 0
                and not history.movement_ids and line.stock == ZERO
                and line.evidence.get("method") == "no_history_current_zero"
                and line.evidence.get("history_rows") == 0
                and line.evidence.get("history_limit") == 500):
            quantity = ZERO
        if quantity is None or not Decimal(quantity).is_finite():
            continue
        result[key] = (Decimal(quantity), {
            "contract": "POINT_CANONICAL_HISTORY_BOUNDARY_V1", "line_id": None,
            "branch_id": key[0], "product_id": key[1], "month": month.isoformat(),
            "boundary": boundary, "cutoff": cutoff.isoformat(), "effective_stock": str(quantity),
            "movement_ids": history.documentary_boundary_movement_ids,
            "captured_boundary_evidence": dict(resolved.evidence) if resolved else {},
            "cut_boundary_evidence": cut[1] if cut else {},
            "monthly_chain_verified": history.documentary_opening is not None,
            "coverage_status": "COMPLETE", "canonical_history_verified": True,
            "physical_count_verified": False,
            "canonical_capture_evidence": {"import_id": record.pk, "file_hash": record.file_hash,
                "fetched_at": record.raw_metadata["fetched_at"],
                "source_signature": hashlib.sha256(json.dumps(record.raw_metadata,
                    sort_keys=True, default=str).encode()).hexdigest()},
        })
    return result


@transaction.atomic(savepoint=False)
def documentary_historical_boundary(closing, lines, *, month, boundary, cache):
    """Read UTC Stock boundaries in bulk; never rewrite the stored closing."""
    if closing.source != PointHistoricalInventoryClosing.SOURCE_STOCK_HISTORY:
        return {line.id: Decimal(line.stock) for line in lines}, {}, ()
    lock_product_month_sources([month])
    # Atomic decorators reuse their Atomic instance. The callback queue instead
    # is replaced at every outer commit/rollback, and remains shared in nested
    # savepoints; do not keep source proofs across different transactions.
    transaction_scope = connection.run_on_commit
    if cache.get("source_transaction_scope") is not transaction_scope:
        cache.clear()
        cache["source_transaction_scope"] = transaction_scope
    monthly = cache.setdefault(month, {})
    missing_lines = [line for line in lines if (line.branch_id, line.product_id) not in monthly]
    if missing_lines:
        requested = [SimpleNamespace(branch=line.branch, product=line.product, difference=ZERO)
                     for line in missing_lines]
        reconciled = AuditStockHistoryService().reconcile_many(
            requested, month, include_zero_difference=True,
        )
        monthly.update({(line.branch_id, line.product_id): reconciled.get(
            (line.branch_id, line.product_id)) for line in missing_lines})
    captured_boundaries = _empty_month_captured_boundaries(
        lines, month=month, reconciliations=monthly, cache=cache,
    )
    # Preserve the legacy capture's explicit empty-history/live-zero proof.
    # It predates canonical imports and has no timestamp subject to UTC repair.
    # A later canonical import, however, must pass its own coverage guards.
    zero_keys = {(line.branch_id, line.product_id) for line in lines
                 if Decimal(line.stock) == ZERO and (line.evidence or {}).get("method") == "no_history_current_zero"}
    zero_verified = set()
    canonical_keys = {key for key, history in monthly.items() if history is not None}
    if zero_keys:
        records = PointProductHistoryImport.objects.filter(
            point_branch_id__in={key[0] for key in zero_keys},
            point_product_id__in={key[1] for key in zero_keys},
            raw_metadata__source="POINT_STOCK_HISTORY_API",
        )
        for record in records:
            key = (record.point_branch_id, record.point_product_id)
            canonical_keys.add(key)
            history = monthly.get(key)
            if (record.raw_metadata.get("fetched_rows") == 0 and key in zero_keys
                    and history and history.coverage_status == "COMPLETE" and not history.movement_ids):
                if AuditStockHistoryService._covers_month(record, month):
                    zero_verified.add(key)
    expected_date = (month - timedelta(days=1) if boundary == "opening"
                     else date(month.year, month.month, monthrange(month.year, month.month)[1]))
    cutoff = datetime.combine(expected_date + timedelta(days=1), time.min,
                              tzinfo=POINT_BUSINESS_TIMEZONE)
    expected_keys = {(int(branch_id), int(product_id))
                     for branch_id in closing.expected_branch_ids
                     for product_id in closing.expected_product_ids}
    manifest_method = (closing.metadata or {}).get("method")
    boundary_manifest_valid = (
        closing.status == PointHistoricalInventoryClosing.STATUS_VERIFIED
        and closing.operational_date == expected_date
        and isinstance(manifest_method, str)
        and manifest_method in {"point_stock_history_boundary", "consolidated_point_stock_history_attempts"}
        and bool(expected_keys)
        and {(line.branch_id, line.product_id) for line in lines} == expected_keys
        and closing.retrieved_at is not None
        and timezone.is_aware(closing.retrieved_at) and closing.retrieved_at >= cutoff
    )
    original_zeros = (_original_zero_boundaries(closing, lines, cutoff=cutoff)
                      if boundary_manifest_valid and zero_keys else {})
    zero_consistency = _snapshot_canonical_consistency(
        lines, snapshots=original_zeros, reconciliations=monthly, cutoff=cutoff, cache=cache,
        empty_history=True,
        month=month,
    )
    original_zero_keys = {key for key in original_zeros if key not in canonical_keys
                          or zero_consistency.get(key, {}).get("valid")}
    snapshot_boundaries = _snapshot_historical_boundaries(
        [line for line in lines if (line.branch_id, line.product_id) not in canonical_keys
         or (monthly.get((line.branch_id, line.product_id))
             and (monthly[(line.branch_id, line.product_id)].coverage_status == "INCOMPLETE"
                  or (monthly[(line.branch_id, line.product_id)].coverage_status == "COMPLETE"
                      and not monthly[(line.branch_id, line.product_id)].unknown_movement_ids
                      and getattr(monthly[(line.branch_id, line.product_id)], f"documentary_{boundary}", None) is None
                      and not captured_boundaries.get((line.branch_id, line.product_id), {}).get(boundary)
                      and (line.branch_id, line.product_id) not in zero_verified)))],
        cutoff=cutoff, cache=cache,
    ) if boundary_manifest_valid else {}
    snapshot_consistency = _snapshot_canonical_consistency(
        lines, snapshots=snapshot_boundaries, reconciliations=monthly, cutoff=cutoff, cache=cache, month=month,
    )
    original_cut_boundaries = (_original_cut_boundaries(
        lines, month=month, cutoff=cutoff, reconciliations=monthly, cache=cache,
    ) if boundary_manifest_valid else {})
    canonical_cuts = _original_cut_boundaries([line for line in lines
        if (history := monthly.get((line.branch_id, line.product_id))) and history.movement_ids
        and getattr(history, f"documentary_{boundary}", None) is None],
        month=month, cutoff=cutoff, reconciliations=monthly, cache=cache, independent_month_chain=True)
    bracketed_empty = (_bracketed_original_empty_boundaries(lines, cutoff=cutoff)
                       if boundary_manifest_valid and boundary == "opening" else {})
    values, evidence, unproven = {}, {}, []
    for line in lines:
        key = (line.branch_id, line.product_id)
        history = monthly.get(key)
        quantity = None
        movement_ids = tuple(history.documentary_boundary_movement_ids) if history else ()
        captured_evidence = {}
        snapshot_evidence = {}
        original_cut_evidence = {}
        bracketed_empty_evidence = {}
        if history and history.coverage_status == "COMPLETE" and not history.unknown_movement_ids:
            quantity = getattr(history, f"documentary_{boundary}", None)
            if quantity is None and (resolved := captured_boundaries.get(key, {}).get(boundary)):
                quantity = resolved.stock
                captured_evidence = dict(resolved.evidence)
                movement_ids = (int(resolved.evidence["movement_id"]),)
            if quantity is None and key in zero_verified:
                quantity = ZERO
        if quantity is None and key in original_zero_keys:
            quantity = ZERO
        if quantity is None and key not in canonical_keys and snapshot_boundaries.get(key):
            quantity, snapshot_evidence = snapshot_boundaries[key]
        elif (quantity is None and history and history.coverage_status in {"INCOMPLETE", "COMPLETE"}
              and snapshot_boundaries.get(key) and snapshot_consistency.get(key, {}).get("valid")):
            quantity, snapshot_evidence = snapshot_boundaries[key]
            snapshot_evidence = {**snapshot_evidence, "canonical_consistency": snapshot_consistency[key]}
        if quantity is None and original_cut_boundaries.get(key):
            quantity, original_cut_evidence = original_cut_boundaries[key]
        if quantity is None and canonical_cuts.get(key):
            quantity, original_cut_evidence = canonical_cuts[key]
        if quantity is None and key not in canonical_keys and bracketed_empty.get(key):
            quantity, bracketed_empty_evidence = bracketed_empty[key]
        evidence[line.id] = {
            "line_id": line.id, "original_stock": str(line.stock),
            "original_evidence": dict(line.evidence or {}),
            "effective_stock": str(quantity) if quantity is not None else None,
            "movement_ids": movement_ids,
            "captured_boundary_evidence": captured_evidence,
            "snapshot_boundary_evidence": dict(snapshot_evidence),
            "original_cut_boundary_evidence": dict(original_cut_evidence),
            "original_cut_boundary_verified": bool(original_cut_evidence),
            "bracketed_empty_boundary_evidence": dict(bracketed_empty_evidence),
            "canonical_consistency_evidence": dict(snapshot_consistency.get(key) or {}),
            "snapshot_boundary_verified": bool(snapshot_evidence),
            "physical_count_verified": False,
            "coverage_status": history.coverage_status if history else "MISSING",
            "original_batch_evidence": dict(getattr(history, "original_batch_evidence", None) or {}),
            "canonical_history_verified": bool(quantity is not None and not snapshot_evidence and not original_cut_evidence
                                               and key not in original_zero_keys
                                               and history and history.coverage_status == "COMPLETE"
                                               and not history.unknown_movement_ids),
            "original_boundary_verified": key in original_zero_keys or bool(bracketed_empty_evidence),
            "original_zero_boundary_evidence": dict(original_zeros.get(key, (ZERO, {}))[1]),
            "original_zero_consistency_evidence": dict(zero_consistency.get(key) or {}),
            "contract": ("POINT_ORIGINAL_EMPTY_BRACKETED_SNAPSHOTS_V1" if bracketed_empty_evidence else
                         SNAPSHOT_BOUNDARY_CONTRACT if snapshot_evidence else
                         "POINT_ORIGINAL_CUT_BOUNDARY_V1" if original_cut_evidence else "POINT_STOCK_RAW_UTC"),
        }
        if quantity is None:
            unproven.append(line)
        else:
            values[line.id] = Decimal(quantity)
    return values, evidence, tuple(unproven)


def _empty_counts() -> Mapping[str, int]:
    return MappingProxyType({})


def _empty_mapping() -> Mapping[str, object]:
    return MappingProxyType({})


def _freeze_value(value):
    if isinstance(value, Mapping):
        return MappingProxyType({key: _freeze_value(item) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze_value(item) for item in value)
    if isinstance(value, set):
        return frozenset(_freeze_value(item) for item in value)
    return value


def _freeze_mapping(value: Mapping) -> Mapping:
    return _freeze_value(value)


class _OfficialSalesReportError(RuntimeError):
    def __init__(self, issue: str, message: str):
        super().__init__(message)
        self.issue = issue


@dataclass(frozen=True, slots=True)
class _ConfiguredConversionRelation:
    receta_padre_id: int
    factor_conversion: Decimal


@dataclass(frozen=True, slots=True)
class MonthlyPointBalanceRow:
    receta_id: int
    opening_point: Decimal | None = None
    production: Decimal = ZERO
    sales: Decimal | None = None
    waste: Decimal = ZERO
    conversion_in: Decimal = ZERO
    conversion_out: Decimal = ZERO
    calculated_closing: Decimal | None = None
    closing_point: Decimal | None = None
    closing_point_cedis: Decimal | None = None
    closing_point_sucursales: Decimal | None = None
    difference_point: Decimal | None = None
    status: str = "REVISAR_FUENTE"
    conversion_origin: str = ""
    conversion_origins: tuple[str, ...] = ()
    issues: tuple[str, ...] = ()
    source_counts: Mapping[str, int] = field(default_factory=_empty_counts)


def _empty_rows() -> Mapping[int, MonthlyPointBalanceRow]:
    return MappingProxyType({})


@dataclass(frozen=True, slots=True)
class MonthlyPointUnresolvedMovement:
    source: str
    movement_id: str
    item_code: str
    item_name: str
    quantity: Decimal
    issue: str
    source_hash: str = ""
    branch_external_id: str = ""
    branch_name: str = ""
    movement_date: date | None = None


@dataclass(frozen=True, slots=True)
class MonthlyPointUnresolvedConversion:
    movement_external_id: str
    source_hash: str
    item_code: str
    item_name: str
    quantity: Decimal
    issue: str = ISSUE_DESTINATION_UNRESOLVED


@dataclass(frozen=True, slots=True)
class MonthlyPointBalance:
    month_start: date
    month_end: date
    rows: Mapping[int, MonthlyPointBalanceRow] = field(default_factory=_empty_rows)
    unresolved_movements: tuple[MonthlyPointUnresolvedMovement, ...] = ()
    unresolved_conversions: tuple[MonthlyPointUnresolvedConversion, ...] = ()
    issues: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()
    sources: Mapping[str, object] = field(default_factory=_empty_mapping)
    effective_snapshot_dates: Mapping[str, date | None] = field(default_factory=_empty_mapping)
    source_counts: Mapping[str, int] = field(default_factory=_empty_counts)


@dataclass(slots=True)
class _MutableBalanceRow:
    opening_point: Decimal | None = None
    production: Decimal = ZERO
    sales: Decimal | None = ZERO
    waste: Decimal = ZERO
    conversion_in: Decimal = ZERO
    conversion_out: Decimal = ZERO
    closing_point: Decimal | None = None
    closing_point_cedis: Decimal | None = None
    closing_point_sucursales: Decimal | None = None
    origins: set[str] = field(default_factory=set)
    issues: set[str] = field(default_factory=set)
    counts: dict[str, int] = field(default_factory=dict)

    def add(self, field_name: str, quantity: Decimal, *, count_name: str) -> None:
        setattr(self, field_name, getattr(self, field_name) + quantity)
        self.counts[count_name] = self.counts.get(count_name, 0) + 1

    def record_origin(self, origin: str) -> None:
        self.origins.add(origin)

    def freeze(self, receta_id: int, *, closing_required: bool = True) -> MonthlyPointBalanceRow:
        if len(self.origins) == 1:
            conversion_origin = next(iter(self.origins))
        elif self.origins:
            conversion_origin = ORIGIN_MIXED
        else:
            conversion_origin = ""

        calculated_closing = None
        difference_point = None
        issues = set(self.issues)
        if self.opening_point is None:
            issues.add(ISSUE_OPENING_MISSING)
        elif ISSUE_CALCULATED_CLOSING_MISSING not in issues:
            calculated_closing = (
                self.opening_point
                + self.production
                + self.conversion_in
                - self.sales
                - self.waste
                - self.conversion_out
            )
        if self.closing_point is None and closing_required:
            issues.add(ISSUE_CLOSING_MISSING)
        if calculated_closing is not None and self.closing_point is not None:
            difference_point = self.closing_point - calculated_closing
        status = self._status(
            difference=difference_point,
            issues=issues,
            in_progress=not closing_required,
        )

        default_counts = {
            "opening_snapshot_rows": 0,
            "production_rows": 0,
            "sales_rows": 0,
            "waste_rows": 0,
            "conversion_in_rows": 0,
            "conversion_out_rows": 0,
            "closing_snapshot_rows": 0,
        }
        default_counts.update(self.counts)
        return MonthlyPointBalanceRow(
            receta_id=receta_id,
            opening_point=self.opening_point,
            production=self.production,
            sales=self.sales,
            waste=self.waste,
            conversion_in=self.conversion_in,
            conversion_out=self.conversion_out,
            calculated_closing=calculated_closing,
            closing_point=self.closing_point,
            closing_point_cedis=self.closing_point_cedis,
            closing_point_sucursales=self.closing_point_sucursales,
            difference_point=difference_point,
            status=status,
            conversion_origin=conversion_origin,
            conversion_origins=tuple(sorted(self.origins)),
            issues=tuple(sorted(issues)),
            source_counts=MappingProxyType(default_counts),
        )

    @staticmethod
    def _status(*, difference: Decimal | None, issues: set[str], in_progress: bool = False) -> str:
        if issues:
            return "REVISAR_FUENTE"
        if in_progress and difference is None:
            return "EN_CURSO"
        if difference is None:
            return "REVISAR_FUENTE"
        if abs(difference) <= DIFFERENCE_TOLERANCE:
            return "COINCIDE"
        if difference > ZERO:
            return "POINT_MAYOR"
        return "POINT_MENOR"


class MonthlyPointProductBalanceService:
    """Build an exact-recipe monthly Point ledger without parent-equivalence collapsing."""

    DEFAULT_SNAPSHOT_TOLERANCE_DAYS = 0

    def __init__(
        self,
        identity_service: PointRecipeIdentityService | None = None,
        matcher: PointSalesMatchingService | None = None,
        official_sales_report_service: PointSalesCategoryReportService | None = None,
        refresh_official_sales: bool = False,
    ):
        self.identity_service = identity_service or PointRecipeIdentityService()
        self.matcher = matcher or PointSalesMatchingService()
        self.official_sales_report_service = official_sales_report_service or PointSalesCategoryReportService()
        self.refresh_official_sales = bool(refresh_official_sales)
        self._build_match_cache: dict[tuple[str, str], Receta | None] = {}
        self._build_conversion_cache: dict[tuple[str, str], Receta | None] = {}
        self._historical_boundary_cache = {}
        self._documentary_commercial_cache = None

    def build(
        self,
        month: str | date,
        *,
        refresh_official_sales: bool | None = None,
    ) -> MonthlyPointBalance:
        self._build_match_cache: dict[tuple[str, str], Receta | None] = {}
        self._build_conversion_cache: dict[tuple[str, str], Receta | None] = {}
        self._historical_boundary_cache = {}
        self._documentary_commercial_cache = None
        month_start = self._parse_month(month)
        month_end = date(month_start.year, month_start.month, monthrange(month_start.year, month_start.month)[1])
        today = timezone.localdate()
        is_open_period = month_start <= today <= month_end
        data_through = min(month_end, today - timedelta(days=1)) if is_open_period else month_end
        month_start_text = month_start.isoformat()
        data_through_text = data_through.isoformat()
        self._build_movement_jobs = list(
            PointSyncJob.objects.filter(
                Q(
                    job_type=PointSyncJob.JOB_TYPE_PRODUCTION,
                    parameters__start_date=month_start_text,
                    parameters__end_date=data_through_text,
                )
                | Q(
                    job_type=PointSyncJob.JOB_TYPE_WASTE,
                    parameters__start_date=month_start_text,
                    parameters__end_date=data_through_text,
                )
                | Q(
                    job_type=PointSyncJob.JOB_TYPE_INVENTORY,
                    parameters__source="point_conversion_lines",
                    parameters__date_from=month_start_text,
                    parameters__date_to=data_through_text,
                )
            )
            .only("id", "job_type", "status", "started_at", "finished_at", "parameters", "result_summary")
            .order_by("-started_at", "-id")
        )
        opening_target = month_start - timedelta(days=1)

        opening, opening_meta, opening_unresolved = self._load_opening(snapshot_date=opening_target)
        if is_open_period:
            closing = {}
            closing_meta = self._empty_snapshot_meta(month_end, self.DEFAULT_SNAPSHOT_TOLERANCE_DAYS)
            closing_meta["not_due"] = True
            closing_unresolved = []
            coverage_issues = set()
        else:
            closing, closing_meta, closing_unresolved = self._load_month_end_closing(
                snapshot_date=month_end,
                source="closing_snapshot",
            )
            coverage_issues = self._compare_snapshot_coverage(opening_meta=opening_meta, closing_meta=closing_meta)
        production, production_meta, production_unresolved = self._load_production(
            month_start=month_start,
            month_end=data_through,
        )
        sales, sales_meta, sales_unresolved = self._load_sales(
            month_start=month_start,
            month_end=data_through,
            refresh_official_sales=(
                self.refresh_official_sales
                if refresh_official_sales is None
                else bool(refresh_official_sales)
            ),
        )
        (
            conversion_rows,
            unresolved_conversions,
            conversion_unresolved,
            conversion_counts,
            conversion_meta,
        ) = self._load_conversions(month_start=month_start, month_end=data_through)
        waste, waste_meta, waste_unresolved = self._load_waste(
            month_start=month_start,
            month_end=data_through,
            finished_product_recipe_ids=(
                set(opening)
                | set(closing)
                | set(production)
                | set(sales)
                | set(conversion_rows)
            ),
        )

        receta_ids = set(opening) | set(closing) | set(production) | set(sales) | set(waste) | set(conversion_rows)
        rows: dict[int, _MutableBalanceRow] = {
            receta_id: conversion_rows.get(receta_id, _MutableBalanceRow()) for receta_id in receta_ids
        }
        self._merge_quantities(rows, opening, field_name="opening_point", count_name="opening_snapshot_rows", optional=True)
        self._merge_quantities(rows, production, field_name="production", count_name="production_rows")
        self._merge_quantities(rows, sales, field_name="sales", count_name="sales_rows")
        self._merge_quantities(rows, waste, field_name="waste", count_name="waste_rows")
        self._merge_quantities(rows, closing, field_name="closing_point", count_name="closing_snapshot_rows", optional=True)
        self._apply_closing_scopes(rows, closing_meta)

        unresolved_movements = tuple(
            opening_unresolved
            + closing_unresolved
            + production_unresolved
            + sales_unresolved
            + waste_unresolved
            + conversion_unresolved
        )
        month_source_incomplete = bool(unresolved_movements or unresolved_conversions)
        month_source_incomplete = month_source_incomplete or not bool(opening_meta.get("authoritative"))
        if not is_open_period:
            month_source_incomplete = month_source_incomplete or not bool(closing_meta.get("authoritative"))
        month_source_incomplete = month_source_incomplete or bool(coverage_issues)
        month_source_incomplete = month_source_incomplete or not bool(sales_meta.get("authoritative", True))
        required_movement_sources = {
            "production": (production_meta, ISSUE_PRODUCTION_SOURCE_MISSING),
            "waste": (waste_meta, ISSUE_WASTE_SOURCE_MISSING),
            "conversions": (conversion_meta, ISSUE_CONVERSION_SOURCE_MISSING),
        }
        month_source_incomplete = month_source_incomplete or any(
            not bool(meta.get("authoritative")) for meta, _issue in required_movement_sources.values()
        )
        if month_source_incomplete and not is_open_period:
            for row in rows.values():
                row.issues.add(ISSUE_MONTH_SOURCE_INCOMPLETE)
        if sales_meta.get("source_present") is False:
            for row in rows.values():
                row.sales = None
                row.issues.add(ISSUE_SALES_SOURCE_MISSING)
                row.issues.add(ISSUE_CALCULATED_CLOSING_MISSING)
        for _family, (meta, missing_issue) in required_movement_sources.items():
            if meta.get("authoritative") or (is_open_period and meta.get("source_present") is not False):
                continue
            for row in rows.values():
                if meta.get("source_present") is False:
                    row.issues.add(missing_issue)
                row.issues.add(ISSUE_CALCULATED_CLOSING_MISSING)

        frozen_rows = MappingProxyType(
            {
                receta_id: rows[receta_id].freeze(receta_id, closing_required=not is_open_period)
                for receta_id in sorted(rows)
            }
        )
        warnings = self._snapshot_warnings(opening_meta, label="inventario inicial")
        if not is_open_period:
            warnings.extend(self._snapshot_warnings(closing_meta, label="inventario final"))
        warnings.extend(sales_meta.get("warnings") or [])
        issues = tuple(
            sorted(
                {issue for row in frozen_rows.values() for issue in row.issues}
                | {movement.issue for movement in unresolved_movements}
                | {conversion.issue for conversion in unresolved_conversions}
                | coverage_issues
                | ({ISSUE_MONTH_SOURCE_INCOMPLETE} if month_source_incomplete else set())
            )
        )
        sources = _freeze_mapping(
            {
                "opening_snapshot": opening_meta,
                "closing_snapshot": closing_meta,
                "production": production_meta,
                "sales": sales_meta,
                "waste": waste_meta,
                "conversions": conversion_meta,
                "period": {
                    "source": "calendar",
                    "month_start": month_start,
                    "month_end": month_end,
                    "data_through": data_through,
                    "is_open": is_open_period,
                    "closing_due": not is_open_period,
                },
            }
        )
        source_counts = {
            "opening_snapshot_rows": int(opening_meta.get("snapshot_rows") or 0),
            "opening_snapshot_unresolved": int(opening_meta.get("unresolved_rows") or 0),
            "closing_snapshot_rows": int(closing_meta.get("snapshot_rows") or 0),
            "closing_snapshot_unresolved": len(closing_unresolved),
            "production_rows": sum(value[1] for value in production.values()),
            "production_unresolved": len(production_unresolved),
            "sales_rows": sum(value[1] for value in sales.values()),
            "sales_unresolved": len(sales_unresolved),
            "official_sales_unresolved": sum(movement.source == "official_sales" for movement in sales_unresolved),
            "official_daily_sales_unresolved": sum(
                movement.source == "official_daily_sales" for movement in sales_unresolved
            ),
            "official_sales_report_unresolved": sum(
                movement.source == "official_sales_report" for movement in sales_unresolved
            ),
            "official_sales_mode_unresolved": sum(
                movement.source == "official_sales_mode" for movement in sales_unresolved
            ),
            "fact_sales_unresolved": sum(movement.source == "fact_sales" for movement in sales_unresolved),
            "waste_rows": sum(value[1] for value in waste.values()),
            "waste_unresolved": len(waste_unresolved),
            **conversion_counts,
        }
        return MonthlyPointBalance(
            month_start=month_start,
            month_end=month_end,
            rows=frozen_rows,
            unresolved_movements=unresolved_movements,
            unresolved_conversions=tuple(unresolved_conversions),
            issues=issues,
            warnings=tuple(dict.fromkeys(warnings)),
            sources=sources,
            effective_snapshot_dates=MappingProxyType(
                {"opening": opening_meta.get("effective_date"), "closing": closing_meta.get("effective_date")}
            ),
            source_counts=MappingProxyType(source_counts),
        )

    @staticmethod
    def _merge_quantities(rows, values, *, field_name: str, count_name: str, optional: bool = False) -> None:
        for receta_id, (quantity, count) in values.items():
            row = rows.setdefault(receta_id, _MutableBalanceRow())
            if optional:
                setattr(row, field_name, quantity)
                row.counts[count_name] = count
            else:
                setattr(row, field_name, getattr(row, field_name) + quantity)
                row.counts[count_name] = row.counts.get(count_name, 0) + count

    @staticmethod
    def _compare_snapshot_coverage(*, opening_meta: dict[str, object], closing_meta: dict[str, object]) -> set[str]:
        opening_branch_ids = set(opening_meta.get("applied_branch_ids") or ())
        closing_branch_ids = set(closing_meta.get("applied_branch_ids") or ())
        opening_keys = set(opening_meta.get("applied_coverage_keys") or ())
        closing_keys = set(closing_meta.get("applied_coverage_keys") or ())
        opening_meta["missing_in_closing_branch_ids"] = tuple(sorted(opening_branch_ids - closing_branch_ids))
        closing_meta["missing_in_opening_branch_ids"] = tuple(sorted(closing_branch_ids - opening_branch_ids))
        opening_meta["missing_in_closing_coverage_keys"] = tuple(sorted(opening_keys - closing_keys))
        closing_meta["missing_in_opening_coverage_keys"] = tuple(sorted(closing_keys - opening_keys))

        issues: set[str] = set()
        issues.update(opening_meta.get("snapshot_issues") or ())
        issues.update(closing_meta.get("snapshot_issues") or ())
        if opening_meta.get("missing_expected_branch_ids") or closing_meta.get("missing_expected_branch_ids"):
            issues.add(ISSUE_SNAPSHOT_BRANCH_COVERAGE_INCOMPLETE)
        if opening_meta.get("missing_expected_product_coverage_keys") or closing_meta.get(
            "missing_expected_product_coverage_keys"
        ):
            issues.add(ISSUE_SNAPSHOT_PRODUCT_COVERAGE_INCOMPLETE)
        if opening_branch_ids != closing_branch_ids:
            issues.add(ISSUE_SNAPSHOT_BRANCH_COVERAGE_INCOMPLETE)
        if opening_branch_ids == closing_branch_ids and opening_keys != closing_keys:
            issues.add(ISSUE_SNAPSHOT_PRODUCT_COVERAGE_INCOMPLETE)
        return issues

    @staticmethod
    def _apply_closing_scopes(rows: dict[int, _MutableBalanceRow], closing_meta: Mapping[str, object]) -> None:
        for receta_id, scopes in (closing_meta.get("recipe_scope_totals") or {}).items():
            row = rows.get(receta_id)
            if row is None or row.closing_point is None:
                continue
            row.closing_point_cedis = Decimal(scopes["cedis"])
            row.closing_point_sucursales = Decimal(scopes["sucursales"])

    def _load_opening(self, *, snapshot_date: date):
        # A generated-at timestamp (including the next day's 01:00 email) is
        # not the operational closing date. Carry only exact-product closings
        # whose source explicitly proves the previous month's final day.
        previous = ProductoMonthClosure.objects.filter(
            month_start=snapshot_date.replace(day=1), month_end=snapshot_date,
            status__in=(ProductoMonthClosure.STATUS_BUILT, ProductoMonthClosure.STATUS_LOCKED),
        ).first()
        if previous is not None:
            metadata = previous.metadata or {}
            closing = metadata.get("closing_inventory_meta") or {}
            contract = (metadata.get("balance") or {}).get("contract")
            legacy_stock_boundary = (
                closing.get("historical_closing_source") == PointHistoricalInventoryClosing.SOURCE_STOCK_HISTORY
                and closing.get("historical_boundary_contract") != "POINT_STOCK_RAW_UTC"
            )
            # A locked ledger can predate the raw-UTC Stock contract. Re-read
            # the exact historical source; never rewrite that original ledger.
            if (not legacy_stock_boundary and contract == "POINT_PRODUCT_BALANCE_V1"
                    and str(closing.get("effective_date")) == snapshot_date.isoformat()):
                values = {}
                # Closure lines are parent-equivalent projections, even in V1.
                # Only the original recipe ledger can feed the exact-product report.
                ledger = (metadata.get("balance") or {}).get("closing_by_recipe") or {}
                for recipe_id, entry in ledger.items():
                    if entry.get("quantity") is None or not entry.get("snapshot_rows"):
                        continue
                    values[int(recipe_id)] = (Decimal(entry["quantity"]), int(entry["snapshot_rows"]))
                if values:
                    unresolved_rows = int(closing.get("unresolved_rows") or 0)
                    meta = self._empty_snapshot_meta(snapshot_date, 0)
                    meta.update({
                        "source": "ProductoMonthClosure",
                        "previous_closure_id": previous.pk,
                        "previous_closure_month": previous.month_start,
                        "previous_closure_built_at": previous.built_at,
                        "effective_date": snapshot_date,
                        "selected_dates": (snapshot_date,),
                        "source_present": True,
                        "within_tolerance": True,
                        "authoritative": closing.get("authoritative") is True and not unresolved_rows,
                        "unresolved_rows": unresolved_rows,
                        "snapshot_rows": sum(count for _, count in values.values()),
                        "matched_recipe_count": len(values),
                    })
                    for key in ("historical_closing_source", "historical_closing_id", "historical_boundary_contract"):
                        if key in closing:
                            meta[key] = closing[key]
                    # Compacted metadata can contain a hash/sample instead of
                    # full coverage arrays. Never compare those as actual keys.
                    coverage = (metadata.get("balance") or {}).get("closing_coverage") or closing
                    for key in ("applied_branch_ids", "applied_coverage_keys", "snapshot_issues"):
                        value = coverage.get(key)
                        if isinstance(value, (list, tuple)):
                            meta[key] = tuple(tuple(item) if isinstance(item, list) else item for item in value)
                    return values, meta, []
        return self._load_month_end_closing(snapshot_date=snapshot_date, source="opening_snapshot")

    def _load_month_end_closing(self, *, snapshot_date: date, source: str):
        historical = self._load_historical_closing(snapshot_date=snapshot_date, source=source)
        if historical is not None:
            return historical
        return self._load_snapshot(snapshot_date=snapshot_date, source=source)

    def _load_historical_closing(self, *, snapshot_date: date, source: str):
        closing = (
            PointHistoricalInventoryClosing.objects.filter(
                operational_date=snapshot_date,
                status=PointHistoricalInventoryClosing.STATUS_VERIFIED,
            )
            .order_by("-id")
            .first()
        )
        if closing is None:
            return None

        expected_branch_ids = {int(value) for value in (closing.expected_branch_ids or [])}
        expected_product_ids = {int(value) for value in (closing.expected_product_ids or [])}
        lines = list(
            closing.lines.select_related("branch", "branch__erp_branch", "product").order_by(
                "branch_id", "product_id", "id"
            )
        )
        selected_keys = {(line.branch_id, line.product_id) for line in lines}
        expected_keys = {
            (branch_id, product_id)
            for branch_id in expected_branch_ids
            for product_id in expected_product_ids
        }
        manifest_complete = bool(expected_branch_ids and expected_product_ids and selected_keys == expected_keys)
        if not manifest_complete:
            return None

        values: dict[int, tuple[Decimal, int]] = {}
        unresolved: list[MonthlyPointUnresolvedMovement] = []
        applied_branch_ids: set[int] = set()
        applied_coverage_keys: set[tuple[int, int]] = set()
        applied_mapped_recipe_keys: set[tuple[int, int, int]] = set()
        recipe_scope_totals: dict[int, dict[str, Decimal]] = {}
        unresolved_recipe_ids: set[int] = set()
        unlocalized_unresolved_rows = 0

        boundary = "opening" if source == "opening_snapshot" else "closing"
        month = ((snapshot_date + timedelta(days=1)).replace(day=1)
                 if boundary == "opening" else snapshot_date.replace(day=1))
        boundary_values, boundary_evidence, unproven = documentary_historical_boundary(
            closing, lines, month=month, boundary=boundary, cache=self._historical_boundary_cache,
        )
        unproven_ids = {line.id for line in unproven}
        opposite_date = (date(month.year, month.month, monthrange(month.year, month.month)[1])
                         if boundary == "opening" else month - timedelta(days=1))
        opposite = PointHistoricalInventoryClosing.objects.filter(
            operational_date=opposite_date, status=PointHistoricalInventoryClosing.STATUS_VERIFIED,
        ).order_by("-id").first()
        candidates = list(opposite.lines.select_related("branch", "branch__erp_branch", "product")) if opposite else []
        independent = documentary_original_boundaries(
            candidates, month=month, boundary=boundary, excluded_keys=selected_keys,
            cache=self._historical_boundary_cache,
        )

        for line in lines:
            receta = self._match_recipe(code=line.product.sku, name=line.product.name)
            if line.id in unproven_ids:
                if receta is None:
                    unlocalized_unresolved_rows += 1
                else:
                    unresolved_recipe_ids.add(receta.id)
                unresolved.append(MonthlyPointUnresolvedMovement(
                    source=source, movement_id=str(line.id), item_code=line.product.sku,
                    item_name=line.product.name, quantity=Decimal(line.stock),
                    issue="SOURCE_INCOMPLETE", branch_external_id=line.branch.external_id,
                    branch_name=line.branch.name, movement_date=snapshot_date,
                ))
                continue
            quantity = boundary_values[line.id]
            if receta is None:
                unlocalized_unresolved_rows += 1
                unresolved.append(
                    MonthlyPointUnresolvedMovement(
                        source=source,
                        movement_id=str(line.id),
                        item_code=line.product.sku,
                        item_name=line.product.name,
                        quantity=quantity,
                        issue=ISSUE_SNAPSHOT_UNRESOLVED,
                        branch_external_id=line.branch.external_id,
                        branch_name=line.branch.name,
                        movement_date=snapshot_date,
                    )
                )
                continue
            current, count = values.get(receta.id, (ZERO, 0))
            values[receta.id] = (current + quantity, count + 1)
            applied_branch_ids.add(line.branch_id)
            applied_coverage_keys.add((line.branch_id, line.product_id))
            applied_mapped_recipe_keys.add((line.branch_id, line.product_id, receta.id))
            if source == "closing_snapshot":
                scopes = recipe_scope_totals.setdefault(receta.id, {"cedis": ZERO, "sucursales": ZERO})
                scope = "cedis" if self._is_cedis_inventory_scope(line) else "sucursales"
                scopes[scope] += quantity

        for line in candidates:
            key = (line.branch_id, line.product_id)
            if key not in independent:
                continue
            quantity, proof = independent[key]
            receta = self._match_recipe(code=line.product.sku, name=line.product.name)
            if receta is None:
                continue
            current, count = values.get(receta.id, (ZERO, 0))
            values[receta.id] = (current + quantity, count + 1)
            applied_branch_ids.add(line.branch_id)
            applied_coverage_keys.add(key)
            applied_mapped_recipe_keys.add((line.branch_id, line.product_id, receta.id))
            if source == "closing_snapshot":
                scopes = recipe_scope_totals.setdefault(receta.id, {"cedis": ZERO, "sucursales": ZERO})
                scopes["cedis" if self._is_cedis_inventory_scope(line) else "sucursales"] += quantity

        authoritative = manifest_complete and not unresolved
        meta = self._empty_snapshot_meta(snapshot_date, 0)
        meta.update({
            "source": "PointHistoricalInventoryClosing",
            "historical_closing_id": closing.id,
            "historical_closing_source": closing.source,
            "source_fingerprint": closing.source_fingerprint,
            "effective_date": snapshot_date,
            "selected_dates": (snapshot_date,),
            "within_tolerance": True,
            "source_present": True,
            "coverage_manifest_present": True,
            "sync_job_verified": True,
            "product_manifest_source": "PointHistoricalInventoryClosing",
            "manifest_product_ids": tuple(sorted(expected_product_ids)),
            "product_manifest_verified": manifest_complete,
            "authoritative": authoritative,
            "days_from_target": 0,
            "snapshot_rows": len(lines),
            "selected_rows": len(lines),
            "selected_branch_count": len(expected_branch_ids),
            "selected_branch_ids": tuple(sorted(expected_branch_ids)),
            "expected_branch_count": len(expected_branch_ids),
            "expected_branch_ids": tuple(sorted(expected_branch_ids)),
            "expected_product_count": len(expected_product_ids),
            "expected_product_coverage_key_count": len(expected_keys),
            "selected_coverage_key_count": len(selected_keys),
            "selected_coverage_keys": tuple(sorted(selected_keys)),
            "applied_rows": sum(count for _quantity, count in values.values()),
            "applied_branch_count": len(applied_branch_ids),
            "applied_branch_ids": tuple(sorted(applied_branch_ids)),
            "applied_coverage_key_count": len(applied_coverage_keys),
            "applied_coverage_keys": tuple(sorted(applied_coverage_keys)),
            "applied_mapped_recipe_keys": tuple(sorted(applied_mapped_recipe_keys)),
            "recipe_scope_totals": recipe_scope_totals,
            "matched_recipe_count": len(values),
            "unresolved_rows": len(unresolved),
            "unresolved_recipe_ids": tuple(sorted(unresolved_recipe_ids)),
            "unlocalized_unresolved_rows": unlocalized_unresolved_rows,
            "historical_boundary_evidence": (*boundary_evidence.values(), *(proof for _, proof in independent.values())),
            "independent_original_boundary_keys": tuple(sorted(independent)),
        })
        if authoritative and closing.source == PointHistoricalInventoryClosing.SOURCE_STOCK_HISTORY:
            meta["historical_boundary_contract"] = "POINT_STOCK_RAW_UTC"
        return values, meta, unresolved

    def _load_snapshot(self, *, snapshot_date: date, source: str):
        # Monthly balances never borrow inventory from neighbouring days. Raw
        # inventory captures are live readings; shifting all timestamps back a
        # day would corrupt them. The daily email already labels its own day.
        tolerance_days = 0
        current_timezone = timezone.get_current_timezone()
        window_start = timezone.make_aware(
            datetime.combine(snapshot_date, time.min), current_timezone,
        )
        window_end = timezone.make_aware(
            datetime.combine(snapshot_date + timedelta(days=1), time.min),
            current_timezone,
        )
        selected_ids = (
            PointInventorySnapshot.objects.filter(captured_at__gte=window_start, captured_at__lt=window_end)
            .order_by("branch_id", "product_id", "-captured_at", "-id")
            .distinct("branch_id", "product_id")
            .values("id")
        )
        snapshots = list(
            PointInventorySnapshot.objects.filter(id__in=Subquery(selected_ids))
            .select_related("product", "branch", "branch__erp_branch")
            .only(
                "id",
                "product_id",
                "product__sku",
                "product__name",
                "branch_id",
                "branch__external_id",
                "branch__name",
                "branch__erp_branch_id",
                "branch__erp_branch__codigo",
                "branch__erp_branch__activa",
                "sync_job_id",
                "stock",
                "captured_at",
            )
            .order_by("branch_id", "product_id")
        )
        if not snapshots:
            return {}, self._empty_snapshot_meta(snapshot_date, tolerance_days), []

        values: dict[int, tuple[Decimal, int]] = {}
        unresolved: list[MonthlyPointUnresolvedMovement] = []
        selected_branch_ids = {snapshot.branch_id for snapshot in snapshots}
        selected_branch_codes = {snapshot.branch.external_id for snapshot in snapshots}
        selected_erp_branch_ids = {
            snapshot.branch.erp_branch_id for snapshot in snapshots if snapshot.branch.erp_branch_id is not None
        }
        expected_branches = [
            branch
            for branch in PointSalesBranchIndicatorService.canonical_branches()
            if not branch.erp_branch_id or branch.erp_branch.esta_operativa(snapshot_date)
        ]
        expected_erp_branch_ids = {branch.erp_branch_id for branch in expected_branches}
        missing_expected_branches = [
            branch for branch in expected_branches if branch.erp_branch_id not in selected_erp_branch_ids
        ]
        selected_point_branches_by_erp: dict[int, set[int]] = {}
        selected_unmapped_branch_ids: set[int] = set()
        for snapshot in snapshots:
            erp_branch_id = snapshot.branch.erp_branch_id
            if erp_branch_id is None:
                selected_unmapped_branch_ids.add(snapshot.branch_id)
                continue
            selected_point_branches_by_erp.setdefault(erp_branch_id, set()).add(snapshot.branch_id)
        selected_ambiguous_erp_branch_ids = {
            erp_branch_id
            for erp_branch_id, point_branch_ids in selected_point_branches_by_erp.items()
            if len(point_branch_ids) > 1
        }
        selected_out_of_scope_branch_ids = {
            snapshot.branch_id
            for snapshot in snapshots
            if snapshot.branch.erp_branch_id is not None
            and snapshot.branch.erp_branch_id not in expected_erp_branch_ids
        }
        selected_sync_job_ids = tuple(
            sorted(
                {snapshot.sync_job_id for snapshot in snapshots},
                key=lambda sync_job_id: (sync_job_id is None, sync_job_id or 0),
            )
        )
        selected_sync_jobs = PointSyncJob.objects.filter(id__in=selected_sync_job_ids).only(
            "id", "job_type", "status", "parameters", "result_summary"
        ).in_bulk()
        selected_sync_job = (
            selected_sync_jobs.get(selected_sync_job_ids[0]) if len(selected_sync_job_ids) == 1 else None
        )
        sync_parameters = dict(selected_sync_job.parameters or {}) if selected_sync_job is not None else {}
        sync_job_identity_verified = bool(
            selected_sync_job is not None
            and selected_sync_job.job_type == PointSyncJob.JOB_TYPE_INVENTORY
            and selected_sync_job.status == PointSyncJob.STATUS_SUCCESS
            and "branch_filter" in sync_parameters
            and not str(sync_parameters.get("branch_filter") or "").strip()
            and "limit_branches" in sync_parameters
            and sync_parameters.get("limit_branches") is None
        )
        job_rows = []
        if selected_sync_job is not None:
            # Counts still include every original row; only the manifest keys
            # are grouped, so repeated captures do not become Python objects.
            job_rows = list(
                PointInventorySnapshot.objects.filter(sync_job_id=selected_sync_job.id)
                .order_by()
                .values_list("branch_id", "branch__erp_branch_id", "product_id")
                .annotate(row_count=Count("id"))
            )
        job_point_branches_by_erp: dict[int, set[int]] = {}
        job_products_by_erp: dict[int, set[int]] = {}
        unmapped_job_branch_ids: set[int] = set()
        for branch_id, erp_branch_id, product_id, _row_count in job_rows:
            if erp_branch_id is None:
                unmapped_job_branch_ids.add(branch_id)
                continue
            job_point_branches_by_erp.setdefault(erp_branch_id, set()).add(branch_id)
            job_products_by_erp.setdefault(erp_branch_id, set()).add(product_id)
        job_ambiguous_erp_branch_ids = {
            erp_branch_id
            for erp_branch_id, point_branch_ids in job_point_branches_by_erp.items()
            if len(point_branch_ids) > 1
        }
        ambiguous_erp_branch_ids = job_ambiguous_erp_branch_ids | selected_ambiguous_erp_branch_ids
        unmapped_branch_ids = unmapped_job_branch_ids | selected_unmapped_branch_ids
        manifest_sets = [
            job_products_by_erp.get(erp_branch_id, set())
            for erp_branch_id in sorted(expected_erp_branch_ids)
        ]
        manifest_product_ids = set(manifest_sets[0]) if manifest_sets else set()
        identical_product_sets = bool(manifest_sets) and all(
            product_ids == manifest_product_ids for product_ids in manifest_sets
        )
        selected_erp_product_keys = {
            (snapshot.branch.erp_branch_id, snapshot.product_id)
            for snapshot in snapshots
            if snapshot.branch.erp_branch_id is not None
        }
        expected_product_coverage_keys = {
            (erp_branch_id, product_id)
            for erp_branch_id in expected_erp_branch_ids
            for product_id in manifest_product_ids
        }
        missing_expected_product_coverage_keys = expected_product_coverage_keys - selected_erp_product_keys
        result_summary = dict(selected_sync_job.result_summary or {}) if selected_sync_job is not None else {}
        count_checks = {
            "branches_processed": len({row[0] for row in job_rows}),
            "snapshots_created": sum(row[3] for row in job_rows),
            "products_seen": sum(row[3] for row in job_rows),
        }
        count_mismatches = {
            key: {"reported": result_summary.get(key), "observed": observed}
            for key, observed in count_checks.items()
            if key in result_summary and result_summary.get(key) != observed
        }
        required_count_fields = frozenset(count_checks)
        missing_count_fields = required_count_fields - result_summary.keys()
        sync_job_verified = bool(
            sync_job_identity_verified
            and not missing_count_fields
            and not count_mismatches
        )
        product_manifest_verified = bool(
            sync_job_verified
            and expected_erp_branch_ids
            and not missing_expected_branches
            and not unmapped_branch_ids
            and not ambiguous_erp_branch_ids
            and not selected_out_of_scope_branch_ids
            and manifest_product_ids
            and identical_product_sets
            and not missing_expected_product_coverage_keys
            and not count_mismatches
        )
        snapshot_issues: set[str] = set()
        if ambiguous_erp_branch_ids:
            snapshot_issues.add(ISSUE_SNAPSHOT_BRANCH_ALIAS_AMBIGUOUS)
        if unmapped_branch_ids:
            snapshot_issues.add(ISSUE_SNAPSHOT_BRANCH_UNMAPPED)
        if selected_out_of_scope_branch_ids:
            snapshot_issues.add(ISSUE_SNAPSHOT_BRANCH_OUT_OF_SCOPE)
        snapshot_total_ambiguous = bool(snapshot_issues)
        applied_branch_ids: set[int] = set()
        selected_coverage_keys: set[tuple[int, int]] = set()
        applied_coverage_keys: set[tuple[int, int]] = set()
        selected_mapped_recipe_keys: set[tuple[int, int, int]] = set()
        applied_mapped_recipe_keys: set[tuple[int, int, int]] = set()
        recipe_scope_totals: dict[int, dict[str, Decimal]] = {}
        cedis_scope_rows = 0
        sucursales_scope_rows = 0
        selected_dates = {
            timezone.localtime(snapshot.captured_at, current_timezone).date()
            for snapshot in snapshots
        }
        single_effective_date = len(selected_dates) == 1
        if not single_effective_date:
            snapshot_issues.add(ISSUE_SNAPSHOT_EFFECTIVE_DATE_MIXED)
        for snapshot in snapshots:
            receta = self._match_recipe(
                code=snapshot.product.sku,
                name=snapshot.product.name,
            )
            quantity = Decimal(snapshot.stock)
            coverage_key = (snapshot.branch_id, snapshot.product_id)
            selected_coverage_keys.add(coverage_key)
            if receta is None:
                unresolved.append(
                    MonthlyPointUnresolvedMovement(
                        source=source,
                        movement_id=str(snapshot.id),
                        item_code=snapshot.product.sku,
                        item_name=snapshot.product.name,
                        quantity=quantity,
                        issue=ISSUE_SNAPSHOT_UNRESOLVED,
                        branch_external_id=snapshot.branch.external_id,
                        branch_name=snapshot.branch.name,
                        movement_date=timezone.localtime(snapshot.captured_at, current_timezone).date(),
                    )
                )
                continue
            mapped_recipe_key = (snapshot.branch_id, snapshot.product_id, receta.id)
            selected_mapped_recipe_keys.add(mapped_recipe_key)
            if snapshot_total_ambiguous:
                _current, count = values.get(receta.id, (None, 0))
                values[receta.id] = (None, count + 1)
            else:
                current, count = values.get(receta.id, (ZERO, 0))
                values[receta.id] = (current + quantity, count + 1)
            applied_branch_ids.add(snapshot.branch_id)
            applied_coverage_keys.add(coverage_key)
            applied_mapped_recipe_keys.add(mapped_recipe_key)
            if source == "closing_snapshot" and not snapshot_total_ambiguous:
                scopes = recipe_scope_totals.setdefault(receta.id, {"cedis": ZERO, "sucursales": ZERO})
                if self._is_cedis_inventory_scope(snapshot):
                    scopes["cedis"] += quantity
                    cedis_scope_rows += 1
                else:
                    scopes["sucursales"] += quantity
                    sucursales_scope_rows += 1

        fallback_used = any(selected_date != snapshot_date for selected_date in selected_dates)
        effective_date = next(iter(selected_dates)) if len(selected_dates) == 1 else None
        return values, {
            "source": "PointInventorySnapshot",
            "target_date": snapshot_date,
            "effective_date": effective_date,
            "tolerance_days": tolerance_days,
            "selected_dates": tuple(sorted(selected_dates)),
            "fallback_used": fallback_used,
            "within_tolerance": True,
            "source_present": bool(snapshots),
            "coverage_manifest_present": bool(expected_branches) and bool(manifest_product_ids),
            "sync_job_verified": sync_job_verified,
            "selected_sync_job_ids": selected_sync_job_ids,
            "product_manifest_source": "PointInventorySnapshot.sync_job",
            "manifest_product_ids": tuple(sorted(manifest_product_ids)),
            "product_manifest_verified": product_manifest_verified,
            "job_count_mismatches": count_mismatches,
            "job_missing_count_fields": tuple(sorted(missing_count_fields)),
            "snapshot_issues": tuple(sorted(snapshot_issues)),
            "ambiguous_erp_branch_ids": tuple(sorted(ambiguous_erp_branch_ids)),
            "unmapped_branch_ids": tuple(sorted(unmapped_branch_ids)),
            "out_of_scope_branch_ids": tuple(sorted(selected_out_of_scope_branch_ids)),
            "authoritative": bool(
                snapshots
                and single_effective_date
                and expected_branches
                and not missing_expected_branches
                and product_manifest_verified
                and sync_job_verified
            ),
            "days_from_target": max(abs((selected_date - snapshot_date).days) for selected_date in selected_dates),
            "snapshot_rows": len(snapshots),
            "selected_rows": len(snapshots),
            "selected_branch_count": len(selected_branch_ids),
            "selected_branch_ids": tuple(sorted(selected_branch_ids)),
            "selected_branch_codes": tuple(sorted(selected_branch_codes)),
            "expected_branch_count": len(expected_branches),
            "expected_branch_ids": tuple(sorted(branch.id for branch in expected_branches)),
            "missing_expected_branch_ids": tuple(sorted(branch.id for branch in missing_expected_branches)),
            "missing_expected_branch_codes": tuple(sorted(branch.external_id for branch in missing_expected_branches)),
            "expected_product_count": len(manifest_product_ids),
            "expected_product_coverage_key_count": len(expected_product_coverage_keys),
            "missing_expected_product_coverage_keys": tuple(sorted(missing_expected_product_coverage_keys)),
            "selected_coverage_key_count": len(selected_coverage_keys),
            "selected_coverage_keys": tuple(sorted(selected_coverage_keys)),
            "selected_mapped_recipe_keys": tuple(sorted(selected_mapped_recipe_keys)),
            "applied_rows": sum(count for _quantity, count in values.values()),
            "applied_branch_count": len(applied_branch_ids),
            "applied_branch_ids": tuple(sorted(applied_branch_ids)),
            "applied_coverage_key_count": len(applied_coverage_keys),
            "applied_coverage_keys": tuple(sorted(applied_coverage_keys)),
            "applied_mapped_recipe_keys": tuple(sorted(applied_mapped_recipe_keys)),
            "out_of_tolerance_key_count": 0,
            "recipe_scope_totals": recipe_scope_totals,
            "cedis_scope_rows": cedis_scope_rows,
            "sucursales_scope_rows": sucursales_scope_rows,
            "cedis_scope_total": sum((scopes["cedis"] for scopes in recipe_scope_totals.values()), ZERO),
            "sucursales_scope_total": sum((scopes["sucursales"] for scopes in recipe_scope_totals.values()), ZERO),
            "matched_recipe_count": len(values),
            "unresolved_rows": len(unresolved),
        }, unresolved

    @staticmethod
    def _empty_snapshot_meta(snapshot_date: date, tolerance_days: int) -> dict[str, object]:
        return {
            "source": "PointInventorySnapshot",
            "target_date": snapshot_date,
            "effective_date": None,
            "selected_dates": (),
            "tolerance_days": tolerance_days,
            "fallback_used": False,
            "within_tolerance": False,
            "authoritative": False,
            "source_present": False,
            "coverage_manifest_present": False,
            "sync_job_verified": False,
            "selected_sync_job_ids": (),
            "product_manifest_source": "PointInventorySnapshot.sync_job",
            "manifest_product_ids": (),
            "product_manifest_verified": False,
            "job_count_mismatches": {},
            "job_missing_count_fields": ("branches_processed", "products_seen", "snapshots_created"),
            "snapshot_issues": (),
            "ambiguous_erp_branch_ids": (),
            "unmapped_branch_ids": (),
            "out_of_scope_branch_ids": (),
            "days_from_target": None,
            "snapshot_rows": 0,
            "selected_rows": 0,
            "selected_branch_count": 0,
            "selected_branch_ids": (),
            "selected_branch_codes": (),
            "expected_branch_count": 0,
            "expected_branch_ids": (),
            "missing_expected_branch_ids": (),
            "missing_expected_branch_codes": (),
            "expected_product_count": 0,
            "expected_product_coverage_key_count": 0,
            "missing_expected_product_coverage_keys": (),
            "selected_coverage_key_count": 0,
            "selected_coverage_keys": (),
            "selected_mapped_recipe_keys": (),
            "applied_rows": 0,
            "applied_branch_count": 0,
            "applied_branch_ids": (),
            "applied_coverage_key_count": 0,
            "applied_coverage_keys": (),
            "applied_mapped_recipe_keys": (),
            "out_of_tolerance_key_count": 0,
            "recipe_scope_totals": {},
            "cedis_scope_rows": 0,
            "sucursales_scope_rows": 0,
            "cedis_scope_total": ZERO,
            "sucursales_scope_total": ZERO,
            "matched_recipe_count": 0,
            "unresolved_rows": 0,
        }

    @staticmethod
    def _is_cedis_inventory_scope(snapshot: PointInventorySnapshot) -> bool:
        branch = snapshot.branch
        erp_branch = getattr(branch, "erp_branch", None)
        code = str(getattr(erp_branch, "codigo", "") or "").strip().upper()
        name = normalizar_nombre(getattr(branch, "name", "") or "")
        if code in {"CEDIS", "DEVOLUCIONES", "ALMACEN"}:
            return True
        if "cedis" in name or "produccion" in name or "devolucion" in name or "almacen" in name:
            return True
        return erp_branch is not None and not bool(getattr(erp_branch, "activa", True))

    @staticmethod
    def _snapshot_warnings(meta: Mapping[str, object], *, label: str) -> list[str]:
        selected_dates = tuple(meta.get("selected_dates") or ())
        if not selected_dates:
            return [
                f"No hay cierre Point acreditado para {label} del {meta.get('target_date')}. "
                "No se sustituye por otro día; la fecha de envío del reporte no cambia su fecha operativa."
            ]
        if len(selected_dates) != 1 or meta.get("effective_date") is None:
            selected_label = ", ".join(str(selected_date) for selected_date in selected_dates)
            return [
                f"El snapshot de {label} mezcla fechas efectivas ({selected_label}); "
                "se requiere un único corte y el balance no es autoritativo."
            ]
        if meta.get("fallback_used"):
            selected_label = ", ".join(str(selected_date) for selected_date in selected_dates)
            warning = f"Se usaron fechas alternativas {selected_label} para {label} (objetivo {meta['target_date']})."
            if not meta.get("within_tolerance"):
                warning += " La fecha queda fuera de la tolerancia configurada."
            return [warning]
        if meta.get("unresolved_rows"):
            return [f"El cierre Point de {label} contiene {meta['unresolved_rows']} registro(s) sin homologar; se conservan los saldos conocidos, pero la fuente está incompleta."]
        return []

    def _validate_month_movement_job(
        self,
        *,
        family: str,
        month_start: date,
        month_end: date,
        row_job_ids: list[int | None],
    ) -> dict[str, object]:
        """Validate only the persisted contract written by each Point sync.

        An empty table is not evidence of a zero month.  Zero becomes authoritative
        only when a successful, unrestricted job names the exact monthly range and
        its persisted counters reconcile with the rows owned by that job.
        """
        configs = {
            "production": {
                "job_type": PointSyncJob.JOB_TYPE_PRODUCTION,
                "prefix": "PRODUCTION",
                "start_key": "start_date",
                "end_key": "end_date",
                "count_key": "production_lines_seen",
                "source": None,
            },
            "waste": {
                "job_type": PointSyncJob.JOB_TYPE_WASTE,
                "prefix": "WASTE",
                "start_key": "start_date",
                "end_key": "end_date",
                "count_key": "waste_lines_seen",
                "source": None,
            },
            "conversions": {
                "job_type": PointSyncJob.JOB_TYPE_INVENTORY,
                "prefix": "CONVERSION",
                "start_key": "date_from",
                "end_key": "date_to",
                "count_key": "total_rows",
                "source": "point_conversion_lines",
            },
        }
        config = configs[family]
        cached_jobs = getattr(self, "_build_movement_jobs", None)
        if cached_jobs is None:
            filters = {
                f"parameters__{config['start_key']}": month_start.isoformat(),
                f"parameters__{config['end_key']}": month_end.isoformat(),
            }
            if config["source"]:
                filters["parameters__source"] = config["source"]
            cached_jobs = list(
                PointSyncJob.objects.filter(job_type=config["job_type"], **filters)
                .only("id", "job_type", "status", "started_at", "finished_at", "parameters", "result_summary")
                .order_by("-started_at", "-id")
            )
        jobs = [job for job in cached_jobs if job.job_type == config["job_type"]]
        if config["source"]:
            jobs = [job for job in jobs if (job.parameters or {}).get("source") == config["source"]]
        prefix = config["prefix"]
        if not jobs:
            return {
                "authoritative": False,
                "job_present": False,
                "selected_sync_job_ids": (),
                "coverage_scope": "unproven",
                "coverage_start": None,
                "coverage_end": None,
                "authority_issues": (f"{prefix}_SYNC_JOB_MISSING",),
            }

        def unrestricted(job):
            return not str((job.parameters or {}).get("branch_filter") or "").strip()

        if family == "conversions":
            unrestricted_jobs = [job for job in jobs if unrestricted(job)]
            # A newer exact full-network attempt supersedes older evidence even
            # when it is partial/failed. Filtered retries remain non-competing.
            selected = unrestricted_jobs[0] if unrestricted_jobs else jobs[0]
            restricted_job_ids = {job.id for job in jobs if not unrestricted(job)}
        else:
            selected = jobs[0]
            restricted_job_ids = set()
        issues: list[str] = []
        if selected.status == PointSyncJob.STATUS_FAILED:
            issues.append(f"{prefix}_SYNC_JOB_FAILED")
        elif selected.status == PointSyncJob.STATUS_PARTIAL:
            issues.append(f"{prefix}_SYNC_JOB_PARTIAL")
        elif selected.status != PointSyncJob.STATUS_SUCCESS:
            issues.append(f"{prefix}_SYNC_JOB_INCOMPLETE")
        if not unrestricted(selected):
            issues.append(f"{prefix}_SYNC_JOB_RESTRICTED")

        summary = selected.result_summary or {}
        composed_job_ids = (selected.id,)
        foreign_updates_valid = False
        if family in {"production", "waste"} and any(job_id != selected.id for job_id in row_job_ids):
            foreign_ids = {job_id for job_id in row_job_ids if job_id != selected.id}
            foreign_jobs = PointSyncJob.objects.filter(pk__in=foreign_ids).in_bulk()
            model = PointProductionLine if family == "production" else PointWasteLine
            date_field = "production_date" if family == "production" else "movement_at__date"
            month_rows = model.objects.filter(**{f"{date_field}__range": (month_start, month_end)})
            # Only re-linked existing rows are proven by the original full-month
            # count. New/deleted monthly rows require a fresh complete manifest.
            foreign_updates_valid = bool(
                None not in foreign_ids
                and len(foreign_jobs) == len(foreign_ids)
                and selected.finished_at is not None
                and month_rows.count() == len(row_job_ids)
                and not month_rows.filter(created_at__gt=selected.finished_at).exists()
            )
            for writer in foreign_jobs.values():
                params = writer.parameters or {}
                try:
                    start = date.fromisoformat(str(params.get("start_date") or ""))
                    end = date.fromisoformat(str(params.get("end_date") or ""))
                    expected = int((writer.result_summary or {}).get(config["count_key"]))
                except (TypeError, ValueError):
                    foreign_updates_valid = False
                    continue
                writer_rows = model.objects.filter(sync_job=writer)
                foreign_updates_valid = foreign_updates_valid and bool(
                    writer.job_type == config["job_type"]
                    and writer.status == PointSyncJob.STATUS_SUCCESS
                    and unrestricted(writer)
                    and writer.finished_at is not None
                    and writer.started_at >= selected.finished_at
                    and start <= end and start <= month_end and end >= month_start
                    and expected >= 0
                    and model.objects.filter(created_at__lte=writer.finished_at,
                        **{f"{date_field}__range": (start, end)}).count() == expected
                    and not writer_rows.exclude(**{f"{date_field}__range": (start, end)}).exists()
                )
            if foreign_updates_valid:
                composed_job_ids = tuple(sorted({selected.id, *foreign_ids}))
        expected_count = summary.get(config["count_key"])
        if expected_count is None:
            issues.append(f"{prefix}_SYNC_CONTRACT_INCOMPLETE")
        else:
            try:
                expected_count = int(expected_count)
            except (TypeError, ValueError):
                issues.append(f"{prefix}_SYNC_CONTRACT_INCOMPLETE")
            else:
                bound_count = sum(job_id == selected.id for job_id in row_job_ids)
                if family == "conversions":
                    created = summary.get("created")
                    skipped = summary.get("skipped")
                    relinked = summary.get("relinked", 0 if summary.get("skipped") in (0, "0") else None)
                    unmatched = summary.get("skipped_unmatched_branch")
                    invalid = summary.get("invalid_rows", 0)
                    if any(value is None for value in (created, skipped, relinked, unmatched, invalid)) or not summary.get(
                        "report_pk"
                    ):
                        issues.append(f"{prefix}_SYNC_CONTRACT_INCOMPLETE")
                    else:
                        try:
                            created = int(created)
                            skipped = int(skipped)
                            relinked = int(relinked)
                            unmatched = int(unmatched)
                            invalid = int(invalid)
                        except (TypeError, ValueError):
                            issues.append(f"{prefix}_SYNC_CONTRACT_INCOMPLETE")
                        else:
                            if (
                                relinked < 0
                                or relinked > skipped
                                or skipped != relinked
                                or expected_count != created + skipped + unmatched + invalid
                                or bound_count != created + relinked
                            ):
                                issues.append(f"{prefix}_SYNC_COUNT_MISMATCH")
                            if unmatched:
                                issues.append(f"{prefix}_SYNC_BRANCH_COVERAGE_INCOMPLETE")
                elif expected_count != (len(row_job_ids) if foreign_updates_valid else bound_count):
                    issues.append(f"{prefix}_SYNC_COUNT_MISMATCH")

        restricted_row_job_ids = {
            job_id
            for job_id in row_job_ids
            if job_id in restricted_job_ids
        }
        if restricted_row_job_ids:
            issues.append("CONVERSION_FILTERED_NEW_ROWS")
        foreign_job_ids = {
            job_id
            for job_id in row_job_ids
            if job_id != selected.id and job_id not in restricted_job_ids
        }
        if foreign_job_ids and not foreign_updates_valid:
            issues.append(f"{prefix}_SYNC_JOB_MIXED")
        issues = list(dict.fromkeys(issues))
        parameters = selected.parameters or {}
        return {
            "authoritative": not issues,
            "job_present": True,
            "selected_sync_job_ids": composed_job_ids,
            "job_status": selected.status,
            "coverage_scope": "all_branches" if unrestricted(selected) else "filtered",
            "coverage_start": parameters.get(config["start_key"]),
            "coverage_end": parameters.get(config["end_key"]),
            "rows_bound_to_job": sum(job_id == selected.id for job_id in row_job_ids),
            "restricted_sync_job_ids": tuple(sorted(restricted_job_ids)),
            "restricted_row_sync_job_ids": tuple(sorted(restricted_row_job_ids)),
            "authority_issues": tuple(issues),
        }

    def _load_production(self, *, month_start: date, month_end: date):
        rows = list(
            PointProductionLine.objects.filter(
                production_date__gte=month_start,
                production_date__lte=month_end,
            )
            .select_related("branch", "sync_job")
            .only(
                "id",
                "receta_id",
                "produced_quantity",
                "production_date",
                "production_external_id",
                "item_code",
                "item_name",
                "branch_id",
                "branch__external_id",
                "branch__name",
                "sync_job_id",
                "is_insumo",
            )
            .order_by("id")
        )
        product_rows = [row for row in rows if not row.is_insumo]
        matched = [row for row in product_rows if row.receta_id is not None]
        unresolved = [
            MonthlyPointUnresolvedMovement(
                source="point_production",
                movement_id=row.production_external_id or str(row.id),
                item_code=row.item_code,
                item_name=row.item_name,
                quantity=Decimal(row.produced_quantity),
                issue=ISSUE_PRODUCTION_UNRESOLVED,
                branch_external_id=row.branch.external_id,
                branch_name=row.branch.name,
                movement_date=row.production_date,
            )
            for row in product_rows
            if row.receta_id is None
        ]
        authority = self._validate_month_movement_job(
            family="production",
            month_start=month_start,
            month_end=month_end,
            row_job_ids=[row.sync_job_id for row in rows],
        )
        if product_rows or authority["authoritative"]:
            return self._aggregate_rows(matched, "produced_quantity"), {
                "source": "PointProductionLine",
                "priority": "point_primary",
                "source_present": bool(product_rows) or bool(authority["authoritative"]),
                "rows_read": len(product_rows),
                "writer_rows_read": len(rows),
                "unresolved_rows": len(unresolved),
                **authority,
            }, unresolved

        facts, facts_present, fact_unresolved, fact_rows_read = self._load_fact_values(
            month_start=month_start,
            month_end=month_end,
            field_name="producido",
            source="fact_production",
        )
        return facts, {
            "source": "FactProduccionDiaria" if facts_present else "PointProductionLine",
            "priority": "informative_fallback" if facts_present else "point_primary",
            "source_present": bool(facts_present),
            "rows_read": fact_rows_read,
            "unresolved_rows": len(fact_unresolved),
            "authoritative": False,
            **{key: value for key, value in authority.items() if key != "authoritative"},
        }, fact_unresolved

    def _documentary_commercial_context(self):
        if self._documentary_commercial_cache is None:
            names = ("COCA-COLA 450 ML", "VELA INDIVIDUAL", "EXTRA 10")
            rules = {rule.normalized_name: rule for rule in
                ProductBusinessRule.objects.filter(normalized_name__in=names).order_by("pk")}
            nodes = list(PointRecipeNode.objects.annotate(
                documentary_name=Upper(Trim("point_name")),
            ).filter(Q(point_code__in=("COCA450", "875", "0227")) |
                     Q(documentary_name__in=names)).order_by("pk"))
            self._documentary_commercial_cache = rules, nodes
        return self._documentary_commercial_cache

    @staticmethod
    def _documentary_number_matches(value, expected):
        if isinstance(value, bool) or value is None:
            return False
        try:
            value = Decimal(str(value))
            return value.is_finite() and value == Decimal(expected)
        except (InvalidOperation, ValueError, TypeError):
            return False

    @staticmethod
    def _documentary_digest(value):
        return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                         separators=(",", ":")).encode()).hexdigest()

    def _documentary_commercial_exclusion(self, row, *, source):
        """Classify approved commercial documents, never infer a transaction FK."""
        normalize = lambda value: ProductBusinessRule.normalize_product_name(value) if isinstance(value, str) else ""
        name = normalize(row.item_name)
        if row.receta_id is not None or getattr(row, "insumo_id", None) is not None:
            return None
        if name not in ("COCA-COLA 450 ML", "VELA INDIVIDUAL", "EXTRA 10"):
            return None
        if row.unit != "PZA" or not row.quantity.is_finite() or row.quantity <= ZERO:
            return None
        if row.erp_branch_id is not None and row.erp_branch_id != row.branch.erp_branch_id:
            return None
        raw = row.raw_payload
        if not isinstance(raw, dict) or not row.source_hash:
            return None
        rules, nodes = self._documentary_commercial_context()
        rule = rules.get(name)
        if name == "COCA-COLA 450 ML":
            if source != "waste" or row.source_endpoint != "/Mermas/get_mermas" or row.item_code:
                return None
            if (rule is None or not rule.is_fixed or rule.classification != "REVENTA"
                    or normalize(rule.product_name) != name):
                return None
            movement, details = raw.get("movement"), raw.get("details")
            if not isinstance(movement, dict) or not isinstance(details, list):
                return None
            movement_pk = movement.get("PK_Movimiento")
            if not ((type(movement_pk) is int and movement_pk > 0) or
                    (type(movement_pk) is str and re.fullmatch(r"[0-9]+", movement_pk)
                     and int(movement_pk) > 0)):
                return None
            try:
                # The separately verified Mermas frontend also reads Fecha as UTC.
                stamp = parse_datetime(movement.get("Fecha"))
                if stamp is None:
                    return None
                if timezone.is_naive(stamp):
                    stamp = stamp.replace(tzinfo=datetime_timezone.utc)
                date_matches = stamp.astimezone(datetime_timezone.utc) == row.movement_at.astimezone(datetime_timezone.utc)
            except (ValueError, TypeError):
                return None
            if (str(movement_pk) != row.movement_external_id or not date_matches
                    or normalize(movement.get("Sucursal")) != normalize(row.branch.name)):
                return None
            matches = [detail for detail in details if isinstance(detail, dict)
                       and normalize(detail.get("Articulo")) == name]
            if len(matches) != 1:
                return None
            detail = matches[0]
            if (detail.get("Unidad") != row.unit or
                    not self._documentary_number_matches(detail.get("Cantidad"), row.quantity) or
                    not self._documentary_number_matches(detail.get("Costo_unitario"), row.unit_cost) or
                    not self._documentary_number_matches(detail.get("Costo_total"), row.total_cost)):
                return None
            code, family, category, classification = "COCA450", "BEBIDAS", "COCA-COLA", "REVENTA"
            criterion = "FIXED_REVENTA_EXACT_COMMERCIAL_DOCUMENT_V1"
        else:
            extra = name == "EXTRA 10"
            if (source != "conversions" or row.source_endpoint != "/Report/crea_Reporte_Largo"
                    or row.item_code != ("0227" if extra else "875")
                    or not row.movement_external_id.startswith("AGG-")
                    or row.source_item_code or row.source_item_name):
                return None
            if rule is not None and (not rule.is_fixed or rule.classification != ("SERVICIO" if extra else "ACCESORIO")):
                return None
            if (raw.get("CÓDIGO") != row.item_code or normalize(raw.get("PRODUCTO")) != name
                    or raw.get("UNIDAD") != row.unit
                    or normalize(raw.get("CATEGORÍA")) != ("OTROS POSTRES" if extra else "ALEGRÍA")
                    or normalize(raw.get("SUCURSAL")) != normalize(row.branch.name)
                    or not self._documentary_number_matches(raw.get("CANTIDAD"), row.quantity)
                    or not self._documentary_number_matches(raw.get("COSTO"), row.total_cost)):
                return None
            if extra:
                code, family, category, classification = "0227", "OTROS POSTRES", "OTROS POSTRES", "CARGO_ADICIONAL"
                criterion = "APPROVED_EXTRA10_EXACT_NON_PRODUCED_CHARGE_V1"
            else:
                code, family, category, classification = "875", "VELAS", "ALEGRÍA", "ACCESORIO"
                criterion = "APPROVED_VELAS_ALEGRIA_EXACT_COMMERCIAL_DOCUMENT_V1"
        candidates = [node for node in nodes if (node.point_code == code or normalize(node.point_name) == name)
                      and (name != "EXTRA 10" or normalize(node.point_name) == name)]
        if not candidates:
            return None
        corroborations, identities = [], set()
        for node in candidates:
            detail = node.raw_detail
            if not isinstance(detail, dict):
                return None
            pk = detail.get("PK_Producto")
            if (type(pk) is not int or pk <= 0 or node.point_pk != str(pk)
                    or node.source_type != "PRODUCT" or node.node_kind != "FINAL_PRODUCT"
                    or node.identity_key != f"PRODUCT:{code}"
                    or node.point_code != code or normalize(node.point_name) != name
                    or detail.get("Codigo") != code or normalize(detail.get("Nombre")) != name
                    or normalize(node.family) != family or normalize(node.category) != category
                    or node.erp_recipe_id is not None or node.erp_insumo_id is not None
                    or node.has_recipe_flag or node.raw_bom != []
                    or detail.get("Produccion") is not False or detail.get("Rastreable") is not False
                    or detail.get("Activo") is not True or type(detail.get("FK_Unidad")) is not int
                    or detail["FK_Unidad"] != 5
                    or name == "EXTRA 10" and (detail.get("Servicio") is not False
                                                 or detail.get("Complemento") is not False)):
                return None
            identities.add((node.point_pk, node.point_code, name, node.source_type))
            corroborations.append({"id": node.pk, "run_id": node.run_id,
                "corroborating_point_pk": node.point_pk, "source_type": node.source_type,
                "identity_key": node.identity_key, "point_code": node.point_code,
                "point_name": node.point_name, "family": node.family, "category": node.category,
                "updated_at": node.updated_at.isoformat(),
                "raw_detail_sha256": self._documentary_digest(detail)})
        if len(identities) != 1:
            return None
        return {"source": source, "id": row.pk, "movement_external_id": row.movement_external_id,
            "source_hash": row.source_hash, "raw_payload_sha256": self._documentary_digest(raw),
            "source_endpoint": row.source_endpoint, "sync_job_id": row.sync_job_id,
            "branch_id": row.branch_id, "branch_external_id": row.branch.external_id,
            "branch_name": row.branch.name, "erp_branch_id": row.erp_branch_id,
            "movement_at": row.movement_at.isoformat(), "item_code": row.item_code,
            "item_name": row.item_name, "unit": row.unit, "quantity": str(row.quantity),
            "classification": classification, "criterion": criterion, "nodes": corroborations,
            "rule": ({"id": rule.pk, "product_name": rule.product_name,
                      "normalized_name": rule.normalized_name, "classification": rule.classification,
                      "is_fixed": rule.is_fixed, "updated_at": rule.updated_at.isoformat()} if rule else None),
            "transactional_product_identity_verified": False, "execution_origin_verified": False}

    def _load_waste(
        self,
        *,
        month_start: date,
        month_end: date,
        finished_product_recipe_ids: set[int] | None = None,
    ):
        lower_bound, upper_bound = self._date_datetime_bounds(month_start, month_end)
        point_rows = list(
            PointWasteLine.objects.filter(
                movement_at__gte=lower_bound,
                movement_at__lt=upper_bound,
            )
            .select_related("branch", "sync_job")
            .only(
                "id",
                "receta_id",
                "quantity",
                "movement_at",
                "movement_external_id",
                "source_hash",
                "item_code",
                "item_name",
                "branch_id",
                "branch__external_id",
                "branch__name",
                "branch__erp_branch_id",
                "erp_branch_id",
                "sync_job_id",
                "insumo_id",
                "raw_payload", "unit", "unit_cost", "total_cost", "source_endpoint",
            )
            .order_by("id")
        )
        authority = self._validate_month_movement_job(
            family="waste",
            month_start=month_start,
            month_end=month_end,
            row_job_ids=[row.sync_job_id for row in point_rows],
        )
        if point_rows or authority["authoritative"]:
            excluded = [decision for row in point_rows
                        if (decision := self._documentary_commercial_exclusion(row, source="waste"))]
            excluded_ids = {decision["id"] for decision in excluded}
            finished_product_recipe_ids = finished_product_recipe_ids or set()
            matched = [
                row
                for row in point_rows
                if row.receta_id is not None
                and (row.insumo_id is None or row.receta_id in finished_product_recipe_ids)
            ]
            internal_input_rows_excluded = sum(
                row.receta_id is not None
                and row.insumo_id is not None
                and row.receta_id not in finished_product_recipe_ids
                for row in point_rows
            )
            unresolved = [
                MonthlyPointUnresolvedMovement(
                    source="point_waste",
                    movement_id=row.movement_external_id or str(row.id),
                    source_hash=row.source_hash,
                    item_code=row.item_code,
                    item_name=row.item_name,
                    quantity=Decimal(row.quantity),
                    issue=ISSUE_WASTE_UNRESOLVED,
                    branch_external_id=row.branch.external_id,
                    branch_name=row.branch.name,
                    movement_date=timezone.localtime(row.movement_at).date(),
                )
                for row in point_rows
                if row.receta_id is None and row.insumo_id is None and row.pk not in excluded_ids
            ]
            return self._aggregate_rows(matched, "quantity"), {
                "source": "PointWasteLine",
                "priority": "point_primary",
                "source_present": bool(point_rows) or bool(authority["authoritative"]),
                "rows_read": len(point_rows),
                "unresolved_rows": len(unresolved),
                "internal_input_rows_excluded": internal_input_rows_excluded,
                "excluded_documentary_rows": excluded,
                "excluded_documentary_quantity_by_unit": {"PZA": str(sum(
                    (Decimal(item["quantity"]) for item in excluded), ZERO))} if excluded else {},
                **authority,
            }, unresolved

        facts, facts_present, fact_unresolved, fact_rows_read = self._load_fact_values(
            month_start=month_start,
            month_end=month_end,
            field_name="merma",
            source="fact_waste",
        )
        if facts_present:
            return facts, {
                "source": "FactProduccionDiaria",
                "priority": "informative_fallback",
                "source_present": True,
                "rows_read": fact_rows_read,
                "unresolved_rows": len(fact_unresolved),
                "authoritative": False,
                **{key: value for key, value in authority.items() if key != "authoritative"},
            }, fact_unresolved

        monthly_waste_model = apps.get_model("control", "MermaMensualSucursal")
        monthly_rows = list(
            monthly_waste_model.objects.filter(periodo=month_start)
            .select_related("sucursal")
            .only(
                "id",
                "receta_id",
                "unidades_merma",
                "periodo",
                "nombre_producto",
                "sucursal_id",
                "sucursal__codigo",
                "sucursal__nombre",
            )
            .order_by("id")
        )
        matched = [row for row in monthly_rows if row.receta_id is not None]
        unresolved = [
            MonthlyPointUnresolvedMovement(
                source="monthly_waste",
                movement_id=str(row.id),
                item_code="",
                item_name=row.nombre_producto,
                quantity=Decimal(row.unidades_merma),
                issue=ISSUE_WASTE_UNRESOLVED,
                branch_external_id=row.sucursal.codigo if row.sucursal_id else "",
                branch_name=row.sucursal.nombre if row.sucursal_id else "",
                movement_date=row.periodo,
            )
            for row in monthly_rows
            if row.receta_id is None
        ]
        return self._aggregate_rows(matched, "unidades_merma"), {
            "source": "MermaMensualSucursal",
            "priority": "informative_monthly_fallback",
            "source_present": bool(monthly_rows),
            "rows_read": len(monthly_rows),
            "unresolved_rows": len(unresolved),
            "authoritative": False,
            **{key: value for key, value in authority.items() if key != "authoritative"},
        }, unresolved

    def _load_fact_values(self, *, month_start: date, month_end: date, field_name: str, source: str):
        fact_model = apps.get_model("reportes", "FactProduccionDiaria")
        rows = list(
            fact_model.objects.filter(fecha__gte=month_start, fecha__lte=month_end)
            .select_related("sucursal")
            .only(
                "id",
                "receta_id",
                "fecha",
                "sucursal_id",
                "sucursal__codigo",
                "sucursal__nombre",
                "metadata",
                field_name,
            )
            .order_by("id")
        )
        matched = [row for row in rows if row.receta_id is not None]
        unresolved = []
        has_unmapped_nonzero = False
        for row in rows:
            quantity = Decimal(getattr(row, field_name) or ZERO)
            if row.receta_id is not None or quantity == ZERO:
                continue
            has_unmapped_nonzero = True
            metadata = row.metadata or {}
            unresolved.append(
                MonthlyPointUnresolvedMovement(
                    source=source,
                    movement_id=str(row.id),
                    item_code=str(metadata.get("item_code") or metadata.get("codigo_point") or ""),
                    item_name=str(metadata.get("item_name") or metadata.get("nombre") or ""),
                    quantity=quantity,
                    issue=ISSUE_FACT_UNRESOLVED,
                    branch_external_id=row.sucursal.codigo if row.sucursal_id else "",
                    branch_name=row.sucursal.nombre if row.sucursal_id else "",
                    movement_date=row.fecha,
                )
            )
        return self._aggregate_rows(matched, field_name), bool(matched) or has_unmapped_nonzero, unresolved, len(rows)

    @staticmethod
    def _aggregate_rows(rows, field_name: str):
        values: dict[int, tuple[Decimal, int]] = {}
        for row in rows:
            quantity = Decimal(getattr(row, field_name) or ZERO)
            current, count = values.get(row.receta_id, (ZERO, 0))
            values[row.receta_id] = (current + quantity, count + 1)
        return values

    def _load_sales(
        self,
        *,
        month_start: date,
        month_end: date,
        refresh_official_sales: bool,
    ):
        source_mode = str(getattr(settings, "PRODUCT_MONTH_CLOSURE_SALES_SOURCE_MODE", "AUTO")).strip().upper() or "AUTO"
        if source_mode not in {"AUTO", "OFFICIAL_MONTHLY_REPORT", "BRIDGE_HISTORY"}:
            source_mode = "AUTO"

        if source_mode == "BRIDGE_HISTORY":
            return self._load_persisted_sales(
                month_start=month_start,
                month_end=month_end,
                include_daily=False,
                configured_source_mode=source_mode,
                fallback_chain=("FactProduccionDiaria", POINT_BRIDGE_SALES_SOURCE),
                remote_refresh_requested=refresh_official_sales,
            )

        if refresh_official_sales:
            try:
                values, meta, unresolved = self._load_official_sales(month_start=month_start, month_end=month_end)
                return values, self._sales_meta(
                    meta,
                    configured_source_mode=source_mode,
                    fallback_chain=(OFFICIAL_CATEGORY_REPORT_SOURCE,),
                    selection_reason="remote_monthly_report",
                    remote_refresh_requested=True,
                    authoritative=True,
                ), unresolved
            except Exception as exc:  # noqa: BLE001
                issue = getattr(exc, "issue", ISSUE_OFFICIAL_REPORT_INVALID)
                remote_unresolved = [
                    MonthlyPointUnresolvedMovement(
                        source="official_sales_report",
                        movement_id=f"{month_start:%Y-%m}",
                        item_code="",
                        item_name=str(exc),
                        quantity=ZERO,
                        issue=issue,
                        movement_date=month_start,
                    )
                ]
                values, meta, unresolved = self._load_persisted_sales(
                    month_start=month_start,
                    month_end=month_end,
                    include_daily=True,
                    configured_source_mode=source_mode,
                    fallback_chain=(OFFICIAL_CATEGORY_REPORT_SOURCE, OFFICIAL_POINT_DAILY_SOURCE, "FactProduccionDiaria", POINT_BRIDGE_SALES_SOURCE),
                    remote_refresh_requested=True,
                    selection_reason="remote_monthly_report_failed",
                    authoritative=False,
                )
                mutable_meta = dict(meta)
                mutable_meta.update(
                    {
                        "warnings": ["No se pudo usar el reporte oficial mensual; se uso una fuente persistida no autoritativa."],
                        "fallback_reason": str(exc),
                    }
                )
                return values, mutable_meta, remote_unresolved + unresolved

        values, meta, unresolved = self._load_persisted_sales(
            month_start=month_start,
            month_end=month_end,
            include_daily=True,
            configured_source_mode=source_mode,
            fallback_chain=(OFFICIAL_POINT_DAILY_SOURCE, "FactProduccionDiaria", POINT_BRIDGE_SALES_SOURCE),
            remote_refresh_requested=False,
        )
        if source_mode == "OFFICIAL_MONTHLY_REPORT":
            required = MonthlyPointUnresolvedMovement(
                source="official_sales_mode",
                movement_id=f"{month_start:%Y-%m}",
                item_code="",
                item_name="El modo OFFICIAL_MONTHLY_REPORT requiere refresh_official_sales=True.",
                quantity=ZERO,
                issue=ISSUE_OFFICIAL_SALES_REFRESH_REQUIRED,
                movement_date=month_start,
            )
            mutable_meta = dict(meta)
            mutable_meta.update(
                {
                    "authoritative": False,
                    "selection_reason": "official_monthly_refresh_required",
                    "warnings": ["La fuente persistida se muestra solo como referencia hasta refrescar el reporte oficial mensual."],
                }
            )
            return values, mutable_meta, [required] + unresolved
        return values, meta, unresolved

    def _load_persisted_sales(
        self,
        *,
        month_start: date,
        month_end: date,
        include_daily: bool,
        configured_source_mode: str,
        fallback_chain: tuple[str, ...],
        remote_refresh_requested: bool,
        selection_reason: str = "",
        authoritative: bool = True,
    ):
        daily_authority_unresolved: list[MonthlyPointUnresolvedMovement] = []
        if include_daily:
            daily, daily_unresolved, daily_rows_read, daily_rows, non_produced_sales = self._load_daily_sales(
                month_start=month_start,
                month_end=month_end,
            )
            daily_authoritative, daily_evidence, daily_authority_unresolved = self._validate_official_daily_sales_authority(
                month_start=month_start,
                month_end=month_end,
                official_daily_row_count=daily_rows_read,
                daily_rows=daily_rows,
            )
            if daily_rows_read or daily_authoritative:
                if daily_authoritative and daily_evidence.get("materialized_bridge_reconciled"):
                    bridge_rows = list(
                        VentaHistorica.objects.filter(
                            fecha__gte=month_start,
                            fecha__lte=month_end,
                            fuente=POINT_BRIDGE_SALES_SOURCE,
                            receta__isnull=False,
                        ).only("receta_id", "cantidad")
                    )
                    daily = self._aggregate_rows(bridge_rows, "cantidad")
                return daily, self._sales_meta(
                    {
                        "source": OFFICIAL_POINT_DAILY_SOURCE,
                        "mode": "official_point_daily_sales",
                        "source_present": True,
                        "row_count": daily_rows_read,
                        "unresolved_rows": len(daily_unresolved),
                        "excluded_non_produced_sales": non_produced_sales,
                        **daily_evidence,
                    },
                    configured_source_mode=configured_source_mode,
                    fallback_chain=fallback_chain,
                    selection_reason=selection_reason or "persisted_official_daily_sales",
                    remote_refresh_requested=remote_refresh_requested,
                    authoritative=authoritative and daily_authoritative,
                ), daily_unresolved + daily_authority_unresolved

        daily_authority_issues = tuple(
            dict.fromkeys(item.issue for item in daily_authority_unresolved)
        )

        facts, facts_present, fact_unresolved, fact_rows_read = self._load_fact_values(
            month_start=month_start,
            month_end=month_end,
            field_name="vendido",
            source="fact_sales",
        )
        if facts_present:
            fact_review = MonthlyPointUnresolvedMovement(
                source="sales_authority",
                movement_id=f"{month_start:%Y-%m}",
                item_code="",
                item_name="FactProduccionDiaria es referencia operativa y no prueba ventas Point.",
                quantity=ZERO,
                issue=ISSUE_SALES_SOURCE_REQUIRES_REVIEW,
                movement_date=month_start,
            )
            return facts, self._sales_meta(
                {
                    "source": "FactProduccionDiaria",
                    "mode": "production_facts",
                    "source_present": True,
                    "row_count": fact_rows_read,
                    "unresolved_rows": len(fact_unresolved),
                    "authority_issues": tuple(
                        dict.fromkeys(
                            (*daily_authority_issues, ISSUE_SALES_SOURCE_REQUIRES_REVIEW)
                        )
                    ),
                },
                configured_source_mode=configured_source_mode,
                fallback_chain=fallback_chain,
                selection_reason=selection_reason or "persisted_production_facts",
                remote_refresh_requested=remote_refresh_requested,
                authoritative=False,
            ), daily_authority_unresolved + [fact_review] + fact_unresolved

        rows = list(
            VentaHistorica.objects.filter(
            fecha__gte=month_start,
            fecha__lte=month_end,
            fuente=POINT_BRIDGE_SALES_SOURCE,
            )
            .select_related("sucursal")
            .only("id", "receta_id", "sucursal_id", "sucursal__codigo", "sucursal__nombre", "fecha", "cantidad")
            .order_by("id")
        )
        matched_rows = [row for row in rows if row.receta_id is not None]
        unresolved = [
            MonthlyPointUnresolvedMovement(
                source="bridge_sales",
                movement_id=str(row.id),
                item_code="",
                item_name="VentaHistorica POINT_BRIDGE_SALES sin receta homologada.",
                quantity=Decimal(row.cantidad),
                issue=ISSUE_BRIDGE_UNRESOLVED,
                branch_external_id=row.sucursal.codigo if row.sucursal_id else "",
                branch_name=row.sucursal.nombre if row.sucursal_id else "",
                movement_date=row.fecha,
            )
            for row in rows
            if row.receta_id is None
        ]
        values = self._aggregate_rows(matched_rows, "cantidad")
        bridge_review = MonthlyPointUnresolvedMovement(
            source="sales_authority",
            movement_id=f"{month_start:%Y-%m}",
            item_code="",
            item_name="VentaHistorica POINT_BRIDGE_SALES requiere revisión manual antes de cierre.",
            quantity=ZERO,
            issue=ISSUE_SALES_SOURCE_REQUIRES_REVIEW,
            movement_date=month_start,
        )
        bridge_present = bool(rows)
        bridge_authority_issues = tuple(
            dict.fromkeys(
                (
                    *daily_authority_issues,
                    *(
                        (ISSUE_SALES_SOURCE_REQUIRES_REVIEW,)
                        if bridge_present
                        else ()
                    ),
                    *(item.issue for item in unresolved),
                )
            )
        )
        return values, self._sales_meta(
            {
                "source": POINT_BRIDGE_SALES_SOURCE,
                "mode": "bridge_history",
                "source_present": bridge_present,
                "row_count": len(matched_rows),
                "raw_row_count": len(rows),
                "unresolved_rows": len(unresolved),
                "authority_issues": bridge_authority_issues,
            },
            configured_source_mode=configured_source_mode,
            fallback_chain=fallback_chain,
            selection_reason=(selection_reason or "bridge_history_requires_manual_review") if bridge_present else "no_persisted_sales",
            remote_refresh_requested=remote_refresh_requested,
            authoritative=False,
        ), daily_authority_unresolved + ([bridge_review] if bridge_present else []) + unresolved

    @staticmethod
    def _expected_official_sales_branch_days(*, month_start: date, month_end: date) -> set[tuple[str, date]]:
        excluded = {
            item.strip().lower()
            for item in load_point_bridge_settings().sales_excluded_branches
            if item
        }
        branches = [
            branch
            for branch in PointSalesBranchIndicatorService.canonical_branches()
            if branch.name.strip().lower() not in excluded
        ]
        expected: set[tuple[str, date]] = set()
        for sale_date in iter_business_dates(month_start, month_end):
            for branch in branches:
                if branch.erp_branch_id and not branch.erp_branch.esta_operativa(sale_date):
                    continue
                expected.add((branch.external_id, sale_date))
        return expected

    @staticmethod
    def _official_sales_job_is_unrestricted(job: PointSyncJob, *, month_start: date, month_end: date) -> bool:
        parameters = dict(job.parameters or {})
        return (
            MonthlyPointProductBalanceService._official_sales_job_has_month_contract(
                job, month_start=month_start, month_end=month_end
            )
            and not str(parameters.get("branch_filter") or "").strip()
            and not parameters.get("excluded_ranges")
            and parameters.get("max_days") is None
            and [str(scope) for scope in (parameters.get("credito_scopes") or [])] == ["null"]
        )

    @staticmethod
    def _official_sales_job_has_month_contract(job: PointSyncJob, *, month_start: date, month_end: date) -> bool:
        parameters = dict(job.parameters or {})
        return (
            job.job_type == PointSyncJob.JOB_TYPE_SALES
            and parameters.get("source") == "POINT_OFFICIAL_REPORT"
            and str(parameters.get("start_date") or "") == month_start.isoformat()
            and str(parameters.get("end_date") or "") == month_end.isoformat()
        )

    def _validate_official_daily_sales_authority(
        self,
        *,
        month_start: date,
        month_end: date,
        official_daily_row_count: int,
        daily_rows: list[Any],
    ) -> tuple[bool, dict[str, object], list[MonthlyPointUnresolvedMovement]]:
        legacy_daily_row_count = legacy_point_sales_row_count_for_range(
            start_date=month_start,
            end_date=month_end,
        )
        bridge_rows = list(
            VentaHistorica.objects.filter(
            fecha__gte=month_start,
            fecha__lte=month_end,
            fuente=POINT_BRIDGE_SALES_SOURCE,
            )
            .only("id", "receta_id", "sucursal_id", "fecha", "cantidad")
            .order_by("id")
        )
        legacy_bridge_row_count = len(bridge_rows)
        selected_row_job_ids = tuple(sorted({row.sync_job_id for row in daily_rows if row.sync_job_id is not None}))
        if selected_row_job_ids:
            jobs_by_id = PointSyncJob.objects.filter(id__in=selected_row_job_ids).only(
                "id", "job_type", "status", "parameters", "result_summary"
            ).in_bulk()
        else:
            zero_candidates = list(
                PointSyncJob.objects.filter(
                    job_type=PointSyncJob.JOB_TYPE_SALES,
                    parameters__source="POINT_OFFICIAL_REPORT",
                    parameters__start_date=month_start.isoformat(),
                    parameters__end_date=month_end.isoformat(),
                )
                .only("id", "job_type", "status", "parameters", "result_summary")
                .order_by("-started_at", "-id")
            )
            zero_job = next(
                (
                    candidate
                    for candidate in zero_candidates
                    if self._official_sales_job_is_unrestricted(
                        candidate,
                        month_start=month_start,
                        month_end=month_end,
                    )
                ),
                zero_candidates[0] if zero_candidates else None,
            )
            jobs_by_id = {zero_job.id: zero_job} if zero_job is not None else {}
            if zero_job is not None:
                selected_row_job_ids = (zero_job.id,)
        rejected_provenance: list[dict[str, object]] = []
        issues: list[str] = []
        expected_branch_days = self._expected_official_sales_branch_days(
            month_start=month_start,
            month_end=month_end,
        )
        if not expected_branch_days:
            issues.append(ISSUE_SALES_SYNC_COVERAGE_UNPROVEN)
            rejected_provenance.append(
                {"reason": "expected_branch_day_catalog_empty"}
            )
        log_contexts = PointExtractionLog.objects.filter(sync_job_id__in=selected_row_job_ids).values_list(
            "sync_job_id", "level", "message", "context"
        )
        logged_branch_days_by_job: dict[int, set[tuple[str, date]]] = {}
        no_aplica_branch_days_by_job: dict[int, set[tuple[str, date]]] = {}
        logged_row_counts_by_job: dict[int, dict[tuple[str, date], int]] = {}
        for job_id, level, message, context in log_contexts:
            context = context or {}
            branch_external_id = str(context.get("branch_external_id") or "").strip()
            sale_date_text = str(context.get("sale_date") or "").strip()
            if not branch_external_id or not sale_date_text:
                continue
            try:
                logged_date = date.fromisoformat(sale_date_text)
            except ValueError:
                continue
            branch_day = (branch_external_id, logged_date)
            if (
                level == PointExtractionLog.LEVEL_INFO
                and context.get("status") == "NO_APLICA_POR_APERTURA"
                and message == f"Backfill oficial no aplica por apertura para {branch_external_id} {logged_date.isoformat()}."
            ):
                no_aplica_branch_days_by_job.setdefault(job_id, set()).add(branch_day)
                continue
            if (
                level == PointExtractionLog.LEVEL_INFO
                and message == f"Backfill oficial {branch_external_id} {logged_date.isoformat()}"
            ):
                logged_branch_days_by_job.setdefault(job_id, set()).add(branch_day)
                try:
                    imported_rows = int(context.get("rows_imported"))
                except (TypeError, ValueError):
                    imported_rows = -1
                logged_row_counts_by_job.setdefault(job_id, {})[branch_day] = imported_rows
        if any(row.sync_job_id is None for row in daily_rows):
            issues.append(ISSUE_SALES_SYNC_JOB_MISSING)
            rejected_provenance.append({"job_id": None, "reason": "missing_sync_job"})
        selected_jobs = [jobs_by_id[job_id] for job_id in selected_row_job_ids if job_id in jobs_by_id]
        job = selected_jobs[0] if len(selected_jobs) == 1 else None
        if not selected_jobs or len(selected_jobs) != len(selected_row_job_ids):
            issues.append(ISSUE_SALES_SYNC_JOB_MISSING)
            rejected_provenance.append(
                {
                    "job_ids": selected_row_job_ids,
                    "reason": "unavailable_sync_job" if selected_row_job_ids else "missing_month_job",
                }
            )
        covered_branch_days: set[tuple[str, date]] = set()
        summary_branch_days_total = 0
        no_aplica_branch_days: set[tuple[str, date]] = set()
        for selected_job in selected_jobs:
            parameters = dict(selected_job.parameters or {})
            try:
                job_start = date.fromisoformat(str(parameters.get("start_date") or ""))
                job_end = date.fromisoformat(str(parameters.get("end_date") or ""))
            except ValueError:
                job_start = None
                job_end = None
            contract_valid = bool(
                selected_job.job_type == PointSyncJob.JOB_TYPE_SALES
                and parameters.get("source") == "POINT_OFFICIAL_REPORT"
                and job_start is not None
                and job_end is not None
                and job_start <= job_end
                and job_start <= month_end
                and job_end >= month_start
            )
            if not contract_valid:
                issues.append(ISSUE_SALES_SYNC_JOB_MISSING)
                rejected_provenance.append({"job_id": selected_job.id, "reason": "job_contract_mismatch"})
                continue

            job_day_count = (job_end - job_start).days + 1
            max_days = parameters.get("max_days")
            try:
                max_days_valid = max_days is None or int(max_days) >= job_day_count
            except (TypeError, ValueError):
                max_days_valid = False
            unrestricted = bool(
                not str(parameters.get("branch_filter") or "").strip()
                and not parameters.get("excluded_ranges")
                and max_days_valid
                and [str(scope) for scope in (parameters.get("credito_scopes") or [])] == ["null"]
            )
            if not unrestricted:
                issues.append(ISSUE_SALES_SYNC_JOB_RESTRICTED)
                rejected_provenance.append({"job_id": selected_job.id, "reason": "job_contract_restricted_or_mismatched"})
                continue
            if selected_job.status == PointSyncJob.STATUS_PARTIAL:
                issues.append(ISSUE_SALES_SYNC_JOB_PARTIAL)
                rejected_provenance.append({"job_id": selected_job.id, "reason": "job_partial"})
                continue
            if selected_job.status != PointSyncJob.STATUS_SUCCESS:
                issues.append(ISSUE_SALES_SYNC_JOB_FAILED)
                rejected_provenance.append({"job_id": selected_job.id, "reason": "job_not_successful"})
                continue

            expected_for_job = {
                branch_day for branch_day in expected_branch_days if job_start <= branch_day[1] <= job_end
            }
            covered_branch_days.update(expected_for_job)
            logged_branch_days = logged_branch_days_by_job.get(selected_job.id, set())
            logged_month_branch_days = logged_branch_days & expected_branch_days
            summary = dict(selected_job.result_summary or {})
            summary_branch_days = int(summary.get("branch_days_processed") or 0)
            summary_branch_days_total += len(logged_month_branch_days)
            failed_branch_days = int(summary.get("failed_branch_days") or 0)
            no_aplica_branch_days.update(no_aplica_branch_days_by_job.get(selected_job.id, set()))
            if (
                failed_branch_days
                or summary_branch_days != len(logged_branch_days)
                or logged_month_branch_days != expected_for_job
            ):
                issues.append(ISSUE_SALES_SYNC_COVERAGE_UNPROVEN)
                rejected_provenance.append(
                    {
                        "job_id": selected_job.id,
                        "reason": "coverage_manifest_incomplete",
                        "expected_branch_days": len(expected_for_job),
                        "logged_branch_days": len(logged_month_branch_days),
                        "summary_branch_days": summary_branch_days,
                        "failed_branch_days": failed_branch_days,
                    }
                )
            rows_imported_raw = summary.get("rows_imported")
            try:
                rows_imported = int(rows_imported_raw)
            except (TypeError, ValueError):
                rows_imported = None
            persisted_rows_for_job = sum(row.sync_job_id == selected_job.id for row in daily_rows)
            logged_writer_counts = tuple(logged_row_counts_by_job.get(selected_job.id, {}).values())
            writer_summary_proven = bool(logged_writer_counts) and all(count >= 0 for count in logged_writer_counts)
            logged_writer_total = sum(logged_writer_counts) if writer_summary_proven else None
            if rows_imported is None or (
                rows_imported != persisted_rows_for_job and rows_imported != logged_writer_total
            ):
                issues.append(ISSUE_SALES_SYNC_COVERAGE_UNPROVEN)
                rejected_provenance.append(
                    {
                        "job_id": selected_job.id,
                        "reason": "writer_row_count_missing_or_mismatch",
                        "summary_rows_imported": rows_imported_raw,
                        "persisted_rows": persisted_rows_for_job,
                    }
                )
        latest_job_by_branch_day: dict[tuple[str, date], int] = {}
        for selected_job in selected_jobs:
            for branch_day in logged_branch_days_by_job.get(selected_job.id, set()) & expected_branch_days:
                latest_job_by_branch_day[branch_day] = max(
                    selected_job.id,
                    latest_job_by_branch_day.get(branch_day, selected_job.id),
                )
        stale_linked_rows = []
        current_counts_by_branch_day: dict[tuple[str, date], int] = {}
        for row in daily_rows:
            branch_day = (str(row.branch.external_id), row.sale_date)
            current_counts_by_branch_day[branch_day] = current_counts_by_branch_day.get(branch_day, 0) + 1
            if latest_job_by_branch_day.get(branch_day) != row.sync_job_id:
                stale_linked_rows.append(row.id)
        winning_counts_verified = bool(expected_branch_days) and all(
            logged_row_counts_by_job.get(latest_job_by_branch_day.get(branch_day), {}).get(branch_day, -1)
            == current_counts_by_branch_day.get(branch_day, 0)
            for branch_day in expected_branch_days
        )
        if stale_linked_rows:
            issues.append(ISSUE_SALES_SYNC_JOB_MIXED)
            rejected_provenance.append(
                {"reason": "rows_not_linked_to_latest_covering_job", "row_ids": tuple(stale_linked_rows[:50])}
            )
        if selected_jobs and not winning_counts_verified:
            # Older non-overlapping jobs can still prove their own rows through
            # the writer summary. Rolling jobs require exact per-branch/day
            # counts because later jobs replace rows written by earlier runs.
            overlaps = sum(len(days) for days in logged_branch_days_by_job.values()) > len(
                set().union(*logged_branch_days_by_job.values()) if logged_branch_days_by_job else set()
            )
            if overlaps:
                issues.append(ISSUE_SALES_SYNC_COVERAGE_UNPROVEN)
                rejected_provenance.append({"reason": "rolling_writer_counts_unproven"})
        if selected_jobs and covered_branch_days != expected_branch_days:
            issues.append(ISSUE_SALES_SYNC_COVERAGE_UNPROVEN)
            rejected_provenance.append(
                {
                    "job_ids": selected_row_job_ids,
                    "reason": "composed_coverage_incomplete",
                    "expected_branch_days": len(expected_branch_days),
                    "covered_branch_days": len(covered_branch_days),
                }
            )
        materialized_bridge_reconciled = False
        authoritative_overlay_count = 0
        bridge_unresolved_count = sum(row.receta_id is None for row in bridge_rows)
        if bridge_unresolved_count:
            issues.append(ISSUE_BRIDGE_UNRESOLVED)
            rejected_provenance.append({"reason": "bridge_rows_without_recipe", "count": bridge_unresolved_count})
        elif bridge_rows:
            authoritative_rows = list(VentaAutoritativaPoint.objects.filter(
                sale_date__gte=month_start, sale_date__lte=month_end,
                branch__isnull=False, product__isnull=False,
            ).only("product_id", "branch_id", "sale_date", "quantity").order_by("id"))
            mirror_recipe_ids = {row.receta_id for row in daily_rows if row.receta_id is not None}
            mirror_recipe_ids.update(row.receta_id for row in bridge_rows)
            mirror_recipe_ids.update(row.product_id for row in authoritative_rows)
            # The recipe mirror intentionally omits non-recipe merchandise.
            # Keep those sales in Point, but compare only the mirror's domain.
            excluded_mirror_ids = {
                recipe.id for recipe in Receta.objects.filter(id__in=mirror_recipe_ids).only("id", "nombre", "codigo_point", "categoria")
                if self.matcher.is_non_recipe_sale_row({
                    "name": recipe.nombre, "sku": recipe.codigo_point, "category": recipe.categoria,
                })
            }
            excluded_mirror_ids.update(Receta.objects.filter(
                inventory_consumption_filter(name_field="nombre", code_field="codigo_point")
            ).values_list("id", flat=True))
            daily_totals: dict[tuple[int, int | None, date], Decimal] = {}
            for row in daily_rows:
                if row.receta_id is None or row.receta_id in excluded_mirror_ids:
                    continue
                key = (row.receta_id, getattr(row.branch, "erp_branch_id", None), row.sale_date)
                daily_totals[key] = daily_totals.get(key, ZERO) + Decimal(row.quantity)
            for row in authoritative_rows:
                if row.product_id in excluded_mirror_ids:
                    continue
                key = (row.product_id, row.branch_id, row.sale_date)
                daily_totals[key] = Decimal(row.quantity)
                authoritative_overlay_count += 1
            bridge_totals: dict[tuple[int, int | None, date], Decimal] = {}
            for row in bridge_rows:
                if row.receta_id in excluded_mirror_ids:
                    continue
                key = (row.receta_id, row.sucursal_id, row.fecha)
                bridge_totals[key] = bridge_totals.get(key, ZERO) + Decimal(row.cantidad)
            materialized_bridge_reconciled = (
                {key: value for key, value in daily_totals.items() if value != ZERO}
                == {key: value for key, value in bridge_totals.items() if value != ZERO}
            )
            if not materialized_bridge_reconciled:
                issues.append(ISSUE_SALES_SOURCE_MIXED)
                rejected_provenance.append({"reason": "bridge_rows_diverge_from_selected_daily_sales"})
        if legacy_daily_row_count or legacy_bridge_row_count:
            if legacy_daily_row_count:
                issues.append(ISSUE_SALES_SOURCE_MIXED)
                rejected_provenance.append({"reason": "legacy_daily_sales_present", "count": legacy_daily_row_count})
        unresolved = [
            MonthlyPointUnresolvedMovement(
                source="sales_authority",
                movement_id=",".join(str(job_id) for job_id in selected_row_job_ids) or f"{month_start:%Y-%m}",
                item_code="",
                item_name="La evidencia persistida de ventas Point requiere revisión.",
                quantity=ZERO,
                issue=issue,
                movement_date=month_start,
            )
            for issue in issues
        ]
        return not issues, {
            "job_id": job.id if job is not None and not rejected_provenance else None,
            "job_ids": selected_row_job_ids if not rejected_provenance else (),
            "job_status": job.status if job is not None else ("COMPOSED" if selected_jobs else ""),
            "job_coverage_start": month_start,
            "job_coverage_end": month_end,
            "official_daily_row_count": official_daily_row_count,
            "legacy_daily_row_count": legacy_daily_row_count,
            "legacy_bridge_row_count": legacy_bridge_row_count,
            "selected_row_job_ids": selected_row_job_ids,
            "coverage_expected_branch_days": len(expected_branch_days),
            "coverage_logged_branch_days": len(
                (set().union(*logged_branch_days_by_job.values()) & expected_branch_days)
                if logged_branch_days_by_job else set()
            ),
            "coverage_summary_branch_days": summary_branch_days_total,
            "coverage_no_aplica_branch_days": tuple(
                sorted(
                    f"{branch_external_id}:{sale_date.isoformat()}"
                    for branch_external_id, sale_date in (no_aplica_branch_days & expected_branch_days)
                )
            ),
            "coverage_missing_branch_days": tuple(
                sorted(
                    f"{branch_external_id}:{sale_date.isoformat()}"
                    for branch_external_id, sale_date in (
                        expected_branch_days - (
                            set().union(*logged_branch_days_by_job.values()) if logged_branch_days_by_job else set()
                        )
                    )
                )
            ),
            "materialized_bridge_reconciled": materialized_bridge_reconciled,
            "authoritative_overlay_row_count": authoritative_overlay_count,
            "bridge_unresolved_row_count": bridge_unresolved_count,
            "authority_issues": tuple(dict.fromkeys(issues)),
            "rejected_provenance": tuple(rejected_provenance),
        }, unresolved

    @staticmethod
    def _sales_meta(
        meta: Mapping[str, object],
        *,
        configured_source_mode: str,
        fallback_chain: tuple[str, ...],
        selection_reason: str,
        remote_refresh_requested: bool,
        authoritative: bool,
    ) -> dict[str, object]:
        return {
            **meta,
            "configured_source_mode": configured_source_mode,
            "selected_source": meta.get("mode", ""),
            "fallback_chain_attempted": fallback_chain,
            "selection_reason": selection_reason,
            "remote_refresh_requested": remote_refresh_requested,
            "authoritative": authoritative,
        }

    def _load_official_sales(self, *, month_start: date, month_end: date):
        report = self.official_sales_report_service.fetch_report(
            start_date=month_start,
            end_date=month_end,
            branch_external_id=None,
            branch_display_name=None,
            credito=None,
        )
        parsed = self.official_sales_report_service.parse_report(report_path=report.report_path)
        if not hasattr(parsed, "rows") or not isinstance(parsed.rows, list):
            raise _OfficialSalesReportError(
                ISSUE_OFFICIAL_REPORT_INVALID,
                "El reporte oficial mensual no contiene una estructura de filas valida.",
            )
        if not parsed.rows:
            raise _OfficialSalesReportError(
                ISSUE_OFFICIAL_REPORT_EMPTY,
                "El reporte oficial mensual no contiene filas y no puede asumirse como venta cero.",
            )
        values: dict[int, tuple[Decimal, int]] = {}
        unresolved: list[MonthlyPointUnresolvedMovement] = []
        for index, source_row in enumerate(parsed.rows, start=1):
            if not isinstance(source_row, Mapping):
                raise _OfficialSalesReportError(
                    ISSUE_OFFICIAL_REPORT_INVALID,
                    f"La fila oficial {index} no tiene estructura valida.",
                )
            code = str(source_row.get("Codigo") or "").strip()
            name = str(source_row.get("Nombre") or "").strip()
            quantity = Decimal(str(source_row.get("Cantidad") or ZERO))
            receta = self._match_recipe(code=code, name=name)
            if receta is None:
                unresolved.append(
                    MonthlyPointUnresolvedMovement(
                        source="official_sales",
                        movement_id=f"official-row-{index}",
                        item_code=code,
                        item_name=name,
                        quantity=quantity,
                        issue=ISSUE_SALE_UNRESOLVED,
                    )
                )
                continue
            current, count = values.get(receta.id, (ZERO, 0))
            values[receta.id] = (current + quantity, count + 1)
        return values, {
            "source": OFFICIAL_CATEGORY_REPORT_SOURCE,
            "mode": "official_monthly_report",
            "report_path": report.report_path,
            "request_url": report.request_url,
            "row_count": len(parsed.rows),
            "source_present": True,
            "remote_refresh_requested": True,
            "unresolved_rows": len(unresolved),
            "summary": {key: str(value) for key, value in parsed.summary.items()},
        }, unresolved

    def _load_daily_sales(self, *, month_start: date, month_end: date):
        rows = list(
            official_point_sales_rows_for_range(start_date=month_start, end_date=month_end)
            .select_related("product", "branch")
            .only(
                "id",
                "receta_id",
                "quantity",
                "sale_date",
                "product_id",
                "product__sku",
                "product__name",
                "product__category",
                "branch_id",
                "branch__external_id",
                "branch__name",
                "branch__erp_branch_id",
                "sync_job_id",
                "source_endpoint", "raw_payload", "net_amount",
            )
            .order_by("id")
        )
        values: dict[int, tuple[Decimal, int]] = {}
        unresolved: list[MonthlyPointUnresolvedMovement] = []
        non_produced_sales = []
        for row in rows:
            receta_id = row.receta_id
            raw = row.raw_payload
            if (receta_id is None and row.source_endpoint == "/Report/PrintReportes?idreporte=3"
                    and isinstance(raw, dict) and raw.get("source") == "POINT_OFFICIAL_REPORT"
                    and isinstance(raw.get("sku"), str) and raw["sku"]
                    and raw["sku"] == row.product.sku
                    and isinstance(raw.get("name"), str)
                    and raw["name"] == row.product.name
                    and raw["name"].startswith("CAKE TOPPER ")
                    and raw.get("category") == row.product.category == "Cake Topper"
                    and row.quantity > ZERO):
                non_produced_sales.append({"id": row.pk, "classification": "ACCESORIO_COMPRADO",
                    "criterion": "APPROVED_CAKE_TOPPER_EXACT_COMMERCIAL_SALE_V1",
                    "source": row.source_endpoint, "raw_sha256": self._documentary_digest(raw),
                    "branch_id": row.branch_id, "product_id": row.product_id,
                    "sale_date": row.sale_date.isoformat(), "sku": raw["sku"], "name": raw["name"],
                    "quantity": str(row.quantity), "net_amount": str(row.net_amount),
                    "transactional_product_identity_verified": False,
                    "physical_inventory_verified": False})
                continue
            if receta_id is None:
                receta = self._match_recipe(code=row.product.sku, name=row.product.name)
                receta_id = receta.id if receta is not None else None
            if receta_id is not None:
                current, count = values.get(receta_id, (ZERO, 0))
                values[receta_id] = (current + Decimal(row.quantity), count + 1)
                continue
            payload = {
                "sku": row.product.sku,
                "name": row.product.name,
                "category": row.product.category,
            }
            if self.matcher.is_non_recipe_sale_row(payload):
                continue
            unresolved.append(
                MonthlyPointUnresolvedMovement(
                    source="official_daily_sales",
                    movement_id=str(row.id),
                    item_code=row.product.sku,
                    item_name=row.product.name,
                    quantity=Decimal(row.quantity),
                    issue=ISSUE_DAILY_SALE_UNRESOLVED,
                    branch_external_id=row.branch.external_id,
                    branch_name=row.branch.name,
                    movement_date=row.sale_date,
                )
            )
        return values, unresolved, len(rows), rows, non_produced_sales

    def _load_stock_conversion_exits(self, *, month_start: date, month_end: date):
        """Read actual Point type-22 exits; AGG destinations have no paired source FK."""
        lower, upper = self._date_datetime_bounds(month_start, month_end)
        complete_month = month_end.day == monthrange(month_start.year, month_start.month)[1]
        candidates = PointProductHistoryRow.objects.filter(
            movement_at__gte=lower, movement_at__lt=upper + timedelta(hours=7),
            movement_type__icontains="CONVERS",
            import_record__raw_metadata__source="POINT_STOCK_HISTORY_API",
        ).select_related("import_record__point_branch", "import_record__point_product").order_by(
            "import_record_id", "row_number")
        grouped, valid_instants = {}, set()
        for row in candidates:
            if row.cancelled or AuditStockHistoryService._category(row.movement_type, row.quantity) != "conversion_out":
                continue
            try:
                if not lower <= point_stock_history_instant(row.raw_payload) < upper:
                    continue
                valid_instants.add(row.pk)
            except (HistoricalInventoryCaptureError, TypeError, ValueError):
                pass  # The reconciliation below must fail closed on this original.
            grouped.setdefault(row.import_record_id, []).append(row)
        records = {rows[0].import_record.pk: rows[0].import_record for rows in grouped.values()}
        pair_imports = {}
        for record in records.values():
            pair = (record.point_branch_id, record.point_product_id)
            pair_imports[pair] = pair_imports.get(pair, 0) + 1
        eligible = [record for record in records.values() if record.point_branch_id and record.point_product_id]
        reconciliations = AuditStockHistoryService().reconcile_many(
            [SimpleNamespace(branch=record.point_branch, product=record.point_product) for record in eligible],
            month_start, include_zero_difference=True,
        )
        result, unresolved, evidence, outside_recipe = {}, [], [], []
        branches = set()
        for record in records.values():
            product, branch = record.point_product, record.point_branch
            selected = grouped[record.pk]
            reconciliation = reconciliations.get((branch.pk, product.pk)) if product and branch else None
            if reconciliation is None:
                unresolved.append(MonthlyPointUnresolvedMovement(
                    source="conversion_source_stock", movement_id=str(record.pk),
                    source_hash=record.file_hash, item_code=product.sku if product else "",
                    item_name=product.name if product else "",
                    quantity=sum((abs(row.quantity) for row in selected), ZERO),
                    issue=ISSUE_CONVERSION_STOCK_HISTORY_INCOMPLETE,
                    branch_external_id=branch.external_id if branch else "",
                    branch_name=branch.name if branch else "", movement_date=month_start,
                ))
                continue
            recipe = self.identity_service.resolve_recipe(point_code=product.sku, point_name=product.name)
            if recipe is not None and normalizar_nombre(recipe.nombre) != normalizar_nombre(product.name):
                if not RecetaCodigoPointAlias.objects.filter(
                    receta=recipe, activo=True, codigo_point__iexact=product.sku,
                    nombre_point__iexact=product.name,
                ).exists():
                    recipe = None
            movement_ids = tuple(sorted(row.row_number for row in selected))
            accepted_ids = tuple(sorted((reconciliation.movement_ids_by_category or {}).get("conversion_out", ())))
            quantity = sum((abs(row.quantity) for row in selected), ZERO)
            raw_valid = (pair_imports[(branch.pk, product.pk)] == 1
                and all(row.pk in valid_instants for row in selected)
                and set(movement_ids) <= set(accepted_ids)
                and (not complete_month or movement_ids == accepted_ids)
                and (not complete_month or quantity == reconciliation.conversion_out)
                and not reconciliation.unknown_movement_ids
                and all(not row.cancelled and isinstance(row.raw_payload, dict)
                        and str(row.raw_payload.get("FK_Movimiento")) == str(row.row_number)
                        and ("isInsumo" not in row.raw_payload or row.raw_payload["isInsumo"] is False
                             or isinstance(row.raw_payload["isInsumo"], str)
                             and row.raw_payload["isInsumo"].casefold() == "false")
                        and all(str(row.raw_payload[field]) == product.external_id
                                for field in ("FK_Producto", "PK_Producto", "FK_articulo", "FK_Articulo")
                                if field in row.raw_payload)
                        and all(str(row.raw_payload[field]) == branch.external_id
                                for field in ("FK_Sucursal", "PK_Sucursal") if field in row.raw_payload)
                        and _original_stock_delta_matches(row.raw_payload, direction=-1)
                        for row in selected))
            fact = {"import_id": record.pk, "branch_id": branch.pk,
                "branch_external_id": branch.external_id, "product_id": product.pk,
                "product_external_id": product.external_id, "recipe_id": recipe.pk if recipe else None,
                "movement_ids": movement_ids, "quantity": str(quantity),
                "canonical_raw_sha256": self._documentary_digest(
                    [(row.row_number, row.raw_payload) for row in sorted(selected, key=lambda item: item.row_number)]),
                "import_metadata_sha256": self._documentary_digest(record.raw_metadata),
                "coverage_status": reconciliation.coverage_status,
                "documentary_chain_verified": (reconciliation.documentary_opening is not None
                                                 and reconciliation.documentary_closing is not None),
                "original_batch_verified": reconciliation.original_batch_evidence is not None,
                "raw_valid": raw_valid}
            evidence.append(fact)
            if recipe is None:
                outside_recipe.append(fact)
                continue
            if raw_valid and branch.erp_branch_id:
                branches.add((branch.erp_branch_id, normalizar_nombre(branch.name)))
                balance = result.setdefault(recipe.pk, _MutableBalanceRow())
                balance.add("conversion_out", quantity,
                            count_name="conversion_out_rows")
                balance.counts["conversion_out_rows"] += len(selected) - 1
                balance.record_origin(ORIGIN_POINT)
            if not raw_valid or complete_month and (reconciliation.coverage_status != "COMPLETE"
                    or reconciliation.documentary_opening is None or reconciliation.documentary_closing is None):
                unresolved.append(MonthlyPointUnresolvedMovement(
                    source="conversion_source_stock", movement_id=str(record.pk),
                    source_hash=record.file_hash, item_code=product.sku,
                    item_name=product.name, quantity=quantity,
                    issue=ISSUE_CONVERSION_STOCK_HISTORY_INCOMPLETE,
                    branch_external_id=branch.external_id, branch_name=branch.name,
                    movement_date=month_start,
                ))
        return result, unresolved, branches, evidence, outside_recipe

    def _load_conversions(self, *, month_start: date, month_end: date | None = None):
        if month_end is None:
            lower_bound, upper_bound = self._month_datetime_bounds(month_start)
            month_end = (upper_bound - timedelta(days=1)).date()
        else:
            lower_bound, upper_bound = self._date_datetime_bounds(month_start, month_end)
        all_conversions = list(
            PointConversionLine.objects.filter(movement_at__gte=lower_bound, movement_at__lt=upper_bound)
            .select_related("branch")
            .only(
                "id",
                "receta_id",
                "movement_external_id",
                "source_hash",
                "movement_at",
                "item_code",
                "item_name",
                "quantity",
                "source_item_code",
                "source_item_name",
                "sync_job_id",
                "branch_id", "branch__name", "branch__external_id", "branch__erp_branch_id",
                "erp_branch_id", "raw_payload", "unit", "total_cost", "source_endpoint",
            )
            .order_by("movement_at", "id")
        )
        authority = self._validate_month_movement_job(
            family="conversions",
            month_start=month_start,
            month_end=month_end,
            row_job_ids=[conversion.sync_job_id for conversion in all_conversions],
        )
        conversions = all_conversions
        destination_ids = {row.receta_id for row in conversions if row.receta_id is not None}
        equivalences = {
            equivalence.receta_porcion_id: _ConfiguredConversionRelation(
                receta_padre_id=equivalence.receta_padre_id,
                factor_conversion=Decimal(equivalence.factor_conversion),
            )
            for equivalence in RecetaEquivalencia.objects.filter(
                receta_porcion_id__in=destination_ids,
                tipo_relacion=RecetaEquivalencia.TIPO_CONVERSION,
                activo=True,
            ).only("receta_porcion_id", "receta_padre_id", "factor_conversion")
        }
        for presentation in RecetaPresentacionDerivada.objects.filter(
            receta_derivada_id__in=destination_ids,
            tipo_derivado=RecetaPresentacionDerivada.TIPO_REBANADA,
            activo=True,
        ).only("receta_derivada_id", "receta_padre_id", "unidades_por_padre"):
            equivalences.setdefault(
                presentation.receta_derivada_id,
                _ConfiguredConversionRelation(
                    receta_padre_id=presentation.receta_padre_id,
                    factor_conversion=Decimal(presentation.unidades_por_padre),
                ),
            )

        result, source_unresolved, source_branches, source_evidence, outside_recipe = self._load_stock_conversion_exits(
            month_start=month_start, month_end=month_end)
        independent_source_recipe_ids = set(result)
        unresolved_conversions: list[MonthlyPointUnresolvedConversion] = []
        unresolved_movements: list[MonthlyPointUnresolvedMovement] = list(source_unresolved)
        source_counts = {
            "conversion_rows_read": len(conversions),
            "conversion_destination_rows_applied": 0,
            "conversion_rows_ignored_non_derived": 0,
            "independent_stock_exit_rows": sum(len(item["movement_ids"]) for item in source_evidence),
        }
        excluded = []
        for conversion in conversions:
            quantity = Decimal(conversion.quantity)
            if conversion.receta_id is None:
                decision = self._documentary_commercial_exclusion(conversion, source="conversions")
                if decision:
                    excluded.append(decision)
                    continue
                unresolved_conversions.append(
                    MonthlyPointUnresolvedConversion(
                        movement_external_id=conversion.movement_external_id,
                        source_hash=conversion.source_hash,
                        item_code=conversion.item_code,
                        item_name=conversion.item_name,
                        quantity=quantity,
                    )
                )
                unresolved_movements.append(
                    MonthlyPointUnresolvedMovement(
                        source="conversion_destination",
                        movement_id=conversion.movement_external_id,
                        source_hash=conversion.source_hash,
                        item_code=conversion.item_code,
                        item_name=conversion.item_name,
                        quantity=quantity,
                        issue=ISSUE_DESTINATION_UNRESOLVED,
                    )
                )
                continue
            if quantity == ZERO:
                continue

            equivalence = equivalences.get(conversion.receta_id)
            source_recipe_id, factor, origin, issue = self._resolve_source(
                conversion,
                equivalence,
                self._build_conversion_cache,
            )
            source_counts["conversion_destination_rows_applied"] += 1
            destination = result.setdefault(conversion.receta_id, _MutableBalanceRow())
            destination.add("conversion_in", quantity, count_name="conversion_in_rows")
            independent_branch = (
                issue == ISSUE_CONVERSION_ORIGIN_UNRESOLVED
                and conversion.erp_branch_id is not None
                and conversion.branch_id is not None
                and conversion.branch.erp_branch_id == conversion.erp_branch_id
                and (conversion.erp_branch_id, normalizar_nombre(conversion.branch.name)) in source_branches
            )
            destination.record_origin(ORIGIN_INDEPENDENT_POINT_STOCK if independent_branch else origin)
            if issue:
                # Point's aggregate has no per-operation source FK. Independent
                # type-22 stock exits are the source evidence for that branch.
                if not independent_branch:
                    destination.issues.add(issue)
                    unresolved_movements.append(
                        MonthlyPointUnresolvedMovement(
                            source="conversion_source",
                            movement_id=conversion.movement_external_id,
                            source_hash=conversion.source_hash,
                            item_code=conversion.source_item_code,
                            item_name=conversion.source_item_name,
                            quantity=quantity,
                            issue=issue,
                        )
                    )
            if source_recipe_id is None or factor is None:
                continue
            if source_recipe_id in independent_source_recipe_ids:
                continue  # Never count a configured factor on top of an original exit.
            source = result.setdefault(source_recipe_id, _MutableBalanceRow())
            source.add("conversion_out", quantity / factor, count_name="conversion_out_rows")
            source.record_origin(origin)
        metadata = {
            "source": "PointConversionLine",
            "priority": "point_primary",
            "source_present": bool(conversions) or bool(authority["authoritative"]),
            "rows_read": len(conversions),
            "raw_rows_read": len(all_conversions),
            "unresolved_rows": len(unresolved_movements) + len(unresolved_conversions),
            "excluded_documentary_rows": excluded,
            "independent_stock_exits": source_evidence,
            "outside_recipe_stock_exits": outside_recipe,
            "excluded_documentary_quantity_by_unit": {"PZA": str(sum(
                (Decimal(item["quantity"]) for item in excluded), ZERO))} if excluded else {},
            **authority,
        }
        return result, unresolved_conversions, unresolved_movements, source_counts, metadata

    def _resolve_source(self, conversion, equivalence, identity_cache):
        point_code = (conversion.source_item_code or "").strip()
        point_name = (conversion.source_item_name or "").strip()
        if point_code or point_name:
            identity_key = (point_code.casefold(), point_name.casefold())
            if identity_key not in identity_cache:
                identity_cache[identity_key] = self.identity_service.resolve_recipe(
                    point_code=point_code,
                    point_name=point_name,
                )
            point_source = identity_cache[identity_key]
            if point_source is None:
                return None, None, ORIGIN_POINT, ISSUE_POINT_SOURCE_UNRESOLVED
            if equivalence is None:
                return point_source.id, None, ORIGIN_POINT, ISSUE_FACTOR_MISSING
            if equivalence.receta_padre_id != point_source.id:
                return point_source.id, None, ORIGIN_POINT, ISSUE_SOURCE_FACTOR_MISMATCH
            factor = Decimal(equivalence.factor_conversion)
            if factor <= ZERO:
                return point_source.id, None, ORIGIN_POINT, ISSUE_FACTOR_INVALID
            return point_source.id, factor, ORIGIN_POINT, ""

        return None, None, ORIGIN_UNRESOLVED, ISSUE_CONVERSION_ORIGIN_UNRESOLVED

    def _match_recipe(self, *, code: str, name: str) -> Receta | None:
        key = ((code or "").strip().casefold(), (name or "").strip().casefold())
        if key not in self._build_match_cache:
            self._build_match_cache[key] = self.matcher.resolve_receta(
                codigo_point=code,
                point_name=name,
            )
        return self._build_match_cache[key]

    @staticmethod
    def _month_datetime_bounds(month_start: date):
        next_month = date(month_start.year + 1, 1, 1) if month_start.month == 12 else date(month_start.year, month_start.month + 1, 1)
        current_timezone = timezone.get_current_timezone()
        return (
            timezone.make_aware(datetime.combine(month_start, time.min), current_timezone),
            timezone.make_aware(datetime.combine(next_month, time.min), current_timezone),
        )

    @staticmethod
    def _date_datetime_bounds(start_date: date, end_date: date):
        current_timezone = timezone.get_current_timezone()
        return (
            timezone.make_aware(datetime.combine(start_date, time.min), current_timezone),
            timezone.make_aware(datetime.combine(end_date + timedelta(days=1), time.min), current_timezone),
        )

    @staticmethod
    def _parse_month(month: str | date) -> date:
        if isinstance(month, datetime):
            raise ValueError("datetime month values are not supported; use a date or YYYY-MM string")
        if isinstance(month, date):
            return month.replace(day=1)
        try:
            parsed = datetime.strptime(month, "%Y-%m").date()
        except (TypeError, ValueError) as exc:
            raise ValueError("month must use YYYY-MM format or be a date") from exc
        return parsed.replace(day=1)
