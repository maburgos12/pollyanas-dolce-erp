"""Closed sales periods shared by the daily card and its monthly comparison."""
from calendar import monthrange
from datetime import date, timedelta
from decimal import Decimal
from itertools import groupby

from django.db.models import F
from django.utils import timezone

from core.models import Sucursal
from pos_bridge.models import PointBranch, PointDailyBranchIndicator, PointExtractionLog, PointSyncJob
from reportes.models import FactVentaDiaria
from ventas.services.sales_read_service import get_daily_sales_bulk, point_sales_with_historical_branch_identity

CLOSED_SALES_VERSION = 'closed-sales-v9-verified-zero-tickets'
MONTHS = ('', 'ene', 'feb', 'mar', 'abr', 'may', 'jun', 'jul', 'ago', 'sep', 'oct', 'nov', 'dic')


def required_sales_branches(day):
    # Reuse the report's existing operational scope, including its exclusions.
    # Lazy import avoids the views -> panels -> closed_sales import cycle.
    from reportes.views import _required_daily_sales_branches
    return _required_daily_sales_branches(day)


def closed_indicator_evidence():
    return PointDailyBranchIndicator.objects.filter(
        sync_job__job_type=PointSyncJob.JOB_TYPE_SALES,
        sync_job__status=PointSyncJob.STATUS_SUCCESS,
        sync_job__finished_at__isnull=False,
        sync_job__started_at__date__gt=F('indicator_date'),
        updated_at__date__gt=F('indicator_date'),
    ).exclude(branch__erp_branch_id__isnull=True)


def official_backfill_evidence(days: list[date], expected_branch_ids: set[int], *, closed_only: bool = False, empty_only: bool = False) -> set[tuple[date, int]]:
    """Return branch-days proven by a successfully downloaded official report."""
    if not days or not expected_branch_ids:
        return set()
    branch_ids_by_external = {
        str(branch.external_id): int(branch.erp_branch_id)
        for branch in PointBranch.objects.filter(erp_branch_id__in=expected_branch_ids)
        .exclude(erp_branch_id__isnull=True)
        if branch.external_id
    }
    if not branch_ids_by_external:
        return set()
    logs = PointExtractionLog.objects.filter(
        sync_job__job_type=PointSyncJob.JOB_TYPE_SALES,
        level=PointExtractionLog.LEVEL_INFO,
        message__startswith="Backfill oficial ",
        context__sale_date__in=[day.isoformat() for day in days],
        context__has_key="rows_imported",
    )
    if closed_only:
        logs = logs.filter(sync_job__status=PointSyncJob.STATUS_SUCCESS, sync_job__finished_at__isnull=False)
    evidence: set[tuple[date, int]] = set()
    seen: set[tuple[date, int]] = set()
    for context, started_at in logs.order_by('-created_at', '-pk').values_list("context", "sync_job__started_at"):
        payload = context or {}
        branch_id = branch_ids_by_external.get(str(payload.get("branch_external_id") or "").strip())
        try:
            sale_date = date.fromisoformat(str(payload.get("sale_date") or ""))
            reports_downloaded = int(payload.get("reports_downloaded") or 0)
        except (TypeError, ValueError):
            continue
        if closed_only and (started_at is None or timezone.localdate(started_at) <= sale_date):
            continue
        if branch_id is not None and reports_downloaded > 0:
            if empty_only:
                key = (sale_date, branch_id)
                if key in seen:
                    continue
                seen.add(key)
                if payload.get('rows_imported') != 0:
                    continue
            evidence.add((sale_date, branch_id))
    return evidence


def branch_days_without_point_activity(days, branch_ids):
    """Return official empty days and days still eligible for an operational answer."""
    if not days or not branch_ids:
        return set(), set()
    empty = official_backfill_evidence(days, branch_ids, closed_only=True, empty_only=True)
    reported = official_backfill_evidence(days, branch_ids, closed_only=True)
    activity = set(PointDailyBranchIndicator.objects.filter(
        indicator_date__in=days, branch__erp_branch_id__in=branch_ids,
    ).exclude(total_amount=0, total_tickets=0).values_list('indicator_date', 'branch__erp_branch_id'))
    point_rows = point_sales_with_historical_branch_identity(start_date=min(days), end_date=max(days))
    activity.update(point_rows.filter(
        sale_date__in=days, sucursal_historica_id__in=branch_ids,
    ).exclude(total_amount=0, quantity=0, tickets=0).values_list('sale_date', 'sucursal_historica_id'))
    activity.update(FactVentaDiaria.objects.filter(
        fecha__in=days, sucursal_id__in=branch_ids,
    ).exclude(venta_total=0, cantidad=0).values_list('fecha', 'sucursal_id'))
    blocked = activity | (reported - empty)
    return empty - blocked, {(day, branch_id) for day in days for branch_id in branch_ids} - blocked


def latest_closed_sales_date(*, today: date | None = None) -> date | None:
    today = today or timezone.localdate()
    evidence = (closed_indicator_evidence().filter(indicator_date__lt=today)
      .order_by('-indicator_date')
      .values_list('indicator_date', 'branch__erp_branch_id'))
    indicator_days = {}
    complete_day = None
    for day, rows in groupby(evidence, key=lambda row: row[0]):
        present = {branch_id for _, branch_id in rows}
        indicator_days[day] = present
        expected = {row['branch_id'] for row in required_sales_branches(day)}
        if expected and expected <= present:
            complete_day = day
            break

    # An official report certifies sales coverage independently of ticket data.
    logs = PointExtractionLog.objects.filter(
        sync_job__job_type=PointSyncJob.JOB_TYPE_SALES,
        sync_job__status=PointSyncJob.STATUS_SUCCESS,
        sync_job__finished_at__isnull=False,
        level=PointExtractionLog.LEVEL_INFO,
        message__startswith="Backfill oficial ",
        context__sale_date__lt=today.isoformat(),
    )
    if complete_day:
        logs = logs.filter(context__sale_date__gt=complete_day.isoformat())
    days = []
    for value in logs.order_by().values_list('context__sale_date', flat=True).distinct():
        try:
            days.append(date.fromisoformat(str(value)))
        except ValueError:
            continue
    required = {day: {row['branch_id'] for row in required_sales_branches(day)} for day in days}
    official = official_backfill_evidence(days, set().union(*required.values()), closed_only=True)
    for day in sorted(days, reverse=True):
        present = indicator_days.get(day, set()) | {branch_id for report_day, branch_id in official if report_day == day}
        if required[day] and required[day] <= present:
            return day
    return complete_day


def closed_month_comparison(*, cutoff: date, previous_totals: dict | None = None) -> dict:
    """Validate current coverage, accepting total-network history for the same period."""
    start = cutoff.replace(day=1)
    prev_start = start.replace(year=start.year - 1)
    # Leap years also require equal day counts, not 29 days versus 28.
    last_day = min(cutoff.day, monthrange(prev_start.year, prev_start.month)[1])
    end, prev_end = start.replace(day=last_day), prev_start.replace(day=last_day)
    branches = required_sales_branches(cutoff)
    expected = {row['branch_id'] for row in branches}
    names = {row['branch_id']: row['branch_name'] for row in branches}
    opening_dates = dict(Sucursal.objects.filter(id__in=expected)
                         .values_list('id', 'fecha_apertura'))
    current_days = [start + timedelta(days=i) for i in range(last_day)]
    previous_days = [prev_start + timedelta(days=i) for i in range(last_day)]
    read_days = current_days + (previous_days if previous_totals is None else [])
    bulk = get_daily_sales_bulk(fechas=read_days, sucursales=sorted(expected),
                               dimension='branch', include_indicators=True)
    confirmed_zeros = set(closed_indicator_evidence().filter(
        indicator_date__in=read_days,
        branch__erp_branch_id__in=expected, total_amount=0,
    ).values_list('indicator_date', 'branch__erp_branch_id'))
    confirmed_zeros.update(official_backfill_evidence(read_days, expected, empty_only=True))

    def totals(days):
        amount = quantity = Decimal('0')
        missing = []
        for day in days:
            payload = bulk['dates'].get(day.isoformat(), {})
            rows = {row['branch_id']: row for row in payload.get('rows', [])}
            for branch_id in expected:
                opening_date = opening_dates.get(branch_id)
                # A new branch owes coverage only from its registered opening,
                # including that day. Do not invent zero sales before opening.
                if opening_date is not None and day < opening_date:
                    continue
                row = rows.get(branch_id)
                if row is not None and payload.get('coverage_accepted'):
                    amount += Decimal(str(row.get('amount') or 0))
                    quantity += Decimal(str(row.get('units') or 0))
                elif (day, branch_id) in confirmed_zeros:
                    # Only a successful post-close capture can confirm a zero.
                    continue
                else:
                    missing.append(f"{names[branch_id]} ({day.isoformat()})")
        return amount, quantity, missing

    amount, quantity, missing = totals(current_days)
    if previous_totals is None:
        prev_amount, prev_quantity, prev_missing = totals(previous_days)
        previous_complete = bool(expected) and not prev_missing
    else:
        prev_amount = previous_totals.get('amount')
        prev_quantity = previous_totals.get('quantity')
        prev_missing = []
        previous_complete = prev_amount is not None and prev_quantity is not None
    complete = bool(expected) and not missing
    delta = amount - prev_amount if complete and previous_complete else None
    pct = delta / prev_amount * 100 if delta is not None and prev_amount != 0 else None
    gaps = prev_missing + missing
    note = (f'1–{last_day} {MONTHS[start.month]} {start.year} vs '
            f'1–{last_day} {MONTHS[prev_start.month]} {prev_start.year}')
    coverage_note = (f'Faltan datos de {", ".join(gaps[:3])}' + (f' y {len(gaps)-3} sucursal/día más.' if len(gaps) > 3 else '.')) if gaps else ''
    if not expected:
        coverage_note = 'Sin sucursales acreditadas para comparar.'
    elif pct is None and not gaps and prev_amount == 0:
        coverage_note = 'El año previo tiene venta cero; no se puede calcular una variación porcentual.'
    return {
        'month_label': start.strftime('%Y-%m'), 'year': start.year,
        'period_start': start, 'period_end': end,
        'prev_period_start': prev_start, 'prev_period_end': prev_end,
        'is_partial': last_day != monthrange(start.year, start.month)[1],
        'amount': amount if complete else None,
        'quantity': quantity if complete else None,
        'prev_amount': prev_amount if previous_complete else None,
        'prev_quantity': prev_quantity if previous_complete else None,
        'amount_delta': delta, 'amount_delta_pct': pct,
        'qty_delta': quantity - prev_quantity if complete and previous_complete else None,
        'qty_delta_pct': ((quantity - prev_quantity) / prev_quantity * 100)
                         if complete and previous_complete and prev_quantity else None,
        'comparison_tone': 'danger' if pct is not None and pct < 0 else 'success' if pct is not None else 'warning',
        'comparison_label': f'{pct:+.1f}%' if pct is not None else 'N/D',
        'comparison_note': note, 'coverage_note': coverage_note,
        'branch_ids': sorted(expected),
    }
