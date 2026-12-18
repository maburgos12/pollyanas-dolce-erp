"""Resolve past branch-days with missing Point indicators through the dashboard."""
from datetime import timedelta

from django.core.exceptions import ValidationError
from django.db import transaction

from horarios_especiales.services.effective_hours import read_effective_hours
from reportes.closed_sales import (
    branch_days_without_point_activity,
    closed_indicator_evidence,
    latest_closed_sales_date,
    required_sales_branches,
)
from reportes.models import ConfirmacionOperacionSucursal


def pending_branch_operation(*, today, visible_cutoff):
    days = {today - timedelta(days=1)}
    if visible_cutoff and visible_cutoff < today:
        days.add(visible_cutoff)
    days = sorted(days, reverse=True)
    expected = [(day, branch) for day in days for branch in required_sales_branches(day)]
    branch_ids = {branch["branch_id"] for _, branch in expected}
    empty, without_activity = branch_days_without_point_activity(days, branch_ids)
    covered = set(closed_indicator_evidence().filter(
        indicator_date__in=days, branch__erp_branch_id__in=branch_ids,
    ).values_list("indicator_date", "branch__erp_branch_id"))
    answered = set(ConfirmacionOperacionSucursal.objects.filter(
        fecha__in=days, sucursal_id__in=branch_ids,
    ).values_list("fecha", "sucursal_id"))
    pending = without_activity - covered - answered
    return [
        {**branch, "date": day, "official_empty": (day, branch["branch_id"]) in empty}
        for day, branch in expected if (day, branch["branch_id"]) in pending
    ]


def _has_scheduled_closure(branch, day):
    try:
        hours = read_effective_hours(branch["branch_code"] or branch["branch_name"], day, include_regular=False)
    except ValueError:
        return False
    effective = hours["effective"]
    return (
        hours["branch_id"] == str(branch["branch_id"])
        and effective["status"] == "VERIFIED"
        and effective["source"] == "ERP_APPROVED_SPECIAL_HOURS"
        and effective["closed_all_day"] is True
    )


def branch_operation_questions(*, today, visible_cutoff):
    rows = pending_branch_operation(today=today, visible_cutoff=visible_cutoff)
    for row in rows:
        row["scheduled_closed"] = _has_scheduled_closure(row, row["date"])
    return rows


@transaction.atomic
def confirm_branch_operation(*, today, day, branch_id, closed, confirmed_zero, actor):
    from core.models import Sucursal

    if not Sucursal.objects.select_for_update().filter(pk=branch_id).exists():
        raise ValidationError("La sucursal no está disponible.")
    existing = ConfirmacionOperacionSucursal.objects.filter(fecha=day, sucursal_id=branch_id).first()
    if existing is None:
        cutoff = latest_closed_sales_date(today=today)
        pending = pending_branch_operation(today=today, visible_cutoff=cutoff)
        candidate = next((row for row in pending if row["date"] == day and row["branch_id"] == branch_id), None)
        if candidate is None:
            raise ValidationError("La sucursal y fecha ya no requieren confirmación. Actualiza el dashboard.")
        if confirmed_zero and not candidate["official_empty"]:
            raise ValidationError("Falta un reporte oficial de Point sin ventas para confirmar el cero.")
        existing = ConfirmacionOperacionSucursal.objects.create(
            fecha=day, sucursal_id=branch_id, cerrada=closed, sin_ventas_confirmado=confirmed_zero, autor=actor,
        )
    if (existing.cerrada, existing.sin_ventas_confirmado) != (closed, confirmed_zero):
        raise ValidationError("Ya existe una respuesta diferente para esa sucursal y fecha.")
