from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

from django.db.models import Sum
from django.utils import timezone

from recetas.models import Receta
from reportes.models import FactVentaDiaria, WeeklySalesForecastSnapshot
from reportes.executive_panels import build_sales_forecast_panel


ZERO = Decimal("0")
HUNDRED = Decimal("100")
Q1 = Decimal("0.1")


def _week_start(value: date) -> date:
    return value - timedelta(days=value.weekday())


def _decimal(value) -> Decimal:
    if value is None:
        return ZERO
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


def _as_date(value) -> date | None:
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value)) if value else None
    except (TypeError, ValueError):
        return None


def _snapshot_for_panel(panel: dict[str, object]) -> WeeklySalesForecastSnapshot | None:
    week_start = _as_date(panel.get("target_week_start"))
    week_end = _as_date(panel.get("target_week_end"))
    if not week_start or not week_end or week_start.weekday() != 0 or week_end != week_start + timedelta(days=6):
        return None

    today_week_start = _week_start(timezone.localdate())
    if week_start < today_week_start:
        return None

    forecast_source = str(panel.get("forecast_source") or "")
    amount_basis = "venta_neta" if forecast_source.startswith("forecast-operativo") else "venta_total"
    products = []
    for row in panel.get("forecast_product_rows") or []:
        recipe_id = row.get("recipe_id")
        products.append(
            {
                "recipe_id": int(recipe_id) if recipe_id else None,
                "name": str(row.get("name") or "Producto"),
                "category": str(row.get("category") or "Sin categoría"),
                "quantity": str(_decimal(row.get("quantity"))),
                "amount": str(_decimal(row.get("amount"))),
                "high_quantity": str(_decimal(row.get("high_quantity"))),
            }
        )

    snapshot, _ = WeeklySalesForecastSnapshot.objects.get_or_create(
        week_start=week_start,
        defaults={
            "week_end": week_end,
            "source_cutoff_date": _as_date(panel.get("latest_date")),
            "forecast_amount": _decimal(panel.get("forecast_amount")),
            "forecast_quantity": _decimal(panel.get("forecast_quantity")),
            "high_scenario_amount": _decimal(panel.get("high_scenario_amount")),
            "high_scenario_quantity": _decimal(panel.get("high_scenario_quantity")),
            "forecast_source": forecast_source,
            "amount_basis": amount_basis,
            "baseline_label": str(panel.get("baseline_label") or ""),
            "forecast_products": products,
        },
    )
    return snapshot


def _ensure_current_week_snapshot(
    *, current_week_start: date, forecast_panel: dict[str, object]
) -> WeeklySalesForecastSnapshot | None:
    snapshot = WeeklySalesForecastSnapshot.objects.filter(week_start=current_week_start).first()
    if snapshot:
        return snapshot

    panel_week_start = _as_date(forecast_panel.get("target_week_start"))
    if panel_week_start == current_week_start:
        return _snapshot_for_panel(forecast_panel)

    # Anchor the forecast to the last day before this week so its base excludes
    # sales from the week being evaluated.
    current_panel = build_sales_forecast_panel(latest_date=current_week_start - timedelta(days=1))
    return _snapshot_for_panel(current_panel)


def _actuals_for_snapshot(
    snapshot: WeeklySalesForecastSnapshot, *, cutoff_date: date
) -> dict[str, object]:
    actual_end = min(snapshot.week_end, cutoff_date)
    if actual_end < snapshot.week_start:
        return {"available": False, "amount": None, "quantity": None, "products": {}}

    queryset = FactVentaDiaria.objects.filter(
        fecha__range=(snapshot.week_start, actual_end),
        sucursal_id__isnull=False,
    )
    if snapshot.forecast_source.startswith("forecast-operativo"):
        queryset = queryset.filter(
            receta_id__isnull=False,
            receta__tipo=Receta.TIPO_PRODUCTO_FINAL,
        )

    amount_field = snapshot.amount_basis
    rows = list(
        queryset.values("receta_id", "receta__nombre")
        .annotate(quantity=Sum("cantidad"), amount=Sum(amount_field))
    )
    products = {
        int(row["receta_id"]): {
            "name": row.get("receta__nombre") or "Producto",
            "quantity": _decimal(row.get("quantity")),
            "amount": _decimal(row.get("amount")),
        }
        for row in rows
        if row.get("receta_id")
    }
    return {
        "available": True,
        "amount": sum((_decimal(row.get("amount")) for row in rows), ZERO),
        "quantity": sum((_decimal(row.get("quantity")) for row in rows), ZERO),
        "products": products,
    }


def _product_rows(snapshot: WeeklySalesForecastSnapshot, actuals: dict[str, object]) -> list[dict[str, object]]:
    actual_products = actuals.get("products") or {}
    rows = []
    for forecast in snapshot.forecast_products or []:
        recipe_id = forecast.get("recipe_id")
        if not recipe_id:
            continue
        actual = actual_products.get(int(recipe_id)) or {}
        forecast_quantity = _decimal(forecast.get("quantity"))
        forecast_amount = _decimal(forecast.get("amount"))
        actual_quantity = _decimal(actual.get("quantity")) if actuals.get("available") else None
        actual_amount = _decimal(actual.get("amount")) if actuals.get("available") else None
        rows.append(
            {
                "name": forecast.get("name") or actual.get("name") or "Producto",
                "category": forecast.get("category") or "Sin categoría",
                "forecast_quantity": forecast_quantity,
                "forecast_amount": forecast_amount,
                "actual_quantity": actual_quantity,
                "actual_amount": actual_amount,
                "quantity_delta": actual_quantity - forecast_quantity if actual_quantity is not None else None,
                "amount_delta": actual_amount - forecast_amount if actual_amount is not None else None,
            }
        )
    rows.sort(key=lambda row: (-row["forecast_amount"], str(row["name"]).casefold()))
    return rows


def _weekly_row(snapshot: WeeklySalesForecastSnapshot, actuals: dict[str, object]) -> dict[str, object]:
    actual_amount = actuals.get("amount")
    actual_quantity = actuals.get("quantity")
    return {
        "snapshot": snapshot,
        "week_label": f"{snapshot.week_start:%d %b} – {snapshot.week_end:%d %b}",
        "forecast_amount": snapshot.forecast_amount,
        "forecast_quantity": snapshot.forecast_quantity,
        "actual_amount": actual_amount,
        "actual_quantity": actual_quantity,
        "amount_delta": actual_amount - snapshot.forecast_amount if actual_amount is not None else None,
        "quantity_delta": actual_quantity - snapshot.forecast_quantity if actual_quantity is not None else None,
        "actual_available": bool(actuals.get("available")),
    }


def _accuracy(rows: list[dict[str, object]], key: str) -> Decimal | None:
    actual_key = "actual_amount" if key == "amount" else "actual_quantity"
    forecast_key = "forecast_amount" if key == "amount" else "forecast_quantity"
    comparable = [row for row in rows if row.get(actual_key) is not None]
    actual_total = sum((_decimal(row.get(actual_key)) for row in comparable), ZERO)
    if not comparable or actual_total <= ZERO:
        return None
    absolute_error = sum(
        (abs(_decimal(row.get(actual_key)) - _decimal(row.get(forecast_key))) for row in comparable), ZERO
    )
    return max(ZERO, HUNDRED - (absolute_error / actual_total * HUNDRED)).quantize(Q1)


def build_weekly_forecast_tracking(
    *, forecast_panel: dict[str, object], sales_cutoff_date: date | None
) -> dict[str, object]:
    current_week_start = _week_start(timezone.localdate())
    current_week_end = current_week_start + timedelta(days=6)

    # Capture the forecast already shown by the dashboard, including next week,
    # so it becomes a historical baseline when that week closes.
    panel_snapshot = _snapshot_for_panel(forecast_panel)
    current_snapshot = _ensure_current_week_snapshot(
        current_week_start=current_week_start,
        forecast_panel=forecast_panel,
    )
    if not current_snapshot:
        return {"available": False, "reason": "No hay pronóstico semanal disponible."}

    has_current_actuals = bool(sales_cutoff_date and sales_cutoff_date >= current_week_start)
    current_actuals = (
        _actuals_for_snapshot(current_snapshot, cutoff_date=sales_cutoff_date)
        if has_current_actuals and sales_cutoff_date
        else {"available": False, "amount": None, "quantity": None, "products": {}}
    )
    current_products = _product_rows(current_snapshot, current_actuals)

    closed_snapshots = list(
        WeeklySalesForecastSnapshot.objects.filter(
            week_start__lt=current_week_start,
            week_end__lte=sales_cutoff_date,
        ).order_by("-week_start")[:6]
    ) if sales_cutoff_date else []
    closed_rows = []
    latest_closed_products = []
    for index, snapshot in enumerate(closed_snapshots):
        actuals = _actuals_for_snapshot(snapshot, cutoff_date=sales_cutoff_date)
        row = _weekly_row(snapshot, actuals)
        closed_rows.append(row)
        if index == 0:
            latest_closed_products = _product_rows(snapshot, actuals)

    return {
        "available": True,
        "week_start": current_week_start,
        "week_end": current_week_end,
        "week_label": f"{current_week_start:%d %b} – {current_week_end:%d %b}",
        "generated_at": current_snapshot.generated_at,
        "cutoff_date": sales_cutoff_date,
        "forecast_amount": current_snapshot.forecast_amount,
        "forecast_quantity": current_snapshot.forecast_quantity,
        "forecast_high_amount": current_snapshot.high_scenario_amount,
        "forecast_high_quantity": current_snapshot.high_scenario_quantity,
        "actual_amount": current_actuals.get("amount"),
        "actual_quantity": current_actuals.get("quantity"),
        "actual_available": bool(current_actuals.get("available")),
        "progress_amount_pct": (
            (_decimal(current_actuals.get("amount")) / current_snapshot.forecast_amount * HUNDRED).quantize(Q1)
            if current_actuals.get("amount") is not None and current_snapshot.forecast_amount > ZERO
            else None
        ),
        "progress_quantity_pct": (
            (_decimal(current_actuals.get("quantity")) / current_snapshot.forecast_quantity * HUNDRED).quantize(Q1)
            if current_actuals.get("quantity") is not None and current_snapshot.forecast_quantity > ZERO
            else None
        ),
        "amount_basis": current_snapshot.amount_basis,
        "amount_basis_label": "venta neta" if current_snapshot.amount_basis == "venta_neta" else "venta total",
        "forecast_source": current_snapshot.forecast_source,
        "baseline_label": current_snapshot.baseline_label,
        "current_product_rows": current_products[:20],
        "current_products_total": len(current_products),
        "closed_weeks": closed_rows,
        "closed_week_count": len(closed_rows),
        "accuracy_amount_pct": _accuracy(closed_rows, "amount"),
        "accuracy_quantity_pct": _accuracy(closed_rows, "quantity"),
        "latest_closed_product_rows": latest_closed_products[:20],
        "latest_closed_product_week_label": closed_rows[0]["week_label"] if closed_rows else "",
        "latest_closed_product_count": len(latest_closed_products),
        "captured_panel_week": panel_snapshot.week_start if panel_snapshot else None,
    }
