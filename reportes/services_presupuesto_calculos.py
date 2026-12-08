"""Supuestos mensuales nativos; el importe se calcula siempre en el servidor."""
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP, localcontext

from django.core.exceptions import PermissionDenied
from django.db import transaction

from core.audit import log_event
from reportes.models import LineaPresupuestoMensual, RubroPresupuesto
from reportes.services_gastos_compromisos import usuario_puede_capturar_area
from reportes.services_presupuesto_maestro import PresupuestoMaestroService, _budget_line_snapshot

SUPUESTOS_KEY = "calculo_nativo"


def _decimal(value, label, *, minimum=Decimal("0"), maximum=Decimal("999999999999.99")):
    if value is None or isinstance(value, bool) or not isinstance(value, (str, int, Decimal)) or len(str(value)) > 40:
        raise ValueError(f"{label}: indica un número con hasta seis decimales.")
    try:
        number = Decimal(str(value))
        if not number.is_finite() or not minimum <= number <= maximum:
            raise ValueError(f"{label}: número fuera del rango permitido.")
        if number != number.quantize(Decimal("0.000001")):
            raise ValueError(f"{label}: admite hasta seis decimales.")
        return number
    except InvalidOperation:
        raise ValueError(f"{label}: indica un número válido.") from None


def calcular_supuestos(*, cantidad, unidad, precio_base, incremento_pct):
    cantidad = _decimal(cantidad, "Cantidad")
    precio = _decimal(precio_base, "Precio base")
    incremento = _decimal(incremento_pct, "Incremento", minimum=Decimal("-100"), maximum=Decimal("10000"))
    if not isinstance(unidad, str) or not unidad.strip() or len(unidad.strip()) > 80:
        raise ValueError("Indica la unidad de la cantidad (hasta 80 caracteres).")
    with localcontext() as context:
        context.prec = 50
        precio_ajustado = (precio * (1 + incremento / 100)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        amount = (cantidad * precio_ajustado).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    if amount > Decimal("999999999999.99"):
        raise ValueError("El importe calculado excede el límite permitido.")
    return amount, {"cantidad": str(cantidad), "unidad": unidad.strip(), "precio_base": str(precio),
                    "incremento_pct": str(incremento), "precio_ajustado": str(precio_ajustado), "importe": str(amount),
                    "regla": "precio_ajustado = ROUND_HALF_UP(precio_base × (1 + incremento_pct / 100), 2); importe = ROUND_HALF_UP(cantidad × precio_ajustado, 2)"}


def supuestos_payload(line):
    stored = (line.metadata or {}).get(SUPUESTOS_KEY)
    current = isinstance(stored, dict) and "precio_ajustado" in stored and stored.get("actualizado_en") == line.actualizado_en.isoformat() and stored.get("importe") == str(line.monto_presupuesto)
    return {"id": line.pk, "monto_presupuesto": str(line.monto_presupuesto),
            "actualizado_en": line.actualizado_en.isoformat(), "supuestos": stored if isinstance(stored, dict) else None,
            "calculado": current}


def autorizar_linea(line, user):
    if not usuario_puede_capturar_area(user, line.rubro.area):
        raise PermissionDenied("No tienes permisos para editar esta área de presupuesto.")


@transaction.atomic
def guardar_supuestos(*, line_id, user, motivo, expected_updated_at, cantidad, unidad, precio_base, incremento_pct):
    amount, assumptions = calcular_supuestos(cantidad=cantidad, unidad=unidad, precio_base=precio_base, incremento_pct=incremento_pct)
    if not isinstance(expected_updated_at, str) or not expected_updated_at:
        raise ValueError("Falta la versión de la línea. Selecciona nuevamente la celda.")
    if not isinstance(motivo, str) or not motivo.strip() or len(motivo) > 500:
        raise ValueError("Documenta un motivo de hasta 500 caracteres.")
    rubro_id = LineaPresupuestoMensual.objects.values_list("rubro_id", flat=True).get(pk=line_id)
    RubroPresupuesto.objects.select_for_update().get(pk=rubro_id)
    line = LineaPresupuestoMensual.objects.select_for_update().select_related("rubro__area").get(pk=line_id)
    autorizar_linea(line, user)
    before = _budget_line_snapshot(line)
    line = PresupuestoMaestroService().update_line_amount(
        line_id=line_id, amount=amount, user=user, motivo=motivo.strip(), expected_updated_at=expected_updated_at)
    assumptions["actualizado_en"] = line.actualizado_en.isoformat()
    line.metadata = {**(line.metadata or {}), SUPUESTOS_KEY: assumptions}
    line.save(update_fields=["metadata"])
    log_event(user, "presupuesto_supuestos_actualizados", "reportes.LineaPresupuestoMensual", str(line.pk),
              {"before": before, "after": _budget_line_snapshot(line), "motivo": motivo.strip()})
    return line
