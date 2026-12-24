from __future__ import annotations

import calendar
from datetime import date
from decimal import Decimal

from django.core.exceptions import PermissionDenied
from django.db import transaction
from django.db.models import Q
from django.utils import timezone
from rest_framework.exceptions import ValidationError

from core.access import ROLE_ADMIN, ROLE_DG, can_manage_rrhh, has_any_role
from core.audit import log_event
from core.notificaciones import notificar_prestamo_solicitado, notificar_prestamo_para_direccion

from .models import Empleado, Prestamo, PrestamoCuota
from .services import usuario_jefe_directo_de_empleado
from .services_identidad import empleado_de_usuario


def equipo_prestamos_usuario(user):
    empleados = Empleado.objects.filter(activo=True, jefe_directo__activo=True)
    if not user or not user.is_authenticated or not user.is_active:
        return empleados.none()
    return empleados.filter(jefe_directo__usuario_erp=user).exclude(usuario_erp=user)


def empleados_solicitables_prestamo(user):
    empleados = Empleado.objects.filter(activo=True)
    if not user or not user.is_authenticated or not user.is_active:
        return empleados.none()
    if can_manage_rrhh(user):
        return empleados
    propio = empleado_de_usuario(user)
    return empleados.filter(Q(pk=getattr(propio, "pk", None)) | Q(pk__in=equipo_prestamos_usuario(user)))


def can_capturar_prestamos_equipo(user):
    return bool(can_manage_rrhh(user) or equipo_prestamos_usuario(user).exists())


@transaction.atomic
def crear_solicitud_prestamo(
    *,
    empleado: Empleado,
    actor,
    concepto: str,
    metodo_pago: str,
    importe,
    num_quincenas,
    fecha_deposito: date | None = None,
    require_active_manager: bool = True,
    fecha_solicitud: date | None = None,
) -> Prestamo:
    """Crea una solicitud sin permitir que el cliente controle autorizaciones."""
    empleado = (
        Empleado.objects.select_for_update(of=("self",))
        .select_related("jefe_directo__usuario_erp")
        .get(pk=empleado.pk)
    )
    if not empleado.activo:
        raise ValidationError({"empleado": "El empleado debe estar activo."})
    concepto = (concepto or "").strip()
    if not concepto:
        raise ValidationError({"concepto": "El concepto es obligatorio."})
    if metodo_pago not in dict(Prestamo.METODO_CHOICES):
        raise ValidationError({"metodo_pago": "Selecciona un metodo de pago valido."})

    try:
        importe = Decimal(str(importe))
    except (TypeError, ValueError, ArithmeticError):
        raise ValidationError({"importe": "El importe debe ser numerico."}) from None
    if not importe.is_finite() or importe <= 0:
        raise ValidationError({"importe": "El importe debe ser mayor a cero."})

    try:
        num_quincenas = int(num_quincenas)
    except (TypeError, ValueError):
        raise ValidationError({"num_quincenas": "Indica un numero de quincenas valido."}) from None
    if num_quincenas <= 0:
        raise ValidationError({"num_quincenas": "Indica al menos una quincena."})

    jefe_directo = usuario_jefe_directo_de_empleado(empleado)

    deuda = Prestamo.objects.filter(
        empleado=empleado,
        estado__in=[
            Prestamo.ESTADO_SOLICITADO,
            Prestamo.ESTADO_AUTORIZADO,
            Prestamo.ESTADO_APROBADO,
            Prestamo.ESTADO_ACTIVO,
        ],
        saldo_actual__gt=0,
    ).first()
    if deuda:
        raise ValidationError(
            {"empleado": f"Aun tiene un prestamo vigente: {deuda.folio} · saldo ${deuda.saldo_actual}."}
        )

    if require_active_manager and (not jefe_directo or not jefe_directo.is_active):
        raise ValidationError(
            {"empleado": "El empleado no tiene una jefa directa activa con usuario ERP."}
        )

    descuento = (importe / Decimal(str(num_quincenas))).quantize(Decimal("0.01"))
    prestamo = Prestamo.objects.create(
        empleado=empleado,
        concepto=concepto,
        metodo_pago=metodo_pago,
        fecha_solicitud=fecha_solicitud or timezone.localdate(),
        fecha_deposito=fecha_deposito,
        importe=importe,
        num_quincenas=num_quincenas,
        descuento_quincenal=descuento,
        saldo_actual=importe,
        estado=Prestamo.ESTADO_SOLICITADO,
        jefe_directo=jefe_directo,
        creado_por=actor,
    )
    # Capturar para un colaborador directo constituye el visto bueno de su jefe.
    if (equipo_prestamos_usuario(actor).filter(pk=empleado.pk).exists()
            and usuario_equivale_jefe_prestamo(actor, prestamo)
            and can_autorizar_prestamo_jefe(actor, prestamo)):
        autorizar_prestamo_jefe(prestamo, actor)
        notificar_prestamo_para_direccion(prestamo, actor=actor)
    else:
        notificar_prestamo_solicitado(prestamo, actor=actor)
    return prestamo


def _siguiente_quincena(f: date) -> date:
    if f.day <= 15:
        ultimo = calendar.monthrange(f.year, f.month)[1]
        return date(f.year, f.month, ultimo)
    mes = f.month + 1 if f.month < 12 else 1
    anio = f.year if f.month < 12 else f.year + 1
    return date(anio, mes, 15)


def generar_cuotas(prestamo: Prestamo) -> list[PrestamoCuota]:
    """
    Genera las cuotas proyectadas a partir de fecha_deposito o fecha_solicitud.
    La primera cuota cae en la siguiente quincena de la fecha base.
    """
    cuotas = []
    fecha = _siguiente_quincena(prestamo.fecha_deposito or prestamo.fecha_solicitud)

    restante = prestamo.importe
    for i in range(1, prestamo.num_quincenas + 1):
        monto = restante if i == prestamo.num_quincenas else min(prestamo.descuento_quincenal, restante)
        cuotas.append(
            PrestamoCuota(
                prestamo=prestamo,
                numero_quincena=i,
                fecha_quincena=fecha,
                monto_esperado=monto,
                estado=PrestamoCuota.ESTADO_PENDIENTE,
            )
        )
        restante -= monto
        fecha = _siguiente_quincena(fecha)

    PrestamoCuota.objects.bulk_create(cuotas, ignore_conflicts=True)
    return cuotas


def can_autorizar_prestamo_jefe(user, prestamo: Prestamo) -> bool:
    if not user or not user.is_authenticated or not prestamo:
        return False
    if prestamo.estado != Prestamo.ESTADO_SOLICITADO:
        return False
    if (_same_user_or_email(getattr(prestamo.empleado, "usuario_erp", None), user)
            or prestamo.empleado_id == getattr(empleado_de_usuario(user), "pk", None)):
        return False
    return getattr(user, "is_superuser", False) or usuario_equivale_jefe_prestamo(user, prestamo)


def prestamos_jefe_q(user) -> Q:
    if not user or not user.is_authenticated:
        return Q(pk__in=[])
    if getattr(user, "is_superuser", False):
        return Q(pk__isnull=False)
    filtro = Q(jefe_directo=user)
    email = _email(user)
    if email:
        filtro |= Q(jefe_directo__email__iexact=email)
    return filtro


def usuario_equivale_jefe_prestamo(user, prestamo: Prestamo) -> bool:
    if not user or not user.is_authenticated or not getattr(prestamo, "jefe_directo_id", None):
        return False
    if prestamo.jefe_directo_id == user.id:
        return True
    return _email(user) and _email(prestamo.jefe_directo) == _email(user)


def _same_user_or_email(left, right) -> bool:
    if not left or not right:
        return False
    if getattr(left, "id", None) == getattr(right, "id", None):
        return True
    return bool(_email(left) and _email(left) == _email(right))


def _email(user) -> str:
    return (getattr(user, "email", "") or "").strip().lower()


@transaction.atomic
def autorizar_prestamo_jefe(prestamo: Prestamo, user) -> Prestamo:
    Prestamo.objects.select_for_update().get(pk=prestamo.pk)
    prestamo.refresh_from_db()
    if not can_autorizar_prestamo_jefe(user, prestamo):
        raise PermissionDenied("Solo el jefe directo asignado puede autorizar este préstamo.")
    prestamo.firma_jefe = True
    prestamo.autorizado_jefe = user
    prestamo.fecha_auth_jefe = timezone.now()
    prestamo.estado = Prestamo.ESTADO_AUTORIZADO
    prestamo.save(update_fields=["firma_jefe", "autorizado_jefe", "fecha_auth_jefe", "estado", "actualizado_en"])
    return prestamo


def can_autorizar_prestamo_direccion(user, prestamo: Prestamo | None = None) -> bool:
    if not user or not user.is_authenticated:
        return False
    if not (user.is_superuser or has_any_role(user, ROLE_DG, ROLE_ADMIN)):
        return False
    if prestamo and (_same_user_or_email(getattr(prestamo.empleado, "usuario_erp", None), user)
                     or prestamo.empleado_id == getattr(empleado_de_usuario(user), "pk", None)):
        return False
    return True


def prestamos_por_autorizar_q(user) -> Q:
    if not user or not user.is_authenticated:
        return Q(pk__in=[])

    pendientes = Q(estado=Prestamo.ESTADO_SOLICITADO) & prestamos_jefe_q(user)
    if can_autorizar_prestamo_direccion(user):
        pendientes |= Q(estado=Prestamo.ESTADO_AUTORIZADO) & ~Q(empleado__usuario_erp=user)
    return pendientes


@transaction.atomic
def aprobar_prestamo_direccion(prestamo: Prestamo, user) -> Prestamo:
    Prestamo.objects.select_for_update().get(pk=prestamo.pk)
    prestamo.refresh_from_db()
    if not can_autorizar_prestamo_direccion(user, prestamo):
        raise PermissionDenied("Solo Dirección puede aprobar préstamos y generar cuotas.")
    if prestamo.estado != Prestamo.ESTADO_AUTORIZADO:
        raise PermissionDenied("El préstamo requiere autorización previa del jefe directo.")
    prestamo.firma_direccion = True
    prestamo.autorizado_dg = user
    prestamo.fecha_auth_dg = timezone.now()
    prestamo.estado = Prestamo.ESTADO_ACTIVO
    prestamo.save(update_fields=["firma_direccion", "autorizado_dg", "fecha_auth_dg", "estado", "actualizado_en"])
    generar_cuotas(prestamo)
    return prestamo


def prestamo_sin_cobros_cancelable(prestamo: Prestamo) -> bool:
    if prestamo.estado not in (Prestamo.ESTADO_APROBADO, Prestamo.ESTADO_ACTIVO):
        return False
    return prestamo.saldo_actual == prestamo.importe and not prestamo.cuotas.filter(
        Q(fecha_cobro__isnull=False)
        | Q(monto_cobrado__gt=0)
        | Q(estado__in=(PrestamoCuota.ESTADO_COBRADO, PrestamoCuota.ESTADO_PARCIAL))
    ).exists()


@transaction.atomic
def cancelar_prestamo(prestamo: Prestamo, user, *, sin_entrega: bool) -> Prestamo:
    if not can_manage_rrhh(user):
        raise PermissionDenied("Se requiere acceso de gestión de Capital Humano para cancelar préstamos.")

    prestamo = Prestamo.objects.select_for_update().get(pk=prestamo.pk)
    if prestamo.estado == Prestamo.ESTADO_CANCELADO:
        return prestamo
    if not sin_entrega:
        raise ValidationError("Confirma que el dinero no se entregó.")
    if not prestamo_sin_cobros_cancelable(prestamo):
        raise ValidationError("Solo puedes cancelar un préstamo aprobado que no tenga cobros registrados.")

    estado_anterior = prestamo.estado
    prestamo.estado = Prestamo.ESTADO_CANCELADO
    prestamo.saldo_actual = Decimal("0.00")
    prestamo.save(update_fields=["estado", "saldo_actual", "actualizado_en"])
    log_event(
        user, "cancelar", "Prestamo", str(prestamo.pk),
        {"folio": prestamo.folio, "estado_anterior": estado_anterior, "motivo": "desistimiento_sin_entrega"},
    )
    return prestamo


@transaction.atomic
def aplicar_cobro_manual(
    cuota: PrestamoCuota,
    monto: Decimal,
    user,
    nota: str = "",
    *,
    fuente: str = PrestamoCuota.FUENTE_MANUAL,
) -> PrestamoCuota:
    """
    Registra un cobro sobre una cuota y recalcula el saldo del préstamo.
    """
    prestamo = Prestamo.objects.select_for_update().get(pk=cuota.prestamo_id)
    if prestamo.estado == Prestamo.ESTADO_CANCELADO:
        raise ValidationError("Este préstamo está cancelado y sus cuotas ya no se pueden cobrar.")
    cuota.refresh_from_db()
    cuota.prestamo = prestamo
    monto = Decimal(str(monto or "0")).quantize(Decimal("0.01"))
    cuota.monto_cobrado = monto
    cuota.fecha_cobro = date.today()
    cuota.registrado_por = user
    cuota.fuente = fuente
    cuota.nota = nota

    if monto >= cuota.monto_esperado:
        cuota.estado = PrestamoCuota.ESTADO_COBRADO
    elif monto > 0:
        cuota.estado = PrestamoCuota.ESTADO_PARCIAL
    else:
        cuota.estado = PrestamoCuota.ESTADO_OMITIDO

    cuota.save()
    cuota.prestamo.recalcular_saldo()
    return cuota
