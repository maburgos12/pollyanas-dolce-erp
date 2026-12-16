"""Gestión de la jornada semanal desde la ficha de un empleado."""

from dataclasses import dataclass
from datetime import date, timedelta
from hashlib import sha256
from uuid import uuid4
import re

from django.core.exceptions import PermissionDenied, ValidationError
from django.db import transaction
from django.db.models import Q
from django.utils import timezone

from core.access import can_manage_rrhh
from core.audit import log_event

from .models import (AsignacionJornadaEmpleado, Empleado,
                     JornadaSemanal, JornadaSemanalDia, Turno)
from .services_turnos import asignar_jornada_empleado


@dataclass(frozen=True)
class ResultadoJornada:
    cambio: bool
    mensaje: str
    asignacion: AsignacionJornadaEmpleado | None


def _fecha_desde_post(valor):
    if not valor or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", valor):
        raise ValidationError({"jornada_fecha_inicio": "Indica una fecha de inicio válida (AAAA-MM-DD)."})
    try:
        return date.fromisoformat(valor)
    except ValueError as exc:
        raise ValidationError({"jornada_fecha_inicio": "Indica una fecha de inicio válida (AAAA-MM-DD)."}) from exc


@transaction.atomic
def aplicar_jornada_desde_post(*, empleado, post, actor, creacion=False):
    if not can_manage_rrhh(actor):
        raise PermissionDenied("No tienes permisos para gestionar jornadas de RRHH")
    if "jornada_gestion_presente" not in post:
        return ResultadoJornada(False, "Jornada sin cambios.", None)

    jornada_id = (post.get("jornada_id") or "").strip()
    if not jornada_id and creacion:
        return ResultadoJornada(False, "Empleado registrado sin jornada semanal.", None)

    # La ficha envía el selector vigente aun al editar otros datos. Solo ese
    # valor, o ambos lados sin jornada, permite omitir fecha y motivo.
    fecha_raw = (post.get("jornada_fecha_inicio") or "").strip()
    motivo_raw = (post.get("jornada_motivo") or "").strip()
    if not creacion and not fecha_raw and not motivo_raw:
        hoy = timezone.localdate()
        vigente_actual = AsignacionJornadaEmpleado.objects.filter(
            empleado_id=empleado.pk, fecha_inicio__lte=hoy
        ).filter(Q(fecha_fin__isnull=True) | Q(fecha_fin__gte=hoy)).order_by("-fecha_inicio", "-pk").first()
        if not jornada_id and vigente_actual is None:
            return ResultadoJornada(False, "Jornada sin cambios.", None)
        if vigente_actual and jornada_id == str(vigente_actual.jornada_id):
            return ResultadoJornada(False, "Jornada sin cambios.", vigente_actual)

    Empleado.objects.select_for_update().get(pk=empleado.pk)
    if not jornada_id and not fecha_raw and not AsignacionJornadaEmpleado.objects.filter(empleado_id=empleado.pk).exists():
        return ResultadoJornada(False, "El empleado ya estaba sin jornada semanal.", None)

    if creacion and jornada_id and not fecha_raw and empleado.fecha_ingreso:
        fecha_inicio = empleado.fecha_ingreso
    else:
        fecha_inicio = _fecha_desde_post(fecha_raw)
    if empleado.fecha_ingreso and fecha_inicio < empleado.fecha_ingreso:
        raise ValidationError({"jornada_fecha_inicio": "El inicio de la jornada no puede ser anterior al ingreso."})

    vigentes = list(
        AsignacionJornadaEmpleado.objects.select_for_update()
        .filter(empleado_id=empleado.pk, fecha_inicio__lte=fecha_inicio)
        .filter(Q(fecha_fin__isnull=True) | Q(fecha_fin__gte=fecha_inicio))
        .order_by("-fecha_inicio", "-pk")[:2]
    )
    if len(vigentes) > 1:
        raise ValidationError({"jornada_fecha_inicio": "Hay jornadas traslapadas; revisa el historial antes de cambiarla."})
    vigente = vigentes[0] if vigentes else None
    if not jornada_id and not vigente:
        return ResultadoJornada(False, "El empleado ya estaba sin jornada semanal.", None)

    motivo = (post.get("jornada_motivo") or "").strip()
    if not motivo:
        raise ValidationError({"jornada_motivo": "Indica el motivo del cambio de jornada."})

    jornada = None
    if jornada_id:
        if not jornada_id.isdigit():
            raise ValidationError({"jornada_id": "Selecciona una jornada semanal válida."})
        jornada = JornadaSemanal.objects.filter(pk=int(jornada_id), activo=True).first()
        if jornada is None:
            raise ValidationError({"jornada_id": "Selecciona una jornada semanal activa."})

    if vigente and fecha_inicio <= vigente.fecha_inicio:
        if jornada and fecha_inicio == vigente.fecha_inicio and vigente.jornada_id == jornada.pk:
            return ResultadoJornada(False, "La jornada ya estaba asignada.", vigente)
        raise ValidationError({"jornada_fecha_inicio": "El cambio debe iniciar después de la jornada vigente."})

    if vigente:
        fin_anterior = vigente.fecha_fin
        vigente.fecha_fin = fecha_inicio - timedelta(days=1)
        vigente.full_clean()
        vigente.save(update_fields=["fecha_fin"])
        log_event(actor, "UPDATE", "rrhh.AsignacionJornadaEmpleado", str(vigente.pk), {
            "tipo": "cambio" if jornada else "cierre",
            "empleado_id": empleado.pk,
            "asignacion_id": vigente.pk,
            "jornada_id": vigente.jornada_id,
            "fecha_inicio": vigente.fecha_inicio.isoformat(),
            "fecha_fin_anterior": fin_anterior.isoformat() if fin_anterior else None,
            "fecha_fin_nueva": vigente.fecha_fin.isoformat(),
            "motivo": motivo,
        })

    if jornada is None:
        return ResultadoJornada(True, "Jornada semanal cerrada.", None)

    asignacion = asignar_jornada_empleado(
        empleado=empleado, jornada=jornada, fecha_inicio=fecha_inicio,
        fecha_fin=None, motivo=motivo, actor=actor,
    )
    log_event(actor, "CREATE", "rrhh.AsignacionJornadaEmpleado", str(asignacion.pk), {
        "tipo": "asignacion",
        "empleado_id": empleado.pk,
        "asignacion_id": asignacion.pk,
        "jornada_id": jornada.pk,
        "fecha_inicio": fecha_inicio.isoformat(),
        "fecha_fin": None,
        "motivo": motivo,
    })
    return ResultadoJornada(True, "Jornada semanal actualizada.", asignacion)


def revision_jornada_personal(empleado):
    """Huella de las asignaciones, incluidas las que aún no entran en vigor."""
    campos = ("pk", "fecha_inicio", "fecha_fin")
    semanas = list(empleado.jornadas_asignadas.order_by("pk").values_list(*campos, "jornada_id"))
    turnos = list(empleado.turnos_asignados.order_by("pk").values_list(*campos, "turno_id"))
    return sha256(repr((empleado.pk, empleado.fecha_ingreso, semanas, turnos)).encode()).hexdigest()


@transaction.atomic
def guardar_jornada_personal(*, empleado, actor, fecha, fin, motivo, revision, turnos, correccion_id=None):
    if not can_manage_rrhh(actor):
        raise PermissionDenied("No tienes permisos para gestionar jornadas de RRHH.")
    empleado = Empleado.objects.select_for_update().get(pk=empleado.pk)
    if not empleado.activo or fecha < empleado.fecha_ingreso:
        raise ValidationError("La jornada debe iniciar a partir del ingreso de una persona activa.")
    if len(turnos) != 7 or (fin and fin < fecha) or not motivo.strip():
        raise ValidationError("Indica los siete días, la vigencia y el motivo.")
    asignaciones = empleado.jornadas_asignadas.select_for_update(of=("self",)).select_related("jornada")
    existente = asignaciones.filter(fecha_inicio=fecha).first()
    es_historica = fecha < timezone.localdate()
    audit_correccion = {}
    if correccion_id is not None and (
        not existente or existente.pk != correccion_id or not es_historica or existente.fecha_fin != fin
    ):
        raise ValidationError("La corrección debe conservar la vigencia de la jornada seleccionada.")
    if existente:
        guardados = [dia.turno for dia in existente.jornada.dias.select_related("turno").order_by("dia_semana")]
        if existente.fecha_fin == fin and existente.motivo == motivo and len(guardados) == 7 and all(
            (guardado is not None and guardado.nombre == "Horario personal" and
             (guardado.hora_entrada, guardado.hora_salida) == previsto)
            if isinstance(previsto, tuple) else guardado == previsto
            for guardado, previsto in zip(guardados, turnos)
        ):
            return "La jornada ya estaba guardada."
        if es_historica and correccion_id is None:
            raise ValidationError("Ya existe una jornada con ese inicio. Abre la semana correspondiente y elige Corregir jornada.")
        if correccion_id is not None:
            audit_correccion = {
                "motivo_anterior": existente.motivo,
                "horario_anterior_por_dia": [
                    {"turno_id": t.pk, "entrada": t.hora_entrada.isoformat(), "salida": t.hora_salida.isoformat()}
                    if t else None for t in guardados
                ],
            }
    if revision_jornada_personal(empleado) != revision:
        raise ValidationError("Las asignaciones cambiaron. Abre de nuevo el horario antes de guardar.")
    actual = existente or asignaciones.filter(fecha_inicio__lt=fecha).filter(
        Q(fecha_fin__isnull=True) | Q(fecha_fin__gte=fecha)
    ).first()
    futura = asignaciones.filter(fecha_inicio__gt=fecha).order_by("fecha_inicio").first()
    if futura and (fin is None or fin >= futura.fecha_inicio):
        raise ValidationError("El cambio se cruza con una jornada posterior. Indica un fin anterior al próximo cambio.")
    fin_original = actual.fecha_fin if actual else None
    jornada_original = actual.jornada if actual else None
    if actual and not existente:
        actual.fecha_fin = fecha - timedelta(days=1)
        actual.full_clean()
        actual.save(update_fields=["fecha_fin"])
        log_event(actor, "UPDATE", "rrhh.AsignacionJornadaEmpleado", str(actual.pk), {
            "tipo": "cierre_por_jornada_personal", "empleado_id": empleado.pk,
            "fecha_fin_anterior": fin_original.isoformat() if fin_original else None,
            "fecha_fin_nueva": actual.fecha_fin.isoformat(), "motivo": motivo,
        })

    jornada = JornadaSemanal.objects.create(
        nombre=f"Jornada personal · {empleado.pk} · {uuid4().hex[:12]}",
        descripcion="Jornada individual registrada desde Horarios", activo=False,
    )
    personales = {
        horas: Turno.objects.create(
            nombre="Horario personal", hora_entrada=horas[0], hora_salida=horas[1],
            activo=False, deteccion_por_checada=False,
        ) for horas in dict.fromkeys(t for t in turnos if isinstance(t, tuple))
    }
    dias = [
        JornadaSemanalDia(jornada=jornada, dia_semana=i, turno=personales.get(turno, turno))
        for i, turno in enumerate(turnos)
    ]
    JornadaSemanalDia.objects.bulk_create(dias)
    if existente:
        existente.jornada = jornada
        existente.fecha_fin = fin
        existente.motivo = motivo
        campos = ["jornada", "fecha_fin", "motivo"]
        if correccion_id is None:
            existente.creado_por = actor
            campos.append("creado_por")
        existente.full_clean()
        existente.save(update_fields=campos)
        asignacion = existente
    else:
        asignacion = asignar_jornada_empleado(
            empleado=empleado, jornada=jornada, fecha_inicio=fecha, fecha_fin=fin, motivo=motivo, actor=actor,
        )
    log_event(actor, "UPDATE" if existente else "CREATE", "rrhh.AsignacionJornadaEmpleado", str(asignacion.pk), {
        "tipo": "correccion_jornada_historica" if correccion_id is not None else "jornada_personal",
        "empleado_id": empleado.pk, "jornada_id": jornada.pk,
        "jornada_anterior_id": jornada_original.pk if jornada_original else None,
        "fecha_fin_anterior": fin_original.isoformat() if fin_original else None,
        "fecha_inicio": fecha.isoformat(), "fecha_fin": fin.isoformat() if fin else None,
        "turno_por_dia": [dia.turno_id for dia in dias], "motivo": motivo, **audit_correccion,
    })
    if actual and fin and (fin_original is None or fin < fin_original):
        reanudada = asignar_jornada_empleado(
            empleado=empleado, jornada=jornada_original, fecha_inicio=fin + timedelta(days=1),
            fecha_fin=fin_original, motivo="Reanudación después de una jornada temporal", actor=actor,
        )
        if actual.proteger_reingesta_historica:
            reanudada.proteger_reingesta_historica = True
            reanudada.save(update_fields=["proteger_reingesta_historica"])
        log_event(actor, "CREATE", "rrhh.AsignacionJornadaEmpleado", str(reanudada.pk), {
            "tipo": "reanudacion", "empleado_id": empleado.pk, "jornada_id": jornada_original.pk,
            "fecha_inicio": reanudada.fecha_inicio.isoformat(),
            "fecha_fin": reanudada.fecha_fin.isoformat() if reanudada.fecha_fin else None,
        })
    return "Jornada histórica corregida." if correccion_id is not None else "Jornada personal guardada."
