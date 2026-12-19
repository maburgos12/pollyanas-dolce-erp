import logging
from datetime import date, timedelta

from celery import shared_task
from django.conf import settings
from django.contrib.auth import get_user_model
from django.core.exceptions import PermissionDenied, ValidationError
from django.core.mail import send_mail
from django.db import OperationalError, connection, transaction
from django.utils import timezone
from django.utils.html import strip_tags

from core.audit import log_event
from core.access import can_manage_submodule, can_view_module, group_name_variants
from core.email_rendering import render_email_to_string
from core.models import AuditLog
from pos_bridge.models import PointSyncJob
from pos_bridge.services.point_account_session_lock import point_account_session_lock

from .models import (
    AuditoriaEntregaCursor,
    BitacoraSalidaLlegada,
    CargaCombustibleUnidad,
    ConfigAlertaFlota,
    EventoRuta,
    LavadoUnidad,
    ReporteUnidad,
    Repartidor,
    RutaEntrega,
    ServicioRealizadoUnidad,
    Unidad,
)
from .services_combustible_auditoria import auditar_carga_combustible
from .services_auditoria_entregas import auditar_entregas_ruta
from .services_carga_ruta import (
    ERROR_SYNC_CARGA_VENCIDA,
    MODO_SYNC_CARGA_REPARTIDOR,
    VIGENCIA_SYNC_CARGA_REPARTIDOR,
    PointSyncUnavailableError,
    resumen_sync_carga_repartidor,
    sincronizar_checklist_carga_desde_point,
    RecargaCedisPendienteEnviado,
    RecargaCedisPointError,
    RecargaCedisSinLineasPoint,
    RecargaCedisSnapshotObsoleto,
    registrar_recarga_cedis,
    siguiente_parada_cedis_para_recarga,
)
from .services_rutas_control import (
    RECARGA_CEDIS_BACKOFF,
    RECARGA_CEDIS_LEASE_ENCOLADA,
    _actualizar_lease_recarga,
    _lease_token_recarga_es_actual,
    _reclamar_lease_recarga_para_procesar,
    detectar_gps_perdido,
    lease_recarga_cedis,
    lease_recarga_cedis_pendiente,
    repartidor_participa_en_ruta,
)

logger = logging.getLogger(__name__)


def _emails_de_grupo(nombre_grupo: str) -> list[str]:
    return list(
        get_user_model()
        .objects.filter(groups__name__in=group_name_variants(nombre_grupo), email__isnull=False)
        .exclude(email="")
        .values_list("email", flat=True)
        .distinct()
    )


def _emails_con_acceso_modulo(modulo: str) -> list[str]:
    usuarios = (
        get_user_model()
        .objects.filter(is_active=True)
        .exclude(email__isnull=True)
        .exclude(email="")
    )
    return sorted({usuario.email for usuario in usuarios if can_view_module(usuario, modulo)})


def _emails_de_usuarios(usuarios) -> list[str]:
    return list(
        usuarios.exclude(email__isnull=True)
        .exclude(email="")
        .values_list("email", flat=True)
        .distinct()
    )


def _from_email() -> str:
    return getattr(settings, "DEFAULT_FROM_EMAIL", "") or getattr(settings, "EMAIL_HOST_USER", "")


@shared_task(ignore_result=True)
def actualizar_carga_point_repartidor(*, job_id):
    solicitudes = PointSyncJob.objects.filter(pk=job_id, parameters__mode=MODO_SYNC_CARGA_REPARTIDOR)
    ahora = timezone.now()
    if not solicitudes.filter(
        status=PointSyncJob.STATUS_PENDING,
        started_at__gt=ahora - VIGENCIA_SYNC_CARGA_REPARTIDOR,
    ).update(status=PointSyncJob.STATUS_RUNNING, updated_at=ahora):
        return

    job = solicitudes.select_related("triggered_by").get()
    try:
        ruta = RutaEntrega.objects.get(pk=job.parameters["ruta_id"])
        vence_en = job.started_at + VIGENCIA_SYNC_CARGA_REPARTIDOR
        with point_account_session_lock(wait=False) as adquirido:
            if timezone.now() >= vence_en:
                raise ValidationError(ERROR_SYNC_CARGA_VENCIDA)
            if not adquirido:
                # Un despliegue puede retener Point mientras espera la salida del worker.
                solicitudes.filter(status=PointSyncJob.STATUS_RUNNING).update(
                    status=PointSyncJob.STATUS_PENDING, updated_at=timezone.now(),
                )
                actualizar_carga_point_repartidor.apply_async(
                    kwargs={"job_id": job.pk}, countdown=3, expires=vence_en,
                    retry=True, retry_policy={"max_retries": 0},
                )
                return
            desde_erp = job.parameters.get("origen") == "erp"
            if desde_erp and not isinstance(job.parameters.get("contexto"), dict):
                raise ValidationError("Falta el contexto de la carga. Solicita una nueva actualización.")
            sincronizar_checklist_carga_desde_point(
                ruta=ruta, user=job.triggered_by, desde_repartidor=not desde_erp,
                recarga_cedis_id=job.parameters.get("recarga_cedis_id"),
                **({"solo_tramo_vigente": True, "contexto_erp": job.parameters.get("contexto")} if desde_erp else {}),
            )
        job.result_summary = resumen_sync_carga_repartidor(ruta, solicitud=job)
        job.status = PointSyncJob.STATUS_SUCCESS
    except PointSyncUnavailableError:
        job.error_message = "No se pudo conectar con Point. Vuelve a intentar la actualización."
    except ValidationError as exc:
        job.error_message = "; ".join(exc.messages)
    except (PermissionDenied, RutaEntrega.DoesNotExist):
        job.error_message = "La ruta ya no está disponible para actualizar la carga."
    except Exception:
        logger.exception("Falló la actualización Point de carga %s", job_id)
        job.error_message = "No se pudo actualizar la carga. Vuelve a intentarlo."

    if job.error_message:
        job.status = PointSyncJob.STATUS_FAILED
    job.finished_at = timezone.now()
    job.save(update_fields=["status", "result_summary", "error_message", "finished_at", "updated_at"])


@shared_task
def auditar_ticket_combustible(carga_id):
    try:
        return auditar_carga_combustible(carga_id)
    except CargaCombustibleUnidad.DoesNotExist:
        return {"estado": "no_encontrado", "carga_id": carga_id}


@shared_task
def detectar_gps_perdido_rutas(umbral_minutos: int = 10):
    fecha = timezone.localdate()
    rutas = RutaEntrega.objects.filter(
        fecha_ruta=fecha,
        estatus=RutaEntrega.ESTATUS_EN_RUTA,
    ).order_by("id")
    revisadas = rutas.count()
    eventos = []

    for ruta in rutas:
        with transaction.atomic():
            ruta_bloqueada = RutaEntrega.objects.select_for_update().get(pk=ruta.pk)
            evento = detectar_gps_perdido(ruta_bloqueada, umbral_minutos=umbral_minutos)
        if evento:
            eventos.append(evento.id)

    return {
        "fecha": fecha.isoformat(),
        "rutas_revisadas": revisadas,
        "eventos_gps_perdido": len(set(eventos)),
    }


@shared_task(name="logistica.tasks.regularizar_turnos_de_rutas_completadas")
def regularizar_turnos_de_rutas_completadas():
    fecha = timezone.localdate()
    ids = list(
        RutaEntrega.objects.filter(
            fecha_ruta__lt=fecha,
            estatus=RutaEntrega.ESTATUS_COMPLETADA,
            bitacora_salida__cerrada=False,
        )
        .exclude(bitacora_salida=None)
        .values_list("bitacora_salida_id", flat=True)
        .distinct()
    )
    regularizados = 0
    omitidos_ambiguos = 0

    for bitacora_id in ids:
        with transaction.atomic():
            bitacora = BitacoraSalidaLlegada.objects.select_for_update().get(pk=bitacora_id)
            if bitacora.cerrada:
                continue
            rutas = list(RutaEntrega.objects.select_for_update().filter(bitacora_salida=bitacora))
            if len(rutas) != 1 or rutas[0].estatus != RutaEntrega.ESTATUS_COMPLETADA or rutas[0].fecha_ruta >= fecha:
                omitidos_ambiguos += 1
                continue

            ruta = rutas[0]
            before = {
                "cerrada": False,
                "hora_llegada": bitacora.hora_llegada.isoformat() if bitacora.hora_llegada else None,
                "km_llegada": bitacora.km_llegada,
                "nivel_gas_llegada": bitacora.nivel_gas_llegada or "",
            }
            bitacora.cerrada = True
            bitacora.save(update_fields=["cerrada"])
            AuditLog.objects.create(
                action="REGULARIZACION_AUTOMATICA_TURNO",
                model="logistica.BitacoraSalidaLlegada",
                object_id=str(bitacora.id),
                payload={
                    "folio": bitacora.folio,
                    "ruta": ruta.folio,
                    "motivo": "Ruta vinculada completada en un día anterior con turno todavía abierto.",
                    "before": before,
                    "after": {**before, "cerrada": True},
                    "sin_datos_llegada_inventados": True,
                    "no_recorrido_imputado": True,
                    "origen": "tarea_automatica_logistica",
                },
            )
            regularizados += 1

    return {
        "fecha": fecha.isoformat(),
        "turnos_revisados": len(ids),
        "turnos_regularizados": regularizados,
        "turnos_omitidos_ambiguos": omitidos_ambiguos,
    }


@shared_task(
    name="logistica.tasks.procesar_recarga_cedis_automatica",
    bind=True,
    autoretry_for=(OperationalError,),
    retry_backoff=True,
    max_retries=3,
)
def procesar_recarga_cedis_automatica(
    self, *, ruta_id: int, parada_id: int, user_id: int | None = None, lease_token: str | None = None
):
    if not lease_token or not _lease_token_recarga_es_actual(
        ruta_id=ruta_id,
        parada_id=parada_id,
        lease_token=lease_token,
    ):
        return {
            "estado_sync": "OBSOLETA",
            "ruta_id": ruta_id,
            "parada_id": parada_id,
        }

    lock_adquirido = False
    if connection.vendor == "postgresql":
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_try_advisory_lock(%s, %s)", [ruta_id, parada_id])
            lock_adquirido = bool(cursor.fetchone()[0])
    if not lock_adquirido:
        return {
            "estado_sync": "EN_PROCESO",
            "ruta_id": ruta_id,
            "parada_id": parada_id,
        }

    try:
        lease = lease_recarga_cedis(ruta_id=ruta_id, parada_id=parada_id)
        contexto = lease.metadata.get("contexto_manual") if lease else None
        if contexto is not None:
            if not lease_recarga_cedis_pendiente(lease) or lease.metadata.get("lease_token") != lease_token:
                return {"estado_sync": "OBSOLETA"}
            # El candado externo se reclama fuera del lease EN_PROCESO para
            # que las esperas de Point mantengan la misma solicitud encolada.
            with point_account_session_lock(wait=False) as adquirido:
                if adquirido:
                    return _procesar_recarga_reclamada(
                        ruta_id=ruta_id, parada_id=parada_id, user_id=user_id,
                        lease_token=lease_token, contexto=contexto, notas=lease.metadata.get("notas_manual"),
                    )
            if self.request.retries < self.max_retries:
                raise self.retry(countdown=15)
            _actualizar_lease_recarga(
                ruta_id=ruta_id, parada_id=parada_id, estado="FALLA_POINT_OCUPADO",
                estado_sync="POINT_OCUPADO", lease_token=lease_token,
            )
            return {"estado_sync": "POINT_OCUPADO"}
        return _procesar_recarga_reclamada(
            ruta_id=ruta_id, parada_id=parada_id, user_id=user_id, lease_token=lease_token,
        )
    finally:
        try:
            with connection.cursor() as cursor:
                cursor.execute("SELECT pg_advisory_unlock(%s, %s)", [ruta_id, parada_id])
        except Exception:
            logger.exception("No se pudo liberar el candado de recarga CEDIS para ruta=%s parada=%s.", ruta_id, parada_id)
            connection.close()


def _procesar_recarga_reclamada(*, ruta_id, parada_id, user_id, lease_token, contexto=None, notas=None):
    reclamada, estado_lease = _reclamar_lease_recarga_para_procesar(
        ruta_id=ruta_id,
        parada_id=parada_id,
        lease_token=lease_token,
        user_id=user_id,
    )
    if not reclamada:
        return {
            "estado_sync": estado_lease,
            "ruta_id": ruta_id,
            "parada_id": parada_id,
        }

    ruta = RutaEntrega.objects.get(pk=ruta_id)
    parada = ruta.paradas.filter(pk=parada_id).first() if contexto is not None else ruta.paradas.get(pk=parada_id)
    user = get_user_model().objects.filter(pk=user_id).first() if user_id is not None else None
    opciones = {}
    if contexto is not None:
        repartidor = Repartidor.objects.filter(user_id=user_id).first() if user else None
        autorizado = user and user.is_active and (
            can_manage_submodule(user, "logistica", "rutas")
            or repartidor_participa_en_ruta(ruta=ruta, repartidor=repartidor)
        )
        siguiente = siguiente_parada_cedis_para_recarga(ruta)
        if parada is None or not autorizado or siguiente != parada or ruta.estatus != RutaEntrega.ESTATUS_EN_RUTA:
            _actualizar_lease_recarga(
                ruta_id=ruta_id, parada_id=parada_id, estado="OBSOLETA",
                estado_sync="OBSOLETA", lease_token=lease_token,
            )
            return {"estado_sync": "OBSOLETA"}
        opciones["contexto_recarga"] = contexto
    try:
        evento = registrar_recarga_cedis(
            ruta=ruta,
            parada=parada,
            user=user,
            notas=notas or "Recarga CEDIS reconciliada automáticamente al confirmar permanencia.",
            **opciones,
        )
    except (RecargaCedisPendienteEnviado, RecargaCedisSinLineasPoint, RecargaCedisPointError) as exc:
        _actualizar_lease_recarga(
            ruta_id=ruta_id,
            parada_id=parada_id,
            estado="BACKOFF",
            estado_sync=exc.estado_sync,
            proximo_intento_duracion=RECARGA_CEDIS_BACKOFF,
            lease_token=lease_token,
        )
        return {
            "estado_sync": exc.estado_sync,
            "ruta_id": ruta_id,
            "parada_id": parada_id,
        }
    except OperationalError:
        _actualizar_lease_recarga(
            ruta_id=ruta_id,
            parada_id=parada_id,
            estado="ENCOLADA",
            lease_duracion=RECARGA_CEDIS_LEASE_ENCOLADA,
            lease_token=lease_token,
        )
        raise
    except Exception as exc:
        if contexto is not None and isinstance(exc, RecargaCedisSnapshotObsoleto):
            _actualizar_lease_recarga(
                ruta_id=ruta_id, parada_id=parada_id, estado="OBSOLETA",
                estado_sync="OBSOLETA", lease_token=lease_token,
            )
            return {"estado_sync": "OBSOLETA"}
        _actualizar_lease_recarga(
            ruta_id=ruta_id,
            parada_id=parada_id,
            estado="BACKOFF",
            estado_sync=getattr(exc, "estado_sync", "ERROR_NO_CLASIFICADO"),
            proximo_intento_duracion=RECARGA_CEDIS_BACKOFF,
            error=exc,
            lease_token=lease_token,
        )
        raise

    estado_sync = (evento.metadata or {}).get("estado_sync", "ACTUALIZADO")
    _actualizar_lease_recarga(
        ruta_id=ruta_id,
        parada_id=parada_id,
        estado="SUPERADA",
        estado_sync=estado_sync,
        lease_token=lease_token,
    )
    if contexto is not None:
        log_event(
            user, "CREATE", "logistica.EventoRuta", str(parada.id),
            {"ruta": ruta.folio, "parada": parada.id, "tipo": EventoRuta.TIPO_RECARGA_CEDIS, "evento": evento.id},
        )
    return {
        "estado_sync": estado_sync,
        "evento_id": evento.id,
    }


@shared_task(
    name="logistica.tasks.auditar_entregas_ruta_task",
    autoretry_for=(OperationalError,),
    retry_backoff=True,
    retry_backoff_max=300,
    retry_jitter=True,
    max_retries=3,
)
def auditar_entregas_ruta_task(ruta_id: int | None = None, fecha: str | None = None):
    if ruta_id is not None or fecha:
        fecha_ruta = date.fromisoformat(fecha) if fecha else None
        return auditar_entregas_ruta(ruta_id=ruta_id, fecha=fecha_ruta)
    hoy = timezone.localdate()
    with transaction.atomic():
        cursor, _ = AuditoriaEntregaCursor.objects.select_for_update().get_or_create(clave="entregas_ruta")
        inicio = cursor.ultima_fecha_exitosa + timedelta(days=1) if cursor.ultima_fecha_exitosa else hoy - timedelta(days=1)
    fechas = []
    actual = inicio
    while actual <= hoy:
        fechas.append(actual)
        actual += timedelta(days=1)
    resultados = []
    for fecha_operativa in fechas:
        resultado = auditar_entregas_ruta(fecha=fecha_operativa)
        resultados.append(resultado)
        with transaction.atomic():
            cursor = AuditoriaEntregaCursor.objects.select_for_update().get(clave="entregas_ruta")
            if cursor.ultima_fecha_exitosa is None or fecha_operativa > cursor.ultima_fecha_exitosa:
                cursor.ultima_fecha_exitosa = fecha_operativa
                cursor.save(update_fields=["ultima_fecha_exitosa", "actualizado_en"])
    return {
        "rutas_revisadas": sum(row["rutas_revisadas"] for row in resultados),
        "paradas_revisadas": sum(row["paradas_revisadas"] for row in resultados),
        "hallazgos": [item for row in resultados for item in row["hallazgos"]],
        "alertas_creadas": sum(row["alertas_creadas"] for row in resultados),
        "dry_run": False,
        "ventana_fechas": [item.isoformat() for item in fechas],
    }


@shared_task
def notificar_reporte_nuevo(reporte_id):
    try:
        reporte = ReporteUnidad.objects.select_related("unidad", "repartidor__user").get(pk=reporte_id)
    except ReporteUnidad.DoesNotExist:
        return {"enviado": False, "motivo": "reporte_no_encontrado", "reporte_id": reporte_id}

    context = {
        "reporte": reporte,
        "ticket_url": f"/logistica/tickets/?ticket={reporte.id}",
    }
    html_message = render_email_to_string("logistica/emails/reporte_nuevo.html", context)
    plain_message = strip_tags(html_message)
    from_email = _from_email()

    compras_emails = _emails_de_grupo("compras_logistica")
    dg_emails = _emails_de_grupo("dg") if reporte.severidad in ["urgente", "critico"] else []

    enviados = 0
    if compras_emails:
        send_mail(
            subject=f"Nuevo reporte de unidad {reporte.unidad.codigo}",
            message=plain_message,
            from_email=from_email,
            recipient_list=compras_emails,
            html_message=html_message,
            fail_silently=False,
        )
        enviados += 1

    if dg_emails:
        send_mail(
            subject=f"Reporte {reporte.get_severidad_display()} de unidad {reporte.unidad.codigo}",
            message=plain_message,
            from_email=from_email,
            recipient_list=dg_emails,
            html_message=html_message,
            fail_silently=False,
        )
        enviados += 1

    return {"enviado": bool(enviados), "grupos_notificados": enviados, "reporte_id": reporte.id}


@shared_task
def notificar_desvio_ruta_automatico(evento_id):
    try:
        evento = EventoRuta.objects.select_related("ruta__repartidor__user", "ruta__unidad_operativa").get(pk=evento_id)
    except EventoRuta.DoesNotExist:
        return {"enviado": False, "motivo": "evento_no_encontrado", "evento_id": evento_id}

    context = {
        "evento": evento,
        "control_url": "/logistica/rutas/control/",
    }
    html_message = render_email_to_string("logistica/emails/desvio_ruta.html", context)
    plain_message = strip_tags(html_message)
    from_email = _from_email()

    destinatarios = sorted(set(_emails_de_grupo("dg")) | set(_emails_con_acceso_modulo("logistica")))
    if not destinatarios:
        return {"enviado": False, "motivo": "sin_destinatarios", "evento_id": evento.id}

    send_mail(
        subject=f"Desvío de ruta detectado · {evento.ruta.folio}",
        message=plain_message,
        from_email=from_email,
        recipient_list=destinatarios,
        html_message=html_message,
        fail_silently=False,
    )
    return {"enviado": True, "destinatarios": len(destinatarios), "evento_id": evento.id}


@shared_task
def escalar_tickets_sin_respuesta():
    limite = timezone.now() - timedelta(hours=2)
    tickets = ReporteUnidad.objects.select_related("unidad", "repartidor__user").filter(
        estatus=ReporteUnidad.ESTATUS_ABIERTO,
        severidad__in=[ReporteUnidad.SEVERIDAD_URGENTE, ReporteUnidad.SEVERIDAD_CRITICO],
        fecha_reporte__lte=limite,
        notificacion_escalada=False,
    )
    ticket_ids = list(tickets.values_list("id", flat=True))
    if not ticket_ids:
        return {"escalados": 0}

    dg_emails = _emails_de_grupo("dg")
    if dg_emails:
        html_message = render_email_to_string("logistica/emails/escalado.html", {"tickets": tickets})
        send_mail(
            subject="Escalado de tickets de logística sin respuesta",
            message=strip_tags(html_message),
            from_email=_from_email(),
            recipient_list=dg_emails,
            html_message=html_message,
            fail_silently=False,
        )

    actualizados = ReporteUnidad.objects.filter(id__in=ticket_ids).update(notificacion_escalada=True)
    return {"escalados": actualizados}


def _config_alerta(tipo: str):
    try:
        return ConfigAlertaFlota.objects.prefetch_related("destinatarios").get(tipo=tipo, activa=True)
    except ConfigAlertaFlota.DoesNotExist:
        return None


def _dias_configurados(config: ConfigAlertaFlota) -> list[int]:
    return sorted({config.dias_anticipacion_1, config.dias_anticipacion_2, config.dias_anticipacion_3}, reverse=True)


@shared_task
def alertar_documentos_por_vencer():
    from .services_vencimientos import procesar_avisos_vencimiento

    return procesar_avisos_vencimiento()


@shared_task
def alertar_servicios_proximos():
    config = _config_alerta("servicio_proximo")
    if not config:
        return {"enviadas": 0, "motivo": "config_no_activa"}

    hoy = timezone.localdate()
    emails = _emails_de_usuarios(config.destinatarios.all())
    if not emails:
        return {"enviadas": 0, "motivo": "sin_destinatarios"}

    enviadas = 0
    for dias in _dias_configurados(config):
        fecha_objetivo = hoy + timedelta(days=dias)
        servicios = ServicioRealizadoUnidad.objects.vigentes().select_related("unidad", "tipo_servicio").filter(
            proxima_fecha=fecha_objetivo
        )
        for servicio in servicios:
            html_message = render_email_to_string(
                "logistica/emails/alerta_servicio.html",
                {
                    "servicio": servicio,
                    "dias_restantes": dias,
                    "unidad": servicio.unidad,
                    "km_actual": None,
                    "alerta_tipo": "fecha",
                },
            )
            subject = (
                f"SERVICIO HOY - {servicio.unidad.codigo} · {servicio.tipo_servicio.nombre}"
                if dias == 0
                else f"Servicio próximo - {servicio.unidad.codigo} · {servicio.tipo_servicio.nombre} · en {dias} días"
            )
            send_mail(
                subject=subject,
                message=strip_tags(html_message),
                from_email=_from_email(),
                recipient_list=emails,
                html_message=html_message,
                fail_silently=False,
            )
            enviadas += 1

    servicios_por_km = ServicioRealizadoUnidad.objects.vigentes().select_related("unidad", "tipo_servicio").filter(
        proximos_km__isnull=False
    )
    for servicio in servicios_por_km:
        km_actual = (
            BitacoraSalidaLlegada.objects.filter(
                unidad=servicio.unidad,
                cerrada=True,
                km_llegada__isnull=False,
            )
            .order_by("-hora_llegada", "-fecha")
            .values_list("km_llegada", flat=True)
            .first()
        )
        if km_actual is None or km_actual < servicio.proximos_km - 500:
            continue

        vencido = km_actual >= servicio.proximos_km
        html_message = render_email_to_string(
            "logistica/emails/alerta_servicio.html",
            {
                "servicio": servicio,
                "dias_restantes": None,
                "unidad": servicio.unidad,
                "km_actual": km_actual,
                "alerta_tipo": "km",
            },
        )
        subject = (
            f"Servicio VENCIDO por km - {servicio.unidad.codigo} · {servicio.tipo_servicio.nombre}"
            if vencido
            else f"Servicio próximo por km - {servicio.unidad.codigo} · {servicio.tipo_servicio.nombre}"
        )
        send_mail(
            subject=subject,
            message=strip_tags(html_message),
            from_email=_from_email(),
            recipient_list=emails,
            html_message=html_message,
            fail_silently=False,
        )
        enviadas += 1

    return {"enviadas": enviadas}


@shared_task
def alertar_lavados_pendientes():
    config = _config_alerta("lavado_pendiente")
    if not config:
        return {"enviadas": 0, "motivo": "config_no_activa"}

    emails = _emails_de_usuarios(config.destinatarios.all())
    if not emails:
        return {"enviadas": 0, "motivo": "sin_destinatarios"}

    hoy = timezone.localdate()
    limite = hoy - timedelta(days=15)
    enviadas = 0

    for unidad in Unidad.objects.filter(activa=True).order_by("codigo"):
        ultimo_lavado = LavadoUnidad.objects.filter(unidad=unidad).order_by("-fecha").first()
        if ultimo_lavado and ultimo_lavado.fecha >= limite:
            continue

        dias_sin_lavar = (hoy - ultimo_lavado.fecha).days if ultimo_lavado else None
        html_message = render_email_to_string(
            "logistica/emails/alerta_lavado.html",
            {
                "unidad": unidad,
                "dias_sin_lavar": dias_sin_lavar,
                "ultimo_lavado": ultimo_lavado.fecha if ultimo_lavado else None,
            },
        )
        subject = (
            f"Lavado pendiente - {unidad.codigo} · {dias_sin_lavar} días sin lavar"
            if ultimo_lavado
            else f"Sin registro de lavado - {unidad.codigo}"
        )
        send_mail(
            subject=subject,
            message=strip_tags(html_message),
            from_email=_from_email(),
            recipient_list=emails,
            html_message=html_message,
            fail_silently=False,
        )
        enviadas += 1

    return {"enviadas": enviadas}
