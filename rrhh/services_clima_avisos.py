"""Invitaciones de clima por WhatsApp, cerradas hasta habilitación explícita."""

import os
import hmac
import hashlib
from datetime import timedelta

from django.conf import settings
from django.db import transaction
from django.urls import reverse
from django.utils import timezone

from core import whatsapp
from core.contactos import normalizar_telefono
from core.notificaciones import PUBLIC_BASE_URL

from .models import AvisoClima, Empleado, ParticipanteClima


PLANTILLAS = {
    AvisoClima.INVITACION: "clima_laboral_invitacion_v2",
    AvisoClima.RECORDATORIO: "clima_laboral_recordatorio_v2",
    AvisoClima.CONFIRMACION: "clima_laboral_confirmacion_v1",
}


def _habilitado():
    return os.getenv("CLIMA_META_ENVIOS_HABILITADOS", "").lower() in {"1", "true", "yes", "on"}


def _pausa_vigente(campana):
    ultimo = (campana.eventos.filter(accion__in={"PAUSAR_VERIFICACION", "REANUDAR_VERIFICADA"})
              .order_by("-id").values_list("accion", flat=True).first())
    return ultimo == "PAUSAR_VERIFICACION"


def digest_telefono(telefono):
    return hmac.new(settings.SECRET_KEY.encode(), f"clima:{telefono}".encode(), hashlib.sha256).hexdigest()


def procesar_avisos_clima(campana_id=None):
    """Una invitación y un recordatorio máximo por persona y campaña."""
    from .services_clima_meta import conciliar_estado, conciliar_pendientes_recientes, limpiar_pendientes

    conciliar_pendientes_recientes()
    limpiar_pendientes()
    if not _habilitado():
        return {"estado": "deshabilitado", "procesados": 0}
    procesados = 0
    candidatos = ParticipanteClima.objects.filter(
        envio_whatsapp_autorizado=True,
        respondio=False,
        empleado__activo=True,
        empleado__tipo_personal=Empleado.TIPO_POLLYANA,
        campana__recepcion_habilitada=True,
        campana__envio_solicitado_en__isnull=False,
        campana__fecha_cierre__gte=timezone.localdate(),
    )
    if campana_id is not None:
        candidatos = candidatos.filter(campana_id=campana_id)
    candidatos = candidatos.values_list("pk", flat=True)
    for pk in candidatos.iterator():
        envio = _preparar_aviso(pk)
        if envio:
            aviso_id, telefono, plantilla, parametros = envio
            vigente = (ParticipanteClima.objects.select_related("empleado", "campana")
                       .filter(pk=pk, respondio=False, envio_whatsapp_autorizado=True,
                               empleado__activo=True, empleado__tipo_personal=Empleado.TIPO_POLLYANA,
                               campana__recepcion_habilitada=True,
                               campana__envio_solicitado_en__isnull=False,
                               campana__fecha_cierre__gte=timezone.localdate()).first())
            if (not vigente or normalizar_telefono(vigente.empleado.telefono) != telefono
                    or _pausa_vigente(vigente.campana)
                    or not hmac.compare_digest(vigente.telefono_autorizado_digest, digest_telefono(telefono))):
                AvisoClima.objects.filter(pk=aviso_id, estado="INCIERTO").update(estado="SIN_CANAL")
                continue
            try:
                resultado = whatsapp.enviar_plantilla(
                    telefono=telefono, plantilla=plantilla, parametros=parametros,
                )
            except Exception:
                # El estado queda INCIERTO; una caída tampoco reenvía automáticamente.
                procesados += 1
                continue
            AvisoClima.objects.filter(pk=aviso_id).update(
                estado=resultado.estado, referencia_externa=resultado.referencia,
            )
            if resultado.referencia:
                conciliar_estado(aviso_id)
            procesados += 1
    confirmaciones = AvisoClima.objects.filter(tipo=AvisoClima.CONFIRMACION, estado="PENDIENTE", participante__campana__envio_solicitado_en__isnull=False)
    if campana_id is not None:
        confirmaciones = confirmaciones.filter(participante__campana_id=campana_id)
    for aviso_id in confirmaciones.values_list("pk", flat=True).iterator():
        procesados += int(enviar_confirmacion_clima(aviso_id))
    return {"estado": "ejecutado", "procesados": procesados}


def enviar_confirmacion_clima(aviso_id):
    """Confirma una respuesta ya guardada, sin incluir respuestas ni liga individual."""
    if not _habilitado():
        return False
    with transaction.atomic():
        aviso = (AvisoClima.objects.select_for_update(skip_locked=True)
                 .select_related("participante__campana", "participante__empleado")
                 .filter(pk=aviso_id, tipo=AvisoClima.CONFIRMACION, estado="PENDIENTE").first())
        if (not aviso or not aviso.participante.respondio or not aviso.participante.envio_whatsapp_autorizado
                or not aviso.participante.campana.envio_solicitado_en or _pausa_vigente(aviso.participante.campana)):
            return False
        if not aviso.participante.empleado.activo or aviso.participante.empleado.tipo_personal != Empleado.TIPO_POLLYANA:
            return False
        telefono = _telefono_unico(aviso.participante)
        if not telefono or not hmac.compare_digest(aviso.participante.telefono_autorizado_digest, digest_telefono(telefono)):
            return False
        aviso.estado = "INCIERTO"
        aviso.intentado_en = timezone.now()
        aviso.save(update_fields=["estado", "intentado_en"])
    try:
        resultado = whatsapp.enviar_plantilla(
            telefono=telefono, plantilla=PLANTILLAS[AvisoClima.CONFIRMACION], parametros=[],
        )
    except Exception:
        return True  # INCIERTO evita duplicar ante un timeout.
    AvisoClima.objects.filter(pk=aviso_id, estado="INCIERTO").update(
        estado=resultado.estado, referencia_externa=resultado.referencia,
    )
    if resultado.referencia:
        from .services_clima_meta import conciliar_estado
        conciliar_estado(aviso_id)
    return True


def _telefono_unico(participante):
    telefono = normalizar_telefono(participante.empleado.telefono)
    if not telefono:
        return None
    for otro in participante.campana.participantes.select_related("empleado").exclude(pk=participante.pk):
        if normalizar_telefono(otro.empleado.telefono) == telefono:
            return None
    return telefono


@transaction.atomic
def _preparar_aviso(pk):
    participante = (ParticipanteClima.objects.select_for_update(skip_locked=True)
                    .select_related("campana", "empleado").filter(pk=pk).first())
    if not participante or not _habilitado() or not participante.envio_whatsapp_autorizado:
        return False
    campana, empleado = participante.campana, participante.empleado
    if (participante.respondio or not empleado.activo or empleado.tipo_personal != Empleado.TIPO_POLLYANA
            or not campana.recepcion_habilitada or not campana.envio_solicitado_en
            or campana.fecha_cierre < timezone.localdate()
            or _pausa_vigente(campana)
            or campana.eventos.filter(accion="REANUDAR_VERIFICADA", detalle="SOLO_ENVIOS_DIRIGIDOS").exists()):
        return False
    telefono = _telefono_unico(participante)
    if not telefono or not hmac.compare_digest(participante.telefono_autorizado_digest, digest_telefono(telefono)):
        return False
    invitacion = AvisoClima.objects.filter(participante=participante, tipo=AvisoClima.INVITACION).first()
    if participante.acceso_version > 1:
        # La liga recuperada requiere su propio clic explícito. El intento
        # anterior no autoriza enviar automáticamente una nueva versión.
        reenvio = (campana.eventos.filter(
            participante=participante, accion="ENVIAR_LIGA_REEMITIDA",
            detalle__startswith=f"v{participante.acceso_version} ENVIADO",
        ).order_by("-id").first())
        if (not reenvio or reenvio.creado_en > timezone.now() - timedelta(days=3)
                or AvisoClima.objects.filter(participante=participante, tipo=AvisoClima.RECORDATORIO).exists()):
            return False
        tipo = AvisoClima.RECORDATORIO
    elif invitacion is None:
        tipo = AvisoClima.INVITACION
    elif (invitacion.estado == whatsapp.RESULTADO_ENVIADO and invitacion.entrega_estado != "FALLIDO"
          and invitacion.intentado_en <= timezone.now() - timedelta(days=3)
          and not AvisoClima.objects.filter(participante=participante, tipo=AvisoClima.RECORDATORIO).exists()):
        tipo = AvisoClima.RECORDATORIO
    else:
        return False
    aviso = AvisoClima.objects.create(participante=participante, tipo=tipo, estado="INCIERTO", intentado_en=timezone.now())
    from .services_clima_verificacion import token_participante
    token = token_participante(participante)
    liga = PUBLIC_BASE_URL + reverse("rrhh:clima_acceso_publico", args=[token])
    partes = participante.nombre.split()
    # shortcut: RRHH guarda dos apellidos antes del nombre en mayúsculas; usar un campo propio si cambia el padrón.
    primer_nombre = partes[2].capitalize() if len(partes) >= 3 and participante.nombre.isupper() else "equipo"
    return (aviso.pk, telefono, PLANTILLAS[tipo], [
        primer_nombre,
        campana.fecha_cierre.strftime("%d/%m/%Y"), liga,
    ])
