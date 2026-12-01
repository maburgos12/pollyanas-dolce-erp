"""Verificación de acceso y recuperación acotada de encuestas disputadas."""

import base64
import hashlib
import hmac
import logging
import os
import re
import secrets
import uuid
from datetime import timedelta

from cryptography.fernet import Fernet, InvalidToken
from django.conf import settings
from django.core import signing
from django.db import connection, transaction
from django.urls import reverse
from django.utils import timezone

from core import whatsapp
from core.notificaciones import PUBLIC_BASE_URL

from .models import AvisoClima, CodigoAccesoClima, DisputaAccesoClima, Empleado, EventoCampanaClima, ParticipanteClima, RespuestaClima
from .services_clima_avisos import PLANTILLAS, _habilitado, _telefono_unico, digest_telefono


logger = logging.getLogger(__name__)


class VerificacionClimaError(Exception):
    pass


def verificacion_habilitada():
    return os.getenv("CLIMA_VERIFICACION_HABILITADA", "").lower() in {"1", "true", "yes", "on"}


def verificacion_lista():
    """La reapertura exige canal y nombre de plantilla, además del interruptor."""
    return bool(verificacion_habilitada() and os.getenv("CLIMA_META_CODIGO_PLANTILLA", "").strip()
                and not whatsapp.configuracion_faltante())


def token_participante(participante):
    return signing.Signer(salt="rrhh.clima").sign(f"{participante.pk}:v{participante.acceso_version}")


def participante_del_token(token):
    try:
        valor = signing.Signer(salt="rrhh.clima").unsign(token)
    except signing.BadSignature as exc:
        raise VerificacionClimaError("Liga inválida") from exc
    match = re.fullmatch(r"(\d+)(?::v(\d+))?", valor)
    if not match:
        raise VerificacionClimaError("Liga inválida")
    participante = ParticipanteClima.objects.select_related("campana", "empleado").filter(pk=int(match[1])).first()
    version = int(match[2] or 1)
    if not participante or participante.acceso_version != version:
        raise VerificacionClimaError("Esta liga fue reemplazada")
    return participante


def _digest_codigo(participante, codigo):
    dato = f"clima-codigo:{participante.pk}:{participante.acceso_version}:{codigo}"
    return hmac.new(settings.SECRET_KEY.encode(), dato.encode(), hashlib.sha256).hexdigest()


def _fernet():
    llave = hashlib.sha256((settings.SECRET_KEY + ":clima-respuesta-ref:v1").encode()).digest()
    return Fernet(base64.urlsafe_b64encode(llave))


def cifrar_respuesta_ref(respuesta_id):
    return _fernet().encrypt(str(respuesta_id).encode()).decode()


def _descifrar_respuesta_ref(valor):
    try:
        return uuid.UUID(_fernet().decrypt(valor.encode()).decode())
    except (InvalidToken, ValueError) as exc:
        raise VerificacionClimaError("La referencia técnica de esta respuesta no se pudo validar") from exc


def _telefono_vigente(participante):
    telefono = _telefono_unico(participante)
    if (not telefono or not participante.empleado.activo
            or participante.empleado.tipo_personal != Empleado.TIPO_POLLYANA
            or not participante.envio_whatsapp_autorizado):
        return None
    if not hmac.compare_digest(participante.telefono_autorizado_digest, digest_telefono(telefono)):
        return None
    return telefono


def solicitar_codigo(participante_id):
    """Solo se llama tras pulsar el botón público; nunca desde un GET."""
    plantilla = os.getenv("CLIMA_META_CODIGO_PLANTILLA", "").strip()
    if not verificacion_habilitada() or not plantilla or whatsapp.configuracion_faltante():
        raise VerificacionClimaError("La verificación por WhatsApp aún no está disponible")
    with transaction.atomic():
        p = ParticipanteClima.objects.select_for_update().select_related("campana", "empleado").get(pk=participante_id)
        if ((not p.campana.recepcion_habilitada or p.campana.fecha_cierre < timezone.localdate())
                and not p.respondio):
            raise VerificacionClimaError("La campaña no está recibiendo respuestas")
        telefono = _telefono_vigente(p)
        if not telefono:
            raise VerificacionClimaError("Este contacto requiere revisión de RR. HH.")
        ahora = timezone.now()
        codigo_obj, creado = CodigoAccesoClima.objects.select_for_update().get_or_create(
            participante=p,
            defaults={"codigo_digest": "", "telefono_digest": "", "emitido_en": ahora,
                      "vence_en": ahora, "acceso_version": p.acceso_version},
        )
        if codigo_obj.dia_envios == timezone.localdate() and codigo_obj.envios_hoy >= 5:
            raise VerificacionClimaError("Se alcanzó el límite de códigos de hoy")
        if not creado and codigo_obj.estado_envio != "FALLIDO" and codigo_obj.emitido_en > ahora - timedelta(seconds=90):
            raise VerificacionClimaError("Espera un momento antes de pedir otro código")
        codigo = f"{secrets.randbelow(1_000_000):06d}"
        codigo_obj.codigo_digest = _digest_codigo(p, codigo)
        codigo_obj.telefono_digest = digest_telefono(telefono)
        codigo_obj.emitido_en = ahora
        codigo_obj.vence_en = ahora + timedelta(minutes=10)
        codigo_obj.intentos = 0
        codigo_obj.estado_envio = "INCIERTO"
        codigo_obj.acceso_version = p.acceso_version
        codigo_obj.envios_hoy = codigo_obj.envios_hoy + 1 if codigo_obj.dia_envios == timezone.localdate() else 1
        codigo_obj.dia_envios = timezone.localdate()
        codigo_obj.save()
        codigo_id = codigo_obj.pk
    try:
        resultado = whatsapp.enviar_plantilla(telefono=telefono, plantilla=plantilla, parametros=[codigo],
                                               codigo_autenticacion=True)
    except Exception as exc:
        logger.warning("Envío de código de clima incierto: %s", type(exc).__name__)
        raise VerificacionClimaError("No pudimos confirmar el envío del código. Si te llega, puedes usarlo aquí.") from exc
    CodigoAccesoClima.objects.filter(pk=codigo_id, codigo_digest=_digest_codigo(p, codigo)).update(estado_envio=resultado.estado)
    if resultado.estado == whatsapp.RESULTADO_FALLIDO or resultado.estado == whatsapp.RESULTADO_SIN_CANAL:
        raise VerificacionClimaError("Meta no aceptó el código. Inténtalo más tarde")
    return telefono[-4:]


def verificar_codigo(participante, codigo, request):
    error = None
    with transaction.atomic():
        participante = ParticipanteClima.objects.select_for_update().select_related("empleado").get(pk=participante.pk)
        reto = CodigoAccesoClima.objects.select_for_update().filter(participante=participante).first()
        telefono = _telefono_vigente(participante)
        if (not reto or not telefono or reto.acceso_version != participante.acceso_version
                or reto.telefono_digest != digest_telefono(telefono)
                or reto.vence_en <= timezone.now() or reto.intentos >= 5
                or reto.estado_envio in {whatsapp.RESULTADO_FALLIDO, whatsapp.RESULTADO_SIN_CANAL}):
            raise VerificacionClimaError("El código ya no es válido. Solicita otro")
        reto.intentos += 1
        reto.save(update_fields=["intentos"])
        if not hmac.compare_digest(reto.codigo_digest, _digest_codigo(participante, codigo.strip())):
            error = "El código es incorrecto"
        else:
            reto.delete()
            participante.whatsapp_verificado_en = timezone.now()
            participante.save(update_fields=["whatsapp_verificado_en"])
    if error:
        raise VerificacionClimaError(error)
    request.session["clima_verificado"] = {
        "participante": participante.pk, "version": participante.acceso_version,
        "telefono_digest": digest_telefono(telefono),
        "vence": int((timezone.now() + timedelta(hours=1)).timestamp()),
    }


def acceso_verificado(participante, request):
    dato = request.session.get("clima_verificado") or {}
    telefono = _telefono_vigente(participante)
    return bool(telefono and dato.get("participante") == participante.pk
                and dato.get("version") == participante.acceso_version
                and dato.get("telefono_digest") == digest_telefono(telefono)
                and dato.get("vence", 0) > int(timezone.now().timestamp()))


@transaction.atomic
def registrar_disputa(participante):
    ParticipanteClima.objects.filter(pk=participante.pk, respondio=True).update(autoria_confirmada_en=None)
    disputa, _ = DisputaAccesoClima.objects.get_or_create(participante=participante)
    if disputa.estado == "REABIERTA":
        disputa.estado = "PENDIENTE"
        disputa.reportada_en = timezone.now()
        disputa.resuelta_en = None
        disputa.resuelta_por = None
        disputa.save(update_fields=["estado", "reportada_en", "resuelta_en", "resuelta_por"])
    return disputa


@transaction.atomic
def reabrir_disputa(participante_id, actor):
    p = ParticipanteClima.objects.select_for_update().select_related("campana").get(pk=participante_id)
    disputa = DisputaAccesoClima.objects.select_for_update().filter(participante=p, estado="PENDIENTE").first()
    if not p.respondio or not disputa:
        raise VerificacionClimaError("No hay una respuesta disputada y verificada para reabrir")
    if p.respuesta_ref_cifrada:
        respuesta_id = _descifrar_respuesta_ref(p.respuesta_ref_cifrada)
        respuestas = list(RespuestaClima.objects.select_for_update().only("id", "excluida_de_resultados", "excluida_en")
                         .filter(pk=respuesta_id, campana=p.campana, excluida_de_resultados=False))
    else:
        # Recuperación de registros previos al recibo cifrado. Nunca leer el contenido.
        with connection.cursor() as cursor:
            cursor.execute("""SELECT r.id FROM rrhh_respuestaclima r
                JOIN rrhh_participanteclima p ON r.xmin = p.xmin
                WHERE p.id = %s AND r.campana_id = p.campana_id
                  AND r.excluida_de_resultados = FALSE FOR UPDATE OF r""", [p.pk])
            ids = [fila[0] for fila in cursor.fetchall()]
        respuestas = list(RespuestaClima.objects.only("id", "excluida_de_resultados", "excluida_en").filter(pk__in=ids))
    if len(respuestas) != 1:
        raise VerificacionClimaError("No se pudo aislar exactamente una respuesta; requiere revisión técnica")
    respuesta = respuestas[0]
    respuesta.excluida_de_resultados = True
    respuesta.excluida_en = timezone.now()
    respuesta.save(update_fields=["excluida_de_resultados", "excluida_en"])
    p.respondio = False
    p.acceso_version += 1
    p.respuesta_ref_cifrada = ""
    p.liga_consultada_en = None
    p.whatsapp_verificado_en = None
    p.autoria_confirmada_en = None
    p.save(update_fields=["respondio", "acceso_version", "respuesta_ref_cifrada", "liga_consultada_en", "whatsapp_verificado_en", "autoria_confirmada_en"])
    CodigoAccesoClima.objects.filter(participante=p).delete()
    disputa.estado = "REABIERTA"
    disputa.resuelta_en = timezone.now()
    disputa.resuelta_por = actor
    disputa.save(update_fields=["estado", "resuelta_en", "resuelta_por"])
    EventoCampanaClima.objects.create(campana=p.campana, participante=p, accion="REABRIR_DISPUTA", actor=actor,
                                      detalle="Respuesta anterior excluida; liga anterior invalidada; sin envío")
    return p


def enviar_liga_reemitida(participante_id, actor):
    """Un clic explícito por versión; un timeout no dispara un segundo WhatsApp."""
    with transaction.atomic():
        p = (ParticipanteClima.objects.select_for_update().select_related("campana", "empleado")
             .get(pk=participante_id))
        if (p.respondio or p.acceso_version <= 1
                or not DisputaAccesoClima.objects.filter(participante=p, estado="REABIERTA").exists()):
            raise VerificacionClimaError("Este acceso no tiene una disputa reabierta")
        if (not p.campana.recepcion_habilitada or p.campana.fecha_cierre < timezone.localdate()
                or not verificacion_lista() or not _habilitado()):
            raise VerificacionClimaError("La campaña aún no recibe respuestas verificadas")
        telefono = _telefono_vigente(p)
        if not telefono:
            raise VerificacionClimaError("Revisa el WhatsApp autorizado antes de enviar la liga")
        prefijo = f"v{p.acceso_version} "
        ultimo = AvisoClima.objects.filter(
            participante=p, tipo=AvisoClima.INVITACION, acceso_version=p.acceso_version,
        ).order_by("-intento").first()
        if ultimo and ultimo.estado != whatsapp.RESULTADO_FALLIDO:
            raise VerificacionClimaError("Esta liga ya tiene un intento de envío; revisa el estado antes de repetir")
        aviso = AvisoClima.objects.create(
            participante=p, tipo=AvisoClima.INVITACION, acceso_version=p.acceso_version,
            intento=ultimo.intento + 1 if ultimo else 1, estado="INCIERTO", intentado_en=timezone.now(),
        )
        evento = EventoCampanaClima.objects.create(
            campana=p.campana, participante=p, accion="ENVIAR_LIGA_REEMITIDA", actor=actor,
            detalle=prefijo + "INCIERTO",
        )
        liga = PUBLIC_BASE_URL + reverse("rrhh:clima_acceso_publico", args=[token_participante(p)])
        partes = p.nombre.split()
        primer_nombre = partes[2].capitalize() if len(partes) >= 3 and p.nombre.isupper() else "equipo"
        parametros = [primer_nombre, p.campana.fecha_cierre.strftime("%d/%m/%Y"), liga]
    vigente = (ParticipanteClima.objects.select_related("campana", "empleado")
               .filter(pk=participante_id).first())
    if (not vigente or vigente.respondio or vigente.acceso_version != p.acceso_version
            or not vigente.campana.recepcion_habilitada
            or vigente.campana.fecha_cierre < timezone.localdate()
            or _telefono_vigente(vigente) != telefono):
        EventoCampanaClima.objects.filter(pk=evento.pk).update(detalle=prefijo + "FALLIDO contacto o campaña cambió")
        AvisoClima.objects.filter(pk=aviso.pk, estado="INCIERTO").update(estado=whatsapp.RESULTADO_FALLIDO)
        raise VerificacionClimaError("El contacto o la campaña cambió; no se envió la liga")
    try:
        resultado = whatsapp.enviar_plantilla(
            telefono=telefono, plantilla=PLANTILLAS["INVITACION"], parametros=parametros,
        )
    except Exception as exc:
        logger.warning("Envío de liga reemitida incierto: %s", type(exc).__name__)
        raise VerificacionClimaError("No pudimos confirmar el envío. Revisa el estado antes de repetir") from exc
    estado = (whatsapp.RESULTADO_FALLIDO if resultado.estado in {
        whatsapp.RESULTADO_FALLIDO, whatsapp.RESULTADO_SIN_CANAL} else resultado.estado)
    AvisoClima.objects.filter(pk=aviso.pk, estado="INCIERTO").update(
        estado=estado, referencia_externa=resultado.referencia,
    )
    if resultado.referencia:
        from .services_clima_meta import conciliar_estado
        conciliar_estado(aviso.pk)
    EventoCampanaClima.objects.filter(pk=evento.pk, detalle=prefijo + "INCIERTO").update(
        detalle=(prefijo + estado + " " + resultado.referencia)[:180],
    )
    if estado == whatsapp.RESULTADO_FALLIDO:
        raise VerificacionClimaError("La liga no se envió. Revisa el canal y el contacto antes de reintentar")
    if resultado.estado != whatsapp.RESULTADO_ENVIADO:
        raise VerificacionClimaError("El envío quedó incierto. No repitas el clic sin revisar Meta")
    return telefono[-4:]
