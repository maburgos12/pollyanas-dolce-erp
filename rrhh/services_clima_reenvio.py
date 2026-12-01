"""Reenvío explícito de invitaciones antiguas sin constancia de entrega."""

import logging
from datetime import timedelta

from django.db import transaction
from django.urls import reverse
from django.utils import timezone

from core import whatsapp
from core.notificaciones import PUBLIC_BASE_URL

from .models import AvisoClima, CampanaClima, EventoCampanaClima, ParticipanteClima
from .services_clima_avisos import PLANTILLAS, _habilitado, _pausa_vigente
from .services_clima_meta import conciliar_estado
from .services_clima_verificacion import _telefono_vigente, token_participante, verificacion_lista

logger = logging.getLogger(__name__)


class ReenvioClimaError(Exception):
    pass


def candidatos_reenvio(participantes):
    """Sólo invitaciones originales sin recibo, con contacto aún autorizado."""
    candidatos = []
    for p in participantes:
        aviso = getattr(p, "aviso_invitacion", None)
        if (not p.respondio and aviso
                and aviso.acceso_version == p.acceso_version and aviso.intento == 1
                and aviso.estado == whatsapp.RESULTADO_ENVIADO and not aviso.entrega_estado
                and aviso.intentado_en and aviso.intentado_en <= timezone.now() - timedelta(days=1)
                and (getattr(p, "autorizacion_vigente", False) or _telefono_vigente(p))):
            candidatos.append(p)
    return candidatos


def preparar_reenvios(campana_id, participante_ids, actor):
    ids = list(dict.fromkeys(participante_ids))
    if not ids or len(ids) > 100:
        raise ReenvioClimaError("Selecciona entre 1 y 100 personas.")
    with transaction.atomic():
        campana = CampanaClima.objects.select_for_update().get(pk=campana_id)
        if (not _habilitado() or not verificacion_lista() or not campana.recepcion_habilitada
                or not campana.envio_solicitado_en or campana.fecha_cierre < timezone.localdate()
                or _pausa_vigente(campana)):
            raise ReenvioClimaError("La campaña no está lista para reenviar invitaciones.")
        personas = list(ParticipanteClima.objects.select_for_update().select_related("empleado", "campana")
                        .filter(campana=campana, pk__in=ids).order_by("pk"))
        if len(personas) != len(ids):
            raise ReenvioClimaError("La selección cambió; actualiza la página.")
        avisos = {a.participante_id: a for a in AvisoClima.objects.select_for_update().filter(
            participante__in=personas, tipo=AvisoClima.INVITACION).order_by("participante_id", "acceso_version", "intento")}
        for p in personas:
            p.aviso_invitacion = avisos.get(p.pk)
        if len(candidatos_reenvio(personas)) != len(ids):
            raise ReenvioClimaError("Algún estado cambió; actualiza la página antes de reenviar.")
        nuevos = []
        for p in personas:
            aviso = AvisoClima.objects.create(participante=p, tipo=AvisoClima.INVITACION,
                                              acceso_version=p.acceso_version, intento=2, estado="PENDIENTE")
            EventoCampanaClima.objects.create(campana=campana, participante=p, actor=actor,
                                              accion="REENVIO_DIRIGIDO", detalle="intento 2 pendiente de despacho")
            nuevos.append(aviso.pk)
        return nuevos


def enviar_reenvio(aviso_id):
    with transaction.atomic():
        aviso = (AvisoClima.objects.select_for_update().select_related("participante__campana", "participante__empleado")
                 .filter(pk=aviso_id, tipo=AvisoClima.INVITACION, intento=2, estado="PENDIENTE").first())
        if not aviso:
            return False
        p = aviso.participante
        anterior = AvisoClima.objects.select_for_update().get(
            participante=p, tipo=AvisoClima.INVITACION, acceso_version=aviso.acceso_version, intento=1)
        if anterior.entrega_estado in {"ENTREGADO", "LEIDO"}:
            aviso.delete()
            EventoCampanaClima.objects.filter(campana=p.campana, participante=p,
                                               accion="REENVIO_DIRIGIDO",
                                               detalle="intento 2 pendiente de despacho").update(
                detalle="Intento 2 cancelado: llegó entrega del intento anterior")
            return False
        telefono = _telefono_vigente(p)
        if (not telefono or p.respondio or p.acceso_version != aviso.acceso_version
                or not p.campana.recepcion_habilitada or p.campana.fecha_cierre < timezone.localdate()
                or not verificacion_lista() or not _habilitado() or _pausa_vigente(p.campana)):
            aviso.estado = whatsapp.RESULTADO_FALLIDO
            aviso.save(update_fields=["estado"])
            EventoCampanaClima.objects.filter(campana=p.campana, participante=p,
                                               accion="REENVIO_DIRIGIDO",
                                               detalle="intento 2 pendiente de despacho").update(
                detalle="intento 2 cancelado: cambió acceso, contacto o campaña")
            return False
        aviso.estado = "INCIERTO"
        aviso.intentado_en = timezone.now()
        aviso.save(update_fields=["estado", "intentado_en"])
        liga = PUBLIC_BASE_URL + reverse("rrhh:clima_acceso_publico", args=[token_participante(p)])
        partes = p.nombre.split()
        nombre = partes[2].capitalize() if len(partes) >= 3 and p.nombre.isupper() else "equipo"
        parametros = [nombre, p.campana.fecha_cierre.strftime("%d/%m/%Y"), liga]
    vigente = ParticipanteClima.objects.select_related("campana", "empleado").filter(pk=p.pk).first()
    if (not vigente or vigente.respondio or vigente.acceso_version != aviso.acceso_version
            or not vigente.campana.recepcion_habilitada
            or vigente.campana.fecha_cierre < timezone.localdate()
            or _pausa_vigente(vigente.campana) or _telefono_vigente(vigente) != telefono):
        AvisoClima.objects.filter(pk=aviso_id, estado="INCIERTO").update(estado=whatsapp.RESULTADO_FALLIDO)
        EventoCampanaClima.objects.filter(campana=p.campana, participante=p,
                                           accion="REENVIO_DIRIGIDO",
                                           detalle="intento 2 pendiente de despacho").update(
            detalle="intento 2 cancelado: cambió acceso, contacto o campaña")
        return False
    try:
        resultado = whatsapp.enviar_plantilla(telefono=telefono, plantilla=PLANTILLAS[AvisoClima.INVITACION],
                                               parametros=parametros)
    except Exception as exc:
        logger.warning("Reenvío de clima incierto: %s", type(exc).__name__)
        EventoCampanaClima.objects.filter(campana=p.campana, participante=p,
                                           accion="REENVIO_DIRIGIDO",
                                           detalle="intento 2 pendiente de despacho").update(
            detalle="intento 2 INCIERTO; revisar antes de repetir")
        return False  # El estado INCIERTO impide repetir sin investigar.
    AvisoClima.objects.filter(pk=aviso_id, estado="INCIERTO").update(
        estado=resultado.estado, referencia_externa=resultado.referencia)
    if resultado.referencia:
        conciliar_estado(aviso_id)
    EventoCampanaClima.objects.filter(campana=p.campana, participante=p,
                                       accion="REENVIO_DIRIGIDO",
                                       detalle="intento 2 pendiente de despacho").update(
        detalle=f"intento 2 {resultado.estado} {resultado.referencia}"[:180])
    return resultado.estado == whatsapp.RESULTADO_ENVIADO
