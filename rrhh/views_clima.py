"""Preparación interna de campañas de clima y accesos individuales."""

import base64
import json
import logging
import os
from collections import Counter
from io import BytesIO
from pathlib import Path

import segno
from django import forms
from django.contrib import messages
from django.contrib.auth.decorators import login_required
from django.core.exceptions import PermissionDenied, ValidationError
from django.core.validators import validate_email
from django.db import transaction
from django.db.models import Count, OuterRef, Subquery
from django.http import Http404, HttpResponse, JsonResponse
from django.shortcuts import get_object_or_404, redirect, render
from django.urls import reverse
from django.utils import timezone
from django.views.decorators.cache import never_cache
from django.views.decorators.http import require_POST

from core.access import can_manage_rrhh
from core.contactos import normalizar_telefono

from .models import AvisoClima, CampanaClima, DisputaAccesoClima, Empleado, EventoCampanaClima, ParticipanteClima, RespuestaClima
from .services_clima_avisos import _pausa_vigente
from .services_clima_resultados import (
    ACCION_PUBLICAR, acceso_reporte_direccion, comparacion_2025, datos_resultados,
    graficos_por_area, publicada,
)
from .services_clima_verificacion import (VerificacionClimaError, acceso_verificado, cifrar_respuesta_ref,
                                           _descifrar_respuesta_ref,
                                           enviar_liga_reemitida, participante_del_token, reabrir_disputa, registrar_disputa,
                                           solicitar_codigo, token_participante, verificacion_habilitada, verificacion_lista,
                                           verificar_codigo)


QUESTIONNAIRE = json.loads((Path(__file__).parent / "data" / "clima_laboral_2026.json").read_text())
logger = logging.getLogger(__name__)


def _encolar_confirmacion(aviso_id):
    from .tasks import enviar_confirmacion_clima
    try:
        enviar_confirmacion_clima.delay(aviso_id)
    except Exception:
        logger.exception("No se pudo encolar confirmación de clima; queda pendiente para el barrido diario")


class CampanaClimaForm(forms.Form):
    titulo = forms.CharField(max_length=160, label="Nombre de la campaña")
    fecha_cierre = forms.DateField(
        label="Fecha límite prevista",
        widget=forms.DateInput(attrs={"type": "date"}, format="%Y-%m-%d"),
        input_formats=["%Y-%m-%d"],
    )

    def clean_fecha_cierre(self):
        value = self.cleaned_data["fecha_cierre"]
        if value <= timezone.localdate():
            raise forms.ValidationError("La fecha límite debe ser posterior a hoy.")
        return value


class RespuestasClimaForm(forms.Form):
    def __init__(self, cuestionario, *args, **kwargs):
        super().__init__(*args, **kwargs)
        for indice, pregunta in enumerate(q for s in cuestionario["sections"] for q in s["questions"]):
            if pregunta["type"] == "choice":
                self.fields[f"q_{indice}"] = forms.ChoiceField(
                    label=pregunta["text"], choices=[(opcion, opcion) for opcion in pregunta["options"]],
                    widget=forms.RadioSelect,
                )
            else:
                self.fields[f"q_{indice}"] = forms.CharField(
                    label=pregunta["text"], max_length=2000,
                    widget=forms.Textarea(attrs={"rows": 4}),
                )


def _cobertura_contacto(pares, solo_pendientes=False):
    filas = []
    for persona, empleado in pares:
        correo = (empleado.email or "").strip().lower()
        try:
            validate_email(correo)
        except ValidationError:
            correo = ""
        telefono = normalizar_telefono(empleado.telefono)
        persona.contacto_estado = "Correo y teléfono" if correo and telefono else "Correo" if correo else "Teléfono" if telefono else "Sin contacto"
        persona.contacto_inactivo = not empleado.activo
        filas.append((persona, correo, telefono))
    correos = Counter(correo for _, correo, _ in filas if correo)
    telefonos = Counter(telefono for _, _, telefono in filas if telefono)
    for persona, correo, telefono in filas:
        persona.contacto_compartido = (bool(correo) and correos[correo] > 1) or (bool(telefono) and telefonos[telefono] > 1)
        persona.contacto_listo = persona.contacto_estado != "Sin contacto" and not persona.contacto_compartido and not persona.contacto_inactivo
    contadas = [persona for persona, _, _ in filas if not solo_pendientes or not persona.respondio]
    return {
        "total": len(contadas),
        "listos": sum(persona.contacto_listo for persona in contadas),
        "sin_contacto": sum(persona.contacto_estado == "Sin contacto" for persona in contadas),
        "compartidos": sum(persona.contacto_compartido for persona in contadas),
        "inactivos": sum(persona.contacto_inactivo for persona in contadas),
    }


@login_required
def campanas_clima(request):
    if not can_manage_rrhh(request.user):
        raise PermissionDenied
    empleados = list(
        Empleado.objects.filter(activo=True, tipo_personal=Empleado.TIPO_POLLYANA)
        .select_related("sucursal_ref", "jefe_directo").order_by("nombre", "id")
    )
    form = CampanaClimaForm(request.POST or None)
    selected = set(request.POST.getlist("empleados")) if request.method == "POST" else {str(e.pk) for e in empleados}
    cobertura = _cobertura_contacto((empleado, empleado) for empleado in empleados)
    for empleado in empleados:
        empleado.seleccionado = str(empleado.pk) in selected
    if request.method == "POST" and form.is_valid():
        eligible = {str(e.pk): e for e in empleados}
        if not selected or not selected <= eligible.keys():
            form.add_error(None, "Selecciona al menos una persona activa del padrón mostrado.")
        else:
            with transaction.atomic():
                campana = CampanaClima.objects.create(
                    titulo=form.cleaned_data["titulo"],
                    fecha_cierre=form.cleaned_data["fecha_cierre"],
                    cuestionario=QUESTIONNAIRE,
                    creada_por=request.user,
                )
                ParticipanteClima.objects.bulk_create([
                    ParticipanteClima(
                        campana=campana, empleado=eligible[pk], nombre=eligible[pk].nombre,
                        departamento=eligible[pk].departamento,
                        sucursal=eligible[pk].sucursal_display,
                        es_equipo_direccion=bool(
                            eligible[pk].nivel_organizacional == Empleado.NIVEL_JEFATURA
                            and eligible[pk].jefe_directo
                            and eligible[pk].jefe_directo.nivel_organizacional == Empleado.NIVEL_DIRECCION
                        ),
                    ) for pk in sorted(selected)
                ])
            return redirect("rrhh:clima_detalle", pk=campana.pk)
    return render(request, "rrhh/clima.html", {
        "form": form, "empleados": empleados, "selected": selected,
        "cobertura": cobertura,
        "campanas": CampanaClima.objects.select_related("creada_por").annotate(
            total=Count("participantes"),
            ultimo_estado_verificacion=Subquery(EventoCampanaClima.objects.filter(
                campana_id=OuterRef("pk"), accion__in={"PAUSAR_VERIFICACION", "REANUDAR_VERIFICADA"})
                .order_by("-id").values("accion")[:1]),
        )[:20],
        "hoy": timezone.localdate(),
        "cuestionario": QUESTIONNAIRE,
    })


@login_required
def detalle_clima(request, pk):
    if not can_manage_rrhh(request.user):
        raise PermissionDenied
    campana = get_object_or_404(CampanaClima, pk=pk)
    participantes = list(campana.participantes.select_related("empleado"))
    cobertura = _cobertura_contacto(((persona, persona.empleado) for persona in participantes), solo_pendientes=True)
    from .services_clima_avisos import _habilitado, digest_telefono
    avisos_todos = list(AvisoClima.objects.filter(participante__campana=campana).order_by("acceso_version", "intento", "id"))
    versiones = {p.pk: p.acceso_version for p in participantes}
    avisos = {a.participante_id: a for a in avisos_todos if a.tipo == AvisoClima.INVITACION
              and a.acceso_version == versiones[a.participante_id]}
    recordatorios = {a.participante_id: a for a in avisos_todos if a.tipo == AvisoClima.RECORDATORIO
                    and a.acceso_version == versiones[a.participante_id]}
    confirmaciones = {a.participante_id: a for a in avisos_todos if a.tipo == AvisoClima.CONFIRMACION
                     and a.acceso_version == versiones[a.participante_id]}
    telefonos = {persona.pk: normalizar_telefono(persona.empleado.telefono) for persona in participantes}
    frecuencia = Counter(telefono for telefono in telefonos.values() if telefono)
    for persona in participantes:
        telefono = telefonos[persona.pk] if frecuencia[telefonos[persona.pk]] == 1 else None
        persona.telefono_sufijo = telefono[-4:] if telefono else ""
        persona.whatsapp_listo = bool(telefono and persona.empleado.activo and
                                      persona.empleado.tipo_personal == Empleado.TIPO_POLLYANA)
        persona.autorizacion_vigente = bool(persona.envio_whatsapp_autorizado and telefono and
                                           persona.telefono_autorizado_digest == digest_telefono(telefono))
        persona.aviso_invitacion = avisos.get(persona.pk)
        persona.aviso_recordatorio = recordatorios.get(persona.pk)
        persona.aviso_confirmacion = confirmaciones.get(persona.pk)
        aviso = persona.aviso_invitacion
        if aviso and aviso.entrega_estado == "LEIDO":
            persona.whatsapp_estado = "Leído en WhatsApp"
        elif aviso and aviso.entrega_estado == "ENTREGADO":
            persona.whatsapp_estado = "Entregado en WhatsApp"
        elif aviso and (aviso.estado == "FALLIDO" or aviso.entrega_estado == "FALLIDO"):
            persona.whatsapp_estado = "Fallido"
        elif aviso and aviso.entrega_estado == "ENVIADO":
            persona.whatsapp_estado = "Meta reportó enviado · entrega sin confirmar"
        elif aviso and aviso.estado == "ENVIADO":
            persona.whatsapp_estado = "Meta aceptó · entrega sin confirmar"
        elif aviso and aviso.estado == "PENDIENTE":
            persona.whatsapp_estado = "Reenvío solicitado · pendiente de despacho"
        elif aviso and aviso.estado == "INCIERTO":
            persona.whatsapp_estado = "Envío incierto"
        else:
            persona.whatsapp_estado = "Sin envío confirmado"
    activos_omitidos = list(Empleado.objects.filter(activo=True, tipo_personal=Empleado.TIPO_POLLYANA).exclude(
        pk__in=[p.empleado_id for p in participantes]
    ).order_by("nombre").values("id", "nombre", "departamento"))
    seleccionados = {p.empleado_id for p in participantes}
    padron_actual = list(Empleado.objects.filter(activo=True, tipo_personal=Empleado.TIPO_POLLYANA)
                         .order_by("nombre").values("id", "nombre", "departamento"))
    for empleado in padron_actual:
        empleado["incluido"] = empleado["id"] in seleccionados
    autorizados = sum(p.autorizacion_vigente for p in participantes if not p.respondio)
    whatsapp_listos = sum(p.whatsapp_listo for p in participantes if not p.respondio)
    pendientes_autorizacion = [p for p in participantes if p.whatsapp_listo and not p.autorizacion_vigente
                               and not p.respondio and not p.aviso_invitacion]
    contactos_por_corregir = [p for p in participantes if not p.whatsapp_listo and not p.respondio]
    casos_visibles = {p.pk for p in pendientes_autorizacion + contactos_por_corregir}
    otros_participantes = [p for p in participantes if p.pk not in casos_visibles]
    from .services_clima_reenvio import candidatos_reenvio
    candidatos_reenvio_sin_entrega = candidatos_reenvio(participantes)
    lote_autorizables = len(pendientes_autorizacion)
    lote_revisar = len(contactos_por_corregir)
    avisos_resumen = Counter(a.estado for a in avisos.values())
    entrega_resumen = Counter(a.entrega_estado for a in avisos.values() if a.estado == "ENVIADO")
    sin_intento = sum(p.autorizacion_vigente and not p.respondio and p.pk not in avisos for p in participantes)
    vista_direccion = acceso_reporte_direccion(request.user, campana)
    estado_resultados = datos_resultados(campana, separar_equipo_direccion=vista_direccion,
                                        incluir_abiertas=vista_direccion)
    for persona in participantes:
        persona.formulario_valido = persona.pk in estado_resultados["participantes_validos"]
    respondieron = estado_resultados["validas"]
    sin_confirmacion_adicional = estado_resultados["anteriores"]
    porcentaje_avance = round(respondieron * 100 / len(participantes)) if participantes else 0
    seguimiento = sorted(participantes, key=lambda persona: (
        0 if not persona.respondio else 1 if not persona.formulario_valido else 2,
        persona.nombre,
    ))
    pausada_verificacion = _pausa_vigente(campana)
    cerrada = (not campana.recepcion_habilitada and not pausada_verificacion) or campana.fecha_cierre < timezone.localdate()
    resultados_publicados = publicada(campana)
    resultados_listos = bool(cerrada and not pausada_verificacion and estado_resultados["grupos"]
                             and not estado_resultados["disputas_pendientes"])
    resultados = estado_resultados["grupos"] if resultados_publicados and resultados_listos else []
    disputas_reabiertas = list(DisputaAccesoClima.objects.filter(
        participante__campana=campana, estado="REABIERTA",
    ).select_related("participante"))
    for caso in disputas_reabiertas:
        aviso = avisos.get(caso.participante_id)
        caso.reenvio_estado = aviso.estado if aviso else "SIN_INTENTO"
        caso.reenvio_entrega = aviso.entrega_estado if aviso else ""
    return render(request, "rrhh/clima_detalle.html", {
        "campana": campana,
        "participantes": participantes,
        "cobertura": cobertura,
        "respondieron": respondieron,
        "sin_confirmacion_adicional": sin_confirmacion_adicional,
        "pendientes_respuesta": sum(not p.respondio for p in participantes),
        "vinculos_por_revisar": estado_resultados["errores"],
        "seguimiento": seguimiento,
        "candidatos_reenvio_sin_entrega": candidatos_reenvio_sin_entrega,
        "disputas_pendientes": list(DisputaAccesoClima.objects.filter(
            participante__campana=campana, estado="PENDIENTE").select_related("participante")),
        "disputas_reabiertas": disputas_reabiertas,
        "respuestas_excluidas": campana.respuestas.filter(excluida_de_resultados=True).count(),
        "porcentaje_avance": porcentaje_avance,
        "cerrada": cerrada,
        "pausada_verificacion": pausada_verificacion,
        "verificacion_lista": verificacion_lista(),
        "resultados": resultados,
        "resultados_publicados": resultados_publicados,
        "resultados_listos": resultados_listos,
        "estado_resultados": estado_resultados,
        "vista_direccion": vista_direccion,
        "ano_resultados": campana.fecha_cierre.year,
        "graficos_area": graficos_por_area(estado_resultados) if resultados else [],
        "comparacion_2025": comparacion_2025(estado_resultados) if resultados else None,
        "abiertas_por_area": estado_resultados["abiertas"] if resultados else [],
        "cuestionario": campana.cuestionario,
        "activos_omitidos": activos_omitidos,
        "padron_actual": padron_actual,
        "autorizados": autorizados,
        "tiene_autorizaciones": any(p.envio_whatsapp_autorizado for p in participantes),
        "tiene_decisiones_participante": campana.eventos.filter(participante__isnull=False).exists(),
        "whatsapp_listos": whatsapp_listos,
        "lote_autorizables": lote_autorizables,
        "lote_revisar": lote_revisar,
        "pendientes_autorizacion": pendientes_autorizacion,
        "contactos_por_corregir": contactos_por_corregir,
        "otros_participantes": otros_participantes,
        "avisos_resumen": avisos_resumen,
        "invitaciones_intentadas": len(avisos),
        "entrega_resumen": entrega_resumen,
        "webhook_configurado": bool(os.getenv("META_APP_SECRET") and os.getenv("CLIMA_META_WEBHOOK_VERIFY_TOKEN")
                                    and os.getenv("META_WHATSAPP_PHONE_NUMBER_ID")),
        "sin_intento": sin_intento,
        "envios_habilitados": _habilitado(),
        "puede_decidir": request.user.is_superuser or campana.creada_por_id == request.user.pk,
        "eventos": campana.eventos.select_related("actor", "participante")[:12],
    })


@login_required
@require_POST
def accion_clima(request, pk):
    """Decisiones separadas y auditadas; ninguna acción implícita al crear borrador."""
    if not can_manage_rrhh(request.user):
        raise PermissionDenied
    from .services_clima_avisos import _habilitado, _telefono_unico, digest_telefono
    from .tasks import procesar_avisos_clima_campana

    progressive = "application/json" in request.headers.get("Accept", "") or request.headers.get("X-Requested-With") == "XMLHttpRequest"
    destino = reverse("rrhh:clima_detalle", args=[pk]) + "#preparacion-clima"

    def responder(mensaje, *, error=False):
        if progressive:
            return JsonResponse({"ok": not error, "toast": {"type": "error" if error else "success", "message": mensaje},
                                 "redirect": destino, "reload": not error}, status=400 if error else 200)
        (messages.error if error else messages.success)(request, mensaje)
        return redirect(destino)

    accion = request.POST.get("accion")
    if accion == "publicar_resultados":
        destino = reverse("rrhh:clima_detalle", args=[pk]) + "#resultados"
        with transaction.atomic():
            campana = get_object_or_404(CampanaClima.objects.select_for_update(), pk=pk)
            if not (request.user.is_superuser or campana.creada_por_id == request.user.pk):
                raise PermissionDenied
            if publicada(campana):
                return responder("Los resultados ya están publicados.")
            if campana.fecha_cierre >= timezone.localdate() and campana.recepcion_habilitada:
                return responder("La campaña aún recibe respuestas; espera al cierre.", error=True)
            if _pausa_vigente(campana):
                return responder("La campaña está pausada por verificación.", error=True)
            datos = datos_resultados(campana)
            if not datos["grupos"] or datos["disputas_pendientes"]:
                return responder("Faltan al menos cinco formularios completos y únicos o hay casos por revisar.", error=True)
            EventoCampanaClima.objects.create(
                campana=campana, accion=ACCION_PUBLICAR, actor=request.user,
                detalle=f"Completas_validas={datos['validas']}; sin_confirmacion_autoria={datos['anteriores']}",
            )
        return responder("Resultados publicados. El PDF utiliza los mismos formularios completos.")
    if accion == "reenviar_sin_entrega":
        campana = get_object_or_404(CampanaClima, pk=pk)
        if not (request.user.is_superuser or campana.creada_por_id == request.user.pk):
            raise PermissionDenied
        destino = reverse("rrhh:clima_detalle", args=[pk]) + "#reenvio-clima"
        from .services_clima_reenvio import ReenvioClimaError, preparar_reenvios
        from .tasks import enviar_reenvios_clima
        try:
            ids = [int(value) for value in request.POST.getlist("participantes")]
            avisos_ids = preparar_reenvios(pk, ids, request.user)
        except (ValueError, ReenvioClimaError) as exc:
            return responder(str(exc) if isinstance(exc, ReenvioClimaError) else "Selección inválida.", error=True)
        try:
            enviar_reenvios_clima.delay(avisos_ids)
        except Exception:
            logger.exception("No se pudo confirmar la cola del reenvío de clima %s", pk)
            participantes_ids = list(AvisoClima.objects.filter(pk__in=avisos_ids).values_list("participante_id", flat=True))
            AvisoClima.objects.filter(pk__in=avisos_ids, estado="PENDIENTE").update(estado="INCIERTO")
            EventoCampanaClima.objects.filter(campana=campana, accion="REENVIO_DIRIGIDO",
                                               detalle="intento 2 pendiente de despacho",
                                               participante_id__in=participantes_ids).update(
                detalle="intento 2 cola INCIERTA; revisar antes de repetir")
            return responder("No se confirmó el despacho. Revisa los intentos antes de repetir.", error=True)
        return responder(f"Se solicitaron {len(avisos_ids)} reenvíos dirigidos. Consulta entrega y lectura en la tabla.")
    if accion == "enviar_liga_reemitida":
        campana = get_object_or_404(CampanaClima, pk=pk)
        if not (request.user.is_superuser or campana.creada_por_id == request.user.pk):
            raise PermissionDenied
        destino = reverse("rrhh:clima_detalle", args=[pk]) + "#accesos-reabiertos"
        try:
            persona_id = int(request.POST.get("participante_id") or 0)
            persona = get_object_or_404(ParticipanteClima, pk=persona_id, campana_id=pk)
            sufijo = enviar_liga_reemitida(persona.pk, request.user)
        except (ValueError, VerificacionClimaError) as exc:
            return responder(str(exc) if isinstance(exc, VerificacionClimaError) else "Persona inválida", error=True)
        return responder(f"Meta aceptó la liga nueva al WhatsApp terminado en {sufijo}. La entrega aún no está confirmada.")
    with transaction.atomic():
        campana = get_object_or_404(CampanaClima.objects.select_for_update(), pk=pk)
        if not (request.user.is_superuser or campana.creada_por_id == request.user.pk):
            raise PermissionDenied
        pausada_verificacion = _pausa_vigente(campana)
        if accion in {"abrir", "enviar"} and pausada_verificacion:
            return responder("Esta campaña está pausada por revisión de accesos. No se puede abrir ni enviar desde este botón.", error=True)
        if accion == "reabrir_disputa":
            try:
                persona = reabrir_disputa(int(request.POST.get("participante_id") or 0), request.user)
            except (ValueError, ParticipanteClima.DoesNotExist, VerificacionClimaError) as exc:
                return responder(str(exc) if isinstance(exc, VerificacionClimaError) else "Caso no encontrado.", error=True)
            if persona.campana_id != campana.pk:
                raise PermissionDenied
            return responder("Caso reabierto. La respuesta anterior quedó fuera de resultados; la liga anterior ya no sirve. Entrega la nueva liga tras verificar el contacto.")
        if campana.fecha_cierre < timezone.localdate():
            return responder("La fecha límite ya venció.", error=True)
        if accion == "reanudar_verificada":
            if not pausada_verificacion or campana.recepcion_habilitada:
                return responder("La campaña no está pausada para verificación.", error=True)
            if not verificacion_lista():
                return responder("Falta habilitar la plantilla y el canal de verificación por WhatsApp.", error=True)
            campana.recepcion_habilitada = True
            campana.save(update_fields=["recepcion_habilitada"])
            EventoCampanaClima.objects.create(campana=campana, accion="REANUDAR_VERIFICADA", actor=request.user,
                                              detalle="SOLO_ENVIOS_DIRIGIDOS")
            return responder("Recepción verificada reanudada. Sólo se enviarán ligas nuevas con un clic por persona; no habrá recordatorios automáticos.")
        if accion == "padron":
            if (campana.recepcion_habilitada or campana.envio_solicitado_en or
                    campana.participantes.filter(envio_whatsapp_autorizado=True).exists() or
                    campana.participantes.filter(respondio=True).exists() or
                    campana.eventos.filter(participante__isnull=False).exists() or
                    AvisoClima.objects.filter(participante__campana=campana).exists()):
                return responder("El padrón ya tiene autorizaciones, respuestas o envíos; no puede editarse.", error=True)
            ids = request.POST.getlist("empleados")
            if not ids or len(ids) != len(set(ids)):
                return responder("Selecciona personas activas sin duplicados.", error=True)
            elegibles = {str(e.pk): e for e in Empleado.objects.filter(activo=True, tipo_personal=Empleado.TIPO_POLLYANA)
                         .select_related("sucursal_ref")}
            if not set(ids) <= elegibles.keys():
                return responder("La selección incluye personas que ya no están activas en el padrón.", error=True)
            actuales = set(campana.participantes.values_list("empleado_id", flat=True))
            nuevos = {int(pk) for pk in ids}
            campana.participantes.exclude(empleado_id__in=nuevos).delete()
            ParticipanteClima.objects.bulk_create([
                ParticipanteClima(campana=campana, empleado=elegibles[str(pk)], nombre=elegibles[str(pk)].nombre,
                                 departamento=elegibles[str(pk)].departamento, sucursal=elegibles[str(pk)].sucursal_display)
                for pk in sorted(nuevos - actuales)
            ])
            EventoCampanaClima.objects.create(campana=campana, accion="PADRON", actor=request.user,
                                              detalle=f"{len(nuevos)} incluidos; {len(nuevos - actuales)} altas; {len(actuales - nuevos)} retiros")
            return responder(f"Padrón guardado: {len(nuevos)} personas incluidas.")
        if accion == "autorizar_lote":
            if campana.envio_solicitado_en:
                return responder("El envío ya fue solicitado; no se puede cambiar el lote.", error=True)
            if request.POST.get("titularidad_confirmada") != "si":
                return responder("Confirma que los WhatsApp del lote pertenecen a las personas incluidas.", error=True)
            personas = list(campana.participantes.select_for_update().select_related("empleado"))
            if not personas:
                return responder("La campaña no tiene personas incluidas.", error=True)
            telefonos = {p.pk: normalizar_telefono(p.empleado.telefono) for p in personas}
            frecuencia = Counter(t for t in telefonos.values() if t)
            con_intento = set(AvisoClima.objects.filter(
                participante__campana=campana, tipo=AvisoClima.INVITACION,
            ).values_list("participante_id", flat=True))
            nuevas = []
            revisar = 0
            ya_autorizadas = 0
            ahora = timezone.now()
            for persona in personas:
                if persona.respondio or persona.pk in con_intento:
                    continue
                telefono = telefonos[persona.pk]
                if (not persona.empleado.activo or persona.empleado.tipo_personal != Empleado.TIPO_POLLYANA
                        or not telefono or frecuencia[telefono] != 1):
                    revisar += 1
                    continue
                digest = digest_telefono(telefono)
                if persona.envio_whatsapp_autorizado and persona.telefono_autorizado_digest == digest:
                    ya_autorizadas += 1
                    continue
                persona.envio_whatsapp_autorizado = True
                persona.telefono_autorizado_digest = digest
                persona.autorizado_por = request.user
                persona.autorizado_en = ahora
                nuevas.append(persona)
            if not nuevas:
                return responder(f"No hay nuevos contactos aptos. Ya autorizados: {ya_autorizadas}; por revisar: {revisar}.", error=True)
            ParticipanteClima.objects.bulk_update(
                nuevas, ["envio_whatsapp_autorizado", "telefono_autorizado_digest", "autorizado_por", "autorizado_en"],
            )
            EventoCampanaClima.objects.create(
                campana=campana, accion="AUTORIZAR_LOTE", actor=request.user,
                detalle=f"{len(nuevas)} autorizados; {ya_autorizadas} ya autorizados; {revisar} por revisar",
            )
            return responder(f"Autorizados {len(nuevas)} contactos. Ya autorizados: {ya_autorizadas}; por revisar: {revisar}. La campaña sigue cerrada y no se enviaron mensajes.")
        if accion in {"autorizar", "revocar"}:
            if campana.envio_solicitado_en:
                return responder("El envío ya fue solicitado; no se puede cambiar el lote.", error=True)
            persona = get_object_or_404(ParticipanteClima.objects.select_for_update().select_related("empleado"),
                                        pk=request.POST.get("participante_id") or 0, campana=campana)
            if persona.respondio:
                return responder("Esta persona ya respondió.", error=True)
            if AvisoClima.objects.filter(participante=persona, tipo=AvisoClima.INVITACION).exists():
                return responder("Ya existe un intento de invitación para esta persona.", error=True)
            if accion == "autorizar":
                if request.POST.get("titularidad_confirmada") != "si":
                    return responder("Confirma que el WhatsApp pertenece a esta persona.", error=True)
                telefono = _telefono_unico(persona)
                if not telefono or not persona.empleado.activo or persona.empleado.tipo_personal != Empleado.TIPO_POLLYANA:
                    return responder("El empleado no está activo o su WhatsApp falta o está compartido.", error=True)
                persona.envio_whatsapp_autorizado = True
                persona.telefono_autorizado_digest = digest_telefono(telefono)
                persona.autorizado_por = request.user
                persona.autorizado_en = timezone.now()
                detalle = f"WhatsApp terminado en {telefono[-4:]}"
            else:
                persona.envio_whatsapp_autorizado = False
                persona.telefono_autorizado_digest = ""
                persona.autorizado_por = None
                persona.autorizado_en = None
                detalle = "Autorización retirada"
            persona.save(update_fields=["envio_whatsapp_autorizado", "telefono_autorizado_digest", "autorizado_por", "autorizado_en"])
            EventoCampanaClima.objects.create(campana=campana, participante=persona, accion=accion.upper(), actor=request.user, detalle=detalle)
            return responder(f"{persona.nombre}: {detalle}.")
        if accion not in {"abrir", "enviar"}:
            return responder("Acción no reconocida.", error=True)
        personas = list(campana.participantes.select_related("empleado"))
        autorizadas = [p for p in personas if p.envio_whatsapp_autorizado and not p.respondio]
        if not autorizadas:
            return responder("Autoriza al menos un destinatario pendiente antes de continuar.", error=True)
        telefonos = {p.pk: normalizar_telefono(p.empleado.telefono) for p in personas}
        frecuencia = Counter(telefono for telefono in telefonos.values() if telefono)
        invalidas = [p for p in autorizadas if not p.empleado.activo or p.empleado.tipo_personal != Empleado.TIPO_POLLYANA
                    or not (telefono := telefonos[p.pk]) or frecuencia[telefono] != 1
                    or p.telefono_autorizado_digest != digest_telefono(telefono)]
        if invalidas:
            return responder(f"Revisa {len(invalidas)} autorización(es): hubo bajas o cambios de teléfono.", error=True)
        if accion == "abrir":
            if campana.recepcion_habilitada:
                return responder("La campaña ya está abierta.")
            campana.recepcion_habilitada = True
            campana.abierta_por = request.user
            campana.abierta_en = timezone.now()
            campana.save(update_fields=["recepcion_habilitada", "abierta_por", "abierta_en"])
            EventoCampanaClima.objects.create(campana=campana, accion="ABRIR", actor=request.user,
                                              detalle=f"{len(autorizadas)} autorizados; {len(personas)} participantes")
            return responder("Campaña abierta para respuestas. Aún no se solicitó el envío.")
        if not campana.recepcion_habilitada or not campana.abierta_en:
            return responder("Abre la campaña antes de solicitar invitaciones.", error=True)
        if not _habilitado():
            return responder("El canal Meta está deshabilitado; no se solicitó ningún envío.", error=True)
        if campana.envio_solicitado_en:
            return responder("El envío de esta campaña ya fue solicitado.")
        campana.envio_solicitado_en = timezone.now()
        campana.envio_solicitado_por = request.user
        campana.save(update_fields=["envio_solicitado_en", "envio_solicitado_por"])
        EventoCampanaClima.objects.create(campana=campana, accion="ENVIAR", actor=request.user,
                                          detalle=f"{len(autorizadas)} destinatarios autorizados")
        transaction.on_commit(lambda: _encolar_campana(procesar_avisos_clima_campana, campana.pk))
    return responder("Envío solicitado. Revisa los estados de Meta en esta pantalla.")


def _encolar_campana(task, campana_id):
    try:
        task.delay(campana_id)
    except Exception:
        logger.exception("No se pudo encolar clima %s; el barrido diario retomará la campaña", campana_id)


@login_required
def acceso_individual_clima(request, pk, participante_id):
    if not can_manage_rrhh(request.user):
        raise PermissionDenied
    participante = get_object_or_404(ParticipanteClima, pk=participante_id, campana_id=pk)
    token = token_participante(participante)
    liga = request.build_absolute_uri(reverse("rrhh:clima_acceso_publico", args=[token]))
    qr = BytesIO()
    segno.make_qr(liga, error="h").save(qr, kind="svg", scale=6, border=4)
    return render(request, "rrhh/clima_acceso.html", {
        "participante": participante, "liga": liga,
        "qr_data": base64.b64encode(qr.getvalue()).decode("ascii"),
    })


@never_cache
def acceso_publico_clima(request, token):
    try:
        participante = participante_del_token(token)
    except VerificacionClimaError:
        raise Http404
    headers = {"X-Robots-Tag": "noindex", "Referrer-Policy": "same-origin"}
    if participante.campana.fecha_cierre < timezone.localdate() and not (participante.respondio and verificacion_habilitada()):
        return HttpResponse("Esta liga ya venció.", status=410, headers=headers)
    if not participante.campana.recepcion_habilitada and not (participante.respondio and verificacion_habilitada()):
        return HttpResponse("La encuesta todavía no está disponible. Conserva esta liga para cuando se abra la campaña.", headers=headers)
    if request.method == "GET" and not participante.respondio:
        ParticipanteClima.objects.filter(
            pk=participante.pk, acceso_version=participante.acceso_version,
            respondio=False, liga_consultada_en__isnull=True,
        ).update(liga_consultada_en=timezone.now())
    if verificacion_habilitada():
        accion_publica = request.POST.get("accion") if request.method == "POST" else None
        aviso = ""
        if accion_publica == "solicitar_codigo":
            try:
                sufijo = solicitar_codigo(participante.pk)
                aviso = f"Código solicitado al WhatsApp terminado en {sufijo}. Vigencia: 10 minutos."
            except VerificacionClimaError as exc:
                aviso = str(exc)
        elif accion_publica == "verificar_codigo":
            try:
                verificar_codigo(participante, request.POST.get("codigo", ""), request)
                aviso = "WhatsApp verificado."
            except VerificacionClimaError as exc:
                aviso = str(exc)
        elif accion_publica == "reportar_disputa" and acceso_verificado(participante, request) and participante.respondio:
            try:
                registrar_disputa(participante)
                aviso = "Reporte registrado. RR. HH. revisará la reapertura sin ver tus respuestas."
            except VerificacionClimaError as exc:
                aviso = str(exc)
        elif accion_publica == "confirmar_autoria" and acceso_verificado(participante, request):
            with transaction.atomic():
                locked = ParticipanteClima.objects.select_for_update().select_related("campana").get(pk=participante.pk)
                respuesta = None
                if locked.respuesta_ref_cifrada:
                    try:
                        respuesta_id = _descifrar_respuesta_ref(locked.respuesta_ref_cifrada)
                    except VerificacionClimaError:
                        respuesta_id = None
                    if respuesta_id:
                        respuesta = RespuestaClima.objects.filter(
                            pk=respuesta_id, campana=locked.campana, excluida_de_resultados=False).first()
                if (locked.respondio and locked.acceso_version == participante.acceso_version
                        and respuesta and RespuestasClimaForm(locked.campana.cuestionario, respuesta.respuestas).is_valid()
                        and not DisputaAccesoClima.objects.filter(participante=locked, estado="PENDIENTE").exists()):
                    locked.autoria_confirmada_en = timezone.now()
                    locked.save(update_fields=["autoria_confirmada_en"])
                    aviso = "Confirmaste que tú enviaste esta encuesta. Gracias."
                else:
                    aviso = "No se pudo confirmar este formulario; RR. HH. debe revisar el registro."
            participante.refresh_from_db(fields=["autoria_confirmada_en"])
        if not acceso_verificado(participante, request) or participante.respondio:
            response = render(request, "rrhh/clima_verificar.html", {
                "verificado": acceso_verificado(participante, request), "respondio": participante.respondio,
                "autoria_confirmada": bool(participante.autoria_confirmada_en),
                "disputa_pendiente": DisputaAccesoClima.objects.filter(participante=participante, estado="PENDIENTE").exists(),
                "aviso": aviso,
            })
            for name, value in headers.items(): response[name] = value
            return response
    if participante.respondio:
        return HttpResponse("Tu respuesta ya fue registrada. Gracias.", headers=headers)
    form = RespuestasClimaForm(participante.campana.cuestionario, request.POST or None)
    if request.method == "POST" and request.POST.get("accion") == "enviar_encuesta" and form.is_valid():
        with transaction.atomic():
            locked = ParticipanteClima.objects.select_for_update().select_related("campana").get(pk=participante.pk)
            if not locked.campana.recepcion_habilitada or locked.campana.fecha_cierre < timezone.localdate():
                return HttpResponse("Esta encuesta ya no está disponible.", status=410, headers=headers)
            if locked.respondio:
                return HttpResponse("Tu respuesta ya fue registrada. Gracias.", headers=headers)
            if verificacion_habilitada() and not acceso_verificado(locked, request):
                return HttpResponse("Verifica tu WhatsApp antes de enviar la encuesta.", status=403, headers=headers)
            respuesta = RespuestaClima.objects.create(
                campana=locked.campana, departamento=locked.departamento,
                respuestas=form.cleaned_data,
            )
            locked.respondio = True
            locked.respuesta_ref_cifrada = cifrar_respuesta_ref(respuesta.pk)
            locked.autoria_confirmada_en = timezone.now() if verificacion_habilitada() else None
            locked.save(update_fields=["respondio", "respuesta_ref_cifrada", "autoria_confirmada_en"])
            from .services_clima_avisos import _habilitado
            from .models import AvisoClima
            if locked.envio_whatsapp_autorizado and _habilitado():
                aviso, _ = AvisoClima.objects.get_or_create(
                    participante=locked, tipo=AvisoClima.CONFIRMACION,
                    acceso_version=locked.acceso_version, intento=1,
                )
                transaction.on_commit(lambda: _encolar_confirmacion(aviso.pk))
        return HttpResponse("¡Gracias por tus respuestas! Tu encuesta completa quedó registrada correctamente.", headers=headers)
    response = render(request, "rrhh/clima_responder.html", {"campana": participante.campana, "form": form})
    for name, value in headers.items():
        response[name] = value
    return response
