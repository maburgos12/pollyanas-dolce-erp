from __future__ import annotations

import logging
from datetime import datetime, timedelta
from decimal import Decimal

from django.core.exceptions import PermissionDenied, ValidationError
from django.db import IntegrityError, transaction
from django.db.models import Count, Max, Q, Sum
from django.shortcuts import get_object_or_404
from django.utils import timezone
from rest_framework import generics, status
from rest_framework.authentication import SessionAuthentication, TokenAuthentication
from rest_framework.exceptions import PermissionDenied as DRFPermissionDenied
from rest_framework.parsers import FormParser, JSONParser, MultiPartParser
from rest_framework.permissions import IsAuthenticated
from rest_framework.response import Response
from rest_framework.views import APIView
from rest_framework_simplejwt.authentication import JWTAuthentication
from rest_framework_simplejwt.tokens import RefreshToken
from rest_framework_simplejwt.views import TokenObtainPairView

from core.access import can_manage_logistica, can_manage_submodule, can_view_logistica, can_view_module, can_view_submodule
from core.audit import log_event
from core.models import Notificacion
from logistica.views_combustible import AVISO_CORRECCION
from crm.models import PedidoCliente
from logistica.services_reportes_repetidos import (
    buscar_reporte_abierto_equivalente,
    reafirmar_desde_inspeccion,
)
from logistica.models import (
    BitacoraRepartidor,
    BitacoraSalidaLlegada,
    CargaCombustibleUnidad,
    EntregaEcommerce,
    EntregaRuta,
    EventoRuta,
    InspeccionDiaria,
    InspeccionVehiculo,
    LavadoUnidad,
    ParadaEntregaEvidencia,
    ParadaRuta,
    PuntoLogistico,
    Repartidor,
    ReporteUnidad,
    ReporteUnidadReafirmacion,
    RutaCargaChecklistLinea,
    RutaEntrega,
    SolicitudDomicilio,
    Unidad,
)
from logistica.services_google_routes import recalcular_ruta_programada
from logistica.pwa_compat import is_exact_v59_replay_contract, v59_compat_active
from logistica.services_combustible_auditoria import auditar_carga_combustible
from logistica.tasks import actualizar_carga_point_repartidor, auditar_ticket_combustible
from logistica.services_carga_ruta import (
    ERROR_SYNC_CARGA_VENCIDA,
    MODO_SYNC_CARGA_REPARTIDOR,
    VIGENCIA_SYNC_CARGA_REPARTIDOR,
    _evento_recarga_existente,
    _validar_parada_recarga_pre_sync,
    checklist_bloquea_salida,
    contexto_recarga_cedis,
    obtener_checklist_carga_detallado,
    registrar_recarga_cedis,
    registrar_evento_checklist_confirmado,
    ruta_tiene_entregas_pendientes,
    ruta_tiene_paradas_entregables_pendientes,
    sincronizar_checklist_carga_desde_point,
    sincronizar_recepcion_desde_point,
    validar_linea_carga,
    validar_producto_tramo_carga,
    validar_ruta_sync_carga_repartidor,
)
from logistica.services_carga_sucursal import CargaSucursalError, ConflictoIdempotencia, guardar_carga_sucursal
from logistica.services_tutorial_carga import debe_mostrar_tutorial_carga
from logistica.services_contexto_operativo import (
    ContextoOperativoObsoleto,
    construir_contexto_operativo,
    contexto_operativo_dict,
    validar_contexto_operativo,
)
from logistica.services_rutas_control import (
    LiberacionRutaError,
    _agendar_recarga_cedis_si_pendiente,
    lease_recarga_cedis,
    lease_recarga_cedis_pendiente,
    liberar_ruta_con_turno,
    registrar_ubicacion_ruta,
    repartidor_participa_en_ruta,
    resumen_control_rutas,
    ruta_operativa_para_repartidor,
)
from logistica.services_entregas import (
    EntregaEvidenciaIdConflicto,
    EntregaIdempotenciaConflicto,
    confirmar_entrega_parada,
    guardar_respuesta_idempotente,
    obtener_respuesta_idempotente,
    tiene_llegada_geocerca_confiable,
)
from logistica.services_domicilio_assignment import (
    DomicilioAssignmentError,
    assign_domicilio,
    list_repartidores_disponibles,
)
from pos_bridge.models import PointSyncJob
from rrhh.services_identidad import nombre_operativo_usuario

from .logistica_serializers import (
    LogisticaBitacoraSerializer,
    LogisticaBitacoraLlegadaSerializer,
    LogisticaBitacoraSalidaCreateSerializer,
    LogisticaBitacoraSalidaLlegadaSerializer,
    LogisticaCargaCombustibleCreateSerializer,
    LogisticaCargaCombustibleSerializer,
    LogisticaEntregaCreateSerializer,
    LogisticaEntregaSerializer,
    EventoRutaCreateSerializer,
    EventoRutaSerializer,
    LogisticaInspeccionVehiculoCreateSerializer,
    LogisticaInspeccionVehiculoSerializer,
    LogisticaInspeccionDiariaSerializer,
    LogisticaLavadoUnidadCreateSerializer,
    LogisticaLavadoUnidadSerializer,
    LogisticaRepartidorSerializer,
    LogisticaReporteCreateSerializer,
    LogisticaReportePatchSerializer,
    LogisticaReporteReafirmacionSerializer,
    LogisticaReporteSerializer,
    LogisticaRutaCreateSerializer,
    LogisticaRutaSerializer,
    LogisticaUnidadSerializer,
    ParadaEntregaConfirmarSerializer,
    ParadaEntregaEvidenciaSerializer,
    ParadaRutaSerializer,
    RutaCargaChecklistSerializer,
    RutaCargaChecklistLineaSerializer,
    RutaCargaLineaValidarSerializer,
    RutaCargaProductoTramoValidarSerializer,
    RutaCargaSucursalGuardarSerializer,
    UbicacionRutaCreateSerializer,
    UbicacionRutaSerializer,
)

logger = logging.getLogger(__name__)


LOGISTICA_ROLE_REPARTIDOR = "repartidor"
LOGISTICA_ROLE_COMPRAS = "compras_logistica"
LOGISTICA_ROLE_SUPERVISOR = "supervisor_logistica"
PWA_PREVIEW_PARAM = "preview_repartidor"
SAFE_HTTP_METHODS = {"GET", "HEAD", "OPTIONS"}


def _preview_repartidor_id(request) -> str:
    return (request.query_params.get(PWA_PREVIEW_PARAM) or request.headers.get("X-Logistica-Preview-Repartidor") or "").strip()


def _is_pwa_preview_request(request) -> bool:
    return bool(_preview_repartidor_id(request))


def _get_preview_repartidor_for_request(request) -> Repartidor | None:
    repartidor_id = _preview_repartidor_id(request)
    if not repartidor_id:
        return None
    if not request.user.is_superuser:
        raise DRFPermissionDenied("Solo superadmin puede usar vista como repartidor.")
    if not repartidor_id.isdigit():
        raise DRFPermissionDenied("Repartidor de vista inválido.")
    return get_object_or_404(
        Repartidor.objects.select_related("user", "user__empleado_rrhh", "unidad_asignada", "sucursal"),
        pk=int(repartidor_id),
        user__is_active=True,
    )


def _get_repartidor_for_request(request) -> Repartidor | None:
    return _get_preview_repartidor_for_request(request) or _get_repartidor_for_user(request.user)


class _LogisticaPreviewGuardMixin:
    def initial(self, request, *args, **kwargs):
        super().initial(request, *args, **kwargs)
        if _is_pwa_preview_request(request) and request.method not in SAFE_HTTP_METHODS:
            raise DRFPermissionDenied("Modo vista como repartidor: las capturas están bloqueadas.")


class _LogisticaBaseView(_LogisticaPreviewGuardMixin, APIView):
    authentication_classes = [JWTAuthentication, TokenAuthentication, SessionAuthentication]
    permission_classes = [IsAuthenticated]

    @staticmethod
    def _bounded_int(value, *, default: int, min_value: int, max_value: int) -> int:
        try:
            parsed = int(value)
        except (TypeError, ValueError):
            parsed = default
        return max(min_value, min(parsed, max_value))


def _has_group(user, group_name: str) -> bool:
    if not user or not user.is_authenticated or not user.is_active:
        return False
    target = group_name.lower()
    return user.is_superuser or user.groups.filter(name__iexact=target).exists()


def _is_repartidor(user) -> bool:
    return _has_group(user, LOGISTICA_ROLE_REPARTIDOR)


def _can_operate_pwa(user) -> bool:
    return bool(_get_repartidor_for_user(user)) or _is_repartidor(user) or can_view_module(user, "mantenimiento")


def _is_compras_logistica(user) -> bool:
    return _has_group(user, LOGISTICA_ROLE_COMPRAS)


def _is_supervisor_logistica(user) -> bool:
    return _has_group(user, LOGISTICA_ROLE_SUPERVISOR)


def _can_view_all_reportes(user) -> bool:
    return _is_compras_logistica(user) or _is_supervisor_logistica(user)


def _get_repartidor_for_user(user) -> Repartidor | None:
    if not user or not user.is_authenticated or not user.is_active:
        return None
    try:
        return user.repartidor_logistica
    except Repartidor.DoesNotExist:
        return None


def _liberar_ruta_desde_bitacora_salida(
    *,
    ruta: RutaEntrega | None,
    bitacora: BitacoraSalidaLlegada | None = None,
    user,
) -> None:
    if not ruta:
        return
    liberar_ruta_con_turno(ruta=ruta, actor=user, bitacora=bitacora)


def _auditar_ticket_combustible_sin_bloquear(carga_id: int) -> None:
    try:
        auditar_ticket_combustible.delay(carga_id)
    except Exception:
        try:
            auditar_carga_combustible(carga_id)
        except Exception as exc:
            logger.warning("No se pudo auditar ticket de combustible %s: %s", carga_id, exc)


def _serializer_error_message(errors) -> str:
    for field, messages in errors.items():
        if isinstance(messages, (list, tuple)) and messages:
            return f"{field}: {messages[0]}"
        if isinstance(messages, dict):
            nested = _serializer_error_message(messages)
            if nested:
                return f"{field}: {nested}"
        return f"{field}: {messages}"
    return "Datos inválidos."


def _licencia_turno_bloqueo(repartidor: Repartidor) -> dict | None:
    if not repartidor.licencia_expiracion:
        return {
            "error": "licencia_no_vigente",
            "estado": "sin_datos",
            "mensaje": "No puedes iniciar turno porque tu licencia no está registrada.",
        }
    dias = (repartidor.licencia_expiracion - timezone.localdate()).days
    if dias < 0:
        return {
            "error": "licencia_no_vigente",
            "estado": "vencida",
            "mensaje": "No puedes iniciar turno porque tu licencia está vencida.",
            "licencia_expiracion": repartidor.licencia_expiracion.isoformat(),
        }
    return None


def _ruta_activa_dia_para_repartidor(repartidor: Repartidor) -> RutaEntrega | None:
    return (
        RutaEntrega.objects.select_related("unidad_operativa", "repartidor__user", "bitacora_salida")
        .filter(
            repartidor=repartidor,
            fecha_ruta=timezone.localdate(),
            estatus=RutaEntrega.ESTATUS_EN_RUTA,
        )
        .order_by("-id")
        .first()
    )


def _ruta_operativa_dia_para_repartidor(repartidor: Repartidor) -> RutaEntrega | None:
    return ruta_operativa_para_repartidor(repartidor)


def _gas_rank(value: str | None) -> int | None:
    return {"vacio": 0, "1/4": 1, "1/2": 2, "3/4": 3, "lleno": 4}.get(value or "")


def _reportes_with_reafirmaciones(qs):
    return qs.annotate(
        reafirmaciones_count=Count("reafirmaciones", distinct=True),
        ultima_reafirmacion=Max("reafirmaciones__creado_en"),
    )


class LogisticaTokenView(TokenObtainPairView):
    parser_classes = [JSONParser, FormParser]


class LogisticaSessionTokenView(_LogisticaBaseView):
    authentication_classes = [SessionAuthentication]

    def get(self, request):
        user = request.user
        if not (
            user.is_superuser
            or _is_repartidor(user)
            or _get_repartidor_for_user(user)
            or _is_compras_logistica(user)
            or _is_supervisor_logistica(user)
            or can_view_logistica(user)
        ):
            return Response({"detail": "No tienes acceso a logística."}, status=status.HTTP_403_FORBIDDEN)

        refresh = RefreshToken.for_user(user)
        return Response({"access": str(refresh.access_token), "refresh": str(refresh)}, status=status.HTTP_200_OK)


class LogisticaAvisosCombustibleView(_LogisticaBaseView):
    def get(self, request):
        if _is_pwa_preview_request(request) or getattr(request, 'preview_actor', None):
            return Response([])
        avisos = Notificacion.objects.filter(usuario=request.user, objeto_tipo=AVISO_CORRECCION, leida=False).order_by('pk')
        response = Response(list(avisos.values('id', 'titulo', 'mensaje')))
        response['Cache-Control'] = 'private, no-store'
        return response


class LogisticaAvisoCombustibleConfirmarView(_LogisticaBaseView):
    def post(self, request, pk):
        if getattr(request, 'preview_actor', None):
            raise DRFPermissionDenied('La vista previa no puede confirmar avisos.')
        aviso = get_object_or_404(Notificacion, pk=pk, usuario=request.user, objeto_tipo=AVISO_CORRECCION)
        Notificacion.objects.filter(pk=aviso.pk, leida=False).update(leida=True, leido_en=timezone.now())
        return Response({'confirmado': True})


class LogisticaMiPerfilView(_LogisticaBaseView):
    def get(self, request):
        repartidor = _get_repartidor_for_request(request)
        preview_activo = _is_pwa_preview_request(request)
        data = {
            "user": {
                "id": request.user.id,
                "username": request.user.username,
                "nombre": nombre_operativo_usuario(request.user),
                "email": request.user.email,
            },
            "roles": list(request.user.groups.values_list("name", flat=True)),
            "repartidor": LogisticaRepartidorSerializer(repartidor).data if repartidor else None,
            "ultimos_servicios": [],
            "mostrar_tutorial_carga_sucursal": bool(
                repartidor and not preview_activo and debe_mostrar_tutorial_carga(repartidor)
            ),
            "preview": {
                "activo": preview_activo,
                "solo_lectura": preview_activo,
                "repartidor_id": repartidor.id if preview_activo and repartidor else None,
                "opciones": [],
            },
        }
        if request.user.is_superuser:
            repartidores = Repartidor.objects.select_related("user", "user__empleado_rrhh", "unidad_asignada", "sucursal").filter(
                user__is_active=True
            )
            data["preview"]["opciones"] = LogisticaRepartidorSerializer(repartidores, many=True).data
        if repartidor and repartidor.unidad_asignada_id:
            servicios = _reportes_with_reafirmaciones(ReporteUnidad.objects.filter(unidad=repartidor.unidad_asignada)).exclude(
                estatus=ReporteUnidad.ESTATUS_ABIERTO
            )[:10]
            data["ultimos_servicios"] = LogisticaReporteSerializer(servicios, many=True).data
        return Response(data, status=status.HTTP_200_OK)


class LogisticaTutorialCargaConfirmarView(_LogisticaBaseView):
    def post(self, request):
        # La vista superadmin nunca debe consumir la novedad de otro repartidor.
        repartidor = _get_repartidor_for_user(request.user)
        if not repartidor:
            return Response(
                {"detail": "No tienes perfil de repartidor registrado."},
                status=status.HTTP_403_FORBIDDEN,
            )
        if repartidor.tutorial_carga_sucursal_visto_en is None:
            repartidor.tutorial_carga_sucursal_visto_en = timezone.now()
            repartidor.save(update_fields=["tutorial_carga_sucursal_visto_en"])
        return Response(
            {
                "confirmado": True,
                "visto_en": repartidor.tutorial_carga_sucursal_visto_en,
            },
            status=status.HTTP_200_OK,
        )


class LogisticaResumenSemanalView(_LogisticaBaseView):
    def get(self, request):
        repartidor = _get_repartidor_for_request(request)
        if not repartidor:
            return Response({"detail": "No tienes perfil de repartidor registrado."}, status=status.HTTP_404_NOT_FOUND)

        today = timezone.localdate()
        current_week_start = today - timedelta(days=today.weekday())
        start = current_week_start - timedelta(days=7)
        end = current_week_start
        bitacoras = BitacoraSalidaLlegada.objects.filter(repartidor=repartidor, hora_salida__date__gte=start, hora_salida__date__lt=end)
        inspecciones = InspeccionDiaria.objects.filter(repartidor=repartidor, fecha__gte=start, fecha__lt=end)
        reportes = ReporteUnidad.objects.filter(repartidor=repartidor, fecha_reporte__date__gte=start, fecha_reporte__date__lt=end)
        reafirmaciones = ReporteUnidadReafirmacion.objects.filter(repartidor=repartidor, creado_en__date__gte=start, creado_en__date__lt=end)

        turnos_total = bitacoras.count()
        turnos_cerrados = bitacoras.filter(cerrada=True).count()
        turnos_abiertos = bitacoras.filter(cerrada=False).count()
        fotos_salida = bitacoras.exclude(foto_tablero_salida="").count()
        fotos_llegada = bitacoras.exclude(foto_tablero_llegada="").count()
        inspecciones_total = inspecciones.count()
        inspecciones_fallas = inspecciones.filter(tiene_fallas=True).count()
        reportes_total = reportes.count()
        reafirmaciones_total = reafirmaciones.count()

        if turnos_abiertos:
            semaforo = "rojo"
            mensaje = "Tienes turnos sin cerrar de la semana pasada. Regulariza el cierre antes de iniciar nuevos turnos."
        elif turnos_total and turnos_cerrados == turnos_total and inspecciones_total >= turnos_total:
            semaforo = "verde"
            mensaje = "Buen cierre semanal: turnos cerrados e inspecciones diarias registradas."
        else:
            semaforo = "amarillo"
            mensaje = "Semana con datos incompletos. Revisa que cada turno tenga inspección diaria y cierre completo."

        return Response(
            {
                "periodo_inicio": start.isoformat(),
                "periodo_fin": (end - timedelta(days=1)).isoformat(),
                "semaforo": semaforo,
                "mensaje": mensaje,
                "metricas": {
                    "turnos_total": turnos_total,
                    "turnos_cerrados": turnos_cerrados,
                    "turnos_abiertos": turnos_abiertos,
                    "fotos_salida": fotos_salida,
                    "fotos_llegada": fotos_llegada,
                    "inspecciones_diarias": inspecciones_total,
                    "inspecciones_con_fallas": inspecciones_fallas,
                    "reportes_creados": reportes_total,
                    "reportes_reafirmados": reafirmaciones_total,
                },
            },
            status=status.HTTP_200_OK,
        )


class LogisticaCombustibleAlertaView(_LogisticaBaseView):
    def get(self, request):
        repartidor = _get_repartidor_for_request(request)
        if not repartidor:
            return Response({"detail": "No tienes perfil de repartidor registrado."}, status=status.HTTP_404_NOT_FOUND)

        pendientes = []
        bitacoras = (
            BitacoraSalidaLlegada.objects.select_related("unidad")
            .prefetch_related("cargas_combustible")
            .filter(
                repartidor=repartidor,
                cerrada=True,
                hora_llegada__gte=timezone.make_aware(datetime(2026, 5, 12)),
            )
            .exclude(nivel_gas_llegada="")
            .order_by("-hora_llegada", "-id")
        )
        for bitacora in bitacoras:
            gas_salida = _gas_rank(bitacora.nivel_gas_salida)
            gas_llegada = _gas_rank(bitacora.nivel_gas_llegada)
            if gas_salida is None or gas_llegada is None or gas_llegada <= gas_salida:
                continue
            tiene_combustible = any(
                [
                    bitacora.litros_cargados is not None,
                    bitacora.costo_combustible is not None,
                    bool(bitacora.foto_ticket_combustible),
                    bitacora.cargas_combustible.exists(),
                ]
            )
            if tiene_combustible:
                continue
            pendientes.append(
                {
                    "id": bitacora.id,
                    "folio": bitacora.folio,
                    "unidad_codigo": bitacora.unidad.codigo,
                    "fecha": timezone.localtime(bitacora.hora_llegada or bitacora.hora_salida).date().isoformat()
                    if bitacora.hora_llegada or bitacora.hora_salida
                    else bitacora.fecha.isoformat(),
                    "nivel_gas_salida": bitacora.nivel_gas_salida,
                    "nivel_gas_llegada": bitacora.nivel_gas_llegada,
                }
            )

        if pendientes:
            return Response(
                {
                    "tipo": "pendiente",
                    "pendiente": True,
                    "pendientes_count": len(pendientes),
                    "pendientes": pendientes[:5],
                    "mensaje": "No registraste carga de combustible.",
                },
                status=status.HTTP_200_OK,
            )

        return Response(
            {
                "tipo": "recordatorio",
                "pendiente": False,
                "pendientes_count": 0,
                "pendientes": [],
                "mensaje": "Recuerda registrar la gasolina si cargas combustible durante tu turno.",
            },
            status=status.HTTP_200_OK,
        )


class LogisticaReporteCreateView(_LogisticaBaseView):
    parser_classes = [MultiPartParser, FormParser, JSONParser]

    def post(self, request):
        repartidor = _get_repartidor_for_user(request.user)
        if not repartidor or not _can_operate_pwa(request.user):
            return Response({"detail": "Solo repartidores registrados pueden levantar reportes."}, status=status.HTTP_403_FORBIDDEN)

        serializer = LogisticaReporteCreateSerializer(data=request.data, context={"repartidor": repartidor})
        serializer.is_valid(raise_exception=True)
        reporte = serializer.save(ip_reporte=request.META.get("REMOTE_ADDR"))
        log_event(
            request.user,
            "CREATE",
            "logistica.ReporteUnidad",
            str(reporte.id),
            {"unidad": reporte.unidad.codigo, "tipo": reporte.tipo, "severidad": reporte.severidad},
        )
        return Response(LogisticaReporteSerializer(reporte).data, status=status.HTTP_201_CREATED)


class LogisticaReportesUnidadAbiertosView(_LogisticaBaseView):
    def get(self, request):
        repartidor = _get_repartidor_for_request(request)
        if not repartidor:
            return Response({"detail": "No tienes perfil de repartidor registrado."}, status=status.HTTP_404_NOT_FOUND)
        unidad_id = request.query_params.get("unidad_id")
        if not unidad_id:
            return Response({"detail": "unidad_id es obligatorio."}, status=status.HTTP_400_BAD_REQUEST)
        reportes = _reportes_with_reafirmaciones(
            ReporteUnidad.objects.filter(unidad_id=unidad_id)
            .exclude(estatus=ReporteUnidad.ESTATUS_CERRADO)
            .select_related("unidad", "repartidor__user", "repartidor__user__empleado_rrhh", "asignado_a")
        )
        tipo = (request.query_params.get("tipo") or "").strip()
        if tipo:
            reportes = reportes.filter(tipo=tipo)
        return Response(LogisticaReporteSerializer(reportes[:20], many=True).data, status=status.HTTP_200_OK)


class LogisticaReporteReafirmarView(_LogisticaBaseView):
    parser_classes = [MultiPartParser, FormParser, JSONParser]

    def post(self, request, reporte_id: int):
        repartidor = _get_repartidor_for_user(request.user)
        if not repartidor or not _can_operate_pwa(request.user):
            return Response({"detail": "Solo repartidores registrados pueden reafirmar reportes."}, status=status.HTTP_403_FORBIDDEN)
        reporte = get_object_or_404(
            ReporteUnidad.objects.select_related(
                "unidad",
                "repartidor__user",
                "repartidor__user__empleado_rrhh",
                "asignado_a",
            ).exclude(estatus=ReporteUnidad.ESTATUS_CERRADO),
            pk=reporte_id,
        )
        reafirmacion = ReporteUnidadReafirmacion.objects.create(
            reporte=reporte,
            repartidor=repartidor,
            comentario=(request.data.get("comentario") or "").strip(),
            latitud=request.data.get("latitud") or None,
            longitud=request.data.get("longitud") or None,
            ip_registro=request.META.get("REMOTE_ADDR"),
        )
        log_event(
            request.user,
            "CREATE",
            "logistica.ReporteUnidadReafirmacion",
            str(reafirmacion.id),
            {"reporte": reporte.id, "unidad": reporte.unidad.codigo},
        )
        reporte = _reportes_with_reafirmaciones(
            ReporteUnidad.objects.filter(pk=reporte.pk).select_related(
                "unidad",
                "repartidor__user",
                "repartidor__user__empleado_rrhh",
                "asignado_a",
            )
        ).first()
        return Response(
            {
                "reafirmacion": LogisticaReporteReafirmacionSerializer(reafirmacion).data,
                "reporte": LogisticaReporteSerializer(reporte).data,
                "mensaje": f"Reporte reafirmado. Ya van {reporte.reafirmaciones_count} avisos sobre este ticket.",
            },
            status=status.HTTP_201_CREATED,
        )


class LogisticaMisReportesView(_LogisticaBaseView):
    def get(self, request):
        repartidor = _get_repartidor_for_request(request)
        if not repartidor:
            return Response({"detail": "No tienes perfil de repartidor registrado."}, status=status.HTTP_404_NOT_FOUND)
        reportes = _reportes_with_reafirmaciones(
            ReporteUnidad.objects.filter(repartidor=repartidor).select_related(
                "unidad",
                "repartidor__user",
                "repartidor__user__empleado_rrhh",
                "asignado_a",
            )
        )
        return Response(LogisticaReporteSerializer(reportes, many=True).data, status=status.HTTP_200_OK)


class LogisticaTodosReportesView(_LogisticaBaseView):
    def get(self, request):
        if not _can_view_all_reportes(request.user):
            return Response({"detail": "No tienes permisos para consultar todos los reportes."}, status=status.HTTP_403_FORBIDDEN)

        qs = _reportes_with_reafirmaciones(
            ReporteUnidad.objects.select_related("unidad", "repartidor__user", "repartidor__user__empleado_rrhh", "asignado_a")
        )
        estatus_filtro = (request.query_params.get("estatus") or "").strip()
        severidad = (request.query_params.get("severidad") or "").strip()
        if estatus_filtro:
            qs = qs.filter(estatus=estatus_filtro)
        if severidad:
            qs = qs.filter(severidad=severidad)
        return Response(LogisticaReporteSerializer(qs, many=True).data, status=status.HTTP_200_OK)


class LogisticaReporteDetailView(_LogisticaBaseView):
    parser_classes = [MultiPartParser, FormParser, JSONParser]

    def patch(self, request, reporte_id: int):
        reporte = get_object_or_404(
            ReporteUnidad.objects.select_related("repartidor__user", "repartidor__user__empleado_rrhh", "unidad", "asignado_a"),
            pk=reporte_id,
        )
        repartidor = _get_repartidor_for_user(request.user)
        is_owner = repartidor and reporte.repartidor_id == repartidor.id
        is_compras = _is_compras_logistica(request.user)
        is_supervisor = _is_supervisor_logistica(request.user)
        if not (is_owner or is_compras or is_supervisor):
            return Response({"detail": "No tienes permisos para actualizar este reporte."}, status=status.HTTP_403_FORBIDDEN)
        if request.data.get("estatus") == ReporteUnidad.ESTATUS_CERRADO and not is_supervisor:
            return Response({"detail": "Solo supervisor_logistica puede cerrar reportes."}, status=status.HTTP_403_FORBIDDEN)

        mutable_for_owner = {"descripcion", "foto", "kilometraje", "latitud", "longitud"}
        if is_owner and not (is_compras or is_supervisor):
            forbidden = set(request.data.keys()) - mutable_for_owner
            if forbidden:
                return Response({"detail": "El repartidor solo puede actualizar evidencia y datos del reporte."}, status=status.HTTP_403_FORBIDDEN)

        serializer = LogisticaReportePatchSerializer(reporte, data=request.data, partial=True)
        serializer.is_valid(raise_exception=True)
        reporte = serializer.save()
        log_event(
            request.user,
            "UPDATE",
            "logistica.ReporteUnidad",
            str(reporte.id),
            {"estatus": reporte.estatus, "severidad": reporte.severidad},
        )
        return Response(LogisticaReporteSerializer(reporte).data, status=status.HTTP_200_OK)


class LogisticaBitacoraView(_LogisticaBaseView):
    def get(self, request):
        repartidor = _get_repartidor_for_request(request)
        if _is_pwa_preview_request(request) and repartidor:
            qs = BitacoraRepartidor.objects.select_related("repartidor__user", "repartidor__user__empleado_rrhh").filter(repartidor=repartidor)
        elif _can_view_all_reportes(request.user):
            qs = BitacoraRepartidor.objects.select_related("repartidor__user", "repartidor__user__empleado_rrhh").all()
            repartidor_id = request.query_params.get("repartidor")
            fecha = request.query_params.get("fecha")
            if repartidor_id:
                qs = qs.filter(repartidor_id=repartidor_id)
            if fecha:
                qs = qs.filter(fecha=fecha)
        elif repartidor:
            qs = BitacoraRepartidor.objects.select_related("repartidor__user", "repartidor__user__empleado_rrhh").filter(repartidor=repartidor)
        else:
            return Response({"detail": "No tienes perfil de repartidor registrado."}, status=status.HTTP_404_NOT_FOUND)
        return Response(LogisticaBitacoraSerializer(qs, many=True).data, status=status.HTTP_200_OK)

    def post(self, request):
        repartidor = _get_repartidor_for_user(request.user)
        if not repartidor or not _can_operate_pwa(request.user):
            return Response({"detail": "Solo repartidores registrados pueden capturar bitácora."}, status=status.HTTP_403_FORBIDDEN)

        serializer = LogisticaBitacoraSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        payload = serializer.validated_data
        bitacora, _ = BitacoraRepartidor.objects.update_or_create(
            repartidor=repartidor,
            fecha=payload.get("fecha"),
            defaults={
                "km_inicio": payload["km_inicio"],
                "km_fin": payload.get("km_fin"),
                "novedades": payload.get("novedades") or "",
            },
        )
        return Response(LogisticaBitacoraSerializer(bitacora).data, status=status.HTTP_201_CREATED)


class LogisticaUnidadesView(_LogisticaBaseView):
    def get(self, request):
        unidades = Unidad.objects.filter(activa=True).select_related("sucursal").order_by("codigo")
        return Response(LogisticaUnidadSerializer(unidades, many=True).data, status=status.HTTP_200_OK)


class LogisticaBitacoraSalidaView(_LogisticaBaseView):
    parser_classes = [MultiPartParser, FormParser, JSONParser]

    def post(self, request):
        repartidor = _get_repartidor_for_user(request.user)
        if not repartidor or not _can_operate_pwa(request.user):
            return Response({"detail": "Solo repartidores registrados pueden iniciar bitácora."}, status=status.HTTP_403_FORBIDDEN)

        licencia_bloqueo = _licencia_turno_bloqueo(repartidor)
        if licencia_bloqueo:
            return Response(licencia_bloqueo, status=status.HTTP_403_FORBIDDEN)

        with transaction.atomic():
            repartidor = Repartidor.objects.select_for_update().get(pk=repartidor.pk)
            ruta_activa = _ruta_operativa_dia_para_repartidor(repartidor)
            abierta = (
                BitacoraSalidaLlegada.objects.select_related("unidad")
                .filter(repartidor=repartidor, cerrada=False)
                .first()
            )
            if abierta:
                mensaje = f"Tienes un turno abierto en la unidad {abierta.unidad.codigo}. Debes cerrarlo antes de iniciar uno nuevo."
                if ruta_activa and ruta_activa.estatus == RutaEntrega.ESTATUS_PLANEADA:
                    mensaje = (
                        f"Tienes un turno abierto, pero {ruta_activa.folio} sigue planeada. "
                        "Cierra el turno accidental; luego revisa la carga y vuelve a iniciar turno."
                    )
                return Response(
                    {
                        "error": "turno_abierto",
                        "mensaje": mensaje,
                        "bitacora_id": abierta.id,
                        "bitacora": LogisticaBitacoraSalidaLlegadaSerializer(abierta).data,
                    },
                    status=status.HTTP_400_BAD_REQUEST,
                )

            serializer = LogisticaBitacoraSalidaCreateSerializer(
                data=request.data,
                context={"repartidor": repartidor, "ruta": ruta_activa},
            )
            if not serializer.is_valid():
                return Response(
                    {
                        "error": "validacion",
                        "mensaje": _serializer_error_message(serializer.errors),
                        "detalles": serializer.errors,
                    },
                    status=status.HTTP_400_BAD_REQUEST,
                )
            unidad = serializer.validated_data.get("unidad")
            if (
                ruta_activa
                and ruta_activa.estatus == RutaEntrega.ESTATUS_EN_RUTA
                and ruta_activa.unidad_operativa_id
                and unidad
                and unidad.id != ruta_activa.unidad_operativa_id
            ):
                unidad_requerida = ruta_activa.unidad_operativa
                return Response(
                    {
                        "error": "unidad_ruta_distinta",
                        "mensaje": (
                            f"Tienes ruta activa en {unidad_requerida.codigo}. "
                            "Inicia turno con esa unidad para avanzar en la ruta."
                        ),
                        "ruta_id": ruta_activa.id,
                        "ruta_folio": ruta_activa.folio,
                        "unidad_requerida": {
                            "id": unidad_requerida.id,
                            "codigo": unidad_requerida.codigo,
                            "descripcion": unidad_requerida.descripcion,
                        },
                    },
                    status=status.HTTP_400_BAD_REQUEST,
                )
            bitacora = serializer.save(ip_registro=request.META.get("REMOTE_ADDR"))
        return Response(LogisticaBitacoraSalidaLlegadaSerializer(bitacora).data, status=status.HTTP_201_CREATED)


class LogisticaBitacoraSalidaLiberarRutaView(_LogisticaBaseView):
    def post(self, request):
        repartidor = _get_repartidor_for_user(request.user)
        if not repartidor or not _can_operate_pwa(request.user):
            return Response({"detail": "Solo repartidores registrados pueden liberar ruta."}, status=status.HTTP_403_FORBIDDEN)

        ruta = _ruta_operativa_dia_para_repartidor(repartidor)
        if not ruta:
            return Response({"error": "sin_ruta", "mensaje": "No tienes ruta planeada para liberar hoy."}, status=status.HTTP_400_BAD_REQUEST)
        try:
            _liberar_ruta_desde_bitacora_salida(ruta=ruta, user=request.user)
        except LiberacionRutaError as exc:
            return Response(
                {
                    "error": exc.error_code,
                    "mensaje": "; ".join(exc.messages),
                },
                status=exc.http_status,
            )
        ruta.refresh_from_db()
        bitacora = ruta.bitacora_salida
        return Response(
            {"ruta": LogisticaRutaSerializer(ruta).data, "bitacora": LogisticaBitacoraSalidaLlegadaSerializer(bitacora).data},
            status=status.HTTP_200_OK,
        )


class LogisticaCargaCombustibleView(_LogisticaBaseView):
    parser_classes = [MultiPartParser, FormParser, JSONParser]

    def post(self, request):
        repartidor = _get_repartidor_for_user(request.user)
        if not repartidor or not _can_operate_pwa(request.user):
            return Response({"detail": "Solo repartidores registrados pueden capturar combustible."}, status=status.HTTP_403_FORBIDDEN)

        bitacora = (
            BitacoraSalidaLlegada.objects.select_related("unidad")
            .filter(repartidor=repartidor, cerrada=False)
            .first()
        )
        if not bitacora:
            return Response({"detail": "Necesitas un turno abierto para registrar gasolina."}, status=status.HTTP_400_BAD_REQUEST)

        serializer = LogisticaCargaCombustibleCreateSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        carga = CargaCombustibleUnidad.objects.create(
            bitacora=bitacora,
            unidad=bitacora.unidad,
            repartidor=repartidor,
            ip_registro=request.META.get("REMOTE_ADDR"),
            **serializer.validated_data,
        )
        log_event(
            request.user,
            "CREATE",
            "logistica.CargaCombustibleUnidad",
            str(carga.id),
            {
                "bitacora": bitacora.folio,
                "unidad": bitacora.unidad.codigo,
                "litros": str(carga.litros),
                "importe_total": str(carga.importe_total),
            },
        )
        transaction.on_commit(lambda: _auditar_ticket_combustible_sin_bloquear(carga.id))
        return Response(LogisticaCargaCombustibleSerializer(carga).data, status=status.HTTP_201_CREATED)


class LogisticaLavadoEstadoView(_LogisticaBaseView):
    def get(self, request):
        repartidor = _get_repartidor_for_request(request)
        if not repartidor:
            return Response({"detail": "No tienes perfil de repartidor registrado."}, status=status.HTTP_404_NOT_FOUND)

        unidad_id = request.query_params.get("unidad_id")
        if not unidad_id:
            return Response({"detail": "unidad_id es obligatorio."}, status=status.HTTP_400_BAD_REQUEST)

        unidad = get_object_or_404(Unidad.objects.filter(activa=True), pk=unidad_id)
        hoy = timezone.localdate()
        ultimo_lavado = (
            LavadoUnidad.objects.select_related("unidad", "registrado_por", "registrado_por__empleado_rrhh")
            .filter(unidad=unidad)
            .order_by("-fecha", "-fecha_registro", "-id")
            .first()
        )
        lavado_hoy = LavadoUnidad.objects.filter(unidad=unidad, fecha=hoy).exists()
        dias_sin_lavar = (hoy - ultimo_lavado.fecha).days if ultimo_lavado else None

        return Response(
            {
                "unidad": unidad.id,
                "unidad_codigo": unidad.codigo,
                "unidad_descripcion": unidad.descripcion,
                "ultimo_lavado": LogisticaLavadoUnidadSerializer(ultimo_lavado).data if ultimo_lavado else None,
                "lavado_hoy": lavado_hoy,
                "dias_sin_lavar": dias_sin_lavar,
            },
            status=status.HTTP_200_OK,
        )


class LogisticaLavadoUnidadView(_LogisticaBaseView):
    parser_classes = [MultiPartParser, FormParser, JSONParser]

    def post(self, request):
        repartidor = _get_repartidor_for_user(request.user)
        if not repartidor or not _can_operate_pwa(request.user):
            return Response({"detail": "Solo repartidores registrados pueden capturar lavados."}, status=status.HTTP_403_FORBIDDEN)

        serializer = LogisticaLavadoUnidadCreateSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        lavado = LavadoUnidad.objects.create(
            registrado_por=request.user,
            fecha=timezone.localdate(),
            ip_registro=request.META.get("REMOTE_ADDR"),
            **serializer.validated_data,
        )
        log_event(
            request.user,
            "CREATE",
            "logistica.LavadoUnidad",
            str(lavado.id),
            {
                "unidad": lavado.unidad.codigo,
                "partes_lavadas": lavado.partes_lavadas,
                "costo": str(lavado.costo) if lavado.costo is not None else "",
            },
        )
        return Response(LogisticaLavadoUnidadSerializer(lavado).data, status=status.HTTP_201_CREATED)


class LogisticaBitacoraSalidaDetailView(_LogisticaBaseView):
    parser_classes = [MultiPartParser, FormParser, JSONParser]

    def get(self, request, bitacora_id: int):
        repartidor = _get_repartidor_for_user(request.user)
        bitacora = get_object_or_404(BitacoraSalidaLlegada, pk=bitacora_id)
        if not repartidor or bitacora.repartidor_id != repartidor.id:
            return Response({"detail": "No tienes permisos para consultar esta bitácora."}, status=status.HTTP_403_FORBIDDEN)
        response = Response(LogisticaBitacoraSalidaLlegadaSerializer(bitacora).data)
        response["Cache-Control"] = "no-store, private"
        return response

    @transaction.atomic
    def patch(self, request, bitacora_id: int):
        repartidor = _get_repartidor_for_user(request.user)
        bitacora = get_object_or_404(
            BitacoraSalidaLlegada.objects.select_for_update(of=("self",)).select_related("repartidor__user", "repartidor__user__empleado_rrhh", "unidad"),
            pk=bitacora_id,
        )
        if not repartidor or bitacora.repartidor_id != repartidor.id:
            return Response({"detail": "No tienes permisos para actualizar esta bitácora."}, status=status.HTTP_403_FORBIDDEN)
        if bitacora.cerrada:
            return Response({"error": "ya_cerrada"}, status=status.HTTP_400_BAD_REQUEST)

        serializer = LogisticaBitacoraLlegadaSerializer(bitacora, data=request.data, partial=True)
        serializer.is_valid(raise_exception=True)
        bitacora = serializer.save(hora_llegada=timezone.now(), cerrada=True)
        return Response(LogisticaBitacoraSalidaLlegadaSerializer(bitacora).data, status=status.HTTP_200_OK)


class LogisticaBitacoraSalidaActivaView(_LogisticaBaseView):
    def get(self, request):
        repartidor = _get_repartidor_for_request(request)
        if not repartidor:
            return Response({"detail": "No tienes perfil de repartidor registrado."}, status=status.HTTP_404_NOT_FOUND)
        bitacora = (
            BitacoraSalidaLlegada.objects.filter(repartidor=repartidor, cerrada=False)
            .select_related("unidad", "repartidor__user", "repartidor__user__empleado_rrhh")
            .prefetch_related("cargas_combustible")
            .first()
        )
        if not bitacora:
            return Response(status=status.HTTP_204_NO_CONTENT)
        return Response(LogisticaBitacoraSalidaLlegadaSerializer(bitacora).data, status=status.HTTP_200_OK)


class LogisticaBitacoraSalidaHoyView(LogisticaBitacoraSalidaActivaView):
    pass


class LogisticaInspeccionView(_LogisticaBaseView):
    parser_classes = [MultiPartParser, FormParser, JSONParser]

    def post(self, request):
        repartidor = _get_repartidor_for_user(request.user)
        if not repartidor or not _can_operate_pwa(request.user):
            return Response({"detail": "Solo repartidores registrados pueden capturar inspección."}, status=status.HTTP_403_FORBIDDEN)

        serializer = LogisticaInspeccionVehiculoCreateSerializer(data=request.data, context={"repartidor": repartidor})
        serializer.is_valid(raise_exception=True)
        inspeccion = serializer.save(ip_registro=request.META.get("REMOTE_ADDR"))
        return Response(LogisticaInspeccionVehiculoSerializer(inspeccion).data, status=status.HTTP_201_CREATED)


class LogisticaInspeccionUltimaView(_LogisticaBaseView):
    def get(self, request):
        repartidor = _get_repartidor_for_request(request)
        if not repartidor or not repartidor.unidad_asignada_id:
            return Response({"detail": "No tienes unidad asignada."}, status=status.HTTP_404_NOT_FOUND)
        inspeccion = (
            InspeccionVehiculo.objects.filter(unidad=repartidor.unidad_asignada)
            .select_related("repartidor__user", "repartidor__user__empleado_rrhh", "unidad")
            .first()
        )
        if not inspeccion:
            return Response({}, status=status.HTTP_200_OK)
        return Response(LogisticaInspeccionVehiculoSerializer(inspeccion).data, status=status.HTTP_200_OK)


INSPECCION_DIARIA_BOOL_FIELDS = [
    "aceite_ok",
    "refrigerante_ok",
    "liquido_frenos_ok",
    "limpiaparabrisas_ok",
    "presion_llantas_ok",
    "desgaste_llantas_ok",
    "luces_ok",
    "escobillas_ok",
    "bateria_ok",
    "tablero_ok",
    "documentos_ok",
    "licencia_ok",
    "kit_emergencia_ok",
]


class InspeccionDiariaCheckView(_LogisticaBaseView):
    def get(self, request):
        unidad_id = request.query_params.get("unidad_id")
        if not unidad_id:
            return Response({"detail": "unidad_id es obligatorio."}, status=status.HTTP_400_BAD_REQUEST)
        inspeccion = (
            InspeccionDiaria.objects.select_related("repartidor__user", "repartidor__user__empleado_rrhh", "unidad")
            .filter(unidad_id=unidad_id, fecha=timezone.localdate())
            .first()
        )
        if not inspeccion:
            return Response({"ya_inspeccionada": False}, status=status.HTTP_200_OK)
        hora_local = timezone.localtime(inspeccion.hora)
        return Response(
            {
                "ya_inspeccionada": True,
                "repartidor_nombre": nombre_operativo_usuario(inspeccion.repartidor.user),
                "hora": hora_local.strftime("%H:%M"),
                "fecha": inspeccion.fecha.isoformat(),
                "inspeccion_id": inspeccion.id,
            },
            status=status.HTTP_200_OK,
        )


class InspeccionDiariaCreateView(_LogisticaPreviewGuardMixin, generics.CreateAPIView):
    authentication_classes = _LogisticaBaseView.authentication_classes
    permission_classes = _LogisticaBaseView.permission_classes
    parser_classes = [MultiPartParser, FormParser, JSONParser]
    serializer_class = LogisticaInspeccionDiariaSerializer

    def create(self, request, *args, **kwargs):
        repartidor = _get_repartidor_for_user(request.user)
        if not repartidor or not _can_operate_pwa(request.user):
            return Response({"detail": "Solo repartidores registrados pueden capturar inspección diaria."}, status=status.HTTP_403_FORBIDDEN)

        serializer = self.get_serializer(data=request.data, context={"repartidor": repartidor})
        serializer.is_valid(raise_exception=True)
        unidad = serializer.validated_data.get("unidad")
        if InspeccionDiaria.objects.filter(unidad=unidad, fecha=timezone.localdate()).exists():
            return Response(
                {"error": "ya_existe", "mensaje": "Esta unidad ya fue inspeccionada hoy"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        observaciones = (serializer.validated_data.get("observaciones") or "").strip()
        tiene_fallas = bool(observaciones) and any(
            serializer.validated_data.get(field) is False for field in INSPECCION_DIARIA_BOOL_FIELDS
        )
        # El repartidor pudo señalar desde la PWA que el desperfecto es uno que ya
        # está reportado; si no lo hizo, se compara el texto contra los abiertos.
        reporte_existente_id = str(request.data.get("reporte_existente_id") or "").strip()
        reafirmado = False
        try:
            with transaction.atomic():
                inspeccion = serializer.save(ip_registro=request.META.get("REMOTE_ADDR"), tiene_fallas=tiene_fallas)
                if tiene_fallas:
                    existente = None
                    if reporte_existente_id.isdigit():
                        existente = (
                            ReporteUnidad.objects.filter(pk=int(reporte_existente_id), unidad=inspeccion.unidad)
                            .exclude(estatus=ReporteUnidad.ESTATUS_CERRADO)
                            .filter(duplicado_de__isnull=True)
                            .first()
                        )
                    if existente is None:
                        existente = buscar_reporte_abierto_equivalente(inspeccion.unidad, observaciones)

                    if existente is not None:
                        reafirmar_desde_inspeccion(
                            existente,
                            repartidor,
                            observaciones,
                            latitud=inspeccion.latitud,
                            longitud=inspeccion.longitud,
                            ip=request.META.get("REMOTE_ADDR"),
                        )
                        reporte = existente
                        reafirmado = True
                    else:
                        reporte = ReporteUnidad.objects.create(
                            repartidor=repartidor,
                            unidad=inspeccion.unidad,
                            tipo=ReporteUnidad.TIPO_OTRO,
                            severidad=ReporteUnidad.SEVERIDAD_URGENTE,
                            descripcion=f"Falla detectada en inspección diaria: {observaciones}",
                            latitud=inspeccion.latitud,
                            longitud=inspeccion.longitud,
                            ip_reporte=request.META.get("REMOTE_ADDR"),
                        )
                    inspeccion.reporte_generado = reporte
                    inspeccion.save(update_fields=["reporte_generado"])
        except IntegrityError:
            return Response(
                {"error": "ya_existe", "mensaje": "Esta unidad ya fue inspeccionada hoy"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        # La PWA le dice al repartidor si se abrió un ticket nuevo o se sumó a uno
        # existente: el candado no debe ser invisible para quien captura.
        payload = LogisticaInspeccionDiariaSerializer(inspeccion).data
        payload["reporte_reafirmado"] = reafirmado
        return Response(payload, status=status.HTTP_201_CREATED)


class LogisticaRutasView(_LogisticaBaseView):
    def get(self, request):
        if not can_view_submodule(request.user, "logistica", "rutas"):
            return Response({"detail": "No tienes permisos para consultar Logística."}, status=status.HTTP_403_FORBIDDEN)

        q = (request.query_params.get("q") or "").strip()
        estatus = (request.query_params.get("estatus") or "").strip().upper()
        limit = self._bounded_int(request.query_params.get("limit"), default=50, min_value=1, max_value=500)
        offset = self._bounded_int(request.query_params.get("offset"), default=0, min_value=0, max_value=100000)

        qs = RutaEntrega.objects.all()
        if q:
            qs = qs.filter(
                Q(folio__icontains=q)
                | Q(nombre__icontains=q)
                | Q(chofer__icontains=q)
                | Q(acompanante_manual__icontains=q)
                | Q(acompanante__user__first_name__icontains=q)
                | Q(acompanante__user__last_name__icontains=q)
                | Q(acompanante__user__username__icontains=q)
                | Q(unidad__icontains=q)
            )
        if estatus:
            qs = qs.filter(estatus=estatus)

        total = qs.count()
        rows = list(qs.order_by("-fecha_ruta", "-id")[offset : offset + limit])
        return Response(
            {
                "count": total,
                "limit": limit,
                "offset": offset,
                "results": LogisticaRutaSerializer(rows, many=True).data,
            },
            status=status.HTTP_200_OK,
        )

    def post(self, request):
        if not can_manage_submodule(request.user, "logistica", "rutas"):
            return Response({"detail": "No tienes permisos para crear rutas."}, status=status.HTTP_403_FORBIDDEN)

        serializer = LogisticaRutaCreateSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        payload = serializer.validated_data

        seen_puntos = set()
        paradas_payload = []
        for posicion, parada in enumerate(payload["paradas"], start=1):
            punto_id = parada["punto_id"]
            if punto_id in seen_puntos:
                continue
            seen_puntos.add(punto_id)
            paradas_payload.append((parada.get("orden") or posicion, posicion, punto_id))
        paradas_payload.sort(key=lambda item: (item[0], item[1]))
        if not paradas_payload:
            return Response({"detail": "Selecciona al menos una sucursal o punto para planear la ruta del día."}, status=status.HTTP_400_BAD_REQUEST)

        puntos = PuntoLogistico.objects.filter(pk__in=[item[2] for item in paradas_payload], activo=True)
        puntos_by_id = {punto.id: punto for punto in puntos}
        missing = [punto_id for _, __, punto_id in paradas_payload if punto_id not in puntos_by_id]
        if missing:
            return Response({"detail": "Todos los puntos de ruta deben existir y estar activos."}, status=status.HTTP_400_BAD_REQUEST)

        with transaction.atomic():
            ruta = RutaEntrega.objects.create(
                nombre=payload["nombre"],
                fecha_ruta=payload["fecha_ruta"],
                chofer=(payload.get("chofer") or "").strip() or str(payload["repartidor"]),
                unidad=(payload.get("unidad") or "").strip() or str(payload["unidad_operativa"]),
                repartidor=payload["repartidor"],
                acompanante=payload.get("acompanante"),
                acompanante_manual=(payload.get("acompanante_manual") or "").strip(),
                unidad_operativa=payload["unidad_operativa"],
                estatus=RutaEntrega.ESTATUS_PLANEADA,
                km_estimado=payload.get("km_estimado") or Decimal("0"),
                notas=payload.get("notas") or "",
                created_by=request.user,
            )
            for orden, (_, __, punto_id) in enumerate(paradas_payload, start=1):
                ParadaRuta.objects.create(ruta=ruta, punto=puntos_by_id[punto_id], orden=orden)
        recalcular_ruta_programada(ruta)
        log_event(
            request.user,
            "CREATE",
            "logistica.RutaEntrega",
            str(ruta.id),
            {"folio": ruta.folio, "nombre": ruta.nombre, "paradas": len(paradas_payload)},
        )
        return Response(LogisticaRutaSerializer(ruta).data, status=status.HTTP_201_CREATED)


class LogisticaRutaEntregasView(_LogisticaBaseView):
    def get(self, request, ruta_id: int):
        if not can_view_submodule(request.user, "logistica", "rutas"):
            return Response({"detail": "No tienes permisos para consultar Logística."}, status=status.HTTP_403_FORBIDDEN)

        ruta = get_object_or_404(RutaEntrega, pk=ruta_id)
        rows = list(ruta.entregas.select_related("pedido").order_by("secuencia", "id"))
        return Response(
            {
                "ruta": LogisticaRutaSerializer(ruta).data,
                "entregas": LogisticaEntregaSerializer(rows, many=True).data,
            },
            status=status.HTTP_200_OK,
        )

    def post(self, request, ruta_id: int):
        if not can_manage_submodule(request.user, "logistica", "rutas"):
            return Response({"detail": "No tienes permisos para crear entregas."}, status=status.HTTP_403_FORBIDDEN)

        ruta = get_object_or_404(RutaEntrega, pk=ruta_id)
        if ruta.estatus != RutaEntrega.ESTATUS_PLANEADA:
            return Response({"detail": "Solo puedes agregar entregas a rutas planeadas."}, status=status.HTTP_400_BAD_REQUEST)
        serializer = LogisticaEntregaCreateSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        payload = serializer.validated_data

        pedido = None
        pedido_id = payload.get("pedido_id")
        if pedido_id is not None:
            pedido = get_object_or_404(PedidoCliente, pk=pedido_id)

        with transaction.atomic():
            entrega = EntregaRuta.objects.create(
                ruta=ruta,
                secuencia=payload["secuencia"],
                pedido=pedido,
                cliente_nombre=payload.get("cliente_nombre") or "",
                direccion=payload.get("direccion") or "",
                contacto=payload.get("contacto") or "",
                telefono=payload.get("telefono") or "",
                ventana_inicio=payload.get("ventana_inicio"),
                ventana_fin=payload.get("ventana_fin"),
                estatus=payload.get("estatus") or EntregaRuta.ESTATUS_PENDIENTE,
                monto_estimado=payload.get("monto_estimado") or Decimal("0"),
                comentario=payload.get("comentario") or "",
            )
            ruta.recompute_totals()
            ruta.save(update_fields=["total_entregas", "entregas_completadas", "entregas_incidencia", "monto_estimado_total", "updated_at"])

        log_event(
            request.user,
            "CREATE",
            "logistica.EntregaRuta",
            str(entrega.id),
            {"ruta": ruta.folio, "secuencia": entrega.secuencia, "estatus": entrega.estatus},
        )
        return Response(
            {
                "ruta": LogisticaRutaSerializer(ruta).data,
                "entrega": LogisticaEntregaSerializer(entrega).data,
            },
            status=status.HTTP_201_CREATED,
        )


class LogisticaRutaStatusView(_LogisticaBaseView):
    def post(self, request, ruta_id: int):
        if not can_manage_submodule(request.user, "logistica", "rutas"):
            return Response({"detail": "No tienes permisos para cambiar estatus de ruta."}, status=status.HTTP_403_FORBIDDEN)

        ruta = get_object_or_404(RutaEntrega, pk=ruta_id)
        estatus_nuevo = (request.data.get("estatus") or "").strip().upper()
        valid = {choice[0] for choice in RutaEntrega.ESTATUS_CHOICES}
        if estatus_nuevo not in valid:
            return Response({"detail": "Estatus inválido."}, status=status.HTTP_400_BAD_REQUEST)
        if ruta.estatus in {RutaEntrega.ESTATUS_COMPLETADA, RutaEntrega.ESTATUS_CANCELADA} and estatus_nuevo != ruta.estatus:
            return Response({"detail": "La ruta ya está cerrada o cancelada y no puede reabrirse."}, status=status.HTTP_400_BAD_REQUEST)
        if ruta.estatus == RutaEntrega.ESTATUS_EN_RUTA and estatus_nuevo == RutaEntrega.ESTATUS_PLANEADA:
            return Response({"detail": "La ruta ya inició seguimiento y no puede regresar a planeada."}, status=status.HTTP_400_BAD_REQUEST)
        if estatus_nuevo == RutaEntrega.ESTATUS_EN_RUTA:
            from_status = ruta.estatus
            try:
                ruta = liberar_ruta_con_turno(ruta=ruta, actor=request.user)
            except LiberacionRutaError as exc:
                return Response(
                    {"detail": "; ".join(exc.messages), "error": exc.error_code},
                    status=exc.http_status,
                )
            if from_status != ruta.estatus:
                log_event(
                    request.user,
                    "UPDATE",
                    "logistica.RutaEntrega",
                    str(ruta.id),
                    {"folio": ruta.folio, "from": from_status, "to": ruta.estatus},
                )
            return Response(LogisticaRutaSerializer(ruta).data, status=status.HTTP_200_OK)
        if estatus_nuevo == RutaEntrega.ESTATUS_COMPLETADA:
            if ruta.estatus != RutaEntrega.ESTATUS_EN_RUTA:
                return Response({"detail": "Solo puedes completar una ruta que ya está en seguimiento."}, status=status.HTTP_400_BAD_REQUEST)
            if not ruta.repartidor_id or not ruta.unidad_operativa_id or not ruta.paradas.exists():
                return Response({"detail": "No se puede completar la ruta: falta repartidor, unidad o paradas."}, status=status.HTTP_400_BAD_REQUEST)
            if ruta_tiene_paradas_entregables_pendientes(ruta):
                return Response({"detail": "No se puede completar la ruta: hay paradas pendientes por visitar u omitir."}, status=status.HTTP_400_BAD_REQUEST)
            if ruta_tiene_entregas_pendientes(ruta):
                return Response({"detail": "No se puede completar la ruta: hay paradas sin entrega confirmada."}, status=status.HTTP_400_BAD_REQUEST)

        from_status = ruta.estatus
        ruta.estatus = estatus_nuevo
        if estatus_nuevo == RutaEntrega.ESTATUS_COMPLETADA and not ruta.hora_cierre_real:
            ruta.hora_cierre_real = timezone.now()
        ruta.save(update_fields=["estatus", "hora_cierre_real", "updated_at"])
        if estatus_nuevo == RutaEntrega.ESTATUS_COMPLETADA and not EventoRuta.objects.filter(ruta=ruta, tipo=EventoRuta.TIPO_CIERRE).exists():
            EventoRuta.objects.create(
                ruta=ruta,
                tipo=EventoRuta.TIPO_CIERRE,
                severidad=EventoRuta.SEVERIDAD_INFO,
                descripcion="Ruta completada y cerrada operativamente.",
                creado_por=request.user,
            )
        log_event(
            request.user,
            "UPDATE",
            "logistica.RutaEntrega",
            str(ruta.id),
            {"folio": ruta.folio, "from": from_status, "to": estatus_nuevo},
        )
        return Response(LogisticaRutaSerializer(ruta).data, status=status.HTTP_200_OK)


class LogisticaRutaFinalizarPwaView(_LogisticaBaseView):
    def post(self, request, ruta_id: int):
        if not _can_operate_pwa(request.user):
            return Response({"detail": "No tienes permisos para finalizar rutas desde PWA."}, status=status.HTTP_403_FORBIDDEN)

        repartidor = _get_repartidor_for_user(request.user)
        if not repartidor:
            return Response({"detail": "No tienes perfil de repartidor registrado."}, status=status.HTTP_404_NOT_FOUND)

        with transaction.atomic():
            ruta = get_object_or_404(
                RutaEntrega.objects.select_for_update(),
                pk=ruta_id,
            )
            if not repartidor_participa_en_ruta(ruta=ruta, repartidor=repartidor):
                return Response(
                    {"detail": "No puedes finalizar una ruta asignada a otro equipo."},
                    status=status.HTTP_403_FORBIDDEN,
                )
            if ruta.estatus == RutaEntrega.ESTATUS_COMPLETADA:
                return Response(LogisticaRutaSerializer(ruta).data, status=status.HTTP_200_OK)
            if ruta.estatus != RutaEntrega.ESTATUS_EN_RUTA:
                return Response({"detail": "Solo puedes finalizar una ruta en seguimiento."}, status=status.HTTP_400_BAD_REQUEST)
            if ruta_tiene_paradas_entregables_pendientes(ruta):
                return Response({"detail": "No se puede finalizar la ruta: hay paradas pendientes por visitar u omitir."}, status=status.HTTP_400_BAD_REQUEST)
            if ruta_tiene_entregas_pendientes(ruta):
                return Response({"detail": "No se puede finalizar la ruta: hay paradas sin entrega confirmada."}, status=status.HTTP_400_BAD_REQUEST)

            ruta.estatus = RutaEntrega.ESTATUS_COMPLETADA
            ruta.hora_cierre_real = ruta.hora_cierre_real or timezone.now()
            ruta.save(update_fields=["estatus", "hora_cierre_real", "updated_at"])
            if not EventoRuta.objects.filter(ruta=ruta, tipo=EventoRuta.TIPO_CIERRE).exists():
                EventoRuta.objects.create(
                    ruta=ruta,
                    tipo=EventoRuta.TIPO_CIERRE,
                    severidad=EventoRuta.SEVERIDAD_INFO,
                    descripcion="Ruta finalizada por repartidor desde PWA.",
                    creado_por=request.user,
                )

        log_event(
            request.user,
            "UPDATE",
            "logistica.RutaEntrega",
            str(ruta.id),
            {"estatus": RutaEntrega.ESTATUS_COMPLETADA, "origen": "pwa_finalizar_ruta"},
        )
        return Response(LogisticaRutaSerializer(ruta).data, status=status.HTTP_200_OK)


class LogisticaRutaParadaEntregaView(_LogisticaBaseView):
    @transaction.atomic
    def post(self, request, ruta_id: int, parada_id: int):
        if not _can_operate_pwa(request.user) and not can_manage_submodule(request.user, "logistica", "rutas"):
            return Response({"detail": "No tienes permisos para confirmar entregas de ruta."}, status=status.HTTP_403_FORBIDDEN)

        ruta = get_object_or_404(RutaEntrega.objects.select_related("repartidor", "unidad_operativa"), pk=ruta_id)
        can_manage_rutas = can_manage_submodule(request.user, "logistica", "rutas")
        repartidor = _get_repartidor_for_user(request.user)
        if not can_manage_rutas and not repartidor_participa_en_ruta(ruta=ruta, repartidor=repartidor):
            return Response({"detail": "No puedes confirmar entregas de una ruta asignada a otro repartidor."}, status=status.HTTP_403_FORBIDDEN)
        parada = get_object_or_404(ParadaRuta.objects.select_related("punto"), pk=parada_id, ruta=ruta)
        serializer = ParadaEntregaConfirmarSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        payload = serializer.validated_data
        evidencias_payload = payload.get("evidencias") or []
        if payload["entrega_estado"] == ParadaRuta.ENTREGA_ENTREGADA:
            # "Entregado" en la PWA es un hito administrativo del recorrido.
            # La recepción por producto pertenece exclusivamente a Point y se
            # concilia después; ignoramos cantidades de clientes PWA antiguos.
            evidencias_payload = []
        if payload.get("contexto_token"):
            try:
                contexto = validar_contexto_operativo(token=payload["contexto_token"], ruta=ruta, actor=request.user)
            except ContextoOperativoObsoleto as exc:
                return Response({"error": exc.codigo, "mensaje": str(exc)}, status=status.HTTP_409_CONFLICT)
            if payload.get("version_checklist") != contexto.version_checklist:
                return Response({"error": "checklist_actualizado", "mensaje": "La recepción ya no coincide con el checklist vigente."}, status=status.HTTP_409_CONFLICT)
        client_context = payload.get("client_context") or {}
        offline_queue_id = (request.headers.get("X-Logistica-Offline-Queue-Id") or "").strip()
        legacy_v59_contract = is_exact_v59_replay_contract(
            queue_id=offline_queue_id,
            client_event_id=payload.get("client_event_id"),
            client_context=client_context,
        )
        legacy_v59_replay = legacy_v59_contract and v59_compat_active()
        legacy_v59_attempt = bool(
            offline_queue_id
            or str(payload.get("client_event_id") or "").startswith("offline-v59-")
            or client_context.get("client_version") == "pwa-v59-offline"
        )
        if legacy_v59_attempt and not legacy_v59_replay:
            return Response(
                {"detail": "La compatibilidad de cola offline v59 no esta disponible o el contrato es invalido."},
                status=status.HTTP_400_BAD_REQUEST,
            )
        if legacy_v59_replay:
            client_context = {
                **client_context,
                "causa": "CLIENTE_LEGACY",
                "offline_queue_id": offline_queue_id,
            }
        motivo = payload.get("notas") or "Entrega confirmada por repartidor."
        # Este endpoint representa siempre el boton de la PWA. Los permisos del
        # usuario no cambian la procedencia del hecho (un jefe puede ser tambien
        # repartidor). El ajuste administrativo vive en ruta_detail.
        origen_confirmacion = "PWA"
        evidencias_servicio = [dict(item) for item in evidencias_payload]
        try:
            replay_idempotente = obtener_respuesta_idempotente(
                ruta=ruta,
                parada=parada,
                actor=request.user,
                entrega_estado=payload["entrega_estado"],
                motivo=motivo,
                client_event_id=payload.get("client_event_id"),
                evidencias=evidencias_servicio,
                ubicacion=client_context,
                origen=origen_confirmacion,
            )
        except EntregaIdempotenciaConflicto as exc:
            return Response({"detail": exc.messages[0]}, status=status.HTTP_409_CONFLICT)
        if replay_idempotente is not None:
            if replay_idempotente.respuesta is not None:
                return Response(replay_idempotente.respuesta, status=status.HTTP_200_OK)
            evento_original = EventoRuta.objects.get(pk=replay_idempotente.evidencia.metadata["evento_id"])
            requiere_revision = bool(evento_original.metadata.get("requiere_revision"))
            metadata_replay = replay_idempotente.evidencia.metadata or {}
            parada_data = metadata_replay.get("snapshot_dominio")
            evidencia_ids = metadata_replay.get("evidencia_ids") or [replay_idempotente.evidencia.id]
            replay_recuperado = parada_data is None
            if replay_recuperado:
                parada_data = {
                    "id": replay_idempotente.evidencia.parada_id,
                    "ruta": replay_idempotente.evidencia.ruta_id,
                    "punto": None,
                    "estado": None,
                    "estado_display": "No recuperable",
                    "hora_llegada_real": None,
                    "hora_salida_real": None,
                    "entrega_estado": evento_original.metadata.get("entrega_estado"),
                    "entrega_estado_display": evento_original.metadata.get("entrega_estado"),
                    "entrega_confirmada_en": replay_idempotente.evidencia.capturado_en.isoformat(),
                    "entrega_confirmada_por_nombre": nombre_operativo_usuario(request.user),
                    "entrega_notas": replay_idempotente.evidencia.comentario,
                    "geocerca_confiable": not requiere_revision,
                    "operativamente_resuelta": True,
                    "revision_entrega_estado": (
                        ParadaRuta.REVISION_PENDIENTE if requiere_revision else ParadaRuta.REVISION_NO_REQUERIDA
                    ),
                    "revision_entrega_causa": evento_original.metadata.get("causa", ""),
                    "revision_entrega_datos": {},
                    "revision_entrega_revisada_en": None,
                    "revision_entrega_revisada_por": None,
                    "revision_entrega_revisada_por_nombre": "",
                    "revision_entrega_resolucion": "",
                    "distancia_llegada_metros": evento_original.distancia_metros,
                }
            evidencias_originales = ParadaEntregaEvidencia.objects.filter(id__in=evidencia_ids).select_related("capturado_por", "capturado_por__empleado_rrhh").order_by("id")
            respuesta_reconstruida = {
                "parada": parada_data,
                "evidencias": ParadaEntregaEvidenciaSerializer(
                    evidencias_originales,
                    many=True,
                    context={"request": request},
                ).data,
                "requiere_revision": requiere_revision,
                "warning": (
                    "La entrega se registró y será revisada por tu jefe porque no se validó la geocerca."
                    if requiere_revision
                    else ""
                ),
            }
            if replay_recuperado:
                respuesta_reconstruida["replay_recuperado"] = True
            guardar_respuesta_idempotente(
                evidencia=replay_idempotente.evidencia,
                respuesta=respuesta_reconstruida,
            )
            return Response(respuesta_reconstruida, status=status.HTTP_200_OK)

        if ruta.estatus != RutaEntrega.ESTATUS_EN_RUTA:
            return Response({"detail": "Solo puedes confirmar entregas de una ruta en seguimiento."}, status=status.HTTP_400_BAD_REQUEST)
        if parada.punto.tipo == PuntoLogistico.TIPO_CEDIS:
            return Response({"detail": "CEDIS es parada de recarga; no requiere confirmación de entrega."}, status=status.HTTP_400_BAD_REQUEST)
        if ruta.paradas.filter(
            punto__tipo=PuntoLogistico.TIPO_CEDIS,
            estado__in=[ParadaRuta.ESTADO_PENDIENTE, ParadaRuta.ESTADO_OMITIDA],
            orden__lt=parada.orden,
        ).exists():
            return Response({"detail": "Primero registra la recarga CEDIS y captura la carga del siguiente tramo."}, status=status.HTTP_400_BAD_REQUEST)
        if not payload.get("client_event_id"):
            return Response({"client_event_id": ["client_event_id es obligatorio."]}, status=status.HTTP_400_BAD_REQUEST)
        linea_ids = {item.get("linea_carga_id") for item in evidencias_payload if item.get("linea_carga_id")}
        lineas_by_id = {}
        if linea_ids:
            lineas_by_id = {
                linea.id: linea
                for linea in RutaCargaChecklistLinea.objects.filter(
                    id__in=linea_ids,
                    checklist__ruta=ruta,
                    parada=parada,
                ).exclude(estatus=RutaCargaChecklistLinea.ESTATUS_SUPERADA)
            }
            missing = sorted(linea_id for linea_id in linea_ids if linea_id not in lineas_by_id)
            if missing:
                return Response({"detail": "Una o más líneas de carga no pertenecen a esta parada.", "lineas": missing}, status=status.HTTP_400_BAD_REQUEST)

        tiene_geocerca_confiable = tiene_llegada_geocerca_confiable(ruta=ruta, parada=parada)
        if not tiene_geocerca_confiable and not legacy_v59_replay:
            if not (payload.get("notas") or "").strip():
                return Response({"notas": ["Explica el motivo de la entrega sin geocerca."]}, status=status.HTTP_400_BAD_REQUEST)
            if not client_context.get("causa") or not client_context.get("client_timestamp") or not client_context.get("client_version"):
                return Response(
                    {"client_context": ["Para una excepción informa causa, client_timestamp y client_version."]},
                    status=status.HTTP_400_BAD_REQUEST,
                )

        try:
            resultado = confirmar_entrega_parada(
                ruta=ruta,
                parada=parada,
                actor=request.user,
                entrega_estado=payload["entrega_estado"],
                motivo=motivo,
                client_event_id=payload["client_event_id"],
                evidencias=evidencias_servicio,
                ubicacion=client_context,
                origen=origen_confirmacion,
            )
        except EntregaIdempotenciaConflicto as exc:
            return Response({"detail": exc.messages[0]}, status=status.HTTP_409_CONFLICT)
        except EntregaEvidenciaIdConflicto as exc:
            return Response(
                {"detail": exc.messages[0]},
                status=status.HTTP_409_CONFLICT,
            )
        except (ValidationError, PermissionDenied) as exc:
            detail = "; ".join(exc.messages) if hasattr(exc, "messages") else str(exc)
            return Response({"detail": detail}, status=status.HTTP_400_BAD_REQUEST)

        parada = resultado.parada
        ruta.recompute_route_control()
        ruta.save(update_fields=["cumplimiento_porcentaje", "updated_at"])
        evidencia_ids = resultado.evidencia.metadata.get("evidencia_ids") or [resultado.evidencia.id]
        evidencias = ParadaEntregaEvidencia.objects.filter(id__in=evidencia_ids).select_related("capturado_por", "capturado_por__empleado_rrhh").order_by("id")
        log_event(
            request.user,
            "CREATE",
            "logistica.ParadaEntregaEvidencia",
            str(parada.id),
            {"ruta": ruta.folio, "parada": parada.id, "entrega_estado": parada.entrega_estado, "evidencias": evidencias.count()},
        )
        respuesta = {
            "parada": resultado.evidencia.metadata["snapshot_dominio"],
            "evidencias": ParadaEntregaEvidenciaSerializer(evidencias, many=True, context={"request": request}).data,
            "requiere_revision": resultado.requiere_revision,
            "warning": (
                "La entrega se registró y será revisada por tu jefe porque no se validó la geocerca."
                if resultado.requiere_revision
                else ""
            ),
        }
        guardar_respuesta_idempotente(evidencia=resultado.evidencia, respuesta=respuesta)
        return Response(respuesta, status=status.HTTP_200_OK)


class LogisticaRutaParadaRecargaCedisView(_LogisticaBaseView):
    def post(self, request, ruta_id: int, parada_id: int):
        return self._recarga(request, ruta_id, parada_id)

    def get(self, request, ruta_id: int, parada_id: int):
        return self._recarga(request, ruta_id, parada_id, consultar=True)

    def _recarga(self, request, ruta_id, parada_id, *, consultar=False):
        if not _can_operate_pwa(request.user) and not can_manage_submodule(request.user, "logistica", "rutas"):
            return Response({"detail": "No tienes permisos para registrar recargas CEDIS."}, status=status.HTTP_403_FORBIDDEN)

        ruta = get_object_or_404(RutaEntrega.objects.select_related("repartidor", "unidad_operativa"), pk=ruta_id)
        can_manage_rutas = can_manage_submodule(request.user, "logistica", "rutas")
        repartidor = _get_repartidor_for_user(request.user)
        if not can_manage_rutas and not repartidor_participa_en_ruta(ruta=ruta, repartidor=repartidor):
            return Response({"detail": "No puedes registrar recargas de una ruta asignada a otro repartidor."}, status=status.HTTP_403_FORBIDDEN)
        if ruta.estatus != RutaEntrega.ESTATUS_EN_RUTA:
            return Response({"detail": "Solo puedes registrar recarga CEDIS en una ruta en seguimiento."}, status=status.HTTP_400_BAD_REQUEST)

        parada = get_object_or_404(ParadaRuta.objects.select_related("punto"), pk=parada_id, ruta=ruta)
        if parada.punto.tipo != PuntoLogistico.TIPO_CEDIS:
            return Response({"detail": "Esta acción solo aplica a paradas CEDIS."}, status=status.HTTP_400_BAD_REQUEST)

        if consultar or (
            request.data.get("protocolo_recarga") == 1
            and request.data.get("autorizar_sin_sync") is not True
        ):
            return self._solicitud_recarga(request, ruta, parada, consultar=consultar)

        try:
            evento = registrar_recarga_cedis(
                ruta=ruta,
                parada=parada,
                user=request.user,
                notas=(request.data.get("notas") or "Recarga CEDIS registrada por repartidor en PWA.").strip(),
                autorizar_sin_sync=request.data.get("autorizar_sin_sync") is True,
                motivo_autorizacion=(request.data.get("motivo_autorizacion") or "").strip(),
                expected_snapshot_hash=(request.data.get("expected_snapshot_hash") or "").strip(),
            )
        except PermissionDenied as exc:
            return Response({"detail": str(exc)}, status=status.HTTP_403_FORBIDDEN)
        except ValidationError as exc:
            payload = {"detail": "; ".join(exc.messages)}
            if hasattr(exc, "estado_sync"):
                payload.update(
                    estado_sync=exc.estado_sync,
                    jefe_notificado=getattr(exc, "jefe_notificado", False),
                )
            if getattr(exc, "snapshot_hash", ""):
                payload["snapshot_hash"] = exc.snapshot_hash
            return Response(payload, status=getattr(exc, "http_status", status.HTTP_400_BAD_REQUEST))
        parada.refresh_from_db()

        log_event(
            request.user,
            "CREATE",
            "logistica.EventoRuta",
            str(parada.id),
            {"ruta": ruta.folio, "parada": parada.id, "tipo": EventoRuta.TIPO_RECARGA_CEDIS, "evento": evento.id},
        )
        return Response(
            {
                "parada": ParadaRutaSerializer(parada).data,
                "estado_sync": evento.metadata.get("estado_sync", "ACTUALIZADO"),
            },
            status=status.HTTP_200_OK,
        )


    def _solicitud_recarga(self, request, ruta, parada, *, consultar):
        lease = lease_recarga_cedis(ruta_id=ruta.pk, parada_id=parada.pk)
        if consultar and (
            lease is None or request.query_params.get("solicitud_id") != self._solicitud_id(lease)
        ):
            return Response({"detail": "La solicitud de recarga cambió. Vuelve a Mi ruta."}, status=409)

        evento = _evento_recarga_existente(ruta_id=ruta.pk, parada_id=parada.pk)
        if evento:
            return Response({
                "parada": ParadaRutaSerializer(parada).data,
                "estado_sync": evento.metadata.get("estado_sync", "ACTUALIZADO"),
            })

        if not consultar and not (lease and lease_recarga_cedis_pendiente(lease)):
            try:
                with transaction.atomic():
                    ruta = RutaEntrega.objects.select_for_update().get(pk=ruta.pk)
                    ruta, parada = _validar_parada_recarga_pre_sync(ruta=ruta, parada=parada)
                    _agendar_recarga_cedis_si_pendiente(
                        ruta=ruta, parada=parada, user=request.user,
                        contexto_manual=contexto_recarga_cedis(ruta, parada),
                        notas_manual=(request.data.get("notas") or "Recarga CEDIS registrada por repartidor en PWA.").strip(),
                    )
            except ValidationError as exc:
                return Response({"detail": "; ".join(exc.messages)}, status=409)
            lease = lease_recarga_cedis(ruta_id=ruta.pk, parada_id=parada.pk)

        if lease and lease_recarga_cedis_pendiente(lease):
            return Response({
                "estado_sync": "EN_PROCESO",
                "solicitud_id": self._solicitud_id(lease),
                "reintentar_en": 3,
            }, status=202)

        estado = lease.metadata.get("estado_sync") if lease else None
        detail, http_status = {
            "PENDIENTE_ENVIADO": ("Point aún no confirma el envío de la carga pendiente.", 409),
            "SIN_LINEAS_POINT": ("Point aún no muestra carga enviada para este tramo.", 409),
            "OBSOLETA": ("Cambió el tramo de la recarga. Abre Mi ruta y revisa la planeación actual.", 409),
            "POINT_OCUPADO": ("Point siguió ocupado. Puedes solicitar otra actualización desde Mi ruta.", 503),
        }.get(estado, ("No se pudo completar la recarga. Intenta nuevamente cuando Point esté disponible.", 503))
        return Response({"estado_sync": estado or "ERROR_POINT", "detail": detail}, status=http_status)

    @staticmethod
    def _solicitud_id(lease):
        return f"{lease.pk}:{lease.metadata.get('generacion', 0)}"


class LogisticaRutaActivaView(_LogisticaBaseView):
    def get(self, request):
        if not _can_operate_pwa(request.user) and not (
            request.user.is_superuser and _is_pwa_preview_request(request)
        ):
            return Response({"detail": "No tienes permisos para consultar ruta activa."}, status=status.HTTP_403_FORBIDDEN)

        repartidor = _get_repartidor_for_request(request)
        if not repartidor:
            return Response({"detail": "No tienes perfil de repartidor registrado."}, status=status.HTTP_404_NOT_FOUND)

        ruta = _ruta_operativa_dia_para_repartidor(repartidor)
        if not ruta:
            return Response(status=status.HTTP_204_NO_CONTENT)
        recarga_cedis_parada_ids = set(
            ruta.eventos.filter(
                Q(tipo=EventoRuta.TIPO_RECARGA_CEDIS)
                | Q(
                    tipo=EventoRuta.TIPO_INCIDENCIA_MANUAL,
                    metadata__tipo__in=["recarga_cedis", "recarga_cedis_pwa"],
                )
            )
            .exclude(parada_id__isnull=True)
            .values_list("parada_id", flat=True)
        )

        recarga_carga_point_id = None
        if ruta.estatus == RutaEntrega.ESTATUS_EN_RUTA and not _is_pwa_preview_request(request):
            try:
                recarga_carga_point_id = validar_ruta_sync_carga_repartidor(ruta, request.user)
            except (PermissionDenied, ValidationError):
                pass
        checklist = obtener_checklist_carga_detallado(ruta, solo_tramo_actual=False, excluir_superadas=True)
        tiene_paradas_sucursal = (
            ruta.paradas.filter(punto__sucursal__isnull=False)
            .exclude(punto__tipo=PuntoLogistico.TIPO_CEDIS)
            .exists()
        )
        # En recarga, el checklist sólo se refresca mediante la acción limitada al tramo.
        carga_tras_recarga = ruta.estatus == RutaEntrega.ESTATUS_EN_RUTA and bool(recarga_cedis_parada_ids)
        hidratar_checklist = tiene_paradas_sucursal and not carga_tras_recarga
        if hidratar_checklist and not checklist.lineas.exists():
            sincronizar_checklist_carga_desde_point(
                ruta=ruta, user=request.user, ejecutar_sync=False, solo_tramo_vigente=True,
            )
            checklist = obtener_checklist_carga_detallado(ruta, solo_tramo_actual=False, excluir_superadas=True)
        elif hidratar_checklist:
            pendientes_point = checklist.lineas.filter(
                estatus=RutaCargaChecklistLinea.ESTATUS_PENDIENTE,
                cantidad_solicitada__gt=0,
                cantidad_enviada_esperada=0,
            )
            sync_stale = not checklist.sincronizado_en or checklist.sincronizado_en <= timezone.now() - timedelta(minutes=2)
            if pendientes_point.exists() and sync_stale:
                try:
                    sincronizar_checklist_carga_desde_point(
                        ruta=ruta, user=request.user, ejecutar_sync=False, solo_tramo_vigente=True,
                    )
                    checklist = obtener_checklist_carga_detallado(ruta, solo_tramo_actual=False, excluir_superadas=True)
                except ValidationError:
                    logger.warning("No se pudo refrescar checklist Point para ruta activa %s", ruta.folio, exc_info=True)
        ultima_ubicacion = ruta.ubicaciones.select_related("repartidor__user", "unidad").first()

        try:
            contexto_actor = repartidor.user if _is_pwa_preview_request(request) else request.user
            contexto_operativo = contexto_operativo_dict(construir_contexto_operativo(ruta=ruta, actor=contexto_actor))
            contexto_advertencia = ""
        except ValidationError as exc:
            contexto_operativo = None
            contexto_advertencia = "; ".join(exc.messages)
        return Response(
            {
                "ruta": LogisticaRutaSerializer(ruta).data,
                "contexto_operativo": contexto_operativo,
                "contexto_operativo_advertencia": contexto_advertencia,
                "recarga_carga_point_id": recarga_carga_point_id,
                "paradas": ParadaRutaSerializer(
                    ruta.paradas.select_related(
                        "ruta",
                        "punto",
                        "punto__sucursal",
                        "solicitud_domicilio",
                        "solicitud_domicilio__direccion_cliente",
                        "solicitud_domicilio__pedido_cliente",
                        "entrega_confirmada_por",
                        "entrega_confirmada_por__empleado_rrhh",
                        "revision_entrega_revisada_por",
                        "revision_entrega_revisada_por__empleado_rrhh",
                    ).order_by("orden", "id"),
                    many=True,
                    context={"_recarga_cedis_parada_ids": recarga_cedis_parada_ids},
                ).data,
                "ultima_ubicacion": UbicacionRutaSerializer(ultima_ubicacion).data if ultima_ubicacion else None,
                "eventos": EventoRutaSerializer(ruta.eventos.select_related("parada__punto", "ubicacion", "creado_por")[:20], many=True).data,
                "checklist_carga": RutaCargaChecklistSerializer(
                    checklist,
                    context={"request": request, "carga_tras_recarga": carga_tras_recarga},
                ).data,
            },
            status=status.HTTP_200_OK,
        )


class LogisticaEntregasEcommerceView(_LogisticaBaseView):
    """Entregas de la tienda en línea asignadas al repartidor en sesión, pendientes de cerrar."""

    def get(self, request):
        repartidor = _get_repartidor_for_request(request)
        if not repartidor:
            return Response({"detail": "No tienes perfil de repartidor registrado."}, status=status.HTTP_404_NOT_FOUND)

        entregas = EntregaEcommerce.objects.filter(
            repartidor=repartidor,
            estatus=EntregaEcommerce.ESTATUS_PENDIENTE,
        ).order_by("-created_at")

        return Response(
            [
                {
                    "id": entrega.id,
                    "order_number": entrega.ecommerce_order_number,
                    "cliente_nombre": entrega.cliente_nombre,
                    "direccion": entrega.direccion,
                    "driver_url": entrega.driver_url,
                }
                for entrega in entregas
            ],
            status=status.HTTP_200_OK,
        )


class LogisticaDomiciliosGeneralesAsignadosView(_LogisticaBaseView):
    """Domicilios generales (llamada/WhatsApp/redes) asignados al repartidor en sesión."""

    def get(self, request):
        repartidor = _get_repartidor_for_request(request)
        if not repartidor:
            return Response({"detail": "No tienes perfil de repartidor registrado."}, status=status.HTTP_404_NOT_FOUND)

        solicitudes = SolicitudDomicilio.objects.filter(
            repartidor=repartidor,
            parada_ruta__isnull=True,
            estatus__in=[
                SolicitudDomicilio.ESTATUS_LISTO,
                SolicitudDomicilio.ESTATUS_EN_RUTA,
            ],
        ).order_by("-asignado_en")

        return Response(
            [
                {
                    "id": solicitud.id,
                    "cliente_nombre": solicitud.cliente_nombre,
                    "direccion": solicitud.direccion,
                    "canal_origen": solicitud.canal_origen,
                    "canal_origen_display": solicitud.get_canal_origen_display(),
                    "notas": solicitud.notas,
                }
                for solicitud in solicitudes
            ],
            status=status.HTTP_200_OK,
        )


class LogisticaRepartidoresDisponiblesView(_LogisticaBaseView):
    def get(self, request):
        if not can_manage_submodule(request.user, "logistica", "rutas"):
            raise DRFPermissionDenied("No tienes permisos para gestionar Logística.")
        return Response(
            list_repartidores_disponibles(),
            status=status.HTTP_200_OK,
        )


class LogisticaDomicilioAsignarView(_LogisticaBaseView):
    def post(self, request, solicitud_id: int):
        if not can_manage_submodule(request.user, "logistica", "rutas"):
            raise DRFPermissionDenied("No tienes permisos para gestionar Logística.")
        repartidor_id = request.data.get("repartidor_id")
        unidad_id = request.data.get("unidad_id")
        if isinstance(repartidor_id, bool) or not str(repartidor_id or "").isdigit():
            return Response(
                {"detail": "repartidor_id es obligatorio."},
                status=status.HTTP_400_BAD_REQUEST,
            )
        if isinstance(unidad_id, bool) or not str(unidad_id or "").isdigit():
            return Response(
                {"detail": "unidad_id es obligatorio."},
                status=status.HTTP_400_BAD_REQUEST,
            )
        try:
            from logistica.services_domicilio_assignment import unidades_disponibles_queryset
            unidad = unidades_disponibles_queryset().filter(pk=int(unidad_id)).first()
            if unidad is None:
                return Response(
                    {"detail": "Unidad no disponible."},
                    status=status.HTTP_400_BAD_REQUEST,
                )
            payload = assign_domicilio(
                solicitud_id=solicitud_id,
                repartidor_id=int(repartidor_id),
                unidad=unidad,
                audit_user=request.user,
            )
        except DomicilioAssignmentError as exc:
            return Response({"detail": exc.detail}, status=exc.status_code)
        return Response(payload, status=status.HTTP_200_OK)


class LogisticaRutaCargaChecklistView(_LogisticaBaseView):
    def get(self, request, ruta_id: int):
        ruta = get_object_or_404(RutaEntrega, pk=ruta_id)
        repartidor = _get_repartidor_for_request(request)
        can_view = can_view_submodule(request.user, "logistica", "rutas") or repartidor_participa_en_ruta(
            ruta=ruta,
            repartidor=repartidor,
        )
        if not can_view:
            return Response({"detail": "No tienes permisos para consultar la carga de esta ruta."}, status=status.HTTP_403_FORBIDDEN)
        solo_tramo_actual = repartidor_participa_en_ruta(ruta=ruta, repartidor=repartidor)
        checklist = obtener_checklist_carga_detallado(ruta, solo_tramo_actual=solo_tramo_actual, excluir_superadas=True)
        data = dict(RutaCargaChecklistSerializer(checklist, context={"request": request}).data)
        if solo_tramo_actual:
            # En vista como repartidor el contexto se construye con el operador
            # suplantado, no con el superadmin: `_construir_contexto` exige que el
            # actor sea del equipo de la ruta. Mismo criterio que ruta activa.
            contexto_actor = repartidor.user if _is_pwa_preview_request(request) else request.user
            try:
                contexto = construir_contexto_operativo(ruta=ruta, actor=contexto_actor)
            except ValidationError as exc:
                data["contexto_operativo"] = None
                data["contexto_operativo_advertencia"] = "; ".join(exc.messages)
            except PermissionDenied as exc:
                # La lectura ya quedó autorizada arriba; sin contexto sólo se pierde
                # la capacidad de capturar, no el derecho a consultar la carga.
                data["contexto_operativo"] = None
                data["contexto_operativo_advertencia"] = str(exc)
            else:
                data["contexto_operativo"] = contexto_operativo_dict(contexto)
        return Response(data, status=status.HTTP_200_OK)


class LogisticaRutaCargaChecklistSyncView(_LogisticaBaseView):
    def post(self, request, ruta_id: int):
        if not can_manage_submodule(request.user, "logistica", "rutas"):
            return Response({"detail": "No tienes permisos para sincronizar carga desde Point."}, status=status.HTTP_403_FORBIDDEN)
        ruta = get_object_or_404(RutaEntrega, pk=ruta_id)
        try:
            resumen = sincronizar_checklist_carga_desde_point(
                ruta=ruta, user=request.user, ejecutar_sync=True, solo_tramo_vigente=True,
            )
        except ValidationError as exc:
            return Response({"detail": exc.message if hasattr(exc, "message") else exc.messages}, status=status.HTTP_400_BAD_REQUEST)
        checklist = obtener_checklist_carga_detallado(ruta, excluir_superadas=True)
        return Response(
            {
                "checklist": RutaCargaChecklistSerializer(checklist, context={"request": request}).data,
                "creadas": resumen.creadas,
                "actualizadas": resumen.actualizadas,
                "omitidas": resumen.omitidas,
            },
            status=status.HTTP_200_OK,
        )


class LogisticaRutaCargaPointRepartidorView(_LogisticaBaseView):
    def _ruta(self, request, ruta_id, *, bloquear=False):
        rutas = RutaEntrega.objects.all()
        if bloquear:
            rutas = rutas.select_for_update()
        ruta = get_object_or_404(rutas, pk=ruta_id)
        recarga_id = validar_ruta_sync_carga_repartidor(ruta, request.user)
        if request.query_params.get("recarga", "0") != str(recarga_id or 0):
            raise ValidationError("El tramo cambió. Vuelve a abrir la carga de ruta.")
        return recarga_id

    def _solicitudes(self, request, ruta_id, recarga_id):
        solicitudes = PointSyncJob.objects.filter(
            job_type=PointSyncJob.JOB_TYPE_TRANSFERS,
            triggered_by=request.user,
            parameters__mode=MODO_SYNC_CARGA_REPARTIDOR,
            parameters__ruta_id=ruta_id,
        )
        if recarga_id is None:
            return solicitudes.filter(parameters__recarga_cedis_id__isnull=True)
        return solicitudes.filter(parameters__recarga_cedis_id=recarga_id)

    @staticmethod
    def _respuesta(job):
        if not job:
            return Response({"estado": "SIN_SOLICITUD"})
        if job.status == PointSyncJob.STATUS_SUCCESS:
            return Response(job.result_summary)
        if job.status == PointSyncJob.STATUS_FAILED:
            return Response({"estado": "ERROR", "detail": job.error_message})
        if job.started_at <= timezone.now() - VIGENCIA_SYNC_CARGA_REPARTIDOR:
            return Response({"estado": "ERROR", "detail": "La actualización tardó demasiado. Vuelve a intentarlo."})
        return Response({"estado": job.status}, status=status.HTTP_202_ACCEPTED)

    def get(self, request, ruta_id):
        try:
            recarga_id = self._ruta(request, ruta_id)
        except PermissionDenied as exc:
            raise DRFPermissionDenied(str(exc)) from exc
        except ValidationError as exc:
            return Response({"detail": exc.message}, status=status.HTTP_409_CONFLICT)
        return self._respuesta(self._solicitudes(request, ruta_id, recarga_id).first())

    def post(self, request, ruta_id):
        try:
            with transaction.atomic():
                recarga_id = self._ruta(request, ruta_id, bloquear=True)
                solicitudes = self._solicitudes(request, ruta_id, recarga_id)
                ultima = solicitudes.first()
                ahora = timezone.now()
                if ultima and (
                    (ultima.finished_at and ultima.finished_at > ahora - timedelta(seconds=20))
                    or (not ultima.finished_at and ultima.started_at > ahora - VIGENCIA_SYNC_CARGA_REPARTIDOR)
                ):
                    return self._respuesta(ultima)
                solicitudes.filter(
                    status=PointSyncJob.STATUS_PENDING,
                    started_at__lte=ahora - VIGENCIA_SYNC_CARGA_REPARTIDOR,
                ).update(
                    status=PointSyncJob.STATUS_FAILED,
                    finished_at=ahora,
                    error_message=ERROR_SYNC_CARGA_VENCIDA,
                )
                parametros = {"mode": MODO_SYNC_CARGA_REPARTIDOR, "ruta_id": ruta_id}
                if recarga_id is not None:
                    parametros["recarga_cedis_id"] = recarga_id
                job = solicitudes.create(
                    job_type=PointSyncJob.JOB_TYPE_TRANSFERS,
                    triggered_by=request.user,
                    parameters=parametros,
                )
        except PermissionDenied as exc:
            raise DRFPermissionDenied(str(exc)) from exc
        except ValidationError as exc:
            return Response({"detail": exc.message}, status=status.HTTP_409_CONFLICT)

        try:
            actualizar_carga_point_repartidor.apply_async(
                kwargs={"job_id": job.pk},
                expires=VIGENCIA_SYNC_CARGA_REPARTIDOR.total_seconds(),
                retry=True,
                retry_policy={"max_retries": 0},
            )
        except Exception:
            logger.exception("No se pudo encolar la actualización Point de carga %s", job.pk)
            # La publicación puede haber llegado al broker; sólo cerrar si nadie la tomó.
            PointSyncJob.objects.filter(pk=job.pk, status=PointSyncJob.STATUS_PENDING).update(
                status=PointSyncJob.STATUS_FAILED,
                finished_at=timezone.now(),
                error_message="No se pudo solicitar la actualización. Vuelve a intentarlo.",
            )
            job.refresh_from_db()
        return self._respuesta(job)


class LogisticaRutaRecepcionPointSyncView(_LogisticaBaseView):
    def post(self, request, ruta_id: int):
        if not can_manage_submodule(request.user, "logistica", "rutas"):
            return Response({"detail": "No tienes permisos para sincronizar recepción desde Point."}, status=status.HTTP_403_FORBIDDEN)
        ruta = get_object_or_404(RutaEntrega, pk=ruta_id)
        try:
            resumen = sincronizar_recepcion_desde_point(ruta=ruta, user=request.user, ejecutar_sync=True)
        except ValidationError as exc:
            return Response({"detail": exc.message if hasattr(exc, "message") else exc.messages}, status=status.HTTP_400_BAD_REQUEST)
        return Response(
            {
                "ruta": LogisticaRutaSerializer(resumen.ruta).data,
                "paradas": ParadaRutaSerializer(ruta.paradas.select_related("ruta", "punto", "punto__sucursal", "entrega_confirmada_por", "entrega_confirmada_por__empleado_rrhh", "revision_entrega_revisada_por", "revision_entrega_revisada_por__empleado_rrhh").order_by("orden", "id"), many=True).data,
                "evidencias_creadas": resumen.evidencias_creadas,
                "evidencias_existentes": resumen.evidencias_existentes,
                "paradas_actualizadas": resumen.paradas_actualizadas,
                "lineas_recibidas": resumen.lineas_recibidas,
                "lineas_pendientes_point": resumen.lineas_pendientes_point,
            },
            status=status.HTTP_200_OK,
        )


class LogisticaRutaCargaLineaValidarView(_LogisticaBaseView):
    def post(self, request, ruta_id: int, linea_id: int):
        repartidor = _get_repartidor_for_user(request.user)
        if not repartidor or not _can_operate_pwa(request.user):
            return Response({"detail": "Solo repartidores registrados pueden validar carga."}, status=status.HTTP_403_FORBIDDEN)
        ruta = get_object_or_404(RutaEntrega.objects.select_related("repartidor", "unidad_operativa"), pk=ruta_id)
        serializer = RutaCargaLineaValidarSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        payload = serializer.validated_data
        try:
            linea = validar_linea_carga(
                user=request.user,
                ruta=ruta,
                repartidor=repartidor,
                linea_id=linea_id,
                cantidad_cargada=payload["cantidad_cargada"],
                motivo_diferencia=payload.get("motivo_diferencia") or "",
                notas=payload.get("notas") or "",
                client_event_id=payload.get("client_event_id") or "",
                source_hash=payload.get("source_hash") or "",
                transfer_external_id=payload.get("transfer_external_id") or "",
                detail_external_id=payload.get("detail_external_id") or "",
                parada_id=payload.get("parada_id"),
            )
        except PermissionDenied as exc:
            return Response({"detail": str(exc)}, status=status.HTTP_403_FORBIDDEN)
        except ValidationError as exc:
            return Response({"detail": exc.message if hasattr(exc, "message") else exc.messages}, status=status.HTTP_400_BAD_REQUEST)
        checklist = linea.checklist
        if checklist.estatus == checklist.ESTATUS_CONFIRMADA:
            registrar_evento_checklist_confirmado(ruta=ruta, user=request.user)
        return Response(
            {
                "linea": RutaCargaChecklistLineaSerializer(linea, context={"request": request}).data,
                "checklist": RutaCargaChecklistSerializer(checklist, context={"request": request}).data,
            },
            status=status.HTTP_200_OK,
        )


class LogisticaRutaCargaProductoTramoValidarView(_LogisticaBaseView):
    def post(self, request, ruta_id: int):
        repartidor = _get_repartidor_for_user(request.user)
        if not repartidor or not _can_operate_pwa(request.user):
            return Response({"detail": "Solo repartidores registrados pueden validar carga."}, status=status.HTTP_403_FORBIDDEN)
        ruta = get_object_or_404(RutaEntrega.objects.select_related("repartidor", "unidad_operativa"), pk=ruta_id)
        serializer = RutaCargaProductoTramoValidarSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        payload = serializer.validated_data
        try:
            lineas = validar_producto_tramo_carga(
                user=request.user,
                ruta=ruta,
                repartidor=repartidor,
                item_code=payload.get("item_code") or "",
                item_name=payload["item_name"],
                unit=payload.get("unit") or "",
                cantidad_cargada=payload["cantidad_cargada"],
                client_event_id=payload.get("client_event_id") or "",
            )
        except PermissionDenied as exc:
            return Response({"detail": str(exc)}, status=status.HTTP_403_FORBIDDEN)
        except ValidationError as exc:
            return Response({"detail": exc.message if hasattr(exc, "message") else exc.messages}, status=status.HTTP_400_BAD_REQUEST)
        checklist = lineas[0].checklist
        checklist.refresh_from_db()
        if checklist.estatus == checklist.ESTATUS_CONFIRMADA:
            registrar_evento_checklist_confirmado(ruta=ruta, user=request.user)
        return Response(
            {
                "lineas": RutaCargaChecklistLineaSerializer(lineas, many=True, context={"request": request}).data,
                "checklist": RutaCargaChecklistSerializer(checklist, context={"request": request}).data,
            },
            status=status.HTTP_200_OK,
        )


class LogisticaRutaCargaSucursalGuardarView(_LogisticaBaseView):
    def post(self, request, ruta_id: int, parada_id: int):
        repartidor = _get_repartidor_for_user(request.user)
        if not repartidor or not _can_operate_pwa(request.user):
            return Response(
                {"error": "usuario_no_autorizado", "mensaje": "Solo el chofer titular puede guardar la carga."},
                status=status.HTTP_403_FORBIDDEN,
            )
        ruta = get_object_or_404(RutaEntrega, pk=ruta_id)
        serializer = RutaCargaSucursalGuardarSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        payload = serializer.validated_data
        try:
            resultado = guardar_carga_sucursal(
                actor=request.user,
                ruta=ruta,
                contexto_token=payload["contexto_token"],
                parada_id=parada_id,
                client_event_id=payload["client_event_id"],
                lineas=payload["lineas"],
            )
        except PermissionDenied as exc:
            return Response(
                {"error": "usuario_no_autorizado", "mensaje": str(exc)},
                status=status.HTTP_403_FORBIDDEN,
            )
        except ContextoOperativoObsoleto as exc:
            return Response(
                {
                    "error": exc.codigo,
                    "mensaje": str(exc),
                    "productos_afectados": list(exc.productos_afectados),
                },
                status=status.HTTP_409_CONFLICT,
            )
        except ConflictoIdempotencia as exc:
            return Response(
                {"error": exc.codigo, "mensaje": str(exc)},
                status=status.HTTP_409_CONFLICT,
            )
        except CargaSucursalError as exc:
            return Response(
                {"error": exc.codigo, "mensaje": str(exc)},
                status=status.HTTP_400_BAD_REQUEST,
            )
        return Response(resultado, status=status.HTTP_200_OK)


class LogisticaRutasControlView(_LogisticaBaseView):
    def get(self, request):
        if not can_view_submodule(request.user, "logistica", "rutas"):
            return Response({"detail": "No tienes permisos para consultar control de rutas."}, status=status.HTTP_403_FORBIDDEN)

        limit = self._bounded_int(request.query_params.get("limit"), default=50, min_value=1, max_value=200)
        fecha = timezone.localdate()
        fecha_param = (request.query_params.get("fecha") or "").strip()
        if fecha_param:
            try:
                fecha = timezone.datetime.fromisoformat(fecha_param).date()
            except ValueError:
                return Response({"detail": "Fecha inválida. Usa YYYY-MM-DD."}, status=status.HTTP_400_BAD_REQUEST)

        data = resumen_control_rutas(fecha=fecha, limit=limit)
        return Response(
            {
                "fecha": data["fecha"].isoformat(),
                "metricas": {
                    "eventos_criticos": data["eventos_criticos"],
                    "desvios": data["desvios"],
                    "gps_perdido": data["gps_perdido"],
                },
                "rutas": [
                    {
                        "ruta": LogisticaRutaSerializer(row["ruta"]).data,
                        "ultima_ubicacion": UbicacionRutaSerializer(row["ultima_ubicacion"]).data if row["ultima_ubicacion"] else None,
                        "paradas_total": row["paradas_total"],
                        "paradas_visitadas": row["paradas_visitadas"],
                        "eventos_alerta": row["eventos_alerta"],
                        "gps_minutos": row["gps_minutos"],
                    }
                    for row in data["rutas"]
                ],
            },
            status=status.HTTP_200_OK,
        )


class LogisticaRutaTrackingView(_LogisticaBaseView):
    def get(self, request, ruta_id: int):
        ruta = get_object_or_404(RutaEntrega, pk=ruta_id)
        repartidor = _get_repartidor_for_request(request)
        can_view_tracking = can_manage_submodule(request.user, "logistica", "rutas") or repartidor_participa_en_ruta(
            ruta=ruta,
            repartidor=repartidor,
        )
        if not can_view_tracking:
            return Response({"detail": "No tienes permisos para consultar seguimiento GPS de esta ruta."}, status=status.HTTP_403_FORBIDDEN)
        return Response(
            {
                "ruta": LogisticaRutaSerializer(ruta).data,
                "paradas": ParadaRutaSerializer(ruta.paradas.select_related("ruta", "punto", "punto__sucursal", "entrega_confirmada_por", "entrega_confirmada_por__empleado_rrhh", "revision_entrega_revisada_por", "revision_entrega_revisada_por__empleado_rrhh"), many=True).data,
                "ubicaciones": UbicacionRutaSerializer(ruta.ubicaciones.select_related("repartidor__user", "unidad")[:200], many=True).data,
                "eventos": EventoRutaSerializer(ruta.eventos.select_related("parada__punto", "ubicacion", "creado_por")[:200], many=True).data,
            },
            status=status.HTTP_200_OK,
        )

    def post(self, request, ruta_id: int):
        if not _can_operate_pwa(request.user):
            return Response({"detail": "No tienes permisos para registrar seguimiento de ruta."}, status=status.HTTP_403_FORBIDDEN)

        ruta = get_object_or_404(RutaEntrega.objects.select_related("repartidor", "unidad_operativa", "bitacora_salida"), pk=ruta_id)
        serializer = UbicacionRutaCreateSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        try:
            ubicacion = registrar_ubicacion_ruta(
                user=request.user,
                ruta=ruta,
                payload=serializer.validated_data,
                ip_registro=request.META.get("REMOTE_ADDR"),
            )
        except PermissionDenied as exc:
            return Response({"detail": str(exc)}, status=status.HTTP_403_FORBIDDEN)
        except ValidationError as exc:
            return Response({"detail": exc.message if hasattr(exc, "message") else exc.messages}, status=status.HTTP_400_BAD_REQUEST)

        data = UbicacionRutaSerializer(ubicacion).data
        data["alertas_tracking"] = getattr(ubicacion, "_alertas_tracking", [])
        return Response(data, status=status.HTTP_201_CREATED)


class LogisticaRutaEventosView(_LogisticaBaseView):
    def post(self, request, ruta_id: int):
        if not can_manage_submodule(request.user, "logistica", "rutas"):
            return Response({"detail": "No tienes permisos para registrar eventos de ruta."}, status=status.HTTP_403_FORBIDDEN)

        ruta = get_object_or_404(RutaEntrega, pk=ruta_id)
        if ruta.estatus in {RutaEntrega.ESTATUS_COMPLETADA, RutaEntrega.ESTATUS_CANCELADA}:
            return Response({"detail": "La ruta ya está cerrada o cancelada; no se pueden agregar eventos manuales."}, status=status.HTTP_400_BAD_REQUEST)
        serializer = EventoRutaCreateSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        payload = serializer.validated_data
        if payload["tipo"] != EventoRuta.TIPO_INCIDENCIA_MANUAL:
            return Response({"detail": "Los eventos automáticos no se registran manualmente desde este endpoint."}, status=status.HTTP_400_BAD_REQUEST)
        parada = None
        if payload.get("parada_id"):
            parada = get_object_or_404(ParadaRuta, pk=payload["parada_id"], ruta=ruta)

        evento = EventoRuta.objects.create(
            ruta=ruta,
            parada=parada,
            tipo=payload.get("tipo") or EventoRuta.TIPO_INCIDENCIA_MANUAL,
            severidad=payload.get("severidad") or EventoRuta.SEVERIDAD_ALERTA,
            descripcion=payload["descripcion"],
            latitud=payload.get("latitud"),
            longitud=payload.get("longitud"),
            metadata=payload.get("metadata") or {},
            creado_por=request.user,
        )
        log_event(
            request.user,
            "CREATE",
            "logistica.EventoRuta",
            str(evento.id),
            {"ruta": ruta.folio, "tipo": evento.tipo, "severidad": evento.severidad},
        )
        return Response(EventoRutaSerializer(evento).data, status=status.HTTP_201_CREATED)


class LogisticaDashboardView(_LogisticaBaseView):
    def get(self, request):
        if not can_view_logistica(request.user):
            return Response({"detail": "No tienes permisos para consultar Logística."}, status=status.HTTP_403_FORBIDDEN)

        return Response(
            {
                "rutas": {
                    "total": RutaEntrega.objects.count(),
                    "planeadas": RutaEntrega.objects.filter(estatus=RutaEntrega.ESTATUS_PLANEADA).count(),
                    "en_ruta": RutaEntrega.objects.filter(estatus=RutaEntrega.ESTATUS_EN_RUTA).count(),
                    "completadas": RutaEntrega.objects.filter(estatus=RutaEntrega.ESTATUS_COMPLETADA).count(),
                },
                "entregas": {
                    "total": EntregaRuta.objects.count(),
                    "pendientes": EntregaRuta.objects.filter(estatus=EntregaRuta.ESTATUS_PENDIENTE).count(),
                    "en_camino": EntregaRuta.objects.filter(estatus=EntregaRuta.ESTATUS_EN_CAMINO).count(),
                    "entregadas": EntregaRuta.objects.filter(estatus=EntregaRuta.ESTATUS_ENTREGADA).count(),
                    "incidencia": EntregaRuta.objects.filter(estatus=EntregaRuta.ESTATUS_INCIDENCIA).count(),
                },
                "monto_estimado_total": str(
                    EntregaRuta.objects.aggregate(total=Sum("monto_estimado")).get("total") or Decimal("0")
                ),
            },
            status=status.HTTP_200_OK,
        )
