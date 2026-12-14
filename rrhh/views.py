from __future__ import annotations

from calendar import monthrange
from copy import copy
from datetime import date as dt_date, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
import re
from tempfile import NamedTemporaryFile
from urllib.parse import urlencode

from django.contrib import messages
from django.contrib.auth.models import Group
from django.contrib.auth.decorators import login_required
from django.core.exceptions import PermissionDenied, ValidationError
from django.core.paginator import Paginator
from django.db import transaction
from django.db.models import Avg, Count, Prefetch, Q, Sum
from django.http import Http404, HttpResponse, JsonResponse
from django.utils.http import content_disposition_header
from rest_framework.exceptions import ValidationError as APIValidationError
from django.shortcuts import get_object_or_404, redirect, render
from django.template.loader import render_to_string
from django.urls import reverse
from django.utils import timezone

from django.contrib.auth import get_user_model

from core.models import AuditLog
from core.access import can_manage_rrhh, can_view_rrhh, can_view_submodule
from core.branch_catalog import resolver_sucursal_por_texto
from core.audit import log_event
from core.notificaciones import notificar_permiso_solicitado
from core.models import Sucursal, UserProfile

from .models import (
    AplicacionGoceVacaciones,
    AsistenciaEmpleado,
    AsignacionJornadaEmpleado,
    AltaPendienteEmpleado,
    BonoEsquema,
    CatalogoFuncionOperativa,
    Empleado,
    EmpleadoBaja,
    EmpleadoIdentidadPendiente,
    HoraExtra,
    ImportacionChecador,
    IncapacidadEmpleado,
    JornadaSemanal,
    JornadaSemanalDia,
    NominaConceptoLinea,
    NominaImportacion,
    NominaLinea,
    NominaPeriodo,
    MovimientoVacaciones,
    PermisoSalida,
    PlantillaAutorizada,
    PrenominaMovimiento,
    Prestamo,
    ReglamentoLaboral,
    ReglaLaboral,
    SolicitudVacaciones,
    VacanteRRHH,
)

LOGISTICA_TIPO_EMPLEADO_DOLCE = "empleado_dolce"
LOGISTICA_TIPO_CONDUCTOR_OCASIONAL = "empleado_conductor_ocasional"
LOGISTICA_TIPOS_RRHH = (
    ("", "Sin acceso a logística"),
    (LOGISTICA_TIPO_EMPLEADO_DOLCE, "Repartidor operativo"),
    (LOGISTICA_TIPO_CONDUCTOR_OCASIONAL, "Conductor ocasional autorizado"),
)
LOGISTICA_TIPOS_RRHH_VALUES = {value for value, _label in LOGISTICA_TIPOS_RRHH}
USUARIOS_ERP_EXCLUIDOS_RRHH = frozenset(
    {
        "ad_agent_service",
        "omnichannel_service",
        "fallas.sucursal.test",
        "debug",
    }
)
from .services_bonos import asegurar_esquemas_base, esquema_codigo, sincronizar_esquemas_bono
from .services_extra_conciliacion import (
    contexto_hora_extra,
    es_hora_extra_automatica,
    formatear_duracion_horas,
)
from .services_horas_extra_autorizacion import ajustar_hora_extra_pendiente, resolver_hora_extra
from .services_horas_extra_jefatura import (
    jefatura_hora_extra_actualizada, sincronizar_jefe_horas_extra_pendientes,
)
from .services_jornadas_empleado import aplicar_jornada_desde_post
from .services_extra_bloqueos import JornadaExtraConflict
from .services_catalogos import (
    NIVEL_ORGANIZACIONAL_CHOICES,
    NIVEL_ORGANIZACIONAL_VALUES,
    area_division_choices,
    area_division_map,
    area_division_values,
    funciones_operativas_catalogo,
    puesto_operativo_choices,
    puesto_operativo_values,
)
from .services_identidad import (
    asegurar_identidad_operativa_empleado,
    buscar_empleado_por_codigo,
    cerrar_identidad_por_codigo_existente,
    desactivar_identidad_operativa_empleado,
    descartar_identidad_pendiente,
    normalizar_codigo_empleado,
    vincular_identidad_pendiente,
)
from .services.lista_raya import guardar_soporte_lista_raya, importar_lista_raya_nomina
from .services_personnel_normalization import build_personnel_normalization_plan
from .services_niveles import jefatura_q, liderazgo_q, jefes_organizacionales
from .services_permisos import (
    can_authorize_direccion,
    can_resolver_permiso_jefe,
    resolver_permiso_direccion,
    resolver_permiso_jefe,
    permisos_empleados_usuario,
    permisos_visibles_usuario,
)
from .serializers import PermisoSalidaSerializer
from .api_views import empleado_de_usuario
from .services_vacaciones import (
    ESTADOS_VACACIONES_PENDIENTES,
    ESTADOS_VACACIONES_VIGENTES,
    aprobar_solicitud_vacaciones_rrhh,
    can_gestionar_vacaciones_jefe,
    can_resolver_vacaciones_jefe,
    crear_solicitud_vacaciones,
    es_dia_laborable,
    goce_vacacional_fifo_activo,
    modificar_solicitud_vacaciones,
    preautorizar_solicitud_vacaciones_jefe,
    rechazar_solicitud_vacaciones,
    saldo_vacaciones_empleado,
    vacaciones_jefe_q,
)
from .services_vacaciones_saldos import desglose_periodos_vacacionales, resumir_periodos_vacacionales
from .services_vacantes import (
    can_autorizar_vacante,
    can_solicitar_vacantes,
    can_ver_vacante,
    consumir_alta_pendiente,
    crear_solicitud_vacante,
)
from recetas.utils.normalizacion import normalizar_nombre


def _parse_decimal(raw: str | None) -> Decimal:
    try:
        return Decimal(str(raw or "0"))
    except (InvalidOperation, TypeError, ValueError):
        return Decimal("0")


def _parse_date(raw: str | None):
    value = (raw or "").strip()
    if not value:
        return None
    try:
        return dt_date.fromisoformat(value)
    except ValueError:
        return None


def _wants_progressive_response(request) -> bool:
    return (
        "application/json" in request.headers.get("Accept", "")
        or request.headers.get("X-Requested-With") == "XMLHttpRequest"
    )


def _action_redirect_url(request, *, fragment: str = "") -> str:
    url = reverse("rrhh:rrhh_vacaciones_list")
    query = request.GET.urlencode()
    if query:
        url = f"{url}?{query}"
    if fragment:
        url = f"{url}#{fragment}"
    return url


def _misma_fecha_en_anio(fecha: dt_date, anio: int) -> dt_date:
    return dt_date(anio, fecha.month, min(fecha.day, monthrange(anio, fecha.month)[1]))


def _ultimo_aniversario(fecha_ingreso: dt_date | None, al: dt_date) -> dt_date | None:
    if not fecha_ingreso:
        return None
    aniversario = _misma_fecha_en_anio(fecha_ingreso, al.year)
    return aniversario if aniversario <= al else _misma_fecha_en_anio(fecha_ingreso, al.year - 1)


def _sumar_meses(fecha: dt_date, meses: int) -> dt_date:
    month = fecha.month - 1 + meses
    year = fecha.year + month // 12
    month = month % 12 + 1
    return dt_date(year, month, min(fecha.day, monthrange(year, month)[1]))


def _codigo_empleado_desde_post(post_data) -> str:
    return normalizar_codigo_empleado(post_data.get("codigo"))


def _codigo_catalogo_desde_valor(valor: str, fallback: str) -> str:
    base = normalizar_nombre(valor or fallback or "").upper()
    base = re.sub(r"[^A-Z0-9_ ]+", " ", base).strip()[:80]
    return re.sub(r"\s+", " ", base)


def _empleado_con_codigo_duplicado(codigo: str, empleado_id: int | None = None) -> Empleado | None:
    if not codigo:
        return None
    qs = Empleado.objects.filter(codigo__iexact=codigo)
    if empleado_id:
        qs = qs.exclude(pk=empleado_id)
    return qs.first()


def _guardar_upload_temporal(archivo) -> Path:
    suffix = Path(archivo.name or "").suffix.lower()
    with NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
        for chunk in archivo.chunks():
            tmp.write(chunk)
        return Path(tmp.name)


def _catalogo_value(post_data, field_name: str, allowed_values: frozenset[str], current_value: str = "") -> str:
    value = (post_data.get(field_name) or "").strip()
    if value == "__otro__":
        raise ValidationError("Solo se permiten valores del catalogo oficial.")
    if value and value not in allowed_values and value != (current_value or ""):
        raise ValidationError("Selecciona un valor del catalogo oficial.")
    return value


def _resolver_sucursal_desde_post(post_data) -> Sucursal | None:
    sucursal_id = (post_data.get("sucursal_id") or "").strip()
    if sucursal_id:
        sucursal_pk = _safe_int(sucursal_id)
        if sucursal_pk is None:
            raise ValidationError("Selecciona una sucursal válida del catálogo.")
        sucursal = Sucursal.objects.filter(pk=sucursal_pk, activa=True).first()
        if not sucursal:
            raise ValidationError("Selecciona una sucursal válida del catálogo.")
        return sucursal

    # Compatibilidad temporal: aceptar texto legacy solo si resuelve al catálogo real.
    sucursal_texto = (post_data.get("sucursal") or "").strip()
    if not sucursal_texto:
        return None
    sucursal = resolver_sucursal_por_texto(sucursal_texto, sucursal_qs=Sucursal.objects.filter(activa=True))
    if not sucursal:
        raise ValidationError("Selecciona una sucursal válida del catálogo.")
    return sucursal


def _sucursal_form_id(*, sucursal_ref_id: int | None, sucursal_texto: str) -> str:
    if sucursal_ref_id:
        return str(sucursal_ref_id)
    sucursal = resolver_sucursal_por_texto(sucursal_texto, sucursal_qs=Sucursal.objects.filter(activa=True))
    return str(sucursal.id) if sucursal else ""


def _organizacion_desde_post(post_data, empleado: Empleado | None = None) -> dict:
    area = _catalogo_value(post_data, "area", area_division_values(), empleado.area if empleado else "")
    defaults = area_division_map().get(area, {})
    puesto_operativo = (
        _catalogo_value(
            post_data,
            "puesto_operativo",
            puesto_operativo_values(),
            empleado.puesto_operativo if empleado else "",
        )
        or defaults.get("puesto_operativo", "")
    )
    nivel_organizacional = _catalogo_value(
        post_data,
        "nivel_organizacional",
        NIVEL_ORGANIZACIONAL_VALUES,
        empleado.nivel_organizacional if empleado else "",
    ) or defaults.get("nivel_organizacional", Empleado.NIVEL_COLABORADOR)
    departamento = (post_data.get("departamento") or defaults.get("departamento") or "").strip()
    departamento_origen = (post_data.get("departamento_origen") or defaults.get("departamento_origen") or departamento).strip()
    return {
        "area": area,
        "departamento": departamento,
        "departamento_origen": departamento_origen,
        "puesto_operativo": puesto_operativo,
        "nivel_organizacional": nivel_organizacional,
        "participa_bonos_ventas": post_data.get("participa_bonos_ventas") == "on",
        "participa_bonos_produccion": post_data.get("participa_bonos_produccion") == "on",
    }


def _resolver_jefe_directo_desde_post(post_data, organizacion: dict, empleado: Empleado | None = None) -> int | None:
    jefe_id = (post_data.get("jefe_directo") or "").strip()
    if not jefe_id:
        return None
    jefe_pk = _safe_int(jefe_id)
    if jefe_pk is None:
        raise ValidationError("Selecciona un jefe directo valido.")
    qs = jefes_organizacionales().filter(pk=jefe_pk)
    if empleado:
        qs = qs.exclude(pk=empleado.pk)
    jefe = qs.first()
    if not jefe:
        raise ValidationError("El jefe directo debe tener liderazgo activo o ser la dirección ya vinculada al equipo.")
    departamento = (organizacion.get("departamento") or "").strip().upper()
    jefe_departamento = (jefe.departamento or "").strip().upper()
    if departamento and jefe_departamento != departamento and jefe.nivel_organizacional != Empleado.NIVEL_DIRECCION:
        raise ValidationError("El jefe directo debe corresponder a la jerarquia del departamento.")
    return jefe.id


def _safe_int(raw: str | None) -> int | None:
    if not isinstance(raw, str):
        return None
    value = raw.strip()
    if not re.fullmatch(r"[0-9]{1,19}", value):
        return None
    numero = int(value)
    return numero if 0 < numero <= 9_223_372_036_854_775_807 else None


def _crear_usuario_rrhh_para_empleado(request, empleado: Empleado):
    if request.POST.get("crear_usuario_erp") != "on":
        return None
    User = get_user_model()
    username = (request.POST.get("nuevo_usuario_username") or "").strip()
    password = (request.POST.get("nuevo_usuario_password") or "").strip()
    if not username:
        raise ValidationError("Captura el usuario para el acceso ERP/app.")
    if User.objects.filter(username__iexact=username).exists():
        raise ValidationError("Ese usuario ya existe. Selecciónalo en Usuario ERP o usa otro username.")
    if len(password) < 8:
        raise ValidationError("La contraseña temporal debe tener al menos 8 caracteres.")

    user = User.objects.create_user(
        username=username,
        email=empleado.email or "",
        password=password,
    )
    user.first_name = empleado.nombre.strip()
    user.last_name = ""
    user.is_active = True
    user.save(update_fields=["first_name", "last_name", "email", "is_active"])

    log_event(
        request.user,
        "CREATE",
        "auth.User",
        str(user.id),
        {
            "username": user.username,
            "source": "rrhh.empleados",
            "empleado": empleado.id,
            "password_created": True,
        },
    )
    return user


def _resolver_usuario_erp_desde_post(request, empleado: Empleado):
    crear_usuario = request.POST.get("crear_usuario_erp") == "on"
    usuario_erp_id = (request.POST.get("usuario_erp") or "").strip()
    if crear_usuario and usuario_erp_id:
        raise ValidationError("Elige crear usuario nuevo o vincular usuario existente, no ambos.")
    if crear_usuario and _logistica_tipo_desde_post(request.POST, empleado) and not _safe_int(request.POST.get("sucursal_app_id")):
        raise ValidationError("Selecciona la sucursal app para crear el usuario con acceso a logística.")
    if crear_usuario:
        return _crear_usuario_rrhh_para_empleado(request, empleado)
    usuario_pk = _safe_int(usuario_erp_id)
    if usuario_pk is not None:
        User = get_user_model()
        nuevo_user = User.objects.filter(pk=usuario_pk).first()
        if nuevo_user and (
            not hasattr(nuevo_user, "empleado_rrhh")
            or nuevo_user.empleado_rrhh is None
            or nuevo_user.empleado_rrhh.pk == empleado.pk
        ):
            return nuevo_user
        if not nuevo_user:
            return None
    if usuario_erp_id == "":
        return empleado.usuario_erp
    return empleado.usuario_erp


def _usuarios_erp_disponibles_rrhh():
    return (
        get_user_model()
        .objects.filter(is_active=True, is_staff=False, is_superuser=False)
        .exclude(username__in=USUARIOS_ERP_EXCLUIDOS_RRHH)
        .order_by("username")
    )


def _logistica_tipo_desde_post(post_data, empleado: Empleado) -> str:
    value = (post_data.get("logistica_tipo_identidad") or "").strip()
    if value not in LOGISTICA_TIPOS_RRHH_VALUES:
        raise ValidationError("Selecciona un tipo de acceso logístico válido.")
    es_repartidor_operativo = (empleado.puesto_operativo or "").strip().upper() == "REPARTIDOR"
    if value == LOGISTICA_TIPO_CONDUCTOR_OCASIONAL and es_repartidor_operativo:
        raise ValidationError("Un puesto operativo repartidor debe quedar como Repartidor operativo.")
    if not value and es_repartidor_operativo:
        return LOGISTICA_TIPO_EMPLEADO_DOLCE
    return value


def _logistica_tipo_explicitado(post_data) -> bool:
    return bool((post_data.get("logistica_tipo_identidad") or "").strip())


def _sucursal_logistica_desde_post(request, empleado: Empleado):
    # El perfil ya fue guardado por asegurar_identidad_operativa_empleado.
    # No reutilizar el selector anterior después de un traslado definitivo.
    profile = UserProfile.objects.select_related("sucursal").filter(user_id=empleado.usuario_erp_id).first()
    if profile:
        return profile.sucursal
    sucursal_app_id = _safe_int(request.POST.get("sucursal_app_id"))
    if sucursal_app_id:
        return Sucursal.objects.filter(pk=sucursal_app_id, activa=True).first()
    if not empleado.usuario_erp_id:
        return None
    try:
        return empleado.usuario_erp.repartidor_logistica.sucursal
    except Exception:
        pass
    try:
        return empleado.usuario_erp.userprofile.sucursal
    except Exception:
        return None


def _sincronizar_logistica_desde_post(request, empleado: Empleado) -> bool:
    tipo_identidad = _logistica_tipo_desde_post(request.POST, empleado)
    if not tipo_identidad:
        return False
    if not empleado.usuario_erp_id:
        if not _logistica_tipo_explicitado(request.POST):
            return False
        raise ValidationError("Vincula o crea usuario ERP/app antes de habilitar acceso logístico.")

    sucursal = _sucursal_logistica_desde_post(request, empleado)
    if not sucursal:
        raise ValidationError("Selecciona la sucursal en app para habilitar acceso logístico.")

    from logistica.models import Repartidor

    repartidor, created = Repartidor.objects.get_or_create(
        user=empleado.usuario_erp,
        defaults={
            "sucursal": sucursal,
            "telefono": empleado.telefono or "",
            "tipo_identidad": tipo_identidad,
        },
    )

    changed_fields: set[str] = set()
    if repartidor.sucursal_id != sucursal.id:
        repartidor.sucursal = sucursal
        changed_fields.add("sucursal")
    if empleado.telefono and repartidor.telefono != empleado.telefono:
        repartidor.telefono = empleado.telefono
        changed_fields.add("telefono")
    if repartidor.tipo_identidad != tipo_identidad:
        repartidor.tipo_identidad = tipo_identidad
        changed_fields.add("tipo_identidad")

    text_fields = {
        "motivo_autorizacion": "motivo_autorizacion",
        "autorizado_por": "autorizado_por",
        "notas_identidad": "notas_identidad",
    }
    for post_field, model_field in text_fields.items():
        value = (request.POST.get(post_field) or "").strip()
        if getattr(repartidor, model_field) != value:
            setattr(repartidor, model_field, value)
            changed_fields.add(model_field)

    field_map = {
        "numero_licencia": "numero_licencia",
        "licencia_expedicion": "licencia_expedicion",
        "licencia_expiracion": "licencia_expiracion",
    }
    for post_field, model_field in field_map.items():
        raw_value = (request.POST.get(post_field) or "").strip()
        value = _parse_date(raw_value) if model_field.startswith("licencia_") else raw_value
        if getattr(repartidor, model_field) != value:
            setattr(repartidor, model_field, value)
            changed_fields.add(model_field)

    archivo = request.FILES.get("archivo_licencia")
    if archivo:
        repartidor.archivo_licencia = archivo
        changed_fields.add("archivo_licencia")

    if changed_fields:
        repartidor.save(update_fields=sorted(changed_fields))

    grupo, _ = Group.objects.get_or_create(name="repartidor")
    if tipo_identidad == LOGISTICA_TIPO_EMPLEADO_DOLCE:
        empleado.usuario_erp.groups.add(grupo)
    elif (empleado.puesto_operativo or "").strip().upper() != "REPARTIDOR":
        empleado.usuario_erp.groups.remove(grupo)

    if created or changed_fields:
        log_event(
            request.user,
            "CREATE" if created else "UPDATE",
            "logistica.Repartidor",
            str(repartidor.id),
            {
                "empleado": empleado.id,
                "username": empleado.usuario_erp.username,
                "tipo_identidad": repartidor.tipo_identidad,
                "campos": sorted(changed_fields),
                "source": "rrhh.empleados",
            },
        )
    return created or bool(changed_fields)


RRHH_MODULE_TABS = [
    {"label": "Indicadores", "url_name": "rrhh:rrhh_indicadores", "key": "dashboard", "submodule": "dashboard"},
    {"label": "Organización", "url_name": "rrhh:rrhh_organizacion", "key": "organizacion", "submodule": "organizacion"},
    {"label": "Catálogos", "url_name": "rrhh:rrhh_catalogos", "key": "catalogos", "submodule": "catalogos"},
    {"label": "Empleados", "url_name": "rrhh:empleados", "key": "empleados", "submodule": "empleados"},
    {"label": "Gafetes", "url_name": "rrhh:gafetes", "key": "gafetes", "submodule": "empleados"},
    {"label": "Cumpleaños", "url_name": "rrhh:rrhh_cumpleanos", "key": "cumpleanos", "submodule": "cumpleanos"},
    {"label": "Permisos", "url_name": "rrhh:rrhh_permisos_list", "key": "permisos", "submodule": "permisos"},
    {"label": "Suspensiones", "url_name": "rrhh:rrhh_suspensiones", "key": "suspensiones", "submodule": "permisos"},
    {"label": "Incapacidades", "url_name": "rrhh:rrhh_incapacidades", "key": "incapacidades", "submodule": "nomina"},
    {"label": "Vacaciones", "url_name": "rrhh:rrhh_vacaciones_list", "key": "vacaciones", "submodule": "vacaciones"},
    {"label": "Horas extra", "url_name": "rrhh:rrhh_he_list", "key": "horas_extra", "submodule": "horas_extra"},
    {"label": "Asistencias", "url_name": "rrhh:rrhh_asistencias", "key": "asistencias", "submodule": "asistencias"},
    {"label": "Reporte asistencia", "url_name": "rrhh:rrhh_reporte_asistencia", "key": "reporte_asistencia", "submodule": "asistencias"},
    {"label": "Checador", "url_name": "rrhh:rrhh_importar", "key": "checador", "submodule": "importar_checador"},
    {"label": "Vacantes", "url_name": "rrhh:rrhh_vacantes", "key": "vacantes", "submodule": "vacantes"},
    {"label": "Préstamos", "url_name": "rrhh:rrhh_prestamos_lista", "key": "prestamos", "submodule": "prestamos"},
    {"label": "Nómina", "url_name": "rrhh:nomina", "key": "nomina", "submodule": "nomina"},
    {"label": "Prenómina", "url_name": "rrhh:prenomina", "key": "prenomina", "submodule": "nomina"},
]


IDENTITY_PLANE_LABELS = {
    "accesos": "Accesos",
    "catalogos": "Catálogos",
    "personal": "Personal",
    "repartidores": "Repartidores",
    "usuarios": "Usuarios",
}

IDENTITY_SEVERITY_LABELS = {
    "risk": "Riesgo",
    "warning": "Revisión",
    "info": "Info",
}

IDENTITY_ACTION_LABELS = {
    "alinear_area_repartidor": "Alinear área de repartidor",
    "alinear_puesto_operativo_y_area": "Alinear área y puesto",
    "capturar_sucursal_requerida": "Capturar sucursal",
    "clasificar_cuenta_no_personal": "Clasificar cuenta técnica",
    "clasificar_usuario_sin_empleado": "Clasificar usuario sin empleado",
    "crear_departamento_core_faltante": "Crear departamento catálogo",
    "crear_perfil_desde_empleado_vinculado": "Crear perfil operativo",
    "definir_nivel_organizacional": "Definir nivel",
    "resolver_sucursal_legacy_no_mapeada": "Resolver sucursal no mapeada",
    "revisar_alias_grupo_canonico": "Revisar alias de grupo",
    "revisar_fusion_grupo_mayusculas": "Fusionar grupos por mayúsculas",
    "revisar_grupos_alias_en_usuario": "Revisar alias en usuario",
    "revisar_puesto_operativo_no_catalogado": "Revisar puesto no catalogado",
    "revisar_usuario_con_multiples_grupos": "Revisar múltiples grupos",
    "revisar_usuario_repartidor_sin_empleado": "Vincular usuario app a empleado",
    "separar_grupos_repartidor": "Separar rol repartidor",
    "separar_jefatura_de_puesto_operativo": "Separar jefatura de puesto",
    "validar_produccion_vs_embetunado": "Validar Producción vs Embetunado",
    "vincular_usuario_o_crear_perfil": "Vincular usuario o perfil",
    "vincular_usuario_repartidor": "Vincular usuario real de repartidor",
}


def _identity_map_context(limit: int = 80) -> dict:
    report = build_personnel_normalization_plan(limit=limit)
    rows = []
    for item in report["proposals"]:
        rows.append(
            {
                **item,
                "plane_label": IDENTITY_PLANE_LABELS.get(item["plane"], item["plane"]),
                "severity_label": IDENTITY_SEVERITY_LABELS.get(item["severity"], item["severity"]),
                "action_label": IDENTITY_ACTION_LABELS.get(item["action"], item["action"].replace("_", " ").title()),
            }
        )
    return {
        "summary": report["summary"],
        "rows": rows,
        "dry_run": report["dry_run"],
        "writes": report["writes"],
    }


def _has_rrhh_task_access(user, tab_key: str) -> bool:
    if not user or not getattr(user, "is_authenticated", False):
        return False
    if tab_key == "permisos":
        return Empleado.objects.filter(activo=True, jefe_directo__usuario_erp=user).exists()
    if tab_key == "vacantes":
        return bool(
            can_solicitar_vacantes(user)
            or can_autorizar_vacante(user)
            or can_ver_vacante(user)
            or VacanteRRHH.objects.filter(Q(solicitado_por=user) | Q(creado_por=user)).exists()
        )
    if tab_key == "prestamos":
        from .services_prestamos import prestamos_jefe_q

        return Prestamo.objects.filter(prestamos_jefe_q(user)).exists()
    if tab_key == "horas_extra":
        return HoraExtra.objects.filter(jefe_directo=user).exists()
    if tab_key == "vacaciones":
        return SolicitudVacaciones.objects.filter(vacaciones_jefe_q(user) | Q(creado_por=user)).exists()
    if tab_key == "incapacidades":
        return IncapacidadEmpleado.objects.filter(registrada_por=user).exists()
    return False


def _module_tabs(active: str, user=None) -> list[dict]:
    tabs = []
    for tab in RRHH_MODULE_TABS:
        if tab["key"] == "cumpleanos" and user is not None:
            from .services_cumpleanos import puede_ver_cumpleanos

            if puede_ver_cumpleanos(user):
                tabs.append({"label": tab["label"], "url_name": tab["url_name"], "active": active == tab["key"]})
            continue
        if tab["key"] == "catalogos" and user is not None and not can_manage_rrhh(user):
            continue
        if user is not None and not (
            tab["key"] == "catalogos"
            or (active == tab["key"] == "permisos" and permisos_empleados_usuario(user).exists())
            or can_view_submodule(user, "rrhh", tab["submodule"])
            or _has_rrhh_task_access(user, tab["key"])
        ):
            continue
        tabs.append(
            {
                "label": tab["label"],
                "url_name": tab["url_name"],
                "active": active == tab["key"],
            }
        )
    return tabs


def _rrhh_enterprise_chain(
    *,
    empleados_total: int,
    empleados_activos: int,
    nominas_total: int,
    nominas_borrador: int,
    nominas_cerradas: int,
    nominas_pagadas: int,
) -> list[dict]:
    chain = [
        {
            "step": "01",
            "title": "Maestro de personal",
            "detail": "Altas activas, área y puesto del personal operativo.",
            "count": empleados_activos,
            "status": "Base activa" if empleados_activos else "Sin base activa",
            "tone": "success" if empleados_activos else "warning",
            "url": reverse("rrhh:empleados"),
            "cta": "Abrir empleados",
            "owner": "RRHH / Administración",
            "next_step": "Mantener plantilla activa y alineada con puesto, área y contrato.",
        },
        {
            "step": "02",
            "title": "Periodos de nómina",
            "detail": "Periodos creados para captura y control documental.",
            "count": nominas_total,
            "status": "Con periodos" if nominas_total else "Sin periodos",
            "tone": "success" if nominas_total else "warning",
            "url": reverse("rrhh:nomina"),
            "cta": "Abrir nómina",
            "owner": "RRHH / Nómina",
            "next_step": "Abrir periodos correctos y asegurar calendario de cálculo.",
        },
        {
            "step": "03",
            "title": "Cálculo y cierre",
            "detail": "Nóminas pendientes de cierre o validación.",
            "count": nominas_borrador,
            "status": "Sin borradores" if nominas_borrador == 0 else f"{nominas_borrador} en borrador",
            "tone": "success" if nominas_borrador == 0 else "danger",
            "url": reverse("rrhh:nomina") + f"?estatus={NominaPeriodo.ESTATUS_BORRADOR}",
            "cta": "Revisar borradores",
            "owner": "RRHH / Cálculo",
            "next_step": "Cerrar borradores y validar cálculo neto del periodo.",
        },
        {
            "step": "04",
            "title": "Pago y trazabilidad",
            "detail": "Nóminas cerradas o pagadas con control documental.",
            "count": nominas_pagadas,
            "status": "Pagadas" if nominas_pagadas else f"{nominas_cerradas} cerradas",
            "tone": "success" if nominas_pagadas or nominas_cerradas else "warning",
            "url": reverse("rrhh:nomina"),
            "cta": "Ver cierre",
            "owner": "RRHH / Auditoría",
            "next_step": "Documentar pago y resguardar evidencia de cierre del periodo.",
        },
    ]
    for index, item in enumerate(chain):
        previous = chain[index - 1] if index else None
        item["completion"] = 100 if item.get("tone") == "success" else (60 if item.get("tone") == "warning" else 25)
        item["depends_on"] = previous["title"] if previous else "Origen del módulo"
        if previous:
            item["dependency_status"] = (
                f"Condicionado por {previous['title'].lower()}"
                if previous.get("tone") != "success"
                else f"Listo desde {previous['title'].lower()}"
            )
        else:
            item["dependency_status"] = "Punto de arranque del módulo"
    return chain


def _month_bounds(raw_month: str | None):
    today = timezone.localdate()
    raw_month = (raw_month or today.strftime("%Y-%m")).strip()
    try:
        year, month = [int(part) for part in raw_month.split("-", 1)]
        start = dt_date(year, month, 1)
    except (TypeError, ValueError):
        start = dt_date(today.year, today.month, 1)
        raw_month = start.strftime("%Y-%m")
    end = dt_date(start.year, start.month, monthrange(start.year, start.month)[1])
    return raw_month, start, end


def _area_key(value: str | None) -> str:
    return (value or "SIN AREA").strip().upper() or "SIN AREA"


def _pct(numerator: Decimal | int, denominator: Decimal | int) -> Decimal:
    denominator = Decimal(str(denominator or "0"))
    if denominator == 0:
        return Decimal("0")
    return (Decimal(str(numerator or "0")) / denominator * Decimal("100")).quantize(Decimal("0.01"))


def _bajas_unicas(queryset):
    vistas = set()
    bajas = []
    for baja in queryset.order_by("fecha_baja", "creado_en", "id"):
        identidad = baja.empleado_id or normalizar_nombre(baja.nombre)
        clave = (identidad, baja.fecha_baja)
        if clave not in vistas:
            vistas.add(clave)
            bajas.append(baja)
    return bajas


def _rrhh_document_stage_rows(
    *,
    empleados_total: int,
    empleados_activos: int,
    nominas_total: int,
    nominas_borrador: int,
    nominas_cerradas: int,
    nominas_pagadas: int,
) -> list[dict]:
    rows = [
        {
            "label": "Empleados activos",
            "open": empleados_activos,
            "closed": max(empleados_total - empleados_activos, 0),
            "detail": "Personal activo frente a inactivo.",
            "url": reverse("rrhh:empleados"),
            "owner": "RRHH / Administración",
            "next_step": "Regularizar plantilla activa y vigencia contractual.",
        },
        {
            "label": "Nóminas en borrador",
            "open": nominas_borrador,
            "closed": max(nominas_total - nominas_borrador, 0),
            "detail": "Periodos pendientes de cierre frente a periodos avanzados.",
            "url": reverse("rrhh:nomina") + f"?estatus={NominaPeriodo.ESTATUS_BORRADOR}",
            "owner": "RRHH / Nómina",
            "next_step": "Cerrar borradores y validar incidencias del periodo.",
        },
        {
            "label": "Nóminas cerradas",
            "open": nominas_cerradas,
            "closed": nominas_pagadas,
            "detail": "Periodos cerrados frente a pagados.",
            "url": reverse("rrhh:nomina") + f"?estatus={NominaPeriodo.ESTATUS_CERRADA}",
            "owner": "RRHH / Cálculo",
            "next_step": "Liberar pago y documentar cierre definitivo.",
        },
        {
            "label": "Nóminas pagadas",
            "open": nominas_pagadas,
            "closed": max(nominas_total - nominas_pagadas, 0),
            "detail": "Periodos ya liquidados frente a pendientes.",
            "url": reverse("rrhh:nomina") + f"?estatus={NominaPeriodo.ESTATUS_PAGADA}",
            "owner": "RRHH / Auditoría",
            "next_step": "Archivar evidencia y conciliar histórico del periodo.",
        },
    ]
    for row in rows:
        total = int(row["open"]) + int(row["closed"])
        row["completion"] = int(round((int(row["closed"]) / total) * 100)) if total else 100
    return rows


def _rrhh_operational_health_cards(
    *,
    focus: str,
    primary_open: int,
    secondary_open: int,
    ready_count: int,
) -> list[dict[str, object]]:
    if focus == "empleados":
        return [
            {
                "label": "Personal activo",
                "value": ready_count,
                "tone": "success" if ready_count else "warning",
                "detail": "Colaboradores activos listos para operación.",
            },
            {
                "label": "Nóminas abiertas",
                "value": primary_open,
                "tone": "warning" if primary_open else "success",
                "detail": "Periodos aún en captura o cierre.",
            },
            {
                "label": "Periodos pagados",
                "value": secondary_open,
                "tone": "primary",
                "detail": "Periodos ya liquidados con trazabilidad.",
            },
        ]
    if focus == "nomina":
        return [
            {
                "label": "Borradores activos",
                "value": primary_open,
                "tone": "warning" if primary_open else "success",
                "detail": "Nóminas que todavía requieren cierre.",
            },
            {
                "label": "Nóminas cerradas",
                "value": secondary_open,
                "tone": "primary",
                "detail": "Periodos validados pendientes de pago o archivados.",
            },
            {
                "label": "Nóminas pagadas",
                "value": ready_count,
                "tone": "success",
                "detail": "Periodos liquidados correctamente.",
            },
        ]
    return [
        {
            "label": "Líneas capturadas",
            "value": primary_open,
            "tone": "primary",
            "detail": "Partidas salariales registradas en el periodo.",
        },
        {
            "label": "Periodo abierto",
            "value": secondary_open,
            "tone": "warning" if secondary_open else "success",
            "detail": "Indica si el periodo sigue pendiente de cierre.",
        },
        {
            "label": "Periodo cerrado",
            "value": ready_count,
            "tone": "success",
            "detail": "Periodo con cierre o pago documentado.",
        },
    ]


def _rrhh_governance_rows(rows: list[dict], owner_default: str = "RRHH / Operación") -> list[dict]:
    governance_rows: list[dict] = []
    for row in rows:
        governance_rows.append(
            {
                "front": row.get("label", "Frente RRHH"),
                "owner": row.get("owner") or owner_default,
                "blockers": int(row.get("open") or 0),
                "completion": int(row.get("completion") or 0),
                "detail": row.get("detail", ""),
                "next_step": row.get("next_step") or "Seguir flujo RRHH",
                "url": row.get("url") or reverse("rrhh:empleados"),
                "cta": "Abrir",
            }
        )
    return governance_rows


def _rrhh_maturity_summary(*, chain: list[dict], default_url: str) -> dict[str, object]:
    completed_steps = sum(1 for item in chain if item.get("tone") == "success")
    attention_steps = len(chain) - completed_steps
    coverage_pct = int(round((completed_steps / len(chain)) * 100)) if chain else 0
    next_priority = next((item for item in chain if item.get("tone") != "success"), None)
    if not next_priority:
        next_priority = {
            "title": "Operación estabilizada",
            "detail": "No hay brechas críticas abiertas en RRHH.",
            "url": default_url,
            "cta": "Abrir RRHH",
        }
    return {
        "completed_steps": completed_steps,
        "attention_steps": attention_steps,
        "coverage_pct": coverage_pct,
        "next_priority_title": next_priority.get("title", "Operación estabilizada"),
        "next_priority_detail": next_priority.get("detail", "No hay brechas críticas abiertas en RRHH."),
        "next_priority_url": next_priority.get("url", default_url),
        "next_priority_cta": next_priority.get("cta", "Abrir RRHH"),
    }


def _rrhh_critical_path_rows(chain: list[dict[str, object]]) -> list[dict[str, object]]:
    severity_order = {"danger": 0, "warning": 1, "success": 2}
    ranked = sorted(
        chain,
        key=lambda item: (
            severity_order.get(str(item.get("tone") or "warning"), 9),
            -int(item.get("count") or 0),
            int(item.get("completion") or 0),
        ),
    )
    rows: list[dict[str, object]] = []
    for index, item in enumerate(ranked[:4], start=1):
        rows.append(
            {
                "rank": f"R{index}",
                "title": item.get("title", "Tramo RRHH"),
                "owner": item.get("owner", "RRHH / Operación"),
                "status": item.get("status", "Sin estado"),
                "tone": item.get("tone", "warning"),
                "count": int(item.get("count") or 0),
                "completion": int(item.get("completion") or 0),
                "depends_on": item.get("depends_on", "Origen del módulo"),
                "dependency_status": item.get("dependency_status", "Sin dependencia registrada"),
                "detail": item.get("detail", ""),
                "next_step": item.get("next_step", "Continuar flujo RRHH"),
                "url": item.get("url", reverse("rrhh:empleados")),
                "cta": item.get("cta", "Abrir"),
            }
        )
    return rows


def _rrhh_executive_radar_rows(
    governance_rows: list[dict[str, object]],
    *,
    default_owner: str = "RRHH / Operación",
    fallback_url: str,
) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for row in governance_rows[:4]:
        completion = int(row.get("completion") or 0)
        blockers = int(row.get("blockers") or 0)
        if blockers <= 0 and completion >= 90:
            tone = "success"
            status = "Controlado"
            dominant_blocker = "Sin bloqueo activo"
        elif completion >= 50:
            tone = "warning"
            status = "En seguimiento"
            dominant_blocker = row.get("detail", "") or "Brecha de RH en seguimiento"
        else:
            tone = "danger"
            status = "Con bloqueo"
            dominant_blocker = row.get("detail", "") or "Bloqueo de RH abierto"
        rows.append(
            {
                "phase": row.get("front", "Frente de RH"),
                "owner": row.get("owner") or default_owner,
                "status": status,
                "tone": tone,
                "blockers": blockers,
                "progress_pct": completion,
                "dominant_blocker": dominant_blocker,
                "depends_on": row.get("front", "Origen del módulo"),
                "dependency_status": row.get("next_step", "Sin dependencia registrada"),
                "next_step": row.get("next_step", "Abrir frente"),
                "url": row.get("url", fallback_url),
                "cta": row.get("cta", "Abrir"),
            }
        )
    return rows


def _rrhh_command_center(*, governance_rows: list[dict], maturity_summary: dict[str, object]) -> dict[str, object]:
    blockers = sum(int(row.get("blockers") or 0) for row in governance_rows)
    primary_row = max(governance_rows, key=lambda row: int(row.get("blockers") or 0), default={}) if governance_rows else {}
    tone = "success" if blockers == 0 else ("warning" if blockers <= 3 else "danger")
    status = "Listo para operar" if blockers == 0 else ("En atención" if blockers <= 3 else "Crítico")
    return {
        "owner": primary_row.get("owner") or "RRHH / Operación",
        "status": status,
        "tone": tone,
        "blockers": blockers,
        "next_step": maturity_summary.get("next_priority_detail") or "Continuar cierre documental del módulo.",
        "cta": maturity_summary.get("next_priority_cta") or primary_row.get("cta") or "Abrir",
        "url": maturity_summary.get("next_priority_url") or primary_row.get("url") or reverse("rrhh:empleados"),
    }


def _rrhh_release_gate_rows(
    *,
    empleados_total: int,
    empleados_activos: int,
    nominas_borrador: int,
    nominas_cerradas: int,
    nominas_pagadas: int,
    default_url: str,
) -> list[dict[str, object]]:
    return [
        {
            "step": "01",
            "title": "Maestro de colaboradores listo para operar",
            "detail": "Colaboradores activos y listos para operar en RRHH.",
            "completed": empleados_activos,
            "open_count": max(empleados_total - empleados_activos, 0),
            "total": max(empleados_total, 1),
            "tone": "success" if empleados_total and empleados_activos >= empleados_total else "warning",
            "url": default_url,
            "cta": "Revisar colaboradores",
        },
        {
            "step": "02",
            "title": "Periodo validado y cerrado",
            "detail": "Nóminas cerradas o listas para pago con cálculo completo.",
            "completed": nominas_cerradas + nominas_pagadas,
            "open_count": nominas_borrador,
            "total": max(nominas_borrador + nominas_cerradas + nominas_pagadas, 1),
            "tone": "success" if (nominas_cerradas + nominas_pagadas) else "warning",
            "url": reverse("rrhh:nomina"),
            "cta": "Revisar nóminas",
        },
        {
            "step": "03",
            "title": "Pago documentado y conciliado",
            "detail": "Periodos pagados con trazabilidad y cierre documental.",
            "completed": nominas_pagadas,
            "open_count": max((nominas_cerradas + nominas_pagadas) - nominas_pagadas, 0),
            "total": max(nominas_cerradas + nominas_pagadas, 1),
            "tone": "success" if nominas_pagadas else "warning",
            "url": reverse("rrhh:nomina"),
            "cta": "Ver cierres",
        },
    ]


def _rrhh_handoff_map(
    *,
    empleados_activos: int,
    nominas_borrador: int,
    nominas_cerradas: int,
    nominas_pagadas: int,
) -> list[dict[str, object]]:
    return [
        {
            "label": "Personal",
            "count": empleados_activos,
            "status": "Base activa" if empleados_activos else "Sin base activa",
            "detail": "Colaboradores listos para captura y cálculo de periodo.",
            "tone": "success" if empleados_activos else "warning",
            "url": reverse("rrhh:empleados"),
            "cta": "Abrir empleados",
            "owner": "RRHH / Administración",
            "depends_on": "Alta vigente del colaborador",
            "exit_criteria": "Todo colaborador activo debe tener datos listos para captura y cálculo.",
            "next_step": "Completar plantilla activa y regularizar cobertura de personal.",
            "completion": 100 if empleados_activos else 45,
        },
        {
            "label": "Captura",
            "count": nominas_borrador,
            "status": "En cálculo" if nominas_borrador else "Sin borradores",
            "detail": "Periodos todavía abiertos para captura o revisión.",
            "tone": "danger" if nominas_borrador else "success",
            "url": reverse("rrhh:nomina") + f"?estatus={NominaPeriodo.ESTATUS_BORRADOR}",
            "cta": "Revisar borradores",
            "owner": "RRHH / Nómina",
            "depends_on": "Plantilla y cobertura cerradas",
            "exit_criteria": "No dejar periodos abiertos antes de cierre documental.",
            "next_step": "Cerrar borradores y validar cálculo del periodo.",
            "completion": 100 if nominas_borrador == 0 else 55,
        },
        {
            "label": "Cierre",
            "count": nominas_cerradas,
            "status": "Cerradas" if nominas_cerradas else "Sin cierres",
            "detail": "Periodos validados pendientes de pago final o archivo.",
            "tone": "warning" if nominas_cerradas and not nominas_pagadas else "success",
            "url": reverse("rrhh:nomina") + f"?estatus={NominaPeriodo.ESTATUS_CERRADA}",
            "cta": "Ver cierres",
            "owner": "RRHH / Auditoría",
            "depends_on": "Captura y validación del periodo",
            "exit_criteria": "Todo periodo cerrado debe quedar con pago o evidencia de resguardo.",
            "next_step": "Documentar pago o cierre final del periodo.",
            "completion": 100 if nominas_cerradas == 0 or nominas_pagadas else 70,
        },
        {
            "label": "Pago",
            "count": nominas_pagadas,
            "status": "Pagadas" if nominas_pagadas else "Pendientes",
            "detail": "Periodos liquidados con trazabilidad documental.",
            "tone": "success" if nominas_pagadas else "warning",
            "url": reverse("rrhh:nomina") + f"?estatus={NominaPeriodo.ESTATUS_PAGADA}",
            "cta": "Ver pagos",
            "owner": "RRHH / Tesorería",
            "depends_on": "Periodo cerrado y autorizado",
            "exit_criteria": "Pago registrado y resguardado con evidencia trazable.",
            "next_step": "Confirmar liquidación y archivo documental del periodo.",
            "completion": 100 if nominas_pagadas else 60,
        },
    ]


def _rrhh_focus_cards(*, selected_focus: str) -> list[dict[str, object]]:
    cards = [
        {
            "key": "ACTIVOS",
            "label": "Personal activo",
            "count": Empleado.objects.filter(activo=True).count(),
            "detail": "Colaboradores habilitados para operación normal.",
            "url": reverse("rrhh:empleados") + "?enterprise_focus=ACTIVOS&estado=activos",
        },
        {
            "key": "INACTIVOS",
            "label": "Personal inactivo",
            "count": Empleado.objects.filter(activo=False).count(),
            "detail": "Colaboradores fuera de operación o con baja administrativa.",
            "url": reverse("rrhh:empleados") + "?enterprise_focus=INACTIVOS&estado=inactivos",
        },
        {
            "key": "SIN_AREA",
            "label": "Sin área asignada",
            "count": Empleado.objects.filter(Q(area__isnull=True) | Q(area="")).count(),
            "detail": "Expedientes que bloquean trazabilidad por estructura organizacional.",
            "url": reverse("rrhh:empleados") + "?enterprise_focus=SIN_AREA",
        },
        {
            "key": "SIN_SUCURSAL",
            "label": "Sin sucursal",
            "count": Empleado.objects.filter(Q(sucursal__isnull=True) | Q(sucursal="")).count(),
            "detail": "Registros sin centro operativo asignado para control y reporteo.",
            "url": reverse("rrhh:empleados") + "?enterprise_focus=SIN_SUCURSAL",
        },
    ]
    for card in cards:
        card["is_active"] = card["key"] == selected_focus
    return cards


def _rrhh_focus_summary(*, selected_focus: str, count: int) -> dict[str, object] | None:
    if not selected_focus:
        return None
    mapping = {
        "ACTIVOS": ("Personal activo", "Vista enfocada en colaboradores actualmente operativos."),
        "INACTIVOS": ("Personal inactivo", "Vista enfocada en expedientes fuera de operación."),
        "SIN_AREA": ("Sin área asignada", "Vista enfocada en expedientes que requieren estructura organizacional."),
        "SIN_SUCURSAL": ("Sin sucursal", "Vista enfocada en expedientes sin centro operativo asignado."),
    }
    title, detail = mapping.get(
        selected_focus,
        ("Foco RRHH", "Vista enfocada en un subconjunto operativo del módulo de RRHH."),
    )
    return {
        "title": title,
        "detail": detail,
        "count": count,
        "clear_url": reverse("rrhh:empleados"),
    }


def _alta_pendiente_prefill(alta: AltaPendienteEmpleado | None) -> dict[str, str]:
    if not alta:
        return {}
    fecha = alta.fecha_ingreso_sugerida.isoformat() if alta.fecha_ingreso_sugerida else ""
    area = alta.area if alta.area in area_division_values() else ""
    defaults = area_division_map().get(area, {})
    return {
        "id": str(alta.id),
        "nombre": alta.nombre,
        "telefono": alta.telefono,
        "email": alta.email,
        "sucursal": alta.sucursal,
        "departamento": alta.departamento,
        "departamento_origen": alta.departamento,
        "area": area,
        "puesto": alta.puesto,
        "puesto_operativo": defaults.get("puesto_operativo", ""),
        "fecha_ingreso": fecha,
        "nivel_organizacional": defaults.get("nivel_organizacional", Empleado.NIVEL_COLABORADOR),
    }


def _crear_empleado_desde_post(
    request,
    *,
    codigo: str,
    nombre: str,
    organizacion: dict,
    jefe_directo_id: int | None,
    alta_pendiente: AltaPendienteEmpleado | None = None,
) -> Empleado:
    with transaction.atomic():
        sucursal = _resolver_sucursal_desde_post(request.POST)
        empleado = Empleado.objects.create(
            codigo=codigo,
            nombre=nombre,
            rfc=(request.POST.get("rfc") or "").strip(),
            curp=(request.POST.get("curp") or "").strip(),
            nss=(request.POST.get("nss") or "").strip(),
            area=organizacion["area"],
            puesto=(request.POST.get("puesto") or "").strip(),
            departamento_origen=organizacion["departamento_origen"],
            departamento=organizacion["departamento"],
            puesto_operativo=organizacion["puesto_operativo"],
            nivel_organizacional=organizacion["nivel_organizacional"],
            jefe_directo_id=jefe_directo_id,
            tipo_personal=(request.POST.get("tipo_personal") or Empleado.TIPO_POLLYANA).strip(),
            participa_bonos_ventas=organizacion["participa_bonos_ventas"],
            participa_bonos_produccion=organizacion["participa_bonos_produccion"],
            tipo_contrato=(request.POST.get("tipo_contrato") or Empleado.CONTRATO_FIJO).strip(),
            fecha_ingreso=_parse_date(request.POST.get("fecha_ingreso")) or timezone.localdate(),
            salario_diario=_parse_decimal(request.POST.get("salario_diario")),
            telefono=(request.POST.get("telefono") or "").strip(),
            email=(request.POST.get("email") or "").strip(),
            sucursal=sucursal.nombre if sucursal else "",
            sucursal_ref=sucursal,
        )
        empleado.usuario_erp = _resolver_usuario_erp_desde_post(request, empleado)
        if empleado.usuario_erp_id:
            empleado.save(update_fields=["usuario_erp"])
        aplicar_jornada_desde_post(
            empleado=empleado, post=request.POST, actor=request.user, creacion=True,
        )
        sucursal_app_id = (request.POST.get("sucursal_app_id") or "").strip()
        asegurar_identidad_operativa_empleado(
            empleado,
            sucursal_app_id=_safe_int(sucursal_app_id),
        )
        _sincronizar_logistica_desde_post(request, empleado)
        sincronizar_esquemas_bono(empleado, request.POST, organizacion)
        if alta_pendiente:
            consumir_alta_pendiente(
                alta_pendiente,
                empleado,
                request.user,
                fecha_cobertura=empleado.fecha_ingreso,
                nota="Alta registrada desde Capital Humano.",
            )
        log_event(
            request.user,
            "CREATE",
            "rrhh.Empleado",
            str(empleado.id),
            {
                "codigo": empleado.codigo,
                "nombre": empleado.nombre,
                "salario_diario": str(empleado.salario_diario),
            },
        )
    return empleado


_BORRADOR_FICHA_CAMPOS = frozenset({
    "nombre", "codigo", "rfc", "curp", "nss", "area", "puesto", "departamento_origen",
    "departamento", "puesto_operativo", "nivel_organizacional", "jefe_directo",
    "tipo_personal", "tipo_contrato", "fecha_ingreso", "salario_diario", "telefono",
    "email", "sucursal_id", "crear_usuario_erp", "nuevo_usuario_username",
    "sucursal_app_id", "logistica_tipo_identidad", "motivo_autorizacion", "autorizado_por",
    "numero_licencia", "licencia_expedicion", "licencia_expiracion", "notas_identidad",
    "activo", "participa_bonos_ventas", "participa_bonos_produccion",
    "bono_esquema_otro_nombre", "bono_esquema_otro_departamento", "bono_esquema_otro_area",
    "bono_esquema_otro_descripcion", "jornada_gestion_presente", "jornada_id",
    "jornada_fecha_inicio", "jornada_motivo", "alta_pendiente_id",
})


_JORNADA_DIAS = ("Lunes", "Martes", "Miércoles", "Jueves", "Viernes", "Sábado", "Domingo")


def _resumen_jornada_semanal(jornada):
    """Resumen para plantilla y preview, calculado del turno de cada día."""
    por_dia = {dia.dia_semana: dia for dia in jornada.dias.all()}
    resumen = []
    total_minutos = 0
    for indice, nombre in enumerate(_JORNADA_DIAS):
        dia = por_dia.get(indice)
        turno = dia.turno if dia else None
        if turno:
            entrada = turno.hora_entrada.hour * 60 + turno.hora_entrada.minute
            salida = turno.hora_salida.hour * 60 + turno.hora_salida.minute
            minutos = (salida - entrada) % (24 * 60)
            total_minutos += minutos
            horario = f"{turno.hora_entrada:%H:%M}–{turno.hora_salida:%H:%M}"
        else:
            minutos = 0
            horario = "Descanso"
        resumen.append({"nombre": nombre, "horario": horario, "minutos": minutos})
    horas, minutos = divmod(total_minutos, 60)
    total_texto = f"{horas} h {minutos} min semanales" if minutos else f"{horas} h semanales"
    return {"dias_resumen": resumen, "total_minutos": total_minutos, "total_texto": total_texto}


_BORRADOR_LOGISTICA_CAMPOS = frozenset({
    "motivo_autorizacion", "autorizado_por", "numero_licencia", "notas_identidad",
    "licencia_expedicion", "licencia_expiracion",
})


def _borrador_ficha_desde_post(post):
    borrador = {campo: str(post.get(campo) or "") for campo in _BORRADOR_FICHA_CAMPOS}
    borrador["bono_esquemas"] = post.getlist("bono_esquemas")
    return borrador


_FICHA_ID_CAMPOS = frozenset({
    "jefe_directo", "sucursal_id", "sucursal_app_id", "usuario_erp",
    "alta_pendiente_id", "jornada_id",
})
_FICHA_MAX_BONO_ESQUEMAS = 50


def _errores_ids_ficha(post):
    errores = {}
    for campo in _FICHA_ID_CAMPOS:
        valor = (post.get(campo) or "").strip()
        if valor and _safe_int(valor) is None:
            errores[campo] = [f"Selecciona un valor válido para {campo}."]
    bonos = post.getlist("bono_esquemas")
    if len(bonos) > _FICHA_MAX_BONO_ESQUEMAS or any(
        not isinstance(valor, str) or valor != valor.strip() or _safe_int(valor) is None
        for valor in bonos
    ):
        errores["bono_esquemas"] = ["Selecciona hasta 50 esquemas de bono con identificadores válidos."]
    return errores


def _errores_longitud_borrador(borrador):
    from logistica.models import Repartidor

    errores = {}
    for modelo, permitidos in (
        (Empleado, _BORRADOR_FICHA_CAMPOS - _BORRADOR_LOGISTICA_CAMPOS),
        (Repartidor, _BORRADOR_LOGISTICA_CAMPOS),
    ):
        for campo in modelo._meta.fields:
            if campo.name not in permitidos or not campo.max_length:
                continue
            if len(borrador[campo.name]) > campo.max_length:
                errores[campo.name] = [f"{campo.verbose_name} admite máximo {campo.max_length} caracteres."]
    usuario_max = get_user_model()._meta.get_field("username").max_length
    if len(borrador["nuevo_usuario_username"]) > usuario_max:
        errores["nuevo_usuario_username"] = [f"El usuario admite máximo {usuario_max} caracteres."]
    return errores


def _url_ficha_empleado(request, empleado=None, *, abrir_empleado=False):
    filtros = {
        clave: request.GET[clave] for clave in ("q", "estado", "enterprise_focus")
        if clave in request.GET
    }
    if not empleado:
        pendiente = (request.POST.get("alta_pendiente_id") or "").strip()
        pendiente_pk = _safe_int(pendiente)
        if pendiente_pk is not None:
            filtros["alta_pendiente"] = pendiente_pk
    if abrir_empleado and empleado:
        filtros["open_employee"] = empleado.pk
    query = f"?{urlencode(filtros)}" if filtros else ""
    fragmento = (
        f"empleado-{empleado.pk}" if empleado else
        "catalogo-empleados" if request.POST.get("action") == "update" else "alta-empleado"
    )
    return f'{reverse("rrhh:empleados")}{query}#{fragmento}'


def _respuesta_ficha_empleado(request, *, empleado=None, mensaje="", error=None):
    redirect_url = _url_ficha_empleado(request, empleado, abrir_empleado=error is None)
    if error is not None:
        errores = error.message_dict if hasattr(error, "message_dict") else {"jornada": error.messages}
        borrador = _borrador_ficha_desde_post(request.POST)
        errores_ids = _errores_ids_ficha(request.POST)
        errores = {**_errores_longitud_borrador(borrador), **errores_ids, **errores}
        if _wants_progressive_response(request):
            texto = next(iter(errores.values()))[0]
            return JsonResponse({
                "ok": False, "toast": {"type": "error", "message": texto, "persistent": True},
                "errors": errores, "values": borrador,
            }, status=400)
        excedidos = [
            campo for campo, valor in borrador.items()
            if isinstance(valor, str) and len(valor) > 10_000
        ]
        for campo in excedidos:
            borrador.pop(campo)
            errores[campo] = [f"{campo} supera el límite del borrador de 10000 caracteres; vuelve a capturarlo."]
        for campo in errores_ids:
            borrador.pop(campo, None)
        texto = errores[excedidos[0]][0] if excedidos else next(iter(errores.values()))[0]
        messages.error(request, texto)
        request.session["rrhh_ficha_error_flash"] = {
            "accion": "update" if request.POST.get("action") == "update" else "create",
            "empleado_id": empleado.pk if empleado else None,
            "values": borrador,
        }
        return redirect(redirect_url)
    if _wants_progressive_response(request):
        return JsonResponse({
            "ok": True, "toast": {"type": "success", "message": mensaje},
            "redirect": redirect_url, "reload": True,
        })
    messages.success(request, mensaje)
    return redirect(redirect_url)


@login_required
def empleados(request):
    if not can_view_rrhh(request.user):
        raise PermissionDenied("No tienes permisos para ver RRHH")

    if request.method == "POST":
        if not can_manage_rrhh(request.user):
            raise PermissionDenied("No tienes permisos para gestionar RRHH")

        action = (request.POST.get("action") or "create").strip()
        nombre = (request.POST.get("nombre") or "").strip()
        alta_pendiente = None
        alta_pendiente_id = (request.POST.get("alta_pendiente_id") or "").strip()
        if action == "create" and alta_pendiente_id:
            alta_pendiente = AltaPendienteEmpleado.objects.filter(
                pk=_safe_int(alta_pendiente_id),
                estado=AltaPendienteEmpleado.ESTADO_PENDIENTE,
            ).first()
            if not alta_pendiente:
                return _respuesta_ficha_empleado(request, error=ValidationError({
                    "alta_pendiente_id": "Selecciona un alta pendiente válida.",
                }))
        if action == "vincular_identidad":
            pendiente = get_object_or_404(
                EmpleadoIdentidadPendiente,
                pk=request.POST.get("pendiente_id"),
                estado=EmpleadoIdentidadPendiente.ESTADO_PENDIENTE,
            )
            empleado_id = (request.POST.get("empleado_id") or "").strip()
            if not empleado_id.isdigit():
                messages.error(request, "Selecciona el empleado correcto para conciliar el código.")
                return redirect("rrhh:empleados")
            empleado = get_object_or_404(Empleado, pk=int(empleado_id))
            try:
                vincular_identidad_pendiente(pendiente, empleado, user=request.user)
            except ValueError as exc:
                messages.error(request, str(exc))
            else:
                messages.success(
                    request,
                    f"Conciliación cerrada: código {pendiente.codigo_externo} vinculado a {empleado.nombre}.",
                )
            return redirect("rrhh:empleados")
        if action == "cerrar_identidad_codigo":
            pendiente = get_object_or_404(
                EmpleadoIdentidadPendiente,
                pk=request.POST.get("pendiente_id"),
                estado=EmpleadoIdentidadPendiente.ESTADO_PENDIENTE,
            )
            try:
                empleado = cerrar_identidad_por_codigo_existente(pendiente, user=request.user)
            except ValueError as exc:
                messages.error(request, str(exc))
            else:
                messages.success(request, f"Código {pendiente.codigo_externo} ya conciliado con {empleado.nombre}.")
            return redirect("rrhh:empleados")
        if action == "descartar_identidad":
            pendiente = get_object_or_404(
                EmpleadoIdentidadPendiente,
                pk=request.POST.get("pendiente_id"),
                estado=EmpleadoIdentidadPendiente.ESTADO_PENDIENTE,
            )
            notas = (request.POST.get("notas_resolucion") or "").strip()
            descartar_identidad_pendiente(pendiente, user=request.user, notas=notas)
            messages.success(request, f"Código {pendiente.codigo_externo} descartado de la bandeja de conciliación.")
            return redirect("rrhh:empleados")
        if action == "baja":
            empleado = None
            empleado_id = (request.POST.get("empleado") or "").strip()
            if empleado_id and not empleado_id.isdigit():
                messages.error(request, "Selecciona una ficha de empleado válida.")
                return redirect("rrhh:empleados")
            if empleado_id.isdigit():
                empleado = Empleado.objects.filter(pk=int(empleado_id)).first()
                if not empleado:
                    messages.error(request, "La ficha de empleado seleccionada ya no existe.")
                    return redirect("rrhh:empleados")
            fecha_baja = _parse_date(request.POST.get("fecha_baja")) or timezone.localdate()
            fecha_ingreso = _parse_date(request.POST.get("fecha_ingreso"))
            try:
                with transaction.atomic():
                    baja = EmpleadoBaja.objects.create(
                        empleado=empleado,
                        nombre=(request.POST.get("nombre_baja") or (empleado.nombre if empleado else "")).strip(),
                        area=_area_key(request.POST.get("area_baja") or (empleado.area if empleado else "")),
                        puesto=(request.POST.get("puesto_baja") or (empleado.puesto if empleado else "")).strip(),
                        tipo_contrato=(request.POST.get("tipo_contrato_baja") or (empleado.tipo_contrato if empleado else Empleado.CONTRATO_FIJO)).strip(),
                        fecha_ingreso=fecha_ingreso or (empleado.fecha_ingreso if empleado else fecha_baja),
                        fecha_baja=fecha_baja,
                        motivo=(request.POST.get("motivo") or EmpleadoBaja.MOTIVO_OTRO).strip(),
                        observacion=(request.POST.get("observacion") or "").strip(),
                        creado_por=request.user,
                    )
                    if empleado:
                        desactivar_identidad_operativa_empleado(empleado)
            except ValidationError as exc:
                messages.error(request, exc.messages[0])
                return redirect("rrhh:empleados")
            messages.success(request, f"Baja capturada para {baja.nombre}.")
            return redirect("rrhh:empleados")
        if action == "plantilla":
            anio = int(request.POST.get("anio") or timezone.localdate().year)
            mes_raw = (request.POST.get("mes_plantilla") or "").strip()
            mes_val = int(mes_raw) if mes_raw.isdigit() else None
            plantilla, _ = PlantillaAutorizada.objects.update_or_create(
                anio=anio,
                mes=mes_val,
                area=_area_key(request.POST.get("area_plantilla")),
                puesto=(request.POST.get("puesto_plantilla") or "").strip().upper(),
                defaults={
                    "cantidad": int(request.POST.get("cantidad") or 0),
                    "notas": (request.POST.get("notas") or "").strip(),
                    "actualizado_por": request.user,
                },
            )
            messages.success(request, f"Plantilla autorizada actualizada: {plantilla}.")
            return redirect("rrhh:empleados")
        codigo = _codigo_empleado_desde_post(request.POST)
        empleado_edicion = None
        if action == "update":
            empleado_id = (request.POST.get("empleado_id") or "").strip()
            empleado_pk = _safe_int(empleado_id)
            empleado_edicion = Empleado.objects.filter(pk=empleado_pk).first() if empleado_pk else None
            if not empleado_edicion:
                return _respuesta_ficha_empleado(request, error=ValidationError({
                    "empleado_id": "Selecciona un empleado válido para editar.",
                }))
        if action in {"create", "update"}:
            errores_formulario = {
                **_errores_longitud_borrador(_borrador_ficha_desde_post(request.POST)),
                **_errores_ids_ficha(request.POST),
            }
            if errores_formulario:
                return _respuesta_ficha_empleado(
                    request, empleado=empleado_edicion, error=ValidationError(errores_formulario),
                )
        if not nombre:
            return _respuesta_ficha_empleado(request, empleado=empleado_edicion, error=ValidationError({
                "nombre": "Nombre del empleado es obligatorio.",
            }))
        elif action == "update":
            empleado = empleado_edicion
            if duplicado := _empleado_con_codigo_duplicado(codigo, empleado.id):
                return _respuesta_ficha_empleado(request, empleado=empleado, error=ValidationError({
                    "codigo": f"El código {codigo} ya pertenece a {duplicado.nombre}.",
                }))
            else:
                try:
                    organizacion = _organizacion_desde_post(request.POST, empleado)
                except ValidationError as exc:
                    return _respuesta_ficha_empleado(request, empleado=empleado, error=ValidationError({
                        "organizacion": f"Organización inválida: {exc.messages[0]}",
                    }))
                if codigo:
                    empleado.codigo = codigo
                empleado.nombre = nombre
                empleado.rfc = (request.POST.get("rfc") or "").strip()
                empleado.curp = (request.POST.get("curp") or "").strip()
                empleado.nss = (request.POST.get("nss") or "").strip()
                empleado.area = organizacion["area"]
                empleado.puesto = (request.POST.get("puesto") or "").strip()
                empleado.departamento_origen = organizacion["departamento_origen"]
                empleado.departamento = organizacion["departamento"]
                empleado.puesto_operativo = organizacion["puesto_operativo"]
                empleado.nivel_organizacional = organizacion["nivel_organizacional"]
                try:
                    empleado.jefe_directo_id = _resolver_jefe_directo_desde_post(request.POST, organizacion, empleado)
                except ValidationError as exc:
                    return _respuesta_ficha_empleado(request, empleado=empleado, error=ValidationError({
                        "jefe_directo": exc.messages[0],
                    }))
                empleado.tipo_personal = (request.POST.get("tipo_personal") or Empleado.TIPO_POLLYANA).strip()
                empleado.participa_bonos_ventas = organizacion["participa_bonos_ventas"]
                empleado.participa_bonos_produccion = organizacion["participa_bonos_produccion"]
                empleado.tipo_contrato = (request.POST.get("tipo_contrato") or Empleado.CONTRATO_FIJO).strip()
                empleado.fecha_ingreso = _parse_date(request.POST.get("fecha_ingreso")) or empleado.fecha_ingreso
                empleado.salario_diario = _parse_decimal(request.POST.get("salario_diario"))
                empleado.telefono = (request.POST.get("telefono") or "").strip()
                empleado.email = (request.POST.get("email") or "").strip()
                try:
                    sucursal = _resolver_sucursal_desde_post(request.POST)
                except ValidationError as exc:
                    return _respuesta_ficha_empleado(request, empleado=empleado, error=ValidationError({
                        "sucursal_id": exc.messages[0],
                    }))
                empleado.sucursal = sucursal.nombre if sucursal else ""
                empleado.sucursal_ref = sucursal
                empleado.activo = request.POST.get("activo") == "on"
                try:
                    with transaction.atomic():
                        vigente = Empleado.objects.select_for_update().get(pk=empleado.pk)
                        sucursal_anterior_id = _sucursal_form_id(
                            sucursal_ref_id=vigente.sucursal_ref_id, sucursal_texto=vigente.sucursal,
                        )
                        try:
                            empleado.usuario_erp = _resolver_usuario_erp_desde_post(request, empleado)
                        except ValidationError as exc:
                            raise ValidationError({"usuario_erp": exc.messages[0]}) from exc
                        empleado.save()
                        sincronizar_jefe_horas_extra_pendientes(empleado, actor=request.user)
                        aplicar_jornada_desde_post(
                            empleado=empleado, post=request.POST, actor=request.user,
                        )
                        sucursal_app_id = _safe_int(request.POST.get("sucursal_app_id"))
                        if str(empleado.sucursal_ref_id or "") != sucursal_anterior_id:
                            sucursal_app_id = empleado.sucursal_ref_id
                        elif "sucursal_app_id" not in request.POST and empleado.usuario_erp_id:
                            sucursal_app_id = UserProfile.objects.filter(
                                user_id=empleado.usuario_erp_id,
                            ).values_list("sucursal_id", flat=True).first()
                        asegurar_identidad_operativa_empleado(
                            empleado,
                            sucursal_app_id=sucursal_app_id,
                        )
                        _sincronizar_logistica_desde_post(request, empleado)
                        sincronizar_esquemas_bono(empleado, request.POST, organizacion)
                        log_event(
                            request.user,
                            "UPDATE",
                            "rrhh.Empleado",
                            str(empleado.id),
                            {
                                "codigo": empleado.codigo,
                                "nombre": empleado.nombre,
                                "activo": empleado.activo,
                            },
                        )
                except ValidationError as exc:
                    return _respuesta_ficha_empleado(request, empleado=empleado, error=exc)
                return _respuesta_ficha_empleado(
                    request, empleado=empleado, mensaje=f"Empleado {empleado.nombre} actualizado.",
                )
        else:
            try:
                organizacion = _organizacion_desde_post(request.POST)
            except ValidationError as exc:
                return _respuesta_ficha_empleado(request, error=ValidationError({
                    "organizacion": f"Organización inválida: {exc.messages[0]}",
                }))
            if duplicado := _empleado_con_codigo_duplicado(codigo):
                return _respuesta_ficha_empleado(request, error=ValidationError({
                    "codigo": f"El código {codigo} ya pertenece a {duplicado.nombre}.",
                }))
            try:
                jefe_directo_id = _resolver_jefe_directo_desde_post(request.POST, organizacion)
            except ValidationError as exc:
                return _respuesta_ficha_empleado(request, error=ValidationError({
                    "jefe_directo": exc.messages[0],
                }))
            try:
                empleado = _crear_empleado_desde_post(
                    request,
                    codigo=codigo,
                    nombre=nombre,
                    organizacion=organizacion,
                    jefe_directo_id=jefe_directo_id,
                    alta_pendiente=alta_pendiente,
                )
            except ValidationError as exc:
                return _respuesta_ficha_empleado(request, error=exc)
            if alta_pendiente:
                mensaje = f"Empleado {empleado.nombre} registrado desde alta pendiente y vacante actualizada."
            else:
                mensaje = f"Empleado {empleado.nombre} registrado."
            return _respuesta_ficha_empleado(request, empleado=empleado, mensaje=mensaje)

    ficha_error_flash = request.session.pop("rrhh_ficha_error_flash", None) if request.method == "GET" else None
    q = (request.GET.get("q") or "").strip()
    estado = (request.GET.get("estado") or "activos").strip().lower()
    enterprise_focus = (request.GET.get("enterprise_focus") or "").strip().upper()

    asegurar_esquemas_base()
    jornadas_activas = list(JornadaSemanal.objects.filter(activo=True).prefetch_related(
        Prefetch("dias", queryset=JornadaSemanalDia.objects.select_related("turno").order_by("dia_semana"))
    ).order_by("nombre", "pk"))
    for jornada in jornadas_activas:
        jornada.resumen = _resumen_jornada_semanal(jornada)
    resumen_por_jornada = {jornada.pk: jornada.resumen for jornada in jornadas_activas}
    jornada_catalogo = [
        {"id": jornada.pk, "nombre": jornada.nombre, **jornada.resumen}
        for jornada in jornadas_activas
    ]
    qs_base = Empleado.objects.all().prefetch_related(  # rrhh-allow-inactive-history: filtro estado controla historial
        "bonos_esquemas",
        Prefetch("jornadas_asignadas", queryset=AsignacionJornadaEmpleado.objects.select_related(
            "jornada", "creado_por"
        ).prefetch_related(Prefetch(
            "jornada__dias", queryset=JornadaSemanalDia.objects.select_related("turno").order_by("dia_semana")
        )).order_by("-fecha_inicio", "-pk")),
    ).annotate(
        total_lineas_nomina=Count("lineas_nomina")
    )
    qs = qs_base
    if q:
        qs = qs.filter(
            Q(nombre__icontains=q)
            | Q(codigo__icontains=q)
            | Q(rfc__icontains=q)
            | Q(curp__icontains=q)
            | Q(nss__icontains=q)
            | Q(area__icontains=q)
            | Q(puesto__icontains=q)
            | Q(departamento__icontains=q)
            | Q(puesto_operativo__icontains=q)
            | Q(jefe_directo__nombre__icontains=q)
        )
    if estado == "activos":
        qs = qs.filter(activo=True)
    elif estado == "inactivos":
        qs = qs.filter(activo=False)
    if enterprise_focus == "ACTIVOS":
        qs = qs.filter(activo=True)
    elif enterprise_focus == "INACTIVOS":
        qs = qs.filter(activo=False)
    elif enterprise_focus == "SIN_AREA":
        qs = qs.filter(Q(area__isnull=True) | Q(area=""))
    elif enterprise_focus == "SIN_SUCURSAL":
        qs = qs.filter(Q(sucursal__isnull=True) | Q(sucursal=""))

    empleados_total = Empleado.objects.count()
    empleados_activos = Empleado.objects.filter(activo=True).count()
    empleados_inactivos = max(empleados_total - empleados_activos, 0)
    empleados_activos_con_usuario = Empleado.objects.filter(activo=True, usuario_erp__isnull=False).count()
    empleados_activos_sin_usuario = max(empleados_activos - empleados_activos_con_usuario, 0)
    identidades_pendientes_total = EmpleadoIdentidadPendiente.objects.filter(
        estado=EmpleadoIdentidadPendiente.ESTADO_PENDIENTE
    ).count()
    User = get_user_model()
    usuarios_activos_sin_empleado = (
        User.objects.filter(is_active=True, empleado_rrhh__isnull=True)
        .exclude(username__in=USUARIOS_ERP_EXCLUIDOS_RRHH)
        .count()
    )
    from logistica.models import Repartidor

    conductores_activos = Repartidor.objects.filter(user__is_active=True).count()
    conductores_ocasionales = Repartidor.objects.filter(
        user__is_active=True,
        tipo_identidad=LOGISTICA_TIPO_CONDUCTOR_OCASIONAL,
    ).count()
    nominas_total = NominaPeriodo.objects.count()
    nominas_borrador = NominaPeriodo.objects.filter(estatus=NominaPeriodo.ESTATUS_BORRADOR).count()
    nominas_cerradas = NominaPeriodo.objects.filter(estatus=NominaPeriodo.ESTATUS_CERRADA).count()
    nominas_pagadas = NominaPeriodo.objects.filter(estatus=NominaPeriodo.ESTATUS_PAGADA).count()
    enterprise_chain = _rrhh_enterprise_chain(
        empleados_total=empleados_total,
        empleados_activos=empleados_activos,
        nominas_total=nominas_total,
        nominas_borrador=nominas_borrador,
        nominas_cerradas=nominas_cerradas,
        nominas_pagadas=nominas_pagadas,
    )
    document_stage_rows = _rrhh_document_stage_rows(
        empleados_total=empleados_total,
        empleados_activos=empleados_activos,
        nominas_total=nominas_total,
        nominas_borrador=nominas_borrador,
        nominas_cerradas=nominas_cerradas,
        nominas_pagadas=nominas_pagadas,
    )
    maturity_summary = _rrhh_maturity_summary(
        chain=enterprise_chain,
        default_url=reverse("rrhh:empleados"),
    )
    handoff_map = _rrhh_handoff_map(
        empleados_activos=empleados_activos,
        nominas_borrador=nominas_borrador,
        nominas_cerradas=nominas_cerradas,
        nominas_pagadas=nominas_pagadas,
    )
    release_gate_rows = _rrhh_release_gate_rows(
        empleados_total=empleados_total,
        empleados_activos=empleados_activos,
        nominas_borrador=nominas_borrador,
        nominas_cerradas=nominas_cerradas,
        nominas_pagadas=nominas_pagadas,
        default_url=reverse("rrhh:empleados"),
    )

    empleados_page = list(qs.order_by("nombre")[:600])
    if ficha_error_flash and ficha_error_flash.get("accion") == "update":
        borrador_id = ficha_error_flash.get("empleado_id")
        if not any(empleado.pk == borrador_id for empleado in empleados_page):
            empleado_borrador = qs_base.filter(pk=borrador_id).first()
            if empleado_borrador:
                empleados_page.append(empleado_borrador)
    open_employee_pk = _safe_int(request.GET.get("open_employee"))
    open_employee_id = (
        open_employee_pk if any(empleado.pk == open_employee_pk for empleado in empleados_page) else None
    )
    hoy = timezone.localdate()
    from rrhh.services_catalogos import etiquetas_puestos, puesto_presentacion
    puestos_catalogo = etiquetas_puestos()
    for empleado in empleados_page:
        empleado.puesto_presentacion = puesto_presentacion(empleado, puestos_catalogo)
        empleado.jornada_historial = list(empleado.jornadas_asignadas.all())
        empleado.jornada_vigente = next((asignacion for asignacion in empleado.jornada_historial if (
            asignacion.fecha_inicio <= hoy and (asignacion.fecha_fin is None or asignacion.fecha_fin >= hoy)
        )), None)
        for asignacion in empleado.jornada_historial:
            if asignacion.jornada_id not in resumen_por_jornada:
                resumen_por_jornada[asignacion.jornada_id] = _resumen_jornada_semanal(asignacion.jornada)
            asignacion.resumen = resumen_por_jornada[asignacion.jornada_id]
        vigente_inactiva = empleado.jornada_vigente
        empleado.jornada_inactiva_preview = (
            {"id": vigente_inactiva.jornada_id, "nombre": vigente_inactiva.jornada.nombre,
             **vigente_inactiva.resumen}
            if vigente_inactiva and not vigente_inactiva.jornada.activo else None
        )
        empleado.jornada_inactiva_script_id = f"rrhh-jornada-inactiva-{empleado.pk}"
        empleado.bono_esquema_ids = {esquema.id for esquema in empleado.bonos_esquemas.all()}
        empleado.sucursal_form_id = _sucursal_form_id(
            sucursal_ref_id=empleado.sucursal_ref_id,
            sucursal_texto=empleado.sucursal,
        )
        empleado.repartidor_logistica = None
        if empleado.usuario_erp_id:
            try:
                empleado.repartidor_logistica = empleado.usuario_erp.repartidor_logistica
            except Exception:
                empleado.repartidor_logistica = None
        if ficha_error_flash and ficha_error_flash.get("empleado_id") == empleado.pk:
            valores_flash = ficha_error_flash.get("values")
            borrador = dict(valores_flash) if isinstance(valores_flash, dict) else {}
            formulario = copy(empleado)
            formulario._state = copy(empleado._state)
            formulario._state.fields_cache = dict(empleado._state.fields_cache)
            for campo in (
                "nombre", "codigo", "rfc", "curp", "nss", "area", "puesto",
                "departamento_origen", "departamento", "puesto_operativo",
                "nivel_organizacional", "tipo_personal", "tipo_contrato", "telefono", "email",
            ):
                if campo in borrador:
                    setattr(formulario, campo, borrador[campo])
            if borrador.get("fecha_ingreso"):
                try:
                    formulario.fecha_ingreso = dt_date.fromisoformat(borrador["fecha_ingreso"])
                except ValueError:
                    pass
            if "salario_diario" in borrador:
                formulario.salario_diario = borrador["salario_diario"]
            if "jefe_directo" in borrador:
                jefe_raw = borrador["jefe_directo"]
                if jefe_raw == "":
                    formulario.jefe_directo_id = None
                elif jefe_pk := _safe_int(jefe_raw):
                    formulario.jefe_directo_id = jefe_pk
                else:
                    borrador.pop("jefe_directo")
            if "sucursal_id" in borrador and (
                borrador["sucursal_id"] == "" or _safe_int(borrador["sucursal_id"]) is not None
            ):
                formulario.sucursal_form_id = borrador["sucursal_id"]
            perfil_usuario = getattr(empleado.usuario_erp, "userprofile", None) if empleado.usuario_erp_id else None
            sucursal_app_id = getattr(perfil_usuario, "sucursal_id", None)
            sucursal_app_raw = borrador.get("sucursal_app_id", "")
            formulario.form_sucursal_app_id = (
                sucursal_app_raw if sucursal_app_raw == "" or _safe_int(sucursal_app_raw) is not None
                else str(sucursal_app_id or "")
            )
            if "activo" in borrador:
                formulario.activo = borrador["activo"] == "on"
            bonos_raw = borrador.get("bono_esquemas")
            if isinstance(bonos_raw, list) and len(bonos_raw) <= _FICHA_MAX_BONO_ESQUEMAS:
                bonos_ids = [_safe_int(valor) for valor in bonos_raw]
                if all(
                    bono_pk is not None and isinstance(valor, str) and valor == valor.strip()
                    for valor, bono_pk in zip(bonos_raw, bonos_ids)
                ):
                    formulario.bono_esquema_ids = set(bonos_ids)
                else:
                    borrador["bono_esquemas"] = [str(pk) for pk in empleado.bono_esquema_ids]
            else:
                borrador["bono_esquemas"] = [str(pk) for pk in empleado.bono_esquema_ids]
            repartidor = empleado.repartidor_logistica
            borrador.setdefault("logistica_tipo_identidad", (
                repartidor.tipo_identidad if repartidor else
                "empleado_dolce" if empleado.puesto_operativo == "REPARTIDOR" else ""
            ))
            for campo in ("motivo_autorizacion", "autorizado_por", "numero_licencia", "notas_identidad"):
                borrador.setdefault(campo, getattr(repartidor, campo, "") or "")
            for campo in ("licencia_expedicion", "licencia_expiracion"):
                fecha = getattr(repartidor, campo, None)
                borrador.setdefault(campo, fecha.isoformat() if fecha else "")
            formulario.form_draft = borrador
            formulario.jornada_historial = empleado.jornada_historial
            formulario.jornada_vigente = empleado.jornada_vigente
            formulario.jornada_inactiva_preview = empleado.jornada_inactiva_preview
            formulario.jornada_inactiva_script_id = empleado.jornada_inactiva_script_id
            empleado.form_values = formulario

    identidades_pendientes = list(
        EmpleadoIdentidadPendiente.objects.select_related("empleado_sugerido")
        .filter(estado=EmpleadoIdentidadPendiente.ESTADO_PENDIENTE)
        .order_by("-actualizado_en")[:20]
    )
    for pendiente in identidades_pendientes:
        empleado_codigo = buscar_empleado_por_codigo(pendiente.codigo_externo)
        pendiente.empleado_codigo_existente = empleado_codigo
        pendiente.empleado_preseleccionado_id = empleado_codigo.id if empleado_codigo else pendiente.empleado_sugerido_id
        if empleado_codigo:
            pendiente.revision_estado = "Código ya está en RRHH"
            pendiente.revision_detalle = "Cierra el pendiente como conciliado; no crea ni modifica otra persona."
        elif pendiente.empleado_sugerido_id:
            pendiente.revision_estado = "Sugerencia por nombre"
            pendiente.revision_detalle = "Capital Humano debe confirmar antes de reemplazar el código operativo."
        else:
            pendiente.revision_estado = "Revisión manual"
            pendiente.revision_detalle = "Selecciona el empleado correcto o descarta el código si no corresponde."
    empleados_identidad_opciones = (
        Empleado.objects.filter(activo=True).order_by("nombre").only("id", "nombre", "codigo")
    )
    altas_pendientes_qs = (
        AltaPendienteEmpleado.objects.select_related("vacante", "candidato", "creado_por")
        .filter(estado=AltaPendienteEmpleado.ESTADO_PENDIENTE)
        .order_by("-creado_en")
    )
    alta_pendiente_id = (request.GET.get("alta_pendiente") or "").strip()
    alta_pendiente_seleccionada = None
    alta_pendiente_pk = _safe_int(alta_pendiente_id)
    if alta_pendiente_pk is not None:
        alta_pendiente_seleccionada = altas_pendientes_qs.filter(pk=alta_pendiente_pk).first()
    altas_pendientes = list(altas_pendientes_qs[:20])
    alta_prefill = _alta_pendiente_prefill(alta_pendiente_seleccionada)
    alta_form_draft = None
    if ficha_error_flash and ficha_error_flash.get("accion") == "create":
        alta_form_draft = ficha_error_flash["values"]
        alta_prefill.update(alta_form_draft)
    alta_prefill_jornada_fecha = (
        alta_prefill["jornada_fecha_inicio"] if "jornada_fecha_inicio" in alta_prefill
        else alta_prefill.get("fecha_ingreso") or ""
    )

    context = {
        "module_tabs": _module_tabs("empleados", request.user),
        "can_manage_rrhh": can_manage_rrhh(request.user),
        "jornadas_semanales": jornadas_activas,
        "jornadas_catalogo": jornada_catalogo,
        "empleados": empleados_page,
        "q": q,
        "estado": estado,
        "enterprise_focus": enterprise_focus,
        "total_empleados": empleados_total,
        "total_activos": empleados_activos,
        "total_inactivos": empleados_inactivos,
        "total_nominas": nominas_total,
        "identity_guard_cards": [
            {
                "label": "Fuente oficial",
                "value": empleados_activos,
                "status": "Controlado",
                "detail": "Empleado RRHH activo. Los módulos leen desde esta persona.",
            },
            {
                "label": "Con usuario/app",
                "value": empleados_activos_con_usuario,
                "status": "Ligados",
                "detail": "Credenciales ERP/app unidas al empleado.",
            },
            {
                "label": "Sin usuario/app",
                "value": empleados_activos_sin_usuario,
                "status": "Operativo",
                "detail": "Personal sin acceso digital requerido por ahora.",
            },
            {
                "label": "Nómina/Hikvision",
                "value": identidades_pendientes_total,
                "status": "Pendientes",
                "detail": "Códigos recibidos por vincular antes de duplicar.",
            },
            {
                "label": "Logística/unidades",
                "value": conductores_activos,
                "status": f"{conductores_ocasionales} ocasional(es)",
                "detail": "Repartidores y conductores ocasionales autorizados.",
            },
            {
                "label": "Usuarios sin empleado",
                "value": usuarios_activos_sin_empleado,
                "status": "Excepciones",
                "detail": "Solo deben quedar técnicos, externos o administradores.",
            },
        ],
        "identity_workflow_steps": [
            "Persona",
            "Organización",
            "Usuario/app",
            "Logística/documentos",
            "Bonos/permisos",
        ],
        "contrato_choices": Empleado.CONTRATO_CHOICES,
        "departamento_choices": Empleado.DEP_CHOICES,
        "area_division_choices": area_division_choices(),
        "area_division_values": area_division_values(),
        "puesto_operativo_choices": puesto_operativo_choices(),
        "puesto_operativo_values": puesto_operativo_values(),
        "logistica_tipo_identidad_choices": LOGISTICA_TIPOS_RRHH,
        "nivel_organizacional_choices": Empleado.NIVEL_ORGANIZACIONAL_CHOICES,
        "nivel_organizacional_values": NIVEL_ORGANIZACIONAL_VALUES,
        "tipo_personal_choices": Empleado.TIPO_PERSONAL_CHOICES,
        "bono_esquemas": BonoEsquema.objects.filter(activo=True).order_by("nombre"),
        "empleados_jefes": jefes_organizacionales().order_by("departamento", "nombre"),
        "usuarios_erp": _usuarios_erp_disponibles_rrhh(),
        "sucursales_app": Sucursal.objects.filter(activa=True).order_by("nombre"),
        "motivo_baja_choices": EmpleadoBaja.MOTIVO_CHOICES,
        "months": range(1, 13),
        "bajas_recientes": sorted(
            _bajas_unicas(EmpleadoBaja.objects.select_related("empleado")),
            key=lambda baja: (baja.fecha_baja, baja.creado_en), reverse=True,
        )[:8],
        "plantillas": PlantillaAutorizada.objects.order_by("-anio", "-mes", "area")[:8],
        "identidades_pendientes": identidades_pendientes,
        "empleados_identidad_opciones": empleados_identidad_opciones,
        "altas_pendientes": altas_pendientes,
        "alta_pendiente_seleccionada": alta_pendiente_seleccionada,
        "alta_prefill": alta_prefill,
        "alta_prefill_jornada_fecha": alta_prefill_jornada_fecha,
        "alta_form_draft": alta_form_draft,
        "ficha_error_empleado_id": ficha_error_flash.get("empleado_id") if ficha_error_flash else None,
        "open_employee_id": open_employee_id,
        "alta_prefill_sucursal_id": _sucursal_form_id(
            sucursal_ref_id=None,
            sucursal_texto=alta_prefill.get("sucursal", ""),
        ) if not alta_form_draft else alta_form_draft.get(
            "sucursal_id", _sucursal_form_id(
                sucursal_ref_id=None, sucursal_texto=alta_prefill.get("sucursal", ""),
            ),
        ),
        "enterprise_chain": enterprise_chain,
        "critical_path_rows": _rrhh_critical_path_rows(enterprise_chain),
        "document_stage_rows": document_stage_rows,
        "erp_governance_rows": _rrhh_governance_rows(document_stage_rows, owner_default="RRHH / Administración"),
        "executive_radar_rows": _rrhh_executive_radar_rows(
            _rrhh_governance_rows(document_stage_rows, owner_default="RRHH / Administración"),
            default_owner="RRHH / Administración",
            fallback_url=reverse("rrhh:empleados"),
        ),
        "maturity_summary": maturity_summary,
        "handoff_map": handoff_map,
        "release_gate_rows": release_gate_rows,
        "release_gate_completion": (
            int(
                (
                    sum(row["completed"] for row in release_gate_rows)
                    / sum(row["total"] for row in release_gate_rows)
                )
                * 100
            )
            if release_gate_rows and sum(row["total"] for row in release_gate_rows)
            else 0
        ),
        "focus_cards": _rrhh_focus_cards(selected_focus=enterprise_focus),
        "focus_summary": _rrhh_focus_summary(
            selected_focus=enterprise_focus,
            count=qs.count(),
        ),
        "operational_health_cards": _rrhh_operational_health_cards(
            focus="empleados",
            primary_open=nominas_borrador,
            secondary_open=nominas_pagadas,
            ready_count=empleados_activos,
        ),
    }
    context["erp_command_center"] = _rrhh_command_center(
        governance_rows=context["erp_governance_rows"],
        maturity_summary=maturity_summary,
    )
    return render(request, "rrhh/empleados.html", context)


@login_required
def nomina(request):
    if not can_view_rrhh(request.user):
        raise PermissionDenied("No tienes permisos para ver RRHH")

    if request.method == "POST":
        if not can_manage_rrhh(request.user):
            raise PermissionDenied("No tienes permisos para gestionar RRHH")

        action = (request.POST.get("action") or "create_period").strip()
        if action == "import_lista_raya":
            def respuesta(message, *, error=False, destino=None):
                destino = destino or reverse("rrhh:nomina") + "#lista-raya"
                if "application/json" in request.headers.get("Accept", ""):
                    payload = {"ok": not error, "toast": {"type": "error" if error else "success", "message": message}}
                    if not error:
                        payload["redirect"] = destino
                    return JsonResponse(payload, status=400 if error else 200)
                (messages.error if error else messages.success)(request, message)
                return redirect(destino)

            archivo = request.FILES.get("archivo")
            replace = request.POST.get("replace") == "on"
            modo = request.POST.get("modo", "importar")
            if modo not in {"soporte", "importar"}:
                return respuesta("Selecciona guardar soporte o importar líneas.", error=True)
            if not archivo:
                return respuesta("Selecciona el archivo XLS de lista de raya.", error=True)
            if Path(archivo.name or "").suffix.lower() != ".xls":
                return respuesta("La lista de raya debe ser un archivo .xls de CONTPAQi.", error=True)
            if archivo.size > 10 * 1024 * 1024:
                return respuesta("La lista de raya debe pesar como máximo 10 MB.", error=True)

            temp_path = _guardar_upload_temporal(archivo)
            try:
                if modo == "soporte":
                    soporte, created = guardar_soporte_lista_raya(temp_path, created_by=request.user, archivo_nombre=archivo.name)
                    message = ("Soporte guardado y cotejado." if created else "Este archivo ya estaba guardado como soporte.")
                    return respuesta(message + " La nómina no cambió.", destino=
                        reverse("rrhh:nomina_detail", kwargs={"pk": soporte.periodo_id}) + "#soportes-lista-raya")
                resultado = importar_lista_raya_nomina(
                    temp_path,
                    created_by=request.user,
                    replace=replace,
                    archivo_nombre=archivo.name,
                )
            except Exception as exc:
                return respuesta(f"No se guardó la lista de raya: {exc}", error=True)
            finally:
                temp_path.unlink(missing_ok=True)

            periodo = resultado["periodo"]
            importacion = resultado["importacion"]
            log_event(
                request.user,
                "CREATE",
                "rrhh.NominaImportacion",
                str(importacion.id),
                {
                    "archivo": importacion.archivo_nombre,
                    "periodo": periodo.folio,
                    "empleados": importacion.empleados_detectados,
                    "replace": replace,
                },
            )
            return respuesta(f"Lista de raya importada: {importacion.empleados_detectados} empleados, "
                f"periodo {periodo.folio}, neto ${periodo.total_neto}.",
                destino=reverse("rrhh:nomina_detail", kwargs={"pk": periodo.id}))

        fecha_inicio = request.POST.get("fecha_inicio")
        fecha_fin = request.POST.get("fecha_fin")
        fecha_inicio_obj = _parse_date(fecha_inicio)
        fecha_fin_obj = _parse_date(fecha_fin)
        if not fecha_inicio_obj or not fecha_fin_obj:
            messages.error(request, "Fecha inicio y fin son obligatorias.")
        elif fecha_fin_obj < fecha_inicio_obj:
            messages.error(request, "La fecha fin no puede ser menor a fecha inicio.")
        else:
            nomina = NominaPeriodo.objects.create(
                tipo_periodo=(request.POST.get("tipo_periodo") or NominaPeriodo.TIPO_QUINCENAL).strip(),
                fecha_inicio=fecha_inicio_obj,
                fecha_fin=fecha_fin_obj,
                estatus=(request.POST.get("estatus") or NominaPeriodo.ESTATUS_BORRADOR).strip(),
                notas=(request.POST.get("notas") or "").strip(),
                created_by=request.user,
            )
            log_event(
                request.user,
                "CREATE",
                "rrhh.NominaPeriodo",
                str(nomina.id),
                {
                    "folio": nomina.folio,
                    "tipo_periodo": nomina.tipo_periodo,
                    "fecha_inicio": str(nomina.fecha_inicio),
                    "fecha_fin": str(nomina.fecha_fin),
                },
            )
            messages.success(request, f"Nómina {nomina.folio} creada.")
            return redirect("rrhh:nomina_detail", pk=nomina.id)

    estatus = (request.GET.get("estatus") or "").strip().upper()
    tipo = (request.GET.get("tipo") or "").strip().upper()

    nominas_qs = NominaPeriodo.objects.all()
    if estatus:
        nominas_qs = nominas_qs.filter(estatus=estatus)
    if tipo:
        nominas_qs = nominas_qs.filter(tipo_periodo=tipo)

    nominas_total = NominaPeriodo.objects.count()
    nominas_borrador = NominaPeriodo.objects.filter(estatus=NominaPeriodo.ESTATUS_BORRADOR).count()
    nominas_cerradas = NominaPeriodo.objects.filter(estatus=NominaPeriodo.ESTATUS_CERRADA).count()
    nominas_pagadas = NominaPeriodo.objects.filter(estatus=NominaPeriodo.ESTATUS_PAGADA).count()
    enterprise_chain = _rrhh_enterprise_chain(
        empleados_total=Empleado.objects.count(),
        empleados_activos=Empleado.objects.filter(activo=True).count(),
        nominas_total=nominas_total,
        nominas_borrador=nominas_borrador,
        nominas_cerradas=nominas_cerradas,
        nominas_pagadas=nominas_pagadas,
    )
    document_stage_rows = _rrhh_document_stage_rows(
        empleados_total=Empleado.objects.count(),
        empleados_activos=Empleado.objects.filter(activo=True).count(),
        nominas_total=nominas_total,
        nominas_borrador=nominas_borrador,
        nominas_cerradas=nominas_cerradas,
        nominas_pagadas=nominas_pagadas,
    )
    maturity_summary = _rrhh_maturity_summary(
        chain=enterprise_chain,
        default_url=reverse("rrhh:nomina"),
    )
    handoff_map = _rrhh_handoff_map(
        empleados_activos=Empleado.objects.filter(activo=True).count(),
        nominas_borrador=nominas_borrador,
        nominas_cerradas=nominas_cerradas,
        nominas_pagadas=nominas_pagadas,
    )
    release_gate_rows = _rrhh_release_gate_rows(
        empleados_total=Empleado.objects.count(),
        empleados_activos=Empleado.objects.filter(activo=True).count(),
        nominas_borrador=nominas_borrador,
        nominas_cerradas=nominas_cerradas,
        nominas_pagadas=nominas_pagadas,
        default_url=reverse("rrhh:nomina"),
    )

    context = {
        "module_tabs": _module_tabs("nomina", request.user),
        "can_manage_rrhh": can_manage_rrhh(request.user),
        "nominas": nominas_qs.order_by("-fecha_fin", "-id")[:120],
        "importaciones": NominaImportacion.objects.defer("archivo_contenido").select_related("periodo", "created_by")[:10],
        "estatus": estatus,
        "tipo": tipo,
        "tipo_choices": NominaPeriodo.TIPO_CHOICES,
        "estatus_choices": NominaPeriodo.ESTATUS_CHOICES,
        "total_nominas": nominas_total,
        "nominas_borrador": nominas_borrador,
        "enterprise_chain": enterprise_chain,
        "critical_path_rows": _rrhh_critical_path_rows(enterprise_chain),
        "document_stage_rows": document_stage_rows,
        "erp_governance_rows": _rrhh_governance_rows(document_stage_rows, owner_default="RRHH / Nómina"),
        "executive_radar_rows": _rrhh_executive_radar_rows(
            _rrhh_governance_rows(document_stage_rows, owner_default="RRHH / Nómina"),
            default_owner="RRHH / Nómina",
            fallback_url=reverse("rrhh:nomina"),
        ),
        "maturity_summary": maturity_summary,
        "handoff_map": handoff_map,
        "release_gate_rows": release_gate_rows,
        "release_gate_completion": (
            int(
                (
                    sum(row["completed"] for row in release_gate_rows)
                    / sum(row["total"] for row in release_gate_rows)
                )
                * 100
            )
            if release_gate_rows and sum(row["total"] for row in release_gate_rows)
            else 0
        ),
        "operational_health_cards": _rrhh_operational_health_cards(
            focus="nomina",
            primary_open=nominas_borrador,
            secondary_open=nominas_cerradas,
            ready_count=nominas_pagadas,
        ),
    }
    context["erp_command_center"] = _rrhh_command_center(
        governance_rows=context["erp_governance_rows"],
        maturity_summary=maturity_summary,
    )
    return render(request, "rrhh/nomina.html", context)


@login_required
def nomina_soporte_descargar(request, pk: int):
    if not can_view_rrhh(request.user):
        raise PermissionDenied("No tienes permisos para ver RRHH")
    soporte = get_object_or_404(NominaImportacion, pk=pk, estatus=NominaImportacion.ESTATUS_SOPORTE)
    if not soporte.archivo_contenido:
        raise Http404("El soporte no contiene un archivo.")
    response = HttpResponse(bytes(soporte.archivo_contenido), content_type="application/vnd.ms-excel")
    response["Content-Disposition"] = content_disposition_header(True, soporte.archivo_nombre)
    response["Cache-Control"] = "private, no-store"
    response["X-Content-Type-Options"] = "nosniff"
    return response


@login_required
def nomina_detail(request, pk: int):
    if not can_view_rrhh(request.user):
        raise PermissionDenied("No tienes permisos para ver RRHH")

    periodo = get_object_or_404(NominaPeriodo, pk=pk)

    if request.method == "POST":
        if not can_manage_rrhh(request.user):
            raise PermissionDenied("No tienes permisos para gestionar RRHH")

        action = (request.POST.get("action") or "add_line").strip()
        if action == "add_line":
            empleado_id = (request.POST.get("empleado_id") or "").strip()
            if not empleado_id.isdigit():
                messages.error(request, "Selecciona un empleado válido.")
                return redirect("rrhh:nomina_detail", pk=periodo.id)
            empleado = get_object_or_404(Empleado, pk=int(empleado_id), activo=True)
            with transaction.atomic():
                linea, _ = NominaLinea.objects.get_or_create(periodo=periodo, empleado=empleado)
                linea.dias_trabajados = _parse_decimal(request.POST.get("dias_trabajados"))
                linea.salario_base = _parse_decimal(request.POST.get("salario_base"))
                linea.bonos = _parse_decimal(request.POST.get("bonos"))
                linea.descuentos = _parse_decimal(request.POST.get("descuentos"))
                linea.observaciones = (request.POST.get("observaciones") or "").strip()
                linea.save()
                periodo.recompute_totals()
                periodo.save(update_fields=["total_bruto", "total_descuentos", "total_neto", "updated_at"])
            log_event(
                request.user,
                "UPDATE",
                "rrhh.NominaLinea",
                str(linea.id),
                {
                    "periodo": periodo.folio,
                    "empleado": empleado.nombre,
                    "neto": str(linea.neto_calculado),
                },
            )
            messages.success(request, f"Línea de nómina guardada para {empleado.nombre}.")
            return redirect("rrhh:nomina_detail", pk=periodo.id)

        if action == "delete_line":
            line_id = (request.POST.get("line_id") or "").strip()
            if line_id.isdigit():
                line = NominaLinea.objects.filter(pk=int(line_id), periodo=periodo).first()
                if line:
                    line.delete()
                    periodo.recompute_totals()
                    periodo.save(update_fields=["total_bruto", "total_descuentos", "total_neto", "updated_at"])
                    messages.success(request, "Línea eliminada.")
            return redirect("rrhh:nomina_detail", pk=periodo.id)

    lineas_total = periodo.lineas.count()
    enterprise_chain = [
        {
            "step": "01",
            "title": "Periodo abierto",
            "detail": "Periodo de nómina registrado para captura.",
            "count": 1,
            "status": periodo.folio,
            "tone": "success",
            "url": reverse("rrhh:nomina_detail", kwargs={"pk": periodo.id}),
            "cta": "Ver periodo",
            "owner": "RRHH / Nómina",
            "next_step": "Capturar líneas y validar colaboradores incluidos en el periodo.",
        },
        {
            "step": "02",
            "title": "Captura de líneas",
            "detail": "Empleados cargados y percepciones calculadas.",
            "count": lineas_total,
            "status": "Con líneas" if lineas_total else "Sin líneas",
            "tone": "success" if lineas_total else "warning",
            "url": reverse("rrhh:nomina_detail", kwargs={"pk": periodo.id}),
            "cta": "Capturar líneas",
            "owner": "RRHH / Captura",
            "next_step": "Completar percepciones, descuentos y observaciones por empleado.",
        },
        {
            "step": "03",
            "title": "Cierre del periodo",
            "detail": "Periodo validado y listo para liberar.",
            "count": 1 if periodo.estatus == NominaPeriodo.ESTATUS_CERRADA else 0,
            "status": periodo.get_estatus_display(),
            "tone": "success" if periodo.estatus in {NominaPeriodo.ESTATUS_CERRADA, NominaPeriodo.ESTATUS_PAGADA} else "warning",
            "url": reverse("rrhh:nomina_detail", kwargs={"pk": periodo.id}),
            "cta": "Validar cierre",
            "owner": "RRHH / Cálculo",
            "next_step": "Validar neto, descuentos y consistencia antes del cierre.",
        },
        {
            "step": "04",
            "title": "Pago documentado",
            "detail": "Periodo liquidado con trazabilidad documental.",
            "count": 1 if periodo.estatus == NominaPeriodo.ESTATUS_PAGADA else 0,
            "status": "Pagada" if periodo.estatus == NominaPeriodo.ESTATUS_PAGADA else "Pendiente",
            "tone": "success" if periodo.estatus == NominaPeriodo.ESTATUS_PAGADA else "warning",
            "url": reverse("rrhh:nomina_detail", kwargs={"pk": periodo.id}),
            "cta": "Revisar pago",
            "owner": "RRHH / Auditoría",
            "next_step": "Registrar pago y dejar evidencia terminal del periodo.",
        },
    ]
    for index, item in enumerate(enterprise_chain):
        previous = enterprise_chain[index - 1] if index else None
        item["completion"] = 100 if item.get("tone") == "success" else (60 if item.get("tone") == "warning" else 25)
        item["depends_on"] = previous["title"] if previous else "Origen del módulo"
        if previous:
            item["dependency_status"] = (
                f"Condicionado por {previous['title'].lower()}"
                if previous.get("tone") != "success"
                else f"Listo desde {previous['title'].lower()}"
            )
        else:
            item["dependency_status"] = "Punto de arranque del módulo"
    document_stage_rows = [
        {
            "label": "Líneas capturadas",
            "open": lineas_total,
            "closed": 0,
            "detail": "Registro documental del periodo.",
            "url": reverse("rrhh:nomina_detail", kwargs={"pk": periodo.id}),
            "owner": "RRHH / Nómina",
            "next_step": "Completar captura y validar totales del periodo.",
        },
        {
            "label": "Periodo en revisión",
            "open": 1 if periodo.estatus == NominaPeriodo.ESTATUS_BORRADOR else 0,
            "closed": 1 if periodo.estatus != NominaPeriodo.ESTATUS_BORRADOR else 0,
            "detail": "Borrador frente a periodos ya validados.",
            "url": reverse("rrhh:nomina_detail", kwargs={"pk": periodo.id}),
            "owner": "RRHH / Cálculo",
            "next_step": "Cerrar el periodo cuando el cálculo quede validado.",
        },
        {
            "label": "Periodo pagado",
            "open": 1 if periodo.estatus == NominaPeriodo.ESTATUS_PAGADA else 0,
            "closed": 1 if periodo.estatus != NominaPeriodo.ESTATUS_PAGADA else 0,
            "detail": "Liquidación documental del periodo.",
            "url": reverse("rrhh:nomina_detail", kwargs={"pk": periodo.id}),
            "owner": "RRHH / Auditoría",
            "next_step": "Resguardar evidencia de pago y conciliación final.",
        },
    ]
    for row in document_stage_rows:
        total = int(row["open"]) + int(row["closed"])
        row["completion"] = int(round((int(row["closed"]) / total) * 100)) if total else 100
    maturity_summary = _rrhh_maturity_summary(
        chain=enterprise_chain,
        default_url=reverse("rrhh:nomina_detail", kwargs={"pk": periodo.id}),
    )
    handoff_map = _rrhh_handoff_map(
        empleados_activos=Empleado.objects.filter(activo=True).count(),
        nominas_borrador=1 if periodo.estatus == NominaPeriodo.ESTATUS_BORRADOR else 0,
        nominas_cerradas=1 if periodo.estatus == NominaPeriodo.ESTATUS_CERRADA else 0,
        nominas_pagadas=1 if periodo.estatus == NominaPeriodo.ESTATUS_PAGADA else 0,
    )
    release_gate_rows = _rrhh_release_gate_rows(
        empleados_total=1,
        empleados_activos=1,
        nominas_borrador=1 if periodo.estatus == NominaPeriodo.ESTATUS_BORRADOR else 0,
        nominas_cerradas=1 if periodo.estatus == NominaPeriodo.ESTATUS_CERRADA else 0,
        nominas_pagadas=1 if periodo.estatus == NominaPeriodo.ESTATUS_PAGADA else 0,
        default_url=reverse("rrhh:nomina_detail", kwargs={"pk": periodo.id}),
    )

    context = {
        "module_tabs": _module_tabs("nomina", request.user),
        "can_manage_rrhh": can_manage_rrhh(request.user),
        "periodo": periodo,
        "soportes_lista_raya": periodo.importaciones.filter(estatus=NominaImportacion.ESTATUS_SOPORTE)
            .defer("archivo_contenido").select_related("created_by"),
        "lineas": periodo.lineas.select_related("empleado").order_by("empleado__nombre", "id"),
        "empleados": Empleado.objects.filter(activo=True).order_by("nombre")[:1000],
        "estatus_choices": NominaPeriodo.ESTATUS_CHOICES,
        "enterprise_chain": enterprise_chain,
        "critical_path_rows": _rrhh_critical_path_rows(enterprise_chain),
        "document_stage_rows": document_stage_rows,
        "erp_governance_rows": _rrhh_governance_rows(document_stage_rows, owner_default="RRHH / Operación"),
        "executive_radar_rows": _rrhh_executive_radar_rows(
            _rrhh_governance_rows(document_stage_rows, owner_default="RRHH / Operación"),
            default_owner="RRHH / Operación",
            fallback_url=reverse("rrhh:nomina_detail", kwargs={"pk": periodo.pk}),
        ),
        "maturity_summary": maturity_summary,
        "handoff_map": handoff_map,
        "release_gate_rows": release_gate_rows,
        "release_gate_completion": (
            int(
                (
                    sum(row["completed"] for row in release_gate_rows)
                    / sum(row["total"] for row in release_gate_rows)
                )
                * 100
            )
            if release_gate_rows and sum(row["total"] for row in release_gate_rows)
            else 0
        ),
        "operational_health_cards": _rrhh_operational_health_cards(
            focus="nomina_detail",
            primary_open=lineas_total,
            secondary_open=1 if periodo.estatus == NominaPeriodo.ESTATUS_BORRADOR else 0,
            ready_count=1 if periodo.estatus in {NominaPeriodo.ESTATUS_CERRADA, NominaPeriodo.ESTATUS_PAGADA} else 0,
        ),
    }
    context["erp_command_center"] = _rrhh_command_center(
        governance_rows=context["erp_governance_rows"],
        maturity_summary=maturity_summary,
    )
    return render(request, "rrhh/nomina_detail.html", context)


@login_required
def nomina_status(request, pk: int, estatus: str):
    if request.method != "POST":
        return redirect("rrhh:nomina")
    if not can_manage_rrhh(request.user):
        raise PermissionDenied("No tienes permisos para gestionar RRHH")

    estatus = (estatus or "").strip().upper()
    if estatus not in {choice[0] for choice in NominaPeriodo.ESTATUS_CHOICES}:
        messages.error(request, "Estatus inválido.")
        return redirect("rrhh:nomina")

    periodo = get_object_or_404(NominaPeriodo, pk=pk)
    from_status = periodo.estatus
    if from_status == estatus:
        return redirect("rrhh:nomina_detail", pk=periodo.id)

    periodo.estatus = estatus
    periodo.save(update_fields=["estatus", "updated_at"])
    log_event(
        request.user,
        "UPDATE",
        "rrhh.NominaPeriodo",
        str(periodo.id),
        {"folio": periodo.folio, "from": from_status, "to": estatus},
    )
    messages.success(request, f"Nómina {periodo.folio} actualizada a {estatus}.")
    return redirect("rrhh:nomina_detail", pk=periodo.id)


@login_required
def indicadores_ch(request):
    if not can_view_rrhh(request.user):
        raise PermissionDenied("No tienes permisos para ver indicadores de Capital Humano")

    mes, inicio, fin = _month_bounds(request.GET.get("mes") or request.POST.get("mes"))

    if request.method == "POST":
        if not can_manage_rrhh(request.user):
            raise PermissionDenied("No tienes permisos para capturar indicadores de Capital Humano")
        action = (request.POST.get("action") or "").strip()
        if action == "baja":
            empleado = None
            empleado_id = (request.POST.get("empleado") or "").strip()
            if empleado_id and not empleado_id.isdigit():
                messages.error(request, "Selecciona una ficha de empleado válida.")
                return redirect("rrhh:rrhh_indicadores")
            if empleado_id.isdigit():
                empleado = Empleado.objects.filter(pk=int(empleado_id)).first()
                if not empleado:
                    messages.error(request, "La ficha de empleado seleccionada ya no existe.")
                    return redirect("rrhh:rrhh_indicadores")
            fecha_baja = _parse_date(request.POST.get("fecha_baja")) or timezone.localdate()
            fecha_ingreso = _parse_date(request.POST.get("fecha_ingreso"))
            try:
                with transaction.atomic():
                    baja = EmpleadoBaja.objects.create(
                        empleado=empleado,
                        nombre=(request.POST.get("nombre") or (empleado.nombre if empleado else "")).strip(),
                        area=_area_key(request.POST.get("area") or (empleado.area if empleado else "")),
                        puesto=(request.POST.get("puesto") or (empleado.puesto if empleado else "")).strip(),
                        tipo_contrato=(request.POST.get("tipo_contrato") or (empleado.tipo_contrato if empleado else Empleado.CONTRATO_FIJO)).strip(),
                        fecha_ingreso=fecha_ingreso or (empleado.fecha_ingreso if empleado else fecha_baja),
                        fecha_baja=fecha_baja,
                        motivo=(request.POST.get("motivo") or EmpleadoBaja.MOTIVO_OTRO).strip(),
                        observacion=(request.POST.get("observacion") or "").strip(),
                        creado_por=request.user,
                    )
                    if empleado:
                        desactivar_identidad_operativa_empleado(empleado)
            except ValidationError as exc:
                messages.error(request, exc.messages[0])
                return redirect("rrhh:rrhh_indicadores")
            messages.success(request, f"Baja capturada para {baja.nombre}.")
        elif action == "plantilla":
            anio = int(request.POST.get("anio") or inicio.year)
            mes_raw = (request.POST.get("mes_plantilla") or "").strip()
            mes_val = int(mes_raw) if mes_raw.isdigit() else None
            area = _area_key(request.POST.get("area"))
            puesto = (request.POST.get("puesto") or "").strip().upper()
            plantilla, _ = PlantillaAutorizada.objects.update_or_create(
                anio=anio,
                mes=mes_val,
                area=area,
                puesto=puesto,
                defaults={
                    "cantidad": int(request.POST.get("cantidad") or 0),
                    "notas": (request.POST.get("notas") or "").strip(),
                    "actualizado_por": request.user,
                },
            )
            messages.success(request, f"Plantilla autorizada actualizada: {plantilla}.")
        elif action == "vacante":
            vacante = crear_solicitud_vacante(
                area=_area_key(request.POST.get("area")),
                puesto=(request.POST.get("puesto") or "").strip().upper(),
                fecha_solicitada=_parse_date(request.POST.get("fecha_solicitada")) or timezone.localdate(),
                motivo_solicitud=(request.POST.get("motivo_no_cubierta") or "").strip(),
                sugerencias=(request.POST.get("sugerencias") or "").strip(),
                solicitado_por=request.user,
                creado_por=request.user,
            )
            messages.success(request, f"Vacante capturada: {vacante.area} · {vacante.puesto}.")
        return redirect(f"{reverse('rrhh:rrhh_indicadores')}?mes={mes}")

    periodos = NominaPeriodo.objects.filter(fecha_inicio__lte=fin, fecha_fin__gte=inicio).order_by("fecha_inicio")
    periodo_ids = list(periodos.values_list("id", flat=True))
    lineas = NominaLinea.objects.filter(periodo_id__in=periodo_ids).select_related("periodo", "empleado")
    payroll = periodos.aggregate(bruto=Sum("total_bruto"), descuentos=Sum("total_descuentos"), neto=Sum("total_neto"))

    first_period = periodos.first()
    last_period = periodos.last()
    plantilla_inicial = (
        NominaLinea.objects.filter(periodo=first_period).values("empleado_id").distinct().count()
        if first_period
        else 0
    )
    plantilla_final = (
        NominaLinea.objects.filter(periodo=last_period).values("empleado_id").distinct().count()
        if last_period
        else Empleado.objects.filter(activo=True).count()
    )

    altas = Empleado.objects.filter(fecha_ingreso__gte=inicio, fecha_ingreso__lte=fin).count()
    bajas = _bajas_unicas(EmpleadoBaja.objects.filter(fecha_baja__gte=inicio, fecha_baja__lte=fin).select_related("empleado", "creado_por"))
    bajas_count = len(bajas)
    promedio_base = (Decimal(plantilla_inicial) + Decimal(plantilla_final)) / Decimal("2") if plantilla_inicial or plantilla_final else Decimal("0")
    rotacion = _pct(bajas_count, promedio_base)

    he_conceptos = NominaConceptoLinea.objects.filter(linea__periodo_id__in=periodo_ids).filter(
        Q(codigo_concepto="4") | Q(nombre__icontains="Horas extras")
    )
    he_totales = he_conceptos.aggregate(horas=Sum("valor"), costo=Sum("importe"), registros=Count("id"))

    bajas_antiguedades = [baja.antiguedad_meses for baja in bajas]
    permanencia_promedio = (
        sum(bajas_antiguedades, Decimal("0")) / Decimal(len(bajas_antiguedades))
        if bajas_antiguedades
        else Decimal("0")
    ).quantize(Decimal("0.01"))
    bajas_prueba = sum(1 for baja in bajas if baja.en_periodo_prueba)

    plantilla_qs = PlantillaAutorizada.objects.filter(anio=inicio.year).filter(Q(mes=inicio.month) | Q(mes__isnull=True))
    plantilla_autorizada = plantilla_qs.aggregate(total=Sum("cantidad"))["total"] or 0
    vacantes = VacanteRRHH.objects.filter(fecha_solicitada__gte=inicio, fecha_solicitada__lte=fin)
    vacantes_count = vacantes.count()
    vacantes_cubiertas = vacantes.filter(estado=VacanteRRHH.ESTADO_CUBIERTA).count()
    vacantes_pendientes = vacantes.exclude(estado__in=[VacanteRRHH.ESTADO_CUBIERTA, VacanteRRHH.ESTADO_CANCELADA]).count()
    dias_cubiertas = [vacante.dias_en_cubrir for vacante in vacantes if vacante.dias_en_cubrir is not None]
    promedio_cobertura = sum(dias_cubiertas) / len(dias_cubiertas) if dias_cubiertas else 0

    areas = set()
    lineas_area = {
        _area_key(row["empleado__area"]): row
        for row in lineas.values("empleado__area").annotate(empleados=Count("empleado_id", distinct=True), neto=Sum("neto_calculado"))
    }
    he_area = {
        _area_key(row["linea__empleado__area"]): row
        for row in he_conceptos.values("linea__empleado__area").annotate(horas=Sum("valor"), costo=Sum("importe"))
    }
    bajas_area = {}
    for baja in bajas:
        area = _area_key(baja.area)
        bajas_area[area] = bajas_area.get(area, 0) + 1
    plantilla_area = {
        _area_key(row["area"]): row["total"] for row in plantilla_qs.values("area").annotate(total=Sum("cantidad"))
    }
    vacantes_area = {_area_key(row["area"]): row["total"] for row in vacantes.values("area").annotate(total=Count("id"))}
    for data in (lineas_area, he_area, bajas_area, plantilla_area, vacantes_area):
        areas.update(data.keys())
    area_rows = []
    for area in sorted(areas):
        line_data = lineas_area.get(area, {})
        he_data = he_area.get(area, {})
        autorizada = plantilla_area.get(area, 0)
        actual = line_data.get("empleados", 0)
        area_rows.append(
            {
                "area": area,
                "plantilla_actual": actual,
                "plantilla_autorizada": autorizada,
                "brecha": int(autorizada or 0) - int(actual or 0),
                "nomina_neta": line_data.get("neto") or Decimal("0"),
                "he_horas": he_data.get("horas") or Decimal("0"),
                "he_costo": he_data.get("costo") or Decimal("0"),
                "bajas": bajas_area.get(area, 0),
                "vacantes": vacantes_area.get(area, 0),
            }
        )

    context = {
        "module_tabs": _module_tabs("dashboard", request.user),
        "can_manage_rrhh": can_manage_rrhh(request.user),
        "mes": mes,
        "months": range(1, 13),
        "empleados": Empleado.objects.filter(activo=True).order_by("nombre")[:1200],
        "contrato_choices": Empleado.CONTRATO_CHOICES,
        "motivo_choices": EmpleadoBaja.MOTIVO_CHOICES,
        "vacante_estado_choices": VacanteRRHH.ESTADO_CHOICES,
        "stats": {
            "nomina_neta": payroll.get("neto") or Decimal("0"),
            "nomina_bruta": payroll.get("bruto") or Decimal("0"),
            "he_horas": he_totales.get("horas") or Decimal("0"),
            "he_costo": he_totales.get("costo") or Decimal("0"),
            "he_registros": he_totales.get("registros") or 0,
            "plantilla_inicial": plantilla_inicial,
            "plantilla_final": plantilla_final,
            "plantilla_autorizada": plantilla_autorizada,
            "altas": altas,
            "bajas": bajas_count,
            "rotacion": rotacion,
            "permanencia_promedio": permanencia_promedio,
            "bajas_prueba": bajas_prueba,
            "vacantes": vacantes_count,
            "vacantes_cubiertas": vacantes_cubiertas,
            "vacantes_pendientes": vacantes_pendientes,
            "promedio_cobertura": promedio_cobertura,
        },
        "area_rows": area_rows,
        "bajas": sorted(bajas, key=lambda baja: (baja.fecha_baja, baja.creado_en), reverse=True)[:20],
        "vacantes": vacantes.select_related("empleado_cubrio", "creado_por")[:20],
        "plantillas": plantilla_qs.select_related("actualizado_por")[:20],
        "periodos": periodos,
    }
    return render(request, "rrhh/indicadores.html", context)


@login_required
def vacantes_ch(request):
    if not can_view_rrhh(request.user):
        raise PermissionDenied("No tienes permisos para ver vacantes de Capital Humano")

    if request.method == "POST":
        if not can_manage_rrhh(request.user):
            raise PermissionDenied("No tienes permisos para gestionar vacantes")
        vacante = VacanteRRHH.objects.create(
            area=_area_key(request.POST.get("area")),
            puesto=(request.POST.get("puesto") or "").strip().upper(),
            fecha_solicitada=_parse_date(request.POST.get("fecha_solicitada")) or timezone.localdate(),
            estado=(request.POST.get("estado") or VacanteRRHH.ESTADO_SOLICITADA).strip(),
            fecha_cubierta=_parse_date(request.POST.get("fecha_cubierta")),
            empleado_cubrio_id=(request.POST.get("empleado_cubrio") or None),
            motivo_no_cubierta=(request.POST.get("motivo_no_cubierta") or "").strip(),
            sugerencias=(request.POST.get("sugerencias") or "").strip(),
            creado_por=request.user,
        )
        messages.success(request, f"Vacante capturada: {vacante.area} · {vacante.puesto}.")
        return redirect("rrhh:rrhh_vacantes")

    estado = (request.GET.get("estado") or "").strip()
    area = (request.GET.get("area") or "").strip()
    vacantes = VacanteRRHH.objects.select_related("empleado_cubrio", "creado_por").order_by("-fecha_solicitada")
    if estado:
        vacantes = vacantes.filter(estado=estado)
    if area:
        vacantes = vacantes.filter(area__icontains=area)

    base_qs = VacanteRRHH.objects.all()
    stats = {
        "total": base_qs.count(),
        "abiertas": base_qs.exclude(estado__in=[VacanteRRHH.ESTADO_CUBIERTA, VacanteRRHH.ESTADO_CANCELADA]).count(),
        "cubiertas": base_qs.filter(estado=VacanteRRHH.ESTADO_CUBIERTA).count(),
        "pausadas": base_qs.filter(estado=VacanteRRHH.ESTADO_PAUSADA).count(),
    }
    return render(
        request,
        "rrhh/vacantes.html",
        {
            "module_tabs": _module_tabs("vacantes", request.user),
            "can_manage_rrhh": can_manage_rrhh(request.user),
            "vacantes": vacantes[:300],
            "empleados": Empleado.objects.filter(activo=True).order_by("nombre")[:1200],
            "estado_choices": VacanteRRHH.ESTADO_CHOICES,
            "stats": stats,
            "estado_actual": estado,
            "area_actual": area,
        },
    )


@login_required
def organizacion_ch(request):
    if not can_view_rrhh(request.user):
        raise PermissionDenied("No tienes permisos para ver organización de Capital Humano")

    empleados = (
        Empleado.objects.select_related("jefe_directo", "usuario_erp", "sucursal_ref")
        .filter(activo=True)
        .order_by("departamento_origen", "departamento", "jefe_directo__nombre", "nombre")
    )
    from rrhh.services_catalogos import etiquetas_puestos, puesto_presentacion
    etiquetas = etiquetas_puestos()
    for empleado in empleados:
        empleado.puesto_presentacion = puesto_presentacion(empleado, etiquetas)
        empleado.funcion_presentacion = etiquetas.get(Empleado._clave_funcion(empleado.puesto_operativo), empleado.puesto_presentacion)
    departamentos = (
        empleados.values("departamento")
        .annotate(
            total=Count("id"),
            bonos_ventas=Count("id", filter=Q(participa_bonos_ventas=True)),
            bonos_produccion=Count("id", filter=Q(participa_bonos_produccion=True)),
        )
        .order_by("departamento")
    )
    jefes_qs = (
        Empleado.objects.filter(colaboradores_directos__isnull=False)
        .filter(colaboradores_directos__activo=True)
        .distinct()
        .annotate(equipo_activo=Count("colaboradores_directos", filter=Q(colaboradores_directos__activo=True), distinct=True))
        .order_by("departamento", "nombre")
    )
    departamento_jefatura = (request.GET.get("departamento_jefatura") or "").strip().upper()
    if departamento_jefatura:
        jefes_qs = jefes_qs.filter(departamento=departamento_jefatura)
    jefes = list(jefes_qs)
    jefe_id = (request.GET.get("jefe") or "").strip()
    jefe_activo = None
    if jefe_id:
        jefe_activo = next((jefe for jefe in jefes if str(jefe.id) == jefe_id), None)
    if jefe_activo is None and jefes:
        jefe_activo = jefes[0]
    equipo_jefatura = (
        empleados.filter(jefe_directo=jefe_activo).order_by("departamento", "area", "nombre")
        if jefe_activo
        else Empleado.objects.none()
    )
    for empleado in equipo_jefatura:
        empleado.puesto_presentacion = puesto_presentacion(empleado, etiquetas)
        empleado.funcion_presentacion = etiquetas.get(Empleado._clave_funcion(empleado.puesto_operativo), empleado.puesto_presentacion)
    sin_jefe = empleados.filter(jefe_directo__isnull=True).exclude(nivel_organizacional="DIRECCION")
    identity_map = _identity_map_context(limit=80)
    reglamento = ReglamentoLaboral.objects.filter(estado=ReglamentoLaboral.ESTADO_VIGENTE).first()
    return render(
        request,
        "rrhh/organizacion.html",
        {
            "module_tabs": _module_tabs("vacaciones", request.user),
            "empleados": empleados,
            "departamentos": departamentos,
            "jefes": jefes,
            "jefe_activo": jefe_activo,
            "jefe_id": str(jefe_activo.id) if jefe_activo else "",
            "equipo_jefatura": equipo_jefatura,
            "departamento_jefatura": departamento_jefatura,
            "departamento_choices": Empleado.DEP_CHOICES,
            "sin_jefe": sin_jefe,
            "total_activos": empleados.count(),
            "identity_map": identity_map,
            "reglamento": reglamento,
        },
    )


@login_required
def catalogos_ch(request):
    if not can_manage_rrhh(request.user):
        raise PermissionDenied("No tienes permisos para administrar catálogos de Capital Humano")

    if request.method == "POST":
        action = (request.POST.get("action") or "").strip()
        if action == "funcion_operativa":
            codigo = (request.POST.get("codigo") or "").strip().upper()
            etiqueta = (request.POST.get("etiqueta") or "").strip()
            departamento_origen = (request.POST.get("departamento_origen") or "").strip().upper()
            departamento_actual = (request.POST.get("departamento_actual") or "").strip().upper()
            puesto_operativo = (request.POST.get("puesto_operativo") or "").strip().upper()
            nivel_organizacional = (request.POST.get("nivel_organizacional") or Empleado.NIVEL_COLABORADOR).strip().upper()
            activo = request.POST.get("activo") == "on"
            departamentos_validos = {value for value, _label in Empleado.DEP_CHOICES}
            niveles_validos = {value for value, _label in Empleado.NIVEL_ORGANIZACIONAL_CHOICES}
            if not etiqueta:
                messages.error(request, "Captura el nombre de la función operativa.")
                return redirect("rrhh:rrhh_catalogos")
            if departamento_origen and departamento_origen not in departamentos_validos:
                messages.error(request, "Selecciona un departamento origen oficial.")
                return redirect("rrhh:rrhh_catalogos")
            if departamento_actual and departamento_actual not in departamentos_validos:
                messages.error(request, "Selecciona una adscripción oficial.")
                return redirect("rrhh:rrhh_catalogos")
            if nivel_organizacional not in niveles_validos:
                messages.error(request, "Selecciona un nivel organizacional oficial.")
                return redirect("rrhh:rrhh_catalogos")
            codigo = _codigo_catalogo_desde_valor(codigo, etiqueta)
            if not codigo:
                messages.error(request, "No fue posible generar el código de catálogo.")
                return redirect("rrhh:rrhh_catalogos")
            funcion, created = CatalogoFuncionOperativa.objects.get_or_create(
                codigo=codigo,
                defaults={"sistema": False},
            )
            funcion.etiqueta = etiqueta
            funcion.departamento_origen = departamento_origen
            funcion.departamento_actual = departamento_actual
            funcion.puesto_operativo = puesto_operativo
            funcion.nivel_organizacional = nivel_organizacional
            funcion.activo = activo
            funcion.save()
            log_event(
                request.user,
                "CREATE" if created else "UPDATE",
                "rrhh.CatalogoFuncionOperativa",
                str(funcion.id),
                {
                    "codigo": funcion.codigo,
                    "etiqueta": funcion.etiqueta,
                    "departamento_origen": funcion.departamento_origen,
                    "departamento_actual": funcion.departamento_actual,
                    "puesto_operativo": funcion.puesto_operativo,
                    "source": "rrhh.catalogos",
                },
            )
            messages.success(request, "Función operativa guardada en el catálogo.")
            return redirect("rrhh:rrhh_catalogos")
        if action == "bono_esquema":
            nombre = (request.POST.get("nombre") or "").strip()
            departamento = (request.POST.get("departamento") or "").strip().upper()
            area = (request.POST.get("area") or "").strip().upper()
            descripcion = (request.POST.get("descripcion") or "").strip()
            activo = request.POST.get("activo") == "on"
            departamentos_validos = {value for value, _label in Empleado.DEP_CHOICES}
            if not nombre:
                messages.error(request, "Captura el nombre del esquema de bono.")
                return redirect("rrhh:rrhh_catalogos")
            if departamento and departamento not in departamentos_validos:
                messages.error(request, "Selecciona un departamento oficial.")
                return redirect("rrhh:rrhh_catalogos")
            esquema, created = BonoEsquema.objects.update_or_create(
                codigo=esquema_codigo(nombre),
                defaults={
                    "nombre": nombre,
                    "departamento": departamento,
                    "area": area,
                    "descripcion": descripcion,
                    "activo": activo,
                },
            )
            log_event(
                request.user,
                "CREATE" if created else "UPDATE",
                "rrhh.BonoEsquema",
                str(esquema.id),
                {
                    "codigo": esquema.codigo,
                    "nombre": esquema.nombre,
                    "departamento": esquema.departamento,
                    "area": esquema.area,
                    "source": "rrhh.catalogos",
                },
            )
            messages.success(request, "Esquema de bono guardado en el catálogo.")
            return redirect("rrhh:rrhh_catalogos")

    return render(
        request,
        "rrhh/catalogos.html",
        {
            "module_tabs": _module_tabs("catalogos", request.user),
            "can_manage_rrhh": True,
            "funciones_operativas": CatalogoFuncionOperativa.objects.order_by("departamento_actual", "etiqueta", "codigo"),
            "funciones_operativas_activas": funciones_operativas_catalogo(),
            "departamento_choices": Empleado.DEP_CHOICES,
            "nivel_choices": NIVEL_ORGANIZACIONAL_CHOICES,
            "puesto_operativo_choices": puesto_operativo_choices(),
            "bono_esquemas": BonoEsquema.objects.order_by("nombre", "codigo"),
        },
    )


@login_required
def dashboard_ch(request):
    if not can_view_rrhh(request.user):
        raise PermissionDenied("No tienes permisos para ver Capital Humano")

    hoy = timezone.localdate()
    stats = {
        "he_pendientes": HoraExtra.objects.filter(estado=HoraExtra.ESTADO_PENDIENTE).count(),
        "permisos_pendientes": PermisoSalida.objects.filter(estado=PermisoSalida.ESTADO_SOLICITADO).count(),
        "asistencias_hoy": AsistenciaEmpleado.objects.filter(fecha=hoy).count(),
        "promedio_minutos_mes": AsistenciaEmpleado.objects.filter(
            fecha__year=hoy.year,
            fecha__month=hoy.month,
        ).aggregate(Avg("minutos_trabajados"))["minutos_trabajados__avg"]
        or 0,
        "empleados_activos": Empleado.objects.filter(activo=True).count(),
    }
    return render(
        request,
        "rrhh/dashboard_ch.html",
        {"module_tabs": _module_tabs("dashboard", request.user), "stats": stats, "can_manage_rrhh": can_manage_rrhh(request.user)},
    )


@login_required
def asistencias_view(request):
    if not can_view_rrhh(request.user):
        raise PermissionDenied("No tienes permisos para ver asistencias")

    mes = (request.GET.get("mes") or timezone.localdate().strftime("%Y-%m")).strip()
    empleado_id = (request.GET.get("empleado") or "").strip()
    qs = AsistenciaEmpleado.objects.select_related("empleado", "turno", "sucursal").order_by("-fecha", "empleado__nombre")
    if mes:
        qs = qs.filter(fecha__startswith=mes)
    if empleado_id.isdigit():
        qs = qs.filter(empleado_id=int(empleado_id))
    context = {
        "module_tabs": _module_tabs("asistencias", request.user),
        "can_manage": can_manage_rrhh(request.user),
        "asistencias": qs[:500],
        "empleados": Empleado.objects.filter(activo=True).order_by("nombre")[:1000],
        "mes": mes,
        "empleado_id": empleado_id,
    }
    return render(request, "rrhh/asistencias.html", context)


@login_required
def importar_checador(request):
    if not can_manage_rrhh(request.user):
        raise PermissionDenied("No tienes permisos para importar checador")

    if request.method == "POST":
        archivo = request.FILES.get("archivo")
        fecha_inicio = _parse_date(request.POST.get("fecha_inicio"))
        fecha_fin = _parse_date(request.POST.get("fecha_fin"))
        if not archivo:
            messages.error(request, "Selecciona un archivo Excel.")
        elif not fecha_inicio or not fecha_fin:
            messages.error(request, "Captura fecha inicio y fecha fin.")
        else:
            from .importers import importar_excel_hikconnect

            resultado = importar_excel_hikconnect(archivo, request.user, fecha_inicio, fecha_fin)
            messages.success(
                request,
                f"Importación completa: {resultado['procesados']} registros, {resultado['errores']} errores.",
            )
        return redirect("rrhh:rrhh_importar")

    hoy = timezone.localdate()
    ayer = hoy - timedelta(days=1)
    api_qs = AsistenciaEmpleado.objects.filter(
        fuente__in=[AsistenciaEmpleado.FUENTE_HIKCONNECT_API, AsistenciaEmpleado.FUENTE_POINT]
    )
    ultimas_api = (
        api_qs.select_related("empleado", "turno", "sucursal")
        .order_by("-creado_en")[:12]
    )
    ultima_api = api_qs.order_by("-creado_en").first()
    historial = ImportacionChecador.objects.order_by("-creado_en")[:10]
    return render(
        request,
        "rrhh/importar_checador.html",
        {
            "module_tabs": _module_tabs("checador", request.user),
            "historial": historial,
            "ultimas_api": ultimas_api,
            "ultima_api": ultima_api,
            "hoy": hoy,
            "ayer": ayer,
            "resumen_checador": {
                "asistencias_api": api_qs.count(),
                "asistencias_hoy": AsistenciaEmpleado.objects.filter(fecha=hoy).count(),
                "cargas_excel": ImportacionChecador.objects.count(),
            },
        },
    )


@login_required
def horas_extra_list(request):
    tiene_asignadas = (
        request.user.is_authenticated
        and (request.user.is_superuser or HoraExtra.objects.filter(jefe_directo=request.user).exists())
    )
    if not can_view_rrhh(request.user) and not tiene_asignadas:
        raise PermissionDenied("No tienes permisos para ver horas extra")

    inline_result = None
    if request.method == "POST":
        status_error = 400
        try:
            action = (request.POST.get("action") or "").strip()
            if action == "ajustar":
                try:
                    horas_enteras = int(request.POST.get("horas_enteras") or "")
                    minutos = int(request.POST.get("minutos") or "")
                    if horas_enteras < 0 or minutos not in {0, 30}:
                        raise ValueError
                    horas_ajustadas = Decimal(horas_enteras) + (Decimal(minutos) / Decimal(60))
                except (TypeError, ValueError):
                    horas_ajustadas = None
                he, message, error = ajustar_hora_extra_pendiente(
                    request.POST.get("hora_extra_id"),
                    request.user,
                    horas=horas_ajustadas,
                    motivo=request.POST.get("motivo_ajuste"),
                )
            else:
                he, message, error = resolver_hora_extra(
                    request.POST.get("hora_extra_id"), action, request.user,
                )
            hora_extra_id = he.pk
        except JornadaExtraConflict as exc:
            hora_extra_id, error, status_error = request.POST.get("hora_extra_id"), str(exc), 409
        progressive = _wants_progressive_response(request)
        redirect_url = f'{reverse("rrhh:rrhh_he_list")}#hora-extra-{hora_extra_id}'
        if error:
            if progressive:
                return JsonResponse({
                    "ok": False,
                    "toast": {"type": "error", "message": error, "persistent": True},
                }, status=status_error)
            messages.error(request, error)
            return redirect(redirect_url)

        if progressive and request.headers.get("X-Horas-Extra-Inline") == "1":
            inline_result = (hora_extra_id, message)
        elif progressive:
            return JsonResponse({
                "ok": True, "toast": {"type": "success", "message": message},
                "redirect": redirect_url, "reload": True,
            })
        else:
            messages.success(request, message)
            return redirect(f'{reverse("rrhh:rrhh_he_list")}?estado={he.estado}#hora-extra-{hora_extra_id}')

    horas_extra = HoraExtra.objects.select_related(
        "empleado__jefe_directo__usuario_erp", "jefe_directo", "autorizado_por",
        "asistencia__empleado", "asistencia__turno",
    ).order_by("-fecha", "empleado__nombre")
    if not can_view_rrhh(request.user):
        horas_extra = horas_extra.filter(jefe_directo=request.user)
    horas_extra = list(horas_extra)
    movimientos_prenomina = PrenominaMovimiento.objects.filter(
        fuente_modelo="rrhh.HoraExtra",
        tipo_movimiento_erp=PrenominaMovimiento.TIPO_HORA_EXTRA,
        fuente_id__in=[str(he.pk) for he in horas_extra],
    ).select_related("corte")
    movimiento_por_hora = {
        int(movimiento.fuente_id): movimiento
        for movimiento in movimientos_prenomina
        if movimiento.fuente_id.isdigit()
    }
    for he in horas_extra:
        he.jefatura_actualizada = jefatura_hora_extra_actualizada(he)
        he.movimiento_prenomina = movimiento_por_hora.get(he.pk)
    if not can_view_rrhh(request.user):
        horas_extra = [he for he in horas_extra if he.jefatura_actualizada]
    dias_automaticos = {
        (he.empleado_id, he.fecha) for he in horas_extra if es_hora_extra_automatica(he)
    }
    registros_por_dia = {dia: [] for dia in dias_automaticos}
    if dias_automaticos:
        # La cobertura también incluye registros asignados a otros jefes; no se muestran.
        cobertura = HoraExtra.objects.filter(
            empleado_id__in={empleado_id for empleado_id, _fecha in dias_automaticos},
            fecha__in={fecha for _empleado_id, fecha in dias_automaticos},
        ).only("pk", "empleado_id", "fecha", "horas", "estado")
        for registro in cobertura:
            dia = (registro.empleado_id, registro.fecha)
            if dia in registros_por_dia:
                registros_por_dia[dia].append(registro)
    estados = [
        (HoraExtra.ESTADO_PENDIENTE, "Pendiente"),
        (HoraExtra.ESTADO_AUTORIZADO, "Autorizado"),
        (HoraExtra.ESTADO_RECHAZADO, "Rechazado"),
        (HoraExtra.ESTADO_PAGADO, "Pagado"),
        (HoraExtra.ESTADO_CANCELADO, "Cancelado"),
    ]
    grupos = {estado: [] for estado, _label in estados}
    for he in horas_extra:
        he.contexto_calculo = contexto_hora_extra(he, registros_por_dia.get((he.empleado_id, he.fecha), []))
        he.duracion_label = formatear_duracion_horas(he.horas)
        saldo_detectado = he.contexto_calculo.get("saldo_detectado")
        he.saldo_detectado_label = formatear_duracion_horas(saldo_detectado) if saldo_detectado is not None else ""
        grupos[he.estado].append(he)
    columnas = [(estado, label, grupos[estado]) for estado, label in estados]
    estado_actual = request.GET.get("estado", HoraExtra.ESTADO_PENDIENTE)
    if estado_actual not in grupos:
        estado_actual = HoraExtra.ESTADO_PENDIENTE
    context = {
        "module_tabs": _module_tabs("horas_extra", request.user),
        "columnas": columnas,
        "estado_actual": estado_actual,
        "estado_label": dict(estados)[estado_actual],
        "horas_visibles": grupos[estado_actual],
        "can_view_rrhh": can_view_rrhh(request.user),
        "user_id": request.user.id,
        "is_superuser": request.user.is_superuser,
    }
    if inline_result:
        hora_extra_id, message = inline_result
        hora = next(he for he in horas_extra if he.pk == hora_extra_id)
        from core.notificaciones_bandeja import contar_grupos_pendientes
        nav_pendientes = HoraExtra.objects.filter(estado=HoraExtra.ESTADO_PENDIENTE)
        if not request.user.is_superuser:
            nav_pendientes = nav_pendientes.filter(jefe_directo=request.user)
        return JsonResponse({
            "ok": True, "estado": hora.estado, "message": message,
            "html": render_to_string("rrhh/_hora_extra_fila.html" if hora.estado == HoraExtra.ESTADO_PENDIENTE else "rrhh/_hora_extra_resuelta.html", {
                **context, "he": hora, "key": hora.estado, "label": hora.get_estado_display(),
            }, request=request),
            "conteos": {estado: len(items) for estado, _label, items in columnas},
            "nav_pendientes": nav_pendientes.count(),
            "notificaciones_pendientes": contar_grupos_pendientes(request.user),
        })
    return render(request, "rrhh/horas_extra_list.html", context)


@login_required
def permisos_list(request):
    empleados = permisos_empleados_usuario(request.user).order_by("nombre")
    if not can_view_rrhh(request.user) and not empleados.exists():
        raise PermissionDenied("No tienes permisos para ver permisos")

    permisos_qs = permisos_visibles_usuario(request.user).order_by("-creado_en")
    errores_captura = None
    if request.method == "POST":
        action = (request.POST.get("action") or "").strip()
        if action == "crear":
            serializer = PermisoSalidaSerializer(data=request.POST, context={"request": request})
            if serializer.is_valid() and serializer.validated_data.get("empleado"):
                try:
                    with transaction.atomic():
                        fechas = serializer.repeticion(serializer.validated_data["empleado"])
                        if serializer.validated_data.get("vista_previa"):
                            return JsonResponse(fechas)
                        permiso = serializer.save(creado_por=request.user, fechas_laborables=fechas)
                        notificar_permiso_solicitado(permiso, actor=request.user)
                except APIValidationError as exc:
                    errores_captura = exc.detail
                else:
                    messages.success(request, f"Solicitud {permiso.folio} registrada; pendiente de autorización.")
                    return redirect("rrhh:rrhh_permisos_list")
            else:
                errores_captura = serializer.errors or {"empleado": ["Selecciona un empleado."]}
            if request.POST.get("vista_previa") == "true":
                return JsonResponse(errores_captura, status=400)
        elif action in {"preautorizar_jefe", "rechazar_jefe"}:
            permiso = get_object_or_404(permisos_qs, pk=request.POST.get("permiso_id"))
            resolver_permiso_jefe(permiso, request.user, aprobar=action == "preautorizar_jefe")
            estado = "autorizado" if action == "preautorizar_jefe" else "rechazado"
            messages.success(request, f"Permiso {permiso.folio} {estado} por jefe directo.")
        elif action in {"autorizar_direccion", "rechazar_direccion"}:
            permiso = get_object_or_404(permisos_qs, pk=request.POST.get("permiso_id"))
            resolver_permiso_direccion(permiso, request.user, aprobar=action == "autorizar_direccion")
            estado = "autorizado" if action == "autorizar_direccion" else "rechazado"
            messages.success(request, f"Permiso {permiso.folio} {estado} por Dirección.")
        else:
            raise PermissionDenied("Capital Humano captura, consulta y archiva permisos; no los autoriza.")
        if not errores_captura:
            return redirect("rrhh:rrhh_permisos_list")
    permisos = permisos_qs[:500]
    puede_direccion = can_authorize_direccion(request.user)
    anteriores = Q(fecha_fin__date__lt=timezone.localdate()) | Q(
        fecha_fin__isnull=True, fecha_inicio__date__lt=timezone.localdate()
    )
    permisos_vigentes = permisos_qs.exclude(anteriores)

    def _con_permisos_accion(qs):
        rows = list(qs[:120])
        for permiso in rows:
            permiso.puede_preautorizar_jefe = can_resolver_permiso_jefe(request.user, permiso)
            permiso.puede_autorizar_direccion = (
                puede_direccion
                and permiso.estado == PermisoSalida.ESTADO_SOLICITADO
                and permiso.requiere_direccion
                and permiso.estado_direccion == PermisoSalida.ESTADO_DIRECCION_PENDIENTE
                and permiso.empleado.usuario_erp_id != request.user.id
            )
        return rows

    columnas = [
        (
            "jefe",
            "Pendiente jefe",
            _con_permisos_accion(permisos_vigentes.filter(
                estado=PermisoSalida.ESTADO_SOLICITADO,
                estado_jefe=PermisoSalida.ESTADO_JEFE_PENDIENTE,
                requiere_direccion=False,
            )),
        ),
        (
            "direccion",
            "Pendiente Dirección",
            _con_permisos_accion(permisos_vigentes.filter(
                estado=PermisoSalida.ESTADO_SOLICITADO,
                requiere_direccion=True,
                estado_direccion=PermisoSalida.ESTADO_DIRECCION_PENDIENTE,
            )),
        ),
        (
            "anteriores",
            "Pendientes anteriores",
            _con_permisos_accion(permisos_qs.filter(
                anteriores, estado=PermisoSalida.ESTADO_SOLICITADO,
            )),
        ),
        (
            "aprobado",
            "Autorizados / archivo",
            _con_permisos_accion(permisos_qs.filter(estado=PermisoSalida.ESTADO_APROBADO)),
        ),
        (
            "rechazado",
            "Rechazados",
            _con_permisos_accion(permisos_qs.filter(estado=PermisoSalida.ESTADO_RECHAZADO)),
        ),
    ]
    bandeja_activa = "direccion" if puede_direccion else "jefe"
    stats = {
        "total": permisos_qs.count(),
        "pendiente_jefe": permisos_qs.filter(
            estado=PermisoSalida.ESTADO_SOLICITADO,
            estado_jefe=PermisoSalida.ESTADO_JEFE_PENDIENTE,
            requiere_direccion=False,
        ).count(),
        "archivo_rrhh": permisos_qs.filter(estado=PermisoSalida.ESTADO_APROBADO).count(),
        "pendiente_direccion": permisos_qs.filter(
            estado=PermisoSalida.ESTADO_SOLICITADO,
            requiere_direccion=True,
            estado_direccion=PermisoSalida.ESTADO_DIRECCION_PENDIENTE,
        ).count(),
        "aprobados": permisos_qs.filter(estado=PermisoSalida.ESTADO_APROBADO).count(),
    }
    return render(
        request,
        "rrhh/permisos_list.html",
        {
            "module_tabs": _module_tabs("permisos", request.user),
            "permisos": permisos,
            "columnas": columnas,
            "stats": stats,
            "can_manage_rrhh": can_manage_rrhh(request.user),
            "can_authorize_direccion": puede_direccion,
            "bandeja_activa": bandeja_activa,
            "empleados": empleados,
            "tipos_permiso": PermisoSalida.TIPO_CHOICES,
            "errores_captura": errores_captura,
            "captura": request.POST if errores_captura else {},
            "es_bandeja_equipo": not can_view_rrhh(request.user),
        },
    )


def _dias_goce_del_folio(movimiento, hoy):
    solicitud = movimiento.solicitud
    if (
        movimiento.tipo != MovimientoVacaciones.TIPO_CONSUMIDO
        or solicitud is None
        or solicitud.empleado_id != movimiento.empleado_id
        or solicitud.estado != SolicitudVacaciones.ESTADO_APROBADA
        or solicitud.fecha_fin >= hoy
    ):
        return []

    aplicaciones = list(solicitud.aplicaciones_goce.all())
    if aplicaciones:
        consumido = sum(
            aplicacion.dias for aplicacion in aplicaciones
            if aplicacion.estado == AplicacionGoceVacaciones.ESTADO_CONSUMIDA
        )
        # Un cargo anticipado puede seguir en la bitácora después de una regularización.
        if (
            consumido != solicitud.dias_laborables
            or timezone.localtime(movimiento.creado_en).date() <= solicitud.fecha_fin
        ):
            return []

    dias = []
    for offset in range((solicitud.fecha_fin - solicitud.fecha_inicio).days + 1):
        fecha = solicitud.fecha_inicio + timedelta(days=offset)
        if es_dia_laborable(fecha):
            dias.append(fecha)
            if len(dias) > solicitud.dias_laborables:
                return []
    return dias if len(dias) == solicitud.dias_laborables else []


def _vacaciones_historial(request, empleados_qs, filtros_consulta):
    try:
        empleado_id = int(request.GET["historial"])
    except ValueError as exc:
        raise Http404("Empleado no encontrado") from exc
    empleado = get_object_or_404(empleados_qs, pk=empleado_id)
    movimientos = (
        MovimientoVacaciones.objects.filter(empleado=empleado)
        .select_related("solicitud")
        .prefetch_related("solicitud__aplicaciones_goce")
        .order_by("-creado_en", "-id")
    )
    pagina = Paginator(movimientos, 20).get_page(request.GET.get("pagina"))
    hoy = timezone.localdate()
    for movimiento in pagina:
        movimiento.dias_goce = _dias_goce_del_folio(movimiento, hoy)
    return render(request, "rrhh/vacaciones_list.html", {
        "module_tabs": _module_tabs("vacaciones", request.user),
        "historial_empleado": empleado,
        "historial_pagina": pagina,
        "filtros_consulta": filtros_consulta,
    })


@login_required
def vacaciones_list(request):
    empleado_actual = empleado_de_usuario(request.user)
    if request.user.is_superuser:
        equipo_qs = Empleado.objects.filter(activo=True)
    else:
        equipo_qs = Empleado.objects.filter(activo=True, jefe_directo__usuario_erp=request.user)
    tiene_equipo = equipo_qs.exists()
    acceso_modulo = can_view_submodule(request.user, "rrhh", "vacaciones")
    if not (acceso_modulo or tiene_equipo or empleado_actual):
        raise PermissionDenied("No tienes permisos para ver vacaciones")

    if acceso_modulo:
        empleados_qs = Empleado.objects.filter(activo=True).order_by("nombre")
    elif tiene_equipo:
        empleado_ids = list(equipo_qs.values_list("id", flat=True))
        if empleado_actual:
            empleado_ids.append(empleado_actual.id)
        empleados_qs = Empleado.objects.filter(id__in=empleado_ids, activo=True).order_by("nombre")
    else:
        empleados_qs = Empleado.objects.filter(pk=getattr(empleado_actual, "pk", None), activo=True).order_by("nombre")

    if request.method == "POST":
        action = (request.POST.get("action") or "").strip()
        progressive = _wants_progressive_response(request)
        success_message = ""
        fragment = ""
        try:
            if action == "crear":
                empleado = get_object_or_404(empleados_qs, pk=request.POST.get("empleado_id"))
                fecha_inicio = _parse_date(request.POST.get("fecha_inicio"))
                fecha_fin = _parse_date(request.POST.get("fecha_fin"))
                if not fecha_inicio or not fecha_fin:
                    raise ValidationError("Captura fecha inicial y fecha final.")
                if not (
                    can_view_submodule(request.user, "rrhh", "vacaciones")
                    or empleado == empleado_actual
                    or can_gestionar_vacaciones_jefe(request.user, empleado)
                ):
                    raise PermissionDenied("Solo puedes crear vacaciones propias o de tu equipo directo.")
                solicitud = crear_solicitud_vacaciones(
                    empleado=empleado,
                    fecha_inicio=fecha_inicio,
                    fecha_fin=fecha_fin,
                    motivo=(request.POST.get("motivo") or "").strip(),
                    actor=request.user,
                )
                success_message = f"Solicitud {solicitud.folio} registrada y saldo reservado."
                fragment = f"vac-solicitud-{solicitud.id}"
            elif action in {"corregir_fechas", "cancelar_solicitud"}:
                if not can_manage_rrhh(request.user):
                    raise PermissionDenied("Solo Capital Humano puede modificar vacaciones.")
                solicitud = get_object_or_404(SolicitudVacaciones, pk=request.POST.get("solicitud_id"))
                fragment = f"vac-solicitud-{solicitud.id}"
                fechas = None
                if action == "corregir_fechas":
                    inicio = _parse_date(request.POST.get("fecha_inicio"))
                    fin = _parse_date(request.POST.get("fecha_fin"))
                    if not inicio or not fin:
                        raise ValidationError("Captura fecha inicial y fecha final.")
                    fechas = (inicio, fin)
                solicitud = modificar_solicitud_vacaciones(
                    solicitud, request.user,
                    motivo=(request.POST.get("motivo_cambio") or "").strip(),
                    revision=request.POST.get("revision"), fechas=fechas,
                    sin_pago_confirmado=request.POST.get("sin_pago_confirmado") == "1",
                )
                if fechas is None:
                    success_message = f"Solicitud {solicitud.folio} cancelada y reserva liberada."
                    fragment = "solicitudes-vacaciones"
                else:
                    success_message = f"Fechas de {solicitud.folio} corregidas. Saldo conservado."
            elif action == "ajustar_saldo":
                if not can_manage_rrhh(request.user):
                    raise PermissionDenied("Solo Capital Humano puede conciliar saldos de vacaciones.")
                empleado = get_object_or_404(Empleado.objects.filter(activo=True), pk=request.POST.get("empleado_id"))
                try:
                    periodo_anio = int((request.POST.get("periodo_anio") or timezone.localdate().year))
                    dias = Decimal((request.POST.get("dias_ajuste") or "0").replace(",", ".")).quantize(Decimal("0.01"))
                except (InvalidOperation, TypeError, ValueError):
                    raise ValidationError("Captura periodo y días válidos.")
                if periodo_anio < 2000 or periodo_anio > timezone.localdate().year + 1:
                    raise ValidationError("Periodo fuera de rango.")
                if abs(dias) > Decimal("100"):
                    raise ValidationError("El ajuste no puede superar 100 días.")
                descripcion = (request.POST.get("descripcion") or "").strip()
                if not descripcion:
                    raise ValidationError("Captura una nota de conciliación.")
                MovimientoVacaciones.objects.create(
                    empleado=empleado,
                    tipo=MovimientoVacaciones.TIPO_AJUSTE,
                    dias=dias,
                    periodo_anio=periodo_anio,
                    descripcion=f"[conciliacion-manual] {descripcion}"[:220],
                    actor=request.user,
                )
                success_message = f"Saldo de {empleado.nombre} conciliado."
                fragment = f"saldo-empleado-{empleado.id}"
            elif action in {"preautorizar_jefe", "rechazar_jefe"}:
                solicitud = get_object_or_404(SolicitudVacaciones, pk=request.POST.get("solicitud_id"))
                preautorizar_solicitud_vacaciones_jefe(
                    solicitud,
                    request.user,
                    aprobar=action == "preautorizar_jefe",
                )
                estado = "preautorizada" if action == "preautorizar_jefe" else "rechazada"
                success_message = f"Vacaciones {solicitud.folio} {estado} por jefe directo."
                fragment = f"vac-solicitud-{solicitud.id}"
            elif action in {"aprobar_rrhh", "rechazar_rrhh"}:
                solicitud = get_object_or_404(SolicitudVacaciones, pk=request.POST.get("solicitud_id"))
                if action == "aprobar_rrhh":
                    aprobar_solicitud_vacaciones_rrhh(solicitud, request.user)
                    success_message = f"Vacaciones {solicitud.folio} aprobadas por Capital Humano."
                else:
                    rechazar_solicitud_vacaciones(solicitud, request.user)
                    success_message = f"Vacaciones {solicitud.folio} rechazadas y reserva liberada."
                fragment = f"vac-solicitud-{solicitud.id}"
            else:
                raise PermissionDenied("Acción de vacaciones no válida.")
        except ValidationError as exc:
            error_message = "; ".join(exc.messages) if hasattr(exc, "messages") else str(exc)
            if progressive:
                return JsonResponse(
                    {
                        "ok": False,
                        "toast": {
                            "type": "error",
                            "message": error_message,
                            "persistent": True,
                        },
                    },
                    status=400,
                )
            messages.error(request, error_message)
            return redirect(_action_redirect_url(request, fragment=fragment))

        redirect_url = _action_redirect_url(request, fragment=fragment)
        if progressive:
            return JsonResponse(
                {
                    "ok": True,
                    "toast": {"type": "success", "message": success_message},
                    "redirect": redirect_url,
                    "reload": True,
                }
            )
        messages.success(request, success_message)
        return redirect(redirect_url)

    filtros_historial = {
        campo: (request.GET.get(campo) or "").strip() for campo in ("q", "estado", "sucursal")
    }
    filtros_consulta = urlencode({campo: valor for campo, valor in filtros_historial.items() if valor})
    if request.method in {"GET", "HEAD"} and "historial" in request.GET:
        return _vacaciones_historial(request, empleados_qs, filtros_consulta)

    solicitudes_qs = (
        SolicitudVacaciones.objects.select_related(
            "empleado",
            "jefe_directo",
            "preautorizado_por",
            "aprobado_rrhh_por",
            "creado_por",
        )
        .prefetch_related("aplicaciones_goce__periodo")
        .order_by("-creado_en")
    )
    if not can_view_submodule(request.user, "rrhh", "vacaciones"):
        if empleado_actual:
            solicitudes_qs = solicitudes_qs.filter(Q(empleado=empleado_actual) | vacaciones_jefe_q(request.user))
        else:
            solicitudes_qs = solicitudes_qs.filter(vacaciones_jefe_q(request.user))
    empleados = list(empleados_qs[:250])
    filtro_q = filtros_historial["q"]
    filtro_estado = filtros_historial["estado"]
    filtro_sucursal = filtros_historial["sucursal"]
    revision_qs = empleados_qs
    if filtro_q:
        revision_qs = revision_qs.filter(
            Q(nombre__icontains=filtro_q)
            | Q(nombre_normalizado__icontains=normalizar_nombre(filtro_q))
            | Q(puesto__icontains=filtro_q)
            | Q(sucursal__icontains=filtro_q)
            | Q(area__icontains=filtro_q)
        )
    if filtro_sucursal:
        revision_qs = revision_qs.filter(sucursal=filtro_sucursal)
    empleados_revision = list(
        revision_qs.prefetch_related(
            "periodos_vacacionales__aplicaciones_goce"
        )[:120]
    )
    sucursales_historial = list(
        empleados_qs.exclude(sucursal="")
        .values_list("sucursal", flat=True)
        .distinct()
        .order_by("sucursal")
    )
    hoy = timezone.localdate()
    movimientos_por_empleado = {empleado.id: [] for empleado in empleados_revision}
    movimientos_qs = (
        MovimientoVacaciones.objects.filter(empleado__in=empleados_revision)
        .select_related("solicitud")
        .order_by("empleado_id", "-creado_en", "-id")
    )
    for movimiento in movimientos_qs:
        movimientos = movimientos_por_empleado.get(movimiento.empleado_id)
        if movimientos is not None and len(movimientos) < 4:
            movimientos.append(movimiento)
    pendientes_anteriores = {
        row["empleado_id"]: row["total"] or Decimal("0")
        for row in MovimientoVacaciones.objects.filter(
            empleado__in=empleados_revision,
            periodo_anio__lt=hoy.year,
            tipo=MovimientoVacaciones.TIPO_AJUSTE,
            descripcion__icontains="pendiente de goce",
        )
        .values("empleado_id")
        .annotate(total=Sum("dias"))
    }
    fifo_activo = goce_vacacional_fifo_activo()
    empleados_historial = []
    for empleado in empleados_revision:
        periodos = desglose_periodos_vacacionales(empleado) if fifo_activo else []
        if fifo_activo:
            saldo = resumir_periodos_vacacionales(periodos, al=hoy)
            pendiente_anterior = sum(
                (
                    periodo["disponible_goce"]
                    for periodo in periodos
                    if periodo["anio"] < hoy.year
                ),
                Decimal("0"),
            )
            periodo_referencia = next(
                (periodo for periodo in periodos if periodo["disponible_goce"] > 0),
                periodos[-1] if periodos else None,
            )
            aniversario = periodo_referencia["aniversario"] if periodo_referencia else None
            fecha_limite = periodo_referencia["fecha_limite"] if periodo_referencia else None
            disponible = saldo["disponible"]
        else:
            saldo = saldo_vacaciones_empleado(empleado, periodo_anio=hoy.year)
            aniversario = _ultimo_aniversario(empleado.fecha_ingreso, hoy)
            fecha_limite = _sumar_meses(aniversario, 6) if aniversario else None
            pendiente_anterior = pendientes_anteriores.get(empleado.id, Decimal("0"))
            disponible = saldo["disponible"] + pendiente_anterior
        if disponible <= 0:
            estado_legal = "Sin saldo pendiente"
        elif fecha_limite and fecha_limite < hoy:
            estado_legal = "Plazo vencido"
        elif fecha_limite and (fecha_limite - hoy).days <= 30:
            estado_legal = "Por vencer"
        else:
            estado_legal = "En plazo"
        if filtro_estado == "saldo" and disponible <= 0:
            continue
        if filtro_estado == "anterior" and pendiente_anterior <= 0:
            continue
        if filtro_estado == "vencido" and estado_legal != "Plazo vencido":
            continue
        if filtro_estado == "por_vencer" and estado_legal != "Por vencer":
            continue
        empleados_historial.append(
            {
                "empleado": empleado,
                "saldo": saldo,
                "periodos": periodos,
                "ultimo_aniversario": aniversario,
                "fecha_limite": fecha_limite,
                "pendiente_anterior": pendiente_anterior,
                "disponible_total": disponible,
                "estado_legal": estado_legal,
                "movimientos": movimientos_por_empleado.get(empleado.id, []),
            }
        )
    def _con_permisos_accion(qs):
        rows = list(qs[:120])
        for solicitud in rows:
            solicitud.puede_preautorizar_jefe = can_resolver_vacaciones_jefe(request.user, solicitud)
            aplicaciones = list(solicitud.aplicaciones_goce.all())
            solicitud.puede_corregir_fechas = (
                solicitud.estado in ESTADOS_VACACIONES_VIGENTES
                and solicitud.fecha_fin >= hoy
                and (solicitud.estado in ESTADOS_VACACIONES_PENDIENTES or any(
                    aplicacion.estado == AplicacionGoceVacaciones.ESTADO_RESERVADA
                    for aplicacion in aplicaciones
                ))
            )
            solicitud.puede_cancelar = (
                solicitud.estado in ESTADOS_VACACIONES_PENDIENTES and solicitud.fecha_inicio > hoy
            )
            solicitud.distribucion_goce = (
                aplicaciones if fifo_activo else []
            )
        return rows

    columnas = [
        (
            "solicitada",
            "Solicitadas",
            _con_permisos_accion(solicitudes_qs.filter(estado=SolicitudVacaciones.ESTADO_SOLICITADA)),
        ),
        (
            "preautorizada",
            "Preautorizadas",
            _con_permisos_accion(solicitudes_qs.filter(estado=SolicitudVacaciones.ESTADO_PREAUTORIZADA)),
        ),
        ("aprobada", "Aprobadas", _con_permisos_accion(solicitudes_qs.filter(estado=SolicitudVacaciones.ESTADO_APROBADA))),
        ("rechazada", "Rechazadas", _con_permisos_accion(solicitudes_qs.filter(estado=SolicitudVacaciones.ESTADO_RECHAZADA))),
    ]
    ver_canceladas = request.GET.get("solicitudes") == "canceladas"
    if ver_canceladas:
        canceladas = _con_permisos_accion(solicitudes_qs.filter(estado=SolicitudVacaciones.ESTADO_CANCELADA))
        motivos_cancelacion = dict(AuditLog.objects.filter(
            model="rrhh.SolicitudVacaciones", action="CANCEL",
            object_id__in=[str(solicitud.pk) for solicitud in canceladas],
        ).values_list("object_id", "payload")) if can_manage_rrhh(request.user) else {}
        for solicitud in canceladas:
            solicitud.motivo_cancelacion = motivos_cancelacion.get(str(solicitud.pk), {}).get("motivo")
        columnas = [("cancelada", "Canceladas", canceladas)]
    stats = {
        "total": solicitudes_qs.exclude(estado=SolicitudVacaciones.ESTADO_CANCELADA).count(),
        "pendientes": solicitudes_qs.filter(
            estado__in=[SolicitudVacaciones.ESTADO_SOLICITADA, SolicitudVacaciones.ESTADO_PREAUTORIZADA]
        ).count(),
        "aprobadas": solicitudes_qs.filter(estado=SolicitudVacaciones.ESTADO_APROBADA).count(),
        "rechazadas": solicitudes_qs.filter(estado=SolicitudVacaciones.ESTADO_RECHAZADA).count(),
    }
    return render(
        request,
        "rrhh/vacaciones_list.html",
        {
            "module_tabs": _module_tabs("vacaciones", request.user),
            "empleados": empleados,
            "empleados_historial": empleados_historial,
            "filtros_historial": filtros_historial,
            "filtros_consulta": filtros_consulta,
            "periodo_actual": hoy.year,
            "periodo_maximo": hoy.year + 1,
            "sucursales_historial": sucursales_historial,
            "hay_solicitudes": any(items for _, _, items in columnas),
            "ver_canceladas": ver_canceladas,
            "columnas": columnas,
            "stats": stats,
            "vacaciones_goce_fifo_activo": fifo_activo,
            "can_manage_rrhh": can_manage_rrhh(request.user),
            "user_id": request.user.id,
            "tiene_equipo_vacaciones": tiene_equipo,
        },
    )


@login_required
def reglamento_interno(request):
    if not can_view_rrhh(request.user):
        raise PermissionDenied("No tienes permisos para ver el reglamento interno")

    reglamento = (
        ReglamentoLaboral.objects.prefetch_related("reglas")
        .filter(estado=ReglamentoLaboral.ESTADO_VIGENTE)
        .first()
    )
    reglas = ReglaLaboral.objects.none()
    if reglamento:
        reglas = reglamento.reglas.all()
    return render(
        request,
        "rrhh/reglamento_interno.html",
        {
            "module_tabs": _module_tabs("organizacion", request.user),
            "reglamento": reglamento,
            "reglas": reglas,
        },
    )


@login_required
def pwa_capital_humano(request):
    return render(request, "rrhh/pwa_capital_humano.html")


@login_required
def pwa_permisos(request):
    return render(request, "rrhh/pwa_capital_humano.html", {"initial_section": "permisos"})


@login_required
def pwa_vacaciones(request):
    return render(request, "rrhh/pwa_capital_humano.html", {"initial_section": "vacaciones"})


@login_required
def pwa_horas_extra(request):
    return render(request, "rrhh/pwa_capital_humano.html", {"initial_section": "horas"})


def pwa_prestamos(request):
    return render(request, "rrhh/pwa_capital_humano.html", {"initial_section": "prestamos"})
