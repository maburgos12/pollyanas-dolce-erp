from core.access import (
    ROLE_DG,
    has_any_role,
    can_view_rrhh,
    can_manage_module,
    can_review_seguimiento_global,
    can_view_reportes,
    can_view_submodule,
)
from datetime import date
from urllib.parse import parse_qs, urlencode, urlsplit


def _secciones_rentabilidad(items, current_path):
    """Un solo árbol, con los permisos ya resueltos y el mismo mes/corte."""
    parent = next((item for item in items if item['url'] == '/rentabilidad/'), None)
    if parent is None:
        return
    parsed = urlsplit(current_path)
    query = {key: values[-1] for key, values in parse_qs(parsed.query).items()}
    from django.utils import timezone
    from reportes.models import LineaPresupuestoMensual
    from rentabilidad.models import RevisionCierreRentabilidad
    periodo = timezone.localdate().replace(day=1)
    try:
        periodo = date.fromisoformat(query['periodo'] + '-01') if 'periodo' in query else date(
            int(query.get('ejercicio', query.get('year', periodo.year))),
            int(query.get('mes', query.get('month', periodo.month))), 1)
    except (ValueError, KeyError, TypeError, OverflowError):
        pass
    version = query.get('version', 'ORIGINAL')
    if version not in dict(LineaPresupuestoMensual.VERSION_CHOICES):
        version = 'ORIGINAL'
    corte = {}
    revision_id = query.get('revision', '')
    if revision_id.isdecimal() and len(revision_id) <= 12:
        revision = RevisionCierreRentabilidad.objects.filter(pk=int(revision_id)).values(
            'id', 'periodo', 'version_presupuesto', 'digest').first()
        if revision and query.get('digest', revision['digest']) == revision['digest']:
            periodo, version = revision['periodo'], revision['version_presupuesto']
            corte = {'revision': revision['id'], 'digest': revision['digest']}
    mensual = {'periodo': periodo.strftime('%Y-%m'), 'version': version}
    sucursal = query.get('sucursal', '')
    if not corte and sucursal.isdecimal() and len(sucursal) <= 12:
        mensual['sucursal'] = sucursal
    reportes = {'year': periodo.year, 'month': periodo.month, 'version': version, **corte}
    destinos = [('Resumen', '/rentabilidad/', {**mensual, **corte})]
    for submodule, label in [('estado_resultados', 'Resultados'), ('presupuesto_vs_real', 'Presupuesto vs. real')]:
        item = next((item for item in items if item['submodule'] == submodule), None)
        if item:
            destinos.append((label, item['url'], reportes))
            items.remove(item)
    destinos.extend([
        ('Precios y escenarios', '/rentabilidad/planeacion/', {**mensual, **corte}),
        ('Cierre y auditoría', '/rentabilidad/cierre/', {**mensual, **corte}),
    ])
    children = [{'label': label, 'url': url + '?' + urlencode(params),
                 'active': parsed.path == url or (url != '/rentabilidad/' and parsed.path.startswith(url))}
                for label, url, params in destinos]
    if parsed.path in ('/reportes/presupuesto-maestro/', '/reportes/presupuesto-real/catalogos/', '/reportes/presupuesto-real/captura/'):
        for item in children:
            if item['label'] == 'Presupuesto vs. real':
                item['active'] = True
    # Referencias e historial pertenecen a la planeación, sin inventar otra pestaña.
    if parsed.path.startswith('/rentabilidad/') and not any(item['active'] for item in children):
        next(item for item in children if item['label'] == 'Precios y escenarios')['active'] = True
    parent['children'] = children
    parent['url'] = children[0]['url']
    if any(item['active'] for item in children):
        parent['_match_len'] = len(current_path)


def _seguimiento_asignado_submodules(user) -> set[str]:
    """Secciones personales visibles por asignación, sin ampliar acceso global."""
    if not (user and user.is_authenticated and getattr(user, "pk", None)):
        return set()

    from django.db.models import Q

    from seguimiento.models import SeguimientoItem
    from seguimiento.services import empleado_de_usuario

    asignado = Q(responsable_user=user) | Q(participantes_user=user)
    empleado = empleado_de_usuario(user)
    if empleado:
        asignado |= Q(responsable_empleado=empleado) | Q(participantes_empleado=empleado)

    tipos = set(
        SeguimientoItem.objects.filter(asignado)
        .values_list("tipo", flat=True)
        .distinct()
    )
    return {
        submodule
        for tipo, submodule in {
            SeguimientoItem.TIPO_MINUTA: "minutas",
            SeguimientoItem.TIPO_PROYECTO: "proyectos",
            SeguimientoItem.TIPO_COMPROMISO: "compromisos",
        }.items()
        if tipo in tipos
    }


def _puede_capturar_presupuesto(user) -> bool:
    """Responsables de área de presupuesto (o perfiles de reportes).

    Import perezoso: core no debe depender de reportes al cargar.
    """
    if not (user and user.is_authenticated):
        return False
    if can_manage_module(user, "reportes"):
        return True
    from reportes.models import AreaPresupuestoResponsable

    codigos_area = set(
        AreaPresupuestoResponsable.objects.filter(
            usuario=user, puede_capturar=True, area__activa=True
        ).values_list("area__codigo", flat=True)
    )
    setattr(user, "_areas_presupuesto_codigos", codigos_area)
    tiene_area = bool(codigos_area)
    setattr(user, "_tiene_area_presupuesto_activa", tiene_area)
    return tiene_area


def _es_responsable_area_presupuesto(user) -> bool:
    """Reutiliza la consulta de captura para no encarecer cada render del menú."""
    if not (user and user.is_authenticated and getattr(user, "pk", None)):
        return False
    # Quien ya dispone de la bandeja administrativa no necesita una entrada
    # personal duplicada.
    from compras.access_departamentales import puede_gestionar_compras_departamentales

    if puede_gestionar_compras_departamentales(user):
        return False

    valor_cacheado = getattr(user, "_tiene_area_presupuesto_activa", None)
    if valor_cacheado is not None:
        return valor_cacheado

    from reportes.models import AreaPresupuestoResponsable

    codigos_area = set(
        AreaPresupuestoResponsable.objects.filter(
            usuario=user, puede_capturar=True, area__activa=True
        ).values_list("area__codigo", flat=True)
    )
    setattr(user, "_areas_presupuesto_codigos", codigos_area)
    tiene_area = bool(codigos_area)
    setattr(user, "_tiene_area_presupuesto_activa", tiene_area)
    return tiene_area


def _tiene_areas_presupuesto(user) -> bool:
    if not (user and user.is_authenticated and getattr(user, "pk", None)):
        return False
    from reportes.models import AreaPresupuestoResponsable

    return AreaPresupuestoResponsable.objects.filter(
        usuario=user, puede_capturar=True, area__activa=True
    ).exists()


NAV_GROUPS = [
    {
        "key": "mi_trabajo",
        "label": "Mi trabajo",
        "url": "/seguimiento/",
        "items": [
            ("rrhh", "mi_equipo", "Mi equipo", "/rrhh/mi-equipo/", ["/rrhh/mi-equipo/"]),
            ("seguimiento", "minutas", "Minutas", "/seguimiento/minutas/", ["/seguimiento/minutas/"]),
            ("seguimiento", "proyectos", "Proyectos", "/seguimiento/proyectos/", ["/seguimiento/proyectos/"]),
            ("seguimiento", "compromisos", "Compromisos", "/seguimiento/compromisos/", ["/seguimiento/compromisos/"]),
            ("seguimiento", "calendario", "Mi calendario", "/seguimiento/calendario/", ["/seguimiento/calendario/"]),
        ],
    },
    {
        "key": "direccion",
        "label": "Dirección",
        "items": [
            ("direccion", "dashboard", "Dashboard", "/dashboard/", ["/dashboard/"]),
            ("direccion", "operacion_dg", "Operación DG", "/recetas/dg-operacion/", ["/recetas/dg-operacion/"]),
            ("direccion", "bi", "BI ejecutivo", "/reportes/bi/", ["/reportes/bi/"]),
            ("reportes", "financiero", "Mano de obra mensual", "/reportes/mano-obra-mensual/", ["/reportes/mano-obra-mensual/"]),
            ("direccion", "cierre_diario", "Cierre diario", "/reportes/cierre-operativo/", ["/reportes/cierre-operativo/"]),
            ("direccion", "producido_vendido", "Producido vs Vendido", "/reportes/produccion/", ["/reportes/produccion/"]),
            ("direccion", "proyectos_inversion", "Proyectos inversión", "/inversiones/", ["/inversiones/"]),
            ("direccion", "rentabilidad", "Rentabilidad", "/rentabilidad/", ["/rentabilidad/"]),
        ],
    },
    {
        "key": "comercial",
        "label": "Comercial",
        "items": [
            (
                "ventas",
                "pronostico",
                "Pronóstico",
                "/ventas/pronostico/?tab=pronosticos",
                ["/ventas/pronostico/?tab=pronosticos", "/ventas/pronostico/", "/ventas/"],
            ),
            (
                "ventas",
                "pronostico",
                "Proyecciones",
                "/ventas/pronostico/?tab=proyecciones",
                ["/ventas/pronostico/?tab=proyecciones"],
            ),
            ("ventas", "bonos", "Bonos ventas", "/bonos-ventas/dashboard/", ["/bonos-ventas/"]),
            ("ventas", "visitas_sucursal", "Visitas a sucursal", "/visitas-sucursal/", ["/visitas-sucursal/"]),
            ("mermas", "dashboard", "Mermas", "/mermas/", ["/mermas/"]),
            ("crm", "dashboard", "CRM", "/crm/dashboard/", ["/crm/dashboard/"]),
            ("crm", "clientes", "Clientes", "/crm/clientes/", ["/crm/clientes/"]),
            ("crm", "pedidos", "Pedidos", "/crm/pedidos/", ["/crm/pedidos/"]),
        ],
    },
    {
        "key": "fallas",
        "label": "Fallas",
        "items": [
            ("fallas", "dashboard", "Reportes de fallas", "/fallas/", ["/fallas/"]),
            ("fallas", "reportar", "Reportar falla", "/fallas/reportar/", ["/fallas/reportar/"]),
            ("fallas", "mis_reportes", "Reportes", "/fallas/mis-reportes/", ["/fallas/mis-reportes/"]),
            ("fallas", "categorias", "Categorías", "/fallas/?tab=categorias", ["/fallas/?tab=categorias"]),
        ],
    },
    {
        "key": "produccion",
        "label": "Producción",
        "items": [
            ("produccion", "plan", "Plan de producción", "/recetas/plan-produccion/", ["/recetas/plan-produccion/"]),
            (
                "produccion",
                "calculo_insumos",
                "Cálculo de insumos",
                "/recetas/plan-produccion/?seccion=calculo_insumos#calculo-insumos",
                ["/recetas/plan-produccion/?seccion=calculo_insumos"],
            ),
            ("produccion", "bonos", "Bonos producción", "/bonos-produccion/dashboard/", ["/bonos-produccion/"]),
            ("produccion", "reabasto_cedis", "Reabasto CEDIS", "/recetas/reabasto-cedis/", ["/recetas/reabasto-cedis/"]),
            ("produccion", "consolidado_cedis", "Consolidado CEDIS", "/recetas/consolidado-cedis/", ["/recetas/consolidado-cedis/"]),
            ("produccion", "cedis_semanal", "Producción CEDIS semanal", "/recetas/produccion-cedis/semanal/", ["/recetas/produccion-cedis/semanal/"]),
            (
                "produccion",
                "mano_obra_area",
                "Mano de obra por área",
                "/reportes/mano-obra-area/reporte/",
                ["/reportes/mano-obra-area/"],
            ),
            ("recetas", "catalogo", "Recetas", "/recetas/", ["/recetas/"]),
            ("recetas", "costeo", "Costeo", "/recetas/costeo/", ["/recetas/costeo/", "/recetas/drivers-costeo/"]),
            ("recetas", "margenes", "Monitor de márgenes", "/recetas/monitor-margenes/", ["/recetas/monitor-margenes/"]),
            ("recetas", "mrp", "MRP", "/recetas/mrp/", ["/recetas/mrp/"]),
        ],
    },
    {
        "key": "operacion",
        "label": "Operación",
        "items": [
            (
                "maestros",
                "insumos",
                "Insumos",
                "/maestros/insumos/",
                ["/maestros/insumos/", "/maestros/insumo/"],
            ),
            (
                "maestros",
                "proveedores",
                "Proveedores",
                "/maestros/proveedores/",
                ["/maestros/proveedores/", "/maestros/proveedor/"],
            ),
            (
                "compras",
                "dashboard",
                "Compras de insumos",
                "/compras/dashboard/",
                ["/compras/dashboard/", "/compras/solicitudes/", "/compras/ordenes/", "/compras/recepciones/"],
            ),
            (
                "inventario",
                "dashboard",
                "Inventario",
                "/inventario/dashboard/",
                ["/inventario/"],
            ),
            ("reportes", "consumo", "Auditoría de insumos", "/reportes/auditoria-compras-produccion/", ["/reportes/auditoria-compras-produccion/"]),
            ("reportes", "consumo", "Conciliación de insumos", "/reportes/conciliacion-insumos/", ["/reportes/conciliacion-insumos/"]),
            ("inventario", "conteos_sucursales", "Conteos de sucursales", "/inventario/conteos-sucursales/", ["/inventario/conteos-sucursales/"]),
            (
                "maestros",
                "point",
                "Sincronización Point",
                "/maestros/point-pendientes/",
                ["/maestros/point-pendientes/"],
            ),
        ],
    },
    {
        "key": "mantenimiento",
        "label": "Mantenimiento",
        "items": [
            ("mantenimiento", "dashboard", "Mantenimiento", "/mantenimiento/", ["/mantenimiento/"]),
            (
                "activos",
                "seguimiento",
                "Seguimiento de mantenimiento",
                "/activos/seguimiento/",
                ["/activos/seguimiento/"],
            ),
        ],
    },
    {
        "key": "logistica",
        "label": "Logística",
        "items": [
            ("logistica", "dashboard", "Dashboard", "/logistica/dashboard/", ["/logistica/dashboard/"]),
            ("logistica", "ejecutivo", "Ejecutivo", "/logistica/ejecutivo/", ["/logistica/ejecutivo/"]),
            ("logistica", "indicadores", "Indicadores de abasto", "/logistica/indicadores-abasto/", ["/logistica/indicadores-abasto/"]),
            ("logistica", "tickets", "Tickets", "/logistica/tickets/", ["/logistica/tickets/"]),
            ("logistica", "flota", "Flota", "/logistica/flota/", ["/logistica/flota/"]),
            ("logistica", "reportes", "Reportes", "/logistica/reportes/", ["/logistica/reportes/"]),
            ("logistica", "bitacoras", "Bitácoras", "/logistica/bitacoras/", ["/logistica/bitacoras/"]),
            ("logistica", "rutas", "Rutas", "/logistica/rutas/", ["/logistica/rutas/"]),
            ("logistica", "rutas", "Control rutas", "/logistica/rutas/control/", ["/logistica/rutas/control/"]),
            ("logistica", "rutas", "Puntos", "/logistica/rutas/puntos/", ["/logistica/rutas/puntos/"]),
            ("logistica", "unidades", "Unidades", "/logistica/unidades/", ["/logistica/unidades/"]),
            ("logistica", "capturas", "Capturas", "/logistica/capturas/", ["/logistica/capturas/"]),
            ("mermas", "captura", "Captura merma", "/mermas/nuevo/", ["/mermas/nuevo/"]),
        ],
    },
    {
        "key": "capital_humano",
        "label": "Capital Humano",
        "items": [
            ("rrhh", "dashboard", "Indicadores", "/rrhh/indicadores/", ["/rrhh/indicadores/"]),
            ("rrhh", "organizacion", "Organización", "/rrhh/organizacion/", ["/rrhh/organizacion/"]),
            ("rrhh", "catalogos", "Catálogos", "/rrhh/catalogos/", ["/rrhh/catalogos/"]),
            ("rrhh", "empleados", "Empleados", "/rrhh/empleados/", ["/rrhh/empleados/"]),
            ("rrhh", "empleados", "Usuarios de sucursal", "/rrhh/usuarios-sucursal/", ["/rrhh/usuarios-sucursal/"]),
            ("rrhh", "empleados", "Gafetes", "/rrhh/gafetes/", ["/rrhh/gafetes/"]),
            ("rrhh", "cumpleanos", "Cumpleaños", "/rrhh/cumpleanos/", ["/rrhh/cumpleanos/"]),
            ("rrhh", "clima", "Clima laboral", "/rrhh/clima/", ["/rrhh/clima/"]),
            ("rrhh", "empleado_mes", "Empleado del mes", "/rrhh/empleado-del-mes/", ["/rrhh/empleado-del-mes/"]),
            ("rrhh", "permisos", "Permisos", "/rrhh/permisos/", ["/rrhh/permisos/"]),
            ("rrhh", "suspensiones", "Suspensiones", "/rrhh/suspensiones/", ["/rrhh/suspensiones/"]),
            ("rrhh", "incapacidades", "Incapacidades", "/rrhh/incapacidades/", ["/rrhh/incapacidades/"]),
            ("rrhh", "vacaciones", "Vacaciones", "/rrhh/vacaciones/", ["/rrhh/vacaciones/"]),
            ("rrhh", "horas_extra", "Horas extra", "/rrhh/horas-extra/", ["/rrhh/horas-extra/"]),
            ("rrhh", "asistencias", "Asistencias", "/rrhh/asistencias/", ["/rrhh/asistencias/"]),
            ("rrhh", "reporte_asistencia", "Reporte asistencia", "/rrhh/reporte-asistencia/", ["/rrhh/reporte-asistencia/"]),
            ("rrhh", "vacantes", "Vacantes", "/rrhh/vacantes/", ["/rrhh/vacantes/"]),
            ("rrhh", "prestamos", "Préstamos", "/rrhh/prestamos/", ["/rrhh/prestamos/"]),
            ("rrhh", "nomina", "Nómina", "/rrhh/nomina/", ["/rrhh/nomina/"]),
            ("rrhh", "prenomina", "Prenómina", "/rrhh/prenomina/", ["/rrhh/prenomina/"]),
            ("rrhh", "importar_checador", "Checador", "/rrhh/importar-checador/", ["/rrhh/importar-checador/"]),
            ("rrhh", "asignacion_sucursal", "Asignación sucursal", "/rrhh/asignacion-sucursal/", ["/rrhh/asignacion-sucursal/"]),
        ],
    },
    {
        "key": "administracion",
        "label": "Administración",
        "items": [
            (
                "compras",
                "departamentales",
                "Gestión de compras departamentales",
                "/compras/departamentales/",
                ["/compras/departamentales/"],
            ),
            ("activos", "dashboard", "Resumen de mantenimiento", "/activos/dashboard/", ["/activos/dashboard/"]),
            ("activos", "catalogo", "Equipos", "/activos/activos/", ["/activos/activos/"]),
            ("activos", "planes", "Mantenimiento preventivo", "/activos/planes/", ["/activos/planes/"]),
            ("activos", "ordenes", "Órdenes de mantenimiento", "/activos/ordenes/", ["/activos/ordenes/"]),
            ("activos", "reportes", "Reportes de servicio", "/activos/reportes/", ["/activos/reportes/"]),
            ("control", "discrepancias", "Control", "/control/discrepancias/", ["/control/discrepancias/"]),
            ("control", "captura_movil", "Captura móvil", "/control/captura-movil/", ["/control/captura-movil/"]),
            ("conciliacion", "bancaria", "Conciliación bancaria", "/conciliacion/bancaria/", ["/conciliacion/bancaria/"]),
            ("conciliacion", "fiscal", "SAT fiscal", "/sat/", ["/sat/"]),
            ("auditoria", "bitacora", "Bitácora", "/auditoria/", ["/auditoria/"]),
        ],
    },
    {
        "key": "sistema",
        "label": "Sistema",
        "items": [
            ("sistema", "usuarios", "Usuarios y accesos", "/usuarios-accesos/", ["/usuarios-accesos/"]),
            ("sistema", "orquestacion", "Orquestación", "/orquestacion/", ["/orquestacion/"]),
            ("sistema", "ia", "IA privada", "/ia-privada/", ["/ia-privada/"]),
            ("sistema", "integraciones", "Integraciones", "/integraciones/", ["/integraciones/"]),
            (
                "sistema",
                "horarios_especiales",
                "Horarios Especiales",
                "/horarios-especiales/",
                ["/horarios-especiales/"],
            ),
        ],
    },
]


def build_nav_groups(user, current_path: str) -> list[dict]:
    groups = []
    current_path = current_path or ""
    visible_groups = []
    best_match_len = 0
    es_revisor_seguimiento = can_review_seguimiento_global(user)
    rutas_panel_dg = {
        "minutas": "/seguimiento/panel/?tab=MINUTA",
        "proyectos": "/seguimiento/panel/?tab=PROYECTO",
        "compromisos": "/seguimiento/panel/?tab=COMPROMISO",
    }
    seguimiento_asignado = _seguimiento_asignado_submodules(user)
    empleado_actual = None
    tiene_equipo = False
    if user and user.is_authenticated and getattr(user, "pk", None):
        try:
            from rrhh.api_views import empleado_de_usuario

            empleado_actual = empleado_de_usuario(user)
        except Exception:
            empleado_actual = None
        if empleado_actual:
            from rrhh.views_equipo import empleados_equipo

            tiene_equipo = empleados_equipo(user).exists()
    for group in NAV_GROUPS:
        items = []
        for module, submodule, label, url, prefixes in group["items"]:
            if url == '/reportes/mano-obra-mensual/':
                from reportes.services_mano_obra_mensual import puede_revisar
                if not puede_revisar(user):
                    continue
            if module == "rrhh" and submodule == "empleado_mes":
                from rrhh.services_empleado_mes import puede_acceder

                if not puede_acceder(user):
                    continue
            if module == "rrhh" and submodule == "clima":
                from core.access import can_manage_rrhh

                if not can_manage_rrhh(user):
                    continue
            if module == "rrhh" and submodule == "cumpleanos":
                from rrhh.services_cumpleanos import puede_ver_cumpleanos

                if not puede_ver_cumpleanos(user):
                    continue
            if module == "rrhh" and submodule == "mi_equipo" and not tiene_equipo:
                continue
            tiene_acceso_personal = module == "seguimiento" and submodule in seguimiento_asignado
            if module == "rrhh" and submodule == "empleado_mes":
                tiene_acceso_personal = True
            if module == "rrhh" and submodule == "mi_equipo":
                tiene_acceso_personal = True
            if module == "rrhh" and submodule == "cumpleanos":
                tiene_acceso_personal = True
            from orquestacion.services.agent_pilot import can_use_read_agent
            tiene_acceso_agente = module == "sistema" and submodule == "ia" and can_use_read_agent(user)
            tiene_acceso_departamental = False
            if module == "compras" and submodule == "departamentales":
                from compras.access_departamentales import puede_gestionar_compras_departamentales

                tiene_acceso_departamental = puede_gestionar_compras_departamentales(user)
            if not (
                can_view_submodule(user, module, submodule)
                or tiene_acceso_personal
                or tiene_acceso_departamental
                or tiene_acceso_agente
            ):
                continue
            if es_revisor_seguimiento and module == "seguimiento" and submodule in rutas_panel_dg:
                url = rutas_panel_dg[submodule]
                prefixes = [url]
            match_len = max((len(prefix) for prefix in prefixes if current_path.startswith(prefix)), default=0)
            best_match_len = max(best_match_len, match_len)
            items.append(
                {
                    "label": label,
                    "url": url,
                    "active": False,
                    "_match_len": match_len,
                    "module": module,
                    "submodule": submodule,
                    "initial": label[:1],
                }
            )
        # Entradas con permiso propio (no dependen del acceso por módulo):
        # la captura de presupuesto la usan responsables de área que pueden
        # no tener el módulo de reportes; el tablero es de dirección.
        if group["key"] == "mi_trabajo" and user and user.is_authenticated:
            from reportes.views_presupuesto_real import _puede_subir_cedulas

            if _puede_subir_cedulas(user):
                url_cedula = "/reportes/presupuesto-real/cedula-imss/"
                match_len = len(url_cedula) if current_path.startswith(url_cedula) else 0
                best_match_len = max(best_match_len, match_len)
                items.append(
                    {
                        "label": "Cédulas IMSS",
                        "url": url_cedula,
                        "active": False,
                        "_match_len": match_len,
                        "module": "reportes",
                        "submodule": "cedula_imss",
                        "initial": "I",
                    }
                )
        if group["key"] == "mi_trabajo" and _puede_capturar_presupuesto(user):
            url_resumen = "/reportes/presupuesto-vs-real/"
            match_len = len(url_resumen) if current_path.startswith(url_resumen) else 0
            best_match_len = max(best_match_len, match_len)
            items.append(
                {
                    "label": "Resumen de presupuesto",
                    "url": url_resumen,
                    "active": False,
                    "_match_len": match_len,
                    "module": "reportes",
                    "submodule": "presupuesto_vs_real_personal",
                    "initial": "R",
                }
            )
            url_captura = "/reportes/presupuesto-real/captura/"
            match_len = len(url_captura) if current_path.startswith(url_captura) else 0
            best_match_len = max(best_match_len, match_len)
            items.append(
                {
                    "label": "Captura de presupuesto",
                    "url": url_captura,
                    "active": False,
                    "_match_len": match_len,
                    "module": "reportes",
                    "submodule": "presupuesto_real_captura",
                    "initial": "C",
                }
            )
        if group["key"] == "mi_trabajo" and user and user.is_authenticated:
            if _es_responsable_area_presupuesto(user):
                url_compras_dept = "/compras/departamentales/mis-solicitudes/"
                match_len = len("/compras/departamentales/") if current_path.startswith("/compras/departamentales/") else 0
                best_match_len = max(best_match_len, match_len)
                items.append(
                    {
                        "label": "Solicitudes de compra de mi área",
                        "url": url_compras_dept,
                        "active": False,
                        "_match_len": match_len,
                        "module": "compras",
                        "submodule": "departamentales_personal",
                        "initial": "C",
                    }
                )
            from reportes.views_presupuesto_catalogos import puede_ver_catalogos_presupuesto

            if puede_ver_catalogos_presupuesto(user):
                url_catalogos = "/reportes/presupuesto-real/catalogos/"
                match_len = len(url_catalogos) if current_path.startswith(url_catalogos) else 0
                best_match_len = max(best_match_len, match_len)
                items.append(
                    {
                        "label": "Catálogos de presupuesto",
                        "url": url_catalogos,
                        "active": False,
                        "_match_len": match_len,
                        "module": "reportes",
                        "submodule": "presupuesto_catalogos",
                        "initial": "T",
                    }
                )
        if group["key"] == "direccion" and user and user.is_authenticated and can_view_reportes(user):
            url_tablero = "/reportes/presupuesto-vs-real/"
            if not _tiene_areas_presupuesto(user):
                match_len = len(url_tablero) if current_path.startswith(url_tablero) else 0
                best_match_len = max(best_match_len, match_len)
                items.append(
                    {
                        "label": "Presupuesto vs Real",
                        "url": url_tablero,
                        "active": False,
                        "_match_len": match_len,
                        "module": "reportes",
                        "submodule": "presupuesto_vs_real",
                        "initial": "P",
                    }
                )
            url_estado = "/reportes/estado-resultados/"
            match_len = len(url_estado) if current_path.startswith(url_estado) else 0
            best_match_len = max(best_match_len, match_len)
            items.append(
                {
                    "label": "Estado de resultados",
                    "url": url_estado,
                    "active": False,
                    "_match_len": match_len,
                    "module": "reportes",
                    "submodule": "estado_resultados",
                    "initial": "E",
                }
            )
        if items:
            group_url = group.get("url")
            if es_revisor_seguimiento and group["key"] == "mi_trabajo":
                group_url = "/seguimiento/panel/"
            group_active = bool(
                group_url
                and current_path.rstrip("/") == group_url.rstrip("/")
            )
            visible_groups.append(
                {
                    "key": group["key"],
                    "label": group["label"],
                    "url": group_url,
                    "items": items,
                    "active": group_active,
                }
            )
    if user and user.is_authenticated:
        try:
            from core.notificaciones_bandeja import contar_grupos_pendientes

            notificaciones_pendientes = contar_grupos_pendientes(user)
        except Exception:
            notificaciones_pendientes = 0
        match_len = len("/notificaciones/") if current_path.startswith("/notificaciones/") else 0
        best_match_len = max(best_match_len, match_len)
        mi_trabajo = next((group for group in visible_groups if group["key"] == "mi_trabajo"), None)
        if mi_trabajo is None:
            mi_trabajo = {"key": "mi_trabajo", "label": "Mi trabajo", "items": [], "active": False}
            visible_groups.insert(0, mi_trabajo)
        mi_trabajo["badge_count"] = notificaciones_pendientes
        mi_trabajo["items"].insert(
            0,
            {
                "label": "Notificaciones",
                "url": "/notificaciones/",
                "active": False,
                "_match_len": match_len,
                "module": "core",
                "submodule": "notificaciones",
                "initial": "N",
                "badge_count": notificaciones_pendientes,
            },
        )
        if empleado_actual:
            match_len = len("/rrhh/app/") if current_path.startswith("/rrhh/app/") else 0
            best_match_len = max(best_match_len, match_len)
            mi_trabajo["items"].append(
                {
                    "label": "Mis solicitudes",
                    "url": "/rrhh/app/",
                    "active": False,
                    "_match_len": match_len,
                    "module": "rrhh",
                    "submodule": "autoservicio",
                    "initial": "S",
                }
            )
        try:
            from rrhh.services_vacantes import can_solicitar_vacantes

            puede_solicitar_vacantes = can_solicitar_vacantes(user)
        except Exception:
            puede_solicitar_vacantes = False
        if puede_solicitar_vacantes:
            match_len = len("/rrhh/vacantes/") if current_path.startswith("/rrhh/vacantes/") else 0
            best_match_len = max(best_match_len, match_len)
            mi_trabajo["items"].append(
                {
                    "label": "Solicitar vacante",
                    "url": "/rrhh/vacantes/nueva/",
                    "active": False,
                    "_match_len": match_len,
                    "module": "rrhh",
                    "submodule": "vacantes",
                    "initial": "V",
                }
            )
        try:
            from rrhh.models import Prestamo
            from rrhh.services_prestamos import prestamos_jefe_q

            tiene_prestamos_por_autorizar = (tiene_equipo and empleado_actual.activo) or Prestamo.objects.filter(
                prestamos_jefe_q(user),
                estado=Prestamo.ESTADO_SOLICITADO,
            ).exists()
        except Exception:
            tiene_prestamos_por_autorizar = False
        if tiene_prestamos_por_autorizar:
            match_len = len("/rrhh/prestamos/") if current_path.startswith("/rrhh/prestamos/") else 0
            best_match_len = max(best_match_len, match_len)
            mi_trabajo["items"].append(
                {
                    "label": "Préstamos",
                    "url": "/rrhh/prestamos/",
                    "active": False,
                    "_match_len": match_len,
                    "module": "rrhh",
                    "submodule": "prestamos",
                    "initial": "P",
                }
            )
        try:
            from rrhh.services_vacantes import vacantes_por_autorizar_count

            vacantes_por_autorizar = vacantes_por_autorizar_count(user)
        except Exception:
            vacantes_por_autorizar = 0
        if vacantes_por_autorizar:
            match_len = len("/rrhh/vacantes/") if current_path.startswith("/rrhh/vacantes/") else 0
            best_match_len = max(best_match_len, match_len)
            mi_trabajo["items"].append(
                {
                    "label": "Vacantes por autorizar",
                    "url": "/rrhh/vacantes/",
                    "active": False,
                    "_match_len": match_len,
                    "module": "rrhh",
                    "submodule": "vacantes",
                    "initial": "V",
                    "badge_count": vacantes_por_autorizar,
                }
            )
        try:
            from rrhh.models import SolicitudVacaciones
            from rrhh.services_vacaciones import vacaciones_jefe_q

            vacaciones_por_autorizar = SolicitudVacaciones.objects.filter(
                vacaciones_jefe_q(user),
                estado=SolicitudVacaciones.ESTADO_SOLICITADA,
            ).count()
        except Exception:
            vacaciones_por_autorizar = 0
        if vacaciones_por_autorizar:
            match_len = len("/rrhh/vacaciones/") if current_path.startswith("/rrhh/vacaciones/") else 0
            best_match_len = max(best_match_len, match_len)
            mi_trabajo["items"].append(
                {
                    "label": "Vacaciones por autorizar",
                    "url": "/rrhh/vacaciones/",
                    "active": False,
                    "_match_len": match_len,
                    "module": "rrhh",
                    "submodule": "vacaciones",
                    "initial": "V",
                    "badge_count": vacaciones_por_autorizar,
                }
            )
        tiene_equipo_permisos = tiene_equipo and not can_view_rrhh(user)
        if ((user.is_superuser or has_any_role(user, ROLE_DG)) and can_view_rrhh(user)) or tiene_equipo_permisos:
            match_len = len("/rrhh/permisos/") if current_path.startswith("/rrhh/permisos/") else 0
            best_match_len = max(best_match_len, match_len)
            mi_trabajo["items"].append(
                {
                    "label": "Permisos de mi equipo" if tiene_equipo_permisos else "Permisos por autorizar",
                    "url": "/rrhh/permisos/",
                    "active": False,
                    "_match_len": match_len,
                    "module": "rrhh",
                    "submodule": "permisos",
                    "initial": "P",
                }
            )
        try:
            from rrhh.models import HoraExtra

            horas_extra_qs = HoraExtra.objects.filter(estado=HoraExtra.ESTADO_PENDIENTE)
            if not user.is_superuser:
                horas_extra_qs = horas_extra_qs.filter(jefe_directo=user)
            horas_extra_por_autorizar = horas_extra_qs.count()
        except Exception:
            horas_extra_por_autorizar = 0
        if horas_extra_por_autorizar:
            match_len = len("/rrhh/horas-extra/") if current_path.startswith("/rrhh/horas-extra/") else 0
            best_match_len = max(best_match_len, match_len)
            mi_trabajo["items"].append(
                {
                    "label": "Horas extra por autorizar",
                    "url": "/rrhh/horas-extra/",
                    "active": False,
                    "_match_len": match_len,
                    "module": "rrhh",
                    "submodule": "horas_extra",
                    "initial": "H",
                    "badge_count": horas_extra_por_autorizar,
                }
            )
        if can_review_seguimiento_global(user):
            match_len = len("/seguimiento/panel/") if current_path.startswith("/seguimiento/panel/") else 0
            best_match_len = max(best_match_len, match_len)
            mi_trabajo["items"].append(
                {
                    "label": "Panel de acuerdos",
                    "url": "/seguimiento/panel/",
                    "active": False,
                    "_match_len": match_len,
                    "module": "seguimiento",
                    "submodule": "panel_dg",
                    "initial": "P",
                }
            )
    for group in visible_groups:
        if group['key'] == 'direccion':
            _secciones_rentabilidad(group['items'], current_path)
            best_match_len = max(best_match_len, max((item['_match_len'] for item in group['items']), default=0))
    for group in visible_groups:
        active_group = False
        for item in group["items"]:
            item["active"] = bool(best_match_len and item.pop("_match_len") == best_match_len)
            active_group = active_group or item["active"]
        group["active"] = group["active"] or active_group
        group['active_sections'] = next((item['children'] for item in group['items']
            if item['active'] and item.get('children')), [])
        groups.append(group)
    return groups
