from core.access import (
    _get_role_label,
    can_capture_piso,
    can_manage_orquestacion,
    can_manage_rentabilidad,
    can_view_audit,
    can_view_activos,
    can_view_control,
    can_manage_users,
    can_view_orquestacion,
    can_manage_crm,
    can_manage_compras,
    can_manage_inventario,
    can_manage_logistica,
    can_manage_rrhh,
    can_view_crm,
    can_view_compras,
    can_view_inventario,
    can_view_logistica,
    can_view_maestros,
    can_view_recetas,
    can_view_rrhh,
    can_view_reportes,
    can_view_rentabilidad,
    can_view_sistema,
    can_view_ventas,
    can_view_ventas_eventos,
    can_manage_ventas_eventos,
    can_view_module,
    is_repartidor_only,
    is_branch_capture_only,
)
from core.navigation import build_nav_groups


def ui_access(request):
    user = getattr(request, "user", None)
    current_path = request.get_full_path() if hasattr(request, "get_full_path") else getattr(request, "path", "")
    contexto_financiero = getattr(request, 'contexto_rentabilidad', None)
    if contexto_financiero:
        from urllib.parse import parse_qs, urlencode, urlsplit
        parsed = urlsplit(current_path)
        current_path = parsed.path+'?'+urlencode({
            **{key: values[-1] for key, values in parse_qs(parsed.query).items()}, **contexto_financiero})
    can_view_fallas = can_view_module(user, "fallas")
    can_view_mermas = can_view_module(user, "mermas")
    preview_actor = getattr(request, "preview_actor", None)
    preview_target = getattr(request, "preview_target", None)
    real_actor = preview_actor or user
    nav_groups = build_nav_groups(user, current_path)
    return {
        "ui_access": {
            "can_view_maestros": can_view_maestros(user),
            "can_view_recetas": can_view_recetas(user),
            "can_view_compras": can_view_compras(user),
            "can_manage_compras": can_manage_compras(user),
            "can_view_inventario": can_view_inventario(user),
            "can_manage_inventario": can_manage_inventario(user),
            "can_view_activos": can_view_activos(user),
            "can_view_control": can_view_control(user),
            "can_view_sistema": can_view_sistema(user),
            "can_view_reportes": can_view_reportes(user),
            "can_view_rentabilidad": can_view_rentabilidad(user),
            "can_manage_rentabilidad": can_manage_rentabilidad(user),
            "can_view_audit": can_view_audit(user),
            "can_view_orquestacion": can_view_orquestacion(user),
            "can_manage_orquestacion": can_manage_orquestacion(user),
            "can_manage_users": can_manage_users(user),
            "can_view_crm": can_view_crm(user),
            "can_manage_crm": can_manage_crm(user),
            "can_view_logistica": can_view_logistica(user),
            "can_manage_logistica": can_manage_logistica(user),
            "can_view_rrhh": can_view_rrhh(user),
            "can_manage_rrhh": can_manage_rrhh(user),
            "can_capture_piso": can_capture_piso(user),
            "can_view_ventas": can_view_ventas(user),
            "can_view_ventas_eventos": can_view_ventas_eventos(user),
            "can_manage_ventas_eventos": can_manage_ventas_eventos(user),
            "can_view_fallas": can_view_fallas,
            "can_view_mermas": can_view_mermas,
            "branch_capture_only": is_branch_capture_only(user),
            "repartidor_only": is_repartidor_only(user),
            "role_label": _get_role_label(user),
        },
        "ui_nav_groups": nav_groups,
        "ui_financial_navigation": any(group.get('active_sections') for group in nav_groups),
        "ui_preview": {
            "active": bool(getattr(request, "preview_active", False)),
            "can_start": bool(
                real_actor
                and real_actor.is_authenticated
                and real_actor.is_active
                and real_actor.is_superuser
            ),
            "actor": real_actor,
            "target": preview_target,
        },
    }
