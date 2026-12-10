from pathlib import Path

from django.contrib import admin
from django.conf import settings
from django.urls import path, include, re_path
from django.views.static import serve as static_serve
from django.views.generic import RedirectView
from rrhh.views_gafetes import verificar_gafete
from core import shortcut_views
from core import views as core_views
from core.private_operational_media import serve_private_maintenance_media
from core import superuser_preview
from orquestacion import chat_views as ai_chat_views
from rentabilidad import views_rentabilidad, views_escenarios, views_historial, views_referencia_presupuesto, views_cierre_nativo


admin.site.site_url = "/dashboard/"

urlpatterns = [
    path("admin/", admin.site.urls),
    path("gafetes/<uuid:token>/", verificar_gafete, name="verificar_gafete"),
    path("health/", core_views.health_check, name="health"),
    path("favicon.ico", RedirectView.as_view(url="/static/favicon.ico", permanent=False)),
    path("apple-touch-icon.png", RedirectView.as_view(url="/static/apple-touch-icon.png", permanent=False)),
    path(
        "apple-touch-icon-precomposed.png",
        RedirectView.as_view(url="/static/apple-touch-icon-precomposed.png", permanent=False),
    ),
    path("erp-sw.js", static_serve, {"document_root": Path(settings.BASE_DIR) / "static", "path": "erp-sw.js"}),
    path("login/", core_views.login_view, name="login"),
    path("logout/", core_views.logout_view, name="logout"),
    path("notificaciones/", core_views.notificaciones_view, name="notificaciones"),
    path("notificaciones/<int:pk>/leer/", core_views.notificacion_leer_view, name="notificacion_leer"),
    path("notificaciones/marcar-todas/", core_views.notificaciones_marcar_todas_view, name="notificaciones_marcar_todas"),
    path("auditoria/", core_views.audit_log_view, name="audit_log"),
    path(
        "superusuario/ver-como/opciones/",
        superuser_preview.preview_options,
        name="superuser_preview_options",
    ),
    path(
        "superusuario/ver-como/iniciar/",
        superuser_preview.preview_start,
        name="superuser_preview_start",
    ),
    path(
        "superusuario/ver-como/salir/",
        superuser_preview.preview_stop,
        name="superuser_preview_stop",
    ),
    path("ia-privada/", ai_chat_views.chat_home, name="ai_private_hub"),
    path("ia-privada/api/conversations/", ai_chat_views.conversations_api, name="ai_private_conversations_api"),
    path('ia-privada/api/conversations/<uuid:conversation_id>/messages/<uuid:message_id>/audio/',
         ai_chat_views.message_audio_api, name='ai_private_message_audio_api'),
    path("ia-privada/api/conversations/new/", ai_chat_views.create_conversation_api, name="ai_private_conversation_create_api"),
    path('ia-privada/api/conversations/<uuid:conversation_id>/messages/<uuid:message_id>/images/<uuid:image_id>/',
         ai_chat_views.message_image_api, name='ai_private_message_image_api'),
    path(
        "ia-privada/api/conversations/<uuid:conversation_id>/",
        ai_chat_views.conversation_detail_api,
        name="ai_private_conversation_detail_api",
    ),
    path(
        "ia-privada/api/conversations/<uuid:conversation_id>/stream/",
        ai_chat_views.stream_message_api,
        name="ai_private_message_stream_api",
    ),
    path("usuarios-accesos/", core_views.users_access_view, name="users_access"),
    path("ui-system/", core_views.ui_system_preview_view, name="ui_system_preview"),
    path(
        "usuarios-accesos/<int:user_id>/permisos/",
        core_views.usuario_permisos_update,
        name="usuario_permisos_update",
    ),

    path("", core_views.home_redirect, name="home"),
    path("dashboard/", core_views.dashboard, name="dashboard"),
    path(
        "bp/",
        shortcut_views.shortcut_bonos_produccion,
        name="shortcut-bonos-produccion-app",
    ),
    path(
        "bv/",
        shortcut_views.shortcut_bonos_ventas,
        name="shortcut-bonos-ventas-app",
    ),
    path("plan-produccion/", RedirectView.as_view(url="/recetas/plan-produccion/", permanent=False)),
    path("maestros/", include(("maestros.urls", "maestros"), namespace="maestros")),
    path("recetas/", include(("recetas.urls", "recetas"), namespace="recetas")),
    path("proyecciones/", include(("proyecciones.urls", "proyecciones"), namespace="proyecciones")),
    path("compras/", include(("compras.urls", "compras"), namespace="compras")),
    path("inventario/", include(("inventario.urls", "inventario"), namespace="inventario")),
    path("activos/", include(("activos.urls", "activos"), namespace="activos")),
    path("control/", include(("control.urls", "control"), namespace="control")),
    path("crm/", include(("crm.urls", "crm"), namespace="crm")),
    path("ventas/", include(("ventas.urls", "ventas"), namespace="ventas")),
    path("visitas-sucursal/", include(("visitas_sucursal.urls", "visitas_sucursal"), namespace="visitas_sucursal")),
    path("rrhh/", include(("rrhh.urls", "rrhh"), namespace="rrhh")),
    path("bonos-produccion/", RedirectView.as_view(url="/bonos-produccion/dashboard/", permanent=False)),
    path("bonos-produccion/", include(("bonos_produccion.urls", "bonos_produccion"), namespace="bonos_produccion")),
    path("bonos-ventas/", RedirectView.as_view(url="/bonos-ventas/dashboard/", permanent=False)),
    path("bonos-ventas/", include(("bonos_ventas.urls", "bonos_ventas"), namespace="bonos_ventas")),
    path("app/", include(("operacion.urls", "operacion"), namespace="operacion")),
    path("logistica/", include(("logistica.urls", "logistica"), namespace="logistica")),
    path("fallas/", include(("fallas.urls", "fallas"), namespace="fallas")),
    path("merma/", RedirectView.as_view(url="/mermas/", permanent=False, query_string=True)),
    path("merma/<path:path>", RedirectView.as_view(url="/mermas/%(path)s", permanent=False, query_string=True)),
    path("mermas/", include(("mermas.urls", "mermas"), namespace="mermas")),
    path("mantenimiento/", include(("mantenimiento.urls", "mantenimiento"), namespace="mantenimiento")),
    path("seguimiento/", include(("seguimiento.urls", "seguimiento"), namespace="seguimiento")),
    path("conciliacion/", include(("conciliacion.urls", "conciliacion"), namespace="conciliacion")),
    path("sat/", include(("sat_client.urls", "sat_client"), namespace="sat_client")),
    path("reportes/", include(("reportes.urls", "reportes"), namespace="reportes")),
    path("inversiones/", include(("reportes.urls_inversiones", "inversiones"), namespace="inversiones")),
    path("integraciones/", include(("integraciones.urls", "integraciones"), namespace="integraciones")),
    path(
        "horarios-especiales/",
        include(("horarios_especiales.urls", "horarios_especiales"), namespace="horarios_especiales"),
    ),
    path("orquestacion/", include(("orquestacion.urls", "orquestacion"), namespace="orquestacion")),
    path("rentabilidad/", views_rentabilidad.dashboard_rentabilidad, name="rentabilidad_dashboard"),
    path(
        "rentabilidad/reporte-mensual/",
        views_rentabilidad.reporte_mensual,
        name="rentabilidad_reporte_mensual",
    ),
    path("rentabilidad/escenarios/", views_historial.historial, name="rentabilidad_historial"),
    path("rentabilidad/escenarios/guardar/", views_historial.guardar, name="rentabilidad_guardar_escenario"),
    path("rentabilidad/escenarios/<int:pk>/", views_historial.detalle, name="rentabilidad_escenario"),
    path("rentabilidad/escenarios/<int:pk>/actos/", views_historial.acto, name="rentabilidad_acto_escenario"),
    path("rentabilidad/escenarios/<int:pk>/seguimiento/", views_historial.seguimiento_actual, name="rentabilidad_seguimiento_escenario"),
    path("rentabilidad/cierre/", views_cierre_nativo.cierre_nativo, name="rentabilidad_cierre_nativo"),
    path("rentabilidad/planeacion/", views_cierre_nativo.cierre_nativo, {"planeacion": True}, name="rentabilidad_planeacion_integral"),
    path("rentabilidad/gestion-precios/", views_escenarios.gestion_precios, name="rentabilidad_gestion_precios"),
    path("rentabilidad/gestion-precios/referencia-presupuesto/", views_referencia_presupuesto.referencia_presupuesto, name="rentabilidad_referencia_presupuesto"),
    path("rentabilidad/<int:pk>/", views_rentabilidad.detalle_sucursal, name="rentabilidad_detalle"),
    path(
        "rentabilidad/<int:pk>/analizar/",
        views_rentabilidad.analizar_con_ia,
        name="rentabilidad_analizar",
    ),
    path("rentabilidad/analizar-todas/", views_rentabilidad.analizar_todas, name="rentabilidad_analizar_todas"),
    path("consejo-ia/", include(("consejo_ia.urls", "consejo_ia"), namespace="consejo_ia")),
    path("api/", include("api.urls")),
    path("api/bonos-produccion/", include("bonos_produccion.urls")),
    path("api/bonos-ventas/", include("bonos_ventas.urls")),
    path("api/fallas/", include(("fallas.urls", "fallas_api"), namespace="fallas_api")),
    path("api/mantenimiento/", include(("mantenimiento.api_urls", "mantenimiento_api"), namespace="mantenimiento_api")),
    path("api/mantenimiento/v2/", include(("mantenimiento.api_v2_urls", "mantenimiento_api_v2"), namespace="mantenimiento_api_v2")),
    path("api/pos-bridge/", include(("pos_bridge.api.urls", "pos_bridge_api"), namespace="pos_bridge_api")),
]

urlpatterns += [
    re_path(r"^media/(?P<path>.*)$", serve_private_maintenance_media),
]
