from . import views_empleado_mes
from django.urls import include, path
from rest_framework.routers import DefaultRouter

from . import (
    api_receptor,
    api_views,
    views,
    views_equipo,
    views_gafetes,
    views_jornadas,
    views_cumpleanos,
    views_clima,
    views_clima_resultados,
    views_clima_meta,
    views_asistencia,
    views_documentos,
    views_incapacidades,
    views_prestamos,
    views_prenomina,
    views_suspensiones,
    views_vacantes,
)
from .views_html import asignacion_sucursal_view, asignacion_sucursales_api, asignacion_produccion_api, usuarios_sucursal_view, usuarios_sucursal_update, usuario_inventarios

app_name = "rrhh"

router = DefaultRouter()
router.register(r"api/asistencias", api_views.AsistenciaViewSet, basename="asistencia")
router.register(r"api/horas-extra", api_views.HoraExtraViewSet, basename="hora-extra")
router.register(r"api/permisos", api_views.PermisoSalidaViewSet, basename="permiso")
router.register(r"api/vacaciones", api_views.SolicitudVacacionesViewSet, basename="vacaciones")
router.register(r"api/prestamos", api_views.PrestamoViewSet, basename="prestamo")

urlpatterns = [
    path("empleado-del-mes/", views_empleado_mes.periodos, name="empleado_mes"),
    path("empleado-del-mes/<int:pk>/", views_empleado_mes.detalle, name="empleado_mes_detalle"),
    path("empleado-del-mes/evaluacion/<int:pk>/", views_empleado_mes.evaluacion, name="empleado_mes_evaluacion"),
    path("mi-equipo/", views_equipo.mi_equipo, name="mi_equipo"),
    path("mi-equipo/permisos/<int:pk>/imprimir/", views_equipo.permiso_equipo_imprimir, name="permiso_equipo_imprimir"),
    path("clima/", views_clima.campanas_clima, name="clima_campanas"),
    path("clima/meta/estados/", views_clima_meta.estados_meta_clima, name="clima_meta_estados"),
    path("clima/<int:pk>/", views_clima.detalle_clima, name="clima_detalle"),
    path("clima/<int:pk>/resultados.pdf", views_clima_resultados.reporte_clima_pdf, name="clima_resultados_pdf"),
    path("clima/<int:pk>/accion/", views_clima.accion_clima, name="clima_accion"),
    path("clima/<int:pk>/participante/<int:participante_id>/acceso/", views_clima.acceso_individual_clima, name="clima_acceso_individual"),
    path("clima/acceso/<str:token>/", views_clima.acceso_publico_clima, name="clima_acceso_publico"),
    path("", views.empleados, name="home"),
    path("api/me/", api_views.capital_humano_me, name="capital_humano_me"),
    path("api/mi-perfil/", api_views.mi_perfil, name="rrhh_mi_perfil"),
    path("api/asistencia-hik/", api_receptor.receptor_asistencia_hik, name="rrhh_receptor_hik"),
    path("api/asistencia-hik/v2/", api_receptor.receptor_asistencia_hik_v2, name="rrhh_receptor_hik_v2"),
    path("api/asistencia-hik/v2/health/", api_receptor.receptor_salud_hik_v2, name="rrhh_receptor_hik_v2_health"),
    path("", include(router.urls)),
    path("empleados/", views.empleados, name="empleados"),
    path("empleados/horarios/", views_jornadas.horarios, name="horarios"),
    path("empleados/horarios/<int:pk>/", views_jornadas.editar_horario, name="editar_horario"),
    path("gafetes/", views_gafetes.gafetes, name="gafetes"),
    path("gafetes/descargar/", views_gafetes.descargar_gafetes, name="gafetes_descargar"),
    path("gafetes/<int:pk>/qr/", views_gafetes.descargar_qr, name="gafete_qr"),
    path("gafetes/<int:pk>/accion/", views_gafetes.accion_gafete, name="gafete_accion"),
    path("cumpleanos/", views_cumpleanos.calendario_cumpleanos, name="rrhh_cumpleanos"),
    path("cumpleanos/guardar/", views_cumpleanos.guardar_cumpleanos, name="rrhh_cumpleanos_guardar"),
    path("asignacion-sucursal/", asignacion_sucursal_view, name="rrhh_asignacion_sucursal"),
    path("api/asignacion-sucursales/", asignacion_sucursales_api, name="rrhh_asignacion_sucursales_api"),
    path("api/asignacion-produccion/", asignacion_produccion_api, name="rrhh_asignacion_produccion_api"),
    path("usuarios-sucursal/", usuarios_sucursal_view, name="rrhh_usuarios_sucursal"),
    path("usuarios-sucursal/<int:user_id>/inventarios/", usuario_inventarios, name="usuario_inventarios"),
    path("api/usuarios-sucursal/actualizar/", usuarios_sucursal_update, name="rrhh_usuarios_sucursal_update"),
    path("nomina/", views.nomina, name="nomina"),
    path("nomina/soportes/<int:pk>/descargar/", views.nomina_soporte_descargar, name="nomina_soporte_descargar"),
    path("nomina/<int:pk>/", views.nomina_detail, name="nomina_detail"),
    path("nomina/<int:pk>/estatus/<str:estatus>/", views.nomina_status, name="nomina_status"),
    path("prenomina/", views_prenomina.prenomina, name="prenomina"),
    path("prenomina/<int:pk>/", views_prenomina.prenomina_detail, name="prenomina_detail"),
    path("prenomina/<int:pk>/empleado/<int:empleado_id>/", views_prenomina.prenomina_persona, name="prenomina_persona"),
    path(
        "prenomina/<int:pk>/empleado/<int:empleado_id>/ajuste/",
        views_prenomina.prenomina_ajuste_crear,
        name="prenomina_ajuste_crear",
    ),
    path(
        "prenomina/<int:pk>/ajuste/<int:ajuste_id>/aprobar/",
        views_prenomina.prenomina_ajuste_aprobar,
        name="prenomina_ajuste_aprobar",
    ),
    path(
        "prenomina/<int:pk>/ajuste/<int:ajuste_id>/rechazar/",
        views_prenomina.prenomina_ajuste_rechazar,
        name="prenomina_ajuste_rechazar",
    ),
    path("prenomina/<int:pk>/export/revision/", views_prenomina.prenomina_export_revision, name="prenomina_export_revision"),
    path("prenomina/<int:pk>/export/contpaqi/", views_prenomina.prenomina_export_contpaqi, name="prenomina_export_contpaqi"),
    path("app/", views.pwa_capital_humano, name="rrhh_pwa"),
    path("app/permisos/", views.pwa_permisos, name="rrhh_pwa_permisos"),
    path("app/vacaciones/", views.pwa_vacaciones, name="rrhh_pwa_vacaciones"),
    path("app/horas-extra/", views.pwa_horas_extra, name="rrhh_pwa_he"),
    path("app/prestamos/", views.pwa_prestamos, name="rrhh_pwa_prestamos"),
    path("dashboard/", views.dashboard_ch, name="rrhh_dashboard"),
    path("indicadores/", views.indicadores_ch, name="rrhh_indicadores"),
    path("organizacion/", views.organizacion_ch, name="rrhh_organizacion"),
    path("catalogos/", views.catalogos_ch, name="rrhh_catalogos"),
    path("vacantes/", views_vacantes.vacantes_lista, name="rrhh_vacantes"),
    path("vacantes/nueva/", views_vacantes.vacante_nueva, name="rrhh_vacante_nueva"),
    path("vacantes/<int:pk>/", views_vacantes.vacante_detalle, name="rrhh_vacante_detalle"),
    path("vacantes/<int:pk>/accion/", views_vacantes.vacante_accion, name="rrhh_vacante_accion"),
    path("empleados/<int:empleado_pk>/documentos/", views_documentos.empleado_documentos, name="rrhh_empleado_documentos"),
    path("empleados/<int:empleado_pk>/documentos/<int:doc_pk>/eliminar/", views_documentos.empleado_documento_eliminar, name="rrhh_documento_eliminar"),
    path("asistencias/", views.asistencias_view, name="rrhh_asistencias"),
    path("asistencias/ajustar/", views_asistencia.ajustar_asistencia, name="rrhh_asistencias_ajustar"),
    path("asistencias/monitor/", views_asistencia.monitor_sincronizacion, name="rrhh_monitor_sync"),
    path("reporte-asistencia/", views_asistencia.reporte_asistencia, name="rrhh_reporte_asistencia"),
    path(
        "reporte-asistencia/incidencia/<int:incidencia_id>/editar/",
        views_asistencia.editar_incidencia,
        name="rrhh_incidencia_editar",
    ),
    path("importar-checador/", views.importar_checador, name="rrhh_importar"),
    path("horas-extra/", views.horas_extra_list, name="rrhh_he_list"),
    path("permisos/", views.permisos_list, name="rrhh_permisos_list"),
    path("suspensiones/", views_suspensiones.rrhh_suspensiones, name="rrhh_suspensiones"),
    path("suspensiones/crear/", views_suspensiones.crear_suspension, name="rrhh_suspension_crear"),
    path(
        "suspensiones/<int:suspension_id>/cancelar/",
        views_suspensiones.cancelar_suspension,
        name="rrhh_suspension_cancelar",
    ),
    path("incapacidades/", views_incapacidades.rrhh_incapacidades, name="rrhh_incapacidades"),
    path("incapacidades/crear/", views_incapacidades.crear_incapacidad, name="rrhh_incapacidad_crear"),
    path(
        "incapacidades/<int:incapacidad_id>/cancelar/",
        views_incapacidades.cancelar_incapacidad,
        name="rrhh_incapacidad_cancelar",
    ),
    path(
        "incapacidades/<int:incapacidad_id>/editar/",
        views_incapacidades.editar_incapacidad,
        name="rrhh_incapacidad_editar",
    ),
    path(
        "incapacidades/<int:incapacidad_id>/eliminar/",
        views_incapacidades.eliminar_incapacidad,
        name="rrhh_incapacidad_eliminar",
    ),
    path("vacaciones/", views.vacaciones_list, name="rrhh_vacaciones_list"),
    path("reglamento-interno/", views.reglamento_interno, name="rrhh_reglamento_interno"),
    path("prestamos/", views_prestamos.prestamos_lista, name="rrhh_prestamos_lista"),
    path("prestamos/nuevo/", views_prestamos.prestamo_nuevo, name="rrhh_prestamo_nuevo"),
    path("prestamos/<int:pk>/", views_prestamos.prestamo_detalle, name="rrhh_prestamo_detalle"),
    path("prestamos/<int:pk>/imprimir/", views_prestamos.prestamo_imprimir, name="rrhh_prestamo_imprimir"),
    path("prestamos/<int:pk>/auth-jefe/", views_prestamos.prestamo_autorizar_jefe, name="rrhh_prestamo_auth_jefe"),
    path("prestamos/<int:pk>/auth-dg/", views_prestamos.prestamo_autorizar_dg, name="rrhh_prestamo_auth_dg"),
    path("prestamos/cuota/<int:cuota_pk>/cobro/", views_prestamos.prestamo_cobro_manual, name="rrhh_prestamo_cobro"),
    path("prestamos/importar-contpaq/", views_prestamos.importar_contpaq, name="rrhh_importar_contpaq"),
    path("prestamos/quincena/", views_prestamos.quincena_cobros, name="rrhh_quincena_cobros"),
]

# Solo las acciones de captura, corrección y resolución; sin borrado de registros.
for recurso, vista, aprobar in [
    ("permisos", views_equipo.PermisosMiEquipoViewSet, "preautorizar"),
    ("horas-extra", views_equipo.HorasExtraMiEquipoViewSet, "autorizar"),
]:
    urlpatterns.append(path(f"api/mi-equipo/{recurso}/", vista.as_view({"get": "list", "post": "create"})))
    for accion in ("editar", aprobar, "rechazar"):
        urlpatterns.append(path(f"api/mi-equipo/{recurso}/<int:pk>/{accion}/", vista.as_view({"post": accion})))
