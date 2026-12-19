from django.urls import path

from . import views
from . import views_reconciliation_agent
from . import views_documentary_audit
from . import investment_views
from . import views_inventory_traceability
from . import views_mano_obra_area
from . import views_mano_obra_mensual
from . import views_presupuesto_real
from . import views_presupuesto_catalogos
from . import views_planeacion_personal
from .views_produccion import ProducidoVsVendidoMermaView

app_name = "reportes"

urlpatterns = [
    path("conciliacion-insumos/", views_reconciliation_agent.dashboard, name="conciliacion_insumos"),
    path("auditoria-compras-produccion/", views_documentary_audit.dashboard, name="auditoria_documental"),
    path("auditoria-compras-produccion/<int:snapshot_id>/revision/", views_documentary_audit.review, name="auditoria_documental_revision"),
    path('mano-obra-mensual/', views_mano_obra_mensual.mensual, name='mano_obra_mensual'),
    path(
        "auditoria-inventario/",
        views_inventory_traceability.dashboard,
        name="inventory_audit",
    ),
    path(
        "auditoria-inventario/casos/<int:pk>/",
        views_inventory_traceability.case_detail,
        name="inventory_audit_case",
    ),
    path(
        "auditoria-inventario/casos/<int:pk>/explicar/",
        views_inventory_traceability.explain_case,
        name="inventory_audit_explain",
    ),
    path(
        "auditoria-inventario/casos/<int:pk>/aprobar/",
        views_inventory_traceability.approve_case,
        name="inventory_audit_approve",
    ),
    path(
        "auditoria-inventario/casos/<int:pk>/rechazar/",
        views_inventory_traceability.reject_case,
        name="inventory_audit_reject",
    ),
    path(
        "auditoria-inventario/casos/<int:pk>/evidencias/<int:event_id>/",
        views_inventory_traceability.download_evidence,
        name="inventory_audit_evidence",
    ),
    path("planeacion-personal/", views_planeacion_personal.planeacion_personal, name="planeacion_personal"),
    path("", views.consumo, name="home"),
    path(
        "mano-obra-area/clasificacion/",
        views_mano_obra_area.clasificacion_area_produccion,
        name="mano_obra_area_clasificacion",
    ),
    path(
        "mano-obra-area/reporte/",
        views_mano_obra_area.reporte_costo_diario_area,
        name="mano_obra_area_reporte",
    ),
    path("produccion-automatica/", views.production_orders, name="production_orders"),
    path("ventas/", views.ventas, name="ventas"),
    path("cierre-operativo/", views.cierre_operativo, name="cierre_operativo"),
    path("reporte-diario/", views.reporte_diario, name="reporte_diario"),
    path("cierre-producto/", views.cierre_producto, name="cierre_producto"),
    path("produccion/", ProducidoVsVendidoMermaView.as_view(), name="producido_vs_vendido"),
    path("produccion/data/", ProducidoVsVendidoMermaView.as_view(), name="producido_vs_vendido_data"),
    path("financiero/", views.costo_receta, name="financiero"),
    path("presupuesto-maestro/", views.presupuesto_maestro, name="presupuesto_maestro"),
    path(
        "presupuesto-real/catalogos/",
        views_presupuesto_catalogos.presupuesto_catalogos,
        name="presupuesto_catalogos",
    ),
    path(
        "presupuesto-vs-real/",
        views_presupuesto_real.presupuesto_vs_real,
        name="presupuesto_vs_real",
    ),
    path(
        "estado-resultados/",
        views_presupuesto_real.estado_resultados,
        name="estado_resultados",
    ),
    path(
        "presupuesto-real/captura/",
        views_presupuesto_real.presupuesto_real_captura,
        name="presupuesto_real_captura",
    ),
    path(
        "presupuesto-real/captura/guardar/",
        views_presupuesto_real.presupuesto_real_captura_guardar,
        name="presupuesto_real_captura_guardar",
    ),
    path(
        "presupuesto-real/gastos/variables/",
        views_presupuesto_real.presupuesto_gasto_variable_crear,
        name="presupuesto_gasto_variable_crear",
    ),
    path(
        "presupuesto-real/gastos/recurrentes/",
        views_presupuesto_real.presupuesto_gasto_recurrente_crear,
        name="presupuesto_gasto_recurrente_crear",
    ),
    path(
        "presupuesto-real/gastos/recurrentes/<int:recurrente_id>/editar/",
        views_presupuesto_real.presupuesto_gasto_recurrente_editar,
        name="presupuesto_gasto_recurrente_editar",
    ),
    path(
        "presupuesto-real/gastos/recurrentes/<int:recurrente_id>/generar/",
        views_presupuesto_real.presupuesto_gasto_recurrente_generar,
        name="presupuesto_gasto_recurrente_generar",
    ),
    path(
        "presupuesto-real/obligaciones/<int:obligacion_id>/pagar/",
        views_presupuesto_real.presupuesto_obligacion_pagar,
        name="presupuesto_obligacion_pagar",
    ),
    path(
        "presupuesto-real/liberar/",
        views_presupuesto_real.presupuesto_real_liberar,
        name="presupuesto_real_liberar",
    ),
    path(
        "presupuesto-real/cedula-imss/",
        views_presupuesto_real.cedula_imss_importar,
        name="cedula_imss_importar",
    ),
    path(
        "presupuesto-real/cedula-imss/<int:pk>/",
        views_presupuesto_real.cedula_imss_detalle,
        name="cedula_imss_detalle",
    ),
    path("mermas-devoluciones/", views.mermas_devoluciones, name="mermas_devoluciones"),
    path("auditoria-insumos/", views.auditoria_insumos, name="auditoria_insumos"),
    path("proyeccion-produccion/", views.proyeccion_produccion, name="proyeccion_produccion"),
    path("presupuestos/importar/", views.presupuesto_importar_por_area, name="presupuesto_importar_por_area"),
    path(
        "gastos-operativos/captura-manual/",
        views.gastos_operativos_captura_manual,
        name="gastos_operativos_captura_manual",
    ),
    path(
        "gastos-operativos/manual/<int:gasto_id>/eliminar/",
        views.gastos_operativos_manual_delete,
        name="gastos_operativos_manual_delete",
    ),
    path(
        "gastos-operativos/<int:gasto_id>/sustituir-cfdi/",
        views.gastos_operativos_sustituir_cfdi,
        name="gastos_operativos_sustituir_cfdi",
    ),
    path("gastos-operativos/importar/", views.gastos_operativos_importar, name="gastos_operativos_importar"),
    path("costo-receta/", views.costo_receta, name="costo_receta"),
    path("consumo/", views.consumo, name="consumo"),
    path("faltantes/", views.faltantes, name="faltantes"),
    path("bi/", views.bi, name="bi"),
    path("bi/refresh/", views.bi_force_refresh, name="bi_force_refresh"),
    path("sucursales/", investment_views.proyectos_inversion, name="proyectos_inversion_sucursales"),
    path("proyectos-inversion/", investment_views.proyectos_inversion, name="proyectos_inversion"),
    path(
        "proyectos_inversion/comparativo/",
        investment_views.proyectos_inversion_comparativo,
        name="proyectos_inversion_comparativo",
    ),
    path(
        "calibracion/",
        investment_views.proyectos_inversion_calibracion,
        name="proyectos_inversion_calibracion",
    ),
    path(
        "expansion/simulador/",
        investment_views.proyectos_inversion_expansion_simulador,
        name="proyectos_inversion_expansion_simulador",
    ),
    path(
        "proyectos_inversion/expansion/",
        investment_views.proyectos_inversion_expansion,
        name="proyectos_inversion_expansion",
    ),
    path(
        "proyectos-inversion/<int:project_id>/",
        investment_views.proyecto_inversion_detail,
        name="proyecto_inversion_detail",
    ),
    path(
        "proyectos-inversion/nuevo/bamoa/",
        investment_views.proyecto_bamoa_wizard,
        name="proyecto_bamoa_wizard",
    ),
    path(
        "proyectos-inversion/<int:project_id>/export-viabilidad/",
        investment_views.proyecto_viabilidad_export_excel,
        name="proyecto_viabilidad_export_excel",
    ),
    path(
        "proyectos-inversion/api/guamuchil-benchmark/",
        investment_views.api_bamoa_guamuchil_benchmark,
        name="api_bamoa_guamuchil_benchmark",
    ),
    path(
        "inversiones/",
        investment_views.inversiones_portafolio,
        name="inversiones_portafolio",
    ),
    path(
        "inversiones/nuevo/",
        investment_views.inversiones_wizard,
        name="inversiones_wizard",
    ),
    path(
        "inversiones/<int:project_id>/",
        investment_views.inversiones_detalle,
        name="inversiones_detalle",
    ),
]
