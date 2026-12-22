from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from django.conf import settings
from django.core.management import call_command
from django.db import OperationalError, connection
from django.test import SimpleTestCase, TestCase, override_settings
from django.test.client import RequestFactory
from django.test.utils import CaptureQueriesContext
from django.urls import reverse
from django.contrib.auth import get_user_model
from django.contrib.auth.models import Group
from django.utils import timezone
from unittest.mock import MagicMock, patch

from compras.models import PresupuestoCompraPeriodo, SolicitudCompra
from control.models import MermaPOS
from core.access import (
    ACCESS_MODULES,
    ACCESS_SUBMODULES,
    ROLE_ADMIN,
    ROLE_BONOS_PRODUCCION_CAPTURA,
    ROLE_COMPRAS,
    ROLE_DG,
    ROLE_PRODUCCION,
    ROLE_RRHH,
    ROLE_VENTAS,
    can_view_compras,
    can_view_submodule,
    group_name_variants,
    has_any_role,
    primary_role,
)
from core.branch_catalog import canonical_point_network_branch_qs, eligible_operational_branch_qs
from core.cache_versions import bump_cache_scopes
from core.middleware import CanonicalLocalHostMiddleware, RepartidorOnlyMiddleware
from core.models import AuditLog, Departamento, Notificacion, Sucursal, UserModuleAccess, UserProfile
from core.navigation import build_nav_groups
from core.notificaciones import notificar_permiso_solicitado, notificar_prestamo_solicitado, usuarios_por_grupo
from core.notificaciones_bandeja import agrupar_notificaciones, contar_grupos_pendientes
from fallas.models import CategoriaFalla, ReporteFalla
from core.hallmark_ui_audit import new_issues_against_baseline, scan_hallmark_ui
from core.views import (
    _build_canonical_inventory_dashboard_metrics,
    _build_dashboard_daily_sales_snapshot,
    _build_dashboard_sales_history_summary,
    _build_dashboard_supply_watchlist,
    _compute_budget_semaforo,
    _compute_plan_forecast_semaforo,
    _sales_previous_dates,
    _sales_source_context,
)
from inventario.models import AlmacenSyncRun, ExistenciaInsumo
from maestros.models import CostoInsumo, Insumo, PointPendingMatch, UnidadMedida
from pos_bridge.models import PointSyncJob, PointBranch, PointDailyBranchIndicator, PointDailySale, PointProduct, PointSalesDailyCategoryFact, PointSalesDailyProductFact
from recetas.models import LineaReceta, PlanProduccion, PlanProduccionItem, PoliticaStockSucursalProducto, Receta, VentaHistorica
from reportes.models import CentroCosto
from rrhh.models import Empleado, PermisoSalida, Prestamo


class GroupAliasCompatibilityTests(TestCase):
    def test_group_name_variants_expand_legacy_and_canonical_names(self):
        self.assertEqual(set(group_name_variants("produccion")), {"PRODUCCION", "produccion"})
        self.assertEqual(set(group_name_variants(ROLE_DG)), {"DG", "dg"})
        self.assertEqual(set(group_name_variants("compras_logistica")), {"compras_logistica"})

    def test_has_any_role_accepts_canonical_user_with_legacy_role_lookup(self):
        user = get_user_model().objects.create_user(username="carolina.alias")
        user.groups.add(Group.objects.get_or_create(name=ROLE_PRODUCCION)[0])

        self.assertTrue(has_any_role(user, "produccion"))
        self.assertEqual(primary_role(user), ROLE_PRODUCCION)

    def test_usuarios_por_grupo_finds_canonical_group_from_legacy_name(self):
        user = get_user_model().objects.create_user(username="jefa.produccion.alias", is_active=True)
        user.groups.add(Group.objects.get_or_create(name=ROLE_PRODUCCION)[0])
        inactive = get_user_model().objects.create_user(username="inactiva.produccion.alias", is_active=False)
        inactive.groups.add(Group.objects.get_or_create(name=ROLE_PRODUCCION)[0])

        users = usuarios_por_grupo("produccion")

        self.assertEqual(users, [user])


class HallmarkGuardrailsStaticTests(SimpleTestCase):
    def test_base_template_loads_guardrails_after_module_css(self):
        base = Path(settings.BASE_DIR) / "templates" / "base.html"
        html = base.read_text()
        self.assertIn('data-hallmark-scope="erp"', html)
        self.assertLess(html.index("{% block extra_css %}"), html.index("hallmark_guardrails.css"))
        self.assertIn("20261120-reportes-nav-v20", html)

    def test_base_template_includes_mobile_touch_navigation_shell(self):
        base = Path(settings.BASE_DIR) / "templates" / "base.html"
        html = base.read_text()
        css = (Path(settings.BASE_DIR) / "static" / "css" / "styles.css").read_text()

        self.assertIn('class="skip-link"', html)
        self.assertIn('class="mobile-app-bar"', html)
        self.assertIn('class="mobile-app-bar-brand"', html)
        self.assertIn('class="mobile-app-bar-mark"', html)
        self.assertIn('class="mobile-app-bar-title"', html)
        self.assertIn('class="mobile-app-bar-subtitle"', html)
        self.assertIn("Pollyana&#x27;s Dolce", html.replace("'", "&#x27;"))
        self.assertIn("{% url 'notificaciones' %}", html)
        self.assertIn('class="mobile-nav-toggle"', html)
        self.assertIn('aria-label="Abrir menú"', html)
        self.assertIn('class="mobile-nav-toggle-text"', html)
        self.assertIn('id="erp-sidebar"', html)
        self.assertIn('class="mobile-nav-backdrop"', html)
        self.assertIn("mobile-nav-open", html)
        self.assertIn("20261127-duo-v4", html)
        self.assertNotIn("Principal", html)
        self.assertNotIn("#ef4b2e", css)
        self.assertIn(".mobile-app-bar", css)
        self.assertIn(".mobile-app-bar-mark", css)
        self.assertIn(".module-tab-label", css)
        self.assertIn(".erp-group-tabs", css)
        self.assertIn('font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;', css)
        self.assertIn("display: inline-grid;", css)
        self.assertIn("place-items: center;", css)
        self.assertIn("border-bottom: 2px solid rgba(201, 168, 76", css)
        self.assertIn("--mobile-bar-bg: var(--vino)", css)
        self.assertNotIn('name="apple-mobile-web-app-status-bar-style"', html)
        self.assertIn("body.mobile-nav-open .sidebar", css)
        self.assertIn(".mobile-nav-backdrop:not([hidden])", css)
        self.assertIn("@media (max-width: 720px)", css)
        self.assertIn(".layout-wrapper {\n    background: #fffdfa;", css)
        self.assertIn(".sidebar-nav a > span:first-child", css)
        self.assertIn("btn.dataset.dashboardUrl && !isMobileSidebar", html)
        self.assertIn('{% if item.badge_count %}<span class="tab-badge">{{ item.badge_count }}</span>{% endif %}', html)

    def test_base_template_uses_sidebar_group_tabs_as_canonical_top_tabs(self):
        base = Path(settings.BASE_DIR) / "templates" / "base.html"
        html = base.read_text()

        self.assertIn('id="active-group-tabs-template"', html)
        self.assertIn("module-tabs erp-group-tabs", html)
        self.assertIn("group.active", html)
        self.assertIn("top tabs mirror the active sidebar accordion", html)
        self.assertIn("main.querySelector('.erp-group-tabs')", html)
        self.assertIn("canonicalSet.has(label)", html)
        self.assertIn("canonicalHrefs.has(href)", html)
        self.assertIn("mostlySameHrefs", html)
        self.assertIn(".forecast-workflow-tabs", html)
        self.assertIn(".investment-module-tabs", html)
        self.assertIn("localTabs.remove()", html)
        self.assertNotIn(".forecast-workflow-tabs')) return", html)
        self.assertIn("main.prepend(tabs)", html)

    def test_base_template_makes_erp_installable_as_pwa(self):
        base = Path(settings.BASE_DIR) / "templates" / "base.html"
        html = base.read_text()

        self.assertIn("manifest.webmanifest", html)
        self.assertIn('name="theme-color"', html)
        self.assertIn('name="mobile-web-app-capable"', html)
        self.assertIn('name="apple-mobile-web-app-capable"', html)
        self.assertIn('name="apple-mobile-web-app-title"', html)
        self.assertRegex(html, r"navigator\.serviceWorker\.register\('/erp-sw\.js\?v=[^']+'\)")

    def test_login_template_also_exposes_pwa_install_metadata(self):
        login = Path(settings.BASE_DIR) / "core" / "templates" / "core" / "login.html"
        html = login.read_text()

        self.assertIn("manifest.webmanifest", html)
        self.assertIn('name="theme-color"', html)
        self.assertIn('name="apple-mobile-web-app-capable"', html)
        self.assertIn('name="apple-mobile-web-app-title"', html)
        self.assertRegex(html, r"navigator\.serviceWorker\.register\('/erp-sw\.js\?v=[^']+'\)")

    def test_erp_pwa_manifest_and_service_worker_are_minimal(self):
        manifest = (Path(settings.BASE_DIR) / "static" / "manifest.webmanifest").read_text()
        sw = (Path(settings.BASE_DIR) / "static" / "erp-sw.js").read_text()

        self.assertIn('"display": "standalone"', manifest)
        self.assertIn('"start_url": "/dashboard/?source=pwa"', manifest)
        self.assertIn('"scope": "/"', manifest)
        self.assertIn('"sizes": "512x512"', manifest)
        shell_version = re.search(r'const CACHE_NAME = "pollyanas-erp-shell-([^\"]+)";', sw).group(1)
        for template in ("templates/base.html", "core/templates/core/login.html"):
            html = (Path(settings.BASE_DIR) / template).read_text()
            self.assertIn('name="viewport" content="width=device-width, initial-scale=1.0, viewport-fit=cover"', html)
            self.assertNotIn('name="apple-mobile-web-app-status-bar-style"', html)
            self.assertIn(f"navigator.serviceWorker.register('/erp-sw.js?v={shell_version}')",
                          html)
        self.assertIn("self.addEventListener(\"fetch\"", sw)
        self.assertIn("event.respondWith(fetch(event.request))", sw)

        response = self.client.get("/erp-sw.js")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(sw.encode(), b"".join(response.streaming_content))

    def test_guardrails_define_global_erp_scope(self):
        css = (Path(settings.BASE_DIR) / "static" / "css" / "hallmark_guardrails.css").read_text()
        self.assertIn('.main-content[data-hallmark-scope="erp"]', css)
        self.assertIn("--erp-workspace-max", css)
        self.assertIn("overflow-x: hidden", css)
        self.assertIn(".period-filter", css)
        self.assertIn("overflow-wrap: anywhere", css)
        self.assertIn("white-space: normal", css)
        self.assertIn("min-width: 0", css)
        self.assertIn("Hallmark containment override", css)

    def test_guardrails_cover_capital_humano_family(self):
        css = (Path(settings.BASE_DIR) / "static" / "css" / "hallmark_guardrails.css").read_text()
        required_selectors = [
            ".indicadores-page",
            ".org-page",
            ".vacantes-page",
            ".permisos-page",
            ".assign-page",
            ".loan-page",
            ".rrhh-edit-form",
            "--erp-tab-min",
            ".rrhh-tabs",
            ".report-tabs",
            ".permisos-board",
            ".ch-kanban",
            ".rule-selector",
            ".rule-tab",
            ".quota-table",
        ]
        for selector in required_selectors:
            with self.subTest(selector=selector):
                self.assertIn(selector, css)

    def test_guardrails_keep_module_tabs_horizontally_scrollable_on_mobile(self):
        css = (Path(settings.BASE_DIR) / "static" / "css" / "hallmark_guardrails.css").read_text()
        for selector in [".module-tabs", ".rrhh-tabs", ".report-tabs", ".mant-tabs"]:
            self.assertIn(selector, css)
        self.assertIn("flex-wrap: nowrap !important", css)
        self.assertIn("overflow-x: auto !important", css)
        self.assertIn("scroll-snap-type: x proximity", css)
        self.assertIn("min-width: max-content !important", css)
        self.assertIn("width: auto !important", css)

    def test_guardrails_own_maintenance_tab_distribution(self):
        css = (Path(settings.BASE_DIR) / "static" / "css" / "hallmark_guardrails.css").read_text()
        docs = (Path(settings.BASE_DIR) / "docs" / "HALLMARK_UI_GUARDRAILS.md").read_text()

        self.assertIn(".page-mantenimiento-dashboard .module-tabs", css)
        self.assertIn("grid-template-columns: 0.95fr 1fr 1.28fr 1.2fr 1fr 1fr !important;", css)
        self.assertIn(".page-mantenimiento-dashboard .module-tab", css)
        self.assertIn("font-size: 12.5px;", css)
        self.assertIn("Ningun modulo puede redefinir localmente el ancho, truncado o distribucion de `.module-tabs` o `.module-tab`.", docs)

    def test_guardrails_standardize_tab_aliases_and_mobile_forms(self):
        css = (Path(settings.BASE_DIR) / "static" / "css" / "hallmark_guardrails.css").read_text()
        for selector in [
            ".tabs-wrap",
            ".forecast-tabs",
            ".forecast-workflow-tabs",
            ".costeo-tabs",
            ".rent-tabs",
            ".unit-tabs",
            ".cedis-tabs",
            ".bandeja-tabs",
            ".notif-tabs",
            ".panel-dg-tabs",
        ]:
            with self.subTest(selector=selector):
                self.assertIn(selector, css)
        self.assertIn(".rango-corte-grid", css)
        self.assertIn(".period-filter", css)
        self.assertIn(".filter-bar", css)
        self.assertIn("grid-template-columns: 1fr !important", css)
        self.assertIn(".rango-corte .bonos-field > div", css)
        self.assertIn("grid-template-columns: minmax(0, 1fr) auto", css)

    def test_guardrails_keep_erp_group_tabs_out_of_grid_layout(self):
        css = (Path(settings.BASE_DIR) / "static" / "css" / "hallmark_guardrails.css").read_text()
        self.assertIn(".erp-group-tabs", css)
        self.assertIn("grid-template-columns: none !important;", css)
        self.assertIn("flex-wrap: wrap !important;", css)
        self.assertIn("overflow: visible !important;", css)
        self.assertIn("width: max-content !important;", css)

    def test_hallmark_ui_has_no_unapproved_regressions(self):
        issues = new_issues_against_baseline(Path(settings.BASE_DIR))
        details = "\n".join(
            f"{issue.rule}: {issue.path} :: {issue.snippet}" for issue in issues[:20]
        )
        self.assertEqual(issues, [], details)

    def test_hallmark_ui_flags_local_module_tab_layout_overrides(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            css = root / "static" / "css" / "feature.css"
            css.parent.mkdir(parents=True)
            css.write_text(
                ".page-demo .module-tabs{display:grid;grid-template-columns:1fr 1fr 1fr}\n"
                ".page-demo .module-tab{flex-wrap:nowrap;overflow:hidden;text-overflow:ellipsis}\n",
                encoding="utf-8",
            )

            issues = scan_hallmark_ui(root)

        rules = {issue.rule for issue in issues}
        self.assertIn("local-module-tabs-layout", rules)

    def test_reportes_produccion_contains_visible_data_guardrails(self):
        css = (Path(settings.BASE_DIR) / "static" / "css" / "styles.css").read_text()
        self.assertIn(".production-kpi-number-currency", css)
        self.assertIn(".production-kpi-card .kpi-card-inner", css)
        self.assertIn(".production-kpi-card .kpi-number", css)
        self.assertIn("overflow-wrap: anywhere", css)
        self.assertIn(".production-state-cell", css)
        self.assertIn("white-space: normal !important", css)
        self.assertIn("width: 260px", css)
        self.assertIn("--table-min-width: 1780px", css)

        template = (Path(settings.BASE_DIR) / "reportes" / "templates" / "reportes" / "producido_vs_vendido.html").read_text()
        required_headers = [
            "Receta",
            "Cat.",
            "Vta.",
            "Prod.",
            "Dif",
            "Merma",
            "Conv. entrada Point",
            "Conv. salida Point",
            "Costo",
            "%",
            "Ini. Point",
            "Saldo calc.",
            "Fin. Point",
            "Dif. Point",
            "Físico vs Point",
            "Movimientos",
        ]
        for header in required_headers:
            with self.subTest(header=header):
                self.assertIn(header, template)
        for misleading_label in (">Físico</th>", "Físico conciliado", "Sobrante físico", "Faltante no explicado", "Inv Δ"):
            with self.subTest(misleading_label=misleading_label):
                self.assertNotIn(misleading_label, template)
        self.assertIn("Físico − Point:", template)
        self.assertIn("Provisional: {{ comparison.provisional }}", template)
        self.assertNotIn("production-secondary-table", template)


class NavigationActiveStateTests(TestCase):
    def _active_labels(self, path: str) -> list[str]:
        with patch("core.navigation.can_view_submodule", return_value=True):
            groups = build_nav_groups(SimpleNamespace(is_authenticated=True, is_superuser=True, is_staff=False), path)
        return [
            item["label"]
            for group in groups
            for item in group["items"]
            if item["active"]
        ]

    def test_plan_produccion_does_not_also_activate_recetas_catalog(self):
        self.assertEqual(self._active_labels("/recetas/plan-produccion/"), ["Plan de producción"])

    def test_calculo_insumos_is_visible_in_produccion_navigation(self):
        with patch("core.navigation.can_view_submodule", return_value=True):
            groups = build_nav_groups(SimpleNamespace(is_authenticated=True, is_superuser=True, is_staff=False), "/dashboard/")
        produccion = next(group for group in groups if group["key"] == "produccion")
        item = next((item for item in produccion["items"] if item["label"] == "Cálculo de insumos"), None)
        self.assertIsNotNone(item)
        self.assertEqual(item["url"], "/recetas/plan-produccion/?seccion=calculo_insumos#calculo-insumos")

    def test_logistica_sidebar_group_defines_horizontal_tabs(self):
        with patch("core.navigation.can_view_submodule", return_value=True):
            groups = build_nav_groups(SimpleNamespace(is_authenticated=True, is_superuser=True, is_staff=False), "/logistica/rutas/control/")
        logistica = next(group for group in groups if group["key"] == "logistica")

        self.assertEqual(
            [item["label"] for item in logistica["items"]],
            [
                "Dashboard",
                "Ejecutivo",
                "Indicadores de abasto",
                "Tickets",
                "Flota",
                "Reportes",
                "Bitácoras",
                "Rutas",
                "Control rutas",
                "Puntos",
                "Unidades",
                "Capturas",
                "Captura merma",
            ],
        )
        self.assertEqual(self._active_labels("/logistica/rutas/control/"), ["Control rutas"])
        self.assertEqual(self._active_labels("/logistica/indicadores-abasto/"), ["Indicadores de abasto"])

    def test_capital_humano_sidebar_group_defines_horizontal_tabs(self):
        with patch("core.navigation.can_view_submodule", return_value=True):
            groups = build_nav_groups(SimpleNamespace(is_authenticated=True, is_superuser=True, is_staff=False), "/rrhh/empleados/")
        capital_humano = next(group for group in groups if group["key"] == "capital_humano")

        self.assertEqual(
            [item["label"] for item in capital_humano["items"]],
            [
                "Indicadores",
                "Organización",
                "Catálogos",
                "Empleados",
                "Usuarios de sucursal",
                "Gafetes",
                "Clima laboral",
                "Permisos",
                "Suspensiones",
                "Incapacidades",
                "Vacaciones",
                "Horas extra",
                "Asistencias",
                "Reporte asistencia",
                "Vacantes",
                "Préstamos",
                "Nómina",
                "Prenómina",
                "Checador",
                "Asignación sucursal",
            ],
        )
        self.assertEqual(self._active_labels("/rrhh/prenomina/"), ["Prenómina"])

    def test_fallas_sidebar_group_defines_horizontal_tabs(self):
        with patch("core.navigation.can_view_submodule", return_value=True):
            groups = build_nav_groups(SimpleNamespace(is_authenticated=True, is_superuser=True, is_staff=False), "/fallas/")
        fallas = next(group for group in groups if group["key"] == "fallas")

        self.assertEqual(
            [item["label"] for item in fallas["items"]],
            ["Reportes de fallas", "Reportar falla", "Reportes", "Categorías"],
        )
        categorias = next(item for item in fallas["items"] if item["label"] == "Categorías")
        self.assertEqual(categorias["url"], "/fallas/?tab=categorias")
        self.assertEqual(self._active_labels("/fallas/?tab=categorias"), ["Categorías"])

    def test_comercial_sidebar_separates_pronostico_and_proyecciones(self):
        with patch("core.navigation.can_view_submodule", return_value=True):
            groups = build_nav_groups(
                SimpleNamespace(is_authenticated=True, is_superuser=True, is_staff=False),
                "/ventas/pronostico/?tab=proyecciones",
            )
        comercial = next(group for group in groups if group["key"] == "comercial")

        self.assertEqual(
            [item["label"] for item in comercial["items"][:2]],
            ["Pronóstico", "Proyecciones"],
        )
        self.assertEqual(
            [item["url"] for item in comercial["items"][:2]],
            ["/ventas/pronostico/?tab=pronosticos", "/ventas/pronostico/?tab=proyecciones"],
        )
        self.assertEqual(self._active_labels("/ventas/pronostico/?tab=proyecciones"), ["Proyecciones"])
        self.assertEqual(self._active_labels("/ventas/pronostico/?tab=pronosticos"), ["Pronóstico"])
        self.assertIn("Mermas", [item["label"] for item in comercial["items"]])
        self.assertEqual(self._active_labels("/mermas/?tab=insumos"), ["Mermas"])

    def test_seguimiento_historico_aparece_en_mantenimiento_con_nombre_claro(self):
        with patch("core.navigation.can_view_submodule", return_value=True):
            groups = build_nav_groups(SimpleNamespace(is_authenticated=True, is_superuser=True, is_staff=False), "/activos/seguimiento/")
        administracion = next(group for group in groups if group["key"] == "administracion")
        mantenimiento = next(group for group in groups if group["key"] == "mantenimiento")

        self.assertNotIn("Bandeja Compras", [item["label"] for item in administracion["items"]])
        self.assertIn("Seguimiento de mantenimiento", [item["label"] for item in mantenimiento["items"]])
        self.assertEqual(self._active_labels("/activos/seguimiento/"), ["Seguimiento de mantenimiento"])

    def test_pantallas_de_activos_no_llaman_compras_al_seguimiento_de_mantenimiento(self):
        templates = [
            Path(settings.BASE_DIR) / "activos" / "templates" / "activos" / "dashboard.html",
            Path(settings.BASE_DIR) / "activos" / "templates" / "activos" / "seguimiento_compras.html",
        ]

        for template in templates:
            with self.subTest(template=template.name):
                contenido = template.read_text()
                self.assertIn("Seguimiento de mantenimiento", contenido)
                self.assertNotIn("Bandeja Compras", contenido)

    def test_fallas_group_has_sidebar_svg_icon(self):
        template = (Path(settings.BASE_DIR) / "templates" / "base.html").read_text()
        self.assertIn('{% elif group.key == "fallas" %}', template)
        self.assertIn("M10.29 3.86 1.82 18", template)

    def test_calculo_insumos_query_activates_own_navigation_item(self):
        self.assertEqual(
            self._active_labels("/recetas/plan-produccion/?seccion=calculo_insumos&plan_id=46"),
            ["Cálculo de insumos"],
        )

    def test_recetas_catalog_does_not_capture_plan_routes(self):
        self.assertEqual(self._active_labels("/recetas/"), ["Recetas"])

    def test_rrhh_submodule_access_only_shows_allowed_capital_humano_item(self):
        User = get_user_model()
        user = User.objects.create_user(username="jefe.vacantes", password="test12345")
        UserModuleAccess.objects.create(user=user, module="rrhh.vacantes", access=UserModuleAccess.ACCESS_VIEW)

        groups = build_nav_groups(user, "/rrhh/vacantes/")
        capital_humano = next(group for group in groups if group["key"] == "capital_humano")
        self.assertEqual([item["label"] for item in capital_humano["items"]], ["Vacantes"])


class NotificacionesTests(TestCase):
    def setUp(self):
        User = get_user_model()
        self.user = User.objects.create_user(username="carolina.cayetano", password="test12345")
        self.actor = User.objects.create_user(username="paula.lugo", password="test12345")
        self.client.force_login(self.user)

    def _falla_notificable(self, titulo):
        sucursal, _ = Sucursal.objects.get_or_create(
            codigo="NOTIF-FALLA",
            defaults={"nombre": "Las Glorias", "activa": True},
        )
        categoria, _ = CategoriaFalla.objects.get_or_create(
            nombre="Instalaciones notificación",
            defaults={"tipo": CategoriaFalla.TIPO_INSTALACION},
        )
        return ReporteFalla.objects.create(
            sucursal=sucursal,
            categoria=categoria,
            tipo_objetivo=ReporteFalla.OBJETIVO_INSTALACION,
            area_instalacion="Baños",
            titulo=titulo,
            descripcion="No descarga agua.",
            justificacion_sin_foto="Prueba automatizada.",
            reportado_por=self.actor,
        )

    def _grupo_falla_notificable(self):
        principal = self._falla_notificable("Sanitario")
        repetida = self._falla_notificable("Sanitario otra vez")
        repetida.duplicado_de = principal
        repetida.save(update_fields=["duplicado_de"])
        notificaciones = [
            Notificacion.objects.create(
                usuario=self.user,
                titulo="Nueva falla en Las Glorias",
                objeto_tipo="ReporteFalla",
                objeto_id=str(reporte.pk),
                url="/mantenimiento/",
            )
            for reporte in (principal, repetida)
        ]
        return principal, notificaciones

    def test_notificaciones_de_reportes_ligados_cuentan_como_un_grupo(self):
        principal = self._falla_notificable("Sanitario")
        repetida = self._falla_notificable("Sanitario otra vez")
        repetida.duplicado_de = principal
        repetida.save(update_fields=["duplicado_de"])
        for reporte in (principal, repetida):
            Notificacion.objects.create(
                usuario=self.user,
                titulo="Nueva falla en Las Glorias",
                objeto_tipo="ReporteFalla",
                objeto_id=str(reporte.pk),
                url="/mantenimiento/",
            )

        response = self.client.get("/notificaciones/")
        self.assertEqual(response.context["pendientes_count"], 1)
        self.assertContains(response, "2 avisos agrupados")

    def test_contador_pendiente_equivale_a_grupos_sin_materializar_historial(self):
        principal, notificaciones = self._grupo_falla_notificable()
        principal.estatus = ReporteFalla.ESTATUS_CERRADO
        principal.fecha_cierre = timezone.now()
        principal.save(update_fields=["estatus", "fecha_cierre"])
        notificaciones[0].leida = True
        notificaciones[0].leido_en = timezone.now()
        notificaciones[0].save(update_fields=["leida", "leido_en"])
        Notificacion.objects.create(usuario=self.user, titulo="Aviso independiente")
        Notificacion.objects.create(
            usuario=self.user,
            titulo="Aviso ya leído",
            leida=True,
            leido_en=timezone.now(),
        )

        esperado = sum(not row.grupo_leida for row in agrupar_notificaciones(self.user))
        with CaptureQueriesContext(connection) as queries:
            actual = contar_grupos_pendientes(self.user)

        self.assertEqual(actual, esperado)
        self.assertEqual(actual, 2)
        self.assertEqual(len(queries), 2)
        sql = " ".join(query["sql"] for query in queries)
        self.assertNotIn('"core_notificacion"."mensaje"', sql)
        self.assertNotIn('JOIN "auth_user"', sql)
        self.assertIn('NOT "core_notificacion"."leida"', sql)

    def test_abrir_grupo_marca_todos_sus_avisos_como_leidos(self):
        principal, notificaciones = self._grupo_falla_notificable()
        response = self.client.post(f"/notificaciones/{notificaciones[0].pk}/leer/")
        self.assertRedirects(
            response,
            f"/mantenimiento/?open=falla:{principal.pk}",
            fetch_redirect_response=False,
        )
        self.assertFalse(
            Notificacion.objects.filter(
                pk__in=[row.pk for row in notificaciones], leida=False
            ).exists()
        )

    def test_bandeja_marca_notificacion_como_leida_y_redirige(self):
        notificacion = Notificacion.objects.create(
            usuario=self.user,
            actor=self.actor,
            tipo=Notificacion.TIPO_PRESTAMO,
            prioridad=Notificacion.PRIORIDAD_ALTA,
            titulo="Préstamo pendiente",
            mensaje="Revisar solicitud",
            url="/rrhh/prestamos/",
        )

        response = self.client.get("/notificaciones/")
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Préstamo pendiente")

        response = self.client.post(f"/notificaciones/{notificacion.id}/leer/")
        self.assertEqual(response.status_code, 302)
        self.assertEqual(response["Location"], "/rrhh/prestamos/")
        notificacion.refresh_from_db()
        self.assertTrue(notificacion.leida)
        self.assertIsNotNone(notificacion.leido_en)

    def test_navegacion_muestra_notificaciones_pendientes(self):
        Notificacion.objects.create(usuario=self.user, titulo="Pendiente 1")
        Notificacion.objects.create(usuario=self.user, titulo="Pendiente 2")

        groups = build_nav_groups(self.user, "/notificaciones/")
        labels = [item["label"] for group in groups for item in group["items"]]
        mi_trabajo = next(group for group in groups if group["key"] == "mi_trabajo")
        notificaciones = next(item for item in mi_trabajo["items"] if item["label"] == "Notificaciones")

        self.assertIn("Notificaciones", labels)
        self.assertEqual(mi_trabajo["badge_count"], 2)
        self.assertEqual(notificaciones["badge_count"], 2)

    def test_navegacion_muestra_mis_solicitudes_si_usuario_es_empleado(self):
        Empleado.objects.create(nombre="Carolina Cayetano", usuario_erp=self.user, activo=True)

        groups = build_nav_groups(self.user, "/rrhh/app/")
        mi_trabajo = next(group for group in groups if group["key"] == "mi_trabajo")
        solicitudes = next(item for item in mi_trabajo["items"] if item["label"] == "Mis solicitudes")

        self.assertEqual(solicitudes["url"], "/rrhh/app/")
        self.assertTrue(solicitudes["active"])

    def test_permiso_solicitado_notifica_jefe_directo_de_rrhh(self):
        jefe_empleado = Empleado.objects.create(nombre="Carolina Cayetano", usuario_erp=self.user)
        empleado = Empleado.objects.create(nombre="Carlos Medina", area="HORNOS", jefe_directo=jefe_empleado)
        permiso = PermisoSalida.objects.create(
            empleado=empleado,
            tipo=PermisoSalida.TIPO_PERMISO_DIA,
            fecha_inicio=timezone.now(),
            motivo="Trámite familiar",
            origen_solicitud=PermisoSalida.ORIGEN_BONOS_PRODUCCION,
        )

        creadas = notificar_permiso_solicitado(permiso, actor=self.actor)

        self.assertEqual(creadas, 1)
        notif = Notificacion.objects.get(usuario=self.user)
        self.assertEqual(notif.tipo, Notificacion.TIPO_PERMISO)
        self.assertEqual(notif.url, "/bonos-produccion/app/?tab=permisos")

    def test_permiso_administrativo_notifica_direccion(self):
        dg = get_user_model().objects.create_user(username="mauricio", is_active=True)
        dg.groups.add(Group.objects.create(name=ROLE_DG))
        empleado = Empleado.objects.create(
            nombre="YESENIA SOTO INZUNZA",
            departamento=Empleado.DEP_ADMINISTRACION,
            puesto="Responsable Administracion",
        )
        permiso = PermisoSalida.objects.create(
            empleado=empleado,
            tipo=PermisoSalida.TIPO_PERMISO_DIA,
            fecha_inicio=timezone.now(),
            motivo="Permiso administrativo",
        )

        creadas = notificar_permiso_solicitado(permiso, actor=self.actor)

        self.assertEqual(creadas, 1)
        notif = Notificacion.objects.get(usuario=dg)
        self.assertEqual(notif.tipo, Notificacion.TIPO_PERMISO)
        self.assertEqual(notif.url, "/rrhh/permisos/")

    def test_prestamo_solicitado_notifica_jefe_asignado(self):
        empleado = Empleado.objects.create(nombre="Empleado Préstamo")
        prestamo = Prestamo.objects.create(
            empleado=empleado,
            concepto="Prueba de préstamo",
            fecha_solicitud=timezone.localdate(),
            importe=Decimal("1000.00"),
            num_quincenas=2,
            descuento_quincenal=Decimal("500.00"),
            saldo_actual=Decimal("1000.00"),
            jefe_directo=self.user,
            creado_por=self.actor,
        )

        creadas = notificar_prestamo_solicitado(prestamo, actor=self.actor)

        self.assertEqual(creadas, 1)
        notif = Notificacion.objects.get(usuario=self.user)
        self.assertEqual(notif.tipo, Notificacion.TIPO_PRESTAMO)
        self.assertEqual(notif.url, f"/rrhh/prestamos/{prestamo.id}/")


class DashboardForecastRobustnessTests(TestCase):
    def test_compute_plan_forecast_handles_missing_pronostico_table(self):
        with patch("core.views.PronosticoVenta.objects.filter", side_effect=OperationalError("missing table")):
            result = _compute_plan_forecast_semaforo("2026-02")

        self.assertEqual(result["periodo_mes"], "2026-02")
        self.assertEqual(result["recetas_total"], 0)
        self.assertEqual(result["recetas_con_desviacion"], 0)
        self.assertTrue(result["data_unavailable"])

    def test_materialized_dashboard_path_includes_weekly_forecast_tracking(self):
        from django.http import HttpResponse
        from core.views import dashboard

        user = get_user_model().objects.create_superuser(
            username="weekly_forecast_materialized",
            email="weekly_forecast_materialized@example.com",
            password="test12345",
        )
        request = RequestFactory().get("/dashboard/")
        request.user = user
        cutoff_date = date(2026, 12, 20)
        forecast_panel = {"forecast_amount": Decimal("100.00")}
        tracking_context = {"available": True, "week_label": "21 Dec – 27 Dec"}

        with (
            patch("core.views.is_branch_capture_only", return_value=False),
            patch("core.views._can_open_dashboard", return_value=True),
            patch("core.views._dashboard_materialized_executive_context", return_value={
                "daily_sales_snapshot": {"date": cutoff_date},
                "forecast_panel": forecast_panel,
                "executive_panels": {"sales_closed_cutoff_date": cutoff_date},
            }),
            patch("core.views._dashboard_operation_questions", return_value=[]),
            patch("core.views._build_dashboard_weekly_forecast_tracking", return_value=tracking_context) as builder,
            patch("core.views.render", return_value=HttpResponse("ok")) as render,
        ):
            dashboard(request)

        builder.assert_called_once_with(forecast_panel=forecast_panel, sales_cutoff_date=cutoff_date)
        self.assertEqual(render.call_args.args[1], "core/dashboard_executive.html")
        self.assertEqual(render.call_args.args[2]["weekly_forecast_tracking"], tracking_context)

    def test_dashboard_explains_unavailable_weekly_actuals_and_accuracy(self):
        from django.contrib.auth.models import AnonymousUser
        from django.template.loader import render_to_string

        request = RequestFactory().get("/dashboard/")
        request.user = AnonymousUser()
        weekly = {
            "available": True,
            "week_label": "21 Dec – 27 Dec",
            "generated_at": timezone.make_aware(datetime(2026, 12, 21, 21, 12)),
            "cutoff_date": date(2026, 12, 20),
            "actual_available": False,
            "amount_basis_label": "venta neta",
            "baseline_label": "Proyección operativa",
            "forecast_amount": Decimal("100.00"),
            "forecast_quantity": Decimal("10"),
            "progress_amount_pct": None,
            "progress_quantity_pct": None,
            "closed_week_count": 0,
            "current_product_rows": [
                {
                    "name": "Pastel de prueba",
                    "forecast_quantity": Decimal("10"),
                    "forecast_amount": Decimal("100.00"),
                }
            ],
            "current_products_total": 1,
            "forecast_source": "forecast-operativo-test",
        }

        html = render_to_string(
            "core/dashboard_executive.html",
            {"weekly_forecast_tracking": weekly},
            request=request,
        )

        self.assertIn("todavía no incluye esta semana", html)
        self.assertIn("Las ventas reales por producto todavía no están disponibles", html)
        self.assertIn("Sin precisión histórica todavía", html)
        weekly_section_start = html.index('aria-labelledby="weekly-forecast-heading"')
        weekly_section_end = html.index("</section>", weekly_section_start)
        self.assertNotIn("N/D", html[weekly_section_start:weekly_section_end])


class BranchCatalogTests(TestCase):
    def test_sinaloa_leyva_enters_network_on_opening_and_preserves_leyva(self):
        opening = date(2026, 10, 3)
        sinaloa = Sucursal.objects.create(
            codigo="SINALOA_LEYVA", nombre="Sucursal Sinaloa de Leyva",
            activa=True, fecha_apertura=opening,
        )
        leyva = Sucursal.objects.create(codigo="LEYVA", nombre="Sucursal Leyva", activa=True)
        self.assertNotIn(sinaloa, canonical_point_network_branch_qs(opening - timedelta(days=1)))
        self.assertIn(sinaloa, canonical_point_network_branch_qs(opening))
        self.assertIn(leyva, canonical_point_network_branch_qs(opening))
        sinaloa.activa = False
        sinaloa.save(update_fields=["activa"])
        self.assertNotIn(sinaloa, canonical_point_network_branch_qs(opening))

    def test_eligible_operational_branch_qs_excludes_future_openings(self):
        today = timezone.localdate()
        matriz = Sucursal.objects.create(codigo="MATRIZ", nombre="Matriz", activa=True)
        Sucursal.objects.create(
            codigo="FUTURA",
            nombre="Sucursal Futura",
            activa=True,
            fecha_apertura=today + timedelta(days=5),
        )

        branches = list(eligible_operational_branch_qs(reference_date=today))

        self.assertEqual([branch.codigo for branch in branches], [matriz.codigo])


class PurgeGhostBranchCommandTests(TestCase):
    def test_purge_ghost_branch_col_migrates_live_dependencies(self):
        canonical = Sucursal.objects.create(codigo="COLOSIO", nombre="Colosio", activa=True)
        ghost = Sucursal.objects.create(codigo="COL", nombre="Colosio", activa=True)
        user = get_user_model().objects.create_user(username="ghost_user", password="secret")
        profile = UserProfile.objects.create(user=user, sucursal=ghost)
        receta = Receta.objects.create(nombre="Pastel Col", hash_contenido="ghost-hash-001")
        policy = PoliticaStockSucursalProducto.objects.create(
            sucursal=ghost,
            receta=receta,
            stock_minimo=Decimal("5"),
            stock_objetivo=Decimal("8"),
            stock_maximo=Decimal("10"),
        )
        center = CentroCosto.objects.create(
            codigo="SUC_COL",
            nombre="Sucursal Colosio",
            tipo=CentroCosto.TIPO_SUCURSAL,
            sucursal=ghost,
        )

        call_command("purge_ghost_branch_col", "--execute")

        profile.refresh_from_db()
        policy.refresh_from_db()
        self.assertEqual(profile.sucursal, canonical)
        self.assertEqual(policy.sucursal, canonical)
        self.assertFalse(Sucursal.objects.filter(codigo="COL").exists())
        self.assertFalse(CentroCosto.objects.filter(pk=center.pk).exists())


class CanonicalLocalHostMiddlewareTests(TestCase):
    @override_settings(CANONICAL_LOCAL_HOST="localhost:8011")
    def test_localhost_redirects_to_canonical_local_host(self):
        factory = RequestFactory()
        request = factory.get("/login/?next=/dashboard/", HTTP_HOST="127.0.0.1:8011")
        middleware = CanonicalLocalHostMiddleware(lambda req: MagicMock(status_code=200))
        response = middleware(request)

        self.assertEqual(response.status_code, 302)
        self.assertEqual(response["Location"], "http://localhost:8011/login/?next=/dashboard/")


@override_settings(SECURE_SSL_REDIRECT=False)
class LoginViewAuthenticatedRedirectTests(TestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_user(username="johana.lopez", password="test12345")
        self.client.force_login(self.user)

    def test_login_muestra_aviso_de_sesion_vencida(self):
        self.client.logout()
        from django.contrib.messages import error
        from django.test import RequestFactory
        request = RequestFactory().get("/login/")
        from django.contrib.sessions.middleware import SessionMiddleware
        from django.contrib.messages.middleware import MessageMiddleware
        SessionMiddleware(lambda r: None).process_request(request)
        MessageMiddleware(lambda r: None).process_request(request)
        error(request, "La sesión del formulario expiró.")
        from django.template.loader import render_to_string
        html = render_to_string("core/login.html", request=request)
        self.assertIn("La sesión del formulario expiró.", html)
        self.assertIn('autocapitalize="none"', html)

    def test_authenticated_user_without_dashboard_access_goes_to_seguimiento(self):
        # Desde 4b10af7c el dashboard requiere revisar seguimiento global
        # (superuser/DG/ADMIN); el resto aterriza en Mi Seguimiento.
        response = self.client.get("/login/")

        self.assertEqual(response.status_code, 302)
        self.assertEqual(response["Location"], "/seguimiento/")
        self.assertIn("no-cache", response["Cache-Control"])

    def test_authenticated_dashboard_reviewer_gets_redirected_to_dashboard(self):
        self.user.is_superuser = True
        self.user.save(update_fields=["is_superuser"])

        response = self.client.get("/login/")

        self.assertEqual(response.status_code, 302)
        self.assertEqual(response["Location"], "/dashboard/")

    def test_authenticated_user_gets_redirected_from_login_to_safe_next(self):
        response = self.client.get("/login/?next=/bonos-ventas/app/%3Fcaptura%3D1")

        self.assertEqual(response.status_code, 302)
        self.assertEqual(response["Location"], "/bonos-ventas/app/?captura=1")

    def test_authenticated_erp_user_does_not_keep_mermas_app_next(self):
        response = self.client.get("/login/?next=/mermas/app/")

        self.assertEqual(response.status_code, 302)
        self.assertEqual(response["Location"], "/seguimiento/")

    def test_authenticated_mermas_capture_user_keeps_mermas_app_next(self):
        UserModuleAccess.objects.create(user=self.user, module="mermas.captura", access=UserModuleAccess.ACCESS_MANAGE)

        response = self.client.get("/login/?next=/mermas/app/")

        self.assertEqual(response.status_code, 302)
        self.assertEqual(response["Location"], "/mermas/app/")

    def test_short_bonus_links_keep_login_next_simple(self):
        self.client.logout()

        response = self.client.get("/bp/")

        self.assertEqual(response.status_code, 302)
        self.assertEqual(response["Location"], "/login/?next=/bp/")

    def test_authenticated_short_bonus_links_open_capture_apps(self):
        self.user.is_superuser = True
        self.user.save(update_fields=["is_superuser"])
        response_prod = self.client.get("/bp/")
        response_ventas = self.client.get("/bv/")

        self.assertEqual(response_prod.status_code, 302)
        self.assertEqual(response_prod["Location"], "/bonos-produccion/app/?captura=1")
        self.assertEqual(response_ventas.status_code, 302)
        self.assertEqual(response_ventas["Location"], "/bonos-ventas/app/?captura=1")

    def test_bonos_produccion_capture_only_user_cannot_navigate_erp(self):
        group = Group.objects.create(name=ROLE_BONOS_PRODUCCION_CAPTURA)
        user = get_user_model().objects.create_user(username="julissa.angulo", password="test12345")
        user.groups.add(group)
        self.client.force_login(user)

        dashboard = self.client.get("/dashboard/")
        admin_panel = self.client.get("/bonos-produccion/dashboard/")
        app = self.client.get("/bonos-produccion/app/")
        periodos_api = self.client.get("/api/bonos-produccion/periodos/")
        permisos_api = self.client.get("/api/bonos-produccion/permisos/")
        prestamos_api = self.client.get("/api/bonos-produccion/prestamos/")

        self.assertEqual(dashboard.status_code, 302)
        self.assertEqual(dashboard["Location"], "/bonos-produccion/app/?captura=1")
        self.assertEqual(admin_panel.status_code, 302)
        self.assertEqual(admin_panel["Location"], "/bonos-produccion/app/?captura=1")
        self.assertEqual(app.status_code, 200)
        self.assertEqual(periodos_api.status_code, 403)
        self.assertEqual(permisos_api.status_code, 200)
        self.assertEqual(prestamos_api.status_code, 200)

    def test_operational_leads_keep_monthly_bonus_submodule_access(self):
        produccion = get_user_model().objects.create_user(username="test.carolina.bonos.access")
        ventas = get_user_model().objects.create_user(username="test.johana.bonos.access")
        produccion.groups.add(Group.objects.get_or_create(name=ROLE_PRODUCCION)[0])
        ventas.groups.add(Group.objects.get_or_create(name=ROLE_VENTAS)[0])

        self.assertTrue(can_view_submodule(produccion, "produccion", "bonos"))
        self.assertTrue(can_view_submodule(ventas, "ventas", "bonos"))
        self.assertFalse(can_view_submodule(produccion, "ventas", "bonos"))
        self.assertFalse(can_view_submodule(ventas, "produccion", "bonos"))

    def test_rrhh_user_does_not_inherit_operational_bonus_apps(self):
        rrhh = get_user_model().objects.create_user(username="test.paula.rrhh.access")
        rrhh.groups.add(Group.objects.get_or_create(name=ROLE_RRHH)[0])

        self.assertTrue(can_view_submodule(rrhh, "rrhh", "empleados"))
        self.assertTrue(can_view_submodule(rrhh, "seguimiento", "compromisos"))
        self.assertFalse(can_view_submodule(rrhh, "produccion", "bonos"))
        self.assertFalse(can_view_submodule(rrhh, "ventas", "bonos"))


class DashboardHomologacionContextTests(TestCase):
    def setUp(self):
        # El catálogo canónico y los datasets de ventas se cachean con versión por
        # scope; el cache locmem sobrevive entre tests aunque la DB haga rollback.
        bump_cache_scopes("insumos", "inventario", "dashboard", "ventas")
        user_model = get_user_model()
        self.user = user_model.objects.create_superuser(
            username="admin_dashboard",
            email="admin_dashboard@example.com",
            password="test12345",
        )
        self.client.force_login(self.user)

    def _get_dashboard_operativo(self):
        # Las secciones diarias leen mv_dashboard_daily_ops (fila singleton que la
        # migración materializó vacía); hay que refrescarla tras sembrar el stage.
        from reportes.analytics_service import refresh_dashboard_daily_ops_materialized_view

        refresh_dashboard_daily_ops_materialized_view(concurrently=False)
        # Los usuarios con acceso a reportes reciben dashboard_executive.html;
        # estos tests cubren el dashboard clásico que aún ven los demás perfiles.
        with patch("core.views._can_view_dashboard_executive_panels", return_value=False):
            return self.client.get(reverse("dashboard"))

    def _crear_venta_stage(self, *, branch, product, fecha, cantidad, monto, receta=None, tickets=0):
        # Desde el rediseño del dataset diario (mv_dashboard_daily_ops) las
        # secciones operativas del dashboard leen SOLO el stage Point
        # (pos_bridge_daily_sales), ya no VentaHistorica.
        return PointDailySale.objects.create(
            branch=branch,
            product=product,
            receta=receta,
            sale_date=fecha,
            quantity=cantidad,
            tickets=tickets,
            total_amount=monto,
            source_endpoint="/Report/VentasCategorias",
        )

    def _closed_cutoff_yesterday(self):
        # These tests exercise source selection after a complete day is resolved.
        return patch(
            "reportes.dashboard_sales_dataset.latest_closed_sales_date",
            return_value=timezone.localdate() - timedelta(days=1),
        )

    def test_dashboard_executive_template_for_reportes_users(self):
        response = self.client.get(reverse("dashboard"))
        self.assertEqual(response.status_code, 200)
        self.assertTemplateUsed(response, "core/dashboard_executive.html")

    def test_dashboard_context_includes_homologacion_counts(self):
        PointPendingMatch.objects.create(
            tipo=PointPendingMatch.TIPO_INSUMO,
            point_codigo="PT-INS-100",
            point_nombre="Insumo pendiente",
            fuzzy_sugerencia="",
            fuzzy_score=0,
        )
        PointPendingMatch.objects.create(
            tipo=PointPendingMatch.TIPO_PRODUCTO,
            point_codigo="PT-PROD-100",
            point_nombre="Producto pendiente",
            fuzzy_sugerencia="",
            fuzzy_score=0,
        )
        PointPendingMatch.objects.create(
            tipo=PointPendingMatch.TIPO_PROVEEDOR,
            point_codigo="PT-PROV-100",
            point_nombre="Proveedor pendiente",
            fuzzy_sugerencia="",
            fuzzy_score=0,
        )

        receta = Receta.objects.create(nombre="Receta test", hash_contenido="hash-dashboard-001")
        LineaReceta.objects.create(
            receta=receta,
            posicion=1,
            tipo_linea=LineaReceta.TIPO_NORMAL,
            insumo_texto="Insumo por revisar",
            match_status=LineaReceta.STATUS_NEEDS_REVIEW,
        )
        LineaReceta.objects.create(
            receta=receta,
            posicion=2,
            tipo_linea=LineaReceta.TIPO_NORMAL,
            insumo_texto="Insumo rechazado",
            match_status=LineaReceta.STATUS_REJECTED,
        )
        LineaReceta.objects.create(
            receta=receta,
            posicion=3,
            tipo_linea=LineaReceta.TIPO_SUBSECCION,
            insumo_texto="Subsección no cuenta",
            match_status=LineaReceta.STATUS_NEEDS_REVIEW,
        )

        AlmacenSyncRun.objects.create(
            source=AlmacenSyncRun.SOURCE_DRIVE,
            status=AlmacenSyncRun.STATUS_OK,
            unmatched=5,
            matched=20,
        )

        response = self.client.get(reverse("dashboard"))
        self.assertEqual(response.status_code, 200)

        self.assertEqual(response.context["point_pending_total"], 3)
        self.assertEqual(response.context["point_pending_insumos"], 1)
        self.assertEqual(response.context["point_pending_productos"], 1)
        self.assertEqual(response.context["point_pending_proveedores"], 1)
        self.assertEqual(response.context["recetas_pending_matching_count"], 2)
        self.assertEqual(response.context["inventario_last_unmatched_count"], 5)
        self.assertEqual(response.context["homologacion_total_pending"], 10)
    def _create_sucursal(self, codigo: str, nombre: str) -> Sucursal:
        return Sucursal.objects.create(nombre=nombre, codigo=codigo, activa=True)

    def test_sales_source_context_detects_canonical_point_date_without_stage(self):
        sucursal = self._create_sucursal("CORECTXV2", "Sucursal Contexto Core V2")
        point_branch = PointBranch.objects.create(external_id="CORECTXV2", name=sucursal.nombre, erp_branch=sucursal)
        latest_day = timezone.localdate() - timedelta(days=1)
        previous_day = latest_day - timedelta(days=7)

        PointSalesDailyCategoryFact.objects.create(
            branch=point_branch,
            sale_date=previous_day,
            sucursal_nombre=sucursal.nombre,
            categoria="Pasteles",
            total_cantidad=Decimal("5"),
            total_descuento=Decimal("0"),
            total_venta=Decimal("500"),
            total_impuestos=Decimal("0"),
            total_venta_neta=Decimal("500"),
        )
        PointSalesDailyCategoryFact.objects.create(
            branch=point_branch,
            sale_date=latest_day,
            sucursal_nombre=sucursal.nombre,
            categoria="Pasteles",
            total_cantidad=Decimal("7"),
            total_descuento=Decimal("0"),
            total_venta=Decimal("700"),
            total_impuestos=Decimal("0"),
            total_venta_neta=Decimal("700"),
        )

        source = _sales_source_context()
        previous_dates = _sales_previous_dates(source, latest_day)

        self.assertEqual(source["mode"], "point_stage")
        self.assertEqual(source["latest_date"], latest_day)
        self.assertEqual(source["canonical_latest_date"], latest_day)
        self.assertIsNone(source["stage_latest_date"])
        self.assertEqual(previous_dates, [previous_day])

    def test_sales_source_context_keeps_stage_latest_date_when_stage_lags_canonical(self):
        sucursal = self._create_sucursal("CORECTXST", "Sucursal Contexto Core Stage")
        point_branch = PointBranch.objects.create(external_id="CORECTXST", name=sucursal.nombre, erp_branch=sucursal)
        stage_day = timezone.localdate() - timedelta(days=2)
        canonical_day = timezone.localdate() - timedelta(days=1)

        PointDailySale.objects.create(
            branch=point_branch,
            product=PointProduct.objects.create(external_id="CORECTXST-P", sku="CORECTXSTP", name="Producto Stage", active=True),
            sale_date=stage_day,
            quantity=Decimal("4"),
            total_amount=Decimal("400"),
            source_endpoint="/Report/PrintReportes?idreporte=3",
        )
        PointSalesDailyCategoryFact.objects.create(
            branch=point_branch,
            sale_date=canonical_day,
            sucursal_nombre=sucursal.nombre,
            categoria="Pasteles",
            total_cantidad=Decimal("8"),
            total_descuento=Decimal("0"),
            total_venta=Decimal("800"),
            total_impuestos=Decimal("0"),
            total_venta_neta=Decimal("800"),
        )

        source = _sales_source_context()

        self.assertEqual(source["mode"], "point_stage")
        self.assertEqual(source["latest_date"], stage_day)
        self.assertEqual(source["stage_latest_date"], stage_day)
        self.assertEqual(source["canonical_latest_date"], canonical_day)

    def test_dashboard_excludes_hidden_point_pending_from_totals(self):
        PointPendingMatch.objects.create(
            tipo=PointPendingMatch.TIPO_INSUMO,
            point_codigo="PT-HIST-DASH",
            point_nombre="Historico oculto",
            method="POINT_BRIDGE_MOVEMENTS",
            clasificacion_operativa=PointPendingMatch.CLASIFICACION_OPERATIVA_HISTORICO,
            visible_en_operacion=False,
        )

        response = self.client.get(reverse("dashboard"))

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.context["point_pending_total"], 0)
        self.assertEqual(response.context["point_pending_insumos"], 0)

    def test_dashboard_inventory_kpis_use_canonical_catalog(self):
        unidad = UnidadMedida.objects.create(
            codigo="kg-dash-can",
            nombre="Kilogramo Dashboard Canon",
            tipo=UnidadMedida.TIPO_MASA,
            factor_to_base=Decimal("1000"),
        )
        canonical = Insumo.objects.create(
            nombre="Azucar Canonica Dashboard",
            unidad_base=unidad,
            activo=True,
            codigo_point="DASH-CAN-001",
        )
        variant = Insumo.objects.create(
            nombre="AZUCAR CANONICA DASHBOARD",
            unidad_base=unidad,
            activo=True,
        )
        ExistenciaInsumo.objects.create(
            insumo=canonical,
            stock_actual=Decimal("2"),
            stock_minimo=Decimal("3"),
            punto_reorden=Decimal("4"),
            consumo_diario_promedio=Decimal("1"),
            dias_llegada_pedido=1,
        )
        ExistenciaInsumo.objects.create(
            insumo=variant,
            stock_actual=Decimal("1"),
            stock_minimo=Decimal("1"),
            punto_reorden=Decimal("2"),
            consumo_diario_promedio=Decimal("1"),
            dias_llegada_pedido=1,
        )

        response = self.client.get(reverse("dashboard"))
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.context["insumos_count"], 1)
        self.assertEqual(response.context["inventario_total_count"], 0)
        self.assertEqual(response.context["alertas_count"], 0)
        self.assertEqual(response.context["bajo_reorden_count"], 0)
        self.assertEqual(response.context["inventory_unavailable_count"], 1)

    def test_dashboard_inventory_metrics_no_suma_stock_multiubicacion_sin_point(self):
        unidad = UnidadMedida.objects.create(
            codigo="kg-dash-multi",
            nombre="Kilogramo Dashboard Multi",
            tipo=UnidadMedida.TIPO_MASA,
        )
        insumo = Insumo.objects.create(
            nombre="Insumo Dashboard Multi",
            codigo_point="DASH-MULTI-001",
            unidad_base=unidad,
            activo=True,
        )
        ExistenciaInsumo.objects.create(
            insumo=insumo,
            almacen="ALMACEN_1",
            stock_actual=Decimal("2"),
            stock_minimo=Decimal("3"),
        )
        ExistenciaInsumo.objects.create(
            insumo=insumo,
            almacen="ARMADO",
            stock_actual=Decimal("2"),
            stock_minimo=Decimal("3"),
        )

        metrics = _build_canonical_inventory_dashboard_metrics()

        self.assertEqual(metrics["stock_bajo_min_count"], 0)
        self.assertEqual(metrics["inventory_unavailable_count"], 1)

    def test_dashboard_supply_watchlist_no_fabrica_faltante_sin_point_cedis(self):
        unidad = UnidadMedida.objects.create(
            codigo="kg-supply-multi",
            nombre="Kilogramo Supply Multi",
            tipo=UnidadMedida.TIPO_MASA,
        )
        insumo = Insumo.objects.create(
            nombre="Insumo Supply Multi",
            codigo_point="SUPPLY-MULTI-001",
            unidad_base=unidad,
            activo=True,
        )
        receta = Receta.objects.create(nombre="Receta Supply Multi", hash_contenido="supply-multi")
        LineaReceta.objects.create(
            receta=receta,
            posicion=1,
            insumo=insumo,
            insumo_texto=insumo.nombre,
            cantidad=Decimal("10"),
            unidad=unidad,
            unidad_texto=unidad.codigo,
            match_status=LineaReceta.STATUS_AUTO,
        )
        plan = PlanProduccion.objects.create(nombre="Plan Supply Multi", fecha_produccion=timezone.localdate())
        PlanProduccionItem.objects.create(plan=plan, receta=receta, cantidad=Decimal("1"))
        ExistenciaInsumo.objects.create(insumo=insumo, almacen="ALMACEN_1", stock_actual=Decimal("4"))
        ExistenciaInsumo.objects.create(insumo=insumo, almacen="ARMADO", stock_actual=Decimal("3"))

        context = _build_dashboard_supply_watchlist()

        self.assertIsNone(context["rows"][0]["stock_actual"])
        self.assertEqual(context["rows"][0]["shortage"], Decimal("0"))
        self.assertFalse(context["rows"][0]["inventory_ready"])

    def test_dashboard_shows_enterprise_governance_cards(self):
        response = self.client.get(reverse("dashboard"))
        self.assertEqual(response.status_code, 200)
        self.assertIn("users_governance_summary", response.context)
        self.assertIn("users_coverage_summary", response.context)
        self.assertIn("activos_governance_summary", response.context)
        self.assertIn("master_governance_summary", response.context)
        self.assertIn("recipe_governance_summary", response.context)
        self.assertGreaterEqual(len(response.context["users_governance_summary"]), 1)
        self.assertGreaterEqual(len(response.context["users_coverage_summary"]), 1)
        self.assertGreaterEqual(len(response.context["activos_governance_summary"]), 1)
        self.assertGreaterEqual(len(response.context["master_governance_summary"]), 1)
        self.assertGreaterEqual(len(response.context["recipe_governance_summary"]), 1)
        self.assertTrue(any(item["label"] == "Sucursales con gap" for item in response.context["users_coverage_summary"]))
        self.assertGreater(response.context["homologacion_total_pending"], -1)

    def test_dashboard_shows_master_and_recipe_blockers(self):
        unidad = UnidadMedida.objects.create(
            codigo="kg-dash-gov",
            nombre="Kilogramo Dashboard Gov",
            tipo=UnidadMedida.TIPO_MASA,
            factor_to_base=Decimal("1000"),
        )
        interno = Insumo.objects.create(
            nombre="Interno Dashboard Sin Codigo",
            unidad_base=unidad,
            tipo_item=Insumo.TIPO_INTERNO,
            categoria="Batidas",
            activo=True,
        )
        receta_final = Receta.objects.create(
            nombre="Pastel Dashboard Sin Empaque",
            hash_contenido="hash-dashboard-sin-empaque-001",
            tipo=Receta.TIPO_PRODUCTO_FINAL,
            familia="Pastel",
        )
        LineaReceta.objects.create(
            receta=receta_final,
            posicion=1,
            tipo_linea=LineaReceta.TIPO_NORMAL,
            insumo=interno,
            insumo_texto=interno.nombre,
            match_status=LineaReceta.STATUS_AUTO,
        )

        response = self.client.get(reverse("dashboard"))
        self.assertEqual(response.status_code, 200)
        self.assertTrue(any(item["label"] == "Artículos incompletos" for item in response.context["master_governance_summary"]))
        self.assertTrue(any(item["label"] == "Productos sin empaque" for item in response.context["recipe_governance_summary"]))
        self.assertIn("master_demand_priority_rows", response.context)

    def test_dashboard_shows_master_demand_priority(self):
        unidad = UnidadMedida.objects.create(
            codigo="kg-dash-priority",
            nombre="Kilogramo Dashboard Priority",
            tipo=UnidadMedida.TIPO_MASA,
            factor_to_base=Decimal("1000"),
        )
        empaque = Insumo.objects.create(
            nombre="Empaque Critico Dashboard",
            tipo_item=Insumo.TIPO_EMPAQUE,
            activo=True,
        )
        receta_final = Receta.objects.create(
            nombre="Pastel Dashboard Prioridad",
            hash_contenido="hash-dashboard-priority-001",
            tipo=Receta.TIPO_PRODUCTO_FINAL,
            familia="Pastel",
        )
        LineaReceta.objects.create(
            receta=receta_final,
            posicion=1,
            tipo_linea=LineaReceta.TIPO_NORMAL,
            insumo=empaque,
            insumo_texto=empaque.nombre,
            unidad=unidad,
            unidad_texto="kg",
            cantidad=Decimal("1"),
            match_status=LineaReceta.STATUS_AUTO,
        )
        sucursal = Sucursal.objects.create(codigo="SUC-DASH-PRIO", nombre="Sucursal Dashboard Prioridad")
        VentaHistorica.objects.create(
            receta=receta_final,
            sucursal=sucursal,
            fecha=timezone.localdate() - timedelta(days=2),
            cantidad=Decimal("95"),
            monto_total=Decimal("1800"),
            fuente="POINT_PRIORITY_TEST",
        )

        response = self._get_dashboard_operativo()
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Bloqueos del maestro con impacto comercial")
        self.assertContains(response, "Bloqueos que frenan la operación")
        self.assertContains(response, "Qué falta corregir")
        self.assertContains(response, "Empaque Critico Dashboard")
        self.assertContains(response, "Demanda crítica bloqueada")
        self.assertIn("master_demand_priority_rows", response.context)
        self.assertTrue(response.context["master_demand_priority_rows"])
        self.assertIn("master_demand_critical_queue", response.context)
        self.assertTrue(response.context["master_demand_critical_queue"])
        self.assertIn("master_demand_critical_focus", response.context)
        self.assertEqual(response.context["master_demand_critical_focus"]["tone"], "danger")

    def test_dashboard_shows_enterprise_cockpit_summary(self):
        response = self.client.get(reverse("dashboard"))
        self.assertEqual(response.status_code, 200)
        self.assertNotContains(response, "Centro de mando ERP")
        self.assertNotContains(response, "Ruta crítica ERP")
        self.assertIn("erp_command_center", response.context)
        self.assertIn("erp_cockpit_summary", response.context)
        self.assertIn("erp_operating_chain", response.context)
        self.assertIn("erp_extended_module_cards", response.context)
        self.assertIn("erp_extended_governance_rows", response.context)
        self.assertIn("erp_extended_release_rows", response.context)
        self.assertIn("erp_extended_handoff_rows", response.context)
        self.assertIn("erp_module_map", response.context)
        self.assertIn("erp_handoff_map", response.context)
        self.assertIn("erp_maturity_summary", response.context)
        self.assertIn("erp_stage_progress_rows", response.context)
        self.assertIn("erp_workflow_module_rows", response.context)
        self.assertIn("erp_governance_rows", response.context)
        self.assertIn("erp_executive_radar_rows", response.context)
        self.assertIn("erp_trunk_chain_rows", response.context)
        self.assertIn("erp_trunk_closure_cards", response.context)
        self.assertIn("erp_critical_path_rows", response.context)
        cockpit = {item["title"]: item for item in response.context["erp_cockpit_summary"]}
        extended = {item["module"]: item for item in response.context["erp_extended_module_cards"]}
        self.assertIn("Maestro ERP", cockpit)
        self.assertIn("Recetas y BOM", cockpit)
        self.assertIn("Compras documentales", cockpit)
        self.assertIn("Inventario y conciliación", cockpit)
        self.assertEqual(cockpit["Maestro ERP"]["cta"], "Abrir maestro")
        self.assertEqual(cockpit["Recetas y BOM"]["cta"], "Abrir recetas")
        self.assertEqual(cockpit["Compras documentales"]["cta"], "Abrir compras")
        self.assertEqual(cockpit["Inventario y conciliación"]["cta"], "Abrir inventario")
        chain = {item["title"]: item for item in response.context["erp_operating_chain"]}
        self.assertIn("Maestro de artículos", chain)
        self.assertIn("Recetas y BOM", chain)
        self.assertIn("Compras documentales", chain)
        trunk = {item["title"]: item for item in response.context["erp_trunk_chain_rows"]}
        self.assertIn("Maestro de artículos", trunk)
        self.assertIn("BOM y producto final", trunk)
        self.assertIn("Compras documentales", trunk)
        self.assertIn("Inventario y conciliación", trunk)
        self.assertIn("dependency_status", trunk["BOM y producto final"])
        self.assertIn("upstream_blocking", trunk["Inventario y conciliación"])
        self.assertNotContains(response, "Cadena Troncal ERP")
        self.assertNotContains(response, "Cierre troncal ERP consolidado")
        self.assertIn("Inventario y conciliación", chain)
        self.assertIn("Usuarios y Accesos", extended)
        self.assertIn("Activos", extended)
        self.assertIn("Integración comercial", extended)
        self.assertIn("Reportes ejecutivos", extended)
        self.assertIn("RRHH", extended)
        self.assertIn("CRM", extended)
        self.assertIn("Logística", extended)
        self.assertIn("Control", extended)
        extended_handoff = {item["module"]: item for item in response.context["erp_extended_handoff_rows"]}
        self.assertIn("Logística", extended_handoff)
        self.assertIn("depends_on", extended_handoff["Logística"])
        self.assertIn("exit_criteria", extended_handoff["Logística"])
        module_map = {item["module"]: item for item in response.context["erp_module_map"]}
        self.assertIn("Maestro", module_map)
        self.assertIn("Recetas", module_map)
        self.assertIn("Compras", module_map)
        self.assertIn("Inventario", module_map)
        handoff_map = {(item["from"], item["to"]): item for item in response.context["erp_handoff_map"]}
        self.assertIn(("Maestro", "Recetas"), handoff_map)
        self.assertIn(("Recetas", "Compras"), handoff_map)
        self.assertIn(("Compras", "Inventario"), handoff_map)
        self.assertIn(("Inventario", "Reabasto"), handoff_map)
        maestro_handoff = handoff_map[("Maestro", "Recetas")]
        self.assertIn("owner", maestro_handoff)
        self.assertIn("depends_on", maestro_handoff)
        self.assertIn("exit_criteria", maestro_handoff)
        self.assertIn("next_step", maestro_handoff)
        self.assertIn("completion", maestro_handoff)
        maturity = response.context["erp_maturity_summary"]
        self.assertIn("controlled_modules", maturity)
        self.assertIn("pending_modules", maturity)
        self.assertIn("coverage_pct", maturity)
        self.assertIn("weighted_progress_pct", maturity)
        self.assertIn("next_priority_module", maturity)
        self.assertEqual(len(response.context["erp_stage_progress_rows"]), 4)
        self.assertEqual(len(response.context["erp_workflow_module_rows"]), 4)
        self.assertEqual(len(response.context["erp_executive_radar_rows"]), 4)
        maestro_row = next(item for item in response.context["erp_workflow_module_rows"] if item["module"] == "Maestro")
        self.assertEqual(maestro_row["owner"], "Maestros / DG")
        self.assertTrue(maestro_row["next_step"])
        maestro_radar = next(item for item in response.context["erp_executive_radar_rows"] if item["module"] == "Maestro")
        self.assertIn("depends_on", maestro_radar)
        self.assertIn("dominant_blocker", maestro_radar)
        self.assertIn("erp_release_gate_rows", response.context)
        self.assertIn("erp_release_gate_completion", response.context)
        critical_path = response.context["erp_critical_path_rows"]
        self.assertGreaterEqual(len(critical_path), 1)

    def test_dashboard_shows_sales_history_summary(self):
        sucursal_a = Sucursal.objects.create(codigo="SUC-A-DASH", nombre="Sucursal A")
        sucursal_b = Sucursal.objects.create(codigo="SUC-B-DASH", nombre="Sucursal B")
        branch_a = PointBranch.objects.create(external_id="DASH-A", name=sucursal_a.nombre, erp_branch=sucursal_a)
        branch_b = PointBranch.objects.create(external_id="DASH-B", name=sucursal_b.nombre, erp_branch=sucursal_b)
        receta_a = Receta.objects.create(nombre="Pastel Chocolate Dashboard", hash_contenido="hash-venta-dashboard-a")
        receta_b = Receta.objects.create(nombre="Pay Queso Dashboard", hash_contenido="hash-venta-dashboard-b")
        producto_a = PointProduct.objects.create(external_id="DASH-P-A", sku="DASHPA", name=receta_a.nombre, active=True)
        producto_b = PointProduct.objects.create(external_id="DASH-P-B", sku="DASHPB", name=receta_b.nombre, active=True)

        self._crear_venta_stage(
            branch=branch_a, product=producto_a, receta=receta_a,
            fecha=date(2026, 1, 1), cantidad=Decimal("12"), monto=Decimal("1200"),
        )
        self._crear_venta_stage(
            branch=branch_b, product=producto_b, receta=receta_b,
            fecha=date(2026, 1, 2), cantidad=Decimal("8"), monto=Decimal("800"),
        )
        self._crear_venta_stage(
            branch=branch_a, product=producto_a, receta=receta_a,
            fecha=date(2026, 1, 3), cantidad=Decimal("10"), monto=Decimal("1000"),
        )

        response = self._get_dashboard_operativo()
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Base histórica de ventas")
        self.assertContains(response, "Cobertura cerrada")
        self.assertContains(response, "Sucursales líderes")
        self.assertContains(response, "Productos líderes")
        summary = response.context["sales_history_summary"]
        self.assertTrue(summary["available"])
        self.assertEqual(summary["total_rows"], 3)
        self.assertEqual(summary["branch_count"], 2)
        self.assertEqual(summary["recipe_count"], 2)
        self.assertEqual(summary["active_days"], 3)
        self.assertEqual(summary["expected_days"], 3)
        self.assertEqual(summary["missing_days"], 0)
        self.assertEqual(summary["latest_source"], "POINT_STAGE")
        self.assertEqual(summary["top_branches"][0]["branch_code"], "DASH-A")
        critical_path = response.context["erp_critical_path_rows"]
        self.assertGreaterEqual(len(critical_path), 1)
        self.assertIn("rank", critical_path[0])
        self.assertIn("depends_on", critical_path[0])
        self.assertIn("owner", critical_path[0])
        self.assertNotContains(response, "Madurez ERP Ejecutiva")
        self.assertNotContains(response, "Avance ERP por etapa")
        self.assertNotContains(response, "Workflow ERP por módulo")
        self.assertNotContains(response, "Mesa de gobierno ERP")
        self.assertNotContains(response, "Radar ejecutivo ERP")
        self.assertNotContains(response, "Módulos complementarios ERP")
        self.assertNotContains(response, "Gobierno de módulos complementarios ERP")

    def test_dashboard_sales_history_summary_uses_canonical_source_when_stage_is_missing(self):
        sucursal = self._create_sucursal("DASHHISTV2", "Sucursal Dashboard Historico V2")
        point_branch = PointBranch.objects.create(external_id="DASHHISTV2", name=sucursal.nombre, erp_branch=sucursal)
        receta = Receta.objects.create(nombre="Pastel Historico Dashboard", hash_contenido="hash-dash-hist-v2")
        first_day = timezone.localdate() - timedelta(days=8)
        last_day = timezone.localdate() - timedelta(days=1)

        for offset, qty in enumerate([Decimal("4"), Decimal("6")]):
            sale_day = first_day + timedelta(days=offset * 7)
            PointSalesDailyCategoryFact.objects.create(
                branch=point_branch,
                sale_date=sale_day,
                sucursal_nombre=sucursal.nombre,
                categoria="Pasteles",
                total_cantidad=qty,
                total_descuento=Decimal("0"),
                total_venta=qty * Decimal("100"),
                total_impuestos=Decimal("0"),
                total_venta_neta=qty * Decimal("100"),
            )
        PointSalesDailyProductFact.objects.create(
            branch=point_branch,
            sale_date=first_day,
            point_product=PointProduct.objects.create(external_id="DASHHISTV2-P", sku="DASHHISTV2P", name="Pastel Historico Dashboard", active=True),
            producto_nombre_historico=receta.nombre,
            receta=receta,
            total_cantidad=Decimal("4"),
            total_descuento=Decimal("0"),
            total_venta=Decimal("400"),
            total_impuestos=Decimal("0"),
            total_venta_neta=Decimal("400"),
        )
        PointSalesDailyProductFact.objects.create(
            branch=point_branch,
            sale_date=last_day,
            point_product=PointProduct.objects.get(external_id="DASHHISTV2-P"),
            producto_nombre_historico=receta.nombre,
            receta=receta,
            total_cantidad=Decimal("6"),
            total_descuento=Decimal("0"),
            total_venta=Decimal("600"),
            total_impuestos=Decimal("0"),
            total_venta_neta=Decimal("600"),
        )

        summary = _build_dashboard_sales_history_summary()

        self.assertTrue(summary["available"])
        self.assertEqual(summary["source_label"], "Point directo")
        self.assertEqual(summary["total_units"], Decimal("10"))
        self.assertEqual(summary["total_amount"], Decimal("1000"))
        self.assertEqual(summary["branch_count"], 1)
        # Desde 5560164a los conteos de recetas salen de PointDailySale (stage);
        # sin stage cargado el resumen canónico reporta 0 recetas por diseño.
        self.assertEqual(summary["recipe_count"], 0)
        self.assertEqual(summary["latest_source"], "CANONICAL_V2_FACT")

    def test_dashboard_sales_history_summary_mentions_canonical_date_when_stage_lags(self):
        sucursal = self._create_sucursal("DASHLAG", "Sucursal Dashboard Lag")
        point_branch = PointBranch.objects.create(external_id="DASHLAG", name=sucursal.nombre, erp_branch=sucursal)
        stage_day = timezone.localdate() - timedelta(days=2)
        canonical_day = timezone.localdate() - timedelta(days=1)

        PointDailySale.objects.create(
            branch=point_branch,
            product=PointProduct.objects.create(external_id="DASHLAG-P", sku="DASHLAGP", name="Producto Lag", active=True),
            sale_date=stage_day,
            quantity=Decimal("5"),
            total_amount=Decimal("500"),
            source_endpoint="/Report/PrintReportes?idreporte=3",
        )
        PointSalesDailyCategoryFact.objects.create(
            branch=point_branch,
            sale_date=canonical_day,
            sucursal_nombre=sucursal.nombre,
            categoria="Pasteles",
            total_cantidad=Decimal("9"),
            total_descuento=Decimal("0"),
            total_venta=Decimal("900"),
            total_impuestos=Decimal("0"),
            total_venta_neta=Decimal("900"),
        )

        summary = _build_dashboard_sales_history_summary()

        self.assertTrue(summary["available"])
        self.assertIn(canonical_day.strftime("%d/%m/%Y"), summary["detail"])
        self.assertIn(stage_day.strftime("%d/%m/%Y"), summary["detail"])

    def test_dashboard_prioritizes_operational_daily_sections(self):
        sucursal = Sucursal.objects.create(codigo="SUC-DASH-DAY", nombre="Sucursal Diario")
        receta = Receta.objects.create(nombre="Pastel Diario Dashboard", hash_contenido="hash-dashboard-diario")
        VentaHistorica.objects.create(
            receta=receta,
            sucursal=sucursal,
            fecha=timezone.localdate() - timedelta(days=1),
            cantidad=Decimal("44"),
            tickets=12,
            monto_total=Decimal("880"),
            fuente="DASH_DAILY_TEST",
        )
        insumo = Insumo.objects.create(nombre="Insumo Daily Dashboard", activo=True)
        SolicitudCompra.objects.create(
            area="CEDIS",
            solicitante="DG",
            insumo=insumo,
            cantidad=Decimal("5"),
            fecha_requerida=timezone.localdate() - timedelta(days=1),
        )

        response = self._get_dashboard_operativo()

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Pulso operativo del día")
        self.assertContains(response, "Resumen ejecutivo del corte")
        self.assertContains(response, "Ticket promedio")
        self.assertContains(response, "Venta último cierre")
        self.assertContains(response, "Ventas recientes")
        self.assertContains(response, "Ranking comercial del corte")
        self.assertContains(response, "Producción CEDIS y cobertura")
        self.assertContains(response, "Forecast de venta y producción")
        self.assertContains(response, "Tendencia mensual de ventas")
        self.assertContains(response, "Abasto e inventario")
        self.assertContains(response, "Compras y producción")
        self.assertNotContains(response, "Ver control de implantación ERP")
        self.assertIn("daily_sales_snapshot", response.context)
        self.assertIn("purchase_snapshot", response.context)
        self.assertIn("production_snapshot", response.context)
        self.assertIn("production_summary", response.context)
        self.assertIn("forecast_summary", response.context)

    def test_dashboard_daily_sales_snapshot_uses_canonical_daily_totals_and_tops_without_stage(self):
        sucursal = self._create_sucursal("DASHSNAP", "Sucursal Snapshot Dashboard")
        point_branch = PointBranch.objects.create(external_id="DASHSNAP", name=sucursal.nombre, erp_branch=sucursal)
        receta = Receta.objects.create(nombre="Pastel Snapshot Dashboard", hash_contenido="hash-dashboard-snapshot")
        point_product = PointProduct.objects.create(
            external_id="DASHSNAP-P",
            sku="DASHSNAPP",
            name=receta.nombre,
            active=True,
        )
        latest_day = timezone.localdate() - timedelta(days=1)

        PointSalesDailyCategoryFact.objects.create(
            branch=point_branch,
            sale_date=latest_day,
            sucursal_nombre=sucursal.nombre,
            categoria="Pasteles",
            total_cantidad=Decimal("6"),
            total_descuento=Decimal("0"),
            total_venta=Decimal("600"),
            total_impuestos=Decimal("0"),
            total_venta_neta=Decimal("600"),
        )
        PointSalesDailyProductFact.objects.create(
            branch=point_branch,
            sale_date=latest_day,
            point_product=point_product,
            producto_nombre_historico=receta.nombre,
            receta=receta,
            total_cantidad=Decimal("6"),
            total_descuento=Decimal("0"),
            total_venta=Decimal("600"),
            total_impuestos=Decimal("0"),
            total_venta_neta=Decimal("600"),
        )
        closed_job = PointSyncJob.objects.create(job_type=PointSyncJob.JOB_TYPE_SALES,
            status=PointSyncJob.STATUS_SUCCESS, started_at=timezone.now(), finished_at=timezone.now())
        PointDailyBranchIndicator.objects.create(
            sync_job=closed_job,
            branch=point_branch,
            indicator_date=latest_day,
            total_amount=Decimal("610"),
            total_tickets=3,
        )

        with self._closed_cutoff_yesterday():
            snapshot = _build_dashboard_daily_sales_snapshot()

        self.assertEqual(snapshot["source_label"], "Point directo")
        self.assertEqual(snapshot["date_label"], latest_day.isoformat())
        self.assertEqual(snapshot["total_units"], Decimal("6"))
        self.assertEqual(snapshot["total_amount"], Decimal("610"))
        self.assertEqual(snapshot["total_tickets"], 3)
        self.assertEqual(snapshot["branch_count"], 1)
        self.assertEqual(snapshot["recipe_count"], 1)
        self.assertEqual(snapshot["top_branches"][0]["label"], sucursal.codigo)
        self.assertEqual(snapshot["top_products"][0]["label"], receta.nombre)

    def test_dashboard_daily_sales_snapshot_uses_canonical_previous_day_comparison_when_stage_missing(self):
        sucursal = self._create_sucursal("DASHCMP", "Sucursal Comparable Dashboard")
        point_branch = PointBranch.objects.create(external_id="DASHCMP", name=sucursal.nombre, erp_branch=sucursal)
        latest_day = timezone.localdate() - timedelta(days=1)
        comparable_day = latest_day - timedelta(days=7)

        PointSalesDailyCategoryFact.objects.create(
            branch=point_branch,
            sale_date=comparable_day,
            sucursal_nombre=sucursal.nombre,
            categoria="Pasteles",
            total_cantidad=Decimal("4"),
            total_descuento=Decimal("0"),
            total_venta=Decimal("400"),
            total_impuestos=Decimal("0"),
            total_venta_neta=Decimal("400"),
        )
        PointSalesDailyCategoryFact.objects.create(
            branch=point_branch,
            sale_date=latest_day,
            sucursal_nombre=sucursal.nombre,
            categoria="Pasteles",
            total_cantidad=Decimal("8"),
            total_descuento=Decimal("0"),
            total_venta=Decimal("800"),
            total_impuestos=Decimal("0"),
            total_venta_neta=Decimal("800"),
        )

        with self._closed_cutoff_yesterday():
            snapshot = _build_dashboard_daily_sales_snapshot()

        self.assertEqual(snapshot["comparison_label"], "Arriba")
        self.assertEqual(snapshot["comparison_tone"], "success")
        self.assertIn(comparable_day.isoformat(), snapshot["comparison_detail"])

    def test_dashboard_shows_recent_waste_snapshot(self):
        sucursal = Sucursal.objects.create(codigo="SUC-WASTE", nombre="Sucursal Merma")
        receta = Receta.objects.create(nombre="Pastel Merma Dashboard", hash_contenido="hash-dashboard-waste")
        MermaPOS.objects.create(
            receta=receta,
            sucursal=sucursal,
            fecha=timezone.localdate() - timedelta(days=1),
            cantidad=Decimal("9"),
            motivo="Dañado",
            fuente="MERMA_TEST",
        )

        response = self._get_dashboard_operativo()

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Merma sucursal y CEDIS")
        self.assertContains(response, "Sucursales con más merma")
        self.assertIn("waste_executive_summary", response.context)
        self.assertTrue(response.context["waste_executive_summary"])

    def test_dashboard_shows_branch_daily_exceptions(self):
        sucursal_a = Sucursal.objects.create(codigo="SUC-EXC-A", nombre="Sucursal Excepcion A")
        sucursal_b = Sucursal.objects.create(codigo="SUC-EXC-B", nombre="Sucursal Excepcion B")
        branch_a = PointBranch.objects.create(external_id="EXC-A", name=sucursal_a.nombre, erp_branch=sucursal_a)
        branch_b = PointBranch.objects.create(external_id="EXC-B", name=sucursal_b.nombre, erp_branch=sucursal_b)
        receta = Receta.objects.create(nombre="Pastel Excepcion Dashboard", hash_contenido="hash-dashboard-exc")
        producto = PointProduct.objects.create(external_id="EXC-P", sku="EXCP", name=receta.nombre, active=True)
        base_date = timezone.localdate() - timedelta(days=2)
        self._crear_venta_stage(
            branch=branch_a, product=producto, receta=receta,
            fecha=base_date, cantidad=Decimal("40"), monto=Decimal("1000"), tickets=10,
        )
        self._crear_venta_stage(
            branch=branch_b, product=producto, receta=receta,
            fecha=base_date, cantidad=Decimal("20"), monto=Decimal("500"), tickets=5,
        )
        self._crear_venta_stage(
            branch=branch_a, product=producto, receta=receta,
            fecha=base_date + timedelta(days=1), cantidad=Decimal("20"), monto=Decimal("450"), tickets=6,
        )
        self._crear_venta_stage(
            branch=branch_b, product=producto, receta=receta,
            fecha=base_date + timedelta(days=1), cantidad=Decimal("35"), monto=Decimal("900"), tickets=8,
        )

        response = self._get_dashboard_operativo()

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Excepciones por sucursal")
        self.assertContains(response, "Sucursal Excepcion A")
        self.assertContains(response, "Sucursal Excepcion B")
        self.assertIn("branch_daily_exception_rows", response.context)
        self.assertTrue(response.context["branch_daily_exception_rows"])
        self.assertContains(response, "Ranking comercial del corte")
        self.assertNotContains(response, "Cierre de módulos complementarios ERP")
        self.assertNotContains(response, "Entrega de módulos complementarios a downstream")
        self.assertNotContains(response, "Avance de implantación")
        self.assertNotContains(response, "Criterios de cierre ERP")
        self.assertNotContains(response, "Cadena de Cierre ERP")

    def test_dashboard_shows_product_daily_exceptions(self):
        sucursal = Sucursal.objects.create(codigo="SUC-PROD-EXC", nombre="Sucursal Producto Excepcion")
        branch = PointBranch.objects.create(external_id="PEXC", name=sucursal.nombre, erp_branch=sucursal)
        receta_a = Receta.objects.create(nombre="Pastel Producto A", hash_contenido="hash-dashboard-prod-a")
        receta_b = Receta.objects.create(nombre="Pastel Producto B", hash_contenido="hash-dashboard-prod-b")
        producto_a = PointProduct.objects.create(external_id="PEXC-A", sku="PEXCA", name=receta_a.nombre, active=True)
        producto_b = PointProduct.objects.create(external_id="PEXC-B", sku="PEXCB", name=receta_b.nombre, active=True)
        base_date = timezone.localdate() - timedelta(days=2)
        self._crear_venta_stage(
            branch=branch, product=producto_a, receta=receta_a,
            fecha=base_date, cantidad=Decimal("50"), monto=Decimal("1200"), tickets=11,
        )
        self._crear_venta_stage(
            branch=branch, product=producto_b, receta=receta_b,
            fecha=base_date, cantidad=Decimal("15"), monto=Decimal("300"), tickets=4,
        )
        self._crear_venta_stage(
            branch=branch, product=producto_a, receta=receta_a,
            fecha=base_date + timedelta(days=1), cantidad=Decimal("18"), monto=Decimal("400"), tickets=5,
        )
        self._crear_venta_stage(
            branch=branch, product=producto_b, receta=receta_b,
            fecha=base_date + timedelta(days=1), cantidad=Decimal("35"), monto=Decimal("840"), tickets=9,
        )

        response = self._get_dashboard_operativo()

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Productos con variación fuerte")
        self.assertContains(response, "Pastel Producto A")
        self.assertContains(response, "Pastel Producto B")
        self.assertIn("product_daily_exception_rows", response.context)
        self.assertTrue(response.context["product_daily_exception_rows"])

    def test_dashboard_shows_branch_weekday_comparison(self):
        sucursal_a = Sucursal.objects.create(codigo="SUC-WEEK-A", nombre="Sucursal Comparable A")
        sucursal_b = Sucursal.objects.create(codigo="SUC-WEEK-B", nombre="Sucursal Comparable B")
        branch_a = PointBranch.objects.create(external_id="WEEK-A", name=sucursal_a.nombre, erp_branch=sucursal_a)
        branch_b = PointBranch.objects.create(external_id="WEEK-B", name=sucursal_b.nombre, erp_branch=sucursal_b)
        receta = Receta.objects.create(nombre="Pastel Comparable Semana", hash_contenido="hash-dashboard-weekday")
        producto = PointProduct.objects.create(external_id="WEEK-P", sku="WEEKP", name=receta.nombre, active=True)
        latest_date = timezone.localdate() - timedelta(days=1)
        while latest_date.weekday() != 2:
            latest_date -= timedelta(days=1)
        comparable_date = latest_date - timedelta(days=7)

        self._crear_venta_stage(
            branch=branch_a, product=producto, receta=receta,
            fecha=comparable_date, cantidad=Decimal("40"), monto=Decimal("1000"), tickets=10,
        )
        self._crear_venta_stage(
            branch=branch_b, product=producto, receta=receta,
            fecha=comparable_date, cantidad=Decimal("30"), monto=Decimal("750"), tickets=8,
        )
        self._crear_venta_stage(
            branch=branch_a, product=producto, receta=receta,
            fecha=latest_date, cantidad=Decimal("22"), monto=Decimal("520"), tickets=6,
        )
        self._crear_venta_stage(
            branch=branch_b, product=producto, receta=receta,
            fecha=latest_date, cantidad=Decimal("44"), monto=Decimal("1120"), tickets=11,
        )

        response = self._get_dashboard_operativo()

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Sucursales vs mismo día de semana")
        self.assertContains(response, "Sucursal Comparable A")
        self.assertContains(response, "Sucursal Comparable B")
        self.assertIn("branch_weekday_comparison_rows", response.context)
        self.assertTrue(response.context["branch_weekday_comparison_rows"])

    def test_dashboard_shows_product_weekday_comparison(self):
        sucursal = Sucursal.objects.create(codigo="SUC-WEEK-PROD", nombre="Sucursal Comparable Producto")
        branch = PointBranch.objects.create(external_id="WKP", name=sucursal.nombre, erp_branch=sucursal)
        receta_a = Receta.objects.create(nombre="Pastel Comparable A", hash_contenido="hash-dashboard-weekly-prod-a")
        receta_b = Receta.objects.create(nombre="Pastel Comparable B", hash_contenido="hash-dashboard-weekly-prod-b")
        producto_a = PointProduct.objects.create(external_id="WKP-A", sku="WKPA", name=receta_a.nombre, active=True)
        producto_b = PointProduct.objects.create(external_id="WKP-B", sku="WKPB", name=receta_b.nombre, active=True)
        latest_date = timezone.localdate() - timedelta(days=1)
        while latest_date.weekday() != 3:
            latest_date -= timedelta(days=1)
        comparable_date = latest_date - timedelta(days=7)

        self._crear_venta_stage(
            branch=branch, product=producto_a, receta=receta_a,
            fecha=comparable_date, cantidad=Decimal("50"), monto=Decimal("1250"), tickets=11,
        )
        self._crear_venta_stage(
            branch=branch, product=producto_b, receta=receta_b,
            fecha=comparable_date, cantidad=Decimal("18"), monto=Decimal("420"), tickets=5,
        )
        self._crear_venta_stage(
            branch=branch, product=producto_a, receta=receta_a,
            fecha=latest_date, cantidad=Decimal("24"), monto=Decimal("560"), tickets=6,
        )
        self._crear_venta_stage(
            branch=branch, product=producto_b, receta=receta_b,
            fecha=latest_date, cantidad=Decimal("34"), monto=Decimal("900"), tickets=9,
        )

        response = self._get_dashboard_operativo()

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Productos vs mismo día de semana")
        self.assertContains(response, "Pastel Comparable A")
        self.assertContains(response, "Pastel Comparable B")
        self.assertIn("product_weekday_comparison_rows", response.context)
        self.assertTrue(response.context["product_weekday_comparison_rows"])

    def test_dashboard_shows_top_daily_decisions(self):
        sucursal = Sucursal.objects.create(codigo="SUC-DECISION", nombre="Sucursal Decision")
        branch = PointBranch.objects.create(external_id="DEC", name=sucursal.nombre, erp_branch=sucursal)
        receta = Receta.objects.create(nombre="Pastel Decision Diario", hash_contenido="hash-dashboard-decision")
        producto = PointProduct.objects.create(external_id="DEC-P", sku="DECP", name=receta.nombre, active=True)
        base_date = timezone.localdate() - timedelta(days=2)
        self._crear_venta_stage(
            branch=branch, product=producto, receta=receta,
            fecha=base_date, cantidad=Decimal("60"), monto=Decimal("1500"), tickets=12,
        )
        self._crear_venta_stage(
            branch=branch, product=producto, receta=receta,
            fecha=base_date + timedelta(days=1), cantidad=Decimal("20"), monto=Decimal("400"), tickets=5,
        )
        insumo = Insumo.objects.create(nombre="Insumo Decision Diario", activo=True)
        SolicitudCompra.objects.create(
            area="CEDIS",
            solicitante="DG",
            insumo=insumo,
            cantidad=Decimal("8"),
            fecha_requerida=timezone.localdate() - timedelta(days=1),
        )

        response = self._get_dashboard_operativo()

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Top decisiones del día")
        self.assertContains(response, "Liberar solicitudes vencidas")
        self.assertContains(response, "Revisar producto Pastel Decision Diario")
        self.assertIn("daily_decision_rows", response.context)
        self.assertTrue(response.context["daily_decision_rows"])

    def test_dashboard_shows_plan_supply_watchlist(self):
        unidad = UnidadMedida.objects.create(
            codigo="kg-dash-supply",
            nombre="Kilogramo Dashboard Supply",
            tipo=UnidadMedida.TIPO_MASA,
            factor_to_base=Decimal("1000"),
        )
        sucursal = Sucursal.objects.create(codigo="SUC-DASH-SUP", nombre="Sucursal Dashboard Supply")
        insumo = Insumo.objects.create(
            nombre="Chocolate Dashboard Supply",
            unidad_base=unidad,
            tipo_item=Insumo.TIPO_MATERIA_PRIMA,
            activo=True,
        )
        receta = Receta.objects.create(
            nombre="Pastel Dashboard Supply",
            hash_contenido="hash-dashboard-supply",
            tipo=Receta.TIPO_PRODUCTO_FINAL,
        )
        LineaReceta.objects.create(
            receta=receta,
            posicion=1,
            tipo_linea=LineaReceta.TIPO_NORMAL,
            insumo=insumo,
            insumo_texto=insumo.nombre,
            unidad=unidad,
            unidad_texto="kg",
            cantidad=Decimal("2"),
            match_status=LineaReceta.STATUS_AUTO,
        )
        plan = PlanProduccion.objects.create(
            nombre="Plan Dashboard Supply",
            fecha_produccion=timezone.localdate(),
            creado_por=self.user,
        )
        PlanProduccionItem.objects.create(plan=plan, receta=receta, cantidad=Decimal("5"))
        ExistenciaInsumo.objects.create(insumo=insumo, stock_actual=Decimal("1"), punto_reorden=Decimal("3"))
        VentaHistorica.objects.create(
            receta=receta,
            sucursal=sucursal,
            fecha=timezone.localdate() - timedelta(days=2),
            cantidad=Decimal("40"),
            monto_total=Decimal("800"),
            fuente="DASH_SUPPLY_TEST",
        )

        response = self._get_dashboard_operativo()

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Insumos críticos del plan")
        self.assertContains(response, "Plan Dashboard Supply")
        self.assertContains(response, "Chocolate Dashboard Supply")
        self.assertIn("supply_watchlist", response.context)
        self.assertTrue(response.context["supply_watchlist"])

    def test_budget_semaforo_usa_costo_canonico_para_variantes_en_solicitudes(self):
        unidad = UnidadMedida.objects.create(
            codigo="kg-dash-budget",
            nombre="Kilogramo Dashboard Budget",
            tipo=UnidadMedida.TIPO_MASA,
            factor_to_base=Decimal("1000"),
        )
        canonical = Insumo.objects.create(
            nombre="Mantequilla Canonica Dashboard",
            unidad_base=unidad,
            activo=True,
            codigo_point="DASH-BUDGET-001",
        )
        variant = Insumo.objects.create(
            nombre="MANTEQUILLA CANONICA DASHBOARD",
            unidad_base=unidad,
            activo=True,
        )
        CostoInsumo.objects.create(insumo=canonical, costo_unitario=Decimal("10.00"))
        SolicitudCompra.objects.create(
            area="Compras",
            solicitante="DG",
            insumo=variant,
            cantidad=Decimal("3.000"),
            fecha_requerida="2026-03-10",
        )
        PresupuestoCompraPeriodo.objects.create(
            periodo_tipo=PresupuestoCompraPeriodo.TIPO_MES,
            periodo_mes="2026-03",
            monto_objetivo=Decimal("1000.00"),
        )

        result = _compute_budget_semaforo(PresupuestoCompraPeriodo.TIPO_MES, "2026-03")
        self.assertEqual(result["estimado"], Decimal("30.00"))


class UsersAccessTests(TestCase):
    def setUp(self):
        user_model = get_user_model()
        self.departamento = Departamento.objects.create(codigo="ADM-USR", nombre="Administración Usuarios")
        self.admin = user_model.objects.create_user(
            username="admin_users",
            email="admin_users@example.com",
            password="test12345",
        )
        admin_group, _ = Group.objects.get_or_create(name=ROLE_ADMIN)
        self.admin.groups.add(admin_group)
        admin_profile, _ = UserProfile.objects.get_or_create(user=self.admin)
        admin_profile.departamento = self.departamento
        admin_profile.save(update_fields=["departamento"])

        self.compras = user_model.objects.create_user(
            username="compras_user",
            email="compras_user@example.com",
            password="test12345",
        )
        compras_group, _ = Group.objects.get_or_create(name=ROLE_COMPRAS)
        self.compras.groups.add(compras_group)

    def test_admin_can_open_users_access_page(self):
        self.client.force_login(self.admin)
        response = self.client.get(reverse("users_access"))
        self.assertEqual(response.status_code, 200)
        # El template se rediseñó en producción (sync 2e2cf70f); las secciones
        # actuales son la mesa de trabajo compacta y el panel colapsable.
        self.assertContains(response, "Crear usuario")
        self.assertContains(response, "Mesa de trabajo de usuarios")
        self.assertContains(response, "Gaps de cobertura")
        self.assertContains(response, "Gobierno, cobertura y matrices avanzadas")
        self.assertContains(response, "Cobertura operativa")
        self.assertContains(response, "Sucursales con gap")
        self.assertIn("users_operational_health_cards", response.context)
        self.assertIn("users_focus_cards", response.context)
        self.assertIn("users_stage_rows", response.context)
        self.assertIn("users_erp_governance_rows", response.context)
        self.assertIn("users_release_gate_rows", response.context)
        self.assertIn("users_release_gate_completion", response.context)
        self.assertIn("users_maturity_summary", response.context)
        self.assertIn("users_handoff_map", response.context)
        self.assertIn("owner", response.context["users_handoff_map"][0])
        self.assertIn("depends_on", response.context["users_handoff_map"][0])
        self.assertIn("exit_criteria", response.context["users_handoff_map"][0])
        self.assertIn("next_step", response.context["users_handoff_map"][0])
        self.assertIn("completion", response.context["users_handoff_map"][0])
        self.assertIn("users_trunk_chain_rows", response.context)
        self.assertIn("users_trunk_closure_cards", response.context)
        self.assertIn("users_critical_path_rows", response.context)
        self.assertIn("users_executive_radar_rows", response.context)
        self.assertIn("erp_command_center", response.context)
        self.assertIn("completion", response.context["users_trunk_chain_rows"][0])

    def test_access_catalog_covers_every_module_and_submodule(self):
        expected_keys = {module for module, _label in ACCESS_MODULES}
        expected_keys.update(
            f"{module}.{submodule}"
            for module, submodules in ACCESS_SUBMODULES.items()
            for submodule, _label in submodules
        )

        self.assertEqual(
            {module for module, _label in UserModuleAccess.MODULOS},
            expected_keys,
        )

    def test_permissions_modal_groups_submodules_under_their_module(self):
        self.client.force_login(self.admin)

        response = self.client.get(reverse("users_access"))

        self.assertEqual(response.status_code, 200)
        compras_row = next(
            row
            for row in response.context["users"]
            if row["username"] == self.compras.username
        )
        compras_access = next(
            row
            for row in compras_row["module_access_rows"]
            if row["module"] == "compras"
        )
        self.assertEqual(compras_access["input_name"], "access_compras")
        self.assertEqual(
            [row["key"] for row in compras_access["submodules"]],
            [
                "compras.dashboard",
                "compras.solicitudes",
                "compras.ordenes",
                "compras.recepciones",
            ],
        )
        self.assertContains(response, "Pestaña personalizada", count=0)
        self.assertContains(response, "Hereda del módulo o rol")

    def test_permissions_update_persists_granular_submodule_access(self):
        superuser = get_user_model().objects.create_superuser(
            username="dg_permissions",
            email="dg_permissions@example.com",
            password="test12345",
        )
        self.client.force_login(superuser)

        response = self.client.post(
            reverse("usuario_permisos_update", args=[self.compras.id]),
            {
                "access_compras": UserModuleAccess.ACCESS_NONE,
                "access_compras.dashboard": UserModuleAccess.ACCESS_VIEW,
                "access_compras.solicitudes": UserModuleAccess.ACCESS_MANAGE,
                "access_compras.ordenes": UserModuleAccess.ACCESS_MANAGE,
                "access_compras.recepciones": UserModuleAccess.ACCESS_VIEW,
            },
        )

        self.assertEqual(response.status_code, 302)
        self.assertEqual(
            dict(
                UserModuleAccess.objects.filter(
                    user=self.compras,
                    module__startswith="compras",
                ).values_list("module", "access")
            ),
            {
                "compras": UserModuleAccess.ACCESS_NONE,
                "compras.dashboard": UserModuleAccess.ACCESS_VIEW,
                "compras.solicitudes": UserModuleAccess.ACCESS_MANAGE,
                "compras.ordenes": UserModuleAccess.ACCESS_MANAGE,
                "compras.recepciones": UserModuleAccess.ACCESS_VIEW,
            },
        )
        audit = AuditLog.objects.filter(
            model="core.UserModuleAccess",
            object_id=str(self.compras.id),
        ).latest("timestamp")
        self.assertEqual(
            audit.payload["access"]["compras.solicitudes"],
            UserModuleAccess.ACCESS_MANAGE,
        )

    def test_non_admin_cannot_open_users_access_page(self):
        self.client.force_login(self.compras)
        response = self.client.get(reverse("users_access"))
        self.assertEqual(response.status_code, 403)

    def test_staff_or_superuser_sees_django_admin_shortcut(self):
        user_model = get_user_model()
        superuser = user_model.objects.create_superuser(
            username="super_admin_link",
            email="super_admin_link@example.com",
            password="test12345",
        )
        self.client.force_login(superuser)

        response = self.client.get(reverse("users_access"))

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, 'href="/admin/"')
        self.assertContains(response, 'aria-label="Panel admin"')

    def test_erp_admin_without_staff_does_not_see_django_admin_shortcut(self):
        self.client.force_login(self.admin)

        response = self.client.get(reverse("users_access"))

        self.assertEqual(response.status_code, 200)
        self.assertNotContains(response, 'href="/admin/"')

    def test_lock_compras_blocks_access_even_with_compras_role(self):
        self.assertTrue(can_view_compras(self.compras))
        profile, _ = UserProfile.objects.get_or_create(user=self.compras)
        profile.lock_compras = True
        profile.save(update_fields=["lock_compras"])
        self.assertFalse(can_view_compras(self.compras))

    def test_users_access_lists_blocked_modules_and_scope(self):
        profile, _ = UserProfile.objects.get_or_create(user=self.compras)
        profile.lock_compras = True
        profile.modo_captura_sucursal = True
        profile.save(update_fields=["lock_compras", "modo_captura_sucursal"])
        self.client.force_login(self.admin)
        response = self.client.get(reverse("users_access"))
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Captura sucursal")
        self.assertContains(response, "Compras")

    def test_users_access_can_filter_by_role(self):
        self.client.force_login(self.admin)
        response = self.client.get(reverse("users_access"), {"role": ROLE_COMPRAS})
        self.assertEqual(response.status_code, 200)
        users = response.context["users"]
        self.assertEqual(len(users), 1)
        self.assertEqual(users[0]["username"], self.compras.username)

    def test_users_access_detects_enterprise_blocker_without_departamento(self):
        self.client.force_login(self.admin)
        response = self.client.get(reverse("users_access"))
        self.assertEqual(response.status_code, 200)
        compras_row = next(row for row in response.context["users"] if row["username"] == self.compras.username)
        self.assertIn("SIN_DEPARTAMENTO", compras_row["blocker_codes"])
        self.assertEqual(compras_row["status_label"], "Bloqueado")

    def test_users_access_can_filter_by_enterprise_gap(self):
        self.client.force_login(self.admin)
        response = self.client.get(reverse("users_access"), {"enterprise_gap": "SIN_DEPARTAMENTO"})
        self.assertEqual(response.status_code, 200)
        users = response.context["users"]
        self.assertEqual(len(users), 1)
        self.assertEqual(users[0]["username"], self.compras.username)
        self.assertContains(response, "Sin departamento")
        self.assertIsNotNone(response.context["users_focus_summary"])
        self.assertContains(response, "Quitar foco")

    def test_users_access_can_filter_by_sucursal_coverage_gap(self):
        sucursal = Sucursal.objects.create(nombre="Matriz", codigo="MAT", activa=True)
        self.client.force_login(self.admin)
        response = self.client.get(reverse("users_access"), {"coverage": "sucursal", "scope_id": sucursal.id})
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Cobertura operativa")
        self.assertContains(response, "Sucursales con gap")

    def test_users_access_edit_view_shows_profile_diagnosis(self):
        self.client.force_login(self.admin)
        response = self.client.get(reverse("users_access"), {"edit": self.compras.id})
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Editar usuario")
        self.assertContains(response, "Sin departamento")
        self.assertNotContains(response, "Sin bloqueos críticos")


class RepartidorServiceWorkerMiddlewareTests(SimpleTestCase):
    @patch("core.middleware.is_repartidor_only", return_value=True)
    def test_service_worker_logistica_no_se_redirige_para_repartidor(self, _is_repartidor):
        request = RequestFactory().get("/logistica/sw.js")
        request.user = SimpleNamespace(is_authenticated=True)
        response = RepartidorOnlyMiddleware(lambda _request: SimpleNamespace(status_code=200))(request)

        self.assertEqual(response.status_code, 200)
