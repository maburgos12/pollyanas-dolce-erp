from __future__ import annotations

from decimal import Decimal, InvalidOperation
from urllib.parse import parse_qs, urljoin, urlsplit

from playwright.sync_api import TimeoutError as PlaywrightTimeoutError

from pos_bridge.browser.screenshots import capture_screenshot
from pos_bridge.browser.waits import click_first, find_first, wait_for_any
from pos_bridge.selectors.inventory_selectors import (
    BRANCH_SELECT_CANDIDATES,
    INVENTORY_TABLE_CANDIDATES,
    INSUMOS_TABLE_CANDIDATES,
    NEXT_PAGE_CANDIDATES,
    PRODUCT_CATEGORY_SELECT_CANDIDATES,
    SUPPLY_CATEGORY_SELECT_CANDIDATES,
)
from pos_bridge.selectors.menu_selectors import INVENTORY_EXISTENCES_CANDIDATES, INVENTORY_MENU_CANDIDATES
from pos_bridge.utils.exceptions import ExtractionError, NavigationError
from pos_bridge.utils.helpers import select_candidates


class PointInventoryPage:
    def __init__(self, page, bridge_settings):
        self.page = page
        self.settings = bridge_settings

    @staticmethod
    def _require_stock_location(url, origin):
        location = urlsplit(url)
        expected = (origin.scheme, origin.hostname, origin.port or (443 if origin.scheme == "https" else 80))
        actual = (location.scheme, location.hostname, location.port or (443 if location.scheme == "https" else 80))
        if (location.scheme not in ("http", "https") or actual != expected
                or location.username is not None or location.password is not None
                or location.path not in ("/Stock/Index", "/Stock/Index/")
                or location.query or location.fragment):
            raise NavigationError("Point no confirmó una ruta de inventario del mismo origen.")
        return location

    def _confirm_inventory(self, ready_selectors, origin, response=None):
        self._require_stock_location(self.page.url, origin)
        if response is not None and response.status >= 400:
            raise NavigationError("Point no confirmó la respuesta de inventario.", context={"http_status": response.status})
        wait_for_any(self.page, ready_selectors, "módulo de inventario", timeout_ms=self.settings.timeout_ms)

    def open_inventory_module(self) -> None:
        ready_selectors = (
            select_candidates(self.settings.selector_overrides, "inventory.table", INVENTORY_TABLE_CANDIDATES)
            + select_candidates(self.settings.selector_overrides, "inventory.branch_select", BRANCH_SELECT_CANDIDATES)
        )
        origin = urlsplit(self.page.url)
        base_url = (self.settings.base_url or "").rstrip("/")
        direct_failure = None
        direct_stage = "goto"
        response = None
        if base_url:
            try:
                response = self.page.goto(f"{base_url}/Stock/Index", wait_until="domcontentloaded")
                try:
                    self.page.wait_for_load_state("networkidle", timeout=self.settings.timeout_ms)
                except Exception:
                    pass
                direct_stage = "ready"
                self._confirm_inventory(ready_selectors, origin, response)
                return
            except Exception as error:
                # Store only diagnostic metadata; browser errors may contain credentials in URLs.
                direct_failure = {"stage": direct_stage, "error_type": type(error).__name__}
                if response is not None:
                    direct_failure["http_status"] = response.status

        menu_stage = "menu"
        try:
            selectors = select_candidates(
                self.settings.selector_overrides, "menu.inventory_existences", INVENTORY_EXISTENCES_CANDIDATES
            )
            target = None
            for selector in selectors:
                try:
                    links = self.page.locator(selector)
                    count = links.count()
                except Exception:
                    continue
                for index in range(count):
                    try:
                        href = links.nth(index).get_attribute("href")
                    except Exception:
                        continue
                    if href and href != "#":
                        target = self._require_stock_location(urljoin(self.page.url, href), origin)
                        break
                if target is not None:
                    break
            response = None
            if target is not None:
                # A valid module link can be hidden or covered by its accordion; no pointer action is needed.
                menu_stage = "submenu"
                response = self.page.goto(target.geturl(), wait_until="domcontentloaded")
            else:
                click_first(
                    self.page,
                    select_candidates(self.settings.selector_overrides, "menu.inventory", INVENTORY_MENU_CANDIDATES),
                    "menú de inventario",
                    timeout_ms=self.settings.timeout_ms,
                )
                menu_stage = "submenu"
                click_first(self.page, selectors, "submenú de existencias", timeout_ms=self.settings.timeout_ms)
            try:
                self.page.wait_for_load_state("networkidle", timeout=self.settings.timeout_ms)
            except Exception:
                pass
            menu_stage = "ready"
            self._confirm_inventory(ready_selectors, origin, response)
        except Exception as error:
            context = {
                **(getattr(error, "context", {}) or {}),
                "direct_navigation": direct_failure,
                "menu_navigation": {"stage": menu_stage, "error_type": type(error).__name__},
                "screenshot_path": None,
            }
            # The session manager closes the browser before the extractor handles this error.
            try:
                context["screenshot_path"] = str(capture_screenshot(self.page, self.settings, "inventory_navigation_failure"))
            except Exception as screenshot_error:
                context["screenshot_error_type"] = type(screenshot_error).__name__
            direct_label = (
                f"{direct_failure['stage']}/{direct_failure['error_type']}" if direct_failure else "no intentada"
            )
            raise NavigationError(
                f"No se pudo abrir inventario Point: directa={direct_label}; menú={menu_stage}/{type(error).__name__}.",
                context=context,
            ) from error

    def list_branches(self) -> list[dict]:
        branch_locator = find_first(
            self.page,
            select_candidates(self.settings.selector_overrides, "inventory.branch_select", BRANCH_SELECT_CANDIDATES),
            timeout_ms=1000,
        )
        if branch_locator is None:
            return []

        options = branch_locator.locator("option").evaluate_all(
            """(nodes) => nodes.map((node) => ({
                value: (node.value || "").trim(),
                label: (node.textContent || "").trim()
            }))"""
        )
        return [
            option
            for option in options
            if option.get("value")
            and option.get("label")
            and "SELECCIONE" not in str(option.get("label", "")).upper()
        ]

    def select_branch(self, branch: dict, *, require_confirmation: bool = False) -> dict:
        branch_locator = find_first(
            self.page,
            select_candidates(self.settings.selector_overrides, "inventory.branch_select", BRANCH_SELECT_CANDIDATES),
            timeout_ms=500,
        )
        if branch_locator is None:
            if branch and not require_confirmation:
                return branch
            raise NavigationError("No se encontró selector de sucursal para el módulo de inventario.")

        value = str(branch.get("value") or "").strip()
        label = str(branch.get("label") or "").strip()
        if value:
            branch_locator.select_option(value=value)
        elif label:
            branch_locator.select_option(label=label)
        else:
            raise NavigationError("La sucursal recibida no contiene value ni label.", context={"branch": branch})

        try:
            self.page.wait_for_load_state("networkidle", timeout=self.settings.timeout_ms)
        except Exception:
            pass
        self.page.wait_for_timeout(700)
        if require_confirmation:
            selected = branch_locator.evaluate(
                """element => {
                    const option = element.selectedOptions[0];
                    return option ? {value: option.value.trim(), label: option.label.trim()} : null;
                }"""
            )
            if (
                not selected
                or not selected["value"]
                or (value and selected["value"] != value)
                or (not value and selected["label"] != label)
            ):
                raise NavigationError(
                    "Point no confirmó la sucursal seleccionada para el corte de inventario.",
                    context={"requested_branch": branch, "selected_branch": selected},
                )
            return selected
        return {"value": value or label, "label": label or value}

    def list_category_options(self, kind: str = "products") -> list[dict]:
        selector_key = "inventory.product_category_select" if kind == "products" else "inventory.supply_category_select"
        selector_defaults = PRODUCT_CATEGORY_SELECT_CANDIDATES if kind == "products" else SUPPLY_CATEGORY_SELECT_CANDIDATES
        category_locator = find_first(
            self.page,
            select_candidates(self.settings.selector_overrides, selector_key, selector_defaults),
            timeout_ms=1000,
        )
        if category_locator is None:
            return []
        options = category_locator.locator("option").evaluate_all(
            """(nodes) => nodes.map((node) => ({
                value: (node.value || '').trim(),
                label: (node.textContent || '').trim()
            }))"""
        )
        return [option for option in options if option.get("label")]

    def select_category(self, option_value: str, kind: str = "products") -> None:
        selector_key = "inventory.product_category_select" if kind == "products" else "inventory.supply_category_select"
        selector_defaults = PRODUCT_CATEGORY_SELECT_CANDIDATES if kind == "products" else SUPPLY_CATEGORY_SELECT_CANDIDATES
        category_locator = find_first(
            self.page,
            select_candidates(self.settings.selector_overrides, selector_key, selector_defaults),
            timeout_ms=1000,
        )
        if category_locator is None:
            raise NavigationError(f"No se encontró selector de categoría para {kind}.")
        category_locator.select_option(value=option_value)
        try:
            self.page.wait_for_load_state("networkidle", timeout=self.settings.timeout_ms)
        except Exception:
            pass
        self.page.wait_for_timeout(900)

    def read_product_category(self, branch_id: str, category_id: str) -> dict:
        origin = urlsplit(self.page.url)
        context = {"branch_external_id": branch_id, "category_id": category_id}

        def matches(response):
            url = urlsplit(response.url)
            params = parse_qs(url.query, keep_blank_values=True)
            return (
                (url.scheme, url.netloc) == (origin.scheme, origin.netloc)
                and url.path == "/Stock/GetProductosPA"
                and response.request.method == "GET"
                and params.get("almacen") == [branch_id]
                and params.get("categoria") == [category_id]
            )

        try:
            with self.page.expect_response(matches, timeout=self.settings.timeout_ms) as pending:
                self.select_category(category_id, kind="products")
            response = pending.value
        except PlaywrightTimeoutError as exc:
            raise ExtractionError("Point no confirmó el almacén y la categoría del corte.", context=context) from exc
        if not response.ok:
            raise ExtractionError("Point rechazó la consulta de existencias.", context={**context, "status": response.status})
        try:
            records = response.json()
            if not isinstance(records, list):
                raise ValueError("Point no devolvió una lista")
            rows = []
            for record in records:
                if not isinstance(record, dict):
                    raise ValueError("Fila de Point inválida")
                fields = ("PK_articulo", "Codigo", "Nombre", "Categoria", "Cantidad", "Unidad")
                row = [str(record[field]).strip() if record.get(field) is not None else "" for field in fields]
                if not all(row[index] for index in (0, 1, 2, 4)) or not Decimal(row[4].replace(",", "")).is_finite():
                    raise ValueError("Identidad o cantidad de Point inválida")
                rows.append(row)
        except (ValueError, InvalidOperation, TypeError) as exc:
            raise ExtractionError("Point devolvió existencias con formato inválido.", context=context) from exc
        return {"headers": ["ID", "Código", "Producto", "Categoría", "Cantidad", "Unidad"], "rows": rows}

    def extract_inventory_table(self, kind: str = "products") -> dict:
        table_selector = select_candidates(
            self.settings.selector_overrides,
            "inventory.table" if kind == "products" else "inventory.supplies_table",
            INVENTORY_TABLE_CANDIDATES if kind == "products" else INSUMOS_TABLE_CANDIDATES,
        )
        next_button_selector = select_candidates(
            self.settings.selector_overrides,
            "inventory.next_button" if kind == "products" else "inventory.supplies_next_button",
            NEXT_PAGE_CANDIDATES,
        )
        direct_payload = self.page.evaluate(
            """(selectors) => {
                const cleanCell = (value) => {
                    if (value == null) return '';
                    if (typeof value !== 'string') return String(value).trim();
                    const wrapper = document.createElement('div');
                    wrapper.innerHTML = value;
                    return (wrapper.textContent || wrapper.innerText || value).trim();
                };

                for (const selector of selectors) {
                    const table = document.querySelector(selector);
                    if (!table) continue;
                    const headers = Array.from(table.querySelectorAll('thead th')).map((cell) => (cell.textContent || '').trim());
                    const tableId = table.id || '';
                    if (
                        window.jQuery
                        && window.jQuery.fn
                        && window.jQuery.fn.dataTable
                        && tableId
                        && window.jQuery.fn.dataTable.isDataTable(`#${tableId}`)
                    ) {
                        const api = window.jQuery(table).DataTable();
                        const rows = api.rows({ search: 'applied' }).data().toArray().map((row) => {
                            if (Array.isArray(row)) {
                                return row.map(cleanCell);
                            }
                            return Object.values(row || {}).map(cleanCell);
                        });
                        return { headers, rows };
                    }
                }
                return null;
            }""",
            table_selector,
        )
        if direct_payload:
            return direct_payload

        headers: list[str] = []
        rows: list[list[str]] = []

        for _ in range(self.settings.max_pages_per_branch):
            table = find_first(self.page, table_selector, timeout_ms=self.settings.timeout_ms)
            if table is None:
                raise NavigationError("No se pudo ubicar la tabla de inventario.")

            payload = table.evaluate(
                """(table) => {
                    const headerNodes = Array.from(table.querySelectorAll('thead th'));
                    const headers = headerNodes.length
                        ? headerNodes.map((cell) => (cell.textContent || '').trim())
                        : Array.from(table.querySelectorAll('tr:first-child th, tr:first-child td'))
                            .map((cell) => (cell.textContent || '').trim());
                    const bodyRows = Array.from(table.querySelectorAll('tbody tr'));
                    const sourceRows = bodyRows.length ? bodyRows : Array.from(table.querySelectorAll('tr')).slice(headers.length ? 1 : 0);
                    const rows = sourceRows.map((row) =>
                        Array.from(row.querySelectorAll('th, td')).map((cell) => (cell.textContent || '').trim())
                    );
                    return { headers, rows };
                }"""
            )
            headers = payload.get("headers") or headers
            rows.extend(payload.get("rows") or [])

            if rows and all(len(row) == 1 and (row[0] or "").strip().lower() == "no hay datos disponibles" for row in rows):
                break

            next_button = find_first(self.page, next_button_selector, timeout_ms=500)
            if next_button is None:
                break
            disabled = next_button.get_attribute("disabled")
            css_class = (next_button.get_attribute("class") or "").lower()
            aria_disabled = (next_button.get_attribute("aria-disabled") or "").lower()
            current_text = (next_button.inner_text() or "").strip().lower()
            parent_class = (next_button.locator("..").get_attribute("class") or "").lower() if next_button else ""
            if (
                disabled is not None
                or aria_disabled == "true"
                or "disabled" in css_class
                or "disabled" in parent_class
                or current_text == "anterior"
            ):
                break
            next_button.click()
            self.page.wait_for_timeout(700)

        return {"headers": headers, "rows": rows}
