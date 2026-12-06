from types import SimpleNamespace
from unittest.mock import Mock, patch

from django.test import SimpleTestCase

from pos_bridge.browser.inventory_page import PointInventoryPage
from pos_bridge.utils.exceptions import NavigationError


class PointInventoryPageTests(SimpleTestCase):
    def test_list_branches_excludes_placeholder_option(self):
        page = Mock()
        settings = SimpleNamespace(selector_overrides={})
        inventory_page = PointInventoryPage(page, settings)
        branch_locator = Mock()
        branch_locator.locator.return_value.evaluate_all.return_value = [
            {"value": "", "label": "SELECCIONE UNA SUCURSAL"},
            {"value": "1", "label": "MATRIZ"},
        ]

        with patch("pos_bridge.browser.inventory_page.find_first", return_value=branch_locator):
            branches = inventory_page.list_branches()

        self.assertEqual(branches, [{"value": "1", "label": "MATRIZ"}])

    def test_confirmed_branch_uses_the_selected_option_read_from_point(self):
        page = PointInventoryPage(Mock(), SimpleNamespace(selector_overrides={}, timeout_ms=30000))
        locator = Mock()
        locator.evaluate.return_value = {"value": "1", "label": "Matriz"}
        with patch("pos_bridge.browser.inventory_page.find_first", return_value=locator):
            selected = page.select_branch({"value": "1", "label": "Solicitud"}, require_confirmation=True)

        locator.select_option.assert_called_once_with(value="1")
        locator.evaluate.assert_called_once()
        self.assertEqual(selected, {"value": "1", "label": "Matriz"})


class PointInventoryNavigationTests(SimpleTestCase):
    def setUp(self):
        self.page = Mock()
        self.page.goto.return_value.status = 200
        self.settings = SimpleNamespace(base_url="https://point.invalid/", timeout_ms=1000, selector_overrides={})
        self.inventory = PointInventoryPage(self.page, self.settings)
        self.screenshot = patch("pos_bridge.browser.inventory_page.capture_screenshot", return_value="offline-failure.png")
        self.capture = self.screenshot.start()
        self.addCleanup(self.screenshot.stop)

    def test_direct_navigation_does_not_click_menu(self):
        with patch("pos_bridge.browser.inventory_page.wait_for_any"), patch("pos_bridge.browser.inventory_page.click_first") as click:
            self.inventory.open_inventory_module()
        click.assert_not_called()
        self.capture.assert_not_called()

    def test_successful_menu_fallback_is_preserved(self):
        self.page.goto.side_effect = TimeoutError("direct navigation failed")
        with patch("pos_bridge.browser.inventory_page.wait_for_any"), patch("pos_bridge.browser.inventory_page.click_first") as click:
            self.inventory.open_inventory_module()
        self.assertEqual(click.call_count, 2)
        self.capture.assert_not_called()

    def test_failed_fallback_preserves_direct_and_menu_stages(self):
        self.page.goto.side_effect = TimeoutError("https://point.invalid/?token=PRIVATE")
        fallback = RuntimeError("intercepted pointer events")
        with patch("pos_bridge.browser.inventory_page.click_first", side_effect=[Mock(), fallback]):
            with self.assertRaises(NavigationError) as raised:
                self.inventory.open_inventory_module()
        self.assertEqual(raised.exception.context["direct_navigation"], {"stage": "goto", "error_type": "TimeoutError"})
        self.assertEqual(raised.exception.context["menu_navigation"], {"stage": "submenu", "error_type": "RuntimeError"})
        self.assertIs(raised.exception.__cause__, fallback)
        self.assertEqual(raised.exception.context["screenshot_path"], "offline-failure.png")
        self.capture.assert_called_once_with(self.page, self.settings, "inventory_navigation_failure")
        self.assertNotIn("PRIVATE", str(raised.exception))
        self.assertNotIn("PRIVATE", str(raised.exception.context))

    def test_missing_table_preserves_http_status_before_fallback(self):
        self.page.goto.return_value.status = 503
        with patch("pos_bridge.browser.inventory_page.wait_for_any", side_effect=NavigationError("missing table")), patch("pos_bridge.browser.inventory_page.click_first", side_effect=RuntimeError("menu failed")):
            with self.assertRaises(NavigationError) as raised:
                self.inventory.open_inventory_module()
        self.assertEqual(raised.exception.context["direct_navigation"], {"stage": "ready", "error_type": "NavigationError", "http_status": 503})

    def test_menu_only_failure_does_not_invent_direct_error(self):
        self.settings.base_url = ""
        with patch("pos_bridge.browser.inventory_page.click_first", side_effect=RuntimeError("menu failed")):
            with self.assertRaises(NavigationError) as raised:
                self.inventory.open_inventory_module()
        self.assertIsNone(raised.exception.context["direct_navigation"])
        self.assertEqual(raised.exception.context["menu_navigation"]["stage"], "menu")

    def test_networkidle_timeout_does_not_prevent_ready_inventory(self):
        self.page.wait_for_load_state.side_effect = TimeoutError("background network busy")
        with patch("pos_bridge.browser.inventory_page.wait_for_any"), patch("pos_bridge.browser.inventory_page.click_first") as click:
            self.inventory.open_inventory_module()
        click.assert_not_called()
        self.capture.assert_not_called()

    def test_screenshot_failure_does_not_mask_navigation_failure(self):
        self.page.goto.side_effect = TimeoutError("navigation failed")
        self.capture.side_effect = OSError("disk full")
        with patch("pos_bridge.browser.inventory_page.click_first", side_effect=RuntimeError("menu failed")):
            with self.assertRaises(NavigationError) as raised:
                self.inventory.open_inventory_module()
        self.assertIsNone(raised.exception.context["screenshot_path"])
        self.assertEqual(raised.exception.context["screenshot_error_type"], "OSError")
        self.assertEqual(raised.exception.context["menu_navigation"]["error_type"], "RuntimeError")
