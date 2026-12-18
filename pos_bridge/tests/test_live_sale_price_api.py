from contextlib import closing, contextmanager
from decimal import Decimal
import time
from types import SimpleNamespace
from unittest.mock import patch

import requests
from django.contrib.auth import get_user_model
from django.db import connection
from django.test.utils import CaptureQueriesContext
from django.utils import timezone
from rest_framework.test import APITestCase

from pos_bridge.models import PointProduct


@contextmanager
def unavailable_lock(**kwargs):
    yield False


class LiveSalePriceApiTests(APITestCase):
    url = "/api/pos-bridge/products/sale-price/"

    def setUp(self):
        self.user = get_user_model().objects.create_user(username="price-reader")
        self.client.force_authenticate(self.user)
        self.product = PointProduct.objects.create(
            external_id="101", sku="0101", name="Pastel Fresas con Crema Chico",
            precio=Decimal("999.00"), metadata={"Cost_U": 12},
        )
        self.detail = {
            "PK": 101, "Codigo": "0101", "Nombre": self.product.name,
            "Activo": True, "Precio_default": 340.0, "Cost_U": 12, "Cost_T": 80,
        }
        self.settings_patch = patch("pos_bridge.config.load_point_bridge_settings")
        self.settings_patch.start()
        self.addCleanup(self.settings_patch.stop)
        self.login_patch = patch("pos_bridge.services.point_http_client.PointHttpSessionClient.login")
        self.login = self.login_patch.start()
        self.addCleanup(self.login_patch.stop)
        self.detail_patch = patch(
            "pos_bridge.services.point_http_client.PointHttpSessionClient.get_product_detail",
            side_effect=lambda product_id: self.detail,
        )
        self.get_detail = self.detail_patch.start()
        self.addCleanup(self.detail_patch.stop)

    def read(self, **params):
        return self.client.get(self.url, params or {"product_code": "0101"})

    def assert_unknown(self, response, status_code):
        self.assertEqual(response.status_code, status_code)
        self.assertEqual(response.data.get("status"), "UNKNOWN")
        self.assertIs(response.data["is_fresh"], False)
        self.assertIsNone(response.data["amount"])
        self.assertIsNone(response.data["checked_at"])

    def test_verified_price_uses_live_detail_and_has_no_database_writes(self):
        before = timezone.now()
        with CaptureQueriesContext(connection) as queries:
            response = self.read()
        self.assertEqual(response.status_code, 200)
        payload = response.data
        self.assertEqual(payload["status"], "VERIFIED")
        self.assertEqual(payload["amount"], "340.0")
        self.assertEqual(payload["point_product_id"], "101")
        self.assertEqual(payload["point_product_code"], "0101")
        self.assertEqual(payload["point_product_name"], self.product.name)
        self.assertEqual(payload["product_code"], "0101")
        self.assertEqual(payload["currency"], "MXN")
        self.assertEqual(payload["currency_source"], "ERP_POLICY")
        self.assertEqual(payload["source"], "ERP_POS_BRIDGE_LIVE_POINT")
        self.assertIs(payload["is_fresh"], True)
        checked_at = timezone.datetime.fromisoformat(payload["checked_at"])
        self.assertGreaterEqual(checked_at, before)
        self.assertLessEqual(checked_at, timezone.now())
        self.assertFalse(any(q["sql"].lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE")) for q in queries))
        self.product.refresh_from_db()
        self.assertEqual(self.product.precio, Decimal("999.00"))
        self.get_detail.assert_called_once_with("101")
        self.login.assert_called_once_with()

    def test_requires_authentication(self):
        self.client.force_authenticate(None)
        self.assertEqual(self.read().status_code, 401)
        self.get_detail.assert_not_called()

    def test_real_point_product_detail_identifier_returns_verified_price(self):
        self.product.name = "Pastel de Fresas Con Crema Chico"
        self.product.save()
        self.detail = {
            "PK_Producto": 101, "Codigo": "0101", "Nombre": self.product.name,
            "Activo": True, "Precio_default": 340.0,
        }
        for identifier in (101, "101"):
            with self.subTest(identifier=identifier):
                self.detail["PK_Producto"] = identifier
                response = self.read()
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.data["status"], "VERIFIED")
                self.assertEqual(response.data["point_product_id"], "101")
                self.assertEqual(response.data["amount"], "340.0")

    def test_product_detail_identifier_aliases_must_all_match(self):
        original = dict(self.detail)
        for value in (None, True, False, 145, 101.0, "0101", "١٠١", "0", [], {}):
            with self.subTest(real_identifier=value):
                self.detail = {**original, "PK_Producto": value}
                self.assert_unknown(self.read(), 502)
        for legacy_value in (None, True, 145, 101.0):
            with self.subTest(legacy_identifier=legacy_value):
                self.detail = {**original, "PK_Producto": 101, "PK": legacy_value}
                self.assert_unknown(self.read(), 502)
        self.detail = {**original, "PK_Producto": "101"}
        self.assertEqual(self.read().status_code, 200)

    def test_real_identifier_missing_invalid_or_wrong_never_falls_back_to_request(self):
        original = {key: value for key, value in self.detail.items() if key != "PK"}
        self.detail = original
        self.assert_unknown(self.read(), 502)
        for value in (None, True, False, 145, 101.0, "0101", "-101", "0", [], {}):
            with self.subTest(identifier=value):
                self.detail = {**original, "PK_Producto": value}
                self.assert_unknown(self.read(), 502)

    def test_invalid_or_missing_code_does_not_contact_point(self):
        for params in ({"product_code": ""}, {"product_code": "x" * 121}, {"other": "0101"}):
            with self.subTest(params=params):
                self.assert_unknown(self.client.get(self.url, params), 400)
        self.get_detail.assert_not_called()

    def test_unknown_inactive_and_duplicate_mappings_fail_closed(self):
        with patch("pos_bridge.services.point_http_client.PointHttpSessionClient.get_products", return_value=[]):
            self.assert_unknown(self.read(product_code="absent"), 404)
        self.product.active = False
        self.product.save()
        self.assert_unknown(self.read(), 404)
        self.product.active = True
        self.product.save()
        PointProduct.objects.create(external_id="145", sku="0101", name=self.product.name)
        self.assert_unknown(self.read(), 409)
        self.get_detail.assert_not_called()

    def test_mapping_requires_canonical_positive_point_id(self):
        for value in ("0", "-1", "01", "alias", "1.0", "١٠١"):
            with self.subTest(value=value):
                self.product.external_id = value
                self.product.save()
                self.assert_unknown(self.read(), 409)
        self.get_detail.assert_not_called()

    def test_detail_requires_exact_identity_and_explicit_active(self):
        for field, value in (
            ("PK", 145), ("PK", True), ("PK", "0101"), ("Codigo", "0145"),
            ("Nombre", "Vaso Fresas con Crema Chico"), ("Nombre", ""),
            ("Activo", False), ("Activo", 1), ("Activo", "true"), ("Activo", None),
        ):
            with self.subTest(field=field, value=value):
                original = self.detail[field]
                self.detail[field] = value
                self.assert_unknown(self.read(), 502)
                self.detail[field] = original

    def test_invalid_sale_price_never_falls_back_to_replica_or_cost(self):
        for value in (None, True, False, 0, -1, "NaN", "Infinity", "-Infinity", "invalid", {}, []):
            with self.subTest(value=value):
                self.detail["Precio_default"] = value
                self.assert_unknown(self.read(), 502)
        self.detail.pop("Precio_default")
        self.assert_unknown(self.read(), 502)

    def test_network_and_login_errors_are_generic(self):
        self.get_detail.side_effect = requests.Timeout("password=secret")
        response = self.read()
        self.assert_unknown(response, 503)
        self.assertNotIn("secret", str(response.data))
        self.get_detail.side_effect = None
        self.login.side_effect = TimeoutError("password=secret")
        response = self.read()
        self.assert_unknown(response, 503)
        self.assertNotIn("secret", str(response.data))

    def test_real_login_malformed_json_returns_unknown_service_unavailable(self):
        self.client.raise_request_exception = False
        self.login_patch.stop()
        self.settings_patch.stop()
        from pos_bridge.tests.test_point_http_client import PointHttpSessionClientTests
        settings = SimpleNamespace(base_url="https://point.test", username="reader", password="secret", timeout_ms=30000, retry_attempts=1)
        for path in ("/Account/SignIn_click", "/Account/get_workSpaces", "/Account/SetCurrentAccount", "/Account/get_acctok"):
            for payload in (None, []):
                with self.subTest(path=path, payload=payload):
                    transport = PointHttpSessionClientTests._login_transport(malformed_path=path, malformed_payload=payload)
                    with patch("pos_bridge.config.load_point_bridge_settings", return_value=settings), patch("requests.Session.request", side_effect=transport):
                        self.assert_unknown(self.read(), 503)
        self.get_detail.assert_not_called()

    def test_maya_price_read_can_use_point_while_shared_account_is_locked(self):
        from django.contrib.auth.models import Group
        from integraciones.sales_read_policy import SALES_GROUP

        self.user.groups.add(Group.objects.create(name=SALES_GROUP))
        with self.held_point_lock(), patch(
            "pos_bridge.config.maya_point_credentials",
            return_value=SimpleNamespace(base_url="https://point.test", timeout_ms=30000),
        ):
            response = self.read()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["amount"], "340.0")
        self.login.assert_called_once_with()

    def test_busy_point_lock_does_not_login(self):
        with patch("pos_bridge.services.point_account_session_lock.point_account_session_lock", unavailable_lock):
            self.assert_unknown(self.read(), 503)
        self.login.assert_not_called()
        self.get_detail.assert_not_called()

    @contextmanager
    def held_point_lock(self):
        from pos_bridge.services.point_account_session_lock import POINT_ACCOUNT_SESSION_LOCK_ID

        # Separate PostgreSQL session: the endpoint must contend with a real owner.
        with closing(connection.Database.connect(**connection.get_connection_params())) as owner:
            owner.autocommit = True
            with owner.cursor() as cursor:
                cursor.execute("SELECT pg_advisory_lock(%s)", [POINT_ACCOUNT_SESSION_LOCK_ID])
                try:
                    yield lambda: cursor.execute("SELECT pg_advisory_unlock(%s)", [POINT_ACCOUNT_SESSION_LOCK_ID])
                finally:
                    cursor.execute("SELECT pg_advisory_unlock_all()")
                    cursor.execute("SELECT pg_try_advisory_lock(%s)", [POINT_ACCOUNT_SESSION_LOCK_ID])
                    self.assertTrue(cursor.fetchone()[0], "Endpoint leaked the Point session lock")
                    cursor.execute("SELECT pg_advisory_unlock_all()")

    def test_briefly_busy_real_point_lock_waits_then_reads_live_price(self):
        from pos_bridge.services.catalog_recipe_execution import DEADLINE, remaining_seconds

        clock = [1000.0]
        with self.held_point_lock() as release:
            def wait(seconds):
                self.login.assert_not_called()
                self.get_detail.assert_not_called()
                clock[0] += seconds
                release()

            def detail(product_id):
                self.assertGreater(remaining_seconds(), 0)
                self.assertLess(remaining_seconds(), 6)
                return self.detail

            self.get_detail.side_effect = detail
            with patch("time.monotonic", side_effect=lambda: clock[0]), patch("time.sleep", side_effect=wait) as sleep:
                response = self.read()
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.data["status"], "VERIFIED")
            self.assertEqual(response.data["amount"], "340.0")
            sleep.assert_called_once_with(1)
        self.assertIsNone(DEADLINE.get())

    def test_busy_real_point_lock_exhausts_local_or_shorter_outer_deadline(self):
        from pos_bridge.services.catalog_recipe_execution import DEADLINE

        for budget in (6, 2):
            with self.subTest(budget=budget), self.held_point_lock():
                clock = [1000.0]
                outer = 1000.0 + budget if budget < 6 else None
                token = DEADLINE.set(outer)
                try:
                    def wait(seconds):
                        clock[0] += seconds

                    with patch("time.monotonic", side_effect=lambda: clock[0]), patch("time.sleep", side_effect=wait):
                        self.assert_unknown(self.read(), 503)
                    self.assertEqual(clock[0], 1000.0 + budget)
                    self.assertEqual(DEADLINE.get(), outer)
                finally:
                    DEADLINE.reset(token)
        self.login.assert_not_called()
        self.get_detail.assert_not_called()

    def test_lock_released_after_outer_deadline_never_starts_point_session(self):
        from pos_bridge.services.catalog_recipe_execution import DEADLINE

        clock = [1000.0]
        outer = 1000.5
        token = DEADLINE.set(outer)
        try:
            with self.held_point_lock() as release:
                def wait(seconds):
                    clock[0] += seconds
                    release()

                with patch("time.monotonic", side_effect=lambda: clock[0]), patch("time.sleep", side_effect=wait) as sleep:
                    self.assert_unknown(self.read(), 503)
                sleep.assert_called_once_with(1)
            self.assertEqual(DEADLINE.get(), outer)
        finally:
            DEADLINE.reset(token)
        self.login.assert_not_called()
        self.get_detail.assert_not_called()

    def test_point_read_has_local_deadline_and_preserves_outer_deadline(self):
        from pos_bridge.services.catalog_recipe_execution import DEADLINE, remaining_seconds

        def bounded_detail(product_id):
            remaining = remaining_seconds()
            self.assertIsNotNone(remaining)
            self.assertGreater(remaining, 0)
            self.assertLessEqual(remaining, 6)
            return self.detail

        self.get_detail.side_effect = bounded_detail
        self.assertEqual(self.read().status_code, 200)
        self.assertIsNone(DEADLINE.get())
        outer = time.monotonic() + 5
        token = DEADLINE.set(outer)
        try:
            self.assertEqual(self.read().status_code, 200)
            self.assertEqual(DEADLINE.get(), outer)
        finally:
            DEADLINE.reset(token)

    def test_expired_read_deadline_is_unknown_and_restored(self):
        from pos_bridge.services.catalog_recipe_execution import DEADLINE

        token = DEADLINE.set(time.monotonic() - 1)
        try:
            self.assert_unknown(self.read(), 503)
            self.assertLess(DEADLINE.get(), time.monotonic())
        finally:
            DEADLINE.reset(token)
