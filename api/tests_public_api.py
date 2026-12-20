from __future__ import annotations

import os
from datetime import timedelta
from decimal import Decimal
from uuid import uuid4
from unittest.mock import patch

from django.core.cache import cache
from django.db import DatabaseError
from django.test import override_settings
from django.urls import reverse
from django.utils import timezone
from rest_framework import status
from rest_framework.test import APITestCase

from core.models import Sucursal
from crm.models import Cliente, PedidoCliente, PickupReservation
from crm.services import PickupAvailabilityService
from integraciones.models import PublicApiAccessLog, PublicApiClient
from inventario.models import ExistenciaInsumo
from maestros.models import CostoInsumo, Insumo, UnidadMedida
from pos_bridge.models import (
    PointBranch,
    PointInsumoInventorySnapshot,
    PointInventorySnapshot,
    PointProduct,
    PointSyncJob,
)
from pos_bridge.services.live_inventory_lookup_service import PointLiveInventoryLookupError, PointLiveInventoryResult
from recetas.models import LineaReceta, Receta, RecetaCodigoPointAlias


class PublicApiTests(APITestCase):
    def setUp(self):
        cache.clear()
        # El .env local puede activar PICKUP_LIVE_POINT_LOOKUP_ENABLED y estos
        # tests terminarían consultando el Point real; se aísla el flag. Los
        # tests del lookup vivo parchean get_stock explícitamente.
        live_env = patch.dict(os.environ, {"PICKUP_LIVE_POINT_LOOKUP_ENABLED": "0"}, clear=False)
        live_env.start()
        self.addCleanup(live_env.stop)
        self.unidad_kg = UnidadMedida.objects.create(
            codigo="kg",
            nombre="Kilogramo",
            tipo=UnidadMedida.TIPO_MASA,
            factor_to_base=1000,
        )
        self.insumo = Insumo.objects.create(nombre="Azucar refinada", unidad_base=self.unidad_kg, activo=True)
        CostoInsumo.objects.create(
            insumo=self.insumo,
            costo_unitario=Decimal("23.500000"),
            source_hash=f"test-{uuid4()}",
        )
        ExistenciaInsumo.objects.create(
            insumo=self.insumo,
            stock_actual=Decimal("12.000"),
            punto_reorden=Decimal("8.000"),
        )

        self.receta = Receta.objects.create(
            nombre="Betun Vainilla API",
            tipo=Receta.TIPO_PREPARACION,
            rendimiento_cantidad=Decimal("3.000000"),
            rendimiento_unidad=self.unidad_kg,
            hash_contenido=f"hash-{uuid4()}",
        )
        LineaReceta.objects.create(
            receta=self.receta,
            posicion=1,
            insumo=self.insumo,
            insumo_texto="Azucar refinada",
            cantidad=Decimal("0.500000"),
            unidad=self.unidad_kg,
            unidad_texto="kg",
            costo_unitario_snapshot=Decimal("23.500000"),
            match_status=LineaReceta.STATUS_AUTO,
            match_method=LineaReceta.MATCH_EXACT,
        )
        # La subseccion no debe sumar al conteo de lineas en el endpoint.
        LineaReceta.objects.create(
            receta=self.receta,
            posicion=2,
            tipo_linea=LineaReceta.TIPO_SUBSECCION,
            insumo_texto="Decorado",
            cantidad=Decimal("0.050000"),
            unidad=self.unidad_kg,
            unidad_texto="kg",
            match_status=LineaReceta.STATUS_AUTO,
            match_method=LineaReceta.MATCH_SUBSECTION,
        )

        self.sucursal = Sucursal.objects.create(codigo="MATRIZ", nombre="Matriz", activa=True)
        self.point_branch = PointBranch.objects.create(
            external_id="1",
            name="Matriz",
            erp_branch=self.sucursal,
            status=PointBranch.STATUS_ACTIVE,
        )
        self.pickup_receta = Receta.objects.create(
            nombre="Pastel Selva Negra",
            codigo_point="01PSV",
            tipo=Receta.TIPO_PRODUCTO_FINAL,
            hash_contenido=f"hash-pickup-{uuid4()}",
        )
        RecetaCodigoPointAlias.objects.create(
            receta=self.pickup_receta,
            codigo_point="PASTEL-SELVA-NEGRA",
            nombre_point="Pastel Selva Negra",
        )
        self.point_product = PointProduct.objects.create(
            external_id="1001",
            sku="01PSV",
            name="Pastel Selva Negra",
            category="Pasteles",
        )
        self.snapshot_job_id = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_INVENTORY,
            status=PointSyncJob.STATUS_SUCCESS,
        ).pk
        PointInventorySnapshot.objects.create(
            branch=self.point_branch,
            product=self.point_product,
            stock=Decimal("5"),
            min_stock=Decimal("0"),
            max_stock=Decimal("0"),
            captured_at=timezone.now(),
            sync_job_id=self.snapshot_job_id,
        )

        self.public_client, self.raw_api_key = PublicApiClient.create_with_generated_key(
            nombre="Integrador QA",
            descripcion="Cliente de pruebas API publica",
        )

    def _auth_headers(self):
        return {"HTTP_X_API_KEY": self.raw_api_key}

    def test_health_public_without_key(self):
        url = reverse("api_public_health")
        response = self.client.get(url)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["status"], "ok")

    def test_insumos_requires_key(self):
        url = reverse("api_public_insumos")
        response = self.client.get(url)
        self.assertEqual(response.status_code, status.HTTP_401_UNAUTHORIZED)
        self.assertIn("X-API-Key", response.data["detail"])

    def test_insumos_with_valid_key_returns_payload_and_logs(self):
        ExistenciaInsumo.objects.create(
            insumo=self.insumo,
            almacen="ARMADO",
            stock_actual=Decimal("3.000"),
        )
        url = reverse("api_public_insumos")
        response = self.client.get(url, **self._auth_headers())
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["count"], Insumo.objects.filter(activo=True).count())
        self.assertEqual(response.data["results"][0]["nombre"], "Azucar refinada")
        self.assertIsNone(response.data["results"][0]["stock_actual"])
        self.assertEqual(response.data["results"][0]["inventario_fuente"], "POINT")
        self.assertEqual(response.data["results"][0]["costo_unitario"], "23.500000")
        self.assertTrue(PublicApiAccessLog.objects.filter(client=self.public_client, endpoint=url).exists())

    def test_insumos_preserva_base_y_expone_presentacion_kg(self):
        gram = UnidadMedida.objects.create(
            codigo="g",
            nombre="Gramo API pública",
            tipo=UnidadMedida.TIPO_MASA,
        )
        insumo = Insumo.objects.create(
            nombre="Azucar mascabado pública",
            codigo_point="011-PUBLIC",
            unidad_base=gram,
            activo=True,
        )
        ExistenciaInsumo.objects.create(
            insumo=insumo,
            almacen="ALMACEN_1",
            punto_reorden=Decimal("60000"),
        )
        branch = PointBranch.objects.create(external_id="9", name="Almacen")
        job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_INVENTORY,
            status=PointSyncJob.STATUS_SUCCESS,
            parameters={"canonical_insumo_inventory": True},
            result_summary={"locations": {"ALMACEN": {"rows": 1, "snapshots": 1}}},
        )
        PointInsumoInventorySnapshot.objects.create(
            branch=branch,
            insumo=insumo,
            point_code=insumo.codigo_point,
            point_name=insumo.nombre,
            point_quantity=Decimal("20"),
            point_unit="KG",
            quantity_base=Decimal("20000"),
            captured_at=timezone.now(),
            sync_job=job,
        )
        cache.clear()

        response = self.client.get(
            reverse("api_public_insumos"),
            {"q": "mascabado pública"},
            **self._auth_headers(),
        )

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        row = response.data["results"][0]
        self.assertEqual(Decimal(row["stock_actual"]), Decimal("20000"))
        self.assertEqual(row["unidad"], "g")
        self.assertEqual(Decimal(row["stock_actual_presentacion"]), Decimal("20"))
        self.assertEqual(Decimal(row["punto_reorden_presentacion"]), Decimal("60"))
        self.assertEqual(row["unidad_presentacion"], "kg")

    def test_insumos_with_invalid_key_returns_401(self):
        url = reverse("api_public_insumos")
        response = self.client.get(url, HTTP_X_API_KEY="pk_invalid_key")
        self.assertEqual(response.status_code, status.HTTP_401_UNAUTHORIZED)

    @override_settings(PUBLIC_API_RATE_LIMIT_PER_MINUTE=1)
    def test_insumos_rate_limit_returns_429(self):
        url = reverse("api_public_insumos")
        first = self.client.get(url, **self._auth_headers())
        self.assertEqual(first.status_code, status.HTTP_200_OK)

        second = self.client.get(url, **self._auth_headers())
        self.assertEqual(second.status_code, status.HTTP_429_TOO_MANY_REQUESTS)
        self.assertIn("Límite", second.data["detail"])

    def test_recetas_returns_tipo_and_line_count(self):
        url = reverse("api_public_recetas")
        response = self.client.get(url, **self._auth_headers())
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["count"], Receta.objects.count())
        row = response.data["results"][0]
        self.assertEqual(row["tipo_producto"], Receta.TIPO_PREPARACION)
        self.assertEqual(row["lineas"], 1)

    def test_resumen_returns_global_counts(self):
        url = reverse("api_public_resumen")
        response = self.client.get(url, **self._auth_headers())
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["insumos_activos"], Insumo.objects.filter(activo=True).count())
        self.assertEqual(response.data["recetas_activas"], Receta.objects.count())

    def test_resumen_agrupa_stock_y_usa_umbral_de_almacen_1(self):
        existencia = ExistenciaInsumo.objects.get(insumo=self.insumo, almacen="ALMACEN_1")
        existencia.stock_actual = Decimal("2")
        existencia.punto_reorden = Decimal("5")
        existencia.save(update_fields=["stock_actual", "punto_reorden"])
        ExistenciaInsumo.objects.create(
            insumo=self.insumo,
            almacen="ARMADO",
            stock_actual=Decimal("4"),
            punto_reorden=Decimal("100"),
        )

        response = self.client.get(reverse("api_public_resumen"), **self._auth_headers())

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["alertas_stock"], 0)
        self.assertEqual(response.data["stock_critico"], 0)
        self.assertEqual(
            response.data["inventario_point_no_disponible"],
            Insumo.objects.filter(activo=True).count(),
        )

    def test_pedidos_create_creates_cliente_and_pedido(self):
        url = reverse("api_public_pedidos_create")
        payload = {
            "cliente_nombre": "Sucursal Centro",
            "descripcion": "Pedido publico de prueba",
            "sucursal": "MATRIZ",
            "prioridad": PedidoCliente.PRIORIDAD_ALTA,
            "monto_estimado": "1250.50",
            "fecha_compromiso": "2026-02-25",
        }
        response = self.client.post(url, payload, format="json", **self._auth_headers())
        self.assertEqual(response.status_code, status.HTTP_201_CREATED)
        self.assertTrue(Cliente.objects.filter(nombre="Sucursal Centro").exists())
        pedido = PedidoCliente.objects.get(id=response.data["id"])
        self.assertEqual(pedido.prioridad, PedidoCliente.PRIORIDAD_ALTA)
        self.assertEqual(str(pedido.monto_estimado), "1250.50")
        self.assertIsNotNone(pedido.fecha_compromiso)
        self.assertEqual(pedido.sucursal_ref_id, self.sucursal.id)
        self.assertEqual(pedido.sucursal, self.sucursal.nombre)

    def test_pedidos_create_resolves_point_branch_alias_to_erp_sucursal(self):
        url = reverse("api_public_pedidos_create")
        payload = {
            "cliente_nombre": "Cliente Alias Point",
            "descripcion": "Pedido desde alias Point",
            "sucursal": self.point_branch.external_id,
        }
        response = self.client.post(url, payload, format="json", **self._auth_headers())
        self.assertEqual(response.status_code, status.HTTP_201_CREATED)
        pedido = PedidoCliente.objects.get(id=response.data["id"])
        self.assertEqual(pedido.sucursal_ref_id, self.sucursal.id)
        self.assertEqual(pedido.sucursal, self.sucursal.nombre)

    def test_pedidos_create_invalid_fecha_compromiso_returns_400(self):
        url = reverse("api_public_pedidos_create")
        payload = {
            "cliente_nombre": "Sucursal Norte",
            "descripcion": "Pedido invalido",
            "fecha_compromiso": "25/02/2026",
        }
        response = self.client.post(url, payload, format="json", **self._auth_headers())
        self.assertEqual(response.status_code, status.HTTP_400_BAD_REQUEST)
        self.assertIn("fecha_compromiso", response.data["detail"])

    @override_settings(
        PICKUP_AVAILABILITY_FRESHNESS_MINUTES=20,
        PICKUP_STOCK_BUFFER_DEFAULT="1",
        PICKUP_LOW_STOCK_THRESHOLD="2",
        PICKUP_RESERVATION_TTL_MINUTES=15,
    )
    def test_pickup_availability_returns_available_for_branch(self):
        url = reverse("api_public_pickup_availability")
        response = self.client.get(
            url,
            {"product_code": "01PSV", "branch_code": "MATRIZ", "quantity": "1"},
            **self._auth_headers(),
        )
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["status"], "AVAILABLE")
        self.assertEqual(response.data["available_to_promise"], "4.000")
        self.assertTrue(response.data["available"])

    @override_settings(
        PICKUP_AVAILABILITY_FRESHNESS_MINUTES=20,
        PICKUP_STOCK_BUFFER_DEFAULT="1",
        PICKUP_LOW_STOCK_THRESHOLD="2",
        PICKUP_RESERVATION_TTL_MINUTES=15,
    )
    def test_pickup_availability_matches_point_product_name_when_code_lives_in_name_field(self):
        self.point_product.sku = "1001"
        self.point_product.name = "01PSV"
        self.point_product.save(update_fields=["sku", "name", "normalized_name", "updated_at"])

        url = reverse("api_public_pickup_availability")
        response = self.client.get(
            url,
            {"product_code": "01PSV", "branch_code": "MATRIZ", "quantity": "1"},
            **self._auth_headers(),
        )
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["status"], "AVAILABLE")
        self.assertIsNotNone(response.data["captured_at"])
        self.assertIsNotNone(response.data["snapshot_age_seconds"])
        self.assertEqual(response.data["available_to_promise"], "4.000")

    @override_settings(
        PICKUP_AVAILABILITY_FRESHNESS_MINUTES=20,
        PICKUP_STOCK_BUFFER_DEFAULT="1",
        PICKUP_LOW_STOCK_THRESHOLD="2",
        PICKUP_RESERVATION_TTL_MINUTES=15,
    )
    def test_pickup_availability_resolves_product_by_point_display_name(self):
        url = reverse("api_public_pickup_availability")
        response = self.client.get(
            url,
            {"product_code": "Pastel Selva Negra", "branch_code": "MATRIZ", "quantity": "1"},
            **self._auth_headers(),
        )
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["status"], "AVAILABLE")
        self.assertEqual(response.data["product_code"], "01PSV")

    @override_settings(
        PICKUP_AVAILABILITY_FRESHNESS_MINUTES=20,
        PICKUP_STOCK_BUFFER_DEFAULT="1",
        PICKUP_LOW_STOCK_THRESHOLD="2",
        PICKUP_RESERVATION_TTL_MINUTES=15,
    )
    def test_pickup_availability_resolves_branch_by_visible_label(self):
        url = reverse("api_public_pickup_availability")
        response = self.client.get(
            url,
            {"product_code": "01PSV", "branch_code": "Sucursal Matriz - Guasave", "quantity": "1"},
            **self._auth_headers(),
        )
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["status"], "AVAILABLE")
        self.assertEqual(response.data["branch_code"], "MATRIZ")

    def test_pickup_availability_ignores_preparacion_codes(self):
        self.pickup_receta.tipo = Receta.TIPO_PREPARACION
        self.pickup_receta.save(update_fields=["tipo"])

        url = reverse("api_public_pickup_availability")
        response = self.client.get(
            url,
            {"product_code": "01PSV", "branch_code": "MATRIZ", "quantity": "1"},
            **self._auth_headers(),
        )
        self.assertEqual(response.status_code, status.HTTP_400_BAD_REQUEST)
        self.assertEqual(response.data["code"], "product_not_found")

    @override_settings(
        PICKUP_AVAILABILITY_FRESHNESS_MINUTES=20,
        PICKUP_STOCK_BUFFER_DEFAULT="1",
        PICKUP_LOW_STOCK_THRESHOLD="2",
        PICKUP_RESERVATION_TTL_MINUTES=15,
    )
    def test_pickup_reservation_create_and_confirm_creates_order(self):
        reserve_url = reverse("api_public_pickup_reservations")
        reserve_response = self.client.post(
            reserve_url,
            {
                "product_code": "01PSV",
                "branch_code": "MATRIZ",
                "quantity": "2",
                "cliente_nombre": "Cliente Pickup",
                "external_reference": "WEB-ORDER-1001",
            },
            format="json",
            **self._auth_headers(),
        )
        self.assertEqual(reserve_response.status_code, status.HTTP_201_CREATED)
        token = reserve_response.data["reservation_token"]

        confirm_url = reverse("api_public_pickup_reservations_confirm", kwargs={"token": token})
        confirm_response = self.client.post(
            confirm_url,
            {
                "cliente_nombre": "Cliente Pickup",
                "descripcion": "Pedido pickup web",
                "monto_estimado": "899.00",
                "fecha_compromiso": "2026-03-18",
            },
            format="json",
            **self._auth_headers(),
        )
        self.assertEqual(confirm_response.status_code, status.HTTP_201_CREATED)
        pedido = PedidoCliente.objects.get(id=confirm_response.data["pedido_id"])
        self.assertEqual(pedido.sucursal_ref_id, self.sucursal.id)
        self.assertEqual(pedido.pickup_reservation.token, token)
        self.assertEqual(pedido.estatus, PedidoCliente.ESTATUS_CONFIRMADO)

    @override_settings(
        PICKUP_AVAILABILITY_FRESHNESS_MINUTES=20,
        PICKUP_STOCK_BUFFER_DEFAULT="1",
        PICKUP_LOW_STOCK_THRESHOLD="2",
        PICKUP_RESERVATION_TTL_MINUTES=15,
    )
    def test_pickup_reservation_release_returns_refund_required_for_confirmed(self):
        reserve_url = reverse("api_public_pickup_reservations")
        reserve_response = self.client.post(
            reserve_url,
            {
                "product_code": "01PSV",
                "branch_code": "MATRIZ",
                "quantity": "1",
                "cliente_nombre": "Cliente Pickup",
                "external_reference": "WEB-ORDER-1002",
            },
            format="json",
            **self._auth_headers(),
        )
        token = reserve_response.data["reservation_token"]
        confirm_url = reverse("api_public_pickup_reservations_confirm", kwargs={"token": token})
        self.client.post(
            confirm_url,
            {
                "cliente_nombre": "Cliente Pickup",
                "descripcion": "Pedido pickup web",
            },
            format="json",
            **self._auth_headers(),
        )

        release_url = reverse("api_public_pickup_reservations_release", kwargs={"token": token})
        release_response = self.client.post(
            release_url,
            {"reason": "Sin stock real en sucursal"},
            format="json",
            **self._auth_headers(),
        )
        self.assertEqual(release_response.status_code, status.HTTP_200_OK)
        self.assertTrue(release_response.data["refund_required"])

    @override_settings(
        PICKUP_AVAILABILITY_FRESHNESS_MINUTES=1,
        POINT_BRIDGE_SYNC_INTERVAL_HOURS=0,
        PICKUP_STOCK_BUFFER_DEFAULT="1",
        PICKUP_LOW_STOCK_THRESHOLD="2",
        PICKUP_RESERVATION_TTL_MINUTES=15,
    )
    def test_pickup_availability_returns_unknown_when_snapshot_is_stale(self):
        PointInventorySnapshot.objects.all().update(captured_at=timezone.now() - timedelta(minutes=5))
        url = reverse("api_public_pickup_availability")
        with patch.dict(os.environ, {"POS_BRIDGE_REALTIME_INTERVAL_MINUTES": "0"}, clear=False):
            response = self.client.get(
                url,
                {"product_code": "01PSV", "branch_code": "MATRIZ", "quantity": "1"},
                **self._auth_headers(),
            )
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["status"], "UNKNOWN")
        self.assertFalse(response.data["available"])

    @override_settings(
        SECURE_SSL_REDIRECT=False,
        PICKUP_AVAILABILITY_FRESHNESS_MINUTES=1,
        PICKUP_STOCK_BUFFER_DEFAULT="1",
        PICKUP_LOW_STOCK_THRESHOLD="2",
        PICKUP_RESERVATION_TTL_MINUTES=15,
        PICKUP_AVAILABILITY_RESPONSE_CACHE_SECONDS=0,
    )
    def test_pickup_availability_prefers_live_point_stock(self):
        self.sucursal.codigo = "CRUCERO"
        self.sucursal.nombre = "Sucursal Bamoa"
        self.sucursal.save(update_fields=["codigo", "nombre"])
        self.point_branch.external_id = "Bamoa"
        self.point_branch.name = "Bamoa"
        self.point_branch.save(update_fields=["external_id", "name"])
        PointInventorySnapshot.objects.all().update(captured_at=timezone.now() - timedelta(minutes=5), stock=Decimal("0"))
        live_result = PointLiveInventoryResult(
            product_code="POINT-SOURCE-CODE",
            product_name="Point source product",
            point_product_id="101",
            point_branch_id="2",
            point_branch_name="Bamoa",
            stock_qty=Decimal("7"),
            captured_at=timezone.now(),
            raw_payload={"Cantidad": 7, "Sucursal": "Bamoa"},
        )

        with patch("pos_bridge.services.live_inventory_lookup_service.PointLiveInventoryLookupService.get_stock", return_value=live_result):
            response = self.client.get(
                reverse("api_public_pickup_availability"),
                {"product_code": "01PSV", "branch_code": "Bamoa", "quantity": "1"},
                **self._auth_headers(),
            )

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["status"], "AVAILABLE")
        self.assertEqual(response.data["source"], "ERP_POS_BRIDGE_LIVE_POINT")
        self.assertEqual(response.data["available_to_promise"], "6")
        self.assertEqual(response.data["branch_code"], "CRUCERO")
        self.assertIn("point_branch_id", response.data)
        self.assertEqual(response.data["point_branch_id"], "2")
        self.assertEqual(response.data["point_branch_name"], "Bamoa")
        self.assertEqual(response.data["point_product_id"], "101")
        self.assertEqual(response.data["point_product_code"], "POINT-SOURCE-CODE")
        self.assertEqual(response.data["point_product_name"], "Point source product")

    def test_maya_can_read_only_the_verified_pay_ingredients(self):
        url = reverse("api_public_pickup_availability")
        query = {"ingredient_code": "017", "branch_code": "MATRIZ"}
        response = self.client.get(url, query, **self._auth_headers())
        self.assertEqual(response.status_code, status.HTTP_403_FORBIDDEN)

        self.public_client.capabilities = [PublicApiClient.CAPABILITY_SALES_READ_ONLY]
        self.public_client.save(update_fields=["capabilities"])
        response = self.client.get(url, {**query, "ingredient_code": "999"}, **self._auth_headers())
        self.assertEqual(response.status_code, status.HTTP_400_BAD_REQUEST)

        result = PointLiveInventoryResult(
            product_code="017", product_name="Fresa Fresca", point_product_id="17",
            point_branch_id="", point_branch_name="", stock_qty=Decimal("1285.09"),
            captured_at=timezone.now(), raw_payload={"Unidad": "KG", "Costo": 152.64},
        )
        path = "pos_bridge.services.live_inventory_lookup_service.PointLiveInventoryLookupService.get_stock"
        with patch(path, return_value=result) as lookup:
            response = self.client.get(url, query, **self._auth_headers())
        lookup.assert_called_once_with(
            product_codes=["017"], sucursal=self.sucursal, point_branch=self.point_branch, maya_ingredient=True,
        )
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["point_ingredient_code"], "017")
        self.assertEqual(response.data["quantity"], "1285.09")
        self.assertEqual(response.data["unit"], "KG")
        self.assertNotIn("Costo", response.data)

        for ingredient_code in ("0317", "01GP13"):
            with self.subTest(ingredient_code=ingredient_code):
                with patch(path, return_value=None) as lookup:
                    response = self.client.get(url, {**query, "ingredient_code": ingredient_code}, **self._auth_headers())
                self.assertEqual(response.status_code, status.HTTP_503_SERVICE_UNAVAILABLE)
                lookup.assert_called_once_with(
                    product_codes=[ingredient_code], sucursal=self.sucursal, point_branch=self.point_branch,
                    maya_ingredient=True,
                )

        with patch(path, side_effect=PointLiveInventoryLookupError("Point timeout")):
            response = self.client.get(url, query, **self._auth_headers())
        self.assertEqual(response.status_code, status.HTTP_503_SERVICE_UNAVAILABLE)
        self.assertNotIn("quantity", response.data)

    def test_checkout_combines_flavor_ingredients_by_branch_without_exposing_balances(self):
        url = reverse("api_public_pickup_availability")
        query = {"branch_code": "MATRIZ", "pay_flavors": '[["0001","fresa",1],["0001","galleta-cajeta",2]]'}
        path = "pos_bridge.services.live_inventory_lookup_service.PointLiveInventoryLookupService.get_stock"

        def read(*, product_codes, sucursal, point_branch, maya_ingredient):
            self.assertEqual(sucursal, self.sucursal)
            self.assertEqual(point_branch, self.point_branch)
            self.assertTrue(maya_ingredient)
            code = product_codes[0]
            return PointLiveInventoryResult(
                code, code, "17", "4", "Matriz", Decimal(balances[code]),
                timezone.now(), {"Unidad": "KG"},
            )

        balances = {"017": "0.4", "0317": "0.72", "01GP13": "0.09"}
        with patch(path, side_effect=read) as lookup:
            response = self.client.get(url, query, **self._auth_headers())
        self.assertEqual((response.status_code, response.data), (200, {"status": "AVAILABLE"}))
        self.assertEqual(lookup.call_count, 3)

        balances["01GP13"] = "0.089"
        with patch(path, side_effect=read):
            response = self.client.get(url, query, **self._auth_headers())
        self.assertEqual((response.status_code, response.data), (200, {"status": "OUT_OF_STOCK"}))

        with patch(path, side_effect=PointLiveInventoryLookupError("Point no disponible")):
            response = self.client.get(url, query, **self._auth_headers())
        self.assertEqual((response.status_code, response.data), (503, {"status": "UNKNOWN"}))

        response = self.client.get(url, {**query, "pay_flavors": '[[[], "fresa", 1]]'}, **self._auth_headers())
        self.assertEqual(response.status_code, 400)

    @override_settings(
        SECURE_SSL_REDIRECT=False,
        PICKUP_AVAILABILITY_FRESHNESS_MINUTES=1,
        PICKUP_STOCK_BUFFER_DEFAULT="1",
        PICKUP_LOW_STOCK_THRESHOLD="2",
        PICKUP_RESERVATION_TTL_MINUTES=15,
        PICKUP_AVAILABILITY_RESPONSE_CACHE_SECONDS=0,
    )
    def test_pickup_availability_falls_back_to_snapshot_when_live_point_fails(self):
        PointInventorySnapshot.objects.all().update(captured_at=timezone.now() - timedelta(minutes=5), stock=Decimal("5"))

        with patch(
            "pos_bridge.services.live_inventory_lookup_service.PointLiveInventoryLookupService.get_stock",
            side_effect=PointLiveInventoryLookupError("Point timeout"),
        ):
            response = self.client.get(
                reverse("api_public_pickup_availability"),
                {"product_code": "01PSV", "branch_code": "MATRIZ", "quantity": "1"},
                **self._auth_headers(),
            )

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["status"], "UNKNOWN")
        self.assertEqual(response.data["source"], "ERP_POS_BRIDGE")
        self.assertEqual(response.data["available_to_promise"], "4.000")
        for field in ("point_product_id", "point_product_code", "point_product_name", "point_branch_id", "point_branch_name"):
            self.assertIn(field, response.data)
            self.assertIsNone(response.data[field])

    @override_settings(
        PICKUP_AVAILABILITY_FRESHNESS_MINUTES=20,
        POINT_BRIDGE_SYNC_INTERVAL_HOURS=24,
        PICKUP_STOCK_BUFFER_DEFAULT="1",
        PICKUP_LOW_STOCK_THRESHOLD="2",
        PICKUP_RESERVATION_TTL_MINUTES=15,
    )
    def test_pickup_availability_does_not_offer_stock_when_point_returns_another_sku(self):
        PointInventorySnapshot.objects.all().update(captured_at=timezone.now(), stock=Decimal("5"))
        client_path = "pos_bridge.services.live_inventory_lookup_service.PointHttpSessionClient"
        with patch.dict(os.environ, {"PICKUP_LIVE_POINT_LOOKUP_ENABLED": "1"}), patch(client_path) as factory:
            point = factory.return_value.__enter__.return_value
            point.get_product_stock.return_value = [{"PK_Sucursal": 1, "Cantidad": 9}]
            for row in (
                {"PK": 99, "Codigo": "OTRO-SKU"},
                {"PK": 99, "Codigo": "OTRO-SKU", "Codigo_Barra": "01PSV"},
                {"PK": 99, "Codigo": "01-PSV"},
                {"PK": 99},
            ):
                with self.subTest(row=row):
                    cache.clear()
                    point.get_stock_products.return_value = [row]
                    response = self.client.get(
                        reverse("api_public_pickup_availability"),
                        {"product_code": "01PSV", "branch_code": "MATRIZ", "quantity": "1"},
                        **self._auth_headers(),
                    )
                    self.assertEqual(response.status_code, status.HTTP_200_OK)
                    self.assertEqual(response.data["status"], "UNKNOWN")
                    self.assertFalse(response.data["available"])
                    self.assertFalse(response.data["is_fresh"])
                    self.assertEqual(Decimal(response.data["available_to_promise"]), Decimal("0"))
                    self.assertIsNone(response.data["point_product_id"])
            point.get_product_stock.assert_not_called()

    @override_settings(
        PICKUP_AVAILABILITY_FRESHNESS_MINUTES=20,
        POINT_BRIDGE_SYNC_INTERVAL_HOURS=24,
        PICKUP_STOCK_BUFFER_DEFAULT="1",
        PICKUP_LOW_STOCK_THRESHOLD="2",
        PICKUP_RESERVATION_TTL_MINUTES=15,
    )
    def test_pickup_availability_does_not_expand_freshness_to_daily_sync_window(self):
        PointInventorySnapshot.objects.all().update(captured_at=timezone.now() - timedelta(hours=6))
        url = reverse("api_public_pickup_availability")
        with patch.dict(os.environ, {"POS_BRIDGE_REALTIME_INTERVAL_MINUTES": "10"}, clear=False):
            response = self.client.get(
                url,
                {"product_code": "01PSV", "branch_code": "MATRIZ", "quantity": "1"},
                **self._auth_headers(),
            )
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["status"], "UNKNOWN")
        self.assertFalse(response.data["is_fresh"])

    @override_settings(
        PICKUP_AVAILABILITY_FRESHNESS_MINUTES=5,
        POINT_BRIDGE_SYNC_INTERVAL_HOURS=24,
        PICKUP_STOCK_BUFFER_DEFAULT="1",
        PICKUP_LOW_STOCK_THRESHOLD="2",
        PICKUP_RESERVATION_TTL_MINUTES=15,
    )
    def test_pickup_availability_uses_realtime_interval_as_floor(self):
        PointInventorySnapshot.objects.all().update(captured_at=timezone.now() - timedelta(minutes=8))
        url = reverse("api_public_pickup_availability")
        with patch.dict(os.environ, {"POS_BRIDGE_REALTIME_INTERVAL_MINUTES": "10"}, clear=False):
            response = self.client.get(
                url,
                {"product_code": "01PSV", "branch_code": "MATRIZ", "quantity": "1"},
                **self._auth_headers(),
            )
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["status"], "AVAILABLE")
        self.assertTrue(response.data["is_fresh"])

    @override_settings(
        PICKUP_AVAILABILITY_FRESHNESS_MINUTES=20,
        POINT_BRIDGE_SYNC_INTERVAL_HOURS=24,
        PICKUP_STOCK_BUFFER_DEFAULT="1",
        PICKUP_LOW_STOCK_THRESHOLD="2",
        PICKUP_RESERVATION_TTL_MINUTES=15,
    )
    def test_pickup_availability_uses_point_branch_with_latest_snapshot(self):
        stale_branch = PointBranch.objects.create(
            external_id="Matriz",
            name="Matriz",
            status=PointBranch.STATUS_ACTIVE,
            erp_branch=self.sucursal,
        )
        stale_job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_INVENTORY,
            status=PointSyncJob.STATUS_SUCCESS,
        )
        PointInventorySnapshot.objects.create(
            branch=stale_branch,
            product=self.point_product,
            stock=Decimal("0"),
            min_stock=Decimal("1"),
            max_stock=Decimal("8"),
            captured_at=timezone.now() - timedelta(days=3),
            sync_job=stale_job,
        )

        url = reverse("api_public_pickup_availability")
        response = self.client.get(
            url,
            {"product_code": "01PSV", "branch_code": "MATRIZ", "quantity": "1"},
            **self._auth_headers(),
        )
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["status"], "AVAILABLE")
        self.assertEqual(response.data["available_to_promise"], "4.000")

    def test_pickup_availability_rejects_branch_with_future_opening_date(self):
        self.sucursal.activa = True
        self.sucursal.fecha_apertura = timezone.localdate() + timedelta(days=7)
        self.sucursal.save(update_fields=["activa", "fecha_apertura"])

        url = reverse("api_public_pickup_availability")
        response = self.client.get(
            url,
            {"product_code": "01PSV", "branch_code": "MATRIZ", "quantity": "1"},
            **self._auth_headers(),
        )
        self.assertEqual(response.status_code, status.HTTP_400_BAD_REQUEST)
        self.assertEqual(response.data["code"], "branch_not_found")

    @override_settings(PICKUP_AVAILABILITY_RESPONSE_CACHE_SECONDS=3)
    def test_pickup_availability_uses_short_response_cache_for_repeated_reads(self):
        url = reverse("api_public_pickup_availability")
        availability = PickupAvailabilityService().get_availability(
            product_code="01PSV",
            branch_code="MATRIZ",
            quantity="1",
        )
        with patch("api.public_views.PickupAvailabilityService.get_availability") as mocked_get:
            mocked_get.return_value = availability
            first = self.client.get(
                url,
                {"product_code": "01PSV", "branch_code": "MATRIZ", "quantity": "1"},
                **self._auth_headers(),
            )
            second = self.client.get(
                url,
                {"product_code": "01PSV", "branch_code": "MATRIZ", "quantity": "1"},
                **self._auth_headers(),
            )
        self.assertEqual(first.status_code, status.HTTP_200_OK)
        self.assertEqual(second.status_code, status.HTTP_200_OK)
        self.assertEqual(mocked_get.call_count, 1)

    @override_settings(PICKUP_AVAILABILITY_RESPONSE_CACHE_SECONDS=0)
    def test_pickup_availability_returns_503_when_inventory_query_times_out(self):
        url = reverse("api_public_pickup_availability")
        with patch(
            "api.public_views.PickupAvailabilityService.get_availability",
            side_effect=DatabaseError("canceling statement due to statement timeout"),
        ):
            response = self.client.get(
                url,
                {"product_code": "01PSV", "branch_code": "MATRIZ", "quantity": "1"},
                **self._auth_headers(),
            )
        self.assertEqual(response.status_code, status.HTTP_503_SERVICE_UNAVAILABLE)
        self.assertEqual(response.data["code"], "inventory_timeout")

    @override_settings(PICKUP_AVAILABILITY_RESPONSE_CACHE_SECONDS=0, PICKUP_STOCK_BUFFER_DEFAULT="1")
    def test_pickup_availability_excludes_expired_holds_without_changing_reservations(self):
        now = timezone.now()
        PointInventorySnapshot.objects.all().update(stock=Decimal("20"))
        for reservation_status, expires_at, quantity in (
            (PickupReservation.STATUS_ACTIVE, now - timedelta(seconds=1), "99"),
            (PickupReservation.STATUS_ACTIVE, now + timedelta(minutes=1), "1"),
            (PickupReservation.STATUS_ACTIVE, None, "2"),
            (PickupReservation.STATUS_ACTIVE, now, "3"),
            (PickupReservation.STATUS_CONFIRMED, now - timedelta(days=1), "4"),
            (PickupReservation.STATUS_RELEASED, None, "99"),
        ):
            PickupReservation.objects.create(
                token=uuid4().hex,
                receta=self.pickup_receta,
                sucursal=self.sucursal,
                quantity=Decimal(quantity),
                status=reservation_status,
                expires_at=expires_at,
            )
        before = list(PickupReservation.objects.order_by("pk").values())
        with patch("crm.services.pickup.timezone.now", return_value=now):
            for _ in range(2):
                response = self.client.get(
                    reverse("api_public_pickup_availability"),
                    {"product_code": "01PSV", "branch_code": "MATRIZ", "quantity": "1"},
                    **self._auth_headers(),
                )
                self.assertEqual(response.status_code, status.HTTP_200_OK)
                self.assertEqual(Decimal(response.data["reserved_qty"]), Decimal("10"))
                self.assertEqual(Decimal(response.data["available_to_promise"]), Decimal("9"))
                self.assertEqual(list(PickupReservation.objects.order_by("pk").values()), before)
        self.assertFalse(PedidoCliente.objects.exists())

    def test_pickup_reservation_create_still_expires_holds_and_reuses_external_reference(self):
        expired = PickupReservation.objects.create(
            token=uuid4().hex,
            receta=self.pickup_receta,
            sucursal=self.sucursal,
            quantity=Decimal("99"),
            expires_at=timezone.now() - timedelta(minutes=1),
        )
        service = PickupAvailabilityService()
        params = dict(product_code="01PSV", branch_code="MATRIZ", external_reference="READONLY-REGRESSION")
        reservation = service.create_reservation(**params)
        expired.refresh_from_db()
        self.assertEqual(expired.status, PickupReservation.STATUS_EXPIRED)
        self.assertIsNotNone(expired.released_at)
        self.assertEqual(reservation.reserved_qty_at_creation, Decimal("0"))
        self.assertEqual(service.create_reservation(**params).pk, reservation.pk)
        self.assertEqual(PickupReservation.objects.count(), 2)

    @override_settings(PICKUP_AVAILABILITY_FRESHNESS_MINUTES=20, PICKUP_STOCK_BUFFER_DEFAULT="1")
    def test_pickup_reservation_create_preserves_stock_and_freshness_guards(self):
        for quantity, age, code in (
            ("5", timedelta(0), "insufficient_stock"),
            ("1", timedelta(days=3), "inventory_not_fresh"),
        ):
            with self.subTest(code=code):
                PointInventorySnapshot.objects.all().update(captured_at=timezone.now() - age)
                response = self.client.post(
                    reverse("api_public_pickup_reservations"),
                    {"product_code": "01PSV", "branch_code": "MATRIZ", "quantity": quantity},
                    format="json",
                    **self._auth_headers(),
                )
                self.assertEqual(response.status_code, status.HTTP_400_BAD_REQUEST)
                self.assertEqual(response.data["code"], code)
                self.assertFalse(PickupReservation.objects.exists())
                self.assertFalse(PedidoCliente.objects.exists())
