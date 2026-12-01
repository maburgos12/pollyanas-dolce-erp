from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timedelta
from decimal import Decimal
from types import MappingProxyType, SimpleNamespace
from unittest.mock import patch

from django.db import connection
from django.db.models.signals import post_init
from django.test import TestCase, override_settings
from django.test.utils import CaptureQueriesContext
from django.utils import timezone

from control.models import MermaMensualSucursal
from core.models import Sucursal
from maestros.models import Insumo
from pos_bridge.models import (
    PointBranch,
    PointConversionLine,
    PointDailySale,
    PointExtractionLog,
    PointInventorySnapshot,
    PointProduct,
    PointProductionLine,
    PointProductHistoryRow,
    PointSyncJob,
    PointWasteLine,
)
from pos_bridge.services.monthly_product_balance_service import MonthlyPointProductBalanceService
from pos_bridge.services.audit_stock_history_service import AuditStockHistoryService
from pos_bridge.utils.dates import iter_business_dates
from recetas.models import Receta, RecetaEquivalencia, RecetaPresentacionDerivada, VentaHistorica
from reportes.models import FactProduccionDiaria
from ventas.models import VentaAutoritativaPoint


class MonthlyProductBalanceConversionTests(TestCase):
    def setUp(self):
        self.sucursal = Sucursal.objects.create(codigo="CONV", nombre="Sucursal Conversiones")
        self.branch = PointBranch.objects.create(
            external_id="CONV",
            name="Sucursal Conversiones",
            erp_branch=self.sucursal,
        )
        self.sync_job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_INVENTORY,
            status=PointSyncJob.STATUS_SUCCESS,
        )
        self.parent = self._recipe("Pastel Chocolate Mediano", "CHO-M")
        self.slice = self._recipe("Pastel Chocolate Rebanada", "CHO-R")

    def _service(self, **kwargs):
        kwargs.setdefault("official_sales_report_service", _EmptyOfficialSalesReportService())
        return MonthlyPointProductBalanceService(**kwargs)

    def _recipe(self, name: str, point_code: str) -> Receta:
        return Receta.objects.create(
            nombre=name,
            codigo_point=point_code,
            tipo=Receta.TIPO_PRODUCTO_FINAL,
            hash_contenido=f"test-{point_code}",
        )

    def _conversion(self, *, quantity: str, when: datetime, **overrides) -> PointConversionLine:
        values = {
            "branch": self.branch,
            "erp_branch": self.sucursal,
            "receta": self.slice,
            "sync_job": self.sync_job,
            "movement_external_id": f"movement-{PointConversionLine.objects.count() + 1}",
            "source_hash": f"conversion-{PointConversionLine.objects.count() + 1}",
            "movement_at": timezone.make_aware(when, timezone.get_current_timezone()),
            "item_name": self.slice.nombre,
            "item_code": self.slice.codigo_point,
            "quantity": Decimal(quantity),
        }
        values.update(overrides)
        return PointConversionLine.objects.create(**values)

    def test_original_stock_exit_is_independent_of_aggregate_destination_and_factor(self):
        source_product = PointProduct.objects.create(external_id="56", sku=self.parent.codigo_point,
            name=self.parent.nombre, category="Pasteles")
        original = [
            {"FK_Movimiento": 101, "Movimiento": "ENTRADA POR PRODUCCIÓN", "Fecha": "2026-08-31T18:00:00",
             "Cantidad": 2, "Existencia_anterior": 0, "Existencia_nueva": 2, "Cancelado": False},
            {"FK_Movimiento": 102, "Movimiento": "SALIDA POR CONVERSIÓN", "Fecha": "2026-09-15T18:00:00",
             "Cantidad": 1, "Existencia_anterior": 2, "Existencia_nueva": 1, "Cancelado": False},
            {"FK_Movimiento": 103, "Movimiento": "VENTA", "Fecha": "2026-10-02T18:00:00",
             "Cantidad": 1, "Existencia_anterior": 1, "Existencia_nueva": 0, "Cancelado": False},
        ]
        source_code = "# original acquisition reader\n"
        evidence = {"source": "POINT_STOCK_HISTORY_API", "domain": "PRODUCT", "response_complete": True,
            "branch_id": self.branch.pk, "product_id": source_product.pk,
            "request": {"path": "/Stock/GetHistorial", "params": {"tipo": "false",
                "almacen": self.branch.external_id, "pkproducto": source_product.external_id,
                "movimientos": "5", "tipoMovimiento": ""}},
            "retrieved_at": "2026-10-04T18:26:15.406476+00:00", "history_limit": 5,
            "fetched_rows": len(original),
            "raw_sha256": hashlib.sha256(json.dumps(original, sort_keys=True, default=str).encode()).hexdigest(),
            "original_locator": {"source_file": "/evidence/original.jsonl", "source_line": 1},
            "request_provenance": {"kind": "DERIVED_FROM_ACQUISITION_SCRIPT",
                "source_file": "/evidence/read-original.py", "source_code": source_code,
                "source_sha256": hashlib.sha256(source_code.encode()).hexdigest(),
                "client_contract": "PointHttpSessionClient.get_stock_history"}}
        AuditStockHistoryService().ingest_original_response(
            self.branch, source_product, date(2026, 9, 1), original, evidence=evidence)
        report_branch = PointBranch.objects.create(
            external_id="Sucursal Conversiones", name=self.branch.name,
            erp_branch=self.sucursal,
        )
        self._conversion(quantity="6", when=datetime(2026, 9, 15, 12, 0),
            branch=report_branch, source_item_code="", source_item_name="")

        values, _, unresolved, counts, metadata = self._service()._load_conversions(
            month_start=date(2026, 9, 1), month_end=date(2026, 9, 30))

        self.assertEqual(values[self.slice.id].conversion_in, Decimal("6"))
        self.assertEqual(values[self.parent.id].conversion_out, Decimal("1"))
        self.assertFalse(any(row.issue == "CONVERSION_ORIGIN_UNRESOLVED" for row in unresolved))
        self.assertEqual(counts["independent_stock_exit_rows"], 1)
        self.assertEqual(metadata["independent_stock_exits"][0]["movement_ids"], (102,))

        other_branch = PointBranch.objects.create(
            external_id="OTHER", name=self.branch.name,
            erp_branch=Sucursal.objects.create(codigo="OTHR", nombre="Otra sucursal"),
        )
        aggregate = PointConversionLine.objects.get()
        aggregate.branch = other_branch
        aggregate.save(update_fields=["branch"])
        _, _, unresolved, _, _ = self._service()._load_conversions(
            month_start=date(2026, 9, 1), month_end=date(2026, 9, 30))
        self.assertTrue(any(row.issue == "CONVERSION_ORIGIN_UNRESOLVED" for row in unresolved))
        aggregate.branch = report_branch
        aggregate.save(update_fields=["branch"])

        RecetaEquivalencia.objects.create(receta_padre=self.parent, receta_porcion=self.slice,
            factor_conversion=10, tipo_relacion=RecetaEquivalencia.TIPO_CONVERSION, activo=True)
        aggregate = PointConversionLine.objects.get()
        aggregate.source_item_code = self.parent.codigo_point
        aggregate.source_item_name = self.parent.nombre
        aggregate.save(update_fields=["source_item_code", "source_item_name"])
        values, _, _, _, _ = self._service()._load_conversions(
            month_start=date(2026, 9, 1), month_end=date(2026, 9, 30))
        self.assertEqual(values[self.parent.id].conversion_out, Decimal("1"))

        exit_row = PointProductHistoryRow.objects.get(row_number=102)
        exit_row.raw_payload["Fecha"] = "invalid"
        exit_row.save(update_fields=["raw_payload"])
        _, _, unresolved, _, _ = self._service()._load_conversions(
            month_start=date(2026, 9, 1), month_end=date(2026, 9, 30))
        self.assertTrue(any(row.issue == "CONVERSION_STOCK_HISTORY_INCOMPLETE" for row in unresolved))

        with patch.object(AuditStockHistoryService, "reconcile_many", return_value={}):
            _, _, unresolved, _, _ = self._service()._load_conversions(
                month_start=date(2026, 9, 1), month_end=date(2026, 9, 30))
        self.assertTrue(any(row.issue == "CONVERSION_STOCK_HISTORY_INCOMPLETE" for row in unresolved))

    def test_blank_point_origin_keeps_destination_without_inferring_parent(self):
        RecetaEquivalencia.objects.create(
            receta_porcion=self.slice,
            receta_padre=self.parent,
            factor_conversion=Decimal("8"),
            tipo_relacion=RecetaEquivalencia.TIPO_CONVERSION,
            activo=True,
        )
        self._conversion(quantity="10", when=datetime(2026, 8, 1, 0, 0))
        self._conversion(quantity="6", when=datetime(2026, 8, 15, 12, 0))
        self._conversion(quantity="99", when=datetime(2026, 9, 1, 0, 0))

        balance = self._service().build("2026-08")

        self.assertEqual(balance.month_start, date(2026, 8, 1))
        self.assertEqual(balance.month_end, date(2026, 8, 31))
        slice_row = balance.rows[self.slice.id]
        self.assertEqual(slice_row.conversion_in, Decimal("16"))
        self.assertNotIn(self.parent.id, balance.rows)
        self.assertEqual(slice_row.conversion_origin, "UNRESOLVED")
        self.assertIn("CONVERSION_ORIGIN_UNRESOLVED", slice_row.issues)
        self.assertEqual(slice_row.source_counts["conversion_in_rows"], 2)
        self.assertEqual(slice_row.source_counts["conversion_out_rows"], 0)
        self.assertEqual(balance.source_counts["conversion_rows_read"], 2)
        self.assertEqual(balance.source_counts["conversion_destination_rows_applied"], 2)
        self.assertEqual(
            len(
                [
                    item
                    for item in balance.unresolved_movements
                    if item.source == "conversion_source"
                    and item.issue == "CONVERSION_ORIGIN_UNRESOLVED"
                ]
            ),
            2,
        )

    def test_grouped_point_row_without_relation_keeps_confirmed_destination(self):
        self._conversion(quantity="1", when=datetime(2026, 8, 15, 12, 0))

        balance = self._service().build("2026-08")

        self.assertEqual(balance.rows[self.slice.id].conversion_in, Decimal("1"))
        self.assertIn(
            "CONVERSION_ORIGIN_UNRESOLVED", balance.rows[self.slice.id].issues
        )
        self.assertEqual(balance.source_counts["conversion_rows_read"], 1)
        self.assertEqual(balance.source_counts["conversion_destination_rows_applied"], 1)
        self.assertEqual(balance.source_counts["conversion_rows_ignored_non_derived"], 0)
        self.assertTrue(any(item.source == "conversion_source" for item in balance.unresolved_movements))

    def test_august_414_slices_never_infer_41_4_whole_cakes(self):
        RecetaEquivalencia.objects.create(
            receta_porcion=self.slice,
            receta_padre=self.parent,
            factor_conversion=Decimal("10"),
            tipo_relacion=RecetaEquivalencia.TIPO_CONVERSION,
            activo=True,
        )
        self._conversion(quantity="414", when=datetime(2026, 8, 31, 23, 0))

        balance = self._service().build("2026-08")

        self.assertEqual(balance.rows[self.slice.id].conversion_in, Decimal("414"))
        self.assertNotIn(self.parent.id, balance.rows)
        self.assertEqual(
            sum((row.conversion_out for row in balance.rows.values()), Decimal("0")),
            Decimal("0"),
        )

    def test_derived_slice_rule_does_not_replace_missing_point_origin(self):
        RecetaPresentacionDerivada.objects.create(
            receta_derivada=self.slice,
            receta_padre=self.parent,
            codigo_point_derivado=self.slice.codigo_point,
            nombre_derivado=self.slice.nombre,
            unidades_por_padre=Decimal("10"),
            activo=True,
        )
        self._conversion(quantity="10", when=datetime(2026, 8, 15, 12, 0))

        balance = self._service().build("2026-08")

        self.assertEqual(balance.rows[self.slice.id].conversion_in, Decimal("10"))
        self.assertNotIn(self.parent.id, balance.rows)
        self.assertEqual(balance.rows[self.slice.id].conversion_origin, "UNRESOLVED")
        self.assertIn(
            "CONVERSION_ORIGIN_UNRESOLVED",
            balance.rows[self.slice.id].issues,
        )

    def test_mixed_conversion_origins_preserve_exact_observed_collection(self):
        RecetaEquivalencia.objects.create(
            receta_porcion=self.slice,
            receta_padre=self.parent,
            factor_conversion=Decimal("8"),
            tipo_relacion=RecetaEquivalencia.TIPO_CONVERSION,
            activo=True,
        )
        self._conversion(
            quantity="8",
            when=datetime(2026, 8, 10, 12, 0),
            source_item_code=self.parent.codigo_point,
            source_item_name=self.parent.nombre,
        )
        self._conversion(quantity="8", when=datetime(2026, 8, 11, 12, 0))

        balance = self._service().build("2026-08")

        self.assertEqual(balance.rows[self.slice.id].conversion_origin, "MIXED")
        self.assertEqual(
            balance.rows[self.slice.id].conversion_origins,
            ("POINT", "UNRESOLVED"),
        )
        self.assertEqual(
            balance.rows[self.parent.id].conversion_origins,
            ("POINT",),
        )

    def test_unconfigured_grouped_conversion_keeps_destination_without_origin(self):
        self._conversion(quantity="8", when=datetime(2026, 8, 10, 12, 0))

        balance = self._service().build("2026-08")

        self.assertEqual(balance.rows[self.slice.id].conversion_in, Decimal("8"))
        self.assertEqual(balance.rows[self.slice.id].conversion_out, Decimal("0"))
        self.assertEqual(balance.source_counts["conversion_rows_ignored_non_derived"], 0)
        self.assertIn(
            "CONVERSION_ORIGIN_UNRESOLVED", balance.rows[self.slice.id].issues
        )

    def test_sales_without_point_conversion_do_not_create_conversion_movements(self):
        product = PointProduct.objects.create(
            external_id="slice-product",
            sku=self.slice.codigo_point,
            name=self.slice.nombre,
        )
        PointDailySale.objects.create(
            branch=self.branch,
            product=product,
            receta=self.slice,
            sync_job=self.sync_job,
            sale_date=date(2026, 8, 20),
            quantity=Decimal("16"),
            tickets=1,
            gross_amount=Decimal("160"),
            discount_amount=Decimal("0"),
            total_amount=Decimal("160"),
            tax_amount=Decimal("0"),
            net_amount=Decimal("160"),
        )
        RecetaEquivalencia.objects.create(
            receta_porcion=self.slice,
            receta_padre=self.parent,
            factor_conversion=Decimal("8"),
            tipo_relacion=RecetaEquivalencia.TIPO_CONVERSION,
            activo=True,
        )

        balance = self._service().build(date(2026, 8, 20))

        self.assertNotIn(self.slice.id, balance.rows)
        self.assertNotIn(self.parent.id, balance.rows)
        with self.assertRaises(KeyError):
            balance.rows[self.slice.id]
        with self.assertRaises(TypeError):
            balance.rows[self.slice.id] = None

    def test_explicit_origin_without_relation_keeps_destination_without_origin_exit(self):
        self._conversion(
            quantity="16",
            when=datetime(2026, 8, 15, 12, 0),
            source_item_code=self.parent.codigo_point,
            source_item_name=self.parent.nombre,
        )

        balance = self._service().build("2026-08")

        self.assertEqual(balance.rows[self.slice.id].conversion_in, Decimal("16"))
        self.assertIn("CONVERSION_FACTOR_MISSING", balance.rows[self.slice.id].issues)
        self.assertEqual(balance.source_counts["conversion_destination_rows_applied"], 1)
        self.assertEqual(balance.source_counts["conversion_rows_ignored_non_derived"], 0)
        self.assertEqual(sum(row.conversion_out for row in balance.rows.values()), Decimal("0"))

    def test_explicit_point_source_uses_factor_only_for_same_configured_parent(self):
        explicit_parent = self._recipe("Pastel Chocolate Grande", "CHO-G")
        RecetaEquivalencia.objects.create(
            receta_porcion=self.slice,
            receta_padre=explicit_parent,
            factor_conversion=Decimal("8"),
            tipo_relacion=RecetaEquivalencia.TIPO_CONVERSION,
            activo=True,
        )
        self._conversion(
            quantity="16",
            when=datetime(2026, 8, 15, 12, 0),
            source_item_code=explicit_parent.codigo_point,
            source_item_name=explicit_parent.nombre,
        )

        balance = self._service().build("2026-08")

        self.assertEqual(balance.rows[self.slice.id].conversion_origin, "POINT")
        self.assertEqual(balance.rows[explicit_parent.id].conversion_out, Decimal("2"))
        self.assertNotIn(self.parent.id, balance.rows)

    def test_supplied_unmatched_point_source_does_not_fallback_to_equivalence(self):
        RecetaEquivalencia.objects.create(
            receta_porcion=self.slice,
            receta_padre=self.parent,
            factor_conversion=Decimal("8"),
            tipo_relacion=RecetaEquivalencia.TIPO_CONVERSION,
            activo=True,
        )
        self._conversion(
            quantity="16",
            when=datetime(2026, 8, 15, 12, 0),
            source_item_code="UNKNOWN-PARENT",
            source_item_name="Pastel inexistente",
        )

        balance = self._service().build("2026-08")

        row = balance.rows[self.slice.id]
        self.assertEqual(row.conversion_in, Decimal("16"))
        self.assertIn("POINT_CONVERSION_SOURCE_UNRESOLVED", row.issues)
        self.assertNotIn(self.parent.id, balance.rows)

    def test_explicit_point_source_with_different_configured_parent_has_no_exit(self):
        explicit_parent = self._recipe("Pastel Chocolate Grande", "CHO-G")
        RecetaEquivalencia.objects.create(
            receta_porcion=self.slice,
            receta_padre=self.parent,
            factor_conversion=Decimal("8"),
            tipo_relacion=RecetaEquivalencia.TIPO_CONVERSION,
            activo=True,
        )
        self._conversion(
            quantity="16",
            when=datetime(2026, 8, 15, 12, 0),
            source_item_code=explicit_parent.codigo_point,
        )

        balance = self._service().build("2026-08")

        self.assertIn("CONVERSION_SOURCE_FACTOR_MISMATCH", balance.rows[self.slice.id].issues)
        self.assertNotIn(explicit_parent.id, balance.rows)
        self.assertNotIn(self.parent.id, balance.rows)

    def test_unhomologated_destination_is_preserved_as_top_level_issue(self):
        conversion = self._conversion(
            quantity="7",
            when=datetime(2026, 8, 15, 12, 0),
            receta=None,
            item_code="UNKNOWN-SLICE",
            item_name="Rebanada desconocida",
        )

        balance = self._service().build("2026-08")

        self.assertEqual(balance.rows, {})
        self.assertEqual(len(balance.unresolved_conversions), 1)
        unresolved = balance.unresolved_conversions[0]
        self.assertEqual(unresolved.movement_external_id, conversion.movement_external_id)
        self.assertEqual(unresolved.source_hash, conversion.source_hash)
        self.assertEqual(unresolved.item_code, "UNKNOWN-SLICE")
        self.assertEqual(unresolved.item_name, "Rebanada desconocida")
        self.assertEqual(unresolved.quantity, Decimal("7"))
        self.assertEqual(unresolved.issue, "CONVERSION_DESTINATION_UNRESOLVED")

    def test_repeated_point_source_identity_is_resolved_once(self):
        RecetaEquivalencia.objects.create(
            receta_porcion=self.slice,
            receta_padre=self.parent,
            factor_conversion=Decimal("8"),
            tipo_relacion=RecetaEquivalencia.TIPO_CONVERSION,
            activo=True,
        )
        self._conversion(
            quantity="10",
            when=datetime(2026, 8, 10, 12, 0),
            source_item_code=self.parent.codigo_point,
            source_item_name=self.parent.nombre,
        )
        self._conversion(
            quantity="6",
            when=datetime(2026, 8, 11, 12, 0),
            source_item_code=self.parent.codigo_point,
            source_item_name=self.parent.nombre,
        )
        calls = []

        def resolve_recipe(**identity):
            calls.append(identity)
            return self.parent

        service = self._service(
            identity_service=SimpleNamespace(resolve_recipe=resolve_recipe)
        )

        balance = service.build("2026-08")

        self.assertEqual(len(calls), 1)
        self.assertEqual(balance.rows[self.parent.id].conversion_out, Decimal("2"))

    def test_datetime_month_is_rejected_instead_of_silently_relocalized(self):
        with self.assertRaisesRegex(ValueError, "datetime"):
            self._service().build(datetime(2026, 8, 15, 12, 0))

    def test_invalid_configured_factor_has_distinct_issue_and_no_exit(self):
        RecetaEquivalencia.objects.create(
            receta_porcion=self.slice,
            receta_padre=self.parent,
            factor_conversion=Decimal("0"),
            tipo_relacion=RecetaEquivalencia.TIPO_CONVERSION,
            activo=True,
        )
        self._conversion(
            quantity="16",
            when=datetime(2026, 8, 15, 12, 0),
            source_item_code=self.parent.codigo_point,
            source_item_name=self.parent.nombre,
        )

        balance = self._service().build("2026-08")

        self.assertIn("CONVERSION_FACTOR_INVALID", balance.rows[self.slice.id].issues)
        self.assertNotIn(self.parent.id, balance.rows)

    def test_negative_conversion_reverses_both_sides_and_zero_is_not_applied(self):
        RecetaEquivalencia.objects.create(
            receta_porcion=self.slice,
            receta_padre=self.parent,
            factor_conversion=Decimal("8"),
            tipo_relacion=RecetaEquivalencia.TIPO_CONVERSION,
            activo=True,
        )
        self._conversion(
            quantity="-16",
            when=datetime(2026, 8, 15, 12, 0),
            source_item_code=self.parent.codigo_point,
            source_item_name=self.parent.nombre,
        )
        self._conversion(
            quantity="0",
            when=datetime(2026, 8, 16, 12, 0),
            source_item_code=self.parent.codigo_point,
            source_item_name=self.parent.nombre,
        )

        balance = self._service().build("2026-08")

        self.assertEqual(balance.rows[self.slice.id].conversion_in, Decimal("-16"))
        self.assertEqual(balance.rows[self.parent.id].conversion_out, Decimal("-2"))
        self.assertEqual(balance.source_counts["conversion_rows_read"], 2)
        self.assertEqual(balance.source_counts["conversion_destination_rows_applied"], 1)
        self.assertEqual(balance.rows[self.slice.id].source_counts["conversion_in_rows"], 1)
        self.assertEqual(balance.rows[self.slice.id].source_counts["conversion_out_rows"], 0)
        self.assertEqual(balance.rows[self.parent.id].source_counts["conversion_in_rows"], 0)
        self.assertEqual(balance.rows[self.parent.id].source_counts["conversion_out_rows"], 1)

    def test_explicit_source_without_equivalence_has_factor_missing_issue(self):
        self._conversion(
            quantity="16",
            when=datetime(2026, 8, 15, 12, 0),
            source_item_code=self.parent.codigo_point,
            source_item_name=self.parent.nombre,
        )

        balance = self._service().build("2026-08")

        self.assertIn("CONVERSION_FACTOR_MISSING", balance.rows[self.slice.id].issues)
        unresolved = next(item for item in balance.unresolved_movements if item.source == "conversion_source")
        self.assertEqual(unresolved.movement_id, "movement-1")
        self.assertEqual(unresolved.item_code, self.parent.codigo_point)

    def test_complete_snapshots_with_conversion_issue_force_review_status(self):
        product = PointProduct.objects.create(
            external_id="conversion-status-slice",
            sku=self.slice.codigo_point,
            name=self.slice.nombre,
        )
        for stock, captured_at in (
            ("5", datetime(2026, 7, 31, 8)),
            ("6", datetime(2026, 8, 31, 8)),
        ):
            PointInventorySnapshot.objects.create(
                branch=self.branch,
                product=product,
                stock=Decimal(stock),
                captured_at=timezone.make_aware(captured_at, timezone.get_current_timezone()),
                sync_job=self.sync_job,
            )
        scenarios = ((
            {
                "source_item_code": self.parent.codigo_point,
                "source_item_name": self.parent.nombre,
            },
            "CONVERSION_FACTOR_MISSING",
        ),)

        for index, (overrides, expected_issue) in enumerate(scenarios, start=1):
            with self.subTest(issue=expected_issue):
                PointConversionLine.objects.all().delete()
                self._conversion(
                    quantity="1",
                    when=datetime(2026, 8, 15, 12),
                    movement_external_id=f"status-{index}",
                    source_hash=f"status-hash-{index}",
                    **overrides,
                )

                balance = self._service().build("2026-08")
                row = balance.rows[self.slice.id]

                self.assertIsNone(row.difference_point)
                self.assertIn("CALCULATED_CLOSING_MISSING", row.issues)
                observed_issues = set(row.issues) | {
                    movement.issue for movement in balance.unresolved_movements
                }
                self.assertIn(expected_issue, observed_issues)
                self.assertEqual(row.status, "REVISAR_FUENTE")

    def test_complete_snapshots_with_factor_mismatch_force_review_status(self):
        configured_parent = self._recipe("Pastel configurado", "CFG-PARENT")
        RecetaEquivalencia.objects.create(
            receta_porcion=self.slice,
            receta_padre=configured_parent,
            factor_conversion=Decimal("8"),
            tipo_relacion=RecetaEquivalencia.TIPO_CONVERSION,
            activo=True,
        )
        product = PointProduct.objects.create(
            external_id="conversion-status-mismatch",
            sku=self.slice.codigo_point,
            name=self.slice.nombre,
        )
        for stock, captured_at in (
            ("5", datetime(2026, 7, 31, 8)),
            ("6", datetime(2026, 8, 31, 8)),
        ):
            PointInventorySnapshot.objects.create(
                branch=self.branch,
                product=product,
                stock=Decimal(stock),
                captured_at=timezone.make_aware(captured_at, timezone.get_current_timezone()),
                sync_job=self.sync_job,
            )
        self._conversion(
            quantity="1",
            when=datetime(2026, 8, 15, 12),
            source_item_code=self.parent.codigo_point,
            source_item_name=self.parent.nombre,
        )

        row = self._service().build("2026-08").rows[self.slice.id]

        self.assertIsNone(row.difference_point)
        self.assertIn("CALCULATED_CLOSING_MISSING", row.issues)
        self.assertIn("CONVERSION_SOURCE_FACTOR_MISMATCH", row.issues)
        self.assertEqual(row.status, "REVISAR_FUENTE")


class _EmptyOfficialSalesReportService:
    def fetch_report(self, **kwargs):
        return SimpleNamespace(report_path="/tmp/empty-point-report.xls", request_url="https://point.invalid/report")

    def parse_report(self, *, report_path):
        return SimpleNamespace(rows=[], summary={})


class _OfficialSalesReportService:
    def __init__(self, rows):
        self.rows = rows
        self.calls = []

    def fetch_report(self, **kwargs):
        self.calls.append(kwargs)
        return SimpleNamespace(report_path="/tmp/point-report.xls", request_url="https://point.invalid/report")

    def parse_report(self, *, report_path):
        return SimpleNamespace(rows=self.rows, summary={"venta": Decimal("100")})


class _FailingOfficialSalesReportService:
    def fetch_report(self, **kwargs):
        raise RuntimeError("Point unavailable")


class _UnexpectedOfficialSalesReportService:
    def __init__(self):
        self.calls = 0

    def fetch_report(self, **kwargs):
        self.calls += 1
        raise AssertionError("build local no debe consultar Point")


class _MalformedOfficialSalesReportService:
    def __init__(self):
        self.calls = 0

    def fetch_report(self, **kwargs):
        self.calls += 1
        return SimpleNamespace(report_path="/tmp/malformed-point-report.xls", request_url="https://point.invalid/report")

    def parse_report(self, *, report_path):
        return SimpleNamespace(rows={"Codigo": "not-a-list"}, summary={})


@override_settings(PRODUCT_MONTH_CLOSURE_SALES_SOURCE_MODE="AUTO")
class MonthlyProductBalanceLedgerTests(TestCase):
    def setUp(self):
        self.sucursal = Sucursal.objects.create(codigo="LEDGER", nombre="Sucursal Ledger")
        self.branch = PointBranch.objects.create(
            external_id="LEDGER",
            name="Sucursal Ledger",
            erp_branch=self.sucursal,
        )
        self.sync_job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_INVENTORY,
            status=PointSyncJob.STATUS_SUCCESS,
        )
        self.parent = self._recipe("Pastel Fresa Mediano", "FRE-M")
        self.slice = self._recipe("Pastel Fresa Rebanada", "FRE-R")
        self.parent_product = self._product(self.parent, "parent")
        self.slice_product = self._product(self.slice, "slice")

    def _recipe(self, name, code):
        return Receta.objects.create(
            nombre=name,
            codigo_point=code,
            tipo=Receta.TIPO_PRODUCTO_FINAL,
            hash_contenido=f"ledger-{code}",
        )

    def _product(self, recipe, suffix):
        return PointProduct.objects.create(
            external_id=f"ledger-{suffix}",
            sku=recipe.codigo_point,
            name=recipe.nombre,
        )

    def _snapshot(self, product, stock, when):
        return PointInventorySnapshot.objects.create(
            branch=self.branch,
            product=product,
            stock=Decimal(stock),
            captured_at=timezone.make_aware(when, timezone.get_current_timezone()),
            sync_job=self.sync_job,
        )

    def _seal_inventory_job(self, job=None):
        job = job or self.sync_job
        snapshots = PointInventorySnapshot.objects.filter(sync_job=job)
        job.parameters = {"branch_filter": "", "limit_branches": None}
        job.result_summary = {
            "branches_processed": snapshots.values("branch_id").distinct().count(),
            "products_seen": snapshots.count(),
            "snapshots_created": snapshots.count(),
        }
        job.save(update_fields=["parameters", "result_summary"])

    def _production(self, recipe, quantity, production_date, suffix, *, sync_job=None):
        return PointProductionLine.objects.create(
            branch=self.branch,
            erp_branch=self.sucursal,
            receta=recipe,
            production_external_id=f"prod-{suffix}",
            detail_external_id=f"detail-{suffix}",
            source_hash=f"prod-hash-{suffix}",
            production_date=production_date,
            item_name=recipe.nombre,
            item_code=recipe.codigo_point,
            produced_quantity=Decimal(quantity),
            sync_job=sync_job,
        )

    def _waste(self, recipe, quantity, when, suffix, *, sync_job=None, insumo=None):
        return PointWasteLine.objects.create(
            branch=self.branch,
            erp_branch=self.sucursal,
            receta=recipe,
            insumo=insumo,
            movement_external_id=f"waste-{suffix}",
            source_hash=f"waste-hash-{suffix}",
            movement_at=timezone.make_aware(when, timezone.get_current_timezone()),
            item_name=recipe.nombre,
            item_code=recipe.codigo_point,
            quantity=Decimal(quantity),
            sync_job=sync_job,
        )

    def test_dual_mapped_internal_waste_does_not_enter_finished_product_balance(self):
        internal_recipe = self._recipe("Pan interno CEDIS", "PAN-INTERNO")
        internal_input = Insumo.objects.create(
            nombre=internal_recipe.nombre,
            nombre_point=internal_recipe.nombre,
            codigo_point=internal_recipe.codigo_point,
            tipo_item=Insumo.TIPO_INTERNO,
        )
        final_input = Insumo.objects.create(
            nombre=self.parent.nombre,
            nombre_point=self.parent.nombre,
            codigo_point=self.parent.codigo_point,
            tipo_item=Insumo.TIPO_INTERNO,
        )
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "9", datetime(2026, 7, 31, 8))
        self._waste(
            internal_recipe,
            "2",
            datetime(2026, 7, 10, 12),
            "internal-input",
            insumo=internal_input,
        )
        self._waste(
            self.parent,
            "1",
            datetime(2026, 7, 10, 13),
            "finished-product",
            insumo=final_input,
        )
        service, _official = self._service()

        balance = service.build("2026-07")

        self.assertNotIn(internal_recipe.id, balance.rows)
        self.assertEqual(balance.rows[self.parent.id].waste, Decimal("1"))
        self.assertEqual(balance.sources["waste"]["internal_input_rows_excluded"], 1)

    def _movement_job(
        self,
        family,
        *,
        status=PointSyncJob.STATUS_SUCCESS,
        start="2026-07-01",
        end="2026-07-31",
        branch_filter="",
        rows_seen=0,
    ):
        if family == "conversions":
            return PointSyncJob.objects.create(
                job_type=PointSyncJob.JOB_TYPE_INVENTORY,
                status=status,
                parameters={
                    "source": "point_conversion_lines",
                    "date_from": start,
                    "date_to": end,
                    "branch_filter": branch_filter,
                },
                result_summary={
                    "created": rows_seen,
                    "skipped": 0,
                    "skipped_unmatched_branch": 0,
                    "total_rows": rows_seen,
                    "report_pk": "report-1",
                },
            )
        job_type = {
            "production": PointSyncJob.JOB_TYPE_PRODUCTION,
            "waste": PointSyncJob.JOB_TYPE_WASTE,
        }[family]
        count_key = {
            "production": "production_lines_seen",
            "waste": "waste_lines_seen",
        }[family]
        return PointSyncJob.objects.create(
            job_type=job_type,
            status=status,
            parameters={"start_date": start, "end_date": end, "branch_filter": branch_filter},
            result_summary={count_key: rows_seen},
        )

    def _daily_sale(
        self,
        recipe,
        product,
        quantity,
        sale_date,
        suffix,
        source_endpoint="/Report/PrintReportes?idreporte=3",
        sync_job=None,
    ):
        return PointDailySale.objects.create(
            branch=self.branch,
            product=product,
            receta=recipe,
            sync_job=sync_job or self.sync_job,
            sale_date=sale_date,
            quantity=Decimal(quantity),
            source_endpoint=source_endpoint,
        )

    def _official_sales_job(
        self,
        *,
        status=PointSyncJob.STATUS_SUCCESS,
        parameters=None,
        covered_days=None,
    ):
        month_days = iter_business_dates(date(2026, 7, 1), date(2026, 7, 31))
        job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_SALES,
            status=status,
            parameters=parameters or {
                "source": "POINT_OFFICIAL_REPORT",
                "start_date": "2026-07-01",
                "end_date": "2026-07-31",
                "branch_filter": "",
                "credito_scopes": ["null"],
                "excluded_ranges": [],
                "max_days": None,
            },
            result_summary={
                "branch_days_processed": len(month_days),
                "failed_branch_days": 0,
                "rows_imported": 1,
                "rows_deleted": 0,
                "indicator_rows_created": 0,
                "indicator_rows_updated": 0,
                "reports_downloaded": len(month_days),
                "raw_exports": [],
                "failures": [],
            },
        )
        for covered_day in month_days if covered_days is None else covered_days:
            PointExtractionLog.objects.create(
                sync_job=job,
                level=PointExtractionLog.LEVEL_INFO,
                message=f"Backfill oficial {self.branch.external_id} {covered_day.isoformat()}",
                context={
                    "branch": self.branch.name,
                    "branch_external_id": self.branch.external_id,
                    "sale_date": covered_day.isoformat(),
                    "rows_imported": 0,
                    "rows_deleted": 0,
                    "reports_downloaded": 1,
                },
            )
        return job

    def _service(self, rows=()):
        official = _OfficialSalesReportService(list(rows))
        return MonthlyPointProductBalanceService(
            official_sales_report_service=official,
            refresh_official_sales=bool(rows),
        ), official

    def test_exact_recipe_snapshots_and_formula_do_not_roll_slice_into_parent(self):
        RecetaEquivalencia.objects.create(
            receta_porcion=self.slice,
            receta_padre=self.parent,
            factor_conversion=Decimal("8"),
            tipo_relacion=RecetaEquivalencia.TIPO_CONVERSION,
            activo=True,
        )
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.slice_product, "24", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "12", datetime(2026, 7, 31, 8))
        self._snapshot(self.slice_product, "17", datetime(2026, 7, 31, 8))
        production_job = self._movement_job("production", rows_seen=1)
        waste_job = self._movement_job("waste", rows_seen=1)
        self._movement_job("conversions")
        self._production(self.slice, "4", date(2026, 7, 10), "july", sync_job=production_job)
        self._waste(self.slice, "1", datetime(2026, 7, 20, 12), "july", sync_job=waste_job)
        service, _official = self._service(
            [{"Codigo": self.slice.codigo_point, "Nombre": self.slice.nombre, "Cantidad": Decimal("10")}]
        )
        self._seal_inventory_job()

        balance = service.build("2026-07")

        parent = balance.rows[self.parent.id]
        slice_row = balance.rows[self.slice.id]
        self.assertEqual(parent.opening_point, Decimal("10"))
        self.assertEqual(slice_row.opening_point, Decimal("24"))
        self.assertEqual(slice_row.production, Decimal("4"))
        self.assertEqual(slice_row.sales, Decimal("10"))
        self.assertEqual(slice_row.waste, Decimal("1"))
        self.assertEqual(slice_row.calculated_closing, Decimal("17"))
        self.assertEqual(slice_row.closing_point, Decimal("17"))
        self.assertEqual(slice_row.difference_point, Decimal("0"))
        self.assertEqual(slice_row.status, "COINCIDE")
        self.assertIsInstance(balance.rows, MappingProxyType)
        with self.assertRaises(TypeError):
            balance.rows[self.slice.id] = slice_row

    def test_difference_sign_and_generic_august_month(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 9))
        self._snapshot(self.parent_product, "12.02", datetime(2026, 8, 31, 9))
        self._snapshot(self.slice_product, "0", datetime(2026, 7, 31, 9))
        self._snapshot(self.slice_product, "0", datetime(2026, 8, 31, 9))
        service, official = self._service(
            [{"Codigo": self.parent.codigo_point, "Nombre": self.parent.nombre, "Cantidad": Decimal("1")}]
        )
        production_job = self._movement_job(
            "production", start="2026-08-01", end="2026-08-31", rows_seen=1
        )
        self._movement_job("waste", start="2026-08-01", end="2026-08-31")
        self._movement_job("conversions", start="2026-08-01", end="2026-08-31")
        self._production(self.parent, "3", date(2026, 8, 15), "august", sync_job=production_job)
        self._seal_inventory_job()

        balance = service.build("2026-08")

        row = balance.rows[self.parent.id]
        self.assertEqual(row.calculated_closing, Decimal("12"))
        self.assertEqual(row.difference_point, Decimal("0.02"))
        self.assertEqual(row.status, "POINT_MAYOR")
        self.assertEqual(official.calls[0]["start_date"], date(2026, 8, 1))
        self.assertEqual(official.calls[0]["end_date"], date(2026, 8, 31))

        self._snapshot(self.parent_product, "11.98", datetime(2026, 8, 31, 10))
        self._seal_inventory_job()
        lower = service.build("2026-08").rows[self.parent.id]
        self.assertEqual(lower.difference_point, Decimal("-0.02"))
        self.assertEqual(lower.status, "POINT_MENOR")

    def test_december_uses_half_open_year_rollover_boundary(self):
        self._snapshot(self.parent_product, "5", datetime(2026, 11, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 12, 31, 8))
        self._production(self.parent, "2", date(2026, 12, 31), "december")
        self._production(self.parent, "99", date(2027, 1, 1), "january")
        service, official = self._service()

        with patch(
            "pos_bridge.services.monthly_product_balance_service.timezone.localdate",
            return_value=date(2027, 1, 2),
        ):
            row = service.build("2026-12").rows[self.parent.id]

        self.assertEqual(row.production, Decimal("2"))
        self.assertIsNone(row.calculated_closing)
        self.assertIn("CALCULATED_CLOSING_MISSING", row.issues)
        self.assertEqual(official.calls, [])

    def test_missing_snapshot_is_non_authoritative_and_warned(self):
        self._production(self.parent, "3", date(2026, 7, 15), "missing-opening")
        self._snapshot(self.parent_product, "3", datetime(2026, 7, 31, 8))
        service, _official = self._service()

        balance = service.build("2026-07")

        row = balance.rows[self.parent.id]
        self.assertIsNone(row.opening_point)
        self.assertIsNone(row.calculated_closing)
        self.assertEqual(row.closing_point, Decimal("3"))
        self.assertIsNone(row.difference_point)
        self.assertEqual(row.status, "REVISAR_FUENTE")
        self.assertTrue(any("inicial" in warning.lower() for warning in balance.warnings))

    def test_missing_closing_snapshot_is_non_authoritative_and_warned(self):
        self._snapshot(self.parent_product, "3", datetime(2026, 6, 30, 8))
        service, _official = self._service()

        balance = service.build("2026-07")

        row = balance.rows[self.parent.id]
        self.assertEqual(row.opening_point, Decimal("3"))
        self.assertIsNone(row.closing_point)
        self.assertIsNone(row.closing_point_cedis)
        self.assertIsNone(row.closing_point_sucursales)
        self.assertIsNone(row.difference_point)
        self.assertEqual(row.status, "REVISAR_FUENTE")
        self.assertTrue(any("final" in warning.lower() for warning in balance.warnings))

    def test_movement_only_recipe_does_not_claim_the_erp_recipe_is_missing(self):
        self._snapshot(self.parent_product, "3", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "3", datetime(2026, 7, 31, 8))
        preparation = Receta.objects.create(
            nombre="Masa Hojaldre Empanadas",
            codigo_point="01MEEH",
            tipo=Receta.TIPO_PREPARACION,
            hash_contenido="ledger-preparacion-point",
        )
        self._production(preparation, "1", date(2026, 7, 10), "preparation-without-snapshot")
        service, _official = self._service()

        balance = service.build("2026-07")

        self.assertIn(preparation.id, balance.rows)
        self.assertFalse(any("receta" in warning.lower() for warning in balance.warnings))

    def test_current_month_uses_only_closed_days_and_keeps_final_point_not_due(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 8, 31, 8))
        self._seal_inventory_job()
        production_job = self._movement_job(
            "production", start="2026-09-01", end="2026-09-03", rows_seen=1
        )
        waste_job = self._movement_job(
            "waste", start="2026-09-01", end="2026-09-03", rows_seen=1
        )
        self._movement_job("conversions", start="2026-09-01", end="2026-09-03")
        self._production(self.parent, "3", date(2026, 9, 3), "current", sync_job=production_job)
        self._production(self.parent, "99", date(2026, 9, 4), "today-in-progress", sync_job=production_job)
        self._waste(self.parent, "1", datetime(2026, 9, 3, 12), "current", sync_job=waste_job)
        service, official = self._service(
            [{"Codigo": self.parent.codigo_point, "Nombre": self.parent.nombre, "Cantidad": Decimal("2")}]
        )

        with patch(
            "pos_bridge.services.monthly_product_balance_service.timezone.localdate",
            return_value=date(2026, 9, 4),
        ):
            balance = service.build("2026-09")

        row = balance.rows[self.parent.id]
        self.assertEqual(row.production, Decimal("3"))
        self.assertEqual(row.calculated_closing, Decimal("10"))
        self.assertIsNone(row.closing_point)
        self.assertEqual(row.status, "EN_CURSO")
        self.assertTrue(balance.sources["closing_snapshot"]["not_due"])
        self.assertEqual(balance.sources["period"]["data_through"], date(2026, 9, 3))
        self.assertEqual(official.calls[0]["end_date"], date(2026, 9, 3))

    def test_nearby_snapshot_days_are_not_substituted_for_month_boundaries(self):
        self._snapshot(self.parent_product, "1", datetime(2026, 6, 29, 8))
        self._snapshot(self.parent_product, "8", datetime(2026, 6, 29, 18))
        self._snapshot(self.parent_product, "8", datetime(2026, 7, 30, 18))
        service, _official = self._service()

        balance = service.build("2026-07")

        self.assertNotIn(self.parent.id, balance.rows)
        self.assertIsNone(balance.effective_snapshot_dates["opening"])
        self.assertIsNone(balance.effective_snapshot_dates["closing"])
        self.assertTrue(any("No se sustituye" in warning for warning in balance.warnings))

    def test_snapshot_history_and_job_manifest_hydrate_only_selected_rows(self):
        captured_at = timezone.make_aware(datetime(2026, 6, 30, 12))
        PointInventorySnapshot.objects.bulk_create([
            PointInventorySnapshot(
                branch=self.branch, product=product, sync_job=self.sync_job,
                stock=Decimal(index), captured_at=captured_at + timedelta(seconds=index),
            )
            for product in (self.parent_product, self.slice_product)
            for index in range(128)
        ])
        self._seal_inventory_job()
        service, _official = self._service()
        hydrated = []
        service._build_match_cache = {}

        def record_snapshot(sender, instance, **kwargs):
            hydrated.append(instance.pk)

        post_init.connect(record_snapshot, sender=PointInventorySnapshot)
        try:
            values, metadata, unresolved = service._load_snapshot(
                snapshot_date=date(2026, 6, 30), source="opening_snapshot",
            )
        finally:
            post_init.disconnect(record_snapshot, sender=PointInventorySnapshot)

        self.assertEqual(values[self.parent.id], (Decimal("127"), 1))
        self.assertEqual(values[self.slice.id], (Decimal("127"), 1))
        self.assertEqual(metadata["selected_rows"], 2)
        self.assertEqual(metadata["job_count_mismatches"], {})
        self.assertTrue(metadata["authoritative"])
        self.assertEqual(unresolved, [])
        self.assertEqual(len(hydrated), 2, "Historical candidates and job manifest must stay in PostgreSQL")

    def test_snapshot_database_selection_enforces_exact_calendar_day_and_ties(self):
        target = date(2026, 6, 30)
        cases = (
            # Exact day beats a more recent adjacent date; latest timestamp wins.
            (3, (datetime(2026, 7, 1, 23), datetime(2026, 6, 30, 8), datetime(2026, 6, 30, 23))),
            # Neither equidistant nor nearer days can substitute the target day.
            (3, (datetime(2026, 6, 29, 1), datetime(2026, 7, 1, 23))),
            (3, (datetime(2026, 6, 28, 23), datetime(2026, 7, 1, 1))),
            # Identical timestamps prefer the largest id.
            (3, (datetime(2026, 6, 30, 23), datetime(2026, 6, 30, 23))),
            # Local midnight and both tolerance boundaries, including an excluded day.
            (3, (datetime(2026, 6, 26, 23, 59), datetime(2026, 6, 27), datetime(2026, 7, 3, 23, 59), datetime(2026, 7, 4))),
            (0, (datetime(2026, 6, 29, 23, 59), datetime(2026, 6, 30), datetime(2026, 7, 1))),
            (5, (datetime(2026, 6, 25), datetime(2026, 7, 5, 23, 59))),
        )
        for tolerance, times in cases:
            with self.subTest(tolerance=tolerance, times=times), override_settings(
                PRODUCT_MONTH_CLOSURE_SNAPSHOT_TOLERANCE_DAYS=tolerance,
            ):
                PointInventorySnapshot.objects.all().delete()
                candidates = [self._snapshot(self.parent_product, str(index), when) for index, when in enumerate(times)]
                eligible = [item for item in candidates if timezone.localdate(item.captured_at) == target]
                expected = max(eligible, key=lambda item: (item.captured_at.timestamp(), item.pk)) if eligible else None
                service, _official = self._service()
                service._build_match_cache = {}
                values, metadata, _unresolved = service._load_snapshot(snapshot_date=target, source="opening_snapshot")
                if expected is None:
                    self.assertEqual(values, {})
                    self.assertIsNone(metadata["effective_date"])
                    self.assertEqual(metadata["selected_rows"], 0)
                    continue
                self.assertEqual(values[self.parent.id], (expected.stock, 1))
                self.assertEqual(metadata["effective_date"], timezone.localdate(expected.captured_at))
                self.assertEqual(metadata["selected_rows"], 1)

    def test_exact_snapshot_calendar_day_wins_over_adjacent_late_timestamp(self):
        self._snapshot(self.parent_product, "99", datetime(2026, 6, 29, 23))
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "88", datetime(2026, 7, 30, 23))
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 8))
        self._snapshot(self.slice_product, "0", datetime(2026, 6, 30, 8))
        self._snapshot(self.slice_product, "0", datetime(2026, 7, 31, 8))
        self._seal_inventory_job()
        service, _official = self._service()

        balance = service.build("2026-07")

        self.assertEqual(balance.rows[self.parent.id].opening_point, Decimal("10"))
        self.assertEqual(balance.rows[self.parent.id].closing_point, Decimal("10"))
        self.assertEqual(balance.effective_snapshot_dates["opening"], date(2026, 6, 30))
        self.assertEqual(balance.effective_snapshot_dates["closing"], date(2026, 7, 31))
        self.assertTrue(balance.sources["opening_snapshot"]["authoritative"])
        self.assertEqual(balance.sources["opening_snapshot"]["selected_rows"], 2)
        self.assertEqual(balance.sources["opening_snapshot"]["applied_rows"], 2)

    @override_settings(PRODUCT_MONTH_CLOSURE_SNAPSHOT_TOLERANCE_DAYS=0)
    def test_snapshot_local_calendar_day_preserves_dst_fold_timestamp_order(self):
        with timezone.override("America/Mazatlan"):
            # Mazatlan still observed DST in 2022: these wall times are one hour apart.
            first = self._snapshot(self.parent_product, "1", datetime(2022, 10, 30, 1, 30, fold=0))
            second = self._snapshot(self.parent_product, "2", datetime(2022, 10, 30, 1, 30, fold=1))
            self._snapshot(self.parent_product, "99", datetime(2022, 10, 31))
            self.assertEqual(second.captured_at.timestamp() - first.captured_at.timestamp(), 3600)
            service, _official = self._service()
            service._build_match_cache = {}

            values, metadata, _unresolved = service._load_snapshot(
                snapshot_date=date(2022, 10, 30), source="opening_snapshot",
            )

            self.assertEqual(values[self.parent.id], (Decimal("2"), 1))
            self.assertEqual(metadata["effective_date"], date(2022, 10, 30))

    def test_snapshot_branch_coverage_is_distinct_from_product_rows_and_respects_tolerance(self):
        second_branch = PointBranch.objects.create(
            external_id="LEDGER-2",
            name="Sucursal Ledger Dos",
            erp_branch=self.sucursal,
        )
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.slice_product, "20", datetime(2026, 6, 30, 8))
        PointInventorySnapshot.objects.create(
            branch=second_branch,
            product=self.parent_product,
            stock=Decimal("8"),
            captured_at=timezone.make_aware(datetime(2026, 6, 30, 8), timezone.get_current_timezone()),
            sync_job=self.sync_job,
        )
        self._snapshot(self.parent_product, "10", datetime(2026, 8, 5, 8))
        PointInventorySnapshot.objects.create(
            branch=second_branch,
            product=self.parent_product,
            stock=Decimal("8"),
            captured_at=timezone.make_aware(datetime(2026, 8, 5, 8), timezone.get_current_timezone()),
            sync_job=self.sync_job,
        )
        service, _official = self._service()

        balance = service.build("2026-07")

        opening = balance.sources["opening_snapshot"]
        closing = balance.sources["closing_snapshot"]
        self.assertEqual(opening["selected_rows"], 3)
        self.assertEqual(opening["selected_branch_count"], 2)
        self.assertEqual(opening["applied_branch_count"], 2)
        self.assertEqual(closing["selected_rows"], 0)
        self.assertEqual(closing["selected_branch_count"], 0)
        self.assertEqual(closing["applied_rows"], 0)
        self.assertEqual(closing["applied_branch_count"], 0)

    def test_snapshot_selection_does_not_borrow_prior_day_for_another_branch(self):
        second_branch = PointBranch.objects.create(
            external_id="LEDGER-PRIOR",
            name="Sucursal Ledger Previa",
            erp_branch=self.sucursal,
        )
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        PointInventorySnapshot.objects.create(
            branch=second_branch,
            product=self.parent_product,
            stock=Decimal("7"),
            captured_at=timezone.make_aware(datetime(2026, 6, 29, 18), timezone.get_current_timezone()),
            sync_job=self.sync_job,
        )
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 8))
        PointInventorySnapshot.objects.create(
            branch=second_branch,
            product=self.parent_product,
            stock=Decimal("7"),
            captured_at=timezone.make_aware(datetime(2026, 7, 31, 8), timezone.get_current_timezone()),
            sync_job=self.sync_job,
        )

        balance = self._service()[0].build("2026-07")

        self.assertIsNone(balance.rows[self.parent.id].opening_point)
        self.assertIn("SNAPSHOT_BRANCH_ALIAS_AMBIGUOUS", balance.issues)
        self.assertEqual(balance.sources["opening_snapshot"]["applied_branch_count"], 1)
        self.assertEqual(balance.sources["opening_snapshot"]["applied_coverage_key_count"], 1)
        self.assertFalse(balance.sources["sales"]["source_present"])
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_missing_closing_branch_coverage_blocks_all_rows(self):
        second_branch = PointBranch.objects.create(
            external_id="LEDGER-MISSING",
            name="Sucursal Ledger Faltante",
            erp_branch=self.sucursal,
        )
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        PointInventorySnapshot.objects.create(
            branch=second_branch,
            product=self.parent_product,
            stock=Decimal("8"),
            captured_at=timezone.make_aware(datetime(2026, 6, 30, 8), timezone.get_current_timezone()),
            sync_job=self.sync_job,
        )
        self._snapshot(self.parent_product, "18", datetime(2026, 7, 31, 8))

        balance = self._service()[0].build("2026-07")

        self.assertIn("SNAPSHOT_BRANCH_COVERAGE_INCOMPLETE", balance.issues)
        self.assertIn("MONTH_SOURCE_INCOMPLETE", balance.issues)
        self.assertEqual(balance.sources["opening_snapshot"]["missing_in_closing_branch_ids"], (second_branch.id,))
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_missing_product_coverage_with_same_branches_blocks_all_rows(self):
        second_branch = PointBranch.objects.create(
            external_id="LEDGER-PRODUCT",
            name="Sucursal Ledger Producto",
            erp_branch=self.sucursal,
        )
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.slice_product, "4", datetime(2026, 6, 30, 8))
        PointInventorySnapshot.objects.create(
            branch=second_branch,
            product=self.parent_product,
            stock=Decimal("8"),
            captured_at=timezone.make_aware(datetime(2026, 6, 30, 8), timezone.get_current_timezone()),
            sync_job=self.sync_job,
        )
        PointInventorySnapshot.objects.create(
            branch=second_branch,
            product=self.slice_product,
            stock=Decimal("3"),
            captured_at=timezone.make_aware(datetime(2026, 6, 30, 8), timezone.get_current_timezone()),
            sync_job=self.sync_job,
        )
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 8))
        PointInventorySnapshot.objects.create(
            branch=second_branch,
            product=self.parent_product,
            stock=Decimal("8"),
            captured_at=timezone.make_aware(datetime(2026, 7, 31, 8), timezone.get_current_timezone()),
            sync_job=self.sync_job,
        )

        balance = self._service()[0].build("2026-07")

        self.assertNotIn("SNAPSHOT_BRANCH_COVERAGE_INCOMPLETE", balance.issues)
        self.assertIn("SNAPSHOT_PRODUCT_COVERAGE_INCOMPLETE", balance.issues)
        self.assertTrue(balance.sources["opening_snapshot"]["missing_in_closing_coverage_keys"])
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_snapshot_coverage_keeps_distinct_point_products_that_map_to_one_recipe(self):
        alias_product = PointProduct.objects.create(
            external_id="ledger-parent-alias",
            sku="LEDGER-PARENT-ALIAS",
            name=self.parent.nombre,
        )
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(alias_product, "2", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 8))

        balance = self._service()[0].build("2026-07")

        opening = balance.sources["opening_snapshot"]
        self.assertEqual(opening["applied_coverage_key_count"], 2)
        self.assertIn((self.branch.id, self.parent_product.id), opening["applied_coverage_keys"])
        self.assertIn((self.branch.id, alias_product.id), opening["applied_coverage_keys"])
        self.assertIn("SNAPSHOT_PRODUCT_COVERAGE_INCOMPLETE", balance.issues)
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_nonoperational_cedis_mixed_with_store_makes_scopes_unavailable(self):
        cedis_erp, _ = Sucursal.objects.update_or_create(
            codigo="CEDIS",
            defaults={"nombre": "CEDIS", "activa": False},
        )
        cedis_branch = PointBranch.objects.create(
            external_id="LEDGER-CEDIS",
            name="Inventario central",
            erp_branch=cedis_erp,
        )
        for branch, opening, closing in (
            (self.branch, "3", "7"),
            (cedis_branch, "2", "5"),
        ):
            for stock, captured_at in (
                (opening, datetime(2026, 6, 30, 8)),
                (closing, datetime(2026, 7, 31, 8)),
            ):
                PointInventorySnapshot.objects.create(
                    branch=branch,
                    product=self.parent_product,
                    stock=Decimal(stock),
                    captured_at=timezone.make_aware(captured_at, timezone.get_current_timezone()),
                    sync_job=self.sync_job,
                )

        balance = self._service()[0].build("2026-07")
        row = balance.rows[self.parent.id]

        self.assertIn("SNAPSHOT_BRANCH_OUT_OF_SCOPE", balance.issues)
        self.assertIsNone(row.closing_point_cedis)
        self.assertIsNone(row.closing_point_sucursales)
        self.assertIsNone(row.closing_point)

    def test_inactive_erp_branch_makes_closing_total_unavailable(self):
        inactive_erp = Sucursal.objects.create(codigo="LEGACY", nombre="Sucursal inactiva", activa=False)
        inactive_branch = PointBranch.objects.create(
            external_id="LEDGER-INACTIVE",
            name="Punto legacy",
            erp_branch=inactive_erp,
        )
        for stock, captured_at in (
            ("4", datetime(2026, 6, 30, 8)),
            ("6", datetime(2026, 7, 31, 8)),
        ):
            PointInventorySnapshot.objects.create(
                branch=inactive_branch,
                product=self.parent_product,
                stock=Decimal(stock),
                captured_at=timezone.make_aware(captured_at, timezone.get_current_timezone()),
                sync_job=self.sync_job,
            )

        balance = self._service()[0].build("2026-07")
        row = balance.rows[self.parent.id]

        self.assertIn("SNAPSHOT_BRANCH_OUT_OF_SCOPE", balance.issues)
        self.assertIsNone(row.closing_point_cedis)
        self.assertIsNone(row.closing_point_sucursales)
        self.assertIsNone(row.closing_point)

    def test_snapshot_tolerance_is_evaluated_per_branch_product_key(self):
        second_branch = PointBranch.objects.create(
            external_id="LEDGER-STALE",
            name="Sucursal Ledger Fuera Tolerancia",
            erp_branch=self.sucursal,
        )
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        PointInventorySnapshot.objects.create(
            branch=second_branch,
            product=self.parent_product,
            stock=Decimal("8"),
            captured_at=timezone.make_aware(datetime(2026, 6, 26, 8), timezone.get_current_timezone()),
            sync_job=self.sync_job,
        )
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 8))
        PointInventorySnapshot.objects.create(
            branch=second_branch,
            product=self.parent_product,
            stock=Decimal("8"),
            captured_at=timezone.make_aware(datetime(2026, 7, 31, 8), timezone.get_current_timezone()),
            sync_job=self.sync_job,
        )

        balance = self._service()[0].build("2026-07")

        opening = balance.sources["opening_snapshot"]
        self.assertIsNone(balance.rows[self.parent.id].opening_point)
        self.assertIn("SNAPSHOT_BRANCH_ALIAS_AMBIGUOUS", balance.issues)
        self.assertEqual(opening["selected_branch_count"], 1)
        self.assertEqual(opening["applied_branch_count"], 1)
        self.assertEqual(opening["out_of_tolerance_key_count"], 0)
        self.assertIn("SNAPSHOT_BRANCH_COVERAGE_INCOMPLETE", balance.issues)

    def test_observed_point_rows_remain_primary_over_informative_facts(self):
        self._snapshot(self.slice_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.slice_product, "12", datetime(2026, 7, 31, 8))
        self._production(self.slice, "99", date(2026, 7, 10), "ignored")
        self._waste(self.slice, "99", datetime(2026, 7, 10, 12), "ignored")
        FactProduccionDiaria.objects.create(
            fecha=date(2026, 7, 10),
            sucursal=self.sucursal,
            receta=self.slice,
            producido=Decimal("5"),
            merma=Decimal("3"),
        )
        service, _official = self._service()

        row = service.build("2026-07").rows[self.slice.id]

        self.assertEqual(row.production, Decimal("99"))
        self.assertEqual(row.waste, Decimal("99"))
        self.assertEqual(service.build("2026-07").sources["production"]["source"], "PointProductionLine")
        self.assertFalse(service.build("2026-07").sources["production"]["authoritative"])
        self.assertNotIn(self.parent.id, service.build("2026-07").rows)

    def test_zero_facts_do_not_override_observed_point_rows(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 8))
        self._production(self.parent, "99", date(2026, 7, 10), "ignored-zero-fact")
        self._waste(self.parent, "99", datetime(2026, 7, 10, 12), "ignored-zero-fact")
        FactProduccionDiaria.objects.create(
            fecha=date(2026, 7, 10),
            sucursal=self.sucursal,
            receta=self.parent,
            producido=Decimal("0"),
            merma=Decimal("0"),
        )
        service, _official = self._service()

        balance = service.build("2026-07")

        self.assertEqual(balance.rows[self.parent.id].production, Decimal("99"))
        self.assertEqual(balance.rows[self.parent.id].waste, Decimal("99"))
        self.assertEqual(balance.sources["production"]["source"], "PointProductionLine")
        self.assertEqual(balance.sources["waste"]["source"], "PointWasteLine")

    def test_unmapped_zero_facts_do_not_block_per_field_fallbacks_but_mapped_zero_stays_authoritative(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 8))
        FactProduccionDiaria.objects.create(
            fecha=date(2026, 7, 10),
            sucursal=self.sucursal,
            receta=None,
            producido=Decimal("0"),
            vendido=Decimal("0"),
            merma=Decimal("0"),
        )
        self._production(self.parent, "2", date(2026, 7, 10), "after-unmapped-zero")
        self._waste(self.parent, "1", datetime(2026, 7, 10, 12), "after-unmapped-zero")
        VentaHistorica.objects.create(
            receta=self.parent,
            sucursal=self.sucursal,
            fecha=date(2026, 7, 10),
            cantidad=Decimal("3"),
            fuente="POINT_BRIDGE_SALES",
        )
        service, _official = self._service()

        fallback_balance = service.build("2026-07")

        self.assertEqual(fallback_balance.rows[self.parent.id].production, Decimal("2"))
        self.assertEqual(fallback_balance.rows[self.parent.id].waste, Decimal("1"))
        self.assertEqual(fallback_balance.rows[self.parent.id].sales, Decimal("3"))
        self.assertEqual(fallback_balance.sources["production"]["source"], "PointProductionLine")
        self.assertEqual(fallback_balance.sources["waste"]["source"], "PointWasteLine")
        self.assertEqual(fallback_balance.sources["sales"]["mode"], "bridge_history")

        FactProduccionDiaria.objects.create(
            fecha=date(2026, 7, 11),
            sucursal=self.sucursal,
            receta=self.parent,
            producido=Decimal("0"),
        )

        mapped_zero_balance = service.build("2026-07")

        self.assertEqual(mapped_zero_balance.rows[self.parent.id].production, Decimal("2"))
        self.assertEqual(mapped_zero_balance.rows[self.parent.id].waste, Decimal("1"))
        self.assertEqual(mapped_zero_balance.rows[self.parent.id].sales, Decimal("0"))
        self.assertEqual(mapped_zero_balance.sources["production"]["source"], "PointProductionLine")
        self.assertEqual(mapped_zero_balance.sources["waste"]["source"], "PointWasteLine")
        self.assertEqual(mapped_zero_balance.sources["sales"]["mode"], "production_facts")

    def test_monthly_waste_is_last_resort_fallback(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "8", datetime(2026, 7, 31, 8))
        MermaMensualSucursal.objects.create(
            periodo=date(2026, 7, 1),
            sucursal=self.sucursal,
            receta=self.parent,
            nombre_producto=self.parent.nombre,
            unidades_merma=Decimal("2"),
        )
        service, _official = self._service()

        balance = service.build("2026-07")

        self.assertEqual(balance.rows[self.parent.id].waste, Decimal("2"))
        self.assertEqual(balance.sources["waste"]["source"], "MermaMensualSucursal")

    def test_official_sales_priority_preserves_recipe_and_unmatched_rows(self):
        self._snapshot(self.slice_product, "20", datetime(2026, 6, 30, 8))
        self._snapshot(self.slice_product, "16", datetime(2026, 7, 31, 8))
        self._daily_sale(self.slice, self.slice_product, "999", date(2026, 7, 3), "ignored")
        service, _official = self._service(
            [
                {"Codigo": self.slice.codigo_point, "Nombre": self.slice.nombre, "Cantidad": Decimal("4")},
                {"Codigo": "UNKNOWN", "Nombre": "Producto no homologado", "Cantidad": Decimal("2")},
            ]
        )

        balance = service.build("2026-07")

        self.assertEqual(balance.rows[self.slice.id].sales, Decimal("4"))
        self.assertNotIn(self.parent.id, balance.rows)
        unresolved = next(item for item in balance.unresolved_movements if item.source == "official_sales")
        self.assertEqual(unresolved.item_code, "UNKNOWN")
        self.assertEqual(unresolved.quantity, Decimal("2"))
        self.assertEqual(balance.sources["sales"]["mode"], "official_monthly_report")
        self.assertEqual(balance.rows[self.slice.id].status, "REVISAR_FUENTE")
        with self.assertRaises(TypeError):
            balance.sources["sales"]["summary"]["venta"] = "mutada"

    def test_sales_falls_back_to_official_daily_then_facts(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "daily")
        service = MonthlyPointProductBalanceService(
            official_sales_report_service=_FailingOfficialSalesReportService()
        )

        daily_balance = service.build("2026-07")

        self.assertEqual(daily_balance.rows[self.parent.id].sales, Decimal("3"))
        self.assertEqual(daily_balance.sources["sales"]["mode"], "official_point_daily_sales")

        PointDailySale.objects.all().delete()
        FactProduccionDiaria.objects.create(
            fecha=date(2026, 7, 4),
            sucursal=self.sucursal,
            receta=self.parent,
            vendido=Decimal("2"),
        )

        fact_balance = service.build("2026-07")

        self.assertEqual(fact_balance.rows[self.parent.id].sales, Decimal("2"))
        self.assertEqual(fact_balance.sources["sales"]["mode"], "production_facts")

    def test_fact_sales_are_informative_only_without_point_provenance(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "8", datetime(2026, 7, 31, 8))
        FactProduccionDiaria.objects.create(
            fecha=date(2026, 7, 4),
            sucursal=self.sucursal,
            receta=self.parent,
            vendido=Decimal("2"),
        )

        balance = MonthlyPointProductBalanceService().build("2026-07")

        self.assertEqual(balance.rows[self.parent.id].sales, Decimal("2"))
        self.assertEqual(balance.sources["sales"]["mode"], "production_facts")
        self.assertFalse(balance.sources["sales"]["authoritative"])
        self.assertIn(
            "SALES_SOURCE_REQUIRES_REVIEW",
            balance.sources["sales"]["authority_issues"],
        )
        self.assertIn("SALES_SOURCE_REQUIRES_REVIEW", balance.issues)
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_auto_sales_mode_uses_persisted_daily_until_remote_refresh_is_requested(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "auto-daily")
        remote = _OfficialSalesReportService(
            [{"Codigo": self.parent.codigo_point, "Nombre": self.parent.nombre, "Cantidad": Decimal("2")}]
        )
        service = MonthlyPointProductBalanceService(official_sales_report_service=remote)

        persisted = service.build("2026-07")
        refreshed = service.build("2026-07", refresh_official_sales=True)

        self.assertEqual(remote.calls, [{"start_date": date(2026, 7, 1), "end_date": date(2026, 7, 31), "branch_external_id": None, "branch_display_name": None, "credito": None}])
        self.assertEqual(persisted.rows[self.parent.id].sales, Decimal("3"))
        self.assertEqual(persisted.sources["sales"]["configured_source_mode"], "AUTO")
        self.assertEqual(persisted.sources["sales"]["selection_reason"], "persisted_official_daily_sales")
        self.assertEqual(refreshed.rows[self.parent.id].sales, Decimal("2"))
        self.assertEqual(refreshed.sources["sales"]["selection_reason"], "remote_monthly_report")

    def test_bridge_history_sales_are_reference_only(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        VentaHistorica.objects.create(
            receta=self.parent,
            sucursal=self.sucursal,
            fecha=date(2026, 7, 3),
            cantidad=Decimal("3"),
            fuente="POINT_BRIDGE_SALES",
        )

        balance = MonthlyPointProductBalanceService().build("2026-07")

        self.assertEqual(balance.sources["sales"]["mode"], "bridge_history")
        self.assertFalse(balance.sources["sales"]["authoritative"])
        self.assertIn("SALES_SOURCE_REQUIRES_REVIEW", balance.issues)
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_official_daily_sales_without_month_job_are_non_authoritative(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "missing-job")

        balance = MonthlyPointProductBalanceService().build("2026-07")

        sales = balance.sources["sales"]
        self.assertIsNone(sales["job_id"])
        self.assertFalse(sales["authoritative"])
        self.assertIn("SALES_SYNC_JOB_MISSING", balance.issues)
        self.assertIn("SALES_SYNC_JOB_MISSING", sales["authority_issues"])
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_official_daily_sales_partial_and_failed_jobs_are_non_authoritative(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        for status, expected_issue in (
            (PointSyncJob.STATUS_PARTIAL, "SALES_SYNC_JOB_PARTIAL"),
            (PointSyncJob.STATUS_FAILED, "SALES_SYNC_JOB_FAILED"),
        ):
            with self.subTest(status=status):
                PointSyncJob.objects.filter(job_type=PointSyncJob.JOB_TYPE_SALES).delete()
                PointDailySale.objects.all().delete()
                job = self._official_sales_job(status=status)
                self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "bad-job", sync_job=job)

                balance = MonthlyPointProductBalanceService().build("2026-07")

                self.assertEqual(balance.sources["sales"]["job_status"], status)
                self.assertFalse(balance.sources["sales"]["authoritative"])
                self.assertIn(expected_issue, balance.issues)
                self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_official_daily_sales_with_full_successful_job_are_authoritative(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        self._snapshot(self.slice_product, "0", datetime(2026, 6, 30, 8))
        self._snapshot(self.slice_product, "0", datetime(2026, 7, 31, 8))
        self._seal_inventory_job()
        job = self._official_sales_job()
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "full-job", sync_job=job)
        self._movement_job("production")
        self._movement_job("waste")
        self._movement_job("conversions")

        balance = MonthlyPointProductBalanceService().build("2026-07")

        sales = balance.sources["sales"]
        self.assertEqual(sales["job_id"], job.id)
        self.assertEqual(sales["job_status"], PointSyncJob.STATUS_SUCCESS)
        self.assertTrue(sales["authoritative"])
        self.assertEqual(sales["official_daily_row_count"], 1)
        self.assertEqual(balance.rows[self.parent.id].status, "COINCIDE")

    def test_complete_official_daily_job_proves_an_authoritative_zero_month_without_rows(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 8))
        job = self._official_sales_job()
        job.result_summary = {**job.result_summary, "rows_imported": 0}
        job.save(update_fields=["result_summary", "updated_at"])

        balance = MonthlyPointProductBalanceService().build("2026-07")

        sales = balance.sources["sales"]
        self.assertTrue(sales["source_present"])
        self.assertTrue(sales["authoritative"])
        self.assertEqual(sales["job_id"], job.id)
        self.assertEqual(sales["official_daily_row_count"], 0)
        self.assertEqual(balance.rows[self.parent.id].sales, Decimal("0"))
        self.assertNotIn("SALES_SOURCE_MISSING", balance.issues)

    def test_zero_month_requires_explicit_writer_row_count(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 8))
        job = self._official_sales_job()
        summary = dict(job.result_summary)
        summary.pop("rows_imported")
        job.result_summary = summary
        job.save(update_fields=["result_summary", "updated_at"])

        balance = MonthlyPointProductBalanceService().build("2026-07")

        self.assertFalse(balance.sources["sales"]["authoritative"])
        self.assertIn("SALES_SYNC_COVERAGE_UNPROVEN", balance.issues)
        self.assertIn(
            "SALES_SYNC_COVERAGE_UNPROVEN",
            balance.sources["sales"]["authority_issues"],
        )

    def test_zero_month_is_not_authoritative_without_expected_branch_days(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 8))
        job = self._official_sales_job()
        job.result_summary = {
            **job.result_summary,
            "branch_days_processed": 0,
            "rows_imported": 0,
        }
        job.save(update_fields=["result_summary", "updated_at"])
        PointExtractionLog.objects.filter(sync_job=job).delete()

        with patch(
            "pos_bridge.services.monthly_product_balance_service.PointSalesBranchIndicatorService.canonical_branches",
            return_value=[],
        ):
            balance = MonthlyPointProductBalanceService().build("2026-07")

        self.assertFalse(balance.sources["sales"]["authoritative"])
        self.assertIn("SALES_SYNC_COVERAGE_UNPROVEN", balance.issues)

    def test_official_daily_writer_count_must_match_persisted_rows(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        job = self._official_sales_job()
        job.result_summary = {**job.result_summary, "rows_imported": 2}
        job.save(update_fields=["result_summary", "updated_at"])
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "count-mismatch", sync_job=job)

        balance = MonthlyPointProductBalanceService().build("2026-07")

        self.assertFalse(balance.sources["sales"]["authoritative"])
        self.assertIn("SALES_SYNC_COVERAGE_UNPROVEN", balance.issues)

    def test_official_daily_sales_require_unrestricted_writer_contract_and_proven_coverage(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        month_days = iter_business_dates(date(2026, 7, 1), date(2026, 7, 31))
        restricted_parameters = (
            {"branch_filter": self.branch.external_id},
            {"max_days": 1},
            {"excluded_ranges": [["2026-07-10", "2026-07-10"]]},
            {"credito_scopes": ["credito"]},
        )
        for index, override in enumerate(restricted_parameters):
            with self.subTest(override=override):
                PointDailySale.objects.all().delete()
                PointSyncJob.objects.filter(job_type=PointSyncJob.JOB_TYPE_SALES).delete()
                parameters = {
                    "source": "POINT_OFFICIAL_REPORT",
                    "start_date": "2026-07-01",
                    "end_date": "2026-07-31",
                    "branch_filter": "",
                    "credito_scopes": ["null"],
                    "excluded_ranges": [],
                    "max_days": None,
                    **override,
                }
                job = self._official_sales_job(parameters=parameters)
                self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), f"restricted-{index}", sync_job=job)

                balance = MonthlyPointProductBalanceService().build("2026-07")

                self.assertFalse(balance.sources["sales"]["authoritative"])
                self.assertIn("SALES_SYNC_JOB_RESTRICTED", balance.issues)

        PointDailySale.objects.all().delete()
        PointSyncJob.objects.filter(job_type=PointSyncJob.JOB_TYPE_SALES).delete()
        incomplete_job = self._official_sales_job(covered_days=month_days[:-1])
        incomplete_job.result_summary["branch_days_processed"] = len(month_days) - 1
        incomplete_job.save(update_fields=["result_summary"])
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "incomplete", sync_job=incomplete_job)

        incomplete = MonthlyPointProductBalanceService().build("2026-07")

        self.assertFalse(incomplete.sources["sales"]["authoritative"])
        self.assertIn("SALES_SYNC_COVERAGE_UNPROVEN", incomplete.issues)
        self.assertEqual(incomplete.sources["sales"]["coverage_expected_branch_days"], len(month_days))
        self.assertEqual(incomplete.sources["sales"]["coverage_logged_branch_days"], len(month_days) - 1)

    def test_opening_exception_logs_do_not_count_as_successful_coverage(self):
        self.sucursal.fecha_apertura = date(2026, 7, 15)
        self.sucursal.save(update_fields=["fecha_apertura"])
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        month_days = iter_business_dates(date(2026, 7, 1), date(2026, 7, 31))
        eligible_days = [sale_date for sale_date in month_days if sale_date >= self.sucursal.fecha_apertura]
        job = self._official_sales_job(covered_days=eligible_days)
        job.result_summary["branch_days_processed"] = len(eligible_days)
        job.save(update_fields=["result_summary"])
        for sale_date in month_days:
            if sale_date >= self.sucursal.fecha_apertura:
                continue
            PointExtractionLog.objects.create(
                sync_job=job,
                level=PointExtractionLog.LEVEL_INFO,
                message=f"Backfill oficial no aplica por apertura para {self.branch.external_id} {sale_date.isoformat()}.",
                context={
                    "branch": self.branch.name,
                    "branch_external_id": self.branch.external_id,
                    "sale_date": sale_date.isoformat(),
                    "status": "NO_APLICA_POR_APERTURA",
                    "reason": "Sucursal todavía no operativa en esta fecha.",
                },
            )
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 15), "opened", sync_job=job)

        balance = MonthlyPointProductBalanceService().build("2026-07")

        self.assertTrue(balance.sources["sales"]["authoritative"])
        self.assertEqual(balance.sources["sales"]["coverage_expected_branch_days"], len(eligible_days))
        self.assertEqual(balance.sources["sales"]["coverage_logged_branch_days"], len(eligible_days))

    def test_warning_log_never_satisfies_successful_coverage(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        month_days = iter_business_dates(date(2026, 7, 1), date(2026, 7, 31))
        omitted_day = month_days[0]
        job = self._official_sales_job(covered_days=month_days[1:])
        PointExtractionLog.objects.create(
            sync_job=job,
            level=PointExtractionLog.LEVEL_WARNING,
            message=f"Backfill oficial omitido para {self.branch.external_id} {omitted_day.isoformat()} por error de extracción.",
            context={
                "branch": self.branch.name,
                "branch_external_id": self.branch.external_id,
                "sale_date": omitted_day.isoformat(),
                "error": "Point 500",
            },
        )
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "warning", sync_job=job)

        balance = MonthlyPointProductBalanceService().build("2026-07")

        self.assertFalse(balance.sources["sales"]["authoritative"])
        self.assertIn("SALES_SYNC_COVERAGE_UNPROVEN", balance.issues)
        self.assertEqual(balance.sources["sales"]["coverage_logged_branch_days"], len(month_days) - 1)

    def test_unrelated_log_shape_is_ignored_for_successful_coverage(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        job = self._official_sales_job()
        PointExtractionLog.objects.create(
            sync_job=job,
            level=PointExtractionLog.LEVEL_INFO,
            message="Indicador diario no disponible para EXTRA 2026-07-03; se conserva venta oficial sin tickets.",
            context={
                "branch": "Sucursal extra",
                "branch_external_id": "EXTRA",
                "sale_date": "2026-07-03",
                "error": "sin indicador",
            },
        )
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "unrelated", sync_job=job)

        balance = MonthlyPointProductBalanceService().build("2026-07")

        self.assertTrue(balance.sources["sales"]["authoritative"])
        self.assertEqual(balance.sources["sales"]["coverage_logged_branch_days"], 31)

    def test_materialized_bridge_duplicate_reconciles_with_authoritative_daily_sales(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        job = self._official_sales_job()
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "official", sync_job=job)
        VentaHistorica.objects.create(
            receta=self.parent,
            sucursal=self.sucursal,
            fecha=date(2026, 7, 3),
            cantidad=Decimal("3"),
            fuente="POINT_BRIDGE_SALES",
        )

        balance = MonthlyPointProductBalanceService().build("2026-07")

        self.assertTrue(balance.sources["sales"]["authoritative"])
        self.assertTrue(balance.sources["sales"]["materialized_bridge_reconciled"])
        self.assertNotIn("SALES_SOURCE_MIXED", balance.issues)
        self.assertEqual(balance.rows[self.parent.id].sales, Decimal("3"))

    def test_consumption_and_non_recipe_sales_do_not_require_a_recipe_mirror(self):
        job = self._official_sales_job()
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "cake", sync_job=job)
        for name, code in (("Empaque Pastel", "EMP"), ("TOPPING FRESA C", "TOP"), ("TE DEL JARDIN", "TE")):
            recipe = self._recipe(name, code)
            product = self._product(recipe, code)
            if code == "TE":
                recipe.categoria = "TE"
                recipe.save(update_fields=["categoria"])
                product.category = "TE"
                product.save(update_fields=["category"])
            self._daily_sale(recipe, product, "2", date(2026, 7, 3), code, sync_job=job)
        job.result_summary["rows_imported"] = 4
        job.save(update_fields=["result_summary"])
        VentaHistorica.objects.create(receta=self.parent, sucursal=self.sucursal,
            fecha=date(2026, 7, 3), cantidad=Decimal("3"), fuente="POINT_BRIDGE_SALES")

        balance = MonthlyPointProductBalanceService().build("2026-07")

        self.assertTrue(balance.sources["sales"]["authoritative"])
        self.assertTrue(balance.sources["sales"]["materialized_bridge_reconciled"])
        self.assertEqual(PointDailySale.objects.count(), 4)

    def test_incremental_movement_updates_preserve_month_authority(self):
        for family in ("production", "waste"):
            baseline = self._movement_job(family, rows_seen=2)
            if family == "production":
                first = self._production(self.parent, "1", date(2026, 7, 10), family+"-first", sync_job=baseline)
                updated = self._production(self.parent, "2", date(2026, 7, 30), family+"-last", sync_job=baseline)
            else:
                first = self._waste(self.parent, "1", datetime(2026, 7, 10, 12), family+"-first", sync_job=baseline)
                updated = self._waste(self.parent, "2", datetime(2026, 7, 30, 12), family+"-last", sync_job=baseline)
            baseline.finished_at = timezone.now()
            baseline.save(update_fields=["finished_at"])
            rolling = self._movement_job(family, start="2026-07-26", end="2026-08-02", rows_seen=1)
            rolling.finished_at = timezone.now()
            rolling.save(update_fields=["finished_at"])
            updated.sync_job = rolling
            updated.save(update_fields=["sync_job"])
            service, _ = self._service()
            metadata = service._validate_month_movement_job(family=family,
                month_start=date(2026, 7, 1), month_end=date(2026, 7, 31),
                row_job_ids=[first.sync_job_id, rolling.id])
            self.assertTrue(metadata["authoritative"], metadata)
            self.assertEqual(set(metadata["selected_sync_job_ids"]), {baseline.id, rolling.id})
            for status, branch_filter in ((PointSyncJob.STATUS_FAILED, ""), (PointSyncJob.STATUS_SUCCESS, "LEDGER")):
                rolling.status, rolling.parameters["branch_filter"] = status, branch_filter
                rolling.save(update_fields=["status", "parameters"])
                metadata = service._validate_month_movement_job(family=family,
                    month_start=date(2026, 7, 1), month_end=date(2026, 7, 31),
                    row_job_ids=[first.sync_job_id, rolling.id])
                self.assertFalse(metadata["authoritative"])
            rolling.parameters["branch_filter"] = ""
            rolling.save(update_fields=["parameters"])
            type(updated).objects.filter(pk=updated.pk).update(created_at=timezone.now())
            metadata = service._validate_month_movement_job(family=family,
                month_start=date(2026, 7, 1), month_end=date(2026, 7, 31),
                row_job_ids=[first.sync_job_id, rolling.id])
            self.assertFalse(metadata["authoritative"], "New monthly rows cannot masquerade as re-linked originals")

    def test_overlapping_incremental_writers_keep_their_original_count_evidence(self):
        baseline = self._movement_job("production", rows_seen=3)
        first = self._production(self.parent, "1", date(2026, 7, 10), "overlap-first", sync_job=baseline)
        middle = self._production(self.parent, "2", date(2026, 7, 29), "overlap-middle", sync_job=baseline)
        last = self._production(self.parent, "3", date(2026, 7, 30), "overlap-last", sync_job=baseline)
        baseline.finished_at = timezone.now()
        baseline.save(update_fields=["finished_at"])
        older = self._movement_job("production", start="2026-07-26", end="2026-08-02", rows_seen=2)
        older.finished_at = timezone.now()
        older.save(update_fields=["finished_at"])
        newer = self._movement_job("production", start="2026-07-30", end="2026-08-02", rows_seen=1)
        newer.finished_at = timezone.now()
        newer.save(update_fields=["finished_at"])
        middle.sync_job, last.sync_job = older, newer
        middle.save(update_fields=["sync_job"])
        last.save(update_fields=["sync_job"])
        service, _ = self._service()
        metadata = service._validate_month_movement_job(family="production",
            month_start=date(2026, 7, 1), month_end=date(2026, 7, 31),
            row_job_ids=[first.sync_job_id, older.id, newer.id])
        self.assertTrue(metadata["authoritative"], metadata)
        older.result_summary["production_lines_seen"] = 99
        older.save(update_fields=["result_summary"])
        metadata = service._validate_month_movement_job(family="production",
            month_start=date(2026, 7, 1), month_end=date(2026, 7, 31),
            row_job_ids=[first.sync_job_id, older.id, newer.id])
        self.assertFalse(metadata["authoritative"])

    def test_authoritative_product_overlay_is_a_valid_materialization_and_sales_source(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        job = self._official_sales_job()
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "official", sync_job=job)
        VentaAutoritativaPoint.objects.create(
            branch=self.sucursal,
            product=self.slice,
            sale_date=date(2026, 7, 3),
            product_code=self.slice.codigo_point,
            point_name=self.slice.nombre,
            quantity=Decimal("4"),
        )
        VentaHistorica.objects.bulk_create([
            VentaHistorica(
                receta=self.parent,
                sucursal=self.sucursal,
                fecha=date(2026, 7, 3),
                cantidad=Decimal("3"),
                fuente="POINT_BRIDGE_SALES",
            ),
            VentaHistorica(
                receta=self.slice,
                sucursal=self.sucursal,
                fecha=date(2026, 7, 3),
                cantidad=Decimal("4"),
                fuente="POINT_BRIDGE_SALES",
            ),
        ])

        balance = MonthlyPointProductBalanceService().build("2026-07")

        self.assertTrue(balance.sources["sales"]["authoritative"])
        self.assertTrue(balance.sources["sales"]["materialized_bridge_reconciled"])
        self.assertEqual(balance.rows[self.parent.id].sales, Decimal("3"))
        self.assertEqual(balance.rows[self.slice.id].sales, Decimal("4"))
        self.assertNotIn("SALES_SOURCE_MIXED", balance.issues)

    def test_divergent_or_unmatched_bridge_rows_block_daily_sales_authority(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        job = self._official_sales_job()
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "official", sync_job=job)
        VentaHistorica.objects.create(
            receta=self.parent,
            sucursal=self.sucursal,
            fecha=date(2026, 7, 3),
            cantidad=Decimal("4"),
            fuente="POINT_BRIDGE_SALES",
        )

        balance = MonthlyPointProductBalanceService().build("2026-07")

        self.assertFalse(balance.sources["sales"]["authoritative"])
        self.assertFalse(balance.sources["sales"]["materialized_bridge_reconciled"])
        self.assertIn("SALES_SOURCE_MIXED", balance.issues)

    def test_all_unmatched_bridge_sales_are_preserved_and_non_authoritative(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 8))
        class _LegacyBridgeRows(list):
            def only(self, *_fields):
                return self

            def select_related(self, *_fields):
                return self

            def order_by(self, *_fields):
                return self

        # The current model protects this invariant, but old materializations can
        # contain it. Exercise the defensive read path against that legacy shape.
        legacy_rows = _LegacyBridgeRows(
            [
                SimpleNamespace(
                    id=999,
                    receta_id=None,
                    sucursal_id=self.sucursal.id,
                    sucursal=self.sucursal,
                    fecha=date(2026, 7, 3),
                    cantidad=Decimal("3"),
                )
            ]
        )
        with patch(
            "pos_bridge.services.monthly_product_balance_service.VentaHistorica.objects.filter",
            return_value=legacy_rows,
        ):
            balance = MonthlyPointProductBalanceService().build("2026-07")

        sales = balance.sources["sales"]
        self.assertEqual(sales["mode"], "bridge_history")
        self.assertTrue(sales["source_present"])
        self.assertEqual(sales["raw_row_count"], 1)
        self.assertEqual(sales["unresolved_rows"], 1)
        self.assertFalse(sales["authoritative"])
        self.assertIn("BRIDGE_UNRESOLVED", balance.issues)
        unresolved = next(item for item in balance.unresolved_movements if item.source == "bridge_sales")
        self.assertEqual(unresolved.quantity, Decimal("3"))

    def test_daily_sales_bulk_load_selected_jobs_once(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "0", datetime(2026, 7, 31, 8))
        job = self._official_sales_job()
        job.result_summary = {**job.result_summary, "rows_imported": 31}
        job.save(update_fields=["result_summary", "updated_at"])
        for day in range(1, 32):
            product = PointProduct.objects.create(
                external_id=f"daily-query-{day}",
                sku=f"DAILY-QUERY-{day}",
                name=f"Venta consulta {day}",
            )
            PointDailySale.objects.create(
                branch=self.branch,
                product=product,
                receta=self.parent,
                sync_job=job,
                sale_date=date(2026, 7, day),
                quantity=Decimal("0"),
                source_endpoint="/Report/PrintReportes?idreporte=3",
            )

        with CaptureQueriesContext(connection) as queries:
            balance = MonthlyPointProductBalanceService().build("2026-07")

        job_queries = [query for query in queries if "pos_bridge_sync_jobs" in query["sql"]]
        self.assertTrue(balance.sources["sales"]["authoritative"])
        # Snapshot opening/final, ventas y las tres familias de movimientos se
        # cargan en lotes; la autoridad mensual añade una sola consulta compartida.
        self.assertEqual(len(job_queries), 6)

    def test_official_daily_and_legacy_history_mix_is_non_authoritative(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        job = self._official_sales_job()
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "mixed", sync_job=job)
        VentaHistorica.objects.create(
            receta=self.parent,
            sucursal=self.sucursal,
            fecha=date(2026, 7, 3),
            cantidad=Decimal("99"),
            fuente="POINT_BRIDGE_SALES",
        )

        balance = MonthlyPointProductBalanceService().build("2026-07")

        sales = balance.sources["sales"]
        self.assertEqual(balance.rows[self.parent.id].sales, Decimal("3"))
        self.assertEqual(sales["legacy_bridge_row_count"], 1)
        self.assertFalse(sales["authoritative"])
        self.assertIn("SALES_SOURCE_MIXED", balance.issues)
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_daily_sales_linked_to_inventory_job_stay_blocked_despite_separate_successful_sales_job(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "inventory-provenance")
        self._official_sales_job()

        balance = MonthlyPointProductBalanceService().build("2026-07")

        sales = balance.sources["sales"]
        self.assertEqual(sales["selected_row_job_ids"], (self.sync_job.id,))
        self.assertFalse(sales["authoritative"])
        self.assertIn("SALES_SYNC_JOB_MISSING", balance.issues)
        self.assertTrue(sales["rejected_provenance"])

    def test_daily_sales_linked_to_partial_job_stay_blocked_despite_separate_successful_sales_job(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        partial_job = self._official_sales_job(status=PointSyncJob.STATUS_PARTIAL)
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "partial-provenance", sync_job=partial_job)
        self._official_sales_job(status=PointSyncJob.STATUS_SUCCESS)

        balance = MonthlyPointProductBalanceService().build("2026-07")

        self.assertEqual(balance.sources["sales"]["selected_row_job_ids"], (partial_job.id,))
        self.assertFalse(balance.sources["sales"]["authoritative"])
        self.assertIn("SALES_SYNC_JOB_PARTIAL", balance.issues)

    def test_daily_sales_with_mixed_job_ids_are_conservative(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        first_job = self._official_sales_job()
        second_job = self._official_sales_job()
        self._daily_sale(self.parent, self.parent_product, "1", date(2026, 7, 3), "mixed-job-one", sync_job=first_job)
        self._daily_sale(self.parent, self.parent_product, "2", date(2026, 7, 4), "mixed-job-two", sync_job=second_job)

        balance = MonthlyPointProductBalanceService().build("2026-07")

        self.assertEqual(balance.sources["sales"]["selected_row_job_ids"], tuple(sorted((first_job.id, second_job.id))))
        self.assertFalse(balance.sources["sales"]["authoritative"])
        self.assertIn("SALES_SYNC_JOB_MIXED", balance.issues)

    def test_daily_sales_accept_complete_overlapping_rolling_job_manifest(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        first_days = list(iter_business_dates(date(2026, 7, 1), date(2026, 7, 15)))
        second_days = list(iter_business_dates(date(2026, 7, 14), date(2026, 7, 31)))
        first_job = self._official_sales_job(
            parameters={
                "source": "POINT_OFFICIAL_REPORT", "start_date": "2026-07-01", "end_date": "2026-07-15",
                "branch_filter": "", "credito_scopes": ["null"], "excluded_ranges": [], "max_days": 15,
            },
            covered_days=first_days,
        )
        second_job = self._official_sales_job(
            parameters={
                "source": "POINT_OFFICIAL_REPORT", "start_date": "2026-07-14", "end_date": "2026-07-31",
                "branch_filter": "", "credito_scopes": ["null"], "excluded_ranges": [], "max_days": 18,
            },
            covered_days=second_days,
        )
        for job, days in ((first_job, first_days), (second_job, second_days)):
            job.result_summary["branch_days_processed"] = len(days)
            job.result_summary["rows_imported"] = 1
            job.save(update_fields=["result_summary"])
        first_job.logs.filter(context__sale_date="2026-07-03").update(context={
            "branch": self.branch.name,
            "branch_external_id": self.branch.external_id,
            "sale_date": "2026-07-03",
            "rows_imported": 1,
            "rows_deleted": 0,
            "reports_downloaded": 1,
        })
        second_job.logs.filter(context__sale_date="2026-07-20").update(context={
            "branch": self.branch.name,
            "branch_external_id": self.branch.external_id,
            "sale_date": "2026-07-20",
            "rows_imported": 1,
            "rows_deleted": 0,
            "reports_downloaded": 1,
        })
        self._daily_sale(self.parent, self.parent_product, "1", date(2026, 7, 3), "rolling-job-one", sync_job=first_job)
        self._daily_sale(self.parent, self.parent_product, "2", date(2026, 7, 20), "rolling-job-two", sync_job=second_job)

        balance = MonthlyPointProductBalanceService().build("2026-07")

        self.assertTrue(balance.sources["sales"]["authoritative"])
        self.assertEqual(
            balance.sources["sales"]["selected_row_job_ids"],
            tuple(sorted((first_job.id, second_job.id))),
        )
        self.assertEqual(balance.sources["sales"]["coverage_logged_branch_days"], 31)
        self.assertNotIn("SALES_SYNC_JOB_MIXED", balance.issues)

    def test_linked_old_month_job_is_found_beyond_fifty_newer_unrelated_jobs(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        linked_job = self._official_sales_job()
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "old-linked-job", sync_job=linked_job)
        for index in range(51):
            PointSyncJob.objects.create(
                job_type=PointSyncJob.JOB_TYPE_SALES,
                status=PointSyncJob.STATUS_SUCCESS,
                parameters={
                    "source": "POINT_OFFICIAL_REPORT",
                    "start_date": "2026-08-01",
                    "end_date": "2026-08-31",
                    "sequence": index,
                },
            )

        balance = MonthlyPointProductBalanceService().build("2026-07")

        self.assertEqual(balance.sources["sales"]["job_id"], linked_job.id)
        self.assertTrue(balance.sources["sales"]["authoritative"])

    @override_settings(PRODUCT_MONTH_CLOSURE_SALES_SOURCE_MODE="OFFICIAL_MONTHLY_REPORT")
    def test_strict_official_sales_mode_requires_refresh_and_marks_fallback_non_authoritative(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "strict-daily")
        remote = _OfficialSalesReportService(
            [{"Codigo": self.parent.codigo_point, "Nombre": self.parent.nombre, "Cantidad": Decimal("2")}]
        )
        service = MonthlyPointProductBalanceService(official_sales_report_service=remote)

        unrefreshed = service.build("2026-07")
        refreshed = service.build("2026-07", refresh_official_sales=True)

        self.assertEqual(remote.calls, [{"start_date": date(2026, 7, 1), "end_date": date(2026, 7, 31), "branch_external_id": None, "branch_display_name": None, "credito": None}])
        self.assertIn("OFFICIAL_SALES_REFRESH_REQUIRED", unrefreshed.issues)
        self.assertFalse(unrefreshed.sources["sales"]["authoritative"])
        self.assertEqual(unrefreshed.rows[self.parent.id].status, "REVISAR_FUENTE")
        self.assertTrue(refreshed.sources["sales"]["authoritative"])
        self.assertEqual(refreshed.sources["sales"]["mode"], "official_monthly_report")

    @override_settings(PRODUCT_MONTH_CLOSURE_SALES_SOURCE_MODE="OFFICIAL_MONTHLY_REPORT")
    def test_strict_official_sales_mode_keeps_remote_failure_blocking_after_persisted_fallback(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "strict-failure-daily")
        service = MonthlyPointProductBalanceService(
            official_sales_report_service=_FailingOfficialSalesReportService(),
            refresh_official_sales=True,
        )

        balance = service.build("2026-07")

        self.assertEqual(balance.sources["sales"]["mode"], "official_point_daily_sales")
        self.assertFalse(balance.sources["sales"]["authoritative"])
        self.assertIn("OFFICIAL_SALES_REPORT_INVALID", balance.issues)
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    @override_settings(PRODUCT_MONTH_CLOSURE_SALES_SOURCE_MODE="BRIDGE_HISTORY")
    def test_bridge_history_mode_skips_daily_sales_and_prefers_facts(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "8", datetime(2026, 7, 31, 8))
        self._daily_sale(self.parent, self.parent_product, "99", date(2026, 7, 3), "daily-skipped")
        FactProduccionDiaria.objects.create(
            fecha=date(2026, 7, 3),
            sucursal=self.sucursal,
            receta=self.parent,
            vendido=Decimal("2"),
        )
        remote = _UnexpectedOfficialSalesReportService()

        balance = MonthlyPointProductBalanceService(official_sales_report_service=remote).build("2026-07")

        self.assertEqual(remote.calls, 0)
        self.assertEqual(balance.rows[self.parent.id].sales, Decimal("2"))
        self.assertEqual(balance.sources["sales"]["mode"], "production_facts")
        self.assertEqual(balance.sources["sales"]["configured_source_mode"], "BRIDGE_HISTORY")

    def test_official_daily_sales_preserve_mixed_unmatched_rows(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "matched")
        unknown_product = PointProduct.objects.create(
            external_id="daily-unmatched",
            sku="DAILY-UNKNOWN",
            name="Venta diaria desconocida",
        )
        self._daily_sale(None, unknown_product, "4", date(2026, 7, 4), "unmatched")
        service = MonthlyPointProductBalanceService(
            official_sales_report_service=_FailingOfficialSalesReportService()
        )

        balance = service.build("2026-07")

        self.assertEqual(balance.rows[self.parent.id].sales, Decimal("3"))
        self.assertEqual(balance.sources["sales"]["mode"], "official_point_daily_sales")
        unresolved = next(item for item in balance.unresolved_movements if item.source == "official_daily_sales")
        self.assertEqual(unresolved.item_code, "DAILY-UNKNOWN")
        self.assertEqual(unresolved.item_name, "Venta diaria desconocida")
        self.assertEqual(unresolved.branch_external_id, self.branch.external_id)
        self.assertEqual(unresolved.movement_date, date(2026, 7, 4))
        self.assertEqual(unresolved.quantity, Decimal("4"))
        self.assertEqual(unresolved.issue, "SALES_DESTINATION_UNRESOLVED")
        self.assertEqual(balance.source_counts["official_daily_sales_unresolved"], 1)
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")
        self.assertIn("MONTH_SOURCE_INCOMPLETE", balance.rows[self.parent.id].issues)

    def test_non_recipe_sales_do_not_create_false_recipe_issues(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "matched")
        topping = PointProduct.objects.create(
            external_id="daily-topping",
            sku="TOPPING-FRESA-M",
            name="TOPPING FRESA M",
            category="Pastel Mediano",
        )
        self._daily_sale(None, topping, "4", date(2026, 7, 4), "topping")

        balance = MonthlyPointProductBalanceService(
            official_sales_report_service=_FailingOfficialSalesReportService()
        ).build("2026-07")

        self.assertEqual(balance.rows[self.parent.id].sales, Decimal("3"))
        self.assertFalse(any(item.item_code == "TOPPING-FRESA-M" for item in balance.unresolved_movements))
        self.assertEqual(balance.source_counts["official_daily_sales_unresolved"], 0)

    def test_daily_sale_without_link_uses_existing_erp_recipe_code(self):
        topping_recipe = self._recipe("TOPPING FRESA M", "TOPPING-FRESA-M")
        topping_product = self._product(topping_recipe, "topping-existing-recipe")
        self._snapshot(topping_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(topping_product, "6", datetime(2026, 7, 31, 8))
        self._daily_sale(None, topping_product, "4", date(2026, 7, 4), "topping-unlinked")

        balance = MonthlyPointProductBalanceService(
            official_sales_report_service=_FailingOfficialSalesReportService()
        ).build("2026-07")

        self.assertEqual(balance.rows[topping_recipe.id].sales, Decimal("4"))
        self.assertFalse(any(item.item_code == "TOPPING-FRESA-M" for item in balance.unresolved_movements))

    def test_all_unmatched_official_daily_sales_do_not_fall_through_to_facts(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 8))
        unknown_product = PointProduct.objects.create(
            external_id="daily-all-unmatched",
            sku="DAILY-ONLY-UNKNOWN",
            name="Única venta desconocida",
        )
        self._daily_sale(None, unknown_product, "5", date(2026, 7, 5), "only-unmatched")
        FactProduccionDiaria.objects.create(
            fecha=date(2026, 7, 5),
            sucursal=self.sucursal,
            receta=self.parent,
            vendido=Decimal("99"),
        )
        service = MonthlyPointProductBalanceService(
            official_sales_report_service=_FailingOfficialSalesReportService()
        )

        balance = service.build("2026-07")

        self.assertEqual(balance.rows[self.parent.id].sales, Decimal("0"))
        self.assertEqual(balance.sources["sales"]["mode"], "official_point_daily_sales")
        self.assertEqual(balance.source_counts["official_daily_sales_unresolved"], 1)
        self.assertTrue(any(item.source == "official_daily_sales" for item in balance.unresolved_movements))

    def test_default_build_never_fetches_remote_official_report(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 8))
        remote = _UnexpectedOfficialSalesReportService()
        service = MonthlyPointProductBalanceService(official_sales_report_service=remote)

        balance = service.build("2026-07")

        self.assertEqual(remote.calls, 0)
        self.assertFalse(balance.sources["sales"]["source_present"])
        self.assertFalse(balance.sources["sales"]["authoritative"])
        self.assertIsNone(balance.rows[self.parent.id].sales)
        self.assertIsNone(balance.rows[self.parent.id].calculated_closing)
        self.assertIn("CALCULATED_CLOSING_MISSING", balance.rows[self.parent.id].issues)
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_authoritative_zero_sales_is_preserved_as_zero(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 8))
        service, _official = self._service(
            [{"Codigo": self.parent.codigo_point, "Nombre": self.parent.nombre, "Cantidad": Decimal("0")}]
        )
        self._movement_job("production")
        self._movement_job("waste")
        self._movement_job("conversions")

        row = service.build("2026-07").rows[self.parent.id]

        self.assertEqual(row.sales, Decimal("0"))
        self.assertEqual(row.calculated_closing, Decimal("10"))
        self.assertNotIn("SALES_SOURCE_MISSING", row.issues)

    def test_legacy_inventory_job_without_explicit_contract_is_not_authoritative(self):
        for captured_at in (datetime(2026, 6, 30, 8), datetime(2026, 7, 31, 8)):
            self._snapshot(self.parent_product, "10", captured_at)
            self._snapshot(self.slice_product, "4", captured_at)

        opening = self._service()[0].build("2026-07").sources["opening_snapshot"]

        self.assertFalse(opening["sync_job_verified"])
        self.assertFalse(opening["authoritative"])

    def test_inventory_job_with_explicit_exact_contract_is_authoritative(self):
        for captured_at in (datetime(2026, 6, 30, 8), datetime(2026, 7, 31, 8)):
            self._snapshot(self.parent_product, "10", captured_at)
            self._snapshot(self.slice_product, "4", captured_at)
        self.sync_job.parameters = {"branch_filter": "", "limit_branches": None}
        self.sync_job.result_summary = {
            "branches_processed": 1,
            "products_seen": 4,
            "snapshots_created": 4,
        }
        self.sync_job.save(update_fields=["parameters", "result_summary"])

        opening = self._service()[0].build("2026-07").sources["opening_snapshot"]

        self.assertTrue(opening["sync_job_verified"])
        self.assertTrue(opening["authoritative"])

    def test_snapshot_excludes_other_days_and_marks_missing_branch_coverage(self):
        second_sucursal = Sucursal.objects.create(
            codigo="LEDGER-MIXED-DATE",
            nombre="Sucursal corte mixto",
        )
        second_branch = PointBranch.objects.create(
            external_id="LEDGER-MIXED-DATE",
            name="Sucursal corte mixto",
            erp_branch=second_sucursal,
        )
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 23, 50))
        self._snapshot(self.parent_product, "9", datetime(2026, 7, 31, 23, 50))
        for stock, captured_at in (
            ("8", datetime(2026, 6, 29, 23, 50)),
            ("7", datetime(2026, 7, 30, 23, 50)),
        ):
            PointInventorySnapshot.objects.create(
                branch=second_branch,
                product=self.parent_product,
                stock=Decimal(stock),
                captured_at=timezone.make_aware(captured_at, timezone.get_current_timezone()),
                sync_job=self.sync_job,
            )
        self._seal_inventory_job()

        balance = self._service()[0].build("2026-07")

        opening = balance.sources["opening_snapshot"]
        closing = balance.sources["closing_snapshot"]
        self.assertEqual(opening["selected_dates"], (date(2026, 6, 30),))
        self.assertEqual(closing["selected_dates"], (date(2026, 7, 31),))
        self.assertEqual(opening["effective_date"], date(2026, 6, 30))
        self.assertEqual(closing["effective_date"], date(2026, 7, 31))
        self.assertFalse(opening["authoritative"])
        self.assertFalse(closing["authoritative"])
        self.assertIn(second_branch.id, opening["missing_expected_branch_ids"])
        self.assertIn(second_branch.id, closing["missing_expected_branch_ids"])
        self.assertIn("MONTH_SOURCE_INCOMPLETE", balance.issues)
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_equal_snapshot_subsets_do_not_prove_full_catalog_coverage(self):
        missing_branch = PointBranch.objects.create(
            external_id="LEDGER-NOT-CAPTURED",
            name="Sucursal esperada no capturada",
            erp_branch=Sucursal.objects.create(
                codigo="LEDGER-NOT-CAPTURED",
                nombre="Sucursal esperada no capturada",
            ),
        )
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 8))

        balance = self._service()[0].build("2026-07")

        self.assertFalse(balance.sources["opening_snapshot"]["authoritative"])
        self.assertFalse(balance.sources["closing_snapshot"]["authoritative"])
        self.assertIn(missing_branch.id, balance.sources["opening_snapshot"]["missing_expected_branch_ids"])
        self.assertIn("SNAPSHOT_BRANCH_COVERAGE_INCOMPLETE", balance.issues)
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_job_bound_product_manifest_does_not_depend_on_current_product_catalog(self):
        second_sucursal = Sucursal.objects.create(codigo="LEDGER-PROD-MISS", nombre="Sucursal producto faltante")
        second_branch = PointBranch.objects.create(
            external_id="LEDGER-PRODUCT-MISSING",
            name="Sucursal producto faltante",
            erp_branch=second_sucursal,
        )
        for captured_at in (datetime(2026, 6, 30, 8), datetime(2026, 7, 31, 8)):
            self._snapshot(self.parent_product, "10", captured_at)
            PointInventorySnapshot.objects.create(
                branch=second_branch,
                product=self.parent_product,
                stock=Decimal("8"),
                captured_at=timezone.make_aware(captured_at, timezone.get_current_timezone()),
                sync_job=self.sync_job,
            )
        self._seal_inventory_job()

        balance = self._service()[0].build("2026-07")

        opening = balance.sources["opening_snapshot"]
        self.assertTrue(opening["authoritative"])
        self.assertEqual(opening["manifest_product_ids"], (self.parent_product.id,))
        self.assertFalse(opening["missing_expected_product_coverage_keys"])
        self.assertNotIn("SNAPSHOT_PRODUCT_COVERAGE_INCOMPLETE", balance.issues)
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_identical_job_product_manifest_from_successful_unrestricted_job_is_authoritative(self):
        for captured_at in (datetime(2026, 6, 30, 8), datetime(2026, 7, 31, 8)):
            self._snapshot(self.parent_product, "10", captured_at)
            self._snapshot(self.slice_product, "4", captured_at)
        self._seal_inventory_job()

        balance = self._service(
            [{"Codigo": self.parent.codigo_point, "Nombre": self.parent.nombre, "Cantidad": Decimal("0")}]
        )[0].build("2026-07")

        self.assertTrue(balance.sources["opening_snapshot"]["sync_job_verified"])
        self.assertTrue(balance.sources["opening_snapshot"]["product_manifest_verified"])
        self.assertTrue(balance.sources["opening_snapshot"]["authoritative"])

    def test_inventory_job_count_metadata_mismatch_blocks_authority(self):
        for captured_at in (datetime(2026, 6, 30, 8), datetime(2026, 7, 31, 8)):
            self._snapshot(self.parent_product, "10", captured_at)
            self._snapshot(self.slice_product, "4", captured_at)
        self.sync_job.result_summary = {"snapshots_created": 999}
        self.sync_job.save(update_fields=["result_summary"])

        balance = self._service()[0].build("2026-07")

        opening = balance.sources["opening_snapshot"]
        self.assertFalse(opening["authoritative"])
        self.assertFalse(opening["product_manifest_verified"])
        self.assertEqual(opening["job_count_mismatches"]["snapshots_created"]["reported"], 999)

    def test_full_snapshot_from_non_successful_job_is_not_authoritative(self):
        self.sync_job.status = PointSyncJob.STATUS_PARTIAL
        self.sync_job.save(update_fields=["status"])
        for captured_at in (datetime(2026, 6, 30, 8), datetime(2026, 7, 31, 8)):
            self._snapshot(self.parent_product, "10", captured_at)
            self._snapshot(self.slice_product, "4", captured_at)

        balance = self._service()[0].build("2026-07")

        self.assertFalse(balance.sources["opening_snapshot"]["sync_job_verified"])
        self.assertFalse(balance.sources["opening_snapshot"]["authoritative"])
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_two_point_aliases_for_same_erp_branch_make_snapshot_total_unavailable(self):
        alias = PointBranch.objects.create(
            external_id="LEDGER-ALIAS",
            name="Alias de la misma sucursal",
            erp_branch=self.sucursal,
        )
        for captured_at in (datetime(2026, 6, 30, 8), datetime(2026, 7, 31, 8)):
            for branch in (self.branch, alias):
                for product in (self.parent_product, self.slice_product):
                    PointInventorySnapshot.objects.create(
                        branch=branch,
                        product=product,
                        stock=Decimal("5"),
                        captured_at=timezone.make_aware(captured_at, timezone.get_current_timezone()),
                        sync_job=self.sync_job,
                    )

        balance = self._service()[0].build("2026-07")

        self.assertIn("SNAPSHOT_BRANCH_ALIAS_AMBIGUOUS", balance.issues)
        self.assertFalse(balance.sources["opening_snapshot"]["authoritative"])
        self.assertIsNone(balance.rows[self.parent.id].opening_point)
        self.assertIsNone(balance.rows[self.parent.id].closing_point)

    def test_unmapped_point_branch_mixed_into_job_makes_snapshot_total_unavailable(self):
        unmapped = PointBranch.objects.create(external_id="LEDGER-UNMAPPED", name="Sucursal sin homologar")
        for captured_at in (datetime(2026, 6, 30, 8), datetime(2026, 7, 31, 8)):
            for product in (self.parent_product, self.slice_product):
                self._snapshot(product, "5", captured_at)
                PointInventorySnapshot.objects.create(
                    branch=unmapped,
                    product=product,
                    stock=Decimal("99"),
                    captured_at=timezone.make_aware(captured_at, timezone.get_current_timezone()),
                    sync_job=self.sync_job,
                )

        balance = self._service()[0].build("2026-07")

        self.assertIn("SNAPSHOT_BRANCH_UNMAPPED", balance.issues)
        self.assertFalse(balance.sources["opening_snapshot"]["authoritative"])
        self.assertIsNone(balance.rows[self.parent.id].opening_point)
        self.assertIsNone(balance.rows[self.parent.id].closing_point)

    def test_aliases_split_across_two_jobs_still_make_selected_total_unavailable(self):
        alias = PointBranch.objects.create(
            external_id="LEDGER-ALIAS-OTHER-JOB",
            name="Alias en otro job",
            erp_branch=self.sucursal,
        )
        other_job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_INVENTORY,
            status=PointSyncJob.STATUS_SUCCESS,
        )
        for captured_at in (datetime(2026, 6, 30, 8), datetime(2026, 7, 31, 8)):
            self._snapshot(self.parent_product, "5", captured_at)
            PointInventorySnapshot.objects.create(
                branch=alias,
                product=self.parent_product,
                stock=Decimal("7"),
                captured_at=timezone.make_aware(captured_at, timezone.get_current_timezone()),
                sync_job=other_job,
            )

        balance = self._service()[0].build("2026-07")

        self.assertIn("SNAPSHOT_BRANCH_ALIAS_AMBIGUOUS", balance.issues)
        self.assertIsNone(balance.rows[self.parent.id].opening_point)
        self.assertIsNone(balance.rows[self.parent.id].closing_point)

    def test_unmapped_branch_split_across_jobs_still_makes_selected_total_unavailable(self):
        unmapped = PointBranch.objects.create(external_id="LEDGER-UNMAPPED-OTHER-JOB", name="Sin ERP otro job")
        other_job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_INVENTORY,
            status=PointSyncJob.STATUS_SUCCESS,
        )
        for captured_at in (datetime(2026, 6, 30, 8), datetime(2026, 7, 31, 8)):
            self._snapshot(self.parent_product, "5", captured_at)
            PointInventorySnapshot.objects.create(
                branch=unmapped,
                product=self.parent_product,
                stock=Decimal("99"),
                captured_at=timezone.make_aware(captured_at, timezone.get_current_timezone()),
                sync_job=other_job,
            )

        balance = self._service()[0].build("2026-07")

        self.assertIn("SNAPSHOT_BRANCH_UNMAPPED", balance.issues)
        self.assertIsNone(balance.rows[self.parent.id].opening_point)
        self.assertIsNone(balance.rows[self.parent.id].closing_point)

    def test_excluded_mapped_branch_makes_selected_total_unavailable(self):
        excluded_erp = Sucursal.objects.create(codigo="TMP1", nombre="Sucursal excluida")
        excluded_branch = PointBranch.objects.create(
            external_id="LEDGER-EXCLUDED",
            name="Sucursal excluida",
            erp_branch=excluded_erp,
        )
        for captured_at in (datetime(2026, 6, 30, 8), datetime(2026, 7, 31, 8)):
            self._snapshot(self.parent_product, "5", captured_at)
            PointInventorySnapshot.objects.create(
                branch=excluded_branch,
                product=self.parent_product,
                stock=Decimal("99"),
                captured_at=timezone.make_aware(captured_at, timezone.get_current_timezone()),
                sync_job=self.sync_job,
            )

        balance = self._service()[0].build("2026-07")

        self.assertIn("SNAPSHOT_BRANCH_OUT_OF_SCOPE", balance.issues)
        self.assertIsNone(balance.rows[self.parent.id].opening_point)
        self.assertIsNone(balance.rows[self.parent.id].closing_point)

    def test_new_product_from_later_job_does_not_invalidate_old_job_manifest(self):
        for captured_at in (datetime(2026, 6, 30, 8), datetime(2026, 7, 31, 8)):
            self._snapshot(self.parent_product, "10", captured_at)
            self._snapshot(self.slice_product, "4", captured_at)
        later_product = PointProduct.objects.create(
            external_id="ledger-later-product",
            sku="LEDGER-LATER",
            name="Producto agregado después",
            active=True,
        )
        later_job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_INVENTORY,
            status=PointSyncJob.STATUS_SUCCESS,
        )
        PointInventorySnapshot.objects.create(
            branch=self.branch,
            product=later_product,
            stock=Decimal("1"),
            captured_at=timezone.make_aware(datetime(2026, 9, 30, 8), timezone.get_current_timezone()),
            sync_job=later_job,
        )
        self._seal_inventory_job()

        balance = self._service(
            [{"Codigo": self.parent.codigo_point, "Nombre": self.parent.nombre, "Cantidad": Decimal("0")}]
        )[0].build("2026-07")

        opening = balance.sources["opening_snapshot"]
        self.assertTrue(opening["authoritative"])
        self.assertNotIn(later_product.id, opening["manifest_product_ids"])

    def test_current_deactivation_does_not_hide_product_observed_by_old_job(self):
        for captured_at in (datetime(2026, 6, 30, 8), datetime(2026, 7, 31, 8)):
            self._snapshot(self.parent_product, "10", captured_at)
            self._snapshot(self.slice_product, "4", captured_at)
        self.slice_product.active = False
        self.slice_product.save(update_fields=["active"])
        self._seal_inventory_job()

        balance = self._service(
            [{"Codigo": self.parent.codigo_point, "Nombre": self.parent.nombre, "Cantidad": Decimal("0")}]
        )[0].build("2026-07")

        opening = balance.sources["opening_snapshot"]
        self.assertTrue(opening["authoritative"])
        self.assertIn(self.slice_product.id, opening["manifest_product_ids"])

    def test_snapshot_without_canonical_branch_manifest_is_not_authoritative(self):
        self.branch.erp_branch = None
        self.branch.save(update_fields=["erp_branch"])
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 8))

        balance = self._service()[0].build("2026-07")

        self.assertEqual(balance.sources["opening_snapshot"]["expected_branch_count"], 0)
        self.assertFalse(balance.sources["opening_snapshot"]["authoritative"])
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_explicit_empty_remote_report_is_blocking_and_falls_back(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "daily-after-empty")
        remote = _OfficialSalesReportService([])
        service = MonthlyPointProductBalanceService(
            official_sales_report_service=remote,
            refresh_official_sales=True,
        )

        balance = service.build("2026-07")

        self.assertEqual(len(remote.calls), 1)
        self.assertEqual(balance.sources["sales"]["mode"], "official_point_daily_sales")
        self.assertIn("OFFICIAL_SALES_REPORT_EMPTY", balance.issues)
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_explicit_malformed_remote_report_is_blocking_and_falls_back(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "7", datetime(2026, 7, 31, 8))
        self._daily_sale(self.parent, self.parent_product, "3", date(2026, 7, 3), "daily-after-malformed")
        remote = _MalformedOfficialSalesReportService()
        service = MonthlyPointProductBalanceService(
            official_sales_report_service=remote,
            refresh_official_sales=True,
        )

        balance = service.build("2026-07")

        self.assertEqual(remote.calls, 1)
        self.assertEqual(balance.sources["sales"]["mode"], "official_point_daily_sales")
        self.assertIn("OFFICIAL_SALES_REPORT_INVALID", balance.issues)
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_unmatched_fact_movements_are_preserved_and_block_all_rows(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 8))
        FactProduccionDiaria.objects.create(
            fecha=date(2026, 7, 10),
            sucursal=self.sucursal,
            receta=None,
            producido=Decimal("4"),
            merma=Decimal("2"),
        )
        service, _official = self._service()

        balance = service.build("2026-07")

        fact_sources = {item.source for item in balance.unresolved_movements if item.issue == "FACT_RECIPE_UNRESOLVED"}
        self.assertEqual(fact_sources, {"fact_production", "fact_waste"})
        production_issue = next(item for item in balance.unresolved_movements if item.source == "fact_production")
        self.assertEqual(production_issue.branch_external_id, self.sucursal.codigo)
        self.assertEqual(production_issue.movement_date, date(2026, 7, 10))
        self.assertEqual(production_issue.quantity, Decimal("4"))
        self.assertTrue(balance.sources["production"]["source_present"])
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_all_unmatched_point_production_is_source_present_and_blocking(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 8))
        PointProductionLine.objects.create(
            branch=self.branch,
            erp_branch=self.sucursal,
            receta=None,
            production_external_id="prod-unmatched",
            detail_external_id="detail-unmatched",
            source_hash="prod-unmatched-hash",
            production_date=date(2026, 7, 10),
            item_name="Producción desconocida",
            item_code="PROD-UNKNOWN",
            produced_quantity=Decimal("4"),
        )
        service, _official = self._service()

        balance = service.build("2026-07")

        unresolved = next(item for item in balance.unresolved_movements if item.source == "point_production")
        self.assertEqual(unresolved.issue, "PRODUCTION_RECIPE_UNRESOLVED")
        self.assertEqual(unresolved.item_code, "PROD-UNKNOWN")
        self.assertEqual(unresolved.branch_external_id, self.branch.external_id)
        self.assertTrue(balance.sources["production"]["source_present"])
        self.assertEqual(balance.sources["production"]["rows_read"], 1)
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_all_unmatched_authoritative_source_exposes_global_incomplete_issue(self):
        PointProductionLine.objects.create(
            branch=self.branch,
            erp_branch=self.sucursal,
            receta=None,
            production_external_id="prod-only-unmatched",
            detail_external_id="detail-only-unmatched",
            source_hash="prod-only-unmatched-hash",
            production_date=date(2026, 7, 10),
            item_name="Producción sin receta",
            item_code="PROD-ONLY-UNKNOWN",
            produced_quantity=Decimal("4"),
        )
        service, _official = self._service()

        balance = service.build("2026-07")

        self.assertEqual(balance.rows, {})
        self.assertTrue(balance.sources["production"]["source_present"])
        self.assertIn("PRODUCTION_RECIPE_UNRESOLVED", balance.issues)
        self.assertIn("MONTH_SOURCE_INCOMPLETE", balance.issues)

    def test_all_unmatched_point_and_monthly_waste_are_preserved(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "10", datetime(2026, 7, 31, 8))
        PointWasteLine.objects.create(
            branch=self.branch,
            erp_branch=self.sucursal,
            receta=None,
            movement_external_id="waste-unmatched",
            source_hash="waste-unmatched-hash",
            movement_at=timezone.make_aware(datetime(2026, 7, 10, 12), timezone.get_current_timezone()),
            item_name="Merma desconocida",
            item_code="WASTE-UNKNOWN",
            quantity=Decimal("2"),
        )
        service, _official = self._service()

        point_balance = service.build("2026-07")

        point_issue = next(item for item in point_balance.unresolved_movements if item.source == "point_waste")
        self.assertEqual(point_issue.issue, "WASTE_RECIPE_UNRESOLVED")
        self.assertTrue(point_balance.sources["waste"]["source_present"])
        self.assertEqual(point_balance.rows[self.parent.id].status, "REVISAR_FUENTE")

        PointWasteLine.objects.all().delete()
        MermaMensualSucursal.objects.create(
            periodo=date(2026, 7, 1),
            sucursal=self.sucursal,
            receta=None,
            nombre_producto="Merma mensual desconocida",
            unidades_merma=Decimal("3"),
        )

        monthly_balance = service.build("2026-07")

        monthly_issue = next(item for item in monthly_balance.unresolved_movements if item.source == "monthly_waste")
        self.assertEqual(monthly_issue.issue, "WASTE_RECIPE_UNRESOLVED")
        self.assertEqual(monthly_issue.item_name, "Merma mensual desconocida")
        self.assertTrue(monthly_balance.sources["waste"]["source_present"])
        self.assertEqual(monthly_balance.rows[self.parent.id].status, "REVISAR_FUENTE")

    def test_unmatched_snapshot_remains_visible_in_immutable_diagnostics(self):
        unknown = PointProduct.objects.create(external_id="unknown", sku="UNKNOWN", name="Producto desconocido")
        self._snapshot(unknown, "5", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "2", datetime(2026, 7, 31, 8))
        service, _official = self._service()

        balance = service.build("2026-07")

        unresolved = next(item for item in balance.unresolved_movements if item.source == "opening_snapshot")
        self.assertEqual(unresolved.item_code, "UNKNOWN")
        self.assertEqual(unresolved.quantity, Decimal("5"))
        self.assertEqual(unresolved.branch_external_id, self.branch.external_id)
        self.assertEqual(balance.source_counts["opening_snapshot_unresolved"], 1)
        self.assertEqual(balance.sources["opening_snapshot"]["selected_rows"], 1)
        self.assertEqual(balance.sources["opening_snapshot"]["applied_rows"], 0)
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")
        self.assertIn("MONTH_SOURCE_INCOMPLETE", balance.rows[self.parent.id].issues)
        with self.assertRaises(TypeError):
            balance.sources["sales"] = {}

    def test_complete_unrestricted_month_jobs_prove_authoritative_zero_for_required_movements(self):
        self._movement_job("production")
        self._movement_job("waste")
        self._movement_job("conversions")
        service, _official = self._service()

        production, production_meta, _ = service._load_production(
            month_start=date(2026, 7, 1), month_end=date(2026, 7, 31)
        )
        waste, waste_meta, _ = service._load_waste(
            month_start=date(2026, 7, 1), month_end=date(2026, 7, 31)
        )
        _rows, _unresolved, _movements, conversion_counts, conversion_meta = service._load_conversions(
            month_start=date(2026, 7, 1)
        )

        self.assertEqual(production, {})
        self.assertEqual(waste, {})
        self.assertEqual(conversion_counts["conversion_rows_read"], 0)
        for metadata in (production_meta, waste_meta, conversion_meta):
            self.assertTrue(metadata["source_present"])
            self.assertTrue(metadata["authoritative"])
            self.assertEqual(metadata["coverage_scope"], "all_branches")

    def test_production_authority_reconciles_writer_count_including_insumo_lines(self):
        job = self._movement_job("production", rows_seen=2)
        self._production(self.parent, "4", date(2026, 7, 5), "finished-good", sync_job=job)
        PointProductionLine.objects.create(
            branch=self.branch,
            erp_branch=self.sucursal,
            receta=None,
            sync_job=job,
            production_external_id="prod-input",
            detail_external_id="detail-input",
            source_hash="prod-hash-input",
            production_date=date(2026, 7, 5),
            item_name="Insumo de producción",
            item_code="INPUT-001",
            produced_quantity=Decimal("1"),
            is_insumo=True,
        )
        service, _official = self._service()

        values, metadata, unresolved = service._load_production(
            month_start=date(2026, 7, 1), month_end=date(2026, 7, 31)
        )

        self.assertEqual(values[self.parent.id], (Decimal("4"), 1))
        self.assertEqual(unresolved, [])
        self.assertTrue(metadata["authoritative"])
        self.assertEqual(metadata["rows_bound_to_job"], 2)

    def test_absent_month_jobs_never_turn_required_movements_into_authoritative_zero(self):
        service, _official = self._service()

        _production, production_meta, _ = service._load_production(
            month_start=date(2026, 7, 1), month_end=date(2026, 7, 31)
        )
        _waste, waste_meta, _ = service._load_waste(
            month_start=date(2026, 7, 1), month_end=date(2026, 7, 31)
        )
        _rows, _unresolved, _movements, _counts, conversion_meta = service._load_conversions(
            month_start=date(2026, 7, 1)
        )

        for metadata, family in (
            (production_meta, "PRODUCTION"),
            (waste_meta, "WASTE"),
            (conversion_meta, "CONVERSION"),
        ):
            self.assertFalse(metadata["source_present"])
            self.assertFalse(metadata["authoritative"])
            self.assertIn(f"{family}_SYNC_JOB_MISSING", metadata["authority_issues"])

    def test_failed_filtered_or_incomplete_month_jobs_are_not_authoritative(self):
        cases = (
            ("failed", {"status": PointSyncJob.STATUS_FAILED}, "SYNC_JOB_FAILED"),
            ("partial", {"status": PointSyncJob.STATUS_PARTIAL}, "SYNC_JOB_PARTIAL"),
            ("filtered", {"branch_filter": self.branch.external_id}, "SYNC_JOB_RESTRICTED"),
            ("range", {"start": "2026-07-02"}, "SYNC_JOB_MISSING"),
        )
        service, _official = self._service()
        for family in ("production", "waste", "conversions"):
            for label, kwargs, issue_suffix in cases:
                with self.subTest(family=family, case=label):
                    PointSyncJob.objects.exclude(pk=self.sync_job.pk).delete()
                    self._movement_job(family, **kwargs)
                    if family == "production":
                        _values, meta, _unresolved = service._load_production(
                            month_start=date(2026, 7, 1), month_end=date(2026, 7, 31)
                        )
                    elif family == "waste":
                        _values, meta, _unresolved = service._load_waste(
                            month_start=date(2026, 7, 1), month_end=date(2026, 7, 31)
                        )
                    else:
                        _values, _unresolved, _movements, _counts, meta = service._load_conversions(
                            month_start=date(2026, 7, 1)
                        )
                    self.assertFalse(meta["authoritative"])
                    self.assertTrue(any(issue.endswith(issue_suffix) for issue in meta["authority_issues"]))

    def test_other_month_jobs_are_not_selected_as_month_evidence(self):
        service, _official = self._service()
        for family in ("production", "waste", "conversions"):
            with self.subTest(family=family):
                PointSyncJob.objects.exclude(pk=self.sync_job.pk).delete()
                self._movement_job(
                    family,
                    start="2026-06-01",
                    end="2026-06-30",
                )

                if family == "production":
                    _values, meta, _unresolved = service._load_production(
                        month_start=date(2026, 7, 1), month_end=date(2026, 7, 31)
                    )
                elif family == "waste":
                    _values, meta, _unresolved = service._load_waste(
                        month_start=date(2026, 7, 1), month_end=date(2026, 7, 31)
                    )
                else:
                    _values, _unresolved, _movements, _counts, meta = service._load_conversions(
                        month_start=date(2026, 7, 1)
                    )

                self.assertFalse(meta["job_present"])
                self.assertEqual(meta["selected_sync_job_ids"], ())
                self.assertEqual(meta["authority_issues"], (f"{family.upper().rstrip('S')}_SYNC_JOB_MISSING",))

    def test_exact_partial_or_filtered_job_wins_over_newer_other_month_competitor(self):
        cases = (
            ("production", {"status": PointSyncJob.STATUS_PARTIAL}, "PRODUCTION_SYNC_JOB_PARTIAL"),
            ("waste", {"branch_filter": self.branch.external_id}, "WASTE_SYNC_JOB_RESTRICTED"),
            ("conversions", {"status": PointSyncJob.STATUS_PARTIAL}, "CONVERSION_SYNC_JOB_PARTIAL"),
        )
        service, _official = self._service()
        for family, exact_kwargs, expected_issue in cases:
            with self.subTest(family=family):
                PointSyncJob.objects.exclude(pk=self.sync_job.pk).delete()
                exact_job = self._movement_job(family, **exact_kwargs)
                self._movement_job(family, start="2026-08-01", end="2026-08-31")

                if family == "production":
                    _values, meta, _unresolved = service._load_production(
                        month_start=date(2026, 7, 1), month_end=date(2026, 7, 31)
                    )
                elif family == "waste":
                    _values, meta, _unresolved = service._load_waste(
                        month_start=date(2026, 7, 1), month_end=date(2026, 7, 31)
                    )
                else:
                    _values, _unresolved, _movements, _counts, meta = service._load_conversions(
                        month_start=date(2026, 7, 1)
                    )

                self.assertTrue(meta["job_present"])
                self.assertEqual(meta["selected_sync_job_ids"], (exact_job.id,))
                self.assertIn(expected_issue, meta["authority_issues"])
                self.assertNotIn(f"{family.upper().rstrip('S')}_SYNC_RANGE_INCOMPLETE", meta["authority_issues"])

    def test_informative_fact_fallback_does_not_authorize_calculated_balance(self):
        self._snapshot(self.parent_product, "10", datetime(2026, 6, 30, 8))
        self._snapshot(self.parent_product, "12", datetime(2026, 7, 31, 8))
        self._seal_inventory_job()
        FactProduccionDiaria.objects.create(
            fecha=date(2026, 7, 10),
            sucursal=self.sucursal,
            receta=self.parent,
            producido=Decimal("2"),
            merma=Decimal("0"),
        )
        service, _official = self._service(
            [{"Codigo": self.parent.codigo_point, "Nombre": self.parent.nombre, "Cantidad": Decimal("0")}]
        )

        balance = service.build("2026-07")

        self.assertEqual(balance.rows[self.parent.id].production, Decimal("2"))
        self.assertFalse(balance.sources["production"]["authoritative"])
        self.assertFalse(balance.sources["waste"]["authoritative"])
        self.assertFalse(balance.sources["conversions"]["authoritative"])
        self.assertIsNone(balance.rows[self.parent.id].calculated_closing)
        self.assertEqual(balance.rows[self.parent.id].status, "REVISAR_FUENTE")
        self.assertIn("CALCULATED_CLOSING_MISSING", balance.rows[self.parent.id].issues)
