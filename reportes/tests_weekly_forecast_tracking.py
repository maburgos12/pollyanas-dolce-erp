from datetime import date
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase

from recetas.models import Receta
from reportes.models import WeeklySalesForecastSnapshot

from reportes.weekly_forecast_tracking import (
    _actuals_for_snapshot,
    _accuracy,
    _product_rows,
    _snapshot_for_panel,
    _week_start,
)


class WeeklyForecastTrackingTests(SimpleTestCase):
    def test_accuracy_uses_weighted_absolute_error(self):
        rows = [
            {"forecast_amount": Decimal("100"), "actual_amount": Decimal("110")},
            {"forecast_amount": Decimal("200"), "actual_amount": Decimal("180")},
        ]

        self.assertEqual(_accuracy(rows, "amount"), Decimal("89.7"))

    def test_accuracy_is_unknown_without_closed_sales(self):
        self.assertIsNone(_accuracy([], "amount"))
        self.assertIsNone(
            _accuracy(
                [{"forecast_quantity": Decimal("5"), "actual_quantity": Decimal("0")}],
                "quantity",
            )
        )

    def test_week_starts_on_monday(self):
        self.assertEqual(_week_start(date(2026, 12, 21)), date(2026, 12, 21))
        self.assertEqual(_week_start(date(2026, 12, 27)), date(2026, 12, 21))

    @patch("reportes.weekly_forecast_tracking.timezone.localdate", return_value=date(2026, 12, 21))
    @patch("reportes.weekly_forecast_tracking.WeeklySalesForecastSnapshot.objects.get_or_create")
    def test_snapshot_saves_forecast_and_product_breakdown_once(self, get_or_create, _today):
        snapshot = SimpleNamespace(week_start=date(2026, 12, 21))
        get_or_create.return_value = (snapshot, True)
        panel = {
            "target_week_start": date(2026, 12, 21),
            "target_week_end": date(2026, 12, 27),
            "latest_date": date(2026, 12, 20),
            "forecast_source": "forecast-operativo-3-semanas",
            "baseline_label": "Proyección operativa",
            "forecast_amount": Decimal("1800.00"),
            "forecast_quantity": Decimal("24.500"),
            "high_scenario_amount": Decimal("2000.00"),
            "high_scenario_quantity": Decimal("27.000"),
            "forecast_product_rows": [
                {
                    "recipe_id": 9,
                    "name": "Pastel de chocolate",
                    "category": "Pasteles",
                    "quantity": Decimal("4.500"),
                    "amount": Decimal("900.00"),
                    "high_quantity": Decimal("5.000"),
                }
            ],
        }

        result = _snapshot_for_panel(panel)

        self.assertIs(result, snapshot)
        defaults = get_or_create.call_args.kwargs["defaults"]
        self.assertEqual(defaults["amount_basis"], "venta_neta")
        self.assertEqual(defaults["forecast_products"][0]["recipe_id"], 9)
        self.assertEqual(defaults["week_end"], date(2026, 12, 27))

    def test_product_rows_include_actuals_and_deltas(self):
        snapshot = SimpleNamespace(
            forecast_products=[
                {
                    "recipe_id": 9,
                    "name": "Pastel de chocolate",
                    "category": "Pasteles",
                    "quantity": "4.500",
                    "amount": "900.00",
                }
            ]
        )

        rows = _product_rows(
            snapshot,
            {
                "available": True,
                "products": {
                    9: {
                        "name": "Pastel de chocolate",
                        "quantity": Decimal("5.000"),
                        "amount": Decimal("1000.00"),
                    },
                    12: {
                        "name": "Pastel de vainilla",
                        "quantity": Decimal("2.000"),
                        "amount": Decimal("80.00"),
                    },
                },
                "unforecasted_products": [
                    {
                        "name": "Galleta",
                        "category": "Panadería",
                        "quantity": Decimal("3.000"),
                        "amount": Decimal("60.00"),
                    }
                ],
            },
            include_unforecasted=True,
        )

        self.assertEqual(rows[0]["quantity_delta"], Decimal("0.500"))
        self.assertEqual(rows[0]["amount_delta"], Decimal("100.00"))
        self.assertEqual(rows[1]["name"], "Pastel de vainilla")
        self.assertEqual(rows[1]["actual_amount"], Decimal("80.00"))
        self.assertEqual(rows[2]["name"], "Galleta")
        self.assertFalse(rows[1]["forecasted"])
        self.assertFalse(rows[2]["forecasted"])
        self.assertEqual(rows[2]["actual_quantity"], Decimal("3.000"))

    @patch("reportes.weekly_forecast_tracking.FactVentaDiaria.objects")
    def test_actuals_include_point_totals_and_products_without_forecast(self, manager):
        queryset = manager.filter.return_value
        values = queryset.values.return_value
        values.annotate.return_value = [
            {
                "receta_id": 9,
                "receta__nombre": "Pastel de chocolate",
                "receta__tipo": Receta.TIPO_PRODUCTO_FINAL,
                "point_product_id": 11,
                "producto_clave": "PT-CHOC",
                "producto_nombre": "Pastel chocolate mediano",
                "categoria": "Pasteles",
                "quantity": Decimal("5.000"),
                "amount": Decimal("1000.00"),
                "point_amount": Decimal("1000.00"),
            },
            {
                "receta_id": None,
                "receta__nombre": None,
                "receta__tipo": None,
                "point_product_id": 44,
                "producto_clave": "GAL-01",
                "producto_nombre": "Galleta",
                "categoria": "Panadería",
                "quantity": Decimal("3.000"),
                "amount": Decimal("60.00"),
                "point_amount": Decimal("60.00"),
            },
            {
                "receta_id": 12,
                "receta__nombre": "Pastel de vainilla",
                "receta__tipo": Receta.TIPO_PRODUCTO_FINAL,
                "point_product_id": 55,
                "producto_clave": "PT-VAI",
                "producto_nombre": "Pastel vainilla mediano",
                "categoria": "Pasteles",
                "quantity": Decimal("2.000"),
                "amount": Decimal("80.00"),
                "point_amount": Decimal("80.00"),
            }
        ]
        snapshot = SimpleNamespace(
            week_start=date(2026, 12, 21),
            week_end=date(2026, 12, 27),
            amount_basis="venta_neta",
            forecast_source="forecast-operativo-3-semanas",
            forecast_products=[{"recipe_id": 9}],
        )

        actuals = _actuals_for_snapshot(snapshot, cutoff_date=date(2026, 12, 25))

        queryset.values.assert_called_once_with(
            "receta_id",
            "receta__nombre",
            "receta__tipo",
            "point_product_id",
            "producto_clave",
            "producto_nombre",
            "categoria",
        )
        self.assertEqual(actuals["products"][9]["quantity"], Decimal("5.000"))
        self.assertEqual(actuals["amount"], Decimal("1000.00"))
        self.assertEqual(actuals["point_total_amount"], Decimal("1140.00"))
        self.assertEqual(actuals["point_total_quantity"], Decimal("10.000"))
        self.assertEqual(actuals["products"][12]["amount"], Decimal("80.00"))
        self.assertEqual(actuals["unforecasted_products"][0]["name"], "Galleta")


class WeeklySalesForecastSnapshotModelTests(TestCase):
    def test_snapshot_rejects_a_week_that_does_not_end_on_sunday(self):
        snapshot = WeeklySalesForecastSnapshot(
            week_start=date(2026, 12, 21),
            week_end=date(2026, 12, 26),
        )

        with self.assertRaisesMessage(ValueError, "de lunes a domingo"):
            snapshot.save()

    def test_persisted_snapshot_rejects_updates(self):
        snapshot = WeeklySalesForecastSnapshot.objects.create(
            week_start=date(2026, 12, 21),
            week_end=date(2026, 12, 27),
            forecast_amount=Decimal("100.00"),
        )
        snapshot.forecast_amount = Decimal("200.00")

        with self.assertRaisesMessage(ValueError, "inmutables"):
            snapshot.save()
