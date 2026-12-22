from datetime import date
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase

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
                    }
                },
            },
        )

        self.assertEqual(rows[0]["quantity_delta"], Decimal("0.500"))
        self.assertEqual(rows[0]["amount_delta"], Decimal("100.00"))

    @patch("reportes.weekly_forecast_tracking.FactVentaDiaria.objects")
    def test_actuals_aggregate_by_recipe_not_point_product_label(self, manager):
        queryset = manager.filter.return_value.filter.return_value
        values = queryset.values.return_value
        values.annotate.return_value = [
            {
                "receta_id": 9,
                "receta__nombre": "Pastel de chocolate",
                "quantity": Decimal("5.000"),
                "amount": Decimal("1000.00"),
            }
        ]
        snapshot = SimpleNamespace(
            week_start=date(2026, 12, 21),
            week_end=date(2026, 12, 27),
            amount_basis="venta_neta",
            forecast_source="forecast-operativo-3-semanas",
        )

        actuals = _actuals_for_snapshot(snapshot, cutoff_date=date(2026, 12, 25))

        queryset.values.assert_called_once_with("receta_id", "receta__nombre")
        self.assertEqual(actuals["products"][9]["quantity"], Decimal("5.000"))
        self.assertEqual(actuals["amount"], Decimal("1000.00"))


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
