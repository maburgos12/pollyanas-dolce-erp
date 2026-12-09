import copy
from io import BytesIO
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile
import subprocess
import sys

import openpyxl

from scripts.point_excel_month import digest, local_review, make_plan, number, write_copy


class PointExcelMonthTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        book = openpyxl.Workbook()
        sheet = book.active
        sheet.title = "PRODUCTOS POINT"
        sheet["AB5373"], sheet["AC5373"] = "2026-11 piezas", "2026-11 venta MXN"
        for row, code in ((5374, "0001"), (5375, "0002")):
            for col, value in ((1, "MATRIZ"), (2, code), (3, "Pay"), (4, "Pay"), (5, 5), (6, 5), (8, 77), (28, 5), (29, 50)):
                sheet.cell(row, col, value)
        book.create_sheet("MATRIZ")["DN5"] = "=SUM('PRODUCTOS POINT'!AB5374:AB5375)"
        stream = BytesIO()
        book.save(stream)
        self.book = stream.getvalue()
        self.manifest = {"period": "2026-11", "amount_field": "Venta", "workbook_sha256": digest(self.book),
                         "reports": [self.report()]}

    def report(self, rows=None, total=125):
        book = openpyxl.Workbook()
        sheet = book.active
        sheet.append(["CATEGORÍA PRODUCTO"])
        for row in rows or [["Pay", "0001", "Pay", 10, 130, 5, 125, 0, 125]]:
            sheet.append(row)
        sheet.append(["Total Ventas", total + 5, 5, total, 0, total])
        path = self.root / "point.xlsx"
        book.save(path)
        return {"branch": "MATRIZ", "path": str(path), "sha256": digest(path.read_bytes()),
                "start_date": "2026-11-01", "end_date": "2026-11-30", "credit_scope": "all", "filters_verified": True}

    def plan(self):
        return make_plan(self.book, self.manifest)

    def change_book(self, edits):
        book = openpyxl.load_workbook(BytesIO(self.book))
        for cell, value in edits.items():
            book["PRODUCTOS POINT"][cell] = value
        stream = BytesIO()
        book.save(stream)
        self.book = stream.getvalue()
        self.manifest["workbook_sha256"] = digest(self.book)

    def test_replaces_full_month_and_zeros_unsold_product(self):
        plan = self.plan()
        changes = {c["cell"]: c["after"] for c in plan["changes"]}
        self.assertEqual(changes, {"AB5374": "10", "AC5374": "125", "AB5375": "0", "AC5375": "0"})
        self.assertEqual(plan["controls"][0]["point_total"], "125")

    def test_exact_decimal_comparison(self):
        self.manifest["reports"] = [self.report(
            [["Pay", "0001", "Pay", 1, .1, 0, .1, 0, .1],
             ["Pay", "0002", "Pay", 1, .2, 0, .2, 0, .2]], total=.3)]
        self.assertEqual(self.plan()["controls"][0]["detail_total"], "0.3")

    def test_point_fractional_cents_reconcile_only_at_total(self):
        self.manifest['reports'] = [self.report(
            [['Pay', '0001', 'Pay', 1, 100, 0, 99.9962, 0, 99.9962]], total=100)]
        self.assertEqual(self.plan()['controls'][0]['detail_total'], '99.9962')

    def test_current_table_extends_past_historical_row7236(self):
        self.change_book({'A7242': 'MATRIZ', 'B7242': 'new', 'C7242': 'Name',
                          'D7242': 'Category', 'E7242': 151, 'F7242': 151, 'AB7242': 3, 'AC7242': 45})
        plan = self.plan()
        self.assertEqual(plan['last_row'], 7242)
        self.assertIn('AC7242', [change['cell'] for change in plan['changes']])

    def test_rejects_bad_month_scope_basis_and_hash(self):
        for key, value in (("period", "2026-12"), ("workbook_sha256", "bad"), ("amount_field", "price")):
            manifest = copy.deepcopy(self.manifest)
            manifest[key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                make_plan(self.book, manifest)
        for key, value in (("start_date", "2026-11-18"), ("filters_verified", False),
                           ("credit_scope", "cash"), ("sha256", "bad")):
            manifest = copy.deepcopy(self.manifest)
            manifest["reports"][0][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                make_plan(self.book, manifest)

    def test_rejects_unmatched_and_duplicate_point_codes(self):
        rows = [["Pay", "different", "Pay", 10, 130, 5, 125, 0, 125]]
        self.manifest["reports"] = [self.report(rows)]
        with self.assertRaisesRegex(ValueError, "unmapped"):
            self.plan()
        rows = [["Pay", "0001", "Pay", 10, 130, 5, 125, 0, 125]] * 2
        self.manifest["reports"] = [self.report(rows, total=250)]
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            self.plan()

    def test_missing_total_or_zero_does_not_mean_valid_no_sales(self):
        self.manifest["reports"] = [self.report(total=0)]
        with self.assertRaisesRegex(ValueError, "zero"):
            self.plan()

    def test_mismatched_detail_blocks_copy(self):
        self.manifest["reports"] = [self.report(total=150)]
        with self.assertRaisesRegex(ValueError, "reconcile"):
            self.plan()

    def test_numeric_boundary_rejects_null_nan_and_infinity(self):
        for value in (None, True, "NaN", "Infinity", "bad", "1000000000001"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                number(value)

    def test_duplicate_workbook_identity_blocks_updates(self):
        self.change_book({"B5375": "0001"})
        with self.assertRaisesRegex(ValueError, "Duplicate workbook"):
            self.plan()

    def test_same_code_different_existing_product_is_not_merged(self):
        self.change_book({"B5375": "0001", "C5375": "Otro"})
        self.manifest["reports"] = [self.report(
            [["Pay", "0001", "Pay", 2, 100, 0, 100, 0, 100],
             ["Pay", "0001", "Otro", 3, 150, 0, 150, 0, 150]], total=250)]
        changes = {c["cell"]: c["after"] for c in self.plan()["changes"]}
        self.assertEqual(changes["AC5374"], "100")
        self.assertEqual(changes["AC5375"], "150")

    def test_name_change_is_not_guessed_from_same_code(self):
        self.manifest["reports"] = [self.report(
            [["Pay", "0001", "New name", 10, 130, 5, 125, 0, 125]])]
        with self.assertRaisesRegex(ValueError, "unmapped"):
            self.plan()

    def test_missing_destination_mapping_blocks_sales(self):
        self.change_book({"F5374": None})
        with self.assertRaisesRegex(ValueError, "confirmed"):
            self.plan()

    def test_report_missing_branch_is_preserved_and_not_certified(self):
        self.change_book({"A5375": "LEYVA"})
        plan = self.plan()
        self.assertEqual(plan["unprocessed_branches"], ["LEYVA"])
        self.assertEqual({c["cell"] for c in plan["changes"]}, {"AB5374", "AC5374"})

    def test_raw_formula_is_never_replaced(self):
        self.change_book({"AB5374": "=1+2"})
        with self.assertRaisesRegex(ValueError, "formula"):
            self.plan()

    def test_negative_sales_are_not_lost(self):
        self.manifest["reports"] = [self.report(
            [["Pay", "0001", "Pay", -1, -10, 0, -10, 0, -10]], total=-10)]
        self.assertEqual(self.plan()["controls"][0]["detail_total"], "-10")

    def test_failed_value_verification_does_not_publish_a_copy(self):
        plan = self.plan()
        plan["changes"][0]["after"] = "999999999999.1234567890123456"
        output = self.root / "failed.xlsx"
        with self.assertRaisesRegex(ValueError, "verification"):
            write_copy(self.book, plan, output)
        self.assertFalse(output.exists())

    def test_copy_preserves_formulas_other_months_and_all_unrelated_parts(self):
        plan = self.plan()
        output = self.root / "review.xlsx"
        result = write_copy(self.book, plan, output)
        self.assertIn("not_published", result["status"])
        with ZipFile(BytesIO(self.book)) as before, ZipFile(output) as after:
            changed = {name for name in before.namelist() if before.read(name) != after.read(name)}
            self.assertEqual(changed, {"xl/worksheets/sheet1.xml", "xl/workbook.xml"})
        saved = openpyxl.load_workbook(output, data_only=False)
        self.assertEqual(saved["MATRIZ"]["DN5"].value, "=SUM('PRODUCTOS POINT'!AB5374:AB5375)")
        self.assertEqual(saved["PRODUCTOS POINT"]["H5374"].value, 77)
        self.assertEqual(saved["PRODUCTOS POINT"]["AC5374"].value, 125)
        with self.assertRaises(FileExistsError):
            write_copy(self.book, plan, output)

    def test_plan_cannot_change_other_month_or_outside_table(self):
        for address in ("H5374", "AB5000", "AC8000"):
            plan = self.plan()
            plan["changes"][0]["cell"] = address
            with self.subTest(address=address), self.assertRaises(ValueError):
                write_copy(self.book, plan, self.root / (address + ".xlsx"))

    def test_copy_preserves_existing_iteration_settings(self):
        book = openpyxl.load_workbook(BytesIO(self.book))
        book.calculation.iterate, book.calculation.iterateCount = True, 23
        stream = BytesIO()
        book.save(stream)
        self.book = stream.getvalue()
        self.manifest["workbook_sha256"] = digest(self.book)
        output = self.root / "iteration.xlsx"
        write_copy(self.book, self.plan(), output)
        saved = openpyxl.load_workbook(output)
        self.assertTrue(saved.calculation.iterate)
        self.assertEqual(saved.calculation.iterateCount, 23)

    def test_local_review_sends_no_source_paths_or_product_names(self):
        plan = self.plan()
        with patch("scripts.point_excel_month.subprocess.run") as run:
            run.return_value.returncode = 0
            run.return_value.stdout = '{"status":"pending"}'
            self.assertEqual(local_review(plan)["status"], "pending")
            evidence = json.loads(run.call_args.kwargs["input"])
            self.assertLessEqual(len(evidence["text"].encode()), 1000)
            self.assertNotIn(str(self.root), evidence["text"])
            self.assertNotIn("0001", evidence["text"])
            self.assertNotIn("shell", evidence["text"])

    def test_router_rejection_is_reported_without_retry_or_paid_fallback(self):
        with patch("scripts.point_excel_month.subprocess.run") as run:
            run.return_value.returncode = 1
            self.assertEqual(local_review(self.plan()), {"status": "unavailable", "paid_fallback": False})
            self.assertEqual(run.call_count, 1)

    def test_router_timeout_does_not_claim_no_job_was_created(self):
        with patch("scripts.point_excel_month.subprocess.run", side_effect=subprocess.TimeoutExpired("router", 80)):
            self.assertEqual(local_review(self.plan())["status"], "receipt_unknown")

    def test_cli_preserves_original_and_writes_verified_backup_and_review_copy(self):
        original = self.root / "original.xlsx"
        original.write_bytes(self.book)
        manifest = self.root / "manifest.json"
        manifest.write_text(json.dumps(self.manifest))
        output = self.root / "output"
        result = subprocess.run([sys.executable, "-m", "scripts.point_excel_month", "--workbook", str(original),
                                 "--manifest", str(manifest), "--output-dir", str(output), "--write-copy"],
                                text=True, capture_output=True, check=True)
        self.assertFalse(json.loads(result.stdout)["original_modified"])
        self.assertEqual(original.read_bytes(), self.book)
        self.assertEqual((output / "RESPALDO.xlsx").read_bytes(), self.book)
        receipt = json.loads((output / "COPIA.json").read_text())
        self.assertEqual(receipt["sha256"], digest((output / "REVISION-NOVIEMBRE-2026.xlsx").read_bytes()))


if __name__ == "__main__":
    unittest.main()
