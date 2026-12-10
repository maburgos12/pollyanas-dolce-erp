#!/usr/bin/env python3
"""Plan November 2026 from verified Point reports; optionally write a review copy."""
import argparse
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import hashlib
from io import BytesIO
import json
from pathlib import Path
import posixpath
import re
import subprocess
import sys
import xml.etree.ElementTree as ET
from zipfile import ZipFile

import openpyxl

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pos_bridge.services.sales_category_report_service import PointSalesCategoryReportService

SHEET = "PRODUCTOS POINT"
FIRST, LAST = 5374, 50000
NS = {"s": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
REL_NS = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"


def digest(data):
    return hashlib.sha256(data).hexdigest()


def number(value):
    if value is None or isinstance(value, bool):
        raise ValueError("Missing or boolean numeric value")
    try:
        result = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError("Invalid numeric value") from exc
    if not result.is_finite() or abs(result) > Decimal("1e12"):
        raise ValueError("Non-finite or out-of-range number")
    return result


def make_plan(workbook_bytes, manifest):
    if manifest.get("period") != "2026-11" or manifest.get("workbook_sha256") != digest(workbook_bytes):
        raise ValueError("Only November 2026 and the pinned workbook are allowed")
    if manifest.get("amount_field") not in {"Venta", "Venta_neta"}:
        raise ValueError("The operator must confirm the workbook revenue basis")
    amount_field = manifest["amount_field"]
    summary_field = {"Venta": "venta", "Venta_neta": "venta_neta"}[amount_field]
    reports = manifest.get("reports")
    if not isinstance(reports, list) or not reports:
        raise ValueError("No verified Point reports supplied")
    book = openpyxl.load_workbook(BytesIO(workbook_bytes), read_only=True, data_only=False)
    try:
        sheet = book[SHEET]
        if (sheet["AB5373"].value, sheet["AC5373"].value) != ("2026-11 piezas", "2026-11 venta MXN"):
            raise ValueError("Unexpected workbook table; do not guess the target")
        index = {}
        last = sheet.max_row
        if not FIRST <= last <= LAST:
            raise ValueError("Unexpected source table bounds")
        for row in sheet.iter_rows(min_row=FIRST, max_row=last, max_col=29):
            branch, code, name, category = (cell.value for cell in row[:4])
            if not branch and not code:
                continue
            if not all(isinstance(value, str) and value for value in (branch, code, name, category)):
                raise ValueError("Workbook identity requires exact branch, code, name and category")
            key = (branch, code, name, category)
            if key in index:
                raise ValueError("Duplicate workbook branch/product identity")
            index[key] = row
        changes, controls, branches, source_hashes = [], [], set(), set()
        for report in reports:
            branch = report["branch"]
            if branch in branches or branch not in {key[0] for key in index}:
                raise ValueError("Duplicate or unknown branch")
            if (report.get("start_date"), report.get("end_date"), report.get("credit_scope"),
                    report.get("filters_verified")) != ("2026-11-01", "2026-11-30", "all", True):
                raise ValueError("Report month, credit scope and visible filters must be verified")
            raw_path = Path(report["path"])
            raw_hash = digest(raw_path.read_bytes())
            if raw_hash != report["sha256"] or raw_hash in source_hashes:
                raise ValueError("Changed or reused report file")
            parsed = PointSalesCategoryReportService.parse_report(report_path=str(raw_path))
            if digest(raw_path.read_bytes()) != raw_hash:
                raise ValueError("Report changed while parsing")
            declared = number(parsed.summary[summary_field])
            if not parsed.rows or declared == 0:
                raise ValueError("Empty/zero report needs a separate verified zero-sales procedure")
            values = {}
            for item in parsed.rows:
                code = item["Codigo"]
                key = (branch, code, item["Nombre"], item["Categoria"])
                if key in values or key not in index:
                    raise ValueError(f"Duplicate or unmapped Point product in {branch}: {code}")
                quantity, amount = number(item["Cantidad"]), number(item[amount_field])
                row = index[key]
                if (quantity or amount) and not all(type(row[col].value) is int and row[col].value > 0 for col in (4, 5)):
                    raise ValueError(f"Product has no confirmed General/branch mapping: {code}")
                values[key] = (quantity, amount)
            total = sum((value[1] for value in values.values()), Decimal(0))
            # Point preserves fractional cents in discounts but rounds the report total.
            if total.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP) != declared:
                raise ValueError("Point detail does not reconcile with its declared sales total")
            for key, row in index.items():
                if key[0] != branch:
                    continue
                quantity, amount = values.get(key, (Decimal(0), Decimal(0)))
                for col, after in ((27, quantity), (28, amount)):
                    cell = row[col]
                    if cell.data_type == "f" or cell.data_type == "e":
                        raise ValueError("The raw target must not contain a formula/error")
                    before = number(cell.value) if cell.value is not None else None
                    if before != after:
                        changes.append({"cell": cell.coordinate, "before": None if before is None else str(before), "after": str(after)})
            controls.append({"branch": branch, "sha256": raw_hash, "path": str(raw_path.resolve()),
                             "products": len(values), "point_total": str(declared), "detail_total": str(total),
                             "quantity": str(sum((v[0] for v in values.values()), Decimal(0)))})
            branches.add(branch)
            source_hashes.add(raw_hash)
        return {"period": "2026-11", "workbook_sha256": digest(workbook_bytes), "sheet": SHEET,
                "amount_field": amount_field, "controls": controls, "changes": changes, "last_row": last,
                "unprocessed_branches": sorted({key[0] for key in index} - branches),
                "status": "plan_only_not_a_certified_month_close"}
    finally:
        book.close()


def write_copy(workbook_bytes, plan, output):
    """Patch the two raw columns, preserving all other ZIP parts byte-for-byte."""
    if digest(workbook_bytes) != plan["workbook_sha256"]:
        raise ValueError("Workbook changed since planning")
    with ZipFile(BytesIO(workbook_bytes)) as source:
        workbook = ET.fromstring(source.read("xl/workbook.xml"))
        relation = next(s.attrib[f"{{{REL_NS}}}id"] for s in workbook.find("s:sheets", NS) if s.attrib["name"] == SHEET)
        relationships = ET.fromstring(source.read("xl/_rels/workbook.xml.rels"))
        target = next(r.attrib["Target"] for r in relationships if r.attrib["Id"] == relation)
        part = target.lstrip("/") if target.startswith("/") else posixpath.normpath("xl/" + target)
        xml = source.read(part).decode("utf-8")
        patches = {}
        for change in plan["changes"]:
            address = change["cell"]
            if not re.fullmatch(r"(?:AB|AC)\d+", address) or not FIRST <= int(address[2:]) <= plan["last_row"]:
                raise ValueError("Cell outside the authorized raw November columns")
            if address in patches:
                raise ValueError("Duplicate patch target")
            patches[address] = number(change["after"])
        found = set()
        def replace_cell(match):
            address = match.group("address")
            if address not in patches:
                return match.group()
            if address in found or re.search(r"<f(?:\s|>)", match.group()):
                raise ValueError("Duplicate or formula target in XML")
            found.add(address)
            attrs = re.match(r"<c\b([^>]*?)(?:/?>)", match.group()).group(1)
            attrs = re.sub(r'\s+t="[^"]*"', "", attrs).rstrip("/ ")
            return f'<c{attrs} t="n"><v>{patches[address]}</v></c>'
        pattern = re.compile(r'<c\b(?=[^>]*\br="(?P<address>(?:AB|AC)\d+)")[^>]*(?:/>|>.*?</c>)', re.DOTALL)
        xml = pattern.sub(replace_cell, xml)
        if found != set(patches):
            raise ValueError("Missing patch targets in XML")
        workbook_xml = source.read("xl/workbook.xml").decode("utf-8")
        calculation = re.search(r"<calcPr\b[^>]*/>", workbook_xml)
        if not calculation:
            raise ValueError("Missing calculation settings; native Excel review required")
        calculation_tag = re.sub(r'\s+(?:calcMode|fullCalcOnLoad|forceFullCalc)="[^"]*"', "", calculation.group())
        calculation_tag = calculation_tag[:-2] + ' calcMode="auto" fullCalcOnLoad="1" forceFullCalc="1"/>'
        workbook_xml = workbook_xml[:calculation.start()] + calculation_tag + workbook_xml[calculation.end():]
        buffer = BytesIO()
        with ZipFile(buffer, "w") as dest:
            for item in source.infolist():
                data = xml.encode() if item.filename == part else workbook_xml.encode() if item.filename == "xl/workbook.xml" else source.read(item.filename)
                dest.writestr(item, data)
    saved = openpyxl.load_workbook(BytesIO(buffer.getvalue()), read_only=True, data_only=False)
    try:
        verified = set()
        for row in saved[SHEET].iter_rows(min_row=FIRST, max_row=plan["last_row"], min_col=28, max_col=29):
            for cell in row:
                address = getattr(cell, "coordinate", None)
                if address in patches:
                    if abs(number(cell.value) - patches[address]) > Decimal("0.000000001"):
                        raise ValueError("Saved copy failed value verification")
                    verified.add(address)
        if verified != set(patches):
            raise ValueError("Saved copy is missing patched cells")
    finally:
        saved.close()
    with Path(output).open("xb") as stream:
        stream.write(buffer.getvalue())
    return {"path": str(Path(output).resolve()), "sha256": digest(Path(output).read_bytes()),
            "status": "review_copy_requires_native_recalculation_not_published"}


def local_review(plan):
    evidence = {"text": f"Cotejo noviembre 2026: {len(plan['controls'])} sucursales, "
                f"{len(plan['changes'])} celdas propuestas, "
                f"{len(plan['unprocessed_branches'])} sucursales fuera de alcance. "
                "El detalle suma y redondea al total Point en las sucursales procesadas. "
                "Pendiente recálculo y cotejo nativo de copia Excel; original sin cambios. "
                "No certifica cierre completo ni autoriza publicar. Resume sólo estos límites."}
    try:
        result = subprocess.run([sys.executable, str(Path(__file__).with_name("local_ai_request.py")),
                                 "--agent", "local_ai_router", "--kind", "summary"],
                                input=json.dumps(evidence, ensure_ascii=False), text=True,
                                capture_output=True, timeout=80)
    except subprocess.TimeoutExpired:
        return {"status": "receipt_unknown", "resubmit_identical_only": True, "paid_fallback": False}
    if result.returncode:
        return {"status": "unavailable", "paid_fallback": False}
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError:
        return {"status": "invalid_receipt", "paid_fallback": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workbook", required=True, type=Path)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--write-copy", action="store_true")
    parser.add_argument("--local-review", action="store_true")
    args = parser.parse_args()
    original = args.workbook.read_bytes()
    manifest = json.loads(args.manifest.read_text())
    plan = make_plan(original, manifest)
    args.output_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    save = lambda name, value: (args.output_dir / name).write_text(json.dumps(value, ensure_ascii=False, indent=2))
    save("PLAN.json", plan)
    if args.workbook.read_bytes() != original:
        raise ValueError("Source workbook changed; plan must be rebuilt")
    (args.output_dir / "RESPALDO.xlsx").write_bytes(original)
    if args.write_copy:
        save("COPIA.json", write_copy(original, plan, args.output_dir / "REVISION-NOVIEMBRE-2026.xlsx"))
    if args.local_review:
        save("IA-RECIBO.json", local_review(plan))
    print(json.dumps({"status": plan["status"], "changes": len(plan["changes"]),
                      "unprocessed_branches": plan["unprocessed_branches"], "original_modified": False}))


if __name__ == "__main__":
    main()
