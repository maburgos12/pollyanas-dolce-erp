"""Bounded operational jobs. No model output, shell, or client-selected file paths."""
from __future__ import annotations

import base64
import hashlib
import json
import re
import secrets
import unicodedata
from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from uuid import UUID, uuid4

import pandas as pd
from django.conf import settings
from django.contrib.auth import get_user_model
from django.db import transaction
from django.utils import timezone

from core.access import can_manage_module, can_manage_orquestacion
from orquestacion.models import AgentDefinition, AgentTask, OrchestrationRule, OrchestrationRun
from pos_bridge.config import load_point_bridge_settings
from pos_bridge.services.sales_category_report_service import PointSalesCategoryReportService

KIND = "point_excel_job"
PROFILE = "ventas2026"
PERIOD = "2026-11"
BRANCHES = {"MATRIZ": "MATRIZ", "BAMOA": "BAMOA", "LAS GLORIAS": "GLORIAS",
            "PAYAN": "PAYAN", "COLOSIO": "COLOSIO", "LEYVA": "LEYVA", "PLAZA NIO": "NIO",
            "EL TUNEL": "EL TUNEL", "GUAMUCHIL": "GUAMUCHIL", "SINALOA DE LEYVA": "SINALOA"}
INTERNAL = {"CEDIS", "ALMACEN", "PRODUCCION CRUCERO", "DEVOLUCIONES"}
CHECKS = {"saved", "preserved", "native_recalculated", "source_unchanged_before_publish",
          "no_unknown_products", "formula_errors_empty"}
ERRORS = {"invalid_request", "invalid_profile", "permission_denied", "job_busy", "request_conflict",
          "invalid_lease", "expired_lease", "invalid_reports", "report_too_large", "invalid_receipt",
          "receipt_conflict", "invalid_authorization", "point_unavailable", "unknown_job"}
CENT = Decimal("0.01")


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def permitted(actor):
    return bool(actor and actor.is_active and can_manage_orquestacion(actor) and can_manage_module(actor, "reportes"))


def _actor(task):
    actor = get_user_model().objects.filter(pk=task.run.created_by_id).first()
    if not permitted(actor):
        raise ValueError("permission_denied")
    return actor


def _rule():
    agent, _ = AgentDefinition.objects.get_or_create(code=KIND, defaults={
        "name": "Cotejo Point y Excel", "domain": "reportes", "status": "active",
        "description": "Ejecutor determinista bajo demanda; sin inferencia ni comandos libres."})
    rule, _ = OrchestrationRule.objects.get_or_create(code=KIND, defaults={
        "name": "Cotejo de ventas Point y Excel", "primary_agent": agent, "trigger_type": "manual"})
    return rule


def _uuid(value):
    try:
        return str(UUID(str(value)))
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError("invalid_request") from exc


def _job(job_id, *, lock=False):
    query = AgentTask.objects.select_related("run")
    if lock:
        query = query.select_for_update(of=("self",))
    task = query.filter(task_type=KIND, run__run_key=f"{KIND}:{_uuid(job_id)}").first()
    if not task:
        raise ValueError("unknown_job")
    return task


def _public(task):
    return {"job_id": task.input_payload["job_id"], "profile": PROFILE, "period": PERIOD,
            "status": task.status, "created_at": task.run.started_at.isoformat(),
            "receipt": task.output_payload.get("receipt"), "error": task.output_payload.get("error")}


@transaction.atomic
def submit(*, actor, request_id, profile=PROFILE, period=PERIOD):
    # Reload rather than use stale permission caches from a web session.
    actor = get_user_model().objects.get(pk=actor.pk)
    if not permitted(actor):
        raise ValueError("permission_denied")
    if profile != PROFILE or period != PERIOD or date(2026, 12, 1) > timezone.localdate():
        raise ValueError("invalid_profile")
    job_id = _uuid(request_id)
    rule = _rule()
    rule = OrchestrationRule.objects.select_for_update().get(pk=rule.pk)
    payload = {"job_id": job_id, "profile": profile, "period": period, "actor_id": actor.pk}
    prior = AgentTask.objects.filter(task_type=KIND, run__run_key=f"{KIND}:{job_id}").first()
    if prior:
        if prior.input_payload != payload:
            raise ValueError("request_conflict")
        return _public(prior)
    # Before authorize no worker can publish. Preserve those failed attempts but
    # let an explicit new UUID retry. An issued ticket always retains the lock.
    for active in AgentTask.objects.select_for_update(of=("self",)).select_related("run").filter(task_type=KIND).exclude(status__in=["resolved", "cancelled"]):
        authorized = bool(active.output_payload.get("authorization"))
        if active.status == "blocked" and not authorized:
            continue
        if (active.status == "running" and not authorized and active.due_at
                and active.due_at <= timezone.now()):
            active.status = "cancelled"
            active.output_payload["error"] = "expired_before_authorization"
            active.save(update_fields=["status", "output_payload", "updated_at"])
            active.run.status = "failed"
            active.run.finished_at = timezone.now()
            active.run.save(update_fields=["status", "finished_at"])
            continue
        raise ValueError("job_busy")
    run = OrchestrationRun.objects.create(run_key=f"{KIND}:{job_id}", trigger_source=KIND,
                                          rule=rule, created_by=actor, context_json=payload)
    task = AgentTask.objects.create(run=run, agent=rule.primary_agent, task_type=KIND,
                                    title=f"Cotejar ventas {period}", input_payload=payload)
    return _public(task)


@transaction.atomic
def claim():
    rule = _rule()
    OrchestrationRule.objects.select_for_update().get(pk=rule.pk)
    tasks = AgentTask.objects.select_for_update(of=("self",)).select_related("run").filter(
        task_type=KIND, status="pending").order_by("id")
    for task in tasks:
        try:
            _actor(task)
        except ValueError:
            task.status = "blocked"
            task.output_payload = {"error": "permission_denied"}
            task.save(update_fields=["status", "output_payload", "updated_at"])
            continue
        lease = secrets.token_urlsafe(32)
        task.status = "running"
        task.due_at = timezone.now() + timedelta(minutes=60)
        task.output_payload = {"lease_digest": hashlib.sha256(lease.encode()).hexdigest()}
        task.save(update_fields=["status", "due_at", "output_payload", "updated_at"])
        task.run.status = "running"
        task.run.save(update_fields=["status"])
        return {"job": {**task.input_payload, "schema_version": 1, "lease": lease,
                        "branches": list(BRANCHES.values())}}
    return {"job": None}


def _lease(task, lease, *, terminal=False, revalidate_actor=True):
    if not isinstance(lease, str) or not secrets.compare_digest(
            task.output_payload.get("lease_digest", ""), hashlib.sha256(lease.encode()).hexdigest()):
        raise ValueError("invalid_lease")
    if revalidate_actor:
        _actor(task)
    if not terminal and (task.status != "running" or not task.due_at or task.due_at <= timezone.now()):
        raise ValueError("expired_lease")


def _number(value):
    if not isinstance(value, str) or len(value) > 80:
        raise ValueError("invalid_receipt")
    try:
        number = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError("invalid_receipt") from exc
    if not number.is_finite() or abs(number) > Decimal("1e18"):
        raise ValueError("invalid_receipt")
    return number


def _norm(value):
    return " ".join("".join(c for c in unicodedata.normalize("NFD", value.upper())
                             if unicodedata.category(c) != "Mn").split())


def _verify_report_cells(cells, name):
    expected = ["VENTA POR CATEGORIA", _norm(name), "01/NOV/2026 - 30/NOV/2026"]
    titles = [[_norm(line) for line in cell.splitlines()] for cell in cells
              if _norm(cell).startswith("VENTA POR CATEGORIA")]
    headers = {"CATEGORIA", "CODIGO", "PRODUCTO", "CANTIDAD", "VENTA"}
    if not titles or any(title != expected for title in titles) or not headers.issubset({_norm(cell) for cell in cells}) or "Total Ventas" not in cells:
        raise ValueError("invalid_reports")


def _report(service, branch, name, external_id):
    result = service.fetch_report(start_date=date(2026, 11, 1), end_date=date(2026, 11, 30),
                                  branch_external_id=external_id, branch_display_name=name, credito=None)
    path = Path(result.report_path)
    if not path.is_file() or not 0 < path.stat().st_size <= 512 * 1024:
        raise ValueError("report_too_large")
    # The shared parser historically returns zero when the official total is missing.
    # Inspect the source boundary explicitly before accepting any parsed zero report.
    with pd.ExcelFile(path) as book:
        cells = [str(v).strip() for sheet in book.sheet_names
                 for v in pd.read_excel(book, sheet_name=sheet, header=None, dtype=object).to_numpy().flat
                 if pd.notna(v)]
    _verify_report_cells(cells, name)
    parsed = service.parse_report(report_path=str(path))
    amount = sum((_number(str(r["Venta"])) for r in parsed.rows), Decimal(0))
    quantity = sum((_number(str(r["Cantidad"])) for r in parsed.rows), Decimal(0))
    if amount.quantize(CENT, rounding=ROUND_HALF_UP) != Decimal(str(parsed.summary["venta"])).quantize(CENT, rounding=ROUND_HALF_UP):
        raise ValueError("invalid_reports")
    if branch in INTERNAL and (amount != 0 or quantity != 0):
        raise ValueError("invalid_reports")
    raw = path.read_bytes()
    path.chmod(0o600)
    return {"branch": branch, "point_branch": name, "external_id": external_id,
            "sha256": hashlib.sha256(raw).hexdigest(), "path": str(path),
            "start_date": "2026-11-01", "end_date": "2026-11-30", "credit_scope": "all",
            "filters_verified": True, "totals": {"amount": str(amount), "quantity": str(quantity)}}


def _bundle(evidence):
    result = {"job_id": evidence["job_id"], "profile": PROFILE, "period": PERIOD, "schema_version": 1,
              "amount_field": "Venta", "reports": [], "zero_reports": []}
    for group in ("reports", "zero_reports", "aggregate"):
        entries = [evidence[group]] if group == "aggregate" else evidence[group]
        output = []
        for entry in entries:
            raw = Path(entry["path"]).read_bytes()
            if hashlib.sha256(raw).hexdigest() != entry["sha256"]:
                raise ValueError("invalid_reports")
            output.append({k: v for k, v in entry.items() if k != "path"} | {
                "content_base64": base64.b64encode(raw).decode("ascii")})
        result[group] = output[0] if group == "aggregate" else output
    if len(json.dumps(result).encode()) > 6 * 1024 * 1024:
        raise ValueError("report_too_large")
    return result


@transaction.atomic
def reports(*, job_id, lease):
    task = _job(job_id, lock=True)
    _lease(task, lease)
    evidence = task.output_payload.get("evidence")
    if not evidence:
        bridge = load_point_bridge_settings()
        root = Path(getattr(settings, "POINT_EXCEL_EVIDENCE_ROOT", bridge.raw_exports_dir / "point_excel_jobs"))
        directory = root / task.input_payload["job_id"]
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        directory.chmod(0o700)
        service = PointSalesCategoryReportService(bridge_settings=replace(bridge, raw_exports_dir=directory))
        available = service.list_available_branches()
        by_name = {_norm(item["name"]): item for item in available}
        if len(by_name) != len(available) or set(by_name) != set(BRANCHES) | INTERNAL:
            raise ValueError("invalid_reports")
        evidence = {"job_id": task.input_payload["job_id"], "reports": [], "zero_reports": []}
        for name, item in by_name.items():
            entry = _report(service, BRANCHES.get(name, name), item["name"], item["external_id"])
            evidence["reports" if name in BRANCHES else "zero_reports"].append(entry)
        evidence["aggregate"] = _report(service, "ALL", "Todas las sucursales", None)
        for key in ("amount", "quantity"):
            total = sum((Decimal(e["totals"][key]) for e in evidence["reports"]), Decimal(0))
            official = Decimal(evidence["aggregate"]["totals"][key])
            if (total.quantize(CENT, rounding=ROUND_HALF_UP) != official.quantize(CENT, rounding=ROUND_HALF_UP)
                    if key == "amount" else total != official):
                raise ValueError("invalid_reports")
        task.output_payload["evidence"] = evidence
        task.save(update_fields=["output_payload", "updated_at"])
    return _bundle(evidence)


def _manifest(task, reports):
    expected = task.output_payload.get("evidence")
    if not expected or not isinstance(reports, list):
        raise ValueError("invalid_reports")
    actual = {e.get("branch"): e.get("sha256") for e in reports if isinstance(e, dict)}
    entries = expected["reports"] + [expected["aggregate"]]
    if len(actual) != len(reports) or actual != {e["branch"]: e["sha256"] for e in entries}:
        raise ValueError("invalid_reports")
    # Re-read own evidence, rather than trusting either database metadata or worker alone.
    for entry in entries + expected["zero_reports"]:
        if hashlib.sha256(Path(entry["path"]).read_bytes()).hexdigest() != entry["sha256"]:
            raise ValueError("invalid_reports")
    return expected


def _hash(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise ValueError("invalid_receipt")
    return value


@transaction.atomic
def authorize(*, job_id, lease, workbook_before_sha256, workbook_after_sha256, reports):
    task = _job(job_id, lock=True)
    _lease(task, lease)
    _manifest(task, reports)
    hashes = {"workbook_before_sha256": _hash(workbook_before_sha256),
              "workbook_after_sha256": _hash(workbook_after_sha256)}
    existing = task.output_payload.get("authorization")
    if existing:
        if any(existing[key] != value for key, value in hashes.items()):
            raise ValueError("invalid_authorization")
        # Lost responses may retry, but never extend the publication window.
        return {"authorized": True, "authorization": existing["token"],
                "expires_at": existing["expires_at"], "ttl_seconds": 30}
    token = str(uuid4())
    expires = timezone.now() + timedelta(seconds=30)
    task.output_payload["authorization"] = {"token": token, "expires_at": expires.isoformat(), **hashes}
    task.save(update_fields=["output_payload", "updated_at"])
    return {"authorized": True, "authorization": token, "expires_at": expires.isoformat(), "ttl_seconds": 30}


def _validate_completed(task, receipt):
    if receipt.get("profile") != PROFILE or receipt.get("period") != PERIOD or receipt.get("schema_version") != 1:
        raise ValueError("invalid_receipt")
    evidence = _manifest(task, receipt.get("reports"))
    auth = task.output_payload.get("authorization", {})
    if (receipt.get("authorization") != auth.get("token") or not auth
            or any(receipt.get(key) != auth[key] for key in ("workbook_before_sha256", "workbook_after_sha256"))):
        raise ValueError("invalid_authorization")
    for key in ("workbook_before_sha256", "workbook_after_sha256", "backup_sha256"):
        _hash(receipt.get(key))
    if receipt["backup_sha256"] != receipt["workbook_before_sha256"]:
        raise ValueError("invalid_receipt")
    checks = receipt.get("checks", {})
    if not isinstance(checks, dict) or any(checks.get(key) is not True for key in CHECKS):
        raise ValueError("invalid_receipt")
    rows = receipt.get("branches")
    if not isinstance(rows, list) or len(rows) != len(BRANCHES):
        raise ValueError("invalid_receipt")
    by_branch = {r.get("branch"): r for r in rows if isinstance(r, dict)}
    if set(by_branch) != set(BRANCHES.values()):
        raise ValueError("invalid_receipt")
    pairs = [(e, by_branch[e["branch"]]) for e in evidence["reports"]]
    pairs.append((evidence["aggregate"], receipt.get("totals", {})))
    for entry, row in pairs:
        for field, source in (("amount", "amount"), ("quantity", "quantity")):
            expected = Decimal(entry["totals"][source])
            for side in ("point", "excel"):
                actual = _number(row.get(f"{side}_{field}"))
                if (actual.quantize(CENT, rounding=ROUND_HALF_UP) != expected.quantize(CENT, rounding=ROUND_HALF_UP)
                        if field == "amount" else actual != expected):
                    raise ValueError("invalid_receipt")


@transaction.atomic
def finish(*, job_id, lease, status, receipt):
    task = _job(job_id, lock=True)
    terminal = "receipt_digest" in task.output_payload
    # The short ticket governs *publication start* on the fixed worker. A durable
    # finish may arrive after CAS even if the actor was subsequently revoked or
    # SSH was offline. Record that authorized fact; never issue another ticket.
    authorized_completion = (status == "completed" and isinstance(receipt, dict)
        and task.output_payload.get("authorization", {}).get("token") is not None
        and receipt.get("authorization") == task.output_payload["authorization"]["token"])
    _lease(task, lease, terminal=terminal or authorized_completion,
           revalidate_actor=not authorized_completion)
    if status not in {"completed", "blocked", "failed"} or not isinstance(receipt, dict) or len(json.dumps(receipt).encode()) > 32768:
        raise ValueError("invalid_receipt")
    fingerprint = digest({"status": status, "receipt": receipt})
    if terminal:
        if task.output_payload["receipt_digest"] != fingerprint:
            raise ValueError("receipt_conflict")
        return _public(task)
    if status == "completed":
        _validate_completed(task, receipt)
    else:
        # Keep failure diagnostics bounded; no workbook paths or arbitrary model prose.
        error = receipt.get("error")
        if not isinstance(error, str) or not re.fullmatch(r"[a-z0-9_]{1,80}", error):
            raise ValueError("invalid_receipt")
        receipt = {"error": error}
    task.status = "resolved" if status == "completed" else "blocked"
    task.output_payload.update(receipt=receipt, receipt_digest=fingerprint, result=status)
    task.save(update_fields=["status", "output_payload", "updated_at"])
    task.run.status = "success" if status == "completed" else "failed"
    task.run.finished_at = timezone.now()
    task.run.result_summary_json = {"result": status, "job_id": task.input_payload["job_id"]}
    task.run.save(update_fields=["status", "finished_at", "result_summary_json"])
    return _public(task)


def status(*, job_id):
    return _public(_job(job_id))


def panel():
    return [_public(t) for t in AgentTask.objects.select_related("run").filter(task_type=KIND).order_by("-id")[:20]]
