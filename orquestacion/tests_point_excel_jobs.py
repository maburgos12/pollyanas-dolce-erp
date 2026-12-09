import hashlib
import io
import json
import tempfile
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from django.contrib.auth import get_user_model
from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import TestCase
from django.urls import reverse
from django.utils import timezone

from orquestacion.models import AgentTask
from orquestacion.services import point_excel_jobs as jobs


class PointExcelJobTests(TestCase):
    def setUp(self):
        self.actor = get_user_model().objects.create_superuser(username="point-owner", password="isolated")
        self.request_id = str(uuid4())
        self.temp = tempfile.TemporaryDirectory(prefix="point-excel-test-")
        self.addCleanup(self.temp.cleanup)

    def submit(self):
        return jobs.submit(actor=self.actor, request_id=self.request_id)

    def running(self):
        self.submit()
        job = jobs.claim()["job"]
        task = AgentTask.objects.get(task_type=jobs.KIND)
        entries = []
        for branch in list(jobs.BRANCHES.values()) + ["ALL"]:
            raw = branch.encode()
            path = Path(self.temp.name) / f"{len(entries)}.xls"
            path.write_bytes(raw)
            entries.append({"branch": branch, "path": str(path), "sha256": hashlib.sha256(raw).hexdigest(),
                            "totals": {"amount": "100" if branch == "ALL" else "10", "quantity": "10" if branch == "ALL" else "1"}})
        task.output_payload["evidence"] = {"job_id": self.request_id,
            "reports": entries[:-1], "zero_reports": [], "aggregate": entries[-1]}
        task.save()
        return job, task, entries

    def receipt(self, job, entries):
        manifest = [{"branch": e["branch"], "sha256": e["sha256"]} for e in entries]
        authorization = jobs.authorize(job_id=job["job_id"], lease=job["lease"],
            workbook_before_sha256="a" * 64, workbook_after_sha256="b" * 64, reports=manifest)
        return {"schema_version": 1, "profile": jobs.PROFILE, "period": jobs.PERIOD,
            "authorization": authorization["authorization"], "workbook_before_sha256": "a" * 64,
            "workbook_after_sha256": "b" * 64, "backup_sha256": "a" * 64, "reports": manifest,
            "totals": {"point_amount": "100.00", "excel_amount": "100.00", "point_quantity": "10", "excel_quantity": "10"},
            "branches": [{"branch": e["branch"], "point_amount": "10", "excel_amount": "10", "point_quantity": "1", "excel_quantity": "1"} for e in entries[:-1]],
            "checks": {key: True for key in jobs.CHECKS}}

    def test_both_permissions_are_required(self):
        for orchestration, reportes in ((True, False), (False, True), (False, False)):
            with self.subTest(orchestration=orchestration, reportes=reportes), patch.object(jobs, "can_manage_orquestacion", return_value=orchestration), patch.object(jobs, "can_manage_module", return_value=reportes):
                with self.assertRaisesMessage(ValueError, "permission_denied"):
                    self.submit()
        self.assertFalse(AgentTask.objects.filter(task_type=jobs.KIND).exists())

    def test_request_is_idempotent_and_profile_exclusive(self):
        first = self.submit()
        self.assertEqual(first, self.submit())
        with self.assertRaisesMessage(ValueError, "job_busy"):
            jobs.submit(actor=self.actor, request_id=str(uuid4()))
        self.assertEqual(AgentTask.objects.filter(task_type=jobs.KIND).count(), 1)

    def test_request_conflicts_with_another_actor(self):
        self.submit()
        other = get_user_model().objects.create_superuser(username="other", password="isolated")
        with self.assertRaisesMessage(ValueError, "request_conflict"):
            jobs.submit(actor=other, request_id=self.request_id)

    def test_other_months_and_paths_are_rejected(self):
        for profile, period in (("ventas2026", "2026-12"), ("/tmp/other.xlsx", "2026-11")):
            with self.assertRaisesMessage(ValueError, "invalid_profile"):
                jobs.submit(actor=self.actor, request_id=self.request_id, profile=profile, period=period)

    def test_claim_revocation_blocks_without_issuing_lease(self):
        self.submit()
        self.actor.is_active = False
        self.actor.save()
        self.assertEqual(jobs.claim(), {"job": None})
        self.assertEqual(AgentTask.objects.get(task_type=jobs.KIND).status, "blocked")

    def test_claim_once_and_never_exposes_lease_in_panel(self):
        self.submit()
        job = jobs.claim()["job"]
        self.assertTrue(job["lease"])
        self.assertEqual(jobs.claim(), {"job": None})
        self.assertNotIn(job["lease"], json.dumps(jobs.panel()))
        self.assertNotIn("lease_digest", json.dumps(jobs.panel()))

    def test_invalid_or_expired_lease_cannot_download(self):
        job, task, _ = self.running()
        with self.assertRaisesMessage(ValueError, "invalid_lease"):
            jobs.reports(job_id=job["job_id"], lease="wrong")
        task.due_at = timezone.now() - timedelta(seconds=1)
        task.save()
        with self.assertRaisesMessage(ValueError, "expired_lease"):
            jobs.reports(job_id=job["job_id"], lease=job["lease"])

    def test_report_bundle_is_repeatable_and_metadata_only_in_db(self):
        job, _, _ = self.running()
        first = jobs.reports(job_id=job["job_id"], lease=job["lease"])
        self.assertEqual(first, jobs.reports(job_id=job["job_id"], lease=job["lease"]))
        self.assertIn("content_base64", json.dumps(first))
        self.assertNotIn("content_base64", json.dumps(AgentTask.objects.get(task_type=jobs.KIND).output_payload))
        self.assertNotIn(self.temp.name, json.dumps(first))

    def test_corrupt_source_is_rejected_before_publication(self):
        job, _, entries = self.running()
        Path(entries[0]["path"]).write_bytes(b"tampered")
        with self.assertRaisesMessage(ValueError, "invalid_reports"):
            self.receipt(job, entries)

    def test_revoked_actor_cannot_authorize(self):
        job, _, entries = self.running()
        self.actor.is_superuser = False
        self.actor.save()
        with patch.object(jobs, "can_manage_module", return_value=False):
            with self.assertRaisesMessage(ValueError, "permission_denied"):
                self.receipt(job, entries)

    def test_authorization_is_immutable_and_never_renews(self):
        job, _, entries = self.running()
        manifest = [{"branch": e["branch"], "sha256": e["sha256"]} for e in entries]
        payload = {"job_id": job["job_id"], "lease": job["lease"],
                   "workbook_before_sha256": "a" * 64, "workbook_after_sha256": "b" * 64, "reports": manifest}
        first = jobs.authorize(**payload)
        self.assertEqual(first, jobs.authorize(**payload))
        payload["workbook_after_sha256"] = "c" * 64
        with self.assertRaisesMessage(ValueError, "invalid_authorization"):
            jobs.authorize(**payload)

    def test_complete_receipt_and_identical_retry_release_profile(self):
        job, task, entries = self.running()
        receipt = self.receipt(job, entries)
        first = jobs.finish(job_id=job["job_id"], lease=job["lease"], status="completed", receipt=receipt)
        self.assertEqual(first["status"], "resolved")
        task.refresh_from_db()
        task.due_at = timezone.now() - timedelta(hours=1)
        task.save()
        self.assertEqual(first, jobs.finish(job_id=job["job_id"], lease=job["lease"], status="completed", receipt=receipt))
        jobs.submit(actor=self.actor, request_id=str(uuid4()))
        receipt["totals"]["excel_amount"] = "99"
        with self.assertRaisesMessage(ValueError, "receipt_conflict"):
            jobs.finish(job_id=job["job_id"], lease=job["lease"], status="completed", receipt=receipt)

    def test_fabricated_totals_and_missing_branches_are_rejected(self):
        job, _, entries = self.running()
        for mutation in ("total", "branches", "check", "backup", "manifest"):
            receipt = self.receipt(job, entries)
            if mutation == "total":
                receipt["totals"]["point_amount"] = receipt["totals"]["excel_amount"] = "999"
            elif mutation == "branches":
                receipt["branches"].pop()
            elif mutation == "check":
                receipt["checks"]["source_unchanged_before_publish"] = False
            elif mutation == "backup":
                receipt["backup_sha256"] = "f" * 64
            else:
                receipt["reports"][0]["sha256"] = "f" * 64
            with self.subTest(mutation=mutation), self.assertRaises(ValueError):
                jobs.finish(job_id=job["job_id"], lease=job["lease"], status="completed", receipt=receipt)

    def test_durable_authorized_finish_arrives_after_expiry_and_revocation(self):
        job, task, entries = self.running()
        receipt = self.receipt(job, entries)
        task.refresh_from_db()
        task.output_payload["authorization"]["expires_at"] = (timezone.now() - timedelta(seconds=1)).isoformat()
        task.save()
        self.actor.is_active = False
        self.actor.save()
        task.due_at = timezone.now() - timedelta(hours=1)
        task.save()
        result = jobs.finish(job_id=job["job_id"], lease=job["lease"], status="completed", receipt=receipt)
        self.assertEqual(result["status"], "resolved")
        self.assertEqual(result, jobs.finish(job_id=job["job_id"], lease=job["lease"], status="completed", receipt=receipt))

    def test_failed_before_authorization_can_retry_and_keeps_audit(self):
        job, _, _ = self.running()
        result = jobs.finish(job_id=job["job_id"], lease=job["lease"], status="failed", receipt={"error": "unknown_products", "path": "/private/source"})
        self.assertEqual(result["receipt"], {"error": "unknown_products"})
        jobs.submit(actor=self.actor, request_id=str(uuid4()))
        self.assertEqual(AgentTask.objects.filter(task_type=jobs.KIND).count(), 2)

    def test_expired_without_authorization_can_retry_but_issued_ticket_keeps_lock(self):
        job, task, entries = self.running()
        task.due_at = timezone.now() - timedelta(seconds=1)
        task.save()
        jobs.submit(actor=self.actor, request_id=str(uuid4()))
        task.refresh_from_db()
        self.assertEqual(task.status, "cancelled")
        self.assertEqual(task.output_payload["error"], "expired_before_authorization")

    def test_uncertain_publication_keeps_profile_locked(self):
        job, _, entries = self.running()
        self.receipt(job, entries)
        jobs.finish(job_id=job["job_id"], lease=job["lease"], status="failed", receipt={"error": "publish_uncertain"})
        with self.assertRaisesMessage(ValueError, "job_busy"):
            jobs.submit(actor=self.actor, request_id=str(uuid4()))

    def test_global_rounding_does_not_add_rounded_branches(self):
        job, task, entries = self.running()
        # Ten details sum 0.040; adding individually rounded values would give zero.
        evidence = task.output_payload["evidence"]
        for entry in evidence["reports"]:
            entry["totals"]["amount"] = "0.004"
        evidence["aggregate"]["totals"]["amount"] = "0.040"
        task.save()
        receipt = self.receipt(job, entries)
        for row in receipt["branches"]:
            row["point_amount"] = row["excel_amount"] = "0.004"
        receipt["totals"]["point_amount"] = receipt["totals"]["excel_amount"] = "0.04"
        result = jobs.finish(job_id=job["job_id"], lease=job["lease"], status="completed", receipt=receipt)
        self.assertEqual(result["status"], "resolved")

    def test_invalid_json_and_arbitrary_command_rejected(self):
        for raw in ("[1]", "{", '{"shell":"id"}'):
            output = io.StringIO()
            with self.subTest(raw=raw), patch("sys.stdin", io.StringIO(raw)), self.assertRaises(CommandError):
                call_command("point_excel_job", "claim", stdout=output)
            self.assertIn("error", json.loads(output.getvalue()))

    def test_get_only_reads_and_post_retries_same_uuid(self):
        self.client.force_login(self.actor)
        url = reverse("orquestacion:point_excel")
        self.assertContains(self.client.get(url), "data-async-action")
        self.assertFalse(AgentTask.objects.filter(task_type=jobs.KIND).exists())
        data = {"request_id": self.request_id, "profile": jobs.PROFILE, "period": jobs.PERIOD}
        response = self.client.post(url, data, HTTP_ACCEPT="application/json")
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.json()["ok"])
        self.assertIn(self.request_id, response.json()["redirect"])
        self.assertTrue(self.client.post(url, data, HTTP_ACCEPT="application/json").json()["ok"])
        self.assertEqual(AgentTask.objects.filter(task_type=jobs.KIND).count(), 1)
        page = self.client.get(url)
        self.assertEqual(page["Cache-Control"], "no-store")
        self.assertContains(page, "Noviembre 2026 · Pendiente")
        self.assertNotContains(page, "Noviembre 2026 · pending")
        self.assertRegex(page.context["jobs"][0]["created_at_display"], r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$")

    def test_view_requires_both_permissions_and_csrf(self):
        self.client.force_login(self.actor)
        with patch.object(jobs, "can_manage_module", return_value=False):
            self.assertEqual(self.client.get(reverse("orquestacion:point_excel")).status_code, 403)
        from django.test import Client
        client = Client(enforce_csrf_checks=True)
        client.force_login(self.actor)
        # The ERP's shared CSRF failure handler redirects to login, before view execution.
        response = client.post(reverse("orquestacion:point_excel"), {})
        self.assertEqual(response.status_code, 302)
        self.assertEqual(response.url, reverse("login"))
        self.assertFalse(AgentTask.objects.filter(task_type=jobs.KIND).exists())


class PointExcelSourceBoundaryTests(TestCase):
    def test_official_total_is_required_even_if_parser_defaults_to_zero(self):
        from types import SimpleNamespace
        from unittest.mock import MagicMock
        import pandas as pd
        with tempfile.TemporaryDirectory(prefix="point-excel-source-") as directory:
            path = Path(directory) / "source.xls"
            path.write_bytes(b"not-used-by-mock")
            service = MagicMock()
            service.fetch_report.return_value = SimpleNamespace(report_path=str(path))
            book = MagicMock()
            book.__enter__.return_value = book
            book.sheet_names = ["Detalle"]
            with patch.object(jobs.pd, "ExcelFile", return_value=book), patch.object(jobs.pd, "read_excel", return_value=pd.DataFrame([["sin total"]])):
                with self.assertRaisesMessage(ValueError, "invalid_reports"):
                    jobs._report(service, "CEDIS", "CEDIS", "live-id")
            service.parse_report.assert_not_called()

    def test_nonzero_internal_location_is_not_silently_ignored(self):
        from types import SimpleNamespace
        from unittest.mock import MagicMock
        import pandas as pd
        with tempfile.TemporaryDirectory(prefix="point-excel-source-") as directory:
            path = Path(directory) / "source.xls"
            path.write_bytes(b"not-used-by-mock")
            service = MagicMock()
            service.fetch_report.return_value = SimpleNamespace(report_path=str(path))
            service.parse_report.return_value = SimpleNamespace(rows=[{"Venta": Decimal("1"), "Cantidad": Decimal("1")}], summary={"venta": Decimal("1")})
            book = MagicMock()
            book.__enter__.return_value = book
            book.sheet_names = ["Detalle"]
            with patch.object(jobs.pd, "ExcelFile", return_value=book), patch.object(jobs.pd, "read_excel", return_value=pd.DataFrame([["VENTA POR CATEGORÍA\nCEDIS\n01/Nov/2026 - 30/Nov/2026", "CATEGORÍA", "CÓDIGO", "PRODUCTO", "CANTIDAD", "VENTA", "Total Ventas", "1"]])):
                with self.assertRaisesMessage(ValueError, "invalid_reports"):
                    jobs._report(service, "CEDIS", "CEDIS", "live-id")

    def test_real_title_period_and_branch_must_match(self):
        cells = ["VENTA POR CATEGORÍA\nMATRIZ\n01/Nov/2026 - 30/Nov/2026", "CATEGORÍA", "CÓDIGO", "PRODUCTO", "CANTIDAD", "VENTA", "Total Ventas"]
        jobs._verify_report_cells(cells, "MATRIZ")
        with self.assertRaisesMessage(ValueError, "invalid_reports"):
            jobs._verify_report_cells(cells, "BAMOA")
        cells[0] = cells[0].replace("Nov", "Oct")
        with self.assertRaisesMessage(ValueError, "invalid_reports"):
            jobs._verify_report_cells(cells, "MATRIZ")

    def test_repeated_real_headers_must_all_match(self):
        title = "VENTA POR CATEGORÍA\nMATRIZ\n01/Nov/2026 - 30/Nov/2026"
        cells = [title, "CATEGORÍA", "CÓDIGO", "PRODUCTO", "CANTIDAD", "VENTA", "Total General", title, "Total Ventas"]
        jobs._verify_report_cells(cells, "MATRIZ")
        for invalid in (cells[:-1], cells[:-2] + [title.replace("MATRIZ", "BAMOA"), "Total Ventas"],
                        cells[:-2] + [title.replace("Nov", "Oct"), "Total Ventas"], cells[1:-2] + ["Total Ventas"]):
            with self.subTest(cells=invalid), self.assertRaisesMessage(ValueError, "invalid_reports"):
                jobs._verify_report_cells(invalid, "MATRIZ")

    def test_default_evidence_uses_existing_point_raw_exports(self):
        from dataclasses import replace
        actor = get_user_model().objects.create_superuser(username="point-evidence-owner", password="isolated")
        self.temp = tempfile.TemporaryDirectory(prefix="point-excel-evidence-")
        self.addCleanup(self.temp.cleanup)
        jobs.submit(actor=actor, request_id=str(uuid4()))
        job = jobs.claim()["job"]
        bridge = replace(jobs.load_point_bridge_settings(), storage_root=Path(self.temp.name),
                         raw_exports_dir=Path(self.temp.name) / "raw_exports")
        with patch.object(jobs, "load_point_bridge_settings", return_value=bridge), \
                patch.object(jobs, "PointSalesCategoryReportService") as service, \
                patch.object(jobs, "_report", return_value={"totals": {"amount": "0", "quantity": "0"}}), \
                patch.object(jobs, "_bundle", return_value={"verified": True}):
            service.return_value.list_available_branches.return_value = [
                {"name": name, "external_id": str(index)}
                for index, name in enumerate(list(jobs.BRANCHES) + sorted(jobs.INTERNAL))]
            self.assertEqual(jobs.reports(job_id=job["job_id"], lease=job["lease"]), {"verified": True})
            expected = bridge.raw_exports_dir / "point_excel_jobs" / job["job_id"]
            self.assertEqual(service.call_args.kwargs["bridge_settings"].raw_exports_dir, expected)
            self.assertTrue(expected.is_dir())
            self.assertFalse((bridge.storage_root / "point_excel_jobs").exists())


from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from django.db import close_old_connections
from django.test import TransactionTestCase


class PointExcelConcurrencyTests(TransactionTestCase):
    def test_only_one_concurrent_profile_request_wins(self):
        actor = get_user_model().objects.create_superuser(username="concurrent-owner", password="isolated")
        jobs._rule()
        barrier = Barrier(2)

        def submit_thread():
            close_old_connections()
            try:
                barrier.wait(timeout=10)
                try:
                    jobs.submit(actor=actor, request_id=str(uuid4()))
                    return "created"
                except ValueError as exc:
                    return str(exc)
            finally:
                close_old_connections()

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(submit_thread) for _ in range(2)]
            results = [future.result(timeout=20) for future in futures]
        self.assertCountEqual(results, ["created", "job_busy"])
        self.assertEqual(AgentTask.objects.filter(task_type=jobs.KIND).count(), 1)

    def test_expired_recovery_waits_for_inflight_authorization_and_keeps_ticket(self):
        """Pause authorize after its lease check, then submit after lease expiry."""
        from queue import Queue
        from threading import Event, local
        from time import monotonic
        from django.db import connection
        actor = get_user_model().objects.create_superuser(username="lease-race-owner", password="isolated")
        job_id = str(uuid4())
        jobs.submit(actor=actor, request_id=job_id)
        claimed = jobs.claim()["job"]
        task = AgentTask.objects.get(task_type=jobs.KIND)
        base_now = timezone.now()
        task.due_at = base_now + timedelta(minutes=1)
        task.save()
        inside_authorize, release_authorize = Event(), Event()
        submit_pid = Queue()
        clock = local()

        def now():
            return base_now if getattr(clock, "authorizing", False) else base_now + timedelta(minutes=2)

        def manifest(*args):
            inside_authorize.set()
            if not release_authorize.wait(timeout=10):
                raise RuntimeError("test_authorize_release_timeout")
            return {}

        def authorize_thread():
            close_old_connections()
            clock.authorizing = True
            try:
                return jobs.authorize(job_id=job_id, lease=claimed["lease"],
                    workbook_before_sha256="a" * 64, workbook_after_sha256="b" * 64, reports=[])
            finally:
                close_old_connections()

        def submit_thread():
            close_old_connections()
            try:
                with connection.cursor() as cursor:
                    cursor.execute("SELECT pg_backend_pid()")
                    submit_pid.put(cursor.fetchone()[0])
                try:
                    jobs.submit(actor=actor, request_id=str(uuid4()))
                    return "created"
                except ValueError as exc:
                    return str(exc)
            finally:
                close_old_connections()

        with patch.object(jobs.timezone, "now", side_effect=now), patch.object(jobs, "_manifest", side_effect=manifest), ThreadPoolExecutor(max_workers=2) as pool:
            authorized = pool.submit(authorize_thread)
            try:
                self.assertTrue(inside_authorize.wait(timeout=10))
                submitted = pool.submit(submit_thread)
                pid = submit_pid.get(timeout=10)
                blocked_query = None
                deadline = monotonic() + 5
                while monotonic() < deadline:
                    with connection.cursor() as cursor:
                        cursor.execute("SELECT query, wait_event_type FROM pg_stat_activity WHERE pid = %s", [pid])
                        row = cursor.fetchone()
                    if row and row[1] == "Lock":
                        blocked_query = row[0]
                        break
                    release_authorize.wait(timeout=0.02)
                self.assertIsNotNone(blocked_query, "submit did not wait on the in-flight task")
                # Recovery must wait before reading mutable authorization state,
                # rather than read old state and block only when overwriting it.
                self.assertTrue(blocked_query.lstrip().upper().startswith("SELECT"))
                # pg_stat_activity.query can truncate at 1024 bytes before the
                # trailing FOR UPDATE clause; SELECT + Lock proves read locking.
                self.assertIn("orquestacion_agenttask", blocked_query)
            finally:
                release_authorize.set()
            ticket = authorized.result(timeout=10)
            self.assertEqual(submitted.result(timeout=10), "job_busy")
        task.refresh_from_db()
        self.assertEqual(task.status, "running")
        self.assertEqual(task.output_payload["authorization"]["token"], ticket["authorization"])
        self.assertEqual(AgentTask.objects.filter(task_type=jobs.KIND).count(), 1)


from django.test import SimpleTestCase


class PointExcelForcedTransportTests(SimpleTestCase):
    def test_forced_command_rejects_shell_and_non_enum_requests(self):
        import os
        import subprocess
        wrapper = Path(__file__).resolve().parents[1] / "ops/point-excel/forced_command.sh"
        for request in ("", "sh", "status extra", "claim; id", "$(id)", "authorize\nsh", "reports ", " enable"):
            with self.subTest(request=request):
                process = subprocess.run(["/bin/sh", str(wrapper)], input="{}", text=True,
                    capture_output=True, timeout=5, env={**os.environ, "SSH_ORIGINAL_COMMAND": request})
                self.assertEqual(process.returncode, 64)
                self.assertEqual(json.loads(process.stdout), {"error": "invalid_request"})
                self.assertEqual(process.stderr, "")

    def test_forced_command_has_valid_shell_and_fixed_compose_target(self):
        import subprocess
        wrapper = Path(__file__).resolve().parents[1] / "ops/point-excel/forced_command.sh"
        process = subprocess.run(["/bin/sh", "-n", str(wrapper)], capture_output=True, timeout=5)
        self.assertEqual(process.returncode, 0)
        source = wrapper.read_text()
        self.assertIn("cd /opt/pastelerias-erp", source)
        self.assertIn('exec /usr/bin/docker compose exec -T web python manage.py point_excel_job "$action"', source)
        self.assertNotIn("eval", source)
