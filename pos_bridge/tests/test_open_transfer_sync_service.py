from datetime import date, datetime
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock, patch

import requests
from django.core.exceptions import ValidationError
from django.db import DatabaseError, connection, transaction
from django.test import SimpleTestCase, TestCase
from django.utils import timezone

from pos_bridge.models import (
    PointBranch,
    PointOpenTransferSnapshot,
    PointOpenTransferSnapshotMember,
    PointSyncJob,
    PointTransferLine,
)
from pos_bridge.services.open_transfer_sync_service import (
    OPEN_TRANSFER_MANIFEST_KEY,
    OpenTransferSyncService,
    _payload_sha256,
    build_open_transfer_manifest,
    canonical_open_transfer_payload,
    persist_open_transfer_snapshot,
)
from pos_bridge.services.branch_inventory_traceability_service import (
    BranchInventoryTraceabilityService,
)
from pos_bridge.services.transfer_extractor import ExtractedTransferLine, PointTransferExtractor


class OpenTransferSyncServiceTests(TestCase):
    def _persisted_snapshot(self):
        origin = PointBranch.objects.create(external_id="CEDIS", name="CEDIS")
        destination = PointBranch.objects.create(external_id="PLAZA", name="Plaza")
        job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_TRANSFERS,
            status=PointSyncJob.STATUS_RUNNING,
        )
        line = PointTransferLine.objects.create(
            origin_branch=origin,
            destination_branch=destination,
            sync_job=job,
            transfer_external_id="T-1",
            detail_external_id="D-1",
            source_hash="hash-T-1-D-1",
            registered_at=datetime(
                2026, 8, 31, 20, 0, tzinfo=timezone.get_current_timezone()
            ),
            sent_at=datetime(
                2026, 8, 31, 21, 0, tzinfo=timezone.get_current_timezone()
            ),
            item_name="Pastel",
            item_code="PASTEL-001",
            requested_by="solicita",
            sent_by="envia",
            requested_quantity=Decimal("4"),
            sent_quantity=Decimal("4"),
            is_finalized=True,
            is_open=True,
        )
        captured_at = datetime(
            2026, 9, 1, 2, 4, tzinfo=timezone.get_current_timezone()
        )
        snapshot, manifest = persist_open_transfer_snapshot(
            sync_job=job,
            lines=[line],
            operational_date=date(2026, 8, 31),
            captured_at=captured_at,
        )
        return origin, destination, snapshot, manifest

    def _line(self, *, transfer_id, detail_id, quantity):
        local_tz = timezone.get_current_timezone()
        return ExtractedTransferLine(
            origin_branch={"external_id": "CEDIS", "name": "CEDIS"},
            destination_branch={"external_id": "PLAZA", "name": "Plaza"},
            transfer_external_id=transfer_id,
            detail_external_id=detail_id,
            registered_at=datetime(2026, 8, 31, 20, 0, tzinfo=local_tz),
            sent_at=datetime(2026, 8, 31, 21, 0, tzinfo=local_tz),
            received_at=None,
            requested_by="solicita",
            sent_by="envia",
            received_by="",
            item_name="Pastel",
            item_code="PASTEL-001",
            unit="PZA",
            unit_cost=Decimal("10.00"),
            requested_quantity=Decimal(quantity),
            sent_quantity=Decimal(quantity),
            received_quantity=Decimal("0"),
            is_insumo=False,
            is_received=False,
            is_cancelled=False,
            is_finalized=True,
            is_open=True,
            source_hash=f"hash-{transfer_id}-{detail_id}",
        )

    def test_carga_reconcilia_recibida_ausente_del_listado_abierto(self):
        _, _, snapshot, _ = self._persisted_snapshot()
        stale = PointTransferLine.objects.get(pk=snapshot.members.get().source_line_id)
        PointTransferLine.objects.filter(pk=stale.pk).update(sent_at=None)
        received = self._line(transfer_id="T-1", detail_id="D-1", quantity="4")
        received.is_open = False
        received.is_received = True
        received.received_at = received.sent_at
        job = PointSyncJob.objects.create(job_type=PointSyncJob.JOB_TYPE_TRANSFERS)
        movement = Mock()
        movement.create_job.return_value = job
        movement.transfer_extractor.extract_open.return_value = []
        movement.transfer_extractor.extract.return_value = [received]

        def persist(sync_job, lines, *, apply_inventory):
            self.assertFalse(apply_inventory)
            self.assertEqual(lines, [received])
            PointTransferLine.objects.filter(pk=stale.pk).update(
                sync_job=sync_job, sent_at=received.sent_at, received_at=received.received_at,
                is_received=True, is_open=False,
            )
            return {"transfer_lines_seen": len(lines)}

        movement.persist_transfer_lines.side_effect = persist
        movement._mark_success.side_effect = lambda sync_job, summary: SimpleNamespace(result_summary=summary)
        service = OpenTransferSyncService(movement_service=movement)
        with patch.object(service, "_requesting_branch_ids", return_value=set()):
            result = service.sync_open_transfers(fecha=date(2026, 8, 31), refresh_received=True)
        stale.refresh_from_db()
        self.assertTrue(stale.is_received)
        self.assertIsNotNone(stale.sent_at)
        self.assertEqual(result.result_summary[OPEN_TRANSFER_MANIFEST_KEY]["row_count"], 0)
        movement.transfer_extractor.extract.assert_called_once_with(
            start_date=date(2026, 8, 31), end_date=date(2026, 8, 31), branch_filter=None, strict_dates=True,
        )

    def test_manifest_hash_is_deterministic_and_order_independent(self):
        captured_at = datetime(
            2026, 9, 1, 2, 0, tzinfo=timezone.get_current_timezone()
        )
        first = self._line(transfer_id="T-2", detail_id="D-2", quantity="2.00")
        second = self._line(transfer_id="T-1", detail_id="D-1", quantity="4")

        forward = build_open_transfer_manifest(
            [first, second],
            operational_date=date(2026, 8, 31),
            captured_at=captured_at,
        )
        reverse = build_open_transfer_manifest(
            [second, first],
            operational_date=date(2026, 8, 31),
            captured_at=captured_at,
        )

        self.assertEqual(forward, reverse)
        self.assertEqual(forward["row_count"], 2)
        self.assertEqual(len(forward["sha256"]), 64)
        self.assertEqual(forward["operational_date"], "2026-08-31")
        self.assertEqual(forward["captured_at"], captured_at.isoformat())

    def test_unrestricted_success_persists_manifest_in_result_summary(self):
        lines = [self._line(transfer_id="T-1", detail_id="D-1", quantity="4")]
        origin = PointBranch.objects.create(external_id="CEDIS", name="CEDIS")
        destination = PointBranch.objects.create(external_id="PLAZA", name="Plaza")
        job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_TRANSFERS,
            status=PointSyncJob.STATUS_RUNNING,
        )
        movement_service = Mock()
        movement_service.create_job.return_value = job
        movement_service.transfer_extractor.extract_open.return_value = lines
        def persist(_job, extracted, *, apply_inventory):
            self.assertFalse(apply_inventory)
            item = extracted[0]
            PointTransferLine.objects.create(
                origin_branch=origin,
                destination_branch=destination,
                sync_job=_job,
                transfer_external_id=item.transfer_external_id,
                detail_external_id=item.detail_external_id,
                source_hash=item.source_hash,
                registered_at=item.registered_at,
                sent_at=item.sent_at,
                received_at=item.received_at,
                requested_by=item.requested_by,
                sent_by=item.sent_by,
                received_by=item.received_by,
                item_name=item.item_name,
                item_code=item.item_code,
                unit=item.unit,
                requested_quantity=item.requested_quantity,
                sent_quantity=item.sent_quantity,
                received_quantity=item.received_quantity,
                is_insumo=item.is_insumo,
                is_received=item.is_received,
                is_cancelled=item.is_cancelled,
                is_finalized=item.is_finalized,
                is_open=item.is_open,
            )
            return {
                "transfer_lines_seen": 1,
                "transfer_lines_created": 1,
                "transfer_lines_updated": 0,
            }

        movement_service.persist_transfer_lines.side_effect = persist
        movement_service._mark_success.side_effect = lambda sync_job, summary: SimpleNamespace(
            id=sync_job.id,
            result_summary=summary,
        )
        service = OpenTransferSyncService(movement_service=movement_service)

        with patch.object(service, "_requesting_branch_ids", return_value=set()):
            result = service.sync_open_transfers(fecha=date(2026, 8, 31))

        manifest = result.result_summary[OPEN_TRANSFER_MANIFEST_KEY]
        self.assertEqual(manifest["row_count"], 1)
        self.assertEqual(manifest["operational_date"], "2026-08-31")
        self.assertRegex(manifest["sha256"], r"^[0-9a-f]{64}$")
        self.assertTrue(manifest["captured_at"])

    def test_restricted_success_does_not_publish_authoritative_manifest(self):
        job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_TRANSFERS,
            status=PointSyncJob.STATUS_RUNNING,
        )
        movement_service = Mock()
        movement_service.create_job.return_value = job
        movement_service.transfer_extractor.extract_open.return_value = []
        movement_service.persist_transfer_lines.return_value = {
            "transfer_lines_seen": 0,
            "transfer_lines_created": 0,
            "transfer_lines_updated": 0,
        }
        movement_service._mark_success.side_effect = lambda sync_job, summary: SimpleNamespace(
            id=sync_job.id,
            result_summary=summary,
        )
        service = OpenTransferSyncService(movement_service=movement_service)

        with patch.object(service, "_requesting_branch_ids", return_value=set()):
            result = service.sync_open_transfers(
                fecha=date(2026, 8, 31), branch_filter="PLAZA"
            )

        self.assertNotIn(OPEN_TRANSFER_MANIFEST_KEY, result.result_summary)

    def test_persisted_snapshot_membership_is_complete_and_immutable(self):
        origin, destination, snapshot, manifest = self._persisted_snapshot()

        self.assertEqual(snapshot.row_count, 1)
        self.assertEqual(manifest["sha256"], snapshot.sha256)
        member = PointOpenTransferSnapshotMember.objects.get(snapshot=snapshot)
        self.assertEqual(member.origin_branch_id, origin.id)
        self.assertEqual(member.destination_branch_id, destination.id)
        self.assertEqual(member.sent_quantity, Decimal("4"))
        member.sent_quantity = Decimal("99")
        with self.assertRaises(ValidationError):
            member.save()

    def test_branch_membership_is_covered_by_member_hash(self):
        origin, destination, snapshot, _manifest = self._persisted_snapshot()
        member = snapshot.members.get()
        payload = canonical_open_transfer_payload(member)

        self.assertEqual(payload["source_line_id"], member.source_line_id)
        self.assertEqual(payload["origin_branch_id"], origin.id)
        self.assertEqual(payload["destination_branch_id"], destination.id)
        self.assertEqual(member.payload_sha256, _payload_sha256(payload))
        original_manifest = build_open_transfer_manifest(
            [member],
            operational_date=snapshot.operational_date,
            captured_at=snapshot.captured_at,
        )

        payload["origin_branch_id"] = destination.id
        payload["destination_branch_id"] = origin.id
        self.assertNotEqual(member.payload_sha256, _payload_sha256(payload))
        member.origin_branch_id = destination.id
        member.destination_branch_id = origin.id
        tampered_manifest = build_open_transfer_manifest(
            [member],
            operational_date=snapshot.operational_date,
            captured_at=snapshot.captured_at,
        )
        self.assertNotEqual(original_manifest["sha256"], tampered_manifest["sha256"])

    def test_snapshot_models_reject_queryset_mutations(self):
        _origin, _destination, snapshot, _manifest = self._persisted_snapshot()
        member = snapshot.members.get()

        with self.assertRaises(ValidationError):
            PointOpenTransferSnapshot.objects.filter(pk=snapshot.pk).update(row_count=9)
        with self.assertRaises(ValidationError):
            PointOpenTransferSnapshot.objects.filter(pk=snapshot.pk).delete()
        snapshot.row_count = 9
        with self.assertRaises(ValidationError):
            PointOpenTransferSnapshot.objects.bulk_update([snapshot], ["row_count"])

        with self.assertRaises(ValidationError):
            PointOpenTransferSnapshotMember.objects.filter(pk=member.pk).update(
                origin_branch_id=member.destination_branch_id
            )
        with self.assertRaises(ValidationError):
            PointOpenTransferSnapshotMember.objects.filter(pk=member.pk).delete()
        member.sent_quantity = Decimal("99")
        with self.assertRaises(ValidationError):
            PointOpenTransferSnapshotMember.objects.bulk_update(
                [member], ["sent_quantity"]
            )

    def test_postgresql_rejects_raw_snapshot_update_and_delete(self):
        _origin, _destination, snapshot, _manifest = self._persisted_snapshot()
        member = snapshot.members.get()
        operations = (
            (
                "UPDATE pos_bridge_open_transfer_snapshots SET row_count = 9 WHERE id = %s",
                snapshot.pk,
            ),
            (
                "DELETE FROM pos_bridge_open_transfer_snapshots WHERE id = %s",
                snapshot.pk,
            ),
            (
                "UPDATE pos_bridge_open_transfer_snapshot_members "
                "SET origin_branch_id = destination_branch_id WHERE id = %s",
                member.pk,
            ),
            (
                "DELETE FROM pos_bridge_open_transfer_snapshot_members WHERE id = %s",
                member.pk,
            ),
        )

        for sql, pk in operations:
            with self.subTest(sql=sql):
                with self.assertRaises(DatabaseError), transaction.atomic():
                    with connection.cursor() as cursor:
                        cursor.execute(sql, [pk])

        self.assertTrue(
            PointOpenTransferSnapshot.objects.filter(pk=snapshot.pk).exists()
        )
        self.assertTrue(
            PointOpenTransferSnapshotMember.objects.filter(pk=member.pk).exists()
        )

    def test_legacy_manifest_without_persisted_snapshot_is_not_reused(self):
        local_tz = timezone.get_current_timezone()
        job = PointSyncJob.objects.create(
            job_type=PointSyncJob.JOB_TYPE_TRANSFERS,
            status=PointSyncJob.STATUS_SUCCESS,
            started_at=datetime(2026, 9, 1, 2, 0, tzinfo=local_tz),
            finished_at=datetime(2026, 9, 1, 2, 5, tzinfo=local_tz),
            parameters={
                "mode": "open_transfers",
                "fecha": "2026-08-31",
                "branch_filter": "",
            },
            result_summary={
                "transfer_lines_seen": 0,
                "transfer_lines_created": 0,
                "transfer_lines_updated": 0,
                "lineas_nuevas": 0,
                "lineas_actualizadas": 0,
                OPEN_TRANSFER_MANIFEST_KEY: {
                    "sha256": "a" * 64,
                    "row_count": 0,
                    "operational_date": "2026-08-31",
                    "captured_at": "2026-09-01T02:04:00-07:00",
                }
            },
        )

        self.assertFalse(
            PointOpenTransferSnapshot.objects.filter(sync_job=job).exists()
        )
        self.assertIn(
            "OPEN_TRANSFER_SYNC_MANIFEST_INCOMPLETE",
            BranchInventoryTraceabilityService._open_transfer_job_contract_issues(
                job,
                operational_date=date(2026, 8, 31),
            ),
        )


class TransferReceivedDateTests(SimpleTestCase):
    def test_500_al_seleccionar_workspace_reabre_sesion_y_lee_transferencias(self):
        with TemporaryDirectory() as directory:
            settings = SimpleNamespace(base_url="https://point.invalid", timeout_ms=1000, raw_exports_dir=Path(directory))
            response = requests.Response()
            response.status_code = 500
            response.url = "https://point.invalid/Account/get_acctok"
            response._content = b"Internal Server Error"
            sessions = Mock()
            session = sessions.create.return_value.session
            sessions.create.side_effect = [
                requests.HTTPError(response=response),
                sessions.create.return_value,
            ]
            session.get.side_effect = [
                Mock(text=json.dumps([{"PK_Transferencia": 42759, "Fecha_registro": "2026-12-18T10:00:00"}])),
                Mock(text=json.dumps([{"PK_Transf_Det": 1001, "Articulo": "Pastel", "Enviado": 4}])),
            ]
            extractor = PointTransferExtractor(bridge_settings=settings, http_session_service=sessions)

            lines = extractor.extract(start_date=date(2026, 12, 18), end_date=date(2026, 12, 18))

            self.assertEqual(sessions.create.call_count, 2)
            self.assertEqual([line.transfer_external_id for line in lines], ["42759"])

    def test_reingreso_es_acotado_y_conserva_el_error_final(self):
        settings = SimpleNamespace(base_url="https://point.invalid", timeout_ms=1000)
        sessions = Mock()
        first = requests.Response()
        first.status_code = 500
        last_error = requests.HTTPError("Point sigue sin responder", response=first)
        sessions.create.side_effect = [requests.HTTPError(response=first), last_error]
        extractor = PointTransferExtractor(bridge_settings=settings, http_session_service=sessions)

        with self.assertRaises(requests.HTTPError) as raised:
            extractor.extract_open()

        self.assertIs(raised.exception, last_error)
        self.assertEqual(sessions.create.call_count, 2)

    def test_recibidas_de_otros_dias_no_piden_detalles_ni_entran_al_snapshot(self):
        with TemporaryDirectory() as directory:
            settings = SimpleNamespace(base_url="https://point.invalid", timeout_ms=1000, raw_exports_dir=Path(directory))
            sessions = Mock()
            session = sessions.create.return_value.session
            session.get.side_effect = [
                SimpleNamespace(raise_for_status=lambda: None, text=json.dumps([
                    {"PK_Transferencia": 99, "Fecha_registro": "2026-08-29T09:00:00"},
                    {"PK_Transferencia": 41769, "Fecha_registro": "2026-08-31T09:00:00",
                     "Fecha_envio": "2026-08-31T10:00:00", "Fecha_recepcion": "2026-08-31T11:00:00",
                     "fk_suc_provee": 1, "fk_suc_soli": 6, "isRecibido": True},
                ])),
                SimpleNamespace(raise_for_status=lambda: None, text=json.dumps([
                    {"PK_Transf_Det": 1001, "Articulo": "Pastel", "Enviado": 4, "Recibido": 4},
                ])),
            ]
            extractor = PointTransferExtractor(bridge_settings=settings, http_session_service=sessions)
            lines = extractor.extract(start_date=date(2026, 8, 31), end_date=date(2026, 8, 31), strict_dates=True)
            self.assertEqual([line.transfer_external_id for line in lines], ["41769"])
            self.assertTrue(lines[0].is_received)
            self.assertEqual(session.get.call_count, 2)
            self.assertEqual(session.get.call_args.kwargs["params"]["idTransfer"], "41769")
