import base64
from io import BytesIO
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from uuid import uuid4

import openpyxl

from scripts.point_excel_month import digest
from scripts.point_excel_worker import (BRANCHES, EXCEL_SCRIPT, execute_job, native_excel,
                                        private_json, remote, run_once, unpack_bundle)


class PointExcelWorkerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.directory = self.root / 'job'
        self.directory.mkdir()
        self.path = self.root / 'authorized.xlsx'
        self.job = {'job_id': str(uuid4()), 'profile': 'ventas2026', 'period': '2026-11', 'lease': 'private'}
        self.bundle = {'job_id': self.job['job_id'], 'profile': 'ventas2026', 'period': '2026-11',
                       'reports': [self.report(branch, 2, 20) for branch in BRANCHES],
                       'aggregate': self.report('ALL', 20, 200)}
        book = openpyxl.Workbook()
        source = book.active
        source.title = 'PRODUCTOS POINT'
        source['AB5373'], source['AC5373'] = '2026-11 piezas', '2026-11 venta MXN'
        for index, branch in enumerate(BRANCHES, 5374):
            for col, val in ((1, branch), (2, '0001'), (3, 'Pay'), (4, 'Pay'), (5, 6), (6, 6),
                             (8, 77), (28, 1), (29, 10), (31, 0)):
                source.cell(index, col, val)
            sheet = book.create_sheet(branch)
            row = 153 if branch == 'GUAMUCHIL' else 151 if branch in {'BAMOA', 'SINALOA'} else 152
            sheet.cell(row, 118, 2)
            sheet.cell(row, 119, 20)
        sheet = book.create_sheet('GENERAL')
        sheet['DN152'], sheet['DO152'] = 20, 200
        book.save(self.path)
        book.close()
        self.original = self.path.read_bytes()
        self.native_calls = []

    def report(self, branch, quantity, amount):
        book = openpyxl.Workbook()
        sheet = book.active
        sheet.append([branch])
        sheet.append(['CATEGORÍA PRODUCTO'])
        sheet.append(['Pay', '0001', 'Pay', quantity, amount, 0, amount, 0, amount])
        sheet.append(['Total Ventas', amount, 0, amount, 0, amount])
        data = BytesIO()
        book.save(data)
        book.close()
        data = data.getvalue()
        return {'branch': branch, 'point_branch': branch, 'sha256': digest(data),
                'content_base64': base64.b64encode(data).decode(), 'start_date': '2026-11-01',
                'end_date': '2026-11-30', 'credit_scope': 'all', 'filters_verified': True}

    def native(self, action, path):
        self.native_calls.append((action, Path(path)))
        return 'recalculated_saved_closed' if action == 'recalculate' else 'not_open'

    def execute(self, authorize=lambda receipt: True, native=None):
        return execute_job(self.job, self.bundle, self.path, self.directory, authorize, native or self.native)

    def test_download_report_hash_is_verified(self):
        self.bundle['reports'][0]['sha256'] = '0' * 64
        with self.assertRaisesRegex(ValueError, 'report_hash'):
            self.execute()
        self.assertEqual(self.path.read_bytes(), self.original)
        self.assertFalse(self.native_calls)

    def test_missing_branch_or_scope_is_rejected(self):
        self.bundle['reports'].pop()
        with self.assertRaisesRegex(ValueError, 'branch_scope'):
            self.execute()
        self.assertEqual(self.path.read_bytes(), self.original)

    def test_native_failure_never_publishes_source(self):
        def fail(action, path):
            if action == 'recalculate':
                raise RuntimeError('native_excel_failed')
        with self.assertRaises(RuntimeError):
            self.execute(native=fail)
        self.assertEqual(self.path.read_bytes(), self.original)
        self.assertEqual((self.directory / 'RESPALDO.xlsx').read_bytes(), self.original)

    def test_permission_revoked_before_publish_keeps_original(self):
        with self.assertRaisesRegex(ValueError, 'not_authorized'):
            self.execute(authorize=lambda receipt: False)
        self.assertEqual(self.path.read_bytes(), self.original)

    def test_authorization_after_native_verification_before_source_publish(self):
        def authorize(receipt):
            self.assertTrue(receipt['checks']['native_recalculated'])
            self.assertEqual(self.native_calls[-1][0], 'recalculate')
            self.assertEqual(self.path.read_bytes(), self.original)
            return True
        receipt = self.execute(authorize=authorize)
        self.assertEqual(receipt['totals']['excel_amount'], '200.00')
        self.assertNotEqual(self.path.read_bytes(), self.original)
        self.assertEqual(digest(self.path.read_bytes()), receipt['workbook_after_sha256'])
        self.assertEqual(digest(self.original), receipt['backup_sha256'])
        self.assertEqual(len(receipt['branches']), 10)
        book = openpyxl.load_workbook(self.path, read_only=True)
        try:
            self.assertEqual(book['PRODUCTOS POINT']['H5374'].value, 77)
            self.assertEqual(book['PRODUCTOS POINT']['AC5374'].value, 20)
        finally:
            book.close()

    def test_expired_authorization_never_publishes(self):
        def authorize(receipt):
            receipt['authorization_expires_at'] = '2000-01-01T00:00:00+00:00'
            return True
        with self.assertRaisesRegex(ValueError, 'authorization_expired'):
            self.execute(authorize=authorize)
        self.assertEqual(self.path.read_bytes(), self.original)

    def test_concurrent_source_change_is_not_overwritten(self):
        def authorize(receipt):
            self.path.write_bytes(b'external change')
            return True
        with self.assertRaisesRegex(ValueError, 'source_changed'):
            self.execute(authorize=authorize)
        self.assertEqual(self.path.read_bytes(), b'external change')

    def test_general_mismatch_blocks_before_authorization(self):
        self.bundle['aggregate'] = self.report('ALL', 20, 201)
        with self.assertRaisesRegex(ValueError, 'aggregate_mismatch'):
            self.execute(authorize=lambda receipt: self.fail('must not authorize'))
        self.assertEqual(self.path.read_bytes(), self.original)

    def test_noop_is_byte_identical_but_native_copy_was_verified(self):
        self.execute()
        original = self.path.read_bytes()
        directory = self.root / 'second'
        directory.mkdir()
        receipt = execute_job(self.job, self.bundle, self.path, directory, lambda r: True, self.native)
        self.assertEqual(self.path.read_bytes(), original)
        self.assertEqual(receipt['workbook_after_sha256'], digest(original))
        self.assertTrue(any(action == 'recalculate' for action, path in self.native_calls))

    def test_stable_native_candidate_retains_inode_and_audits_previous(self):
        candidate = self.root / 'REVISION-NOVIEMBRE-2026.xlsx'
        execute_job(self.job, self.bundle, self.path, self.directory, lambda r: True,
                    self.native, native_candidate=candidate)
        inode = candidate.stat().st_ino
        prior = candidate.read_bytes()
        directory = self.root / 'second-job'
        directory.mkdir()
        receipt = execute_job(self.job, self.bundle, self.path, directory, lambda r: True,
                              self.native, native_candidate=candidate)
        self.assertEqual(candidate.stat().st_ino, inode)
        self.assertEqual((directory / 'CANDIDATO-ANTERIOR.xlsx').read_bytes(), prior)
        self.assertEqual(receipt['workbook_before_sha256'], receipt['workbook_after_sha256'])

    def test_native_candidate_symlink_is_rejected_without_overwrite(self):
        target = self.root / 'do-not-touch.xlsx'
        target.write_bytes(b'keep')
        candidate = self.root / 'REVISION-NOVIEMBRE-2026.xlsx'
        candidate.symlink_to(target)
        with self.assertRaisesRegex(ValueError, 'invalid_native_candidate'):
            execute_job(self.job, self.bundle, self.path, self.directory, lambda r: True,
                        self.native, native_candidate=candidate)
        self.assertEqual(target.read_bytes(), b'keep')
        self.assertEqual(self.path.read_bytes(), self.original)

    def test_noop_with_stale_formula_cache_publishes_recalculated_copy(self):
        from zipfile import ZipFile
        def cache(data, value):
            output = BytesIO()
            with ZipFile(BytesIO(data)) as source, ZipFile(output, 'w') as target:
                for entry in source.infolist():
                    part = source.read(entry.filename)
                    if entry.filename == 'xl/worksheets/sheet12.xml':
                        import re
                        part = re.sub(rb'<c r="DO152"[^>]*>.*?</c>',
                                      f'<c r="DO152"><f>200</f><v>{value}</v></c>'.encode(), part)
                    target.writestr(entry, part)
            return output.getvalue()
        from scripts.point_excel_month import make_plan, write_copy
        manifest = {'period': '2026-11', 'amount_field': 'Venta', 'workbook_sha256': digest(self.original), 'reports': []}
        reports, _ = unpack_bundle(self.bundle, self.root)
        manifest['reports'] = reports
        plan = make_plan(self.original, manifest)
        complete = self.root / 'complete.xlsx'
        write_copy(self.original, plan, complete)
        self.path.write_bytes(cache(complete.read_bytes(), 199))
        before = self.path.read_bytes()
        def native(action, path):
            self.native_calls.append((action, path))
            if action == 'recalculate':
                path.write_bytes(cache(path.read_bytes(), 200))
        receipt = self.execute(native=native)
        self.assertNotEqual(before, self.path.read_bytes())
        self.assertEqual(receipt['totals']['excel_amount'], '200.00')

    def test_unknown_product_never_gets_guessed(self):
        book = openpyxl.load_workbook(self.path)
        book['PRODUCTOS POINT']['C5374'] = 'Another product'
        book.save(self.path)
        book.close()
        before = self.path.read_bytes()
        with self.assertRaisesRegex(ValueError, 'unmapped'):
            self.execute()
        self.assertEqual(self.path.read_bytes(), before)

    def test_native_uses_constant_script_and_argv_no_model_source(self):
        with patch('scripts.point_excel_worker.subprocess.run') as run:
            run.return_value = subprocess.CompletedProcess([], 0, 'not_open\n', '')
            native_excel('close_saved', self.path)
            args = run.call_args.args[0]
            self.assertEqual(args[:3], ['/usr/bin/osascript', '-e', EXCEL_SCRIPT])
            self.assertEqual(args[3:], ['close_saved', str(self.path.resolve()), self.path.name, ''])
            self.assertNotIn('shell', run.call_args.kwargs)
        with self.assertRaises(ValueError):
            native_excel('do shell script', self.path)

    def test_remote_actions_and_host_are_fixed(self):
        with patch('scripts.point_excel_worker.subprocess.run') as run:
            run.return_value = subprocess.CompletedProcess([], 0, '{"job":null}', '')
            self.assertEqual(remote({'ssh_config': '/private/ssh'}, 'claim', {}), {'job': None})
            self.assertEqual(run.call_args.args[0][-2:], ['erp-point-excel', 'claim'])
            self.assertNotIn('shell', run.call_args.kwargs)
        with self.assertRaises(ValueError):
            remote({}, 'shell', {})

    def test_interrupted_job_does_not_claim_or_reexecute(self):
        state = self.root / 'state'
        state.mkdir()
        private_json(state / 'pending.json', {'job': self.job})
        with patch('scripts.point_excel_worker.CANONICAL', self.path), patch('scripts.point_excel_worker.remote') as call:
            with self.assertRaisesRegex(RuntimeError, 'interrupted_job'):
                run_once({'workbook': str(self.path), 'state_dir': str(state)})
            call.assert_not_called()

    def test_finish_unknown_retries_same_receipt_without_new_claim(self):
        state = self.root / 'state'
        state.mkdir()
        finish = {'job_id': self.job['job_id'], 'lease': self.job['lease'], 'status': 'completed'}
        private_json(state / 'pending.json', {'finish': finish})
        with patch('scripts.point_excel_worker.CANONICAL', self.path), patch('scripts.point_excel_worker.remote') as call:
            call.return_value = {'status': 'completed'}
            self.assertEqual(run_once({'workbook': str(self.path), 'state_dir': str(state)})['status'], 'completed')
            self.assertEqual(call.call_args.args[1:], ('finish', finish))
            self.assertEqual(call.call_count, 1)
        self.assertFalse((state / 'pending.json').exists())


if __name__ == '__main__':
    unittest.main()
