import base64
import importlib.util
from pathlib import Path
import unittest
import tempfile
from unittest.mock import patch
import subprocess


MODULE = Path(__file__).resolve().parents[1] / 'yesenia_document_search.py'


class DocumentSearchTests(unittest.TestCase):
    def setUp(self):
        self.assertTrue(MODULE.exists(), 'Falta el lector delegado de documentos')
        spec = importlib.util.spec_from_file_location('document_search', MODULE)
        self.reader = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.reader)

    def test_query_aliases_and_identity(self):
        query = self.reader.parse_query('Busca la INE de Mauricio Burgos')
        self.assertEqual(query['kind'], 'identity')
        self.assertEqual(query['terms'], ['mauricio', 'burgos'])

    def test_rejects_empty_or_overlong_query(self):
        for value in ['', 'x' * 301, '$(touch /tmp/injected)', 'INE']:
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.reader.parse_query(value)

    def test_constancia_date_comes_from_content(self):
        text = 'GRUPO EMPRESARIAL FONSMA\nCONSTANCIA DE SITUACIÓN FISCAL\nGUASAVE A 10 DE SEPTIEMBRE DE 2026'
        info = self.reader.inspect_text(text, self.reader.parse_query('constancia fiscal Fonsma'))
        self.assertTrue(info['identity_match'])
        self.assertEqual(info['issued'], '2026-09-10')

    def test_mismatched_company_is_not_confirmed(self):
        info = self.reader.inspect_text('CONSTANCIA DE SITUACION FISCAL HIELO Y AGUA', self.reader.parse_query('constancia fiscal Fonsma'))
        self.assertFalse(info['identity_match'])

    def test_scanned_identity_requires_review_when_title_is_unreadable(self):
        info = self.reader.inspect_text('BURGOS\nFONSECA\nMAURICIO ANTONIO', self.reader.parse_query('INE Mauricio Burgos'), 'credencial Mauricio.pdf')
        self.assertTrue(info['identity_match'])
        self.assertFalse(info['type_confirmed'])

    def test_path_allowlist(self):
        for value in ['C:/Windows/test.pdf', 'C:/Users/USUARIO/Downloads/../secret.pdf', '//server/secret.pdf']:
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.reader.validate_path(value)
        self.reader.validate_path('C:/Users/USUARIO/Downloads/credencial.pdf')

    def test_download_verifies_hash(self):
        with self.assertRaises(ValueError):
            self.reader.decode_file({'data': base64.b64encode(b'%PDF-test').decode(), 'sha256': '0' * 64})

    def test_summary_never_contains_document_text(self):
        evidence = self.reader.summary_evidence([{'name': 'credencial.pdf', 'identity_match': True, 'issued': None, 'text': 'SECRET CURP'}])
        self.assertNotIn('SECRET', evidence['text'])
        self.assertLessEqual(len(evidence['text'].encode()), 1000)

    def test_unicode_evidence_stays_in_small_model_budget(self):
        evidence = self.reader.summary_evidence([{'name': 'á' * 90, 'identity_match': True, 'issued': None}] * 4)
        self.assertLessEqual(len(evidence['text'].encode()), 1000)

    def test_windows_command_line_stays_short_and_query_is_data(self):
        with patch.object(self.reader.time, 'sleep'), patch.object(self.reader.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0, b'{}', b'')) as run:
            self.reader.remote({'action': 'list', 'terms': ['fonsma']})
            command = run.call_args.args[0][-1]
            self.assertLess(len(command), 7000)
            self.assertIn('GZipStream', command)
            self.assertNotIn('ReadLine', command)
            self.assertNotIn('input', run.call_args.kwargs)
            self.assertNotIn('fonsma', command)

    def test_waits_only_for_known_vpn_cleanup_contention(self):
        busy = subprocess.CompletedProcess([], 255, b'', b'Yesenia: ya existe un cliente VPN en uso; espera a que termine.')
        ok = subprocess.CompletedProcess([], 0, b'{}', b'')
        with patch.object(self.reader.time, 'sleep'), patch.object(self.reader.subprocess, 'run', side_effect=[busy, ok]) as run:
            self.assertEqual(self.reader.remote({'action': 'list'}), {})
            self.assertEqual(run.call_count, 2)

    def test_authentication_error_does_not_retry_or_switch_actor(self):
        denied = subprocess.CompletedProcess([], 255, b'', b'Permission denied (publickey)')
        with patch.object(self.reader.time, 'sleep'), patch.object(self.reader.subprocess, 'run', return_value=denied) as run:
            with self.assertRaises(RuntimeError):
                self.reader.remote({'action': 'list'})
            self.assertEqual(run.call_count, 1)

    def test_does_not_overwrite_existing_output(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(FileExistsError):
                self.reader.search({'kind': 'identity', 'terms': ['mauricio']}, Path(directory))

    def test_installed_reader_rejects_output_in_another_git_checkout(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / '.git').write_text('gitdir: private-worktree')
            with patch.object(self.reader.sys, 'argv', ['reader', '--query', 'INE Mauricio', '--output', str(root / 'documents')]), patch.object(self.reader, 'search', side_effect=AssertionError('No debe consultar SSH')):
                with self.assertRaises(ValueError):
                    self.reader.main()

    def test_missing_file_is_recorded_without_confirming_identity(self):
        listing = {'candidates': [{'path': 'C:\\Users\\USUARIO\\Downloads\\ine.pdf', 'name': 'ine.pdf'}], 'errors': 0}
        with tempfile.TemporaryDirectory() as directory, patch.object(self.reader, 'remote', side_effect=[listing, [{'path': listing['candidates'][0]['path'], 'error': 'cloud_only'}]]) as transport:
            result = self.reader.search({'kind': 'identity', 'terms': ['mauricio']}, Path(directory) / 'result')
            self.assertEqual(result['matches'], [])
            self.assertEqual(result['failures'][0]['error'], 'cloud_only')
            self.assertEqual(transport.call_args.args[0]['action'], 'read_many')


if __name__ == '__main__':
    unittest.main()
