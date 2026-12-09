import importlib.util
from pathlib import Path
import unittest
import sys
sys.path.insert(0, str(Path(__file__).parents[1]))

spec = importlib.util.spec_from_file_location('service', Path(__file__).parents[1] / 'yesenia_search_service.py')
service = importlib.util.module_from_spec(spec)
spec.loader.exec_module(service)


class ServiceTests(unittest.TestCase):
    def test_smb_names_cannot_escape_command_or_roots(self):
        for name in ['../x.pdf', 'x";put x.pdf', 'x\n.pdf', 'x*.pdf', 'x:y.pdf', 'x\\a.pdf']:
            with self.subTest(name=name), self.assertRaises(ValueError):
                service.smb_path('C:/Users/USUARIO/Downloads/' + name)
        self.assertEqual(service.smb_path('C:/Users/USUARIO/Downloads/credencial Mauricio.pdf'), 'USUARIO/Downloads/credencial Mauricio.pdf')

    def test_metadata_ignores_directories_and_oversize(self):
        rows = service.parse_listing('  credencial Mauricio.pdf    A   159301  Wed Mar  4 15:51:20 2026\n  x.pdf D 10 Wed Mar  4 15:51:20 2026\n  y.pdf A 3000000 Wed Mar  4 15:51:20 2026\n', service.reader.ROOTS[0])
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['name'], 'credencial Mauricio.pdf')

    def test_request_contract_and_no_shell(self):
        for value in [{'query':'INE Mauricio', 'command':'id'}, {'query':'../foo'}, [], {'query':42}]:
            with self.assertRaises(ValueError):
                service.validate_request(value)
        self.assertEqual(service.validate_request({'query':'INE Mauricio Burgos'})['kind'], 'identity')

    def test_selection_caps_generic_and_direct(self):
        rows = [{'name':f'constancia fonsma {i}.pdf','path':f'C:/Users/USUARIO/Downloads/constancia fonsma {i}.pdf','modified':str(i)} for i in range(40)]
        result = service.select_candidates(rows, service.reader.parse_query('constancia Fonsma'))
        self.assertLessEqual(len(result), 16)
        self.assertTrue(result['limited'])
        self.assertEqual(result['depth'], 0)

    def test_credential_is_not_displaced_by_newer_policies(self):
        rows = [{'name':f'poliza Mauricio Burgos {i}.pdf','path':str(i),'modified':'2026'} for i in range(20)]
        rows.append({'name':'credencial Mauricio.pdf','path':'credential','modified':'2025'})
        result = service.select_candidates(rows, service.reader.parse_query('INE Mauricio Burgos'))
        self.assertEqual([r['path'] for r in result['candidates']], ['credential'])

    def test_unexpected_listing_fails_closed(self):
        with self.assertRaises(RuntimeError):
            service.parse_listing('NT_STATUS_ACCESS_DENIED listing \\*', service.reader.ROOTS[0])

class MetadataTests(unittest.TestCase):
    def test_offline_reparse_and_missing_metadata_rejected(self):
        from unittest.mock import patch
        for attrs in ['400', '1000', '40000', '400000', '10']:
            data = f'attributes: A ({attrs})\nwrite_time: now\nstream: [::$DATA], 123 bytes\n'.encode()
            with patch.object(service, 'smb', return_value=data), self.assertRaises(RuntimeError):
                service.file_info('C:/Users/USUARIO/Downloads/test.pdf')
        with patch.object(service, 'smb', return_value=b'NT_STATUS_ACCESS_DENIED'), self.assertRaises(RuntimeError):
            service.file_info('C:/Users/USUARIO/Downloads/test.pdf')

    def test_current_info_not_shadow_copy(self):
        from unittest.mock import patch
        data = b'attributes: A (20)\nwrite_time: current\nstream: [::$DATA], 123 bytes\n@GMT-old\nsize: 1\n'
        with patch.object(service, 'smb', return_value=data):
            self.assertEqual(service.file_info('C:/Users/USUARIO/Downloads/test.pdf'), (123, 'current', '20'))

class ClientTests(unittest.TestCase):
    def test_save_hash_and_private_documents(self):
        import base64
        import hashlib
        import tempfile
        import yesenia_search_client as client
        raw = b'%PDF-example'
        row = {'path': 'C:/Users/USUARIO/Downloads/test.pdf', 'data': base64.b64encode(raw).decode(), 'sha256': hashlib.sha256(raw).hexdigest()}
        with tempfile.TemporaryDirectory() as tmp:
            result = {'matches': [row]}
            client.save_result(result, Path(tmp))
            self.assertNotIn('data', row)
            self.assertEqual((Path(tmp) / 'documento-1.pdf').read_bytes(), raw)
            self.assertEqual((Path(tmp) / 'documento-1.pdf').stat().st_mode & 0o777, 0o600)
            self.assertTrue((Path(tmp) / 'resultado.json').exists())

    def test_bad_hash_is_never_saved(self):
        import tempfile
        import yesenia_search_client as client
        with tempfile.TemporaryDirectory() as tmp, self.assertRaises(ValueError):
            client.save_result({'matches': [{'path': 'C:/Users/USUARIO/Downloads/test.pdf', 'data': 'JVBERi0=', 'sha256': 'wrong'}]}, Path(tmp))


class TransferTests(unittest.TestCase):
    def test_changed_source_is_not_returned(self):
        from unittest.mock import patch
        path = 'C:/Users/USUARIO/Downloads/test.pdf'
        with patch.object(service, 'file_info', side_effect=[(5,'before','20'),(5,'after','20')]), patch.object(service, 'smb', return_value=b'%PDF-'):
            result = service.source({'action':'read_many','paths':[path]})
            self.assertNotIn('data', result[0])
            self.assertEqual(result[0]['error'], 'smb_read_failed')

    def test_batch_download_reservation_includes_failed_reads(self):
        from unittest.mock import patch
        paths = [f'C:/Users/USUARIO/Downloads/{i}.pdf' for i in range(5)]
        with patch.object(service, 'file_info', return_value=(2_000_000,'now','20')), patch.object(service, 'smb', side_effect=RuntimeError('unavailable')) as read:
            result = service.source({'action':'read_many','paths':paths})
            self.assertEqual(read.call_count, 4)
            self.assertEqual(len(result), 5)
            self.assertTrue(all('data' not in r for r in result))


class PdfTests(unittest.TestCase):
    def test_scanned_pdf_runs_fixed_ocr_and_normal_pdf_skips_it(self):
        from unittest.mock import patch
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'file.pdf'
            path.write_bytes(b'%PDF-test')
            with patch.object(service, 'pdf_tool', side_effect=[b'', b'PNG', b'Mauricio Burgos']) as tool:
                self.assertEqual(service.pdf_text(path), ('Mauricio Burgos', 'ocr_first_page'))
                self.assertEqual([c.args[0] for c in tool.call_args_list], ['pdftotext', 'pdftoppm', 'tesseract'])
                self.assertEqual(tool.call_args_list[2].args[2], b'PNG')
            with patch.object(service, 'pdf_tool', return_value=b'a' * 40) as tool:
                self.assertEqual(service.pdf_text(path)[1], 'pdf_text')
                self.assertEqual(tool.call_count, 1)


if __name__ == '__main__':
    unittest.main()
