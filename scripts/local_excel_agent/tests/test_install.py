import fcntl
import json
import tempfile
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

from scripts.local_excel_agent.install import prepare, accepted, record_acceptance, update_program
from scripts.local_excel_agent.core import Agent, Rejected
from test_core import request, plan, xlsx


class InstallTests(unittest.TestCase):
    def test_private_setup_scopes_exact_four_books_and_pilot_and_never_overwrites(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / 'service'
            config = prepare(root, Path(temp) / 'Presupuesto 2027', 18127, certificate=False)
            self.assertEqual(len(config['allowed_workbooks']), 5)
            self.assertEqual(len(set(config['allowed_workbooks'])), 5)
            self.assertEqual((root / 'token').stat().st_mode & 0o777, 0o600)
            self.assertEqual(root.stat().st_mode & 0o777, 0o700)
            manifest = ET.parse(root / 'manifest.xml')
            ns = {'o': 'http://schemas.microsoft.com/office/appforoffice/1.1'}
            self.assertEqual(manifest.find('o:DefaultSettings/o:SourceLocation', ns).get('DefaultValue'),
                             'https://localhost:18127/taskpane.html')
            self.assertTrue(Path(config['pilot_url'].removeprefix('file://')).exists())
            original = (root / 'token').read_text()
            with self.assertRaises(FileExistsError):
                prepare(root, Path(temp) / 'Presupuesto 2027', 18127, certificate=False)
            self.assertEqual((root / 'token').read_text(), original)

    def test_activation_requires_pilot_success_recovery_and_observation(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve() / 'service'
            config = prepare(root, Path(temp) / 'Presupuesto 2027', 18127, certificate=False)
            self.assertFalse(accepted(root, config))
            agent = Agent(root, config['allowed_workbooks'])
            req = request() | dict(workbook=config['pilot_url'])
            job = agent.propose(req, lambda r: plan())
            with self.assertRaises(Rejected):
                record_acceptance(root, job['id'], 'Prueba con el chat cerrado observada por Mauricio.')
            agent.backup(job['id'], xlsx())
            agent.claim(job['id'], req['before'])
            agent.finish(job['id'], dict(saved=True, after=dict(values=[[2, 3]], formulas=[[2, 3]])))
            with self.assertRaises(Rejected):
                record_acceptance(root, job['id'], 'Prueba con el chat cerrado observada por Mauricio.')
            agent.confirm_recovery(job['id'], dict(workbook=(agent.jobs / job['id'] / 'before.xlsx').as_uri(), restored=req['before']))
            with self.assertRaises(Rejected):
                record_acceptance(root, job['id'], 'sí')
            record_acceptance(root, job['id'], 'Prueba con el chat cerrado observada por Mauricio.')
            self.assertTrue(accepted(root, config))

    def test_update_preserves_credentials_and_refuses_active_or_modified_runtime(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve() / 'service'
            prepare(root, Path(temp) / 'Presupuesto 2027', certificate=False)
            original = (root / 'token').read_bytes()
            with open(root / 'service.lock', 'a') as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with self.assertRaises(ValueError):
                    update_program(root)
            update_program(root)
            self.assertEqual((root / 'token').read_bytes(), original)
            path = root / 'app/local_excel_agent/core.py'
            path.write_text('contenido local propio')
            with self.assertRaises(Rejected):
                update_program(root)
            self.assertEqual(path.read_text(), 'contenido local propio')


class ReadEnrollmentTests(unittest.TestCase):
    def test_eight_readers_never_expand_writer_identities(self):
        from scripts.local_excel_agent.install import enable_reader
        from scripts.local_excel_agent.reconcile import remote_books
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)/'runtime'; budget=Path(directory)/'budget'
            prepare(root,budget,certificate=False)
            before=(root/'config.json').read_bytes()
            enable_reader(root,budget)
            self.assertEqual((root/'config.json').read_bytes(),before)
            enrollment=json.loads((root/'readonly-books.json').read_text())
            self.assertEqual(len(enrollment['books']),8)
            self.assertEqual(enrollment['books'],remote_books(budget))
            with self.assertRaises(ValueError): enable_reader(root,Path(directory)/'other')

if __name__ == '__main__':
    unittest.main()
