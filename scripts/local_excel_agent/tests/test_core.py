import copy
import io
import tempfile
import unittest
import zipfile
from pathlib import Path

from scripts.local_excel_agent.core import Agent, Rejected, validate_plan

URL = 'file:///budget/PROYECCI%C3%93N%20VENTAS%202027.xlsx'


def request():
    return dict(id='d2ed08bb-c7e8-49ae-895e-d9a905ac0385', workbook=URL,
                sheet='Hoja 1', address='A1:B1', task='Escribir dos y tres',
                before=dict(values=[[0, 0]], formulas=[[0, 0]]))


def plan():
    return dict(kind='values', data=[[2, 3]], expected=[[2, 3]], reason='Cambio solicitado')


def xlsx():
    target = io.BytesIO()
    with zipfile.ZipFile(target, 'w') as z:
        z.writestr('[Content_Types].xml', '<Types/>')
        z.writestr('xl/workbook.xml', '<workbook/>')
    return target.getvalue()


class PolicyTests(unittest.TestCase):
    def test_valid_plan(self):
        self.assertEqual(validate_plan(plan(), request()), plan())

    def test_rejects_model_commands_extra_fields_and_bad_shapes(self):
        for change in [dict(shell='rm'), dict(data=[[2]]), dict(kind='javascript'),
                       dict(data=[['=HYPERLINK("https://evil")', 3]]),
                       dict(expected=[[999, 3]])]:
            with self.subTest(change=change), self.assertRaises(Rejected):
                validate_plan(plan() | change, request())

    def test_boolean_is_not_numeric_value_and_whole_rows_are_not_bounded_references(self):
        with self.assertRaises(Rejected):
            validate_plan(plan() | dict(data=[[1, 3]], expected=[[True, 3]]), request())
        with self.assertRaises(Rejected):
            validate_plan(dict(kind='formulas', data=[['=SUM(1:1000000)', '=3']],
                               expected=[[0, 3]], reason='No autorizado'), request())

    def test_formula_allowlist(self):
        valid = dict(kind='formulas', data=[['=SUM(A2:A3)', '=ROUND(3.4,0)']],
                     expected=[[4, 3]], reason='Sumar y redondear')
        self.assertEqual(validate_plan(valid, request()), valid)
        for formula in ['=[otro.xlsx]Hoja1!A1', '=WEBSERVICE("https://x")',
                        '=A1|cmd!x', '=INDIRECT("A1")', '=Hoja2!A1', '=SUM(A1:A1048576)']:
            with self.subTest(formula=formula), self.assertRaises(Rejected):
                validate_plan(valid | dict(data=[[formula, '=3']]), request())


class AgentTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name).resolve()
        self.agent = Agent(self.root, [URL])
        self.addCleanup(self.temp.cleanup)

    def proposed(self):
        return self.agent.propose(request(), lambda r: plan())

    def ready(self):
        job = self.proposed()
        self.agent.backup(job['id'], xlsx())
        return job

    def test_workbook_range_and_id_are_checked_before_model(self):
        for field, value in [('workbook', 'file:///other.xlsx'), ('address', 'A:A'),
                             ('address', 'A1:ZZ99'), ('address', 'XFE1'),
                             ('sheet', '../x'), ('id', '../receipt')]:
            with self.subTest(field=field), self.assertRaises(Rejected):
                self.agent.propose(request() | {field: value}, lambda r: self.fail('model called'))

    def test_same_id_is_cached_and_different_intent_is_rejected(self):
        self.proposed()
        self.agent.propose(request(), lambda r: self.fail('duplicate inference'))
        with self.assertRaises(Rejected):
            self.agent.propose(request() | dict(task='Otra tarea'), lambda r: plan())

    def test_backup_mandatory_and_verified_before_claim(self):
        job = self.proposed()
        with self.assertRaises(Rejected):
            self.agent.claim(job['id'], request()['before'])
        with self.assertRaises(Rejected):
            self.agent.backup(job['id'], b'not an xlsx')
        self.agent.backup(job['id'], xlsx())
        self.assertTrue((self.root / 'jobs' / job['id'] / 'before.xlsx').is_file())
        self.assertEqual(self.agent.claim(job['id'], request()['before'])['state'], 'applying')

    def test_conflict_and_duplicate_claim_never_allow_replay(self):
        job = self.ready()
        changed = copy.deepcopy(request()['before'])
        changed['values'][0][0] = 999
        with self.assertRaises(Rejected):
            self.agent.claim(job['id'], changed)
        self.agent.claim(job['id'], request()['before'])
        with self.assertRaises(Rejected):
            self.agent.claim(job['id'], request()['before'])
        restarted = Agent(self.root, [URL])
        with self.assertRaises(Rejected):
            restarted.claim(job['id'], request()['before'])

    def test_boolean_change_cannot_pass_numeric_precondition(self):
        job = self.ready()
        changed = dict(values=[[False, 0]], formulas=[[False, 0]])
        with self.assertRaises(Rejected):
            self.agent.claim(job['id'], changed)

    def test_finish_verifies_saved_result_and_uncertain_is_terminal(self):
        job = self.ready()
        self.agent.claim(job['id'], request()['before'])
        with self.assertRaises(Rejected):
            self.agent.finish(job['id'], dict(saved=True, after=dict(values=[[9, 3]], formulas=[[9, 3]])))
        self.assertEqual(self.agent.read(job['id'])['state'], 'uncertain')
        with self.assertRaises(Rejected):
            self.agent.claim(job['id'], request()['before'])

    def test_success_receipt_is_durable(self):
        job = self.ready()
        self.agent.claim(job['id'], request()['before'])
        result = dict(saved=True, after=dict(values=[[2, 3]], formulas=[[2, 3]]))
        self.assertEqual(self.agent.finish(job['id'], result)['state'], 'succeeded')
        self.assertEqual(Agent(self.root, [URL]).read(job['id'])['state'], 'succeeded')

    def test_concurrent_job_on_same_book_is_rejected(self):
        self.proposed()
        with self.assertRaises(Rejected):
            self.agent.propose(request() | dict(id='c313d6d7-b60b-48b8-b0d0-ed9efc85ea69'), lambda r: plan())

    def test_recovery_requires_native_read_of_exact_backup_and_prior_state(self):
        job = self.ready()
        with self.assertRaises(Rejected):
            self.agent.confirm_recovery(job['id'], dict(workbook=URL, restored=request()['before']))
        self.agent.claim(job['id'], request()['before'])
        self.agent.finish(job['id'], dict(saved=True, after=dict(values=[[2, 3]], formulas=[[2, 3]])))
        with self.assertRaises(Rejected):
            self.agent.confirm_recovery(job['id'], dict(workbook=URL, restored=request()['before']))
        proof = dict(workbook=(self.root / 'jobs' / job['id'] / 'before.xlsx').as_uri(), restored=request()['before'])
        self.assertTrue(self.agent.confirm_recovery(job['id'], proof)['recovery_verified'])


if __name__ == '__main__':
    unittest.main()
