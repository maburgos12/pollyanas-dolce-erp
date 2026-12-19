import json
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from scripts.local_excel_agent.server import make_server
from scripts.local_excel_agent.planner import parse_response
from test_core import URL, request, plan, xlsx


class PlannerTests(unittest.TestCase):
    def test_model_refusal_and_wrong_fields_are_explicit_and_never_plans(self):
        for content, message in [
            ({'error': 'información insuficiente'}, 'Qwen indicó que falta información'),
            ({'value': 3}, 'formato de propuesta incorrecto'),
            ({'error': 'información insuficiente', 'kind': 'values'}, 'formato de propuesta incorrecto'),
        ]:
            with self.subTest(content=content), self.assertRaisesRegex(ValueError, message):
                parse_response(dict(choices=[dict(message=dict(content=json.dumps(content)))]))

    def test_accepts_only_one_strict_json_object(self):
        good = dict(choices=[dict(message=dict(content=json.dumps(plan())))])
        self.assertEqual(parse_response(good), plan())
        for content in ['```json\n{}\n```', '{} trailing', '{"kind":1,"kind":2}', 'NaN']:
            with self.subTest(content=content), self.assertRaises(ValueError):
                parse_response(dict(choices=[dict(message=dict(content=content))]))


class HTTPTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.server = make_server(self.temp.name, [URL], 'test-secret', 0,
                                  planner=lambda r: plan(), pilot_url=URL)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base = f'http://127.0.0.1:{self.server.server_port}'
        self.origin = f'https://localhost:{self.server.server_port}'
        self.addCleanup(self.cleanup)

    def cleanup(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()
        self.temp.cleanup()

    def call(self, path, data, **headers):
        body = data if isinstance(data, bytes) else json.dumps(data).encode()
        req = Request(self.base + path, body, headers={
            'Authorization': 'Bearer test-secret', 'Origin': self.origin,
            'Host': f'localhost:{self.server.server_port}',
            'Content-Type': 'application/json', **headers})
        return json.load(urlopen(req, timeout=3))

    def test_denies_missing_token_bad_origin_and_dns_rebinding_host(self):
        for headers in [{'Authorization': ''}, {'Origin': 'https://evil.test'},
                        {'Host': f'evil.test:{self.server.server_port}'}]:
            with self.subTest(headers=headers), self.assertRaises(HTTPError) as error:
                self.call('/api/propose', request(), **headers)
            self.assertEqual(error.exception.code, 403)

    def test_backup_then_claim_and_finish(self):
        job = self.call('/api/propose', request())
        self.call('/api/backup/' + job['id'], xlsx(), **{'Content-Type': 'application/octet-stream'})
        self.call('/api/claim/' + job['id'], request()['before'])
        result = self.call('/api/finish/' + job['id'], dict(saved=True, after=dict(values=[[2, 3]], formulas=[[2, 3]])))
        self.assertEqual(result['state'], 'succeeded')
        with self.assertRaises(HTTPError):
            self.call('/api/claim/' + job['id'], request()['before'])

    def test_budget_claim_blocked_until_native_acceptance(self):
        self.server.pilot_url = 'file:///disposable.xlsx'
        job = self.call('/api/propose', request())
        self.call('/api/backup/' + job['id'], xlsx(), **{'Content-Type': 'application/octet-stream'})
        with self.assertRaises(HTTPError):
            self.call('/api/claim/' + job['id'], request()['before'])

    def test_limits_and_unknown_routes(self):
        for path, body in [('/api/propose', b'{' ), ('/api/unknown', b'{}'),
                           ('/api/propose', b' ' * 32769)]:
            with self.subTest(path=path), self.assertRaises(HTTPError):
                self.call(path, body)

    def test_office_host_query_loads_static_panel_without_widening_routes(self):
        headers = {'Host': f'localhost:{self.server.server_port}'}
        req = Request(self.base + '/taskpane.html?_host_Info=Excel%24Mac%2416.0', headers=headers)
        with urlopen(req, timeout=3) as response:
            self.assertEqual(response.status, 200)
            self.assertIn(b'taskpane.js', response.read())
        for path in ['/unknown?_host_Info=Excel', '/../config.json?_host_Info=Excel']:
            with self.subTest(path=path), self.assertRaises(HTTPError) as error:
                urlopen(Request(self.base + path, headers=headers), timeout=3)
            self.assertEqual(error.exception.code, 404)


if __name__ == '__main__':
    unittest.main()
