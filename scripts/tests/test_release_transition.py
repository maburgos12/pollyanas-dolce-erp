"""Synthetic Git/API plus real private ledgers, legacy receiver and native publisher."""
import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

SOURCE = Path(__file__).resolve().parents[2] / 'ops/erp-telegram-release'
if str(SOURCE) not in sys.path:
    sys.path.insert(0, str(SOURCE))
import erp_telegram_release as c
import erp_release_resolution as r
import erp_release_transition as t

P, G, H, M, TREE = [v * 40 for v in 'abcde']
ANCHOR = '1' * 24


class TransitionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.ledger = c.Ledger(Path(self.temp.name).resolve() / 'ledger')
        self.anchor = dict(repo=c.REPO, pr=1882, head_sha='f'*40, base_sha='9'*40,
                           production_sha='9'*40, nonce=ANCHOR, expires=1, message_id=1,
                           chat_id=7, state='published', decision='approved', decision_at=1,
                           release_sha=P, notification_id=None)
        self.ledger.write(self.anchor)
        self.main = G; self.production = P; self.calls = []; self.sent = []
        self.protection = {'required_status_checks': {'strict': True, 'checks':
                           [{'context': 'test', 'app_id': 15368}]}, 'enforce_admins': {'enabled': True}}
        self.delta = {p: {'before': hashlib.sha256(('before:'+p).encode()).hexdigest(),
                          'after': hashlib.sha256(('after:'+p).encode()).hexdigest()}
                      for p in t.CI_PATHS}
        self.evidence = {'schema': 1, 'pr': 1886, 'head': H, 'runtime': P, 'git_base': G,
                         'anchor_nonce': ANCHOR, 'anchor_binding': r.binding(self.anchor),
                         'delta': self.delta,
                         'authorization': {'reference': 'SYNTHETIC operator authority',
                                           'source_sha256': '7'*64}}
        self.patch_git = patch.object(t, 'git', side_effect=self.git)
        self.patch_git.start(); self.addCleanup(self.patch_git.stop)
        self.window = patch.object(c, 'approval_window', return_value=(True, '2026-12-07'))
        self.window.start(); self.addCleanup(self.window.stop)
        self.config = {'token': 'SYNTHETIC-secret', 'chat_id': 7}
        self.transition = self.make()

    def make(self, evidence=None, certificate=None):
        e = evidence or self.evidence
        return t.GitBaseTransition(e, hashlib.sha256(r.encoded(e)).hexdigest(), self.api,
                                   self.ledger, lambda: self.production, certificate)

    def git(self, *args):
        if args == ('rev-parse', 'HEAD'): return P.encode()
        if args == ('status', '--porcelain'): return b''
        if args == ('merge-base', P, G): return P.encode()
        if args == ('diff', '--name-only', P, G): return ('\n'.join(sorted(t.CI_PATHS))).encode()
        if args[0] == 'ls-tree': return ('100644 blob '+('1'*40)+'\t'+args[-1]).encode()
        if args[0] == 'show':
            rev, path = args[1].split(':', 1)
            return (('before:' if rev == P else 'after:') + path).encode()
        raise AssertionError(args)

    def api(self, method, endpoint, data=None):
        self.calls.append((method, endpoint, data))
        if endpoint.endswith('/branches/main/protection'): return self.protection
        if endpoint.endswith('/git/ref/heads/main'): return {'object': {'sha': self.main}}
        if endpoint.endswith('/pulls/1886'):
            return {'state': 'open', 'merged': False, 'draft': False, 'node_id': 'node',
                    'head': {'sha': H, 'repo': {'full_name': c.REPO}},
                    'base': {'sha': G, 'ref': 'main', 'repo': {'full_name': c.REPO}}}
        if '/compare/' in endpoint:
            older, newer = endpoint.split('/compare/')[1].split('...')
            return {'status': 'identical' if older == newer else 'ahead', 'behind_by': 0, 'ahead_by': 0 if older == newer else 1,
                    'base_commit': {'sha': older}, 'merge_base_commit': {'sha': older}}
        if '/check-runs?' in endpoint:
            return {'total_count': 1, 'check_runs': [{'name': 'test', 'head_sha': H,
                    'app': {'slug': 'github-actions'}, 'status': 'completed', 'conclusion': 'success'}]}
        if '/statuses?' in endpoint: return []
        if endpoint.endswith('/comments'): return {'id': 10}
        if endpoint.endswith('/merge'):
            self.main = M; return {'merged': True, 'sha': M}
        if endpoint.endswith('/git/commits/'+M):
            return {'parents': [{'sha': G}, {'sha': H}], 'tree': {'sha': TREE}}
        if endpoint.endswith('/git/commits/'+H): return {'tree': {'sha': TREE}}
        raise AssertionError(endpoint)

    def telegram(self, config, method, data):
        self.sent.append((method, data))
        return {'message_id': 50, 'chat': {'id': 7, 'type': 'private'}}

    def request(self):
        return c._request_release(1886, self.api, self.ledger, self.config, self.telegram,
                                  lambda: self.production, H, git_transition=self.transition)

    def legacy_module(self, filename, name):
        # Byte-exact pre-change canonical source; no candidate transition dependency.
        raw = subprocess.check_output(['git', '-C', str(SOURCE.parents[1]), 'show',
                                       'dfd25c530159f7f39f7eb4964bbac597a6b8e5eb:ops/erp-telegram-release/'+filename])
        filename = Path(self.temp.name)/filename; filename.write_bytes(raw)
        spec = importlib.util.spec_from_file_location(name, filename)
        old = importlib.util.module_from_spec(spec); spec.loader.exec_module(old)
        return old

    def approve_legacy(self, row):
        old = self.legacy_module('erp_telegram_release.py', 'legacy_receiver')
        self.assertEqual(hashlib.sha256(Path(old.__file__).read_bytes()).hexdigest(),
                         'c538952b5fdc6a98210b9def2afa46607c3bba2e56c220cb351a89425b4bb465')
        query = {'id': 'synthetic', 'data': old.signed(self.config, row, 'a'),
                 'from': {'id': 7}, 'message': {'message_id': row['message_id'],
                                              'chat': {'id': 7, 'type': 'private'}}}
        # The installed handle constructs releases under state/releases.
        with patch.object(old, 'Ledger', return_value=old.Ledger(self.ledger.directory)):
            old.handle(query, self.config, self.temp.name, self.telegram)
        return self.ledger.read(row['nonce'])

    def test_legacy_handler_and_native_publisher_use_distinct_honest_bases(self):
        row = self.request()
        self.assertEqual(row['base_sha'], P); self.assertEqual(row['production_sha'], P)
        text = self.sent[0][1]['text']; self.assertIn('Base Git: '+G, text)
        self.assertIn('Base y producción: '+P, text)
        row = self.approve_legacy(row); self.assertEqual(row['state'], 'approved')
        deployed = Mock()
        result = c.publish(row['nonce'], self.api, self.ledger, deployed,
                           lambda: self.production, git_transition=self.transition)
        self.assertEqual(result['state'], 'published')
        deployed.assert_called_once_with(M, P)
        self.assertEqual(self.main, M)
        self.assertEqual(sum(method == 'PUT' for method, _, _ in self.calls), 1)

    def test_real_supervisor_preservation_and_terminal_publish_composition(self):
        from scripts.tests.test_release_supervisor import Fake
        import erp_release_supervisor as supervisor
        row = self.approve_legacy(self.request())
        adapter = Fake(); adapter.pins['base'] = P
        adapter.receipt['release'] = M
        instance = supervisor.Supervisor(adapter, Path(self.temp.name).resolve()/'attempt')
        try:
            instance.preflight(row)
            result = c.publish(row['nonce'], self.api, self.ledger, instance,
                               lambda: self.production, git_transition=self.transition)
            self.assertEqual(result['state'], 'published')
            self.assertEqual(instance.state, 'RUNTIME_VERIFIED')
            self.assertLess(adapter.calls.index('stop'), adapter.calls.index('official'))
            states = [json.loads(p.read_text())['state'] for p in sorted((Path(self.temp.name).resolve()/'attempt').iterdir())]
            self.assertIn('PRESERVED', states); self.assertEqual(states[-1], 'RUNTIME_VERIFIED')
        finally:
            instance.close()

    def test_lost_preservation_keeps_uncertain_and_never_official(self):
        from scripts.tests.test_release_supervisor import Fake
        import erp_release_supervisor as supervisor
        row = self.approve_legacy(self.request()); adapter = Fake(); adapter.pins['base'] = P
        adapter.fail = 'stop'
        instance = supervisor.Supervisor(adapter, Path(self.temp.name).resolve()/'attempt-hold')
        try:
            instance.preflight(row)
            result = c.publish(row['nonce'], self.api, self.ledger, instance,
                               lambda: self.production, git_transition=self.transition)
            self.assertEqual(result['state'], 'uncertain')
            self.assertNotIn('official', adapter.calls)
            self.assertEqual(result['release_sha'], M)
        finally:
            instance.close()

    def historical_certificate(self, historical):
        receipt = {'verified': True, 'release': P, 'environment': 'SYNTHETIC'}
        cert = {'schema': 1, 'nonce': historical['nonce'],
                'binding_sha256': r.binding(historical), 'outcome': 'no_merge_verified',
                'current_nonce': ANCHOR, 'current_release': P, 'runtime_receipt': receipt,
                'runtime_receipt_sha256': hashlib.sha256(r.encoded(receipt)).hexdigest(),
                'epoch': 1}
        directory = self.ledger.directory/'supervision/resolutions'
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        directory.parent.chmod(0o700); directory.chmod(0o700)
        filename = directory/(historical['nonce']+'.json')
        filename.write_bytes(r.encoded(cert)); filename.chmod(0o600)
        return filename

    def test_historical_resolution_retains_all_original_certificates(self):
        old = dict(self.anchor, nonce='2'*24, state='uncertain', release_sha=None)
        self.ledger.write(old)
        cert_path = self.historical_certificate(old); cert_before = cert_path.read_bytes()
        active = self.request(); before = self.ledger.path(old['nonce']).read_bytes()
        with patch.object(c, 'production_sha', return_value=P):
            self.assertFalse(r.resolved(old, self.api, self.ledger))
            self.assertTrue(r.resolved(old, self.api, self.ledger,
                                      git_transition=self.transition, active_row=active))
            self.main = H
            self.assertFalse(r.resolved(old, self.api, self.ledger,
                                       git_transition=self.transition, active_row=active))
        self.assertEqual(self.ledger.path(old['nonce']).read_bytes(), before)
        self.assertEqual(cert_path.read_bytes(), cert_before)

    def test_prepare_objects_uses_git_base_without_changing_runtime_binding(self):
        import erp_release_worker as worker
        row = self.request(); calls = []
        def bounded(args, **kwargs):
            calls.append(args)
            return 'git@github.com:'+c.REPO+'.git' if args[-2:] == ['get-url', 'origin'] else ''
        with patch.object(worker, 'bounded', side_effect=bounded):
            worker.prepare_objects(self.api, row, c.APP, git_transition=self.transition)
        self.assertIn(H, calls[-1]); self.assertNotIn('pull', str(calls))
        self.assertEqual(row['base_sha'], P)

    def test_installed_contract_after_published_and_next_normal_request(self):
        row = self.approve_legacy(self.request())
        result = c.publish(row['nonce'], self.api, self.ledger, Mock(),
                           lambda: self.production, git_transition=self.transition)
        self.assertEqual(result['state'], 'published')
        old = self.legacy_module('erp_telegram_release.py', 'legacy_after')
        legacy_resolution = self.legacy_module('erp_release_resolution.py', 'legacy_resolution_after')
        legacy_resolution.canonical = old
        self.assertEqual(legacy_resolution.current_publication(row['nonce'], self.ledger)['release_sha'], M)
        historical = dict(self.anchor, nonce='2'*24, state='uncertain', release_sha=None)
        self.ledger.write(historical)
        cert_path = self.historical_certificate(historical); cert_before = cert_path.read_bytes()
        with patch.object(old, 'production_sha', return_value=M):
            self.assertTrue(legacy_resolution.resolved(historical, self.api, self.ledger))
        self.assertEqual(cert_path.read_bytes(), cert_before)
        old_publish = Mock()
        # No automatic repeat for the already-published transitional row.
        with patch.object(old, 'process_scheduled'), patch.object(old, 'notify_result'):
            old.worker(self.api, self.ledger, self.config, self.telegram,
                       discover=lambda *a: None, publisher=old_publish)
        old_publish.assert_not_called()
        def next_api(method, endpoint, data=None):
            if endpoint.endswith('/pulls/1887'):
                return {'state': 'open', 'merged': False, 'draft': False,
                        'head': {'sha': '6'*40, 'repo': {'full_name': c.REPO}},
                        'base': {'sha': M, 'ref': 'main', 'repo': {'full_name': c.REPO}}}
            if '/check-runs?' in endpoint:
                return {'total_count': 1, 'check_runs': [{'name': 'test', 'head_sha': '6'*40,
                        'app': {'slug': 'github-actions'}, 'status': 'completed', 'conclusion': 'success'}]}
            return self.api(method, endpoint, data)
        with patch.object(old, 'approval_window', return_value=(True, '2026-12-08')):
            next_row = old._request_release(1887, next_api, self.ledger, self.config,
                                             self.telegram, lambda: M, '6'*40)
        self.assertEqual(next_row['base_sha'], M)
        self.assertEqual(next_row['production_sha'], M)

    def test_normal_request_still_rejects_base_mismatch_no_certificate(self):
        with self.assertRaisesRegex(ValueError, 'production_not_at_base'):
            c._request_release(1886, self.api, self.ledger, self.config, self.telegram,
                               lambda: P, H)
        self.assertEqual(self.sent, [])

    def test_outside_window_creates_neither_request_nor_executable_intent(self):
        with patch.object(c, 'approval_window', return_value=(False, '2026-12-08')):
            with self.assertRaisesRegex(ValueError, 'outside_approval_hours'):
                c.request_release(1886, self.api, self.ledger, self.config, self.telegram,
                                  lambda: P, H, git_transition=self.transition)
        self.assertEqual(self.sent, [])
        self.assertFalse((self.ledger.directory/'scheduled').exists())
        self.assertEqual(len(list(self.ledger.directory.glob('*.json'))), 1)

    def test_certificate_cas_and_binding_reject_tampering_before_claim(self):
        row = self.approve_legacy(self.request())
        path = self.ledger.directory/'supervision/resolutions'/('git-base-'+row['nonce']+'.json')
        path.write_bytes(path.read_bytes()+b' ')
        with self.assertRaisesRegex(ValueError, 'certificate_changed'):
            c.publish(row['nonce'], self.api, self.ledger, Mock(), lambda: P,
                      git_transition=self.transition)
        self.assertEqual(self.ledger.read(row['nonce'])['state'], 'approved')
        self.assertFalse(any(method == 'PUT' for method, _, _ in self.calls))

    def test_wrong_row_and_other_nonce_rejected(self):
        row = self.request()
        for key, value in [('head_sha', '8'*40), ('pr', 9), ('base_sha', G), ('nonce', '8'*24)]:
            changed = dict(row, **{key: value})
            with self.subTest(key=key), self.assertRaises((ValueError, FileNotFoundError)):
                self.transition.validate_row(changed)

    def test_live_main_runtime_or_anchor_change_rejects(self):
        row = self.request()
        self.main = H
        with self.assertRaisesRegex(ValueError, 'main_changed'): self.transition.validate_row(row)
        self.main = G; self.production = G
        with self.assertRaisesRegex(ValueError, 'runtime_changed'): self.transition.validate_row(row)
        self.production = P; anchor = dict(self.anchor, release_sha=G); self.ledger.write(anchor)
        with self.assertRaisesRegex(ValueError, 'anchor_changed'): self.transition.validate_row(row)

    def test_source_mutation_extra_app_path_and_nonancestor_rejected(self):
        row = self.request(); original = self.git
        for target, replacement in [('show', b'mutated'), ('diff', b'rentabilidad/models.py'),
                                    ('merge-base', G.encode())]:
            def changed(*args): return replacement if args[0] == target else original(*args)
            with self.subTest(target=target), patch.object(t, 'git', side_effect=changed):
                with self.assertRaises(ValueError): self.transition.validate_row(row)

    def test_nonregular_git_source_and_boolean_schema_rejected(self):
        row = self.request(); original = self.git
        def symlink(*args):
            return ('120000 blob '+('1'*40)+'\t'+args[-1]).encode() if args[0] == 'ls-tree' else original(*args)
        with patch.object(t, 'git', side_effect=symlink):
            with self.assertRaisesRegex(ValueError, 'regular_source_required'):
                self.transition.validate_row(row)
        wrong = dict(self.evidence, schema=True)
        with self.assertRaisesRegex(ValueError, 'transition_schema'):
            self.make(wrong).validate_evidence()

    def test_request_public_flow_and_context_cannot_change(self):
        row = c.request_release(1886, self.api, self.ledger, self.config, self.telegram,
                                lambda: P, H, git_transition=self.transition)
        self.assertEqual(row['state'], 'pending')
        wrong_api = lambda *args: self.api(*args)
        with self.assertRaisesRegex(ValueError, 'context_changed'):
            t.checked(self.transition, row, wrong_api, self.ledger)
        other = c.Ledger(Path(self.temp.name).resolve()/'other')
        with self.assertRaisesRegex(ValueError, 'context_changed'):
            t.checked(self.transition, row, self.api, other)

    def test_failed_source_or_main_guard_never_sends_or_creates_ledger_row(self):
        self.main = H
        with self.assertRaisesRegex(ValueError, 'main_changed'): self.request()
        self.assertEqual(self.sent, [])
        self.assertEqual(len(list(self.ledger.directory.glob('*.json'))), 1)

    def test_added_ci_file_has_no_fabricated_prior_hash(self):
        original = self.git
        added = 'scripts/migration_test_executor.py'
        evidence = copy.deepcopy(self.evidence); evidence['delta'][added]['before'] = None
        def git(*args):
            if args == ('ls-tree', P, '--', added): return b''
            return original(*args)
        with patch.object(t, 'git', side_effect=git):
            self.assertEqual(self.make(evidence).validate_evidence(), G)
            with self.assertRaisesRegex(ValueError, 'source_changed'):
                self.transition.validate_evidence()

    def test_expiry_missing_certificate_and_wrong_evidence_digest_rejected(self):
        row = self.request()
        with patch.object(t.time, 'time', return_value=row['expires']):
            with self.assertRaisesRegex(ValueError, 'expired'): self.transition.validate_row(row)
        loaded = self.make(certificate='0'*64)
        with self.assertRaisesRegex(ValueError, 'certificate_changed'): loaded.validate_row(row)
        with self.assertRaisesRegex(ValueError, 'evidence_sha'):
            t.GitBaseTransition(self.evidence, '0'*64, self.api, self.ledger)

    def test_certificate_private_durable_and_no_fictitious_publication(self):
        row = self.request(); before = self.ledger.path(ANCHOR).read_bytes()
        path = self.ledger.directory/'supervision/resolutions'/('git-base-'+row['nonce']+'.json')
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(path.parent.stat().st_mode & 0o777, 0o700)
        self.assertEqual(self.ledger.path(ANCHOR).read_bytes(), before)
        self.assertFalse(any(self.ledger.read(p.stem)['release_sha'] == G
                             for p in self.ledger.directory.glob('*.json')))
        self.assertEqual(self.transition.validate_row(row), G)
        with self.assertRaises(FileExistsError): self.transition.prepare(row)


class HoursExceptionTests(unittest.TestCase):
    """Clock controlled only in tests; no operational clock/window override."""
    make=TransitionTests.make
    git=TransitionTests.git
    api=TransitionTests.api
    telegram=TransitionTests.telegram
    request=TransitionTests.request
    legacy_module=TransitionTests.legacy_module
    approve_legacy=TransitionTests.approve_legacy
    def setUp(self):
        values=dict(P='7bd05e19f5167e4b4231964a280d39204f0bd30c',G='dfd25c530159f7f39f7eb4964bbac597a6b8e5eb',H='b03400c6800bfc2f28c695fc6dfae8d40ee89399')
        revisions=patch.multiple(sys.modules[__name__],**values);revisions.start();self.addCleanup(revisions.stop)
        TransitionTests.setUp(self)
        self.window.stop()
        self.now=1796701038
        clock=patch.object(c,'approval_time',side_effect=lambda:self.now);clock.start();self.addCleanup(clock.stop)
        wall=patch.object(c.time,'time',side_effect=lambda:self.now);wall.start();self.addCleanup(wall.stop)
        self.evidence['hours_exception']={'local_date':'2026-12-07','source_sha256':'62036da381c2e0764c425105c43190b49a2bfbd9c0b651cd1798bfab28f9c476','reference':'01a24dd6-b53c-7bf3-80b9-04b440092746/01a253ba-2aa9-7570-a885-7c02439d1a82'}
        self.transition=self.make()

    def test_exact_one_off_request_uses_real_date_caps_expiry_and_legacy_receiver(self):
        self.assertFalse(c.approval_window()[0])
        row=c.request_release(1886,self.api,self.ledger,self.config,self.telegram,lambda:self.production,H,git_transition=self.transition)
        self.assertEqual(row['state'],'pending');self.assertLessEqual(row['expires'],1796713200)
        self.assertIn('Excepción horaria',self.sent[0][1]['text'])
        approved=self.approve_legacy(row);self.assertEqual(approved['decision'],'approved')
        self.assertFalse((self.ledger.directory/'scheduled').exists())
        result=c.publish(row['nonce'],self.api,self.ledger,Mock(),lambda:self.production,git_transition=self.transition)
        self.assertEqual(result['state'],'published')

    def test_fixture_does_not_depend_on_host_calendar(self):
        for host_epoch in [1577836800,1893456000]:
            code=("import time,unittest;time.time=lambda:"+str(host_epoch)+";"
                  "from scripts.tests.test_release_transition import HoursExceptionTests;"
                  "s=unittest.TestSuite([HoursExceptionTests('test_exact_one_off_request_uses_real_date_caps_expiry_and_legacy_receiver')]);"
                  "r=unittest.TextTestRunner().run(s);raise SystemExit(not r.wasSuccessful())")
            result=subprocess.run([sys.executable,'-c',code],cwd=SOURCE.parents[1],capture_output=True,text=True,timeout=15)
            self.assertEqual(result.returncode,0,result.stderr)

    def test_no_authority_or_wrong_release_date_source_never_sends(self):
        for field,value in [('pr',1885),('head','f'*40),('runtime','f'*40),('git_base','f'*40)]:
            e=copy.deepcopy(self.evidence);e[field]=value
            with self.subTest(field=field),self.assertRaises(ValueError):self.make(e).request_window()
        for field,value in [('source_sha256','0'*64),('local_date','2026-12-08'),('reference','OTHER')]:
            e=copy.deepcopy(self.evidence);e['hours_exception'][field]=value
            with self.subTest(field=field),self.assertRaises(ValueError):self.make(e).request_window()
        e=copy.deepcopy(self.evidence);del e['hours_exception'];self.assertFalse(self.make(e).request_window()[0])
        self.now=1796713200
        with self.assertRaises(ValueError):self.transition.request_window()
        self.assertEqual(self.sent,[])

    def test_second_nonce_cannot_reuse_single_use_authority_even_after_blocked_send(self):
        row=self.request();row['state']='blocked';self.ledger.write(row)
        with self.assertRaises(FileExistsError):self.request()
        self.assertEqual(len(self.sent),1)
        claim=self.ledger.directory/'supervision/resolutions'/('hours-'+self.evidence['hours_exception']['source_sha256']+'.json')
        self.assertEqual(json.loads(claim.read_text())['row']['nonce'],row['nonce'])
        self.assertEqual(claim.stat().st_mode&0o777,0o600)

    def test_day_expiry_after_prepare_or_before_merge_keeps_uncertain_no_put(self):
        row=self.approve_legacy(self.request());self.now=1796713200
        result=c.publish(row['nonce'],self.api,self.ledger,Mock(),lambda:self.production,git_transition=self.transition)
        self.assertEqual(result['state'],'blocked');self.assertFalse(any(m=='PUT' for m,_,_ in self.calls))

    def test_midnight_during_merge_checks_retains_uncertain_without_put(self):
        row=self.approve_legacy(self.request())
        original=self.api
        def crossing(method,endpoint,data=None):
            if endpoint.endswith('/pulls/1886') and self.ledger.read(row['nonce'])['state']=='executing':self.now=1796713200
            return original(method,endpoint,data)
        self.transition.api=crossing
        result=c.publish(row['nonce'],crossing,self.ledger,Mock(),lambda:self.production,git_transition=self.transition)
        self.assertEqual(result['state'],'uncertain');self.assertFalse(any(m=='PUT' for m,_,_ in self.calls))

    def test_missing_partial_or_changed_claim_never_authorizes_second_nonce(self):
        row=self.request()
        claim=self.ledger.directory/'supervision/resolutions'/('hours-'+self.evidence['hours_exception']['source_sha256']+'.json')
        for raw in [b'',b'{}']:
            claim.write_bytes(raw)
            with self.assertRaises(ValueError):self.transition.validate_row(row)
        self.assertEqual(len(self.sent),1)

    def test_midnight_between_prepare_and_send_keeps_no_decision_or_message(self):
        window=self.transition.request_window;calls=[]
        def crossing(now=None):
            calls.append(1)
            if len(calls)==2:self.now=1796713200
            return window(now)
        with patch.object(self.transition,'request_window',side_effect=crossing):
            with self.assertRaisesRegex(ValueError,'hours_exception_date'):self.request()
        rows=[self.ledger.read(p.stem) for p in self.ledger.directory.glob('*.json') if p.stem!=ANCHOR]
        self.assertEqual(len(rows),1);self.assertIsNone(rows[0]['decision']);self.assertIsNone(rows[0]['message_id'])
        self.assertEqual(self.sent,[])

    def test_send_failure_keeps_single_use_claim_and_notifying_history(self):
        with patch.object(self,'telegram',side_effect=RuntimeError('SYNTHETIC transport failure')):
            with self.assertRaises(RuntimeError):self.request()
        rows=[self.ledger.read(p.stem) for p in self.ledger.directory.glob('*.json') if p.stem!=ANCHOR]
        self.assertEqual(len(rows),1);self.assertEqual(rows[0]['state'],'notifying');self.assertIsNone(rows[0]['decision'])
        self.assertEqual(len(list((self.ledger.directory/'supervision/resolutions').glob('hours-*.json'))),1)
        with self.assertRaisesRegex(ValueError,'existing_request_requires_resolution'):self.request()

class HoursOnlyReleaseTests(unittest.TestCase):
    """Normal Git/runtime base; synthetic API, real receiver and durable claims."""
    telegram = TransitionTests.telegram
    legacy_module = TransitionTests.legacy_module
    approve_legacy = TransitionTests.approve_legacy
    git = TransitionTests.git

    def setUp(self):
        HoursExceptionTests.setUp(self)
        values = dict(P='a57811c03ef98d87b73fb202d4306e7e7cdfefdc',
                      G='a57811c03ef98d87b73fb202d4306e7e7cdfefdc',
                      H='f05916ed9ce4cc1df18bee7d2d20edf640f3d30a')
        revisions = patch.multiple(sys.modules[__name__], **values)
        revisions.start(); self.addCleanup(revisions.stop)
        self.main = self.production = P
        self.evidence = {'schema': 1, 'pr': 1888, 'head': H, 'runtime': P, 'git_base': G,
            'hours_exception': {'local_date': '2026-12-07',
                'source_sha256': 'd951f5617982202f565f5d13da0b2b094c8f4acc5de9bdd9c7aeb28db48122df',
                'reference': '01a24dd6-b53c-7bf3-80b9-04b440092746/01a2542a-6bce-7213-af5c-0d54bb95c8c2'}}
        self.transition = self.make()

    def make(self, evidence=None, certificate=None):
        e = self.evidence if evidence is None else evidence
        return t.HoursOnlyRelease(e, hashlib.sha256(r.encoded(e)).hexdigest(),
                                  self.api, self.ledger, lambda: self.production, certificate)

    def api(self, method, endpoint, data=None):
        return TransitionTests.api(self, method, endpoint.replace('/pulls/1888', '/pulls/1886'), data)

    def request(self):
        return c.request_release(1888, self.api, self.ledger, self.config, self.telegram,
                                 lambda: self.production, H, git_transition=self.transition)

    def test_normal_base_legacy_decision_native_supervisor_to_terminal(self):
        from scripts.tests.test_release_supervisor import Fake
        import erp_release_supervisor as supervisor
        row = self.request()
        text = self.sent[0][1]['text']
        self.assertNotIn('Transición CI', text)
        self.assertIn('Excepción horaria', text)
        self.assertEqual(row['base_sha'], row['production_sha'])
        self.assertEqual(row['expires'], 1796713200)
        row = self.approve_legacy(row)
        host = Fake(); host.pins['base'] = P; host.receipt['release'] = M
        native = supervisor.Supervisor(host, Path(self.temp.name).resolve()/'native')
        self.addCleanup(native.close)
        native.preflight(row)
        result = c.publish(row['nonce'], self.api, self.ledger,
            native,
            lambda: self.production, git_transition=self.transition)
        self.assertEqual(result['state'], 'published')
        paths = self.ledger.directory/'supervision/resolutions'
        self.assertTrue((paths/('hours-release-'+row['nonce']+'.json')).exists())
        self.assertFalse(list(paths.glob('git-base-*')))

    def test_scope_source_day_and_schema_fail_closed(self):
        cases = [('pr',1886), ('head','f'*40), ('runtime','f'*40), ('git_base','f'*40)]
        for key, value in cases:
            e = copy.deepcopy(self.evidence); e[key] = value
            with self.subTest(key=key), self.assertRaises(ValueError): self.make(e).validate_evidence()
        for key, value in [('source_sha256','62036'+'0'*59), ('reference','OTHER'), ('local_date','2026-12-08')]:
            e = copy.deepcopy(self.evidence); e['hours_exception'][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError): self.make(e).validate_evidence()
        for e in [{k:v for k,v in self.evidence.items() if k!='hours_exception'},
                  dict(self.evidence, delta={})]:
            with self.assertRaises(ValueError): self.make(e).validate_evidence()
        self.now = 1796713200
        with self.assertRaises(ValueError): self.request()
        self.assertEqual(self.sent, [])

    def test_replay_and_partial_claim_stay_blocked(self):
        row = self.request(); row['state']='blocked'; self.ledger.write(row)
        with self.assertRaises(FileExistsError): self.request()
        claim = self.ledger.directory/'supervision/resolutions'/('hours-'+self.evidence['hours_exception']['source_sha256']+'.json')
        claim.write_bytes(b'')
        with self.assertRaises(ValueError): self.transition.validate_row(row)
        with self.assertRaises(FileExistsError): self.request()
        self.assertEqual(len(self.sent),1)

    def test_live_base_or_checkout_changes_prevent_send(self):
        self.main = H
        with self.assertRaises(ValueError): self.request()
        self.main = P; self.production = H
        with self.assertRaises(ValueError): self.request()
        self.production = P
        with patch.object(t,'git',return_value=b'dirty'):
            with self.assertRaises(ValueError): self.request()
        self.assertEqual(self.sent,[])

    def test_expiry_before_publish_is_native_blocked_no_merge(self):
        row = self.approve_legacy(self.request()); self.now = 1796713200
        deploy = Mock()
        result = c.publish(row['nonce'],self.api,self.ledger,deploy,lambda:self.production,git_transition=self.transition)
        self.assertEqual(result['state'],'blocked'); deploy.assert_not_called()
        self.assertFalse(any(method=='PUT' for method,_,_ in self.calls))

    def test_midnight_between_send_and_merge_never_puts(self):
        row = self.approve_legacy(self.request())
        original = self.api
        def crossing(method, endpoint, data=None):
            if endpoint.endswith('/pulls/1888') and self.ledger.read(row['nonce'])['state']=='executing':
                self.now = 1796713200
            return original(method, endpoint, data)
        self.transition.api = crossing
        result = c.publish(row['nonce'],crossing,self.ledger,Mock(),lambda:self.production,git_transition=self.transition)
        self.assertEqual(result['state'],'uncertain')
        self.assertFalse(any(method=='PUT' for method,_,_ in self.calls))

    def test_missing_or_wrong_certificate_and_context_reject(self):
        row = self.request()
        with self.assertRaisesRegex(ValueError,'certificate_changed'):
            self.make(certificate='0'*64).validate_row(row)
        with self.assertRaisesRegex(ValueError,'context_changed'):
            t.checked(self.transition,row,Mock(),self.ledger)
        path = self.ledger.directory/'supervision/resolutions'/('hours-release-'+row['nonce']+'.json')
        path.unlink()
        with self.assertRaises(FileNotFoundError): self.transition.validate_row(row)

    def test_normal_window_still_requires_schedule_without_proof(self):
        self.assertFalse(c.approval_window()[0])
        row = c.request_release(1888,self.api,self.ledger,self.config,self.telegram,lambda:self.production,H)
        self.assertEqual(row['state'],'deferred')
        self.assertEqual(self.sent,[])


class Yesenia1895Tests(unittest.TestCase):
    """Authentic eight-path Git bytes; synthetic API/runtime/Telegram and test clock."""
    legacy_module = TransitionTests.legacy_module
    approve_legacy = TransitionTests.approve_legacy
    telegram = TransitionTests.telegram
    historical_certificate = TransitionTests.historical_certificate
    test_receiver_and_publisher = TransitionTests.test_legacy_handler_and_native_publisher_use_distinct_honest_bases
    test_supervisor_all_preservation = TransitionTests.test_real_supervisor_preservation_and_terminal_publish_composition
    test_lost_preservation_keeps_hold = TransitionTests.test_lost_preservation_keeps_uncertain_and_never_official
    test_installed_receiver_postrelease_and_next_request = TransitionTests.test_installed_contract_after_published_and_next_normal_request
    test_historical_certificates_preserved = TransitionTests.test_historical_resolution_retains_all_original_certificates
    test_prepare_objects = TransitionTests.test_prepare_objects_uses_git_base_without_changing_runtime_binding

    def setUp(self):
        revisions = patch.multiple(sys.modules[__name__],
            P='3eca4fc842b7d909b33647226c75c314d710b637',
            G='689d7d8b6c39e5633d749f884159eafbbce574a8',
            H='2a5ebcc3c4d14b3732cdd00b97cf81dbdf728809')
        revisions.start(); self.addCleanup(revisions.stop)
        TransitionTests.setUp(self)
        self.window.stop()
        from datetime import datetime
        self.now = int(datetime.fromisoformat('2026-12-08T21:00:00-07:00').timestamp())
        wall = patch.object(c.time, 'time', side_effect=lambda: self.now)
        wall.start(); self.addCleanup(wall.stop)
        clock = patch.object(c, 'approval_time', side_effect=lambda: self.now)
        clock.start(); self.addCleanup(clock.stop)
        _, authority = self.transition.hours_scope()
        self.evidence.update(pr=1895, hours_exception=authority,
            authorization={'reference':'01a24dd6-b53c-7bf3-80b9-04b440092746/01a25910-4eed-7c73-b520-f4352329cbe3','source_sha256':'ca747cde1d7fc9c2204e7711850fa91673dd7979cc5f6b939db53bfe3d75f637'},
            delta={path: {'before': t.source_hash(P,path), 'after': t.source_hash(G,path)}
                   for path in t.YESENIA_PATHS})
        self.transition = self.make()

    def git(self, *args):
        if args == ('rev-parse','HEAD'): return P.encode()
        if args == ('status','--porcelain'): return b''
        return subprocess.check_output(['git','-C',str(SOURCE.parents[1]),*args])

    def api(self, method, endpoint, data=None):
        return TransitionTests.api(self, method, endpoint.replace('/pulls/1895','/pulls/1886'), data)

    def make(self, evidence=None, certificate=None):
        e = self.evidence if evidence is None else evidence
        return t.Yesenia1895Transition(e,hashlib.sha256(r.encoded(e)).hexdigest(),
            self.api,self.ledger,lambda:self.production,certificate)

    def request(self):
        return c.request_release(1895,self.api,self.ledger,self.config,self.telegram,
            lambda:self.production,H,git_transition=self.transition)

    def test_exact_scope_real_git_bytes_and_midnight_cap(self):
        self.assertFalse(c.approval_window()[0])
        self.assertEqual(set(self.evidence['delta']),t.YESENIA_PATHS)
        row=self.request(); self.assertEqual(row['pr'],1895)
        self.assertEqual(row['expires'],1796799600)
        self.assertIn('Base Git: '+G,self.sent[0][1]['text'])
        self.assertIn('Base y producción: '+P,self.sent[0][1]['text'])
        self.assertEqual(row['base_sha'],P)

    def test_other_scope_authority_day_hash_and_extra_paths_reject(self):
        for key,value in [('pr',1894),('head','0'*40),('runtime','1'*40),('git_base','2'*40),('git_base','07e48a0a176751131cb52833c1b04badec19a065'),('head','dd4cbf85518f19072c748293410d89263467bf18')]:
            e=copy.deepcopy(self.evidence);e[key]=value
            with self.subTest(key=key),self.assertRaises(ValueError):self.make(e).validate_evidence()
        for key,value in [('source_sha256','0'*64),('reference','OTHER'),('local_date','2026-12-09')]:
            e=copy.deepcopy(self.evidence);e['hours_exception'][key]=value
            with self.subTest(authority=key),self.assertRaises(ValueError):self.make(e).validate_evidence()
        for kind in ('missing_hours','missing_authorization','extra','payload'):
            e=copy.deepcopy(self.evidence)
            if kind=='missing_hours':e.pop('hours_exception')
            if kind=='missing_authorization':e['authorization']={'reference':'OTHER','source_sha256':'0'*64}
            if kind=='extra':e['delta']['scripts/unreviewed.py']={'before':None,'after':'0'*64}
            if kind=='payload':e['delta'][next(iter(e['delta']))]['after']='0'*64
            with self.subTest(kind=kind),self.assertRaises(ValueError):self.make(e).validate_evidence()
        self.now=1796799600
        with self.assertRaises(ValueError):self.request()
        self.assertEqual(self.sent,[])

    def test_claim_replay_and_expired_publish_never_merge(self):
        row=self.approve_legacy(self.request());self.now=1796799600
        deploy=Mock();out=c.publish(row['nonce'],self.api,self.ledger,deploy,
            lambda:self.production,git_transition=self.transition)
        self.assertEqual(out['state'],'blocked');deploy.assert_not_called()
        self.assertFalse(any(method=='PUT' for method,_,_ in self.calls))
        self.now-=1
        with self.assertRaisesRegex(ValueError,'existing_request_requires_resolution'):self.request()
        with self.assertRaises(FileExistsError):self.transition.prepare(dict(row,nonce='e'*24))

    def test_midnight_before_merge_never_calls_official(self):
        row=self.approve_legacy(self.request());original=self.api
        def crossing(method,endpoint,data=None):
            if endpoint.endswith('/pulls/1895') and self.ledger.read(row['nonce'])['state']=='executing':
                self.now=1796799600
            return original(method,endpoint,data)
        self.transition.api=crossing;deploy=Mock()
        result=c.publish(row['nonce'],crossing,self.ledger,deploy,
            lambda:self.production,git_transition=self.transition)
        self.assertEqual(result['state'],'uncertain');deploy.assert_not_called()
        self.assertFalse(any(method=='PUT' for method,_,_ in self.calls))

    def test_ordinary_transition_does_not_accept_new_eight_path_scope(self):
        candidate=t.GitBaseTransition(self.evidence,hashlib.sha256(r.encoded(self.evidence)).hexdigest(),
            self.api,self.ledger,lambda:self.production)
        with self.assertRaisesRegex(ValueError,'transition_non_ci_delta'):candidate.validate_evidence()

class Yesenia1895NormalHoursTests(unittest.TestCase):
    """Same exact Git delta; new explicit authority, no expired hours claim."""
    setUp = Yesenia1895Tests.setUp
    legacy_module = Yesenia1895Tests.legacy_module
    approve_legacy = Yesenia1895Tests.approve_legacy
    telegram = Yesenia1895Tests.telegram
    historical_certificate = Yesenia1895Tests.historical_certificate
    git = Yesenia1895Tests.git
    api = Yesenia1895Tests.api
    make = Yesenia1895Tests.make
    request = Yesenia1895Tests.request

    def normal(self, hour=10, minute=0):
        from datetime import datetime
        self.now = int(datetime.fromisoformat(
            f'2026-12-09T{hour:02d}:{minute:02d}:00-07:00').timestamp())
        self.evidence.pop('hours_exception', None)
        self.evidence['authorization'] = {
            'reference': '01a154ad-e831-77e1-a08d-4d6978474ca3/01a25b12-6549-7c30-9570-96081f2ea367',
            'source_sha256': '97ff8e07ebe6620f37509edff42584a1c4172de134360706f020290b8315192a'}
        self.transition = self.make()

    def test_receiver_supervisor_and_postrelease_consumers(self):
        self.normal()
        TransitionTests.test_real_supervisor_preservation_and_terminal_publish_composition(self)

    def test_installed_receiver_and_next_request(self):
        self.normal()
        TransitionTests.test_installed_contract_after_published_and_next_normal_request(self)

    def test_lost_preservation_keeps_hold(self):
        self.normal()
        TransitionTests.test_lost_preservation_keeps_uncertain_and_never_official(self)

    def test_real_absence_uses_normal_ttl_without_hours_claim(self):
        self.normal()
        row = self.request()
        self.assertEqual(row['expires'], self.now + c.APPROVAL_TTL_SECONDS)
        self.assertNotIn('hours_exception', self.transition.evidence)
        self.assertFalse(list(self.ledger.directory.rglob('hours-*')))
        self.assertEqual(self.approve_legacy(row)['state'], 'approved')

    def expired_prior(self):
        # Synthetic ledger/Telegram IDs and digests; production pins stay immutable.
        with patch.object(c.secrets,'token_hex',return_value='e3daa48a3cabb5686bab2b76'):
            old=self.approve_legacy(self.request())
        old['state']='blocked';self.ledger.write(old)
        raw=self.ledger.path(old['nonce']).read_bytes()
        cert=self.ledger.directory/'supervision/resolutions'/('git-base-'+old['nonce']+'.json')
        for key,value in [('RENEWAL_1895_ROW_SHA',hashlib.sha256(raw).hexdigest()),
                          ('RENEWAL_1895_CERT_SHA',hashlib.sha256(cert.read_bytes()).hexdigest())]:
            pin=patch.object(t,key,value);pin.start();self.addCleanup(pin.stop)
        self.normal()
        return old

    def test_old_blocked_row_and_hours_claim_remain_byte_exact(self):
        old=self.expired_prior()
        before={p:p.read_bytes() for p in self.ledger.directory.rglob('*') if p.is_file()}
        row=self.request()
        self.assertNotEqual(row['nonce'],old['nonce'])
        for path,raw in before.items():self.assertEqual(path.read_bytes(),raw)
        self.assertEqual(self.ledger.read(old['nonce'])['decision'],'approved')
        self.assertEqual(len(list(self.ledger.directory.rglob('hours-*'))),1)
        self.assertEqual(self.approve_legacy(row)['state'],'approved')
        result=c.publish(row['nonce'],self.api,self.ledger,Mock(),lambda:self.production,
                         git_transition=self.transition)
        self.assertEqual(result['state'],'published')

    def test_renewal_rejects_changed_row_certificate_claim_attempt_and_second_decision(self):
        old=self.expired_prior();sent_before=len(self.sent)
        files=[self.ledger.path(old['nonce']),
               self.ledger.directory/'supervision/resolutions'/('git-base-'+old['nonce']+'.json'),
               self.ledger.directory/'supervision/resolutions'/('hours-'+self.transition.hours_scope()[1]['source_sha256']+'.json')]
        for path in files:
            raw=path.read_bytes();path.write_bytes(raw+b' ')
            with self.subTest(path=path.name),self.assertRaises(ValueError):self.request()
            path.write_bytes(raw)
        for key,value in [('state','uncertain'),('release_sha',M)]:
            bad=dict(old,**{key:value});self.ledger.write(bad)
            with self.subTest(field=key),self.assertRaises(ValueError):self.request()
            self.ledger.write(old)
        attempt=self.ledger.directory/'supervision'/(old['nonce']+'-attempt')
        attempt.mkdir()
        with self.assertRaises(ValueError):self.request()
        attempt.rmdir()
        other=dict(old,nonce='e'*24);self.ledger.write(other)
        with self.assertRaisesRegex(ValueError,'existing_request_requires_resolution'):self.request()
        self.assertEqual(len(self.sent),sent_before)

    def test_existing_closed_intent_is_not_reset_or_reissued(self):
        old=self.expired_prior()
        binding={'pr':1895,'head':H}
        key=hashlib.sha256(json.dumps(['release',binding],sort_keys=True).encode()).hexdigest()[:24]
        queue=c.Ledger(self.ledger.directory/'scheduled',validator=c.validate_intent)
        queue.write(dict(nonce=key,kind='release',binding=binding,phase='closed',
                         last_day='2026-12-08',error=''))
        raw=queue.path(key).read_bytes();sent=len(self.sent)
        with self.assertRaisesRegex(ValueError,'existing_request_requires_resolution'):self.request()
        self.assertEqual(queue.path(key).read_bytes(),raw)
        self.assertEqual(len(self.sent),sent)

    def test_window_boundaries_and_explicit_null_fail_closed(self):
        for hour, minute, accepted in [(6,59,False),(7,0,True),(19,59,True),(20,0,False)]:
            self.normal(hour,minute)
            if accepted:
                self.transition.validate_evidence()
            else:
                with self.assertRaises(ValueError): self.transition.validate_evidence()
        self.normal()
        for invalid in (None, False, {}):
            e=copy.deepcopy(self.evidence); e['hours_exception']=invalid
            with self.assertRaises(ValueError): self.make(e).validate_evidence()
        for key in ('reference','source_sha256'):
            e=copy.deepcopy(self.evidence);e['authorization'][key]='OTHER'
            with self.assertRaises(ValueError): self.make(e).validate_evidence()

    def test_last_eligible_crossing_twenty_never_merges_or_deploys(self):
        self.normal(19,59)
        row=self.approve_legacy(self.request());original=self.api;count=0
        def crossing(method,endpoint,data=None):
            nonlocal count
            if endpoint.endswith('/pulls/1895') and self.ledger.read(row['nonce'])['state']=='executing':
                count+=1
                if count==2: self.now+=60
            return original(method,endpoint,data)
        self.transition.api=crossing;deploy=Mock()
        result=c.publish(row['nonce'],crossing,self.ledger,deploy,
            lambda:self.production,git_transition=self.transition)
        self.assertEqual(count,2)
        self.assertEqual(result['state'],'uncertain');deploy.assert_not_called()
        self.assertFalse(any(method=='PUT' for method,_,_ in self.calls))

if __name__ == '__main__': unittest.main()
