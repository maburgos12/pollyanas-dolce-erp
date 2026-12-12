"""Synthetic operator adoption: no deploy or historical ledger mutation."""
import copy
import hashlib
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_release_resolution import BASE, HEAD, OLD, LIVE, TREE, NEXT, NONCE, CURRENT, row
import test_release_resolution as fixtures
import erp_release_resolution as r


class ExternalAdoptionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        self.ledger = r.canonical.Ledger(self.root / 'ledger')
        for lock in (self.root / 'deploy.lock', self.ledger.directory / '.worker.lock'):
            lock.touch(mode=0o600)
        self.ledger.write(row(CURRENT, 'published', OLD))
        self.evidence = {'release': LIVE, 'pr': 42, 'head': HEAD, 'base': BASE,
                         'receipts': dict.fromkeys(('deployment', 'verification', 'authorization'), 'a' * 64)}
        self.source = self.root / 'evidence.json'
        self.source.write_bytes(r.encoded(self.evidence)); os.chmod(self.source, 0o600)
        self.authorization = {'authorized': True, 'action': 'adopt_external_publication',
                              'release': LIVE, 'evidence_sha256': hashlib.sha256(self.source.read_bytes()).hexdigest(),
                              'reference': 'synthetic human adoption authorization'}
        self.runtime = {'verified': True, 'release': LIVE}
        self.live = LIVE
        self.main = LIVE
        self.active = False
        self.merge_parents = [BASE, HEAD]
        self.merge_tree = TREE
        self.head_tree = TREE
        self.path = self.ledger.directory / 'supervision/resolutions' / ('external-' + LIVE + '.json')
        self.number = 0

    def api(self, method, path, data=None):
        self.assertEqual(method, 'GET'); self.assertIsNone(data)
        if path.endswith('/git/ref/heads/main'): return {'object': {'sha': self.main}}
        if '/pulls/' in path:
            return {'merged': True, 'merge_commit_sha': LIVE,
                    'head': {'sha': HEAD, 'repo': {'full_name': r.canonical.REPO}},
                    'base': {'sha': BASE, 'repo': {'full_name': r.canonical.REPO}}}
        if path.endswith('/git/commits/' + LIVE):
            return {'parents': [{'sha': p} for p in self.merge_parents], 'tree': {'sha': self.merge_tree}}
        if path.endswith('/git/commits/' + HEAD): return {'tree': {'sha': self.head_tree}}
        if '/compare/' in path:
            endpoint, query = path.split('?')
            self.assertEqual(query, 'per_page=1&page=2')
            older, newer = endpoint.split('/compare/')[1].split('...')
            return {'status': 'ahead', 'ahead_by': 1, 'behind_by': 0,
                    'base_commit': {'sha': older}, 'merge_base_commit': {'sha': older}}
        raise AssertionError(path)

    def adopt(self, **overrides):
        self.number += 1
        args = dict(evidence_path=self.source,
                    expected_evidence_sha256=hashlib.sha256(self.source.read_bytes()).hexdigest(),
                    authorize=lambda evidence: copy.deepcopy(self.authorization),
                    runtime_verify=lambda release: copy.deepcopy(self.runtime),
                    service_inactive=lambda: not self.active,
                    journal=self.root / ('journal-' + str(self.number)),
                    production=lambda: self.live, deploy_lock=self.root / 'deploy.lock')
        args.update(overrides)
        return r.adopt_external_publication(LIVE, CURRENT, self.api, self.ledger, **args)

    def test_receipt_is_separate_immutable_and_does_not_write_decisions(self):
        before = self.ledger.path(CURRENT).read_bytes()
        self.adopt()
        self.assertEqual(self.ledger.path(CURRENT).read_bytes(), before)
        self.assertEqual(len(list(self.ledger.directory.glob('*.json'))), 1)
        self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)
        self.assertTrue(r.external_publication_verified(LIVE, self.api, self.ledger))
        with self.assertRaises(FileExistsError): self.adopt()

    def test_squash_merge_requires_exact_head_tree(self):
        self.merge_parents = [BASE]
        self.adopt()
        self.assertTrue(r.external_publication_verified(LIVE, self.api, self.ledger))
        self.merge_tree = NEXT
        with self.assertRaises(ValueError): r.external_publication_verified(LIVE, self.api, self.ledger)

    def test_squash_merge_rejects_malformed_head_tree_sha(self):
        self.merge_parents = [BASE]
        self.head_tree = 'not-a-sha'
        with self.assertRaises(ValueError): self.adopt()
        self.assertFalse(self.path.exists())

    def test_squash_merge_rejects_malformed_merge_tree_sha(self):
        self.merge_parents = [BASE]
        self.merge_tree = 'not-a-sha'
        with self.assertRaises(ValueError): self.adopt()
        self.assertFalse(self.path.exists())

    def test_squash_merge_rejects_wrong_parent(self):
        self.merge_parents = [NEXT]
        with self.assertRaises(ValueError): self.adopt()
        self.assertFalse(self.path.exists())

    def test_missing_authorization_runtime_receipts_or_anchor_rejected(self):
        for change in ('authorization', 'runtime', 'receipts', 'anchor'):
            with self.subTest(change=change):
                auth, runtime, evidence = copy.deepcopy((self.authorization, self.runtime, self.evidence))
                if change == 'authorization': self.authorization['authorized'] = False
                if change == 'runtime': self.runtime['verified'] = False
                if change == 'receipts':
                    self.evidence['receipts'] = {}; self.source.write_bytes(r.encoded(self.evidence))
                if change == 'anchor': self.ledger.write(row(CURRENT, 'uncertain', OLD))
                with self.assertRaises(ValueError): self.adopt()
                self.assertFalse(self.path.exists())
                self.authorization, self.runtime, self.evidence = auth, runtime, evidence
                self.source.write_bytes(r.encoded(evidence)); self.ledger.write(row(CURRENT, 'published', OLD))

    def test_runtime_main_active_service_and_cas_drift_rejected(self):
        for key in ('live', 'main', 'active'):
            old = getattr(self, key); setattr(self, key, True if key == 'active' else NEXT)
            with self.subTest(key=key), self.assertRaises(ValueError): self.adopt()
            setattr(self, key, old)
        with self.assertRaises(ValueError): self.adopt(expected_evidence_sha256='0' * 64)
        self.assertFalse(self.path.exists())

    def test_evidence_mutated_by_callback_is_rejected(self):
        def mutate(release):
            self.source.write_text('{}')
            return self.runtime
        with self.assertRaises(ValueError): self.adopt(runtime_verify=mutate)
        self.assertFalse(self.path.exists())

    def test_unsafe_evidence_and_certificate_rejected(self):
        os.chmod(self.source, 0o644)
        with self.assertRaises(ValueError): self.adopt()
        os.chmod(self.source, 0o600)
        link = self.root / 'link'; link.symlink_to(self.source)
        with self.assertRaises(OSError): self.adopt(evidence_path=link)
        self.adopt(); os.chmod(self.path, 0o644)
        with self.assertRaises(ValueError): r.external_publication_verified(LIVE, self.api, self.ledger)

    def test_receipt_does_not_adopt_future_release_or_anchor_drift(self):
        self.adopt()
        with self.assertRaises(OSError): r.external_publication_verified(NEXT, self.api, self.ledger)
        self.ledger.write(row(CURRENT, 'uncertain', OLD))
        with self.assertRaises(ValueError): r.external_publication_verified(LIVE, self.api, self.ledger)

    def test_terminal_journal_failure_preserves_uncommitted_receipt_as_hold(self):
        from erp_release_supervisor import Journal
        append = Journal.append
        def fail_terminal(journal, state, **details):
            if state == 'EXTERNAL_ADOPTED': raise OSError('synthetic fsync failure')
            return append(journal, state, **details)
        with patch.object(Journal, 'append', fail_terminal), self.assertRaises(OSError): self.adopt()
        self.assertTrue(self.path.exists())
        with self.assertRaises(OSError): r.external_publication_verified(LIVE, self.api, self.ledger)
        with self.assertRaises(FileExistsError): self.adopt()

    def test_historical_resolution_still_requires_original_certificate(self):
        self.ledger.write(row(NONCE, 'uncertain', None))
        self.adopt()
        with patch.object(r.canonical, 'production_sha', return_value=LIVE):
            self.assertFalse(r.resolved(self.ledger.read(NONCE), self.api, self.ledger))

    def test_real_historical_certificate_accepts_only_exact_adopted_live(self):
        fixture = fixtures.ResolutionTests()
        fixture.setUp()
        try:
            fixture.resolve()
            self.ledger = fixture.ledger
            self.ledger.directory.joinpath('.worker.lock').touch(mode=0o600)
            self.evidence['release'] = NEXT
            self.source.write_bytes(r.encoded(self.evidence))
            self.authorization.update(release=NEXT, evidence_sha256=hashlib.sha256(self.source.read_bytes()).hexdigest())
            self.runtime['release'] = NEXT
            def api(method, path, data=None):
                if '/pulls/' in path:
                    value = fixture.api(method, path, data); value['merge_commit_sha'] = NEXT; return value
                if path.endswith('/git/commits/' + NEXT):
                    return {'parents': [{'sha': BASE}, {'sha': HEAD}], 'tree': {'sha': TREE}}
                return fixture.api(method, path, data)
            fixture.main = NEXT
            with patch.object(r.canonical, 'production_sha', return_value=NEXT):
                self.assertFalse(r.resolved(fixture.old, api, self.ledger))
                r.adopt_external_publication(NEXT, CURRENT, api, self.ledger,
                    evidence_path=self.source, expected_evidence_sha256=hashlib.sha256(self.source.read_bytes()).hexdigest(),
                    authorize=lambda evidence: self.authorization, runtime_verify=lambda release: self.runtime,
                    service_inactive=lambda: True, journal=self.root / 'integration-journal',
                    production=lambda: NEXT, deploy_lock=self.root / 'deploy.lock')
                self.assertTrue(r.resolved(fixture.old, api, self.ledger))
                fixture.main = BASE
                self.assertFalse(r.resolved(fixture.old, api, self.ledger))
        finally:
            fixture.doCleanups()


if __name__ == '__main__': unittest.main()
