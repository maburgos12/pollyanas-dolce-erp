"""Explicit reviewed Git advances; never certify an unpublished runtime."""
import hashlib
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import os
import subprocess
import time

import erp_telegram_release as canonical
import erp_release_resolution as resolution

# Only the measured #1885 maintenance delta is admitted; expand by reviewed code.
CI_PATHS = frozenset({
    '.github/workflows/ci.yml', 'activos/tests.py',
    'compras/tests_intentos_compra.py', 'docs/agents/validation.md',
    'inventario/tests_migrations.py', 'logistica/tests_domicilios_omnicanal.py',
    'logistica/tests_domicilios_unique_migration.py', 'rrhh/tests_empleado_mes_categorias.py',
    'scripts/ci_class_durations.json', 'scripts/migration_test_executor.py',
    'scripts/tests/test_migration_test_executor.py',
})


YESENIA_PATHS = frozenset(['.github/workflows/ci.yml', 'docs/runbooks/yesenia-busqueda-delegada.md', 'docs/runbooks/yesenia-nas-segundo-plano.md', 'scripts/tests/test_yesenia_document_search.py', 'scripts/yesenia_document_search.py', 'scripts/tests/test_yesenia_search_service.py', 'scripts/yesenia_search_client.py', 'scripts/yesenia_search_service.py'])

RENEWAL_1895_ROW_SHA = '86cb6cea53a7e1b654274444dbe6d575fb87dcff1df06bf1fc181c0e26cb1c1f'
RENEWAL_1895_CERT_SHA = '797739d710cbdf263dcadb8442f16465f2e0dc971a2c1e0e4dae6fe005ea9a72'

def require(value, code):
    if not value:
        raise ValueError(code)


def git(*args):
    result = subprocess.run(['/usr/bin/git', '-C', str(canonical.APP), *args],
                            capture_output=True, timeout=10, check=True)
    require(len(result.stdout) <= 1024 * 1024, 'transition_git_cap')
    return result.stdout


def source_hash(revision, path):
    entry = git('ls-tree', revision, '--', path).decode().strip()
    if not entry:
        return None
    metadata, filename = entry.split('\t')
    mode, kind, _ = metadata.split()
    require(mode in {'100644', '100755'} and kind == 'blob' and filename == path,
            'transition_regular_source_required')
    return hashlib.sha256(git('show', revision + ':' + path)).hexdigest()


class GitBaseTransition:
    """The reviewed evidence SHA and durable certificate SHA are separate pins."""
    certificate_prefix = 'git-base-'

    def __init__(self, evidence, expected_evidence_sha256, api, ledger,
                 production=canonical.production_sha, certificate_sha256=None):
        raw = resolution.encoded(evidence)
        require(hashlib.sha256(raw).hexdigest() == expected_evidence_sha256,
                'transition_evidence_sha')
        self.evidence = resolution.strict_json(raw)
        self.api, self.ledger, self.production = api, ledger, production
        self.certificate_sha256 = certificate_sha256

    def prior_request_resolved(self, row):
        return False

    def allowed_paths(self):
        return CI_PATHS

    def validate_evidence(self):
        e = self.evidence
        require(set(e) - {'hours_exception'} == {'schema', 'pr', 'head', 'runtime', 'git_base', 'anchor_nonce',
                           'anchor_binding', 'delta', 'authorization'} and type(e['schema']) is int and e['schema'] == 1,
                'transition_schema')
        require(type(e['pr']) is int and e['pr'] > 0 and
                all(isinstance(e[k], str) and canonical.SHA.fullmatch(e[k])
                    for k in ('head', 'runtime', 'git_base')) and
                e['runtime'] != e['git_base'], 'transition_revisions')
        require(self.production() == e['runtime'], 'transition_runtime_changed')
        require(self.api('GET', canonical.PREFIX + '/git/ref/heads/main')['object']['sha']
                == e['git_base'], 'transition_main_changed')
        anchor = resolution.current_publication(e['anchor_nonce'], self.ledger)
        require(anchor['release_sha'] == e['runtime'] and
                resolution.binding(anchor) == e['anchor_binding'], 'transition_anchor_changed')
        require(git('rev-parse', 'HEAD').decode().strip() == e['runtime'] and
                not git('status', '--porcelain').strip(), 'transition_checkout_changed')
        require(git('merge-base', e['runtime'], e['git_base']).decode().strip()
                == e['runtime'], 'transition_not_ancestor')
        paths = git('diff', '--name-only', e['runtime'], e['git_base']).decode().splitlines()
        allowed = self.allowed_paths()
        require(set(paths) == allowed and len(paths) == len(allowed)
                and set(e['delta']) == allowed, 'transition_non_ci_delta')
        for path in paths:
            require(e['delta'][path] == {'before': source_hash(e['runtime'], path),
                                        'after': source_hash(e['git_base'], path)},
                    'transition_source_changed')
        auth = e['authorization']
        require(isinstance(auth, dict) and set(auth) == {'reference', 'source_sha256'}
                and isinstance(auth['reference'], str) and bool(auth['reference'].strip())
                and isinstance(auth['source_sha256'], str)
                and len(auth['source_sha256']) == 64
                and set(auth['source_sha256']) <= set('0123456789abcdef'),
                'transition_authorization_source')
        self.hours_deadline()
        return e['git_base']

    def hours_scope(self):
        return ({'pr': 1886, 'head': 'b03400c6800bfc2f28c695fc6dfae8d40ee89399',
                 'runtime': '7bd05e19f5167e4b4231964a280d39204f0bd30c',
                 'git_base': 'dfd25c530159f7f39f7eb4964bbac597a6b8e5eb'},
                {'local_date': '2026-12-07',
                 'source_sha256': '62036da381c2e0764c425105c43190b49a2bfbd9c0b651cd1798bfab28f9c476',
                 'reference': '01a24dd6-b53c-7bf3-80b9-04b440092746/01a253ba-2aa9-7570-a885-7c02439d1a82'})

    def hours_deadline(self, now=None):
        if 'hours_exception' not in self.evidence:
            return None
        e = self.evidence
        scope, authority = self.hours_scope()
        require({k: e[k] for k in ('pr', 'head', 'runtime', 'git_base')} == scope,
                'hours_exception_scope')
        require(e['hours_exception'] == authority, 'hours_exception_authority')
        local = datetime.fromtimestamp(canonical.approval_time() if now is None else now,
                                       ZoneInfo('America/Mazatlan'))
        require(local.date().isoformat() == e['hours_exception']['local_date'], 'hours_exception_date')
        return int((local.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)).timestamp())

    def request_window(self, now=None):
        if self.hours_deadline(now) is not None:
            return True, self.evidence['hours_exception']['local_date']
        return canonical.approval_window(now)

    def request_deadline(self, proposed):
        deadline = self.hours_deadline()
        return proposed if deadline is None else min(proposed, deadline)

    @staticmethod
    def row_binding(row):
        return {k: row[k] for k in ('repo', 'pr', 'head_sha', 'base_sha',
                                    'production_sha', 'nonce', 'expires', 'chat_id')}

    def prepare(self, row):
        self.validate_evidence()
        self.validate_identity(row)
        value = {'schema': 1, 'row': self.row_binding(row), 'evidence': self.evidence}
        raw = resolution.encoded(value)
        with resolution.certificate_directory(self.ledger, create=True) as directory:
            if 'hours_exception' in self.evidence:
                claim = resolution.encoded({'row': self.row_binding(row), 'authority': self.evidence['hours_exception']})
                fd = os.open('hours-' + self.evidence['hours_exception']['source_sha256'] + '.json',
                             os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directory)
                with os.fdopen(fd, 'wb') as stream:
                    os.fsync(directory)  # A partial claim remains a durable HOLD, never a free retry.
                    stream.write(claim); stream.flush(); os.fsync(stream.fileno())
                os.fsync(directory)
            fd = os.open(self.certificate_prefix + row['nonce'] + '.json',
                         os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                         0o600, dir_fd=directory)
            with os.fdopen(fd, 'wb') as stream:
                stream.write(raw); stream.flush(); os.fsync(stream.fileno())
            os.fsync(directory)
        self.certificate_sha256 = hashlib.sha256(raw).hexdigest()
        return self.validate_row(row)

    def validate_identity(self, row):
        canonical.validate(row)
        e = self.evidence
        require(row['pr'] == e['pr'] and row['head_sha'] == e['head'] and
                row['base_sha'] == row['production_sha'] == e['runtime'],
                'transition_row_identity')
        require(time.time() < row['expires'], 'transition_expired')
        require(row['expires'] == self.request_deadline(row['expires']), 'hours_exception_expiry')

    def validate_row(self, row):
        self.validate_identity(row)
        with resolution.certificate_directory(self.ledger) as directory:
            fd = os.open(self.certificate_prefix + row['nonce'] + '.json',
                         os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
            with os.fdopen(fd, 'rb') as stream:
                resolution.private(os.fstat(stream.fileno()))
                raw = stream.read(resolution.LIMIT + 1)
                require(len(raw) <= resolution.LIMIT, 'transition_certificate_cap')
        require(self.certificate_sha256 is not None and
                hashlib.sha256(raw).hexdigest() == self.certificate_sha256,
                'transition_certificate_changed')
        value = resolution.strict_json(raw)
        require(value == {'schema': 1, 'row': self.row_binding(row), 'evidence': self.evidence},
                'transition_certificate_binding')
        if 'hours_exception' in self.evidence:
            with resolution.certificate_directory(self.ledger) as directory:
                fd = os.open('hours-' + self.evidence['hours_exception']['source_sha256'] + '.json',
                             os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
                with os.fdopen(fd, 'rb') as stream:
                    resolution.private(os.fstat(stream.fileno()))
                    raw = stream.read(resolution.LIMIT + 1)
                    require(len(raw) <= resolution.LIMIT, 'hours_claim_cap')
            require(resolution.strict_json(raw) == {'row': self.row_binding(row),
                    'authority': self.evidence['hours_exception']}, 'hours_claim_changed')
        return self.validate_evidence()


class Yesenia1895Transition(GitBaseTransition):
    """One authorized local CLI delta; no generic scripts or runtime allowlist."""
    def allowed_paths(self):
        scope, authority = self.hours_scope()
        if 'hours_exception' in self.evidence:
            authorized = self.evidence['hours_exception'] == authority
            authorization = {
                'reference': '01a24dd6-b53c-7bf3-80b9-04b440092746/01a25910-4eed-7c73-b520-f4352329cbe3',
                'source_sha256': 'ca747cde1d7fc9c2204e7711850fa91673dd7979cc5f6b939db53bfe3d75f637'}
        else:
            authorized = canonical.approval_window()[0]
            authorization = {
                'reference': '01a154ad-e831-77e1-a08d-4d6978474ca3/01a25b12-6549-7c30-9570-96081f2ea367',
                'source_sha256': '97ff8e07ebe6620f37509edff42584a1c4172de134360706f020290b8315192a'}
        require({k: self.evidence[k] for k in scope} == scope
                and authorized and self.evidence['authorization'] == authorization,
                'yesenia_transition_scope')
        return YESENIA_PATHS

    def prior_request_resolved(self, row):
        if ('hours_exception' in self.evidence
                or row['nonce'] != 'e3daa48a3cabb5686bab2b76'):
            return False
        self.allowed_paths()
        require(row['state'] == 'blocked' and row['decision'] == 'approved'
                and row['release_sha'] is None and row['expires'] == 1796799600
                and time.time() >= row['expires'], 'renewal_prior_state')
        path = self.ledger.path(row['nonce'])
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, 'rb') as stream:
            resolution.private(os.fstat(stream.fileno()))
            raw = stream.read(resolution.LIMIT + 1)
        require(len(raw) <= resolution.LIMIT
                and hashlib.sha256(raw).hexdigest() == RENEWAL_1895_ROW_SHA
                and resolution.strict_json(raw) == row, 'renewal_prior_row')
        with resolution.certificate_directory(self.ledger) as directory:
            for filename, digest, expected in (
                    ('git-base-' + row['nonce'] + '.json', RENEWAL_1895_CERT_SHA, None),
                    ('hours-' + self.hours_scope()[1]['source_sha256'] + '.json', None,
                     {'row': self.row_binding(row), 'authority': self.hours_scope()[1]})):
                fd = os.open(filename, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
                with os.fdopen(fd, 'rb') as stream:
                    resolution.private(os.fstat(stream.fileno()))
                    raw = stream.read(resolution.LIMIT + 1)
                require(len(raw) <= resolution.LIMIT, 'renewal_prior_cap')
                value = resolution.strict_json(raw)
                require((hashlib.sha256(raw).hexdigest() == digest
                         and value['row'] == self.row_binding(row)) if digest else raw == resolution.encoded(expected),
                        'renewal_prior_certificate')
            parent = os.open('..', os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
            try:
                resolution.private(os.fstat(parent), directory=True)
                require(not any(name == row['nonce'] + '.json' or name.startswith(row['nonce'] + '-')
                                for name in os.listdir(parent)), 'renewal_prior_attempt')
            finally:
                os.close(parent)
        return True

    def hours_scope(self):
        return ({'pr': 1895, 'head': '2a5ebcc3c4d14b3732cdd00b97cf81dbdf728809',
                 'runtime': '3eca4fc842b7d909b33647226c75c314d710b637',
                 'git_base': '689d7d8b6c39e5633d749f884159eafbbce574a8'},
                {'local_date': '2026-12-08',
                 'source_sha256': 'df1e818cb224760ca61ae01fda62e3ad592d878df3ccb1574db895daacbd867a',
                 'reference': '01a24dd6-b53c-7bf3-80b9-04b440092746/01a258e9-56e9-7771-af1e-847f0e0648f7'})


class HoursOnlyRelease(GitBaseTransition):
    """Reuse private one-off claim handling; no Git delta or intermediate release."""
    certificate_prefix = 'hours-release-'

    def hours_scope(self):
        return ({'pr': 1888, 'head': 'f05916ed9ce4cc1df18bee7d2d20edf640f3d30a',
                 'runtime': 'a57811c03ef98d87b73fb202d4306e7e7cdfefdc',
                 'git_base': 'a57811c03ef98d87b73fb202d4306e7e7cdfefdc'},
                {'local_date': '2026-12-07',
                 'source_sha256': 'd951f5617982202f565f5d13da0b2b094c8f4acc5de9bdd9c7aeb28db48122df',
                 'reference': '01a24dd6-b53c-7bf3-80b9-04b440092746/01a2542a-6bce-7213-af5c-0d54bb95c8c2'})

    def validate_evidence(self):
        e = self.evidence
        require(set(e) == {'schema', 'pr', 'head', 'runtime', 'git_base', 'hours_exception'}
                and type(e['schema']) is int and e['schema'] == 1
                and type(e['pr']) is int, 'hours_release_schema')
        self.hours_deadline()
        require(self.production() == e['runtime'] and e['runtime'] == e['git_base'],
                'hours_release_runtime_changed')
        require(self.api('GET', canonical.PREFIX + '/git/ref/heads/main')['object']['sha']
                == e['git_base'], 'hours_release_main_changed')
        require(git('rev-parse', 'HEAD').decode().strip() == e['runtime']
                and not git('status', '--porcelain').strip(), 'hours_release_checkout_changed')
        return e['git_base']


def checked(transition, row, api, ledger):
    require(isinstance(transition, GitBaseTransition), 'explicit_git_transition_required')
    require(transition.api == api and transition.ledger.directory == ledger.directory,
            'transition_context_changed')
    return transition.validate_row(row)
