"""Explicit CI-only Git advance; never certifies an unpublished runtime."""
import hashlib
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
    def __init__(self, evidence, expected_evidence_sha256, api, ledger,
                 production=canonical.production_sha, certificate_sha256=None):
        raw = resolution.encoded(evidence)
        require(hashlib.sha256(raw).hexdigest() == expected_evidence_sha256,
                'transition_evidence_sha')
        self.evidence = resolution.strict_json(raw)
        self.api, self.ledger, self.production = api, ledger, production
        self.certificate_sha256 = certificate_sha256

    def validate_evidence(self):
        e = self.evidence
        require(set(e) == {'schema', 'pr', 'head', 'runtime', 'git_base', 'anchor_nonce',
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
        require(set(paths) == CI_PATHS and len(paths) == len(CI_PATHS)
                and set(e['delta']) == CI_PATHS, 'transition_non_ci_delta')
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
        return e['git_base']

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
            fd = os.open('git-base-' + row['nonce'] + '.json',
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

    def validate_row(self, row):
        self.validate_identity(row)
        with resolution.certificate_directory(self.ledger) as directory:
            fd = os.open('git-base-' + row['nonce'] + '.json',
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
        return self.validate_evidence()


def checked(transition, row, api, ledger):
    require(isinstance(transition, GitBaseTransition), 'explicit_git_transition_required')
    require(transition.api == api and transition.ledger.directory == ledger.directory,
            'transition_context_changed')
    return transition.validate_row(row)
