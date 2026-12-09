#!/usr/bin/env python3
"""Fixed SSH capability: search Yesenia through the existing NAS reader, without a management Mac."""
import base64
import datetime
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import shlex
import signal
import subprocess
import sys
import tempfile
import time
from uuid import NAMESPACE_URL, uuid5

import yesenia_document_search as reader


def validate_request(value):
    if not isinstance(value, dict) or set(value) != {'query'}:
        raise ValueError('invalid_request')
    return reader.parse_query(value['query'])


def smb_path(value):
    path = reader.validate_path(value).replace('\\', '/')
    # smbclient has its own command grammar; shell quoting alone is insufficient.
    if any(c in path for c in '\r\n\x00";*?[]') or any(ord(c) < 32 for c in path):
        raise ValueError('invalid_path')
    if not any(path.rsplit('/', 1)[0] == root for root in reader.ROOTS):
        raise ValueError('invalid_path')
    return path.removeprefix('C:/Users/')


def smb(command, limit=2_000_000):
    remote = 'LC_ALL=C /usr/local/samba/bin/smbclient //192.168.1.79/Users -N -t 12 -c ' + shlex.quote(command)
    def cap_output():
        resource.setrlimit(resource.RLIMIT_FSIZE, (limit + 1, limit + 1))
    with tempfile.TemporaryFile() as out:
        proc = subprocess.run(['ssh', '-T', '-oBatchMode=yes', '-oStrictHostKeyChecking=yes', '-oConnectTimeout=8',
                               'qnap-nasdolce-archive', remote], stdout=out, stderr=subprocess.PIPE,
                              timeout=35, preexec_fn=cap_output)
        if proc.returncode or out.tell() > limit:
            raise RuntimeError('nas_read_failed')
        out.seek(0)
        return out.read(limit + 1)


def file_info(path):
    text = smb('allinfo "' + smb_path(path) + '"', 65536).decode('utf-8')
    head = text.split('@GMT-', 1)[0]
    attrs = re.search(r'^attributes:.*\(([0-9a-fA-F]+)\)', head, re.M)
    size = re.search(r'^stream: \[::\$DATA\], (\d+) bytes', head, re.M)
    modified = re.search(r'^write_time: +(.*)$', head, re.M)
    if not attrs or not size or not modified or 'NT_STATUS_' in text:
        raise RuntimeError('invalid_metadata')
    # Reject directories, reparse links and offline/recall files before any download.
    if int(attrs[1], 16) & (0x10 | 0x400 | 0x1000 | 0x40000 | 0x400000) or int(size[1]) > 2_000_000:
        raise RuntimeError('cloud_or_link_or_oversize')
    return int(size[1]), modified[1], attrs[1]


def parse_listing(text, root):
    if 'NT_STATUS_' in text:
        raise RuntimeError('smb_listing_failed')
    rows = []
    for line in text.splitlines():
        match = re.fullmatch(r'\s{2}(.+?)\s+([A-Z]+)\s+(\d+)\s+([A-Z][a-z]{2} [A-Z][a-z]{2}\s+\d+ \d\d:\d\d:\d\d \d{4})\s*', line)
        if not match:
            # Unknown metadata must not become a false "nothing found".
            if '.pdf' in line.lower():
                raise RuntimeError('unrecognized_metadata')
            continue
        name, attrs, size, modified = match.groups()
        if 'D' in attrs or not name.lower().endswith('.pdf') or int(size) > 2_000_000:
            continue
        path = root + '/' + name
        try:
            smb_path(path)
        except ValueError:
            continue
        rows.append({'path': path, 'name': name, 'size': int(size),
                     'modified': datetime.datetime.strptime(modified, '%a %b %d %H:%M:%S %Y').isoformat()})
    return rows


def select_candidates(rows, query):
    pattern = {'identity': r'credencial|identifica|\bine\b|\bife\b', 'fiscal': r'constancia|situaci.n|idcgenera|\bcsf\b|^sat', 'document': r'.'}[query['kind']]
    scanned = len(rows)
    rows = [r for r in rows if re.search(pattern, reader.normalize(r['name']))]
    direct = sorted(rows, key=lambda r: (sum(t in reader.normalize(r['name']) for t in query['terms']), r['modified']), reverse=True)
    direct = [r for r in direct if any(t in reader.normalize(r['name']) for t in query['terms'])][:8]
    generic = sorted((r for r in rows if not any(t in reader.normalize(r['name']) for t in query['terms'])), key=lambda r: r['modified'], reverse=True)[:8]
    selected = {r['path']: r for r in direct + (generic if query['kind'] == 'fiscal' else [])}
    return {'candidates': list(selected.values()), 'candidate_count': len(rows), 'scanned': scanned, 'errors': 0, 'limited': True,
            'depth': 0, 'source_transport': 'vps_nas_smb',
            'scope': 'Solo PDF directamente en Downloads, OneDrive/Documentos y OneDrive/Escritorio; sin subcarpetas ni nube.'}


def source(request):
    if request['action'] == 'list':
        rows, failures = [], 0
        for root in reader.ROOTS:
            try:
                path = smb_path(root + '/placeholder.pdf').rsplit('/', 1)[0]
                rows.extend(parse_listing(smb('cd "' + path + '"; ls').decode('utf-8', errors='strict'), root))
            except (RuntimeError, UnicodeError, subprocess.SubprocessError):
                failures += 1
        if failures == len(reader.ROOTS):
            raise RuntimeError('all_roots_unavailable')
        result = select_candidates(rows, request)
        result['errors'] = failures
        return result
    if request['action'] != 'read_many' or len(request['paths']) > 16:
        raise ValueError('invalid_request')
    values, used = [], 0
    for path in request['paths']:
        try:
            if used >= 8_000_000:
                raise RuntimeError('byte_budget')
            before = file_info(path)
            if used + before[0] > 8_000_000:
                raise RuntimeError('byte_budget')
            used += before[0]
            raw = smb('get "' + smb_path(path) + '" /dev/stdout', before[0])
            if file_info(path) != before or len(raw) != before[0]:
                raise RuntimeError('source_changed')
            if not raw.startswith(b'%PDF-'):
                raise RuntimeError('invalid_pdf')
            values.append({'path': path, 'data': base64.b64encode(raw).decode(), 'sha256': hashlib.sha256(raw).hexdigest()})
        except (ValueError, RuntimeError, subprocess.SubprocessError):
            values.append({'path': path, 'error': 'smb_read_failed'})
    return values


def pdf_tool(tool, args, data):
    if tool not in {'pdftotext', 'pdftoppm', 'tesseract'}:
        raise ValueError('invalid_tool')
    def limits():
        resource.setrlimit(resource.RLIMIT_FSIZE, (16_000_001, 16_000_001))
        resource.setrlimit(resource.RLIMIT_CPU, (30, 30))
        resource.setrlimit(resource.RLIMIT_AS, (1_000_000_000, 1_000_000_000))
    # PDF parsers receive bytes on stdin, without root identity or access to SSH keys.
    with tempfile.TemporaryFile() as out:
        proc = subprocess.run(['nice', '-n', '19', '/usr/sbin/runuser', '-u', 'nobody', '--', tool, *args],
                              input=data, stdout=out, stderr=subprocess.PIPE, timeout=40,
                              env={'PATH': '/usr/bin:/bin', 'OMP_THREAD_LIMIT': '1'}, preexec_fn=limits)
        if proc.returncode or out.tell() > 16_000_000:
            raise RuntimeError('pdf_tool_failed')
        out.seek(0)
        return out.read(16_000_001)


def pdf_text(path):
    raw = path.read_bytes()
    text = pdf_tool('pdftotext', ['-f', '1', '-l', '2', '-layout', '-', '-'], raw).decode('utf-8', errors='replace')
    if len(text.strip()) >= 40:
        return text, 'pdf_text'
    png = pdf_tool('pdftoppm', ['-f', '1', '-singlefile', '-scale-to', '4000', '-png', '-'], raw)
    return pdf_tool('tesseract', ['stdin', 'stdout', '-l', 'spa+eng', '--psm', '11'], png).decode('utf-8', errors='replace'), 'ocr_first_page'


def native_router(data=None):
    action, payload = 'status', ''
    if data is not None:
        action = 'submit'
        body = {'agent': 'local_ai_router', 'kind': 'summary', 'data': data}
        digest = hashlib.sha256(json.dumps(body, sort_keys=True, allow_nan=False).encode()).hexdigest()
        payload = json.dumps({**body, 'request_id': str(uuid5(NAMESPACE_URL, 'pastelerias-local:' + digest))})
    proc = subprocess.run(['docker', 'compose', 'exec', '-T', 'web', 'python', 'manage.py', 'local_ai_route', action],
                          cwd='/opt/pastelerias-erp', input=payload, text=True, capture_output=True, check=True, timeout=70)
    return json.loads(proc.stdout)


def execute(value):
    query = validate_request(value)
    reader.remote = source
    reader.pdf_text = pdf_text
    with tempfile.TemporaryDirectory(prefix='yesenia-search-') as tmp:
        result = reader.search(query, Path(tmp) / 'result')
        result['limits'] = 'SMB: solo tres carpetas raíz, sin subcarpetas/nube/ZIP/correo; PDF <=2 MB, total <=8 MB; texto páginas 1–2 y OCR página 1. Cobertura parcial.'
        if result['matches']:
            try:
                receipt = native_router(reader.summary_evidence(result['matches']))
                deadline = time.monotonic() + 180
                while receipt['status'] in {'pending', 'running'} and time.monotonic() < deadline:
                    time.sleep(20)
                    found = next((j for j in native_router()['jobs'] if j['id'] == receipt['id']), None)
                    if found is None:
                        break
                    receipt = found
                result['local_ai'] = receipt
            except (subprocess.SubprocessError, ValueError, KeyError):
                result['local_ai'] = {'status': 'unavailable'}
        for row in result['matches']:
            row['data'] = base64.b64encode(Path(row.pop('local')).read_bytes()).decode()
        return result


def main():
    os.umask(0o077)
    def interrupted(signum, frame):
        raise InterruptedError('interrupted')
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGHUP, interrupted)
    if os.environ.get('SSH_ORIGINAL_COMMAND'):
        raise ValueError('no_remote_commands')
    raw = sys.stdin.buffer.read(2049)
    if len(raw) > 2048:
        raise ValueError('request_too_large')
    value = json.loads(raw)
    validate_request(value)
    with open('/var/lib/yesenia-document-search/search.lock', 'a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError('busy')
        print(json.dumps(execute(value), ensure_ascii=False))


if __name__ == '__main__':
    try:
        main()
    except (ValueError, OSError, RuntimeError, subprocess.SubprocessError, KeyError):
        print(json.dumps({'status': 'failed', 'error': 'search_failed_or_busy'}))
        raise SystemExit(1)
