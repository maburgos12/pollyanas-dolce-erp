#!/usr/bin/env python3
"""Bounded November Point/Excel worker; SSH carries data, never model commands."""
import argparse
import base64
from contextlib import contextmanager
from decimal import Decimal, ROUND_HALF_UP
from datetime import datetime, timezone
import fcntl
import hashlib
from io import BytesIO
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from uuid import UUID

import openpyxl

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.point_excel_month import digest, make_plan, number, write_copy
from pos_bridge.services.sales_category_report_service import PointSalesCategoryReportService as Reports

CANONICAL = Path.home() / 'Library/CloudStorage/OneDrive-Personal 2/Presupuesto 2026/PROYECCIÓN VENTAS 2026 AUTORIZADA.xlsx'
BRANCHES = ('MATRIZ', 'LEYVA', 'PAYAN', 'GLORIAS', 'COLOSIO', 'NIO', 'EL TUNEL', 'GUAMUCHIL', 'BAMOA', 'SINALOA')
CHECKS = {'saved', 'preserved', 'native_recalculated', 'source_unchanged_before_publish', 'no_unknown_products', 'formula_errors_empty'}
MAX_RESPONSE = 6 * 1024 * 1024

# Only native workbook operations: no shell, UI events, links refresh or macros.
EXCEL_SCRIPT = r'''on run argv
 set operation to item 1 of argv
 set targetPath to item 2 of argv
 set targetAlias to POSIX file targetPath as alias
 set hfsPath to targetAlias as text
 set targetName to item 3 of argv
 set allowedCloudURL to item 4 of argv
 with timeout of 240 seconds
 tell application "Microsoft Excel"
  if exists workbook targetName then
   set existingBook to workbook targetName
   set bookPath to full name of existingBook
   if bookPath is not targetPath and bookPath is not hfsPath and (allowedCloudURL is "" or bookPath is not allowedCloudURL) then error "workbook_identity_mismatch"
   if saved of existingBook is false then error "excel_unsaved_changes"
   if operation is "close_saved" then
    close existingBook saving no
    return "closed_saved"
   else
    error "candidate_already_open"
   end if
  end if
  if operation is "close_saved" then return "not_open"
  if operation is not "recalculate" then error "invalid_native_operation"
  set candidateBook to open workbook workbook file name targetPath update links do not update links read only false ignore read only recommended true
  if read only of candidateBook then error "candidate_read_only"
  repeat with sheetIndex from 1 to count of worksheets of candidateBook
   calculate worksheet sheetIndex of candidateBook
  end repeat
  calculate worksheet "GENERAL" of candidateBook
  save candidateBook
  close candidateBook saving no
  return "recalculated_saved_closed"
 end tell
 end timeout
end run'''


def money(value):
    return str(number(value).quantize(Decimal('.01'), rounding=ROUND_HALF_UP))


def private_json(path, value):
    path = Path(path)
    tmp = path.with_name(path.name + '.tmp')
    with os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), 'w') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(tmp, path)


def native_excel(operation, path):
    if operation not in {'close_saved', 'recalculate'}:
        raise ValueError('invalid_native_operation')
    resolved = Path(path).resolve()
    cloud = 'https://d.docs.live.net/34d24304b8d83f35/Presupuesto 2026/PROYECCIÓN VENTAS 2026 AUTORIZADA.xlsx' if resolved == CANONICAL.resolve() else ''
    result = subprocess.run(['/usr/bin/osascript', '-e', EXCEL_SCRIPT, operation, str(resolved), resolved.name, cloud],
                            capture_output=True, text=True, timeout=250, check=False)
    if result.returncode:
        # AppleEvents can fail after a save; the source is never published on this path.
        raise RuntimeError('native_excel_failed')
    if result.stdout.strip() not in {'closed_saved', 'not_open', 'recalculated_saved_closed'}:
        raise RuntimeError('native_excel_unverified')
    return result.stdout.strip()


def remote(config, action, payload):
    if action not in {'claim', 'reports', 'authorize', 'finish'}:
        raise ValueError('invalid_remote_action')
    result = subprocess.run(['ssh', '-T', '-oBatchMode=yes', '-oStrictHostKeyChecking=yes',
                             '-F', str(config['ssh_config']), 'erp-point-excel', action],
                            input=json.dumps(payload), capture_output=True, text=True, timeout=420)
    if result.returncode or len(result.stdout.encode()) > MAX_RESPONSE:
        raise RuntimeError('erp_transport_failed')
    return json.loads(result.stdout)


def unpack_bundle(bundle, directory):
    if bundle.get('profile') != 'ventas2026' or bundle.get('period') != '2026-11':
        raise ValueError('unsupported_profile_or_period')
    records = bundle.get('reports')
    if not isinstance(records, list) or len(records) != len(BRANCHES):
        raise ValueError('incomplete_branch_scope')
    if sorted(r.get('branch', '') for r in records) != sorted(BRANCHES):
        raise ValueError('incomplete_branch_scope')
    aggregate = bundle.get('aggregate')
    if not isinstance(aggregate, dict) or aggregate.get('branch') != 'ALL':
        raise ValueError('missing_aggregate')
    result = []
    for index, record in enumerate(records + [aggregate]):
        if (record.get('start_date'), record.get('end_date'), record.get('credit_scope'),
                record.get('filters_verified')) != ('2026-11-01', '2026-11-30', 'all', True):
            raise ValueError('invalid_point_scope')
        encoded = record.get('content_base64')
        if not isinstance(encoded, str) or len(encoded) > 700000:
            raise ValueError('report_too_large')
        data = base64.b64decode(encoded, validate=True)
        if not data or len(data) > 512 * 1024 or digest(data) != record.get('sha256'):
            raise ValueError('invalid_report_hash')
        path = directory / f'point-{index}.xls'
        with path.open('xb') as stream:
            stream.write(data)
        result.append({k: v for k, v in record.items() if k != 'content_base64'} | {'path': str(path)})
    return result[:-1], result[-1]


def verify_saved(before, after, plan):
    """Compare formulas/literals, all input cells, cached totals and affected errors."""
    source = openpyxl.load_workbook(BytesIO(before), read_only=True, data_only=False)
    saved = openpyxl.load_workbook(BytesIO(after), read_only=True, data_only=False)
    values = openpyxl.load_workbook(BytesIO(after), read_only=True, data_only=True)
    expected = {c['cell']: number(c['after']) for c in plan['changes']}
    def comparable(value):
        return (value.text, value.ref) if isinstance(value, openpyxl.worksheet.formula.ArrayFormula) else value
    try:
        if source.sheetnames != saved.sheetnames:
            raise ValueError('changed_workbook_sheets')
        found = set()
        for left in source:
            right = saved[left.title]
            if (left.max_row, left.max_column) != (right.max_row, right.max_column):
                raise ValueError('changed_workbook_dimensions')
            for row_number, (a, b) in enumerate(zip(left.iter_rows(), right.iter_rows()), 1):
                for column_number, (old, new) in enumerate(zip(a, b), 1):
                    address = f"{openpyxl.utils.get_column_letter(column_number)}{row_number}"
                    if left.title == 'PRODUCTOS POINT' and address in expected:
                        if new.data_type in {'f', 'e'} or abs(number(new.value) - expected[address]) > Decimal('.000000001'):
                            raise ValueError('saved_input_mismatch')
                        found.add(address)
                    elif comparable(old.value) != comparable(new.value):
                        raise ValueError('changed_unrelated_cell')
        if found != set(expected):
            raise ValueError('saved_input_missing')
        branches = []
        for control in plan['controls']:
            branch = control['branch']
            row = 153 if branch == 'GUAMUCHIL' else 151 if branch in {'BAMOA', 'SINALOA'} else 152
            sheet = values[branch]
            amount, quantity = number(sheet.cell(row, 119).value), number(sheet.cell(row, 118).value)
            if money(amount) != money(control['point_total']) or quantity != number(control['quantity']):
                raise ValueError('branch_total_mismatch')
            branches.append({'branch': branch, 'point_amount': money(control['point_total']), 'excel_amount': money(amount),
                             'point_quantity': control['quantity'], 'excel_quantity': str(quantity)})
        for name in ('GENERAL',) + BRANCHES:
            sheet = values[name]
            for cols in ((118, 119), (139, 151)):
                for row in sheet.iter_rows(min_row=1, max_row=157, min_col=cols[0], max_col=cols[1]):
                    if any(c.data_type == 'e' for c in row):
                        raise ValueError('formula_error')
        general = values['GENERAL']
        return branches, number(general['DO152'].value), number(general['DN152'].value)
    finally:
        source.close()
        saved.close()
        values.close()


@contextmanager
def file_lock(path):
    with Path(path).open('a') as stream:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def execute_job(job, bundle, workbook, directory, authorize, native=native_excel, native_candidate=None):
    """Only caller-private config selects the workbook; remote input cannot select a path."""
    if job.get('profile') != 'ventas2026' or job.get('period') != '2026-11' or bundle.get('job_id') != job['job_id']:
        raise ValueError('invalid_job')
    UUID(str(job['job_id']))
    if Path(workbook).is_symlink():
        raise ValueError('workbook_symlink_not_allowed')
    workbook = Path(workbook).resolve(strict=True)
    reports, aggregate = unpack_bundle(bundle, directory)
    native('close_saved', workbook)
    original = workbook.read_bytes()
    backup = directory / 'RESPALDO.xlsx'
    with backup.open('xb') as stream:
        stream.write(original)
        stream.flush()
        os.fsync(stream.fileno())
    manifest = {'period': '2026-11', 'amount_field': 'Venta', 'workbook_sha256': digest(original), 'reports': reports}
    plan = make_plan(original, manifest)
    private_json(directory / 'PLAN.json', plan)
    all_report = Reports.parse_report(report_path=aggregate['path'])
    all_amount = sum((number(r['Venta']) for r in all_report.rows), Decimal(0))
    all_quantity = sum((number(r['Cantidad']) for r in all_report.rows), Decimal(0))
    detail = sum((number(c['detail_total']) for c in plan['controls']), Decimal(0))
    quantity = sum((number(c['quantity']) for c in plan['controls']), Decimal(0))
    if not all_report.rows or money(all_amount) != money(all_report.summary['venta']) or money(detail) != money(all_amount) or quantity != all_quantity:
        raise ValueError('aggregate_mismatch')
    candidate = directory / 'REVISION-NOVIEMBRE-2026.xlsx'
    write_copy(original, plan, candidate)
    native_path = Path(native_candidate) if native_candidate is not None else candidate
    if native_path != candidate:
        if native_path.name != 'REVISION-NOVIEMBRE-2026.xlsx' or native_path.is_symlink():
            raise ValueError('invalid_native_candidate')
        if native_path.parent.stat().st_mode & 0o077:
            raise ValueError('native_candidate_directory_not_private')
        if native_path.exists():
            if not native_path.is_file() or native_path.stat().st_mode & 0o077:
                raise ValueError('native_candidate_not_private')
            native('close_saved', native_path)
            previous = native_path.read_bytes()
            (directory / 'CANDIDATO-ANTERIOR.xlsx').write_bytes(previous)
        # Keep the selected file inode: macOS per-file sandbox permission is persistent.
        flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, 'O_NOFOLLOW', 0)
        with os.fdopen(os.open(native_path, flags, 0o600), 'wb') as stream:
            stream.write(candidate.read_bytes())
            stream.flush()
            os.fsync(stream.fileno())
    native('recalculate', native_path)
    recalculated = native_path.read_bytes()
    if native_path != candidate:
        candidate.write_bytes(recalculated)
    branches, excel_amount, excel_quantity = verify_saved(original, recalculated, plan)
    if money(excel_amount) != money(all_amount) or excel_quantity != all_quantity:
        raise ValueError('general_total_mismatch')
    publish = bool(plan['changes'])
    if not publish:
        try:
            _, original_amount, original_quantity = verify_saved(original, original, plan)
            publish = money(original_amount) != money(all_amount) or original_quantity != all_quantity
        except ValueError as exc:
            if str(exc) not in {'branch_total_mismatch', 'formula_error', 'Missing or boolean numeric value', 'Invalid numeric value'}:
                raise
            publish = True
    hashes = [{'branch': r['branch'], 'sha256': r['sha256']} for r in reports + [aggregate]]
    receipt = {'schema_version': 1, 'profile': 'ventas2026', 'period': '2026-11',
               'workbook_before_sha256': digest(original),
               'workbook_after_sha256': digest(recalculated if publish else original),
               'backup_sha256': digest(backup.read_bytes()), 'reports': hashes, 'branches': branches,
               'totals': {'point_amount': money(all_amount), 'excel_amount': money(excel_amount),
                          'point_quantity': str(all_quantity), 'excel_quantity': str(excel_quantity)},
               'checks': {k: True for k in CHECKS}, 'error': None}
    if not authorize(receipt):
        raise ValueError('publication_not_authorized')
    native('close_saved', workbook)
    if receipt.get('authorization_expires_at') and datetime.now(timezone.utc) >= datetime.fromisoformat(receipt['authorization_expires_at']):
        raise ValueError('publication_authorization_expired')
    if workbook.read_bytes() != original:
        raise ValueError('source_changed_before_publish')
    # A no-op preserves the original bytes; native recalculation was verified on the copy.
    if publish:
        private_json(directory / 'PUBLICACION-INTENTO.json', receipt)
        with tempfile.NamedTemporaryFile(prefix='.point-excel-', suffix='.xlsx', dir=workbook.parent, delete=False) as stream:
            publication = Path(stream.name)
            stream.write(recalculated)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            shutil.copystat(workbook, publication)
            if workbook.read_bytes() != original:
                raise ValueError('source_changed_before_publish')
            if receipt.get('authorization_expires_at') and datetime.now(timezone.utc) >= datetime.fromisoformat(receipt['authorization_expires_at']):
                raise ValueError('publication_authorization_expired')
            os.replace(publication, workbook)
        finally:
            publication.unlink(missing_ok=True)
    else:
        receipt['workbook_after_sha256'] = digest(original)
    if digest(workbook.read_bytes()) != receipt['workbook_after_sha256']:
        raise ValueError('published_hash_mismatch')
    private_json(directory / 'RECIBO.json', receipt)
    return receipt


def run_once(config):
    workbook = Path(config['workbook']).expanduser().resolve(strict=True)
    if workbook != CANONICAL.resolve(strict=True):
        raise ValueError('workbook_not_allowlisted')
    state = Path(config['state_dir']).expanduser()
    state.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(state, 0o700)
    with file_lock(state / 'worker.lock'):
        pending = state / 'pending.json'
        if pending.exists():
            saved = json.loads(pending.read_text())
            if 'finish' not in saved:
                raise RuntimeError('interrupted_job_requires_review')
            result = remote(config, 'finish', saved['finish'])
            pending.unlink()
            return result
        job = remote(config, 'claim', {}).get('job')
        if job is None:
            return {'status': 'idle'}
        job_id = str(UUID(str(job['job_id'])))
        if job.get('profile') != 'ventas2026' or job.get('period') != '2026-11':
            raise ValueError('invalid_job')
        directory = state / job_id
        directory.mkdir(mode=0o700, exist_ok=False)
        private_json(pending, {'job': job, 'directory': str(directory)})
        def authorize(receipt):
            result = remote(config, 'authorize', {'job_id': job_id, 'lease': job['lease'],
                                                  **{k: receipt[k] for k in ('workbook_before_sha256', 'workbook_after_sha256', 'reports')}})
            if result.get('authorized') is not True or not isinstance(result.get('authorization'), str):
                return False
            UUID(result['authorization'])
            expiry = datetime.fromisoformat(result['expires_at'].replace('Z', '+00:00'))
            if expiry.tzinfo is None or expiry <= datetime.now(timezone.utc):
                return False
            receipt['authorization'] = result['authorization']
            receipt['authorization_expires_at'] = expiry.isoformat()
            return True
        try:
            bundle = remote(config, 'reports', {'job_id': job_id, 'lease': job['lease']})
            receipt = execute_job(job, bundle, workbook, directory, authorize, native_candidate=state / 'REVISION-NOVIEMBRE-2026.xlsx')
            finish = {'job_id': job_id, 'lease': job['lease'], 'status': 'completed', 'receipt': receipt}
        except Exception as exc:
            code = str(exc) if isinstance(exc, ValueError) else 'worker_failed_requires_review'
            if not code.replace('_', '').isalnum() or len(code) > 80:
                code = 'validation_failed'
            finish = {'job_id': job_id, 'lease': job['lease'], 'status': 'blocked',
                      'receipt': {'schema_version': 1, 'profile': 'ventas2026', 'period': '2026-11', 'error': code}}
        private_json(pending, {'finish': finish})
        result = remote(config, 'finish', finish)
        pending.unlink()
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', required=True, type=Path)
    args = parser.parse_args()
    try:
        config = json.loads(args.config.read_text())
        result = run_once(config)
        print(json.dumps({'status': result.get('status', 'reported')}))
    except Exception:
        # Private files retain evidence; logs never contain leases, file paths or credentials.
        print(json.dumps({'status': 'blocked', 'reason': 'worker_requires_review'}))
        raise SystemExit(1)


if __name__ == '__main__':
    main()
