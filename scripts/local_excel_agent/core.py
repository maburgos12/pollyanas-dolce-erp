"""Closed Excel action contract and crash-safe local receipts; no model code runs."""
import contextlib
import fcntl
import hashlib
import io
import json
import math
import os
import re
import threading
import unicodedata
import uuid
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote, urlsplit

MAX_CELLS = 25
MAX_BACKUP = 64 * 1024 * 1024
ACTIVE = {'planning', 'proposed', 'backed_up', 'applying', 'uncertain'}
FUNCTIONS = {'SUM', 'ROUND', 'MIN', 'MAX', 'AVERAGE', 'IF', 'IFERROR', 'COUNT', 'COUNTA', 'ABS'}


class Rejected(ValueError):
    """Safe, user-visible contract rejection."""


def require(condition, message):
    if not condition:
        raise Rejected(message)


def exact_keys(value, keys):
    require(type(value) is dict and set(value) == set(keys), 'Campos del contrato incorrectos.')


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False)


def same_json(left, right):
    """JSON structural equality, numeric int/float equivalence but never bool/number."""
    if type(left) in {int, float} and type(right) in {int, float}:
        return left == right
    if type(left) is not type(right):
        return False
    if type(left) is dict:
        return left.keys() == right.keys() and all(same_json(left[k], right[k]) for k in left)
    if type(left) is list:
        return len(left) == len(right) and all(same_json(a, b) for a, b in zip(left, right))
    return left == right


def workbook_identity(url):
    require(isinstance(url, str) and len(url) <= 2048, 'Identidad de libro inválida.')
    parsed = urlsplit(url)
    require(parsed.scheme in {'file', 'https'} and not parsed.query and not parsed.fragment
            and not parsed.username and not parsed.password, 'Se requiere la ubicación exacta del libro.')
    path = unicodedata.normalize('NFC', unquote(parsed.path))
    require(path.startswith('/') and '..' not in path.split('/') and '\\' not in path
            and '\x00' not in path and path.lower().endswith('.xlsx'), 'Ruta de libro inválida.')
    require(parsed.scheme != 'file' or parsed.netloc in {'', 'localhost'}, 'Libro de red no autorizado.')
    return (parsed.scheme, parsed.netloc.lower() if parsed.scheme == 'https' else '', path)


def job_id(value):
    require(isinstance(value, str), 'Identificador inválido.')
    try:
        require(str(uuid.UUID(value)) == value, 'Se requiere UUID canónico.')
    except (ValueError, AttributeError):
        raise Rejected('Identificador inválido.') from None
    return value


def column(value):
    result = 0
    for c in value:
        result = result * 26 + ord(c) - 64
    return result


def dimensions(address, max_cells=MAX_CELLS):
    require(isinstance(address, str), 'Rango inválido.')
    match = re.fullmatch(r'([A-Z]{1,3})([1-9][0-9]{0,6})(?::([A-Z]{1,3})([1-9][0-9]{0,6}))?', address)
    require(match is not None, 'Usa un rango A1 rectangular sin hoja ni nombres.')
    c1, r1, c2, r2 = match.groups()
    a, b, c, d = column(c1), int(r1), column(c2 or c1), int(r2 or r1)
    require(1 <= a <= c <= 16384 and 1 <= b <= d <= 1048576
            and (c - a + 1) * (d - b + 1) <= max_cells, 'Rango fuera del límite autorizado.')
    return d - b + 1, c - a + 1


def scalar(value):
    return (type(value) in {str, int, float, bool} and
            (not isinstance(value, str) or len(value) <= 512) and
            (type(value) not in {float, int} or math.isfinite(value)))


def matrix(value, shape):
    rows, cols = shape
    require(type(value) is list and len(value) == rows and all(
        type(row) is list and len(row) == cols and all(scalar(v) for v in row)
        for row in value), 'Matriz de celdas inválida.')


def snapshot(value, shape):
    exact_keys(value, ['values', 'formulas'])
    matrix(value['values'], shape)
    matrix(value['formulas'], shape)


def validate_request(value, allowed):
    exact_keys(value, ['id', 'workbook', 'sheet', 'address', 'task', 'before'])
    job_id(value['id'])
    require(workbook_identity(value['workbook']) in allowed, 'Este libro no está autorizado.')
    require(isinstance(value['sheet'], str) and 0 < len(value['sheet']) <= 31 and
            not re.search(r'[\\/\[\]*?:\x00-\x1f]', value['sheet']), 'Hoja inválida.')
    shape = dimensions(value['address'])
    require(isinstance(value['task'], str) and 1 <= len(value['task']) <= 1200, 'Instrucción inválida.')
    snapshot(value['before'], shape)
    return value


def safe_formula(value):
    require(isinstance(value, str) and value.startswith('=') and len(value) <= 256, 'Fórmula inválida.')
    # Deliberately small pilot grammar: no strings, names, links, sheets or dynamic arrays.
    require(re.fullmatch(r'=[A-Za-z0-9_.$,:()+*/^<>= %\-]+', value) is not None, 'Fórmula fuera del catálogo.')
    text = value.upper().replace('$', '')
    for function in re.findall(r'([A-Z_][A-Z_0-9.]*)\s*\(', text):
        require(function in FUNCTIONS, 'Función no autorizada.')
    stripped = re.sub(r'([A-Z_][A-Z_0-9.]*)\s*(?=\()', '', text)
    for reference in re.findall(r'[A-Z]+[0-9]+(?::[A-Z]+[0-9]+)?', stripped):
        dimensions(reference, max_cells=1000)
    stripped = re.sub(r'[A-Z]+[0-9]+(?::[A-Z]+[0-9]+)?', '', stripped)
    require(re.search(r'[A-Z_:]', stripped) is None, 'Nombres o referencias no autorizados.')


def validate_plan(value, request):
    exact_keys(value, ['kind', 'data', 'expected', 'reason'])
    require(value['kind'] in {'values', 'formulas'}, 'Operación no autorizada.')
    shape = dimensions(request['address'])
    matrix(value['data'], shape)
    matrix(value['expected'], shape)
    require(isinstance(value['reason'], str) and 0 < len(value['reason']) <= 500, 'Justificación inválida.')
    for row in value['expected']:
        for cell in row:
            require(not (isinstance(cell, str) and cell.startswith(('#', '='))), 'Resultado esperado inválido.')
    if value['kind'] == 'values':
        require(same_json(value['expected'], value['data']), 'El valor escrito y esperado deben coincidir.')
        for row in value['data']:
            for cell in row:
                require(not (isinstance(cell, str) and cell.lstrip().startswith(('=', '+', '-', '@'))),
                        'No se permiten fórmulas como valores de texto.')
    else:
        for row in value['data']:
            for cell in row:
                safe_formula(cell)
    return value


def atomic_write(path, data):
    temporary = path.with_name(path.name + '.tmp')
    with open(temporary, 'wb', opener=lambda p, f: os.open(p, f, 0o600)) as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)
    descriptor = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


class Agent:
    def __init__(self, root, allowed):
        self.root = Path(root).resolve()
        self.jobs = self.root / 'jobs'
        self.jobs.mkdir(parents=True, mode=0o700, exist_ok=True)
        self.allowed = {workbook_identity(url) for url in allowed}
        require(bool(self.allowed), 'Sin libros autorizados.')
        self.mutex = threading.RLock()

    @contextlib.contextmanager
    def locked(self):
        with self.mutex, open(self.root / 'jobs.lock', 'a', opener=lambda p, f: os.open(p, f, 0o600)) as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield

    def read(self, identifier):
        try:
            return json.loads((self.jobs / job_id(identifier) / 'receipt.json').read_text())
        except FileNotFoundError:
            raise Rejected('Tarea inexistente.') from None

    def write(self, receipt):
        receipt['updated_at'] = datetime.now(timezone.utc).isoformat()
        atomic_write(self.jobs / receipt['id'] / 'receipt.json', canonical(receipt).encode())
        return receipt

    def propose(self, request, planner):
        validate_request(request, self.allowed)
        with self.locked():
            directory = self.jobs / request['id']
            if directory.exists():
                old = self.read(request['id'])
                require(same_json(old['request'], request), 'UUID usado para otra intención.')
                require(old['state'] != 'planning', 'Inferencia en curso o interrumpida; inspecciona el recibo.')
                return old
            for path in self.jobs.glob('*/receipt.json'):
                existing = json.loads(path.read_text())
                require(existing['state'] not in ACTIVE or
                        workbook_identity(existing['request']['workbook']) != workbook_identity(request['workbook']),
                        'Hay otra tarea activa o incierta en este libro; inspecciona su recibo.')
            directory.mkdir(mode=0o700)
            receipt = dict(id=request['id'], state='planning', request=request, provider='local-qwen8b')
            self.write(receipt)
            try:
                receipt['plan'] = validate_plan(planner(request), request)
                receipt['state'] = 'proposed'
            except Exception:
                receipt['state'] = 'rejected'
                self.write(receipt)
                raise
            return self.write(receipt)

    def backup(self, identifier, data):
        with self.locked():
            receipt = self.read(identifier)
            require(receipt['state'] == 'proposed', 'No se permite reemplazar el respaldo ni repetir la tarea.')
            require(0 < len(data) <= MAX_BACKUP, 'Respaldo fuera del límite de 64 MiB.')
            try:
                with zipfile.ZipFile(io.BytesIO(data)) as archive:
                    names = archive.namelist()
                    require('[Content_Types].xml' in names and 'xl/workbook.xml' in names,
                            'El respaldo no es un libro OOXML.')
                    require(len(names) == len(set(names)) and len(names) <= 20000 and
                            sum(i.file_size for i in archive.infolist()) <= 256 * 1024 * 1024,
                            'Respaldo OOXML fuera de límites.')
                    require(archive.testzip() is None, 'Respaldo OOXML corrupto.')
            except (zipfile.BadZipFile, RuntimeError, OSError):
                raise Rejected('Respaldo OOXML inválido.') from None
            path = self.jobs / identifier / 'before.xlsx'
            atomic_write(path, data)
            digest = hashlib.sha256(data).hexdigest()
            require(hashlib.sha256(path.read_bytes()).hexdigest() == digest, 'Falló la verificación del respaldo.')
            receipt.update(state='backed_up', backup=dict(sha256=digest, bytes=len(data), file='before.xlsx'))
            return self.write(receipt)

    def claim(self, identifier, before):
        with self.locked():
            receipt = self.read(identifier)
            require(receipt['state'] == 'backed_up', 'La escritura ya fue intentada o falta respaldo.')
            snapshot(before, dimensions(receipt['request']['address']))
            require(same_json(before, receipt['request']['before']), 'El rango cambió: descarta el plan y vuelve a leer.')
            path = self.jobs / identifier / 'before.xlsx'
            require(path.is_file() and hashlib.sha256(path.read_bytes()).hexdigest() == receipt['backup']['sha256'],
                    'Respaldo ausente o alterado.')
            receipt['state'] = 'applying'
            return self.write(receipt)

    def finish(self, identifier, result):
        with self.locked():
            receipt = self.read(identifier)
            require(receipt['state'] == 'applying', 'La tarea no admite otra confirmación.')
            # Any failed completion freezes this workbook for manual inspection, never replay.
            receipt['state'] = 'uncertain'
            try:
                exact_keys(result, ['saved', 'after'])
                require(result['saved'] is True, 'No se confirmó el guardado nativo.')
                snapshot(result['after'], dimensions(receipt['request']['address']))
                plan = receipt['plan']
                require(same_json(result['after']['values'], plan['expected']), 'Resultado distinto del esperado.')
                if plan['kind'] == 'formulas':
                    require(same_json(result['after']['formulas'], plan['data']), 'Fórmula distinta de la propuesta.')
                else:
                    require(same_json(result['after']['formulas'], plan['data']), 'Excel interpretó una fórmula inesperada.')
                receipt.update(state='succeeded', result=result)
            finally:
                self.write(receipt)
            return receipt

    def cancel(self, identifier):
        with self.locked():
            receipt = self.read(identifier)
            require(receipt['state'] in {'proposed', 'backed_up'}, 'No cancelar una escritura intentada: inspecciona.')
            receipt['state'] = 'cancelled'
            return self.write(receipt)

    def confirm_recovery(self, identifier, proof):
        with self.locked():
            receipt = self.read(identifier)
            require(receipt['state'] == 'succeeded', 'Primero debe terminar la prueba nativa.')
            exact_keys(proof, ['workbook', 'restored'])
            backup = self.jobs / identifier / 'before.xlsx'
            require(workbook_identity(proof['workbook']) == workbook_identity(backup.resolve().as_uri()),
                    'Abre en Excel el before.xlsx exacto de esta tarea.')
            require(same_json(proof['restored'], receipt['request']['before']), 'El respaldo abierto no conserva el estado anterior.')
            require(hashlib.sha256(backup.read_bytes()).hexdigest() == receipt['backup']['sha256'], 'Respaldo alterado.')
            receipt.update(recovery_verified=True, recovery=proof)
            return self.write(receipt)

    def uncertain(self, identifier):
        with self.locked():
            receipt = self.read(identifier)
            require(receipt['state'] == 'applying', 'No hay escritura intentada.')
            receipt['state'] = 'uncertain'
            return self.write(receipt)
