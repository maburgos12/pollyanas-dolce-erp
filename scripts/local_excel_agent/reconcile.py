"""Read-only reconciliation. No workbook exports, writes, saves or model decisions.

Native Mac cannot enumerate linkedWorkbooks (ExcelApiOnline 1.1). A completed
cell scan is always PARTIAL, including when zero cell differences are found.
"""
import hashlib
import io
import json
import math
import threading
import time
import zipfile
from datetime import date, datetime, time as datetime_time, timedelta
from pathlib import Path
from urllib.parse import quote

from .core import atomic_write, canonical, exact_keys, job_id, require, same_json, workbook_identity

OWNERS = {
 'CONSOLIDADO PRESUPUESTO 2027.xlsx': '82ABDB97-63E4-4899-BEF2-CFA331A7A11E',
 'PRESUPUESTO NÓMINA 2027.xlsx': 'E1070A5F-DF8C-4C0B-ABAA-6CE6EE0ACCDC',
 'PRESUPUESTO PRODUCCIÓN 2027.xlsx': '685A06F0-1161-4330-9E66-D090BBAAFE88',
 'PRESUPUESTO ADMINISTRACIÓN 2027.xlsx': '00308B6A-68DB-42C8-B9A5-08C25B229E17',
 'PRESUPUESTO LOGÍSTICA 2027.xlsx': '0E7AA468-2F28-40BF-BCFD-59293FBF2A32',
 'PRESUPUESTO DE GASTOS VENTAS 2027.xlsx': '45CF52A1-B54C-4298-AF8B-89463824D8FE',
 'PROYECCIÓN VENTAS 2027.xlsx': '707387BF-F891-4463-8C09-ADA8713858A3',
 'COMPRAS COSTO 2027.xlsx': '2B8FA481-8902-49DE-93C6-5ADD52E1EFCD',
}
MAX_CELLS = 2_000_000
MAX_NATIVE_CELLS = 8_000_000
BLOCK_CELLS = 2000
MAX_LOCAL = 32 * 1024 * 1024
TTL = 3600


def remote_books(directory):
    """Exact observed account/folder owners; independent from the writer allowlist."""
    directory = Path(directory).resolve()
    return [dict(name=name, remote_document_id=identifier, local_path=str(directory / name),
                 url='https://d.docs.live.net/34d24304b8d83f35/Presupuesto%202027/' + quote(name))
            for name, identifier in OWNERS.items()]


def metadata(value):
    exact_keys(value, ['isDirty', 'autoSave', 'sheets', 'externalTargets'])
    require(type(value['isDirty']) is bool and value['autoSave'] is True,
            'Se requiere estado de guardado verificable y Autoguardado activo.')
    require(value['externalTargets'] is None, 'La API nativa no acredita destinos externos.')
    sheets = value['sheets']
    require(type(sheets) is list and 0 < len(sheets) <= 100, 'Inventario de hojas inválido.')
    seen, ids, total = set(), set(), 0
    for sheet in sheets:
        exact_keys(sheet, ['id', 'name', 'visibility', 'row', 'col', 'rows', 'cols'])
        require(isinstance(sheet['name'], str) and 0 < len(sheet['name']) <= 31
                and sheet['name'] not in seen and isinstance(sheet['id'], str)
                and 0 < len(sheet['id']) <= 128 and sheet['id'] not in ids
                and sheet['visibility'] in {'Visible', 'Hidden', 'VeryHidden'}, 'Identidad de hoja inválida.')
        seen.add(sheet['name']); ids.add(sheet['id'])
        for k in ['row', 'col', 'rows', 'cols']:
            require(type(sheet[k]) is int and sheet[k] >= 0, 'Dimensiones inválidas.')
        require(sheet['row'] + sheet['rows'] <= 1048576 and sheet['col'] + sheet['cols'] <= 16384
                and bool(sheet['rows']) == bool(sheet['cols']), 'Dimensiones fuera de Excel.')
        total += sheet['rows'] * sheet['cols']
    require(total <= MAX_NATIVE_CELLS, 'Libro supera ocho millones de celdas; no se hará una lectura incompleta.')
    return value


def tiles(meta):
    for i, sheet in enumerate(meta['sheets']):
        width = min(sheet['cols'], BLOCK_CELLS)
        if not width:
            continue
        height = max(1, BLOCK_CELLS // width)
        for r in range(sheet['row'], sheet['row'] + sheet['rows'], height):
            for c in range(sheet['col'], sheet['col'] + sheet['cols'], width):
                yield (i, r, c, min(height, sheet['row'] + sheet['rows'] - r),
                       min(width, sheet['col'] + sheet['cols'] - c))


def read_bytes(path):
    require(path.is_file() and not path.is_symlink(), 'Falta el archivo canónico existente.')
    with path.open('rb') as handle:
        data = handle.read(MAX_LOCAL + 1)
    require(0 < len(data) <= MAX_LOCAL, 'Archivo local supera el límite de lectura.')
    return data


def source_snapshot(data):
    # openpyxl already belongs to this repository; loaded lazily, never runs macros.
    from openpyxl import load_workbook
    from openpyxl.utils.datetime import to_excel
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        require(sum(x.file_size for x in archive.infolist()) <= 512 * 1024 * 1024,
                'Archivo expandido supera el límite.')
    from openpyxl.worksheet.formula import ArrayFormula
    formula = load_workbook(io.BytesIO(data), read_only=False, data_only=False, keep_links=False)
    cached = load_workbook(io.BytesIO(data), read_only=False, data_only=True, keep_links=False)
    try:
        result = {}
        total = 0
        for ws in formula:
            # Sparse storage in pinned openpyxl 3.1.2. Public iter_rows expands a
            # format-only XFD96 into 1.5M empty objects. Never mutate this mapping.
            require(type(ws._cells) is dict, 'Cambió el contrato disperso de openpyxl.')
            total += len(ws._cells)
            require(total <= MAX_CELLS, 'La fuente local supera dos millones de celdas almacenadas.')
            cells = {}
            for cell in ws._cells.values():
                raw = cell.value
                if isinstance(raw, ArrayFormula):
                    raw = raw.text
                if raw is None and cell.number_format in {None, 'General'}:
                    continue
                require(raw is None or type(raw) in {int,float,str,bool,datetime,date,datetime_time,timedelta},
                        'Tipo de fórmula o dato no compatible; no se omitirá silenciosamente.')
                is_formula = cell.data_type == 'f'
                require(not is_formula or isinstance(raw,str) and raw.startswith('='), 'Fórmula matricial sin texto disponible.')
                cache = cached[ws.title].cell(cell.row,cell.column)
                val = cache.value if is_formula else raw
                if isinstance(val, (datetime,date,datetime_time,timedelta)):
                    val = to_excel(val, formula.epoch)
                if val is None and not is_formula:
                    val = ''
                cells[(cell.row - 1, cell.column - 1)] = dict(value=val,
                    formula=raw if is_formula else None, number_format=cell.number_format,
                    error=(cache.data_type if is_formula else cell.data_type) == 'e')
            result[ws.title] = dict(visibility={'visible':'Visible','hidden':'Hidden','veryHidden':'VeryHidden'}[ws.sheet_state], cells=cells)
        return result
    finally:
        formula.close(); cached.close()


def address(row, col):
    from openpyxl.utils.cell import get_column_letter
    return f'{get_column_letter(col + 1)}{row + 1}'


EMPTY = dict(value='', formula=None, number_format='General', error=False)


class Reconciler:
    def __init__(self, root, books):
        self.root = Path(root)
        self.root.mkdir(parents=True, mode=0o700, exist_ok=True)
        self.books = {workbook_identity(b['url']): b for b in books}
        self.sessions = {}
        self.lock = threading.Lock()

    def write(self, session):
        self.flush_differences(session)
        receipt = {k:v for k,v in session.items() if not k.startswith('_')}
        atomic_write(self.root / (receipt['id'] + '.json'), canonical(receipt).encode())
        return receipt

    def flush_differences(self, session):
        pending = session.get('_pending_differences', [])
        if pending:
            with (self.root / session['difference_file']).open('ab') as handle:
                handle.write(('\n'.join(canonical(x) for x in pending) + '\n').encode())
                handle.flush()
            pending.clear()

    def get(self, identifier):
        job_id(identifier)
        require(identifier in self.sessions, 'Lectura ausente o interrumpida; inicia otra sin reutilizar el recibo.')
        s = self.sessions[identifier]
        require(s['state'] == 'reading' and time.monotonic() - s['_started'] <= TTL, 'Lectura vencida o terminada.')
        require(hashlib.sha256(read_bytes(Path(s['_book']['local_path']))).hexdigest() == s['local_sha256'],
                'La fuente local cambió durante el cotejo; inicia una nueva lectura.')
        return s

    def start(self, request):
        exact_keys(request, ['id', 'workbook', 'metadata'])
        identifier = job_id(request['id']); meta = json.loads(canonical(metadata(request['metadata'])))
        key = workbook_identity(request['workbook'])
        require(key in self.books and key[0] == 'https', 'Original HTTPS no autorizado para lectura.')
        with self.lock:
            # A single memory snapshot at a time; never evict another active owner silently.
            for old in self.sessions.values():
                if old['state'] == 'reading' and time.monotonic() - old['_started'] > TTL:
                    old['state'] = 'expired'; self.write(old)
                    old['_source'] = {}
            require(not any(s['state'] == 'reading' for s in self.sessions.values()), 'Hay una lectura en curso; cancélala o termínala primero.')
            require(not (self.root / (identifier + '.json')).exists(), 'Identificador ya utilizado.')
            book = self.books[key]; data = read_bytes(Path(book['local_path']))
            source = source_snapshot(data)
            s = dict(id=identifier, state='reading', owner=book['name'], remote_document_id=book['remote_document_id'],
                     created_at=datetime.now().astimezone().isoformat(), source_path=book['local_path'],
                     workbook=request['workbook'], local_sha256=hashlib.sha256(data).hexdigest(), metadata=meta,
                     writes=0, fully_reconciled=False, live_unsaved=meta['isDirty'],
                     limitations=['La lectura viva no acredita guardado ni publicación; isDirty se conserva y debe permanecer estable.',
                                  'Destinos externos no disponibles en Excel para Mac.',
                                  'Presentación: solo formato numérico y visibilidad; sin estilos, gráficos, nombres ni objetos.',
                                  'Dos pasadas detectan cambios, pero no constituyen una instantánea atómica ni prueba de publicación en OneDrive.'],
                     counts=dict(input=0,formula=0,cached_result=0,number_format=0,sheet=0), differences=[],
                     omitted_samples=dict(input=0,formula=0,cached_result=0,number_format=0,sheet=0),
                     difference_file=identifier + '.differences.jsonl', _pending_differences=[],
                     _source=source, _book=book, _started=time.monotonic(), _plan=list(tiles(meta)),
                     _hashes=[], _first=0, _second=0)
            atomic_write(self.root / s['difference_file'], b'')
            self.sessions[identifier] = s
            return self.write(s) | dict(blocks=len(s['_plan']))

    def block(self, identifier, request):
        exact_keys(request, ['pass_', 'index', 'data'])
        with self.lock:
            s = self.get(identifier)
            pass_, index, data = request['pass_'], request['index'], request['data']
            require(type(pass_) is int and pass_ in {1,2} and type(index) is int and
                    0 <= index < len(s['_plan']), 'Bloque fuera del plan.')
            require(index == s['_first' if pass_ == 1 else '_second'] and
                    (pass_ == 1 or s['_first'] == len(s['_plan'])), 'Bloque repetido, omitido o fuera de orden.')
            exact_keys(data, ['sheet','row','col','values','formulas','valueTypes','numberFormat'])
            i,r,c,h,w = s['_plan'][index]
            require((data['sheet'],data['row'],data['col']) == (i,r,c), 'Bloque de otra hoja o dirección.')
            for key in ['values','formulas','valueTypes','numberFormat']:
                mat = data[key]
                require(type(mat) is list and len(mat) == h and all(type(row) is list and len(row) == w for row in mat), 'Matriz de lectura incompleta.')
                for row in mat:
                    require(all(type(v) in {str,int,float,bool} and (not isinstance(v,str) or len(v)<=32767)
                                and (type(v) not in {int,float} or math.isfinite(v)) for v in row), 'Dato de celda no compatible.')
            digest = hashlib.sha256(canonical(data).encode()).hexdigest()
            if pass_ == 2:
                if digest != s['_hashes'][index]:
                    s['state'] = 'aborted'; self.write(s); s['_source'] = {}
                    require(False, 'El libro cambió entre pasadas; no hay cotejo válido.')
                s['_second'] += 1
            else:
                sheet = s['metadata']['sheets'][i]['name']
                local = s['_source'].get(sheet, dict(cells={}))['cells']
                for y in range(h):
                    for x in range(w):
                        v,f = data['values'][y][x], data['formulas'][y][x]
                        actual = dict(value=v, formula=f if isinstance(f,str) and f.startswith('=') and not same_json(v,f) else None,
                                      number_format=data['numberFormat'][y][x], error=data['valueTypes'][y][x]=='Error')
                        self.compare(s,sheet,r+y,c+x,local.get((r+y,c+x),EMPTY),actual)
                s['_hashes'].append(digest); s['_first'] += 1
            self.flush_differences(s)
            return dict(id=identifier, accepted=index, pass_=pass_)

    def difference(self,s,kind,sheet,where,before,after):
        # Full evidence is streamed per block to a private journal; UI/JSON keep
        # only bounded examples. No differences are normalized or discarded.
        require(sum(s['counts'].values()) < 2000000, 'Demasiadas diferencias; el cotejo no se declarará completo.')
        s['counts'][kind] += 1
        difference = dict(kind=kind,sheet=sheet,address=where,local=before,original=after)
        s['_pending_differences'].append(difference)
        if s['counts'][kind] <= 1000:
            s['differences'].append(difference)
        else:
            s['omitted_samples'][kind] += 1

    def compare(self,s,sheet,r,c,before,after):
        where = address(r,c)
        if not same_json(before['formula'],after['formula']):
            self.difference(s,'formula',sheet,where,before,after)
        elif not same_json(before['value'],after['value']) or before['error'] != after['error']:
            self.difference(s,'cached_result' if before['formula'] else 'input',sheet,where,before,after)
        if before['number_format'] != after['number_format']:
            self.difference(s,'number_format',sheet,where,before['number_format'],after['number_format'])

    def finish(self,identifier,request):
        exact_keys(request, ['workbook','metadata','changed'])
        with self.lock:
            s = self.get(identifier)
            require(request['changed'] is False and request['workbook'] == s['workbook'] and
                    same_json(metadata(request['metadata']),s['metadata']), 'Cambió la identidad, guardado o inventario de hojas.')
            require(s['_first'] == s['_second'] == len(s['_plan']), 'Faltan bloques o segunda pasada.')
            remote = {x['name']:x for x in s['metadata']['sheets']}
            for name in s['_source'].keys() | remote.keys():
                left,right = s['_source'].get(name),remote.get(name)
                if left is None or right is None or left['visibility'] != right['visibility']:
                    self.difference(s,'sheet',name,None, None if left is None else left['visibility'],
                                    None if right is None else right['visibility'])
                if left:
                    for (r,c),cell in left['cells'].items():
                        if right is None or not (right['row']<=r<right['row']+right['rows'] and right['col']<=c<right['col']+right['cols']):
                            self.compare(s,name,r,c,cell,EMPTY)
            s['state'] = 'cells_compared_partial'
            s['completed_at'] = datetime.now().astimezone().isoformat()
            result = self.write(s)
            s['_source'] = {}; s['_hashes'] = []
            return result

    def cancel(self, identifier):
        with self.lock:
            job_id(identifier)
            require(identifier in self.sessions, 'Lectura ausente.')
            s=self.sessions[identifier]
            require(s['state']=='reading', 'Lectura ya terminada.')
            s['state']='cancelled'; s['_source']={}; s['_hashes']=[]
            return self.write(s)

    def review(self, identifier):
        from .planner import REMOTE_CURL, strict_json
        import subprocess
        with self.lock:
            job_id(identifier)
            require(identifier in self.sessions, 'Recibo de lectura ausente.')
            s = self.sessions[identifier]
            require(s['state'] == 'cells_compared_partial' and 'local_review' not in s, 'Revisión no disponible o ya intentada.')
            s['local_review'] = dict(state='running', model='pastelerias-qwen3-8b', sent='counts_only')
            self.write(s)
            counts = dict(s['counts'])
        payload = dict(model='pastelerias-qwen3-8b', temperature=0, max_tokens=180, stream=False,
            response_format=dict(type='json_object'), chat_template_kwargs=dict(enable_thinking=False),
            messages=[dict(role='system', content='Eres revisor local sin herramientas. Devuelve solo {"summary":"texto breve en español"}. '
                'Solo recibes conteos de diferencias de celdas entre un original OneDrive y su archivo local. '
                'Nunca decidas qué versión prevalece. Los destinos externos y otros estilos siguen sin comprobarse. '
                'No declares conciliación completa ni propongas escribir. /no_think'),
                dict(role='user', content=canonical(counts))])
        try:
            result = subprocess.run(['ssh','-T','-o','BatchMode=yes','-o','StrictHostKeyChecking=yes',
                '-o','ConnectTimeout=8','pastelerias-mac-ia-02',REMOTE_CURL], input=canonical(payload).encode(),
                capture_output=True,timeout=195,check=False)
            require(result.returncode == 0 and len(result.stdout)<=100000, 'Qwen local no disponible.')
            response = strict_json(result.stdout.decode())
            require(type(response.get('choices')) is list and len(response['choices'])==1, 'Respuesta de revisión inválida.')
            message = strict_json(response['choices'][0]['message']['content'])
            exact_keys(message,['summary'])
            require(isinstance(message['summary'],str) and 0<len(message['summary'])<=800, 'Resumen local inválido.')
            review = dict(state='reviewed',model='pastelerias-qwen3-8b',sent='counts_only',advisory=True,**message)
        except (ValueError,KeyError,TypeError,UnicodeError,OSError,subprocess.TimeoutExpired):
            review = dict(state='failed',model='pastelerias-qwen3-8b',sent='counts_only',advisory=True,
                          error='No se obtuvo revisión Qwen válida; cotejo determinístico conservado, sin alternativa de nube.')
        with self.lock:
            s['local_review'] = review
            return self.write(s)
