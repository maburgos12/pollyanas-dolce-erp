#!/usr/bin/env python3
"""Read-only document search on the management Mac; local AI receives minimal evidence."""
import argparse
import base64
import datetime
import hashlib
import gzip
import json
import os
from pathlib import Path, PureWindowsPath
import re
import subprocess
import sys
import tempfile
import time
import unicodedata

ROOTS = tuple('C:/Users/USUARIO/' + p for p in ('Downloads', 'OneDrive/Documentos', 'OneDrive/Escritorio'))
MONTHS = 'enero febrero marzo abril mayo junio julio agosto septiembre octubre noviembre diciembre'.split()
STOP = set('busca buscar encuentra encontrar dame la el los las un una de del en para mas reciente actualizada actualizado fiscal situacion constancia csf ine ife credencial identificacion'.split())


def normalize(value):
    return ''.join(c for c in unicodedata.normalize('NFKD', value.lower()) if not unicodedata.combining(c))


def parse_query(value):
    if not isinstance(value, str) or not 1 <= len(value) <= 300 or not re.fullmatch(r'[\w\s.,-]+', value):
        raise ValueError('Consulta inválida: usa palabras, sin comandos ni rutas')
    words = re.findall(r'\w+', normalize(value))
    kind = 'identity' if set(words) & {'ine', 'ife', 'credencial', 'identificacion'} else 'fiscal' if 'constancia' in words or 'csf' in words else 'document'
    terms = list(dict.fromkeys(w for w in words if w not in STOP))
    if not terms or len(terms) > 8:
        raise ValueError('Indica una persona, empresa o documento específico')
    return {'kind': kind, 'terms': terms}


def validate_path(value):
    path = PureWindowsPath(value)
    if '..' in path.parts or ':' in ''.join(path.parts[1:]) or path.suffix.lower() != '.pdf':
        raise ValueError('Ruta fuera de alcance')
    if not any(path.is_relative_to(PureWindowsPath(root)) for root in ROOTS):
        raise ValueError('Ruta fuera de alcance')
    return str(path)


def decode_file(value):
    raw = base64.b64decode(value['data'], validate=True)
    if len(raw) > 2_000_000 or not raw.startswith(b'%PDF-') or hashlib.sha256(raw).hexdigest().upper() != value['sha256'].upper():
        raise ValueError('Documento inválido o hash diferente del original')
    return raw


def inspect_text(text, query, name=''):
    normalized = re.sub(r'\s+', ' ', normalize(text))
    match = all(re.search(r'\b' + re.escape(term) + r'\b', normalized) for term in query['terms'])
    kind_match = ('credencial para votar' in normalized or 'instituto nacional electoral' in normalized or 'instituto federal electoral' in normalized) if query['kind'] == 'identity' else ('constancia de situacion fiscal' in normalized) if query['kind'] == 'fiscal' else True
    issued = None
    if query['kind'] == 'fiscal':
        dates = re.findall(r'\ba\s+(\d{1,2})\s+de\s+(' + '|'.join(MONTHS) + r')\s+de\s+(20\d{2})\b', normalized)
        if dates:
            day, month, year = dates[0]
            try:
                issued = datetime.date(int(year), MONTHS.index(month) + 1, int(day)).isoformat()
            except ValueError:
                pass
    name_type = query['kind'] == 'identity' and bool(re.search(r'credencial|\bine\b|\bife\b|identifica', normalize(name)))
    return {'identity_match': bool(match and (kind_match or name_type)), 'type_confirmed': bool(kind_match), 'issued': issued}


def summary_evidence(matches):
    # Document contents, addresses and identification numbers never enter the model prompt.
    rows = [{'archivo': r['name'][:90], 'coincidencia_textual': r['identity_match'], 'tipo_confirmado': r.get('type_confirmed', False), 'emision': r['issued']} for r in matches[:4]]
    text = 'Búsqueda documental de solo lectura. Coincidencias de palabras: ' + json.dumps(rows, ensure_ascii=False) + '. Tipo false requiere revisión visual. Emisión null no comprobada. Guardado no acredita vigencia.'
    while len(text.encode()) > 1000:
        rows.pop()
        text = 'Coincidencias de palabras (lista acotada): ' + json.dumps(rows, ensure_ascii=False) + '. Tipo false requiere revisión visual. Emisión null: no comprobada; guardado no acredita vigencia.'
    return {'text': text}


# Parameters are base64 JSON data, never PowerShell source interpolation.
REMOTE = r'''
[Console]::OutputEncoding=[System.Text.Encoding]::UTF8
$ErrorActionPreference='Stop'
$roots=@('C:\Users\USUARIO\Downloads','C:\Users\USUARIO\OneDrive\Documentos','C:\Users\USUARIO\OneDrive\Escritorio')
function SafeFile($p) {
  $f=Get-Item -LiteralPath $p
  if($f.PSIsContainer -or $f.Extension -ne '.pdf' -or $f.Length -gt 2000000){throw 'invalid_file'}
  $ok=$false
  foreach($r in $roots){if($f.FullName.StartsWith($r+'\',[StringComparison]::OrdinalIgnoreCase)){$ok=$true}}
  if(!$ok -or $p -match '(^|[\\/])\.\.([\\/]|$)' -or $p.Substring(3).Contains(':')){throw 'outside_roots'}
  $walk=$f
  while($walk){if($walk.LinkType){throw 'filesystem_link'}; $walk=if($walk.PSIsContainer){$walk.Parent}else{$walk.Directory}}
  if(([long]$f.Attributes -band 4096) -or ([long]$f.Attributes -band 4194304) -or ([long]$f.Attributes -band 262144)){throw 'cloud_only'}
  return $f
}
if($request.action -eq 'read_many') {
  if(@($request.paths).Count -gt 16){throw 'file_limit'}
  Add-Type -TypeDefinition @'
using System;
using System.Text;
using System.Runtime.InteropServices;
public static class YeseniaReaderPath {
 [DllImport("kernel32.dll", CharSet=CharSet.Unicode, SetLastError=true)]
 public static extern uint GetFinalPathNameByHandle(IntPtr h, StringBuilder b, uint size, uint flags);
}
'@
  $budget=0
  @(foreach($p in $request.paths){
    try {
      $f=SafeFile $p
      if($budget+$f.Length -gt 8000000){throw 'byte_budget'}
      $stream=[IO.File]::Open($f.FullName,[IO.FileMode]::Open,[IO.FileAccess]::Read,[IO.FileShare]::ReadWrite)
      try {
        $buffer=New-Object Text.StringBuilder 8192
        $size=[YeseniaReaderPath]::GetFinalPathNameByHandle($stream.SafeFileHandle.DangerousGetHandle(),$buffer,8192,0)
        if($size -eq 0 -or $size -ge 8192){throw 'outside_roots'}
        $actual=$buffer.ToString()
        if($actual.StartsWith('\\?\')){$actual=$actual.Substring(4)}
        $inside=$false
        foreach($root in $roots){if($actual.StartsWith($root+'\',[StringComparison]::OrdinalIgnoreCase)){$inside=$true}}
        if(!$inside -or $stream.Length -gt 2000000 -or $budget+$stream.Length -gt 8000000){throw 'outside_roots'}
        $bytes=New-Object byte[] $stream.Length
        $offset=0
        while($offset -lt $bytes.Length){$count=$stream.Read($bytes,$offset,$bytes.Length-$offset);if($count -eq 0){throw 'file_changed'};$offset+=$count}
      } finally {$stream.Dispose()}
      $budget+=$bytes.Length
      if($bytes.Length -gt 2000000 -or $budget -gt 8000000){throw 'byte_budget'}
      $hash=[BitConverter]::ToString([Security.Cryptography.SHA256]::Create().ComputeHash($bytes)).Replace('-','')
      @{path=$p;data=[Convert]::ToBase64String($bytes);sha256=$hash}
    } catch {
      $reason=if($_.Exception.Message -in @('cloud_only','filesystem_link','outside_roots','invalid_file','byte_budget')){$_.Exception.Message}else{'read_failed'}
      @{path=$p;error=$reason}
    }
  }) | ConvertTo-Json -Depth 4 -Compress
} elseif($request.action -eq 'list') {
  $watch=[Diagnostics.Stopwatch]::StartNew(); $script:limited=$false; $script:errors=0; $script:seen=0
  $items=@(foreach($root in $roots){
    $errs=@()
    Get-ChildItem -LiteralPath $root -File -Depth 3 -ErrorAction SilentlyContinue -ErrorVariable errs | ForEach-Object {
      $script:seen++
      if($watch.Elapsed.TotalSeconds -gt 30 -or $script:seen -gt 100000){$script:limited=$true; throw 'search_limit'}
      if($_.Extension -eq '.pdf' -and $_.Length -le 2000000){
        $n=$_.Name.ToLowerInvariant().Normalize([Text.NormalizationForm]::FormD) -replace '\p{M}',''
        $type=if($request.kind -eq 'identity'){$n -match 'credencial|identifica|\bine\b|\bife\b'}elseif($request.kind -eq 'fiscal'){$n -match 'constancia|situaci.n|\bcsf\b|^sat'}else{$true}
        $hits=@($request.terms | Where-Object {$n.Contains($_)}).Count
        if($type -and ($hits -gt 0 -or $request.kind -eq 'fiscal')){
          [pscustomobject]@{path=$_.FullName;name=$_.Name;bytes=$_.Length;modified=$_.LastWriteTime.ToString('s');hits=$hits}
        }
      }
    }
    $script:errors+=$errs.Count
  })
  $direct=@($items | Where-Object {$_.hits -gt 0} | Sort-Object -Property @{Expression='hits';Descending=$true},@{Expression='modified';Descending=$true} | Select-Object -First 8)
  $generic=@($items | Where-Object {$_.hits -eq 0} | Sort-Object -Property @{Expression='modified';Descending=$true} | Select-Object -First 8)
  @{candidates=@($direct)+@($generic);candidate_count=$items.Count;scanned=$script:seen;errors=$script:errors;limited=$script:limited}|ConvertTo-Json -Depth 5 -Compress
} else {throw 'invalid_action'}
'''


def remote(request):
    # The on-demand WireProxy peer needs its previous SSH cleanup to finish.
    time.sleep(1)
    packet = base64.b64encode(json.dumps(request).encode()).decode()
    script = "$request=[Text.Encoding]::UTF8.GetString([Convert]::FromBase64String('" + packet + "'))|ConvertFrom-Json\n" + REMOTE
    # Gzip avoids both Windows' command-line limit and its SSH stdin EOF handling.
    packed = base64.b64encode(gzip.compress(script.encode('ascii'))).decode()
    bootstrap = "& ([ScriptBlock]::Create([IO.StreamReader]::new([IO.Compression.GZipStream]::new([IO.MemoryStream]::new([Convert]::FromBase64String('" + packed + "')),[IO.Compression.CompressionMode]::Decompress)).ReadToEnd()))"
    command = 'powershell -NoProfile -NonInteractive -Command "' + bootstrap + '"'
    if len(command) > 7000:
        raise ValueError('Solicitud demasiado larga para Windows')
    for attempt in range(3):
        proc = subprocess.run(['ssh', '-n', '-oBatchMode=yes', '-oStrictHostKeyChecking=yes', '-oServerAliveInterval=10', '-oServerAliveCountMax=2', 'yesenia', command], capture_output=True, timeout=55)
        if proc.returncode != 255 or b'cliente VPN en uso' not in proc.stderr or attempt == 2:
            break
        time.sleep(attempt + 1)
    if proc.returncode:
        error = proc.stderr.decode('utf-8', errors='replace')
        reason = next((code for code in ('cloud_only', 'filesystem_link', 'outside_roots', 'invalid_file', 'search_limit') if code in error), 'vpn_busy' if 'cliente VPN en uso' in error else 'ssh_read_failed')
        raise RuntimeError(reason)
    if len(proc.stdout) > 12_000_000:
        raise ValueError('Respuesta demasiado grande')
    return json.loads(proc.stdout.decode('utf-8-sig'))


def pdf_text(path):
    text = subprocess.check_output(['pdftotext', '-f', '1', '-l', '2', '-layout', str(path), '-'], timeout=20).decode('utf-8', errors='replace')
    if len(text.strip()) >= 40:
        return text, 'pdf_text'
    with tempfile.TemporaryDirectory(prefix='yesenia-ocr-') as tmp:
        image = str(Path(tmp) / 'page')
        subprocess.run(['pdftoppm', '-f', '1', '-singlefile', '-scale-to', '4000', '-png', str(path), image], check=True, capture_output=True, timeout=25)
        result = subprocess.check_output(['tesseract', image + '.png', 'stdout', '-l', 'spa+eng', '--psm', '11'], stderr=subprocess.DEVNULL, timeout=30)
        return result.decode('utf-8', errors='replace'), 'ocr_first_page'


def router(data=None):
    client = Path(__file__).with_name('local_ai_request.py')
    args = [sys.executable, str(client), '--status'] if data is None else [sys.executable, str(client), '--agent', 'local_ai_router', '--kind', 'summary']
    proc = subprocess.run(args, input='' if data is None else json.dumps(data), text=True, capture_output=True, timeout=80, check=True)
    return json.loads(proc.stdout)


def search(query, destination):
    destination.mkdir(mode=0o700, parents=True, exist_ok=False)
    listing = remote({'action': 'list', **query})
    matches, failures = [], []
    candidates = listing['candidates']
    if not isinstance(candidates, list) or len(candidates) > 16:
        raise ValueError('Demasiados candidatos')
    paths = [validate_path(row['path']) for row in candidates]
    batch = remote({'action': 'read_many', 'paths': paths}) if paths else []
    if isinstance(batch, dict):
        batch = [batch]
    if not isinstance(batch, list) or len(batch) != len(paths) or [row['path'] for row in batch] != paths:
        raise ValueError('Respuesta de archivos no corresponde a la selección')
    for index, (row, value) in enumerate(zip(candidates, batch)):
        try:
            if 'error' in value:
                raise RuntimeError(value['error'])
            raw = decode_file(value)
            with tempfile.TemporaryDirectory(prefix='yesenia-pdf-') as tmp:
                pdf = Path(tmp) / 'document.pdf'
                pdf.write_bytes(raw)
                text, method = pdf_text(pdf)
            info = inspect_text(text, query, row['name'])
            if info['identity_match']:
                target = destination / f'documento-{index + 1}.pdf'
                target.write_bytes(raw)
                target.chmod(0o600)
                matches.append({**row, **info, 'method': method, 'sha256': value['sha256'], 'local': str(target)})
        except (ValueError, OSError, RuntimeError, subprocess.SubprocessError, KeyError) as exc:
            failures.append({'name': row['name'], 'error': str(exc) if type(exc) is RuntimeError else type(exc).__name__})
    matches.sort(key=lambda r: (r['issued'] or '', r['modified']), reverse=True)
    result = {'source': 'yesenia', 'matches': matches, 'coverage': {**{k: v for k, v in listing.items() if k != 'candidates'}, 'selected': len(candidates)}, 'failures': failures,
              'limits': 'Profundidad 3; hasta 8 nombres coincidentes y 8 genéricos; PDF <=2 MB; texto páginas 1–2, OCR página 1; sin nube, ZIP ni correo. Emisión desconocida no prueba antigüedad.'}
    (destination / 'resultado.json').write_text(json.dumps(result, ensure_ascii=False, indent=2))
    return result


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--query', required=True)
    parser.add_argument('--output', required=True, type=Path, help='Directorio nuevo y privado fuera del repositorio')
    args = parser.parse_args()
    args.output = args.output.expanduser().resolve()
    if args.output.is_relative_to(Path(__file__).resolve().parent.parent) or any((p / '.git').exists() for p in (args.output, *args.output.parents)):
        raise ValueError('Guardar documentos fuera del repositorio')
    started = time.monotonic()
    result = search(parse_query(args.query), args.output.expanduser().absolute())
    if result['matches']:
        try:
            receipt = router(summary_evidence(result['matches']))
            deadline = time.monotonic() + 180
            while receipt['status'] in {'pending', 'running'} and time.monotonic() < deadline:
                time.sleep(20)
                status = router()
                found = next((j for j in status['jobs'] if j['id'] == receipt['id']), None)
                if found is None:
                    break
                receipt = found
            result['local_ai'] = receipt
        except (subprocess.SubprocessError, ValueError, KeyError) as exc:
            result['local_ai'] = {'status': 'unavailable', 'error': type(exc).__name__}
    result['seconds'] = round(time.monotonic() - started, 2)
    args.output.joinpath('resultado.json').write_text(json.dumps(result, ensure_ascii=False, indent=2))
    for f in args.output.iterdir():
        f.chmod(0o600)
    print(json.dumps({'matches': len(result['matches']), 'documents': [{'file': r['local'], 'issued': r['issued']} for r in result['matches'][:4]], 'local_ai': result.get('local_ai'), 'evidence': str(args.output / 'resultado.json'), 'seconds': result['seconds'], 'partial': bool(result['failures'] or result['coverage']['errors'] or result['coverage']['limited'] or result['coverage']['candidate_count'] > result['coverage']['selected'])}, ensure_ascii=False))


if __name__ == '__main__':
    try:
        main()
    except (ValueError, OSError, RuntimeError, subprocess.SubprocessError) as error:
        print(json.dumps({'status': 'failed', 'error': type(error).__name__, 'message': str(error) if isinstance(error, (ValueError, RuntimeError)) else 'Consulta no completada; revisar dependencias y acceso existente'}), file=sys.stderr)
        raise SystemExit(1)
