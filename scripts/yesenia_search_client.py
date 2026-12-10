#!/usr/bin/env python3
"""Search from either Mac IA; source access and OCR run on the private VPS reader."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import uuid

import yesenia_document_search as reader


def save_result(result, destination):
    rows = result['matches']
    if not isinstance(rows, list) or len(rows) > 16:
        raise ValueError('invalid_response')
    used = 0
    for i, row in enumerate(rows):
        reader.validate_path(row['path'])
        raw = reader.decode_file(row)
        used += len(raw)
        if used > 8_000_000:
            raise ValueError('byte_budget')
        target = destination / f'documento-{i + 1}.pdf'
        with target.open('xb') as out:
            out.write(raw)
        target.chmod(0o600)
        row.pop('data')
        row['local'] = str(target)
    destination.joinpath('resultado.json').write_text(json.dumps(result, ensure_ascii=False, indent=2))
    destination.joinpath('resultado.json').chmod(0o600)


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--query')
    group.add_argument('--stdin', action='store_true', help='Solicitud JSON del lanzador restringido del VPS')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    if args.stdin:
        if args.output or os.environ.get('SSH_ORIGINAL_COMMAND'):
            raise ValueError('invalid_request')
        raw = sys.stdin.buffer.read(2049)
        value = json.loads(raw)
        if len(raw) > 2048 or not isinstance(value, dict) or set(value) != {'query'}:
            raise ValueError('invalid_request')
        args.query = value['query']
    reader.parse_query(args.query)
    destination = (args.output or Path.home() / '.local/state/pastelerias/yesenia-search' / str(uuid.uuid4())).expanduser().resolve()
    if destination.is_relative_to(Path(__file__).resolve().parent.parent) or any((p / '.git').exists() for p in (destination, *destination.parents)):
        raise ValueError('Guardar documentos fuera del repositorio')
    destination.mkdir(mode=0o700, parents=True, exist_ok=False)
    proc = subprocess.run(['ssh', '-T', '-F', str(Path.home() / '.ssh/yesenia_document_reader.conf'),
                           'yesenia-document-reader'], input=json.dumps({'query': args.query}),
                          text=True, capture_output=True, timeout=600)
    if proc.returncode or len(proc.stdout.encode()) > 12_000_000:
        raise RuntimeError('Lector no disponible; no se llamó ninguna API pagada')
    result = json.loads(proc.stdout)
    save_result(result, destination)
    print(json.dumps({'matches': len(result['matches']), 'documents': [{'file': r['local'], 'issued': r['issued']} for r in result['matches'][:4]],
                      'local_ai': result.get('local_ai'), 'evidence': str(destination / 'resultado.json'), 'partial': True}, ensure_ascii=False))


if __name__ == '__main__':
    try:
        main()
    except (ValueError, OSError, RuntimeError, KeyError, subprocess.SubprocessError) as error:
        print(json.dumps({'status': 'failed', 'error': type(error).__name__}), file=sys.stderr)
        raise SystemExit(1)
