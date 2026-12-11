"""Prepare owned runtime and sideload manifest. Never trusts a certificate or touches Office containers."""
import argparse
import hashlib
import io
import json
import os
import secrets
import shlex
import subprocess
import sys
import zipfile
from pathlib import Path
from xml.sax.saxutils import escape

from .core import atomic_write, canonical, require, workbook_identity

BOOKS = ['PROYECCIÓN VENTAS 2027.xlsx', 'PRESUPUESTO PRODUCCIÓN 2027.xlsx',
         'COMPRAS COSTO 2027.xlsx', 'CONSOLIDADO PRESUPUESTO 2027.xlsx']


def pilot_workbook():
    files = {
        '[Content_Types].xml': '''<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/><Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/></Types>''',
        '_rels/.rels': '''<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>''',
        'xl/workbook.xml': '''<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="Prueba" sheetId="1" r:id="rId1"/></sheets></workbook>''',
        'xl/_rels/workbook.xml.rels': '''<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/></Relationships>''',
        'xl/worksheets/sheet1.xml': '''<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData><row r="1"><c r="A1"><v>0</v></c></row></sheetData></worksheet>''',
    }
    target = io.BytesIO()
    with zipfile.ZipFile(target, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
        for name, text in files.items():
            archive.writestr(name, '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>' + text)
    return target.getvalue()


def manifest(port):
    url = escape(f'https://localhost:{port}/taskpane.html', {'"': '&quot;'})
    return f'''<?xml version="1.0" encoding="UTF-8"?>
<OfficeApp xmlns="http://schemas.microsoft.com/office/appforoffice/1.1" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="TaskPaneApp">
  <Id>7ed08ba6-3d74-4e12-853e-a88ef3fc21ea</Id><Version>1.0.0.0</Version>
  <ProviderName>Pollyana’s Dolce</ProviderName><DefaultLocale>es-MX</DefaultLocale>
  <DisplayName DefaultValue="Excel con IA local"/>
  <Description DefaultValue="Qwen privado con rangos autorizados, respaldo vivo y recibos."/>
  <Hosts><Host Name="Workbook"/></Hosts>
  <Requirements><Sets DefaultMinVersion="1.11"><Set Name="ExcelApi" MinVersion="1.11"/></Sets></Requirements>
  <DefaultSettings><SourceLocation DefaultValue="{url}"/></DefaultSettings>
  <Permissions>ReadWriteDocument</Permissions>
</OfficeApp>
'''


def prepare(root, budget_dir, port=18127, certificate=True):
    root, budget_dir = Path(root).resolve(), Path(budget_dir).resolve()
    require(1024 <= port <= 65535, 'Puerto fuera de rango.')
    root.mkdir(parents=True, mode=0o700, exist_ok=False)
    pilot = root / 'PILOTO-IA-LOCAL.xlsx'
    config = dict(port=port, pilot_url=pilot.as_uri(),
                  allowed_workbooks=[(budget_dir / book).as_uri() for book in BOOKS] + [pilot.as_uri()])
    atomic_write(root / 'config.json', (canonical(config) + '\n').encode())
    atomic_write(root / 'token', (secrets.token_urlsafe(32) + '\n').encode())
    atomic_write(root / 'manifest.xml', manifest(port).encode())
    atomic_write(root / 'README.md', Path(__file__).with_name('README.md').read_bytes())
    atomic_write(pilot, pilot_workbook())
    app = root / 'app' / 'local_excel_agent'
    app.mkdir(parents=True, mode=0o700)
    source = Path(__file__).parent
    hashes = {}
    for item in sorted(source.glob('*.py')) + sorted((source / 'web').glob('*')):
        target = app / item.relative_to(source)
        target.parent.mkdir(mode=0o700, exist_ok=True)
        data = item.read_bytes()
        atomic_write(target, data)
        hashes[str(item.relative_to(source))] = hashlib.sha256(data).hexdigest()
    launcher = '#!/bin/zsh\nset -eu\ncd ' + shlex.quote(str(root / 'app')) + '\nexec ' + \
        shlex.quote(sys.executable) + ' -m local_excel_agent.server --config ' + shlex.quote(str(root / 'config.json')) + '\n'
    atomic_write(root / 'Iniciar IA Excel.command', launcher.encode())
    os.chmod(root / 'Iniciar IA Excel.command', 0o700)
    copier = '#!/bin/zsh\nset -eu\n/usr/bin/pbcopy < ' + shlex.quote(str(root / 'token')) + '\n'
    atomic_write(root / 'Copiar clave.command', copier.encode())
    os.chmod(root / 'Copiar clave.command', 0o700)
    if certificate:
        config_text = '''[req]
distinguished_name=dn
x509_extensions=ext
prompt=no
[dn]
CN=localhost
O=Pollyanas Dolce Excel Local
[ext]
subjectAltName=DNS:localhost,IP:127.0.0.1
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
'''
        atomic_write(root / 'certificate.cnf', config_text.encode())
        result = subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
                                 '-days', '90', '-config', str(root / 'certificate.cnf'),
                                 '-keyout', str(root / 'localhost.key'), '-out', str(root / 'localhost.crt')],
                                capture_output=True, timeout=20, check=False)
        require(result.returncode == 0, 'Falló la generación del certificado propio; no se instaló confianza.')
        os.chmod(root / 'localhost.key', 0o600)
    atomic_write(root / 'installation.json', canonical(dict(owner='Mauricio Burgos',
                 task='ia-local-excel-writer-20261210', review_date='2026-12-11',
                 service='loopback-only; starts manually; no launchagent', hashes=hashes,
                 certificates_trusted=False, sideloaded=False, native_acceptance=False)).encode())
    return config


def record_acceptance(root, identifier, observation):
    from .core import Agent
    root = Path(root).resolve()
    config = json.loads((root / 'config.json').read_text())
    agent = Agent(root, config['allowed_workbooks'])
    receipt = agent.read(identifier)
    require(receipt['state'] == 'succeeded' and receipt.get('recovery_verified') is True and
            workbook_identity(receipt['request']['workbook']) == workbook_identity(config['pilot_url']),
            'Falta prueba desechable nativa terminada y recuperación verificada desde el respaldo.')
    require(isinstance(observation, str) and 20 <= len(observation) <= 1200,
            'Describe la observación real de la tarea terminada con el chat de Codex cerrado.')
    atomic_write(root / 'acceptance.json', canonical(dict(job=identifier,
        independent_observation=observation, backup_sha256=receipt['backup']['sha256'])).encode())


def accepted(root, config):
    from .core import Agent
    path = Path(root) / 'acceptance.json'
    if not path.is_file():
        return False
    proof = json.loads(path.read_text())
    receipt = Agent(root, config['allowed_workbooks']).read(proof['job'])
    return (receipt['state'] == 'succeeded' and receipt.get('recovery_verified') is True and
            workbook_identity(receipt['request']['workbook']) == workbook_identity(config['pilot_url']) and
            proof.get('backup_sha256') == receipt['backup']['sha256'] and
            20 <= len(proof.get('independent_observation', '')) <= 1200)


def update_program(root):
    """Update only a verified owned installation; preserve credentials, proofs and backups."""
    import fcntl
    root = Path(root).resolve()
    receipt = json.loads((root / 'installation.json').read_text())
    require(receipt.get('task') == 'ia-local-excel-writer-20261210', 'Instalación de otra tarea.')
    with open(root / 'service.lock', 'a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError('Detén únicamente este servicio antes de actualizar.') from None
        app = root / 'app' / 'local_excel_agent'
        for name, digest in receipt['hashes'].items():
            require(hashlib.sha256((app / name).read_bytes()).hexdigest() == digest,
                    'Programa instalado alterado; conservar y revisar antes de actualizar.')
        source = Path(__file__).parent
        for item in sorted(source.glob('*.py')) + sorted((source / 'web').glob('*')):
            name = str(item.relative_to(source))
            data = item.read_bytes()
            atomic_write(app / name, data)
            receipt['hashes'][name] = hashlib.sha256(data).hexdigest()
        atomic_write(root / 'README.md', (source / 'README.md').read_bytes())
        atomic_write(root / 'installation.json', canonical(receipt).encode())


def enable_reader(root, budget_dir):
    from .reconcile import remote_books
    root, budget_dir = Path(root).resolve(), Path(budget_dir).resolve()
    config = json.loads((root / 'config.json').read_text())
    require(all((budget_dir / name).as_uri() in config['allowed_workbooks'] for name in BOOKS),
            'Usa el mismo directorio canónico de los cuatro libros ya autorizados.')
    # Separate enrollment: never append HTTPS identities or the other four books to writer config.
    atomic_write(root / 'readonly-books.json', canonical(dict(budget_dir=str(budget_dir),
        books=remote_books(budget_dir), source='Ocho propietarios identificados en carpeta OneDrive Presupuesto 2027, drive 34D24304B8D83F35')).encode())


def main():
    parser = argparse.ArgumentParser(description='Preparar complemento sin confiar certificados ni instalar en Office')
    sub = parser.add_subparsers(dest='command', required=True)
    init = sub.add_parser('prepare')
    init.add_argument('--root', type=Path, required=True)
    init.add_argument('--budget-dir', type=Path, required=True)
    init.add_argument('--port', type=int, default=18127)
    accept = sub.add_parser('accept')
    accept.add_argument('--root', type=Path, required=True)
    accept.add_argument('--job', required=True)
    accept.add_argument('--independent-observation', required=True)
    reader = sub.add_parser('enable-reader')
    reader.add_argument('--root', type=Path, required=True)
    reader.add_argument('--budget-dir', type=Path, required=True)
    update = sub.add_parser('update')
    update.add_argument('--root', type=Path, required=True)
    args = parser.parse_args()
    if args.command == 'prepare':
        prepare(args.root, args.budget_dir, args.port)
        print(f'Preparado en {args.root}. Certificado SIN confiar; manifiesto SIN cargar. Sigue README.md.')
    elif args.command == 'accept':
        record_acceptance(args.root, args.job, args.independent_observation)
        print('Aceptación registrada. Reinicia el servicio local para habilitar únicamente los libros autorizados.')
    elif args.command == 'enable-reader':
        enable_reader(args.root, args.budget_dir)
        print('Lectura HTTPS de ocho originales habilitada; escritura sin ampliar. Reinicia el servicio propio.')
    else:
        update_program(args.root)
        print('Programa propio actualizado; claves, certificados, recibos y configuración conservados.')


if __name__ == '__main__':
    main()
