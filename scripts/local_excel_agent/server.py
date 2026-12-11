"""Loopback-only HTTPS task pane service. No ERP/database dependencies."""
import argparse
import fcntl
import hmac
import json
import ssl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

from .core import Agent, MAX_BACKUP, Rejected, canonical, require, workbook_identity
from .planner import local_plan, strict_json

WEB = Path(__file__).with_name('web')
STATIC = {'/': ('taskpane.html', 'text/html; charset=utf-8'),
          '/taskpane.html': ('taskpane.html', 'text/html; charset=utf-8'),
          '/taskpane.js': ('taskpane.js', 'text/javascript; charset=utf-8'),
          '/executor.js': ('executor.js', 'text/javascript; charset=utf-8'),
          '/reader.js': ('reader.js', 'text/javascript; charset=utf-8'),
          '/reader-native.js': ('reader-native.js', 'text/javascript; charset=utf-8'),
          '/style.css': ('style.css', 'text/css; charset=utf-8')}


class Handler(BaseHTTPRequestHandler):
    server_version = 'ExcelLocal/1'

    def setup(self):
        super().setup()
        self.connection.settimeout(20)

    def log_message(self, *args):
        pass  # Receipts are private; do not log workbook data, bearer tokens or tasks.

    def check_host(self):
        require(self.headers.get('Host') == f'localhost:{self.server.server_port}', 'Host no permitido.')

    def check_auth(self):
        self.check_host()
        require(self.headers.get('Origin') == self.server.origin, 'Origen no permitido.')
        require(hmac.compare_digest(self.headers.get('Authorization', ''), 'Bearer ' + self.server.token),
                'Clave de sesión incorrecta.')

    def respond(self, status, data, content_type='application/json; charset=utf-8'):
        if content_type.startswith('application/json'):
            data = canonical(data).encode()
        self.send_response(status)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Cache-Control', 'no-store')
        self.send_header('X-Content-Type-Options', 'nosniff')
        self.send_header('Referrer-Policy', 'no-referrer')
        # Office.js is Microsoft-hosted. No model calls or workbook uploads to that origin.
        self.send_header('Content-Security-Policy', "default-src 'self'; script-src 'self' https://appsforoffice.microsoft.com; "
                         "style-src 'self'; connect-src 'self' https://appsforoffice.microsoft.com; "
                         "img-src 'self' data:; object-src 'none'; base-uri 'none'; form-action 'self'")
        self.send_header('Connection', 'close')
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        try:
            self.check_host()
            # Office appends _host_Info when it opens a native task pane.
            # Query data never selects a file or changes the API auth contract.
            path = urlsplit(self.path).path
            require(path in STATIC, 'Ruta inexistente.')
            filename, mime = STATIC[path]
            self.respond(200, (WEB / filename).read_bytes(), mime)
        except Rejected as error:
            self.respond(404, dict(error=str(error)))

    def do_POST(self):
        try:
            self.check_auth()
        except Rejected as error:
            self.respond(403, dict(error=str(error)))
            return
        try:
            limit = (MAX_BACKUP if self.path.startswith('/api/backup/') else
                     4 * 1024 * 1024 if self.path.startswith('/api/reconcile/') else 32768)
            raw_length = self.headers.get('Content-Length', '')
            require(raw_length.isdigit() and 0 < int(raw_length) <= limit and
                    not self.headers.get('Transfer-Encoding'), 'Tamaño de solicitud no permitido.')
            length = int(raw_length)
            body = self.rfile.read(length)
            require(len(body) == length, 'Solicitud incompleta.')
            binary = self.path.startswith('/api/backup/')
            require(self.headers.get('Content-Type') == ('application/octet-stream' if binary else 'application/json'),
                    'Tipo de contenido incorrecto.')
            data = body if binary else strict_json(body.decode())
            agent = self.server.agent
            if self.path == '/api/config':
                result = dict(pilot_url=self.server.pilot_url, budget_writes=self.server.budget_writes,
                              reader_enabled=self.server.reader is not None)
            elif self.path.startswith('/api/reconcile/'):
                require(self.server.reader is not None, 'Lector no habilitado en esta instalación.')
                parts = self.path.split('/')
                if parts == ['', 'api', 'reconcile', 'start']:
                    result = self.server.reader.start(data)
                else:
                    require(len(parts) == 5, 'Ruta de lectura inexistente.')
                    action, identifier = parts[3:]
                    if action == 'block':
                        result = self.server.reader.block(identifier, data)
                    elif action == 'finish':
                        result = self.server.reader.finish(identifier, data)
                    elif action == 'cancel':
                        result = self.server.reader.cancel(identifier)
                    elif action == 'review':
                        result = self.server.reader.review(identifier)
                    else:
                        raise Rejected('Ruta de lectura inexistente.')
            elif self.path == '/api/propose':
                result = agent.propose(data, self.server.planner)
            else:
                parts = self.path.split('/')
                require(len(parts) == 4 and parts[1] == 'api', 'Ruta inexistente.')
                _, _, action, identifier = parts
                if action == 'backup':
                    result = agent.backup(identifier, data)
                elif action == 'claim':
                    receipt = agent.read(identifier)
                    require(self.server.budget_writes or workbook_identity(receipt['request']['workbook']) ==
                            workbook_identity(self.server.pilot_url),
                            'Escritura presupuestal bloqueada: falta aceptación nativa desechable y recuperación.')
                    result = agent.claim(identifier, data)
                elif action == 'finish':
                    result = agent.finish(identifier, data)
                elif action == 'read':
                    result = agent.read(identifier)
                elif action == 'cancel':
                    result = agent.cancel(identifier)
                elif action == 'uncertain':
                    result = agent.uncertain(identifier)
                elif action == 'recovery':
                    require(workbook_identity(agent.read(identifier)['request']['workbook']) ==
                            workbook_identity(self.server.pilot_url), 'La prueba de recuperación es solo para el piloto.')
                    result = agent.confirm_recovery(identifier, data)
                else:
                    raise Rejected('Ruta inexistente.')
            self.respond(200, result)
        except (Rejected, UnicodeError, json.JSONDecodeError) as error:
            self.respond(400, dict(error=str(error)))
        except Exception:
            # The durable applying receipt still prevents replay after unexpected failures.
            self.respond(500, dict(error='Error local; inspecciona el recibo antes de continuar.'))


def make_server(root, allowed, token, port, planner=local_plan, pilot_url=None, budget_writes=False, reader_books=None):
    require(bool(token), 'Falta clave de sesión.')
    server = ThreadingHTTPServer(('127.0.0.1', port), Handler)
    server.daemon_threads = True
    server.agent = Agent(root, allowed)
    from .reconcile import Reconciler
    server.reader = Reconciler(Path(root) / 'reconciliations', reader_books) if reader_books else None
    server.token = token
    server.origin = f'https://localhost:{server.server_port}'
    server.planner = planner
    server.pilot_url = pilot_url or 'file:///not-enrolled.xlsx'
    server.budget_writes = budget_writes
    return server


def main():
    parser = argparse.ArgumentParser(description='Complemento Excel con Qwen exclusivamente local')
    parser.add_argument('--config', type=Path, required=True)
    args = parser.parse_args()
    config = json.loads(args.config.read_text())
    root = args.config.parent
    lock = open(root / 'service.lock', 'a')
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise SystemExit('Ya hay un servicio de esta instalación en ejecución.') from None
    from .install import accepted
    enabled = accepted(root, config)
    server = make_server(root, config['allowed_workbooks'], (root / 'token').read_text().strip(),
                         config['port'], pilot_url=config['pilot_url'], budget_writes=enabled)
    reader_path = root / 'readonly-books.json'
    if reader_path.exists():
        from .reconcile import Reconciler, remote_books
        enrollment = json.loads(reader_path.read_text())
        expected = remote_books(enrollment['budget_dir'])
        require(enrollment['books'] == expected, 'Manifiesto de lectura alterado.')
        directory = Path(enrollment['budget_dir']).resolve()
        require(all((directory / name).as_uri() in config['allowed_workbooks'] for name in
                    ['PROYECCIÓN VENTAS 2027.xlsx', 'COMPRAS COSTO 2027.xlsx',
                     'PRESUPUESTO PRODUCCIÓN 2027.xlsx', 'CONSOLIDADO PRESUPUESTO 2027.xlsx']),
                'La lectura debe usar el directorio canónico ya autorizado.')
        server.reader = Reconciler(root / 'reconciliations', expected)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(root / 'localhost.crt', root / 'localhost.key')
    server.socket = context.wrap_socket(server.socket, server_side=True)
    print(f'Excel local solo en 127.0.0.1:{server.server_port}. Escritura presupuestal: {enabled}.', flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        lock.close()


if __name__ == '__main__':
    main()
