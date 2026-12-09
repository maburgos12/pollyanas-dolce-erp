"""Proceso aislado y acotado para interpretar un PDF Conecta, sin Django ni red."""
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys

from conciliacion.services.bajio_ocr import ErrorOCR

MAX_BYTES = 8 * 1024 * 1024
MAX_OUTPUT = 2 * 1024 * 1024
# Termina antes del timeout HTTP de 120s del consumidor de vista previa.
TIMEOUT = 90


def extraer_acotado(contenido):
    if not contenido or len(contenido) > MAX_BYTES:
        raise ErrorOCR('PDF vacío o superior a ocho MiB.')
    raiz = str(Path(__file__).resolve().parents[2])
    env = {'PATH': os.environ.get('PATH', '/usr/bin:/bin'),
           'LANG': 'C.UTF-8', 'PYTHONPATH': raiz, 'OMP_THREAD_LIMIT': '1'}
    proceso = subprocess.Popen(
        [sys.executable, '-m', 'conciliacion.services.bajio_ocr_worker'],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        env=env, cwd=raiz, start_new_session=True,
    )
    try:
        salida, _ = proceso.communicate(contenido, timeout=TIMEOUT)
    except BaseException as exc:
        # El grupo incluye los hijos Tesseract; nunca sobreviven al plazo del PDF.
        try:
            os.killpg(proceso.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        proceso.communicate()
        if isinstance(exc, subprocess.TimeoutExpired):
            raise ErrorOCR('La extracción OCR excedió su plazo.') from None
        raise
    if proceso.returncode or len(salida) > MAX_OUTPUT:
        raise ErrorOCR('La extracción OCR no produjo evidencia completa dentro de sus límites.')
    try:
        resultado = json.loads(salida)
        if (set(resultado) != {'cabecera', 'movimientos', 'evidencia'}
                or resultado['evidencia']['document_sha256'] != hashlib.sha256(contenido).hexdigest()
                or len(resultado['movimientos']) != resultado['cabecera']['movimientos']):
            raise ValueError
    except (ValueError, KeyError, TypeError):
        raise ErrorOCR('La evidencia OCR no corresponde al documento completo.') from None
    return resultado


def main():
    import resource
    from conciliacion.services.bajio_ocr import extraer_pdf

    # Los límites se fijan en el hijo antes de interpretar el documento.
    resource.setrlimit(resource.RLIMIT_AS, (512 * 1024 * 1024, 512 * 1024 * 1024))
    resource.setrlimit(resource.RLIMIT_CPU, (75, 75))
    resource.setrlimit(resource.RLIMIT_NOFILE, (64, 64))
    contenido = sys.stdin.buffer.read(MAX_BYTES + 1)
    try:
        resultado = extraer_pdf(contenido)
        salida = json.dumps(resultado, default=str, ensure_ascii=False).encode('utf-8')
        if len(salida) > MAX_OUTPUT:
            raise ErrorOCR('Salida OCR excesiva.')
        sys.stdout.buffer.write(salida)
    except Exception:
        # No imprimir texto bancario ni excepciones del parser o del sistema.
        raise SystemExit(1) from None


if __name__ == '__main__':
    main()
