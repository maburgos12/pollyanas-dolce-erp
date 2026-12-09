"""OCR cerrado de exportaciones Conecta; no escribe ni importa movimientos."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from decimal import Decimal
import hashlib
import io
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time
import unicodedata

from PIL import Image, ImageOps


class ErrorOCR(ValueError):
    pass


COLUMNAS = ('secuencia', 'fecha', 'hora', 'recibo', 'descripcion', 'cargo', 'abono', 'saldo')
MESES = {m: i for i, m in enumerate('ENE FEB MAR ABR MAY JUN JUL AGO SEP OCT NOV DIC'.split(), 1)}


def normalizar(texto):
    return ' '.join(''.join(c for c in unicodedata.normalize('NFD', texto.upper())
                           if not unicodedata.combining(c)).split())


def dinero(texto):
    bruto = texto.strip().replace('$', '').replace(' ', '')
    # Sólo se corrige el último separador decimal; no se adivinan dígitos.
    if not re.fullmatch(r'(?:\d+|\d{1,3}(?:,\d{3})+)[.,]\d{2}', bruto):
        raise ErrorOCR('Importe OCR sin gramática inequívoca.')
    entero, decimales = bruto[:-3], bruto[-2:]
    return Decimal(entero.replace(',', '') + '.' + decimales)


def fecha(texto):
    m = re.fullmatch(r'(\d{2})-([A-Z]{3})-(\d{4})', normalizar(texto))
    if not m or m[2] not in MESES:
        raise ErrorOCR('Fecha OCR no reconocida.')
    try:
        return datetime(int(m[3]), MESES[m[2]], int(m[1])).date()
    except ValueError as exc:
        raise ErrorOCR('Fecha OCR inválida.') from exc


def total_cargos(texto):
    # Conecta imprime cargos totales con signo negativo y cada cargo como magnitud.
    bruto = texto.strip().replace('$', '').replace(' ', '')
    return dinero(bruto[1:] if bruto.startswith('-') else bruto)


def clabe_valida(valor):
    return bool(re.fullmatch(r'[0-9]{18}', valor)) and (
        10 - sum(int(c) * (3, 7, 1)[i % 3] % 10 for i, c in enumerate(valor[:17])) % 10
    ) % 10 == int(valor[-1])


def validar_filas(filas, cabecera):
    if len(filas) != cabecera['movimientos'] or not 1 <= len(filas) <= 3000:
        raise ErrorOCR('Cantidad de movimientos incompleta.')
    movimientos = []
    normalizaciones = []
    for i, fila in enumerate(filas, 1):
        c = fila['cells']
        if set(c) != set(COLUMNAS) or c['secuencia'].strip() != str(i):
            raise ErrorOCR('Secuencia alterada, duplicada o incompleta.')
        if not c['recibo'].strip() or not c['descripcion'].strip():
            raise ErrorOCR('Recibo o descripción ausente.')
        try:
            hora = datetime.strptime(c['hora'].strip(), '%H:%M:%S').time()
        except ValueError as exc:
            raise ErrorOCR('Hora OCR inválida.') from exc
        montos = {k: dinero(c[k]) if c[k].strip() else None for k in ('cargo', 'abono', 'saldo')}
        if montos['saldo'] is None or sum(v is not None and v > 0 for k, v in montos.items() if k != 'saldo') != 1:
            raise ErrorOCR('Cargo/abono o saldo ambiguos.')
        if any(v is not None and v <= 0 for k, v in montos.items() if k != 'saldo'):
            raise ErrorOCR('Importe de movimiento no positivo.')
        for k, v in montos.items():
            if v is not None and c[k].strip().replace('$', '').replace(' ', '')[-3:-2] == ',':
                normalizaciones.append({'fila': i, 'campo': k, 'tipo': 'separador_decimal'})
        movimientos.append(dict(numero=i, fecha=fecha(c['fecha']), hora=hora,
            recibo=c['recibo'].strip(), descripcion=c['descripcion'].strip(), **montos,
            pagina=fila['page'], fila=fila['row_on_page'], raw=dict(c)))
    for campo, control in [('cargo', 'cargos'), ('abono', 'abonos')]:
        if sum((m[campo] or Decimal('0') for m in movimientos), Decimal('0')) != cabecera[control]:
            raise ErrorOCR('Los importes no concilian el control del encabezado.')
    def coherente(secuencia):
        return all((a['fecha'], a['hora']) <= (b['fecha'], b['hora']) and
            a['saldo'] + (b['abono'] or Decimal('0')) - (b['cargo'] or Decimal('0')) == b['saldo']
            for a, b in zip(secuencia, secuencia[1:]))
    if not (coherente(movimientos) or coherente(movimientos[::-1])):
        raise ErrorOCR('No concilian cronología y todos los saldos en una orientación global.')
    return movimientos, normalizaciones


def grupos(indices):
    salida = []
    for indice in indices:
        if not salida or indice > salida[-1][-1] + 1:
            salida.append([indice])
        else:
            salida[-1].append(indice)
    return salida


def estructura(imagen, primera):
    gris = imagen.convert('L')
    ancho, alto = gris.size
    bandas = grupos(y for y in range(alto)
        if sum(gris.crop((0, y, ancho, y+1)).histogram()[:180]) > ancho * .65)
    limites = [(g[0]+g[-1])//2 for g in bandas if g[-1]-g[0] <= 4]
    limites = limites if primera else limites[1:]
    if not 2 <= len(limites) <= 100:
        raise ErrorOCR('Plantilla de filas no acreditada.')
    region = gris.crop((0, limites[0]+3, ancho, limites[-1]-3))
    columnas = grupos(x for x in range(ancho)
        if sum(region.crop((x, 0, x+1, region.height)).histogram()[:180]) > region.height * .85)
    xs = [(g[0]+g[-1])//2 for g in columnas]
    if len(xs) != 9 or any(b-a < 40 for a, b in zip(xs, xs[1:])):
        raise ErrorOCR('Plantilla de ocho columnas no acreditada.')
    return limites, xs


def extraer_imagenes(imagenes, *, limite_segundos=180):
    """Sólo plantilla de exportación Conecta; evidencia parcial no es cierre mensual."""
    if not 1 <= len(imagenes) <= 12:
        raise ErrorOCR('Número de páginas fuera de límite.')
    ejecutable = shutil.which('tesseract')
    if not ejecutable:
        raise ErrorOCR('Tesseract no está instalado.')
    deadline = time.monotonic() + limite_segundos
    env = {'PATH': os.path.dirname(ejecutable)+':/usr/bin:/bin', 'LANG': 'C.UTF-8', 'OMP_THREAD_LIMIT': '1'}
    filas, referencias, trabajos = [], [], []
    with tempfile.TemporaryDirectory(prefix='bajio-ocr-') as temporal:
        os.chmod(temporal, 0o700)
        def ocr(imagen, nombre, *, psm=6, numerico=False):
            restante = deadline-time.monotonic()
            if restante <= 0:
                raise ErrorOCR('Plazo global OCR agotado.')
            ruta = Path(temporal)/f'{nombre}.png'
            imagen.save(ruta)
            os.chmod(ruta, 0o600)
            cmd = [ejecutable, str(ruta), 'stdout', '-l', 'spa+eng', '--psm', str(psm)]
            if numerico:
                cmd += ['-c', 'tessedit_char_whitelist=0123456789.,$-']
            try:
                p = subprocess.run(cmd, capture_output=True, timeout=min(10, restante), env=env, shell=False)
            except subprocess.TimeoutExpired as exc:
                raise ErrorOCR('OCR excedió el plazo.') from exc
            if p.returncode or len(p.stdout) > 8192:
                raise ErrorOCR('OCR fallido o salida excesiva.')
            return p.stdout.decode('utf-8').strip()
        orientadas = []
        for original in imagenes:
            if original.width*original.height > 12_000_000 or original.width > original.height:
                raise ErrorOCR('Orientación o dimensiones de plantilla no admitidas.')
            imagen = original.transpose(Image.Transpose.ROTATE_270).convert('RGB')
            if imagen.width != 2400:
                imagen = imagen.resize((2400, round(imagen.height*2400/imagen.width)))
            orientadas.append(imagen)
        primera = orientadas[0]
        def campo(caja, nombre, **kwargs):
            region = ImageOps.invert(primera.crop(caja).convert('RGB'))
            return ocr(region.resize((region.width*4, region.height*4)), nombre, **kwargs)
        header = normalizar(campo((41, 331, 2356, 563), 'header'))
        if not all(k in header for k in ('BANBAJIO', 'CONECTA', 'CLABE', 'CARGOS', 'ABONOS')):
            raise ErrorOCR('Encabezado Conecta no acreditado.')
        clabes = [campo((1905, 482, 2140, 508), f'clabe-{psm}', psm=psm, numerico=True) for psm in (7, 13)]
        if clabes[0] != clabes[1] or not clabe_valida(clabes[0]):
            raise ErrorOCR('Identidad CLABE no inequívoca.')
        rango = campo((1235, 390, 1610, 430), 'periodo', psm=7)
        fechas = re.findall(r'\d{2}-[A-Za-z]{3}-\d{4}', rango)
        if len(fechas) != 2:
            raise ErrorOCR('Rango explícito de fechas ausente.')
        generado = campo((1900, 520, 2350, 552), 'generado', psm=7)
        mg = re.search(r'(\d{2}-[A-Za-z]{3}-\d{4}),?\s+(\d{2}:\d{2}:\d{2})', generado)
        mc = re.search(r'NO\.?\s*DE\s*MOVIMIENTOS\s*[:=]?\s*(\d{1,4})\b', header)
        if not mg or not mc:
            raise ErrorOCR('Fecha de generación o número de movimientos ausente.')
        cargo_encabezado = campo((1890, 392, 2225, 430), 'cargos', psm=7, numerico=True)
        cabecera = dict(clabe=clabes[0], movimientos=int(mc[1]), inicio=fecha(fechas[0]), fin=fecha(fechas[1]),
            generado=fecha(mg[1]), hora_generado=mg[2],
            cargos=total_cargos(cargo_encabezado), cargos_encabezado_original=cargo_encabezado,
            abonos=dinero(campo((1890, 432, 2225, 470), 'abonos', psm=7, numerico=True)))
        if cabecera['inicio'] > cabecera['fin'] or not 1 <= cabecera['movimientos'] <= 3000:
            raise ErrorOCR('Controles de encabezado inválidos.')
        for pagina, imagen in enumerate(orientadas, 1):
            limites, xs = estructura(imagen, pagina == 1)
            # El pie se imprime en posición fija incluso en la última página corta.
            pie = normalizar(ocr(imagen.crop((0, max(limites[-1]+4, 1368), 2400, 1465)), f'pie-{pagina}'))
            mp = re.search(r'PAGINA\s+(\d+)\s+DE\s+(\d+)', pie)
            mr = re.search(r'(\d+)\s*-\s*(\d+)\s+DE\s+(\d+)\s+REGISTRO', pie)
            if not mp or not mr or (int(mp[1]), int(mp[2])) != (pagina, len(imagenes)):
                raise ErrorOCR('Paginación documental incompleta.')
            if (int(mr[1]), int(mr[2]), int(mr[3])) != (len(filas)+1, len(filas)+len(limites)-1, cabecera['movimientos']):
                raise ErrorOCR(f'Rango de registros inconsistente en página {pagina}; control={cabecera["movimientos"]}, filas={len(limites)-1}.')
            referencias.append({'pagina': pagina, 'filas': len(limites)-1})
            for numero, (arriba, abajo) in enumerate(zip(limites, limites[1:]), 1):
                fila = {'page': pagina, 'row_on_page': numero, 'cells': {}}
                filas.append(fila)
                if len(filas) > 3000:
                    raise ErrorOCR('Límite de filas excedido.')
                for columna, izquierda, derecha in zip(COLUMNAS, xs, xs[1:]):
                    recorte = imagen.crop((izquierda+4, arriba+4, derecha-4, abajo-4))
                    trabajos.append((fila, columna, recorte.resize((recorte.width*2, recorte.height*2))))
        def leer(trabajo):
            fila, columna, imagen = trabajo
            texto = ocr(imagen, f'p{fila["page"]}r{fila["row_on_page"]}c{columna}',
                        numerico=columna in {'secuencia', 'recibo', 'cargo', 'abono', 'saldo'})
            return fila, columna, texto
        with ThreadPoolExecutor(max_workers=4) as pool:
            for fila, columna, texto in pool.map(leer, trabajos):
                fila['cells'][columna] = texto
        movimientos, cambios = validar_filas(filas, cabecera)
    return {'cabecera': cabecera, 'movimientos': movimientos, 'evidencia': {
        'paginas': referencias, 'normalizaciones': cambios, 'pares_saldo': len(movimientos)-1,
        'cobertura_mes_completo': False, 'segundos': round(limite_segundos-(deadline-time.monotonic()), 3)}}


def extraer_pdf(contenido):
    if not contenido or len(contenido) > 8*1024*1024:
        raise ErrorOCR('PDF vacío o superior a ocho MiB.')
    import pdfplumber
    with pdfplumber.open(io.BytesIO(contenido)) as pdf:
        if not 1 <= len(pdf.pages) <= 12 or any(
                min(p.width, p.height) <= 0 or max(p.width, p.height) > 2000
                or p.width*p.height > 2_000_000 for p in pdf.pages):
            raise ErrorOCR('Dimensiones o páginas fuera de límite.')
        resultado = extraer_imagenes([
            p.to_image(resolution=72 * 2400 / max(p.width, p.height)).original for p in pdf.pages])
    resultado['evidencia']['document_sha256'] = hashlib.sha256(contenido).hexdigest()
    return resultado
