"""Emparejamiento de IVA bancario sin concepto con su comisión base ya verificada.

Sólo une por prueba documental exacta: mismo recibo/autorización, folio,
secuencia consecutiva (base+1), fecha, moneda, tipo, hash de archivo y cuentas
de origen/bancaria idénticas y no vacías, con el importe de IVA declarado
explícitamente en la descripción de la base. No infiere 16%, cercanía de folio
ni empareja sólo por importe. No muta las filas originales ni su `raw`.
"""
from collections import Counter
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
import re
import unicodedata

_RECIBO_BASE = re.compile(r'RECIBO\s*#\s*([0-9]+)')
_AUTORIZACION_IVA = re.compile(r'NUMERO DE AUTORIZACION:\s*([0-9]+)')
_IVA_DECLARADO_BASE = re.compile(r'\$\s*([0-9]+(?:\.[0-9]{1,2})?)\s*IVA COMISION\b')
# Folio/secuencia son enteros exactos de dígitos ASCII, con `.0+` opcional que a
# veces agrega el exportador. Sin signo, exponente, fracción ni float: evita
# colisiones >2^53 y NaN/Infinity. Longitud acotada para rechazar basura.
_ENTERO_EXACTO = re.compile(r'([0-9]{1,20})(?:\.0+)?')


def _normalizado(texto):
    limpio = ''.join(c for c in unicodedata.normalize('NFKD', str(texto or '').upper())
                      if not unicodedata.combining(c))
    return re.sub(r'\s+', ' ', limpio).strip()


def _decimal(valor):
    try:
        return Decimal(str(valor))
    except (InvalidOperation, TypeError):
        return None


def _entero(valor):
    """Entero exacto desde dígitos ASCII (`.0+` opcional); None si no lo es."""
    texto = str(valor).strip() if valor is not None else ''
    coincidencia = _ENTERO_EXACTO.fullmatch(texto)
    if coincidencia is None:
        return None
    return int(coincidencia.group(1))


def _prueba_fila(fila):
    """Prueba suficiente por fila; nunca cuentas completas hacia afuera.

    Rechaza evidencia ausente: cuentas vacías, folio/secuencia no enteros,
    fecha que no sea date/datetime, moneda distinta de MXN o tipo fuera de
    cargo/abono. Dos filas con la misma evidencia faltante no deben coincidir.
    """
    raw = fila.get('raw') if isinstance(fila.get('raw'), dict) else {}
    cuenta_origen = str(raw.get('cuenta_origen') or '').strip()
    cuenta_bancaria = str(raw.get('cuenta_bancaria') or '').strip()
    folio = _entero(raw.get('folio'))
    secuencia = _entero(raw.get('secuencia'))
    fecha = fila.get('fecha_transaccion')
    archivo_hash = fila.get('archivo_hash')
    if (not cuenta_origen or not cuenta_bancaria or folio is None or secuencia is None
            or not isinstance(fecha, (date, datetime)) or not archivo_hash
            or fila.get('moneda') != 'MXN' or fila.get('tipo') not in {'cargo', 'abono'}):
        return None
    return {
        'cuenta_origen': cuenta_origen, 'cuenta_bancaria': cuenta_bancaria,
        'folio': folio, 'secuencia': secuencia, 'fecha': fecha,
        'moneda': fila.get('moneda'), 'tipo': fila.get('tipo'),
        'archivo_hash': fila.get('archivo_hash'),
    }


def _prueba_coincide(base, iva):
    return (base['folio'] == iva['folio'] and base['secuencia'] + 1 == iva['secuencia']
            and base['fecha'] == iva['fecha'] and base['moneda'] == iva['moneda']
            and base['tipo'] == iva['tipo'] and base['archivo_hash'] == iva['archivo_hash']
            and base['cuenta_origen'] == iva['cuenta_origen']
            and base['cuenta_bancaria'] == iva['cuenta_bancaria'])


def _unico(coincidencias):
    """Valor único e inequívoco; None si hay cero o tokens en conflicto.

    No se elige por orden de aparición: un conjunto con más de un valor
    distinto es ambiguo y no acredita prueba.
    """
    distintos = set(coincidencias)
    return next(iter(distintos)) if len(distintos) == 1 else None


def emparejar_iva_sin_concepto(filas, *, bases_verificadas, pendientes_iva):
    """Devuelve {iva_id: {base_id, grupo, prueba}} sólo para parejas inequívocas.

    `bases_verificadas` son comisiones base ya clasificadas por el
    clasificador estricto sin conflicto BENE (nunca una base pendiente).
    Ambigüedad, duplicidad o datos insuficientes deja el IVA pendiente.
    """
    por_id = {f['id']: f for f in filas}
    candidatos_por_iva = {}
    for pendiente in pendientes_iva:
        iva_fila = por_id.get(pendiente['id'])
        if iva_fila is None:
            continue
        prueba_iva = _prueba_fila(iva_fila)
        monto_iva = _decimal(iva_fila.get('monto'))
        texto_iva = _normalizado(iva_fila.get('descripcion'))
        if prueba_iva is None or monto_iva is None:
            continue
        # Sólo un IVA realmente sin concepto puede emparejarse: la cabecera antes
        # del primer separador debe ser exactamente IVA COMISION. Un IVA de TPV con
        # descripción explícita no se transforma aunque comparta tokens.
        if texto_iva.split('|', 1)[0].strip() != 'IVA COMISION':
            continue
        autorizacion = _unico(_AUTORIZACION_IVA.findall(texto_iva))
        if autorizacion is None:
            continue
        candidatos = []
        for base in bases_verificadas:
            base_fila = por_id.get(base['id'])
            if base_fila is None:
                continue
            prueba_base = _prueba_fila(base_fila)
            if prueba_base is None or not _prueba_coincide(prueba_base, prueba_iva):
                continue
            texto_base = _normalizado(base_fila.get('descripcion'))
            recibo = _unico(_RECIBO_BASE.findall(texto_base))
            iva_declarado = _unico(_IVA_DECLARADO_BASE.findall(texto_base))
            if recibo is None or iva_declarado is None:
                continue
            if recibo != autorizacion:
                continue
            if _decimal(iva_declarado) != monto_iva:
                continue
            candidatos.append(base)
        if len(candidatos) == 1:
            candidatos_por_iva[pendiente['id']] = {'base': candidatos[0], 'autorizacion': autorizacion}

    conteo_base = Counter(c['base']['id'] for c in candidatos_por_iva.values())
    emparejados = {}
    for iva_id, candidato in candidatos_por_iva.items():
        base = candidato['base']
        if conteo_base[base['id']] != 1:
            continue
        prueba_iva = _prueba_fila(por_id[iva_id])
        emparejados[iva_id] = {'base_id': base['id'], 'grupo': base['grupo'], 'prueba': {
            'recibo': candidato['autorizacion'], 'folio': str(prueba_iva['folio']),
            'secuencia_base': str(prueba_iva['secuencia'] - 1),
            'secuencia_iva': str(prueba_iva['secuencia']),
            'monto_iva': str(_decimal(por_id[iva_id]['monto'])), 'cuentas_coinciden': True}}
    return emparejados
