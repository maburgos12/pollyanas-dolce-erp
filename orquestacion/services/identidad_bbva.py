"""Validación estricta y pura del encabezado BBVA MAESTRA PYME en PDF.

El validador genérico de ``ingesta_financiera`` exige una línea ``BBVA``
exacta y un ``R.F.C.`` con punto final; ese formato no aparece en los
estados MAESTRA PYME (p. ej. ``MAESTRA PYME BBVA`` como producto, ``R.F.C``
sin punto final). Este módulo no hace I/O ni consultas: recibe el texto ya
extraído y los datos de catálogo ya cargados.
"""
from __future__ import annotations

import re
import unicodedata

TITULO = 'ESTADO DE CUENTA'
PRODUCTO = 'MAESTRA PYME BBVA'

_MARCADOR_FIN_CABECERA_RE = re.compile(r'INFORMACI[ÓO]N FINANCIERA|DETALLE DE MOVIMIENTOS')
_RFC_RE = re.compile(r'^(?:RFC|R\.F\.C\.?)(?:\s*:\s*|\s+|$)(.*)$')
_CUENTA10_RE = re.compile(r'^NO\.?\s*DE\s*CUENTA(?:\s*:\s*|\s+|$)(.*)$')
_CLABE_RE = re.compile(r'^NO\.?\s*CUENTA\s*CLABE(?:\s*:\s*|\s+|$)(.*)$')

_PESOS_CLABE = [3, 7, 1] * 6


def _normalizar(linea: str) -> str:
    return ' '.join(unicodedata.normalize('NFC', linea.upper()).split())


def _checksum_clabe_valido(clabe: str) -> bool:
    digitos = [int(c) for c in clabe]
    total = sum(d * p for d, p in zip(digitos[:17], _PESOS_CLABE[:17]))
    return (10 - total % 10) % 10 == digitos[17]


def _cabecera(texto: str) -> list[str]:
    lineas = [_normalizar(linea) for linea in texto.splitlines() if linea.strip()]
    for i, linea in enumerate(lineas):
        if _MARCADOR_FIN_CABECERA_RE.search(linea):
            return lineas[:i]
    return lineas


def _capturas(cabecera: list[str], patron: re.Pattern) -> list[str]:
    return [m.group(1) for linea in cabecera for m in (patron.match(linea),) if m]


def validar_identidad_bbva_maestra_pyme(texto: str, *, cuenta, propia, rfc_fuente: str = '') -> bool:
    """True si el encabezado BBVA MAESTRA PYME es válido e identifica a ``cuenta``.

    False si el documento no es este formato (el llamador puede intentar la
    ruta genérica). Si el formato SÍ se reconoce pero la identidad es
    inconsistente, levanta ``ValueError``: el llamador debe rechazar sin
    fallback genérico.
    """
    cabecera = _cabecera(texto)
    titulos = cabecera.count(TITULO)
    productos = cabecera.count(PRODUCTO)
    if productos == 0:
        return False
    if titulos != 1 or productos != 1:
        raise ValueError('Múltiples encabezados Estado de Cuenta / MAESTRA PYME BBVA en el mismo documento.')

    rfcs = _capturas(cabecera, _RFC_RE)
    cuentas10 = _capturas(cabecera, _CUENTA10_RE)
    clabes = _capturas(cabecera, _CLABE_RE)
    if len(rfcs) != 1:
        raise ValueError('El documento no acredita un único RFC en el encabezado.')
    if len(cuentas10) != 1:
        raise ValueError('El documento no acredita una única cuenta de 10 dígitos en el encabezado.')
    if len(clabes) != 1:
        raise ValueError('El documento no acredita una única CLABE de 18 dígitos en el encabezado.')
    rfc, cuenta10, clabe = rfcs[0], cuentas10[0], clabes[0]

    if (not re.fullmatch(r'[A-ZÑ&]{3,4}[0-9]{6}[A-Z0-9]{3}', rfc)
            or not re.fullmatch(r'[0-9]{10}', cuenta10)
            or not re.fullmatch(r'012[0-9]{15}', clabe)):
        raise ValueError('RFC, cuenta o CLABE BBVA malformados o de otro banco.')

    if not _checksum_clabe_valido(clabe):
        raise ValueError('CLABE con dígito verificador inválido.')
    if clabe[7:17] != cuenta10:
        raise ValueError('La cuenta de 10 dígitos no coincide con el componente de cuenta de la CLABE.')
    if getattr(cuenta, 'banco', None) != 'bbva':
        raise ValueError('El documento BBVA no corresponde al banco configurado de la cuenta.')
    if propia is None or not getattr(propia, 'activa', False) or not getattr(propia, 'empresa_rfc', ''):
        raise ValueError('Falta la identidad corporativa activa de la cuenta bancaria.')
    if propia.empresa_rfc != rfc:
        raise ValueError('El RFC del documento no corresponde al titular autorizado.')
    if rfc_fuente and rfc_fuente != rfc:
        raise ValueError('El RFC del documento no corresponde al RFC autorizado para esta fuente.')
    clabe_catalogo = str(getattr(propia, 'clabe', '') or '').replace(' ', '').replace('-', '')
    if clabe_catalogo != clabe:
        raise ValueError('La CLABE del documento no coincide exactamente con la CLABE autorizada.')

    numero = str(getattr(cuenta, 'numero_cuenta', '') or '').replace(' ', '').replace('-', '')
    if not re.fullmatch(r'(?:[0-9]{10}|[0-9]{20})', numero):
        raise ValueError('El número de cuenta debe contener 10 o 20 dígitos ASCII.')
    if len(numero) == 10:
        if numero != cuenta10:
            raise ValueError('El número de cuenta de 10 dígitos no coincide con el documento.')
    elif len(numero) == 20:
        # Formato legado: sólo se acepta porque CLABE y RFC del catálogo ya
        # quedaron validados exactos contra el documento arriba.
        if numero[-10:] != cuenta10:
            raise ValueError('El número de cuenta legado (20 dígitos) no coincide con el documento.')
    else:
        raise ValueError('Longitud de número de cuenta no soportada (se requieren 10 o 20 dígitos).')
    return True
