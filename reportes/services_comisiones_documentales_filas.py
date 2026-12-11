"""Normalizador puro de filas documentales (estado de cuenta ya transcrito).

Sin IO, sin ORM, sin llamadas de red ni a un router de IA: traduce filas ya
revisadas por un humano (día/página/tipo/importe/concepto/afiliación del PDF
original) al mismo esquema de fila que consume
``services_comisiones_bancarias.particionar_comisiones_bancarias`` (id,
descripcion, monto, tipo, moneda, archivo_hash, referencia, raw_tipo). No
infiere la afiliación ni clasifica grupo contable: eso lo hace la partición
existente a partir del texto ya normalizado aquí.
"""
from __future__ import annotations

import calendar
import re
from datetime import date
from decimal import Decimal

MAX_FILAS = 10000
_TIPOS_VALIDOS = {"deposito", "comision", "iva"}
_IMPORTE_RE = re.compile(r"^-?[0-9]+(?:\.[0-9]{1,2})?$")
_AFILIACION_RE = re.compile(r"^[0-9]{7}$")
_CLAVES_FILA = {"day", "page", "tipo", "importe", "concepto", "afiliacion"}


def normalizar_filas_documentales(movimientos, periodo, archivo_hash):
    """Valida y normaliza filas documentales de un único estado de cuenta.

    ``movimientos``: lista de dicts crudos (ver ``_CLAVES_FILA``), ya
    transcritos y revisados por un actor autorizado; nunca se mutan.
    ``periodo``: ``datetime.date`` (no ``datetime``) del primer día del mes.
    ``archivo_hash``: SHA-256 (64 hex minúsculas) que identifica el origen
    documental único de estas filas.

    Devuelve sólo las filas de tipo ``comision``/``iva`` (los depósitos se
    validan íntegramente pero se omiten del resultado, nunca se suman ni se
    usan para inferir nada). Si no sobrevive ninguna fila de comisión/IVA,
    levanta ``ValueError``: un estado con solo depósitos no es una fuente
    parcial válida de comisiones.
    """
    if not isinstance(movimientos, list) or not movimientos or len(movimientos) > MAX_FILAS:
        raise ValueError(f"movimientos debe ser una lista no vacía de máximo {MAX_FILAS} filas.")
    if type(periodo) is not date or periodo.day != 1:
        raise ValueError("periodo debe ser datetime.date (no datetime) y el primer día del mes.")
    if not isinstance(archivo_hash, str) or re.fullmatch(r"[0-9a-f]{64}", archivo_hash) is None:
        raise ValueError("archivo_hash debe ser un SHA-256 hexadecimal de 64 caracteres en minúsculas.")

    _, ultimo_dia = calendar.monthrange(periodo.year, periodo.month)

    filas_normalizadas = []
    hay_comision_o_iva = False
    for indice, fila in enumerate(movimientos):
        if not isinstance(fila, dict) or set(fila) != _CLAVES_FILA:
            raise ValueError(f"Fila {indice}: estructura inválida o distinta de las claves esperadas.")
        day, page, tipo = fila["day"], fila["page"], fila["tipo"]
        importe, concepto, afiliacion = fila["importe"], fila["concepto"], fila["afiliacion"]

        if type(day) is not int or not 1 <= day <= ultimo_dia:
            raise ValueError(f"Fila {indice}: day inválido para el mes del periodo.")
        if type(page) is not int or not 1 <= page <= 1000:
            raise ValueError(f"Fila {indice}: page debe ser un entero entre 1 y 1000.")
        # isinstance primero: tipo no hasheable (list/dict) rompería el "in"
        # contra el set con TypeError en vez del ValueError de negocio esperado.
        if not isinstance(tipo, str) or tipo not in _TIPOS_VALIDOS:
            raise ValueError(f"Fila {indice}: tipo debe ser deposito, comision o iva.")
        if not isinstance(importe, str) or _IMPORTE_RE.fullmatch(importe) is None:
            raise ValueError(f"Fila {indice}: importe debe ser texto decimal estricto (máximo dos decimales).")
        monto = Decimal(importe)
        if not monto.is_finite() or monto == 0:
            raise ValueError(f"Fila {indice}: importe debe ser finito y distinto de cero.")
        if not isinstance(concepto, str) or not concepto.strip() or len(concepto) > 2000:
            raise ValueError(f"Fila {indice}: concepto debe ser texto no vacío (sin solo espacios) de máximo 2000 caracteres.")
        if afiliacion is not None:
            if (not isinstance(afiliacion, str) or _AFILIACION_RE.fullmatch(afiliacion) is None
                    or not afiliacion.isascii()):
                raise ValueError(f"Fila {indice}: afiliacion debe ser None o siete dígitos ASCII.")

        if tipo == "deposito":
            continue
        hay_comision_o_iva = True
        descripcion = concepto
        if afiliacion is not None and concepto.startswith(afiliacion + " "):
            descripcion = concepto[len(afiliacion) + 1:]
        filas_normalizadas.append({
            "id": indice,
            "referencia": afiliacion or "",
            "descripcion": descripcion,
            "monto": abs(monto),
            "tipo": "abono" if monto < 0 else "cargo",
            "moneda": "MXN",
            "archivo_hash": archivo_hash,
            "raw_tipo": "",
        })

    if not hay_comision_o_iva:
        raise ValueError("El estado documental sólo contiene depósitos; no hay comisión ni IVA que normalizar.")
    return filas_normalizadas
