"""Lógica pura para el estado de cuenta BBVA MAESTRA PYME en PDF.

Resuelve la dirección (cargo/abono) de códigos ambiguos como N06 a partir de la
posición del importe frente a los encabezados CARGOS/ABONOS del mismo PDF, y
verifica los totales de control del propio documento (conteos, sumas y saldo
inicial+abonos-cargos=saldo final) antes de permitir que esas filas se usen en
una importación. Cualquier ambigüedad o control ausente/duplicado falla cerrado.
"""
from __future__ import annotations

import re
import math
import unicodedata
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable

__all__ = [
    "ControlDocumentalError",
    "ControlBBVAMaestra",
    "importe_a_decimal",
    "resolver_direccion_n06",
    "extraer_control_bbva_maestra",
    "verificar_control_bbva_maestra",
]


class ControlDocumentalError(Exception):
    """Fallo cerrado: no se puede confirmar la dirección o los controles del estado BBVA."""


def importe_a_decimal(texto: str) -> Decimal:
    if not isinstance(texto, str) or not re.fullmatch(r"-?(?:[0-9]{1,3}(?:,[0-9]{3})+|[0-9]+)\.[0-9]{2}", texto):
        raise ControlDocumentalError("Importe documental inválido; se requieren centavos explícitos.")
    try:
        return Decimal(texto.replace(",", ""))
    except InvalidOperation as exc:
        raise ControlDocumentalError(f"Importe no numérico en control documental: {texto!r}") from exc


def _headers_cargos_abonos(page_words: list[dict[str, Any]], tolerancia: float) -> dict[str, dict[str, Any]]:
    cargos = [w for w in page_words if str(w.get('text', '')).strip().upper() == 'CARGOS']
    abonos = [w for w in page_words if str(w.get('text', '')).strip().upper() == 'ABONOS']
    # Los campos financieros de la primera página también nombran cargos/abonos;
    # sólo el par de columnas en la misma línea y orden es un encabezado de tabla.
    pares = [(c, a) for c in cargos for a in abonos
             if abs(float(c['top']) - float(a['top'])) <= tolerancia and float(c['x1']) < float(a['x0'])]
    if len(pares) != 1:
        raise ControlDocumentalError('Encabezados de tabla CARGOS/ABONOS ausentes o ambiguos.')
    return dict(zip(('cargo', 'abono'), pares[0]))


def resolver_direccion_n06(
    page_words: list[dict[str, Any]],
    amount_text: str,
    *,
    tolerancia_fila: float = 3.0,
    line_text: str | None = None,
) -> str:
    """Devuelve "cargo" o "abono" según la columna donde cae el importe N06 en el PDF.

    Falla cerrado ante cualquier ambigüedad: fila N06 no localizada de forma única,
    importe repetido en la misma fila, o encabezados CARGOS/ABONOS ausentes/duplicados.
    """
    for word in page_words:
        try:
            coords = [float(word[k]) for k in ('x0', 'x1', 'top')]
        except (KeyError, TypeError, ValueError) as exc:
            raise ControlDocumentalError('Coordenadas incompletas en el PDF.') from exc
        if not all(math.isfinite(c) for c in coords) or coords[0] >= coords[1]:
            raise ControlDocumentalError('Coordenadas inválidas en el PDF.')
    n06_words = [word for word in page_words if str(word.get("text") or "").strip() == "N06"]
    if not n06_words:
        raise ControlDocumentalError("No se localizó la palabra N06 en la página del movimiento.")

    filas_validas: list[list[dict[str, Any]]] = []
    for n06_word in n06_words:
        top = float(n06_word["top"])
        fila = [word for word in page_words if abs(float(word["top"]) - top) <= tolerancia_fila]
        fila.sort(key=lambda word: float(word['x0']))
        if line_text is not None and ' '.join(str(w['text']) for w in fila).split() != line_text.split():
            continue
        importes_fila = [w for w in fila if re.fullmatch(r'-?[0-9,]+\.[0-9]{2}', str(w.get('text', '')))]
        if importes_fila and importes_fila[0]['text'] == amount_text:
            filas_validas.append(fila)

    if len(filas_validas) != 1:
        raise ControlDocumentalError(
            f"No se pudo ubicar de forma única la fila N06 con importe {amount_text!r} "
            f"(candidatas={len(filas_validas)})."
        )
    fila = filas_validas[0]
    importes = [word for word in fila if str(word.get("text") or "").strip() == amount_text]
    if len(importes) != 1:
        raise ControlDocumentalError(
            f"El importe {amount_text!r} aparece más de una vez en la fila N06; no se puede resolver."
        )

    headers = _headers_cargos_abonos(page_words, tolerancia_fila)

    importe_word = importes[0]
    centro_importe = (float(importe_word["x0"]) + float(importe_word["x1"])) / 2
    centro_cargo = (float(headers['cargo']['x0']) + float(headers['cargo']['x1'])) / 2
    centro_abono = (float(headers['abono']['x0']) + float(headers['abono']['x1'])) / 2
    if any(float(w['top']) >= float(importe_word['top']) for w in headers.values()):
        raise ControlDocumentalError('Encabezados de columna fuera de la tabla del movimiento.')
    distancia_cargo = abs(centro_importe - centro_cargo)
    distancia_abono = abs(centro_importe - centro_abono)
    if (math.isclose(distancia_cargo, distancia_abono, abs_tol=1.0)
            or min(distancia_cargo, distancia_abono) > (centro_abono - centro_cargo) / 2):
        raise ControlDocumentalError("Distancia empatada entre columnas CARGOS y ABONOS; no se puede resolver N06.")
    return "cargo" if distancia_cargo < distancia_abono else "abono"


@dataclass(frozen=True)
class ControlBBVAMaestra:
    cargos_count: int
    cargos_total: Decimal
    abonos_count: int
    abonos_total: Decimal
    saldo_inicial: Decimal
    saldo_final: Decimal


_MONEY = r'-?(?:[0-9]{1,3}(?:,[0-9]{3})+|[0-9]+)\.[0-9]{2}'


def _buscar_unico(marker: str, texto: str, *, count=False) -> re.Match[str]:
    labels = list(re.finditer(marker, texto))
    tail = (r'[ \t]+(?P<count>[0-9]+)' if count else '') + r'[ \t]+(?P<monto>' + _MONEY + r')[ \t]*$'
    matches = list(re.finditer(marker + tail, texto, re.MULTILINE))
    if len(labels) != 1 or len(matches) != 1:
        raise ControlDocumentalError('Control documental ausente, duplicado o malformado.')
    return matches[0]


def extraer_control_bbva_maestra(full_text: str) -> ControlBBVAMaestra:
    """Lee del propio PDF los totales de control: conteos/sumas de cargos y abonos y saldo inicial/final.

    Exige exactamente una coincidencia por control; ausencia o duplicado falla cerrado.
    """
    texto = ''.join(c for c in unicodedata.normalize('NFKD', full_text) if not unicodedata.combining(c)).upper()
    texto = texto.split('DETALLE DE MOVIMIENTOS', 1)[0]
    cargos = _buscar_unico(r'RETIROS[ \t]*/[ \t]*CARGOS[ \t]*\(-\)', texto, count=True)
    abonos = _buscar_unico(r'DEPOSITOS[ \t]*/[ \t]*ABONOS[ \t]*\(\+\)', texto, count=True)
    saldo_inicial = _buscar_unico(r'SALDO DE LIQUIDACION INICIAL', texto)
    saldo_final = _buscar_unico(r'SALDO FINAL[ \t]*\(\+\)', texto)
    return ControlBBVAMaestra(
        cargos_count=int(cargos.group("count")),
        cargos_total=importe_a_decimal(cargos.group("monto")),
        abonos_count=int(abonos.group("count")),
        abonos_total=importe_a_decimal(abonos.group("monto")),
        saldo_inicial=importe_a_decimal(saldo_inicial.group("monto")),
        saldo_final=importe_a_decimal(saldo_final.group("monto")),
    )


def verificar_control_bbva_maestra(
    *,
    control: ControlBBVAMaestra,
    cargos: Iterable[Decimal],
    abonos: Iterable[Decimal],
) -> None:
    """Compara los movimientos ya resueltos contra los controles originales del PDF."""
    cargos_lista = list(cargos)
    abonos_lista = list(abonos)
    if any(not v.is_finite() or v < 0 or v != v.quantize(Decimal('0.01')) for v in cargos_lista + abonos_lista):
        raise ControlDocumentalError('Los movimientos requieren importes positivos con centavos exactos.')

    if len(cargos_lista) != control.cargos_count:
        raise ControlDocumentalError(
            f"Conteo de cargos no coincide con el control del PDF: "
            f"documento={control.cargos_count}, calculado={len(cargos_lista)}."
        )
    if len(abonos_lista) != control.abonos_count:
        raise ControlDocumentalError(
            f"Conteo de abonos no coincide con el control del PDF: "
            f"documento={control.abonos_count}, calculado={len(abonos_lista)}."
        )

    suma_cargos = sum(cargos_lista, Decimal("0"))
    suma_abonos = sum(abonos_lista, Decimal("0"))
    if suma_cargos != control.cargos_total:
        raise ControlDocumentalError(
            f"Suma de cargos no coincide con el control del PDF: "
            f"documento={control.cargos_total}, calculado={suma_cargos}."
        )
    if suma_abonos != control.abonos_total:
        raise ControlDocumentalError(
            f"Suma de abonos no coincide con el control del PDF: "
            f"documento={control.abonos_total}, calculado={suma_abonos}."
        )

    saldo_calculado = control.saldo_inicial + suma_abonos - suma_cargos
    if saldo_calculado != control.saldo_final:
        raise ControlDocumentalError(
            "Saldo inicial+abonos-cargos no concuerda con el saldo final del PDF: "
            f"calculado={saldo_calculado}, documento={control.saldo_final}."
        )
