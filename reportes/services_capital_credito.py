"""Lector ``CAPITAL_CREDITO_DOCUMENTADO`` (fuente-erp-v1): capital de creditos
BBVA documentados, nunca inferido de calendario futuro ni de saldo insoluto.

Revalida identidad/evidencia de punta a punta en cada corte, reutilizando la
UNICA puerta de negocio (``conciliacion.services.creditos_documentados.
revalidar_pago_credito_documentado``): si el movimiento, la cuenta, la
contraparte, el instrumento, el CFDI (o su XML) o los documentos originales
cambiaron desde el registro, el pago deja de contar. Si CUALQUIER pago
candidato del mes no revalida, el mes completo falla cerrado: no se suma un
subconjunto parcial ni se sustituye por cero.
"""
from __future__ import annotations

import hashlib
from decimal import Decimal
from django.db.models import Q

from conciliacion.models import PagoCreditoDocumentado
from conciliacion.services.creditos_documentados import revalidar_pago_credito_documentado

CENT = Decimal("0.01")


def _naturaleza_destino(linea) -> str | None:
    """Naturaleza financiera de la partida destino, si es determinable.

    Acepta tanto el adaptador legado 2027 (fila -> ``naturaleza(fila)``) como
    el catalogo nativo (``rubro.metadata['naturaleza_financiera']``). Si la
    linea no expone ninguno de los dos (p. ej. un objeto de prueba liviano),
    devuelve ``None`` y el contrato falla cerrado hasta acreditar CAPITAL.
    """
    rubro = getattr(linea, "rubro", None)
    if rubro is not None:
        meta_rubro = getattr(rubro, "metadata", None) or {}
        if isinstance(meta_rubro, dict):
            return (meta_rubro.get("naturaleza_financiera")
                    or (meta_rubro.get("presupuesto_nativo") or {}).get("naturaleza"))
    meta_linea = getattr(linea, "metadata", None) or {}
    fila = (meta_linea.get("presupuesto_nativo") or {}).get("row") if isinstance(meta_linea, dict) else None
    if fila is not None:
        from reportes.services_presupuesto_nativo import naturaleza as _naturaleza_por_fila

        return _naturaleza_por_fila(fila)
    return None


def _validar_naturaleza_capital(linea) -> None:
    from reportes.services_fuentes_nativas import ContratoInvalido

    detectada = _naturaleza_destino(linea)
    if detectada != "CAPITAL":
        raise ContratoInvalido(
            "El lector CAPITAL_CREDITO_DOCUMENTADO solo puede alimentar una partida de naturaleza CAPITAL."
        )


def corte_capital_credito_documentado(linea, contrato):
    from reportes.services_fuentes_nativas import CoberturaIncompletaFuente

    _validar_naturaleza_capital(linea)

    filtros = contrato["filtros"]
    instrumento_id = filtros["instrumento_id"]
    rfc_empresa = filtros["rfc_empresa"]
    periodo = linea.periodo

    candidatos = list(
        PagoCreditoDocumentado.objects.select_related("instrumento", "movimiento", "cfdi_intereses")
        .filter(instrumento_id=instrumento_id)
        .filter(Q(evidencia__snapshot__movimiento__fecha_local__startswith=periodo.strftime("%Y-%m-"))
                | Q(movimiento__fecha_transaccion__year=periodo.year,
                    movimiento__fecha_transaccion__month=periodo.month))
        .order_by("pk")
    )
    if not candidatos:
        raise CoberturaIncompletaFuente(
            "No hay pagos de credito documentados para este instrumento en el mes; "
            "no equivale a cero ni se proyecta el calendario futuro como pagado."
        )

    for pago in candidatos:
        propia = pago.instrumento.cuenta_bancaria_pago
        if propia is None or not propia.activa or propia.empresa_rfc != rfc_empresa:
            raise CoberturaIncompletaFuente(
                "Un pago documentado del mes no corresponde al RFC de empresa esperado; "
                "no se sustituye por cero ni se ignora en silencio."
            )
        if not revalidar_pago_credito_documentado(pago):
            raise CoberturaIncompletaFuente(
                "Un pago documentado del mes no revalida su identidad/evidencia actual; "
                "el mes completo no se sustituye por una suma parcial ni por cero."
            )

    ids_movimiento = {pago.movimiento_id for pago in candidatos}
    if len(ids_movimiento) != len(candidatos):
        raise CoberturaIncompletaFuente("Hay pagos documentados duplicados sobre el mismo movimiento.")

    total = sum((pago.capital for pago in candidatos), Decimal("0")).quantize(CENT)
    referencias = {
        "pagos_credito_documentados": [pago.pk for pago in candidatos],
        "origen_sha256": hashlib.sha256(
            "|".join(sorted(f"{pago.pk}:{pago.huella}" for pago in candidatos)).encode("utf-8")
        ).hexdigest(),
    }
    return total, referencias
