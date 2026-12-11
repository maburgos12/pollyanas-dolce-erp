"""Registro documentado del capital pagado de un prestamo amortizable BBVA.

Alcance deliberadamente acotado a BBVA (ver ``orquestacion.services.identidad_bbva``):
si una validacion imprescindible de identidad no puede acreditarse para otro
banco, el registro falla cerrado en vez de aceptar un documento generico.

Reutiliza, sin modificarlos:
  * ``orquestacion.services.ingesta_financiera._leer_archivo_seguro`` para leer
    los documentos originales (estado de cuenta y calendario revisado) del NAS
    de contabilidad con aperturas ``O_NOFOLLOW`` en cada componente.
  * ``conciliacion.services.importador.generar_preview`` para reconstruir las
    transacciones del estado de cuenta (mismo parser ya usado en produccion).
  * ``orquestacion.services.identidad_bbva.validar_identidad_bbva_maestra_pyme``
    para acreditar que el estado de cuenta es BBVA MAESTRA PYME del titular
    configurado.
  * ``sat_client.services.base.parse_xml`` para leer el CFDI de intereses ya
    descargado (sin reinventar un parser XML).

No calcula capital a partir de saldo insoluto: el capital/intereses/IVA del
pago proviene siempre de la transcripcion documental ya revisada por un actor
autorizado (el calendario de pagos), nunca de OCR ni de una inferencia propia.

Identidad "viva" vs. huella: ``_snapshot_vivo`` es la UNICA puerta de validacion
de negocio (instrumento/contraparte/propia/cuenta/movimiento/CFDI+XML) y debe
llamarse tanto al registrar como al revalidar en cada lectura. Compara el
snapshot resultante, campo por campo, contra el guardado al registrar: un
movimiento que cambia de cargo a abono, una cuenta/CFDI con otro RFC/moneda, o
un XML con otro Folio/concepto quedan todos cubiertos por la misma comparacion,
sin necesidad de listar cada campo dos veces.
"""
from __future__ import annotations

import base64
import hashlib
import io
import json
import os
import re
from datetime import date, datetime
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from lxml import etree

from django.core.exceptions import PermissionDenied, ValidationError
from django.core.files.base import ContentFile
from django.db import IntegrityError, transaction
from django.utils import timezone

from core.access import can_view_module
from core.audit import log_event
from conciliacion.models import (
    ContraparteConciliacion,
    CuentaBancariaPropia,
    InstrumentoFinancieroConciliacion,
    PagoCreditoDocumentado,
)
from conciliacion.services.importador import ImportacionBancariaError, generar_preview
from orquestacion.services.identidad_bbva import validar_identidad_bbva_maestra_pyme
from orquestacion.services.ingesta_financiera import IngestaFinancieraError, _leer_archivo_seguro
from sat_client.models import CfdiDescargado
from sat_client.services.base import parse_xml
from syncfy_client.models import CuentaBancaria, MovimientoBancario

LECTOR_VERSION = 2

# Raiz constante del NAS de contabilidad dentro del contenedor de aplicacion;
# nunca se recibe como parametro (sería el propio freno de seguridad).
NAS_CONTABILIDAD_ROOT = "/app/storage/nas/finanzas/contabilidad"

MAX_DOCUMENTO_BYTES = 10 * 1024 * 1024
SUFIJO_CONTRATO_LEN = 10
ZONA_MAZATLAN = ZoneInfo("America/Mazatlan")

# La clave bancaria por sí sola no acredita intereses; también se exige
# descripción exclusiva del concepto y conciliación documental.
CLAVE_PROD_SERV_INTERESES = {"84121500"}
IMPUESTO_IVA = "002"
TIPO_FACTOR_EXENTO = "Exento"
TIPO_FACTOR_TASA = "Tasa"
MARCADOR_BBVA = "BBVA"

_DECIMAL_ESTRICTO_RE = re.compile(r"^[0-9]{1,12}\.[0-9]{2}$")
_CONTRATO_RE = re.compile(r"^[0-9A-Z]{1,40}$")
_FECHA_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_CENT = Decimal("0.01")


class CreditoDocumentadoError(ValidationError):
    """Error de negocio explicito; nunca se convierte en un registro parcial."""


class AlcanceNoSoportado(CreditoDocumentadoError):
    """La validacion imprescindible de identidad limita el alcance a BBVA."""


class ConflictoPagoCreditoDocumentado(CreditoDocumentadoError):
    """El movimiento, el CFDI o la fila del calendario ya estan documentados
    con un desglose distinto, o se intenta reutilizar la misma evidencia."""


# --------------------------------------------------------------------------
# Validacion estricta de escalares de entrada.
# --------------------------------------------------------------------------

def _entero_positivo(valor: Any, nombre: str) -> int:
    if type(valor) is not int or valor < 1:
        raise CreditoDocumentadoError(f"{nombre} debe ser un entero positivo.")
    return valor


def _decimal_estricto(valor: Any, *, permitir_cero: bool) -> Decimal:
    if not isinstance(valor, str) or not _DECIMAL_ESTRICTO_RE.fullmatch(valor):
        raise CreditoDocumentadoError(f"Importe decimal invalido o no estricto: {valor!r}")
    numero = Decimal(valor)
    if not numero.is_finite():
        raise CreditoDocumentadoError("Importe no finito.")
    if numero < 0 or (not permitir_cero and numero == 0):
        raise CreditoDocumentadoError("Importe fuera de rango permitido.")
    return numero


def _validar_contrato(valor: Any) -> str:
    if not isinstance(valor, str) or not _CONTRATO_RE.fullmatch(valor):
        raise CreditoDocumentadoError("Contrato completo invalido (se requiere texto alfanumerico explicito).")
    return valor


def _validar_desglose_calendario(desglose: Any, capital: Decimal, intereses: Decimal, iva: Decimal) -> date:
    if not isinstance(desglose, dict) or set(desglose) != {"fecha", "capital", "intereses", "iva", "total"}:
        raise CreditoDocumentadoError(
            "El desglose revisado del calendario debe declarar fecha, capital, intereses, iva y total."
        )
    if not isinstance(desglose["fecha"], str) or not _FECHA_RE.fullmatch(desglose["fecha"]):
        raise CreditoDocumentadoError("Fecha del calendario invalida.")
    try:
        fecha = date.fromisoformat(desglose["fecha"])
    except ValueError as exc:
        raise CreditoDocumentadoError("Fecha del calendario invalida.") from exc
    capital_cal = _decimal_estricto(desglose["capital"], permitir_cero=False)
    intereses_cal = _decimal_estricto(desglose["intereses"], permitir_cero=True)
    iva_cal = _decimal_estricto(desglose["iva"], permitir_cero=True)
    total_cal = _decimal_estricto(desglose["total"], permitir_cero=False)
    if (capital_cal, intereses_cal, iva_cal) != (capital, intereses, iva):
        raise CreditoDocumentadoError(
            "El desglose revisado del calendario no coincide con el capital/intereses/IVA declarados."
        )
    if total_cal != capital_cal + intereses_cal + iva_cal:
        raise CreditoDocumentadoError("El total revisado del calendario no concilia con la suma de sus componentes.")
    return fecha


def _fecha_local(momento) -> date:
    """Fecha calendario en America/Mazatlan de un datetime aware en BD (UTC)."""
    return timezone.localtime(momento, ZONA_MAZATLAN).date()


# --------------------------------------------------------------------------
# Lectura segura de documentos originales (NAS de contabilidad).
# --------------------------------------------------------------------------

def _ruta_absoluta_segura(ruta_relativa: Any) -> str:
    if not isinstance(ruta_relativa, bytes) or not ruta_relativa:
        raise CreditoDocumentadoError("La ruta relativa debe ser bytes no vacios.")
    if b"\x00" in ruta_relativa:
        raise CreditoDocumentadoError("La ruta relativa contiene un byte NUL.")
    partes = ruta_relativa.split(b"/")
    if any(parte in (b"", b".", b"..") for parte in partes):
        raise CreditoDocumentadoError("La ruta relativa tiene componentes vacios o de navegacion (., ..).")
    # Decodificacion por bytes exactos (surrogateescape): no se normaliza
    # Unicode ni se reinterpreta el nombre de archivo.
    relativa = os.fsdecode(ruta_relativa)
    if os.path.isabs(relativa):
        raise CreditoDocumentadoError("La ruta debe ser relativa a la raiz de contabilidad, no absoluta.")
    absoluta = os.path.join(NAS_CONTABILIDAD_ROOT, relativa)
    raiz_norm = os.path.normpath(NAS_CONTABILIDAD_ROOT)
    absoluta_norm = os.path.normpath(absoluta)
    if absoluta_norm != raiz_norm and not absoluta_norm.startswith(raiz_norm + os.sep):
        raise CreditoDocumentadoError("La ruta decodificada queda fuera de la raiz de contabilidad.")
    if absoluta_norm != absoluta:
        raise CreditoDocumentadoError("La ruta relativa no esta en forma normalizada.")
    return absoluta


def _leer_documento_seguro(ruta_relativa: Any, *, sha256_esperado: Any) -> bytes:
    if not isinstance(sha256_esperado, str) or not re.fullmatch(r"[0-9a-f]{64}", sha256_esperado):
        raise CreditoDocumentadoError("El SHA-256 esperado del documento es invalido.")
    absoluta = _ruta_absoluta_segura(ruta_relativa)
    try:
        datos = _leer_archivo_seguro(absoluta, MAX_DOCUMENTO_BYTES)
    except IngestaFinancieraError as exc:
        raise CreditoDocumentadoError(f"No se pudo leer el documento original de forma segura: {exc}") from exc
    sha_real = hashlib.sha256(datos).hexdigest()
    if sha_real != sha256_esperado:
        raise CreditoDocumentadoError("El SHA-256 del documento leido no coincide con el esperado.")
    return datos


def _texto_primera_pagina_pdf(datos: bytes) -> str:
    import pdfplumber

    try:
        with pdfplumber.open(io.BytesIO(datos)) as pdf:
            if not pdf.pages:
                raise CreditoDocumentadoError("El estado de cuenta no tiene paginas legibles.")
            return pdf.pages[0].extract_text() or ""
    except CreditoDocumentadoError:
        raise
    except Exception as exc:  # noqa: BLE001 - biblioteca externa de parseo PDF.
        raise CreditoDocumentadoError(f"No se pudo leer el encabezado del estado de cuenta: {exc}") from exc


# --------------------------------------------------------------------------
# CFDI de intereses: validacion profunda del XML (namespace/Version/Folio/
# RFCs/UUID/moneda/fecha/conceptos exclusivos de intereses/IVA coherente).
# --------------------------------------------------------------------------

def _hijos_por_nombre_local(elemento, nombre: str) -> list:
    return [h for h in elemento.iter() if isinstance(h.tag, str) and etree.QName(h).localname == nombre]


def _validar_xml_cfdi_intereses(cfdi: CfdiDescargado, *, intereses: Decimal, iva: Decimal,
                                 contraparte: ContraparteConciliacion, propia: CuentaBancariaPropia,
                                 contrato_completo: str) -> str:
    """Valida el XML del CFDI de intereses de punta a punta y devuelve su SHA-256.

    No basta con el Folio: un CFDI de comision u otro servicio con el mismo
    importe, o con RFC/moneda distintos a las columnas de ``cfdi``, se
    rechaza aqui mismo.
    """
    try:
        root = parse_xml(cfdi.xml_raw or "")
    except Exception as exc:  # noqa: BLE001 - parser XML externo (lxml).
        raise CreditoDocumentadoError("El XML del CFDI de intereses no se pudo interpretar.") from exc
    if root is None or etree.QName(root).localname != "Comprobante":
        raise CreditoDocumentadoError("El XML del CFDI de intereses no es un Comprobante CFDI valido.")
    namespace = etree.QName(root).namespace or ""
    if namespace != "http://www.sat.gob.mx/cfd/4" or root.get("Version") != "4.0":
        raise CreditoDocumentadoError("El CFDI de intereses debe ser version 4.0 del esquema CFDI vigente.")
    if root.get("TipoDeComprobante") != "I":
        raise CreditoDocumentadoError("El CFDI de intereses debe ser un comprobante de tipo Ingreso.")
    if (root.get("Moneda") or "") != "MXN" or cfdi.moneda != "MXN":
        raise CreditoDocumentadoError("El CFDI de intereses debe estar denominado en MXN.")

    folio_xml = root.get("Folio") or ""
    if not folio_xml or folio_xml != contrato_completo:
        raise CreditoDocumentadoError("El contrato completo no coincide con el Folio del CFDI de intereses.")

    try:
        subtotal_xml = Decimal(root.get("SubTotal") or "")
        total_xml = Decimal(root.get("Total") or "")
        descuento_xml = Decimal(root.get("Descuento") or "0")
    except Exception as exc:  # noqa: BLE001
        raise CreditoDocumentadoError("El CFDI de intereses tiene importes mal formados.") from exc
    if not (subtotal_xml.is_finite() and total_xml.is_finite() and descuento_xml.is_finite()):
        raise CreditoDocumentadoError("El CFDI de intereses tiene importes no finitos.")
    if subtotal_xml != cfdi.subtotal or total_xml != cfdi.total or descuento_xml != cfdi.descuento:
        raise CreditoDocumentadoError("Los importes del XML no coinciden con los registrados del CFDI.")
    if descuento_xml != 0:
        raise CreditoDocumentadoError("El CFDI de intereses no admite descuento.")
    if subtotal_xml != intereses:
        raise CreditoDocumentadoError("El SubTotal del CFDI no coincide con los intereses declarados.")
    if total_xml != intereses + iva:
        raise CreditoDocumentadoError("El Total del CFDI no coincide con intereses + IVA declarados.")

    emisor = _hijos_por_nombre_local(root, "Emisor")
    receptor = _hijos_por_nombre_local(root, "Receptor")
    timbre = _hijos_por_nombre_local(root, "TimbreFiscalDigital")
    if len(emisor) != 1 or len(receptor) != 1 or len(timbre) != 1:
        raise CreditoDocumentadoError("El CFDI de intereses no declara Emisor, Receptor o Timbre unicos.")
    rfc_emisor_xml = (emisor[0].get("Rfc") or "").upper()
    rfc_receptor_xml = (receptor[0].get("Rfc") or "").upper()
    uuid_xml = (timbre[0].get("UUID") or "").upper()
    if rfc_emisor_xml != cfdi.rfc_emisor or rfc_emisor_xml != contraparte.rfc:
        raise CreditoDocumentadoError("El RFC emisor del XML no coincide con el banco acreditado.")
    if rfc_receptor_xml != cfdi.rfc_receptor or rfc_receptor_xml != propia.empresa_rfc:
        raise CreditoDocumentadoError("El RFC receptor del XML no coincide con la empresa acreditada.")
    if uuid_xml != (cfdi.uuid or "").upper():
        raise CreditoDocumentadoError("El UUID del timbre del XML no coincide con el CFDI descargado.")

    fecha_raw = root.get("Fecha") or ""
    try:
        fecha_xml = datetime.fromisoformat(fecha_raw)
    except ValueError as exc:
        raise CreditoDocumentadoError("La Fecha del CFDI de intereses es invalida.") from exc
    if (fecha_xml.year, fecha_xml.month) != (_fecha_local(cfdi.fecha_emision).year, _fecha_local(cfdi.fecha_emision).month):
        raise CreditoDocumentadoError("La Fecha del XML no coincide con el mes registrado del CFDI.")

    conceptos = _hijos_por_nombre_local(root, "Concepto")
    if not conceptos:
        raise CreditoDocumentadoError("El CFDI de intereses no declara conceptos.")
    suma_conceptos = Decimal("0")
    for concepto in conceptos:
        clave = concepto.get("ClaveProdServ") or ""
        descripcion = (concepto.get("Descripcion") or "").upper()
        if (clave not in CLAVE_PROD_SERV_INTERESES
                or not re.search(r"\bINTER[EÉ]S(?:ES)?\b", descripcion)
                or re.search(r"\b(?:COMISI[OÓ]N(?:ES)?|SEGUROS?|CAPITAL)\b", descripcion)):
            raise CreditoDocumentadoError(
                "El CFDI de intereses tiene un concepto que no corresponde exclusivamente a intereses."
            )
        try:
            cantidad = Decimal(concepto.get("Cantidad") or "")
            valor_unitario = Decimal(concepto.get("ValorUnitario") or "")
            importe = Decimal(concepto.get("Importe") or "")
        except Exception as exc:  # noqa: BLE001
            raise CreditoDocumentadoError("Un concepto del CFDI de intereses tiene importes mal formados.") from exc
        if not (cantidad.is_finite() and valor_unitario.is_finite() and importe.is_finite()):
            raise CreditoDocumentadoError("Un concepto del CFDI de intereses tiene importes no finitos.")
        if (cantidad * valor_unitario).quantize(_CENT) != importe.quantize(_CENT):
            raise CreditoDocumentadoError("Un concepto del CFDI de intereses no concilia cantidad por valor unitario.")
        suma_conceptos += importe
    if suma_conceptos.quantize(_CENT) != subtotal_xml.quantize(_CENT):
        raise CreditoDocumentadoError("La suma de los conceptos del CFDI no concilia con el SubTotal.")

    # Los impuestos se repiten como detalle del concepto y resumen global.
    # Validar cada nivel por separado evita contar dos veces el mismo IVA.
    traslados = [t for c in conceptos for t in _hijos_por_nombre_local(c, "Traslado")]
    globales = root.findall("{http://www.sat.gob.mx/cfd/4}Impuestos/{http://www.sat.gob.mx/cfd/4}Traslados/{http://www.sat.gob.mx/cfd/4}Traslado")
    if globales:
        def firma_traslado(t):
            return tuple(t.get(k, "") for k in ("Base", "Impuesto", "TipoFactor", "TasaOCuota", "Importe"))
        if sorted(map(firma_traslado, globales)) != sorted(map(firma_traslado, traslados)):
            raise CreditoDocumentadoError("El resumen del IVA no coincide con el detalle de intereses.")
    if any((t.get("Impuesto") or "") != IMPUESTO_IVA for t in traslados):
        raise CreditoDocumentadoError("El CFDI de intereses declara impuestos trasladados distintos de IVA.")
    if iva == 0:
        if len(traslados) > 1:
            raise CreditoDocumentadoError("El CFDI de intereses declara mas de un traslado de IVA en cero.")
        if len(traslados) == 1 and (traslados[0].get("TipoFactor") != TIPO_FACTOR_EXENTO or traslados[0].get("Importe")):
            raise CreditoDocumentadoError("El traslado de IVA exento no debe declarar importe.")
    else:
        if len(traslados) != 1 or traslados[0].get("TipoFactor") != TIPO_FACTOR_TASA:
            raise CreditoDocumentadoError("El CFDI de intereses requiere exactamente un traslado de IVA con tasa.")
        try:
            importe_iva_xml = Decimal(traslados[0].get("Importe") or "")
        except Exception as exc:  # noqa: BLE001
            raise CreditoDocumentadoError("El importe del traslado de IVA es invalido.") from exc
        if importe_iva_xml.quantize(_CENT) != iva.quantize(_CENT):
            raise CreditoDocumentadoError("El importe del traslado de IVA no coincide con el IVA declarado.")

    return hashlib.sha256((cfdi.xml_raw or "").encode("utf-8")).hexdigest()


# --------------------------------------------------------------------------
# Snapshot vivo: unica puerta de validacion de negocio + identidad estable.
# --------------------------------------------------------------------------

def _snapshot_vivo(*, instrumento: InstrumentoFinancieroConciliacion, propia: CuentaBancariaPropia,
                    contraparte: ContraparteConciliacion, cuenta: CuentaBancaria,
                    movimiento: MovimientoBancario, cfdi: CfdiDescargado,
                    capital: Decimal, intereses: Decimal, iva_intereses: Decimal,
                    contrato_completo: str, referencia_bancaria: str, fecha_pago_local: date) -> dict[str, Any]:
    if not instrumento.activo or instrumento.tipo != InstrumentoFinancieroConciliacion.TIPO_PRESTAMO_AMORTIZABLE:
        raise CreditoDocumentadoError("El instrumento no es un prestamo amortizable activo.")
    if instrumento.numero_referencia != contrato_completo:
        raise CreditoDocumentadoError("El contrato completo no coincide con el numero de referencia del instrumento.")
    if propia is None or not propia.activa or not propia.empresa_rfc or propia.moneda != "MXN":
        raise CreditoDocumentadoError("La cuenta propia del instrumento no tiene identidad activa en MXN.")
    if (contraparte is None or contraparte.tipo != ContraparteConciliacion.TIPO_BANCO
            or not contraparte.activa or not contraparte.rfc
            or MARCADOR_BBVA not in (contraparte.nombre or "").upper()):
        raise CreditoDocumentadoError("El instrumento requiere una contraparte BBVA activa y acreditada.")
    if cuenta is None or not cuenta.activa or cuenta.banco != CuentaBancaria.BANCO_BBVA:
        raise AlcanceNoSoportado("Este flujo documentado solo soporta BBVA por ahora.")
    if propia.cuenta_bancaria_id != cuenta.pk:
        raise CreditoDocumentadoError("La cuenta propia no corresponde a la cuenta bancaria del movimiento.")
    if movimiento.cuenta_id != cuenta.pk:
        raise CreditoDocumentadoError("El movimiento no pertenece a la cuenta de pago del instrumento.")
    if movimiento.tipo != MovimientoBancario.TIPO_CARGO:
        raise CreditoDocumentadoError("El pago de credito debe corresponder a un cargo bancario.")
    if movimiento.moneda != "MXN":
        raise CreditoDocumentadoError("El movimiento debe estar denominado en MXN.")
    total_desglose = capital + intereses + iva_intereses
    if movimiento.monto != total_desglose:
        raise CreditoDocumentadoError("El monto del cargo no coincide con capital + intereses + IVA.")
    if fecha_pago_local != _fecha_local(movimiento.fecha_transaccion):
        raise CreditoDocumentadoError("La fecha local (America/Mazatlan) del cargo no coincide con la declarada.")

    if cfdi is None or cfdi.estatus != "vigente" or cfdi.tipo_cfdi != CfdiDescargado.TIPO_RECIBIDO:
        raise CreditoDocumentadoError("El CFDI de intereses debe estar vigente y ser un CFDI recibido.")
    mes_cfdi_local = _fecha_local(cfdi.fecha_emision).replace(day=1)
    mes_pago_local = fecha_pago_local.replace(day=1)
    if mes_cfdi_local != mes_pago_local:
        raise CreditoDocumentadoError("El CFDI de intereses no corresponde al mes local (America/Mazatlan) del pago.")

    xml_sha256 = _validar_xml_cfdi_intereses(
        cfdi, intereses=intereses, iva=iva_intereses, contraparte=contraparte, propia=propia,
        contrato_completo=contrato_completo,
    )

    if len(contrato_completo) < SUFIJO_CONTRATO_LEN:
        raise CreditoDocumentadoError("El contrato completo es demasiado corto para acreditar un sufijo.")
    sufijo = contrato_completo[-SUFIJO_CONTRATO_LEN:]
    if not (referencia_bancaria or "").endswith(sufijo):
        raise CreditoDocumentadoError("La referencia bancaria del cargo no acredita el sufijo del contrato.")

    return {
        "version": LECTOR_VERSION,
        "instrumento": {
            "id": instrumento.pk, "tipo": instrumento.tipo, "activo": instrumento.activo,
            "numero_referencia": instrumento.numero_referencia,
            "contraparte_id": instrumento.contraparte_id,
            "cuenta_bancaria_pago_id": instrumento.cuenta_bancaria_pago_id,
        },
        "contraparte": {
            "id": contraparte.pk, "tipo": contraparte.tipo, "rfc": contraparte.rfc,
            "activa": contraparte.activa, "nombre": contraparte.nombre,
        },
        "propia": {
            "id": propia.pk, "empresa_rfc": propia.empresa_rfc, "activa": propia.activa,
            "moneda": propia.moneda, "clabe": propia.clabe, "cuenta_bancaria_id": propia.cuenta_bancaria_id,
        },
        "cuenta": {"id": cuenta.pk, "banco": cuenta.banco, "activa": cuenta.activa},
        "movimiento": {
            "id": movimiento.pk, "cuenta_id": movimiento.cuenta_id, "tipo": movimiento.tipo,
            "monto": str(movimiento.monto), "moneda": movimiento.moneda,
            "fecha_local": fecha_pago_local.isoformat(), "descripcion": movimiento.descripcion,
            "referencia": referencia_bancaria,
        },
        "cfdi": {
            "id": cfdi.pk, "uuid": cfdi.uuid, "rfc_emisor": cfdi.rfc_emisor, "rfc_receptor": cfdi.rfc_receptor,
            "moneda": cfdi.moneda, "estatus": cfdi.estatus, "tipo_cfdi": cfdi.tipo_cfdi,
            "subtotal": str(cfdi.subtotal), "total": str(cfdi.total), "descuento": str(cfdi.descuento),
            "mes_local": mes_cfdi_local.isoformat(), "xml_sha256": xml_sha256,
        },
        "contrato_completo": contrato_completo,
        "capital": str(capital), "intereses": str(intereses), "iva_intereses": str(iva_intereses),
    }


def _digest(payload: Any) -> str:
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    ).hexdigest()


def _calcular_huella(*, snapshot: dict, estado_cuenta_ruta_relativa: bytes, estado_cuenta_sha256: str,
                      estado_cuenta_pagina: int, estado_cuenta_fila: int,
                      calendario_ruta_relativa: bytes, calendario_sha256: str,
                      calendario_pagina: int, calendario_fila: int, calendario_desglose: dict) -> str:
    return _digest({
        "snapshot": snapshot,
        "estado_cuenta": {
            "ruta_relativa_b64": base64.b64encode(estado_cuenta_ruta_relativa).decode("ascii"),
            "sha256": estado_cuenta_sha256, "pagina": estado_cuenta_pagina, "fila": estado_cuenta_fila,
        },
        "calendario": {
            "ruta_relativa_b64": base64.b64encode(calendario_ruta_relativa).decode("ascii"),
            "sha256": calendario_sha256, "pagina": calendario_pagina, "fila": calendario_fila,
            "desglose_revisado": calendario_desglose,
        },
    })


def _calendario_identidad(*, calendario_sha256: str, calendario_pagina: int, calendario_fila: int) -> str:
    return f"{calendario_sha256}:{calendario_pagina}:{calendario_fila}"


def _validar_permisos(actor) -> None:
    if not getattr(actor, "is_active", False):
        raise PermissionDenied("Se requiere un actor activo.")
    if not actor.has_perm("conciliacion.add_pagocreditodocumentado"):
        raise PermissionDenied("Se requiere permiso para registrar pagos de credito documentados.")
    if not can_view_module(actor, "reportes"):
        raise PermissionDenied("Se requiere acceso de vista al modulo de Reportes (fuentes financieras).")


# --------------------------------------------------------------------------
# Coincidencia del cargo dentro del estado de cuenta original (reutiliza
# generar_preview; nunca un parser propio).
# --------------------------------------------------------------------------

def _localizar_coincidencia_en_estado_cuenta(*, cuenta: CuentaBancaria, propia: CuentaBancariaPropia,
                                              movimiento: MovimientoBancario,
                                              estado_cuenta_bytes: bytes) -> str:
    texto = _texto_primera_pagina_pdf(estado_cuenta_bytes)
    try:
        reconocido = validar_identidad_bbva_maestra_pyme(
            texto, cuenta=cuenta, propia=propia, rfc_fuente=propia.empresa_rfc
        )
    except ValueError as exc:
        raise CreditoDocumentadoError(f"Identidad BBVA invalida del estado de cuenta: {exc}") from exc
    if not reconocido:
        raise AlcanceNoSoportado("El estado de cuenta no es un documento BBVA MAESTRA PYME reconocido.")

    try:
        preview = generar_preview(
            cuenta=cuenta, uploaded_file=ContentFile(estado_cuenta_bytes, name="estado_cuenta.pdf")
        )
    except ImportacionBancariaError as exc:
        raise CreditoDocumentadoError(f"El estado de cuenta no se pudo interpretar: {exc}") from exc

    fecha_local_movimiento = _fecha_local(movimiento.fecha_transaccion)
    coincidencias = [
        mov for mov in preview.movimientos
        if _fecha_local(mov.fecha) == fecha_local_movimiento
        and mov.monto == movimiento.monto
        and mov.tipo == movimiento.tipo
    ]
    if len(coincidencias) != 1:
        raise CreditoDocumentadoError(
            "El estado de cuenta no identifica de forma unica el cargo y fecha del movimiento."
        )
    return coincidencias[0].referencia or ""


# --------------------------------------------------------------------------
# Registro principal.
# --------------------------------------------------------------------------

@transaction.atomic
def registrar_pago_credito_documentado(
    *,
    actor,
    instrumento_id: int,
    movimiento_id: int,
    cfdi_intereses_id: int,
    capital: str,
    intereses: str,
    iva_intereses: str,
    contrato_completo: str,
    estado_cuenta_ruta_relativa: bytes,
    estado_cuenta_sha256: str,
    estado_cuenta_pagina: int,
    estado_cuenta_fila: int,
    calendario_ruta_relativa: bytes,
    calendario_sha256: str,
    calendario_pagina: int,
    calendario_fila: int,
    calendario_desglose: dict,
) -> PagoCreditoDocumentado:
    _validar_permisos(actor)

    instrumento_id = _entero_positivo(instrumento_id, "instrumento_id")
    movimiento_id = _entero_positivo(movimiento_id, "movimiento_id")
    cfdi_intereses_id = _entero_positivo(cfdi_intereses_id, "cfdi_intereses_id")
    _entero_positivo(estado_cuenta_pagina, "estado_cuenta_pagina")
    _entero_positivo(estado_cuenta_fila, "estado_cuenta_fila")
    _entero_positivo(calendario_pagina, "calendario_pagina")
    _entero_positivo(calendario_fila, "calendario_fila")

    capital_dec = _decimal_estricto(capital, permitir_cero=False)
    intereses_dec = _decimal_estricto(intereses, permitir_cero=True)
    iva_dec = _decimal_estricto(iva_intereses, permitir_cero=True)
    contrato_completo = _validar_contrato(contrato_completo)
    fecha_calendario = _validar_desglose_calendario(calendario_desglose, capital_dec, intereses_dec, iva_dec)

    if not isinstance(estado_cuenta_sha256, str) or not re.fullmatch(r"[0-9a-f]{64}", estado_cuenta_sha256):
        raise CreditoDocumentadoError("El SHA-256 del estado de cuenta es invalido.")
    if not isinstance(calendario_sha256, str) or not re.fullmatch(r"[0-9a-f]{64}", calendario_sha256):
        raise CreditoDocumentadoError("El SHA-256 del calendario es invalido.")

    instrumento = InstrumentoFinancieroConciliacion.objects.select_for_update().filter(pk=instrumento_id).first()
    if instrumento is None:
        raise CreditoDocumentadoError("Instrumento financiero inexistente.")
    propia = None
    if instrumento.cuenta_bancaria_pago_id is not None:
        propia = CuentaBancariaPropia.objects.select_for_update().filter(
            pk=instrumento.cuenta_bancaria_pago_id
        ).first()
    contraparte = ContraparteConciliacion.objects.select_for_update().filter(pk=instrumento.contraparte_id).first()
    cuenta = None
    if propia is not None:
        cuenta = CuentaBancaria.objects.select_for_update().filter(pk=propia.cuenta_bancaria_id).first()

    movimiento = MovimientoBancario.objects.select_for_update().filter(pk=movimiento_id).first()
    if movimiento is None:
        raise CreditoDocumentadoError("Movimiento bancario inexistente.")
    cfdi = CfdiDescargado.objects.select_for_update().filter(pk=cfdi_intereses_id).first()
    if cfdi is None:
        raise CreditoDocumentadoError("CFDI de intereses inexistente.")

    if fecha_calendario != _fecha_local(movimiento.fecha_transaccion):
        raise CreditoDocumentadoError("La fecha revisada del calendario no coincide con la fecha local del cargo.")

    estado_cuenta_bytes = _leer_documento_seguro(estado_cuenta_ruta_relativa, sha256_esperado=estado_cuenta_sha256)
    calendario_bytes = _leer_documento_seguro(calendario_ruta_relativa, sha256_esperado=calendario_sha256)
    del calendario_bytes  # sólo se ancla por SHA/ruta; su contenido no se vuelve a inferir aquí.

    if cuenta is not None and cuenta.banco != CuentaBancaria.BANCO_BBVA:
        raise AlcanceNoSoportado("Este flujo documentado solo soporta BBVA por ahora.")

    referencia_bancaria = ""
    if propia is not None and cuenta is not None:
        referencia_bancaria = _localizar_coincidencia_en_estado_cuenta(
            cuenta=cuenta, propia=propia, movimiento=movimiento, estado_cuenta_bytes=estado_cuenta_bytes,
        )

    snapshot = _snapshot_vivo(
        instrumento=instrumento, propia=propia, contraparte=contraparte, cuenta=cuenta,
        movimiento=movimiento, cfdi=cfdi, capital=capital_dec, intereses=intereses_dec,
        iva_intereses=iva_dec, contrato_completo=contrato_completo,
        referencia_bancaria=referencia_bancaria, fecha_pago_local=fecha_calendario,
    )

    huella = _calcular_huella(
        snapshot=snapshot,
        estado_cuenta_ruta_relativa=estado_cuenta_ruta_relativa, estado_cuenta_sha256=estado_cuenta_sha256,
        estado_cuenta_pagina=estado_cuenta_pagina, estado_cuenta_fila=estado_cuenta_fila,
        calendario_ruta_relativa=calendario_ruta_relativa, calendario_sha256=calendario_sha256,
        calendario_pagina=calendario_pagina, calendario_fila=calendario_fila,
        calendario_desglose=calendario_desglose,
    )
    calendario_identidad = _calendario_identidad(
        calendario_sha256=calendario_sha256, calendario_pagina=calendario_pagina, calendario_fila=calendario_fila,
    )

    # La identidad/negocio ya se revalido de punta a punta arriba (snapshot
    # recien calculado contra el estado VIVO de la base y los documentos).
    # Idempotencia/conflicto se deciden con el movimiento ya bloqueado.
    existente = PagoCreditoDocumentado.objects.select_for_update().filter(movimiento_id=movimiento_id).first()
    if existente is not None:
        if existente.huella == huella:
            return existente
        raise ConflictoPagoCreditoDocumentado(
            "Ya existe un pago documentado para este movimiento con un desglose distinto."
        )

    conflicto_cfdi = PagoCreditoDocumentado.objects.filter(
        cfdi_intereses_id=cfdi.pk
    ).exclude(movimiento_id=movimiento_id).exists()
    if conflicto_cfdi:
        raise ConflictoPagoCreditoDocumentado("El CFDI de intereses ya respalda otro pago documentado.")

    pago = PagoCreditoDocumentado(
        instrumento=instrumento, movimiento=movimiento, cfdi_intereses=cfdi,
        capital=capital_dec, intereses=intereses_dec, iva_intereses=iva_dec,
        huella=huella, calendario_identidad=calendario_identidad,
        evidencia={
            "version": LECTOR_VERSION,
            "snapshot": snapshot,
            "estado_cuenta": {
                "ruta_relativa_b64": base64.b64encode(estado_cuenta_ruta_relativa).decode("ascii"),
                "sha256": estado_cuenta_sha256, "pagina": estado_cuenta_pagina, "fila": estado_cuenta_fila,
            },
            "calendario": {
                "ruta_relativa_b64": base64.b64encode(calendario_ruta_relativa).decode("ascii"),
                "sha256": calendario_sha256, "pagina": calendario_pagina, "fila": calendario_fila,
                "desglose_revisado": calendario_desglose,
                "metodo": "transcripcion_documental_revisada",
                "revisado_por": actor.pk,
                "revisado_en": timezone.now().isoformat(),
            },
            "contrato_completo": contrato_completo,
        },
        actor=actor,
    )
    # validate_unique=False: la unicidad de huella/calendario_identidad se
    # resuelve con el candado del movimiento + el IntegrityError de abajo,
    # para que el conflicto sea siempre ConflictoPagoCreditoDocumentado y no
    # un ValidationError generico de Django adelantado por full_clean.
    pago.full_clean(validate_unique=False)
    try:
        pago.save()
    except IntegrityError as exc:
        raise ConflictoPagoCreditoDocumentado(
            "La fila del calendario (SHA/pagina/fila) ya respalda otro pago documentado."
        ) from exc

    log_event(
        actor, "pago_credito_documentado_registrado", "conciliacion.PagoCreditoDocumentado", str(pago.pk),
        {
            "instrumento_id": instrumento.pk, "movimiento_id": movimiento.pk, "cfdi_intereses_id": cfdi.pk,
            "capital": str(capital_dec), "intereses": str(intereses_dec), "iva_intereses": str(iva_dec),
            "huella": huella,
        },
    )
    return pago


# --------------------------------------------------------------------------
# Revalidacion para lectura (reportes.services_capital_credito): reconstruye
# el mismo snapshot con el estado VIVO actual y lo compara contra el firmado
# al registrar. Cualquier diferencia, en cualquier campo, invalida el pago.
# --------------------------------------------------------------------------

def revalidar_pago_credito_documentado(pago: PagoCreditoDocumentado) -> bool:
    # Despacho lazy (evita import circular a nivel de modulo): la evidencia
    # de un pago STM (contraparte financiera no bancaria, cuenta propia
    # Bajio) se marca con este discriminador explicito y se revalida con sus
    # propias reglas en conciliacion.services.capital_stm_documentado; el
    # literal debe coincidir EXACTO con `DISCRIMINADOR_STM` de ese modulo.
    # Un pago BBVA nunca lleva esta clave, por lo que sigue el camino de
    # abajo sin cambios.
    if (pago.evidencia or {}).get("discriminador") == "stm_auxiliar_v1":
        from conciliacion.services.capital_stm_documentado import revalidar_pago_capital_stm_documentado

        return revalidar_pago_capital_stm_documentado(pago)

    try:
        instrumento = InstrumentoFinancieroConciliacion.objects.get(pk=pago.instrumento_id)
        movimiento = MovimientoBancario.objects.get(pk=pago.movimiento_id)
        cfdi = CfdiDescargado.objects.get(pk=pago.cfdi_intereses_id)
    except (InstrumentoFinancieroConciliacion.DoesNotExist, MovimientoBancario.DoesNotExist,
            CfdiDescargado.DoesNotExist):
        return False

    propia = None
    if instrumento.cuenta_bancaria_pago_id is not None:
        propia = CuentaBancariaPropia.objects.filter(pk=instrumento.cuenta_bancaria_pago_id).first()
    contraparte = instrumento.contraparte
    cuenta = CuentaBancaria.objects.filter(pk=propia.cuenta_bancaria_id).first() if propia is not None else None

    evidencia = pago.evidencia or {}
    estado_cuenta_doc = evidencia.get("estado_cuenta") or {}
    calendario_doc = evidencia.get("calendario") or {}
    snapshot_guardado = evidencia.get("snapshot")
    if not snapshot_guardado:
        return False

    try:
        ruta_estado = base64.b64decode(estado_cuenta_doc.get("ruta_relativa_b64", ""), validate=True)
        ruta_calendario = base64.b64decode(calendario_doc.get("ruta_relativa_b64", ""), validate=True)
        estado_cuenta_bytes = _leer_documento_seguro(ruta_estado, sha256_esperado=estado_cuenta_doc.get("sha256", ""))
        _leer_documento_seguro(ruta_calendario, sha256_esperado=calendario_doc.get("sha256", ""))
        referencia_bancaria = ""
        if propia is not None and cuenta is not None:
            referencia_bancaria = _localizar_coincidencia_en_estado_cuenta(
                cuenta=cuenta, propia=propia, movimiento=movimiento, estado_cuenta_bytes=estado_cuenta_bytes,
            )
        fecha_pago_local = _fecha_local(movimiento.fecha_transaccion)
        snapshot_vivo = _snapshot_vivo(
            instrumento=instrumento, propia=propia, contraparte=contraparte, cuenta=cuenta,
            movimiento=movimiento, cfdi=cfdi, capital=pago.capital, intereses=pago.intereses,
            iva_intereses=pago.iva_intereses, contrato_completo=evidencia.get("contrato_completo", ""),
            referencia_bancaria=referencia_bancaria, fecha_pago_local=fecha_pago_local,
        )
    except Exception:  # noqa: BLE001 - cualquier falla de lectura/validacion invalida el pago.
        return False

    try:
        desglose = calendario_doc["desglose_revisado"]
        fecha_revisada = _validar_desglose_calendario(desglose, pago.capital, pago.intereses, pago.iva_intereses)
        huella = _calcular_huella(
            snapshot=snapshot_vivo,
            estado_cuenta_ruta_relativa=ruta_estado, estado_cuenta_sha256=estado_cuenta_doc["sha256"],
            estado_cuenta_pagina=_entero_positivo(estado_cuenta_doc["pagina"], "pagina"),
            estado_cuenta_fila=_entero_positivo(estado_cuenta_doc["fila"], "fila"),
            calendario_ruta_relativa=ruta_calendario, calendario_sha256=calendario_doc["sha256"],
            calendario_pagina=_entero_positivo(calendario_doc["pagina"], "pagina"),
            calendario_fila=_entero_positivo(calendario_doc["fila"], "fila"),
            calendario_desglose=desglose,
        )
        identidad = _calendario_identidad(calendario_sha256=calendario_doc["sha256"],
                                         calendario_pagina=calendario_doc["pagina"], calendario_fila=calendario_doc["fila"])
    except (KeyError, TypeError, ValidationError):
        return False
    return (snapshot_vivo == snapshot_guardado and huella == pago.huella
            and identidad == pago.calendario_identidad and fecha_revisada == fecha_pago_local)
