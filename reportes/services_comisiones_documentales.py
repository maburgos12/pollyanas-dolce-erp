"""Lector ``COMISIONES_DOCUMENTALES``: comisiones bancarias documentadas desde
la extracción del estado de cuenta ORIGINAL (PDF) ya cotejada contra CFDI,
para los meses donde el importador de movimientos bancarios (``manual_csv``)
no tiene el archivo cargado. Nunca sustituye un mes con fallback silencioso
ni cero: si el mes no está en ``controles_documentales``, delega íntegro en
``services_comisiones_bancarias.corte_comisiones`` (subtotal bancario parcial
y diferencia fiscal separada); si está, exige el control documental completo y falla cerrado ante
cualquier falta o alteración.

Custodia: el control es un JSON content-addressed (nombre = sha256 de su
propio contenido canónico) en una raíz PRIVADA fuera de ``MEDIA_URL``
(``_root_controles_comisiones``), nunca servida por HTTP. No crea
``ImportacionBancaria`` ni ``MovimientoBancario``: eso aparentaría una
importación bancaria que nunca ocurrió. No parsea/OCR-ea el PDF original:
sólo coteja tamaño y SHA-256 del documento ya identificado por el revisor,
reutilizando lectura segura con descriptores NOFOLLOW por componente
(``orquestacion.services.ingesta_financiera._leer_archivo_seguro``) y la
resolución de ruta del NAS de contabilidad
(``conciliacion.services.creditos_documentados._ruta_absoluta_segura``).
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import unicodedata
from datetime import date
from decimal import Decimal
from zoneinfo import ZoneInfo

from django.core.exceptions import PermissionDenied, ValidationError
from django.utils import timezone

from core.access import can_manage_module, can_manage_rentabilidad
from core.audit import log_event
from rentabilidad.services_historial import digest

CENT = Decimal("0.01")
CONTRATO_CONTROL = "control-comisiones-documentales-v1"
ZONA_MAZATLAN = ZoneInfo("America/Mazatlan")
# Identidad exacta del banco emisor del extra central: un catálogo por nombre
# ("icontains BBVA") no acredita identidad por sí solo; el RFC exacto sí.
RFC_BBVA = "BBA830831LJ2"

_CLAVES_PAYLOAD = {
    "contrato", "periodo", "cuenta_id", "rfc_empresa", "cuenta_documento", "revisado_por",
    "estado_cuenta", "movimientos", "cfdi_control_ids", "gastos_control_ids", "extras_central_gasto_ids",
}
_RFC_RE = re.compile(r"[A-Z&Ñ]{3,4}[0-9]{6}[A-Z0-9]{3}")
_CUENTA_DOC_RE = re.compile(r"[0-9]{10,18}")
_SHA_RE = re.compile(r"[0-9a-f]{64}")
_ARCHIVO_RE = re.compile(r"[0-9a-f]{64}\.json")
_PERIODO_RE = re.compile(r"\d{4}-(?:0[1-9]|1[0-2])-01")
_MAX_CFDI_IDS = 200
_MAX_GASTO_IDS = 200
_MAX_EXTRA_IDS = 20
_MAX_JSON_BYTES = 2 * 1024 * 1024
_MAX_ESTADO_CUENTA_BYTES = 100 * 1024 * 1024
_CONCEPTO_EXTRA_BBVA = "TOTAL COMISIONES"


class ControlComisionesDocumentalesError(ValidationError):
    """Error de negocio explícito del control documental: nunca se traduce
    en un registro parcial ni en una lectura con datos sustituidos."""


# ---------------------------------------------------------------------------
# Raíz privada de custodia (recalculada en cada llamada: permite
# override_settings(BASE_DIR=...) en pruebas sin constante de módulo).
# ---------------------------------------------------------------------------

def _root_controles_comisiones() -> str:
    from django.conf import settings

    return os.path.join(str(settings.BASE_DIR), "storage", "controles_financieros", "comisiones")


# ---------------------------------------------------------------------------
# Validación estricta de escalares/listas de IDs.
# ---------------------------------------------------------------------------

def _entero_positivo(valor) -> bool:
    return type(valor) is int and not isinstance(valor, bool) and valor >= 1


def _lista_ids(valor, *, maximo):
    if (not isinstance(valor, list) or len(valor) > maximo
            or any(not _entero_positivo(v) for v in valor)
            or len(set(valor)) != len(valor)):
        raise ControlComisionesDocumentalesError(
            "Se requiere una lista de identificadores enteros positivos y distintos."
        )
    return valor


def _estructura_payload(payload) -> dict:
    if not isinstance(payload, dict) or set(payload) != _CLAVES_PAYLOAD:
        raise ControlComisionesDocumentalesError("El control documental tiene claves desconocidas o incompletas.")
    if payload["contrato"] != CONTRATO_CONTROL:
        raise ControlComisionesDocumentalesError(
            f"El control debe declarar 'contrato': '{CONTRATO_CONTROL}'."
        )
    if not isinstance(payload["periodo"], str) or _PERIODO_RE.fullmatch(payload["periodo"]) is None:
        raise ControlComisionesDocumentalesError("periodo debe ser una fecha YYYY-MM-01 explícita.")
    try:
        periodo = date.fromisoformat(payload["periodo"])
    except ValueError as exc:
        raise ControlComisionesDocumentalesError("periodo no es una fecha ISO válida.") from exc
    if not _entero_positivo(payload["cuenta_id"]):
        raise ControlComisionesDocumentalesError("cuenta_id debe ser un entero positivo.")
    if not isinstance(payload["rfc_empresa"], str) or _RFC_RE.fullmatch(payload["rfc_empresa"]) is None:
        raise ControlComisionesDocumentalesError("rfc_empresa inválido.")
    if not isinstance(payload["cuenta_documento"], str) or _CUENTA_DOC_RE.fullmatch(payload["cuenta_documento"]) is None:
        raise ControlComisionesDocumentalesError("cuenta_documento inválida.")
    if not _entero_positivo(payload["revisado_por"]):
        raise ControlComisionesDocumentalesError("revisado_por debe ser un entero positivo.")
    estado_cuenta = payload["estado_cuenta"]
    if (not isinstance(estado_cuenta, dict) or set(estado_cuenta) != {"ruta_relativa", "sha256", "tamano"}
            or not isinstance(estado_cuenta["ruta_relativa"], str) or not estado_cuenta["ruta_relativa"]
            or not isinstance(estado_cuenta["sha256"], str) or _SHA_RE.fullmatch(estado_cuenta["sha256"]) is None
            or not _entero_positivo(estado_cuenta["tamano"])):
        raise ControlComisionesDocumentalesError("estado_cuenta requiere ruta_relativa, sha256 y tamano explícitos.")
    if not isinstance(payload["movimientos"], list) or not 1 <= len(payload["movimientos"]) <= 10000:
        raise ControlComisionesDocumentalesError("movimientos debe ser una lista de 1 a 10000 filas documentales.")
    cfdi_ids = _lista_ids(payload["cfdi_control_ids"], maximo=_MAX_CFDI_IDS)
    if not cfdi_ids:
        raise ControlComisionesDocumentalesError("Se requiere al menos un CFDI control explícito.")
    gastos_ids = _lista_ids(payload["gastos_control_ids"], maximo=_MAX_GASTO_IDS)
    extras_ids = _lista_ids(payload["extras_central_gasto_ids"], maximo=_MAX_EXTRA_IDS)
    if set(extras_ids) & set(gastos_ids):
        raise ControlComisionesDocumentalesError("Un gasto no puede ser control y extra central a la vez.")
    return {"periodo": periodo, "cfdi_ids": cfdi_ids, "gastos_ids": gastos_ids, "extras_ids": extras_ids}


def _validar_revisor(revisado_por: int) -> None:
    from django.contrib.auth import get_user_model

    Usuario = get_user_model()
    usuario = Usuario.objects.filter(pk=revisado_por, is_active=True).first()
    if usuario is None or not (can_manage_module(usuario, "reportes") or can_manage_rentabilidad(usuario)):
        raise ControlComisionesDocumentalesError(
            "revisado_por debe ser un usuario activo con permisos de Reportes o Rentabilidad."
        )


# ---------------------------------------------------------------------------
# Cotejo de integridad del estado de cuenta ORIGINAL (sólo tamaño + SHA-256,
# nunca se parsea/OCR-ea aquí).
# ---------------------------------------------------------------------------

def _verificar_estado_cuenta_original(estado_cuenta: dict) -> None:
    from conciliacion.services.creditos_documentados import CreditoDocumentadoError, _ruta_absoluta_segura
    from orquestacion.services.ingesta_financiera import IngestaFinancieraError, _leer_archivo_seguro

    try:
        absoluta = _ruta_absoluta_segura(estado_cuenta["ruta_relativa"].encode("utf-8"))
    except CreditoDocumentadoError as exc:
        raise ControlComisionesDocumentalesError(
            f"La ruta del estado de cuenta original es inválida: {exc}"
        ) from exc
    try:
        datos = _leer_archivo_seguro(absoluta, _MAX_ESTADO_CUENTA_BYTES)
    except IngestaFinancieraError as exc:
        raise ControlComisionesDocumentalesError(
            f"No se pudo leer el estado de cuenta original de forma segura: {exc}"
        ) from exc
    if (not datos.startswith(b"%PDF-") or len(datos) != estado_cuenta["tamano"]
            or hashlib.sha256(datos).hexdigest() != estado_cuenta["sha256"]):
        raise ControlComisionesDocumentalesError(
            "El estado de cuenta original cambió de tamaño o contenido desde que se documentó el control."
        )


# ---------------------------------------------------------------------------
# Extra central BBVA: reutiliza un GastoOperativoMensual REAL existente, sin
# duplicarlo; valida el XML de punta a punta (un único concepto exclusivo de
# comisiones, sin descuento/mezcla, base+IVA=total=Gasto.monto).
# ---------------------------------------------------------------------------

def _normalizar_texto(texto: str) -> str:
    sin_acentos = "".join(c for c in unicodedata.normalize("NFKD", texto.upper()) if not unicodedata.combining(c))
    return re.sub(r"\s+", " ", sin_acentos).strip()


def _validar_extra_bbva_xml(cfdi, gasto, *, rfc_empresa):
    """Valida el XML del extra central de punta a punta: namespace/Version,
    Emisor/Receptor/Timbre únicos y coherentes con el registro SAT, un único
    concepto exclusivo de comisiones, el nodo ``Impuestos`` agregado sin
    retenciones y conciliado contra el IVA del concepto, y base+IVA=total=
    monto del gasto reutilizado. Un XML adulterado a otro emisor/receptor/UUID
    con los mismos importes queda rechazado aquí, no sólo por el catálogo."""
    from lxml import etree

    def error(texto):
        raise ControlComisionesDocumentalesError(f"El extra central BBVA (CFDI {cfdi.pk}) {texto}")

    xml = (cfdi.xml_raw or "").encode()
    if not xml or len(xml) > 2 * 1024 * 1024:
        error("no tiene XML acreditado o excede el límite de lectura.")
    try:
        root = etree.fromstring(xml, etree.XMLParser(resolve_entities=False, no_network=True, recover=False))
        ns = etree.QName(root).namespace
        version_esperada = {"http://www.sat.gob.mx/cfd/4": "4.0", "http://www.sat.gob.mx/cfd/3": "3.3"}
        if (root.getroottree().docinfo.doctype or ns not in version_esperada
                or root.tag != f"{{{ns}}}Comprobante" or root.get("Version") != version_esperada[ns]):
            raise ValueError("no es un Comprobante CFDI admitido o la versión no coincide")

        def unico(nombre):
            nodos = root.findall(f"{{{ns}}}{nombre}")
            if len(nodos) != 1:
                raise ValueError(f"no declara un único nodo {nombre}")
            return nodos[0]

        def importe(valor):
            if not isinstance(valor, str) or re.fullmatch(r"[0-9]+(?:\.[0-9]{1,6})?", valor) is None:
                raise ValueError("tiene un importe ausente o inválido")
            return Decimal(valor)

        emisor, receptor = unico("Emisor"), unico("Receptor")
        timbres = unico("Complemento").findall("{http://www.sat.gob.mx/TimbreFiscalDigital}TimbreFiscalDigital")
        if (len(timbres) != 1 or timbres[0].get("UUID", "").upper() != (cfdi.uuid or "").upper()
                or emisor.get("Rfc") != cfdi.rfc_emisor or cfdi.rfc_emisor != RFC_BBVA
                or receptor.get("Rfc") != cfdi.rfc_receptor or cfdi.rfc_receptor != rfc_empresa
                or root.get("Moneda") != "MXN" or cfdi.moneda != "MXN"
                or root.get("TipoDeComprobante") != cfdi.tipo_comprobante or cfdi.tipo_comprobante != "I"
                or importe(root.get("Descuento", "0")) != 0 or cfdi.descuento != 0):
            raise ValueError("tiene identidad XML/registro SAT incoherente (emisor/receptor/UUID/moneda/tipo)")

        conceptos_nodo = unico("Conceptos")
        nodos = conceptos_nodo.findall(f"{{{ns}}}Concepto")
        if len(nodos) != 1:
            raise ValueError("requiere exactamente un único concepto")
        concepto = nodos[0]
        if _normalizar_texto(concepto.get("Descripcion", "")) != _CONCEPTO_EXTRA_BBVA:
            raise ValueError(f"no declara un concepto exclusivo de '{_CONCEPTO_EXTRA_BBVA}'")
        if importe(concepto.get("Descuento", "0")) != 0:
            raise ValueError("no admite descuento en el concepto")
        base = importe(concepto.get("Importe"))
        traslados = concepto.findall(f"{{{ns}}}Impuestos/{{{ns}}}Traslados/{{{ns}}}Traslado")
        iva = Decimal("0")
        if traslados:
            if len(traslados) != 1 or traslados[0].get("Impuesto") != "002":
                raise ValueError("declara impuestos trasladados distintos de un único IVA")
            iva = importe(traslados[0].get("Importe"))

        impuestos_globales = unico("Impuestos")
        if impuestos_globales.find(f"{{{ns}}}Retenciones") is not None:
            raise ValueError("declara retenciones; el extra central no las admite")
        total_trasladado_raw = impuestos_globales.get("TotalImpuestosTrasladados")
        if traslados:
            if total_trasladado_raw is None or importe(total_trasladado_raw).quantize(CENT) != iva.quantize(CENT):
                raise ValueError("el resumen de impuestos trasladados no concilia con el único concepto")
        elif total_trasladado_raw is not None and importe(total_trasladado_raw) != 0:
            raise ValueError("declara un resumen de impuestos trasladados sin respaldo en el concepto")

        subtotal, total = importe(root.get("SubTotal")), importe(root.get("Total"))
        if subtotal != base or subtotal != cfdi.subtotal or total != cfdi.total:
            raise ValueError("tiene importes de XML que no concilian con el CFDI registrado")
        if (base + iva).quantize(CENT) != total.quantize(CENT):
            raise ValueError("no concilia base + IVA contra el total")
        if total.quantize(CENT) != gasto.monto.quantize(CENT):
            raise ValueError("no coincide con el monto del gasto operativo reutilizado")
        return base.quantize(CENT), iva.quantize(CENT)
    except (etree.XMLSyntaxError, ValueError, ArithmeticError, TypeError, KeyError) as exc:
        error(f"no acredita identidad/importes: {exc}")


# ---------------------------------------------------------------------------
# Validación de contenido COMPARTIDA entre lectura (corte) y escritura
# (guardar_control_documental): evita que ambos caminos diverjan.
# ---------------------------------------------------------------------------

def _validar_contenido_control(payload: dict, *, estructura: dict, archivo_hash: str) -> dict:
    from sat_client.models import CfdiDescargado
    from conciliacion.models import ContraparteConciliacion
    from .models import CentroCosto, GastoOperativoMensual
    from .services_comisiones_bancarias import _control_cfdi
    from .services_comisiones_documentales_filas import normalizar_filas_documentales

    periodo = estructura["periodo"]
    cfdi_ids = estructura["cfdi_ids"]

    _validar_revisor(payload["revisado_por"])
    from conciliacion.models import CuentaBancariaPropia
    if not CuentaBancariaPropia.objects.filter(
            cuenta_bancaria_id=payload["cuenta_id"], activa=True,
            cuenta_bancaria__activa=True, cuenta_bancaria__banco="banbajio",
            moneda="MXN", empresa_rfc=payload["rfc_empresa"]).exclude(clabe="").exists():
        raise ControlComisionesDocumentalesError("La cuenta propia activa, moneda y empresa no están acreditadas.")

    cfdis = {
        c.pk: c
        for c in CfdiDescargado.objects.filter(
            pk__in=cfdi_ids, rfc_receptor=payload["rfc_empresa"],
            tipo_cfdi=CfdiDescargado.TIPO_RECIBIDO, estatus__iexact="vigente",
        )
    }
    if set(cfdis) != set(cfdi_ids):
        raise ControlComisionesDocumentalesError(
            "Un CFDI control no está vigente, no es recibido o no corresponde al RFC de empresa."
        )
    filtros_cfdi = {"cuenta_documento": payload["cuenta_documento"], "rfc_empresa": payload["rfc_empresa"]}
    controles_cfdi = []
    base_doc = iva_doc = Decimal("0")
    for cfdi_id in cfdi_ids:
        resultado = _control_cfdi(cfdis[cfdi_id], periodo, filtros_cfdi)
        if resultado is None:
            raise ControlComisionesDocumentalesError(
                f"El CFDI {cfdi_id} no produjo un control fiscal válido del mes económico."
            )
        base_doc += resultado[0]
        iva_doc += resultado[1]
        controles_cfdi.append(resultado[2])

    gastos_existentes = list(
        GastoOperativoMensual.objects.filter(cfdi_soporte_id__in=cfdi_ids).select_related("cfdi_soporte")
    )
    if len({g.cfdi_soporte_id for g in gastos_existentes}) != len(gastos_existentes):
        raise ControlComisionesDocumentalesError("Más de un gasto reconocido respalda el mismo CFDI control.")
    por_cfdi = {g.cfdi_soporte_id: g for g in gastos_existentes}
    if {g.pk for g in gastos_existentes} != set(estructura["gastos_ids"]):
        raise ControlComisionesDocumentalesError(
            "gastos_control_ids debe declarar exactamente los gastos ya reconocidos de estos CFDI, sin omitir ni añadir."
        )
    for cfdi_id, gasto in por_cfdi.items():
        cfdi = cfdis[cfdi_id]
        if (gasto.tipo_dato != GastoOperativoMensual.TIPO_DATO_REAL or gasto.es_estimado
                or gasto.periodo != periodo or gasto.monto != cfdi.total):
            raise ControlComisionesDocumentalesError(
                f"El gasto {gasto.pk} no concilia tipo, periodo o monto bruto con el CFDI {cfdi_id}."
            )

    extra_base = extra_iva = Decimal("0")
    extras_detalle = []
    cfdis_extras_vistos = set()
    for extra_id in estructura["extras_ids"]:
        gasto = GastoOperativoMensual.objects.select_related("cfdi_soporte", "centro_costo").filter(pk=extra_id).first()
        if (gasto is None or gasto.tipo_dato != GastoOperativoMensual.TIPO_DATO_REAL or gasto.es_estimado
                or gasto.periodo != periodo or gasto.cfdi_soporte is None):
            raise ControlComisionesDocumentalesError(
                f"El extra central {extra_id} no es un gasto real, documentado y del mismo periodo económico."
            )
        if gasto.centro_costo.tipo != CentroCosto.TIPO_CORPORATIVO:
            raise ControlComisionesDocumentalesError(
                f"El extra central {extra_id} no está capturado en un centro de costo corporativo (central)."
            )
        cfdi = gasto.cfdi_soporte
        if cfdi.pk in cfdi_ids or cfdi.pk in cfdis_extras_vistos:
            raise ControlComisionesDocumentalesError(
                f"El CFDI {cfdi.pk} del extra central {extra_id} ya está usado como CFDI control o en otro extra."
            )
        cfdis_extras_vistos.add(cfdi.pk)
        if GastoOperativoMensual.objects.filter(cfdi_soporte_id=cfdi.pk).count() != 1:
            raise ControlComisionesDocumentalesError("El CFDI del extra tiene más de un gasto reconocido.")
        if (cfdi.tipo_cfdi != CfdiDescargado.TIPO_RECIBIDO or cfdi.estatus.lower() != "vigente"
                or cfdi.rfc_receptor != payload["rfc_empresa"] or cfdi.moneda != "MXN"):
            raise ControlComisionesDocumentalesError(
                f"El CFDI del extra central {extra_id} no acredita identidad fiscal vigente/receptor/moneda."
            )
        if cfdi.rfc_emisor != RFC_BBVA:
            raise ControlComisionesDocumentalesError(f"El extra central {extra_id} no tiene emisor BBVA acreditado.")
        contrapartes = list(ContraparteConciliacion.objects.filter(
            tipo=ContraparteConciliacion.TIPO_BANCO, activa=True, rfc=RFC_BBVA, nombre__icontains="BBVA"
        ))
        if len(contrapartes) != 1:
            raise ControlComisionesDocumentalesError(
                f"El extra central {extra_id} no acredita un único banco BBVA en el catálogo de contrapartes."
            )
        fecha_emision_local = timezone.localtime(cfdi.fecha_emision, ZONA_MAZATLAN).date()
        if fecha_emision_local.replace(day=1) != periodo:
            raise ControlComisionesDocumentalesError(
                f"El CFDI del extra central {extra_id} se emitió en un mes distinto del periodo económico."
            )
        base_x, iva_x = _validar_extra_bbva_xml(cfdi, gasto, rfc_empresa=payload["rfc_empresa"])
        extra_base += base_x
        extra_iva += iva_x
        extras_detalle.append({"gasto_id": extra_id, "cfdi_id": cfdi.pk, "base": str(base_x), "iva": str(iva_x)})

    try:
        filas = normalizar_filas_documentales(payload["movimientos"], periodo, archivo_hash)
    except ValueError as exc:
        raise ControlComisionesDocumentalesError(f"Las filas documentales no se pudieron normalizar: {exc}") from exc

    # Cotejo temprano (compartido lectura/escritura): la suma firmada de
    # comisión/IVA transcritos debe conciliar con el control fiscal de los
    # CFDI ANTES de persistir, aunque aquí no se conozcan las afiliaciones
    # para partir CENTRAL/SUCURSALES (eso lo hace sólo el lector).
    suma_comision = sum(
        (Decimal(f["importe"]) for f in payload["movimientos"] if f["tipo"] == "comision"), Decimal("0")
    )
    suma_iva = sum(
        (Decimal(f["importe"]) for f in payload["movimientos"] if f["tipo"] == "iva"), Decimal("0")
    )
    if suma_comision.quantize(CENT) != base_doc.quantize(CENT) or suma_iva.quantize(CENT) != iva_doc.quantize(CENT):
        raise ControlComisionesDocumentalesError(
            "La suma documental de comisión/IVA no concilia con el control fiscal de los CFDI."
        )

    _verificar_estado_cuenta_original(payload["estado_cuenta"])

    return {
        "filas": filas,
        "controles_cfdi": controles_cfdi,
        "base_doc": base_doc.quantize(CENT),
        "iva_doc": iva_doc.quantize(CENT),
        "gastos_reconocidos": sorted(g.pk for g in por_cfdi.values()),
        "extras": {"base": extra_base.quantize(CENT), "iva": extra_iva.quantize(CENT), "detalle": extras_detalle},
    }


# ---------------------------------------------------------------------------
# Lectura del control documental desde la custodia privada (content-addressed).
# ---------------------------------------------------------------------------

def _leer_control_documento(ref: dict) -> tuple[dict, str]:
    from orquestacion.services.ingesta_financiera import IngestaFinancieraError, _leer_archivo_seguro

    if (not isinstance(ref, dict) or set(ref) != {"archivo", "sha256"}
            or not isinstance(ref.get("archivo"), str) or _ARCHIVO_RE.fullmatch(ref["archivo"]) is None
            or not isinstance(ref.get("sha256"), str) or _SHA_RE.fullmatch(ref["sha256"]) is None
            or ref["archivo"] != f"{ref['sha256']}.json"):
        raise ControlComisionesDocumentalesError("La referencia de control documental es inválida.")
    ruta = os.path.join(_root_controles_comisiones(), ref["archivo"])
    try:
        datos = _leer_archivo_seguro(ruta, _MAX_JSON_BYTES)
    except IngestaFinancieraError as exc:
        raise ControlComisionesDocumentalesError(
            f"No se pudo leer el control documental de forma segura: {exc}"
        ) from exc
    if hashlib.sha256(datos).hexdigest() != ref["sha256"]:
        raise ControlComisionesDocumentalesError(
            "El control documental cambió desde su custodia; no se usa una versión alterada."
        )
    try:
        payload = json.loads(datos.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ControlComisionesDocumentalesError("El control documental no es JSON válido.") from exc
    return payload, ref["sha256"]


# ---------------------------------------------------------------------------
# Lector del contrato fuente-erp-v1 (despachado desde services_fuentes_nativas).
# ---------------------------------------------------------------------------

def corte_comisiones_documentales(linea, contrato):
    from conciliacion.models import CuentaBancariaPropia
    from .services_comisiones_bancarias import corte_comisiones, particionar_comisiones_bancarias
    from .services_fuentes_nativas import CoberturaIncompletaFuente

    filtros = contrato["filtros"]
    periodo = linea.periodo
    if not isinstance(periodo, date) or periodo.day != 1:
        raise CoberturaIncompletaFuente("El periodo debe ser el primer día del mes, sin normalizar fechas ambiguas.")
    clave = periodo.isoformat()
    ref = filtros["controles_documentales"].get(clave)
    if ref is None:
        delegado = {"filtros": {k: v for k, v in filtros.items() if k != "controles_documentales"}}
        monto, referencias = corte_comisiones(linea, delegado)
        return monto, {**referencias, "origen_documental": False}

    # Misma identidad bancaria que exige el lector CSV: cuenta propia activa,
    # BanBajío, MXN y RFC de empresa; el camino documental no la relaja.
    propia = CuentaBancariaPropia.objects.filter(
        cuenta_bancaria_id=filtros["cuenta_id"], activa=True, cuenta_bancaria__activa=True,
        cuenta_bancaria__banco="banbajio", moneda="MXN", empresa_rfc=filtros["rfc_empresa"],
    ).select_related("cuenta_bancaria").first()
    if propia is None or not propia.clabe:
        raise CoberturaIncompletaFuente("La cuenta propia activa, moneda y empresa no están acreditadas.")

    try:
        payload, archivo_hash = _leer_control_documento(ref)
        estructura = _estructura_payload(payload)
        if estructura["periodo"] != periodo:
            raise ControlComisionesDocumentalesError("El periodo del control documental no coincide con la mensualidad.")
        if (payload["cuenta_id"] != filtros["cuenta_id"] or payload["rfc_empresa"] != filtros["rfc_empresa"]
                or payload["cuenta_documento"] != filtros["cuenta_documento"]):
            raise ControlComisionesDocumentalesError(
                "El control documental no corresponde a la cuenta/RFC/documento declarados en el contrato."
            )
        if payload["revisado_por"] != contrato["aprobado_por"]:
            raise ControlComisionesDocumentalesError(
                "revisado_por del control documental debe coincidir con aprobado_por del contrato."
            )
        resultado = _validar_contenido_control(payload, estructura=estructura, archivo_hash=archivo_hash)
    except ControlComisionesDocumentalesError as exc:
        raise CoberturaIncompletaFuente(str(exc)) from exc

    particion = particionar_comisiones_bancarias(
        resultado["filas"], afiliaciones_sucursales=filtros["afiliaciones_sucursales"],
        afiliaciones_ecommerce=filtros["afiliaciones_ecommerce"],
        control_base=resultado["base_doc"], control_iva=resultado["iva_doc"],
    )
    grupo = particion[filtros["grupo"]]
    base_final, iva_final = grupo["base"], grupo["iva"]
    extras_usadas, pendientes = [], []
    if filtros["grupo"] == "CENTRAL":
        if resultado["extras"]["detalle"]:
            base_final += resultado["extras"]["base"]
            iva_final += resultado["extras"]["iva"]
            extras_usadas = resultado["extras"]["detalle"]
            # Una sola extra BBVA no acredita cobertura total de comisiones
            # centrales: sigue habiendo otros bancos/procesadores sin control
            # documental propio; nunca se declara "completo" por tener una.
            pendientes.append(
                "Cobertura parcial: incluye BanBajío y BBVA documentados; otros bancos o "
                "proveedores de pago distintos no están en este subtotal."
            )
        else:
            pendientes.append("BBVA y otros bancos o proveedores de pago no están incluidos en este subtotal documental.")

    referencias = {
        "origen": "CONTROL_DOCUMENTAL", "importacion_bancaria": False,
        "origen_documental": True, "archivo": ref["archivo"], "archivo_sha256": archivo_hash,
        "estado_cuenta_original": dict(payload["estado_cuenta"]),
        "periodo": clave, "grupo": filtros["grupo"],
        "cfdi_control": resultado["controles_cfdi"], "control_base": str(resultado["base_doc"]),
        "control_iva": str(resultado["iva_doc"]), "iva_separado": str(iva_final.quantize(CENT)),
        "gastos_reconocidos": resultado["gastos_reconocidos"], "extras_central": extras_usadas,
        "pendientes": pendientes,
        "alcance": "Extracción documental del estado de cuenta original, cotejada con CFDI; "
                   "IVA separado, sin inferir recuperación fiscal.",
        "origen_sha256": digest({
            "archivo_sha256": archivo_hash, "controles": resultado["controles_cfdi"],
            "gastos": resultado["gastos_reconocidos"], "extras": extras_usadas,
        }),
    }
    return base_final.quantize(CENT), referencias


# ---------------------------------------------------------------------------
# Escritura: custodia privada content-addressed, idempotente, auditada.
# Igual de segura que la lectura: ningún padre se sigue si es symlink, los
# directorios propios quedan en 0700 y el archivo final en 0600, abierto
# siempre relativo a un descriptor de directorio ya resuelto (dir_fd).
# ---------------------------------------------------------------------------

def _componentes_absolutos(ruta_absoluta: str) -> list[str]:
    if not isinstance(ruta_absoluta, str) or not os.path.isabs(ruta_absoluta):
        raise ControlComisionesDocumentalesError("La raíz de custodia debe ser una ruta absoluta.")
    partes = [p for p in ruta_absoluta.split(os.sep) if p]
    if any(p in {".", ".."} for p in partes):
        raise ControlComisionesDocumentalesError("La raíz de custodia no admite componentes de navegación.")
    return partes


def _abrir_directorio_custodia(ruta_absoluta: str, *, crear: bool) -> int:
    """Abre (y si ``crear`` falta los crea) cada componente de la ruta con
    ``O_NOFOLLOW``: ningún padre se sigue si es symlink. Devuelve el
    descriptor del último componente, en modo 0700; el caller debe cerrarlo."""
    partes = _componentes_absolutos(ruta_absoluta)
    directorio = os.open(os.sep, os.O_RDONLY | os.O_DIRECTORY)
    try:
        for indice, nombre in enumerate(partes):
            try:
                siguiente = os.open(nombre, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directorio)
            except FileNotFoundError:
                if not crear:
                    raise ControlComisionesDocumentalesError(f"La raíz de custodia no existe: falta {nombre}.")
                os.mkdir(nombre, 0o700, dir_fd=directorio)
                siguiente = os.open(nombre, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directorio)
            if not stat.S_ISDIR(os.fstat(siguiente).st_mode):
                os.close(siguiente)
                raise ControlComisionesDocumentalesError(f"Componente de la raíz de custodia no es un directorio: {nombre}.")
            # Traverse shared ancestors without changing their permissions.
            # Newly created directories already have 0700; existing private
            # custody directories must have the correct owner/mode explicitly.
            info = os.fstat(siguiente)
            if indice >= len(partes) - 2 and (
                    info.st_uid != os.geteuid() or info.st_mode & 0o077):
                os.close(siguiente)
                raise ControlComisionesDocumentalesError(
                    "La custodia privada requiere directorios propios con modo 0700.")
            os.close(directorio)
            directorio = siguiente
        return directorio
    except BaseException as exc:
        os.close(directorio)
        if isinstance(exc, OSError):
            raise ControlComisionesDocumentalesError(
                f"No se pudo abrir/crear la raíz de custodia de forma segura: {exc}"
            ) from exc
        raise


def _leer_relativo_seguro(dir_fd: int, nombre: str, max_bytes: int) -> bytes:
    fd = os.open(nombre, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
    datos = b""
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_nlink != 1 or info.st_mode & 0o077):
            raise ControlComisionesDocumentalesError(f"{nombre} no es un archivo privado regular propio.")
        if info.st_size > max_bytes:
            raise ControlComisionesDocumentalesError(f"{nombre} excede el límite de {max_bytes} bytes.")
        with os.fdopen(fd, "rb") as fh:
            fd = -1
            datos = fh.read(max_bytes + 1)
    finally:
        if fd != -1:
            os.close(fd)
    if len(datos) > max_bytes:
        raise ControlComisionesDocumentalesError(f"{nombre} excede el límite durante la lectura.")
    return datos


def guardar_control_documental(user, payload: dict) -> dict:
    if not getattr(user, "is_active", False):
        raise PermissionDenied("Se requiere un usuario activo.")
    if not (can_manage_module(user, "reportes") or can_manage_rentabilidad(user)):
        raise PermissionDenied("Se requiere gestionar Reportes o Rentabilidad para guardar un control documental.")

    estructura = _estructura_payload(payload)
    if payload["revisado_por"] != user.pk:
        raise ControlComisionesDocumentalesError(
            "revisado_por debe coincidir con el usuario que guarda el control documental."
        )
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    if len(canonical) > _MAX_JSON_BYTES:
        raise ControlComisionesDocumentalesError(
            f"El control documental excede el límite de {_MAX_JSON_BYTES} bytes antes de guardarse."
        )
    archivo_sha = hashlib.sha256(canonical).hexdigest()
    _validar_contenido_control(payload, estructura=estructura, archivo_hash=archivo_sha)

    nombre_archivo = f"{archivo_sha}.json"
    directorio = _abrir_directorio_custodia(_root_controles_comisiones(), crear=True)
    try:
        try:
            fd = os.open(nombre_archivo, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directorio)
        except FileExistsError:
            existente = _leer_relativo_seguro(directorio, nombre_archivo, _MAX_JSON_BYTES)
            if existente != canonical:
                raise ControlComisionesDocumentalesError(
                    "Ya existe un control documental con el mismo nombre de archivo y contenido distinto."
                )
        else:
            with os.fdopen(fd, "wb") as fh:
                fh.write(canonical)
                fh.flush()
                os.fsync(fh.fileno())
            os.fsync(directorio)
    finally:
        os.close(directorio)

    log_event(user, "control_comisiones_documentales_guardado", "reportes.ControlComisionesDocumentales",
        archivo_sha, {
            "periodo": payload["periodo"], "cuenta_id": payload["cuenta_id"], "rfc_empresa": payload["rfc_empresa"],
            "cuenta_documento": payload["cuenta_documento"], "cfdi_control_ids": estructura["cfdi_ids"],
            "gastos_control_ids": estructura["gastos_ids"], "extras_central_gasto_ids": estructura["extras_ids"],
        })
    return {"archivo": nombre_archivo, "sha256": archivo_sha}
