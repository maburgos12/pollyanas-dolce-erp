"""Registro documentado del capital pagado de un prestamo amortizable STM
Financial (contraparte financiera NO bancaria, cuenta propia Bajio).

Alcance deliberadamente acotado a este instrumento: reutiliza el MISMO modelo
``conciliacion.models.PagoCreditoDocumentado`` ya usado por el flujo BBVA
(``conciliacion.services.creditos_documentados``), sin migraciones nuevas,
marcando su evidencia con el discriminador ``DISCRIMINADOR_STM`` para que el
lector unico (``conciliacion.services.creditos_documentados.
revalidar_pago_credito_documentado``) despache aqui en vez de validar contra
las reglas BBVA. Nunca acepta un instrumento BBVA ni viceversa.

A diferencia del flujo BBVA (que ancla el calendario de pagos por SHA y
confia en una transcripcion JSON ya revisada por un actor), este flujo NO
acepta una transcripcion generica: abre el auxiliar contable CONTPAQi (XLSX)
original, localiza la cabecera de cada cuenta (banco/pasivo/intereses) y
coteja celda por celda (fecha, tipo/numero de poliza, referencia e importe)
antes de aceptar cualquier capital/intereses. El capital y los intereses del
pago se DERIVAN de esas celdas (columna de cargos de pasivo e intereses,
respectivamente); nunca se reciben como parametro declarado sin cotejar.

Reutiliza, sin modificarlos:
  * ``conciliacion.services.creditos_documentados._leer_documento_seguro``
    para leer el auxiliar del NAS de contabilidad (mismas aperturas
    ``O_NOFOLLOW``, mismo tope de tamano, mismo cotejo de SHA-256).
  * ``conciliacion.services.creditos_documentados._validar_xml_cfdi_intereses``
    para el CFDI de intereses, sobre copia decimal canónica STM; el XML
    original se conserva y firma sin cambios. El validador BBVA no se altera.
  * ``conciliacion.services.creditos_documentados._entero_positivo``,
    ``_decimal_estricto``, ``_validar_contrato``, ``_fecha_local``,
    ``_digest``, ``_validar_permisos``, ``ZONA_MAZATLAN`` y las excepciones
    base ``CreditoDocumentadoError``/``ConflictoPagoCreditoDocumentado``.

Identidad "viva" vs. huella: ``_snapshot_vivo_stm`` es la puerta de negocio
(instrumento/contraparte-otro/propia-Bajio/cuenta/movimiento/CFDI+XML) y se
llama tanto al registrar como al revalidar contra el estado VIVO actual. La
huella ademas incorpora la transcripcion integra del auxiliar (ruta, SHA,
hoja, periodo, identidad de poliza y celdas de cada fila); cualquier cambio,
en cualquier campo, invalida el pago en la siguiente revalidacion.
"""
from __future__ import annotations

import base64
import copy
import hashlib
import io
import re
import zipfile
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from django.db import IntegrityError, transaction
from django.utils import timezone
from openpyxl import load_workbook
from lxml import etree

from core.audit import log_event
from conciliacion.models import (
    ContraparteConciliacion,
    CuentaBancariaPropia,
    CuentaContableConciliacion,
    InstrumentoFinancieroConciliacion,
    PagoCreditoDocumentado,
)
from conciliacion.services.creditos_documentados import (
    ConflictoPagoCreditoDocumentado,
    CreditoDocumentadoError,
    _decimal_estricto,
    _digest,
    _entero_positivo,
    _fecha_local,
    _leer_documento_seguro,
    _validar_contrato,
    _validar_permisos,
    _validar_xml_cfdi_intereses,
    parse_xml,
)
from sat_client.models import CfdiDescargado
from syncfy_client.models import CuentaBancaria, MovimientoBancario

LECTOR_VERSION_STM = 1
# Debe coincidir EXACTO con el literal usado por el despacho lazy en
# ``creditos_documentados.revalidar_pago_credito_documentado`` (no se importa
# de alli para evitar un import circular a nivel de modulo).
DISCRIMINADOR_STM = "stm_auxiliar_v1"

# --------------------------------------------------------------------------
# Layout fijo del auxiliar CONTPAQi (hoja "Reporte de Compac").
# --------------------------------------------------------------------------
HOJA_ESPERADA = "Reporte de Compac"
TITULO_CONTPAQI = "CONTPAQ i"
EMPRESA_ESPERADA = "GRUPO EMPRESARIAL FONSMA SA DE CV"
EMPRESA_RFC_ESPERADO = "GEF211230KR2"
STM_RFC_ESPERADO = "FFS1512071T1"
MONEDA_ESPERADA = "Moneda: Peso Mexicano"
_SALDO_INICIAL_LITERAL = "Saldo inicial :"
_TOTAL_LITERAL = "Total:"

COL_FECHA = 1
COL_TIPO = 2
COL_NUMERO = 3
COL_CONCEPTO = 4
COL_REFERENCIA = 5
COL_CARGOS = 6
COL_ABONOS = 7
COL_SALDO = 8

_CUENTA_CODIGO_RE = re.compile(r"^\d{4}-\d{4}-\d{4}$")
_FECHA_CELDA_RE = re.compile(r"^(\d{2})/([A-Za-z]{3})/(\d{4})$")
_PERIODO_RE = re.compile(
    r"^del\s+(\d{2})/([A-Za-z]{3})/(\d{4})\s+al\s+(\d{2})/([A-Za-z]{3})/(\d{4})$", re.IGNORECASE
)
_DECIMAL_CELDA_RE = re.compile(r"^[0-9]{1,15}(?:\.[0-9]{1,2})?$")
_TIPO_POLIZA_RE = re.compile(r"^[A-Za-zÁÉÍÓÚÑáéíóúñ ]{1,40}$")
_REFERENCIA_POLIZA_RE = re.compile(r"^[A-Za-z0-9\-]{1,60}$")
_REFERENCIA_EXTRA_RAW_RE = re.compile(r"^[0-9A-Za-z\-]{4,40}$")
_FECHA_ISO_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_CENT = Decimal("0.01")

_MESES_ABR_ES = {
    "ene": 1, "feb": 2, "mar": 3, "abr": 4, "may": 5, "jun": 6,
    "jul": 7, "ago": 8, "sep": 9, "oct": 10, "nov": 11, "dic": 12,
}

# Guardas de descompresion razonables contra zip-bombs: el XLSX es un ZIP y
# openpyxl lo expande en memoria; esto se valida ANTES de entregarselo.
MAX_ZIP_ENTRADAS = 100
MAX_ZIP_ENTRADA_BYTES = 50 * 1024 * 1024
MAX_ZIP_TOTAL_BYTES = 150 * 1024 * 1024
MAX_ZIP_RATIO = 150


class AlcanceNoSoportadoCapitalStm(CreditoDocumentadoError):
    """La validacion imprescindible de identidad limita este flujo a STM/Bajio."""


# --------------------------------------------------------------------------
# Zip-bomb / parseo seguro del auxiliar XLSX.
# --------------------------------------------------------------------------

def _verificar_zip_seguro(datos: bytes) -> None:
    try:
        with zipfile.ZipFile(io.BytesIO(datos)) as zf:
            infos = zf.infolist()
            if not infos or len(infos) > MAX_ZIP_ENTRADAS:
                raise CreditoDocumentadoError(
                    "El auxiliar XLSX declara un numero de componentes internos no razonable."
                )
            total = 0
            for info in infos:
                if info.file_size > MAX_ZIP_ENTRADA_BYTES:
                    raise CreditoDocumentadoError(
                        "Un componente interno del auxiliar XLSX excede el limite de descompresion."
                    )
                if info.compress_size > 0 and (info.file_size / info.compress_size) > MAX_ZIP_RATIO:
                    raise CreditoDocumentadoError(
                        "Un componente interno del auxiliar XLSX tiene una razon de compresion no razonable."
                    )
                total += info.file_size
            if total > MAX_ZIP_TOTAL_BYTES:
                raise CreditoDocumentadoError(
                    "El auxiliar XLSX excede el limite total de descompresion razonable."
                )
    except zipfile.BadZipFile as exc:
        raise CreditoDocumentadoError("El auxiliar no es un archivo ZIP/XLSX valido.") from exc


def _abrir_hoja_auxiliar(datos: bytes, *, ultima_fila: int):
    _verificar_zip_seguro(datos)
    try:
        libro = load_workbook(io.BytesIO(datos), read_only=True, data_only=False)
    except CreditoDocumentadoError:
        raise
    except Exception as exc:  # noqa: BLE001 - parser externo (openpyxl/zipfile).
        raise CreditoDocumentadoError(f"El auxiliar no se pudo interpretar como XLSX valido: {exc}") from exc
    try:
        if HOJA_ESPERADA not in libro.sheetnames:
            raise CreditoDocumentadoError(f"El auxiliar no contiene la hoja '{HOJA_ESPERADA}'.")
        hoja = libro[HOJA_ESPERADA]
        # Una sola pasada acotada: .cell() sobre ReadOnlyWorksheet vuelve a
        # recorrer el XML desde el inicio por cada celda solicitada.
        hoja.reset_dimensions()
        return tuple(hoja.iter_rows(min_row=1, max_row=ultima_fila, max_col=8))
    finally:
        libro.close()


def _valor_sin_formula(hoja, fila: int, columna: int, *, campo: str) -> Any:
    celda = hoja[fila - 1][columna - 1]
    valor = celda.value
    if getattr(celda, "data_type", None) == "f" or (isinstance(valor, str) and valor.strip().startswith("=")):
        raise CreditoDocumentadoError(
            f"La celda {campo} (fila {fila}) contiene una formula; se requiere un valor transcrito."
        )
    return valor


def _fecha_desde_partes(dia: str, mes_abr: str, anio: str, *, campo: str) -> date:
    mes = _MESES_ABR_ES.get(mes_abr.lower())
    if mes is None:
        raise CreditoDocumentadoError(f"Mes abreviado invalido en {campo}: {mes_abr!r}.")
    try:
        return date(int(anio), mes, int(dia))
    except ValueError as exc:
        raise CreditoDocumentadoError(f"Fecha invalida en {campo}.") from exc


def _fecha_desde_celda(valor: Any, *, campo: str) -> date:
    if isinstance(valor, datetime):
        return valor.date()
    if isinstance(valor, date):
        return valor
    if isinstance(valor, str):
        coincide = _FECHA_CELDA_RE.fullmatch(valor.strip())
        if coincide:
            dia, mes_abr, anio = coincide.groups()
            return _fecha_desde_partes(dia, mes_abr, anio, campo=campo)
    raise CreditoDocumentadoError(f"La celda {campo} no es una fecha valida (dd/Mon/aaaa).")


def _parsear_periodo(valor: Any) -> tuple[date, date]:
    if not isinstance(valor, str):
        raise CreditoDocumentadoError("El periodo contable (A3) no es texto.")
    coincide = _PERIODO_RE.fullmatch(valor.strip())
    if not coincide:
        raise CreditoDocumentadoError(
            "El periodo contable (A3) no tiene el formato 'del DD/Mon/AAAA al DD/Mon/AAAA'."
        )
    d1, mo1, y1, d2, mo2, y2 = coincide.groups()
    inicio = _fecha_desde_partes(d1, mo1, y1, campo="periodo_inicio")
    fin = _fecha_desde_partes(d2, mo2, y2, campo="periodo_fin")
    if fin < inicio:
        raise CreditoDocumentadoError("El periodo contable (A3) declara fin anterior al inicio.")
    return inicio, fin


def _decimal_desde_celda(valor: Any, *, campo: str, permitir_negativo: bool = False) -> Decimal:
    if valor is None or isinstance(valor, bool):
        raise CreditoDocumentadoError(f"La celda {campo} no declara un importe.")
    if isinstance(valor, (int, float)):
        numero = Decimal(str(valor))
    elif isinstance(valor, str) and re.fullmatch(r"-?[0-9]{1,15}(?:\.[0-9]{1,2})?" if permitir_negativo else _DECIMAL_CELDA_RE, valor.strip()):
        numero = Decimal(valor.strip())
    else:
        raise CreditoDocumentadoError(f"La celda {campo} no es un importe decimal valido.")
    if not numero.is_finite():
        raise CreditoDocumentadoError(f"La celda {campo} no es un importe finito.")
    if numero < 0 and not permitir_negativo:
        raise CreditoDocumentadoError(f"La celda {campo} es negativa.")
    if numero.as_tuple().exponent < -2:
        raise CreditoDocumentadoError(f"La celda {campo} declara mas de dos decimales (centavos).")
    return numero.quantize(_CENT)


def _exigir_celda_en_blanco(hoja, fila: int, columna: int, *, campo: str) -> None:
    valor = _valor_sin_formula(hoja, fila, columna, campo=campo)
    if valor is not None and str(valor).strip() != "":
        raise CreditoDocumentadoError(
            f"La columna opuesta de cargo/abono en la fila {fila} ({campo}) deberia estar en blanco."
        )


def _cabecera_cuenta(hoja, fila_detalle: int, *, campo: str) -> tuple[str, int]:
    """Escanea hacia atras desde ``fila_detalle`` y devuelve (codigo, fila)
    de la cabecera de cuenta que abre el bloque que la contiene.

    Si se cruza una fila de cierre ``Total:`` exacta antes de hallar la
    cabecera, la fila de detalle no esta dentro de un bloque de cuenta
    abierto (pudo quedar en otra cuenta, o tras un cierre). Los subtotales
    jerarquicos del reporte ("Total NOMBRE", "T o t a l  C o n t a b l e")
    no igualan ningun literal exacto que reconozcamos, por lo que se
    saltan sin alterar el escaneo.
    """
    fila = fila_detalle - 1
    while fila >= 1:
        col_a = _valor_sin_formula(hoja, fila, 1, campo=f"{campo}:cabecera:A")
        col_e = _valor_sin_formula(hoja, fila, COL_REFERENCIA, campo=f"{campo}:cabecera:E")
        col_g = _valor_sin_formula(hoja, fila, COL_ABONOS, campo=f"{campo}:cabecera:G")
        if isinstance(col_e, str) and col_e.strip() == _TOTAL_LITERAL:
            raise CreditoDocumentadoError(
                f"La fila {fila_detalle} ({campo}) no esta dentro de un bloque de cuenta abierto: "
                f"se encontro un cierre 'Total:' en la fila {fila} antes de su cabecera."
            )
        if (isinstance(col_a, str) and _CUENTA_CODIGO_RE.fullmatch(col_a.strip())
                and isinstance(col_g, str) and col_g.strip() == _SALDO_INICIAL_LITERAL):
            return col_a.strip(), fila
        fila -= 1
    raise CreditoDocumentadoError(f"No se encontro la cabecera de cuenta para la fila {fila_detalle} ({campo}).")


def _leer_fila_detalle(hoja, fila: int, *, campo: str, columna_activa: int, columna_blanco: int) -> dict:
    fecha_valor = _valor_sin_formula(hoja, fila, COL_FECHA, campo=f"{campo}:A")
    tipo_valor = _valor_sin_formula(hoja, fila, COL_TIPO, campo=f"{campo}:B")
    numero_valor = _valor_sin_formula(hoja, fila, COL_NUMERO, campo=f"{campo}:C")
    referencia_valor = _valor_sin_formula(hoja, fila, COL_REFERENCIA, campo=f"{campo}:E")
    importe_valor = _valor_sin_formula(hoja, fila, columna_activa, campo=f"{campo}:importe")
    saldo_valor = _valor_sin_formula(hoja, fila, COL_SALDO, campo=f"{campo}:H")
    _exigir_celda_en_blanco(hoja, fila, columna_blanco, campo=f"{campo}:blanco")

    fecha = _fecha_desde_celda(fecha_valor, campo=f"{campo}:fecha")
    if not isinstance(tipo_valor, str) or not tipo_valor.strip():
        raise CreditoDocumentadoError(f"El tipo de poliza en la fila {fila} ({campo}) es invalido.")
    tipo = tipo_valor.strip()
    try:
        numero = int(numero_valor.strip()) if isinstance(numero_valor, str) else int(numero_valor)
    except (TypeError, ValueError) as exc:
        raise CreditoDocumentadoError(f"El numero de poliza en la fila {fila} ({campo}) es invalido.") from exc
    if isinstance(numero_valor, bool) or str(numero_valor).strip() not in {str(numero), str(numero) + ".0"}:
        raise CreditoDocumentadoError(f"El numero de poliza en {campo} no es entero exacto.")
    if not isinstance(referencia_valor, str) or not referencia_valor.strip():
        raise CreditoDocumentadoError(f"La referencia en la fila {fila} ({campo}) es invalida.")
    referencia = referencia_valor.strip()
    importe = _decimal_desde_celda(importe_valor, campo=f"{campo}:importe")
    saldo = _decimal_desde_celda(saldo_valor, campo=f"{campo}:saldo", permitir_negativo=True) if saldo_valor is not None else None
    return {
        "fecha": fecha, "tipo": tipo, "numero": numero, "referencia": referencia,
        "importe": importe, "saldo": str(saldo) if saldo is not None else None,
    }


def _cuenta_contpaqi_valida(cuenta_contable: CuentaContableConciliacion | None, *, campo: str) -> str:
    if cuenta_contable is None:
        raise CreditoDocumentadoError(f"El catalogo contable de {campo} no esta configurado.")
    naturaleza_esperada = (CuentaContableConciliacion.NATURALEZA_ACREEDORA if campo == "pasivo"
                           else CuentaContableConciliacion.NATURALEZA_DEUDORA)
    if cuenta_contable.naturaleza != naturaleza_esperada:
        raise CreditoDocumentadoError(f"La naturaleza contable de {campo} no corresponde al desglose.")
    if not cuenta_contable.activa:
        raise CreditoDocumentadoError(f"La cuenta contable de {campo} esta inactiva.")
    codigo = (cuenta_contable.cuenta_contpaqi or "").strip()
    if not _CUENTA_CODIGO_RE.fullmatch(codigo):
        raise CreditoDocumentadoError(f"El catalogo contable de {campo} no declara un codigo CONTPAQi valido.")
    return codigo


def _leer_auxiliar_stm(*, datos: bytes, fecha_poliza: date, tipo_poliza: str, numero_poliza: int,
                        referencia_poliza: str, fila_banco: int, fila_pasivo: int, fila_interes: int,
                        cuenta_contpaqi_banco: str, cuenta_contpaqi_pasivo: str,
                        cuenta_contpaqi_interes: str, iva_intereses: Decimal) -> dict:
    if len({fila_banco, fila_pasivo, fila_interes}) != 3:
        raise CreditoDocumentadoError("Las filas de banco, pasivo e interes deben ser filas distintas.")

    ultima_fila = max(fila_banco, fila_pasivo, fila_interes)
    if ultima_fila > 100000:
        raise CreditoDocumentadoError("La fila del auxiliar excede el alcance permitido.")
    hoja = _abrir_hoja_auxiliar(datos, ultima_fila=max(4, ultima_fila))

    titulo = _valor_sin_formula(hoja, 1, 1, campo="encabezado:A1")
    if not isinstance(titulo, str) or titulo.strip() != TITULO_CONTPAQI:
        raise CreditoDocumentadoError("El auxiliar no declara el titulo CONTPAQi esperado en A1.")
    empresa = _valor_sin_formula(hoja, 1, 4, campo="encabezado:D1")
    if not isinstance(empresa, str) or empresa.strip() != EMPRESA_ESPERADA:
        raise CreditoDocumentadoError("El auxiliar no declara la razon social esperada en D1.")
    periodo_valor = _valor_sin_formula(hoja, 3, 1, campo="encabezado:A3")
    fecha_inicio, fecha_fin = _parsear_periodo(periodo_valor)
    moneda_valor = _valor_sin_formula(hoja, 4, 1, campo="encabezado:A4")
    if not isinstance(moneda_valor, str) or moneda_valor.strip() != MONEDA_ESPERADA:
        raise CreditoDocumentadoError("El auxiliar no declara la moneda esperada en A4.")
    if not (fecha_inicio <= fecha_poliza <= fecha_fin):
        raise CreditoDocumentadoError("La fecha de la poliza declarada queda fuera del periodo contable del auxiliar.")

    codigo_banco, fila_cab_banco = _cabecera_cuenta(hoja, fila_banco, campo="banco")
    codigo_pasivo, fila_cab_pasivo = _cabecera_cuenta(hoja, fila_pasivo, campo="pasivo")
    codigo_interes, fila_cab_interes = _cabecera_cuenta(hoja, fila_interes, campo="interes")
    if codigo_banco != cuenta_contpaqi_banco:
        raise CreditoDocumentadoError("El codigo de cuenta del banco en el auxiliar no coincide con el catalogo contable.")
    if codigo_pasivo != cuenta_contpaqi_pasivo:
        raise CreditoDocumentadoError("El codigo de cuenta del pasivo en el auxiliar no coincide con el catalogo contable.")
    if codigo_interes != cuenta_contpaqi_interes:
        raise CreditoDocumentadoError("El codigo de cuenta de intereses en el auxiliar no coincide con el catalogo contable.")

    fila_banco_datos = _leer_fila_detalle(
        hoja, fila_banco, campo="banco", columna_activa=COL_ABONOS, columna_blanco=COL_CARGOS
    )
    fila_pasivo_datos = _leer_fila_detalle(
        hoja, fila_pasivo, campo="pasivo", columna_activa=COL_CARGOS, columna_blanco=COL_ABONOS
    )
    fila_interes_datos = _leer_fila_detalle(
        hoja, fila_interes, campo="interes", columna_activa=COL_CARGOS, columna_blanco=COL_ABONOS
    )

    tipo_poliza_norm = tipo_poliza.strip().upper()
    for nombre, filadatos in (("banco", fila_banco_datos), ("pasivo", fila_pasivo_datos), ("interes", fila_interes_datos)):
        if filadatos["fecha"] != fecha_poliza:
            raise CreditoDocumentadoError(f"La fecha de la fila {nombre} no coincide con la poliza declarada.")
        if filadatos["tipo"].upper() != tipo_poliza_norm:
            raise CreditoDocumentadoError(f"El tipo de poliza de la fila {nombre} no coincide con lo declarado.")
        if filadatos["numero"] != numero_poliza:
            raise CreditoDocumentadoError(f"El numero de poliza de la fila {nombre} no coincide con lo declarado.")
        if filadatos["referencia"] != referencia_poliza:
            raise CreditoDocumentadoError(f"La referencia de la fila {nombre} no coincide con lo declarado.")

    capital_leido = fila_pasivo_datos["importe"]
    if capital_leido <= 0:
        raise CreditoDocumentadoError("El cargo al pasivo no declara capital positivo.")
    intereses_leido = fila_interes_datos["importe"]
    total_banco_leido = fila_banco_datos["importe"]
    if total_banco_leido != (capital_leido + intereses_leido + iva_intereses):
        raise CreditoDocumentadoError(
            "El abono de la cuenta bancaria en el auxiliar no concilia con capital + intereses + IVA."
        )

    transcripcion = {
        "hoja": HOJA_ESPERADA,
        "periodo": {"inicio": fecha_inicio.isoformat(), "fin": fecha_fin.isoformat()},
        "poliza": {
            "fecha": fecha_poliza.isoformat(), "tipo": tipo_poliza.strip(),
            "numero": numero_poliza, "referencia": referencia_poliza,
        },
        "filas": {
            "banco": {
                "fila": fila_banco, "fila_cabecera": fila_cab_banco, "codigo_cuenta": codigo_banco,
                "importe": str(fila_banco_datos["importe"]), "saldo": fila_banco_datos["saldo"],
            },
            "pasivo": {
                "fila": fila_pasivo, "fila_cabecera": fila_cab_pasivo, "codigo_cuenta": codigo_pasivo,
                "importe": str(fila_pasivo_datos["importe"]), "saldo": fila_pasivo_datos["saldo"],
            },
            "interes": {
                "fila": fila_interes, "fila_cabecera": fila_cab_interes, "codigo_cuenta": codigo_interes,
                "importe": str(fila_interes_datos["importe"]), "saldo": fila_interes_datos["saldo"],
            },
        },
    }
    return {"capital": capital_leido, "intereses": intereses_leido, "transcripcion": transcripcion}


def _identidad_fila_stm(*, sha256: str, hoja: str, fila_pasivo: int) -> str:
    identidad = f"STM:{sha256}:{hoja}:{fila_pasivo}"
    if len(identidad) > 140:
        raise CreditoDocumentadoError("La identidad de fila STM excede la longitud permitida del campo.")
    return identidad


def _descripcion_acredita_contraparte(descripcion: str, contraparte: ContraparteConciliacion) -> bool:
    texto = (descripcion or "").upper()
    rfc = (contraparte.rfc or "").upper()
    if rfc and rfc in texto:
        return True
    palabras = [p for p in (contraparte.nombre or "").upper().split() if len(p) >= 3]
    palabras = [p for p in palabras if p not in {"SAPI", "SOFOM", "FINANCIAL"}]
    return bool(palabras) and all(re.search(r"\b" + re.escape(p) + r"\b", texto) for p in palabras)


# --------------------------------------------------------------------------
# Snapshot vivo: puerta de validacion de negocio STM + identidad estable.
# --------------------------------------------------------------------------

def _validar_xml_intereses_stm(cfdi, **kwargs):
    """Cotejo decimal exacto del detalle/resumen, conservando XML y hash originales.

    CONTPAQi/SAT admite representaciones decimales equivalentes (3333.0 y
    3333.00). Sólo una copia en memoria se canoniza para el helper compartido;
    el XML almacenado nunca se escribe y la evidencia firma sus bytes originales.
    Las diferencias numéricas, identidad y conceptos siguen siendo rechazadas.
    """
    original = cfdi.xml_raw or ""
    try:
        root = parse_xml(original)
        if root is None:
            raise ValueError("XML vacio")
        for node in root.iter():
            if not isinstance(node.tag, str) or etree.QName(node).localname != "Traslado":
                continue
            for key in ("Base", "TasaOCuota", "Importe"):
                raw = node.get(key)
                if raw is None:
                    continue
                if not raw or len(raw) > 40:
                    raise ValueError("Decimal no acotado")
                value = Decimal(raw)
                if not value.is_finite() or value < 0 or not (-20 <= value.as_tuple().exponent <= 20):
                    raise ValueError("Decimal invalido")
                node.set(key, format(value.normalize(), "f"))
        temporal = copy.copy(cfdi)
        temporal.xml_raw = etree.tostring(root, encoding="unicode")
    except Exception as exc:
        raise CreditoDocumentadoError("El XML STM no declara impuestos decimales validos.") from exc
    _validar_xml_cfdi_intereses(temporal, **kwargs)
    return hashlib.sha256(original.encode("utf-8")).hexdigest()


def _snapshot_vivo_stm(*, instrumento: InstrumentoFinancieroConciliacion, propia: CuentaBancariaPropia | None,
                        contraparte: ContraparteConciliacion | None, cuenta: CuentaBancaria | None,
                        movimiento: MovimientoBancario, cfdi: CfdiDescargado,
                        capital: Decimal, intereses: Decimal, iva_intereses: Decimal,
                        contrato_completo: str, fecha_pago_local: date) -> dict[str, Any]:
    if not instrumento.activo or instrumento.tipo != InstrumentoFinancieroConciliacion.TIPO_PRESTAMO_AMORTIZABLE:
        raise CreditoDocumentadoError("El instrumento no es un prestamo amortizable activo.")
    if instrumento.numero_referencia != contrato_completo:
        raise CreditoDocumentadoError("El contrato completo no coincide con el numero de referencia del instrumento.")
    if propia is None or not propia.activa or not propia.empresa_rfc or propia.moneda != "MXN":
        raise CreditoDocumentadoError("La cuenta propia del instrumento no tiene identidad activa en MXN.")
    if propia.empresa_rfc != EMPRESA_RFC_ESPERADO:
        raise AlcanceNoSoportadoCapitalStm("El auxiliar de Grupo Empresarial Fonsma no acredita otra empresa.")
    if propia.cuenta_contable is None or propia.cuenta_contable.tipo != CuentaContableConciliacion.TIPO_ACTIVO:
        raise CreditoDocumentadoError("La cuenta contable de la cuenta propia no esta tipificada como activo.")
    if (contraparte is None or contraparte.tipo != ContraparteConciliacion.TIPO_OTRO
            or not contraparte.activa or not contraparte.rfc):
        raise CreditoDocumentadoError(
            "El instrumento requiere una contraparte financiera (tipo 'otro', no banco) activa y acreditada."
        )
    if contraparte.rfc != STM_RFC_ESPERADO:
        raise AlcanceNoSoportadoCapitalStm("El flujo STM no admite otra financiera.")
    if cuenta is None or not cuenta.activa or cuenta.banco != CuentaBancaria.BANCO_BANBAJIO:
        raise AlcanceNoSoportadoCapitalStm("Este flujo documentado STM solo soporta la cuenta propia BanBajio.")
    if propia.cuenta_bancaria_id != cuenta.pk:
        raise CreditoDocumentadoError("La cuenta propia no corresponde a la cuenta bancaria del movimiento.")
    if (instrumento.cuenta_contable_pasivo is None
            or instrumento.cuenta_contable_pasivo.tipo != CuentaContableConciliacion.TIPO_PASIVO):
        raise CreditoDocumentadoError("La cuenta contable de pasivo del instrumento no esta tipificada como pasivo.")
    if (instrumento.cuenta_contable_intereses is None
            or instrumento.cuenta_contable_intereses.tipo != CuentaContableConciliacion.TIPO_GASTO):
        raise CreditoDocumentadoError("La cuenta contable de intereses del instrumento no esta tipificada como gasto.")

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
    extra_raw = movimiento.extra_raw if isinstance(movimiento.extra_raw, dict) else {}
    raw = extra_raw.get("raw") if isinstance(extra_raw.get("raw"), dict) else {}
    if raw.get("cuenta_bancaria") not in (None, "", propia.clabe):
        raise CreditoDocumentadoError("La CLABE del cargo original no corresponde a la cuenta propia.")
    textos_nativos = [movimiento.descripcion, extra_raw.get("referencia", ""),
                      raw.get("referencia", ""), raw.get("descripcion", "")]
    if any(not isinstance(t, str) or len(t) > 4000 for t in textos_nativos):
        raise CreditoDocumentadoError("Los campos originales del cargo no son texto acotado.")
    texto_nativo = " | ".join(textos_nativos)
    if not _descripcion_acredita_contraparte(texto_nativo, contraparte):
        raise CreditoDocumentadoError("El cargo original no acredita RFC/nombre de la contraparte.")
    # Los CSV oficiales guardan RefB en referencia o en descripcion, según
    # la exportación. Conservar el original y exigir una sola referencia.
    referencias = set(re.findall(r"\bREFB\[([0-9A-Za-z-]{4,40})\]", texto_nativo, flags=re.I))
    referencia_simple = extra_raw.get("referencia", "").strip()
    if not referencias and _REFERENCIA_EXTRA_RAW_RE.fullmatch(referencia_simple):
        referencias.add(referencia_simple)
    if len(referencias) != 1:
        raise CreditoDocumentadoError("El cargo no acredita una referencia bancaria original unica.")
    referencia_extra_raw = next(iter(referencias))

    if cfdi is None or cfdi.estatus != "vigente" or cfdi.tipo_cfdi != CfdiDescargado.TIPO_RECIBIDO:
        raise CreditoDocumentadoError("El CFDI de intereses debe estar vigente y ser un CFDI recibido.")
    mes_cfdi_local = _fecha_local(cfdi.fecha_emision).replace(day=1)
    mes_pago_local = fecha_pago_local.replace(day=1)
    if mes_cfdi_local != mes_pago_local:
        raise CreditoDocumentadoError("El CFDI de intereses no corresponde al mes local (America/Mazatlan) del pago.")

    xml_sha256 = _validar_xml_intereses_stm(
        cfdi, intereses=intereses, iva=iva_intereses, contraparte=contraparte, propia=propia,
        contrato_completo=contrato_completo,
    )

    return {
        "version": LECTOR_VERSION_STM,
        "discriminador": DISCRIMINADOR_STM,
        "instrumento": {
            "id": instrumento.pk, "tipo": instrumento.tipo, "activo": instrumento.activo,
            "numero_referencia": instrumento.numero_referencia,
            "contraparte_id": instrumento.contraparte_id,
            "cuenta_bancaria_pago_id": instrumento.cuenta_bancaria_pago_id,
            "cuenta_contable_pasivo_id": instrumento.cuenta_contable_pasivo_id,
            "cuenta_contable_intereses_id": instrumento.cuenta_contable_intereses_id,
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
            "referencia_extra_raw": referencia_extra_raw.strip(),
            "extra_raw": extra_raw,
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


def _resolver_identidades(instrumento: InstrumentoFinancieroConciliacion):
    propia = None
    if instrumento.cuenta_bancaria_pago_id is not None:
        propia = CuentaBancariaPropia.objects.filter(pk=instrumento.cuenta_bancaria_pago_id).first()
    contraparte = instrumento.contraparte
    cuenta = CuentaBancaria.objects.filter(pk=propia.cuenta_bancaria_id).first() if propia is not None else None
    return propia, contraparte, cuenta


# --------------------------------------------------------------------------
# Registro principal.
# --------------------------------------------------------------------------

@transaction.atomic
def registrar_pago_capital_stm_documentado(
    *,
    actor,
    instrumento_id: int,
    movimiento_id: int,
    cfdi_intereses_id: int,
    iva_intereses: str,
    contrato_completo: str,
    auxiliar_ruta_relativa: bytes,
    auxiliar_sha256: str,
    fecha_poliza: str,
    tipo_poliza: str,
    numero_poliza: int,
    referencia_poliza: str,
    fila_banco: int,
    fila_pasivo: int,
    fila_interes: int,
) -> PagoCreditoDocumentado:
    _validar_permisos(actor)

    instrumento_id = _entero_positivo(instrumento_id, "instrumento_id")
    movimiento_id = _entero_positivo(movimiento_id, "movimiento_id")
    cfdi_intereses_id = _entero_positivo(cfdi_intereses_id, "cfdi_intereses_id")
    numero_poliza = _entero_positivo(numero_poliza, "numero_poliza")
    fila_banco = _entero_positivo(fila_banco, "fila_banco")
    fila_pasivo = _entero_positivo(fila_pasivo, "fila_pasivo")
    fila_interes = _entero_positivo(fila_interes, "fila_interes")

    iva_dec = _decimal_estricto(iva_intereses, permitir_cero=True)
    contrato_completo = _validar_contrato(contrato_completo)

    if not isinstance(tipo_poliza, str) or not _TIPO_POLIZA_RE.fullmatch(tipo_poliza.strip()):
        raise CreditoDocumentadoError("tipo_poliza invalido.")
    if not isinstance(referencia_poliza, str) or not _REFERENCIA_POLIZA_RE.fullmatch(referencia_poliza.strip()):
        raise CreditoDocumentadoError("referencia_poliza invalida.")
    referencia_poliza = referencia_poliza.strip()
    if referencia_poliza not in {contrato_completo, "F-" + contrato_completo}:
        raise CreditoDocumentadoError("La referencia de póliza no acredita el contrato del instrumento.")
    if not isinstance(fecha_poliza, str) or not _FECHA_ISO_RE.fullmatch(fecha_poliza):
        raise CreditoDocumentadoError("fecha_poliza invalida.")
    try:
        fecha_poliza_dt = date.fromisoformat(fecha_poliza)
    except ValueError as exc:
        raise CreditoDocumentadoError("fecha_poliza invalida.") from exc

    if not isinstance(auxiliar_sha256, str) or not re.fullmatch(r"[0-9a-f]{64}", auxiliar_sha256):
        raise CreditoDocumentadoError("El SHA-256 del auxiliar es invalido.")

    instrumento = InstrumentoFinancieroConciliacion.objects.select_for_update().filter(pk=instrumento_id).first()
    if instrumento is None:
        raise CreditoDocumentadoError("Instrumento financiero inexistente.")
    propia = None
    if instrumento.cuenta_bancaria_pago_id is not None:
        propia = CuentaBancariaPropia.objects.select_for_update().filter(pk=instrumento.cuenta_bancaria_pago_id).first()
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

    if fecha_poliza_dt != _fecha_local(movimiento.fecha_transaccion):
        raise CreditoDocumentadoError("La fecha de poliza declarada no coincide con la fecha local del cargo.")
    if cuenta is not None and cuenta.banco != CuentaBancaria.BANCO_BANBAJIO:
        raise AlcanceNoSoportadoCapitalStm("Este flujo documentado STM solo soporta la cuenta propia BanBajio.")

    if propia is None:
        raise CreditoDocumentadoError("El instrumento no tiene cuenta propia de pago configurada.")
    ids_contables = [propia.cuenta_contable_id, instrumento.cuenta_contable_pasivo_id,
                     instrumento.cuenta_contable_intereses_id]
    cuentas_bloqueadas = {c.pk: c for c in CuentaContableConciliacion.objects.select_for_update().filter(
        pk__in=[i for i in ids_contables if i is not None]).order_by("pk")}
    propia.cuenta_contable = cuentas_bloqueadas.get(propia.cuenta_contable_id)
    instrumento.cuenta_contable_pasivo = cuentas_bloqueadas.get(instrumento.cuenta_contable_pasivo_id)
    instrumento.cuenta_contable_intereses = cuentas_bloqueadas.get(instrumento.cuenta_contable_intereses_id)
    cuenta_contpaqi_banco = _cuenta_contpaqi_valida(propia.cuenta_contable, campo="banco")
    cuenta_contpaqi_pasivo = _cuenta_contpaqi_valida(instrumento.cuenta_contable_pasivo, campo="pasivo")
    cuenta_contpaqi_interes = _cuenta_contpaqi_valida(instrumento.cuenta_contable_intereses, campo="interes")

    datos = _leer_documento_seguro(auxiliar_ruta_relativa, sha256_esperado=auxiliar_sha256)

    extraido = _leer_auxiliar_stm(
        datos=datos, fecha_poliza=fecha_poliza_dt, tipo_poliza=tipo_poliza, numero_poliza=numero_poliza,
        referencia_poliza=referencia_poliza, fila_banco=fila_banco, fila_pasivo=fila_pasivo,
        fila_interes=fila_interes, cuenta_contpaqi_banco=cuenta_contpaqi_banco,
        cuenta_contpaqi_pasivo=cuenta_contpaqi_pasivo, cuenta_contpaqi_interes=cuenta_contpaqi_interes,
        iva_intereses=iva_dec,
    )
    capital_dec = extraido["capital"]
    intereses_dec = extraido["intereses"]

    snapshot = _snapshot_vivo_stm(
        instrumento=instrumento, propia=propia, contraparte=contraparte, cuenta=cuenta,
        movimiento=movimiento, cfdi=cfdi, capital=capital_dec, intereses=intereses_dec,
        iva_intereses=iva_dec, contrato_completo=contrato_completo, fecha_pago_local=fecha_poliza_dt,
    )

    auxiliar_evidencia = {
        "ruta_relativa_b64": base64.b64encode(auxiliar_ruta_relativa).decode("ascii"),
        "sha256": auxiliar_sha256,
        **extraido["transcripcion"],
    }
    huella = _digest({"discriminador": DISCRIMINADOR_STM, "snapshot": snapshot, "auxiliar": auxiliar_evidencia})
    identidad = _identidad_fila_stm(sha256=auxiliar_sha256, hoja=HOJA_ESPERADA, fila_pasivo=fila_pasivo)

    # La identidad/negocio ya se revalido de punta a punta arriba (snapshot
    # recien calculado contra el estado VIVO de la base y del auxiliar).
    existente = PagoCreditoDocumentado.objects.select_for_update().filter(movimiento_id=movimiento_id).first()
    if existente is not None:
        if existente.huella == huella:
            return existente
        raise ConflictoPagoCreditoDocumentado(
            "Ya existe un pago documentado para este movimiento con una transcripcion distinta."
        )

    conflicto_cfdi = PagoCreditoDocumentado.objects.filter(
        cfdi_intereses_id=cfdi.pk
    ).exclude(movimiento_id=movimiento_id).exists()
    if conflicto_cfdi:
        raise ConflictoPagoCreditoDocumentado("El CFDI de intereses ya respalda otro pago documentado.")

    pago = PagoCreditoDocumentado(
        instrumento=instrumento, movimiento=movimiento, cfdi_intereses=cfdi,
        capital=capital_dec, intereses=intereses_dec, iva_intereses=iva_dec,
        huella=huella, calendario_identidad=identidad,
        evidencia={
            "version": LECTOR_VERSION_STM,
            "discriminador": DISCRIMINADOR_STM,
            "snapshot": snapshot,
            "auxiliar": auxiliar_evidencia,
            "contrato_completo": contrato_completo,
            "revisado_por": actor.pk,
            "revisado_en": timezone.now().isoformat(),
        },
        actor=actor,
    )
    # validate_unique=False: la unicidad de huella/calendario_identidad se
    # resuelve con el candado del movimiento + el IntegrityError de abajo,
    # igual que en el flujo BBVA.
    pago.full_clean(validate_unique=False)
    try:
        pago.save()
    except IntegrityError as exc:
        raise ConflictoPagoCreditoDocumentado(
            "La fila del auxiliar (SHA/hoja/fila de pasivo) ya respalda otro pago documentado."
        ) from exc

    log_event(
        actor, "pago_capital_stm_documentado_registrado", "conciliacion.PagoCreditoDocumentado", str(pago.pk),
        {
            "instrumento_id": instrumento.pk, "movimiento_id": movimiento.pk, "cfdi_intereses_id": cfdi.pk,
            "capital": str(capital_dec), "intereses": str(intereses_dec), "iva_intereses": str(iva_dec),
            "huella": huella,
        },
    )
    return pago


# --------------------------------------------------------------------------
# Revalidacion para lectura (despachada por
# ``creditos_documentados.revalidar_pago_credito_documentado``): reconstruye
# el snapshot y la transcripcion del auxiliar con el estado VIVO actual y
# los compara contra lo firmado al registrar. Cualquier diferencia invalida
# el pago.
# --------------------------------------------------------------------------

def revalidar_pago_capital_stm_documentado(pago: PagoCreditoDocumentado) -> bool:
    evidencia = pago.evidencia or {}
    if evidencia.get("discriminador") != DISCRIMINADOR_STM:
        return False
    snapshot_guardado = evidencia.get("snapshot")
    auxiliar_doc = evidencia.get("auxiliar") or {}
    if not snapshot_guardado or not auxiliar_doc:
        return False

    try:
        instrumento = InstrumentoFinancieroConciliacion.objects.get(pk=pago.instrumento_id)
        movimiento = MovimientoBancario.objects.get(pk=pago.movimiento_id)
        cfdi = CfdiDescargado.objects.get(pk=pago.cfdi_intereses_id)
    except (InstrumentoFinancieroConciliacion.DoesNotExist, MovimientoBancario.DoesNotExist,
            CfdiDescargado.DoesNotExist):
        return False

    propia, contraparte, cuenta = _resolver_identidades(instrumento)

    try:
        ruta = base64.b64decode(auxiliar_doc.get("ruta_relativa_b64", ""), validate=True)
        sha256_doc = auxiliar_doc.get("sha256", "")
        datos = _leer_documento_seguro(ruta, sha256_esperado=sha256_doc)

        poliza = auxiliar_doc["poliza"]
        filas = auxiliar_doc["filas"]
        fecha_poliza_dt = date.fromisoformat(poliza["fecha"])
        tipo_poliza = poliza["tipo"]
        numero_poliza = _entero_positivo(poliza["numero"], "numero_poliza")
        referencia_poliza = poliza["referencia"]
        fila_banco = _entero_positivo(filas["banco"]["fila"], "fila_banco")
        fila_pasivo = _entero_positivo(filas["pasivo"]["fila"], "fila_pasivo")
        fila_interes = _entero_positivo(filas["interes"]["fila"], "fila_interes")

        if propia is None:
            return False
        cuenta_contpaqi_banco = _cuenta_contpaqi_valida(propia.cuenta_contable, campo="banco")
        cuenta_contpaqi_pasivo = _cuenta_contpaqi_valida(instrumento.cuenta_contable_pasivo, campo="pasivo")
        cuenta_contpaqi_interes = _cuenta_contpaqi_valida(instrumento.cuenta_contable_intereses, campo="interes")

        extraido = _leer_auxiliar_stm(
            datos=datos, fecha_poliza=fecha_poliza_dt, tipo_poliza=tipo_poliza, numero_poliza=numero_poliza,
            referencia_poliza=referencia_poliza, fila_banco=fila_banco, fila_pasivo=fila_pasivo,
            fila_interes=fila_interes, cuenta_contpaqi_banco=cuenta_contpaqi_banco,
            cuenta_contpaqi_pasivo=cuenta_contpaqi_pasivo, cuenta_contpaqi_interes=cuenta_contpaqi_interes,
            iva_intereses=pago.iva_intereses,
        )
        if extraido["capital"] != pago.capital or extraido["intereses"] != pago.intereses:
            return False

        snapshot_vivo = _snapshot_vivo_stm(
            instrumento=instrumento, propia=propia, contraparte=contraparte, cuenta=cuenta,
            movimiento=movimiento, cfdi=cfdi, capital=pago.capital, intereses=pago.intereses,
            iva_intereses=pago.iva_intereses, contrato_completo=evidencia.get("contrato_completo", ""),
            fecha_pago_local=fecha_poliza_dt,
        )
    except Exception:  # noqa: BLE001 - cualquier falla de lectura/validacion invalida el pago.
        return False

    auxiliar_vivo = {
        "ruta_relativa_b64": auxiliar_doc.get("ruta_relativa_b64", ""),
        "sha256": sha256_doc,
        **extraido["transcripcion"],
    }
    huella = _digest({"discriminador": DISCRIMINADOR_STM, "snapshot": snapshot_vivo, "auxiliar": auxiliar_vivo})
    try:
        identidad = _identidad_fila_stm(sha256=sha256_doc, hoja=HOJA_ESPERADA, fila_pasivo=fila_pasivo)
    except CreditoDocumentadoError:
        return False

    return (snapshot_vivo == snapshot_guardado and huella == pago.huella
            and identidad == pago.calendario_identidad)
