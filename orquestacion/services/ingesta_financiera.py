"""Lector incremental y verificable de documentos financieros del NAS.

Alcance: inspección → plan con digest → aplicación, sobre raíces y
subdirectorios EXPLÍCITOS del servidor (Administración y Contabilidad; ver
``docs/runbooks/yesenia-nas-segundo-plano.md``). No depende del Mac principal
ni de Excel. La identidad bancaria debe coincidir entre documento y catálogo
corporativo; una carpeta o un importe no acreditan al titular.

Reutiliza, sin crear modelos ni migraciones nuevas:
  * ``orquestacion.models.OrchestrationRun``/``AgentTask`` para registro y
    deduplicación por huella (SHA-256 + empresa + identidad de cuenta/tipo +
    versión de este lector).
  * ``conciliacion.services.importador.generar_preview``/``confirmar_importacion``
    para estados de cuenta bancarios (misma validación de transacciones,
    idempotencia por ``MovimientoBancario.id_transaction`` y permisos).
  * ``sat_client.services.descarga.parse_cfdi_xml`` (lectura pura) para
    enlazar CFDI por UUID existente sin materializar un ``CfdiDescargado``
    nuevo a mano: si el UUID no está ya descargado por el conector SAT, el
    documento queda explícitamente pendiente de ese flujo, nunca se inventa.
  * Lectura de ``reportes.models.DocumentoCedulaIMSS``/``ExpedienteISN`` para
    reconocer candidatos ya materializados (por SHA-256/UUID) sin generar un
    segundo expediente ni fingir un parser de PDF universal.
  * ``orquestacion.services.local_router.submit`` para extracción acotada de
    campos ambiguos en documentos sin contrato determinista ("otro
    candidato"); la respuesta es siempre una propuesta pendiente de revisión,
    nunca una aprobación ni una suma forzada.

Modo por defecto: sólo lectura/plan. ``aplicar`` exige el ``plan_digest``
exacto del plan revisado y un actor con Dirección General + gestión de
Reportes; vuelve a calcular el plan y lo compara antes de escribir nada.
"""
from __future__ import annotations

import hashlib
import csv
import io
import json
import os
import re
import stat
import time
import unicodedata
from collections import Counter
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any
from uuid import NAMESPACE_URL, uuid5
from zoneinfo import ZoneInfo

from django.core.exceptions import PermissionDenied, ValidationError
from django.core.files.base import ContentFile
from django.db import IntegrityError, transaction
from django.db.models.functions import TruncDate
from django.utils import timezone

from core.access import ROLE_DG, can_manage_module, has_any_role
from conciliacion.services.importador import (
    ImportacionBancariaError,
    confirmar_importacion,
    generar_preview,
)
from orquestacion.models import AgentDefinition, AgentTask, OrchestrationRun
from orquestacion.services import local_router
from orquestacion.services.identidad_bbva import validar_identidad_bbva_maestra_pyme
from sat_client.models import CfdiDescargado
from sat_client.services.base import SatServiceError
from sat_client.services.descarga import parse_cfdi_xml
from syncfy_client.models import CuentaBancaria, MovimientoBancario

AGENT_CODE = "ingesta_financiera_nas"
TASK_TYPE = "ingesta_financiera_documento"
LECTOR_VERSION = 1

TIPO_ESTADO_CUENTA = "estado_cuenta_bancario"
TIPO_CFDI = "cfdi_evidencia"
TIPO_IMSS_ISN = "expediente_imss_isn"
TIPO_OTRO = "otro_candidato"
TIPOS_DOCUMENTO = {TIPO_ESTADO_CUENTA, TIPO_CFDI, TIPO_IMSS_ISN, TIPO_OTRO}

EXTENSIONES_POR_TIPO = {
    TIPO_ESTADO_CUENTA: {"csv", "xlsx", "xlsm", "xls", "xml", "pdf"},
    TIPO_CFDI: {"xml"},
    TIPO_IMSS_ISN: {"pdf", "xml", "xlsx", "xls", "csv"},
    TIPO_OTRO: {"pdf", "csv", "xml", "txt"},
}

# Límites de seguridad: no configurables desde el JSON del caller (serían el
# propio freno de seguridad). `max_bytes` por fuente sólo puede ENDURECER
# este tope, nunca ampliarlo.
MAX_FILE_BYTES = 10 * 1024 * 1024
MAX_FILES_PER_FUENTE = 500
MAX_DEPTH = 4
MAX_SEGUNDOS_ESCANEO = 25

# Heurística de bloqueo, no una garantía de redacción: un campo de IA con
# alguno de estos fragmentos, o un texto con una corrida larga de dígitos
# (posible cuenta/tarjeta/NSS), se rechaza antes de salir de este proceso.
CAMPOS_IA_PROHIBIDOS = ("cuenta", "clabe", "tarjeta", "nomina", "nómina", "password", "contrasena", "contraseña")
_DATO_SENSIBLE_RE = re.compile(r"\d{10,}")
_NAMESPACE_IA = uuid5(NAMESPACE_URL, "pastelerias-erp:ingesta_financiera")

_CLAVE_RE = re.compile(r"^[a-z0-9_]{3,40}$")
_NOMBRE_SUBDIR_RE = re.compile(r"^[^/\\\x00]{1,80}$")


class IngestaFinancieraError(ValidationError):
    """Error de negocio explícito; nunca se traduce en importación silenciosa."""


@dataclass(frozen=True)
class FuenteConfig:
    clave: str
    raiz: str
    subdirectorios: tuple[str, ...]
    tipo_documento: str
    extensiones: tuple[str, ...]
    recursivo: bool
    cuenta_banco: str
    rfc_empresa: str
    contrato: str
    rubro: str
    ia_extraccion: tuple[str, ...]
    max_bytes: int
    archivos: tuple[str, ...] = ()
    reconocer_servicio: dict | None = None


@dataclass(frozen=True)
class CandidatoArchivo:
    ruta_relativa: str
    ruta_absoluta: str
    tamano: int
    mtime: float
    extension: str


# --------------------------------------------------------------------------
# Validación de configuración (explícita; nunca se infiere cuenta/empresa).
# --------------------------------------------------------------------------

def _validar_config(config: Any) -> dict[str, Any]:
    if not isinstance(config, dict) or set(config) - {"empresa", "fuentes"}:
        raise IngestaFinancieraError("Configuración con llaves desconocidas; se requieren sólo 'empresa' y 'fuentes'.")
    empresa = config.get("empresa")
    if not isinstance(empresa, str) or not 1 <= len(empresa) <= 80:
        raise IngestaFinancieraError("Se requiere 'empresa' explícita (1-80 caracteres).")
    fuentes_raw = config.get("fuentes")
    if not isinstance(fuentes_raw, list) or not 1 <= len(fuentes_raw) <= 20:
        raise IngestaFinancieraError("Se requieren entre 1 y 20 fuentes autorizadas explícitas.")
    fuentes: list[FuenteConfig] = []
    claves: set[str] = set()
    for raw in fuentes_raw:
        fuente = _validar_fuente(raw)
        if fuente.clave in claves:
            raise IngestaFinancieraError(f"Clave de fuente duplicada: {fuente.clave}")
        claves.add(fuente.clave)
        fuentes.append(fuente)
    return {"empresa": empresa, "fuentes": fuentes}


def _validar_fuente(raw: Any) -> FuenteConfig:
    llaves_validas = {
        "clave", "raiz", "subdirectorios", "tipo_documento", "extensiones", "recursivo",
        "cuenta_banco", "rfc_empresa", "contrato", "rubro", "ia_extraccion", "max_bytes", "archivos", "reconocer_servicio",
    }
    if not isinstance(raw, dict) or not raw.get("clave") or set(raw) - llaves_validas:
        raise IngestaFinancieraError("Fuente con llaves desconocidas o sin clave.")
    clave = raw["clave"]
    if not isinstance(clave, str) or not _CLAVE_RE.fullmatch(clave):
        raise IngestaFinancieraError(f"Clave de fuente inválida: {clave!r}")
    raiz = raw.get("raiz")
    if not isinstance(raiz, str) or not raiz or not os.path.isabs(raiz):
        raise IngestaFinancieraError(f"Fuente {clave}: se requiere 'raiz' absoluta.")
    subdirectorios_raw = raw.get("subdirectorios")
    if not isinstance(subdirectorios_raw, list) or not 1 <= len(subdirectorios_raw) <= 10:
        raise IngestaFinancieraError(f"Fuente {clave}: se requieren 1 a 10 subdirectorios autorizados explícitos.")
    subdirectorios = []
    for nombre in subdirectorios_raw:
        if (not isinstance(nombre, str) or not _NOMBRE_SUBDIR_RE.fullmatch(nombre)
                or nombre in {".", ".."} or nombre.startswith(".")):
            raise IngestaFinancieraError(f"Fuente {clave}: subdirectorio no autorizado: {nombre!r}")
        subdirectorios.append(nombre)
    tipo_documento = raw.get("tipo_documento")
    if tipo_documento not in TIPOS_DOCUMENTO:
        raise IngestaFinancieraError(f"Fuente {clave}: tipo_documento inválido: {tipo_documento!r}")
    reconocer_servicio = None
    if 'reconocer_servicio' in raw:
        from reportes.services_cfdi_gastos import ErrorCfdiGasto, validar_config
        if tipo_documento != TIPO_CFDI:
            raise IngestaFinancieraError('El reconocimiento de servicio sólo aplica a CFDI.')
        try:
            reconocer_servicio = validar_config(raw['reconocer_servicio'])
        except ErrorCfdiGasto as exc:
            raise IngestaFinancieraError(str(exc)) from exc
    permitidas = EXTENSIONES_POR_TIPO[tipo_documento]
    if reconocer_servicio:
        permitidas = {'xml', 'pdf'}
    extensiones_raw = raw.get("extensiones", sorted(permitidas))
    if (not isinstance(extensiones_raw, list) or not extensiones_raw
            or any(not isinstance(e, str) or e.lower() not in permitidas for e in extensiones_raw)):
        raise IngestaFinancieraError(f"Fuente {clave}: extensiones fuera del contrato soportado para {tipo_documento}.")
    extensiones = tuple(sorted({e.lower() for e in extensiones_raw}))
    if reconocer_servicio and set(extensiones) != {'xml', 'pdf'}:
        raise IngestaFinancieraError('El servicio requiere XML y PDF dentro del mismo alcance explícito.')
    recursivo = raw.get("recursivo", False)
    if type(recursivo) is not bool:
        raise IngestaFinancieraError(f"Fuente {clave}: recursivo debe ser true o false, sin conversiones.")
    archivos = raw.get('archivos', [])
    if 'archivos' in raw:
        if (not isinstance(archivos, list) or not 1 <= len(archivos) <= 100
                or any(not isinstance(p, str) or not 1 <= len(p) <= 500 for p in archivos)
                or len(set(archivos)) != len(archivos)):
            raise IngestaFinancieraError('archivos requiere de 1 a 100 rutas relativas únicas.')
        for ruta in archivos:
            partes = ruta.split('/')
            if (any(c in ruta for c in '\\\x00*?[]')
                    or len(partes) < 2 or any(p in {'', '.', '..'} for p in partes)
                    or partes[0] not in subdirectorios
                    or (not recursivo and len(partes) != 2)
                    or len(partes) > MAX_DEPTH + 2
                    or partes[-1].rsplit('.', 1)[-1].lower() not in extensiones):
                raise IngestaFinancieraError('Archivo fuera del alcance literal autorizado.')
    cuenta_banco = raw.get("cuenta_banco") or ""
    if tipo_documento == TIPO_ESTADO_CUENTA:
        if cuenta_banco not in dict(CuentaBancaria.BANCO_CHOICES):
            raise IngestaFinancieraError(f"Fuente {clave}: cuenta_banco requerido y válido para estado de cuenta.")
    elif cuenta_banco:
        raise IngestaFinancieraError(f"Fuente {clave}: cuenta_banco sólo aplica a {TIPO_ESTADO_CUENTA}.")
    rfc_empresa = raw.get("rfc_empresa", "")
    if not isinstance(rfc_empresa, str) or (rfc_empresa and not re.fullmatch(r"[A-ZÑ&]{3,4}[0-9]{6}[A-Z0-9]{3}", rfc_empresa)):
        raise IngestaFinancieraError("RFC de empresa inválido.")
    if tipo_documento == TIPO_CFDI and not rfc_empresa:
        raise IngestaFinancieraError("La fuente CFDI requiere rfc_empresa explícito.")
    contrato = str(raw.get("contrato", ""))[:120]
    rubro = str(raw.get("rubro", ""))[:120]
    ia_extraccion_raw = raw.get("ia_extraccion", [])
    if ia_extraccion_raw and tipo_documento != TIPO_OTRO:
        raise IngestaFinancieraError(f"Fuente {clave}: ia_extraccion sólo aplica a {TIPO_OTRO}.")
    if (not isinstance(ia_extraccion_raw, list) or len(ia_extraccion_raw) > 6
            or any(not isinstance(c, str) or not c.isidentifier() or len(c) > 40
                   or any(p in c.lower() for p in CAMPOS_IA_PROHIBIDOS) for c in ia_extraccion_raw)
            or len(set(ia_extraccion_raw)) != len(ia_extraccion_raw)):
        raise IngestaFinancieraError(f"Fuente {clave}: ia_extraccion inválida o con campos prohibidos.")
    ia_extraccion = tuple(ia_extraccion_raw)
    max_bytes = raw.get("max_bytes", 2 * 1024 * 1024 if reconocer_servicio else MAX_FILE_BYTES)
    if not isinstance(max_bytes, int) or isinstance(max_bytes, bool) or not 1 <= max_bytes <= MAX_FILE_BYTES:
        raise IngestaFinancieraError(f"Fuente {clave}: max_bytes fuera de límite permitido (1-{MAX_FILE_BYTES}).")
    if reconocer_servicio and max_bytes > 2 * 1024 * 1024:
        raise IngestaFinancieraError('El reconocimiento de servicio admite documentos de hasta dos MiB.')
    return FuenteConfig(
        clave=clave, raiz=raiz, subdirectorios=tuple(subdirectorios), tipo_documento=tipo_documento,
        extensiones=extensiones, recursivo=recursivo, cuenta_banco=cuenta_banco, rfc_empresa=rfc_empresa, contrato=contrato,
        rubro=rubro, ia_extraccion=ia_extraccion, max_bytes=max_bytes, archivos=tuple(archivos),
        reconocer_servicio=reconocer_servicio,
    )


# --------------------------------------------------------------------------
# Resolución segura de rutas: raíz/subdirectorio explícitos, sin symlinks,
# sin escapar del límite dado.
# --------------------------------------------------------------------------

def _raiz_real(raiz: str) -> str:
    try:
        info = os.stat(raiz)
    except OSError as exc:
        raise IngestaFinancieraError(f"Raíz no accesible: {raiz}") from exc
    if not stat.S_ISDIR(info.st_mode):
        raise IngestaFinancieraError(f"Raíz no es un directorio: {raiz}")
    return os.path.realpath(raiz)


def _subdir_real(raiz_real: str, raiz: str, subdirectorio: str) -> str:
    candidato = os.path.join(raiz, subdirectorio)
    if os.path.islink(candidato):
        raise IngestaFinancieraError(f"Subdirectorio es symlink; rechazado: {subdirectorio}")
    try:
        info = os.lstat(candidato)
    except OSError as exc:
        raise IngestaFinancieraError(f"Subdirectorio autorizado no existe: {subdirectorio}") from exc
    if not stat.S_ISDIR(info.st_mode):
        raise IngestaFinancieraError(f"Subdirectorio autorizado no es un directorio: {subdirectorio}")
    real = os.path.realpath(candidato)
    if real != raiz_real and not real.startswith(raiz_real + os.sep):
        raise IngestaFinancieraError(f"Subdirectorio escapa de la raíz autorizada: {subdirectorio}")
    return real


def _escanear_directorio(raiz_real: str, dir_abs: str, *, fuente: FuenteConfig, profundidad: int,
                          candidatos: list[CandidatoArchivo], deadline: float) -> None:
    if time.monotonic() > deadline:
        raise IngestaFinancieraError("Se agotó el tiempo máximo de inspección del NAS para esta corrida.")
    try:
        entradas = sorted(os.scandir(dir_abs), key=lambda entrada: entrada.name)
    except OSError as exc:
        raise IngestaFinancieraError(f"No se pudo listar el directorio autorizado: {dir_abs}") from exc
    for entrada in entradas:
        if time.monotonic() > deadline:
            raise IngestaFinancieraError("Se agotó el tiempo máximo de inspección del NAS para esta corrida.")
        if entrada.is_symlink():
            # Nunca se sigue un symlink, sea archivo o directorio.
            continue
        relativa = os.path.relpath(entrada.path, raiz_real)
        if entrada.is_dir(follow_symlinks=False):
            if not fuente.recursivo:
                continue
            if fuente.archivos and not any(p.startswith(relativa + '/') for p in fuente.archivos):
                continue
            if profundidad >= MAX_DEPTH:
                raise IngestaFinancieraError("La inspección recursiva del NAS quedó incompleta por profundidad máxima.")
            real_hijo = os.path.realpath(entrada.path)
            if real_hijo != raiz_real and not real_hijo.startswith(raiz_real + os.sep):
                continue
            _escanear_directorio(raiz_real, entrada.path, fuente=fuente, profundidad=profundidad + 1,
                                  candidatos=candidatos, deadline=deadline)
            continue
        if not entrada.is_file(follow_symlinks=False):
            continue
        if fuente.archivos and relativa not in fuente.archivos:
            continue
        if len(candidatos) >= MAX_FILES_PER_FUENTE:
            raise IngestaFinancieraError(
                f"La fuente {fuente.clave} supera el máximo de {MAX_FILES_PER_FUENTE} archivos por corrida."
            )
        info = entrada.stat(follow_symlinks=False)
        nombre = entrada.name
        extension = nombre.rsplit(".", 1)[-1].lower() if "." in nombre else ""
        candidatos.append(CandidatoArchivo(
            ruta_relativa=relativa,
            ruta_absoluta=entrada.path,
            tamano=info.st_size,
            mtime=info.st_mtime,
            extension=extension,
        ))


def _leer_archivo_seguro(path: str, max_bytes: int) -> bytes:
    """Conserva descriptores de cada directorio: NOFOLLOW también en los padres."""
    directorio = -1
    try:
        partes = path.split(os.sep)
        if not os.path.isabs(path) or any(p in {'.', '..'} for p in partes):
            raise IngestaFinancieraError('Ruta absoluta inválida en el lector NAS.')
        partes = [p for p in partes if p]
        directorio = os.open(os.sep, os.O_RDONLY | os.O_DIRECTORY)
        for componente in partes[:-1]:
            siguiente = os.open(componente, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directorio)
            os.close(directorio)
            directorio = siguiente
        fd = os.open(partes[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directorio)
    except OSError as exc:
        raise IngestaFinancieraError(f"No se pudo abrir el archivo de forma segura: {path}") from exc
    finally:
        if directorio != -1:
            os.close(directorio)
    datos = b""
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise IngestaFinancieraError(f"No es un archivo regular: {path}")
        if info.st_size > max_bytes:
            raise IngestaFinancieraError(f"Archivo excede el límite de {max_bytes} bytes: {path}")
        with os.fdopen(fd, "rb") as fh:
            fd = -1  # fdopen toma posesión del descriptor; evita doble cierre.
            datos = fh.read(max_bytes + 1)
    finally:
        if fd != -1:
            os.close(fd)
    if len(datos) > max_bytes:
        raise IngestaFinancieraError(f"Archivo excede el límite declarado durante la lectura: {path}")
    return datos


# --------------------------------------------------------------------------
# Huella (idempotencia) y permisos del actor.
# --------------------------------------------------------------------------

def _huella(*, empresa: str, fuente_clave: str, identidad: str, sha256_archivo: str) -> str:
    # La identidad no cambia por renombrar una carpeta o duplicar su configuración.
    base = json.dumps([empresa, identidad, LECTOR_VERSION, sha256_archivo], separators=(',', ':'))
    return hashlib.sha256(base.encode()).hexdigest()


def _validar_permisos(actor) -> None:
    if not getattr(actor, "is_active", False):
        raise PermissionDenied("El actor debe ser un usuario activo.")
    if not has_any_role(actor, ROLE_DG):
        raise PermissionDenied("Se requiere Dirección General para aplicar la ingesta financiera del NAS.")
    if not can_manage_module(actor, "reportes"):
        raise PermissionDenied("Se requiere gestión de Reportes para aplicar la ingesta financiera del NAS.")


def _agente_lector() -> AgentDefinition:
    agente, _ = AgentDefinition.objects.get_or_create(code=AGENT_CODE, defaults={
        "name": "Ingesta financiera NAS", "domain": "finanzas", "status": "active",
        "description": "Lector incremental de evidencia financiera autorizada del NAS; no ejecuta asientos ni comandos.",
    })
    return agente


# --------------------------------------------------------------------------
# Inspección / plan (sólo lectura; no escribe en bases de negocio).
# --------------------------------------------------------------------------

def _validar_control_saldo(preview) -> None:
    """Valida un único orden cronológico, original o inverso, sin ordenar empates."""
    movimientos = sorted(preview.movimientos, key=lambda m: m.fila)
    # Un extracto puede venir del más reciente al más antiguo; nunca elegir
    # dirección por cada par ni reconstruir un orden que el documento no trae.
    for orden in (movimientos, list(reversed(movimientos))):
        if all(anterior.fecha <= mov.fecha and
                (anterior.saldo is None or mov.saldo is None or
                 abs(anterior.saldo + mov.monto_firmado - mov.saldo) <= Decimal('0.01'))
                for anterior, mov in zip(orden, orden[1:])):
            return
    raise IngestaFinancieraError(
        'Control de saldo inconsistente: las fechas y saldos no concilian en un único orden del documento.')


def _vista_previa_regla(*, fuente: FuenteConfig, datos: bytes, nombre: str, cuenta: CuentaBancaria | None) -> dict[str, Any]:
    """Simulación de la regla de negocio sin escribir nada (apta para 'plan')."""
    if fuente.tipo_documento == TIPO_ESTADO_CUENTA:
        requiere_ocr = cuenta.banco == 'banbajio' and nombre.lower().endswith('.pdf')
        if not requiere_ocr:
            _validar_identidad_bancaria(cuenta, fuente, datos, nombre)
        try:
            preview = generar_preview(cuenta=cuenta, uploaded_file=ContentFile(datos, name=nombre))
        except ImportacionBancariaError as exc:
            raise IngestaFinancieraError(f"Parseo parcial o inválido del estado de cuenta: {exc}") from exc
        if requiere_ocr:
            _validar_identidad_bancaria(cuenta, fuente, datos, nombre, preview=preview)
        _validar_filas_completas(preview)
        _validar_control_saldo(preview)
        _validar_solapamiento_bancario(preview, cuenta)
        detalle = {"movimientos": len(preview.movimientos), "errores_fila": len(preview.errores)}
        enlace = _enlace_csv_documentado(preview, cuenta)
        if enlace is not None:
            detalle['enlace_csv_documentado'] = enlace
        return detalle
    if fuente.tipo_documento == TIPO_CFDI:
        try:
            parsed = parse_cfdi_xml(datos)
        except SatServiceError as exc:
            raise IngestaFinancieraError(f"XML CFDI inválido o corrupto: {exc}") from exc
        _validar_empresa_cfdi(parsed, fuente)
        return {"uuid": parsed.uuid, "cfdi_existente": CfdiDescargado.objects.filter(uuid=parsed.uuid).exists()}
    if fuente.tipo_documento == TIPO_IMSS_ISN:
        from reportes.models import DocumentoCedulaIMSS

        sha = hashlib.sha256(datos).hexdigest()
        return {"candidato_existente": DocumentoCedulaIMSS.objects.filter(sha256=sha).exists()}
    return {}


def _validar_identidad_bancaria(cuenta, fuente, datos, nombre, *, propia=None, preview=None):
    propia = propia or getattr(cuenta, 'catalogo_conciliacion', None)
    if (not propia or not propia.activa or not propia.empresa_rfc
            or (fuente.rfc_empresa and fuente.rfc_empresa != propia.empresa_rfc)):
        raise IngestaFinancieraError('Falta la identidad corporativa activa de la cuenta bancaria.')
    def normalizar(texto):
        return ' '.join(''.join(c for c in unicodedata.normalize('NFKD', texto.upper())
            if not unicodedata.combining(c)).split())
    bancos = {'BBVA': 'bbva', 'BBVA MEXICO': 'bbva', 'BANBAJIO': 'banbajio',
        'BANCO DEL BAJIO': 'banbajio', 'AMERICAN EXPRESS': 'amex', 'AMEX': 'amex'}
    extension = nombre.rsplit('.', 1)[-1].lower()
    evidencia = getattr(preview, 'evidencia_documental', {})
    if extension == 'pdf' and cuenta.banco == 'banbajio' and evidencia.get('formato') == 'banbajio_conecta_ocr_v1':
        # Conecta acredita CLABE, no imprime RFC: éste proviene del vínculo corporativo revisado.
        if (evidencia.get('document_sha256') != hashlib.sha256(datos).hexdigest()
                or evidencia.get('cabecera', {}).get('clabe') != str(propia.clabe or '').replace(' ', '').replace('-', '')
                or evidencia.get('empresa_rfc_catalogo') != propia.empresa_rfc):
            raise IngestaFinancieraError('La evidencia Conecta no coincide con el vínculo corporativo aprobado.')
        return
    identidades = set()
    if extension == 'csv':
        try:
            lector = csv.DictReader(io.StringIO(datos.decode('utf-8-sig')))
            claves = ('Banco', 'RFC titular', 'Cuenta titular')
            if not lector.fieldnames or any(lector.fieldnames.count(k) != 1 for k in claves):
                raise ValueError('Sin encabezados de identidad del titular.')
            for fila in lector:
                if any(fila.values()):
                    identidades.add(tuple(normalizar(fila.get(k) or '') for k in claves))
        except (UnicodeError, ValueError, csv.Error) as exc:
            raise IngestaFinancieraError('El CSV no acredita banco, RFC y cuenta del titular; requiere revisión documental.') from exc
    elif extension == 'pdf':
        try:
            import pdfplumber
            with pdfplumber.open(io.BytesIO(datos)) as pdf:
                texto = pdf.pages[0].extract_text() or ''
        except Exception as exc:
            raise IngestaFinancieraError('No se pudo comprobar la identidad del encabezado bancario.') from exc
        if cuenta.banco == 'bbva':
            try:
                reconocido = validar_identidad_bbva_maestra_pyme(
                    texto, cuenta=cuenta, propia=propia, rfc_fuente=fuente.rfc_empresa)
            except ValueError as exc:
                raise IngestaFinancieraError(f'Identidad BBVA inválida: {exc}') from exc
            if reconocido:
                return
        lineas = [normalizar(s) for s in texto.splitlines() if s.strip()][:60]
        cabecera = []
        for linea in lineas:
            if re.search(r'DETALLE DE MOVIMIENTOS|MOVIMIENTOS DEL PERIODO|FECHA Y DETALLE DE LAS OPERACIONES', linea):
                break
            cabecera.append(linea)
        banco = {s for s in cabecera[:8] if s in bancos}
        texto = '\n'.join(cabecera)
        rfcs = re.findall(r'^(?:RFC|R\.F\.C\.)\s*:?\s*([A-Z&Ñ]{3,4}[0-9]{6}[A-Z0-9]{3})$', texto, re.M)
        cuentas = re.findall(r'^(?:NUMERO DE CUENTA|NO\.? DE CUENTA|CUENTA|CLABE)\s*:?\s*([0-9][0-9 -]{5,33})$', texto, re.M)
        if len(banco) != 1 or len(rfcs) != 1 or not cuentas or 'ESTADO DE CUENTA' not in texto:
            raise IngestaFinancieraError('El encabezado no acredita un estado de cuenta con titular inequívoco.')
        identidades = {(next(iter(banco)), rfcs[0], valor) for valor in cuentas}
    else:
        raise IngestaFinancieraError('Este formato no acredita todavía cuenta y empresa del titular; requiere revisión documental.')
    numero = str(cuenta.numero_cuenta or '').replace(' ', '').replace('-', '')
    clabe = str(propia.clabe or '').replace(' ', '').replace('-', '')
    permitidas = set()
    # shortcut: cuentas numéricas de10–18dígitos/CLABE18; otros formatos requieren contrato bancario comprobado.
    if re.fullmatch(r'[0-9]{10,18}', numero):
        permitidas.add(numero)
    if re.fullmatch(r'[0-9]{18}', clabe):
        permitidas.add(clabe)
    if not identidades or any(bancos.get(b) != cuenta.banco or r != propia.empresa_rfc
            or c.replace(' ', '').replace('-', '') not in permitidas for b, r, c in identidades):
        raise IngestaFinancieraError('El documento no pertenece inequívocamente al banco, cuenta y RFC autorizados.')


def _validar_filas_completas(preview):
    if preview.errores:
        raise IngestaFinancieraError("Estado de cuenta parcial: hay filas sin interpretar; no se importó el subtotal.")


def _validar_empresa_cfdi(parsed, fuente):
    if fuente.rfc_empresa not in {parsed.rfc_emisor, parsed.rfc_receptor}:
        raise IngestaFinancieraError("El CFDI no pertenece al RFC de la fuente autorizada.")
    existente = CfdiDescargado.objects.filter(uuid=parsed.uuid).first()
    if existente and (existente.rfc_emisor, existente.rfc_receptor) != (parsed.rfc_emisor, parsed.rfc_receptor):
        raise IngestaFinancieraError("El UUID existente tiene distinta identidad fiscal; evidencia rechazada.")


def _validar_solapamiento_bancario(preview, cuenta):
    fechas = [m.fecha for m in preview.movimientos]
    if fechas and MovimientoBancario.objects.filter(cuenta=cuenta,
            fecha_transaccion__date__gte=min(fechas).date(),
            fecha_transaccion__date__lte=max(fechas).date()).exclude(id_transaction__startswith='manual:').exists():
        raise IngestaFinancieraError('SOLAPAMIENTO_BANCARIO: el conector ya tiene movimientos en este intervalo; '
            'se requiere cruce por identidad bancaria antes de incorporar otra representación. No se duplicó ni omitió como conciliado.')


def _enlace_csv_documentado(preview, cuenta, *, bloquear=False):
    """Reconoce evidencia Conecta sobre CSV existente; nunca modifica el libro bancario."""
    if (cuenta.banco != 'banbajio' or preview.evidencia_documental.get('formato') != 'banbajio_conecta_ocr_v1'):
        return None
    zona = ZoneInfo('America/Mazatlan')

    def clave(fecha, tipo, monto, moneda, saldo):
        try:
            if not isinstance(monto, (Decimal, str)) or not isinstance(saldo, (Decimal, str)):
                raise ValueError
            importe, balance = Decimal(monto), Decimal(saldo)
            if (not importe.is_finite() or not balance.is_finite() or importe <= 0
                    or importe != importe.quantize(Decimal('.01'))
                    or balance != balance.quantize(Decimal('.01'))
                    or tipo not in (MovimientoBancario.TIPO_ABONO, MovimientoBancario.TIPO_CARGO)
                    or moneda != 'MXN' or timezone.is_naive(fecha)):
                raise ValueError
            return (timezone.localtime(fecha, zona).date(), tipo, importe, moneda, balance)
        except (ValueError, TypeError, InvalidOperation):
            raise IngestaFinancieraError('SOLAPAMIENTO_BANCARIO: identidad financiera incompleta; requiere revisión.') from None

    claves = [clave(m.fecha, m.tipo, m.monto, m.moneda, m.saldo) for m in preview.movimientos]
    if not claves:
        raise IngestaFinancieraError('El documento bancario no contiene movimientos verificables.')
    qs = MovimientoBancario.objects.annotate(dia_documento=TruncDate('fecha_transaccion', tzinfo=zona)).filter(
        cuenta=cuenta, dia_documento__gte=min(c[0] for c in claves), dia_documento__lte=max(c[0] for c in claves))
    if bloquear:
        qs = qs.select_for_update()
    filas = list(qs.order_by('pk').values('id', 'fecha_transaccion', 'tipo', 'monto', 'moneda', 'extra_raw')[:3001])
    if not filas:
        return None
    if len(filas) > 3000 or len(set(claves)) != len(claves):
        raise IngestaFinancieraError('SOLAPAMIENTO_BANCARIO: alcance excesivo o filas repetidas en el documento.')
    por_clave = {}
    for fila in filas:
        raw = fila['extra_raw'] if isinstance(fila['extra_raw'], dict) else {}
        k = clave(fila['fecha_transaccion'], fila['tipo'], fila['monto'], fila['moneda'], raw.get('saldo'))
        por_clave.setdefault(k, []).append((fila, raw))
    emparejados, fuentes, huellas = [], set(), []
    for k in claves:
        candidatos = por_clave.get(k, [])
        if len(candidatos) != 1:
            raise IngestaFinancieraError('SOLAPAMIENTO_BANCARIO: faltan correspondencias únicas con el CSV; no se importó.')
        fila, raw = candidatos[0]
        sha = raw.get('archivo_hash')
        if raw.get('source') != 'manual_csv' or not isinstance(sha, str) or not re.fullmatch('[0-9a-f]{64}', sha):
            raise IngestaFinancieraError('SOLAPAMIENTO_BANCARIO: la procedencia CSV no está acreditada.')
        emparejados.append(fila['id'])
        fuentes.add(sha)
        huellas.append([fila['id'], *map(str, k), sha])
    if len(fuentes) != 1 or len(set(emparejados)) != len(emparejados):
        raise IngestaFinancieraError('SOLAPAMIENTO_BANCARIO: el emparejamiento mezcla fuentes o reutiliza movimientos.')
    from conciliacion.models import ImportacionBancaria
    origen = fuentes.pop()
    importaciones = list(ImportacionBancaria.objects.filter(cuenta=cuenta, fuente='manual_csv',
        estado=ImportacionBancaria.ESTADO_IMPORTADA, archivo_hash=origen).order_by('pk').values_list('pk', flat=True)[:101])
    if not importaciones or len(importaciones) > 100:
        raise IngestaFinancieraError('SOLAPAMIENTO_BANCARIO: falta un recibo de importación CSV verificable.')
    return {'contrato': 'enlace-csv-documentado-v1', 'cuenta_id': cuenta.pk, 'ids': emparejados,
            'archivo_csv_sha256': origen, 'importacion_csv_ids': importaciones,
            'origen_sha256': hashlib.sha256(json.dumps(huellas, separators=(',', ':')).encode()).hexdigest()}


def _clasificar_huella(*, empresa: str, huella: str, fuente_clave: str, ruta_relativa: str, sha256_archivo: str) -> tuple[str, dict[str, Any]]:
    exacto = AgentTask.objects.filter(task_type=TASK_TYPE, run__run_key=f'{TASK_TYPE}:{huella}').first()
    if exacto:
        return 'duplicado', {'tarea_previa_id': exacto.pk, 'estado_previo': exacto.status}
    anterior = (
        AgentTask.objects.filter(
            task_type=TASK_TYPE,
            input_payload__empresa=empresa,
            input_payload__fuente_clave=fuente_clave,
            input_payload__ruta_relativa=ruta_relativa,
        )
        .order_by("-created_at", "-id")
        .first()
    )
    if anterior is None:
        return "nuevo", {}
    if (anterior.input_payload.get("sha256_archivo") == sha256_archivo
            and anterior.input_payload.get("huella") == huella):
        return "duplicado", {"tarea_previa_id": anterior.pk, "estado_previo": anterior.status}
    return "revision", {"revision_de": anterior.pk}


def _evaluar_candidato(*, empresa: str, fuente: FuenteConfig, crudo: CandidatoArchivo,
                        cuenta: CuentaBancaria | None, error_cuenta: str, soportes=None) -> dict[str, Any]:
    base = {
        "fuente_clave": fuente.clave,
        "ruta_relativa": crudo.ruta_relativa,
        "ruta_absoluta": crudo.ruta_absoluta,
        "tamano": crudo.tamano,
        "mtime": crudo.mtime,
        "extension": crudo.extension,
        "tipo_documento": fuente.tipo_documento,
    }
    if crudo.extension not in fuente.extensiones:
        return {**base, "estado": "rechazado", "motivo": f"Extensión no autorizada para {fuente.tipo_documento}: .{crudo.extension}"}
    if crudo.tamano <= 0:
        return {**base, "estado": "rechazado", "motivo": "Archivo vacío."}
    if crudo.tamano > fuente.max_bytes:
        return {**base, "estado": "rechazado", "motivo": f"Archivo excede el límite de {fuente.max_bytes} bytes."}
    if error_cuenta:
        return {**base, "estado": "rechazado", "motivo": error_cuenta}
    try:
        datos = _leer_archivo_seguro(crudo.ruta_absoluta, fuente.max_bytes)
    except IngestaFinancieraError as exc:
        return {**base, "estado": "rechazado", "motivo": str(exc)}
    sha256_archivo = hashlib.sha256(datos).hexdigest()
    identidad = fuente.cuenta_banco or fuente.tipo_documento
    nombre = os.path.basename(crudo.ruta_relativa)
    try:
        detalle = _vista_previa_regla(fuente=fuente, datos=datos, nombre=nombre, cuenta=cuenta)
    except IngestaFinancieraError as exc:
        return {**base, "estado": "rechazado", "sha256_archivo": sha256_archivo, "motivo": str(exc)}
    if fuente.reconocer_servicio:
        candidatos = (soportes or {}).get(str(detalle.get('uuid', '')).upper(), [])
        if not candidatos or len({s['sha256'] for s in candidatos}) != 1:
            return {**base, 'estado': 'rechazado', 'sha256_archivo': sha256_archivo,
                    'motivo': 'Falta un PDF de servicio inequívoco emparejado por UUID.'}
        base['soporte_pdf'] = sorted(candidatos, key=lambda s: s['ruta_relativa'])[0]
        firma = json.dumps(fuente.reconocer_servicio, sort_keys=True, separators=(',', ':'))
        identidad += ':' + hashlib.sha256(firma.encode()).hexdigest() + ':' + base['soporte_pdf']['sha256']
    huella = _huella(empresa=empresa, fuente_clave=fuente.clave, identidad=identidad, sha256_archivo=sha256_archivo)
    estado, extra = _clasificar_huella(empresa=empresa, huella=huella,
        fuente_clave=fuente.clave, ruta_relativa=crudo.ruta_relativa, sha256_archivo=sha256_archivo)
    return {**base, "estado": estado, "sha256_archivo": sha256_archivo, "huella": huella, "detalle": detalle, **extra}


def _soportes_servicio(crudos, fuente, faltantes, deadline):
    from reportes.services_cfdi_gastos import ErrorCfdiGasto, leer_pdf_acotado
    pdfs = [c for c in crudos if c.extension == 'pdf']
    if len(pdfs) > 20:
        raise IngestaFinancieraError('El servicio supera veinte PDF por corte; delimitar el alcance.')
    soportes = {}
    for c in pdfs:
        if time.monotonic() > deadline:
            raise IngestaFinancieraError('El cotejo de soportes de servicio excedió su plazo.')
        try:
            d = leer_pdf_acotado(_leer_archivo_seguro(c.ruta_absoluta, fuente.max_bytes))
            ids = {s.upper() for s in re.findall(r'\b[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\b', d['texto'], re.I)}
            if len(ids) != 1:
                raise ErrorCfdiGasto('El soporte no acredita un solo UUID.')
            soportes.setdefault(ids.pop(), []).append({
                'ruta_relativa': c.ruta_relativa, 'sha256': d['sha256'], 'tamano': c.tamano})
        except (ErrorCfdiGasto, IngestaFinancieraError) as exc:
            faltantes.append({'fuente_clave': fuente.clave, 'ruta_relativa': c.ruta_relativa, 'motivo': str(exc)})
    return soportes


def _planificar_fuente(*, empresa: str, fuente: FuenteConfig, faltantes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    try:
        raiz_real = _raiz_real(fuente.raiz)
    except IngestaFinancieraError as exc:
        faltantes.append({"fuente_clave": fuente.clave, "subdirectorio": "", "motivo": str(exc)})
        return []
    crudos: list[CandidatoArchivo] = []
    deadline = time.monotonic() + MAX_SEGUNDOS_ESCANEO
    for subdir in fuente.subdirectorios:
        try:
            base_real = _subdir_real(raiz_real, fuente.raiz, subdir)
        except IngestaFinancieraError as exc:
            faltantes.append({"fuente_clave": fuente.clave, "subdirectorio": subdir, "motivo": str(exc)})
            continue
        _escanear_directorio(raiz_real, base_real, fuente=fuente, profundidad=0, candidatos=crudos, deadline=deadline)
    encontrados = {c.ruta_relativa for c in crudos}
    for ruta in sorted(set(fuente.archivos) - encontrados):
        faltantes.append({'fuente_clave': fuente.clave, 'ruta_relativa': ruta,
                          'motivo': 'Archivo autorizado no encontrado como archivo regular sin symlinks.'})
    soportes = None
    if fuente.reconocer_servicio:
        soportes = _soportes_servicio(crudos, fuente, faltantes, deadline)
        crudos = [c for c in crudos if c.extension == 'xml']
    cuenta = None
    error_cuenta = ""
    if fuente.tipo_documento == TIPO_ESTADO_CUENTA:
        cuenta = CuentaBancaria.objects.filter(banco=fuente.cuenta_banco, activa=True).first()
        if cuenta is None:
            error_cuenta = "Cuenta bancaria configurada inexistente o inactiva para esta fuente; identidad de cuenta ajena."
    return [_evaluar_candidato(empresa=empresa, fuente=fuente, crudo=crudo, cuenta=cuenta, error_cuenta=error_cuenta, soportes=soportes)
            for crudo in crudos]


def _resumen(documentos: list[dict[str, Any]]) -> dict[str, int]:
    return dict(Counter(doc.get("accion") or doc["estado"] for doc in documentos))


def _digest(plan: dict[str, Any]) -> str:
    cuerpo = {
        "empresa": plan["empresa"],
        "config_digest": plan['config_digest'],
        "faltantes": plan.get("faltantes", []),
        "documentos": [
            {k: v for k, v in doc.items() if k not in ("ruta_absoluta", "mtime")}
            for doc in plan["documentos"]
        ],
    }
    return hashlib.sha256(json.dumps(cuerpo, sort_keys=True, separators=(",", ":"), default=str).encode()).hexdigest()


def planificar(config: Any) -> dict[str, Any]:
    """Inspección + plan determinista; nunca escribe en bases de negocio."""
    validado = _validar_config(config)
    documentos: list[dict[str, Any]] = []
    faltantes: list[dict[str, Any]] = []
    for fuente in validado["fuentes"]:
        documentos.extend(_planificar_fuente(empresa=validado["empresa"], fuente=fuente, faltantes=faltantes))
    plan = {
        "empresa": validado["empresa"],
        "config_digest": hashlib.sha256(json.dumps(config, sort_keys=True, separators=(',', ':')).encode()).hexdigest(),
        "documentos": documentos,
        "faltantes": faltantes,
        "resumen": {**_resumen(documentos), "faltantes": len(faltantes)},
    }
    return {**plan, "plan_digest": _digest(plan)}


# --------------------------------------------------------------------------
# Aplicación (requiere permisos + plan_digest exacto revisado).
# --------------------------------------------------------------------------

def _aplicar_estado_cuenta(*, actor, fuente: FuenteConfig, datos: bytes, doc: dict[str, Any]) -> dict[str, Any]:
    from conciliacion.models import CuentaBancariaPropia
    cuenta = CuentaBancaria.objects.select_for_update().filter(banco=fuente.cuenta_banco, activa=True).first()
    if cuenta is None:
        raise IngestaFinancieraError("La cuenta bancaria configurada ya no está activa; identidad de cuenta ajena.")
    nombre = os.path.basename(doc["ruta_relativa"])
    propia = CuentaBancariaPropia.objects.select_for_update().filter(cuenta_bancaria=cuenta).first()
    requiere_ocr = cuenta.banco == 'banbajio' and nombre.lower().endswith('.pdf')
    if not requiere_ocr:
        _validar_identidad_bancaria(cuenta, fuente, datos, nombre, propia=propia)
    try:
        preview = generar_preview(cuenta=cuenta, uploaded_file=ContentFile(datos, name=nombre))
    except ImportacionBancariaError as exc:
        raise IngestaFinancieraError(f"Parseo parcial o inválido del estado de cuenta: {exc}") from exc
    if requiere_ocr:
        _validar_identidad_bancaria(cuenta, fuente, datos, nombre, propia=propia, preview=preview)
    _validar_filas_completas(preview)
    _validar_control_saldo(preview)
    _validar_solapamiento_bancario(preview, cuenta)
    enlace = _enlace_csv_documentado(preview, cuenta, bloquear=True)
    if enlace != doc.get('detalle', {}).get('enlace_csv_documentado'):
        raise IngestaFinancieraError('La correspondencia bancaria cambió desde el plan; requiere nueva revisión.')
    if enlace is not None:
        return {'status': AgentTask.STATUS_RESOLVED, 'output': {
            'accion': 'evidencia_enlazada', 'movimientos_nuevos': 0, 'enlace_csv_documentado': enlace}}
    importacion = confirmar_importacion(preview=preview, user=actor)
    salida = {
        "accion": "importado",
        "importacion_id": importacion.pk,
        "movimientos_nuevos": importacion.movimientos_nuevos,
        "movimientos_duplicados": importacion.movimientos_duplicados,
        "filas_con_error": importacion.filas_con_error,
    }
    return {"status": AgentTask.STATUS_RESOLVED, "output": salida}


def _aplicar_cfdi(*, datos: bytes, fuente: FuenteConfig, actor=None, doc=None) -> dict[str, Any]:
    try:
        parsed = parse_cfdi_xml(datos)
    except SatServiceError as exc:
        raise IngestaFinancieraError(f"XML CFDI inválido o corrupto: {exc}") from exc
    _validar_empresa_cfdi(parsed, fuente)
    cfdi = CfdiDescargado.objects.filter(uuid=parsed.uuid).first()
    if cfdi is None:
        salida = {
            "accion": "pendiente_sat",
            "uuid": parsed.uuid,
            "motivo": "UUID no encontrado en CfdiDescargado; requiere la descarga SAT autorizada antes de enlazar evidencia.",
        }
        return {"status": AgentTask.STATUS_BLOCKED, "output": salida}
    if fuente.reconocer_servicio:
        from reportes.services_cfdi_gastos import ErrorCfdiGasto, reconocer_pasa
        try:
            soporte = doc['soporte_pdf'] if isinstance(doc, dict) else {}
            partes = soporte.get('ruta_relativa', '').split('/')
            if (len(partes) < 2 or partes[0] not in fuente.subdirectorios
                    or any(p in {'', '.', '..'} or '\\' in p for p in partes)
                    or (not fuente.recursivo and len(partes) != 2)
                    or not partes[-1].lower().endswith('.pdf')):
                raise IngestaFinancieraError('Soporte PDF fuera del alcance explícito.')
            raiz_real = _raiz_real(fuente.raiz)
            _subdir_real(raiz_real, fuente.raiz, partes[0])
            pdf = _leer_archivo_seguro(os.path.join(raiz_real, *partes), fuente.max_bytes)
            if hashlib.sha256(pdf).hexdigest() != soporte.get('sha256'):
                raise IngestaFinancieraError('El soporte PDF cambió desde el plan.')
            resultado = reconocer_pasa(usuario=actor, cfdi_id=cfdi.pk, xml=datos, pdf=pdf,
                config=fuente.reconocer_servicio, rfc_empresa=fuente.rfc_empresa)
        except (ErrorCfdiGasto, ValidationError, KeyError) as exc:
            return {'status': AgentTask.STATUS_BLOCKED, 'output': {
                'accion': 'reconocimiento_pendiente', 'uuid': parsed.uuid, 'motivo': str(exc)}}
        return {'status': AgentTask.STATUS_RESOLVED, 'output': {
            'accion': 'gasto_reconocido', 'uuid': parsed.uuid, 'cfdi_id': cfdi.pk,
            'pdf_sha256': soporte['sha256'], **resultado}}
    salida = {"accion": "enlazado", "uuid": parsed.uuid, "cfdi_id": cfdi.pk, "tipo_cfdi": cfdi.tipo_cfdi}
    return {"status": AgentTask.STATUS_RESOLVED, "output": salida}


def _aplicar_imss_isn(*, datos: bytes, doc: dict[str, Any]) -> dict[str, Any]:
    from reportes.models import DocumentoCedulaIMSS, ExpedienteISN

    sha = doc["sha256_archivo"]
    documento = DocumentoCedulaIMSS.objects.filter(sha256=sha).first()
    if documento is not None:
        salida = {
            "accion": "candidato_existente",
            "documento_cedula_imss_id": documento.pk,
            "expediente_cedula_imss_id": documento.expediente_id,
        }
        return {"status": AgentTask.STATUS_RESOLVED, "output": salida}
    extra: dict[str, Any] = {}
    if doc["extension"] == "xml":
        try:
            parsed = parse_cfdi_xml(datos)
        except SatServiceError:
            parsed = None
        if parsed is not None:
            expediente = ExpedienteISN.objects.filter(uuid=parsed.uuid).first()
            if expediente is not None:
                salida = {"accion": "candidato_existente", "expediente_isn_id": expediente.pk, "uuid": parsed.uuid}
                return {"status": AgentTask.STATUS_RESOLVED, "output": salida}
            extra["uuid_cfdi"] = parsed.uuid
    salida = {
        "accion": "candidato_pendiente", **extra,
        "motivo": "Sin expediente IMSS/ISN existente; requiere el flujo propio de Reportes, no se materializa aquí.",
    }
    return {"status": AgentTask.STATUS_BLOCKED, "output": salida}


def _texto_breve(datos: bytes, extension: str) -> str:
    if extension == "pdf":
        try:
            import pdfplumber
            from io import BytesIO

            with pdfplumber.open(BytesIO(datos)) as pdf:
                if not pdf.pages:
                    return ""
                if len(pdf.pages) != 1:
                    return ""
                return pdf.pages[0].extract_text(x_tolerance=1) or ""
        except Exception:
            return ""
    if extension in {"csv", "txt"}:
        try:
            return datos.decode("utf-8") if len(datos) <= 2500 else ""
        except UnicodeDecodeError:
            return ""
    return ""


def _contiene_dato_sensible(texto: str) -> bool:
    return bool(_DATO_SENSIBLE_RE.search(texto))


def _aplicar_otro(*, fuente: FuenteConfig, datos: bytes, doc: dict[str, Any]) -> dict[str, Any]:
    salida: dict[str, Any] = {"accion": "registrado", "tamano": len(datos)}
    if fuente.ia_extraccion:
        texto = _texto_breve(datos, doc["extension"])
        if texto and len(texto.encode("utf-8")) <= 2500 and not _contiene_dato_sensible(texto):
            try:
                recibo = local_router.submit(
                    agent=AGENT_CODE, kind="extract",
                    data={"text": texto, "fields": list(fuente.ia_extraccion)},
                    request_id=str(uuid5(_NAMESPACE_IA, doc["huella"])),
                )
                salida["ia_extraccion"] = {"task_id": recibo["id"], "status": recibo["status"]}
            except ValueError as exc:
                salida["ia_extraccion_error"] = str(exc)
        else:
            salida["ia_extraccion_omitida"] = "sin_texto_o_dato_sensible_detectado"
    # Siempre queda pendiente de revisión humana: la IA (si se usó) es una
    # propuesta, no una aprobación, y no hay contrato determinista para
    # "otro candidato".
    return {"status": AgentTask.STATUS_BLOCKED, "output": salida}


def _ejecutar_regla(*, actor, fuente: FuenteConfig, datos: bytes, doc: dict[str, Any]) -> dict[str, Any]:
    if fuente.tipo_documento == TIPO_ESTADO_CUENTA:
        return _aplicar_estado_cuenta(actor=actor, fuente=fuente, datos=datos, doc=doc)
    if fuente.tipo_documento == TIPO_CFDI:
        return _aplicar_cfdi(datos=datos, fuente=fuente, actor=actor, doc=doc)
    if fuente.tipo_documento == TIPO_IMSS_ISN:
        return _aplicar_imss_isn(datos=datos, doc=doc)
    return _aplicar_otro(fuente=fuente, datos=datos, doc=doc)


@transaction.atomic
def _procesar_nuevo_o_revision(*, actor, agente: AgentDefinition, empresa: str, fuente: FuenteConfig,
                                 doc: dict[str, Any]) -> dict[str, Any]:
    run_key = f"{TASK_TYPE}:{doc['huella']}"
    datos = _leer_archivo_seguro(doc["ruta_absoluta"], fuente.max_bytes)
    sha_actual = hashlib.sha256(datos).hexdigest()
    if sha_actual != doc["sha256_archivo"]:
        raise IngestaFinancieraError(f"El archivo cambió entre el plan y la aplicación: {doc['ruta_relativa']}")
    try:
        with transaction.atomic():
            run = OrchestrationRun.objects.create(
            run_key=run_key,
            trigger_source="ingesta_financiera_nas",
            status=OrchestrationRun.STATUS_RUNNING,
            context_json={
                "empresa": empresa, "fuente_clave": fuente.clave, "ruta_relativa": doc["ruta_relativa"],
                "sha256_archivo": sha_actual, "tipo_documento": fuente.tipo_documento, "version_lector": LECTOR_VERSION,
            },
            created_by=actor if getattr(actor, "is_authenticated", False) else None,
        )
    except IntegrityError:
        # Otra corrida ya reclamó esta huella; se devuelve el recibo existente,
        # sin reintentos ni escritura adicional (replay exacto).
        existente = OrchestrationRun.objects.get(run_key=run_key)
        tarea = existente.tasks.filter(task_type=TASK_TYPE).first()
        return {**doc, "accion": "repetido_concurrente", "run_id": existente.pk, "task_id": tarea.pk if tarea else None}
    tarea = AgentTask.objects.create(
        run=run, agent=agente, task_type=TASK_TYPE,
        title=f"Ingesta NAS · {fuente.clave} · {doc['ruta_relativa']}"[:200],
        status=AgentTask.STATUS_RUNNING,
        input_payload={
            "empresa": empresa, "fuente_clave": fuente.clave, "ruta_relativa": doc["ruta_relativa"],
            "tipo_documento": fuente.tipo_documento, "sha256_archivo": sha_actual, "tamano": doc["tamano"],
            "huella": doc["huella"], "version_lector": LECTOR_VERSION, "revision_de": doc.get("revision_de"),
            **({'reconocer_servicio': fuente.reconocer_servicio, 'soporte_pdf': doc['soporte_pdf']}
               if fuente.reconocer_servicio else {}),
        },
    )
    try:
        resultado = _ejecutar_regla(actor=actor, fuente=fuente, datos=datos, doc=doc)
    except IngestaFinancieraError as exc:
        salida = {"accion": "rechazado", "motivo": str(exc)}
        tarea.status = AgentTask.STATUS_CANCELLED
        tarea.output_payload = salida
        tarea.save(update_fields=["status", "output_payload", "updated_at"])
        run.status = OrchestrationRun.STATUS_FAILED
        run.finished_at = timezone.now()
        run.result_summary_json = salida
        run.save(update_fields=["status", "finished_at", "result_summary_json"])
        return {**doc, **salida, "run_id": run.pk, "task_id": tarea.pk}
    tarea.status = resultado["status"]
    tarea.output_payload = resultado["output"]
    tarea.save(update_fields=["status", "output_payload", "updated_at"])
    run.status = (OrchestrationRun.STATUS_SUCCESS if resultado["status"] == AgentTask.STATUS_RESOLVED
                  else OrchestrationRun.STATUS_PARTIAL)
    run.finished_at = timezone.now()
    run.result_summary_json = resultado["output"]
    run.save(update_fields=["status", "finished_at", "result_summary_json"])
    return {**doc, **resultado["output"], "run_id": run.pk, "task_id": tarea.pk}


@transaction.atomic
def _revalidar_evidencia(*, tarea_id, empresa, fuente, doc, actor=None):
    tarea = AgentTask.objects.select_for_update().select_related('run').get(pk=tarea_id)
    identidad = {'empresa': empresa, 'huella': doc['huella'],
        'sha256_archivo': doc['sha256_archivo'], 'tipo_documento': fuente.tipo_documento}
    if (tarea.task_type != TASK_TYPE or tarea.run.run_key != f"{TASK_TYPE}:{doc['huella']}"
            or any(tarea.input_payload.get(k) != v for k, v in identidad.items())):
        raise IngestaFinancieraError('La identidad del recibo difiere; no se revalidó otra evidencia.')
    if fuente.reconocer_servicio and (tarea.input_payload.get('reconocer_servicio') != fuente.reconocer_servicio
                                     or tarea.input_payload.get('soporte_pdf') != doc.get('soporte_pdf')):
        raise IngestaFinancieraError('La clasificación o el soporte del reconocimiento difieren del recibo.')
    if tarea.status != AgentTask.STATUS_BLOCKED and not fuente.reconocer_servicio:
        return None
    datos = _leer_archivo_seguro(doc['ruta_absoluta'], fuente.max_bytes)
    if hashlib.sha256(datos).hexdigest() != doc['sha256_archivo']:
        raise IngestaFinancieraError('La evidencia cambió desde el plan; no se revalidó el recibo.')
    if fuente.tipo_documento == TIPO_CFDI:
        resultado = _aplicar_cfdi(datos=datos, fuente=fuente, actor=actor, doc=doc)
    else:
        resultado = _aplicar_imss_isn(datos=datos, doc=doc)
    # Revalidar también los servicios resueltos permite detectar cancelaciones posteriores.
    if resultado['status'] != AgentTask.STATUS_RESOLVED and not fuente.reconocer_servicio:
        return None
    salida = {**resultado['output'], 'pendiente_anterior': tarea.output_payload.get('accion')}
    tarea.status = resultado['status']
    tarea.output_payload = salida
    tarea.save(update_fields=['status', 'output_payload', 'updated_at'])
    tarea.run.status = (OrchestrationRun.STATUS_SUCCESS if resultado['status'] == AgentTask.STATUS_RESOLVED
                        else OrchestrationRun.STATUS_PARTIAL)
    tarea.run.finished_at = timezone.now()
    tarea.run.result_summary_json = salida
    tarea.run.save(update_fields=['status', 'finished_at', 'result_summary_json'])
    return {**doc, **salida, 'run_id': tarea.run_id, 'task_id': tarea.pk}


def _aplicar_documento(*, actor, agente: AgentDefinition, empresa: str, fuente: FuenteConfig,
                        doc: dict[str, Any]) -> dict[str, Any]:
    if doc["estado"] == "rechazado":
        return {**doc, "accion": "rechazado"}
    if doc["estado"] == "duplicado":
        if fuente.tipo_documento in (TIPO_CFDI, TIPO_IMSS_ISN):
            revalidado = _revalidar_evidencia(tarea_id=doc['tarea_previa_id'], empresa=empresa, fuente=fuente, doc=doc, actor=actor)
            if revalidado is not None:
                return revalidado
        tarea = AgentTask.objects.filter(pk=doc["tarea_previa_id"]).first()
        return {
            **doc, "accion": "repetido",
            "run_id": tarea.run_id if tarea else None,
            "task_id": tarea.pk if tarea else None,
            "estado_tarea_previa": tarea.status if tarea else None,
        }
    return _procesar_nuevo_o_revision(actor=actor, agente=agente, empresa=empresa, fuente=fuente, doc=doc)


def aplicar(*, actor, config: Any, plan_digest: str) -> dict[str, Any]:
    """Re-valida permisos/config/plan (TOCTOU) y aplica documento por documento.

    Cada documento se procesa en su propia transacción: el fallo de uno no
    deshace lo ya confirmado de los anteriores ni bloquea los siguientes, y
    nunca deja una importación bancaria a medio escribir.
    """
    _validar_permisos(actor)
    if not isinstance(plan_digest, str) or not plan_digest:
        raise IngestaFinancieraError("Se requiere el digest exacto del plan revisado.")
    validado = _validar_config(config)
    plan = planificar(config)
    if plan["plan_digest"] != plan_digest:
        raise IngestaFinancieraError(
            "El plan cambió desde la revisión (archivos, cuentas o configuración); "
            "genera y revisa un plan nuevo antes de aplicar."
        )
    fuentes_por_clave = {f.clave: f for f in validado["fuentes"]}
    agente = _agente_lector()
    documentos = []
    for doc in plan["documentos"]:
        fuente = fuentes_por_clave[doc["fuente_clave"]]
        try:
            documentos.append(_aplicar_documento(actor=actor, agente=agente, empresa=plan["empresa"], fuente=fuente, doc=doc))
        except IngestaFinancieraError as exc:
            documentos.append({**doc, "accion": "fallido", "motivo": str(exc)})
        except Exception as exc:  # noqa: BLE001 - frontera explícita de fallo parcial por documento.
            # Nunca se oculta: se registra el tipo y mensaje de la excepción
            # inesperada y se continúa con el resto del lote, sin dejar
            # commit parcial de este documento (la transacción propia ya se
            # revirtió al salir de _procesar_nuevo_o_revision).
            documentos.append({**doc, "accion": "fallido", "motivo": f"{type(exc).__name__}: {exc}"})
    return {
        "empresa": plan["empresa"],
        "documentos": documentos,
        "faltantes": plan["faltantes"],
        "resumen": _resumen(documentos),
        "plan_digest": plan_digest,
    }
