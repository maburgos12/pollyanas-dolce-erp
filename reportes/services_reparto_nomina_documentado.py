"""Reparto histórico documentado de nómina/RCV entre sucursales (DG).

Sólo lectura: no crea ni modifica NominaLinea, Sucursal ni movimientos. Lee
evidencia ya capturada en ``NominaImportacion`` (ESTATUS_SOPORTE) respaldada
por un ``AuditLog`` de acción DOCUMENT, y únicamente aplica el reparto cuando
la evidencia es íntegra, única y cubre exactamente la nómina del mes de esa
persona. Evidencia inválida, duplicada o alterada no asigna nada; el llamador
conserva su pendiente existente.
"""
import hashlib
import json
from collections import defaultdict
from decimal import Decimal, InvalidOperation

from core.models import AuditLog, Sucursal
from rrhh.models import NominaImportacion, NominaLinea, NominaPeriodo

from .services_costeo_logistica import repartir_centavos
from .services_personal_registrado import COLUMNAS_RCV, destino_personal

ZERO = Decimal("0")


def firma_linea_reparto(linea) -> str:
    """Firma reproducible de una NominaLinea para verificar evidencia histórica."""
    conceptos = sorted(
        (c.pk, c.tipo, c.codigo_concepto, str(c.importe)) for c in linea.conceptos.all()
    )
    lista = [
        linea.pk, linea.periodo_id, linea.empleado_id,
        linea.periodo.fecha_inicio.isoformat(), linea.periodo.fecha_fin.isoformat(),
        linea.periodo.estatus, linea.sucursal_snapshot_id, linea.departamento_snapshot,
        linea.puesto_operativo_snapshot, linea.nivel_organizacional_snapshot,
        linea.snapshot_origen, str(linea.total_percepciones), str(linea.neto_calculado),
        conceptos,
    ]
    return hashlib.sha256(
        json.dumps(lista, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _rcv_del_mes(lineas_mes, prefijo):
    """RCV mensual agregado del empleado: las 3 obligaciones canónicas deben
    aparecer exactamente una vez en todo el mes (en cualquiera de sus líneas),
    sin el resto de las cargas mensuales ni duplicados."""
    columnas = []
    for linea in lineas_mes:
        columnas += [
            c.codigo_concepto[len(prefijo):]
            for c in linea.conceptos.all()
            if c.tipo == "OBLIGACION" and c.codigo_concepto.startswith(prefijo)
        ]
    if len(columnas) != len(COLUMNAS_RCV) or set(columnas) != COLUMNAS_RCV:
        return False, ZERO
    monto = sum(
        (c.importe for linea in lineas_mes for c in linea.conceptos.all()
         if c.tipo == "OBLIGACION" and c.codigo_concepto.startswith(prefijo)
         and c.codigo_concepto[len(prefijo):] in COLUMNAS_RCV),
        ZERO,
    )
    return True, monto


def _linea_valida_para_reparto(linea, lineas_dict):
    firma_esperada = lineas_dict.get(str(linea.pk))
    if firma_esperada is None or firma_esperada != firma_linea_reparto(linea):
        return False
    if linea.snapshot_origen != NominaLinea.SNAPSHOT_HISTORICA or linea.sucursal_snapshot_id is not None:
        return False
    if (linea.departamento_snapshot or "").upper() != "VENTAS":
        return False
    return destino_personal(linea) == "tienda"


def _porcentajes_validos(sucursales_dict, sucursales_existentes):
    try:
        porcentajes = {int(pk): Decimal(str(valor)) for pk, valor in sucursales_dict.items()}
    except (TypeError, ValueError, InvalidOperation):
        return None
    if len(porcentajes) != 2 or set(sucursales_dict) != {str(pk) for pk in porcentajes}:
        return None
    if any(not v.is_finite() or v <= 0 for v in porcentajes.values()):
        return None
    if sum(porcentajes.values(), ZERO) != Decimal("1"):
        return None
    if not set(porcentajes).issubset(sucursales_existentes):
        return None
    return porcentajes


def _entrada_valida(datos, mes_str, lineas_por_empleado, sucursales_existentes):
    if not isinstance(datos, dict) or datos.get("version") != 1 or datos.get("periodo") != mes_str:
        return None
    empleado_id = datos.get("empleado_id")
    if type(empleado_id) is not int:
        return None
    lineas_mes = lineas_por_empleado.get(empleado_id)
    if not lineas_mes:
        return None
    lineas_dict, sucursales_dict = datos.get("lineas"), datos.get("sucursales")
    if not isinstance(lineas_dict, dict) or not isinstance(sucursales_dict, dict):
        return None
    autorizacion = datos.get("autorizacion")
    if (not isinstance(autorizacion, dict)
            or autorizacion.get("source") != "mcp__codex_app__read_thread"
            or not all(isinstance(autorizacion.get(k), str) and autorizacion[k].strip()
                       for k in ("thread_id", "turn_id", "message_id", "answer", "scope"))):
        return None
    if set(lineas_dict) != {str(linea.pk) for linea in lineas_mes}:
        return None  # No es exactamente toda la nómina de esa persona del mes.

    if not all(_linea_valida_para_reparto(linea, lineas_dict) for linea in lineas_mes):
        return None

    prefijo = f"M{mes_str.replace('-', '')}:"
    rcv_completo, monto_rcv = _rcv_del_mes(lineas_mes, prefijo)
    if not rcv_completo:
        return None

    porcentajes = _porcentajes_validos(sucursales_dict, sucursales_existentes)
    if porcentajes is None:
        return None
    return empleado_id, lineas_mes, porcentajes, monto_rcv


def leer_repartos_nomina_documentados(periodo, nominas) -> dict:
    """Percepciones y RCV autorizados por reparto histórico documentado del mes.

    ``nominas`` es la lista ya precargada (con conceptos) de NominaLinea del
    mes; no se ejecuta SQL adicional por línea o AuditLog individual.
    """
    periodo = periodo.replace(day=1)
    mes_str = f"{periodo:%Y-%m}"
    resultado = {"percepciones": {}, "rcv": {}, "soportes": {}, "porcentajes": {}}

    lineas_por_empleado = defaultdict(list)
    for linea in nominas:
        lineas_por_empleado[linea.empleado_id].append(linea)

    importaciones = list(
        NominaImportacion.objects.filter(
            estatus=NominaImportacion.ESTATUS_SOPORTE,
            resumen__has_key="repartos_historicos_sucursal",
            periodo__fecha_fin__year=periodo.year,
            periodo__fecha_fin__month=periodo.month,
            periodo__estatus__in=(NominaPeriodo.ESTATUS_CERRADA, NominaPeriodo.ESTATUS_PAGADA),
        )
    )
    candidatos = []
    for importacion in importaciones:
        if importacion.archivo_contenido is None:
            continue
        if hashlib.sha256(bytes(importacion.archivo_contenido)).hexdigest() != importacion.archivo_hash:
            continue
        entradas = (importacion.resumen or {}).get("repartos_historicos_sucursal")
        if not isinstance(entradas, list):
            continue
        for entrada in entradas:
            if not isinstance(entrada, dict):
                continue
            audit_id, datos = entrada.get("soporte_audit_id"), entrada.get("datos")
            if type(audit_id) is int and isinstance(datos, dict):
                candidatos.append((importacion, audit_id, datos))
    if not candidatos:
        return resultado

    audits = AuditLog.objects.filter(pk__in={c[1] for c in candidatos}).in_bulk()
    sucursales_existentes = set(Sucursal.objects.values_list("pk", flat=True))

    validos_por_empleado = defaultdict(list)
    for importacion, audit_id, datos in candidatos:
        audit = audits.get(audit_id)
        if audit is None or audit.action != "DOCUMENT" or audit.model != "rrhh.NominaImportacion":
            continue
        if audit.object_id != str(importacion.pk) or audit.user_id is None:
            continue
        payload = audit.payload or {}
        if (not isinstance(payload, dict) or payload.get("reparto") != datos
                or payload.get("source_sha256") != importacion.archivo_hash):
            continue
        entrada = _entrada_valida(datos, mes_str, lineas_por_empleado, sucursales_existentes)
        if entrada is not None:
            validos_por_empleado[entrada[0]].append(entrada)

    for empleado_id, entradas in validos_por_empleado.items():
        if len(entradas) != 1:
            continue  # Evidencia duplicada/contradictoria para la misma persona: no asigna.
        _, lineas_mes, porcentajes, monto_rcv = entradas[0]

        # Cierra los centavos sobre el costo mensual; la diferencia acumulada
        # conserva también el total original de cada quincena.
        try:
            cuotas_por_linea = {}
            acumulado = ZERO
            anterior = dict.fromkeys(porcentajes, ZERO)
            for linea in sorted(lineas_mes, key=lambda l: (l.periodo.fecha_fin, l.pk)):
                if linea.total_percepciones < ZERO:
                    raise ValueError("Percepciones negativas en el reparto")
                acumulado += linea.total_percepciones
                actual = repartir_centavos(acumulado, porcentajes)
                cuotas = {sid: actual[sid] - anterior[sid] for sid in porcentajes}
                if any(monto < ZERO for monto in cuotas.values()):
                    raise ValueError("Cuota negativa en el reparto")
                cuotas_por_linea[linea.pk] = cuotas
                anterior = actual
            cuotas_rcv = repartir_centavos(monto_rcv, porcentajes)
        except (ValueError, InvalidOperation):
            continue
        resultado["percepciones"].update(cuotas_por_linea)
        for sid, monto in cuotas_rcv.items():
            resultado["rcv"][sid] = resultado["rcv"].get(sid, ZERO) + monto
        for sid in porcentajes:
            soporte = resultado["soportes"].setdefault(sid, {"lineas": []})
            soporte["lineas"].extend(linea.pk for linea in lineas_mes)
        resultado["porcentajes"][empleado_id] = dict(porcentajes)

    return resultado
