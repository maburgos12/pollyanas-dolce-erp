"""Lectura del costo laboral, sin modificar nóminas ni asignaciones de RRHH.

Las nóminas cerradas o pagadas usan el total oficial de percepciones y la
sucursal conservada al generar la nómina; para líneas legadas sin snapshot,
se conserva el criterio del expediente de RRHH.
"""
from collections import defaultdict
from calendar import monthrange
from datetime import date
from decimal import Decimal, InvalidOperation
import re

from core.models import Sucursal
from rrhh.models import NominaLinea, NominaPeriodo

from .models import ExpedienteCedulaIMSS, LineaPresupuestoMensual
from .services_presupuesto_maestro import normalize_header_text

ZERO = Decimal("0")
REGISTRO_PATRONAL_AUTORIZADO = "E5240157100"


def _normalizar_registro_patronal(valor) -> str:
    return re.sub(r"[^A-Z0-9]", "", str(valor or "").upper())


def _mes_siguiente(periodo: date) -> date:
    if periodo.month == 12:
        return date(periodo.year + 1, 1, 1)
    return periodo.replace(month=periodo.month + 1)


def _expediente_id(metadata) -> int | None:
    if not isinstance(metadata, dict):
        return None
    try:
        return int(metadata.get("expediente_cedula_imss_id"))
    except (TypeError, ValueError):
        return None


def _metadata_cedula_valida(metadata, tipo_esperado: str, *, exigir_registro: bool) -> bool:
    if not isinstance(metadata, dict):
        return False
    cedula = metadata.get("cedula_imss", {})
    documento = metadata.get("cedula_imss_documento", {})
    if not isinstance(cedula, dict) or not isinstance(documento, dict):
        return False
    if exigir_registro and cedula.get("tipo") != tipo_esperado:
        return False
    if cedula.get("tipo") and cedula["tipo"] != tipo_esperado:
        return False
    registros = {
        _normalizar_registro_patronal(registro)
        for registro in (
            cedula.get("registro_patronal"),
            documento.get("registro_patronal"),
        )
        if registro
    }
    if exigir_registro and not registros:
        return False
    return not registros or registros == {REGISTRO_PATRONAL_AUTORIZADO}


def _expediente_certifica_linea(expediente, *, tipo_esperado: str, periodo: date) -> bool:
    if expediente is None:
        return False
    if expediente.tipo != tipo_esperado:
        return False
    if _normalizar_registro_patronal(expediente.registro_patronal) != REGISTRO_PATRONAL_AUTORIZADO:
        return False
    if tipo_esperado == ExpedienteCedulaIMSS.TIPO_MENSUAL:
        return expediente.periodo == periodo
    return expediente.periodo in {periodo, _mes_siguiente(periodo)}


def _fila(periodo, *, origen, registro_id, sucursal_id, familia, concepto, monto=ZERO,
          estado="PENDIENTE", detalle="", soporte=""):
    return {
        "origen": origen, "registro_id": registro_id,
        "clave": f"{origen}:{registro_id}:{sucursal_id}:{familia}",
        "sucursal_id": sucursal_id, "area": "gastos-venta", "familia": familia,
        "concepto": concepto, "monto_original": monto, "monto_mensual": monto,
        "cobertura_inicio": periodo, "cobertura_fin": periodo,
        "regla_id": None, "porcentaje": None, "soporte": soporte,
        "estado": estado, "detalle": detalle,
    }


def hay_control_rcv(periodo: date) -> bool:
    """No mezclar la nómina mensual con un control RCV de cualquier área.

    Un presupuesto sin real no es un control: ``sin_datos_fuente`` solo indica
    ausencia. Un importe, una fuente intentada o un expediente sí conservan
    prioridad/conflicto, incluso cuando su asignación no es válida.
    """
    for linea in LineaPresupuestoMensual.objects.filter(
        periodo=periodo, version=LineaPresupuestoMensual.VERSION_ORIGINAL,
        rubro__activo=True,
    ).select_related("rubro"):
        if normalize_header_text(linea.rubro.concepto) not in {"infonavit", "infonavit rcv"}:
            continue
        meta = linea.metadata or {}
        if not isinstance(meta, dict):
            return True
        if (linea.monto_real is not None or (linea.fuente_real or "").strip()
                or meta.get("expediente_cedula_imss_id") is not None
                or meta.get("cedula_imss") or meta.get("cedula_imss_documento")
                or meta.get("soporte")):
            return True
    return any(_normalizar_registro_patronal(registro) == REGISTRO_PATRONAL_AUTORIZADO
               for registro in ExpedienteCedulaIMSS.objects.filter(
                   tipo=ExpedienteCedulaIMSS.TIPO_BIMESTRAL,
                   estado=ExpedienteCedulaIMSS.ESTADO_APLICADO,
                   periodo__in=(periodo, _mes_siguiente(periodo)),
               ).values_list("registro_patronal", flat=True))


def leer_personal_mensual(periodo: date) -> dict:
    """Importes agregados por sucursal; no devuelve nombres o salarios individuales."""
    periodo = periodo.replace(day=1)
    filas, pendientes = [], []
    importes = defaultdict(lambda: ZERO)
    periodos = defaultdict(set)
    discrepancias = defaultdict(set)
    nominas = list(
        NominaLinea.objects.filter(
            periodo__fecha_fin__year=periodo.year, periodo__fecha_fin__month=periodo.month,
            periodo__estatus__in=(NominaPeriodo.ESTATUS_CERRADA, NominaPeriodo.ESTATUS_PAGADA),
        ).select_related("empleado", "periodo").prefetch_related("conceptos")
    )
    from .services_reparto_nomina_documentado import leer_repartos_nomina_documentados
    repartos = leer_repartos_nomina_documentados(periodo, nominas)
    sucursales_repartidas = set()
    rrhh_total = sum((n.total_percepciones for n in nominas
                     if (n.departamento_snapshot or n.empleado.departamento) == 'RRHH'), ZERO)
    rrhh_central = ZERO
    for central in LineaPresupuestoMensual.objects.filter(
        periodo=periodo, version='ORIGINAL', rubro__activo=True,
        rubro__area__codigo='administracion', fuente_real__startswith='AUTO:NOMINA',
        monto_real__isnull=False,
    ):
        meta = central.metadata or {}
        partes = meta.get('real_breakdown', [])
        if meta.get('sin_datos_fuente') or not isinstance(partes, list):
            continue
        try:
            montos = [Decimal(str(p['monto'])) for p in partes]
            if any(not m.is_finite() for m in montos) or sum(montos, ZERO) != central.monto_real:
                continue
            rrhh_central += sum((m for p, m in zip(partes, montos)
                if p.get('tipo_fuente') == 'NOMINA' and (p.get('filtros') or {}).get('departamento') == 'RRHH'), ZERO)
        except (KeyError, TypeError, ValueError, InvalidOperation):
            continue
    for linea in nominas:
        # Producción ya pertenece al costo de fabricación, no a ventas.
        historica = linea.snapshot_origen == NominaLinea.SNAPSHOT_HISTORICA
        departamento = (linea.departamento_snapshot if historica else
            linea.departamento_snapshot or linea.empleado.departamento or "").upper()
        if departamento in {"PRODUCCION", "LOGISTICA", "ADMINISTRACION"}:
            continue
        if departamento == 'RRHH' and rrhh_total > ZERO and rrhh_central == rrhh_total:
            from .services_personal_registrado import destino_personal
            if destino_personal(linea) == 'administracion':
                continue
        sucursal_id = linea.sucursal_snapshot_id if historica else (
            linea.sucursal_snapshot_id or linea.empleado.sucursal_ref_id)
        if historica and sucursal_id is None and departamento == "VENTAS":
            cuotas_reparto = repartos["percepciones"].get(linea.pk)
            if cuotas_reparto:
                # Reparto histórico documentado y autorizado (DG): conserva el
                # contexto de ambas quincenas, sin crear otra línea de nómina.
                perc = [c.importe for c in linea.conceptos.all() if c.tipo == "PERCEPCION"]
                tiene_discrepancia = bool(perc and sum(perc, ZERO) != linea.total_percepciones)
                for sid_reparto, monto in cuotas_reparto.items():
                    importes[sid_reparto] += monto
                    periodos[sid_reparto].add(linea.periodo_id)
                    if tiene_discrepancia:
                        discrepancias[sid_reparto].add(linea.periodo_id)
                    sucursales_repartidas.add(sid_reparto)
                continue
        if departamento != "VENTAS" or sucursal_id is None:
            pendientes.append(_fila(
                periodo, origen="NOMINA", registro_id=linea.periodo_id,
                sucursal_id=None, familia="nomina", concepto="Asignación de nómina",
                detalle="Nómina ERP con personal sin departamento de ventas o sucursal inequívocos; revisar en RRHH.",
            ))
            continue
        # total_percepciones ya incluye sueldo, bonos y prestaciones. El importador
        # lista_raya conserva el total oficial y almacena sus conceptos aparte.
        importes[sucursal_id] += linea.total_percepciones
        periodos[sucursal_id].add(linea.periodo_id)
        percepciones = [c.importe for c in linea.conceptos.all() if c.tipo == "PERCEPCION"]
        if percepciones and sum(percepciones, ZERO) != linea.total_percepciones:
            discrepancias[sucursal_id].add(linea.periodo_id)
    for sucursal_id, monto in sorted(importes.items()):
        ids = sorted(periodos[sucursal_id])
        tiene_discrepancia = bool(discrepancias[sucursal_id])
        fila = _fila(
            periodo, origen="NOMINA", registro_id=ids[0], sucursal_id=sucursal_id,
            familia="nomina", concepto="Nómina ERP · percepciones completas", monto=monto,
            estado="COMPLETO", detalle=(
                "Se usa el total oficial de percepciones de la nómina cerrada o pagada y la "
                "sucursal asignada en RRHH. Incluye sueldo, bonos y prestaciones una sola vez, "
                "antes de descuentos."
                + (" El desglose de conceptos no cuadra con el total oficial; se conserva el total "
                   "de la línea sin sumar los conceptos." if tiene_discrepancia else "")
                + (" Incluye un reparto histórico de nómina documentado y autorizado (AuditLog) "
                   "entre sucursales para un registro sin adscripción única." if sucursal_id in
                   sucursales_repartidas else "")
            ),
        )
        fila["periodos_nomina"] = ids
        filas.append(fila)

    cargas_encontradas = defaultdict(set)
    # Un intento oficial/manual de RCV con datos (aunque inválido o contradictorio)
    # bloquea el respaldo de nómina para esa sucursal; no se mezclan ambas fuentes.
    intentos_rcv = defaultdict(set)
    # Renglón ORIGINAL vacío (sin importe ni fuente intentada): candidato a que el
    # respaldo de nómina sustituya el aviso, sin ocultar conflictos reales.
    ausencias_rcv = defaultdict(list)
    # El flujo SIPARE ya mensualiza IMSS/RCV. Se lee su resultado ORIGINAL,
    # igual que el consolidado de Reportes; no se vuelve a dividir el bimestre.
    cargas = list(LineaPresupuestoMensual.objects.filter(
        periodo=periodo, version=LineaPresupuestoMensual.VERSION_ORIGINAL,
        rubro__activo=True, rubro__area__codigo="gastos-venta",
    ).select_related("rubro", "rubro__sucursal"))
    expedientes_enlazados = {
        expediente_id
        for linea in cargas
        if (expediente_id := _expediente_id(linea.metadata)) is not None
    }
    expedientes_aplicados = (
        ExpedienteCedulaIMSS.objects.filter(
            pk__in=expedientes_enlazados,
            estado=ExpedienteCedulaIMSS.ESTADO_APLICADO,
        ).in_bulk()
    )
    for linea in cargas:
        concepto = normalize_header_text(linea.rubro.concepto)
        tipo = "IMSS" if concepto == "imss" else "RCV" if concepto in {"infonavit", "infonavit rcv"} else None
        if tipo is None:
            continue
        sid = linea.rubro.sucursal_id
        meta = linea.metadata or {}
        expediente_id = _expediente_id(meta)
        tipo_esperado = (
            ExpedienteCedulaIMSS.TIPO_MENSUAL
            if tipo == "IMSS"
            else ExpedienteCedulaIMSS.TIPO_BIMESTRAL
        )
        expediente_valido = (
            _expediente_certifica_linea(
                expedientes_aplicados.get(expediente_id),
                tipo_esperado=tipo_esperado,
                periodo=periodo,
            )
            and _metadata_cedula_valida(meta, tipo_esperado, exigir_registro=False)
        )
        legado_verificado = _metadata_cedula_valida(
            meta, tipo_esperado, exigir_registro=True,
        )
        trazable = (
            linea.fuente_real == "AUTO:SIPARE"
            and (
                expediente_valido
                or (expediente_id is None and legado_verificado)
            )
        ) or linea.fuente_real.startswith("MANUAL:")
        if sid is None or linea.monto_real is None or not trazable or meta.get("sin_datos_fuente"):
            fila_pendiente = _fila(
                periodo, origen="PRESUPUESTO", registro_id=linea.pk, sucursal_id=sid,
                familia="cargas_patronales", concepto=linea.rubro.concepto,
                detalle=f"{tipo}: falta importe patronal vigente, soporte o asignación de sucursal.",
            )
            # Sólo el presupuesto sin real, fuente ni soporte es ausencia. Un
            # control intentado conserva su advertencia aunque sea inválido.
            es_intento = (
                linea.monto_real is not None or bool((linea.fuente_real or "").strip())
                or bool(meta.get("cedula_imss")) or bool(meta.get("cedula_imss_documento"))
                or expediente_id is not None or bool(meta.get("soporte"))
            )
            if tipo == "RCV" and sid is not None and not es_intento:
                # Renglón ORIGINAL en blanco: no es un intento de control oficial,
                # sólo se decide si se suprime una vez que se sepa si hay respaldo.
                ausencias_rcv[sid].append(fila_pendiente)
            else:
                pendientes.append(fila_pendiente)
                if tipo == "RCV" and sid is not None and es_intento:
                    intentos_rcv[sid].add("RCV")
            continue
        if tipo in cargas_encontradas[sid]:
            pendientes.append(_fila(
                periodo, origen="PRESUPUESTO", registro_id=linea.pk, sucursal_id=sid,
                familia="cargas_patronales", concepto=linea.rubro.concepto,
                detalle=f"Más de un rubro {tipo} en la sucursal; conciliar antes de sumar.",
            ))
            continue
        cargas_encontradas[sid].add(tipo)
        es_sipare = linea.fuente_real == "AUTO:SIPARE"
        filas.append(_fila(
            periodo, origen=linea.fuente_real, registro_id=linea.pk, sucursal_id=sid,
            familia="cargas_patronales", concepto=f"{tipo} · parte patronal mensual",
            monto=linea.monto_real, soporte=meta.get("soporte", ""),
            estado="COMPLETO" if es_sipare else "PARCIAL", detalle=(
                "Importe mensual ya distribuido por Reportes; no incluye retenciones al trabajador."
                if es_sipare else "Captura manual: falta comprobar que corresponde exclusivamente a la parte patronal."
            ),
        ))
    from core.branch_catalog import canonical_point_network_branch_qs
    from .services_personal_registrado import leer_personal_registrado
    fin = date(periodo.year, periodo.month, monthrange(periodo.year, periodo.month)[1])
    comerciales = set(canonical_point_network_branch_qs(fin).values_list("id", flat=True))
    # RCV de respaldo sólo cuando falta control oficial SUA/SIPARE para esa sucursal;
    # una sola lectura (no por sucursal) para no requery. No certifica pago ni expediente fiscal.
    registrado = leer_personal_registrado(periodo, _mes_siguiente(periodo)).get(periodo) or {}
    rcv_por_sucursal = {b["sucursal_id"]: b for b in registrado.get("sucursales_ventas", [])}
    reparto_rcv = repartos["rcv"]
    if reparto_rcv and registrado.get("mes_cubierto") and not registrado.get("errores_cargas"):
        for sid, monto in reparto_rcv.items():
            branch_rcv = rcv_por_sucursal.get(sid)
            if branch_rcv is None:
                # Sin otros trabajadores de tienda en esta sucursal: el reparto
                # por sí solo acredita sus tres conceptos canónicos.
                rcv_por_sucursal[sid] = {"sucursal_id": sid, "rcv_nomina": monto, "rcv_cubierto": True}
            else:
                branch_rcv["rcv_nomina"] = branch_rcv["rcv_nomina"] + monto

    control_rcv = hay_control_rcv(periodo)

    def _rcv_respaldo_valido(sid):
        branch_rcv = rcv_por_sucursal.get(sid)
        return (not control_rcv and sid not in intentos_rcv and "RCV" not in cargas_encontradas[sid]
                and branch_rcv and branch_rcv["rcv_cubierto"])

    for sid, filas_pendientes_vacias in ausencias_rcv.items():
        if not _rcv_respaldo_valido(sid):
            pendientes.extend(filas_pendientes_vacias)

    activas = Sucursal.objects.filter(activa=True).only("codigo", "activa", "en_preparacion", "fecha_apertura")
    for sucursal in activas:
        sid = sucursal.pk
        # The documented CEDIS location is not a retail payroll obligation.
        # Unknown active locations retain their warnings; actual rows above
        # are never removed, including payroll or SUA assigned to this center.
        if sucursal.codigo == "CEDIS" and sid not in comerciales:
            continue
        abierta = sucursal.esta_operativa(fin)
        if abierta and sid not in importes:
            pendientes.append(_fila(
                periodo, origen="NOMINA", registro_id=None, sucursal_id=sid, familia="nomina",
                concepto="Nómina ERP", detalle="No hay nómina cerrada o pagada de ventas asignada a esta sucursal en el mes.",
            ))
        for tipo in ("IMSS", "RCV"):
            if tipo in cargas_encontradas[sid]:
                continue
            if tipo == "RCV" and _rcv_respaldo_valido(sid):
                branch_rcv = rcv_por_sucursal[sid]
                filas.append(_fila(
                    periodo, origen="NOMINA", registro_id=None, sucursal_id=sid,
                    familia="cargas_patronales", concepto="RCV · registrado en nómina",
                    monto=branch_rcv["rcv_nomina"], estado="COMPLETO", detalle=(
                        "Cesantía/vejez, retiro e Infonavit patronal del mes, completos y sin duplicar en la "
                        "nómina cerrada o pagada de esta sucursal. Se acredita como costo mensual aunque no "
                        "provenga de un control oficial SUA/SIPARE; no es comprobante de pago ni expediente fiscal."
                        + (" Incluye un reparto histórico de RCV documentado y autorizado (AuditLog) para esta "
                           "sucursal." if sid in reparto_rcv else "")
                    ),
                ))
                continue
            if not abierta:
                continue
            pendientes.append(_fila(
                periodo, origen="SIPARE", registro_id=None, sucursal_id=sid,
                familia="cargas_patronales", concepto=f"{tipo} patronal",
                detalle=f"Pendiente {tipo}: falta la cédula o su importe patronal mensual trazable.",
            ))
    return {"filas": filas, "pendientes": pendientes}
