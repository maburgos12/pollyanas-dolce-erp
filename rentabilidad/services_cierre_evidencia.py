"""Acredita evidencia del lector de gastos en el corte formal, sin escribir gastos."""
from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal

from dateutil.relativedelta import relativedelta
from django.db.models import Q

from activos.models import OrdenMantenimiento
from fallas.models import ReporteFalla
from logistica.models import LavadoUnidad, ReparacionUnidad, ReporteUnidad, ServicioRealizadoUnidad, Unidad
from reportes.models import GastoOperativoMensual, GastoRecurrenteVersion, ReglaFuenteRubro
from reportes.services_rentabilidad_gastos import FAMILIA_CONCEPTO, _vigente, leer_gastos_mensuales
from reportes.services_rentabilidad_mensual import REQUERIDAS
from rrhh.models import NominaLinea, NominaPeriodo

_RUBROS_RCV_NOVIEMBRE = {
    745: None, 811: None, 824: 6, 1737: 17, 932: 3, 966: 7,
    1000: 2, 1034: 8, 1069: 1, 1176: None, 1510: 5, 1546: 9,
}


def acreditar_rcv_ya_devengado(periodo, filas, fondos, evidencia):
    """Acredita rubros sin cargo adicional sin activar un segundo control RCV."""
    if periodo != date(2026, 11, 1) or not evidencia:
        return
    por_sucursal = evidencia["por_sucursal"]
    usos = Counter(f["rubro_id"] for f in filas)
    for fila in filas:
        rubro, sucursal = fila["rubro_id"], fila["sucursal_id"]
        if (rubro not in _RUBROS_RCV_NOVIEMBRE or sucursal != _RUBROS_RCV_NOVIEMBRE[rubro]
                or usos[rubro] != 1 or fila["concepto"] not in ("Infonavit", "Infonavit-RCV")
                or fila["estado_real"] != "SIN_FUENTE" or fila["real_observado"] is not None
                or fila["real_documentado"] is not None or fila["fuente_real"]
                or any(regla["modo"] != ReglaFuenteRubro.MODO_CANONICA or regla["clave_fuente"]
                       for regla in fila["reglas"])
                or fila["enlaces_reales"] or fila["pendientes_fuentes"]):
            continue
        if sucursal is None and evidencia["remanente_empresa"] <= 0:
            continue
        if sucursal is not None and por_sucursal.get(sucursal, Decimal("0")) <= 0:
            continue
        fila["estado_real"] = "INCLUIDO_EN_REAL"
        fila["evidencia_integral"] = {
            "tipo": "RCV_DEVENGADO_YA_RECONOCIDO", "referencia": evidencia["referencia"],
            "detalle": "Devengo mensual reconocido en nómina ERP. El pago bimestral corresponde al corte de diciembre.",
        }
        # La evidencia libera un pendiente sin crear otro importe documentado en el fondo.
        fondos[fila["clave"]]["reales_pendientes"] -= 1


def distinguir_previsiones_sin_cargo(filas, fondos):
    candidatas = [
        f for f in filas
        if f['clave'] in ('gastos-venta', 'administracion', 'produccion', 'logistica')
        and f['estado_real'] == 'SIN_FUENTE'
        and f['real_observado'] is None and f['real_documentado'] is None
        and not f['fuente_real'] and not f['enlaces_reales'] and not f['pendientes_fuentes']
        and not f.get('evidencia_integral')
        and FAMILIA_CONCEPTO.get(f['concepto'].strip().lower()) not in REQUERIDAS
    ]
    ids = {r['id'] for f in candidatas for r in f['reglas']}
    reglas = ReglaFuenteRubro.objects.in_bulk(ids) if ids else {}
    for fila in candidatas:
        if any(
            not (regla := reglas.get(r['id']))
            or not regla.activa or regla.rubro_id != fila['rubro_id']
            or regla.tipo_fuente != ReglaFuenteRubro.FUENTE_MANUAL
            or regla.modo_asignacion != 'CANONICA' or regla.clave_fuente
            for r in fila['reglas']
        ):
            continue
        fila['estado_real'] = 'REFERENCIA_PRESUPUESTARIA_SIN_REAL'
        fila['evidencia_integral'] = {'tipo': 'REFERENCIA_SIN_FUENTE_DE_GASTO'}
        fondos[fila['clave']]['reales_pendientes'] -= 1


def acreditar_evidencia_gastos(periodo, filas, fondos):
    elegibles = [fila for fila in filas if fila['area'] == 'gastos-venta'
                 and fila['estado_real'] == 'SIN_DATOS_FUENTE' and fila['real_observado'] is None
                 and fila['sucursal_id'] is not None and len(fila['reglas']) == 1]
    sin_cargo = [
        fila for fila in filas
        if fila['area'] == 'gastos-venta' and fila['sucursal_id'] is not None
        and fila['estado_real'] in ('SIN_DATOS_FUENTE', 'SIN_FUENTE')
        and fila['real_observado'] is None and fila['real_documentado'] is None
        and not fila.get('fuente_real') and not fila.get('enlaces_reales')
        and not fila.get('pendientes_fuentes') and len(fila['reglas']) <= 1
    ]
    if not (elegibles or sin_cargo):
        return
    ids_reglas = {r['id'] for fila in elegibles + sin_cargo for r in fila['reglas']}
    reglas = ReglaFuenteRubro.objects.in_bulk(ids_reglas) if ids_reglas else {}
    datos = leer_gastos_mensuales(periodo)

    rentas = [g for g in datos['filas'] if g['familia'] == 'renta' and g['estado'] == 'COMPLETO'
              and g['origen'] == 'GASTO_OPERATIVO' and g['regla_id'] is None
              and g['version_recurrente_id'] and g['referencia_soporte'].startswith('CFDI ')
              and g['cobertura_inicio'] == periodo == g['cobertura_fin']]
    contratos = dict(GastoRecurrenteVersion.objects.filter(pk__in=[g['version_recurrente_id'] for g in rentas])
                     .values_list('pk', 'gasto_recurrente__rubro_id'))
    por_rubro = defaultdict(list)
    for gasto in rentas:
        por_rubro[contratos.get(gasto['version_recurrente_id'])].append(gasto)
    ciclos = defaultdict(list)
    for ciclo in datos.get('ciclos_facturacion', []):
        ciclos[ciclo['regla_id']].append(ciclo)

    candidatos = []
    for fila in elegibles:
        regla = reglas.get(fila['reglas'][0]['id'])
        if (regla is None or not regla.activa or regla.rubro_id != fila['rubro_id']
                or regla.modo_asignacion != 'CANONICA'):
            continue
        if regla.tipo_fuente == 'OBLIGACION_GASTO' and not regla.categoria_gasto_id and not regla.centro_costo_id:
            gastos = por_rubro[fila['rubro_id']]
            if len(gastos) == 1:
                gasto = gastos[0]
                monto = gasto['monto_mensual']
                if (gasto['sucursal_id'] == fila['sucursal_id'] and gasto['area'] == fila['area']
                        and isinstance(monto, Decimal) and monto.is_finite() and monto > 0):
                    candidatos.append((fila, ('gasto', gasto['registro_id']), monto, {
                        'tipo': 'RENTA_RECONOCIDA', 'gasto_id': gasto['registro_id'],
                        'contrato_version_id': gasto['version_recurrente_id'], 'regla_id': regla.pk,
                        'referencia': gasto['referencia_soporte'],
                    }))
        elif regla.tipo_fuente == 'GASTO_OPERATIVO' and len(ciclos[regla.pk]) == 1:
            ciclo = ciclos[regla.pk][0]
            if (ciclo['familia'] == 'electricidad' and ciclo['sucursal_id'] == fila['sucursal_id']
                    and ciclo['area'] == fila['area'] and ciclo['monto_mensual'] is None
                    and ciclo['uuid'] and ciclo['gasto_id'] and ciclo['mes_factura'] < periodo):
                candidatos.append((fila, ('ciclo', regla.pk), None, {
                    'tipo': 'CFE_CICLO_INTERMEDIO', 'anterior': ciclo,
                }))

    usos = Counter(identidad for _, identidad, _, _ in candidatos)
    for fila, identidad, monto, soporte in candidatos:
        if usos[identidad] != 1:
            continue
        fondo = fondos[fila['clave']]
        fondo['reales_pendientes'] -= 1
        fila['evidencia_integral'] = soporte
        if monto is None:
            fila['estado_real'] = 'CICLO_SIN_FACTURA_DEL_MES'
            continue
        fila['estado_real'] = 'REGISTRADO_CON_FUENTE'
        fila['real_documentado'] = monto
        fondo['reales_documentados'] += 1
        fondo['real_documentado'] = (fondo['real_documentado'] or Decimal('0')) + monto
        if fondo['real_erp'] is not None:
            fondo['diferencia_real_erp'] = fondo['real_documentado'] - fondo['real_erp']


    ausencias = defaultdict(list)
    for ausencia in datos.get('ausencias_documentadas', []):
        if ausencia.get('registro_id') and ausencia.get('rubro_id') and ausencia.get('origen') in {
            'CUOTA_SERVICIO_INCLUIDO', 'ALCE_EXCLUSION_DOCUMENTADA', 'ALCE_SIN_CARGO',
        }:
            ausencias[_destino(ausencia)].append(ausencia)
    partidas = Counter(_destino(fila) for fila in filas)
    for fila in sin_cargo:
        destino = _destino(fila)
        coincidencias = ausencias[destino]
        if fila['estado_real'] not in ('SIN_DATOS_FUENTE', 'SIN_FUENTE') or len(coincidencias) != 1:
            continue
        if partidas[destino] != 1 or por_rubro[fila['rubro_id']]:
            continue
        ausencia, = coincidencias
        regla_id = fila['reglas'][0]['id'] if fila['reglas'] else None
        regla = reglas.get(regla_id)
        if regla_id is not None and (not regla or not regla.activa or regla.rubro_id != fila['rubro_id']
                                     or regla.modo_asignacion != 'CANONICA' or ciclos[regla_id]):
            continue
        if ausencia.get('regla_id') not in (None, regla_id):
            continue
        fila['estado_real'] = 'NO_APLICA'
        fila['evidencia_integral'] = {'tipo': ausencia['origen'], **ausencia}
        fondos[fila['clave']]['reales_pendientes'] -= 1


def acreditar_unidades_sin_movimiento(periodo, filas, fondos):
    """Acredita el cero de una unidad identificada después de cotejar su bitácora."""
    candidatas = [
        fila for fila in filas
        if fila["area"] == "logistica" and fila["estado_real"] == "SIN_DATOS_FUENTE"
        and fila["real_observado"] is None and fila["real_documentado"] is None
        and not fila["fuente_real"] and not fila["enlaces_reales"] and not fila["pendientes_fuentes"]
        and not fila.get("evidencia_integral") and len(fila["reglas"]) == 1
    ]
    reglas = ReglaFuenteRubro.objects.in_bulk({fila["reglas"][0]["id"] for fila in candidatas})
    destinos = []
    for fila in candidatas:
        regla = reglas.get(fila["reglas"][0]["id"])
        if (not regla or not regla.activa or regla.rubro_id != fila["rubro_id"]
                or regla.tipo_fuente != ReglaFuenteRubro.FUENTE_MANTENIMIENTO_UNIDAD
                or regla.modo_asignacion != ReglaFuenteRubro.MODO_CANONICA):
            continue
        codigo = str((regla.filtros or {}).get("unidad_codigo") or "").strip()
        if codigo:
            destinos.append((fila, codigo))
    if not destinos:
        return

    usos = Counter(codigo for _, codigo in destinos)
    unidades = dict(Unidad.objects.filter(codigo__in=usos).values_list("codigo", "pk"))
    limite = periodo + relativedelta(months=1)
    # Un aviso histórico abierto sin trabajo ni costo del periodo no genera gasto mensual.
    reportes = ReporteUnidad.objects.filter(unidad_id__in=unidades.values(), duplicado_de__isnull=True).filter(
        Q(fecha_reporte__date__gte=periodo, fecha_reporte__date__lt=limite)
        | Q(fecha_reporte__date__lt=periodo, fecha_cierre__isnull=True, costo_servicio__gt=0,
            actualizado_en__date__gte=periodo, actualizado_en__date__lt=limite)
        | Q(fecha_cierre__date__gte=periodo, fecha_cierre__date__lt=limite)
        | Q(fecha_servicio_programado__date__gte=periodo, fecha_servicio_programado__date__lt=limite)
    )
    servicios = ServicioRealizadoUnidad.objects.vigentes().filter(
        unidad_id__in=unidades.values(), fecha_servicio__gte=periodo, fecha_servicio__lt=limite,
    )
    reparaciones = ReparacionUnidad.objects.filter(
        unidad_id__in=unidades.values(), fecha_ingreso__lt=limite,
    ).filter(
        Q(fecha_ingreso__gte=periodo) | Q(fecha_entrega__gte=periodo)
        | Q(fecha_entrega__isnull=True, reporte_origen__isnull=False, reporte_origen__fecha_cierre__isnull=True)
    )
    lavados = LavadoUnidad.objects.filter(
        unidad_id__in=unidades.values(), fecha__gte=periodo, fecha__lt=limite,
    )
    unidades_con_movimiento = {
        unidad_id for registros in (reportes, servicios, reparaciones, lavados)
        for unidad_id in registros.values_list("unidad_id", flat=True)
    }
    rubros_con_gasto = set(GastoOperativoMensual.objects.filter(
        Q(periodo=periodo) | Q(cobertura_mes_inicio__lte=periodo, cobertura_mes_fin__gte=periodo),
        tipo_dato=GastoOperativoMensual.TIPO_DATO_REAL,
        obligacion_gasto__rubro_id__in=[fila["rubro_id"] for fila, _ in destinos],
    ).exclude(obligacion_gasto__estado="CANCELADO").values_list("obligacion_gasto__rubro_id", flat=True))
    for fila, codigo in destinos:
        unidad_id = unidades.get(codigo)
        fondo = fondos[fila["clave"]]
        if (unidad_id is None or unidad_id in unidades_con_movimiento or usos[codigo] != 1
                or fila["rubro_id"] in rubros_con_gasto or fondo["reales_pendientes"] <= 0):
            continue
        fila["estado_real"] = "NO_APLICA"
        fila["real_documentado"] = Decimal("0.00")
        fila["evidencia_integral"] = {
            "tipo": "UNIDAD_SIN_MOVIMIENTO", "unidad_id": unidad_id, "codigo": codigo,
            "regla_id": fila["reglas"][0]["id"],
        }
        fondo["reales_pendientes"] -= 1
        fondo["reales_documentados"] += 1
        if fondo["real_documentado"] is None:
            fondo["real_documentado"] = Decimal("0.00")
        if fondo["real_erp"] is not None:
            fondo["diferencia_real_erp"] = fondo["real_documentado"] - fondo["real_erp"]


def acreditar_ausencias_operativas(periodo, filas, fondos, costos):
    """Reconoce los ceros sólo dentro de fuentes y destinos activos y comprobables."""
    candidatas = [
        fila for fila in filas
        if fila["area"] == "gastos-venta" and fila["sucursal_id"] is not None
        and fila["estado_real"] == "SIN_DATOS_FUENTE"
        and fila["real_observado"] is None and fila["real_documentado"] is None
        and not fila["fuente_real"] and not fila["enlaces_reales"] and not fila["pendientes_fuentes"]
        and not fila.get("evidencia_integral") and len(fila["reglas"]) == 1
    ]
    reglas = ReglaFuenteRubro.objects.in_bulk({fila["reglas"][0]["id"] for fila in candidatas})
    pendientes = defaultdict(list)
    for fila in candidatas:
        regla = reglas.get(fila["reglas"][0]["id"])
        if (not regla or not regla.activa or regla.rubro_id != fila["rubro_id"]
                or regla.modo_asignacion != ReglaFuenteRubro.MODO_CANONICA or not _vigente(regla, periodo)):
            continue
        filtros = regla.filtros or {}
        concepto = fila["concepto"].strip().casefold()
        if (concepto == "mantenimiento equipo/maquinaria" and filtros.get("por_sucursal")
                and regla.tipo_fuente == ReglaFuenteRubro.FUENTE_MANTENIMIENTO_EQUIPO):
            pendientes["EQUIPO_SIN_MOVIMIENTO"].append((fila, regla))
        elif (concepto == "despensa" and regla.tipo_fuente == ReglaFuenteRubro.FUENTE_NOMINA_CONCEPTO
              and filtros == {"departamentos": ["VENTAS"], "tipo_concepto": "PERCEPCION",
                               "codigos_concepto": ["32"]}):
            pendientes["NOMINA_SIN_DESPENSA"].append((fila, regla))
    evidencias = {
        "EQUIPO_SIN_MOVIMIENTO": _centros_sin_mantenimiento(periodo, pendientes["EQUIPO_SIN_MOVIMIENTO"], costos),
        "NOMINA_SIN_DESPENSA": _centros_sin_despensa(periodo, pendientes["NOMINA_SIN_DESPENSA"], costos),
    }
    for tipo, elementos in pendientes.items():
        usos = Counter(fila["sucursal_id"] for fila, _ in elementos)
        for fila, regla in elementos:
            sucursal = fila["sucursal_id"]
            fondo = fondos[fila["clave"]]
            soporte = evidencias[tipo].get(sucursal)
            if soporte is None or usos[sucursal] != 1 or fondo["reales_pendientes"] <= 0:
                continue
            fila["estado_real"] = "NO_APLICA"
            fila["real_documentado"] = Decimal("0.00")
            fila["evidencia_integral"] = {"tipo": tipo, "regla_id": regla.pk, **soporte}
            fondo["reales_pendientes"] -= 1
            fondo["reales_documentados"] += 1
            if fondo["real_documentado"] is None:
                fondo["real_documentado"] = Decimal("0.00")
            if fondo["real_erp"] is not None:
                fondo["diferencia_real_erp"] = fondo["real_documentado"] - fondo["real_erp"]


def _centros_sin_mantenimiento(periodo, elementos, costos):
    destinos = {fila["sucursal_id"] for fila, _ in elementos}
    if not destinos:
        return {}
    limite = periodo + relativedelta(months=1)
    fallas = ReporteFalla.objects.filter(sucursal_id__in=destinos, tipo_objetivo=ReporteFalla.OBJETIVO_EQUIPO).exclude(
        estatus=ReporteFalla.ESTATUS_CANCELADO,
    ).filter(
        Q(fecha_reporte__date__gte=periodo, fecha_reporte__date__lt=limite)
        | Q(fecha_resolucion__date__gte=periodo, fecha_resolucion__date__lt=limite)
        | Q(fecha_cierre__date__gte=periodo, fecha_cierre__date__lt=limite)
        | Q(fecha_trabajo_finalizado__gte=periodo, fecha_trabajo_finalizado__lt=limite)
    )
    ordenes = OrdenMantenimiento.objects.filter(activo_ref__sucursal_id__in=destinos).exclude(
        estatus=OrdenMantenimiento.ESTATUS_CANCELADA,
    ).filter(
        Q(fecha_cierre__gte=periodo, fecha_cierre__lt=limite)
        | Q(fecha_inicio__gte=periodo, fecha_inicio__lt=limite)
        | Q(fecha_programada__gte=periodo, fecha_programada__lt=limite)
    )
    sin_actividad = destinos - set(fallas.values_list("sucursal_id", flat=True))
    sin_actividad -= set(ordenes.values_list("activo_ref__sucursal_id", flat=True))
    for gasto in [*costos["filas"], *costos["pendientes"]]:
        if gasto["familia"] != "mantenimiento":
            continue
        if gasto["area"] == "gastos-venta" and gasto["sucursal_id"] is None:
            return {}
        sin_actividad.discard(gasto["sucursal_id"])
    return {sucursal: {"sucursal_id": sucursal} for sucursal in sin_actividad}


def _centros_sin_despensa(periodo, elementos, costos):
    destinos = {fila["sucursal_id"] for fila, _ in elementos}
    if not destinos:
        return {}
    from reportes.services_presupuesto_real import PresupuestoRealConsolidacionService

    servicio = PresupuestoRealConsolidacionService()
    indice = servicio._build_nomina_concepto_index(periodo)
    limites = NominaLinea.objects.filter(
        sucursal_snapshot_id__in=destinos, departamento_snapshot="VENTAS",
        snapshot_origen=NominaLinea.SNAPSHOT_HISTORICA,
        periodo__fecha_fin__gte=periodo, periodo__fecha_fin__lt=periodo + relativedelta(months=1),
        periodo__estatus__in=(NominaPeriodo.ESTATUS_CERRADA, NominaPeriodo.ESTATUS_PAGADA),
    ).values_list("sucursal_snapshot_id", "periodo_id")
    periodos_por_sucursal = defaultdict(set)
    for sucursal, periodo_id in limites:
        periodos_por_sucursal[sucursal].add(periodo_id)
    nomina_completa = {
        f["sucursal_id"] for f in costos["filas"]
        if f["origen"] == "NOMINA" and f["familia"] == "nomina" and f["estado"] == "COMPLETO"
    }
    pendientes_nomina = [f for f in costos["pendientes"] if f["origen"] == "NOMINA" and f["familia"] == "nomina"]
    if any(f["sucursal_id"] is None for f in pendientes_nomina):
        return {}
    nomina_completa -= {f["sucursal_id"] for f in pendientes_nomina}
    resultado = {}
    for fila, regla in elementos:
        sucursal = fila["sucursal_id"]
        periodos = periodos_por_sucursal[sucursal]
        if (sucursal not in nomina_completa or len(periodos) < 2
                or servicio._monto_nomina_concepto(regla, indice)[1]):
            continue
        resultado[sucursal] = {"sucursal_id": sucursal, "periodos_nomina": sorted(periodos), "concepto_nomina": "32"}
    return resultado


def _destino(fila):
    return fila['rubro_id'], fila['area'], fila['sucursal_id']


def revisar_cobertura_gastos(filas, costos, claves):
    """Explica el trabajo del mes sin inferir que un faltante presupuestario es un cargo."""
    sin_enlace = Counter()
    fuentes_sin_datos = Counter()
    desgloses = Counter()
    for fila in filas:
        clave = fila["clave"]
        if clave not in claves:
            continue
        if (fila["real_observado"] is None and fila["real_documentado"] is None
                and not fila.get("evidencia_integral")):
            if fila["estado_real"] == "SIN_FUENTE":
                sin_enlace[clave] += 1
                continue
            if fila["estado_real"] == "SIN_DATOS_FUENTE":
                fuentes_sin_datos[clave] += 1
                continue
        if fila["pendientes_fuentes"] or (fila["real_documentado"] is None
                and fila["estado_real"] not in {
                    "NO_APLICA", "INCLUIDO_EN_REAL", "REFERENCIA_PRESUPUESTARIA_SIN_REAL",
                    "CICLO_SIN_FACTURA_DEL_MES",
                } and not fila.get("evidencia_integral")):
            desgloses[clave] += 1

    fuentes = []
    for f in costos["pendientes"]:
        incidencias = (f.get("soporte") or {}).get("incidencias_point", []) if f["origen"] == "POINT_TRANSFERENCIA" else []
        fuentes.append({
            "origen": f["origen"], "registro_id": f["registro_id"], "regla_id": f.get("regla_id"),
            "concepto": f["concepto"], "sucursal_id": f["sucursal_id"], "importe_origen": f["monto_original"] or None,
            "motivo": f.get("motivo_revision", ""), "detalle": f["detalle"], "incidencias": incidencias,
        })
    return {
        "sin_enlace": dict(sin_enlace), "fuentes_sin_datos": dict(fuentes_sin_datos),
        "desgloses": dict(desgloses), "fuentes": fuentes,
        "espejos_acreditados": costos.get("espejos_acreditados", []),
    }
