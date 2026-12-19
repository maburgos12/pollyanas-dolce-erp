"""Acredita evidencia del lector de gastos en el corte formal, sin escribir gastos."""
from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal

from reportes.models import GastoRecurrenteVersion, ReglaFuenteRubro
from reportes.services_rentabilidad_gastos import leer_gastos_mensuales

# Previsiones de compras o entregas puntuales. Servicios, personal e insumos
# recurrentes conservan su comprobación aunque su presupuesto sea cero.
_COMPRAS_PUNTUALES = frozenset({
    'computadora', 'decoración', 'gorra', 'herramientas de trabajo', 'mandil',
    'mesa fria', 'mesa fría', 'minisplit', 'playera', 'refrigerador 1',
    'refrigerador 2', 'uniformes', 'vitrina',
})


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
        and f['concepto'].strip().casefold() in _COMPRAS_PUNTUALES
        and f['presupuesto'] == Decimal('0')
        and f['estado_real'] == 'SIN_FUENTE'
        and f['real_observado'] is None and f['real_documentado'] is None
        and not f['fuente_real'] and not f['enlaces_reales'] and not f['pendientes_fuentes']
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
        fila['evidencia_integral'] = {'tipo': 'PREVISION_PUNTUAL_SIN_CARGO_VINCULADO'}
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
    }
