"""Identidad de líneas presupuestarias ERP; no reparte ni acredita integridad económica."""
from decimal import Decimal, InvalidOperation

from reportes.models import LineaPresupuestoMensual, ReglaFuenteRubro
from reportes.services_estado_resultados import (
    _ER_AREAS_EGRESO, clasificar_lineas_estado_resultados, leer_estado_resultados,
)

ZERO = Decimal('0')
FONDOS = [('ingresos', 'Ingresos'), ('costos', 'Costos'), *_ER_AREAS_EGRESO,
          ('capex_proyectos', 'CAPEX proyectos'), ('capex_equipo', 'CAPEX equipo'),
          ('intereses', 'Intereses'), ('isr', 'Provisión ISR'), ('capital', 'Principal de créditos')]


def _estado_real(linea, reglas, reglas_nativas=None):
    meta = linea.metadata or {}
    if meta.get('sin_datos_fuente'):
        return 'SIN_DATOS_FUENTE'
    if not linea.fuente_real.strip():
        return 'SIN_FUENTE'
    if linea.monto_real is None:
        return 'PENDIENTE_MONTO'
    if linea.fuente_real == 'AUTO:NATIVO':
        from reportes.services_presupuesto_nativo import real_nativo_vigente
        if not real_nativo_vigente(linea, reglas_nativas or {}):
            return 'DESGLOSE_NO_VIGENTE'
    if 'real_breakdown' in meta:
        partes = meta['real_breakdown']
        if not isinstance(partes, list) or not partes:
            return 'DESGLOSE_NO_CONCILIA'
        por_id = {r.pk: r for r in reglas if r.tipo_fuente != ReglaFuenteRubro.FUENTE_MANUAL}
        vistos, total = set(), ZERO
        for parte in partes:
            if not isinstance(parte, dict):
                return 'DESGLOSE_NO_CONCILIA'
            regla_id = parte.get('regla_id')
            if not isinstance(regla_id, int) or regla_id not in por_id or regla_id in vistos:
                return 'DESGLOSE_FUERA_ALCANCE'
            regla = por_id[regla_id]
            if parte.get('tipo_fuente') != regla.tipo_fuente or parte.get('filtros', {}) != regla.filtros:
                return 'DESGLOSE_FUERA_ALCANCE'
            try:
                monto = Decimal(str(parte.get('monto')))
            except (InvalidOperation, ValueError):
                return 'DESGLOSE_NO_CONCILIA'
            if not monto.is_finite():
                return 'DESGLOSE_NO_CONCILIA'
            total += monto
            vistos.add(regla_id)
        if vistos != set(por_id):
            return 'DESGLOSE_INCOMPLETO'
        if total != linea.monto_real:
            return 'DESGLOSE_NO_CONCILIA'
    return 'REGISTRADO_CON_FUENTE'


def leer_conciliacion(periodo, version, sucursal_id=None):
    """Empresa permanece global al filtrar; sólo rubro.sucursal identifica un directo."""
    if periodo.day != 1 or version not in dict(LineaPresupuestoMensual.VERSION_CHOICES):
        raise ValueError('Se requiere el primer día del mes y una versión presupuestaria válida.')
    buckets, _, queryset = leer_estado_resultados(periodo.year, version)
    lineas = list(queryset.filter(periodo=periodo).select_related('rubro__sucursal').order_by('pk'))
    clasificacion = {linea.pk: clave for linea, clave in clasificar_lineas_estado_resultados(lineas)}
    reglas = list(ReglaFuenteRubro.objects.filter(activa=True, rubro_id__in=[l.rubro_id for l in lineas]))
    rubros_sumables = {l.rubro_id for l in lineas if l.pk in clasificacion}
    por_rubro, por_clave = {}, {}
    for regla in reglas:
        por_rubro.setdefault(regla.rubro_id, []).append(regla)
        if regla.clave_fuente and regla.modo_asignacion != 'CONTROL' and regla.rubro_id in rubros_sumables:
            por_clave.setdefault(regla.clave_fuente, set()).add(regla.modo_asignacion)
    conflictos = {r.rubro_id for r in reglas if por_clave.get(r.clave_fuente) == {'CANONICA', 'DISTRIBUCION'}}
    from reportes.services_presupuesto_nativo import reglas_reales_nativas
    reglas_nativas = reglas_reales_nativas(lineas)
    filas, excluidas = [], []
    for linea in lineas:
        clave = clasificacion.get(linea.pk)
        reglas_rubro = por_rubro.get(linea.rubro_id, [])
        motivo = ('CONTROL_PRESUPUESTO_NATIVO' if (linea.metadata or {}).get('control_presupuesto_nativo') else
                  'EXCLUIDO_ESTADO_RESULTADOS' if clave is None else
                  'CONTROL_NO_SUMABLE' if reglas_rubro and all(r.modo_asignacion == 'CONTROL' for r in reglas_rubro) else
                  'SOLAPAMIENTO_PENDIENTE' if linea.rubro_id in conflictos else '')
        meta = linea.metadata or {}
        estado = _estado_real(linea, reglas_rubro, reglas_nativas)
        fila = dict(id=linea.pk, rubro_id=linea.rubro_id, clave=clave, periodo=periodo, version=version,
            area=linea.rubro.area.codigo, concepto=linea.rubro.concepto,
            sucursal_id=linea.rubro.sucursal_id,
            centro=linea.rubro.sucursal.nombre if linea.rubro.sucursal_id else 'Corporativo sin asignación',
            presupuesto=linea.monto_presupuesto, real_observado=linea.monto_real,
            real_documentado=linea.monto_real if estado == 'REGISTRADO_CON_FUENTE' else None,
            estado_real=estado, motivo=motivo,
            fuente_real=linea.fuente_real, enlaces_reales=meta.get('source_rule_ids', []),
            pendientes_fuentes=len((meta.get('real_nativo') or {}).get('pendientes', [])),
            fuente_presupuesto=meta.get('source_file', ''),
            referencia_presupuesto=meta.get('source', ''), actualizado=linea.actualizado_en,
            reglas=[{'id': r.pk, 'modo': r.modo_asignacion, 'clave_fuente': r.clave_fuente} for r in reglas_rubro])
        (excluidas if motivo else filas).append(fila)
    metadatos_linea = {l.pk:l.metadata or {} for l in lineas}
    fondos = []
    for clave, nombre in FONDOS:
        grupo = [f for f in filas if f['clave'] == clave]
        celda = buckets[clave][periodo.month]
        origen = sum((f['presupuesto'] for f in grupo), ZERO)
        directo = sum((f['presupuesto'] for f in grupo if f['sucursal_id'] is not None), ZERO)
        seleccionado = sum((f['presupuesto'] for f in grupo if f['sucursal_id'] is not None
                           and (sucursal_id is None or f['sucursal_id'] == sucursal_id)), ZERO)
        residual = sum((f['presupuesto'] for f in grupo if f['sucursal_id'] is None), ZERO)
        reales = [f['real_documentado'] for f in grupo if f['real_documentado'] is not None]
        subtotal_real = sum(reales, ZERO)
        presentes_erp = any(v == clave for v in clasificacion.values())
        fondos.append(dict(clave=clave, nombre=nombre, lineas=len(grupo),
            estado='PARCIAL' if grupo else 'SIN_LINEAS',
            origen=origen if grupo else None, directo_todas=directo if grupo else None,
            directo_seleccionado=seleccionado if grupo else None,
            directo_otras=directo-seleccionado if grupo else None, residual=residual if grupo else None,
            diferencia_control=origen-directo-residual if grupo else None,
            presupuesto_erp=celda['ppto'] if presentes_erp else None,
            diferencia_erp=origen-celda['ppto'] if presentes_erp else None,
            real_documentado=subtotal_real if reales else None,
            reales_documentados=len(reales), reales_pendientes=len(grupo)-len(reales)+sum(
                len((metadatos_linea.get(f['id'], {}).get('real_nativo') or {}).get('pendientes', []))
                for f in grupo if f['real_documentado'] is not None),
            real_erp=celda['real'] if celda['con_real'] else None,
            diferencia_real_erp=subtotal_real-celda['real'] if reales and celda['con_real'] else None,
            diferencia_fuente_externa=None))
    return dict(periodo=periodo, version=version, sucursal_id=sucursal_id,
        alcance_directo='Todas las sucursales' if sucursal_id is None else 'Sucursal seleccionada',
        fondos=fondos, lineas=filas, excluidas=excluidas, completo=False,
        no_aplicabilidad='No documentada', clasificacion_costos='Sin clasificación documentada variable/fijo')
