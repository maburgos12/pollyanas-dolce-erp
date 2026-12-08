"""Ingestión inicial revisable: partidas únicas en el maestro, sin Excel en ejecución."""
from datetime import date
from decimal import Decimal

from django.core.exceptions import ValidationError
from django.db import transaction

from core.access import can_manage_module
from core.audit import log_event
from reportes.models import AreaPresupuesto, RubroPresupuesto, LineaPresupuestoMensual
from reportes.services_presupuesto_maestro import validate_budget_amount
from rentabilidad.models import ReferenciaPresupuestoRentabilidad
from rentabilidad.services_historial import digest, documento
from rentabilidad.views_rentabilidad import _require_manage_rentabilidad

# Dependencias DIRECTAS de GENERAL13; sus subtotales no se suman junto con los hijos.
BASE = {14,15,16,17,18,19,20,21,22,23,25,32,33,34,35,36,37,38,39,43,44,45,46,50,51,52,53,54,55,56,57,61,62,63,64,65,66,67,68,69,70,71,72,73,74,75,76,77,78,79,80,81,82,83,84,86,87,88,89,90,91,95,96,97,98,99,100,101,102,103,105}
FILAS = BASE | {6,7,9,10,11,134,137,138,139,144,152,154}
NATURALEZAS = {'INGRESO','CONSUMO','OPERACION','INTERESES','ISR','INVERSION','CAPITAL'}


def naturaleza(fila):
    if fila in (6,7): return 'INGRESO'
    if fila in (9,10,11): return 'CONSUMO'
    if fila == 36: return 'ISR'
    if fila in (57,61,62): return 'INTERESES'
    if fila in (70,71,72): return 'INVERSION'
    if fila in (152,154): return 'CAPITAL'
    return 'OPERACION'


def validar_semilla(semilla, referencia):
    from rentabilidad.services_referencia_presupuesto import COL_GENERAL
    if (not isinstance(semilla, dict) or semilla.get('schema') != 'semilla-presupuesto-nativo/1'
            or semilla.get('exercise') != referencia.ejercicio or referencia.ejercicio != 2027
            or semilla.get('currency') != 'MXN'):
        raise ValidationError('La semilla debe corresponder al contrato de presupuesto2027 en MXN.')
    source = semilla.get('source', {})
    if source.get('sha256_before') != referencia.sha256 or source.get('sha256_after') != referencia.sha256:
        raise ValidationError('La referencia no corresponde a la huella revisada de la semilla.')
    registros = semilla.get('records')
    if not isinstance(registros, list) or {r.get('row') for r in registros} != FILAS or len(registros) != len(FILAS):
        raise ValidationError('Faltan partidas únicas o se intentó sumar detalle con controles.')
    totales = [{n: Decimal('0') for n in NATURALEZAS} for _ in range(12)]
    for r in registros:
        fila = r['row']
        if (r.get('sheet') != 'GENERAL' or r.get('source_key') != f'GENERAL!B{fila}'
                or r.get('nature') != naturaleza(fila) or not isinstance(r.get('label'), str)
                or not r['label'].strip() or len(r['label']) > 200 or len(r.get('months', [])) != 12):
            raise ValidationError('Identidad, clasificación o mensualidades de partida inválidas.')
        for mes, celda in enumerate(r['months'], 1):
            if celda.get('period') != date(2027,mes,1).isoformat() or celda.get('cell') != COL_GENERAL[mes-1]+str(fila):
                raise ValidationError('Una celda no corresponde al mes y fila revisados.')
            try: amount = validate_budget_amount(celda.get('amount'))
            except ValueError as exc: raise ValidationError(str(exc)) from exc
            totales[mes-1][r['nature']] += amount
    # Se reproducen controles contra la referencia original, no contra totales del payload.
    hoja = referencia.contenido['hojas']['GENERAL']
    controles = []
    for mes, t in enumerate(totales,1):
        operativo = t['INGRESO']-t['CONSUMO']-t['OPERACION']
        valores = {5:t['INGRESO'],8:t['CONSUMO'],114:operativo,116:t['INTERESES'],119:t['ISR'],
            122:t['INVERSION'],127:t['CAPITAL'],128:operativo-t['INTERESES']-t['ISR']-t['INVERSION']-t['CAPITAL']}
        for fila, actual in valores.items():
            celda = COL_GENERAL[mes-1]+str(fila)
            esperado = Decimal(hoja[celda])
            if abs(actual-esperado) > Decimal('0.01'):
                raise ValidationError(f'No concilia GENERAL!{celda}; no se aplicó la semilla.')
            controles.append({'celda':'GENERAL!'+celda,'esperado':str(esperado),'calculado':str(actual)})
    return controles


def _estado(year, version):
    return list(LineaPresupuestoMensual.objects.filter(periodo__year=year,version=version).order_by('pk').values(
        'id','rubro_id','periodo','version','monto_presupuesto','monto_real','fuente_real','metadata'))


def planificar_semilla(semilla, referencia_id):
    referencia = ReferenciaPresupuestoRentabilidad.objects.get(pk=referencia_id)
    controles = validar_semilla(semilla, referencia)
    actuales = _estado(referencia.ejercicio, referencia.version)
    return documento({'contrato':'presupuesto-nativo-v1','referencia_id':referencia.pk,'sha256':referencia.sha256,
        'version':referencia.version,'estado_esperado':digest(actuales), 'semilla_digest':digest(semilla['records']),
        'partidas':len(semilla['records']),'lineas_nuevas':12*len(semilla['records']),
        'lineas_previas_control':[l['id'] for l in actuales if 'presupuesto_nativo' not in (l['metadata'] or {})],
        'reglas_fuente':_reglas_fuente(semilla),
        'partidas_sin_enlace_real':[r['row'] for r in semilla['records'] if not r.get('source_rule_ids')],
        'controles':controles,'efecto':'Partidas iniciales create-only; líneas previas quedan como control, con importes/reales intactos. No afecta otros ejercicios.'})


@transaction.atomic
def aplicar_semilla(user, *, semilla, referencia_id, plan_digest):
    _require_manage_rentabilidad(user)
    if not can_manage_module(user,'reportes'):
        from django.core.exceptions import PermissionDenied
        raise PermissionDenied('Se requiere gestionar Reportes para integrar el presupuesto.')
    referencia = ReferenciaPresupuestoRentabilidad.objects.select_for_update().get(pk=referencia_id)
    from rentabilidad.services_cierre_nativo import _bloquear
    _bloquear(date(referencia.ejercicio,1,1),referencia.version)
    validar_semilla(semilla,referencia)
    # La carga comparte la frontera de bloqueo del editor de presupuestos.
    rubros = RubroPresupuesto.objects.filter(lineas_mensuales__periodo__year=referencia.ejercicio,
        lineas_mensuales__version=referencia.version).values('pk')
    list(RubroPresupuesto.objects.select_for_update().filter(pk__in=rubros).order_by('pk'))
    from reportes.models import ReglaFuenteRubro
    enlaces = _reglas_fuente(semilla)
    list(ReglaFuenteRubro.objects.select_for_update().select_related('rubro').filter(
        pk__in=[r['id'] for r in enlaces]).order_by('pk'))
    firma = digest(semilla['records'])
    importadas = LineaPresupuestoMensual.objects.filter(periodo__year=referencia.ejercicio,version=referencia.version,
        metadata__presupuesto_nativo__semilla_digest=firma)
    if importadas.count() == 12*len(FILAS):
        # Una respuesta perdida recupera la misma carga; una edición posterior no se pisa.
        return {'created':False,'lineas':importadas.count(),'semilla_digest':firma}
    plan = planificar_semilla(semilla,referencia.pk)
    if digest(plan) != plan_digest:
        raise ValidationError('Cambió el presupuesto desde la revisión del plan; vuelve a preparar el delta.')
    area, _ = AreaPresupuesto.objects.get_or_create(codigo='presupuesto-integral',defaults={
        'nombre':'Presupuesto integral de empresa','orden':90,'activa':True})
    for r in semilla['records']:
        codigo = f'P27:GENERAL:B{r["row"]}'
        rubro, _ = RubroPresupuesto.objects.get_or_create(area=area,codigo_cuenta=codigo,sucursal=None,defaults={
            'concepto':r['label'],'tipo':{'INGRESO':'INGRESO','CONSUMO':'COSTO','INVERSION':'CAPEX'}.get(r['nature'],'EGRESO'),
            'metadata':{'presupuesto_nativo':{'naturaleza':r['nature'],'fuente':'GENERAL!B'+str(r['row'])}}})
        if (rubro.metadata or {}).get('presupuesto_nativo',{}).get('naturaleza') != r['nature']:
            raise ValidationError('Existe una partida con otro contrato; no se reutilizó por nombre.')
        for m in r['months']:
            periodo = date.fromisoformat(m['period'])
            if LineaPresupuestoMensual.objects.filter(rubro=rubro,periodo=periodo,version=referencia.version).exists():
                raise ValidationError('Existe una mensualidad inicial; no se sobrescribe ORIGINAL.')
            LineaPresupuestoMensual.objects.create(rubro=rubro,periodo=periodo,version=referencia.version,
                monto_presupuesto=validate_budget_amount(m['amount']),metadata={
                    'presupuesto_nativo':{'semilla_digest':firma,'naturaleza':r['nature'],'referencia_id':referencia.pk,
                        'origen_importe':str(validate_budget_amount(m['amount'])),'origen_sha256':referencia.sha256},
                    'source_rule_ids':r.get('source_rule_ids', []),
                    'source':f'GENERAL!{m["cell"]}','source_file':referencia.propietario,
                    'equivalencia_presupuesto':{'referencia_id':referencia.pk,'sha256':referencia.sha256,'revisado_por':user.pk}})
    for linea in LineaPresupuestoMensual.objects.select_for_update().filter(pk__in=plan['lineas_previas_control']):
        linea.metadata = {**(linea.metadata or {}),'control_presupuesto_nativo':referencia.pk}
        linea.save(update_fields=['metadata'])
    log_event(user,'presupuesto_nativo_integrado','rentabilidad.ReferenciaPresupuestoRentabilidad',str(referencia.pk),
        {'plan':plan,'plan_digest':plan_digest,'semilla_digest':firma})
    return {'created':True,'lineas':12*len(FILAS),'semilla_digest':firma}


def _reglas_fuente(semilla):
    from reportes.models import ReglaFuenteRubro
    ids = []
    for registro in semilla['records']:
        enlaces = registro.get('source_rule_ids', [])
        if not isinstance(enlaces, list) or any(type(pk) is not int or pk < 1 for pk in enlaces):
            raise ValidationError('Los enlaces reales deben contener IDs explícitos de reglas.')
        ids.extend(enlaces)
    if len(ids) > 1000:
        raise ValidationError('El plan supera mil enlaces; revisa su granularidad.')
    if len(ids) != len(set(ids)):
        raise ValidationError('Una regla de origen no puede alimentar dos partidas del mismo presupuesto.')
    reglas = list(ReglaFuenteRubro.objects.filter(pk__in=ids, activa=True,
        rubro__activo=True).exclude(modo_asignacion='CONTROL').exclude(tipo_fuente=ReglaFuenteRubro.FUENTE_MANUAL).order_by('pk').values(
            'id','rubro_id','tipo_fuente','categoria_gasto_id','modo_asignacion','clave_fuente','filtros','signo'))
    if {r['id'] for r in reglas} != set(ids):
        raise ValidationError('Un enlace no corresponde a una regla automática activa. No se cambió su fuente.')
    return reglas


@transaction.atomic
def actualizar_reales_nativos(user, *, periodo, version):
    """Reutiliza las reglas revisadas y el extractor existente, sin clonarlas."""
    from core.access import can_manage_module
    from django.core.exceptions import PermissionDenied
    from django.utils import timezone
    from reportes.models import ReglaFuenteRubro
    from reportes.services_presupuesto_real import PresupuestoRealConsolidacionService, es_escribible
    _require_manage_rentabilidad(user)
    if not can_manage_module(user, 'reportes'):
        raise PermissionDenied('Se requiere gestionar Reportes para actualizar las fuentes del presupuesto.')
    motor, indices = PresupuestoRealConsolidacionService(), {}
    resumen = {'actualizadas':0, 'sin_enlace':0, 'protegidas':0, 'pendientes':0}
    lineas = LineaPresupuestoMensual.objects.filter(periodo=periodo, version=version,
        metadata__has_key='presupuesto_nativo').order_by('rubro_id')
    for linea in lineas.select_for_update():
        meta = dict(linea.metadata or {})
        ids = meta.get('source_rule_ids', [])
        if not ids:
            resumen['sin_enlace'] += 1
            continue
        if not es_escribible(linea.fuente_real):
            resumen['protegidas'] += 1
            continue
        reglas = list(ReglaFuenteRubro.objects.filter(pk__in=ids, activa=True,
            rubro__activo=True).exclude(modo_asignacion='CONTROL').exclude(
                tipo_fuente=ReglaFuenteRubro.FUENTE_MANUAL).order_by('pk'))
        pendientes, partes = [], []
        for regla in reglas:
            try:
                importe, disponible = motor._monto_regla(regla, periodo, indices)
                aporte = (importe * regla.signo).quantize(Decimal('0.01'))
                if not aporte.is_finite():
                    raise ValueError('Importe no finito')
            except (ValueError, ArithmeticError):
                disponible = False
            if disponible:
                partes.append({'regla_id':regla.pk, 'monto':str(aporte)})
            else:
                pendientes.append(regla.pk)
        pendientes += sorted(set(ids) - {r.pk for r in reglas})
        firma = reglas_reales_nativas([linea])
        meta['real_nativo'] = {'reglas':ids, 'partes':partes, 'pendientes':pendientes,
            'fuentes_sha256':digest([firma[pk] for pk in sorted(ids) if pk in firma])}
        meta['consolidado_en'] = timezone.now().isoformat()
        meta.pop('real_breakdown', None)
        if partes:
            meta.pop('sin_datos_fuente', None)
            importe = sum((Decimal(p['monto']) for p in partes), Decimal('0'))
        else:
            meta['sin_datos_fuente'] = True
            importe = None
        antes = {'monto_real':linea.monto_real, 'fuente_real':linea.fuente_real}
        linea.monto_real = importe
        linea.fuente_real = 'AUTO:NATIVO'
        linea.metadata = meta
        linea.save(update_fields=['monto_real','fuente_real','metadata','actualizado_en'])
        log_event(user, 'presupuesto_real_nativo_actualizado', 'reportes.LineaPresupuestoMensual', str(linea.pk),
            documento({'before':antes, 'after':{'monto_real':importe,'fuente_real':linea.fuente_real},
                'reglas':ids, 'pendientes':pendientes}))
        resumen['actualizadas'] += 1
        resumen['pendientes'] += bool(pendientes or not partes)
    return resumen


CAMPOS_REGLA = ('id','rubro_id','tipo_fuente','categoria_gasto_id','modo_asignacion',
                'clave_fuente','activa','rubro__activo','filtros','signo')


def reglas_reales_nativas(lineas):
    from reportes.models import ReglaFuenteRubro
    ids = {pk for l in lineas for pk in (l.metadata or {}).get('source_rule_ids', [])}
    return {r['id']:r for r in ReglaFuenteRubro.objects.filter(pk__in=ids).values(*CAMPOS_REGLA)}


def real_nativo_vigente(linea, reglas):
    meta = linea.metadata or {}
    ids, recibo = meta.get('source_rule_ids', []), meta.get('real_nativo', {})
    if not ids or not isinstance(recibo, dict) or recibo.get('reglas') != ids:
        return False
    if recibo.get('fuentes_sha256') != digest([reglas[pk] for pk in sorted(ids) if pk in reglas]):
        return False
    try:
        partes, pendientes = recibo['partes'], recibo['pendientes']
        vistos = [p['regla_id'] for p in partes] + pendientes
        return (len(vistos) == len(set(vistos)) and set(vistos) == set(ids)
            and sum((Decimal(p['monto']) for p in partes), Decimal('0')) == linea.monto_real)
    except (KeyError, TypeError, ArithmeticError):
        return False
