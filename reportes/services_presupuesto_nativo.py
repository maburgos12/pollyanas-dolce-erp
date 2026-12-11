"""Ingestión inicial revisable: partidas únicas en el maestro, sin Excel en ejecución."""
from datetime import date
from decimal import Decimal

from django.core.exceptions import ValidationError
from django.db import transaction
from django.db.models import Q

from core.access import can_manage_module
from core.audit import log_event
from reportes.models import AreaPresupuesto, RubroPresupuesto, LineaPresupuestoMensual
from reportes.services_presupuesto_maestro import validate_budget_amount
from rentabilidad.models import ReferenciaPresupuestoRentabilidad
from rentabilidad.services_historial import digest, documento
from rentabilidad.views_rentabilidad import _require_manage_rentabilidad

# Dependencias DIRECTAS de GENERAL13; sus subtotales no se suman junto con los hijos.
# FILAS/P27:GENERAL:Bxx identifican la PROCEDENCIA del adaptador legado del Excel 2027
# (validar_semilla/planificar_semilla/aplicar_semilla); no cierran el catálogo nativo a
# otros ejercicios ni a partidas nuevas, que se identifican por rubro_id/metadata canónica.
BASE = {14,15,16,17,18,19,20,21,22,23,25,32,33,34,35,36,37,38,39,43,44,45,46,50,51,52,53,54,55,56,57,61,62,63,64,65,66,67,68,69,70,71,72,73,74,75,76,77,78,79,80,81,82,83,84,86,87,88,89,90,91,95,96,97,98,99,100,101,102,103,105}
FILAS = BASE | {6,7,9,10,11,134,137,138,139,144,152,154}
NATURALEZAS = {'INGRESO','CONSUMO','OPERACION','INTERESES','ISR','INVERSION','CAPITAL'}

# Marca de partida nativa: el adaptador legado 2027 la deja en metadata de la LÍNEA
# (``presupuesto_nativo``); una partida nueva creada por
# ``services_presupuesto_catalogos.PresupuestoCatalogoService.create_rubro`` para
# cualquier ejercicio la deja en metadata del RUBRO (``naturaleza_financiera``). El
# editor, el enlace de fuentes y el cálculo del real reconocen ambas por igual.
Q_LINEA_NATIVA = Q(metadata__has_key='presupuesto_nativo') | Q(rubro__metadata__has_key='naturaleza_financiera')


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
    from reportes.services_rentabilidad_gastos import _vigente
    _require_manage_rentabilidad(user)
    if not can_manage_module(user, 'reportes'):
        raise PermissionDenied('Se requiere gestionar Reportes para actualizar las fuentes del presupuesto.')
    motor, indices = PresupuestoRealConsolidacionService(), {}
    resumen = {'actualizadas':0, 'sin_enlace':0, 'protegidas':0, 'pendientes':0}
    lineas = LineaPresupuestoMensual.objects.filter(
        Q_LINEA_NATIVA, periodo=periodo, version=version).order_by('rubro_id')
    lineas = list(lineas.select_related('rubro').select_for_update(of=('self',)))
    from reportes.services_fuentes_nativas import contrato_fuente_erp_de_linea, FuenteNativaError
    exactos = set()
    for linea in lineas:
        try:
            contrato = contrato_fuente_erp_de_linea(linea)
        except FuenteNativaError:
            continue
        if contrato and contrato['lector'] in {'OBLIGACIONES_RUBROS','LINEAS_REALES','GASTOS_DOCUMENTADOS'}:
            exactos.update(contrato['filtros']['rubro_ids'])
    indices['rubros_obligaciones_nativas'] = sorted(exactos)
    indices['gasto'] = motor._build_gasto_index(periodo, excluir_rubros=sorted(exactos))
    for linea in lineas:
        meta = dict(linea.metadata or {})
        ids = meta.get('source_rule_ids', [])
        if (linea.metadata or {}).get('fuente_nativa') is not None:
            if not es_escribible(linea.fuente_real):
                resumen['protegidas'] += 1
                continue
            _actualizar_contrato(user, linea, ids, resumen)
            continue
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
            if not _vigente(regla, periodo):
                pendientes.append(regla.pk)
                continue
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


def _actualizar_contrato(user, linea, ids, resumen):
    from django.utils import timezone
    from reportes.services_fuentes_nativas import (
        FuenteNativaError, contrato_fuente_erp_de_linea, firma_contrato,
        leer_corte_contrato,
    )
    meta = dict(linea.metadata or {})
    recibo = {'partes': [], 'pendientes': [], 'contrato_sha256': None}
    importe = None
    try:
        contrato = contrato_fuente_erp_de_linea(linea)
        recibo['contrato_sha256'] = firma_contrato(contrato)
        if ids:
            raise FuenteNativaError('Contrato y reglas simultáneos: no se sumaron representaciones alternativas.')
        importe, referencias = leer_corte_contrato(linea, contrato)
        if not importe.is_finite():
            raise FuenteNativaError('El lector no devolvió un importe finito.')
        recibo.update(monto=str(importe), referencias=referencias,
            pendientes=referencias.get('pendientes', referencias.get('rubros_sin_registro', [])))
        if referencias.get('motivo'):
            recibo['motivo']=referencias['motivo']
    except FuenteNativaError as exc:
        recibo['pendientes'] = ['contrato']
        recibo['motivo'] = str(exc)
    antes = {'monto_real':linea.monto_real, 'fuente_real':linea.fuente_real}
    meta.update(real_nativo=recibo, consolidado_en=timezone.now().isoformat())
    meta.pop('real_breakdown', None)
    if importe is None:
        meta['sin_datos_fuente'] = True
    else:
        meta.pop('sin_datos_fuente', None)
    linea.monto_real, linea.fuente_real, linea.metadata = importe, 'AUTO:NATIVO', meta
    linea.save(update_fields=['monto_real','fuente_real','metadata','actualizado_en'])
    log_event(user, 'presupuesto_real_nativo_actualizado', 'reportes.LineaPresupuestoMensual', str(linea.pk),
        documento({'before':antes, 'after':{'monto_real':importe, 'fuente_real':linea.fuente_real}, 'recibo':recibo}))
    resumen['actualizadas'] += 1
    resumen['pendientes'] += bool(recibo['pendientes'])


CAMPOS_REGLA = ('id','rubro_id','tipo_fuente','categoria_gasto_id','modo_asignacion',
                'clave_fuente','activa','rubro__activo','filtros','signo',
                'centro_costo_id','sucursal_id','rubro__sucursal_id','rubro__area__codigo')


def reglas_reales_nativas(lineas):
    from reportes.models import ReglaFuenteRubro
    ids = {pk for l in lineas for pk in (l.metadata or {}).get('source_rule_ids', [])}
    return {r['id']:r for r in ReglaFuenteRubro.objects.filter(pk__in=ids).values(*CAMPOS_REGLA)}


def real_nativo_vigente(linea, reglas):
    meta = linea.metadata or {}
    ids, recibo = meta.get('source_rule_ids', []), meta.get('real_nativo', {})
    if (linea.metadata or {}).get('fuente_nativa') is not None:
        if not isinstance(recibo,dict):
            return False
        from reportes.services_fuentes_nativas import FuenteNativaError, contrato_fuente_erp_de_linea, firma_contrato
        try:
            contrato = contrato_fuente_erp_de_linea(linea)
            if contrato['lector'] != 'CONTROL_ERP':
                from reportes.services_fuentes_nativas import referencias_no_personales_contrato
                if recibo.get('referencias') != referencias_no_personales_contrato(linea,contrato):
                    return False
            return (not ids and isinstance(recibo, dict)
                and recibo.get('contrato_sha256') == firma_contrato(contrato_fuente_erp_de_linea(linea))
                and Decimal(recibo['monto']) == linea.monto_real)
        except (FuenteNativaError, KeyError, TypeError, ArithmeticError):
            return False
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


def _resolver_rubro_id(identidad, por_rubro):
    """Identidad canónica = ``rubro_id``; ``codigo_cuenta`` (p.ej. P27:GENERAL:Bxx)
    se acepta por compatibilidad con el adaptador legado del Excel 2027, pero no
    cierra el catálogo a esas filas: cualquier partida con metadata
    ``presupuesto_nativo`` de cualquier ejercicio puede enlazarse por su rubro_id."""
    if isinstance(identidad, int) and not isinstance(identidad, bool):
        return identidad
    for rubro_id, filas in por_rubro.items():
        if filas[0].rubro.codigo_cuenta == identidad:
            return rubro_id
    return None


def planificar_fuentes(*, ejercicio, version, enlaces):
    """Plan exacto de enlaces posteriores a la carga; no cambia importes ni reglas.

    No exige ejercicio 2027 ni limita la identidad a la lista cerrada ``FILAS``:
    cualquier partida nativa (cargada por el adaptador legado 2027 o creada para
    otro ejercicio con ``PresupuestoCatalogoService.create_rubro``) puede
    enlazarse por ``rubro_id`` (canónico) o, por compatibilidad, por
    ``codigo_cuenta`` legado ``P27:GENERAL:Bxx``.
    """
    if version != 'REVISADO':
        raise ValidationError('Los enlaces requieren versión REVISADO.')
    try:
        if type(ejercicio) is not int or not 2000 <= ejercicio <= 2100:
            raise ValueError
        date(ejercicio, 1, 1)
    except (TypeError, ValueError, OverflowError):
        raise ValidationError('Indica un ejercicio válido.') from None
    if not isinstance(enlaces, list) or not enlaces or len(enlaces) > 1000:
        raise ValidationError('Se requiere una lista acotada (1-1000) de partidas y fuentes revisadas.')
    for enlace in enlaces:
        if not isinstance(enlace, dict):
            raise ValidationError('Un enlace debe contener partida, reglas y evidencia.')
        if enlace.get('rubro_id') is None and not enlace.get('codigo_cuenta'):
            raise ValidationError('Cada enlace requiere rubro_id o codigo_cuenta (legado).')
        evidencia = enlace.get('evidencia')
        contrato = enlace.get('fuente_nativa')
        if bool(enlace.get('source_rule_ids')) == bool(contrato):
            raise ValidationError('Cada partida requiere reglas o un contrato tipado, excluyentes.')
        if contrato:
            from reportes.services_fuentes_nativas import validar_contrato_fuente_erp, FuenteNativaError
            try:
                validar_contrato_fuente_erp(contrato)
            except FuenteNativaError as exc:
                raise ValidationError(str(exc)) from exc
        if (not isinstance(evidencia, str) or not evidencia.strip() or len(evidencia) > 1000):
            raise ValidationError('Cada enlace requiere IDs de reglas y referencia de evidencia revisada.')
    lineas = list(LineaPresupuestoMensual.objects.filter(
        Q_LINEA_NATIVA, periodo__year=ejercicio, version=version,
        ).select_related('rubro').order_by('pk'))
    por_rubro = {}
    for linea in lineas:
        por_rubro.setdefault(linea.rubro_id, []).append(linea)
    propuestas = {}
    for enlace in enlaces:
        identidad = enlace.get('rubro_id') if enlace.get('rubro_id') is not None else enlace.get('codigo_cuenta')
        rubro_id = _resolver_rubro_id(identidad, por_rubro)
        if rubro_id is None or {l.periodo for l in por_rubro.get(rubro_id, [])} != {date(ejercicio,m,1) for m in range(1,13)}:
            raise ValidationError(
                'La partida no pertenece al presupuesto nativo de este ejercicio/versión '
                'o le faltan mensualidades.')
        if rubro_id in propuestas:
            raise ValidationError('Una partida aparece más de una vez en el plan.')
        propuestas[rubro_id] = enlace
    if any(rubro_id not in propuestas and any(
            ((l.metadata or {}).get('source_rule_ids', []) != (filas[0].metadata or {}).get('source_rule_ids', [])
             or (l.metadata or {}).get('fuente_nativa') != (filas[0].metadata or {}).get('fuente_nativa'))
            for l in filas) for rubro_id, filas in por_rubro.items()):
        raise ValidationError('Una partida conserva enlaces distintos por mes; revisa su alcance antes de enlazar.')
    registros = [{'source_rule_ids': propuestas[rubro_id].get('source_rule_ids', []) if rubro_id in propuestas
        else filas[0].metadata.get('source_rule_ids', [])} for rubro_id, filas in por_rubro.items()]
    contratos = {}
    for rubro_id, filas in por_rubro.items():
        contrato = (propuestas[rubro_id].get('fuente_nativa') if rubro_id in propuestas
            else (filas[0].metadata or {}).get('fuente_nativa'))
        if contrato:
            contratos[rubro_id] = contrato
    _validar_particion_contratos(contratos)
    for destino, contrato in contratos.items():
        if contrato['lector'] == 'NO_ADITIVO':
            ids = set(contrato['filtros']['contabilizado_en'])
            if (destino in ids or not ids <= set(por_rubro) or any(
                    contratos.get(pk, {}).get('lector') == 'NO_ADITIVO' for pk in ids)):
                raise ValidationError('El tratamiento no aditivo requiere partidas directas del mismo presupuesto, sin ciclos.')
        if contrato['lector'] in {'OBLIGACIONES_RUBROS','LINEAS_REALES','GASTOS_DOCUMENTADOS','CFDI_RETENCIONES_RUBROS'}:
            origenes=set(contrato['filtros']['rubro_ids'])
            if origenes & set(por_rubro) or set(RubroPresupuesto.objects.filter(pk__in=origenes,activo=True).values_list('pk',flat=True)) != origenes:
                raise ValidationError('Los rubros de origen deben existir, estar activos y ser distintos del destino.')
    reglas_contratos = _reglas_fuente({'records': registros})
    if any(c['lector'] == 'NOMINA_CONCEPTOS' for c in contratos.values()) and any(
            r['tipo_fuente'] in {'NOMINA','NOMINA_CONCEPTO'} for r in reglas_contratos):
        raise ValidationError('Contrato y reglas de nómina requieren una partición común comprobada; no se sumaron.')
    from reportes.services_fuentes_nativas import _control_erp
    from reportes.models import ReglaFuenteRubro
    controles = [_control_erp(c['filtros']) for c in contratos.values() if c['lector'] == 'CONTROL_ERP']
    rubros_directos = {pk for c in contratos.values() if c['lector'] in {'LINEAS_REALES','GASTOS_DOCUMENTADOS'} for pk in c['filtros']['rubro_ids']}
    if any(c['lector']=='VENTAS_POS_PARTICION' for c in contratos.values()) and (
            any(r['tipo_fuente']=='VENTA_POS' for r in reglas_contratos)
            or any(c.tipo_fuente=='VENTA_POS' for c in controles)
            or ReglaFuenteRubro.objects.filter(rubro_id__in=rubros_directos,activa=True,tipo_fuente='VENTA_POS').exists()):
        raise ValidationError('La partición Point y otro total de ventas duplicarían el ingreso.')
    if any(r['tipo_fuente'] == c.tipo_fuente for c in controles for r in reglas_contratos):
        raise ValidationError('Un control total y una regla de su misma fuente requieren partición comprobada; no se sumaron.')
    if any(r['rubro_id'] in rubros_directos for r in reglas_contratos):
        raise ValidationError('Un rubro primario y su regla no pueden alimentar partidas distintas.')
    rubros_obligaciones = {pk for c in contratos.values() if c['lector'] in {'OBLIGACIONES_RUBROS','LINEAS_REALES','GASTOS_DOCUMENTADOS','CFDI_RETENCIONES_RUBROS'}
        for pk in c['filtros']['rubro_ids']}
    if any(r['tipo_fuente'] == 'OBLIGACION_GASTO' and r['rubro_id'] in rubros_obligaciones for r in reglas_contratos):
        raise ValidationError('Un contrato y una regla comparten obligaciones de origen; se duplicaría el gasto.')
    ids = [pk for registro in registros for pk in registro['source_rule_ids']]
    reglas = list(ReglaFuenteRubro.objects.filter(pk__in=ids).order_by('pk').values(*CAMPOS_REGLA))
    estado = [{'id':l.pk, 'rubro_id':l.rubro_id, 'periodo':l.periodo,
        'metadata':l.metadata, 'rubro_metadata':l.rubro.metadata, 'monto_presupuesto':l.monto_presupuesto,
        'monto_real':l.monto_real, 'fuente_real':l.fuente_real} for l in lineas]
    return documento({'contrato':'enlaces-presupuesto-nativo-v1', 'ejercicio':ejercicio,
        'version':version, 'enlaces':enlaces, 'estado_sha256':digest(estado),
        'reglas':reglas, 'lineas_afectadas':[l.pk for l in lineas if l.rubro_id in propuestas],
        'efecto':'Sólo metadata de enlaces; no cambia presupuesto, reales, reglas, ORIGINAL ni cierres guardados.'})


@transaction.atomic
def aplicar_fuentes(user, *, ejercicio, version, enlaces, plan_digest):
    from django.core.exceptions import PermissionDenied
    from reportes.models import ReglaFuenteRubro
    from orquestacion.models import OrchestrationRule
    from rentabilidad.services_cierre_nativo import _bloquear
    _require_manage_rentabilidad(user)
    if not can_manage_module(user, 'reportes'):
        raise PermissionDenied('Se requiere gestionar Reportes para enlazar fuentes.')
    planificar_fuentes(ejercicio=ejercicio,version=version,enlaces=enlaces)
    # El cierre mantiene esta fila antes de escribir líneas y tomar el advisory.
    if OrchestrationRule.objects.select_for_update().filter(code='financial_month_close').first() is None:
        raise ValidationError('Prepara la configuración del cierre deshabilitada antes de enlazar fuentes.')
    for mes in range(1,13):
        _bloquear(date(ejercicio,mes,1),version)
    rubros = RubroPresupuesto.objects.filter(
        lineas_mensuales__periodo__year=ejercicio,
        lineas_mensuales__version=version).values('pk')
    list(RubroPresupuesto.objects.select_for_update().filter(pk__in=rubros).order_by('pk'))
    lineas = list(LineaPresupuestoMensual.objects.select_for_update().filter(
        Q_LINEA_NATIVA, periodo__year=ejercicio, version=version,
        ).select_related('rubro').order_by('pk'))
    ids = {pk for l in lineas for pk in l.metadata.get('source_rule_ids', [])}
    ids.update(pk for e in enlaces for pk in e.get('source_rule_ids', []))
    contratos_control = [(l.metadata or {}).get('fuente_nativa') for l in lineas]
    contratos_control.extend(e.get('fuente_nativa') for e in enlaces)
    ids.update(c['filtros']['regla_id'] for c in contratos_control if c and c.get('lector') == 'CONTROL_ERP')
    list(ReglaFuenteRubro.objects.select_for_update().filter(pk__in=ids).order_by('pk'))
    plan = planificar_fuentes(ejercicio=ejercicio,version=version,enlaces=enlaces)
    firma = digest(enlaces)
    por_rubro = {}
    for linea in lineas:
        por_rubro.setdefault(linea.rubro_id, []).append(linea)
    por_rubro_enlace = {}
    for enlace in enlaces:
        identidad = enlace.get('rubro_id') if enlace.get('rubro_id') is not None else enlace.get('codigo_cuenta')
        rubro_id = _resolver_rubro_id(identidad, por_rubro)
        if rubro_id is not None:
            por_rubro_enlace[rubro_id] = enlace
    afectadas = [l for l in lineas if l.rubro_id in por_rubro_enlace]
    if afectadas and all(l.metadata.get('enlace_fuentes_digest') == firma and
            l.metadata.get('source_rule_ids', []) == por_rubro_enlace[l.rubro_id].get('source_rule_ids', [])
            and (l.metadata or {}).get('fuente_nativa') == por_rubro_enlace[l.rubro_id].get('fuente_nativa') for l in afectadas):
        return {'created':False,'lineas':len(afectadas),'enlaces_digest':firma}
    if digest(plan) != plan_digest:
        raise ValidationError('Cambió el presupuesto o sus reglas; prepara y revisa el plan de nuevo.')
    for linea in afectadas:
        enlace = por_rubro_enlace[linea.rubro_id]
        contrato = enlace.get('fuente_nativa')
        if contrato and contrato['aprobado_por'] != user.pk:
            raise ValidationError('La aprobación del contrato debe corresponder al actor de la aplicación.')
        nueva_meta = dict(linea.metadata or {})
        if contrato:
            nueva_meta['fuente_nativa'] = contrato
        else:
            nueva_meta.pop('fuente_nativa', None)
        linea.metadata = {**nueva_meta, 'source_rule_ids':enlace.get('source_rule_ids', []),
            'enlace_fuentes_digest':firma,'enlace_fuentes_evidencia':enlace['evidencia']}
        linea.save(update_fields=['metadata','actualizado_en'])
    log_event(user,'presupuesto_fuentes_enlazadas','reportes.LineaPresupuestoMensual','',
        {'plan_digest':plan_digest,'enlaces_digest':firma,'lineas':plan['lineas_afectadas'],
         'enlaces':enlaces,'reglas':plan['reglas']})
    return {'created':True,'lineas':len(afectadas),'enlaces_digest':firma}


def _validar_particion_contratos(contratos):
    from reportes.services_fuentes_nativas import validar_contrato_fuente_erp, FuenteNativaError
    vistos = []
    for rubro_id, bruto in contratos.items():
        try:
            contrato = validar_contrato_fuente_erp(bruto)
        except FuenteNativaError as exc:
            raise ValidationError(str(exc)) from exc
        lector, filtros = contrato['lector'], contrato['filtros']
        if lector == 'CFDI_RETENCIONES_RUBROS':
            neto = contratos.get(filtros['rubro_neto_id'], {})
            if (filtros['rubro_neto_id'] == rubro_id or neto.get('lector') != 'OBLIGACIONES_RUBROS'
                    or set(neto.get('filtros', {}).get('rubro_ids', [])) != set(filtros['rubro_ids'])):
                raise ValidationError('Las retenciones requieren la partida neta con los mismos rubros de obligaciones.')
        for previo_rubro_id, previo in vistos:
            primarios = {'OBLIGACIONES_RUBROS','LINEAS_REALES','GASTOS_DOCUMENTADOS','CFDI_RETENCIONES_RUBROS'}
            if lector in primarios and previo['lector'] in primarios:
                if set(filtros['rubro_ids']) & set(previo['filtros']['rubro_ids']):
                    complemento_del_neto = (
                        lector == 'CFDI_RETENCIONES_RUBROS' and previo['lector'] == 'OBLIGACIONES_RUBROS'
                        and filtros['rubro_neto_id'] == previo_rubro_id) or (
                        previo['lector'] == 'CFDI_RETENCIONES_RUBROS' and lector == 'OBLIGACIONES_RUBROS'
                        and previo['filtros']['rubro_neto_id'] == rubro_id)
                    if not complemento_del_neto:
                        raise ValidationError('Dos partidas comparten rubros primarios; se duplicaría el gasto.')
                continue
            if ({lector, previo['lector']} == {'COMISIONES_BANCARIAS', 'COMISIONES_DOCUMENTALES'}
                    and filtros.get('cuenta_id') == previo['filtros'].get('cuenta_id')):
                raise ValidationError(
                    'No se mezcla el lector bancario y el documental de comisiones para la misma cuenta; duplicaría datos.')
            if lector != previo['lector']:
                continue
            if lector == 'NO_ADITIVO':
                continue
            if lector == 'ACUSES_FISCALES':
                otro = previo['filtros']
                if filtros['rfc_empresa'] == otro['rfc_empresa']:
                    if filtros['componente'] == otro['componente']:
                        raise ValidationError('Dos partidas comparten RFC y componente fiscal; se duplicaría.')
                    # RFC igual pero componente distinto: OK (partición excluyente)
                continue
            if lector in {'COMISIONES_BANCARIAS', 'COMISIONES_DOCUMENTALES'}:
                otro = previo['filtros']
                if filtros['cuenta_id'] == otro['cuenta_id']:
                    comunes = set(filtros) - {'grupo'}
                    if (filtros['grupo'] == otro['grupo']
                            or any(filtros[k] != otro[k] for k in comunes)):
                        raise ValidationError('Comisiones centrales y TPV requieren la misma partición excluyente por cuenta.')
                continue
            if lector == 'VENTAS_POS_PARTICION':
                otro=previo['filtros']
                if (filtros['grupo']==otro['grupo'] or any(
                        set(filtros[k])!=set(otro[k]) for k in ('complementos_nombres','separados_nombres'))):
                    raise ValidationError('Postres y complementos requieren la misma partición Point, sin repetir un grupo.')
                continue
            if lector == 'CONTROL_ERP':
                from reportes.services_fuentes_nativas import _control_erp
                a,b = _control_erp(filtros), _control_erp(previo['filtros'])
                if a.tipo_fuente == b.tipo_fuente:
                    def particion_venta(regla):
                        f = regla.filtros or {}
                        if f.get('total_empresa') is True and f.get('excluir_clasificados') is True:
                            return 'postres'
                        if (set(f.get('clasificacion_catalogo',[])) == {'REVENTA','SERVICIO_ACCESORIO','TOPPING'}
                                and not f.get('total_empresa') and not f.get('excluir_clasificados')):
                            return 'complementos'
                        return None
                    if (a.tipo_fuente != 'VENTA_POS' or {particion_venta(a),particion_venta(b)} != {'postres','complementos'}
                            or (a.filtros or {}).get('campo_monto','total_venta') != (b.filtros or {}).get('campo_monto','total_venta')):
                        raise ValidationError('Dos controles comparten fuente sin partición excluyente comprobada.')
                continue
            if lector == 'OBLIGACIONES_RUBROS':
                if set(filtros['rubro_ids']) & set(previo['filtros']['rubro_ids']):
                    raise ValidationError('Dos partidas comparten rubros de obligaciones; se duplicaría el gasto.')
                continue
            if lector == 'CAPITAL_CREDITO_DOCUMENTADO':
                otro = previo['filtros']
                if filtros['instrumento_id'] == otro['instrumento_id']:
                    raise ValidationError(
                        'Dos partidas no pueden leer el capital documentado del mismo instrumento; se duplicaría.'
                    )
                continue
            if lector != 'NOMINA_CONCEPTOS':
                raise ValidationError('Un mismo total patronal no puede alimentar dos partidas.')
            otro = previo['filtros']
            if (not filtros.get('sucursal_id') or not otro.get('sucursal_id')
                    or filtros['sucursal_id'] == otro['sucursal_id']):
                if set(filtros['codigos_nomina']) & set(otro['codigos_nomina']):
                    raise ValidationError('Dos partidas comparten conceptos y perímetro de nómina; se duplicaría el gasto.')
        vistos.append((rubro_id, contrato))
    ventas=[c['filtros']['grupo'] for _, c in vistos if c['lector']=='VENTAS_POS_PARTICION']
    if ventas and set(ventas)!={'POSTRES','COMPLEMENTOS'}:
        raise ValidationError('Enlaza postres y complementos juntos para conservar el total Point separado de regalos.')
