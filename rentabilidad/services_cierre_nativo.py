"""Un corte por evidencia; auditoría separada y publicación sin sobrescrituras."""
from datetime import date
from decimal import Decimal
import json
from uuid import uuid4

from django.core.exceptions import ValidationError
from django.db import connection, transaction

from .models import RevisionCierreRentabilidad, ActoCierreRentabilidad, ReferenciaPresupuestoRentabilidad
from .services_conciliacion_fuentes import leer_conciliacion
from .services_historial import documento, digest
from .views_rentabilidad import _require_manage_rentabilidad

CONTRATO = 'cierre-rentabilidad-v1'
REQUERIDOS = ('ingresos', 'costos', 'gastos-venta', 'administracion', 'produccion', 'logistica')


def _bloquear(periodo, version):
    # Mismo candado para todas las referencias del mes; no depende del proceso worker.
    key = int.from_bytes(bytes.fromhex(digest([CONTRATO, periodo.isoformat(), version]))[:8], 'big', signed=True)
    with connection.cursor() as cursor:
        cursor.execute('SELECT pg_advisory_xact_lock(%s)', [key])


def _capturar(periodo, referencia):
    data = leer_conciliacion(periodo, referencia.version)
    fondos = {f['clave']: f for f in data['fondos']}
    pendientes = []
    from orquestacion.services.cierre_financiero import leer_corte_nas
    corte_nas = leer_corte_nas(periodo, referencia.version)
    if corte_nas and corte_nas['pendientes']:
        pendientes.append(f"NAS: {corte_nas['pendientes']} pendientes de recepción documental")
    nativo = bool(fondos['operacion']['lineas'])
    requeridos = ('ingresos','costos','operacion','intereses','isr','capital','capex_equipo') if nativo else REQUERIDOS
    gastos_operativos = ('costos','operacion') if nativo else REQUERIDOS[1:]
    # La referencia ERP de octubre y noviembre conserva los controles del presupuesto.
    # El real de estos dos fondos lo acredita la lectura mensual de Point/ERP, mismo lector.
    from . import services_presupuesto_erp as base_erp

    referencia_erp = referencia.contrato == base_erp.CONTRATO
    cierre_point = (
        periodo in (date(2026, 10, 1), date(2026, 11, 1)) and referencia_erp
        and referencia.version == 'ORIGINAL' and not nativo
    )
    resultado_point = None
    limpieza = []
    revision_gastos = None
    if cierre_point:
        from .services_cierre_evidencia import (
            acreditar_ausencias_operativas, acreditar_evidencia_gastos, acreditar_rcv_ya_devengado,
            acreditar_unidades_sin_movimiento, distinguir_previsiones_sin_cargo, revisar_cobertura_gastos,
        )
        from reportes.services_rentabilidad_mensual import leer_costos_mensuales
        from .services_resultado import resultado_operativo_documentado
        from .services_transferencias_gastos import acreditar_limpieza_en_cierre

        costos = leer_costos_mensuales(periodo)
        resultado_point = resultado_operativo_documentado(periodo, costos=costos)
        acreditar_evidencia_gastos(periodo, data['lineas'], fondos)
        acreditar_ausencias_operativas(periodo, data['lineas'], fondos, costos)
        acreditar_unidades_sin_movimiento(periodo, data['lineas'], fondos)
        limpieza = acreditar_limpieza_en_cierre(data['lineas'], fondos, resultado_point.get('transferencias_gastos'))
        acreditar_rcv_ya_devengado(periodo, data['lineas'], fondos, resultado_point.get('rcv_nomina'))
        distinguir_previsiones_sin_cargo(data['lineas'], fondos)
        revision_gastos = revisar_cobertura_gastos(data['lineas'], costos, gastos_operativos[1:])
        if revision_gastos['fuentes']:
            pendientes.append(f"{len(revision_gastos['fuentes'])} registros o fuentes operativas por conciliar")
        if limpieza:
            from core.models import Sucursal

            nombres = dict(Sucursal.objects.filter(
                pk__in=[f['sucursal_id'] for f in limpieza]).values_list('pk', 'nombre'))
            for f in limpieza:
                f['sucursal'] = nombres.get(f['sucursal_id'], f"Sucursal {f['sucursal_id']}")

    filas = documento([{k: v for k, v in f.items() if k != 'actualizado'} for f in data['lineas']])
    excluidas = documento([{k: v for k, v in f.items() if k != 'actualizado'} for f in data['excluidas']])
    clasificadas_base = filas
    if cierre_point:
        controles_point = [
            f for f in excluidas if f['motivo'] == 'CONTROL_NO_SUMABLE'
            and f['clave'] in ('ingresos', 'costos')
        ]
        clasificadas_base = filas + controles_point
        for clave, campo in (('ingresos', 'ventas_netas'), ('costos', 'costo_variable')):
            fondo = fondos[clave]
            presupuestos = [Decimal(f['presupuesto']) for f in controles_point if f['clave'] == clave]
            if presupuestos:
                fondo['origen'] = (fondo['origen'] or Decimal('0')) + sum(presupuestos, Decimal('0'))
                fondo['diferencia_erp'] = fondo['origen'] - fondo['presupuesto_erp']
            fondo['real_documentado'] = resultado_point[campo]
            fondo['reales_pendientes'] = int(resultado_point[campo] is None)
        pendientes.extend(resultado_point['pendientes'])
        pendientes.extend(resultado_point['pendientes_cobertura'])
    for clave in requeridos:
        if cierre_point and clave in ('ingresos', 'costos'):
            continue
        f = fondos[clave]
        if not f['lineas']:
            pendientes.append(f'{clave}: faltan partidas nativas')
        elif f['reales_pendientes']:
            pendientes.append(f"{clave}: {f['reales_pendientes']} reales pendientes")
    if any(f['motivo'] == 'SOLAPAMIENTO_PENDIENTE' for f in data['excluidas']):
        pendientes.append('Revisar posibles solapamientos de fuentes')
    # La cobertura del ERP y la equivalencia con el presupuesto son controles distintos.
    from reportes.models import LineaPresupuestoMensual, ReglaFuenteRubro
    metadatos = {l.pk: l.metadata or {} for l in LineaPresupuestoMensual.objects.filter(
        pk__in=[f['id'] for f in filas])}
    from django.db.models import Q
    ids_reglas = [pk for meta in metadatos.values() for pk in meta.get('source_rule_ids', [])]
    reglas_sha = digest(list(ReglaFuenteRubro.objects.filter(
        Q(rubro_id__in=[f['rubro_id'] for f in filas]) | Q(pk__in=ids_reglas)).order_by('pk').values(
        'id', 'rubro_id', 'tipo_fuente', 'categoria_gasto_id', 'modo_asignacion', 'clave_fuente', 'activa', 'filtros', 'signo')))
    fuentes_sha = digest({str(pk): {k: v for k, v in meta.items() if k in ('real_breakdown', 'sin_datos_fuente', 'source', 'source_file', 'source_row', 'source_sheet', 'source_rule_ids', 'real_nativo')} for pk, meta in metadatos.items()})
    enlaces = []
    for f in filas:
        enlace = metadatos[f['id']].get('equivalencia_presupuesto', {})
        valido = (isinstance(enlace, dict) and enlace.get('referencia_id') == referencia.pk
                  and enlace.get('sha256') == referencia.sha256 and enlace.get('revisado_por'))
        origen = metadatos[f['id']].get('origen_nativo', {})
        if not valido and isinstance(origen, dict) and origen.get('creado_por'):
            valido = True
            enlace = {'origen_nativo': origen}
        enlaces.append({'linea_id': f['id'], 'equivalencia': enlace if valido else None})
    if referencia_erp:
        base_erp.validar_contenido(referencia.contenido, ejercicio=referencia.ejercicio, version=referencia.version)
        ids_base = {f['id'] for f in referencia.contenido['lineas'] if f['mes'] == periodo.month}
        if ids_base != {f['id'] for f in clasificadas_base}:
            pendientes.append('Las partidas del mes cambiaron respecto de la base ERP aprobada')
        originales = {f['id']: f for f in referencia.contenido['lineas'] if f['mes'] == periodo.month}
        if any(f['id'] in originales and (
                Decimal(originales[f['id']]['presupuesto']) != Decimal(f['presupuesto'])
                or originales[f['id']]['rubro_id'] != f['rubro_id']
                or originales[f['id']]['fondo'] != f['clave']) for f in clasificadas_base):
            pendientes.append('Los importes o naturalezas cambiaron respecto de la base ERP aprobada')
    elif not filas or any(e['equivalencia'] is None for e in enlaces):
        pendientes.append('Faltan equivalencias revisadas de las partidas con la base presupuestaria')
    presupuesto = sum((fondos[k]['origen'] or Decimal('0') for k in gastos_operativos), Decimal('0'))
    ingreso = fondos['ingresos']['origen']
    resultado_presupuesto = None if ingreso is None else ingreso - presupuesto
    from .services_referencia_presupuesto import COL_GENERAL
    columna = COL_GENERAL[periodo.month - 1]
    hoja = referencia.contenido.get('hojas', {}).get('GENERAL', {})
    base_mes = base_erp.controles_mes(referencia.contenido, periodo.month) if referencia_erp else None
    controles = []
    for indice, (nombre, actual, celda) in enumerate([
            ('Ingresos presupuestados', ingreso, columna+'5'),
            ('Consumo y merma presupuestados', fondos['costos']['origen'], columna+'8'),
            ('Resultado operativo presupuestado', resultado_presupuesto, columna+'114')]):
        esperado = base_mes[indice] if referencia_erp else Decimal(hoja[celda])
        diferencia = actual - esperado if actual is not None and esperado is not None else None
        aprobado = diferencia is not None and abs(diferencia) <= Decimal('0.01')
        controles.append(dict(nombre=nombre, referencia='Base ERP aprobada' if referencia_erp else 'GENERAL!'+celda,
            esperado=esperado, nativo=actual, diferencia=diferencia, aprobado=aprobado,
            comparacion_base=nativo))
        if not aprobado and (referencia_erp or not nativo):
            pendientes.append(nombre+': no concilia con la referencia aprobada')
    completo = not pendientes
    # Los pendientes de conciliación no borran los subtotales documentados.
    def disponibles(claves):
        return all(fondos[k]['lineas'] and fondos[k]['real_documentado'] is not None for k in claves)

    operativos = ('ingresos', *gastos_operativos)
    resultado_real = resultado_point['subtotal'] if cierre_point else (
        fondos['ingresos']['real_documentado'] - sum(
        (fondos[k]['real_documentado'] for k in gastos_operativos), Decimal('0'))
        if disponibles(operativos) else None)
    despues_isr = (resultado_real - fondos['intereses']['real_documentado'] - fondos['isr']['real_documentado']
        if resultado_real is not None and nativo and disponibles(('intereses', 'isr')) else None)
    caja = (despues_isr - fondos['capital']['real_documentado'] - fondos['capex_equipo']['real_documentado']
        if despues_isr is not None and disponibles(('capital', 'capex_equipo')) else None)
    contenido = documento(dict(contrato=CONTRATO, periodo=periodo, version=referencia.version,
        fondos=data['fondos'], lineas=filas, excluidas=excluidas, pendientes=pendientes, controles=controles,
        completo=completo, resultados_parciales=not completo,
        resultado_operativo_presupuesto=resultado_presupuesto,
        resultado_operativo_real=resultado_real, resultado_despues_isr_real=despues_isr, flujo_despues_deuda_real=caja,
        ahorro_realizado=None, ahorro_estado='No acreditado: una desviación favorable no demuestra ahorro',
        alcance='Empresa; resultado operativo antes de depreciación. Inversión y principal se muestran separados. '
                'El saldo después de inversión y deuda es analítico; no acredita cobros, pagos ni flujo bancario conciliado.'))
    manifiesto = documento(dict(contrato=CONTRATO, periodo=periodo, version=referencia.version,
        referencia_id=referencia.pk, referencia_sha256=referencia.sha256,
        lineas=filas, excluidas=excluidas, equivalencias=enlaces, reglas_sha256=reglas_sha, fuentes_sha256=fuentes_sha))
    if corte_nas is not None:
        manifiesto['fuentes_nas'] = corte_nas
    if cierre_point:
        evidencia_point = documento(resultado_point)
        contenido['resultado_operativo_documentado'] = evidencia_point
        manifiesto['resultado_operativo_documentado'] = evidencia_point
        contenido['revision_gastos'] = documento(revision_gastos)
        if limpieza:
            contenido['limpieza_acreditada'] = documento(limpieza)
        rcv = resultado_point.get('rcv_nomina')
        rcv_acreditadas = sum(
            f.get('evidencia_integral', {}).get('tipo') == 'RCV_DEVENGADO_YA_RECONOCIDO' for f in filas)
        if rcv and rcv_acreditadas:
            contenido['rcv_acreditado'] = documento({
                'partidas': rcv_acreditadas, 'referencia': rcv['referencia'],
                'devengo': rcv['remanente_empresa'] + sum(rcv['por_sucursal'].values(), Decimal('0')),
            })
    return manifiesto, contenido


def validar_revision(revision):
    r = revision.referencia_presupuesto
    if (revision.periodo.day != 1 or not 2000 <= revision.periodo.year <= 2100
            or revision.periodo.year != r.ejercicio or revision.version_presupuesto != r.version):
        raise ValidationError('Periodo, versión y referencia deben corresponder al mismo presupuesto.')
    if revision.digest != digest([revision.manifiesto, revision.contenido]):
        raise ValidationError('La huella no coincide con el contenido del cierre.')
    if len(json.dumps([revision.manifiesto, revision.contenido]).encode()) > 2_000_000:
        raise ValidationError('El cierre supera 2 MB; revisa la granularidad antes de conservarlo.')
    if revision.contenido.get('contrato') != CONTRATO or revision.manifiesto.get('contrato') != CONTRATO:
        raise ValidationError('Contrato de cierre inválido.')
    if revision.anterior_id:
        anterior = revision.anterior
        if (anterior.periodo, anterior.version_presupuesto) != (revision.periodo, revision.version_presupuesto):
            raise ValidationError('La revisión anterior pertenece a otro ciclo.')


@transaction.atomic
def preparar_cierre(user, *, periodo, referencia_id):
    _require_manage_rentabilidad(user)
    if type(periodo) is not date or periodo.day != 1:
        raise ValidationError('Selecciona el primer día del mes.')
    referencia = ReferenciaPresupuestoRentabilidad.objects.get(pk=referencia_id)
    if referencia.ejercicio != periodo.year:
        raise ValidationError('La referencia pertenece a otro ejercicio.')
    _bloquear(periodo, referencia.version)
    # Repetir la lectura detecta cambios de fuentes/reglas durante la captura.
    manifiesto, contenido = _capturar(periodo, referencia)
    if digest([manifiesto, contenido]) != digest(_capturar(periodo, referencia)):
        raise ValidationError('SOURCE_CHANGED: cambiaron fuentes durante el cálculo; no se conservó el corte.')
    huella = digest([manifiesto, contenido])
    existentes = RevisionCierreRentabilidad.objects.filter(periodo=periodo, version_presupuesto=referencia.version)
    mismo = existentes.filter(referencia_presupuesto=referencia, digest=huella).first()
    if mismo:
        return mismo
    return RevisionCierreRentabilidad.objects.create(periodo=periodo, version_presupuesto=referencia.version,
        referencia_presupuesto=referencia, anterior=existentes.first(), autor=user, intento=uuid4(),
        digest_intento=huella, digest=huella, manifiesto=manifiesto, contenido=contenido)


def vigente(revision):
    return digest(_capturar(revision.periodo, revision.referencia_presupuesto)) == revision.digest


@transaction.atomic
def registrar_acto(user, *, revision_id, tipo, resultado, motivo, intento, digest_esperado):
    _require_manage_rentabilidad(user)
    revision = RevisionCierreRentabilidad.objects.select_related('referencia_presupuesto').get(pk=revision_id)
    if tipo not in ('AUDITORIA', 'PUBLICACION', 'REAPERTURA') or resultado not in ('APROBADO', 'RECHAZADO'):
        raise ValidationError('Acto o resultado inválido.')
    if not isinstance(motivo, str) or not motivo.strip() or len(motivo) > 2000:
        raise ValidationError('Explica el motivo en hasta 2,000 caracteres.')
    _bloquear(revision.periodo, revision.version_presupuesto)
    firma = digest([revision_id, tipo, resultado, motivo.strip(), digest_esperado])
    previo = ActoCierreRentabilidad.objects.filter(autor=user, intento=intento).first()
    if previo:
        if previo.digest_intento != firma:
            raise ValidationError('El intento ya contiene otro acto; no se sobrescribió.')
        return previo
    if digest_esperado != revision.digest or not vigente(revision):
        raise ValidationError('SOURCE_CHANGED: prepara una nueva revisión de las fuentes actuales.')
    if tipo == 'AUDITORIA' and user.pk == revision.autor_id:
        raise ValidationError('El auditor debe ser distinto del autor del corte.')
    if tipo == 'PUBLICACION':
        dictamen = revision.actos.filter(tipo='AUDITORIA').last()
        if resultado != 'APROBADO' or not dictamen or dictamen.resultado != 'APROBADO':
            raise ValidationError('Se requiere dictamen independiente aprobado sobre este cierre.')
        if not revision.contenido['completo']:
            raise ValidationError('El cierre tiene pendientes; puede revisarse, pero no publicarse como completo.')
        reciente = RevisionCierreRentabilidad.objects.filter(periodo=revision.periodo,
            version_presupuesto=revision.version_presupuesto).first()
        if reciente.pk != revision.pk:
            raise ValidationError('Existe una revisión posterior; no se publica un corte anterior.')
    return ActoCierreRentabilidad.objects.create(revision=revision, autor=user, intento=intento,
        digest_intento=firma, tipo=tipo, resultado=resultado, motivo=motivo.strip(), digest_revision=revision.digest)
