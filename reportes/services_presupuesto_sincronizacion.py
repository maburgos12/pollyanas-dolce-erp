"""Delta Excel→REVISADO; los reales y los cierres guardados nunca se reescriben."""
from datetime import date
from decimal import Decimal, ROUND_HALF_UP
from io import BytesIO

from django.core.exceptions import PermissionDenied, ValidationError
from django.db import transaction
from openpyxl import load_workbook

from core.access import can_manage_module
from core.audit import log_event
from reportes.models import LineaPresupuestoMensual, RubroPresupuesto
from reportes.services_presupuesto_maestro import validate_budget_amount
from reportes.services_presupuesto_nativo import FILAS, naturaleza, validar_semilla
from rentabilidad.models import ReferenciaPresupuestoRentabilidad
from rentabilidad.services_historial import digest, documento
from rentabilidad.services_referencia_presupuesto import COL_GENERAL, leer_referencia
from rentabilidad.views_rentabilidad import _require_manage_rentabilidad


def leer_actualizacion(datos):
    """Reutiliza límites ZIP y controles del lector antes de abrir las partidas."""
    referencia = leer_referencia(datos, ejercicio=2027)
    wb = load_workbook(BytesIO(datos), read_only=True, data_only=True, keep_links=False)
    try:
        ws = wb['GENERAL']
        celdas = {c.coordinate: c for fila in ws.iter_rows(max_row=max(FILAS), max_col=39)
                  for c in fila if getattr(c, 'coordinate', None)}
        registros = []
        for fila in sorted(FILAS):
            nombre = celdas[f'B{fila}'].value
            if not isinstance(nombre, str) or not nombre.strip() or len(nombre) > 200:
                raise ValidationError(f'GENERAL!B{fila}: concepto inválido.')
            meses = []
            for mes, columna in enumerate(COL_GENERAL[:12], 1):
                direccion = columna + str(fila)
                celda = celdas.get(direccion)
                if celda is None or celda.data_type != 'n' or type(celda.value) not in (int, float, Decimal):
                    raise ValidationError(f'GENERAL!{direccion}: falta importe guardado; no equivale a cero.')
                try:
                    importe = validate_budget_amount(Decimal(str(celda.value)).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP))
                except ValueError as exc:
                    raise ValidationError(str(exc)) from exc
                meses.append({'period': date(2027, mes, 1).isoformat(),
                              'cell': celda.coordinate, 'amount': str(importe)})
            registros.append({'row': fila, 'sheet': 'GENERAL', 'source_key': f'GENERAL!B{fila}',
                              'label': nombre, 'nature': naturaleza(fila), 'months': meses})
        semilla = {'schema': 'semilla-presupuesto-nativo/1', 'exercise': 2027, 'currency': 'MXN',
                   'source': {'sha256_before': referencia['sha256'], 'sha256_after': referencia['sha256']},
                   'records': registros}
        validar_semilla(semilla, ReferenciaPresupuestoRentabilidad(
            ejercicio=2027, version='REVISADO', **referencia))
        return referencia, semilla
    finally:
        wb.close()


def _lineas(referencia):
    return list(LineaPresupuestoMensual.objects.filter(periodo__year=referencia.ejercicio,
        version='REVISADO', metadata__has_key='presupuesto_nativo').select_related('rubro').order_by('rubro_id', 'periodo'))


def planificar_actualizacion(semilla, referencia_id):
    referencia = ReferenciaPresupuestoRentabilidad.objects.get(pk=referencia_id)
    if referencia.version != 'REVISADO':
        raise ValidationError('La sincronización sólo actualiza REVISADO; ORIGINAL se conserva.')
    controles = validar_semilla(semilla, referencia)
    lineas = _lineas(referencia)
    indice = {}
    for linea in lineas:
        clave = ((linea.rubro.metadata or {}).get('presupuesto_nativo', {}).get('fuente'), linea.periodo)
        if clave in indice:
            raise ValidationError('Identidad de origen duplicada; no se aplicó el delta.')
        indice[clave] = linea
    cambios, conflictos, vinculos = [], [], []
    for registro in semilla['records']:
        for mes in registro['months']:
            linea = indice.pop((registro['source_key'], date.fromisoformat(mes['period'])), None)
            if linea is None:
                raise ValidationError('Falta la carga inicial conciliada; la sincronización no crea partidas por nombre.')
            meta = (linea.metadata or {}).get('presupuesto_nativo', {})
            if (not linea.rubro.activo or linea.rubro.concepto != registro['label'] or meta.get('naturaleza') != registro['nature']
                    or 'origen_importe' not in meta):
                raise ValidationError('Identidad o base de sincronización sin acreditar; revisar la partida.')
            try:
                anterior = validate_budget_amount(meta['origen_importe'])
                nuevo = validate_budget_amount(mes['amount'])
            except ValueError as exc:
                raise ValidationError(str(exc)) from exc
            enlace = (linea.metadata or {}).get('equivalencia_presupuesto', {})
            if linea.monto_presupuesto in (anterior, nuevo) and (
                    enlace.get('referencia_id') != referencia.pk or enlace.get('sha256') != referencia.sha256):
                vinculos.append(linea.pk)
            if nuevo == anterior:
                continue  # Una edición exclusiva del ERP conserva su valor y su motivo.
            if linea.monto_presupuesto not in (anterior, nuevo):
                conflictos.append({'linea_id': linea.pk, 'origen_anterior': str(anterior),
                                  'origen_nuevo': str(nuevo), 'erp': str(linea.monto_presupuesto)})
            else:
                cambios.append({'linea_id': linea.pk, 'antes': str(linea.monto_presupuesto),
                                'despues': str(nuevo), 'origen_anterior': str(anterior)})
    if indice:
        raise ValidationError('Hay partidas nativas fuera del contrato; revisar altas o bajas antes de sincronizar.')
    return documento({'contrato': 'presupuesto-delta-v1', 'referencia_id': referencia.pk,
        'sha256': referencia.sha256, 'semilla_digest': digest(semilla), 'controles': controles,
        'estado_esperado': digest([{'id': l.pk, 'importe': l.monto_presupuesto, 'metadata': l.metadata,
            'actualizado_en': l.actualizado_en, 'rubro': {'concepto': l.rubro.concepto,
            'metadata': l.rubro.metadata, 'activo': l.rubro.activo}} for l in lineas]),
        'cambios': cambios, 'conflictos': conflictos, 'vinculos': vinculos})


@transaction.atomic
def aplicar_actualizacion(user, *, semilla, referencia_id, plan_digest):
    _require_manage_rentabilidad(user)
    if not user.is_active or not can_manage_module(user, 'reportes'):
        raise PermissionDenied('Se requiere gestionar Reportes para sincronizar el presupuesto.')
    referencia = ReferenciaPresupuestoRentabilidad.objects.select_for_update().get(pk=referencia_id)
    from rentabilidad.services_cierre_nativo import _bloquear
    for mes in range(1, 13):
        _bloquear(date(referencia.ejercicio, mes, 1), 'REVISADO')
    rubros = LineaPresupuestoMensual.objects.filter(periodo__year=referencia.ejercicio,
        version='REVISADO', metadata__has_key='presupuesto_nativo').values('rubro_id')
    list(RubroPresupuesto.objects.select_for_update().filter(pk__in=rubros).order_by('pk'))
    list(LineaPresupuestoMensual.objects.select_for_update().filter(periodo__year=referencia.ejercicio,
        version='REVISADO', metadata__has_key='presupuesto_nativo').order_by('rubro_id', 'periodo'))
    plan = planificar_actualizacion(semilla, referencia.pk)
    if digest(plan) != plan_digest:
        raise ValidationError('Cambió el presupuesto desde la preparación del delta; no se escribió nada.')
    if plan['conflictos']:
        raise ValidationError('Excel y ERP modificaron la misma partida; resolver el conflicto antes de sincronizar.')
    cambios = {c['linea_id']: c for c in plan['cambios']}
    for pk in sorted(set(cambios) | set(plan['vinculos'])):
        linea = LineaPresupuestoMensual.objects.get(pk=pk)
        cambio = cambios.get(pk)
        meta = dict(linea.metadata or {})
        importe = cambio['despues'] if cambio else meta['presupuesto_nativo']['origen_importe']
        meta['presupuesto_nativo'] = {**meta['presupuesto_nativo'], 'origen_importe': importe,
            'referencia_id': referencia.pk, 'origen_sha256': referencia.sha256}
        meta['equivalencia_presupuesto'] = {'referencia_id': referencia.pk, 'sha256': referencia.sha256,
                                            'revisado_por': user.pk}
        if cambio:
            linea.monto_presupuesto = Decimal(cambio['despues'])
        linea.metadata = meta
        linea.save(update_fields=['monto_presupuesto', 'metadata', 'actualizado_en'])
        log_event(user, 'presupuesto_sincronizado', 'reportes.LineaPresupuestoMensual', str(linea.pk),
                  {'delta': cambio, 'referencia_id': referencia.pk, 'plan_digest': plan_digest})
    return {'actualizadas': len(plan['cambios']), 'vinculadas': len(plan['vinculos']),
            'referencia_id': referencia.pk, 'sha256': referencia.sha256}
