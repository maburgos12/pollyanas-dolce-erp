"""Sincronización presupuestaria sobre la agenda existente de Celery Beat."""
import json
from datetime import timedelta

from django.contrib.auth import get_user_model
from django.core.exceptions import PermissionDenied, ValidationError
from django.db import transaction
from django.utils import timezone
from django.utils.dateparse import parse_datetime
from django_celery_beat.models import IntervalSchedule, PeriodicTask

from core.access import can_manage_module
from core.audit import log_event
from orquestacion.models import AgentDefinition, OrchestrationRule
from reportes.services_presupuesto_sincronizacion import leer_actualizacion, planificar_actualizacion, aplicar_actualizacion
from rentabilidad.services_historial import digest
from rentabilidad.services_referencia_presupuesto import guardar_referencia
from rentabilidad.views_rentabilidad import _require_manage_rentabilidad
from .presupuesto_onedrive import LectorOneDrive

REGLA = 'budget_onedrive_sync'
AGENDA = 'orquestacion: presupuesto OneDrive'


def estado():
    regla = OrchestrationRule.objects.filter(code=REGLA).only('is_active', 'condition_json').first()
    config = regla.condition_json if regla else {}
    nombres = {'configurado': 'Conexión preparada', 'actualizado': 'Actualizado',
               'sin_cambios': 'Verificado · sin cambios', 'revision_pendiente': 'Requiere revisión'}
    fecha = parse_datetime(config.get('ultima_revision', ''))
    vigente = bool(fecha and timezone.is_aware(fecha) and timezone.now() - fecha <= timedelta(minutes=45))
    habilitado = bool(regla and regla.is_active)
    return {'habilitado': habilitado, 'estado': config.get('estado'), 'referencia_id': config.get('referencia_id'),
        'ultima_revision': config.get('ultima_revision'), 'fecha': fecha, 'resultado': config.get('resultado'),
        'error': config.get('error', ''), 'nombre': ('Sin conexión automática' if not habilitado else
            nombres.get(config.get('estado'), 'Pendiente de verificar') if vigente else 'Sin verificación reciente')}


def _permisos(user):
    _require_manage_rentabilidad(user)
    if not user.is_active or not can_manage_module(user, 'reportes'):
        raise PermissionDenied('Se requiere responsable activo con gestión de Reportes y Rentabilidad.')


@transaction.atomic
def configurar(user, *, identidades, habilitar=False):
    _permisos(user)
    lector = LectorOneDrive()
    datos, manifiesto = lector.leer(identidades=identidades)
    doc, semilla = leer_actualizacion(datos)
    ref = guardar_referencia(user, ejercicio=2027, version='REVISADO', documento=doc)
    plan = planificar_actualizacion(semilla, ref.pk)
    if plan['conflictos'] or plan['cambios']:
        raise ValidationError('Conciliar y aceptar la carga inicial antes de activar la sincronización.')
    aplicar_actualizacion(user, semilla=semilla, referencia_id=ref.pk, plan_digest=digest(plan))
    agent, _ = AgentDefinition.objects.get_or_create(code='fpa_integrador', defaults={
        'name': 'Integración del cierre', 'domain': 'finanzas', 'status': 'active'})
    regla, _ = OrchestrationRule.objects.get_or_create(code=REGLA, defaults={
        'name': 'Sincronización presupuesto OneDrive', 'primary_agent': agent,
        'trigger_type': 'schedule', 'is_active': False})
    regla.condition_json = {'contrato': 'onedrive-presupuesto-v1', 'autor_id': user.pk,
        'identidades': identidades, 'carpeta_id': lector.carpeta_id, 'ultimo_origen': manifiesto,
        'contenido_digest': digest({'partidas': semilla['records'], 'contenido': doc['contenido']}),
        'referencia_id': ref.pk, 'estado': 'configurado', 'ultima_revision': timezone.now().isoformat()}
    regla.is_active = bool(habilitar)
    regla.save(update_fields=['condition_json', 'is_active', 'updated_at'])
    intervalo, _ = IntervalSchedule.objects.get_or_create(every=15, period=IntervalSchedule.MINUTES)
    PeriodicTask.objects.update_or_create(name=AGENDA, defaults={'task': 'orquestacion.budget_onedrive_sync',
        'interval': intervalo, 'crontab': None, 'kwargs': json.dumps({}), 'enabled': bool(habilitar)})
    log_event(user, 'presupuesto_sync_configurado', 'orquestacion.OrchestrationRule', str(regla.pk),
              {'habilitado': bool(habilitar), 'carpeta_id': lector.carpeta_id, 'referencia_id': ref.pk})
    return {'habilitado': regla.is_active, 'referencia_id': ref.pk}


def sincronizar():
    regla = OrchestrationRule.objects.filter(code=REGLA, is_active=True).first()
    if regla is None:
        return {'estado': 'no_configurado'}
    config = regla.condition_json
    try:
        user = get_user_model().objects.get(pk=config['autor_id'], is_active=True)
        _permisos(user)
        lector = LectorOneDrive()
        if lector.carpeta_id != config['carpeta_id']:
            raise ValidationError('Cambió la carpeta de origen; revisar vinculación.')
        datos, manifiesto = lector.leer(identidades=config['identidades'])
        doc, semilla = leer_actualizacion(datos)
        previo = config.get('ultimo_origen', {}).get('archivos', {})
        # Un propietario nuevo no demuestra que sus fórmulas enlazadas hayan sido recalculadas.
        if manifiesto['archivos'] != previo:
            from .presupuesto_onedrive import PROPIETARIO
            old = previo.get(PROPIETARIO)
            if old == manifiesto['archivos'][PROPIETARIO]:
                raise ValidationError('Cambió un libro propietario sin actualizar el Consolidado; falta recálculo de origen.')
        with transaction.atomic():
            actual = OrchestrationRule.objects.select_for_update().get(pk=regla.pk)
            if not actual.is_active or actual.condition_json != config:
                return {'estado': 'configuracion_cambio'}
            firma = digest({'partidas': semilla['records'], 'contenido': doc['contenido']})
            if firma == config.get('contenido_digest'):
                actual.condition_json = {**config, 'ultimo_origen': manifiesto, 'estado': 'sin_cambios',
                    'error': '', 'ultima_revision': timezone.now().isoformat()}
                actual.save(update_fields=['condition_json', 'updated_at'])
                return {'estado': 'sin_cambios', 'referencia_id': config['referencia_id']}
            # El cierre toma este lock antes de los presupuestos; conservar el mismo orden.
            cierre = OrchestrationRule.objects.select_for_update().filter(code='financial_month_close').first()
            ref = guardar_referencia(user, ejercicio=2027, version='REVISADO', documento=doc)
            plan = planificar_actualizacion(semilla, ref.pk)
            resultado = aplicar_actualizacion(user, semilla=semilla, referencia_id=ref.pk, plan_digest=digest(plan))
            if cierre and cierre.condition_json.get('referencia_id') == config['referencia_id']:
                cierre.condition_json = {**cierre.condition_json, 'referencia_id': ref.pk}
                cierre.save(update_fields=['condition_json', 'updated_at'])
            actual.condition_json = {**config, 'ultimo_origen': manifiesto, 'referencia_id': ref.pk,
                'contenido_digest': firma, 'estado': 'actualizado', 'resultado': resultado,
                'error': '', 'ultima_revision': timezone.now().isoformat()}
            actual.save(update_fields=['condition_json', 'updated_at'])
            return {'estado': 'actualizado', **resultado}
    except (ValidationError, PermissionDenied, get_user_model().DoesNotExist) as exc:
        estado = 'revision_pendiente'
        error = '; '.join(exc.messages) if isinstance(exc, ValidationError) else 'Responsable sin autorización vigente.'
        with transaction.atomic():
            actual = OrchestrationRule.objects.select_for_update().get(pk=regla.pk)
            if actual.condition_json == config:
                actual.condition_json = {**config, 'estado': estado, 'error': error,
                    'ultima_revision': timezone.now().isoformat()}
                actual.save(update_fields=['condition_json', 'updated_at'])
        return {'estado': estado, 'error': error}
