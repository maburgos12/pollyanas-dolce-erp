"""Preparación mensual en la agenda existente; IA local sólo comenta y coteja."""
from datetime import date
from uuid import NAMESPACE_URL, uuid5

from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError, PermissionDenied
from django.db import transaction
from django.utils import timezone

from core.audit import log_event
from core.access import can_manage_module
from orquestacion.models import AgentDefinition, AgentTask, OrchestrationRule, OrchestrationRun
from rentabilidad.models import ReferenciaPresupuestoRentabilidad
from rentabilidad.services_cierre_nativo import preparar_cierre
from rentabilidad.views_rentabilidad import _require_manage_rentabilidad

RULE = 'financial_month_close'
ROLES = {'extractor': 'Extracción de fuentes', 'integrador': 'Integración del cierre',
         'analista': 'Análisis financiero', 'auditor': 'Auditoría del cierre', 'coordinador': 'Coordinación FP&A'}


def _permisos(user):
    _require_manage_rentabilidad(user)
    if not can_manage_module(user, 'reportes'):
        raise PermissionDenied('Se requiere gestionar Reportes para consolidar el cierre mensual.')


@transaction.atomic
def configurar_cierre(user, *, referencia_id, enabled=True):
    _permisos(user)
    referencia = ReferenciaPresupuestoRentabilidad.objects.get(pk=referencia_id)
    agentes = {}
    for rol, nombre in ROLES.items():
        agentes[rol], _ = AgentDefinition.objects.get_or_create(code='fpa_'+rol, defaults={
            'name': nombre, 'domain': 'finanzas', 'status': 'active',
            'description': 'Evidencia financiera acotada; sin permisos de escritura operativa.',
            'requires_human_approval_default': True})
    rule, _ = OrchestrationRule.objects.get_or_create(code=RULE, defaults={
        'name': 'Cierre mensual de rentabilidad', 'primary_agent': agentes['coordinador'],
        'secondary_agent': agentes['auditor'], 'trigger_type': 'event',
        'source_event': 'core.month_close.completed', 'action_mode': 'approval_required', 'is_active': False})
    rule.condition_json = {'referencia_id': referencia.pk, 'autor_id': user.pk, 'contrato': 'cierre-rentabilidad-v1'}
    rule.is_active = bool(enabled)
    rule.save(update_fields=['condition_json', 'is_active', 'updated_at'])
    log_event(user, 'cierre_financiero_configurado', 'orquestacion.OrchestrationRule', str(rule.pk),
        {'referencia_id': referencia.pk, 'enabled': rule.is_active})
    return rule


@transaction.atomic
def procesar_cierre_programado(periodo):
    rule = OrchestrationRule.objects.select_for_update().filter(code=RULE, is_active=True).first()
    if not rule:
        return {'status': 'not_configured'}
    config = rule.condition_json
    user = get_user_model().objects.filter(pk=config.get('autor_id'), is_active=True).first()
    if user is None:
        raise ValidationError('El responsable configurado ya no está activo.')
    _permisos(user)
    referencia = ReferenciaPresupuestoRentabilidad.objects.get(pk=config['referencia_id'])
    if referencia.ejercicio != periodo.year:
        return {'status': 'baseline_year_mismatch', 'periodo': periodo.isoformat()}
    # Único consolidador existente; conserva los reales MANUAL y el presupuesto base.
    from reportes.services_presupuesto_real import PresupuestoRealConsolidacionService
    PresupuestoRealConsolidacionService().consolidar(periodo=periodo, version=referencia.version)
    from reportes.services_presupuesto_nativo import actualizar_reales_nativos
    actualizar_reales_nativos(user, periodo=periodo, version=referencia.version)
    revision = preparar_cierre(user, periodo=periodo, referencia_id=referencia.pk)
    run, created = OrchestrationRun.objects.get_or_create(run_key='fpa:'+revision.digest,
        defaults={'rule': rule, 'trigger_source': 'monthly_close', 'status': 'partial',
            'created_by': user, 'finished_at': timezone.now(),
            'context_json': {'revision_id': revision.pk, 'digest': revision.digest},
            'result_summary_json': {'cobertura_completa': revision.contenido['completo'],
                'estado_financiero': 'AUDIT_PENDING', 'pendientes': revision.contenido['pendientes']}})
    if not created:
        return {'status': run.status, 'revision_id': revision.pk, 'run_id': run.pk, 'created': False}
    from . import local_router
    for rol in ROLES:
        agent = AgentDefinition.objects.get(code='fpa_'+rol, status='active')
        tarea = AgentTask.objects.create(run=run, agent=agent, task_type='financial_month_close.'+rol,
            title=ROLES[rol]+f' · {periodo:%m/%Y}',
            status='resolved' if rol in ('extractor', 'integrador') else 'pending',
            input_payload={'revision_id': revision.pk, 'digest': revision.digest},
            output_payload={'revision_id': revision.pk, 'estado': 'AUDIT_PENDING'})
        if rol not in ('analista', 'auditor'):
            continue
        controles = revision.contenido['controles']
        if rol == 'auditor':
            pares = [{'expected': c['esperado'], 'actual': c['nativo']} for c in controles if c['nativo'] is not None]
            if not pares:
                tarea.status = 'blocked'; tarea.resolution_note = 'Faltan importes para el cotejo.'
                tarea.save(update_fields=['status', 'resolution_note', 'updated_at']); continue
            kind, data = 'verify', {'rows': pares}
        else:
            kind = 'summary'
            # Sólo cifras agregadas y estados; nunca datos nominales ni archivos.
            data = {'text': 'Cierre '+str(periodo)+' '+revision.digest+'; presupuesto operativo '+str(
                revision.contenido['resultado_operativo_presupuesto'])+'; real '+str(
                revision.contenido['resultado_operativo_real'])+'; pendientes: '+str(len(revision.contenido['pendientes']))+
                '. Una desviación favorable no demuestra ahorro. No decidir precios ni personal.'}
        try:
            recibo = local_router.submit(agent=agent.code, kind=kind, data=data,
                request_id=str(uuid5(NAMESPACE_URL, 'fpa:'+revision.digest+':'+rol)))
            tarea.output_payload = {'revision_id': revision.pk, 'local_task_id': recibo['id'],
                'local_digest': local_router._digest({'agent': agent.code, 'kind': kind, 'data': data}),
                'estado': 'LOCAL_PENDING', 'limite': 'Cotejo/narrativa; no sustituye dictamen financiero independiente.'}
        except ValueError as exc:
            tarea.status = 'blocked'
            tarea.output_payload = {'revision_id': revision.pk, 'estado': 'LOCAL_PENDING', 'error': str(exc)}
        tarea.save(update_fields=['status', 'output_payload', 'updated_at'])
    return {'status': run.status, 'revision_id': revision.pk, 'run_id': run.pk, 'created': True}


@transaction.atomic
def sincronizar_recibo(local):
    """Consume el recibo validado del router; nunca emite un dictamen financiero."""
    from rentabilidad.services_cierre_nativo import vigente
    from . import local_router
    tarea = AgentTask.objects.select_for_update(of=('self',)).select_related('run__rule', 'run__created_by').filter(
        run__rule__code=RULE, agent_id=local.agent_id,
        task_type__in=['financial_month_close.analista', 'financial_month_close.auditor'],
        output_payload__local_task_id=local.pk).first()
    if tarea is None:
        return
    config = tarea.run.context_json
    from rentabilidad.models import RevisionCierreRentabilidad
    revision = RevisionCierreRentabilidad.objects.select_related('referencia_presupuesto').filter(
        pk=config.get('revision_id'), digest=config.get('digest')).first()
    payload = local.input_payload
    firma = local_router._digest({'agent': local.agent.code, 'kind': payload['kind'], 'data': payload['data']})
    valido = (revision is not None and local.task_type == local_router.TASK
        and tarea.input_payload == {'revision_id': revision.pk, 'digest': revision.digest}
        and tarea.output_payload.get('local_digest') == firma
        and local.run.context_json.get('digest') == firma)
    responsable = tarea.run.created_by
    try:
        if responsable is None or not responsable.is_active:
            raise PermissionDenied
        _permisos(responsable)
    except PermissionDenied:
        valido = False
    valido = valido and tarea.run.rule.is_active and vigente(revision)
    if valido and local.status == 'resolved':
        try:
            local_router.validate_result(local, local.output_payload.get('result'))
        except (ValueError, TypeError, KeyError):
            valido = False
    tarea.status = ('resolved' if local.status == 'resolved' else
        'blocked' if local.status in ('blocked', 'cancelled') else 'pending') if valido else 'blocked'
    tarea.output_payload = {**tarea.output_payload,
        'estado': 'LOCAL_RESOLVED' if tarea.status == 'resolved' else 'LOCAL_PENDING',
        'recibo_local': local_router.receipt(local) if valido else None,
        'error': '' if valido else 'source_or_authority_changed'}
    tarea.save(update_fields=['status', 'output_payload', 'updated_at'])
    run = OrchestrationRun.objects.select_for_update().get(pk=tarea.run_id)
    roles = list(run.tasks.filter(task_type__in=['financial_month_close.analista',
        'financial_month_close.auditor']).values_list('status', flat=True))
    preparadas = len(roles) == 2 and all(status == 'resolved' for status in roles)
    run.result_summary_json = {**run.result_summary_json, 'recibos_locales_completos': preparadas,
        'estado_financiero': 'AUDIT_PENDING'}
    run.save(update_fields=['result_summary_json'])
    run.tasks.filter(task_type='financial_month_close.coordinador').update(
        status='resolved' if preparadas else 'pending',
        output_payload={'revision_id': config.get('revision_id'), 'digest': config.get('digest'),
            'estado': 'AUDIT_PENDING', 'recibos_locales_completos': preparadas}, updated_at=timezone.now())
