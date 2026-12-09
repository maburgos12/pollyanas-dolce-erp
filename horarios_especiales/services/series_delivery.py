"""Durable approved closure events. Never creates art, sends Telegram or calls Meta."""
import json
from datetime import timedelta

from django.db import transaction
from django.utils import timezone

from horarios_especiales.models import HoursSeriesDelivery, SolicitudHorarioEspecial
from horarios_especiales.services.rules import validate_rule_payload
from horarios_especiales.services.story_planner import MarketingError, ROOT, encode

PATH = ROOT + '/series/reconcile'


def current(obj, event):
    # Employee deactivation does not revoke operational hours in the ERP resolver.
    return (obj.approved_at and not obj.cancelled_at and obj.approved_by_id
        and obj.approved_by_id == event['hours_approved_by_id']
        and obj.approved_at.isoformat() == event['hours_approved_at']
        and obj.canonical_payload == event['canonical_payload']
        and obj.status in ('APROBADO','EJECUTADO','FALLIDO') and not validate_rule_payload(obj.canonical_payload)
        and obj.audit_entries.filter(action='APPROVED',payload_json__revision=event['erp_revision_digest']).exists())


def closure_payload(obj):
    payload = obj.canonical_payload
    rules = payload.get('rules', [])
    if (validate_rule_payload(payload) or not rules or any(
            rule.get('closed_all_day') is not True or rule.get('time_windows') != []
            or set(rule)-{'kind','start_date','end_date','weekdays','closed_all_day','time_windows'} for rule in rules)):
        return None
    event = {'request_id':obj.pk,'erp_revision_digest':payload['revision'], 'canonical_payload':payload,
             'hours_approved_by_id':obj.approved_by_id,'hours_approved_at':obj.approved_at.isoformat(),'active':True}
    return event if current(obj,event) else None


def advance(marketing, *, revocations_only=False):
    now = timezone.now()
    if not revocations_only:
        # The reconciliation budget is independent of Telegram's art delivery budget.
        for obj in SolicitudHorarioEspecial.objects.filter(approved_at__isnull=False,cancelled_at__isnull=True,
                status__in=('APROBADO','EJECUTADO','FALLIDO')).select_related('approved_by').iterator(chunk_size=100):
            if not obj.approved_by_id:continue
            event = closure_payload(obj)
            if event:
                HoursSeriesDelivery.objects.get_or_create(request=obj,revision=event['erp_revision_digest'],
                    defaults={'body':encode(event).decode(),'next_attempt_at':now})
    for pk in HoursSeriesDelivery.objects.order_by('pk').values_list('pk',flat=True).iterator(chunk_size=100):
        with transaction.atomic():
            delivery = HoursSeriesDelivery.objects.select_for_update(skip_locked=True).filter(pk=pk).first()
            if delivery is None:continue
            obj = SolicitudHorarioEspecial.objects.select_for_update().get(pk=delivery.request_id)
            event = json.loads(delivery.body)
            if event['active'] and not current(obj,event):
                event['active'] = False
                delivery.body = encode(event).decode()
                delivery.acknowledged = False
                delivery.next_attempt_at = now
                delivery.save(update_fields=['body','acknowledged','next_attempt_at'])
            if delivery.acknowledged or delivery.next_attempt_at > now or revocations_only and event['active']:continue
            try:
                reply = marketing.request('POST',PATH,delivery.body.encode())
                if (reply.get('event_key') != f"{obj.pk}:{delivery.revision}"
                        or reply.get('erp_revision_digest') != delivery.revision or reply.get('active') is not event['active']
                        or any(not isinstance(reply.get(k),list) or any(not isinstance(x,str) for x in reply[k])
                               for k in ('cancelled_post_ids','pending_remote_post_ids'))):
                    raise MarketingError('invalid_series_receipt',retryable=True)
                delivery.acknowledged = True
                delivery.receipt = reply
                delivery.error_code = ''
            except MarketingError as exc:
                delivery.error_code = str(exc)[:100]
            delivery.next_attempt_at = now + timedelta(minutes=1)
            delivery.save(update_fields=['acknowledged','receipt','error_code','next_attempt_at'])
            return True  # one remote request per tick; preserve the bot polling deadline
    return False
