import json
from datetime import timedelta
from unittest.mock import Mock,patch
from django.contrib.auth.models import User
from django.test import TestCase
from django.utils import timezone
from horarios_especiales.models import SolicitudHorarioEspecial,HorarioEspecialBitacora
from horarios_especiales.services.rules import rule_revision


class SeriesDeliveryTests(TestCase):
    def setUp(self):
        self.actor=User.objects.create_user(username='synthetic-series-owner',is_active=True)
        payload={'schema_version':2,'locations':[{'branch_id':5,'branch_code':'TUNEL','branch_name':'El Túnel'}], 'rules':[{'kind':'weekly','start_date':'2026-12-08','weekdays':[1],'closed_all_day':True,'time_windows':[]}], 'reason':'Cierre semanal','source_channel':'telegram'}
        payload['revision']=rule_revision(payload)
        self.obj=SolicitudHorarioEspecial.objects.create(raw_command='Synthetic test only',canonical_payload=payload,requested_by=self.actor,approved_by=self.actor,approved_at=timezone.now(),status='APROBADO')
        HorarioEspecialBitacora.objects.create(request=self.obj,action='APPROVED',payload_json={'revision':payload['revision']})
        self.client=Mock()
        self.client.request.side_effect=self.reply
    def reply(self,method,path,body):
        event=json.loads(body)
        return {'event_key':f"{event['request_id']}:{event['erp_revision_digest']}",'erp_revision_digest':event['erp_revision_digest'],'active':event['active'],'cancelled_post_ids':['synthetic-ig','synthetic-fb'],'pending_remote_post_ids':[]}
    def advance(self):
        from horarios_especiales.services import series_delivery
        return series_delivery.advance(self.client)
    def test_first_approval_reconciles_without_story_art_or_second_approval(self):
        self.advance()
        self.assertEqual(self.client.request.call_count,1)
        event=json.loads(self.client.request.call_args.args[2]);self.assertEqual(event['canonical_payload'],self.obj.canonical_payload)
        self.assertTrue(event['active']);self.advance();self.assertEqual(self.client.request.call_count,1)
    def test_timeout_reuses_exact_body_until_matching_ack(self):
        from horarios_especiales.services.story_planner import MarketingError
        from horarios_especiales.models import HoursSeriesDelivery
        self.client.request.side_effect=MarketingError('transport_unavailable',retryable=True)
        self.advance();delivery=HoursSeriesDelivery.objects.get();original=delivery.body
        self.assertFalse(delivery.acknowledged)
        delivery.next_attempt_at=timezone.now()-timedelta(seconds=1);delivery.save()
        self.client.request.side_effect=self.reply;self.advance();delivery.refresh_from_db()
        self.assertEqual(delivery.body,original);self.assertTrue(delivery.acknowledged)
    def test_cancelled_request_revokes_even_when_new_creation_is_disabled(self):
        from horarios_especiales.services import series_delivery
        self.advance();self.obj.cancelled_at=timezone.now();self.obj.save()
        series_delivery.advance(self.client,revocations_only=True)
        self.assertFalse(json.loads(self.client.request.call_args.args[2])['active'])
    def test_missing_approval_audit_cannot_emit(self):
        self.obj.audit_entries.all().delete();self.advance();self.client.request.assert_not_called()
    def test_wrong_ack_is_not_success(self):
        from horarios_especiales.models import HoursSeriesDelivery
        self.client.request.side_effect=None;self.client.request.return_value={'active':True}
        self.advance();self.assertFalse(HoursSeriesDelivery.objects.get().acknowledged)
    def test_open_rule_is_not_a_full_day_closure(self):
        self.obj.canonical_payload['rules'][0].update(closed_all_day=False,time_windows=[{'open':'09:00','close':'19:00'}])
        self.obj.save();self.advance();self.client.request.assert_not_called()

from django.test import SimpleTestCase
class SeriesTransportTests(SimpleTestCase):
    def test_signed_client_accepts_only_the_exact_series_path(self):
        from horarios_especiales.services.story_planner import MarketingClient
        response=Mock(status_code=200)
        response.iter_content.return_value=[b'{"event_key":"synthetic"}']
        response.__enter__=Mock(return_value=response);response.__exit__=Mock(return_value=False)
        session=Mock();session.request.return_value=response
        session.__enter__=Mock(return_value=session);session.__exit__=Mock(return_value=False)
        with patch('requests.Session',return_value=session):
            result=MarketingClient('synthetic-secret-key').request('POST','/social-scheduler/hours-story-drafts/series/reconcile',b'{}')
        self.assertEqual(result,{'event_key':'synthetic'})

class SeriesRevocationTests(TestCase):
    setUp = SeriesDeliveryTests.setUp
    reply = SeriesDeliveryTests.reply
    advance = SeriesDeliveryTests.advance
    def test_withdrawn_actor_does_not_reopen_authoritatively_closed_branch(self):
        from horarios_especiales.services import series_delivery
        self.advance();self.actor.is_active=False;self.actor.save()
        series_delivery.advance(self.client,revocations_only=True)
        self.assertTrue(json.loads(self.client.request.call_args.args[2])['active'])
        self.assertEqual(self.client.request.call_count,1)
    def test_changed_revision_revokes_the_original_scope(self):
        from horarios_especiales.services import series_delivery
        self.advance();original=self.obj.canonical_payload.copy()
        self.obj.canonical_payload={};self.obj.save()
        series_delivery.advance(self.client,revocations_only=True)
        event=json.loads(self.client.request.call_args.args[2])
        self.assertFalse(event['active']);self.assertEqual(event['canonical_payload'],original)
    def test_approved_closure_with_already_inactive_actor_is_still_authoritative(self):
        self.actor.is_active=False;self.actor.save();self.advance()
        self.assertEqual(self.client.request.call_count,1)
        self.assertTrue(json.loads(self.client.request.call_args.args[2])['active'])
    def test_real_erp_shape_preserves_open_days_and_tuesday_closure(self):
        payload=self.obj.canonical_payload
        payload['rules'].insert(0,{'kind':'weekly','weekdays':[0,2,3,4,5,6],'start_date':'2026-12-08','time_windows':[{'open':'14:00','close':'22:00'}],'closed_all_day':False})
        payload['revision']=rule_revision(payload);self.obj.save()
        HorarioEspecialBitacora.objects.create(request=self.obj,action='APPROVED',payload_json={'revision':payload['revision']})
        self.advance();self.assertEqual(self.client.request.call_count,1)
        self.assertEqual(json.loads(self.client.request.call_args.args[2])['canonical_payload'],payload)
