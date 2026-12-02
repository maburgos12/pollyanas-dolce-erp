"""Discover then consume the existing pilot through real authenticated boundaries."""
import json
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import SimpleTestCase, TransactionTestCase, override_settings
from rest_framework.test import APIClient

from api import ai_gateway_business_reads as business, ai_gateway_services as gateway
from core.models import AuditLog, Sucursal, UserModuleAccess, UserProfile
from orquestacion import tests_cli_reads as fixtures
from orquestacion import tests_agent_business_reads as native
from orquestacion.services import cli_reads


KEYS = {'erp.read_sales', 'erp.read_inventory_differences'}


class PilotContextDiscoveryTests(SimpleTestCase):
    def test_native_agent_context_finds_shared_pilot_without_permission_changes(self):
        from orquestacion.services.agent_runtime import Goal, build_agent_context
        agent = SimpleNamespace(context_files_json=[])
        with patch('orquestacion.services.agent_runtime._resolve_goal_agent', return_value=agent):
            context = build_agent_context(Goal(goal_type='pilot_awareness', objective='Descubrir'),
                                          base_dir=Path(__file__).resolve().parents[1])
        self.assertIn('AGENTS.md', context.loaded_files)
        for key in KEYS:
            self.assertIn(key, context.context_markdown)
        self.assertIn('READ_PILOT_DISCOVERY.md', context.context_markdown)


@override_settings(AI_AGENT_READ_ENABLED=True)
class PilotDiscoveryTests(TransactionTestCase):
    day, month = fixtures.ReadCommandTests.day, fixtures.ReadCommandTests.month
    setUp = fixtures.ReadCommandTests.setUp
    facts = fixtures.ReadCommandTests.facts
    case = fixtures.ReadCommandTests.case
    run_turn = native.BusinessReadTests.run_turn

    def client_for(self, user):
        client = APIClient()
        client.force_authenticate(user)
        return client

    def invoke(self, key='erp.read_sales', arguments=None, user=None):
        return self.client_for(user or self.actor).post(
            f'/api/ai-gateway/tools/{key}/invoke/',
            {'arguments': arguments if arguments is not None else
             {'start_date': '2026-11-30', 'end_date': '2026-11-30', 'branch': 'CLI-A'}}, format='json')

    def test_gateway_and_native_discovery_offer_the_same_contracts(self):
        client = self.client_for(self.actor)
        manifest = client.get('/api/ai-gateway/manifest/').json()
        offered = {tool['key']: tool for tool in manifest['tools']}
        self.assertTrue(KEYS <= offered.keys())
        knowledge = business.knowledge(self.actor)
        self.assertTrue(KEYS <= {row['key'] for row in knowledge['capabilities']})
        discovered = business.invoke(user=self.actor, tool_key='knowledge.discover', arguments={'keys': sorted(KEYS)})
        contracts = discovered['result']['payload']['tools']
        for row in contracts:
            self.assertEqual(row['argument_schema'], offered[row['key']]['argument_schema'])
            self.assertFalse(row['argument_schema']['additionalProperties'])
        spec = client.get('/api/ai-gateway/openapi/?profile=dg').json()
        for key in KEYS:
            self.assertIn(f'/api/ai-gateway/tools/{key}/invoke/', spec['paths'])

    def test_http_and_native_use_cli_sources_without_duplicate_readers(self):
        self.facts(); case = self.case()
        sales = self.invoke()
        self.assertEqual(sales.status_code, 200)
        self.assertEqual(sales.json()['tool']['key'], 'erp.read_sales')
        self.assertEqual(Decimal(sales.json()['result']['payload']['amount_mxn']), Decimal('0.30'))
        self.assertIsNone(sales.json()['result']['payload']['total_tickets'])
        args = {'month': '2026-10', 'branch': 'CLI-A', 'limit': 1}
        inventory = business.invoke(user=self.actor, tool_key='erp.read_inventory_differences', arguments=args)
        self.assertEqual(inventory['result']['payload']['items'][0]['id'], case.pk)
        self.assertEqual(inventory['scope']['resolved_branch_ids'], [self.branch.pk])
        self.assertEqual(AuditLog.objects.filter(action='ERP_CLI_READ').count(), 2)

    def test_other_identity_and_revoked_identity_cannot_discover_or_read(self):
        other = get_user_model().objects.create_superuser(username='other-brain', password=None)
        self.assertFalse(KEYS & {row['key'] for row in gateway.list_allowed_tools(other)})
        self.assertEqual(business.allowed_keys(other), [])
        with patch.object(cli_reads, '_sales', side_effect=AssertionError('must not read')):
            self.assertEqual(self.invoke(user=other).status_code, 403)
            get_user_model().objects.filter(pk=self.actor.pk).update(is_active=False)
            self.assertFalse(KEYS & {row['key'] for row in gateway.list_allowed_tools(self.actor)})
            self.assertEqual(self.invoke().status_code, 403)

    def test_current_report_permission_and_branch_scope_are_enforced(self):
        self.facts()
        UserProfile.objects.filter(user=self.actor).update(modo_captura_sucursal=True)
        self.assertEqual(self.invoke(arguments={'start_date':'2026-11-30','end_date':'2026-11-30'}).json()['scope']['resolved_branch_ids'], [self.branch.pk])
        self.assertEqual(self.invoke(arguments={'branch': 'CLI-B'}).status_code, 403)
        get_user_model().objects.filter(pk=self.actor.pk).update(is_superuser=False, is_staff=False)
        UserModuleAccess.objects.create(user=self.actor, module='reportes', access='none')
        self.assertFalse(KEYS & {row['key'] for row in gateway.list_allowed_tools(self.actor)})
        self.assertEqual(self.invoke().status_code, 403)

    def test_arguments_cannot_supply_identity_sql_or_write_flags(self):
        for args in ({'actor':self.actor.username}, {'sql':'SELECT secret'}, {'apply':True}, []):
            with self.subTest(args=args):
                self.assertEqual(self.invoke(arguments=args).status_code, 400)
        client = self.client_for(self.actor)
        for body in ([], {'arguments':{}, 'actor':self.actor.username}, {'arguments':None}):
            with self.subTest(body=body):
                response = client.post('/api/ai-gateway/tools/erp.read_sales/invoke/', body, format='json')
                self.assertEqual(response.status_code, 400)
        self.assertFalse(AuditLog.objects.filter(action='ERP_CLI_READ', payload__status='ok').exists())

    def test_http_retains_read_only_database_guard_and_safe_failure(self):
        def mutate(**kwargs):
            Sucursal.objects.filter(pk=self.branch.pk).update(nombre='forbidden')
        with patch.object(cli_reads, 'get_sales_range', side_effect=mutate):
            result = self.invoke()
        self.assertEqual(result.status_code, 503)
        self.assertNotIn('result', result.json())
        self.assertNotIn('UPDATE', str(result.json()))
        self.branch.refresh_from_db()
        self.assertEqual(self.branch.nombre, 'Centro')
        self.assertTrue(AuditLog.objects.filter(action='ERP_CLI_READ', payload__status='failed').exists())

    def test_missing_inventory_source_is_unknown(self):
        response = self.invoke('erp.read_inventory_differences', {'month':'2020-01','branch':'CLI-A'})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()['result']['status'], 'unavailable')
        self.assertIsNone(response.json()['result']['payload']['run'])

    def test_inventory_reader_changes_invalidate_knowledge_version(self):
        original = business.Path.read_bytes
        before = business.knowledge(self.actor)['version']
        def changed_source(path):
            data = original(path)
            return data + b'\n# revised reader' if path.name == 'services_inventory_audit_report.py' else data
        with patch.object(business.Path, 'read_bytes', changed_source):
            self.assertNotEqual(before, business.knowledge(self.actor)['version'])

    @override_settings(AI_GATEWAY_ASSETS_ENABLED=False, AI_AGENT_READ_MODEL='gpt-6.1-sol', OPENAI_API_KEY='fake')
    def test_native_brain_discovers_consumes_and_reuses_evidence(self):
        from orquestacion.services.agent_read_runtime import can_project_read_message
        self.facts()
        key = 'erp.read_sales'
        args = {'start_date':'2026-11-30','end_date':'2026-11-30','branch':'CLI-A'}
        result = self.run_turn('Ventas de Centro', [
            native.response(native.call('erp_discover_capabilities', {'keys':[key]})),
            native.response(native.call('erp_read_sales', args, 2)),
            native.response(native.call('erp_read_sales', args, 3)), 'natural'])
        self.assertEqual(result.assistant_text, 'Consulta verificada.')
        self.assertEqual(AuditLog.objects.filter(action='ERP_CLI_READ').count(), 1)
        self.assertTrue(json.loads(self.requests[-1]['input'][-1]['output'])['already_consulted'])
        answer = self.messages[1]; answer.refresh_from_db()
        self.assertTrue(can_project_read_message(answer))
        get_user_model().objects.filter(pk=self.actor.pk).update(is_superuser=False, is_staff=False)
        UserModuleAccess.objects.create(user=self.actor, module='reportes', access='none')
        self.assertFalse(can_project_read_message(answer))
