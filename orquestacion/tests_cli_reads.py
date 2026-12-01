"""Private CLI against real synthetic PostgreSQL sources; no live Point or model."""
import json
from datetime import date
from decimal import Decimal
from io import StringIO
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.core.cache import cache
from django.core.management import call_command, get_commands, CommandError
from django.db import connection, transaction
from django.test import SimpleTestCase, TransactionTestCase, override_settings
from django.utils import timezone

from core.models import AuditLog, Sucursal, UserModuleAccess, UserProfile
from pos_bridge.models import PointBranch, PointProduct
from reportes.models import (
    AnalyticRefreshWindow, FactVentaDiaria, ProductInventoryAuditCase,
    ProductInventoryAuditRun, ProductInventoryDocumentaryEvent,
)


class ReadCommandDiscoveryTests(SimpleTestCase):
    def test_command_is_discoverable(self):
        self.assertIn('erp_read', get_commands())


@override_settings(AI_AGENT_READ_ENABLED=True)
class ReadCommandTests(TransactionTestCase):
    day = date(2026, 11, 30)
    month = date(2026, 10, 1)

    def setUp(self):
        cache.clear()
        self.branch = Sucursal.objects.create(codigo='CLI-A', nombre='Centro')
        self.other = Sucursal.objects.create(codigo='CLI-B', nombre='Norte')
        self.point = PointBranch.objects.create(pk=900001, external_id='CLI-POINT-A', name='Point Centro', erp_branch=self.branch)
        self.point_other = PointBranch.objects.create(pk=900002, external_id='CLI-POINT-B', name='Point Norte', erp_branch=self.other)
        self.actor = get_user_model().objects.create_superuser(username='cli-director', password=None)
        UserProfile.objects.create(user=self.actor, sucursal=self.branch)
        setting = override_settings(AI_AGENT_PILOT_USER_ID=self.actor.pk)
        setting.enable(); self.addCleanup(setting.disable)
        self.product = PointProduct.objects.create(external_id='CLI-P', sku='CLI-P', name='Pastel de prueba')
        now = timezone.now()
        self.run = ProductInventoryAuditRun.objects.create(month=self.month, status='READY',
            calculation_fingerprint='a'*64, rebuilt_at=now, last_successful_rebuild_at=now)

    def invoke(self, kind='sales', *extra, actor=None):
        stream = StringIO()
        args = ['--from','2026-11-30','--to','2026-11-30'] if kind == 'sales' else ['--month','2026-10']
        call_command('erp_read',kind,'--actor',actor or self.actor.username,*args,*extra,'--json',stdout=stream)
        return json.loads(stream.getvalue())

    def facts(self):
        for code, branch, amount in [('A',self.branch,'0.10'),('B',self.branch,'0.20'),('C',self.other,'7.77')]:
            FactVentaDiaria.objects.create(fecha=self.day,sucursal=branch,producto_clave=code,
                cantidad=1,venta_total=Decimal(amount),source_kind=FactVentaDiaria.SOURCE_V2)

    def case(self, **changes):
        data = dict(run=self.run,month=self.month,branch=self.point,product=self.product,
            opening_point=10,production=0,sales=0,waste=0,transfer_in=0,transfer_out=0,
            conversion_in=0,conversion_out=0,identified_adjustment=0,expected_closing=10,
            point_closing=9,difference=-1,movement_status='NEEDS_EXPLANATION',
            calculation_fingerprint='b'*64,rebuilt_at=timezone.now())
        data.update(changes)
        return ProductInventoryAuditCase.objects.create(**data)

    def test_sales_decimal_source_and_exact_branch(self):
        self.facts()
        data = self.invoke('sales','--branch','CLI-A')
        self.assertEqual(Decimal(data['result']['amount_mxn']),Decimal('0.30'))
        self.assertEqual(data['result']['source'],'v2_fact')
        self.assertIsNone(data['result']['total_tickets'])
        self.assertTrue(data['result']['branch_sum_matches'])
        self.assertEqual([r['branch_id'] for r in data['result']['branches']],[self.branch.pk])
        self.assertEqual(data['mode'],'READ')
        self.assertEqual(AuditLog.objects.filter(action='ERP_CLI_READ',object_id='sales').count(),1)

    def test_all_branch_total_and_absent_data(self):
        empty=self.invoke()
        self.assertEqual(empty['result']['status'],'no_data')
        self.assertIsNone(empty['result']['amount_mxn'])
        self.facts()
        self.assertEqual(Decimal(self.invoke()['result']['amount_mxn']),Decimal('8.07'))

    def test_dirty_analytic_source_is_not_published_as_current(self):
        self.facts()
        AnalyticRefreshWindow.objects.create(dataset=AnalyticRefreshWindow.DATASET_SALES,
            date_from=self.day,date_to=self.day,status=AnalyticRefreshWindow.STATUS_PENDING)
        data=self.invoke()['result']
        self.assertEqual(data['status'],'no_data')
        self.assertIsNone(data['amount_mxn'])
        self.assertFalse(data['coverage_accepted'])

    def test_nonparticipant_inactive_disabled_and_missing_actor_are_denied(self):
        stranger=get_user_model().objects.create_superuser(username='cli-other',password=None)
        for username in (stranger.username,'missing-actor'):
            with self.subTest(username=username),self.assertRaises(CommandError):self.invoke(actor=username)
        with override_settings(AI_AGENT_READ_ENABLED=False),self.assertRaises(CommandError):self.invoke()
        get_user_model().objects.filter(pk=self.actor.pk).update(is_active=False)
        with self.assertRaises(CommandError):self.invoke()

    def test_report_permission_is_required_for_both_reads(self):
        get_user_model().objects.filter(pk=self.actor.pk).update(is_superuser=False,is_staff=False)
        UserModuleAccess.objects.create(user=self.actor,module='reportes',access='none')
        for kind in ('sales','inventory-differences'):
            with self.subTest(kind=kind),self.assertRaises(CommandError):self.invoke(kind)

    def test_capture_scope_forces_assigned_branch_and_denies_other(self):
        self.facts();self.case();self.case(branch=self.point_other)
        UserProfile.objects.filter(user=self.actor).update(modo_captura_sucursal=True)
        data=self.invoke()['result']
        self.assertEqual(Decimal(data['amount_mxn']),Decimal('0.30'))
        rows=self.invoke('inventory-differences')['result']['items']
        self.assertEqual(len(rows),1)
        self.assertEqual(rows[0]['erp_branch_id'],self.branch.pk)
        for kind in ('sales','inventory-differences'):
            with self.subTest(kind=kind),self.assertRaises(CommandError):self.invoke(kind,'--branch','CLI-B')
        UserProfile.objects.filter(user=self.actor).update(sucursal=None)
        with self.assertRaises(CommandError):self.invoke()

    def test_ambiguous_and_unknown_branch_do_not_read(self):
        Sucursal.objects.create(codigo='CLI-C',nombre='Centro')
        for token in ('Centro','missing','CLI'):
            with self.subTest(token=token),self.assertRaises(CommandError):self.invoke('sales','--branch',token)

    def test_invalid_filters_and_write_options_are_rejected(self):
        for options in [('--from','2026-12-01'),('--to','2028-01-01'),('--from','2026-02-30')]:
            with self.subTest(options=options),self.assertRaises(CommandError):self.invoke('sales',*options)
        for options in [('--month','2026-13'),('--month','2026-1'),('--limit','0'),('--limit','101'),('--page','0')]:
            with self.subTest(options=options),self.assertRaises(CommandError):self.invoke('inventory-differences',*options)
        with self.assertRaises((CommandError,TypeError)):self.invoke('sales','--sql','UPDATE anything')
        with self.assertRaises((CommandError,TypeError)):self.invoke('sales','--apply')

    def test_inventory_nulls_and_run_freshness_are_preserved(self):
        self.case(movement_status='SOURCE_INCOMPLETE',issue_codes=['SOURCE_INCOMPLETE'],source_trace={})
        self.run.status='SOURCE_INCOMPLETE';self.run.partial_published=True
        self.run.save(update_fields=['status','partial_published'])
        data=self.invoke('inventory-differences')['result']
        self.assertEqual(data['status'],'source_incomplete')
        self.assertTrue(data['partial'])
        row=data['items'][0]
        self.assertIsNone(row['difference']);self.assertIsNone(row['opening']);self.assertIsNone(row['closing'])
        self.assertEqual(row['physical_status'],'NOT_AVAILABLE')
        self.assertEqual(row['movement_status'],'SOURCE_INCOMPLETE')

    def test_empty_incomplete_month_is_not_balanced(self):
        self.run.status='SOURCE_INCOMPLETE';self.run.last_successful_rebuild_at=None
        self.run.save(update_fields=['status','last_successful_rebuild_at'])
        result=self.invoke('inventory-differences')['result']
        self.assertEqual(result['status'],'source_incomplete')
        self.assertEqual(result['items'],[])
        self.assertTrue(result['stale'])
        data=self.invoke('inventory-differences','--month','2020-01')['result']
        self.assertEqual(data['status'],'unavailable');self.assertIsNone(data['run'])

    def test_zero_difference_does_not_close_traceability_or_documentary_state(self):
        case=self.case(difference=0,point_closing=10)
        result=self.invoke('inventory-differences')['result']['items'][0]
        self.assertEqual(Decimal(result['difference']),0)
        self.assertEqual(result['movement_status'],'NEEDS_EXPLANATION')
        self.assertEqual(result['physical_status'],'NOT_AVAILABLE')
        self.assertEqual(result['documentary_status'],'PENDING')
        ProductInventoryDocumentaryEvent.objects.create(month=self.month,branch=self.point,product=self.product,
            action='CLOSE',source_fingerprint='c'*64,evidence={},actor=self.actor)
        row=self.invoke('inventory-differences')['result']['items'][0]
        self.assertEqual(row['documentary_status'],'CLOSED')
        self.assertEqual(row['movement_status'],'NEEDS_EXPLANATION')
        case.refresh_from_db();self.assertEqual(case.movement_status,'NEEDS_EXPLANATION')

    def test_inventory_uses_erp_id_domain_and_stable_pages(self):
        first=self.case();second=self.case(branch=self.point_other)
        a=self.invoke('inventory-differences','--limit','1')['result']
        b=self.invoke('inventory-differences','--limit','1','--page','2')['result']
        self.assertEqual(a['items'][0]['id'],first.pk);self.assertEqual(b['items'][0]['id'],second.pk)
        self.assertTrue(a['truncated']);self.assertEqual(a['next_page'],2);self.assertIsNone(b['next_page'])
        scoped=self.invoke('inventory-differences','--branch','CLI-B')['result']['items']
        self.assertEqual([r['point_branch_id'] for r in scoped],[self.point_other.pk])
        with self.assertRaises(CommandError):self.invoke('inventory-differences','--branch',str(self.point_other.pk))

    def test_sources_and_operational_tables_are_unchanged(self):
        self.facts();self.case()
        before={'sales':list(FactVentaDiaria.objects.values()),'cases':list(ProductInventoryAuditCase.objects.values()),
                'runs':list(ProductInventoryAuditRun.objects.values())}
        self.invoke();self.invoke('inventory-differences')
        self.assertEqual(before['sales'],list(FactVentaDiaria.objects.values()))
        self.assertEqual(before['cases'],list(ProductInventoryAuditCase.objects.values()))
        self.assertEqual(before['runs'],list(ProductInventoryAuditRun.objects.values()))
        from orquestacion.models import AgentTask
        from core.models import Notificacion
        self.assertFalse(AgentTask.objects.exists());self.assertFalse(Notificacion.objects.exists())

    def test_database_blocks_accidental_write_by_reader(self):
        from orquestacion.services import cli_reads
        def mutate(**kwargs):
            Sucursal.objects.filter(pk=self.branch.pk).update(nombre='forbidden')
        stream=StringIO()
        with patch.object(cli_reads,'get_sales_range',side_effect=mutate),self.assertRaises(CommandError):
            call_command('erp_read','sales','--actor',self.actor.username,'--from','2026-11-30','--to','2026-11-30',stdout=stream)
        self.assertEqual(stream.getvalue(),'')
        self.branch.refresh_from_db();self.assertEqual(self.branch.nombre,'Centro')
        self.assertEqual(AuditLog.objects.filter(action='ERP_CLI_READ',payload__status='failed').count(),1)

    def test_fresh_revocation_after_snapshot_prevents_output(self):
        from orquestacion.services import cli_reads
        original=cli_reads.get_sales_range
        def revoke(**kwargs):
            other=connection.copy(alias='cli-independent-revocation')
            try:
                with other.cursor() as c:c.execute('UPDATE auth_user SET is_active=false WHERE id=%s',[self.actor.pk])
            finally:other.close()
            return original(**kwargs)
        stream=StringIO()
        with patch.object(cli_reads,'get_sales_range',side_effect=revoke),self.assertRaises(CommandError):
            call_command('erp_read','sales','--actor',self.actor.username,'--from','2026-11-30','--to','2026-11-30',stdout=stream)
        self.assertEqual(stream.getvalue(),'')

    def test_nested_transaction_is_rejected_without_weakening_read_guard(self):
        with transaction.atomic(),self.assertRaises(CommandError):self.invoke()

    def test_changed_scope_after_snapshot_prevents_output(self):
        from orquestacion.services import cli_reads
        original=cli_reads.get_sales_range
        def change_scope(**kwargs):
            other=connection.copy(alias='cli-independent-scope-change')
            try:
                with other.cursor() as c:
                    c.execute('UPDATE core_userprofile SET modo_captura_sucursal=true, sucursal_id=%s WHERE user_id=%s',
                              [self.other.pk,self.actor.pk])
            finally:other.close()
            return original(**kwargs)
        with patch.object(cli_reads,'get_sales_range',side_effect=change_scope),self.assertRaises(CommandError):
            self.invoke()
        self.assertTrue(AuditLog.objects.filter(action='ERP_CLI_READ',payload__status='denied').exists())

    def test_different_summary_and_grouped_source_cannot_certify_branch_sum(self):
        from orquestacion.services import cli_reads
        self.facts()
        original=cli_reads.get_sales_range_grouped
        def different_source(**kwargs):
            result=original(**kwargs)
            return {**result,'source_detail':'changed-source-contract'}
        with patch.object(cli_reads,'get_sales_range_grouped',side_effect=different_source):
            result=self.invoke()['result']
        self.assertEqual(result['status'],'source_mismatch')
        self.assertIsNone(result['branch_sum_matches'])
        self.assertEqual(result['branches'],[])
