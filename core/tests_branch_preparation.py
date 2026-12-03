from datetime import date
from django.test import TestCase
from core.models import Sucursal, sucursales_operativas_q


class BranchPreparationTests(TestCase):
    def test_preparation_does_not_count_as_operating(self):
        branch = Sucursal(codigo='NARANJO', nombre='Sucursal Naranjo', activa=True)
        branch.en_preparacion = True
        self.assertFalse(branch.esta_operativa(date(2026, 12, 2)))

    def prepared(self):
        return Sucursal.objects.create(codigo='NARANJO', nombre='Sucursal Naranjo', en_preparacion=True)

    def command(self, **kwargs):
        from django.core.management import call_command
        from io import StringIO
        output = StringIO()
        call_command('preparar_sucursal_point', codigo='NARANJO', stdout=output, **kwargs)
        return output.getvalue()

    def test_prepared_is_selectable_by_hr_but_not_network(self):
        from core.branch_catalog import canonical_point_network_branch_qs, resolver_sucursal_por_texto
        branch = self.prepared()
        self.assertEqual(resolver_sucursal_por_texto('Naranjo'), branch)
        self.assertTrue(Sucursal.objects.filter(activa=True, pk=branch.pk).exists())
        self.assertFalse(Sucursal.objects.filter(sucursales_operativas_q(), pk=branch.pk).exists())
        self.assertNotIn(branch, canonical_point_network_branch_qs())

    def test_prepare_dryrun_creation_and_idempotence(self):
        from core.models import AuditLog
        self.command(nombre='Sucursal Naranjo')
        self.assertFalse(Sucursal.objects.filter(codigo='NARANJO').exists())
        self.command(nombre='Sucursal Naranjo', apply=True)
        branch = Sucursal.objects.get(codigo='NARANJO')
        self.assertTrue(branch.en_preparacion)
        self.assertTrue(branch.activa)
        self.assertIsNone(branch.fecha_apertura)
        self.command(apply=True)
        self.assertEqual(AuditLog.objects.filter(model='core.Sucursal', object_id=str(branch.pk)).count(), 1)

    def test_cannot_prepare_existing_operating_branch(self):
        from django.core.management.base import CommandError
        Sucursal.objects.create(codigo='NARANJO', nombre='Sucursal Naranjo')
        with self.assertRaises(CommandError):
            self.command(apply=True)

    def test_activation_preserves_identity_and_sync_mapping(self):
        from core.branch_catalog import canonical_point_network_branch_qs, canonical_point_active_branch_qs
        from core.models import AuditLog
        from pos_bridge.models import PointBranch
        from pos_bridge.services.sync_service import PointSyncService
        branch = self.prepared()
        from rrhh.models import Empleado
        employee = Empleado.objects.create(nombre='Persona preparación', sucursal_ref=branch)
        point = PointBranch.objects.create(external_id='real-point', name=branch.nombre)
        self.command(activar=True, point_id=point.external_id, fecha_apertura='2026-12-04')
        branch.refresh_from_db()
        self.assertTrue(branch.en_preparacion)
        self.command(activar=True, point_id=point.external_id, fecha_apertura='2026-12-04', apply=True)
        branch.refresh_from_db()
        point.refresh_from_db()
        self.assertFalse(branch.en_preparacion)
        self.assertEqual(point.erp_branch_id, branch.pk)
        employee.refresh_from_db()
        self.assertEqual(employee.sucursal_ref_id, branch.pk)
        self.assertNotIn(branch, canonical_point_network_branch_qs(date(2026,12,3)))
        self.assertIn(branch, canonical_point_network_branch_qs(date(2026,12,4)))
        self.assertNotIn(branch, canonical_point_active_branch_qs())
        service = PointSyncService.__new__(PointSyncService)
        updated = service._upsert_branch({'external_id':point.external_id, 'name':point.name, 'status':point.status})
        self.assertEqual(updated.erp_branch_id, branch.pk)
        self.command(activar=True, point_id=point.external_id, fecha_apertura='2026-12-04', apply=True)
        self.assertEqual(AuditLog.objects.filter(model='core.Sucursal', object_id=str(branch.pk)).count(), 1)

    def test_activation_rejects_missing_inactive_or_conflicting_point(self):
        from django.core.management.base import CommandError
        from pos_bridge.models import PointBranch
        branch = self.prepared()
        other = Sucursal.objects.create(codigo='OTHER', nombre='Otra')
        point = PointBranch.objects.create(external_id='real-point', name=branch.nombre, status=PointBranch.STATUS_INACTIVE)
        for options in ({}, {'point_id':'missing','fecha_apertura':'2026-12-04'}, {'point_id':point.external_id,'fecha_apertura':'2026-12-04'}):
            with self.subTest(options=options), self.assertRaises(CommandError):
                self.command(activar=True, apply=True, **options)
        point.status = PointBranch.STATUS_ACTIVE
        point.erp_branch = other
        point.save()
        with self.assertRaises(CommandError):
            self.command(activar=True, apply=True, point_id=point.external_id, fecha_apertura='2026-12-04')
        point.erp_branch = None
        point.save()
        PointBranch.objects.create(external_id='conflict',name='Otro Point',erp_branch=branch)
        with self.assertRaises(CommandError):
            self.command(activar=True, apply=True, point_id=point.external_id, fecha_apertura='2026-12-04')
        branch.refresh_from_db()
        self.assertTrue(branch.en_preparacion)

    def test_activation_cannot_change_opening(self):
        from django.core.management.base import CommandError
        from pos_bridge.models import PointBranch
        branch = self.prepared()
        point = PointBranch.objects.create(external_id='real-point', name=branch.nombre)
        self.command(activar=True, apply=True, point_id=point.external_id, fecha_apertura='2026-12-04')
        with self.assertRaises(CommandError):
            self.command(activar=True, apply=True, point_id=point.external_id, fecha_apertura='2026-12-05')

    def test_branch_change_invalidates_after_commit(self):
        from unittest.mock import patch
        with patch('core.signals.bump_cache_scopes') as bump:
            with self.captureOnCommitCallbacks(execute=True):
                branch = self.prepared()
                bump.assert_not_called()
            bump.assert_called_with('ventas', 'dashboard', 'inventario')
            bump.reset_mock()
            with self.captureOnCommitCallbacks(execute=True):
                branch.delete()
            bump.assert_called_with('ventas', 'dashboard', 'inventario')

    def test_forecast_denominators_and_selector_exclude_preparation(self):
        from django.test import RequestFactory
        from ventas.views import _selected_branch_ids
        from ventas.services.pronostico_engine import calcular_pronostico
        from ventas.services.proyecciones_engine import calcular_proyeccion_operativa
        branch = self.prepared()
        operating = Sucursal.objects.create(codigo='MATRIZ',nombre='Matriz')
        future = Sucursal.objects.create(codigo='FUTURE',nombre='Futura',fecha_apertura=date(2027,1,1))
        self.assertNotIn(branch.pk, _selected_branch_ids(RequestFactory().get('/')))
        for engine in (calcular_pronostico, calcular_proyeccion_operativa):
            with self.subTest(engine=engine.__name__):
                from unittest.mock import patch
                with patch('ventas.services.proyecciones_engine._selected_recipe_ids', return_value=set()):
                    result = engine(date(2026,12,4),date(2026,12,5))
                self.assertEqual(result['resumen']['n_sucursales'], 1)

    def test_migration_marks_only_exact_unlinked_candidate_and_is_idempotent(self):
        import importlib
        from django.apps import apps
        from django.db import connection
        from types import SimpleNamespace
        from core.models import AuditLog
        from pos_bridge.models import PointBranch
        branch = Sucursal.objects.create(codigo='NARANJO',nombre='Sucursal Naranjo')
        migration = importlib.import_module('core.migrations.0027_sucursal_en_preparacion')
        editor = SimpleNamespace(connection=connection)
        migration.preparar_naranjo(apps, editor)
        branch.refresh_from_db()
        self.assertTrue(branch.en_preparacion)
        migration.preparar_naranjo(apps, editor)
        self.assertEqual(AuditLog.objects.filter(model='core.Sucursal', object_id=str(branch.pk)).count(),1)
        branch.en_preparacion = False
        branch.fecha_apertura = date(2026,12,4)
        branch.save()
        migration.preparar_naranjo(apps, editor)
        branch.refresh_from_db()
        self.assertFalse(branch.en_preparacion)
        branch.fecha_apertura = None
        branch.save()
        PointBranch.objects.create(external_id='linked', name=branch.nombre, erp_branch=branch)
        migration.preparar_naranjo(apps, editor)
        branch.refresh_from_db()
        self.assertFalse(branch.en_preparacion)

    def test_inventory_keeps_cedis_and_excludes_prepared_network(self):
        from pos_bridge.services.daily_inventory_close_service import DailyInventoryCloseService
        branch = self.prepared()
        cedis, _ = Sucursal.objects.get_or_create(codigo='CEDIS',defaults={'nombre':'CEDIS'})
        service = DailyInventoryCloseService.__new__(DailyInventoryCloseService)
        self.assertEqual(service._target_branches(date(2026,12,3)), [cedis])
        branch.en_preparacion = False
        branch.fecha_apertura = date(2026,12,4)
        branch.save()
        self.assertEqual(set(service._target_branches(date(2026,12,4))), {branch,cedis})

    def test_benchmark_excludes_preparation_even_explicitly(self):
        from reportes.services_investment_projects import _benchmark_sucursales_activas
        branch = self.prepared()
        for ids in (None, [branch.pk]):
            with self.subTest(ids=ids):
                result = _benchmark_sucursales_activas(ids)
                self.assertNotIn(branch.pk, result['sucursales_incluidas'])

    def test_discovery_preserves_preparation_and_prepare_is_still_idempotent(self):
        from pos_bridge.models import PointBranch
        from pos_bridge.services.sync_service import PointSyncService
        branch = self.prepared()
        service = PointSyncService.__new__(PointSyncService)
        point = service._upsert_branch({'external_id':'discovered','name':branch.nombre,'status':PointBranch.STATUS_ACTIVE})
        self.assertEqual(point.erp_branch_id,branch.pk)
        branch.refresh_from_db()
        self.assertTrue(branch.en_preparacion)
        self.command(apply=True)
        branch.refresh_from_db()
        self.assertTrue(branch.en_preparacion)

    def test_prepare_rejects_mismatched_name(self):
        from django.core.management.base import CommandError
        self.prepared()
        with self.assertRaises(CommandError):
            self.command(nombre='Otra sucursal', apply=True)

    def test_hr_assignment_api_includes_prepared(self):
        from types import SimpleNamespace
        from django.test import RequestFactory
        from rrhh.views_html import asignacion_sucursales_api
        import json
        branch = self.prepared()
        request = RequestFactory().get('/')
        request.user = SimpleNamespace(is_authenticated=True)
        response = asignacion_sucursales_api(request)
        self.assertIn(branch.pk, [row['id'] for row in json.loads(response.content)['results']])

    def test_activation_receipt_matches_dryrun_apply_and_audit(self):
        import json
        from core.models import AuditLog
        from pos_bridge.models import PointBranch
        branch = self.prepared()
        point = PointBranch.objects.create(external_id='real-point', name=branch.nombre)
        options = {'activar': True, 'point_id': point.external_id, 'fecha_apertura': '2026-12-04'}
        receipt = json.loads(self.command(**options))
        self.assertEqual(receipt, {
            'modo': 'DRY-RUN', 'codigo': branch.codigo, 'sucursal_id': branch.pk,
            'nombre': branch.nombre, 'antes': {'activa': True, 'en_preparacion': True, 'fecha_apertura': None},
            'despues': {'activa': True, 'en_preparacion': False, 'fecha_apertura': '2026-12-04'},
            'point_external_id': point.external_id, 'cambios': True,
        })
        branch.refresh_from_db()
        point.refresh_from_db()
        self.assertTrue(branch.en_preparacion)
        self.assertIsNone(branch.fecha_apertura)
        self.assertIsNone(point.erp_branch_id)
        self.assertFalse(AuditLog.objects.filter(model='core.Sucursal',object_id=str(branch.pk)).exists())
        applied = json.loads(self.command(apply=True, **options))
        self.assertEqual(applied, {**receipt, 'modo': 'APLICADO'})
        audit = AuditLog.objects.get(model='core.Sucursal', object_id=str(branch.pk))
        self.assertEqual(audit.payload, {'command': 'preparar_sucursal_point', **applied})
        repeated = json.loads(self.command(apply=True, **options))
        self.assertFalse(repeated['cambios'])
        self.assertEqual(repeated['antes'], repeated['despues'])
        self.assertEqual(repeated['sucursal_id'], branch.pk)

    def test_creation_receipt_has_id_only_after_apply(self):
        import json
        dryrun = json.loads(self.command(nombre='Sucursal Naranjo'))
        self.assertIsNone(dryrun['sucursal_id'])
        self.assertIsNone(dryrun['antes'])
        self.assertTrue(dryrun['despues']['en_preparacion'])
        applied = json.loads(self.command(nombre='Sucursal Naranjo', apply=True))
        self.assertEqual(applied['sucursal_id'], Sucursal.objects.get(codigo='NARANJO').pk)
        self.assertEqual(applied['despues'], dryrun['despues'])
