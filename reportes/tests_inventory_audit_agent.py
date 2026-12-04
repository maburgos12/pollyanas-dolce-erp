from contextlib import nullcontext
from datetime import date
from decimal import Decimal
from io import StringIO
from types import SimpleNamespace
from unittest.mock import patch

from django.core.management import call_command
from django.test import TestCase
from django.utils import timezone

from django.contrib.auth import get_user_model

from core.models import Notificacion, Sucursal
from logistica.models import (
    DiscrepanciaLogistica,
    ParadaRuta,
    PuntoLogistico,
    RutaCargaChecklist,
    RutaCargaChecklistLinea,
    RutaEntrega,
)
from pos_bridge.models import PointBranch, PointProduct, PointTransferLine
from pos_bridge.services.daily_inventory_break_service import (
    DailyBreakProjection,
    DailyBreakStatus,
)
from reportes.models import ProductInventoryAuditCase, ProductInventoryAuditRun
from rrhh.models import Empleado


class InventoryAuditAgentFixtures:
    @classmethod
    def setUpTestData(cls):
        cls.month = date(2026, 8, 1)
        cls.branch = PointBranch.objects.create(
            external_id="AUDITOR-AGENT-BRANCH",
            name="Sucursal agente auditor",
        )
        cls.product = PointProduct.objects.create(
            external_id="AUDITOR-AGENT-PRODUCT",
            sku="AGENT-001",
            name="Producto agente auditor",
        )
        cls.audit_run = ProductInventoryAuditRun.objects.create(
            month=cls.month,
            status=ProductInventoryAuditRun.Status.READY,
            calculation_fingerprint="a" * 64,
        )

    def make_case(self, **overrides):
        values = {
            "run": self.audit_run,
            "month": self.month,
            "branch": self.branch,
            "product": self.product,
            "opening_point": Decimal("10"),
            "production": Decimal("0"),
            "sales": Decimal("0"),
            "waste": Decimal("0"),
            "transfer_in": Decimal("0"),
            "transfer_out": Decimal("0"),
            "conversion_in": Decimal("0"),
            "conversion_out": Decimal("0"),
            "identified_adjustment": Decimal("0"),
            "expected_closing": Decimal("10"),
            "point_closing": Decimal("9"),
            "difference": Decimal("-1"),
            "movement_status": ProductInventoryAuditCase.MovementStatus.NEEDS_EXPLANATION,
            "calculation_fingerprint": "b" * 64,
            "rebuilt_at": timezone.now(),
        }
        values.update(overrides)
        return ProductInventoryAuditCase.objects.create(**values)


class InventoryAuditAgentModelTests(InventoryAuditAgentFixtures, TestCase):
    def test_case_starts_grouped_without_inventing_assignee(self):
        case = self.make_case()

        self.assertEqual(
            case.attention_level,
            ProductInventoryAuditCase.AttentionLevel.GROUPED,
        )
        self.assertEqual(
            case.responsible_area,
            ProductInventoryAuditCase.ResponsibleArea.ADMINISTRATION,
        )
        self.assertIsNone(case.assigned_to_id)
        self.assertEqual(case.assignment_reason, "")
        self.assertEqual(case.investigation_summary, {})
        self.assertEqual(case.investigation_fingerprint, "")
        self.assertEqual(case.last_notified_fingerprint, "")
        self.assertIsNone(case.investigated_at)


class InventoryAuditAgentServiceTests(InventoryAuditAgentFixtures, TestCase):
    def test_documented_timing_difference_does_not_request_an_individual_explanation(self):
        from reportes.services_inventory_audit_agent import InventoryAuditAgent
        case = self.make_case()
        proof = {'remaining':'0','note':'Desfase de registro acreditado.'}
        with patch('reportes.services_inventory_documentary_reconciliation.read_explanation',return_value=proof):
            result=InventoryAuditAgent().investigate_case(case)
        self.assertEqual(result.attention_level,'GROUPED')
        self.assertIsNone(result.assigned_to_id)
        self.assertEqual(result.summary['missing'],[])
        self.assertIn('traceability_missing',result.summary)
        self.assertIn(proof['note'],result.summary['facts'])

    def test_projection_compares_the_json_that_is_persisted(self):
        from reportes.services_inventory_audit_agent import InventoryAuditAgent
        case = self.make_case(investigation_summary={"rows": [[1, 2]]},
                              investigation_fingerprint="same")
        result = SimpleNamespace(**{key: getattr(case, key) for key in (
            "attention_level", "responsible_area", "assigned_to_id", "assignment_reason")},
            summary={"rows": [(1, 2)]}, fingerprint="same")
        self.assertFalse(InventoryAuditAgent._projection_changed(case, result))
        result.summary = {"rows": [(1, 3)]}
        self.assertTrue(InventoryAuditAgent._projection_changed(case, result))

    def test_received_equal_transfer_needs_no_finalization(self):
        from reportes.services_inventory_audit_agent import InventoryAuditAgent
        transfer = PointTransferLine.objects.create(
            origin_branch=self.branch, destination_branch=self.branch,
            transfer_external_id='RECEIVED', detail_external_id='RECEIVED-1',
            source_hash='8' * 64, registered_at=timezone.now(),
            sent_at=timezone.now(), received_at=timezone.now(),
            item_name=self.product.name, sent_quantity=2, received_quantity=2,
            is_received=True, is_finalized=False)
        self.assertEqual(InventoryAuditAgent._transfer_evidence([transfer.pk]), {})
        transfer.received_at = None
        transfer.save(update_fields=['received_at'])
        self.assertIn('falta acreditar recepción',
                      InventoryAuditAgent._transfer_evidence([transfer.pk])[transfer.pk]['missing'])

    def test_zero_stock_difference_keeps_traceability_separate(self):
        from reportes.services_inventory_audit_agent import InventoryAuditAgent
        case = self.make_case(difference=Decimal('0'), point_closing=Decimal('10'),
                              issue_codes=['INCOMPLETE_TRANSFER'])
        result = InventoryAuditAgent().investigate_case(case)
        self.assertEqual(result.summary['balance_status'], 'BALANCED')
        self.assertEqual(result.summary['traceability_status'], 'PENDING')
        self.assertEqual(result.summary['daily_break'], {})

    def test_missing_closings_identifies_dates_product_and_location(self):
        from reportes.services_inventory_audit_agent import InventoryAuditAgent
        case = self.make_case(movement_status='SOURCE_INCOMPLETE',
                              issue_codes=['SOURCE_INCOMPLETE'],
                              source_trace={'opening': [], 'closing': []})
        result = InventoryAuditAgent().investigate_case(case)
        text = ' '.join(result.summary['missing'])
        self.assertIn('31/07/2026', text)
        self.assertIn('31/08/2026', text)
        self.assertIn(self.product.name, text)
        self.assertIn(self.branch.name, text)
        self.assertEqual(result.summary['balance_status'], 'SOURCE_INCOMPLETE')

    def test_incomplete_transfer_names_actual_folio_and_destination(self):
        from reportes.services_inventory_audit_agent import InventoryAuditAgent
        transfer = PointTransferLine.objects.create(
            origin_branch=self.branch, destination_branch=self.branch,
            transfer_external_id='TEST-TRANSFER', detail_external_id='TEST-LINE',
            source_hash='7' * 64, registered_at=timezone.now(),
            sent_at=timezone.now(), item_name=self.product.name,
            item_code=self.product.sku, sent_quantity=Decimal('1'),
            received_quantity=Decimal('0'), is_received=False, is_finalized=False)
        case = self.make_case(difference=Decimal('0'),
                              issue_codes=['INCOMPLETE_TRANSFER'],
                              source_trace={'transfers': [transfer.pk]})
        result = InventoryAuditAgent().investigate_case(case)
        self.assertIn('TEST-TRANSFER/TEST-LINE', ' '.join(result.summary['facts']))
        self.assertIn(self.branch.name, ' '.join(result.summary['missing']))
        self.assertEqual(result.summary['transfer_evidence'][0]['sent'], '1')
        self.assertFalse(result.summary['transfer_evidence'][0]['received'])

    def test_missing_conversion_origin_retains_exact_source_issue(self):
        from reportes.services_inventory_audit_agent import InventoryAuditAgent
        case = self.make_case(issue_codes=['MISSING_CONVERSION_ORIGIN'],
            source_trace={'source_issues': [{'code': 'MISSING_CONVERSION_ORIGIN',
                'message': 'Conversión Point 987: 414 rebanadas sin producto origen.',
                'source_ids': [987]}]})
        result = InventoryAuditAgent().investigate_case(case)
        self.assertIn('987', ' '.join(result.summary['missing']))
        self.assertIn('414', ' '.join(result.summary['missing']))

    def test_balanced_case_is_not_promoted_by_previous_month(self):
        from reportes.services_inventory_audit_agent import InventoryAuditAgent
        case = self.make_case(difference=Decimal("0"), point_closing=Decimal("10"),
                              movement_status=ProductInventoryAuditCase.MovementStatus.BALANCED)
        agent = InventoryAuditAgent()
        key = (case.product_id, agent._branch_key(case.branch_id, case.branch.erp_branch_id))
        agent._recurrence_cache = {key: 1}
        result = agent.investigate_case(case)
        self.assertEqual(result.attention_level, ProductInventoryAuditCase.AttentionLevel.GROUPED)
        self.assertIsNone(result.assigned_to_id)

    def test_prior_incomplete_or_zero_difference_is_not_stock_recurrence(self):
        from reportes.services_inventory_audit_agent import InventoryAuditAgent
        previous_run = ProductInventoryAuditRun.objects.create(
            month=date(2026, 7, 1), status=ProductInventoryAuditRun.Status.READY,
            calculation_fingerprint="d" * 64,
        )
        prior = self.make_case(run=previous_run, month=previous_run.month,
                              difference=Decimal("0"), calculation_fingerprint="e" * 64)
        current = self.make_case()
        agent = InventoryAuditAgent()
        self.assertEqual(agent._recurrence_count(current), 0)
        prior.difference = Decimal("-1")
        prior.movement_status = ProductInventoryAuditCase.MovementStatus.SOURCE_INCOMPLETE
        prior.save(update_fields=["difference", "movement_status", "updated_at"])
        self.assertEqual(agent._recurrence_count(current), 0)
        rows = list(ProductInventoryAuditCase.objects.filter(pk=current.pk).values(
            "id", "product_id", "branch_id", "branch__erp_branch_id", "source_trace"
        ))
        agent._prepare_month_context(self.month, rows)
        self.assertEqual(agent._recurrence_count(current), 0)

    def test_missing_stock_source_does_not_claim_a_confirmed_difference(self):
        from reportes.services_inventory_audit_agent import InventoryAuditAgent
        case = self.make_case(movement_status=ProductInventoryAuditCase.MovementStatus.SOURCE_INCOMPLETE,
                              issue_codes=["SOURCE_INCOMPLETE"])
        result = InventoryAuditAgent().investigate_case(case)
        self.assertNotIn("diferencia comprobada", " ".join(result.summary["facts"]).lower())

    def test_future_month_is_not_a_previous_stock_recurrence(self):
        from reportes.services_inventory_audit_agent import InventoryAuditAgent
        future_run = ProductInventoryAuditRun.objects.create(
            month=date(2026, 9, 1), status=ProductInventoryAuditRun.Status.READY,
            calculation_fingerprint="d" * 64,
        )
        self.make_case(run=future_run, month=future_run.month, calculation_fingerprint="e" * 64)
        current = self.make_case()
        agent = InventoryAuditAgent()
        self.assertEqual(agent._recurrence_count(current), 0)
        rows = list(ProductInventoryAuditCase.objects.filter(pk=current.pk).values(
            "id", "product_id", "branch_id", "branch__erp_branch_id", "source_trace"
        ))
        agent._prepare_month_context(self.month, rows)
        self.assertEqual(agent._recurrence_count(current), 0)

    def _head(self, *, username, department):
        user = get_user_model().objects.create_user(username=username)
        Empleado.objects.create(
            codigo=f"HEAD-{username}",
            nombre=username,
            departamento=department,
            nivel_organizacional=Empleado.NIVEL_JEFATURA,
            usuario_erp=user,
        )
        return user

    def _logistics_discrepancy(self, *, assigned_to):
        origin_erp = Sucursal.objects.create(codigo="AUD-ORIGIN", nombre="CEDIS prueba")
        destination_erp = Sucursal.objects.create(
            codigo="AUD-DESTINATION",
            nombre="Sucursal destino prueba",
        )
        self.branch.erp_branch = destination_erp
        self.branch.save(update_fields=["erp_branch", "updated_at"])
        origin = PointBranch.objects.create(
            external_id="AUDITOR-AGENT-ORIGIN",
            name="CEDIS prueba",
            erp_branch=origin_erp,
        )
        transfer = PointTransferLine.objects.create(
            origin_branch=origin,
            destination_branch=self.branch,
            erp_origin_branch=origin_erp,
            erp_destination_branch=destination_erp,
            transfer_external_id="37934",
            detail_external_id="532992",
            source_hash="c" * 64,
            registered_at=timezone.now(),
            sent_at=timezone.now(),
            received_at=timezone.now(),
            item_name=self.product.name,
            item_code=self.product.sku,
            requested_quantity=Decimal("2"),
            sent_quantity=Decimal("2"),
            received_quantity=Decimal("1"),
            is_received=True,
            is_finalized=True,
        )
        route = RutaEntrega.objects.create(
            folio="RUT-202608-0029",
            nombre="Ruta auditoría",
            fecha_ruta=self.month,
            created_by=assigned_to,
        )
        point = PuntoLogistico.objects.create(
            sucursal=destination_erp,
            nombre=destination_erp.nombre,
            tipo=PuntoLogistico.TIPO_SUCURSAL,
            latitud=Decimal("25.570000"),
            longitud=Decimal("-108.470000"),
        )
        stop = ParadaRuta.objects.create(ruta=route, punto=point, orden=1)
        checklist = RutaCargaChecklist.objects.create(ruta=route)
        line = RutaCargaChecklistLinea.objects.create(
            checklist=checklist,
            parada=stop,
            point_transfer_line=transfer,
            transfer_external_id=transfer.transfer_external_id,
            detail_external_id=transfer.detail_external_id,
            source_hash=transfer.source_hash,
            item_code=self.product.sku,
            item_name=self.product.name,
            erp_origin_branch=origin_erp,
            erp_destination_branch=destination_erp,
            cantidad_solicitada=Decimal("2"),
            cantidad_enviada_esperada=Decimal("2"),
            cantidad_cargada=Decimal("2"),
            estatus=RutaCargaChecklistLinea.ESTATUS_CARGADA,
        )
        discrepancy = DiscrepanciaLogistica.objects.create(
            ruta=route,
            parada=stop,
            linea_carga=line,
            origen=DiscrepanciaLogistica.ORIGEN_RECEPCION,
            cantidad_enviada=Decimal("2"),
            cantidad_cargada=Decimal("2"),
            cantidad_recibida=Decimal("1"),
            motivo="diferencia_recepcion_point",
            estado=DiscrepanciaLogistica.ESTADO_ACLARACION_SOLICITADA,
            asignado_a=assigned_to,
            creado_por=assigned_to,
        )
        return transfer, discrepancy

    def test_validated_zero_load_explains_administrative_return_without_closing_case(self):
        from reportes.services_inventory_audit_agent import InventoryAuditAgent
        reviewer = get_user_model().objects.create_user(username='load-reviewer')
        transfer, discrepancy = self._logistics_discrepancy(assigned_to=reviewer)
        transfer.received_quantity = Decimal('0')
        transfer.is_finalized = False
        transfer.save(update_fields=['received_quantity', 'is_finalized'])
        line = discrepancy.linea_carga
        line.cantidad_cargada = Decimal('0')
        line.estatus = RutaCargaChecklistLinea.ESTATUS_FALTANTE
        line.save(update_fields=['cantidad_cargada', 'estatus'])
        discrepancy.origen = DiscrepanciaLogistica.ORIGEN_CARGA
        discrepancy.cantidad_cargada = Decimal('0')
        discrepancy.cantidad_recibida = None
        discrepancy.estado = DiscrepanciaLogistica.ESTADO_VALIDADA_REAL
        discrepancy.revisado_por = reviewer
        discrepancy.revisado_en = timezone.now()
        discrepancy.save()
        case = self.make_case(difference=Decimal('0'), point_closing=Decimal('10'),
            issue_codes=['TRANSFER_QUANTITY_MISMATCH'],
            source_trace={'transfers': [transfer.pk], 'source_issues': [{
                'code': 'TRANSFER_QUANTITY_MISMATCH', 'source_ids': [transfer.pk],
                'message': 'Diferencia de cantidades Point con retorno administrativo.'}]})
        result = InventoryAuditAgent().investigate_case(case)
        evidence = result.summary['transfer_evidence'][0]
        self.assertEqual(evidence.get('validated_no_load_discrepancy_id'), discrepancy.pk)
        self.assertIn('no se cargó', evidence['fact'])
        self.assertNotIn('custodia física', evidence['fact'])
        self.assertNotIn('Diferencia de cantidades Point', ' '.join(result.summary['missing']))
        self.assertIn('aprobación', evidence['missing'])
        self.assertEqual(result.summary['related_logistics_discrepancy_ids'], [])
        self.assertEqual(result.summary['traceability_status'], 'PENDING')
        case.refresh_from_db()
        self.assertEqual(case.movement_status, 'NEEDS_EXPLANATION')
        agent = InventoryAuditAgent()
        rows = list(ProductInventoryAuditCase.objects.filter(pk=case.pk).values(
            'id', 'product_id', 'branch_id', 'branch__erp_branch_id', 'source_trace'))
        agent._prepare_month_context(self.month, rows)
        self.assertEqual(agent.investigate_case(case).summary['transfer_evidence'],
                         result.summary['transfer_evidence'])
        for field, invalid_value in [('received_quantity', Decimal('1')),
                                     ('is_received', False),
                                     ('is_cancelled', True), ('received_at', None)]:
            with self.subTest(transfer_field=field):
                original = getattr(transfer, field)
                setattr(transfer, field, invalid_value)
                transfer.save(update_fields=[field])
                self.assertIsNone(InventoryAuditAgent()._transfer_evidence([transfer.pk])[
                    transfer.pk].get('validated_no_load_discrepancy_id'))
                setattr(transfer, field, original)
                transfer.save(update_fields=[field])
        for field, invalid_value in [('estado', DiscrepanciaLogistica.ESTADO_PENDIENTE_JEFE),
                                     ('revisado_por', None), ('revisado_en', None),
                                     ('cantidad_cargada', Decimal('1')),
                                     ('cantidad_recibida', Decimal('1')),
                                     ('cantidad_enviada', Decimal('3')),
                                     ('origen', DiscrepanciaLogistica.ORIGEN_RECEPCION)]:
            with self.subTest(field=field):
                original = getattr(discrepancy, field)
                setattr(discrepancy, field, invalid_value)
                discrepancy.save()
                self.assertIsNone(InventoryAuditAgent()._transfer_evidence([transfer.pk])[
                    transfer.pk].get('validated_no_load_discrepancy_id'))
                setattr(discrepancy, field, original)
                discrepancy.save()
        line.cantidad_cargada = Decimal('1')
        line.save(update_fields=['cantidad_cargada'])
        self.assertIsNone(InventoryAuditAgent()._transfer_evidence([transfer.pk])[
            transfer.pk].get('validated_no_load_discrepancy_id'))
        line.cantidad_cargada = Decimal('0')
        line.save(update_fields=['cantidad_cargada'])
        DiscrepanciaLogistica.objects.create(
            ruta=discrepancy.ruta, parada=discrepancy.parada, linea_carga=line,
            origen=DiscrepanciaLogistica.ORIGEN_CARGA,
            cantidad_enviada=transfer.sent_quantity, cantidad_cargada=Decimal('0'),
            motivo='sin_stock', creado_por=reviewer)
        self.assertIsNone(InventoryAuditAgent()._transfer_evidence([transfer.pk])[
            transfer.pk].get('validated_no_load_discrepancy_id'))

    def test_point_history_explains_conversion_without_inventing_destination(self):
        case = self.make_case(
            opening_point=Decimal("23"),
            production=Decimal("518"),
            transfer_in=Decimal("2"),
            transfer_out=Decimal("533"),
            conversion_in=Decimal("2"),
            conversion_out=Decimal("10"),
            identified_adjustment=Decimal("4"),
            expected_closing=Decimal("6"),
            point_closing=Decimal("6"),
            difference=Decimal("0"),
            movement_status=ProductInventoryAuditCase.MovementStatus.BALANCED,
            source_trace={
                "point_history": {
                    "coverage_status": "COMPLETE",
                    "conversion_in": "2",
                    "conversion_out": "10",
                    "expected_closing": "6",
                    "point_closing": "6",
                    "unexplained_remainder": "0",
                    "movement_ids": [1, 2, 3, 4, 5, 6],
                    "movement_ids_by_category": {
                        "conversion_in": [2],
                        "conversion_out": [5],
                    },
                    "unknown_movement_ids": [],
                    "aggregate_comparison": {
                        "identified_adjustment": {
                            "aggregate": "0.0000",
                            "point_history": "4.0000",
                            "difference": "4.0000",
                        },
                        "conversion_out": {
                            "aggregate": "0.0000",
                            "point_history": "10.0000",
                            "difference": "10.0000",
                        }
                    },
                }
            },
        )

        from reportes.services_inventory_audit_agent import InventoryAuditAgent

        result = InventoryAuditAgent().investigate_case(case)

        facts = " ".join(result.summary["facts"])
        self.assertIn("10 piezas de salida por conversión", facts)
        self.assertIn("2 piezas de entrada por conversión", facts)
        self.assertIn("cierre de 6", facts)
        self.assertIn("reporte agregado no incluyó 10", facts.lower())
        self.assertIn(
            "historial point registra 4 piezas de ajustes de inventario",
            facts.lower(),
        )
        self.assertFalse(
            any("destino" in item.lower() for item in result.summary["hypotheses"])
        )
        self.assertNotIn("rebanadas", facts.lower())
        self.assertEqual(
            result.summary["point_history"],
            case.source_trace["point_history"],
        )
        self.assertEqual(result.summary["daily_break"], {})
        self.assertEqual(result.summary["missing"], [])

    @patch(
        "reportes.management.commands.investigate_inventory_audit_cases."
        "InventoryAuditMaterializer"
    )
    @patch(
        "reportes.management.commands.investigate_inventory_audit_cases."
        "PointHttpSessionClient"
    )
    @patch(
        "reportes.management.commands.investigate_inventory_audit_cases."
        "point_account_session_lock",
        return_value=nullcontext(True),
    )
    def test_command_refreshes_point_only_for_discrepant_cases(
        self,
        _lock,
        client_class,
        materializer_class,
    ):
        discrepant = self.make_case()
        self.make_case(
            branch=PointBranch.objects.create(
                external_id="AUDITOR-BALANCED-BRANCH",
                name="Sucursal conciliada",
            ),
            difference=Decimal("0"),
            point_closing=Decimal("10"),
            movement_status=ProductInventoryAuditCase.MovementStatus.BALANCED,
            calculation_fingerprint="c" * 64,
        )
        client = client_class.return_value.__enter__.return_value
        client.get_stock_history.return_value = [
            {
                "FK_Movimiento": 501,
                "Movimiento": "AJUSTE SALIDA INVENTARIO",
                "Fecha": "2026-08-10T10:00:00-07:00",
                "Cantidad": -1,
                "Existencia_anterior": 10,
                "Existencia_nueva": 9,
                "Cancelado": False,
            }
        ]
        output = StringIO()

        call_command(
            "investigate_inventory_audit_cases",
            month="2026-08",
            refresh_point_history=True,
            stdout=output,
        )

        client.login.assert_called_once_with()
        client.get_stock_history.assert_called_once_with(
            discrepant.product.external_id,
            discrepant.branch.external_id,
            movements=500,
        )
        reconcile = (
            materializer_class.return_value.reconcile_existing_cases_from_point_history
        )
        reconcile.assert_called_once_with(
            self.month,
            case_ids=[discrepant.id],
        )
        materializer_class.return_value.rebuild.assert_not_called()
        self.assertIn("historiales=1", output.getvalue())

    @patch(
        "reportes.management.commands.investigate_inventory_audit_cases."
        "PointHttpSessionClient"
    )
    def test_command_dry_run_never_calls_point(self, client_class):
        self.make_case()

        call_command(
            "investigate_inventory_audit_cases",
            month="2026-08",
            refresh_point_history=True,
            dry_run=True,
            stdout=StringIO(),
        )

        client_class.assert_not_called()

    def test_exact_transfer_relation_reuses_logistics_owner(self):
        logistics_owner = self._head(
            username="jefatura.logistica",
            department=Empleado.DEP_LOGISTICA,
        )
        transfer, discrepancy = self._logistics_discrepancy(
            assigned_to=logistics_owner
        )
        case = self.make_case(
            issue_codes=["TRANSFER_QUANTITY_MISMATCH"],
            source_trace={"transfers": [transfer.id]},
        )

        from reportes.services_inventory_audit_agent import InventoryAuditAgent

        result = InventoryAuditAgent().investigate_case(case)

        self.assertEqual(
            result.attention_level,
            ProductInventoryAuditCase.AttentionLevel.HIGH,
        )
        self.assertEqual(
            result.responsible_area,
            ProductInventoryAuditCase.ResponsibleArea.LOGISTICS,
        )
        self.assertEqual(result.assigned_to_id, discrepancy.asignado_a_id)
        self.assertEqual(
            result.summary["related_logistics_discrepancy_ids"],
            [discrepancy.id],
        )
        self.assertTrue(
            any("RUT-202608-0029" in fact for fact in result.summary["facts"])
        )

    def test_ambiguous_area_candidates_leave_person_unassigned(self):
        self._head(
            username="jefatura.produccion.1",
            department=Empleado.DEP_PRODUCCION,
        )
        self._head(
            username="jefatura.produccion.2",
            department=Empleado.DEP_PRODUCCION,
        )
        case = self.make_case(
            issue_codes=["MISSING_CONVERSION_ORIGIN"],
            conversion_in=Decimal("12"),
        )

        from reportes.services_inventory_audit_agent import InventoryAuditAgent

        result = InventoryAuditAgent().investigate_case(case)

        self.assertEqual(
            result.attention_level,
            ProductInventoryAuditCase.AttentionLevel.HIGH,
        )
        self.assertEqual(
            result.responsible_area,
            ProductInventoryAuditCase.ResponsibleArea.PRODUCTION,
        )
        self.assertIsNone(result.assigned_to_id)
        self.assertIn("más de una jefatura", result.assignment_reason.lower())

    def test_source_incomplete_is_grouped_without_per_product_assignment(self):
        self._head(
            username="jefatura.administracion",
            department=Empleado.DEP_ADMINISTRACION,
        )
        case = self.make_case(
            movement_status=ProductInventoryAuditCase.MovementStatus.SOURCE_INCOMPLETE,
            issue_codes=["SOURCE_INCOMPLETE"],
        )

        from reportes.services_inventory_audit_agent import InventoryAuditAgent

        result = InventoryAuditAgent().investigate_case(case)

        self.assertEqual(
            result.attention_level,
            ProductInventoryAuditCase.AttentionLevel.GROUPED,
        )
        self.assertEqual(
            result.responsible_area,
            ProductInventoryAuditCase.ResponsibleArea.ADMINISTRATION,
        )
        self.assertIsNone(result.assigned_to_id)
        self.assertIn("fuente", " ".join(result.summary["missing"]).lower())

    def test_minor_difference_stays_grouped_without_individual_assignment(self):
        self._head(
            username="jefatura.administracion.menores",
            department=Empleado.DEP_ADMINISTRACION,
        )
        case = self.make_case(difference=Decimal("-1"))

        from reportes.services_inventory_audit_agent import InventoryAuditAgent

        result = InventoryAuditAgent().investigate_case(case)

        self.assertEqual(
            result.attention_level,
            ProductInventoryAuditCase.AttentionLevel.GROUPED,
        )
        self.assertIsNone(result.assigned_to_id)
        self.assertIn("sin asignación individual", result.assignment_reason.lower())

    def test_recurrence_in_another_month_promotes_case_to_high_attention(self):
        previous_month = date(2026, 7, 1)
        previous_run = ProductInventoryAuditRun.objects.create(
            month=previous_month,
            status=ProductInventoryAuditRun.Status.READY,
            calculation_fingerprint="d" * 64,
        )
        self.make_case(
            run=previous_run,
            month=previous_month,
            calculation_fingerprint="e" * 64,
        )
        current = self.make_case(difference=Decimal("-1"))

        from reportes.services_inventory_audit_agent import InventoryAuditAgent

        result = InventoryAuditAgent().investigate_case(current)

        self.assertEqual(
            result.attention_level,
            ProductInventoryAuditCase.AttentionLevel.HIGH,
        )
        self.assertEqual(result.summary["recurrence_count"], 1)

    @patch("reportes.services_inventory_audit_agent.DailyInventoryBreakService")
    def test_run_month_investigates_only_canonical_point_branch(self, service_class):
        erp_branch = Sucursal.objects.create(
            codigo="AUD-CANONICAL",
            nombre="Sucursal canónica",
        )
        self.branch.erp_branch = erp_branch
        self.branch.save(update_fields=["erp_branch", "updated_at"])
        canonical_branch = PointBranch.objects.create(
            external_id="8",
            name="Sucursal canónica",
            erp_branch=erp_branch,
        )
        legacy_case = self.make_case(branch=self.branch)
        canonical_case = self.make_case(
            branch=canonical_branch,
            calculation_fingerprint="c" * 64,
        )

        service_class.return_value.build_month.side_effect = lambda _month, cases: {
            case.id: DailyBreakProjection(
                status=DailyBreakStatus.INSUFFICIENT_EVIDENCE,
                last_matching_checkpoint=None,
                first_mismatch_checkpoint=None,
                minimum=None,
                maximum=None,
                movement_ids_by_source={},
                warnings=("Sin cortes diarios.",),
            )
            for case in cases
        }

        from reportes.services_inventory_audit_agent import InventoryAuditAgent

        result = InventoryAuditAgent().run_month(self.month)

        legacy_case.refresh_from_db()
        canonical_case.refresh_from_db()
        self.assertEqual(result["total"], 1)
        self.assertIsNone(legacy_case.investigated_at)
        self.assertIsNotNone(canonical_case.investigated_at)
        processed_cases = service_class.return_value.build_month.call_args.args[1]
        self.assertEqual([case.id for case in processed_cases], [canonical_case.id])

    def test_second_equal_run_does_not_duplicate_notification(self):
        logistics_owner = self._head(
            username="jefatura.logistica.idempotente",
            department=Empleado.DEP_LOGISTICA,
        )
        transfer, _discrepancy = self._logistics_discrepancy(
            assigned_to=logistics_owner
        )
        case = self.make_case(
            issue_codes=["TRANSFER_QUANTITY_MISMATCH"],
            source_trace={"transfers": [transfer.id]},
        )

        from reportes.services_inventory_audit_agent import InventoryAuditAgent

        first = InventoryAuditAgent().run_month(self.month)
        second = InventoryAuditAgent().run_month(self.month)

        case.refresh_from_db()
        self.assertEqual(first["notifications"], 1)
        self.assertEqual(second["notifications"], 0)
        self.assertEqual(case.assigned_to_id, logistics_owner.id)
        self.assertEqual(case.last_notified_fingerprint, case.investigation_fingerprint)
        self.assertEqual(
            Notificacion.objects.filter(
                objeto_tipo="reportes.ProductInventoryAuditCaseGroup",
            ).count(),
            1,
        )

    def test_bounded_refresh_is_idempotent_without_notifications(self):
        owner = self._head(username="refresh-logistica", department=Empleado.DEP_LOGISTICA)
        transfer, _ = self._logistics_discrepancy(assigned_to=owner)
        case = self.make_case(issue_codes=["TRANSFER_QUANTITY_MISMATCH"],
                              source_trace={"transfers": [transfer.id]})
        from reportes.services_inventory_audit_agent import InventoryAuditAgent
        first = InventoryAuditAgent().run_month(self.month, case_ids=[case.pk], notify=False)
        second = InventoryAuditAgent().run_month(self.month, case_ids=[case.pk], notify=False)
        self.assertEqual(first["total"], 1)
        self.assertEqual(first["notifications"], 0)
        self.assertEqual(second["updated"], 0)
        self.assertEqual(second["notifications"], 0)
        self.assertEqual(InventoryAuditAgent().run_month(self.month, case_ids=[], notify=False)["total"], 0)
        case.refresh_from_db()
        self.assertFalse(case.last_notified_fingerprint)
        self.assertFalse(Notificacion.objects.filter(objeto_tipo="reportes.ProductInventoryAuditCaseGroup").exists())

    def test_multiple_high_cases_for_same_owner_create_one_grouped_notification(self):
        production_owner = self._head(
            username="jefatura.produccion.resumen",
            department=Empleado.DEP_PRODUCCION,
        )
        second_product = PointProduct.objects.create(
            external_id="AUDITOR-AGENT-PRODUCT-2",
            sku="AGENT-002",
            name="Segundo producto agente auditor",
        )
        first = self.make_case(
            issue_codes=["MISSING_CONVERSION_ORIGIN"],
            conversion_in=Decimal("12"),
        )
        second = self.make_case(
            product=second_product,
            issue_codes=["MISSING_CONVERSION_ORIGIN"],
            conversion_in=Decimal("8"),
            calculation_fingerprint="f" * 64,
        )

        from reportes.services_inventory_audit_agent import InventoryAuditAgent

        result = InventoryAuditAgent().run_month(self.month)

        first.refresh_from_db()
        second.refresh_from_db()
        notification = Notificacion.objects.get(
            objeto_tipo="reportes.ProductInventoryAuditCaseGroup"
        )
        self.assertEqual(result["notifications"], 1)
        self.assertEqual(notification.usuario_id, production_owner.id)
        self.assertIn("2 diferencias", notification.mensaje)
        self.assertEqual(first.last_notified_fingerprint, first.investigation_fingerprint)
        self.assertEqual(second.last_notified_fingerprint, second.investigation_fingerprint)

    @patch("reportes.services_inventory_audit_agent.DailyInventoryBreakService")
    def test_dry_run_writes_nothing(self, service_class):
        case = self.make_case(
            issue_codes=["MISSING_CONVERSION_ORIGIN"],
            conversion_in=Decimal("12"),
        )
        service_class.return_value.build_month.return_value = {
            case.id: DailyBreakProjection(
                status=DailyBreakStatus.FOUND,
                last_matching_checkpoint=None,
                first_mismatch_checkpoint=None,
                minimum=Decimal("8"),
                maximum=Decimal("8"),
                movement_ids_by_source={},
                warnings=(),
            )
        }
        before = {
            "attention_level": case.attention_level,
            "responsible_area": case.responsible_area,
            "assigned_to_id": case.assigned_to_id,
            "investigation_summary": case.investigation_summary,
            "investigation_fingerprint": case.investigation_fingerprint,
            "investigated_at": case.investigated_at,
        }

        from reportes.services_inventory_audit_agent import InventoryAuditAgent

        result = InventoryAuditAgent().run_month(self.month, dry_run=True)

        case.refresh_from_db()
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["high"], 1)
        self.assertEqual(
            {
                "attention_level": case.attention_level,
                "responsible_area": case.responsible_area,
                "assigned_to_id": case.assigned_to_id,
                "investigation_summary": case.investigation_summary,
                "investigation_fingerprint": case.investigation_fingerprint,
                "investigated_at": case.investigated_at,
            },
            before,
        )
        self.assertFalse(Notificacion.objects.exists())
        service_class.return_value.build_month.assert_called_once()
        InventoryAuditAgent().run_month(self.month)
        case.refresh_from_db()
        self.assertEqual(case.investigation_summary["daily_break"]["status"], "FOUND")

        service_class.return_value.build_month.side_effect = RuntimeError("fuente temporal")
        with self.assertLogs(
            "reportes.services_inventory_audit_agent", level="ERROR"
        ):
            failed = InventoryAuditAgent().run_month(self.month)
        repeated = InventoryAuditAgent().run_month(self.month)

        case.refresh_from_db()
        self.assertEqual(failed["total"], 1)
        self.assertEqual(
            case.investigation_summary["daily_break"]["status"],
            "INSUFFICIENT_EVIDENCE",
        )
        self.assertTrue(case.investigation_summary["daily_break"]["warnings"])
        self.assertEqual(repeated["updated"], 0)
        self.assertEqual(repeated["notifications"], 0)
