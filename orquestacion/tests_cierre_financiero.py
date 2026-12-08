"""Agenda financiera: sin duplicar cron, cortes, inferencia ni autoridad."""
from datetime import date
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import TestCase

from rentabilidad.tests_referencia_presupuesto import libro_sintetico
from rentabilidad.services_referencia_presupuesto import leer_referencia, guardar_referencia
from orquestacion.models import AgentTask, OrchestrationRun
from orquestacion.services.cierre_financiero import configurar_cierre, procesar_cierre_programado
from orquestacion.services import local_router


class CierreFinancieroProgramadoTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.user = get_user_model().objects.create_superuser('fpa_sintetico', password='fixture')
        cls.ref = guardar_referencia(cls.user, ejercicio=2027, version='ORIGINAL',
            documento=leer_referencia(libro_sintetico(), ejercicio=2027))

    def test_sin_configuracion_no_toca_fuentes(self):
        with patch('reportes.services_presupuesto_real.PresupuestoRealConsolidacionService.consolidar') as c:
            self.assertEqual(procesar_cierre_programado(date(2027, 2, 1))['status'], 'not_configured')
            c.assert_not_called()

    def test_cinco_roles_sin_autopublicacion_ni_llamada_pagada(self):
        configurar_cierre(self.user, referencia_id=self.ref.pk)
        with patch('reportes.services_presupuesto_real.PresupuestoRealConsolidacionService.consolidar'), patch(
                'orquestacion.services.local_router.submit', side_effect=ValueError('router_disabled')):
            uno = procesar_cierre_programado(date(2027, 2, 1))
            dos = procesar_cierre_programado(date(2027, 2, 1))
        self.assertEqual(uno['revision_id'], dos['revision_id'])
        self.assertFalse(dos['created'])
        self.assertEqual(AgentTask.objects.filter(run_id=uno['run_id']).count(), 5)
        self.assertEqual(OrchestrationRun.objects.get(pk=uno['run_id']).status, 'partial')
        self.assertFalse(AgentTask.objects.filter(run_id=uno['run_id'], task_type__endswith='auditor', status='resolved').exists())

    def test_no_busca_otro_ejercicio_y_revalida_responsable(self):
        from django.core.exceptions import PermissionDenied
        configurar_cierre(self.user, referencia_id=self.ref.pk)
        self.assertEqual(procesar_cierre_programado(date(2026, 12, 1))['status'], 'baseline_year_mismatch')
        self.user.is_superuser = False; self.user.is_staff = False; self.user.save()
        with self.assertRaises(PermissionDenied): procesar_cierre_programado(date(2027, 2, 1))

    def preparar_tareas_locales(self):
        from decimal import Decimal
        from reportes.models import AreaPresupuesto, RubroPresupuesto, LineaPresupuestoMensual
        area, _ = AreaPresupuesto.objects.get_or_create(codigo='resultados', defaults={'nombre':'Resultados'})
        rubro = RubroPresupuesto.objects.create(area=area, concepto='Venta sintética', tipo='INGRESO')
        LineaPresupuestoMensual.objects.create(rubro=rubro, periodo=date(2027,2,1), version='ORIGINAL',
                                             monto_presupuesto=Decimal('100'))
        configurar_cierre(self.user, referencia_id=self.ref.pk)
        local_router.configure(enabled=True)
        with patch('reportes.services_presupuesto_real.PresupuestoRealConsolidacionService.consolidar'):
            return procesar_cierre_programado(date(2027,2,1))

    def test_recibos_terminales_concluyen_preparacion_sin_autoaprobar(self):
        from rentabilidad.models import ActoCierreRentabilidad
        run = self.preparar_tareas_locales()
        for _ in range(2):
            job = local_router.claim('mac_ia')
            self.assertIsNotNone(job)
            result = ({'summary':'La cobertura está pendiente; requiere revisión financiera.'}
                if job['kind'] == 'summary' else local_router.verification(job['data']))
            local_router.finish(job['id'], job['lease'], result=result)
        parent = OrchestrationRun.objects.get(pk=run['run_id'])
        self.assertTrue(parent.result_summary_json['recibos_locales_completos'])
        self.assertEqual(parent.result_summary_json['estado_financiero'], 'AUDIT_PENDING')
        self.assertEqual(parent.status, 'partial')
        self.assertFalse(ActoCierreRentabilidad.objects.exists())
        for rol in ('analista', 'auditor', 'coordinador'):
            self.assertEqual(parent.tasks.get(task_type='financial_month_close.'+rol).status, 'resolved')

    def test_recibo_no_valida_fuentes_que_cambiaron(self):
        from reportes.models import LineaPresupuestoMensual
        run = self.preparar_tareas_locales()
        job = local_router.claim('mac_ia')
        LineaPresupuestoMensual.objects.update(monto_presupuesto=200)
        local_router.finish(job['id'], job['lease'], result={'summary':'Resumen con base anterior.'})
        parent = AgentTask.objects.get(run_id=run['run_id'], task_type='financial_month_close.analista')
        self.assertEqual(parent.status, 'blocked')
        self.assertEqual(parent.output_payload['error'], 'source_or_authority_changed')

    def test_referencia_a_otro_recibo_no_lo_adopta(self):
        run = self.preparar_tareas_locales()
        parent = AgentTask.objects.get(run_id=run['run_id'], task_type='financial_month_close.analista')
        parent.output_payload = {**parent.output_payload, 'local_digest':'0'*64}
        parent.save()
        job = local_router.claim('mac_ia')
        local_router.finish(job['id'], job['lease'], result={'summary':'Resumen válido, vínculo alterado.'})
        parent.refresh_from_db()
        self.assertEqual(parent.status, 'blocked')
        self.assertIsNone(parent.output_payload['recibo_local'])

    def test_requiere_reportes_antes_de_consolidar(self):
        from django.core.exceptions import PermissionDenied
        configurar_cierre(self.user, referencia_id=self.ref.pk)
        with patch('orquestacion.services.cierre_financiero.can_manage_module', return_value=False), patch(
                'reportes.services_presupuesto_real.PresupuestoRealConsolidacionService.consolidar') as consolidar:
            with self.assertRaises(PermissionDenied): procesar_cierre_programado(date(2027,2,1))
            consolidar.assert_not_called()
