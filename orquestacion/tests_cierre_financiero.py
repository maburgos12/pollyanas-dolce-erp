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

    def configurar_nas_fixture(self):
        from .services.cierre_financiero import configurar_fuentes_nas
        rule = configurar_cierre(self.user, referencia_id=self.ref.pk)
        config = {'empresa': 'fixture', 'fuentes': []}
        with patch('orquestacion.services.ingesta_financiera.planificar', return_value={'plan_digest': 'a'*64}):
            configurar_fuentes_nas(self.user, config=config, plan_digest='a'*64)
        rule.refresh_from_db()
        return rule

    def test_cambiar_referencia_no_pierde_conexion_nas_aprobada(self):
        rule = self.configurar_nas_fixture()
        config = rule.condition_json.copy()
        configurar_cierre(self.user, referencia_id=self.ref.pk)
        rule.refresh_from_db()
        self.assertEqual(rule.condition_json, config)

    def test_nas_con_faltantes_conserva_cierre_parcial_y_no_certifica(self):
        from rentabilidad.models import RevisionCierreRentabilidad
        self.configurar_nas_fixture()
        with patch('orquestacion.services.ingesta_financiera.planificar', return_value={'plan_digest': 'b'*64}), patch(
                'orquestacion.services.ingesta_financiera.aplicar', return_value={
                    'faltantes': [{'motivo': 'NAS no disponible'}], 'documentos': []}), patch(
                'reportes.services_presupuesto_real.PresupuestoRealConsolidacionService.consolidar') as consolidar, patch(
                'orquestacion.services.local_router.submit', side_effect=ValueError('router_disabled')):
            resultado = procesar_cierre_programado(date(2027, 2, 1))
            consolidar.assert_called_once()
        revision = RevisionCierreRentabilidad.objects.get(pk=resultado['revision_id'])
        self.assertFalse(revision.contenido['completo'])
        self.assertTrue(any(p.startswith('NAS:') for p in revision.contenido['pendientes']))
        self.assertIn('fuentes_nas', revision.manifiesto)
        self.assertEqual(AgentTask.objects.filter(run_id=resultado['run_id']).count(), 5)

    def test_revocacion_de_contrato_nas_bloquea_antes_de_leer_archivos(self):
        from django.core.exceptions import ValidationError
        rule = self.configurar_nas_fixture()
        rule.condition_json['fuentes_nas']['empresa'] = 'otro_scope'
        rule.save()
        with patch('orquestacion.services.ingesta_financiera.planificar') as planificar:
            with self.assertRaises(ValidationError):
                procesar_cierre_programado(date(2027, 2, 1))
            planificar.assert_not_called()

    def test_recibo_nas_cambio_y_retorno_no_reutiliza_corte_antiguo(self):
        from .services.cierre_financiero import _guardar_corte_nas, leer_corte_nas
        rule = self.configurar_nas_fixture()
        a = {'faltantes': [{'motivo': 'Fuente pendiente'}], 'documentos': []}
        b = {'faltantes': [], 'documentos': []}
        mes = date(2027, 2, 1)
        uno = _guardar_corte_nas(rule, rule.condition_json, mes, a)
        self.assertEqual(_guardar_corte_nas(rule, rule.condition_json, mes, a).pk, uno.pk)
        dos = _guardar_corte_nas(rule, rule.condition_json, mes, b)
        tres = _guardar_corte_nas(rule, rule.condition_json, mes, a)
        self.assertGreater(tres.pk, dos.pk)
        self.assertNotEqual(tres.pk, uno.pk)
        self.assertEqual(leer_corte_nas(mes, 'ORIGINAL')['run_id'], tres.pk)

    def test_nueva_evidencia_nas_invalida_revision_previa_sin_borrar_subtotales(self):
        from .services.cierre_financiero import _guardar_corte_nas
        from rentabilidad.services_cierre_nativo import preparar_cierre, vigente
        rule = self.configurar_nas_fixture()
        mes = date(2027, 2, 1)
        uno = preparar_cierre(self.user, periodo=mes, referencia_id=self.ref.pk)
        self.assertTrue(vigente(uno))
        _guardar_corte_nas(rule, rule.condition_json, mes, {'faltantes': [], 'documentos': []})
        self.assertFalse(vigente(uno))
        dos = preparar_cierre(self.user, periodo=mes, referencia_id=self.ref.pk)
        self.assertNotEqual(uno.pk, dos.pk)
        self.assertEqual(uno.contenido['fondos'], dos.contenido['fondos'])

    def test_desactivar_agenda_no_omite_fuentes_nas_del_cierre_manual(self):
        from .services.cierre_financiero import leer_corte_nas
        from rentabilidad.services_cierre_nativo import preparar_cierre
        rule = self.configurar_nas_fixture()
        generacion = rule.condition_json['fuentes_nas_revision']
        rule = configurar_cierre(self.user, referencia_id=self.ref.pk, enabled=False)
        self.assertEqual(rule.condition_json['fuentes_nas_revision'], generacion)
        mes = date(2027, 2, 1)
        self.assertEqual(leer_corte_nas(mes, 'ORIGINAL')['pendientes'], 1)
        revision = preparar_cierre(self.user, periodo=mes, referencia_id=self.ref.pk)
        self.assertTrue(any(p.startswith('NAS:') for p in revision.contenido['pendientes']))

    def test_reaprobar_configuracion_a_b_a_no_resucita_recibo_anterior(self):
        from .services.cierre_financiero import _guardar_corte_nas, leer_corte_nas, configurar_fuentes_nas
        from rentabilidad.services_cierre_nativo import preparar_cierre, vigente
        rule = self.configurar_nas_fixture()
        config_a = rule.condition_json['fuentes_nas']
        mes = date(2027, 2, 1)
        _guardar_corte_nas(rule, rule.condition_json, mes, {'faltantes': [], 'documentos': []})
        revision = preparar_cierre(self.user, periodo=mes, referencia_id=self.ref.pk)
        self.assertTrue(vigente(revision))
        with patch('orquestacion.services.ingesta_financiera.planificar', return_value={'plan_digest': 'a'*64}):
            configurar_fuentes_nas(self.user, config={**config_a, 'empresa': 'otra'}, plan_digest='a'*64)
            configurar_fuentes_nas(self.user, config=config_a, plan_digest='a'*64)
        self.assertEqual(leer_corte_nas(mes, 'ORIGINAL')['estado'], 'recepcion_no_comprobada')
        self.assertFalse(vigente(revision))
