from datetime import timedelta
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest.mock import patch

from django.core.exceptions import PermissionDenied, ValidationError
from django.db import close_old_connections
from django.test import TestCase, TransactionTestCase, Client
from django.urls import reverse
from core.models import AuditLog
from rrhh import services_empleado_mes as s, tests_empleado_mes as backend
from rrhh.models import EvaluacionEmpleadoMes, PeriodoEmpleadoMes


class EmpleadoMesRetiroTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        backend.EmpleadoMesTests.setUpTestData.__func__(cls)

    def setUp(self):
        self.p = s.abrir_periodo(self.rh, self.hoy.replace(day=1))
        self.e = s.postular(self.jefes['PRODUCCION'], self.p.pk, self.equipos['PRODUCCION'][0].pk)
        self.url = reverse('rrhh:empleado_mes_evaluacion', args=[self.e.pk])
        self.periodo_url = reverse('rrhh:empleado_mes_detalle', args=[self.p.pk])

    def test_retirar_borrador_vencido_conserva_auditoria_y_libera_candidato(self):
        PeriodoEmpleadoMes.objects.filter(pk=self.p.pk).update(fecha_limite=self.hoy - timedelta(days=1))
        self.assertTrue(s.puede_retirar_evaluacion(self.e.evaluador, EvaluacionEmpleadoMes.objects.get(pk=self.e.pk)))
        self.assertFalse(s.puede_editar_evaluacion(self.e.evaluador, EvaluacionEmpleadoMes.objects.get(pk=self.e.pk)))
        s.retirar_borrador(self.e.evaluador, self.e.pk, self.e.version)
        self.assertFalse(EvaluacionEmpleadoMes.objects.filter(pk=self.e.pk).exists())
        log = AuditLog.objects.get(action='EM_MES_RETIRAR', model='rrhh.PeriodoEmpleadoMes', object_id=str(self.p.pk))
        self.assertEqual(log.user_id, self.e.evaluador_id)
        self.assertEqual(log.payload['antes']['id'], self.e.pk)
        self.assertEqual(log.payload['antes']['nombre_snapshot'], self.e.nombre_snapshot)
        self.assertIsNone(log.payload['despues'])
        s.ampliar_plazo(self.rh, self.p.pk, None, 'Retirar límite', self.p.version)
        self.p.refresh_from_db()
        self.assertTrue(s.candidatos(self.e.evaluador, self.p).filter(pk=self.e.empleado_id).exists())

    def test_solo_el_evaluador_activo_puede_retirar_su_borrador(self):
        for user in (self.rh, self.dg, self.jefes['ADMINISTRACION']):
            with self.subTest(user=user.pk), self.assertRaises(PermissionDenied):
                s.retirar_borrador(user, self.e.pk, self.e.version)
        self.e.evaluador.is_active = False
        with self.assertRaises(PermissionDenied):
            s.retirar_borrador(self.e.evaluador, self.e.pk, self.e.version)
        self.assertTrue(EvaluacionEmpleadoMes.objects.filter(pk=self.e.pk).exists())

    def test_version_cambiada_y_evaluacion_enviada_se_conservan(self):
        with self.assertRaises(ValidationError):
            s.retirar_borrador(self.e.evaluador, self.e.pk, self.e.version + 1)
        enviada = backend.EmpleadoMesTests.enviar(self, self.e)
        with self.assertRaises(PermissionDenied):
            s.retirar_borrador(enviada.evaluador, enviada.pk, enviada.version)
        self.assertFalse(AuditLog.objects.filter(action='EM_MES_RETIRAR').exists())

    def test_periodo_con_ganador_no_admite_retiro(self):
        PeriodoEmpleadoMes.objects.filter(pk=self.p.pk).update(ganador=self.e)
        with self.assertRaises(PermissionDenied):
            s.retirar_borrador(self.e.evaluador, self.e.pk, self.e.version)

    def test_http_json_y_html_redirigen_al_periodo(self):
        self.client.force_login(self.e.evaluador)
        self.assertContains(self.client.get(self.url), 'Retirar borrador')
        self.assertContains(self.client.get(self.url), 'data-confirm-message=')
        r = self.client.post(self.url, {'accion':'retirar', 'version':self.e.version}, HTTP_ACCEPT='application/json')
        self.assertEqual(r.status_code, 200)
        self.assertTrue(r.json()['ok'])
        self.assertEqual(r.json()['redirect'], self.periodo_url + '#reconocimiento')
        self.assertEqual(self.client.post(self.url, {'accion':'retirar', 'version':0}).status_code, 404)
        e = s.postular(self.e.evaluador, self.p.pk, self.e.empleado_id)
        url = reverse('rrhh:empleado_mes_evaluacion', args=[e.pk])
        self.assertRedirects(self.client.post(url, {'accion':'retirar', 'version':e.version}), self.periodo_url + '#reconocimiento')
        self.client.force_login(self.rh)
        self.assertContains(self.client.get(self.periodo_url), 'Postulación retirada')

    def test_http_error_conserva_registro_y_csrf(self):
        self.client.force_login(self.e.evaluador)
        r = self.client.post(self.url, {'accion':'retirar', 'version':99}, HTTP_ACCEPT='application/json')
        self.assertEqual(r.status_code, 400)
        self.assertIn('versión cambió', r.json()['toast']['message'])
        csrf = Client(enforce_csrf_checks=True)
        csrf.force_login(self.e.evaluador)
        rechazada = csrf.post(self.url, {'accion':'retirar', 'version':0})
        self.assertEqual(rechazada.status_code, 302)
        self.assertIn('/login/', rechazada.url)
        self.assertTrue(EvaluacionEmpleadoMes.objects.filter(pk=self.e.pk).exists())
        self.client.force_login(self.rh)
        self.assertNotContains(self.client.get(self.url), 'Retirar borrador')
        self.assertEqual(self.client.post(self.url, {'accion':'retirar', 'version':0}).status_code, 403)

    def test_guardar_despues_de_retiro_da_error_controlado(self):
        s.retirar_borrador(self.e.evaluador, self.e.pk, 0)
        with self.assertRaisesMessage(ValidationError, 'retirada'):
            backend.EmpleadoMesTests.enviar(self, self.e)

    def test_fallo_de_auditoria_revierte_el_retiro(self):
        with patch('rrhh.services_empleado_mes.AuditLog.objects.create', side_effect=RuntimeError('Auditoría no disponible')):
            with self.assertRaises(RuntimeError):
                s.retirar_borrador(self.e.evaluador, self.e.pk, 0)
        self.assertTrue(EvaluacionEmpleadoMes.objects.filter(pk=self.e.pk).exists())


class EmpleadoMesRetiroConcurrenciaTests(TransactionTestCase):
    def test_envio_y_retiro_concurrentes_no_borran_evaluacion_enviada(self):
        backend.EmpleadoMesTests.setUpTestData.__func__(type(self))
        p = s.abrir_periodo(self.rh, self.hoy.replace(day=1))
        e = s.postular(self.jefes['PRODUCCION'], p.pk, self.equipos['PRODUCCION'][0].pk)
        barrera = Barrier(2)

        def mutar(accion):
            close_old_connections()
            try:
                barrera.wait(timeout=15)
                try:
                    if accion == 'enviar':
                        backend.EmpleadoMesTests.enviar(self, e)
                    else:
                        s.retirar_borrador(e.evaluador, e.pk, 0)
                    return accion
                except (PermissionDenied, ValidationError):
                    return 'rechazada'
            finally:
                close_old_connections()

        with ThreadPoolExecutor(max_workers=2) as executor:
            resultados = list(executor.map(mutar, ['enviar', 'retirar']))
        self.assertEqual(resultados.count('rechazada'), 1)
        actual = EvaluacionEmpleadoMes.objects.filter(pk=e.pk).first()
        if actual:
            self.assertEqual(actual.estado, 'enviada')
            self.assertEqual(AuditLog.objects.filter(action='EM_MES_RETIRAR').count(), 0)
        else:
            self.assertEqual(AuditLog.objects.filter(action='EM_MES_RETIRAR').count(), 1)
