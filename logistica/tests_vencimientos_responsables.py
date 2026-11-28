from datetime import timedelta
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.core import mail
from django.core.exceptions import ValidationError
from django.test import TestCase, override_settings
from django.utils import timezone

from core.models import Sucursal
from logistica.models import ConfigAlertaFlota, Repartidor
from logistica.tasks import alertar_documentos_por_vencer
from logistica.services_vencimientos import resumen_avisos_vencimiento


@override_settings(EMAIL_BACKEND='django.core.mail.backends.locmem.EmailBackend',
                   DEFAULT_FROM_EMAIL='avisos@pollyanasdolce.com')
class ResponsablesLicenciaTests(TestCase):
    def setUp(self):
        self.hoy = timezone.localdate()
        self.sucursal = Sucursal.objects.create(codigo='RAVISO', nombre='Prueba de responsables')
        self.config = ConfigAlertaFlota.objects.create(tipo='documento_vencimiento')
        for nombre in ('johana', 'yesenia', 'paula', 'direccion'):
            u = get_user_model().objects.create_user(nombre, email=nombre+'@pollyanasdolce.com')
            self.config.destinatarios.add(u)
        self.conductores = {}
        for nombre in ('bernardo', 'montoya', 'galvez'):
            u = get_user_model().objects.create_user('conductor-'+nombre, first_name=nombre)
            self.conductores[nombre] = Repartidor.objects.create(
                user=u, sucursal=self.sucursal,
                tipo_identidad=Repartidor.TIPO_EXTERNO_AUTORIZADO if nombre=='bernardo' else Repartidor.TIPO_EMPLEADO_DOLCE,
                licencia_expiracion=self.hoy+timedelta(days=6),
            )
        self.reglas = {
            str(self.conductores['bernardo'].pk): {'correos':['hielo@hotmail.com'], 'permitir_externos':True},
            str(self.conductores['montoya'].pk): {'correos':['johana@pollyanasdolce.com','paula@pollyanasdolce.com']},
            str(self.conductores['galvez'].pk): {'correos':['yesenia@pollyanasdolce.com','paula@pollyanasdolce.com']},
        }
        self.guardar_reglas()

    def guardar_reglas(self):
        self.config.reglas_licencias = self.reglas
        self.config.save()

    def test_cada_conductor_solo_llega_a_sus_responsables(self):
        resultado = alertar_documentos_por_vencer()
        self.assertEqual(resultado['enviadas'], 5)
        destinos = {n:sorted(m.to[0] for m in mail.outbox if n in m.subject) for n in self.conductores}
        self.assertEqual(destinos, {'bernardo':['hielo@hotmail.com'],
                                   'montoya':['johana@pollyanasdolce.com','paula@pollyanasdolce.com'],
                                   'galvez':['paula@pollyanasdolce.com','yesenia@pollyanasdolce.com']})

    def test_barridos_diarios_no_reenvian_aceptados(self):
        self.assertEqual(alertar_documentos_por_vencer()['enviadas'], 5)
        with patch(
                'logistica.services_vencimientos.timezone.localdate', return_value=self.hoy+timedelta(days=1)):
            self.assertEqual(alertar_documentos_por_vencer()['enviadas'], 0)
        self.assertEqual(len(mail.outbox), 5)

    def test_regla_ausente_no_vuelve_a_lista_general(self):
        del self.reglas[str(self.conductores['bernardo'].pk)]
        self.guardar_reglas()
        resultado = alertar_documentos_por_vencer()
        self.assertEqual(resultado['enviadas'], 4)
        self.assertEqual(resultado['motivo'], 'regla_licencia_invalida')
        self.assertFalse(any('bernardo' in m.subject for m in mail.outbox))

    def test_externo_requiere_autorizacion_explicita_y_conductor_externo(self):
        self.reglas[str(self.conductores['bernardo'].pk)]['permitir_externos'] = False
        self.guardar_reglas()
        self.assertEqual(alertar_documentos_por_vencer()['enviadas'], 4)
        self.assertFalse(any('bernardo' in m.subject for m in mail.outbox))
        self.reglas[str(self.conductores['bernardo'].pk)]['permitir_externos'] = True
        self.guardar_reglas()
        Repartidor.objects.filter(pk=self.conductores['bernardo'].pk).update(tipo_identidad=Repartidor.TIPO_EMPLEADO_DOLCE)
        self.assertEqual(alertar_documentos_por_vencer()['enviadas'], 0)

    def test_resumen_muestra_destinos_por_licencia(self):
        resumen = resumen_avisos_vencimiento()
        eventos = {e['objeto_id']:e for e in resumen['eventos']}
        self.assertEqual(eventos[self.conductores['bernardo'].pk]['destinatarios'], ['hielo@hotmail.com'])
        self.assertNotIn('direccion@pollyanasdolce.com', resumen['destinatarios'])

    def registrar(self, nombre, correo, *, aplicar=True, confirmado=True, estado='delivered', fecha=None, data_extra=None):
        import logistica.services_vencimientos as servicio
        registrar = getattr(servicio, 'registrar_aviso_manual', None)
        self.assertTrue(callable(registrar), 'Debe existir reconciliación manual en la misma bitácora')
        r = self.conductores[nombre]
        data = {'id':'manual-'+nombre, 'to':[correo], 'from':'avisos@pollyanasdolce.com',
                'last_event':estado, 'created_at':(timezone.now()-timedelta(days=1)).isoformat(),
                'subject':'Aviso revisado', 'text':'Contenido comprobado por el operador'}
        data.update(data_extra or {})
        with patch('logistica.services_vencimientos.retrieve_resend_email', return_value=data):
            return registrar(repartidor_id=r.pk, destinatario=correo, resend_id=data['id'],
                             fecha_vencimiento=fecha or r.licencia_expiracion,
                             aplicar=aplicar, contenido_confirmado=confirmado)

    def test_manual_confirmado_evitar_reenvio_del_mismo_umbral(self):
        self.registrar('bernardo', 'hielo@hotmail.com')
        self.assertEqual(alertar_documentos_por_vencer()['enviadas'], 4)
        self.assertFalse(any('bernardo' in m.subject for m in mail.outbox))
        self.assertEqual(alertar_documentos_por_vencer()['enviadas'], 0)

    def test_manual_simulacion_no_muta_bitacora(self):
        from logistica.models import AvisoVencimientoFlota
        resultado = self.registrar('bernardo', 'hielo@hotmail.com', aplicar=False, confirmado=False)
        self.assertFalse(resultado['aplicado'])
        self.assertEqual(AvisoVencimientoFlota.objects.count(), 0)

    def test_manual_sin_confirmar_contenido_no_se_registra(self):
        with self.assertRaises(ValidationError):
            self.registrar('bernardo', 'hielo@hotmail.com', confirmado=False)

    def test_manual_no_entregado_no_cubre_aviso(self):
        for estado in ('bounced', 'failed', 'sent', 'delivery_delayed'):
            with self.subTest(estado=estado), self.assertRaises(ValidationError):
                self.registrar('bernardo', 'hielo@hotmail.com', estado=estado)

    def test_manual_a_responsable_equivocado_no_cubre_aviso(self):
        with self.assertRaises(ValidationError):
            self.registrar('bernardo', 'paula@pollyanasdolce.com')

    def test_manual_de_otra_fecha_no_cubre_renovacion(self):
        with self.assertRaises(ValidationError):
            self.registrar('bernardo', 'hielo@hotmail.com', fecha=self.hoy+timedelta(days=365))

    def test_manual_idempotente_y_preserva_historia_automatica(self):
        from logistica.models import AvisoVencimientoFlota
        alertar_documentos_por_vencer()
        antes = list(AvisoVencimientoFlota.objects.order_by('id').values('id','intentos','aceptado_en'))
        self.registrar('bernardo', 'hielo@hotmail.com')
        self.registrar('bernardo', 'hielo@hotmail.com')
        self.assertEqual(list(AvisoVencimientoFlota.objects.order_by('id').values('id','intentos','aceptado_en')), antes)
        registro = AvisoVencimientoFlota.objects.get(objeto_id=self.conductores['bernardo'].pk)
        self.assertEqual(len(registro.evidencia_manual), 1)
        self.assertEqual(alertar_documentos_por_vencer()['enviadas'], 0)

    def test_nuevo_umbral_despues_del_manual_si_se_notifica(self):
        self.registrar('bernardo', 'hielo@hotmail.com')
        with patch('logistica.services_vencimientos.timezone.localdate', return_value=self.hoy+timedelta(days=6)):
            self.assertEqual(alertar_documentos_por_vencer()['enviadas'], 5)
        self.assertTrue(any('bernardo' in m.subject for m in mail.outbox))

    def test_paula_un_correo_para_dos_licencias_no_recibe_repetidos(self):
        self.registrar('montoya', 'paula@pollyanasdolce.com', data_extra={'id':'manual-ambos'})
        self.registrar('galvez', 'paula@pollyanasdolce.com', data_extra={'id':'manual-ambos'})
        self.assertEqual(alertar_documentos_por_vencer()['enviadas'], 3)
        self.assertFalse(any(m.to==['paula@pollyanasdolce.com'] for m in mail.outbox))

    def test_manual_licencia_sin_fecha_se_concilia_sin_inventar_fecha(self):
        self.conductores['galvez'].licencia_expiracion = None
        self.conductores['galvez'].save()
        self.registrar('galvez', 'yesenia@pollyanasdolce.com')
        self.assertEqual(alertar_documentos_por_vencer()['enviadas'], 4)
        self.assertFalse(any(m.to==['yesenia@pollyanasdolce.com'] for m in mail.outbox))

    def test_proveedor_otra_persona_remitente_o_fecha_se_rechaza(self):
        for extra in ({'to':['otro@pollyanasdolce.com']}, {'from':'personal@gmail.com'},
                      {'created_at':'2026-01-01T00:00:00'},
                      {'created_at':(timezone.now()+timedelta(days=1)).isoformat()}):
            with self.subTest(extra=extra), self.assertRaises(ValidationError):
                self.registrar('bernardo', 'hielo@hotmail.com', data_extra=extra)

    def test_cambio_de_regla_durante_barrido_no_envia_al_anterior(self):
        def aceptar_y_retirar(**kwargs):
            self.config.reglas_licencias = {str(r.pk): {'correos':['direccion@pollyanasdolce.com']} for r in self.conductores.values()}
            self.config.save()
            return 1
        with patch('logistica.services_vencimientos.send_mail', side_effect=aceptar_y_retirar) as enviar:
            self.assertEqual(alertar_documentos_por_vencer()['enviadas'], 1)
            self.assertEqual(enviar.call_count, 1)

    def test_comando_simula_y_exige_confirmacion_antes_de_aplicar(self):
        import json
        from io import StringIO
        from django.core.management import call_command, CommandError
        from logistica.models import AvisoVencimientoFlota
        r = self.conductores['bernardo']
        data = {'id':'manual-comando', 'to':['hielo@hotmail.com'], 'from':'avisos@pollyanasdolce.com',
                'last_event':'delivered', 'created_at':(timezone.now()-timedelta(days=1)).isoformat(),
                'text':'Contenido cotejado'}
        args = ('--repartidor',str(r.pk),'--correo','hielo@hotmail.com','--resend-id','manual-comando',
                '--vencimiento',str(r.licencia_expiracion))
        with patch('logistica.services_vencimientos.retrieve_resend_email', return_value=data):
            out = StringIO()
            call_command('conciliar_aviso_manual_licencia', *args, stdout=out)
            self.assertFalse(json.loads(out.getvalue())['aplicado'])
            self.assertEqual(AvisoVencimientoFlota.objects.count(), 0)
            with self.assertRaises(CommandError):
                call_command('conciliar_aviso_manual_licencia', *args, '--aplicar', stdout=StringIO())
            call_command('conciliar_aviso_manual_licencia', *args, '--aplicar', '--confirmar-contenido', stdout=StringIO())
        self.assertEqual(AvisoVencimientoFlota.objects.count(), 1)

    def test_manual_antiguo_de_30_dias_no_cubre_el_umbral_actual_de_15(self):
        r = self.conductores['bernardo']
        r.licencia_expiracion = self.hoy+timedelta(days=14)
        r.save()
        self.registrar('bernardo', 'hielo@hotmail.com', data_extra={
            'created_at':(timezone.now()-timedelta(days=10)).isoformat()})
        self.assertEqual(alertar_documentos_por_vencer()['enviadas'], 5)
        self.assertTrue(any('bernardo' in m.subject for m in mail.outbox))
