"""Regresiones del acceso verificado y de la recuperación sin leer respuestas."""

from datetime import timedelta
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.core import signing
from django.db import transaction
from django.test import TestCase, TransactionTestCase
from django.urls import reverse
from django.utils import timezone

from core.whatsapp import ResultadoWhatsApp

from .models import AvisoClima, CampanaClima, DisputaAccesoClima, Empleado, EventoCampanaClima, ParticipanteClima, RespuestaClima
from .services_clima_avisos import digest_telefono
from .services_clima_verificacion import (VerificacionClimaError, reabrir_disputa,
                                           solicitar_codigo, token_participante, verificar_codigo)
from .views_clima import QUESTIONNAIRE


@patch.dict("os.environ", {"CLIMA_VERIFICACION_HABILITADA": "1", "CLIMA_META_CODIGO_PLANTILLA": "clima_codigo_prueba"})
class VerificacionClimaTests(TestCase):
    def setUp(self):
        self.admin = get_user_model().objects.create_superuser("clima_verify_admin", "admin@example.com", "pass")
        self.empleado = Empleado.objects.create(nombre="Persona prueba", departamento=Empleado.DEP_PRODUCCION,
                                                 telefono="6671234567")
        self.campana = CampanaClima.objects.create(titulo="Prueba", fecha_cierre=timezone.localdate() + timedelta(days=14),
                                                   cuestionario=QUESTIONNAIRE, creada_por=self.admin, recepcion_habilitada=True)
        self.persona = ParticipanteClima.objects.create(campana=self.campana, empleado=self.empleado,
                                                        nombre=self.empleado.nombre, departamento=self.empleado.departamento,
                                                        envio_whatsapp_autorizado=True,
                                                        telefono_autorizado_digest=digest_telefono("526671234567"))
        self.url = reverse("rrhh:clima_acceso_publico", args=[token_participante(self.persona)])

    def _datos(self):
        preguntas = [q for s in QUESTIONNAIRE["sections"] for q in s["questions"]]
        return {f"q_{i}": q["options"][0] if q["type"] == "choice" else "Sin comentarios"
                for i, q in enumerate(preguntas)}

    @patch("rrhh.services_clima_verificacion.whatsapp.enviar_plantilla")
    @patch("rrhh.services_clima_verificacion.whatsapp.configuracion_faltante", return_value=[])
    def test_solo_envio_completo_verificado_marca_respondio(self, _config, enviar):
        self.assertContains(self.client.get(self.url), "Verifica tu acceso")
        enviar.assert_not_called()
        self.client.post(self.url, dict(self._datos(), accion="enviar_encuesta"))
        self.assertFalse(ParticipanteClima.objects.get(pk=self.persona.pk).respondio)
        codigo = "123456"
        with patch("rrhh.services_clima_verificacion.secrets.randbelow", return_value=123456):
            enviar.return_value = ResultadoWhatsApp(estado="ENVIADO")
            self.client.post(self.url, {"accion": "solicitar_codigo"})
        enviar.assert_called_once()
        self.assertTrue(enviar.call_args.kwargs["codigo_autenticacion"])
        self.client.post(self.url, {"accion": "verificar_codigo", "codigo": codigo})
        incompleto = self._datos()
        incompleto.pop("q_25")
        self.assertContains(self.client.post(self.url, dict(incompleto, accion="enviar_encuesta")), "Faltan respuestas")
        self.assertFalse(ParticipanteClima.objects.get(pk=self.persona.pk).respondio)
        self.assertEqual(RespuestaClima.objects.count(), 0)
        self.assertContains(self.client.post(self.url, dict(self._datos(), accion="enviar_encuesta")), "encuesta completa quedó registrada")
        self.assertTrue(ParticipanteClima.objects.get(pk=self.persona.pk).respondio)
        self.assertIsNotNone(ParticipanteClima.objects.get(pk=self.persona.pk).autoria_confirmada_en)
        self.assertEqual(RespuestaClima.objects.count(), 1)

    @patch("rrhh.services_clima_verificacion.whatsapp.enviar_plantilla")
    @patch("rrhh.services_clima_verificacion.whatsapp.configuracion_faltante", return_value=[])
    def test_codigo_incorrecto_consume_intentos(self, _config, enviar):
        enviar.return_value = ResultadoWhatsApp(estado="ENVIADO")
        with patch("rrhh.services_clima_verificacion.secrets.randbelow", return_value=123456):
            solicitar_codigo(self.persona.pk)
        for _ in range(5):
            with self.assertRaisesRegex(VerificacionClimaError, "incorrecto"):
                verificar_codigo(self.persona, "000000", self.client.request().wsgi_request)
        from .models import CodigoAccesoClima
        self.assertEqual(CodigoAccesoClima.objects.get(participante=self.persona).intentos, 5)

    @patch("rrhh.services_clima_verificacion.whatsapp.enviar_plantilla", side_effect=TimeoutError("meta"))
    @patch("rrhh.services_clima_verificacion.whatsapp.configuracion_faltante", return_value=[])
    def test_timeout_de_meta_no_reenvia_ni_descarta_codigo(self, _config, enviar):
        from .models import CodigoAccesoClima
        with self.assertRaisesRegex(VerificacionClimaError, "No pudimos confirmar"):
            solicitar_codigo(self.persona.pk)
        self.assertEqual(CodigoAccesoClima.objects.get(participante=self.persona).estado_envio, "INCIERTO")
        with self.assertRaisesRegex(VerificacionClimaError, "Espera un momento"):
            solicitar_codigo(self.persona.pk)
        enviar.assert_called_once()

    def test_disputa_aísla_una_respuesta_e_invalida_liga_antigua(self):
        respuesta = RespuestaClima.objects.create(campana=self.campana, departamento=self.persona.departamento,
                                                  respuestas={"q_0": "valor privado"})
        self.persona.respondio = True
        from .services_clima_verificacion import cifrar_respuesta_ref
        self.persona.respuesta_ref_cifrada = cifrar_respuesta_ref(respuesta.pk)
        self.persona.save(update_fields=["respondio", "respuesta_ref_cifrada"])
        DisputaAccesoClima.objects.create(participante=self.persona)
        vieja = self.url
        reabrir_disputa(self.persona.pk, self.admin)
        self.persona.refresh_from_db()
        respuesta.refresh_from_db()
        self.assertFalse(self.persona.respondio)
        self.assertTrue(respuesta.excluida_de_resultados)
        self.assertEqual(self.persona.acceso_version, 2)
        self.assertEqual(self.client.get(vieja).status_code, 404)
        self.assertContains(self.client.get(reverse("rrhh:clima_acceso_publico", args=[token_participante(self.persona)])), "Verifica tu acceso")

    @patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"})
    @patch("rrhh.services_clima_verificacion.whatsapp.configuracion_faltante", return_value=[])
    @patch("rrhh.services_clima_verificacion.whatsapp.enviar_plantilla")
    def test_liga_reemitida_se_envia_solo_con_clic_y_una_vez(self, enviar, _config):
        from .services_clima_verificacion import cifrar_respuesta_ref
        respuesta = RespuestaClima.objects.create(campana=self.campana, departamento=self.persona.departamento,
                                                  respuestas={"q_0": "valor privado"})
        self.persona.respondio = True
        self.persona.respuesta_ref_cifrada = cifrar_respuesta_ref(respuesta.pk)
        self.persona.save(update_fields=["respondio", "respuesta_ref_cifrada"])
        DisputaAccesoClima.objects.create(participante=self.persona)
        reabrir_disputa(self.persona.pk, self.admin)
        self.client.force_login(self.admin)
        detalle = self.client.get(reverse("rrhh:clima_detalle", args=[self.campana.pk]))
        self.assertContains(detalle, "Enviar liga nueva por WhatsApp")
        enviar.assert_not_called()
        enviar.return_value = ResultadoWhatsApp(estado="ENVIADO", referencia="wamid.REEMITIDA")
        accion = reverse("rrhh:clima_accion", args=[self.campana.pk])
        self.campana.recepcion_habilitada = False
        self.campana.save(update_fields=["recepcion_habilitada"])
        self.client.post(accion, {"accion": "enviar_liga_reemitida", "participante_id": self.persona.pk})
        enviar.assert_not_called()
        self.campana.recepcion_habilitada = True
        self.campana.save(update_fields=["recepcion_habilitada"])
        self.client.post(accion, {"accion": "enviar_liga_reemitida", "participante_id": self.persona.pk})
        self.assertEqual(enviar.call_count, 1)
        aviso = AvisoClima.objects.get(participante=self.persona, tipo=AvisoClima.INVITACION)
        self.assertEqual((aviso.acceso_version, aviso.intento, aviso.referencia_externa), (2, 1, "wamid.REEMITIDA"))
        from .services_clima_meta import registrar_estado
        self.assertTrue(registrar_estado("wamid.REEMITIDA", "delivered", timezone.now().timestamp()))
        self.assertTrue(registrar_estado("wamid.REEMITIDA", "read", timezone.now().timestamp()))
        aviso.refresh_from_db()
        self.assertEqual(aviso.entrega_estado, "LEIDO")
        self.assertEqual(enviar.call_args.kwargs["plantilla"], "clima_laboral_invitacion_v2")
        self.assertIn(":v2:", enviar.call_args.kwargs["parametros"][2])
        self.assertEqual(EventoCampanaClima.objects.filter(
            participante=self.persona, accion="ENVIAR_LIGA_REEMITIDA").count(), 1)
        self.client.post(accion, {"accion": "enviar_liga_reemitida", "participante_id": self.persona.pk})
        self.assertEqual(enviar.call_count, 1)
        self.assertNotContains(self.client.get(reverse("rrhh:clima_detalle", args=[self.campana.pk])),
                               "Enviar liga nueva por WhatsApp")

    def test_registro_heredado_ambiguo_no_se_reabre(self):
        self.persona.respondio = True
        self.persona.save(update_fields=["respondio"])
        DisputaAccesoClima.objects.create(participante=self.persona)
        with self.assertRaisesRegex(VerificacionClimaError, "exactamente una"):
            reabrir_disputa(self.persona.pk, self.admin)
        self.assertTrue(ParticipanteClima.objects.get(pk=self.persona.pk).respondio)

    def test_tabla_identifica_registro_anterior_sin_afirmar_quien_lo_envio(self):
        self.persona.respondio = True
        self.persona.save(update_fields=["respondio"])
        self.client.force_login(self.admin)
        detalle = self.client.get(reverse("rrhh:clima_detalle", args=[self.campana.pk]))
        self.assertContains(detalle, "Formulario recibido · autoría por confirmar")
        self.assertNotContains(detalle, "valor privado")

    @patch("rrhh.services_clima_verificacion.whatsapp.configuracion_faltante", return_value=[])
    @patch("rrhh.services_clima_verificacion.whatsapp.enviar_plantilla")
    def test_autoria_anterior_requiere_codigo_y_confirmacion_explicita(self, enviar, _config):
        from .services_clima_verificacion import cifrar_respuesta_ref
        respuesta = RespuestaClima.objects.create(campana=self.campana, departamento=self.persona.departamento,
                                                  respuestas=self._datos())
        self.persona.respondio = True
        self.persona.respuesta_ref_cifrada = cifrar_respuesta_ref(respuesta.pk)
        self.persona.save(update_fields=["respondio", "respuesta_ref_cifrada"])
        self.client.post(self.url, {"accion": "confirmar_autoria"})
        self.assertIsNone(ParticipanteClima.objects.get(pk=self.persona.pk).autoria_confirmada_en)
        with patch("rrhh.services_clima_verificacion.secrets.randbelow", return_value=123456):
            enviar.return_value = ResultadoWhatsApp(estado="ENVIADO")
            self.client.post(self.url, {"accion": "solicitar_codigo"})
        self.client.post(self.url, {"accion": "verificar_codigo", "codigo": "123456"})
        self.assertIsNone(ParticipanteClima.objects.get(pk=self.persona.pk).autoria_confirmada_en)
        self.assertContains(self.client.post(self.url, {"accion": "confirmar_autoria"}),
                            "Confirmaste que tú enviaste esta encuesta")
        self.assertIsNotNone(ParticipanteClima.objects.get(pk=self.persona.pk).autoria_confirmada_en)
        self.client.force_login(self.admin)
        self.assertContains(self.client.get(reverse("rrhh:clima_detalle", args=[self.campana.pk])),
                            "Formulario y autoría confirmados")

    def test_migracion_conserva_referencia_cifrada_sin_leer_respuestas(self):
        from importlib import import_module
        from types import SimpleNamespace
        from django.apps import apps
        from django.db import connection
        from .services_clima_verificacion import _descifrar_respuesta_ref
        respuesta = RespuestaClima.objects.create(campana=self.campana, departamento=self.persona.departamento,
                                                  respuestas={"q_0": "contenido privado"})
        self.persona.respondio = True
        self.persona.save(update_fields=["respondio"])
        migracion = import_module("rrhh.migrations.0073_clima_autoria_confirmada")
        migracion.conservar_referencias_anteriores(apps, SimpleNamespace(connection=connection))
        self.persona.refresh_from_db()
        self.assertEqual(_descifrar_respuesta_ref(self.persona.respuesta_ref_cifrada), respuesta.pk)

    def test_migracion_detiene_coincidencia_ambigua(self):
        from importlib import import_module
        from types import SimpleNamespace
        from django.apps import apps
        from django.db import connection
        self.persona.respondio = True
        self.persona.save(update_fields=["respondio"])
        migracion = import_module("rrhh.migrations.0073_clima_autoria_confirmada")
        with self.assertRaisesRegex(RuntimeError, "no tiene coincidencia única"):
            migracion.conservar_referencias_anteriores(apps, SimpleNamespace(connection=connection))
        self.assertEqual(ParticipanteClima.objects.get(pk=self.persona.pk).respuesta_ref_cifrada, "")

    @patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"})
    @patch("rrhh.services_clima_verificacion.whatsapp.configuracion_faltante", return_value=[])
    @patch("rrhh.tasks.enviar_reenvios_clima")
    @patch("rrhh.services_clima_reenvio.whatsapp.enviar_plantilla")
    def test_reenvio_seleccionado_tiene_intento_y_recibo_propios(self, enviar, _tarea, _config):
        from .services_clima_reenvio import enviar_reenvio
        from .services_clima_meta import registrar_estado
        self.campana.envio_solicitado_en = timezone.now()
        self.campana.save(update_fields=["envio_solicitado_en"])
        AvisoClima.objects.create(participante=self.persona, tipo=AvisoClima.INVITACION,
                                  estado="ENVIADO", acceso_version=1, intento=1,
                                  referencia_externa="wamid.ANTIGUO",
                                  intentado_en=timezone.now() - timedelta(days=2))
        self.client.force_login(self.admin)
        url = reverse("rrhh:clima_accion", args=[self.campana.pk])
        self.assertContains(self.client.get(reverse("rrhh:clima_detalle", args=[self.campana.pk])),
                            "Revisar 1 invitación antigua")
        self.client.post(url, {"accion": "reenviar_sin_entrega", "participantes": [self.persona.pk]})
        aviso = AvisoClima.objects.get(participante=self.persona, tipo=AvisoClima.INVITACION, intento=2)
        self.assertEqual(aviso.estado, "PENDIENTE")
        enviar.assert_not_called()
        self.client.post(url, {"accion": "reenviar_sin_entrega", "participantes": [self.persona.pk]})
        self.assertEqual(AvisoClima.objects.filter(participante=self.persona, tipo=AvisoClima.INVITACION).count(), 2)
        enviar.return_value = ResultadoWhatsApp(estado="ENVIADO", referencia="wamid.NUEVO")
        self.assertTrue(enviar_reenvio(aviso.pk))
        self.assertEqual(enviar.call_count, 1)
        self.assertIn(":v1:", enviar.call_args.kwargs["parametros"][2])
        self.assertTrue(registrar_estado("wamid.NUEVO", "delivered", timezone.now().timestamp()))
        aviso.refresh_from_db()
        self.assertEqual(aviso.entrega_estado, "ENTREGADO")
        self.assertFalse(ParticipanteClima.objects.get(pk=self.persona.pk).respondio)
        self.assertTrue(EventoCampanaClima.objects.filter(
            participante=self.persona, accion="REENVIO_DIRIGIDO", detalle__contains="wamid.NUEVO").exists())

    @patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"})
    @patch("rrhh.services_clima_verificacion.whatsapp.configuracion_faltante", return_value=[])
    @patch("rrhh.services_clima_reenvio.whatsapp.enviar_plantilla")
    def test_entrega_tardia_cancela_reenvio_antes_de_meta(self, enviar, _config):
        from .services_clima_reenvio import preparar_reenvios, enviar_reenvio
        from .services_clima_meta import registrar_estado
        self.campana.envio_solicitado_en = timezone.now()
        self.campana.save(update_fields=["envio_solicitado_en"])
        AvisoClima.objects.create(participante=self.persona, tipo=AvisoClima.INVITACION,
                                  estado="ENVIADO", acceso_version=1, intento=1,
                                  referencia_externa="wamid.ANTIGUO",
                                  intentado_en=timezone.now() - timedelta(days=2))
        aviso_id = preparar_reenvios(self.campana.pk, [self.persona.pk], self.admin)[0]
        self.assertTrue(registrar_estado("wamid.ANTIGUO", "delivered", timezone.now().timestamp()))
        self.assertFalse(enviar_reenvio(aviso_id))
        enviar.assert_not_called()
        self.assertFalse(AvisoClima.objects.filter(pk=aviso_id).exists())

    @patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"})
    @patch("rrhh.services_clima_verificacion.whatsapp.configuracion_faltante", return_value=[])
    @patch("rrhh.services_clima_reenvio.whatsapp.enviar_plantilla")
    def test_liga_reemitida_sin_recibo_tambien_puede_reenviarse(self, enviar, _config):
        from .services_clima_reenvio import preparar_reenvios, enviar_reenvio
        self.campana.envio_solicitado_en = timezone.now()
        self.campana.save(update_fields=["envio_solicitado_en"])
        self.persona.acceso_version = 2
        self.persona.save(update_fields=["acceso_version"])
        AvisoClima.objects.create(participante=self.persona, tipo=AvisoClima.INVITACION,
                                  estado="ENVIADO", acceso_version=1, intento=1,
                                  intentado_en=timezone.now() - timedelta(days=3))
        AvisoClima.objects.create(participante=self.persona, tipo=AvisoClima.INVITACION,
                                  estado="ENVIADO", acceso_version=2, intento=1,
                                  intentado_en=timezone.now() - timedelta(days=2))
        aviso_id = preparar_reenvios(self.campana.pk, [self.persona.pk], self.admin)[0]
        enviar.return_value = ResultadoWhatsApp(estado="ENVIADO", referencia="wamid.VERSION2")
        self.assertTrue(enviar_reenvio(aviso_id))
        aviso = AvisoClima.objects.get(pk=aviso_id)
        self.assertEqual(aviso.acceso_version, 2)
        self.assertIn(":v2:", enviar.call_args.kwargs["parametros"][2])

    @patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"})
    @patch("rrhh.services_clima_verificacion.whatsapp.configuracion_faltante", return_value=[])
    def test_invitacion_reciente_no_se_reenvia(self, _config):
        from .services_clima_reenvio import ReenvioClimaError, preparar_reenvios
        self.campana.envio_solicitado_en = timezone.now()
        self.campana.save(update_fields=["envio_solicitado_en"])
        AvisoClima.objects.create(participante=self.persona, tipo=AvisoClima.INVITACION,
                                  estado="ENVIADO", acceso_version=1, intento=1,
                                  referencia_externa="wamid.RECIENTE", intentado_en=timezone.now())
        with self.assertRaisesRegex(ReenvioClimaError, "estado cambió"):
            preparar_reenvios(self.campana.pk, [self.persona.pk], self.admin)
        self.assertFalse(AvisoClima.objects.filter(participante=self.persona, intento=2).exists())

    def test_pausa_no_publica_resultados_ni_permite_reabrir_desde_boton_antiguo(self):
        self.campana.recepcion_habilitada = False
        self.campana.envio_solicitado_en = timezone.now()
        self.campana.save(update_fields=["recepcion_habilitada", "envio_solicitado_en"])
        EventoCampanaClima.objects.create(campana=self.campana, accion="PAUSAR_VERIFICACION", actor=self.admin)
        self.client.force_login(self.admin)
        self.assertContains(self.client.get(reverse("rrhh:clima_campanas")), "Pausada por verificación")
        detalle = self.client.get(reverse("rrhh:clima_detalle", args=[self.campana.pk]))
        self.assertContains(detalle, "Campaña pausada por revisión")
        self.assertNotContains(detalle, "Abrir campaña</button>")
        respuesta = self.client.post(reverse("rrhh:clima_accion", args=[self.campana.pk]), {"accion": "abrir"}, follow=True)
        self.assertContains(respuesta, "pausada por revisión de accesos")
        self.assertFalse(CampanaClima.objects.get(pk=self.campana.pk).recepcion_habilitada)
        with patch("rrhh.services_clima_verificacion.whatsapp.configuracion_faltante", return_value="sin canal"):
            sin_canal = self.client.post(reverse("rrhh:clima_accion", args=[self.campana.pk]),
                                         {"accion": "reanudar_verificada"}, follow=True)
        self.assertContains(sin_canal, "Falta habilitar la plantilla y el canal")
        self.assertFalse(CampanaClima.objects.get(pk=self.campana.pk).recepcion_habilitada)
        with patch("rrhh.services_clima_verificacion.whatsapp.configuracion_faltante", return_value=""), patch(
                "rrhh.services_clima_avisos.whatsapp.enviar_plantilla") as enviar:
            respuesta = self.client.post(reverse("rrhh:clima_accion", args=[self.campana.pk]),
                                         {"accion": "reanudar_verificada"}, follow=True)
            self.assertContains(respuesta, "Recepción verificada reanudada")
            enviar.assert_not_called()
        self.assertTrue(CampanaClima.objects.get(pk=self.campana.pk).recepcion_habilitada)
        from .services_clima_avisos import procesar_avisos_clima
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"}), patch(
                "rrhh.services_clima_avisos.whatsapp.enviar_plantilla") as enviar:
            self.assertEqual(procesar_avisos_clima(self.campana.pk)["procesados"], 0)
            enviar.assert_not_called()
        self.assertFalse(AvisoClima.objects.filter(participante=self.persona).exists())


class ReaperturaHeredadaTests(TransactionTestCase):
    def test_solo_la_respuesta_de_la_misma_transaccion_queda_excluida(self):
        admin = get_user_model().objects.create_superuser("clima_legacy_admin", "admin@example.com", "pass")
        campana = CampanaClima.objects.create(titulo="Heredada", fecha_cierre=timezone.localdate() + timedelta(days=7),
                                              cuestionario=QUESTIONNAIRE, creada_por=admin)
        primero = Empleado.objects.create(nombre="Uno")
        segundo = Empleado.objects.create(nombre="Dos")
        p1 = ParticipanteClima.objects.create(campana=campana, empleado=primero, nombre="Uno")
        p2 = ParticipanteClima.objects.create(campana=campana, empleado=segundo, nombre="Dos")
        with transaction.atomic():
            r1 = RespuestaClima.objects.create(campana=campana, respuestas={"q_0": "privada 1"})
            p1.respondio = True
            p1.save(update_fields=["respondio"])
        with transaction.atomic():
            r2 = RespuestaClima.objects.create(campana=campana, respuestas={"q_0": "privada 2"})
            p2.respondio = True
            p2.save(update_fields=["respondio"])
        DisputaAccesoClima.objects.create(participante=p1)
        reabrir_disputa(p1.pk, admin)
        p1.refresh_from_db()
        p2.refresh_from_db()
        r1.refresh_from_db()
        r2.refresh_from_db()
        self.assertFalse(p1.respondio)
        self.assertTrue(r1.excluida_de_resultados)
        self.assertTrue(p2.respondio)
        self.assertFalse(r2.excluida_de_resultados)
