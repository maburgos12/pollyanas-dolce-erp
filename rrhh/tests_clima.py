from datetime import timedelta
import json
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.core import signing
from django.test import TestCase
from django.urls import reverse
from django.utils import timezone

from .models import AvisoClima, CampanaClima, Empleado, EventoCampanaClima, ParticipanteClima, RespuestaClima
from .views_clima import QUESTIONNAIRE
from .services_clima_avisos import _pausa_vigente, digest_telefono, enviar_confirmacion_clima, procesar_avisos_clima
from core.whatsapp import ResultadoWhatsApp, enviar_plantilla


class PreparacionClimaTests(TestCase):
    def setUp(self):
        self.admin = get_user_model().objects.create_superuser("clima_admin", "admin@example.com", "test-pass")
        self.other = get_user_model().objects.create_user("clima_other", password="test-pass")
        self.active = Empleado.objects.create(nombre="Persona activa", departamento=Empleado.DEP_PRODUCCION)
        self.inactive = Empleado.objects.create(nombre="Persona inactiva", activo=False)
        self.url = reverse("rrhh:clima_campanas")

    def test_campana_guardada_es_borrador_con_preguntas_y_foto_del_padron(self):
        self.client.force_login(self.admin)
        self.assertContains(self.client.get(self.url), "Contacto personal: Sin contacto")
        response = self.client.post(self.url, {
            "titulo": "Clima 2026", "fecha_cierre": (timezone.localdate() + timedelta(days=14)).isoformat(),
            "empleados": [str(self.active.pk), str(self.active.pk)],
        })
        self.assertEqual(response.status_code, 302)
        campana = CampanaClima.objects.get()
        participante = ParticipanteClima.objects.get(campana=campana)
        self.assertEqual(campana.participantes.count(), 1)
        self.assertFalse(campana.recepcion_habilitada)
        self.assertEqual(participante.empleado, self.active)
        self.assertEqual(participante.departamento, Empleado.DEP_PRODUCCION)
        self.assertEqual(sum(q["type"] == "choice" for s in campana.cuestionario["sections"] for q in s["questions"]), 23)
        self.assertEqual(sum(q["type"] == "text" for s in campana.cuestionario["sections"] for q in s["questions"]), 3)

    def test_campana_guarda_foto_del_equipo_directo_de_direccion(self):
        director = Empleado.objects.create(nombre="Director de prueba",
                                           nivel_organizacional=Empleado.NIVEL_DIRECCION)
        self.active.jefe_directo = director
        self.active.nivel_organizacional = Empleado.NIVEL_JEFATURA
        self.active.save()
        self.client.force_login(self.admin)
        self.client.post(self.url, {
            "titulo": "Clima dirección", "fecha_cierre": (timezone.localdate() + timedelta(days=14)).isoformat(),
            "empleados": [str(self.active.pk), str(director.pk)],
        })
        participante = ParticipanteClima.objects.get(empleado=self.active)
        self.assertTrue(participante.es_equipo_direccion)
        director.jefe_directo = None
        director.save()
        self.assertTrue(ParticipanteClima.objects.get(pk=participante.pk).es_equipo_direccion)

    def test_listado_distingue_campana_activa_de_borrador(self):
        fecha = timezone.localdate() + timedelta(days=14)
        CampanaClima.objects.create(
            titulo="Campaña activa", fecha_cierre=fecha, cuestionario=QUESTIONNAIRE,
            creada_por=self.admin, recepcion_habilitada=True, abierta_en=timezone.now(),
        )
        CampanaClima.objects.create(
            titulo="Campaña pendiente", fecha_cierre=fecha, cuestionario=QUESTIONNAIRE,
            creada_por=self.admin,
        )
        self.client.force_login(self.admin)
        response = self.client.get(self.url)
        self.assertNotContains(response, "Campañas en borrador")
        self.assertContains(response, "Campaña activa</a><span>Activa")
        self.assertContains(response, "Campaña pendiente</a><span>Borrador")

    def test_no_admite_empleado_inactivo(self):
        self.client.force_login(self.admin)
        response = self.client.post(self.url, {
            "titulo": "Clima 2026", "fecha_cierre": (timezone.localdate() + timedelta(days=14)).isoformat(),
            "empleados": [str(self.inactive.pk)],
        })
        self.assertEqual(response.status_code, 200)
        self.assertEqual(CampanaClima.objects.count(), 0)

    def test_usuario_sin_permiso_no_ve_ni_crea_campana(self):
        self.client.force_login(self.other)
        self.assertEqual(self.client.get(self.url).status_code, 403)
        self.assertEqual(self.client.post(self.url).status_code, 403)

    def test_liga_y_qr_solo_administracion_y_caducidad_publica(self):
        campana = CampanaClima.objects.create(
            titulo="Clima 2026", fecha_cierre=timezone.localdate() + timedelta(days=14),
            cuestionario={}, creada_por=self.admin,
        )
        participante = ParticipanteClima.objects.create(
            campana=campana, empleado=self.active, nombre=self.active.nombre,
            departamento=self.active.departamento,
        )
        acceso = reverse("rrhh:clima_acceso_individual", args=[campana.pk, participante.pk])
        self.client.force_login(self.other)
        self.assertEqual(self.client.get(acceso).status_code, 403)
        self.client.force_login(self.admin)
        self.assertContains(self.client.get(acceso), "data:image/svg+xml;base64")
        token = signing.Signer(salt="rrhh.clima").sign(str(participante.pk))
        publica = reverse("rrhh:clima_acceso_publico", args=[token])
        self.client.logout()
        response = self.client.get(publica)
        self.assertEqual(response.status_code, 200)
        self.assertNotContains(response, participante.nombre)
        self.assertEqual(self.client.get(reverse("rrhh:clima_acceso_publico", args=[token + "x"])).status_code, 404)
        campana.fecha_cierre = timezone.localdate() - timedelta(days=1)
        campana.save(update_fields=["fecha_cierre"])
        self.assertEqual(self.client.get(publica).status_code, 410)

    def test_respuesta_separada_y_solo_una_por_participante(self):
        campana = CampanaClima.objects.create(
            titulo="Prueba", fecha_cierre=timezone.localdate() + timedelta(days=14),
            cuestionario=QUESTIONNAIRE, creada_por=self.admin,
        )
        participante = ParticipanteClima.objects.create(
            campana=campana, empleado=self.active, nombre=self.active.nombre,
            departamento=self.active.departamento,
        )
        token = signing.Signer(salt="rrhh.clima").sign(str(participante.pk))
        url = reverse("rrhh:clima_acceso_publico", args=[token])
        self.assertContains(self.client.get(url), "todavía no está disponible")
        campana.recepcion_habilitada = True
        campana.save(update_fields=["recepcion_habilitada"])
        self.assertContains(self.client.get(url), "Encuesta de clima laboral")
        self.assertFalse(ParticipanteClima.objects.get(pk=participante.pk).respondio)
        self.assertIsNotNone(ParticipanteClima.objects.get(pk=participante.pk).liga_consultada_en)
        preguntas = [q for s in QUESTIONNAIRE["sections"] for q in s["questions"]]
        datos = {f"q_{i}": q["options"][0] if q["type"] == "choice" else "No tengo comentarios"
                 for i, q in enumerate(preguntas)}
        invalidos = dict(datos, q_0="opción inventada")
        self.assertEqual(self.client.post(url, dict(invalidos, accion="enviar_encuesta")).status_code, 200)
        self.assertEqual(RespuestaClima.objects.count(), 0)
        incompletos = dict(datos, q_23="   ")
        self.assertContains(self.client.post(url, dict(incompletos, accion="enviar_encuesta")), "Faltan respuestas")
        self.assertEqual(RespuestaClima.objects.count(), 0)
        self.assertContains(self.client.get(url), "Encuesta de clima laboral")
        self.client.post(url, datos)
        self.assertEqual(RespuestaClima.objects.count(), 0)
        self.assertContains(self.client.post(url, dict(datos, accion="enviar_encuesta")), "encuesta completa quedó registrada")
        self.assertEqual(RespuestaClima.objects.count(), 1)
        self.assertEqual(len(RespuestaClima.objects.get().respuestas), len(preguntas))
        self.assertTrue(ParticipanteClima.objects.get(pk=participante.pk).respondio)
        self.assertNotIn("empleado", [f.name for f in RespuestaClima._meta.fields])
        self.assertNotIn("participante", [f.name for f in RespuestaClima._meta.fields])
        self.assertContains(self.client.post(url, dict(datos, accion="enviar_encuesta")), "ya fue registrada")
        self.assertEqual(RespuestaClima.objects.count(), 1)

    @patch("rrhh.tasks.enviar_confirmacion_clima.delay")
    def test_confirmacion_solo_despues_de_guardar_respuesta_completa(self, encolar):
        campana = CampanaClima.objects.create(
            titulo="Prueba", fecha_cierre=timezone.localdate() + timedelta(days=14),
            cuestionario=QUESTIONNAIRE, creada_por=self.admin, recepcion_habilitada=True,
        )
        self.active.telefono = "6671234567"
        self.active.save(update_fields=["telefono"])
        persona = ParticipanteClima.objects.create(
            campana=campana, empleado=self.active, nombre=self.active.nombre,
            envio_whatsapp_autorizado=True,
        )
        url = reverse("rrhh:clima_acceso_publico", args=[signing.Signer(salt="rrhh.clima").sign(str(persona.pk))])
        preguntas = [q for s in QUESTIONNAIRE["sections"] for q in s["questions"]]
        datos = {f"q_{i}": q["options"][0] if q["type"] == "choice" else "Sin comentarios"
                 for i, q in enumerate(preguntas)}
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"}):
            self.client.post(url, {**{k: v for k, v in datos.items() if k != "q_25"}, "accion": "enviar_encuesta"})
            self.assertFalse(AvisoClima.objects.filter(tipo=AvisoClima.CONFIRMACION).exists())
            encolar.assert_not_called()
            with self.captureOnCommitCallbacks(execute=True):
                self.client.post(url, dict(datos, accion="enviar_encuesta"))
            self.assertEqual(AvisoClima.objects.filter(tipo=AvisoClima.CONFIRMACION).count(), 1)
            encolar.assert_called_once()
            self.client.post(url, dict(datos, accion="enviar_encuesta"))
            self.assertEqual(AvisoClima.objects.filter(tipo=AvisoClima.CONFIRMACION).count(), 1)

    def test_resultados_ocultos_con_menos_de_cinco_respuestas(self):
        campana = CampanaClima.objects.create(
            titulo="Prueba", fecha_cierre=timezone.localdate() + timedelta(days=14),
            cuestionario=QUESTIONNAIRE, creada_por=self.admin,
        )
        RespuestaClima.objects.create(campana=campana, departamento="PRODUCCION", respuestas={"q_0": "De acuerdo"})
        self.client.force_login(self.admin)
        response = self.client.get(reverse("rrhh:clima_detalle", args=[campana.pk]))
        self.assertContains(response, "al menos cinco formularios completos y únicos")
        self.assertNotContains(response, "De acuerdo: 1")

    def test_resultados_muestran_avance_de_encuestas_completas_sin_revelar_respuestas(self):
        from .services_clima_verificacion import cifrar_respuesta_ref

        campana = CampanaClima.objects.create(
            titulo="Diciembre", fecha_cierre=timezone.localdate() + timedelta(days=14),
            cuestionario=QUESTIONNAIRE, creada_por=self.admin, recepcion_habilitada=True,
        )
        for indice in range(57):
            empleado = Empleado.objects.create(nombre=f"Persona {indice}")
            persona = ParticipanteClima.objects.create(
                campana=campana, empleado=empleado, nombre=empleado.nombre,
                respondio=indice < 9,
            )
            if indice < 9:
                datos = {f"q_{i}": pregunta["options"][0] if pregunta["type"] == "choice" else "Sin comentarios"
                         for i, pregunta in enumerate(q for s in QUESTIONNAIRE["sections"] for q in s["questions"])}
                respuesta = RespuestaClima.objects.create(campana=campana, departamento=persona.departamento,
                                                          respuestas=datos)
                persona.respuesta_ref_cifrada = cifrar_respuesta_ref(respuesta.pk)
                persona.save(update_fields=["respuesta_ref_cifrada"])
        self.client.force_login(self.admin)
        response = self.client.get(reverse("rrhh:clima_detalle", args=[campana.pk]))
        self.assertContains(response, "9 de 57")
        self.assertContains(response, "16 %")
        self.assertContains(response, 'value="9" max="57" aria-label="9 de 57 encuestas completas"')
        self.assertNotContains(response, "Toda la campaña · 9 respuestas")

    def test_agregados_solo_al_cerrar_y_sin_areas_pequenas(self):
        campana = CampanaClima.objects.create(
            titulo="Prueba", fecha_cierre=timezone.localdate() + timedelta(days=14),
            cuestionario=QUESTIONNAIRE, creada_por=self.admin, recepcion_habilitada=True,
        )
        from .services_clima_verificacion import cifrar_respuesta_ref
        preguntas = [q for s in QUESTIONNAIRE["sections"] for q in s["questions"]]
        datos = {f"q_{i}": q["options"][0] if q["type"] == "choice" else "Sin comentarios"
                 for i, q in enumerate(preguntas)}
        for indice, area in enumerate(["Producción"] * 5 + ["Ventas"]):
            empleado = Empleado.objects.create(nombre=f"Persona {indice}")
            respuesta = RespuestaClima.objects.create(campana=campana, departamento=area, respuestas=datos)
            ParticipanteClima.objects.create(campana=campana, empleado=empleado, nombre=empleado.nombre,
                                            respondio=True, autoria_confirmada_en=timezone.now(),
                                            respuesta_ref_cifrada=cifrar_respuesta_ref(respuesta.pk))
        self.client.force_login(self.admin)
        url = reverse("rrhh:clima_detalle", args=[campana.pk])
        self.assertNotContains(self.client.get(url), "Toda la campaña · 6 respuestas")
        campana.recepcion_habilitada = False
        campana.save(update_fields=["recepcion_habilitada"])
        self.assertContains(self.client.get(url), "Activar resultados")
        self.assertNotContains(self.client.get(url), "Toda la campaña · 6 respuestas")
        self.assertEqual(self.client.get(reverse("rrhh:clima_resultados_pdf", args=[campana.pk])).status_code, 404)
        self.client.post(reverse("rrhh:clima_accion", args=[campana.pk]), {"accion": "publicar_resultados"})
        response = self.client.get(url)
        self.assertEqual([(grupo["nombre"], grupo["total"]) for grupo in response.context["resultados"]],
                         [("Toda la campaña", 6)])
        self.assertNotContains(response, "Producción · 5 respuestas")
        self.assertNotContains(response, "Ventas · 1 respuesta")
        pdf = self.client.get(reverse("rrhh:clima_resultados_pdf", args=[campana.pk]))
        self.assertEqual(pdf.status_code, 200)
        self.assertEqual(pdf["Content-Type"], "application/pdf")
        self.assertTrue(pdf.content.startswith(b"%PDF"))

    def test_cobertura_actual_detecta_contactos_compartidos_sin_mostrarlos(self):
        self.active.email = "Compartido@Example.com"
        self.active.save(update_fields=["email"])
        segundo = Empleado.objects.create(nombre="Segunda persona", email="compartido@example.com")
        tercero = Empleado.objects.create(nombre="Tercera persona", telefono="667 123 4567")
        sin_contacto = Empleado.objects.create(nombre="Cuarta persona")
        self.client.force_login(self.admin)
        principal = self.client.get(self.url)
        self.assertContains(principal, "1 de 4 personas")
        self.assertContains(principal, "1 no tiene contacto utilizable")
        self.assertContains(principal, "2 comparten correo o teléfono")
        campana = CampanaClima.objects.create(
            titulo="Ensayo", fecha_cierre=timezone.localdate() + timedelta(days=14),
            cuestionario=QUESTIONNAIRE, creada_por=self.admin,
        )
        for empleado in [self.active, segundo, tercero, sin_contacto, self.inactive]:
            ParticipanteClima.objects.create(
                campana=campana, empleado=empleado, nombre=empleado.nombre,
                departamento=empleado.departamento,
            )
        detalle = reverse("rrhh:clima_detalle", args=[campana.pk])
        self.client.force_login(self.other)
        self.assertEqual(self.client.get(detalle).status_code, 403)
        self.client.force_login(self.admin)
        response = self.client.get(detalle)
        self.assertContains(response, "Pendientes: 5; con contacto personal de formato utilizable y no compartido: 1")
        self.assertContains(response, "con dato compartido: 2")
        self.assertContains(response, "ya inactivas: 1")
        self.assertNotContains(response, "Compartido@Example.com")
        self.assertNotContains(response, "667 123 4567")
        segundo.email = "unico@example.com"
        segundo.save(update_fields=["email"])
        self.assertContains(self.client.get(detalle), "Pendientes: 5; con contacto personal de formato utilizable y no compartido: 3")
        self.assertFalse(CampanaClima.objects.get(pk=campana.pk).recepcion_habilitada)


class AvisosClimaTests(TestCase):
    def setUp(self):
        admin = get_user_model().objects.create_superuser("clima_aviso_admin", "admin@example.com", "pass")
        self.campana = CampanaClima.objects.create(
            titulo="Prueba", fecha_cierre=timezone.localdate() + timedelta(days=14),
            cuestionario=QUESTIONNAIRE, creada_por=admin, envio_solicitado_en=timezone.now(),
        )
        empleado = Empleado.objects.create(nombre="Ana Ejemplo", telefono="6671234567")
        self.persona = ParticipanteClima.objects.create(
            campana=self.campana, empleado=empleado, nombre=empleado.nombre,
            envio_whatsapp_autorizado=True,
            telefono_autorizado_digest=digest_telefono("526671234567"),
        )

    @patch("rrhh.services_clima_avisos.whatsapp.enviar_plantilla")
    def test_pausa_reanudacion_y_nueva_pausa_controlan_recordatorio(self, enviar):
        enviar.return_value = ResultadoWhatsApp("ENVIADO", referencia="wamid.recordatorio")
        self.campana.recepcion_habilitada = True
        self.campana.save(update_fields=["recepcion_habilitada"])
        AvisoClima.objects.create(
            participante=self.persona, tipo=AvisoClima.INVITACION, estado="ENVIADO",
            intentado_en=timezone.now() - timedelta(days=4),
        )
        EventoCampanaClima.objects.create(
            campana=self.campana, accion="PAUSAR_VERIFICACION", actor=self.campana.creada_por,
        )
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"}):
            self.assertTrue(_pausa_vigente(self.campana))
            self.assertEqual(procesar_avisos_clima(campana_id=self.campana.pk)["procesados"], 0)
            enviar.assert_not_called()
            EventoCampanaClima.objects.create(
                campana=self.campana, accion="REANUDAR_VERIFICADA", actor=self.campana.creada_por,
            )
            self.assertFalse(_pausa_vigente(self.campana))
            self.assertEqual(procesar_avisos_clima(campana_id=self.campana.pk)["procesados"], 1)
            self.assertTrue(AvisoClima.objects.filter(participante=self.persona, tipo=AvisoClima.RECORDATORIO,
                                                      estado="ENVIADO").exists())
            enviar.assert_called_once()
            EventoCampanaClima.objects.create(
                campana=self.campana, accion="PAUSAR_VERIFICACION", actor=self.campana.creada_por,
            )
            self.assertTrue(_pausa_vigente(self.campana))

    @patch("rrhh.services_clima_avisos.whatsapp.enviar_plantilla")
    def test_liga_recuperada_no_recibe_recordatorio_antes_del_envio_explicito(self, enviar):
        enviar.return_value = ResultadoWhatsApp("ENVIADO", referencia="wamid.recuperada")
        self.campana.recepcion_habilitada = True
        self.campana.save(update_fields=["recepcion_habilitada"])
        self.persona.acceso_version = 2
        self.persona.save(update_fields=["acceso_version"])
        AvisoClima.objects.create(
            participante=self.persona, tipo=AvisoClima.INVITACION, estado="ENVIADO",
            intentado_en=timezone.now() - timedelta(days=4),
        )
        EventoCampanaClima.objects.create(
            campana=self.campana, accion="PAUSAR_VERIFICACION", actor=self.campana.creada_por,
        )
        EventoCampanaClima.objects.create(
            campana=self.campana, accion="REANUDAR_VERIFICADA", actor=self.campana.creada_por,
        )
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"}):
            self.assertEqual(procesar_avisos_clima(campana_id=self.campana.pk)["procesados"], 0)
            enviar.assert_not_called()
            EventoCampanaClima.objects.create(
                campana=self.campana, participante=self.persona, accion="ENVIAR_LIGA_REEMITIDA",
                actor=self.campana.creada_por, detalle="v2 ENVIADO wamid.recuperada",
            )
            self.assertEqual(procesar_avisos_clima(campana_id=self.campana.pk)["procesados"], 0)
            self.assertFalse(AvisoClima.objects.filter(participante=self.persona,
                                                      tipo=AvisoClima.RECORDATORIO).exists())
            enviar.assert_not_called()

    def test_migracion_recupera_wamid_de_ligas_reemitidas(self):
        from django.apps import apps
        from importlib import import_module
        recuperar = import_module("rrhh.migrations.0071_clima_trazabilidad_acceso_y_avisos").recuperar_reenvios
        self.persona.acceso_version = 2
        self.persona.save(update_fields=["acceso_version"])
        AvisoClima.objects.create(participante=self.persona, tipo=AvisoClima.INVITACION,
                                  estado="ENVIADO", referencia_externa="wamid.original")
        EventoCampanaClima.objects.create(
            campana=self.campana, participante=self.persona, accion="REENVIAR_INVITACION_DIRIGIDA",
            actor=self.campana.creada_por, detalle="v1 ENVIADO wamid.dirigida",
        )
        EventoCampanaClima.objects.create(
            campana=self.campana, participante=self.persona, accion="ENVIAR_LIGA_REEMITIDA",
            actor=self.campana.creada_por, detalle="v2 ENVIADO wamid.historica",
        )
        recuperar(apps, None)
        aviso = AvisoClima.objects.get(participante=self.persona, tipo=AvisoClima.INVITACION, acceso_version=2)
        self.assertEqual((aviso.acceso_version, aviso.referencia_externa), (2, "wamid.historica"))
        self.assertEqual(AvisoClima.objects.get(participante=self.persona, tipo=AvisoClima.INVITACION,
                                               acceso_version=1, intento=2).referencia_externa, "wamid.dirigida")

    @patch("rrhh.services_clima_avisos.whatsapp.enviar_plantilla")
    def test_confirmacion_una_vez_y_sin_respuestas_ni_liga(self, enviar):
        enviar.return_value = ResultadoWhatsApp("ENVIADO", referencia="wamid.confirmacion")
        aviso = AvisoClima.objects.create(participante=self.persona, tipo=AvisoClima.CONFIRMACION)
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"}):
            self.assertFalse(enviar_confirmacion_clima(aviso.pk))
            self.persona.respondio = True
            self.persona.save(update_fields=["respondio"])
            self.assertTrue(enviar_confirmacion_clima(aviso.pk))
            self.assertFalse(enviar_confirmacion_clima(aviso.pk))
        enviar.assert_called_once_with(
            telefono="526671234567", plantilla="clima_laboral_confirmacion_v1", parametros=[],
        )
        self.assertEqual(AvisoClima.objects.get(pk=aviso.pk).estado, "ENVIADO")

    @patch("rrhh.services_clima_avisos.whatsapp.enviar_plantilla")
    def test_confirmacion_respetando_flag_y_numero_compartido(self, enviar):
        self.persona.respondio = True
        self.persona.save(update_fields=["respondio"])
        aviso = AvisoClima.objects.create(participante=self.persona, tipo=AvisoClima.CONFIRMACION)
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": ""}):
            self.assertFalse(enviar_confirmacion_clima(aviso.pk))
        empleado = Empleado.objects.create(nombre="Otro", telefono="6671234567")
        ParticipanteClima.objects.create(campana=self.campana, empleado=empleado, nombre=empleado.nombre)
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"}):
            self.assertFalse(enviar_confirmacion_clima(aviso.pk))
        enviar.assert_not_called()

    @patch("core.whatsapp.urllib.request.urlopen")
    def test_plantilla_sin_variables_omite_componentes_vacios(self, abrir):
        respuesta = abrir.return_value.__enter__.return_value
        respuesta.getcode.return_value = 200
        respuesta.read.return_value = b'{"messages":[{"id":"wamid.test"}]}'
        with patch.dict("os.environ", {
            "WHATSAPP_ENABLED": "1", "META_WHATSAPP_TOKEN": "test",
            "META_WHATSAPP_PHONE_NUMBER_ID": "123",
        }):
            self.assertEqual(enviar_plantilla(
                telefono="526671234567", plantilla="clima_laboral_confirmacion_v1", parametros=[],
            ).estado, "ENVIADO")
        payload = json.loads(abrir.call_args.args[0].data)
        self.assertNotIn("components", payload["template"])

    @patch("rrhh.services_clima_avisos.whatsapp.enviar_plantilla")
    def test_cerrada_o_flag_apagado_nunca_envia(self, enviar):
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"}):
            self.assertEqual(procesar_avisos_clima()["procesados"], 0)
        self.campana.recepcion_habilitada = True
        self.campana.save(update_fields=["recepcion_habilitada"])
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": ""}):
            self.assertEqual(procesar_avisos_clima()["procesados"], 0)
        enviar.assert_not_called()

    @patch("rrhh.services_clima_avisos.whatsapp.enviar_plantilla")
    def test_invitacion_una_vez_y_recordatorio_solo_si_sigue_pendiente(self, enviar):
        enviar.return_value = ResultadoWhatsApp("ENVIADO", referencia="wamid.test")
        self.campana.recepcion_habilitada = True
        self.campana.save(update_fields=["recepcion_habilitada"])
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"}):
            self.assertEqual(procesar_avisos_clima()["procesados"], 1)
            self.assertEqual(enviar.call_args.kwargs["plantilla"], "clima_laboral_invitacion_v2")
            self.assertEqual(enviar.call_args.kwargs["parametros"][0], "equipo")
            self.assertEqual(procesar_avisos_clima()["procesados"], 0)
            invitacion = AvisoClima.objects.get(tipo=AvisoClima.INVITACION)
            invitacion.intentado_en = timezone.now() - timedelta(days=4)
            invitacion.save(update_fields=["intentado_en"])
            self.assertEqual(procesar_avisos_clima()["procesados"], 1)
            self.assertEqual(procesar_avisos_clima()["procesados"], 0)
        self.assertEqual(enviar.call_count, 2)
        self.assertEqual(enviar.call_args.kwargs["plantilla"], "clima_laboral_recordatorio_v2")
        self.assertEqual(AvisoClima.objects.count(), 2)

    @patch("rrhh.services_clima_avisos.whatsapp.enviar_plantilla")
    def test_saludo_usa_primer_nombre_despues_de_dos_apellidos(self, enviar):
        enviar.return_value = ResultadoWhatsApp("ENVIADO", referencia="wamid.test")
        self.persona.nombre = "LUGO ESPINOZA PAULA ELIZABETH"
        self.persona.save(update_fields=["nombre"])
        self.campana.recepcion_habilitada = True
        self.campana.save(update_fields=["recepcion_habilitada"])
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"}):
            self.assertEqual(procesar_avisos_clima()["procesados"], 1)
        self.assertEqual(enviar.call_args.kwargs["parametros"][0], "Paula")

    @patch("rrhh.services_clima_avisos.whatsapp.enviar_plantilla")
    def test_no_recuerda_si_respondio_y_no_reintenta_incierto(self, enviar):
        enviar.return_value = ResultadoWhatsApp("INCIERTO")
        self.campana.recepcion_habilitada = True
        self.campana.save(update_fields=["recepcion_habilitada"])
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"}):
            self.assertEqual(procesar_avisos_clima()["procesados"], 1)
            self.assertEqual(procesar_avisos_clima()["procesados"], 0)
            AvisoClima.objects.filter(participante=self.persona).update(
                estado="ENVIADO", intentado_en=timezone.now() - timedelta(days=4))
            self.persona.respondio = True
            self.persona.save(update_fields=["respondio"])
            self.assertEqual(procesar_avisos_clima()["procesados"], 0)
        enviar.assert_called_once()

    @patch("rrhh.services_clima_avisos.whatsapp.enviar_plantilla")
    def test_entrega_fallida_no_genera_recordatorio_automatico(self, enviar):
        self.campana.recepcion_habilitada = True
        self.campana.save(update_fields=["recepcion_habilitada"])
        AvisoClima.objects.create(
            participante=self.persona, tipo=AvisoClima.INVITACION,
            estado="ENVIADO", entrega_estado="FALLIDO",
            intentado_en=timezone.now() - timedelta(days=4),
        )
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"}):
            self.assertEqual(procesar_avisos_clima()["procesados"], 0)
        enviar.assert_not_called()


    @patch("rrhh.services_clima_avisos.whatsapp.enviar_plantilla")
    def test_contacto_compartido_o_no_autorizado_se_omite(self, enviar):
        self.campana.recepcion_habilitada = True
        self.campana.save(update_fields=["recepcion_habilitada"])
        empleado = Empleado.objects.create(nombre="Otra persona", telefono="6671234567")
        ParticipanteClima.objects.create(campana=self.campana, empleado=empleado, nombre=empleado.nombre)
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"}):
            self.assertEqual(procesar_avisos_clima()["procesados"], 0)
        enviar.assert_not_called()

    @patch("rrhh.services_clima_avisos.whatsapp.enviar_plantilla")
    def test_baja_o_cambio_a_personal_externo_impide_envio(self, enviar):
        self.campana.recepcion_habilitada = True
        self.campana.save(update_fields=["recepcion_habilitada"])
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"}):
            self.persona.empleado.tipo_personal = Empleado.TIPO_EXTERNO
            self.persona.empleado.save(update_fields=["tipo_personal"])
            self.assertEqual(procesar_avisos_clima()["procesados"], 0)
            self.persona.empleado.tipo_personal = Empleado.TIPO_POLLYANA
            self.persona.empleado.activo = False
            self.persona.empleado.save(update_fields=["tipo_personal", "activo"])
            self.assertEqual(procesar_avisos_clima()["procesados"], 0)
        enviar.assert_not_called()

    @patch("rrhh.services_clima_avisos.whatsapp.enviar_plantilla", side_effect=TimeoutError)
    def test_excepcion_conserva_estado_incierto_y_no_renvia(self, enviar):
        self.campana.recepcion_habilitada = True
        self.campana.save(update_fields=["recepcion_habilitada"])
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"}):
            self.assertEqual(procesar_avisos_clima()["procesados"], 1)
            self.assertEqual(procesar_avisos_clima()["procesados"], 0)
        self.assertEqual(AvisoClima.objects.get().estado, "INCIERTO")
        enviar.assert_called_once()


class ControlCampanaClimaTests(TestCase):
    def setUp(self):
        self.admin = get_user_model().objects.create_superuser("clima_control", "control@example.com", "pass")
        self.campana = CampanaClima.objects.create(
            titulo="Diciembre de prueba", fecha_cierre=timezone.localdate() + timedelta(days=14),
            cuestionario=QUESTIONNAIRE, creada_por=self.admin,
        )
        self.empleado = Empleado.objects.create(nombre="LUGO ESPINOZA PAULA", telefono="6671234567")
        self.persona = ParticipanteClima.objects.create(campana=self.campana, empleado=self.empleado, nombre=self.empleado.nombre)
        self.url = reverse("rrhh:clima_accion", args=[self.campana.pk])
        self.client.force_login(self.admin)

    def accion(self, accion, **datos):
        return self.client.post(self.url, {"accion": accion, **datos}, HTTP_ACCEPT="application/json")

    def test_tabla_seguimiento_prioriza_pendientes_sin_mostrar_respuestas(self):
        from .services_clima_verificacion import cifrar_respuesta_ref

        pendiente = Empleado.objects.create(nombre="ANA PENDIENTE")
        ParticipanteClima.objects.create(campana=self.campana, empleado=pendiente, nombre=pendiente.nombre)
        self.persona.respondio = True
        datos = {f"q_{i}": pregunta["options"][0] if pregunta["type"] == "choice" else "Dato privado de Paula"
                 for i, pregunta in enumerate(q for s in QUESTIONNAIRE["sections"] for q in s["questions"])}
        respuesta = RespuestaClima.objects.create(campana=self.campana, departamento=self.persona.departamento,
                                                  respuestas=datos)
        self.persona.respuesta_ref_cifrada = cifrar_respuesta_ref(respuesta.pk)
        self.persona.save(update_fields=["respondio", "respuesta_ref_cifrada"])
        self.campana.recepcion_habilitada = True
        self.campana.save(update_fields=["recepcion_habilitada"])
        response = self.client.get(reverse("rrhh:clima_detalle", args=[self.campana.pk]))
        self.assertContains(response, "1 sin formulario")
        self.assertContains(response, "1 formulario completo")
        self.assertContains(response, "El QR y el mensaje de WhatsApp abren la misma liga individual")
        self.assertNotContains(response, "Dato privado de Paula")
        tabla = response.content.decode().split('id="seguimiento-clima"', 1)[1].split("</section>", 1)[0]
        self.assertLess(tabla.index("ANA PENDIENTE"), tabla.index("LUGO ESPINOZA PAULA"))
        self.assertIn("Formulario completo de liga individual", tabla)
        self.assertIn("Sin código registrado", tabla)
        self.assertIn("Sin formulario", tabla)

    def test_registro_sin_respuesta_ligada_requiere_revision(self):
        self.persona.respondio = True
        self.persona.respuesta_ref_cifrada = "referencia-cifrada"
        self.persona.save(update_fields=["respondio", "respuesta_ref_cifrada"])
        response = self.client.get(reverse("rrhh:clima_detalle", args=[self.campana.pk]))
        tabla = response.content.decode().split('id="seguimiento-clima"', 1)[1].split("</section>", 1)[0]
        self.assertIn("Vínculo por revisar", tabla)
        self.assertContains(response, "0 formularios completos")

    def test_envio_inmediato_va_a_cola_de_notificaciones(self):
        from config.celery import app

        self.assertEqual(
            app.amqp.router.route({}, "rrhh.procesar_avisos_clima_campana", args=(self.campana.pk,), kwargs={})["queue"].name,
            "notificaciones",
        )
        self.assertEqual(
            app.amqp.router.route({}, "rrhh.enviar_reenvios_clima", args=([1],), kwargs={})["queue"].name,
            "notificaciones",
        )

    def test_detalle_con_envio_solicitado_mantiene_boton_y_estado(self):
        self.accion("autorizar", participante_id=self.persona.pk, titularidad_confirmada="si")
        self.campana.recepcion_habilitada = True
        self.campana.envio_solicitado_en = timezone.now()
        self.campana.save(update_fields=["recepcion_habilitada", "envio_solicitado_en"])
        url = reverse("rrhh:clima_detalle", args=[self.campana.pk])
        respuesta = self.client.get(url)
        self.assertContains(respuesta, "Envío solicitado · todavía sin intentos")
        self.assertContains(respuesta, 'disabled>Enviar invitaciones por WhatsApp</button>')
        AvisoClima.objects.create(participante=self.persona, tipo=AvisoClima.INVITACION, estado="ENVIADO")
        respuesta = self.client.get(url)
        self.assertContains(respuesta, "Envío procesado por el ERP")
        self.assertContains(respuesta, "Meta aceptó el envío, pero todavía no podemos confirmar entrega")
        self.assertContains(respuesta, 'disabled>Enviar invitaciones por WhatsApp</button>')

    def test_detalle_muestra_solo_casos_pendientes_y_oculta_resto(self):
        pendiente = Empleado.objects.create(nombre="Pendiente de autorización", telefono="6672223344")
        corregir = Empleado.objects.create(nombre="Contacto por corregir", telefono="")
        ParticipanteClima.objects.create(campana=self.campana, empleado=pendiente, nombre=pendiente.nombre)
        ParticipanteClima.objects.create(campana=self.campana, empleado=corregir, nombre=corregir.nombre)
        self.accion("autorizar", participante_id=self.persona.pk, titularidad_confirmada="si")
        respuesta = self.client.get(reverse("rrhh:clima_detalle", args=[self.campana.pk]))
        self.assertEqual(respuesta.status_code, 200)
        self.assertEqual([p.nombre for p in respuesta.context["pendientes_autorizacion"]], [pendiente.nombre])
        self.assertEqual([p.nombre for p in respuesta.context["contactos_por_corregir"]], [corregir.nombre])
        self.assertEqual([p.nombre for p in respuesta.context["otros_participantes"]], [self.persona.nombre])
        self.assertContains(respuesta, "Por autorizar (1)")
        self.assertContains(respuesta, "Contactos por corregir (1)")
        self.assertContains(respuesta, "Ver la otra persona de la campaña")
        self.assertContains(respuesta, "Contactos autorizados para un envío futuro: 1")
        self.assertContains(respuesta, "Intentos de invitación: 0")
        self.assertContains(respuesta, 'disabled>Enviar invitaciones por WhatsApp</button>')
        autorizaciones = respuesta.content.decode().split('aria-labelledby="participantes"', 1)[1].split('aria-labelledby="apertura"', 1)[0]
        self.assertEqual(autorizaciones.count(self.persona.nombre), 1)

    def test_padron_borrador_se_corrige_solo_antes_de_autorizar(self):
        nueva = Empleado.objects.create(nombre="Nueva persona", telefono="6671112233")
        self.assertEqual(self.accion("padron", empleados=[str(nueva.pk)]).status_code, 200)
        self.assertEqual(list(self.campana.participantes.values_list("empleado_id", flat=True)), [nueva.pk])
        self.assertEqual(self.accion("padron", empleados=[str(self.empleado.pk), str(nueva.pk)]).status_code, 200)
        self.assertEqual(self.campana.participantes.count(), 2)
        self.assertEqual(self.accion("autorizar", participante_id=self.persona.pk, titularidad_confirmada="si").status_code, 404)
        incluida = self.campana.participantes.get(empleado=nueva)
        self.assertEqual(self.accion("autorizar", participante_id=incluida.pk, titularidad_confirmada="si").status_code, 200)
        self.assertEqual(self.accion("padron", empleados=[str(self.empleado.pk)]).status_code, 400)

    def test_autorizar_lote_solo_incluidas_aptas_sin_abrir_ni_enviar(self):
        segunda = Empleado.objects.create(nombre="Segunda persona", telefono="6672223344")
        sin_contacto = Empleado.objects.create(nombre="Sin contacto", telefono="")
        no_incluida = Empleado.objects.create(nombre="Fuera de campaña", telefono="6674445566")
        incluida = ParticipanteClima.objects.create(campana=self.campana, empleado=segunda, nombre=segunda.nombre)
        excluida = ParticipanteClima.objects.create(campana=self.campana, empleado=sin_contacto, nombre=sin_contacto.nombre)
        self.assertEqual(self.accion("autorizar_lote").status_code, 400)
        self.assertEqual(self.accion("autorizar_lote", titularidad_confirmada="si").status_code, 200)
        self.persona.refresh_from_db()
        incluida.refresh_from_db()
        excluida.refresh_from_db()
        self.assertTrue(self.persona.envio_whatsapp_autorizado)
        self.assertTrue(incluida.envio_whatsapp_autorizado)
        self.assertEqual(incluida.autorizado_por, self.admin)
        self.assertEqual(incluida.telefono_autorizado_digest, digest_telefono("526672223344"))
        self.assertFalse(excluida.envio_whatsapp_autorizado)
        self.assertFalse(self.campana.participantes.filter(empleado=no_incluida).exists())
        self.assertEqual(EventoCampanaClima.objects.get(campana=self.campana).accion, "AUTORIZAR_LOTE")
        self.campana.refresh_from_db()
        self.assertFalse(self.campana.recepcion_habilitada)
        self.assertIsNone(self.campana.envio_solicitado_en)
        self.assertEqual(AvisoClima.objects.filter(participante__campana=self.campana).count(), 0)

    def test_autorizar_lote_revalida_telefono_y_respeta_envio_solicitado(self):
        self.accion("autorizar", participante_id=self.persona.pk, titularidad_confirmada="si")
        anterior = self.persona.telefono_autorizado_digest
        self.empleado.telefono = "6677654321"
        self.empleado.save(update_fields=["telefono"])
        self.assertEqual(self.accion("autorizar_lote", titularidad_confirmada="si").status_code, 200)
        self.persona.refresh_from_db()
        self.assertNotEqual(self.persona.telefono_autorizado_digest, anterior)
        self.campana.envio_solicitado_en = timezone.now()
        self.campana.save(update_fields=["envio_solicitado_en"])
        self.assertEqual(self.accion("autorizar_lote", titularidad_confirmada="si").status_code, 400)

    def test_autorizar_lote_excluye_telefonos_compartidos(self):
        duplicada = Empleado.objects.create(nombre="Comparte teléfono", telefono="6671234567")
        otra = ParticipanteClima.objects.create(campana=self.campana, empleado=duplicada, nombre=duplicada.nombre)
        self.assertEqual(self.accion("autorizar_lote", titularidad_confirmada="si").status_code, 400)
        self.assertFalse(ParticipanteClima.objects.get(pk=self.persona.pk).envio_whatsapp_autorizado)
        self.assertFalse(ParticipanteClima.objects.get(pk=otra.pk).envio_whatsapp_autorizado)

    def test_orden_autorizacion_apertura_envio_y_auditoria(self):
        self.assertEqual(self.accion("abrir").status_code, 400)
        self.assertEqual(self.accion("autorizar", participante_id=self.persona.pk).status_code, 400)
        self.assertEqual(self.accion("autorizar", participante_id=self.persona.pk, titularidad_confirmada="si").status_code, 200)
        self.persona.refresh_from_db()
        self.assertEqual(self.persona.telefono_autorizado_digest, digest_telefono("526671234567"))
        self.assertEqual(self.accion("enviar").status_code, 400)
        self.assertEqual(self.accion("abrir").status_code, 200)
        self.assertEqual(self.accion("enviar").status_code, 400)
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"}):
            with patch("rrhh.tasks.procesar_avisos_clima_campana.delay") as cola:
                with self.captureOnCommitCallbacks(execute=True):
                    self.assertEqual(self.accion("enviar").status_code, 200)
                self.assertEqual(self.accion("enviar").status_code, 200)
                cola.assert_called_once_with(self.campana.pk)
        self.assertEqual(list(EventoCampanaClima.objects.filter(campana=self.campana).values_list("accion", flat=True)),
                         ["ENVIAR", "ABRIR", "AUTORIZAR"])

    def test_cambio_de_numero_y_baja_bloquean_apertura_o_envio(self):
        self.accion("autorizar", participante_id=self.persona.pk, titularidad_confirmada="si")
        self.empleado.telefono = "6677654321"
        self.empleado.save(update_fields=["telefono"])
        self.assertEqual(self.accion("abrir").status_code, 400)
        self.assertFalse(CampanaClima.objects.get(pk=self.campana.pk).recepcion_habilitada)
        self.accion("revocar", participante_id=self.persona.pk)
        self.accion("autorizar", participante_id=self.persona.pk, titularidad_confirmada="si")
        self.assertEqual(self.accion("abrir").status_code, 200)
        self.empleado.activo = False
        self.empleado.save(update_fields=["activo"])
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"}):
            self.assertEqual(self.accion("enviar").status_code, 400)
        self.assertIsNone(CampanaClima.objects.get(pk=self.campana.pk).envio_solicitado_en)

    @patch("rrhh.services_clima_avisos.whatsapp.enviar_plantilla")
    def test_barrido_no_toma_campanas_no_enviadas_ni_telefonos_cambiados(self, enviar):
        self.accion("autorizar", participante_id=self.persona.pk, titularidad_confirmada="si")
        self.accion("abrir")
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"}):
            self.assertEqual(procesar_avisos_clima()["procesados"], 0)
            self.campana.envio_solicitado_en = timezone.now()
            self.campana.save(update_fields=["envio_solicitado_en"])
            self.empleado.telefono = "6677654321"
            self.empleado.save(update_fields=["telefono"])
            self.assertEqual(procesar_avisos_clima(campana_id=self.campana.pk)["procesados"], 0)
        enviar.assert_not_called()

    @patch("rrhh.services_clima_avisos.whatsapp.enviar_plantilla")
    def test_envio_acotado_a_la_campana_solicitada(self, enviar):
        enviar.return_value = ResultadoWhatsApp("ENVIADO", referencia="wamid.test")
        otra = CampanaClima.objects.create(
            titulo="Otra prueba", fecha_cierre=self.campana.fecha_cierre,
            cuestionario=QUESTIONNAIRE, creada_por=self.admin,
            recepcion_habilitada=True, envio_solicitado_en=timezone.now(),
        )
        otra_empleada = Empleado.objects.create(nombre="Otra persona", telefono="6677654321")
        ParticipanteClima.objects.create(
            campana=otra, empleado=otra_empleada, nombre=otra_empleada.nombre,
            envio_whatsapp_autorizado=True, telefono_autorizado_digest=digest_telefono("526677654321"),
        )
        self.accion("autorizar", participante_id=self.persona.pk, titularidad_confirmada="si")
        self.accion("abrir")
        self.campana.envio_solicitado_en = timezone.now()
        self.campana.save(update_fields=["envio_solicitado_en"])
        with patch.dict("os.environ", {"CLIMA_META_ENVIOS_HABILITADOS": "1"}):
            self.assertEqual(procesar_avisos_clima(campana_id=self.campana.pk)["procesados"], 1)
        self.assertEqual(AvisoClima.objects.filter(participante__campana=self.campana).count(), 1)
        self.assertEqual(AvisoClima.objects.filter(participante__campana=otra).count(), 0)
        enviar.assert_called_once()

    def test_usuario_sin_gestion_no_puede_autorizar(self):
        otro = get_user_model().objects.create_user("clima_lector", password="pass")
        self.client.force_login(otro)
        self.assertEqual(self.accion("autorizar", participante_id=self.persona.pk, titularidad_confirmada="si").status_code, 403)
        self.assertEqual(self.accion("autorizar_lote", titularidad_confirmada="si").status_code, 403)
        self.assertFalse(ParticipanteClima.objects.get(pk=self.persona.pk).envio_whatsapp_autorizado)
