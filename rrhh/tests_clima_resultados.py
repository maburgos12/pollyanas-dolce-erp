"""Publicación explícita y reporte agregado de clima laboral."""

from datetime import timedelta

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse
from django.utils import timezone

from core.models import UserModuleAccess

from .models import CampanaClima, DisputaAccesoClima, Empleado, EventoCampanaClima, ParticipanteClima, RespuestaClima
from .services_clima_resultados import (
    ACCION_AUTORIZAR_REPORTE_DIRECCION, ACCION_PUBLICAR, ACCION_PUBLICAR_ABIERTAS,
    ACCION_PUBLICAR_ABIERTAS_LIDER, ACCION_REVOCAR_REPORTE_DIRECCION,
    acceso_direccion, acceso_reporte_direccion, datos_resultados,
)
from .services_clima_verificacion import cifrar_respuesta_ref
from .views_clima import QUESTIONNAIRE


class PublicacionResultadosClimaTests(TestCase):
    def setUp(self):
        self.admin = get_user_model().objects.create_superuser("clima_resultados", "admin@example.com", "pass")
        self.otro = get_user_model().objects.create_user("clima_sin_permiso", password="pass")
        self.campana = CampanaClima.objects.create(
            titulo="Diciembre de prueba", fecha_cierre=timezone.localdate() - timedelta(days=1),
            cuestionario=QUESTIONNAIRE, creada_por=self.admin, recepcion_habilitada=True,
        )
        self.url = reverse("rrhh:clima_detalle", args=[self.campana.pk])
        self.accion = reverse("rrhh:clima_accion", args=[self.campana.pk])
        self.pdf = reverse("rrhh:clima_resultados_pdf", args=[self.campana.pk])
        self.preguntas = [q for s in QUESTIONNAIRE["sections"] for q in s["questions"]]

    def respuesta(self, indice, *, confirmada=True, completa=True, area="Producción", lider=False,
                  comentario="Sin comentarios"):
        empleado = Empleado.objects.create(nombre=f"Persona {indice}")
        datos = {f"q_{i}": q["options"][0] if q["type"] == "choice" else comentario
                 for i, q in enumerate(self.preguntas)}
        if not completa:
            datos.pop("q_25")
        respuesta = RespuestaClima.objects.create(campana=self.campana, departamento=area, respuestas=datos)
        persona = ParticipanteClima.objects.create(
            campana=self.campana, empleado=empleado, nombre=empleado.nombre, respondio=True,
            autoria_confirmada_en=timezone.now() if confirmada else None,
            respuesta_ref_cifrada=cifrar_respuesta_ref(respuesta.pk),
            es_equipo_direccion=lider,
        )
        return persona

    def test_publica_liga_directa_completa_y_pdf_coincide(self):
        for i in range(5):
            self.respuesta(i)
        self.respuesta(5, confirmada=False, area="Ventas")
        self.client.force_login(self.admin)
        self.assertContains(self.client.get(self.url), "Activar resultados")
        self.assertNotContains(self.client.get(self.url), "Toda la campaña · 6 respuestas")
        self.assertEqual(self.client.get(self.pdf).status_code, 404)
        with self.captureOnCommitCallbacks(execute=True):
            response = self.client.post(self.accion, {"accion": "publicar_resultados"})
        self.assertEqual(response.status_code, 302)
        self.assertEqual(EventoCampanaClima.objects.filter(campana=self.campana, accion=ACCION_PUBLICAR).count(), 1)
        self.assertEqual([(grupo["nombre"], grupo["total"]) for grupo in self.client.get(self.url).context["resultados"]],
                         [("Toda la campaña", 6)])
        self.assertNotContains(self.client.get(self.url), "Ventas · 1 respuesta")
        self.assertContains(self.client.get(self.url), "Abrir e imprimir reporte PDF")
        self.assertEqual(datos_resultados(self.campana)["confirmadas"], 5)
        self.assertEqual(datos_resultados(self.campana)["validas"], 6)
        self.assertEqual(datos_resultados(self.campana)["grupos"][0]["secciones"][0]["favorables"], 100)
        pdf = self.client.get(self.pdf)
        self.assertEqual(pdf.status_code, 200)
        self.assertTrue(pdf.content.startswith(b"%PDF"))
        self.assertIn("inline", pdf["Content-Disposition"])
        self.client.post(self.accion, {"accion": "publicar_resultados"})
        self.assertEqual(EventoCampanaClima.objects.filter(campana=self.campana, accion=ACCION_PUBLICAR).count(), 1)

    def test_bloquea_incompletas(self):
        for i in range(5):
            self.respuesta(i, completa=i != 0)
        self.client.force_login(self.admin)
        self.assertNotContains(self.client.get(self.url), "Activar resultados")
        self.client.post(self.accion, {"accion": "publicar_resultados"})
        self.assertFalse(EventoCampanaClima.objects.filter(campana=self.campana, accion=ACCION_PUBLICAR).exists())

    def test_disputa_pendiente_bloquea_publicacion(self):
        for i in range(5):
            persona = self.respuesta(i)
        disputa = persona
        DisputaAccesoClima.objects.create(participante=disputa)
        self.client.force_login(self.admin)
        self.assertNotContains(self.client.get(self.url), "Activar resultados")
        self.client.post(self.accion, {"accion": "publicar_resultados"})
        self.assertFalse(EventoCampanaClima.objects.filter(campana=self.campana, accion=ACCION_PUBLICAR).exists())

    def test_sin_permiso_no_activa_ni_descarga(self):
        for i in range(5):
            self.respuesta(i)
        self.client.force_login(self.otro)
        self.assertEqual(self.client.post(self.accion, {"accion": "publicar_resultados"}).status_code, 403)
        self.assertEqual(self.client.get(self.pdf).status_code, 403)
        self.assertFalse(EventoCampanaClima.objects.filter(campana=self.campana, accion=ACCION_PUBLICAR).exists())

    def test_area_pequena_se_fusiona_sin_publicar_su_total_individual(self):
        for i in range(6):
            self.respuesta(i, area="Producción")
        for i in range(6, 12):
            self.respuesta(i, area="Ventas")
        self.respuesta(12, area="RRHH")
        nombres = [grupo["nombre"] for grupo in datos_resultados(self.campana)["grupos"]]
        self.assertEqual(nombres, ["Toda la campaña", "Producción + RRHH", "Ventas"])
        self.assertEqual([grupo["total"] for grupo in datos_resultados(self.campana)["grupos"]], [13, 7, 6])

    def test_direccion_muestra_preguntas_y_publica_abiertas_lider_tras_revision_separada(self):
        Empleado.objects.create(nombre="Dirección", usuario_erp=self.admin,
                                nivel_organizacional=Empleado.NIVEL_DIRECCION)
        for i in range(6):
            self.respuesta(i, area="PRODUCCION", comentario="Comentario producción")
            self.respuesta(i + 6, area="VENTAS", comentario="Comentario ventas")
        for i in range(4):
            self.respuesta(i + 12, area="ADMINISTRACION", lider=True,
                           comentario="Texto reservado de Dirección")
        EventoCampanaClima.objects.create(campana=self.campana, actor=self.admin, accion=ACCION_PUBLICAR)
        EventoCampanaClima.objects.create(campana=self.campana, actor=self.admin,
                                         accion=ACCION_PUBLICAR_ABIERTAS,
                                         detalle=datos_resultados(self.campana)["huella_abiertas"])
        self.client.force_login(self.admin)
        pagina = self.client.get(self.url)
        grupos = pagina.context["resultados"]
        self.assertEqual([(g["nombre"], g["total"]) for g in grupos],
                         [("Toda la campaña", 16), ("PRODUCCION", 6), ("VENTAS", 6),
                          ("Equipo líder · Dirección", 4)])
        self.assertEqual(len(grupos[0]["secciones"][0]["preguntas"]), 4)
        self.assertTrue(all(grupo["secciones"][0]["preguntas"] for grupo in grupos[1:]))
        self.assertEqual([area["nombre"] for area in pagina.context["abiertas_por_area"]],
                         ["PRODUCCION", "VENTAS"])
        self.assertNotContains(pagina, "Texto reservado de Dirección")
        self.assertContains(pagina, "Equipo líder · Dirección")
        EventoCampanaClima.objects.create(campana=self.campana, actor=self.admin,
                                         accion=ACCION_PUBLICAR_ABIERTAS_LIDER,
                                         detalle=datos_resultados(self.campana)["huella_abiertas"])
        pagina = self.client.get(self.url)
        self.assertEqual([area["nombre"] for area in pagina.context["abiertas_por_area"]],
                         ["PRODUCCION", "VENTAS", "Equipo líder · Dirección"])
        self.assertContains(pagina, "Texto reservado de Dirección")
        self.assertContains(pagina, "Resultados por área")
        self.assertContains(pagina, "Comparación con 2025")
        pdf = self.client.get(self.pdf)
        self.assertEqual(pdf.status_code, 200)
        self.assertTrue(pdf.content.startswith(b"%PDF"))
        otro_admin = get_user_model().objects.create_superuser("rrhh_ajeno", "ajeno@example.com", "pass")
        self.client.force_login(otro_admin)
        self.assertNotContains(self.client.get(self.url), "Texto reservado de Dirección")

    def test_alias_administrativo_de_direccion_y_otros_superusuarios(self):
        Empleado.objects.create(nombre="Dirección", usuario_erp=self.admin,
                                nivel_organizacional=Empleado.NIVEL_DIRECCION)
        alias = get_user_model().objects.create_superuser("admin@example.com", "admin@example.com", "pass")
        ajeno = get_user_model().objects.create_superuser("otro@example.com", "otro@example.com", "pass")
        self.assertTrue(acceso_direccion(alias))
        self.assertFalse(acceso_direccion(ajeno))
        for i in range(6):
            self.respuesta(i, area="PRODUCCION")
            self.respuesta(i + 6, area="VENTAS")
        for i in range(4):
            self.respuesta(i + 12, area="ADMINISTRACION", lider=True)
        EventoCampanaClima.objects.create(campana=self.campana, actor=self.admin, accion=ACCION_PUBLICAR)
        self.client.force_login(alias)
        self.assertContains(self.client.get(self.url), "Equipo líder · Dirección")
        self.client.force_login(ajeno)
        self.assertNotContains(self.client.get(self.url), "Equipo líder · Dirección")

    def test_delegacion_a_paula_es_por_cuenta_y_campana_y_se_puede_revocar(self):
        Empleado.objects.create(nombre="Dirección", usuario_erp=self.admin,
                                nivel_organizacional=Empleado.NIVEL_DIRECCION)
        paula = get_user_model().objects.create_user("paula", password="pass")
        otro_rrhh = get_user_model().objects.create_user("otro_rrhh", password="pass")
        for usuario in (paula, otro_rrhh):
            UserModuleAccess.objects.create(user=usuario, module="rrhh", access="manage")
        for i in range(6):
            self.respuesta(i, area="PRODUCCION", comentario="Comentario producción")
            self.respuesta(i + 6, area="VENTAS", comentario="Comentario ventas")
        lideres = [self.respuesta(i + 12, area="RRHH", lider=True,
                                 comentario="Texto del equipo líder") for i in range(4)]
        lideres[0].empleado.usuario_erp = paula
        lideres[0].empleado.save(update_fields=["usuario_erp"])
        huella = datos_resultados(self.campana)["huella_abiertas"]
        for accion in (ACCION_PUBLICAR, ACCION_PUBLICAR_ABIERTAS, ACCION_PUBLICAR_ABIERTAS_LIDER):
            EventoCampanaClima.objects.create(campana=self.campana, actor=self.admin, accion=accion,
                                             detalle=huella if accion != ACCION_PUBLICAR else "")
        self.client.force_login(paula)
        self.assertFalse(acceso_reporte_direccion(paula, self.campana))
        self.assertNotContains(self.client.get(self.url), "Texto del equipo líder")
        EventoCampanaClima.objects.create(campana=self.campana, participante=lideres[0], actor=paula,
                                         accion=ACCION_AUTORIZAR_REPORTE_DIRECCION,
                                         detalle=f"usuario_id={paula.pk}")
        self.assertFalse(acceso_reporte_direccion(paula, self.campana))
        EventoCampanaClima.objects.create(campana=self.campana, participante=lideres[0], actor=self.admin,
                                         accion=ACCION_AUTORIZAR_REPORTE_DIRECCION,
                                         detalle=f"usuario_id={paula.pk}")
        self.assertTrue(acceso_reporte_direccion(paula, self.campana))
        pagina = self.client.get(self.url)
        self.assertEqual([grupo["nombre"] for grupo in pagina.context["resultados"]],
                         ["Toda la campaña", "PRODUCCION", "VENTAS", "Equipo líder · Dirección"])
        self.assertEqual([grupo["nombre"] for grupo in pagina.context["abiertas_por_area"]],
                         ["PRODUCCION", "VENTAS", "Equipo líder · Dirección"])
        self.assertContains(pagina, "Texto del equipo líder")
        self.assertContains(pagina, "Acceso al reporte completo autorizado")
        self.assertEqual(self.client.get(self.pdf).status_code, 200)
        otra_campana = CampanaClima.objects.create(
            titulo="Otra campaña", fecha_cierre=timezone.localdate() - timedelta(days=1),
            cuestionario=QUESTIONNAIRE, creada_por=self.admin,
        )
        self.assertFalse(acceso_reporte_direccion(paula, otra_campana))
        self.client.force_login(otro_rrhh)
        self.assertNotContains(self.client.get(self.url), "Texto del equipo líder")
        EventoCampanaClima.objects.create(campana=self.campana, participante=lideres[0], actor=self.admin,
                                         accion=ACCION_REVOCAR_REPORTE_DIRECCION,
                                         detalle=f"usuario_id={paula.pk}")
        self.assertFalse(acceso_reporte_direccion(paula, self.campana))
        self.client.force_login(paula)
        self.assertNotContains(self.client.get(self.url), "Texto del equipo líder")

    def test_abiertas_requieren_revision_y_acceso_direccion(self):
        Empleado.objects.create(nombre="Dirección", usuario_erp=self.admin,
                                nivel_organizacional=Empleado.NIVEL_DIRECCION)
        for i in range(5):
            self.respuesta(i, area="VENTAS", comentario="Correo abc@example.com, teléfono 3333923216")
        EventoCampanaClima.objects.create(campana=self.campana, actor=self.admin, accion=ACCION_PUBLICAR)
        self.client.force_login(self.admin)
        self.assertNotContains(self.client.get(self.url), "[correo omitido]")
        EventoCampanaClima.objects.create(campana=self.campana, actor=self.admin,
                                         accion=ACCION_PUBLICAR_ABIERTAS,
                                         detalle=datos_resultados(self.campana)["huella_abiertas"])
        pagina = self.client.get(self.url)
        self.assertContains(pagina, "[correo omitido]")
        self.assertContains(pagina, "[teléfono omitido]")
        self.assertNotContains(pagina, "abc@example.com")
        self.assertNotContains(pagina, "3333923216")
        otro_admin = get_user_model().objects.create_superuser("rrhh_otro", "otro@example.com", "pass")
        self.client.force_login(otro_admin)
        self.assertNotContains(self.client.get(self.url), "[correo omitido]")
        self.respuesta(6, area="VENTAS", comentario="Nuevo texto sin revisar")
        self.client.force_login(self.admin)
        self.assertNotContains(self.client.get(self.url), "Nuevo texto sin revisar")
