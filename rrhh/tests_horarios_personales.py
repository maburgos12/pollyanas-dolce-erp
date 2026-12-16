from datetime import date, time
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError
from django.test import TestCase
from django.urls import reverse

from core.models import AuditLog, Sucursal

from .models import AsignacionJornadaEmpleado, Empleado, JornadaSemanal, JornadaSemanalDia, Turno
from .services_jornadas_empleado import guardar_jornada_personal, revision_jornada_personal
from .services_turnos import horario_programado_para_fecha


class HorariosPersonalesTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.actor = get_user_model().objects.create_superuser("gestor-horarios", "", "pruebas")
        cls.norte = Sucursal.objects.create(codigo="NORTE", nombre="Norte")
        cls.sur = Sucursal.objects.create(codigo="SUR", nombre="Sur")
        alta = date(2026, 1, 1)
        cls.ana = Empleado.objects.create(codigo="H-1", nombre="Ana Horarios", sucursal_ref=cls.norte, departamento="VENTAS", fecha_ingreso=alta)
        cls.iris = Empleado.objects.create(codigo="H-2", nombre="Iris Horarios", sucursal_ref=cls.sur, departamento="VENTAS", fecha_ingreso=alta)
        cls.paz = Empleado.objects.create(codigo="H-3", nombre="Paz Sin Horario", sucursal_ref=cls.norte, departamento="VENTAS", fecha_ingreso=alta)
        cls.turno = Turno.objects.create(nombre="Apertura", hora_entrada=time(8), hora_salida=time(16))
        cls.perfil = JornadaSemanal.objects.create(nombre="Apertura semanal")
        JornadaSemanalDia.objects.bulk_create([
            JornadaSemanalDia(jornada=cls.perfil, dia_semana=i, turno=cls.turno if i < 6 else None)
            for i in range(7)
        ])
        for empleado in [cls.ana, cls.iris]:
            AsignacionJornadaEmpleado.objects.create(empleado=empleado, jornada=cls.perfil, fecha_inicio=alta, motivo="Alta")

    def setUp(self):
        self.client.force_login(self.actor)
        self.fecha = date(2026, 12, 14)
        self.editar = reverse("rrhh:editar_horario", args=[self.ana.pk])
        self.horarios = reverse("rrhh:horarios")

    def test_tablero_filtra_sucursal_persona_y_diferencia_descanso_de_faltante(self):
        vista = self.client.get(self.horarios, {"fecha": self.fecha, "area": "VENTAS", "sucursal": self.norte.pk})
        self.assertContains(vista, "Ana Horarios")
        self.assertContains(vista, "Paz Sin Horario")
        self.assertNotContains(vista, "Iris Horarios")
        ana, paz = vista.context["filas"]
        self.assertEqual(ana["dias"][6]["estado"], "descanso")
        self.assertEqual(paz["faltan"], 7)
        faltantes = self.client.get(self.horarios, {"fecha": self.fecha, "faltantes": "on", "persona": "H-3"})
        self.assertEqual([f["empleado"].pk for f in faltantes.context["filas"]], [self.paz.pk])

    def test_post_temporal_asigna_solo_a_una_persona_y_reanuda_la_jornada(self):
        datos = {f"dia_{i}": str(self.turno.pk) for i in range(7)}
        datos.update(
            fecha=self.fecha.isoformat(), fin="2026-12-20", motivo="Rol temporal",
            revision=revision_jornada_personal(self.ana), dia_1="descanso", dia_6="otro",
            entrada_6="22:00", salida_6="06:00",
        )
        respuesta = self.client.post(self.editar, datos, HTTP_ACCEPT="application/json")
        self.assertEqual(respuesta.status_code, 200, respuesta.content)
        self.assertTrue(respuesta.json()["ok"])
        self.assertEqual(horario_programado_para_fecha(self.ana, date(2026, 12, 15)).estado, "descanso")
        self.assertEqual(horario_programado_para_fecha(self.iris, date(2026, 12, 15)).estado, "laborable")
        domingo = horario_programado_para_fecha(self.ana, date(2026, 12, 20)).turno
        self.assertEqual((domingo.hora_entrada, domingo.hora_salida), (time(22), time(6)))
        self.assertFalse(domingo.deteccion_por_checada)
        self.assertEqual(horario_programado_para_fecha(self.ana, date(2026, 12, 13)).estado, "descanso")
        self.assertEqual(horario_programado_para_fecha(self.ana, date(2026, 12, 27)).estado, "descanso")
        reintento = self.client.post(self.editar, datos, HTTP_ACCEPT="application/json")
        self.assertEqual(reintento.status_code, 200, reintento.content)
        self.assertEqual(self.ana.jornadas_asignadas.count(), 3)

    @patch("rrhh.views_jornadas.timezone.localdate", return_value=date(2026, 12, 16))
    def test_editor_carga_lunes_de_la_jornada_guardada_desde_mitad_de_semana(self, _localdate):
        inicio = date(2026, 12, 15)
        url = reverse("rrhh:editar_horario", args=[self.paz.pk])
        AsignacionJornadaEmpleado.objects.create(
            empleado=self.paz, jornada=self.perfil, fecha_inicio=inicio, motivo="Alta de jornada",
        )

        vista = self.client.get(url, {"semana": self.fecha})
        nombre, lunes = vista.context["dias"][0]
        self.assertEqual(nombre, "Lunes")
        self.assertEqual(lunes["estado"], "sin_asignacion")
        self.assertEqual(vista.context["form"]["dia_0"].value(), str(self.turno.pk))
        self.assertEqual(vista.context["form"]["entrada_0"].value(), "08:00")
        self.assertEqual(horario_programado_para_fecha(self.paz, date(2026, 12, 21)).turno, self.turno)

    @patch("rrhh.views_jornadas.timezone.localdate", return_value=date(2026, 12, 16))
    def test_al_guardar_jornada_futura_se_reabre_desde_su_fecha_especifica(self, _localdate):
        inicio = date(2026, 12, 23)
        url = reverse("rrhh:editar_horario", args=[self.paz.pk])
        datos = {f"dia_{i}": str(self.turno.pk) for i in range(7)}
        datos.update(fecha=inicio.isoformat(), motivo="Inicio en miércoles", revision=revision_jornada_personal(self.paz))

        vista = self.client.post(url, datos, follow=True)
        self.assertEqual(vista.context["form"]["fecha"].value(), inicio)
        self.assertEqual(vista.context["form"]["dia_0"].value(), str(self.turno.pk))
        self.assertEqual(vista.context["dias"][0][1]["estado"], "sin_asignacion")

    def test_revision_antigua_y_solapamiento_preservan_perfiles(self):
        AsignacionJornadaEmpleado.objects.filter(empleado=self.ana).update(fecha_fin=date(2026, 12, 31))
        revision = revision_jornada_personal(self.ana)
        AsignacionJornadaEmpleado.objects.create(
            empleado=self.ana, jornada=self.perfil, fecha_inicio=date(2027, 1, 1), motivo="Jornada ya publicada"
        )
        datos = dict(empleado=self.ana, actor=self.actor, fecha=self.fecha, fin=None, motivo="Cambio", turnos=[self.turno] * 7)
        with self.assertRaisesMessage(ValidationError, "Las asignaciones cambiaron"):
            guardar_jornada_personal(**datos, revision=revision)
        with self.assertRaisesMessage(ValidationError, "se cruza"):
            guardar_jornada_personal(**datos, revision=revision_jornada_personal(self.ana))
        self.assertEqual(JornadaSemanal.objects.count(), 1)

    def test_correccion_historica_mantiene_vigencia_y_registra_jornada_anterior(self):
        inicio = date(2026, 11, 30)
        fin = date(2026, 12, 6)
        anterior = AsignacionJornadaEmpleado.objects.create(
            empleado=self.paz, jornada=self.perfil, fecha_inicio=inicio, fecha_fin=fin,
            motivo="Captura inicial", proteger_reingesta_historica=True,
        )
        posterior = AsignacionJornadaEmpleado.objects.create(
            empleado=self.paz, jornada=self.perfil, fecha_inicio=date(2026, 12, 7), motivo="Jornada siguiente",
        )
        url = reverse("rrhh:editar_horario", args=[self.paz.pk]) + f"?semana={inicio.isoformat()}"
        correccion = f"{url}&corregir={anterior.pk}"
        self.assertContains(self.client.get(url), "Corregir jornada desde el 30/11/2026")
        self.assertContains(self.client.get(correccion), "Guardar corrección")
        datos = {f"dia_{i}": str(self.turno.pk) for i in range(6)}
        datos.update(
            fecha=inicio.isoformat(), fin=fin.isoformat(), motivo="Corregir la hora capturada",
            revision=revision_jornada_personal(self.paz), dia_0="otro",
            entrada_0="13:00", salida_0="21:00", dia_6="descanso",
        )
        normal = self.client.post(url, datos, HTTP_ACCEPT="application/json")
        self.assertEqual(normal.status_code, 400)
        self.assertIn("elige Corregir jornada", normal.json()["toast"]["message"])
        alterados = dict(datos, fecha="2026-12-01", fin="")
        respuesta = self.client.post(correccion, alterados, HTTP_ACCEPT="application/json")
        self.assertEqual(respuesta.status_code, 200, respuesta.content)
        self.assertIn(f"corregir={anterior.pk}", respuesta.json()["redirect"])
        anterior.refresh_from_db()
        posterior.refresh_from_db()
        self.assertEqual((anterior.fecha_inicio, anterior.fecha_fin), (inicio, fin))
        self.assertTrue(anterior.proteger_reingesta_historica)
        self.assertIsNone(anterior.creado_por)
        self.assertEqual(posterior.jornada_id, self.perfil.pk)
        lunes = horario_programado_para_fecha(self.paz, inicio).turno
        self.assertEqual((lunes.hora_entrada, lunes.hora_salida), (time(13), time(21)))
        self.assertEqual(horario_programado_para_fecha(self.paz, fin).estado, "descanso")
        self.assertEqual(horario_programado_para_fecha(self.paz, posterior.fecha_inicio).turno, self.turno)
        evento = AuditLog.objects.get(model="rrhh.AsignacionJornadaEmpleado", object_id=str(anterior.pk))
        self.assertEqual(evento.user, self.actor)
        self.assertEqual(evento.payload["tipo"], "correccion_jornada_historica")
        self.assertEqual(evento.payload["jornada_anterior_id"], self.perfil.pk)
        self.assertEqual(evento.payload["horario_anterior_por_dia"][0]["entrada"], "08:00:00")
        self.assertEqual(evento.payload["motivo_anterior"], "Captura inicial")
        self.assertEqual(evento.payload["motivo"], datos["motivo"])

        reintento = self.client.post(correccion, alterados, HTTP_ACCEPT="application/json")
        self.assertEqual(reintento.status_code, 200, reintento.content)
        self.assertEqual(AuditLog.objects.filter(model=evento.model, object_id=evento.object_id).count(), 1)
        alterno = self.client.post(correccion, dict(alterados, salida_0="20:00"), HTTP_ACCEPT="application/json")
        self.assertEqual(alterno.status_code, 400)
        self.assertIn("Las asignaciones cambiaron", alterno.json()["toast"]["message"])

    def test_no_abre_la_correccion_de_otro_empleado(self):
        ajena = self.iris.jornadas_asignadas.get()
        url = f"{self.editar}?semana={self.fecha.isoformat()}&corregir={ajena.pk}"
        self.assertEqual(self.client.get(url).status_code, 404)

    def test_solo_gestion_rrhh_puede_modificar_una_jornada(self):
        usuario = get_user_model().objects.create_user("sin-gestion-horarios")
        self.client.force_login(usuario)
        self.assertEqual(self.client.post(self.editar, data={}).status_code, 403)
