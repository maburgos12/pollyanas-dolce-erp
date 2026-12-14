from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from core.models import Sucursal, UserProfile
from inventario.conteos_access import sucursal_app
from rrhh.models import Empleado


class SucursalAppTrasladoTests(TestCase):
    def setUp(self):
        self.admin = get_user_model().objects.create_superuser("sync.admin", "sync@example.com", "test")
        self.client.force_login(self.admin)
        self.origen = Sucursal.objects.create(codigo="SYNC-ORIGEN", nombre="Sucursal origen", activa=True)
        self.destino = Sucursal.objects.create(codigo="SYNC-DESTINO", nombre="Sucursal destino", activa=True)
        self.cobertura = Sucursal.objects.create(codigo="SYNC-COBERTURA", nombre="Sucursal cobertura", activa=True)
        self.user = get_user_model().objects.create_user("sync.ventas")
        self.empleado = Empleado.objects.create(
            nombre="Empleado traslado", area="VENTAS", departamento="VENTAS",
            sucursal_ref=self.origen, sucursal=self.origen.nombre, usuario_erp=self.user,
        )
        self.profile, _ = UserProfile.objects.get_or_create(user=self.user)
        self.profile.sucursal = self.origen
        self.profile.save(update_fields=["sucursal"])

    def ficha(self, **extra):
        datos = {
            "action": "update", "empleado_id": self.empleado.pk,
            "nombre": self.empleado.nombre, "area": "VENTAS",
            "salario_diario": "300", "activo": "on",
            "sucursal_id": str(self.destino.pk),
            # El formulario abierto todavía contiene la sucursal app anterior.
            "sucursal_app_id": str(self.origen.pk),
        }
        datos.update(extra)
        return self.client.post(reverse("rrhh:empleados"), datos, HTTP_ACCEPT="application/json")

    def asignacion(self, destino):
        return self.client.patch(
            f"/api/rrhh/empleados/{self.empleado.pk}/asignar-sucursal/",
            {"sucursal_id": destino}, content_type="application/json",
        )

    def comprobar_destino(self, destino):
        self.empleado.refresh_from_db()
        self.profile.refresh_from_db()
        self.assertEqual(self.empleado.sucursal_ref_id, destino.pk if destino else None)
        self.assertEqual(self.profile.sucursal_id, destino.pk if destino else None)
        # Consumidor real del inventario, sin otra asignación manual.
        self.assertEqual(sucursal_app(self.user), destino)

    def test_ficha_traslado_sin_editar_segundo_selector_actualiza_app(self):
        response = self.ficha()
        self.assertEqual(response.status_code, 200, response.content)
        self.assertTrue(response.json()["ok"], response.json())
        self.comprobar_destino(self.destino)

    def test_asignacion_traslado_actualiza_app(self):
        self.assertEqual(self.asignacion(self.destino.pk).status_code, 200)
        self.comprobar_destino(self.destino)

    def test_quitar_asignacion_tambien_retira_sucursal_app(self):
        self.assertEqual(self.asignacion(None).status_code, 200)
        self.comprobar_destino(None)

    def test_guardar_sin_traslado_conserva_cobertura_temporal(self):
        response = self.ficha(sucursal_id=str(self.origen.pk), sucursal_app_id=str(self.cobertura.pk))
        self.assertTrue(response.json()["ok"], response.json())
        self.profile.refresh_from_db()
        self.empleado.refresh_from_db()
        self.assertEqual(self.empleado.sucursal_ref, self.origen)
        self.assertEqual(self.profile.sucursal, self.cobertura)

    def test_reasignar_misma_sucursal_no_borra_cobertura(self):
        self.profile.sucursal = self.cobertura
        self.profile.save(update_fields=["sucursal"])
        self.assertEqual(self.asignacion(self.origen.pk).status_code, 200)
        self.profile.refresh_from_db()
        self.assertEqual(self.profile.sucursal, self.cobertura)

    def test_asignacion_invalida_no_modifica_empleado_ni_app(self):
        self.assertEqual(self.asignacion(99999999).status_code, 400)
        self.comprobar_destino(self.origen)

    def test_fallo_de_sincronizacion_revierte_el_traslado(self):
        with patch("core.models.UserProfile.save", side_effect=RuntimeError("fallo sintetico")):
            with self.assertRaises(RuntimeError):
                self.asignacion(self.destino.pk)
        self.comprobar_destino(self.origen)

    def test_catalogo_muestra_sucursal_junto_al_nombre(self):
        response = self.client.get(reverse("rrhh:empleados"), {"q": self.empleado.nombre})
        self.assertContains(response, f"Sucursal actual: {self.origen.nombre}")

    def test_ficha_sin_selector_app_conserva_cobertura_si_no_hay_traslado(self):
        self.profile.sucursal = self.cobertura
        self.profile.save(update_fields=["sucursal"])
        response = self.client.post(reverse("rrhh:empleados"), {
            "action": "update", "empleado_id": self.empleado.pk,
            "nombre": self.empleado.nombre, "area": "VENTAS", "activo": "on",
            "salario_diario": "300", "sucursal_id": self.origen.pk,
        }, HTTP_ACCEPT="application/json")
        self.assertTrue(response.json()["ok"], response.json())
        self.profile.refresh_from_db()
        self.assertEqual(self.profile.sucursal, self.cobertura)

    def test_traslado_no_agrega_grupos_ni_privilegios(self):
        grupos = list(self.user.groups.values_list("pk", flat=True))
        self.assertEqual(self.asignacion(self.destino.pk).status_code, 200)
        self.user.refresh_from_db()
        self.assertEqual(list(self.user.groups.values_list("pk", flat=True)), grupos)
        self.assertFalse(self.user.is_staff)
        self.assertFalse(self.user.is_superuser)

    def test_traslado_sin_usuario_no_crea_otra_identidad(self):
        self.empleado.usuario_erp = None
        self.empleado.save(update_fields=["usuario_erp"])
        usuarios = get_user_model().objects.count()
        self.assertEqual(self.asignacion(self.destino.pk).status_code, 200)
        self.assertEqual(get_user_model().objects.count(), usuarios)
        self.profile.refresh_from_db()
        self.assertEqual(self.profile.sucursal, self.origen)

    def test_ficha_repartidor_no_restaura_sucursal_anterior_desde_selector(self):
        from logistica.models import Repartidor

        self.empleado.area = "REPARTIDORES"
        self.empleado.puesto_operativo = "REPARTIDOR"
        self.empleado.save(update_fields=["area", "puesto_operativo"])
        Repartidor.objects.create(user=self.user, sucursal=self.origen)
        response = self.ficha(area="REPARTIDORES", puesto_operativo="REPARTIDOR")
        self.assertTrue(response.json()["ok"], response.json())
        self.comprobar_destino(self.destino)
        self.assertEqual(Repartidor.objects.get(user=self.user).sucursal, self.destino)
