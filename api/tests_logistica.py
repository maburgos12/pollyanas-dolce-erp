from datetime import datetime
from tempfile import TemporaryDirectory

from django.contrib.auth.models import Group, User
from django.core.files.uploadedfile import SimpleUploadedFile
from django.test import TestCase, override_settings
from django.urls import reverse
from django.utils import timezone
from rest_framework import status
from rest_framework.test import APIClient

from core.access import ACCESS_MANAGE
from core.models import Sucursal, UserModuleAccess
from logistica.models import BitacoraSalidaLlegada, LavadoUnidad, Repartidor, ReporteUnidad, Unidad
from rrhh.models import Empleado


VALID_GIF = (
    b"GIF89a\x01\x00\x01\x00\x80\x00\x00\x00\x00\x00\xff\xff\xff!"
    b"\xf9\x04\x01\x00\x00\x00\x00,\x00\x00\x00\x00\x01\x00\x01\x00"
    b"\x00\x02\x02D\x01\x00;"
)


@override_settings(CELERY_TASK_ALWAYS_EAGER=True, EMAIL_BACKEND="django.core.mail.backends.locmem.EmailBackend")
class LogisticaReportesApiTests(TestCase):
    def setUp(self):
        self.client = APIClient()
        self.grupo_repartidor, _ = Group.objects.get_or_create(name="repartidor")
        self.grupo_compras, _ = Group.objects.get_or_create(name="compras_logistica")

        self.user_repartidor = User.objects.create_user(
            username="repartidor.api",
            password="pass123",
            email="repartidor@example.com",
        )
        self.user_repartidor.groups.add(self.grupo_repartidor)

        self.user_compras = User.objects.create_user(
            username="compras.logistica",
            password="pass123",
            email="compras@example.com",
        )
        self.user_compras.groups.add(self.grupo_compras)

        self.user_sin_grupo = User.objects.create_user(username="sin.grupo", password="pass123")

        self.sucursal = Sucursal.objects.create(codigo="LOG-TST", nombre="Sucursal Logística Test", activa=True)
        self.unidad = Unidad.objects.create(
            codigo="UNI-TST-01",
            descripcion="Unidad de reparto test",
            sucursal=self.sucursal,
            placa="TST-001",
        )
        self.repartidor = Repartidor.objects.create(
            user=self.user_repartidor,
            unidad_asignada=self.unidad,
            telefono="6871000000",
            sucursal=self.sucursal,
        )

    def _jwt_for(self, username: str, password: str = "pass123") -> str:
        response = self.client.post(
            reverse("api_logistica_auth_token"),
            {"username": username, "password": password},
            format="json",
        )
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        return response.data["access"]

    def _auth(self, token: str):
        self.client.credentials(HTTP_AUTHORIZATION=f"Bearer {token}")

    def test_cierre_multipart_guarda_kilometraje_gas_y_foto(self):
        self.client.force_authenticate(self.user_repartidor)
        with TemporaryDirectory() as media_root, override_settings(MEDIA_ROOT=media_root):
            bitacora = BitacoraSalidaLlegada.objects.create(
                repartidor=self.repartidor, unidad=self.unidad, km_salida=100,
                nivel_gas_salida="1/2", foto_tablero_salida="bitacora/salida-sintetica.gif",
            )
            response = self.client.patch(
                reverse("api_logistica_bitacora_salida_detail", args=[bitacora.pk]),
                {
                    "km_llegada": "101", "nivel_gas_llegada": "1/4",
                    "foto_tablero_llegada": SimpleUploadedFile("llegada.gif", VALID_GIF, content_type="image/gif"),
                }, format="multipart",
            )
            self.assertEqual(response.status_code, status.HTTP_200_OK, response.data)
            bitacora.refresh_from_db()
            self.assertTrue(bitacora.cerrada)
            self.assertEqual(bitacora.km_llegada, 101)
            self.assertEqual(bitacora.nivel_gas_llegada, "1/4")
            with bitacora.foto_tablero_llegada.open("rb") as photo:
                self.assertEqual(photo.read(), VALID_GIF)

    def test_regreso_fallido_no_modifica_bitacora_y_reintento_con_foto_cierra(self):
        self.client.force_authenticate(self.user_repartidor)
        with TemporaryDirectory() as media_root, override_settings(MEDIA_ROOT=media_root):
            b = BitacoraSalidaLlegada.objects.create(
                repartidor=self.repartidor, unidad=self.unidad, km_salida=37605,
                nivel_gas_salida="1/4", foto_tablero_salida="bitacora/salida-original.gif",
            )
            url = reverse("api_logistica_bitacora_salida_detail", args=[b.pk])
            before = BitacoraSalidaLlegada.objects.values().get(pk=b.pk)
            failed = self.client.patch(url, {"km_llegada": "37674", "nivel_gas_llegada": "1/2"}, format="multipart")
            self.assertEqual(failed.status_code, 400)
            self.assertEqual(BitacoraSalidaLlegada.objects.values().get(pk=b.pk), before)
            receipt = self.client.get(url)
            self.assertEqual(receipt.status_code, 200)
            self.assertFalse(receipt.data["cerrada"])
            self.assertEqual(receipt["Cache-Control"], "no-store, private")
            closed = self.client.patch(url, {
                "km_llegada": "37674", "nivel_gas_llegada": "1/2",
                "foto_tablero_llegada": SimpleUploadedFile("llegada.gif", VALID_GIF, content_type="image/gif"),
            }, format="multipart")
            self.assertEqual(closed.status_code, 200, closed.data)
            self.assertTrue(closed.data["cerrada"])
            b.refresh_from_db()
            self.assertEqual(b.km_llegada, 37674)
            self.assertEqual(b.km_salida, 37605)
            self.assertEqual(b.foto_tablero_salida.name, before["foto_tablero_salida"])
            closed_before = BitacoraSalidaLlegada.objects.values().get(pk=b.pk)
            confirmation = self.client.get(url)
            self.assertTrue(confirmation.data["cerrada"])
            duplicate = self.client.patch(url, {"km_llegada": 38000}, format="json")
            self.assertEqual(duplicate.status_code, 400)
            self.assertEqual(BitacoraSalidaLlegada.objects.values().get(pk=b.pk), closed_before)

    def test_cierre_acepta_multipart_materializado_por_la_app(self):
        import base64
        import json
        from pathlib import Path
        import subprocess

        helper = Path(__file__).resolve().parents[1] / "logistica/static/logistica/pwa/regreso_draft.js"
        script = r"""
const fs=require('node:fs'),vm=require('node:vm');
const {File}=require('node:buffer');
const context={File,Blob,Response,FormData,Map,Uint8Array,crypto:require('node:crypto').webcrypto};
vm.createContext(context);vm.runInContext(fs.readFileSync(process.argv[1],'utf8'),context);
(async()=>{
 const body=await context.PollyanaRegresoDraft.body({km_llegada:'37674',nivel_gas_llegada:'1/2',
 foto_tablero_llegada:new File([Buffer.from(process.argv[2],'base64')],'regreso.gif',{type:'image/gif'})});
 console.log(JSON.stringify({type:body.type,body:Buffer.from(await body.arrayBuffer()).toString('base64')}));
})().catch(e=>{console.error(e);process.exitCode=1});
"""
        output = subprocess.run(
            ["node", "-e", script, str(helper), base64.b64encode(VALID_GIF).decode()],
            capture_output=True, text=True, timeout=15,
        )
        self.assertEqual(output.returncode, 0, output.stderr)
        wire = json.loads(output.stdout)
        self.client.force_authenticate(self.user_repartidor)
        with TemporaryDirectory() as root, override_settings(MEDIA_ROOT=root):
            b = BitacoraSalidaLlegada.objects.create(
                repartidor=self.repartidor, unidad=self.unidad, km_salida=37605,
                nivel_gas_salida="1/4", foto_tablero_salida="bitacora/salida.gif",
            )
            response = self.client.patch(
                reverse("api_logistica_bitacora_salida_detail", args=[b.pk]),
                data=base64.b64decode(wire["body"]), content_type=wire["type"],
            )
            self.assertEqual(response.status_code, 200, response.data)
            b.refresh_from_db()
            self.assertTrue(b.cerrada)
            self.assertEqual(b.km_llegada, 37674)
            self.assertEqual(b.nivel_gas_llegada, "1/2")
            with b.foto_tablero_llegada.open("rb") as photo:
                self.assertEqual(photo.read(), VALID_GIF)

    def test_recibo_de_regreso_solo_lo_consulta_su_repartidor(self):
        b = BitacoraSalidaLlegada.objects.create(
            repartidor=self.repartidor, unidad=self.unidad, km_salida=100,
            nivel_gas_salida="1/2", foto_tablero_salida="bitacora/salida.gif",
        )
        url = reverse("api_logistica_bitacora_salida_detail", args=[b.pk])
        self.client.force_authenticate(self.user_compras)
        self.assertEqual(self.client.get(url).status_code, 403)
        self.client.force_authenticate(self.user_sin_grupo)
        self.assertEqual(self.client.get(url).status_code, 403)

    def test_repartidor_crea_reporte_via_api(self):
        self._auth(self._jwt_for("repartidor.api"))
        response = self.client.post(
            reverse("api_logistica_reportes"),
            {
                "tipo": ReporteUnidad.TIPO_FALLA,
                "severidad": ReporteUnidad.SEVERIDAD_URGENTE,
                "descripcion": "La unidad presenta ruido en frenos.",
                "kilometraje": 42100,
            },
            format="json",
        )

        self.assertEqual(response.status_code, status.HTTP_201_CREATED)
        self.assertEqual(ReporteUnidad.objects.count(), 1)
        self.assertEqual(response.data["unidad_codigo"], self.unidad.codigo)

    def test_reporte_prefiere_nombre_rrhh_del_repartidor(self):
        Empleado.objects.create(
            nombre="VALDEZ FÉLIX REY IVÁN",
            usuario_erp=self.user_repartidor,
            departamento=Empleado.DEP_VENTAS,
            puesto_operativo="REPARTIDOR",
        )

        self._auth(self._jwt_for("repartidor.api"))
        response = self.client.post(
            reverse("api_logistica_reportes"),
            {
                "unidad": self.unidad.id,
                "tipo": ReporteUnidad.TIPO_FALLA,
                "severidad": ReporteUnidad.SEVERIDAD_URGENTE,
                "descripcion": "La unidad requiere revisión.",
            },
            format="json",
        )

        self.assertEqual(response.status_code, status.HTTP_201_CREATED)
        self.assertEqual(str(self.repartidor), "VALDEZ FÉLIX REY IVÁN")
        self.assertEqual(response.data["repartidor_nombre"], "VALDEZ FÉLIX REY IVÁN")

    def test_listado_de_reportes_abiertos_incluye_reporte_sin_repartidor(self):
        reporte = ReporteUnidad.objects.create(
            unidad=self.unidad,
            tipo=ReporteUnidad.TIPO_MANTENIMIENTO,
            descripcion="Reporte de mantenimiento sin repartidor",
        )
        self._auth(self._jwt_for("repartidor.api"))
        response = self.client.get(
            reverse("api_logistica_reportes_abiertos_unidad"),
            {"unidad_id": self.unidad.id},
        )

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual([row["id"] for row in response.data], [reporte.id])
        self.assertIsNone(response.data[0]["repartidor"])
        self.assertEqual(response.data[0]["repartidor_nombre"], "")

    def test_mantenimiento_con_perfil_repartidor_crea_reporte_sin_grupo_logistica(self):
        user = User.objects.create_user(username="mantenimiento.logistica", password="pass123")
        UserModuleAccess.objects.create(user=user, module="mantenimiento", access=ACCESS_MANAGE)
        Repartidor.objects.create(user=user, unidad_asignada=self.unidad, sucursal=self.sucursal)

        self._auth(self._jwt_for("mantenimiento.logistica"))
        response = self.client.post(
            reverse("api_logistica_reportes"),
            {
                "unidad": self.unidad.id,
                "tipo": ReporteUnidad.TIPO_MANTENIMIENTO,
                "severidad": ReporteUnidad.SEVERIDAD_URGENTE,
                "descripcion": "Reporte creado por mantenimiento desde PWA logística.",
            },
            format="json",
        )

        self.assertEqual(response.status_code, status.HTTP_201_CREATED)
        self.assertEqual(response.data["repartidor_nombre"], "mantenimiento.logistica")

    def test_crear_reporte_sin_autenticacion_devuelve_401(self):
        response = self.client.post(
            reverse("api_logistica_reportes"),
            {
                "tipo": ReporteUnidad.TIPO_FALLA,
                "severidad": ReporteUnidad.SEVERIDAD_URGENTE,
                "descripcion": "Reporte sin sesión.",
            },
            format="json",
        )

        self.assertEqual(response.status_code, status.HTTP_401_UNAUTHORIZED)

    def test_alerta_combustible_ignora_turnos_anteriores_a_su_entrada_en_vigor(self):
        bitacora = BitacoraSalidaLlegada.objects.create(
            repartidor=self.repartidor,
            unidad=self.unidad,
            km_salida=47093,
            nivel_gas_salida="1/2",
            foto_tablero_salida="bitacora/salida-historica.gif",
            hora_llegada=timezone.make_aware(datetime(2026, 5, 11, 9, 18)),
            km_llegada=47201,
            nivel_gas_llegada="3/4",
            foto_tablero_llegada="bitacora/llegada-historica.gif",
            cerrada=True,
        )
        BitacoraSalidaLlegada.objects.filter(pk=bitacora.pk).update(
            hora_salida=timezone.make_aware(datetime(2026, 5, 10, 8, 47)),
            hora_llegada=timezone.make_aware(datetime(2026, 5, 11, 9, 18)),
        )
        self._auth(self._jwt_for("repartidor.api"))

        response = self.client.get(reverse("api_logistica_combustible_alerta"))

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertFalse(response.data["pendiente"])
        self.assertEqual(response.data["pendientes"], [])

    def test_compras_logistica_puede_actualizar_reporte(self):
        reporte = ReporteUnidad.objects.create(
            repartidor=self.repartidor,
            unidad=self.unidad,
            tipo=ReporteUnidad.TIPO_MANTENIMIENTO,
            severidad=ReporteUnidad.SEVERIDAD_URGENTE,
            descripcion="Servicio preventivo pendiente.",
        )

        self._auth(self._jwt_for("compras.logistica"))
        response = self.client.patch(
            reverse("api_logistica_reporte_detail", kwargs={"reporte_id": reporte.id}),
            {
                "estatus": ReporteUnidad.ESTATUS_EN_PROCESO,
                "proveedor_servicio": "Taller autorizado",
                "notas_compras": "Cotización solicitada.",
            },
            format="json",
        )

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["estatus"], ReporteUnidad.ESTATUS_EN_PROCESO)

    def test_repartidor_no_puede_actualizar_estatus_de_reporte(self):
        reporte = ReporteUnidad.objects.create(
            repartidor=self.repartidor,
            unidad=self.unidad,
            tipo=ReporteUnidad.TIPO_MANTENIMIENTO,
            severidad=ReporteUnidad.SEVERIDAD_URGENTE,
            descripcion="Servicio preventivo pendiente.",
        )

        self._auth(self._jwt_for("repartidor.api"))
        response = self.client.patch(
            reverse("api_logistica_reporte_detail", kwargs={"reporte_id": reporte.id}),
            {"estatus": ReporteUnidad.ESTATUS_EN_PROCESO},
            format="json",
        )

        self.assertEqual(response.status_code, status.HTTP_403_FORBIDDEN)

    def test_repartidor_consulta_estado_lavado_unidad(self):
        LavadoUnidad.objects.create(
            unidad=self.unidad,
            fecha="2026-05-10",
            costo="120.00",
            registrado_por=self.user_repartidor,
            notas="Lavado completo previo.",
        )

        self._auth(self._jwt_for("repartidor.api"))
        response = self.client.get(reverse("api_logistica_lavados_estado"), {"unidad_id": self.unidad.id})

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["unidad_codigo"], self.unidad.codigo)
        self.assertEqual(response.data["ultimo_lavado"]["costo"], "120.00")
        self.assertIn("lavado_hoy", response.data)
        self.assertIn("dias_sin_lavar", response.data)

    def test_repartidor_registra_lavado_con_varias_partes_importe_y_foto(self):
        self._auth(self._jwt_for("repartidor.api"))
        foto = SimpleUploadedFile("lavado.gif", VALID_GIF, content_type="image/gif")

        response = self.client.post(
            reverse("api_logistica_lavados"),
            {
                "unidad": self.unidad.id,
                "lavado_exterior": "true",
                "lavado_caja_refrigerada": "true",
                "costo": "180.50",
                "foto_evidencia": foto,
                "notas": "Lavado exterior y caja refrigerada.",
                "latitud": "25.567890",
                "longitud": "-108.456789",
            },
            format="multipart",
            REMOTE_ADDR="10.10.10.10",
        )

        self.assertEqual(response.status_code, status.HTTP_201_CREATED)
        lavado = LavadoUnidad.objects.get(unidad=self.unidad)
        self.assertTrue(lavado.lavado_exterior)
        self.assertFalse(lavado.lavado_interior)
        self.assertTrue(lavado.lavado_caja_refrigerada)
        self.assertEqual(response.data["partes_lavadas"], ["Exterior", "Caja refrigerada"])
        self.assertEqual(str(lavado.costo), "180.50")
        self.assertEqual(lavado.ip_registro, "10.10.10.10")
        self.assertTrue(lavado.foto_evidencia.name)

    def test_repartidor_no_registra_lavado_sin_partes(self):
        self._auth(self._jwt_for("repartidor.api"))
        foto = SimpleUploadedFile("lavado.gif", VALID_GIF, content_type="image/gif")

        response = self.client.post(
            reverse("api_logistica_lavados"),
            {
                "unidad": self.unidad.id,
                "costo": "180.50",
                "foto_evidencia": foto,
            },
            format="multipart",
        )

        self.assertEqual(response.status_code, status.HTTP_400_BAD_REQUEST)
        self.assertFalse(LavadoUnidad.objects.filter(unidad=self.unidad).exists())
