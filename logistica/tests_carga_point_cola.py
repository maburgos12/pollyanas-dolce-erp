import json
import threading
from contextlib import nullcontext
from datetime import timedelta
from concurrent.futures import ThreadPoolExecutor
from io import StringIO
from unittest.mock import patch

from django.core.management import call_command
from django.test import TestCase, TransactionTestCase
from django.db import close_old_connections, connection, transaction
from django.utils import timezone
from django.urls import reverse

from core.models import UserModuleAccess
from logistica import tests_carga_sucursal as fixtures
from pos_bridge.models import PointSyncJob
from logistica.tasks import actualizar_carga_point_repartidor
from logistica.services_carga_point import contexto_carga_point
from logistica.services_contexto_operativo import construir_contexto_operativo
from logistica.services_carga_sucursal import guardar_carga_sucursal


class CargaPointErpColaTests(TestCase):
    def setUp(self):
        fixtures.PersistenciaCargaSucursalTests.setUp(self)
        UserModuleAccess.objects.create(user=self.jefe, module="logistica", access="manage")
        self.client.force_login(self.jefe)
        self.url = reverse("logistica:ruta_detail", args=[self.ruta.pk])

    def test_erp_encola_sin_consultar_point_en_el_request_y_reutiliza_solicitud(self):
        with (
            patch("logistica.tasks.actualizar_carga_point_repartidor.apply_async") as enqueue,
            patch("logistica.services_carga_ruta.OpenTransferSyncService") as point,
        ):
            response = self.client.post(self.url, {"action": "sync_carga_point"}, HTTP_ACCEPT="application/json")
            self.assertEqual(response.status_code, 202)
            job_id = response.json()["solicitud_id"]
            again = self.client.post(self.url, {"action": "sync_carga_point"}, HTTP_ACCEPT="application/json")
        self.assertEqual(again.json()["solicitud_id"], job_id)
        enqueue.assert_called_once()
        point.assert_not_called()
        job = PointSyncJob.objects.get(pk=job_id)
        self.assertEqual(job.parameters["origen"], "erp")
        self.assertEqual(job.parameters["ruta_id"], self.ruta.pk)
        status = self.client.get(self.url, {"carga_point_estado": job_id})
        self.assertEqual(status.status_code, 202)

    def test_fallo_broker_erp_queda_registrado_y_se_incluye_en_alerta(self):
        with patch("logistica.tasks.actualizar_carga_point_repartidor.apply_async", side_effect=ConnectionError):
            response = self.client.post(self.url, {"action": "sync_carga_point"}, HTTP_ACCEPT="application/json")
        self.assertEqual(response.json()["estado"], "ERROR")
        output = StringIO()
        call_command("listar_cargas_point_vencidas", stdout=output)
        alertas = json.loads(output.getvalue())
        self.assertEqual(alertas[0]["ruta_id"], self.ruta.pk)
        self.assertEqual(alertas[0]["estado"], "ERROR")

    def test_consulta_estado_no_expone_solicitudes_de_otra_ruta(self):
        job = PointSyncJob.objects.create(job_type="transfers", parameters={"ruta_id": self.ruta.pk + 1})
        self.assertEqual(self.client.get(self.url, {"carga_point_estado": job.pk}).status_code, 404)

    def test_cambio_de_fecha_en_espera_no_importa_otro_dia(self):
        with patch("logistica.tasks.actualizar_carga_point_repartidor.apply_async"):
            response = self.client.post(self.url, {"action": "sync_carga_point"}, HTTP_ACCEPT="application/json")
        with (
            patch("logistica.tasks.point_account_session_lock", return_value=nullcontext(False)),
            patch.object(actualizar_carga_point_repartidor, "apply_async") as enqueue,
        ):
            actualizar_carga_point_repartidor.run(job_id=response.json()["solicitud_id"])
        enqueue.assert_called_once()
        self.ruta.fecha_ruta -= timedelta(days=1)
        self.ruta.save(update_fields=["fecha_ruta"])
        with patch("logistica.services_carga_ruta.OpenTransferSyncService") as point:
            actualizar_carga_point_repartidor.run(job_id=response.json()["solicitud_id"])
        point.assert_not_called()
        job = PointSyncJob.objects.get(pk=response.json()["solicitud_id"])
        self.assertEqual(job.status, "FAILED")
        self.assertIn("fecha cambiaron", job.error_message)

    def test_fallo_al_reencolar_se_registra_sin_dejar_la_solicitud_pendiente(self):
        with patch.object(actualizar_carga_point_repartidor, "apply_async"):
            response = self.client.post(self.url, {"action": "sync_carga_point"}, HTTP_ACCEPT="application/json")
        with (
            patch("logistica.tasks.point_account_session_lock", return_value=nullcontext(False)),
            patch.object(actualizar_carga_point_repartidor, "apply_async", side_effect=ConnectionError),
            patch("logistica.services_carga_ruta.OpenTransferSyncService") as point,
        ):
            actualizar_carga_point_repartidor.run(job_id=response.json()["solicitud_id"])
        point.assert_not_called()
        job = PointSyncJob.objects.get(pk=response.json()["solicitud_id"])
        self.assertEqual(job.status, "FAILED")
        self.assertIsNotNone(job.finished_at)
        self.assertTrue(job.error_message)

    def test_cambio_de_punto_con_mismo_orden_no_actualiza_otra_planeacion(self):
        from logistica.models import PuntoLogistico
        with patch("logistica.tasks.actualizar_carga_point_repartidor.apply_async"):
            response = self.client.post(self.url, {"action": "sync_carga_point"}, HTTP_ACCEPT="application/json")
        punto = PuntoLogistico.objects.create(
            sucursal=self.sucursal, nombre="Otro punto", tipo=PuntoLogistico.TIPO_SUCURSAL,
            latitud="25.57", longitud="-108.47",
        )
        self.parada.punto = punto
        self.parada.save(update_fields=["punto"])
        with patch("logistica.services_carga_ruta.OpenTransferSyncService") as point:
            actualizar_carga_point_repartidor.run(job_id=response.json()["solicitud_id"])
        point.assert_not_called()
        self.assertEqual(PointSyncJob.objects.get(pk=response.json()["solicitud_id"]).status, "FAILED")

    def test_crear_ruta_hoy_no_requiere_modificar_la_ruta_de_ayer(self):
        from logistica.models import RutaEntrega
        self.ruta.fecha_ruta -= timedelta(days=1)
        self.ruta.save(update_fields=["fecha_ruta"])
        before = RutaEntrega.objects.filter(pk=self.ruta.pk).values().get()
        with patch("logistica.views.recalcular_ruta_programada"):
            response = self.client.post(reverse("logistica:rutas"), {
                "nombre": "Salida real de hoy", "fecha_ruta": str(timezone.localdate()),
                "repartidor": self.repartidor.pk, "unidad_operativa": self.unidad.pk,
                "puntos_ruta": [self.punto_cedis.pk, self.punto.pk],
            })
        self.assertEqual(response.status_code, 302)
        nueva = RutaEntrega.objects.exclude(pk=self.ruta.pk).get()
        self.assertEqual(nueva.fecha_ruta, timezone.localdate())
        self.assertEqual(nueva.paradas.count(), 2)
        self.assertEqual(RutaEntrega.objects.filter(pk=self.ruta.pk).values().get(), before)


class EdicionDuranteCargaPointTests(TestCase):
    def setUp(self):
        fixtures.PersistenciaCargaSucursalTests.setUp(self)
        UserModuleAccess.objects.create(user=self.jefe, module="logistica", access="manage")
        self.client.force_login(self.jefe)
        self.url = reverse("logistica:ruta_detail", args=[self.ruta.pk])

    def solicitud(self, *, origen="erp", estado="RUNNING", vencida=False):
        params = {"mode": "logistica_carga_repartidor", "ruta_id": self.ruta.pk}
        if origen == "erp":
            params.update(origen="erp", contexto=contexto_carga_point(self.ruta))
        job = PointSyncJob.objects.create(job_type="transfers", status=estado,
                                         triggered_by=self.jefe if origen == "erp" else self.user,
                                         parameters=params)
        if vencida:
            PointSyncJob.objects.filter(pk=job.pk).update(started_at=timezone.now() - timedelta(minutes=6))
        return job

    def test_no_elimina_cedis_mientras_erp_o_app_actualiza(self):
        from django.contrib.messages import get_messages
        from logistica.models import ParadaRuta, RutaCargaChecklistLinea
        antes = list(ParadaRuta.objects.filter(ruta=self.ruta).order_by("pk").values())
        captura = RutaCargaChecklistLinea.objects.filter(pk=self.linea.pk).values().get()
        for origen in ("erp", "app"):
            for estado in ("PENDING", "RUNNING"):
                with self.subTest(origen=origen, estado=estado):
                    job = self.solicitud(origen=origen, estado=estado)
                    response = self.client.post(self.url, {"action": "delete_parada", "parada_id": self.cedis.pk})
                    self.assertEqual(response.status_code, 302)
                    self.assertEqual(list(ParadaRuta.objects.filter(ruta=self.ruta).order_by("pk").values()), antes)
                    self.assertEqual(RutaCargaChecklistLinea.objects.filter(pk=self.linea.pk).values().get(), captura)
                    self.assertTrue(any("Point" in str(m) for m in get_messages(response.wsgi_request)))
                    job.delete()

    def test_no_agrega_reordena_ni_cambia_planeacion_durante_consulta(self):
        from logistica.models import ParadaRuta, RutaEntrega
        self.solicitud()
        antes = list(ParadaRuta.objects.filter(ruta=self.ruta).order_by("pk").values())
        plan = RutaEntrega.objects.filter(pk=self.ruta.pk).values().get()
        actions = [
            {"action": "add_parada", "punto": self.punto.pk, "orden": 1},
            {"action": "move_parada", "parada_id": self.parada.pk, "direction": "up"},
            {"action": "update_plan", "nombre": "Cambio en curso", "fecha_ruta": str(self.ruta.fecha_ruta),
             "repartidor": self.repartidor.pk, "unidad_operativa": self.unidad.pk},
        ]
        for data in actions:
            with self.subTest(action=data["action"]), patch("logistica.views.recalcular_ruta_programada"):
                self.client.post(self.url, data)
                self.assertEqual(list(ParadaRuta.objects.filter(ruta=self.ruta).order_by("pk").values()), antes)
                self.assertEqual(RutaEntrega.objects.filter(pk=self.ruta.pk).values().get(), plan)

    def test_solicitud_vigente_no_bloquea_capturar_carga_disponible(self):
        fixtures.GuardarCargaSucursalTests.asociar_point(self, self.linea, enviada=True, sent="10")
        self.solicitud(origen="app")
        contexto = construir_contexto_operativo(ruta=self.ruta, actor=self.user)
        recibo = guardar_carga_sucursal(actor=self.user, ruta=self.ruta, contexto_token=contexto.token,
            parada_id=self.parada.pk, client_event_id="captura-durante-consulta",
            lineas=[{"linea_id": self.linea.pk, "source_hash": self.linea.source_hash, "cantidad_cargada": "10"}])
        self.assertEqual(recibo["lineas_guardadas"], 1)

    def test_terminada_o_vencida_no_bloquea_edicion(self):
        from logistica.models import ParadaRuta
        self.solicitud(estado="SUCCESS")
        self.solicitud(estado="FAILED")
        self.solicitud(vencida=True)
        with patch("logistica.views.recalcular_ruta_programada"):
            self.client.post(self.url, {"action": "delete_parada", "parada_id": self.cedis.pk})
        self.assertFalse(ParadaRuta.objects.filter(pk=self.cedis.pk).exists())

    def test_worker_termina_primer_intento_si_intentan_quitar_cedis_durante_point(self):
        from logistica.models import ParadaRuta, RutaCargaChecklistLinea
        from logistica.services_carga_sucursal import guardar_carga_sucursal
        enviada = fixtures.GuardarCargaSucursalTests.asociar_point(self, self.linea, enviada=True, sent="10")
        anterior = ParadaRuta.objects.create(ruta=self.ruta, punto=self.punto, orden=0,
                                            estado="VISITADA", entrega_estado="ENTREGADA")
        previa = RutaCargaChecklistLinea.objects.create(
            checklist=self.checklist, parada=anterior, source_hash="captura-inmutable", item_name="Anterior",
            cantidad_cargada=3, cantidad_enviada_esperada=3, estatus="CARGADA", validado_por=self.user,
            validado_en=timezone.now(), client_event_id="previo",
        )
        antes = RutaCargaChecklistLinea.objects.filter(pk=previa.pk).values().get()
        entrega = ParadaRuta.objects.filter(pk=anterior.pk).values().get()
        read = PointSyncJob.objects.create(job_type="transfers", status="SUCCESS")
        for origen in ("erp", "app"):
            with self.subTest(origen=origen):
                job = self.solicitud(origen=origen, estado="PENDING")
                def point(**kwargs):
                    with patch("logistica.views.recalcular_ruta_programada"):
                        self.client.post(self.url, {"action": "delete_parada", "parada_id": self.cedis.pk})
                    self.assertTrue(ParadaRuta.objects.filter(pk=self.cedis.pk).exists())
                    return read
                with patch("logistica.services_carga_ruta.OpenTransferSyncService") as service:
                    service.return_value.sync_open_transfers.side_effect = point
                    actualizar_carga_point_repartidor.run(job_id=job.pk)
                job.refresh_from_db()
                self.assertEqual(job.status, "SUCCESS", job.error_message)
                self.assertEqual(job.result_summary["estado"], "ACTUALIZADA")
                self.assertEqual(RutaCargaChecklistLinea.objects.filter(pk=previa.pk).values().get(), antes)
                self.assertEqual(ParadaRuta.objects.filter(pk=anterior.pk).values().get(), entrega)
        linea = RutaCargaChecklistLinea.objects.get(checklist=self.checklist, point_transfer_line=enviada)
        contexto = construir_contexto_operativo(ruta=self.ruta, actor=self.user)
        recibo = guardar_carga_sucursal(actor=self.user, ruta=self.ruta, contexto_token=contexto.token,
            parada_id=self.parada.pk, client_event_id="captura-tras-consulta",
            lineas=[{"linea_id": linea.pk, "source_hash": linea.source_hash, "cantidad_cargada": "10"}])
        self.assertEqual(recibo["lineas_guardadas"], 1)
        self.assertEqual(RutaCargaChecklistLinea.objects.filter(pk=previa.pk).values().get(), antes)
        self.assertEqual(ParadaRuta.objects.filter(pk=anterior.pk).values().get(), entrega)


class CargaPointContencionTests(TransactionTestCase):
    def setUp(self):
        fixtures.PersistenciaCargaSucursalTests.setUp(self)
        UserModuleAccess.objects.create(user=self.jefe, module="logistica", access="manage")

    def test_edicion_espera_solicitud_sin_confirmar_y_la_revalida_bajo_bloqueo(self):
        from django.test import Client
        from logistica.models import ParadaRuta, RutaEntrega
        client = Client()
        client.force_login(self.jefe)
        attempted = threading.Event()
        url = reverse("logistica:ruta_detail", args=[self.ruta.pk])

        def editar():
            close_old_connections()
            try:
                def observe(execute, sql, params, many, context):
                    if "FOR UPDATE" in sql and "logistica_rutaentrega" in sql:
                        attempted.set()
                    return execute(sql, params, many, context)
                with connection.execute_wrapper(observe):
                    return client.post(url, {"action": "delete_parada", "parada_id": self.cedis.pk}).status_code
            finally:
                connection.close()

        with ThreadPoolExecutor(max_workers=1) as pool:
            with transaction.atomic():
                RutaEntrega.objects.select_for_update().get(pk=self.ruta.pk)
                PointSyncJob.objects.create(job_type="transfers", triggered_by=self.user,
                    parameters={"mode": "logistica_carga_repartidor", "ruta_id": self.ruta.pk})
                future = pool.submit(editar)
                self.assertTrue(attempted.wait(5))
                self.assertFalse(future.done(), "La edición debe esperar el commit del emisor")
            self.assertEqual(future.result(timeout=5), 302)
        self.assertTrue(ParadaRuta.objects.filter(pk=self.cedis.pk).exists())

    def test_candado_ocupado_devuelve_solicitud_a_cola_sin_retener_worker_ni_renovar_vigencia(self):
        from pos_bridge.services.point_account_session_lock import POINT_ACCOUNT_SESSION_LOCK_ID
        from logistica.services_carga_ruta import VIGENCIA_SYNC_CARGA_REPARTIDOR
        job = PointSyncJob.objects.create(
            job_type="transfers", triggered_by=self.user,
            parameters={"mode": "logistica_carga_repartidor", "ruta_id": self.ruta.pk},
        )
        started = timezone.now() - VIGENCIA_SYNC_CARGA_REPARTIDOR + timedelta(seconds=2)
        PointSyncJob.objects.filter(pk=job.pk).update(started_at=started)

        def worker():
            close_old_connections()
            try:
                actualizar_carga_point_repartidor.run(job_id=job.pk)
            finally:
                connection.close()

        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_lock(%s)", [POINT_ACCOUNT_SESSION_LOCK_ID])
        try:
            with patch.object(actualizar_carga_point_repartidor, "apply_async") as enqueue:
                with ThreadPoolExecutor(max_workers=1) as pool:
                    pool.submit(worker).result(timeout=5)
            job.refresh_from_db()
            self.assertEqual(job.status, "PENDING", job.error_message)
            self.assertIsNone(job.finished_at)
            self.assertEqual(job.started_at, started)
            enqueue.assert_called_once()
            self.assertEqual(enqueue.call_args.kwargs["kwargs"], {"job_id": job.pk})
            self.assertEqual(enqueue.call_args.kwargs["expires"], started + VIGENCIA_SYNC_CARGA_REPARTIDOR)
        finally:
            with connection.cursor() as cursor:
                cursor.execute("SELECT pg_advisory_unlock(%s)", [POINT_ACCOUNT_SESSION_LOCK_ID])

    def test_erp_y_app_reencolan_y_luego_permiten_guardar_sin_tocar_capturas(self):
        from pos_bridge.services.point_account_session_lock import POINT_ACCOUNT_SESSION_LOCK_ID
        point = fixtures.GuardarCargaSucursalTests.asociar_point(self, self.linea, enviada=True, sent="10")
        # Captura y entrega previas de una parada anterior al CEDIS actual.
        from logistica.models import ParadaRuta, RutaCargaChecklistLinea
        anterior = ParadaRuta.objects.create(
            ruta=self.ruta, punto=self.punto, orden=0, estado="VISITADA", entrega_estado="ENTREGADA",
        )
        previa = RutaCargaChecklistLinea.objects.create(
            checklist=self.checklist, parada=anterior, source_hash="capturada-previa",
            item_name="Captura anterior", cantidad_cargada=3, cantidad_enviada_esperada=3,
            estatus="CARGADA", validado_por=self.user, validado_en=timezone.now(),
        )
        antes_linea = RutaCargaChecklistLinea.objects.filter(pk=previa.pk).values().get()
        antes_parada = ParadaRuta.objects.filter(pk=anterior.pk).values().get()
        sync_job = PointSyncJob.objects.create(job_type="transfers", status="SUCCESS")
        for origen, actor in (("erp", self.jefe), ("app", self.user)):
            params = {"mode": "logistica_carga_repartidor", "ruta_id": self.ruta.pk}
            if origen == "erp":
                params.update(origen="erp", contexto=contexto_carga_point(self.ruta))
            job = PointSyncJob.objects.create(job_type="transfers", triggered_by=actor, parameters=params)
            attempted = threading.Event()

            def worker():
                close_old_connections()
                try:
                    def observe(execute, sql, params, many, context):
                        result = execute(sql, params, many, context)
                        if "pg_try_advisory_lock" in sql:
                            attempted.set()
                        return result
                    with connection.execute_wrapper(observe):
                        actualizar_carga_point_repartidor.run(job_id=job.pk)
                finally:
                    connection.close()

            with connection.cursor() as cursor:
                cursor.execute("SELECT pg_advisory_lock(%s)", [POINT_ACCOUNT_SESSION_LOCK_ID])
            try:
                with (
                    patch("logistica.services_carga_ruta.OpenTransferSyncService") as service,
                    patch.object(actualizar_carga_point_repartidor, "apply_async") as enqueue,
                ):
                    service.return_value.sync_open_transfers.return_value = sync_job
                    with ThreadPoolExecutor(max_workers=1) as pool:
                        future = pool.submit(worker)
                        try:
                            self.assertTrue(attempted.wait(3), "El worker debe intentar el candado ocupado de otra conexión")
                            future.result(timeout=3)
                            service.return_value.sync_open_transfers.assert_not_called()
                            enqueue.assert_called_once()
                            job.refresh_from_db()
                            self.assertEqual(job.status, "PENDING")
                        finally:
                            with connection.cursor() as cursor:
                                cursor.execute("SELECT pg_advisory_unlock(%s)", [POINT_ACCOUNT_SESSION_LOCK_ID])
                        future.result(timeout=10)
                    actualizar_carga_point_repartidor.run(job_id=job.pk)
                    self.assertEqual(service.return_value.sync_open_transfers.call_count, 2)
            finally:
                with connection.cursor() as cursor:
                    cursor.execute("SELECT pg_advisory_unlock(%s)", [POINT_ACCOUNT_SESSION_LOCK_ID])
            job.refresh_from_db()
            self.assertEqual(job.status, "SUCCESS", job.error_message)
            self.assertEqual(job.result_summary["estado"], "ACTUALIZADA")
            self.assertEqual(RutaCargaChecklistLinea.objects.filter(pk=previa.pk).values().get(), antes_linea)
            self.assertEqual(ParadaRuta.objects.filter(pk=anterior.pk).values().get(), antes_parada)
        linea = RutaCargaChecklistLinea.objects.get(checklist=self.checklist, point_transfer_line=point)
        contexto = construir_contexto_operativo(ruta=self.ruta, actor=self.user)
        receipt = guardar_carga_sucursal(
            actor=self.user, ruta=self.ruta, contexto_token=contexto.token,
            parada_id=self.parada.pk, client_event_id="despues-de-esperar",
            lineas=[{"linea_id": linea.pk, "source_hash": linea.source_hash, "cantidad_cargada": "10"}],
        )
        self.assertEqual(receipt["lineas_guardadas"], 1)
        self.assertEqual(RutaCargaChecklistLinea.objects.filter(pk=previa.pk).values().get(), antes_linea)
