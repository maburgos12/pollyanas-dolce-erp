"""OneDrive simulado y PostgreSQL aislado: ningún permiso o archivo remoto real."""
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import json
from datetime import timedelta
from io import StringIO

from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError
from django.core.management import call_command, CommandError
from django.test import SimpleTestCase, TestCase, override_settings
from django.utils import timezone
from django.urls import reverse
from django_celery_beat.models import PeriodicTask

from orquestacion.models import OrchestrationRule
from orquestacion.services.presupuesto_onedrive import LectorOneDrive, LIBROS, PROPIETARIO
from orquestacion.services.presupuesto_sincronizacion import configurar, sincronizar, estado, REGLA, AGENDA
from reportes.models import LineaPresupuestoMensual
from reportes import tests_presupuesto_nativo as fixtures
from reportes.services_presupuesto_nativo import aplicar_semilla, planificar_semilla
from rentabilidad.services_historial import digest
from rentabilidad.services_referencia_presupuesto import leer_referencia, guardar_referencia
from rentabilidad.tests_referencia_presupuesto import libro_sintetico


class LectorOneDriveTests(SimpleTestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.settings = override_settings(BASE_DIR=self.temp.name)
        self.settings.enable(); self.addCleanup(self.settings.disable)
        self.root = Path(self.temp.name) / 'storage/private/presupuesto_onedrive'
        self.root.mkdir(parents=True, mode=0o700)
        self.config = self.root / 'rclone.conf'
        self.config.write_text('[presupuesto_erp]\ntype=onedrive\ndrive_type=personal\n'
            'access_scopes=Files.Read offline_access\nroot_folder_id=folder_fixture\ndrive_id=drive_fixture\n')
        self.config.chmod(0o600)

    def inventario(self):
        return {n: {'ID': str(i), 'Size': 4, 'ModTime': '2026-12-07T18:00:00Z', 'Hashes': {}}
                for i, n in enumerate(LIBROS)}

    def test_lectura_estable_y_tres_pasos(self):
        lector = LectorOneDrive()
        inventario = self.inventario()
        with patch.object(lector, 'inventario', side_effect=[inventario, inventario]), patch.object(lector, '_run', return_value=b'xlsx'):
            datos, recibo = lector.leer(identidades={n: d['ID'] for n, d in inventario.items()})
        self.assertEqual(datos, b'xlsx')
        self.assertEqual(recibo['carpeta_id'], 'folder_fixture')

    def test_identidad_distinta_no_descarga(self):
        lector = LectorOneDrive()
        with patch.object(lector, 'inventario', return_value=self.inventario()), patch.object(lector, '_run') as run:
            with self.assertRaises(ValidationError):
                lector.leer(identidades={})
            run.assert_not_called()

    def test_cambio_durante_descarga_no_aceptado(self):
        lector = LectorOneDrive()
        antes = self.inventario(); despues = deepcopy(antes)
        despues[PROPIETARIO]['ModTime'] = '2026-12-07T18:01:00Z'
        with patch.object(lector, 'inventario', side_effect=[antes, despues]), patch.object(lector, '_run', return_value=b'xlsx'):
            with self.assertRaises(ValidationError):
                lector.leer(identidades={n: d['ID'] for n, d in antes.items()})

    def test_permisos_de_escritura_no_aceptados(self):
        self.config.write_text(self.config.read_text().replace('Files.Read offline_access', 'Files.ReadWrite offline_access'))
        with self.assertRaises(ValidationError):
            LectorOneDrive()

    def test_credencial_publica_o_symlink_rechazados(self):
        self.config.chmod(0o644)
        with self.assertRaises(ValidationError):
            LectorOneDrive()
        self.config.chmod(0o600)
        target = self.config.with_suffix('.bak'); self.config.rename(target); self.config.symlink_to(target)
        with self.assertRaises(ValidationError):
            LectorOneDrive()

    def test_faltan_propietarios_no_reinterpreta_ausencia(self):
        lector = LectorOneDrive()
        with patch.object(lector, '_run', return_value=json.dumps([]).encode()):
            with self.assertRaises(ValidationError):
                lector.inventario()


class AgendaPresupuestoTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.user = get_user_model().objects.create_superuser('agenda_sync', password='fixture')
        cls.doc = leer_referencia(libro_sintetico(), ejercicio=2027)
        cls.ref = guardar_referencia(cls.user, ejercicio=2027, version='REVISADO', documento=cls.doc)
        fixture = fixtures.PresupuestoNativoTests(); fixture.ref = cls.ref
        cls.semilla = fixture.semilla()
        plan = planificar_semilla(cls.semilla, cls.ref.pk)
        aplicar_semilla(cls.user, semilla=cls.semilla, referencia_id=cls.ref.pk, plan_digest=digest(plan))

    def setUp(self):
        self.ids = {n: str(i) for i, n in enumerate(LIBROS)}
        self.manifiesto = {'carpeta_id': 'folder_fixture', 'archivos': {n: {'ID': i} for n, i in self.ids.items()}}
        self.reader = patch('orquestacion.services.presupuesto_sincronizacion.LectorOneDrive').start()
        self.addCleanup(patch.stopall)
        self.reader.return_value.carpeta_id = 'folder_fixture'
        self.reader.return_value.leer.return_value = (b'xlsx', self.manifiesto)
        self.parser = patch('orquestacion.services.presupuesto_sincronizacion.leer_actualizacion',
            return_value=(self.doc, self.semilla)).start()

    def activar(self):
        return configurar(self.user, identidades=self.ids, habilitar=True)

    def test_desactivado_no_lee(self):
        self.assertEqual(sincronizar()['estado'], 'no_configurado')
        self.reader.assert_not_called()

    def test_agenda_idempotente_y_sin_cambios_no_toca_lineas(self):
        self.activar(); self.activar()
        self.assertEqual(PeriodicTask.objects.filter(name=AGENDA).count(), 1)
        antes = list(LineaPresupuestoMensual.objects.order_by('pk').values())
        self.assertEqual(sincronizar()['estado'], 'sin_cambios')
        self.assertEqual(list(LineaPresupuestoMensual.objects.order_by('pk').values()), antes)

    def test_desvinculado_conserva_ultimo_presupuesto(self):
        self.activar()
        self.reader.side_effect = ValidationError('OneDrive no disponible.')
        self.assertEqual(sincronizar()['estado'], 'revision_pendiente')
        self.assertEqual(OrchestrationRule.objects.get(code=REGLA).condition_json['referencia_id'], self.ref.pk)

    def test_propietario_nuevo_sin_consolidado_no_actualiza(self):
        self.activar()
        nuevo = deepcopy(self.manifiesto)
        nuevo['archivos'][LIBROS[1]]['ModTime'] = 'nuevo'
        self.reader.return_value.leer.return_value = (b'xlsx', nuevo)
        self.assertEqual(sincronizar()['estado'], 'revision_pendiente')

    def test_delta_rebindea_mes_y_cierre_sin_publicar(self):
        self.activar()
        regla = OrchestrationRule.objects.get(code=REGLA)
        cierre = OrchestrationRule.objects.create(code='financial_month_close', name='Cierre',
            primary_agent=regla.primary_agent, is_active=False, condition_json={'referencia_id': self.ref.pk})
        semilla, doc = deepcopy(self.semilla), deepcopy(self.doc)
        doc['sha256'] = 'a'*64
        semilla['source'] = {'sha256_before': doc['sha256'], 'sha256_after': doc['sha256']}
        for r in semilla['records']:
            if r['row'] in (14, 15):
                r['months'][0]['amount'] = '10.00' if r['row'] == 14 else '-10.00'
        self.parser.return_value = (doc, semilla)
        resultado = sincronizar()
        self.assertEqual(resultado['actualizadas'], 2)
        self.assertEqual(resultado['vinculadas'], 996)
        cierre.refresh_from_db()
        self.assertFalse(cierre.is_active)
        self.assertEqual(cierre.condition_json['referencia_id'], resultado['referencia_id'])
        self.assertEqual(sincronizar()['estado'], 'sin_cambios')

    def test_estado_antiguo_no_aparenta_vigencia(self):
        self.activar()
        regla = OrchestrationRule.objects.get(code=REGLA)
        regla.condition_json['ultima_revision'] = (timezone.now() - timedelta(hours=1)).isoformat()
        regla.save()
        self.assertEqual(estado()['nombre'], 'Sin verificación reciente')

    def test_consumidor_muestra_estado_sin_leer_onedrive(self):
        self.activar(); self.client.force_login(self.user)
        self.reader.reset_mock()
        response = self.client.get(reverse('rentabilidad_planeacion_integral'))
        self.assertContains(response, 'Presupuesto del ERP')
        self.assertContains(response, 'Referencia de transición · OneDrive')
        self.assertContains(response, 'Conexión preparada')
        self.reader.assert_not_called()

    def test_comando_estado_y_ejecucion_sin_credenciales_en_salida(self):
        self.activar()
        output = StringIO()
        call_command('presupuesto_onedrive', '--estado', stdout=output)
        status = json.loads(output.getvalue())
        self.assertTrue(status['habilitado'])
        self.assertNotIn('identidades', status)
        self.assertNotIn('autor_id', status)
        output = StringIO()
        call_command('presupuesto_onedrive', '--ejecutar', stdout=output)
        self.assertEqual(json.loads(output.getvalue())['estado'], 'sin_cambios')

    def test_comando_carga_sin_plan_rechazado(self):
        with self.assertRaises(CommandError):
            call_command('presupuesto_onedrive', '--cargar-base')
