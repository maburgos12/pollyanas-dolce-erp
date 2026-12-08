from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
import os

from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError
from django.test import TestCase
from django.utils import timezone

from .services import ingesta_financiera as svc
from .models import OrchestrationRun
from .tests_ingesta_financiera import CSV_CONTENIDO, _cuenta_propia
from syncfy_client.models import CuentaBancaria, MovimientoBancario


class IngestaIntegracionTests(TestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_superuser('nas_integracion', password='fixture')
        self.cuenta = CuentaBancaria.objects.create(banco='bbva', nombre_display='Prueba', id_site_syncfy='fixture')
        _cuenta_propia(self.cuenta)
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.raiz = Path(self.tmp.name).resolve()
        (self.raiz / 'finanzas').mkdir()
        (self.raiz / 'finanzas' / 'estado.csv').write_bytes(CSV_CONTENIDO)
        self.config = {'empresa': 'EMPRESA_PRUEBA', 'fuentes': [{
            'clave': 'banco_prueba', 'raiz': str(self.raiz), 'subdirectorios': ['finanzas'],
            'tipo_documento': 'estado_cuenta_bancario', 'cuenta_banco': 'bbva'}]}

    def aplicar(self):
        return svc.aplicar(actor=self.user, config=self.config,
            plan_digest=svc.planificar(self.config)['plan_digest'])

    def test_otro_scope_empresa_no_recupera_recibo_de_empresa_distinta(self):
        self.aplicar()
        self.config['empresa'] = 'OTRA_EMPRESA'
        doc = svc.planificar(self.config)['documentos'][0]
        self.assertNotEqual(doc['estado'], 'duplicado')

    def test_renombrar_archivo_recupera_mismo_recibo_por_identidad_y_contenido(self):
        resultado = self.aplicar()
        (self.raiz / 'finanzas' / 'estado.csv').rename(self.raiz / 'finanzas' / 'renombrado.csv')
        plan = svc.planificar(self.config)
        self.assertEqual(plan['documentos'][0]['estado'], 'duplicado')
        self.assertEqual(svc.aplicar(actor=self.user, config=self.config,
            plan_digest=plan['plan_digest'])['documentos'][0]['run_id'], resultado['documentos'][0]['run_id'])
        self.assertEqual(OrchestrationRun.objects.count(), 1)

    def test_cambiar_contrato_invalida_aprobacion_del_plan(self):
        plan = svc.planificar(self.config)
        self.config['fuentes'][0]['contrato'] = 'otra_politica_de_lectura'
        with self.assertRaises(ValidationError):
            svc.aplicar(actor=self.user, config=self.config, plan_digest=plan['plan_digest'])
        self.assertEqual(MovimientoBancario.objects.count(), 0)

    def test_superposicion_con_syncfy_no_importa_otro_juego_de_movimientos(self):
        MovimientoBancario.objects.create(cuenta=self.cuenta, id_transaction='syncfy:fixture',
            descripcion='Movimiento del conector', monto='300', tipo='cargo', moneda='MXN',
            fecha_transaccion=timezone.make_aware(datetime(2026, 6, 10)), fecha_refresh=timezone.now())
        self.aplicar()
        self.assertEqual(MovimientoBancario.objects.count(), 1)

    def test_sustituir_directorio_por_symlink_no_abre_archivo_ajeno(self):
        destino = self.raiz / 'fuera'
        destino.mkdir()
        (destino / 'estado.csv').write_bytes(CSV_CONTENIDO)
        (self.raiz / 'finanzas').rename(self.raiz / 'anterior')
        os.symlink(destino, self.raiz / 'finanzas')
        with self.assertRaises(ValidationError):
            svc._leer_archivo_seguro(str(self.raiz / 'finanzas' / 'estado.csv'), 10000)
