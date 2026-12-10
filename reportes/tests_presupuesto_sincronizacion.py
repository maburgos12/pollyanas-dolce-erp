"""Delta con fuentes ficticias: ninguna lectura o escritura de libros operativos."""
from copy import deepcopy
from datetime import date
from decimal import Decimal
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.core.exceptions import PermissionDenied, ValidationError
from django.test import TestCase, SimpleTestCase

from reportes.models import LineaPresupuestoMensual
from reportes.services_presupuesto_nativo import aplicar_semilla, planificar_semilla, FILAS
from reportes.services_presupuesto_sincronizacion import leer_actualizacion, planificar_actualizacion, aplicar_actualizacion
from reportes import tests_presupuesto_nativo as fixtures
from rentabilidad.services_historial import digest
from rentabilidad.services_referencia_presupuesto import leer_referencia, guardar_referencia, COL_GENERAL
from rentabilidad.tests_referencia_presupuesto import libro_sintetico


class LectorActualizacionTests(SimpleTestCase):
    def libro(self, cambios=None):
        general = {f'B{r}': f'Partida {r}' for r in FILAS}
        # No reemplazar los rótulos que ya valida el contrato de referencia.
        from rentabilidad.services_referencia_presupuesto import ETIQUETAS
        general.update({c: v for c, v in ETIQUETAS['GENERAL'].items() if c.startswith('B')})
        general.update({f'{c}{r}': 0 for r in FILAS for c in COL_GENERAL[:12]})
        general.update(cambios or {})
        return libro_sintetico({'GENERAL': general})

    def test_lee_partidas_y_controles_sin_ejecutar_formulas(self):
        ref, semilla = leer_actualizacion(self.libro({'F14': 1.125, 'F15': -1.125}))
        self.assertEqual(len(semilla['records']), 83)
        self.assertEqual(semilla['source']['sha256_before'], ref['sha256'])
        filas = {r['row']: r for r in semilla['records']}
        self.assertEqual(filas[14]['months'][0]['amount'], '1.13')
        self.assertEqual(filas[15]['months'][0]['amount'], '-1.13')

    def test_ausente_no_es_cero(self):
        with self.assertRaises(ValidationError):
            leer_actualizacion(self.libro({'F14': None}))

    def test_descuadre_rechazado(self):
        with self.assertRaises(ValidationError):
            leer_actualizacion(self.libro({'F14': 8}))


class SincronizacionPresupuestoTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.user = get_user_model().objects.create_superuser('sync_author', password='fixture')
        cls.ref = guardar_referencia(cls.user, ejercicio=2027, version='REVISADO',
            documento=leer_referencia(libro_sintetico(), ejercicio=2027))

    semilla = fixtures.PresupuestoNativoTests.semilla

    def setUp(self):
        self.seed = self.semilla()
        plan = planificar_semilla(self.seed, self.ref.pk)
        aplicar_semilla(self.user, semilla=self.seed, referencia_id=self.ref.pk, plan_digest=digest(plan))

    def linea(self, row=14):
        return LineaPresupuestoMensual.objects.get(periodo=date(2027, 1, 1), version='REVISADO',
            rubro__codigo_cuenta=f'P27:GENERAL:B{row}')

    def delta(self):
        semilla = deepcopy(self.seed)
        for r in semilla['records']:
            if r['row'] in (14, 15):
                r['months'][0]['amount'] = '10.00' if r['row'] == 14 else '-10.00'
        return semilla

    def aplicar(self, semilla, plan=None):
        plan = plan or planificar_actualizacion(semilla, self.ref.pk)
        return aplicar_actualizacion(self.user, semilla=semilla, referencia_id=self.ref.pk, plan_digest=digest(plan))

    def test_delta_idempotente_conserva_real_y_metadatos(self):
        linea = self.linea()
        linea.monto_real, linea.fuente_real = Decimal('8.25'), 'MANUAL:protegido'
        linea.metadata['source_rule_ids'] = [123]
        linea.metadata['ajeno'] = 'conservar'
        linea.save()
        semilla = self.delta()
        self.assertEqual(self.aplicar(semilla)['actualizadas'], 2)
        self.assertEqual(self.aplicar(semilla)['actualizadas'], 0)
        linea.refresh_from_db()
        self.assertEqual(linea.monto_presupuesto, Decimal('10'))
        self.assertEqual(linea.monto_real, Decimal('8.25'))
        self.assertEqual(linea.fuente_real, 'MANUAL:protegido')
        self.assertEqual(linea.metadata['source_rule_ids'], [123])
        self.assertEqual(linea.metadata['ajeno'], 'conservar')

    def test_edicion_solo_erp_no_se_pisa(self):
        linea = self.linea()
        linea.monto_presupuesto = Decimal('9')
        linea.save()
        self.assertEqual(self.aplicar(self.seed)['actualizadas'], 0)
        linea.refresh_from_db()
        self.assertEqual(linea.monto_presupuesto, Decimal('9'))

    def test_conflicto_impide_todo_el_lote(self):
        linea = self.linea()
        linea.monto_presupuesto = Decimal('9')
        linea.save()
        plan = planificar_actualizacion(self.delta(), self.ref.pk)
        self.assertEqual(len(plan['conflictos']), 1)
        with self.assertRaises(ValidationError):
            self.aplicar(self.delta(), plan)
        self.assertEqual(self.linea(15).monto_presupuesto, Decimal('0'))

    def test_cambio_tras_plan_rechazado(self):
        semilla = self.delta()
        plan = planificar_actualizacion(semilla, self.ref.pk)
        linea = self.linea()
        linea.monto_presupuesto = Decimal('9')
        linea.save()
        with self.assertRaises(ValidationError):
            self.aplicar(semilla, plan)

    def test_convergencia_no_genera_conflicto(self):
        linea = self.linea()
        linea.monto_presupuesto = Decimal('10')
        linea.save()
        self.assertEqual(self.aplicar(self.delta())['actualizadas'], 2)

    def test_original_protegido(self):
        self.ref.version = 'ORIGINAL'
        with patch('reportes.services_presupuesto_sincronizacion.ReferenciaPresupuestoRentabilidad.objects.get', return_value=self.ref):
            with self.assertRaises(ValidationError):
                planificar_actualizacion(self.seed, self.ref.pk)

    def test_sin_carga_inicial_no_inventa_partidas(self):
        self.linea().delete()
        with self.assertRaises(ValidationError):
            planificar_actualizacion(self.seed, self.ref.pk)

    def test_nombre_cambiado_requiere_revision(self):
        semilla = self.delta()
        semilla['records'][0]['label'] = 'Otro concepto'
        with self.assertRaises(ValidationError):
            planificar_actualizacion(semilla, self.ref.pk)

    def test_sin_permisos_no_escribe(self):
        user = get_user_model().objects.create_user('sin_permiso')
        with self.assertRaises(PermissionDenied):
            aplicar_actualizacion(user, semilla=self.seed, referencia_id=self.ref.pk, plan_digest='0'*64)

    def test_presupuesto_no_conciliado_rechazado(self):
        semilla = self.delta()
        next(r for r in semilla['records'] if r['row'] == 14)['months'][0]['amount'] = '20.00'
        with self.assertRaises(ValidationError):
            planificar_actualizacion(semilla, self.ref.pk)
