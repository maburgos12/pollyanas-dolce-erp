from datetime import date
from decimal import Decimal
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import TestCase
from rest_framework.test import APIRequestFactory, force_authenticate

from api.reportes_presupuesto_maestro_views import PresupuestoLineaView, PresupuestoRubroLineasView
from core.models import AuditLog
from core.audit import log_event
from reportes.models import AreaPresupuesto, LineaPresupuestoMensual, RubroPresupuesto
from reportes.services_presupuesto_maestro import PresupuestoMaestroService


class PresupuestoEdicionSeguraTests(TestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_superuser(username='budget-editor', password='test')
        self.area = AreaPresupuesto.objects.create(codigo='edicion', nombre='Edición')
        self.rubro = RubroPresupuesto.objects.create(area=self.area, concepto='Renta')
        self.line = LineaPresupuestoMensual.objects.create(
            rubro=self.rubro, periodo=date(2027, 1, 1), monto_presupuesto='50',
            monto_real='41.25', fuente_real='captura', metadata={'source': 'excel', 'evidence': ['original']},
        )
        self.factory = APIRequestFactory()

    def put(self, data):
        request = self.factory.put('/', data, format='json')
        force_authenticate(request, user=self.user)
        return PresupuestoLineaView.as_view()(request, line_id=self.line.pk)

    def post(self, data):
        request = self.factory.post('/', data, format='json')
        force_authenticate(request, user=self.user)
        return PresupuestoRubroLineasView.as_view()(request, rubro_id=self.rubro.pk)

    def year_payload(self):
        return {'year': 2027, **{f'{month:02d}': '70.25' for month in range(1, 13)}}

    def test_invalid_single_amounts_never_write(self):
        for value in ('NaN', 'Infinity', '-Infinity', '', None, True, 'bad', '1.001', '1000000000000'):
            with self.subTest(value=value):
                self.assertEqual(self.put({'monto_presupuesto': value}).status_code, 400)
        self.assertEqual(self.put({}).status_code, 400)
        self.line.refresh_from_db()
        self.assertEqual(self.line.monto_presupuesto, Decimal('50'))
        self.assertFalse(AuditLog.objects.filter(model='reportes.LineaPresupuestoMensual').exists())

    def test_year_invalid_last_month_is_atomic(self):
        data = self.year_payload()
        data['12'] = 'NaN'
        self.assertEqual(self.post(data).status_code, 400)
        self.assertEqual(LineaPresupuestoMensual.objects.count(), 1)
        self.line.refresh_from_db()
        self.assertEqual(self.line.monto_presupuesto, Decimal('50'))

    def test_year_missing_month_does_not_zero_existing(self):
        data = self.year_payload()
        del data['01']
        self.assertEqual(self.post(data).status_code, 400)
        self.line.refresh_from_db()
        self.assertEqual(self.line.monto_presupuesto, Decimal('50'))

    def test_both_writers_preserve_evidence_and_audit(self):
        old_metadata = self.line.metadata.copy()
        response = self.put({'monto_presupuesto': '0', 'motivo': 'Ajuste autorizado'})
        self.assertEqual(response.status_code, 200)
        self.assertIn('actualizado_en', response.data)
        self.assertEqual(self.post(self.year_payload()).status_code, 200)
        self.line.refresh_from_db()
        self.assertEqual(self.line.metadata, old_metadata)
        self.assertEqual(self.line.monto_real, Decimal('41.25'))
        self.assertEqual(self.line.fuente_real, 'captura')
        events = AuditLog.objects.filter(model='reportes.LineaPresupuestoMensual', object_id=str(self.line.pk)).order_by('pk')
        self.assertEqual(events.count(), 2)
        self.assertEqual(events[0].user_id, self.user.pk)
        self.assertEqual(events[0].payload['before']['monto_presupuesto'], '50.00')
        self.assertEqual(events[0].payload['after']['monto_presupuesto'], '0.00')
        self.assertEqual(events[0].payload['motivo'], 'Ajuste autorizado')

    def test_stale_single_and_year_tokens_conflict(self):
        token = self.line.actualizado_en.isoformat()
        self.assertEqual(self.put({'monto_presupuesto': '51', 'expected_updated_at': token}).status_code, 200)
        self.assertEqual(self.put({'monto_presupuesto': '52', 'expected_updated_at': token}).status_code, 409)
        data = self.year_payload()
        data['expected_updated_at'] = {'12': token}
        self.assertEqual(self.post(data).status_code, 409)
        self.assertEqual(LineaPresupuestoMensual.objects.count(), 1)
        self.line.refresh_from_db()
        self.assertEqual(self.line.monto_presupuesto, Decimal('51'))

    def test_audit_failure_rolls_back_entire_year(self):
        calls = 0

        def fail_last_audit(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 12:
                raise RuntimeError('audit unavailable')
            return log_event(*args, **kwargs)

        with patch('reportes.services_presupuesto_maestro.log_event', side_effect=fail_last_audit):
            with self.assertRaises(RuntimeError):
                self.post(self.year_payload())
        self.assertEqual(LineaPresupuestoMensual.objects.count(), 1)
        self.line.refresh_from_db()
        self.assertEqual(self.line.monto_presupuesto, Decimal('50'))

    def test_year_valid_zero_and_signed_limits(self):
        data = self.year_payload()
        data['01'] = 0
        data['02'] = '-999999999999.99'
        response = self.post(data)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data['created'], 11)
        self.assertEqual(response.data['updated'], 1)
        self.line.refresh_from_db()
        self.assertEqual(self.line.monto_presupuesto, Decimal('0'))
        self.assertEqual(LineaPresupuestoMensual.objects.get(periodo=date(2027, 2, 1)).monto_presupuesto,
                         Decimal('-999999999999.99'))

    def test_invalid_year_and_tokens_fail_without_writes(self):
        for year in ('bad', None, 2027.5, 10000, True):
            with self.subTest(year=year):
                self.assertEqual(self.post({**self.year_payload(), 'year': year}).status_code, 400)
        self.assertEqual(self.put({'monto_presupuesto': '1', 'expected_updated_at': 'bad'}).status_code, 400)
        self.assertEqual(self.post({**self.year_payload(), 'expected_updated_at': 'bad'}).status_code, 400)
        self.assertEqual(LineaPresupuestoMensual.objects.count(), 1)

    def test_new_month_expected_absent_conflicts_when_it_exists(self):
        data = self.year_payload()
        data['expected_updated_at'] = {'02': None}
        self.assertEqual(self.post(data).status_code, 200)
        self.assertEqual(self.post(data).status_code, 409)

    def test_service_rejects_invalid_input_without_api(self):
        with self.assertRaises(ValueError):
            PresupuestoMaestroService().update_line_amount(line_id=self.line.pk, amount='bad')

    def test_vista_mensual_conserva_total_anual_y_ofrece_comparacion(self):
        from django.urls import reverse
        self.client.force_login(self.user)
        LineaPresupuestoMensual.objects.create(rubro=self.rubro, periodo=date(2027,2,1),
                                               monto_presupuesto='70')
        url = reverse('reportes:presupuesto_maestro')
        response = self.client.get(url, {'year':2027, 'month':2})
        row = next(r for r in response.context['matrix']['rows'] if r['rubro'].pk == self.rubro.pk)
        self.assertEqual(len(row['months']), 1)
        self.assertEqual(row['months'][0]['amount'], Decimal('70'))
        self.assertEqual(row['total'], Decimal('120'))
        self.assertEqual(response.context['matrix_colspan'], 3)
        annual = self.client.get(url, {'year':2027, 'month':2, 'vista':'anual'})
        row = next(r for r in annual.context['matrix']['rows'] if r['rubro'].pk == self.rubro.pk)
        self.assertEqual(len(row['months']), 12)
        self.assertEqual(annual.context['matrix_colspan'], 14)
