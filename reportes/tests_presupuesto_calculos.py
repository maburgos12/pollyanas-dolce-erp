from datetime import date
from decimal import Decimal
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.core.exceptions import PermissionDenied
from django.test import TestCase, SimpleTestCase
from rest_framework.test import APIRequestFactory, force_authenticate

from api.reportes_presupuesto_maestro_views import PresupuestoLineaSupuestosView, PresupuestoLineaView
from core.models import AuditLog
from reportes.models import AreaPresupuesto, AreaPresupuestoResponsable, LineaPresupuestoMensual, RubroPresupuesto
from reportes.services_presupuesto_calculos import calcular_supuestos, guardar_supuestos, supuestos_payload
from reportes.services_presupuesto_maestro import PresupuestoEditConflict, PresupuestoMaestroService


class CalculoDecimalTests(SimpleTestCase):
    def test_round_half_up_and_native_families(self):
        for quantity, price, increase, expected in [('1', '10.005', '0', '10.01'),
                ('2', '12.50', '3', '25.76'), ('1', '100', '3', '103.00'), ('0', '12', '0', '0.00'),
                ('2.5', '4', '-100', '0.00')]:
            amount, assumptions = calcular_supuestos(cantidad=quantity, unidad='piezas', precio_base=price, incremento_pct=increase)
            self.assertEqual(amount, Decimal(expected))
            self.assertEqual(calcular_supuestos(**{key: assumptions[key] for key in
                ('cantidad', 'unidad', 'precio_base', 'incremento_pct')})[0], amount)

    def test_adjusted_unit_price_rounds_before_quantity(self):
        for price in ('0.335', '0.335001'):
            with self.subTest(price=price):
                amount, assumptions = calcular_supuestos(cantidad='3', unidad='piezas', precio_base=price, incremento_pct='3')
                self.assertEqual(assumptions['precio_base'], price)
                self.assertEqual(assumptions['precio_ajustado'], '0.35')
                self.assertEqual(amount, Decimal('1.05'))
                self.assertIn('cantidad × precio_ajustado', assumptions['regla'])

    def test_absence_nonfinite_precision_limits_and_units(self):
        original = dict(cantidad='1', unidad='meses', precio_base='1', incremento_pct='0')
        for field in ('cantidad', 'precio_base', 'incremento_pct'):
            for invalid in (None, '', True, 'NaN', 'Infinity', '-Infinity', '1.0000001', '1e99', '1e-9999', 'x'):
                with self.subTest(field=field, invalid=invalid), self.assertRaises(ValueError):
                    calcular_supuestos(**{**original, field: invalid})
        for changes in ({'cantidad': '-1'}, {'precio_base': '-1'}, {'incremento_pct': '-101'},
                        {'incremento_pct': '10001'}, {'unidad': ''}, {'unidad': 'x' * 81},
                        {'cantidad': '999999999999.99', 'precio_base': '2'}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                calcular_supuestos(**{**original, **changes})


class SupuestosPersistenceTests(TestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_superuser(username='supuestos-editor', password='test')
        self.area = AreaPresupuesto.objects.create(codigo='supuestos', nombre='Supuestos')
        self.rubro = RubroPresupuesto.objects.create(area=self.area, concepto='Costo integral sustentado')
        self.line = LineaPresupuestoMensual.objects.create(rubro=self.rubro, periodo=date(2027, 1, 1),
            monto_presupuesto='50', monto_real='42.25', fuente_real='fuente', metadata={'evidence': ['original']})
        self.data = dict(cantidad='2', unidad='personas', precio_base='123.45', incremento_pct='3', motivo='Costo integral documentado')

    def save(self, **overrides):
        return guardar_supuestos(line_id=self.line.pk, user=self.user,
            **{**self.data, 'expected_updated_at': self.line.actualizado_en.isoformat(), **overrides})

    def api(self, method, data=None, user=None):
        factory = APIRequestFactory()
        request = getattr(factory, method)('/', data, format='json')
        force_authenticate(request, user=user or self.user)
        return PresupuestoLineaSupuestosView.as_view()(request, linea_id=self.line.pk)

    def test_persistence_reproducibility_real_metadata_and_audit(self):
        line = self.save()
        self.line.refresh_from_db()
        self.assertEqual(self.line.monto_presupuesto, Decimal('254.30'))
        self.assertEqual(self.line.monto_real, Decimal('42.25'))
        self.assertEqual(self.line.fuente_real, 'fuente')
        self.assertEqual(self.line.metadata['evidence'], ['original'])
        response = self.api('get')
        self.assertTrue(response.data['calculado'])
        self.assertEqual(response.data['supuestos']['cantidad'], '2')
        self.assertEqual(response.data['supuestos']['precio_ajustado'], '127.15')
        event = AuditLog.objects.get(action='presupuesto_supuestos_actualizados')
        self.assertEqual(event.user_id, self.user.pk)
        self.assertEqual(event.payload['before']['metadata'], {'evidence': ['original']})
        self.assertEqual(event.payload['after']['metadata'], line.metadata)
        self.assertEqual(event.payload['motivo'], self.data['motivo'])

    def test_stale_and_missing_tokens_preserve_values(self):
        self.save()
        with self.assertRaises(PresupuestoEditConflict):
            self.save(cantidad='3')
        self.line.refresh_from_db()
        self.assertEqual(self.line.monto_presupuesto, Decimal('254.30'))
        for token in (None, '', 'bad'):
            with self.assertRaises(ValueError):
                self.save(expected_updated_at=token)

    def test_manual_update_invalidates_assumptions_even_same_amount(self):
        line = self.save()
        old_metadata = line.metadata.copy()
        line = PresupuestoMaestroService().update_line_amount(line_id=line.pk, amount='254.30',
            user=self.user, motivo='Captura manual', expected_updated_at=line.actualizado_en.isoformat())
        self.assertFalse(supuestos_payload(line)['calculado'])
        self.assertEqual(line.metadata, old_metadata)

    def test_audit_failure_rolls_back_amount_and_assumptions(self):
        with patch('reportes.services_presupuesto_calculos.log_event', side_effect=RuntimeError('audit unavailable')):
            with self.assertRaises(RuntimeError):
                self.save()
        self.line.refresh_from_db()
        self.assertEqual(self.line.monto_presupuesto, Decimal('50'))
        self.assertEqual(self.line.metadata, {'evidence': ['original']})
        self.assertFalse(AuditLog.objects.filter(object_id=str(self.line.pk), model='reportes.LineaPresupuestoMensual').exists())

    def test_authorization_area_existing_actor(self):
        outsider = get_user_model().objects.create_user(username='outsider', password='test')
        with self.assertRaises(PermissionDenied):
            guardar_supuestos(line_id=self.line.pk, user=outsider, expected_updated_at=self.line.actualizado_en.isoformat(), **self.data)
        self.assertEqual(self.api('get', user=outsider).status_code, 403)
        AreaPresupuestoResponsable.objects.create(usuario=outsider, area=self.area, puede_capturar=True)
        response = self.api('post', {**self.data, 'expected_updated_at': self.line.actualizado_en.isoformat()}, user=outsider)
        self.assertEqual(response.status_code, 200)

    def test_api_conflict_invalid_and_success_receipts(self):
        token = self.line.actualizado_en.isoformat()
        response = self.api('post', {**self.data, 'expected_updated_at': token})
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data['ok'])
        self.assertNotEqual(response.data['actualizado_en'], token)
        self.assertEqual(self.api('post', {**self.data, 'expected_updated_at': token}).status_code, 409)
        self.assertEqual(self.api('post', {**self.data, 'cantidad': None, 'expected_updated_at': response.data['actualizado_en']}).status_code, 400)
