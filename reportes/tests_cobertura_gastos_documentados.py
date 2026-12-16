"""Cobertura mensual documentada: helper YYYY-MM / lista y regresiones PG16."""
from datetime import date
from decimal import Decimal
from uuid import uuid4

from django.utils import timezone
from sat_client.models import CfdiDescargado

from django.test import SimpleTestCase, TestCase

from .models import (AreaPresupuesto, CategoriaGasto, CentroCosto,
                     GastoOperativoMensual, ObligacionGasto,
                     ReglaFuenteRubro, RubroPresupuesto)
from .services_rentabilidad_gastos import _cobertura_mes_activa


# ── Helper puro ──────────────────────────────────────────────────────────────

class CoberturaMensualHelperTests(SimpleTestCase):
    """_cobertura_mes_activa: string histórico, lista explícita, casos inválidos."""

    def _f(self, v):
        return {'cobertura_mensual_documentada': v}

    def test_string_historico_oct(self):
        self.assertTrue(_cobertura_mes_activa(self._f('2026-10'), date(2026, 10, 1)))
        self.assertFalse(_cobertura_mes_activa(self._f('2026-10'), date(2026, 11, 1)))
        self.assertFalse(_cobertura_mes_activa(self._f('2026-10'), date(2026, 9, 1)))

    def test_lista_oct_nov_permite_ambos(self):
        f = self._f(['2026-10', '2026-11'])
        self.assertTrue(_cobertura_mes_activa(f, date(2026, 10, 1)))
        self.assertTrue(_cobertura_mes_activa(f, date(2026, 11, 1)))
        self.assertFalse(_cobertura_mes_activa(f, date(2026, 9, 1)))
        self.assertFalse(_cobertura_mes_activa(f, date(2026, 12, 1)))

    def test_lista_vacia_no_habilita(self):
        self.assertFalse(_cobertura_mes_activa(self._f([]), date(2026, 10, 1)))

    def test_lista_parcialmente_corrupta_no_habilita_ningun_mes(self):
        oct = date(2026, 10, 1)
        for malo in [
            ['2026-10', 123],       # elemento no-string
            ['2026-13'],            # mes inválido (13)
            ['2026-00'],            # mes inválido (0)
            ['2026-10', ''],        # elemento vacío
            ['2026-10', 'bad'],     # formato incorrecto
            ['2026-10', None],      # None en lista
        ]:
            with self.subTest(valor=malo):
                self.assertFalse(_cobertura_mes_activa({'cobertura_mensual_documentada': malo}, oct))

    def test_tipos_raros_no_habilitan(self):
        oct = date(2026, 10, 1)
        for malo in [None, 123, 20261001, {'mes': '2026-10'}]:
            with self.subTest(valor=malo):
                self.assertFalse(_cobertura_mes_activa({'cobertura_mensual_documentada': malo}, oct))

    def test_sin_clave_es_false(self):
        self.assertFalse(_cobertura_mes_activa({}, date(2026, 10, 1)))
        self.assertFalse(_cobertura_mes_activa(None, date(2026, 10, 1)))


# ── Integración COEPRIS anual ─────────────────────────────────────────────────

class CoberturaCoeprisIntegracionTests(TestCase):
    """COEPRIS: 4 CFDIs × $1,760 anuales Mar2026-Feb2027 → lector y consolidación."""

    @classmethod
    def setUpTestData(cls):
        cls.area = AreaPresupuesto.objects.create(codigo='produccion', nombre='Prod COB')
        cls.cat = CategoriaGasto.objects.create(
            codigo='INDIRECTO_COB', nombre='Indirecto COB',
            capa_objetivo='FABRICACION', bucket='INDIRECTO_PROD', metadata={'familia': 'otros'})
        cls.centro = CentroCosto.objects.create(
            codigo='PLANTA-COB', nombre='Planta COB', tipo='PRODUCCION')
        cls.rubro = RubroPresupuesto.objects.create(
            area=cls.area, concepto='COEPRIS COB', tipo='EGRESO')
        cls.inicio = date(2026, 3, 1)
        cls.fin = date(2027, 2, 1)
        cls.oct = date(2026, 10, 1)
        cls.nov = date(2026, 11, 1)
        cls.feb = date(2027, 2, 1)

    def _regla(self, meses):
        return ReglaFuenteRubro.objects.create(
            rubro=self.rubro, tipo_fuente='GASTO_OPERATIVO',
            categoria_gasto=self.cat, centro_costo=self.centro,
            filtros={'cobertura_mensual_documentada': meses, 'desde': '2026-01'})

    def _gastos(self, n=4):
        gastos = []
        for _ in range(n):
            uid = str(uuid4()).upper()
            xml = (f'<Comprobante xmlns="http://www.sat.gob.mx/cfd/4" TipoDeComprobante="I" '
                   f'Moneda="MXN" SubTotal="1760.00" Total="1760.00">'
                   '<Emisor Rfc="AAA010101AAA"/><Receptor Rfc="BBB010101BBB"/>'
                   '<Complemento><TimbreFiscalDigital xmlns="http://www.sat.gob.mx/TimbreFiscalDigital" '
                   f'UUID="{uid}"/></Complemento></Comprobante>')
            cfdi = CfdiDescargado.objects.create(
                uuid=uid, rfc_emisor='AAA010101AAA', rfc_receptor='BBB010101BBB',
                subtotal=1760, total=1760, moneda='MXN', tipo_comprobante='I',
                tipo_cfdi='recibido', estatus='Vigente', fecha_emision=timezone.now(), xml_raw=xml)
            gastos.append(GastoOperativoMensual.objects.create(
                periodo=self.inicio, centro_costo=self.centro, categoria_gasto=self.cat,
                monto=Decimal('1760.00'), cobertura_mes_inicio=self.inicio,
                cobertura_mes_fin=self.fin, cfdi_soporte=cfdi))
        return gastos

    # ── Lector ───────────────────────────────────────────────────────────────

    def test_string_oct_incluye_gastos_en_oct_no_en_nov(self):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        self._regla('2026-10')
        self._gastos()
        self.assertEqual(len(leer_gastos_mensuales(self.oct)['filas']), 4)
        self.assertEqual(leer_gastos_mensuales(self.nov)['filas'], [])

    def test_lista_oct_nov_incluye_ambos_excluye_sep_dic(self):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        self._regla(['2026-10', '2026-11'])
        self._gastos()
        self.assertEqual(len(leer_gastos_mensuales(self.oct)['filas']), 4)
        self.assertEqual(len(leer_gastos_mensuales(self.nov)['filas']), 4)
        self.assertEqual(leer_gastos_mensuales(date(2026, 9, 1))['filas'], [])
        self.assertEqual(leer_gastos_mensuales(date(2026, 12, 1))['filas'], [])

    def test_cuatro_cfdi_1760_oct_da_146_66_x4_total_586_64(self):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        self._regla('2026-10')
        self._gastos()
        filas = leer_gastos_mensuales(self.oct)['filas']
        montos = sorted(f['monto_mensual'] for f in filas)
        self.assertEqual(montos, [Decimal('146.66')] * 4)
        self.assertEqual(sum(montos), Decimal('586.64'))

    def test_febrero_residual_y_suma_real_de_doce_meses(self):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        meses = [date(2026 + (m - 1) // 12, (m - 1) % 12 + 1, 1) for m in range(3, 15)]
        self._regla([m.strftime('%Y-%m') for m in meses])
        self._gastos()
        lecturas = [leer_gastos_mensuales(m)['filas'] for m in meses]
        self.assertTrue(all(len(filas) == 4 for filas in lecturas))
        self.assertTrue(all(f['estado'] == 'COMPLETO' for filas in lecturas for f in filas))
        self.assertEqual([f['monto_mensual'] for f in lecturas[-1]], [Decimal('146.74')] * 4)
        self.assertEqual(sum(f['monto_mensual'] for filas in lecturas for f in filas), Decimal('7040.00'))

    def test_cfdi_cancelado_no_se_consolida_como_completo(self):
        from .services_presupuesto_real import PresupuestoRealConsolidacionService
        regla = self._regla(['2026-10', '2026-11'])
        gasto = self._gastos(1)[0]
        CfdiDescargado.objects.filter(pk=gasto.cfdi_soporte_id).update(estatus='Cancelado')
        with self.assertRaises(ValueError):
            PresupuestoRealConsolidacionService()._monto_regla(regla, self.nov, {})

    def test_vigencia_hasta_excluye_nov_aunque_este_en_lista(self):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        # hasta:'2026-10' → nov fuera de vigencia → cobertura_documentada=False
        ReglaFuenteRubro.objects.create(
            rubro=self.rubro, tipo_fuente='GASTO_OPERATIVO',
            categoria_gasto=self.cat, centro_costo=self.centro,
            filtros={'cobertura_mensual_documentada': ['2026-10', '2026-11'],
                     'desde': '2026-01', 'hasta': '2026-10'})
        self._gastos()
        self.assertEqual(len(leer_gastos_mensuales(self.oct)['filas']), 4)
        self.assertEqual(leer_gastos_mensuales(self.nov)['filas'], [])
        from .services_presupuesto_real import PresupuestoRealConsolidacionService
        regla = ReglaFuenteRubro.objects.get(rubro=self.rubro)
        self.assertEqual(PresupuestoRealConsolidacionService()._monto_regla(regla, self.nov, {}),
                         (Decimal('0'), False))

    def test_cancelado_no_aparece_en_filas(self):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        self._regla('2026-10')
        gasto = self._gastos(1)[0]
        ObligacionGasto.objects.create(
            origen='VARIABLE', area=self.area, rubro=self.rubro,
            centro_costo=self.centro, categoria_gasto=self.cat,
            concepto='COEPRIS', periodo=self.inicio,
            fecha_gasto=self.inicio, fecha_vencimiento=date(2026, 12, 1),
            monto_reconocido=Decimal('1760.00'),
            gasto_operativo=gasto, estado='CANCELADO')
        self.assertEqual(leer_gastos_mensuales(self.oct)['filas'], [])

    def test_lista_corrupta_no_exime_cobertura(self):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        self._regla(['2026-10', 123])   # elemento inválido → lista entera rechazada
        self._gastos()
        self.assertEqual(leer_gastos_mensuales(self.oct)['filas'], [])

    # ── Consolidación ─────────────────────────────────────────────────────────

    def test_consolidacion_oct_586_64(self):
        from .services_presupuesto_real import PresupuestoRealConsolidacionService
        regla = self._regla('2026-10')
        self._gastos()
        monto, hubo = PresupuestoRealConsolidacionService()._monto_regla(regla, self.oct, {})
        self.assertTrue(hubo)
        self.assertEqual(monto, Decimal('586.64'))

    def test_consolidacion_lista_nov_586_64(self):
        from .services_presupuesto_real import PresupuestoRealConsolidacionService
        regla = self._regla(['2026-10', '2026-11'])
        self._gastos()
        monto, hubo = PresupuestoRealConsolidacionService()._monto_regla(regla, self.nov, {})
        self.assertTrue(hubo)
        self.assertEqual(monto, Decimal('586.64'))

    def test_consolidacion_no_permite_parcial(self):
        from .services_presupuesto_real import PresupuestoRealConsolidacionService
        regla = self._regla('2026-10')
        # Sin archivo_soporte → estado PARCIAL → consolidación rechaza
        GastoOperativoMensual.objects.create(
            periodo=self.inicio, centro_costo=self.centro,
            categoria_gasto=self.cat, monto=Decimal('1760.00'),
            cobertura_mes_inicio=self.inicio, cobertura_mes_fin=self.fin,
            archivo_soporte='')
        with self.assertRaises(ValueError):
            PresupuestoRealConsolidacionService()._monto_regla(regla, self.oct, {})
