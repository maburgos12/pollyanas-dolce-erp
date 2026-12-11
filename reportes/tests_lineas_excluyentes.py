"""Histórico consolidado y detalle: nunca sumar meses coexistentes al optar por exclusividad."""
from copy import deepcopy
from datetime import date
from decimal import Decimal
from types import SimpleNamespace

from django.test import TestCase
from reportes.models import AreaPresupuesto, RubroPresupuesto, LineaPresupuestoMensual
from reportes.services_fuentes_nativas import (
    ContratoInvalido, CoberturaIncompletaFuente, validar_contrato_fuente_erp,
    leer_corte_contrato, leer_contrato_fuente_erp, referencias_no_personales_contrato,
)


class LineasExcluyentesTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        area = AreaPresupuesto.objects.create(codigo='excluyentes', nombre='Prueba sintética')
        cls.target = RubroPresupuesto.objects.create(area=area, concepto='Destino sintético')
        cls.sources = [RubroPresupuesto.objects.create(area=area, concepto=n) for n in ['Histórico', 'Detalle']]

    def setUp(self):
        self.contract = {'contrato': 'fuente-erp-v1', 'lector': 'LINEAS_REALES',
            'filtros': {'version': 'ORIGINAL', 'rubro_ids': [r.pk for r in self.sources],
                        'exigir_periodos_excluyentes': True},
            'evidencia': 'Meses disjuntos cotejados, fuentes sintéticas.', 'aprobado_por': 1}

    def proxy(self, month=1, year=2026):
        return SimpleNamespace(rubro_id=self.target.pk, rubro=self.target, periodo=date(year, month, 1))

    def source(self, which, amount, month=1, support='MANUAL:recibo_sintetico'):
        return LineaPresupuestoMensual.objects.create(rubro=self.sources[which], periodo=date(2026, month, 1),
            version='ORIGINAL', monto_presupuesto=Decimal('999'), monto_real=amount, fuente_real=support)

    def test_contrato_estricto_y_firma_preserva_opcion(self):
        self.assertIs(validar_contrato_fuente_erp(self.contract)['filtros']['exigir_periodos_excluyentes'], True)
        for invalid in [False, 1, 'true', None]:
            with self.subTest(value=invalid):
                c=deepcopy(self.contract); c['filtros']['exigir_periodos_excluyentes']=invalid
                with self.assertRaises(ContratoInvalido): validar_contrato_fuente_erp(c)
        c=deepcopy(self.contract); c['filtros']['rubro_ids']=[self.sources[0].pk]
        with self.assertRaises(ContratoInvalido): validar_contrato_fuente_erp(c)

    def test_otro_lector_no_acepta_opcion(self):
        c=deepcopy(self.contract); c['lector']='GASTOS_DOCUMENTADOS'; del c['filtros']['version']
        with self.assertRaises(ContratoInvalido): validar_contrato_fuente_erp(c)

    def test_meses_disjuntos_devuelven_importe_y_trazabilidad(self):
        first=self.source(0, Decimal('12.34')); second=self.source(1, Decimal('56.78'), month=6)
        for month, amount, row in [(1, '12.34', first), (6, '56.78', second)]:
            with self.subTest(month=month):
                total, refs=leer_corte_contrato(self.proxy(month), self.contract)
                self.assertEqual(total, Decimal(amount)); self.assertEqual(refs['lineas_origen'], [row.pk])
                self.assertEqual(leer_contrato_fuente_erp(self.proxy(month),self.contract), total)
                self.assertEqual(referencias_no_personales_contrato(self.proxy(month),self.contract),refs)

    def test_superposicion_bloquea_todos_los_consumidores(self):
        self.source(0, Decimal('12')); self.source(1, Decimal('12'))
        for reader in [leer_corte_contrato, leer_contrato_fuente_erp, referencias_no_personales_contrato]:
            with self.subTest(reader=reader.__name__):
                with self.assertRaisesMessage(CoberturaIncompletaFuente, 'coexistentes'):
                    reader(self.proxy(), self.contract)

    def test_cero_documentado_tambien_colisiona(self):
        self.source(0, Decimal('0')); self.source(1, Decimal('5'))
        with self.assertRaisesMessage(CoberturaIncompletaFuente,'coexistentes'):
            leer_corte_contrato(self.proxy(), self.contract)

    def test_real_sin_soporte_no_oculta_colision(self):
        self.source(0, Decimal('5')); self.source(1, Decimal('7'), support='')
        with self.assertRaisesMessage(CoberturaIncompletaFuente,'coexistentes'):
            leer_corte_contrato(self.proxy(), self.contract)

    def test_ausencia_y_futuro_no_se_sustituyen_por_presupuesto(self):
        self.source(0,None); self.source(1,None)
        for proxy in [self.proxy(), self.proxy(year=2027)]:
            with self.assertRaises(CoberturaIncompletaFuente): leer_corte_contrato(proxy,self.contract)

    def test_fuente_inactiva_bloquea_aunque_otra_tenga_real(self):
        self.source(0,Decimal('7')); self.sources[1].activo=False; self.sources[1].save()
        with self.assertRaisesMessage(CoberturaIncompletaFuente,'inactiva'):
            leer_corte_contrato(self.proxy(),self.contract)

    def test_contrato_aditivo_existente_conserva_suma(self):
        self.source(0,Decimal('12')); self.source(1,Decimal('7'))
        del self.contract['filtros']['exigir_periodos_excluyentes']
        self.assertEqual(leer_corte_contrato(self.proxy(),self.contract)[0],Decimal('19.00'))
