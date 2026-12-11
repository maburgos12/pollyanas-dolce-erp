from copy import deepcopy
from decimal import Decimal

from django.test import SimpleTestCase, TestCase

from reportes import tests_comisiones_bancarias as fixtures
from reportes.services_comisiones_bancarias import particionar_comisiones_bancarias
from reportes.services_comisiones_bancarias_parciales import (
    normalizar_referencia, particionar_subtotales_conciliados,
)
from reportes.services_fuentes_nativas import CoberturaIncompletaFuente


class NormalizarReferenciaTests(SimpleTestCase):
    def test_formato_bancario_conserva_referencia_y_detecta_contradiccion(self):
        casos = [
            ('  comisión   paquete  ', None, ('COMISION PAQUETE', '', False)),
            ('BENE 1234567 COMISION PAQUETE', '', ('COMISION PAQUETE', '1234567', False)),
            ('BENE 1234567 IVA COMISION', '1234567002', ('IVA COMISION', '1234567002', False)),
            ('BENE 1234567 COMISION PAQUETE', '7654321001', ('COMISION PAQUETE', '7654321001', True)),
            ('DEPOSITOS MISCELANEOS. BONIFICACION IVA COMISION VTAS', 'x', ('IVA COMISION VTAS', 'x', False)),
            ('COMISION PAQUETE', '1234567002', ('COMISION PAQUETE', '1234567002', False)),
        ]
        for desc, ref, esperado in casos:
            with self.subTest(desc=desc, ref=ref):
                self.assertEqual(normalizar_referencia(desc, ref), esperado)


class SubtotalesConciliadosTests(SimpleTestCase):
    def rows(self):
        items = [
            ('9425979', 'COMISION APLICACION DE TASAS DE DESCUENTO', '100'),
            ('9425979', 'IVA COMISION APLICACION DE TASAS DE DESCUENTO', '16'),
            ('', 'COMISION PAQUETE CUENTA', '10'),
            ('', 'IVA COMISION PAQUETE CUENTA', '1.60'),
            ('1111111', 'COMISION APLICACION DE TASAS DE DESCUENTO', '5'),
            ('1111111', 'IVA COMISION APLICACION DE TASAS DE DESCUENTO', '0.80'),
        ]
        return [dict(id=i, referencia=ref, descripcion=desc, monto=Decimal(monto), tipo='cargo',
                     moneda='MXN', archivo_hash='a'*64, raw_tipo='')
                for i, (ref, desc, monto) in enumerate(items, 1)]

    def leer(self, rows=None, base='115', iva='18.40'):
        return particionar_subtotales_conciliados(self.rows() if rows is None else rows,
            afiliaciones_sucursales=['9425979'], afiliaciones_ecommerce=['8059713'],
            control_base=Decimal(base), control_iva=Decimal(iva))

    def test_universo_concilia_sin_atribuir_afiliacion_desconocida(self):
        rows = self.rows(); antes = deepcopy(rows)
        corte = self.leer(rows)
        self.assertEqual(corte['particion']['SUCURSALES']['base'], Decimal('100'))
        self.assertEqual(corte['particion']['CENTRAL']['base'], Decimal('10'))
        self.assertEqual(corte['sin_asignar'], {'base': Decimal('5'), 'iva': Decimal('0.80')})
        self.assertEqual([x['id'] for x in corte['pendientes']], [5, 6])
        self.assertEqual(rows, antes)
        with self.assertRaises(CoberturaIncompletaFuente):
            particionar_comisiones_bancarias(rows, afiliaciones_sucursales=['9425979'],
                afiliaciones_ecommerce=['8059713'], control_base=Decimal('115'), control_iva=Decimal('18.40'))

    def test_otro_concepto_de_comision_queda_pendiente_no_en_central(self):
        rows = self.rows(); rows[4]['descripcion'] = 'COMISION POR DEPOSITO NEGOCIOS AFILIADOS (ADQUIRENTE)'
        corte = self.leer(rows)
        self.assertEqual(corte['particion']['CENTRAL']['base'], Decimal('10'))
        self.assertEqual(corte['sin_asignar']['base'], Decimal('5'))

    def test_deposito_neto_que_menciona_comision_no_es_gasto_ni_bonificacion(self):
        rows = self.rows()
        rows.append({**rows[0], 'id': 99, 'tipo': 'abono', 'monto': Decimal('535'),
            'descripcion': 'DEPOSITO NEGOCIOS AFILIADOS POR 535 | IVA COMISION 2.48 | COMISION 15.52'})
        corte = self.leer(rows)
        self.assertEqual(corte['depositos_excluidos'], [99])
        self.assertEqual(corte['particion']['SUCURSALES']['base'], Decimal('100'))
        self.assertEqual(corte['sin_asignar']['base'], Decimal('5'))

    def test_deposito_ajeno_o_descripcion_incompatible_no_se_ignora(self):
        for changes in ({'moneda': 'USD'}, {'tipo': 'cargo'}):
            rows = self.rows()
            rows.append({**rows[0], 'id': 99, 'tipo': 'abono',
                'descripcion': 'DEPOSITO NEGOCIOS AFILIADOS POR 535 COMISION', **changes})
            with self.subTest(changes=changes), self.assertRaises(CoberturaIncompletaFuente):
                self.leer(rows)

    def test_bene_y_sufijo_002_conservan_identidad_aprobada(self):
        rows = self.rows(); rows[0]['referencia'] = '9425979002'
        rows[1]['descripcion'] = 'BENE 9425979 IVA COMISION APLICACION DE TASAS DE DESCUENTO'
        rows[1]['referencia'] = ''
        self.assertEqual(self.leer(rows)['particion'], self.leer()['particion'])

    def test_dos_referencias_validas_contradictorias_quedan_sin_asignar(self):
        rows = self.rows(); rows[0]['descripcion'] = 'BENE 8059713 COMISION APLICACION DE TASAS DE DESCUENTO'
        corte = self.leer(rows)
        self.assertEqual(corte['sin_asignar']['base'], Decimal('105'))
        self.assertEqual(corte['particion']['CENTRAL']['base'], Decimal('10'))
        self.assertIn('contradictorias', corte['pendientes'][0]['causa'])

    def test_bonificacion_documentada_resta_sin_reparto_inventado(self):
        rows = self.rows()
        rows.extend([
            {**rows[0], 'id': 90, 'tipo': 'abono', 'monto': Decimal('2.59')},
            {**rows[1], 'id': 91, 'tipo': 'abono', 'monto': Decimal('.41')},
        ])
        corte = self.leer(rows, base='112.41', iva='17.99')
        self.assertEqual(corte['particion']['SUCURSALES'], {'base': Decimal('97.41'), 'iva': Decimal('15.59')})
        rows.append({**rows[0], 'id': 92, 'tipo': 'abono', 'monto': Decimal('1'),
            'descripcion': 'DEPOSITOS MISCELANEOS. BONIFICACION COMISION VTAS AUT'})
        self.assertEqual(self.leer(rows, base='111.41', iva='17.99')['sin_asignar']['base'], Decimal('4'))

    def test_diferencia_fiscal_no_se_absorbe_en_pendientes(self):
        for kwargs in ({'base': '115.01'}, {'iva': '18.41'}):
            with self.subTest(kwargs=kwargs), self.assertRaisesRegex(CoberturaIncompletaFuente, 'no concilian'):
                self.leer(**kwargs)

    def test_procedencia_invalida_no_se_degrada_a_simple_clasificacion(self):
        for changes in ({'monto': Decimal('NaN')}, {'moneda': 'USD'}, {'archivo_hash': 'b'*64},
                        {'descripcion': 'INTERESES DEL PRESTAMO'}):
            rows = self.rows(); rows[4].update(changes)
            with self.subTest(changes=changes), self.assertRaises(CoberturaIncompletaFuente):
                self.leer(rows)
        rows = self.rows(); rows.append(rows[0])
        with self.assertRaisesRegex(CoberturaIncompletaFuente, 'más de una vez'):self.leer(rows)


class SubtotalBancarioConsumidorTests(TestCase):
    def setUp(self):
        fixtures.ComisionesLectorBancarioTests.setUp(self)

    def leer(self):
        return fixtures.ComisionesLectorBancarioTests.leer(self)

    def test_subtotal_sigue_parcial_y_no_escribe_movimientos(self):
        from django.db import connection
        from django.test.utils import CaptureQueriesContext
        mov = self.movimientos[2]
        mov.extra_raw = {**mov.extra_raw, 'referencia': '1111111'}
        mov.save(update_fields=['extra_raw'])
        with CaptureQueriesContext(connection) as queries:
            monto, refs = self.leer()
        self.assertEqual(monto, Decimal('100'))
        self.assertTrue(refs['pendientes'])
        self.assertEqual(refs['importe_sin_asignar']['base'], '5.00')
        self.assertFalse(any(q['sql'].lstrip().split()[0].upper() in {'INSERT','UPDATE','DELETE'} for q in queries))

    def test_grupo_entero_sin_base_identificada_no_se_presenta_como_cero(self):
        for mov in self.movimientos[:2]:
            mov.extra_raw = {**mov.extra_raw, 'referencia': '1111111'}
            mov.save(update_fields=['extra_raw'])
        with self.assertRaisesRegex(CoberturaIncompletaFuente, 'no acreditan real cero'):
            self.leer()

    def test_falta_importacion_o_control_fiscal_sigue_bloqueando(self):
        from conciliacion.models import ImportacionBancaria
        ImportacionBancaria.objects.all().delete()
        with self.assertRaises(CoberturaIncompletaFuente):self.leer()

    def test_consumidor_documental_conserva_marca_parcial_en_su_fallback_csv(self):
        from reportes.models import AreaPresupuesto, RubroPresupuesto, LineaPresupuestoMensual
        from reportes.services_fuentes_nativas import estado_conexiones, firma_contrato
        mov = self.movimientos[2]
        mov.extra_raw = {**mov.extra_raw, 'referencia': '1111111'}
        mov.save(update_fields=['extra_raw'])
        self.contrato['lector'] = 'COMISIONES_DOCUMENTALES'
        self.contrato['filtros']['controles_documentales'] = {
            '2028-03-01': {'archivo': 'b'*64+'.json', 'sha256': 'b'*64}}
        monto, refs = self.leer()
        self.assertIs(refs['origen_documental'], False)
        area = AreaPresupuesto.objects.create(codigo='subtotal_bank_fixture', nombre='Subtotal fixture')
        rubro = RubroPresupuesto.objects.create(area=area, concepto='TPV fixture', tipo='EGRESO')
        LineaPresupuestoMensual.objects.create(rubro=rubro, periodo=self.linea.periodo, version='REVISADO',
            monto_presupuesto=Decimal('1'), monto_real=monto, fuente_real='AUTO:NATIVO', metadata={
                'presupuesto_nativo': {'naturaleza': 'OPERACION'}, 'fuente_nativa': self.contrato,
                'real_nativo': {'monto': str(monto), 'contrato_sha256': firma_contrato(self.contrato),
                    'referencias': refs, 'pendientes': refs['pendientes']}})
        estado = estado_conexiones(self.linea.periodo, 'REVISADO')
        self.assertEqual(estado['conectadas'], 1)
        self.assertEqual(estado['documentadas'], 1)
        self.assertEqual(estado['filas'][0]['estado'], 'Parcial · subtotal documentado')
