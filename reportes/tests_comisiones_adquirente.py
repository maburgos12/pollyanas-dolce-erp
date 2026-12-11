"""Alias del nombre bancario de adquirente (COMISION POR DEPOSITO NEGOCIOS
AFILIADOS (ADQUIRENTE)) hacia el concepto TPV ya aceptado por el clasificador
estricto. Las sumas se derivan de los fixtures y se contrastan contra el control
fiscal exacto; no se usa el "esperado" como fuente única. Marzo real: 5 pares,
sólo 4 afiliaciones aprobadas se atribuyen (9425084 permanece pendiente).
"""
from copy import deepcopy
from decimal import Decimal

from django.db import connection
from django.test import SimpleTestCase, TestCase
from django.test.utils import CaptureQueriesContext

from reportes import tests_comisiones_bancarias as fixtures
from reportes.services_comisiones_bancarias import particionar_comisiones_bancarias
from reportes.services_comisiones_bancarias_parciales import particionar_subtotales_conciliados
from reportes.services_fuentes_nativas import CoberturaIncompletaFuente

ADQ = 'COMISION POR DEPOSITO NEGOCIOS AFILIADOS (ADQUIRENTE)'
# Marzo real cotejado en producción: (afiliación, base, IVA). 9425084 no está
# entre las afiliaciones aprobadas y debe quedar pendiente tras el alias.
MARZO = [
    ('9211086', '83.07', '13.29'),
    ('9425084', '18', '2.88'),
    ('9425978', '37.63', '6.02'),
    ('9425977', '26.12', '4.18'),
    ('9604449', '21.84', '3.49'),
]
APROBADAS = ['9211086', '9425978', '9425977', '9604449']


def marzo_rows():
    rows, i = [], 0
    for ref, base, iva in MARZO:
        for desc, monto in ((ADQ, base), ('IVA ' + ADQ, iva)):
            i += 1
            rows.append(dict(id=i, referencia=ref, descripcion=desc, monto=Decimal(monto),
                             tipo='cargo', moneda='MXN', archivo_hash='a'*64, raw_tipo=''))
    return rows


def controles(rows):
    base = sum((f['monto'] for f in rows
                if f['tipo'] == 'cargo' and not f['descripcion'].startswith('IVA')), Decimal(0))
    base -= sum((f['monto'] for f in rows
                 if f['tipo'] == 'abono' and not f['descripcion'].startswith('IVA')), Decimal(0))
    iva = sum((f['monto'] for f in rows
               if f['tipo'] == 'cargo' and f['descripcion'].startswith('IVA')), Decimal(0))
    iva -= sum((f['monto'] for f in rows
                if f['tipo'] == 'abono' and f['descripcion'].startswith('IVA')), Decimal(0))
    return base, iva


class AliasAdquirenteTests(SimpleTestCase):
    def leer(self, rows):
        base, iva = controles(rows)
        return particionar_subtotales_conciliados(rows, afiliaciones_sucursales=APROBADAS,
            afiliaciones_ecommerce=['8059713'], control_base=base, control_iva=iva)

    def test_afiliaciones_aprobadas_van_a_sucursales_y_9425084_queda_pendiente(self):
        rows = marzo_rows(); antes = deepcopy(rows)
        aprobadas = {ref for ref, *_ in MARZO if ref in APROBADAS}
        esperado_base = sum((Decimal(b) for ref, b, _ in MARZO if ref in aprobadas), Decimal(0))
        esperado_iva = sum((Decimal(iv) for ref, _, iv in MARZO if ref in aprobadas), Decimal(0))
        corte = self.leer(rows)
        self.assertEqual(corte['particion']['SUCURSALES'], {'base': esperado_base, 'iva': esperado_iva})
        self.assertEqual(corte['particion']['CENTRAL'], {'base': Decimal(0), 'iva': Decimal(0)})
        self.assertEqual(corte['sin_asignar'], {'base': Decimal('18'), 'iva': Decimal('2.88')})
        self.assertEqual({p['id'] for p in corte['pendientes']}, {3, 4})  # los dos movimientos de 9425084
        self.assertEqual(rows, antes)  # inmutabilidad: no se mutan las filas de entrada

    def test_signos_e_iva_se_conservan_con_bonificacion(self):
        rows = marzo_rows()
        rows.append({**rows[0], 'id': 90, 'tipo': 'abono', 'monto': Decimal('1.07')})  # bonifica 9211086 base
        rows.append({**rows[1], 'id': 91, 'tipo': 'abono', 'monto': Decimal('0.29')})  # bonifica 9211086 iva
        corte = self.leer(rows)
        self.assertEqual(corte['particion']['SUCURSALES']['base'], Decimal('167.59'))  # 168.66 - 1.07
        self.assertEqual(corte['particion']['SUCURSALES']['iva'], Decimal('26.69'))    # 26.98 - 0.29

    def test_variante_cercana_no_se_absorbe_sigue_pendiente(self):
        rows = marzo_rows()
        rows[0]['descripcion'] = ADQ + ' NETO'  # ancla fin: no normaliza
        corte = self.leer(rows)
        self.assertEqual(corte['particion']['SUCURSALES']['base'], Decimal('85.59'))  # 168.66 - 83.07
        self.assertEqual({p['id'] for p in corte['pendientes']}, {1, 3, 4})
        self.assertIn('pendiente de clasificación', next(p['causa'] for p in corte['pendientes'] if p['id'] == 1))

    def test_deposito_neto_que_menciona_comision_no_se_normaliza(self):
        rows = marzo_rows()
        base, iva = controles(rows)  # el depósito neto no entra al control fiscal
        rows.append({**rows[0], 'id': 92, 'tipo': 'abono', 'monto': Decimal('500'),
                     'descripcion': 'DEPOSITO NEGOCIOS AFILIADOS POR 500 | COMISION 15'})
        corte = particionar_subtotales_conciliados(rows, afiliaciones_sucursales=APROBADAS,
            afiliaciones_ecommerce=['8059713'], control_base=base, control_iva=iva)
        self.assertEqual(corte['depositos_excluidos'], [92])
        self.assertEqual(corte['particion']['SUCURSALES']['base'], Decimal('168.66'))

    def test_diferencia_fiscal_sigue_bloqueando(self):
        rows = marzo_rows()
        base, iva = controles(rows)
        with self.assertRaisesRegex(CoberturaIncompletaFuente, 'no concilian'):
            particionar_subtotales_conciliados(rows, afiliaciones_sucursales=APROBADAS,
                afiliaciones_ecommerce=['8059713'], control_base=base + Decimal('0.01'), control_iva=iva)

    def test_clasificador_publico_estricto_sigue_rechazando_la_etiqueta_original(self):
        fila = dict(id=1, referencia='9211086', descripcion=ADQ, monto=Decimal('83.07'),
                    tipo='cargo', moneda='MXN', archivo_hash='a'*64, raw_tipo='')
        with self.assertRaisesRegex(CoberturaIncompletaFuente, 'pendiente de clasificación'):
            particionar_comisiones_bancarias([fila], afiliaciones_sucursales=APROBADAS,
                afiliaciones_ecommerce=['8059713'], control_base=Decimal('83.07'), control_iva=Decimal(0))


class AliasAdquirenteLectorNativoTests(TestCase):
    # Se presta el fixture del lector nativo sin subclasificar para no duplicar
    # el descubrimiento de contrato/CFDI/importación.
    def setUp(self):
        fixtures.ComisionesLectorBancarioTests.setUp(self)

    def test_variante_adquirente_en_movimientos_de_sucursal_conserva_total_sin_dml(self):
        for mov in self.movimientos[:2]:  # los dos movimientos de 9425979 (base 100, IVA 16)
            mov.descripcion = ADQ if not mov.descripcion.startswith('IVA') else 'IVA ' + ADQ
            mov.save(update_fields=['descripcion'])
        with CaptureQueriesContext(connection) as queries:
            monto, ref = fixtures.ComisionesLectorBancarioTests.leer(self)
        self.assertEqual(monto, Decimal('100'))
        self.assertEqual(ref['iva_separado'], '16.00')
        self.assertFalse(any(q['sql'].lstrip().split()[0].upper() in {'INSERT', 'UPDATE', 'DELETE'}
                             for q in queries))
