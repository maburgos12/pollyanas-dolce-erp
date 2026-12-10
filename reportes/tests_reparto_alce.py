from datetime import date
from decimal import Decimal
from types import SimpleNamespace
from unittest import TestCase

from .services_reparto_alce import ALCE_RFC, asignaciones_alce, leer_montos_por_cuenta


def _xml(*cuentas):
    conceptos = ''.join(f'''
      <Concepto Descripcion="MONITOREO DE ALARMA # {cuenta} DEL MES DE OCTUBRE DE 2026" Importe="400">
        <Impuestos><Traslados><Traslado Impuesto="002" TipoFactor="Tasa"
          Base="400" TasaOCuota="0.16" Importe="64"/></Traslados></Impuestos>
      </Concepto>''' for cuenta in cuentas)
    n = len(cuentas)
    return f'''<Comprobante xmlns="http://www.sat.gob.mx/cfd/4" TipoDeComprobante="I" Moneda="MXN"
      SubTotal="{400*n}" Total="{464*n}"><Emisor Rfc="{ALCE_RFC}"/>
      <Conceptos>{conceptos}</Conceptos><Impuestos TotalImpuestosTrasladados="{64*n}"/>
      </Comprobante>'''


class RepartoAlceTests(TestCase):
    periodo = date(2026, 10, 1)

    def test_solo_cuentas_facturadas_con_iva_y_destino(self):
        xml = _xml('2382', '2130', '2416')
        cuentas = leer_montos_por_cuenta(xml, total_esperado=Decimal('1392'), periodo=self.periodo)

        def regla(pk, cuenta, area, sucursal_id):
            return SimpleNamespace(
                rubro_id=pk, filtros={'cuenta_alce': cuenta}, tipo_fuente='GASTO_OPERATIVO',
                modo_asignacion='DISTRIBUCION', signo=1, rubro=SimpleNamespace(area=SimpleNamespace(codigo=area)),
                sucursal_efectiva=lambda: SimpleNamespace(pk=sucursal_id) if sucursal_id else None)

        reglas = [regla(1, '2382', 'gastos-venta', 3), regla(2, '2130', 'administracion', None),
                  regla(3, '2416', 'administracion', None), regla(4, '2496', 'gastos-venta', 11)]
        filas = asignaciones_alce(cuentas, reglas, Decimal('1392'))
        self.assertEqual([(r.rubro_id, monto, area, sucursal) for r, _, monto, area, sucursal in filas], [
            (1, Decimal('464'), 'gastos-venta', 3),
            (2, Decimal('464'), 'administracion', None),
            (3, Decimal('464'), 'administracion', None),
        ])
        with self.assertRaisesRegex(ValueError, 'sin destino'):
            asignaciones_alce(cuentas, reglas[:2], Decimal('1392'))

    def test_rechaza_duplicado_importe_y_periodo(self):
        for xml, importe, periodo in [
            (_xml('2382', '2382'), '928', self.periodo),
            (_xml('2382'), '400', self.periodo),
            (_xml('2382'), '464', date(2026, 11, 1)),
            ('<!DOCTYPE prueba>' + _xml('2382'), '464', self.periodo),
        ]:
            with self.subTest(importe=importe, periodo=periodo), self.assertRaises(ValueError):
                leer_montos_por_cuenta(xml, total_esperado=Decimal(importe), periodo=periodo)
