"""Corte bancario REAL PARCIAL: el subtotal identificado se acredita aunque
difiera del control fiscal del mes; la diferencia se separa y se hace visible
en pendientes, sin atribuirla al grupo ni rellenarla.

Reutiliza la fixture de ``ComisionesLectorBancarioTests.setUp`` por composición
(alias de módulo), sin heredar ni importar su TestCase a este módulo: así el
descubrimiento no vuelve a ejecutar aquí los casos estrictos de aquel módulo.
"""
from datetime import datetime, timezone
from decimal import Decimal

from django.db import connection
from django.test import SimpleTestCase, TestCase
from django.test.utils import CaptureQueriesContext

from reportes import tests_comisiones_bancarias as _base


class CorteBancarioRealParcialTests(TestCase):
    def setUp(self):
        # Composición: ejecuta la fixture ya revisada sin subclasificarla.
        _base.ComisionesLectorBancarioTests.setUp(self)

    def leer(self):
        from reportes.services_fuentes_nativas import leer_corte_contrato
        return leer_corte_contrato(self.linea, self.contrato)

    def _cambiar_monto(self, indice, valor):
        self.movimientos[indice].monto = Decimal(valor)
        self.movimientos[indice].save(update_fields=['monto'])

    def _agregar_movimiento(self, *, descripcion, referencia, monto):
        from syncfy_client.models import MovimientoBancario
        return MovimientoBancario.objects.create(cuenta=self.cuenta,
            id_transaction=f'bank-fixture-extra-{referencia or "x"}', descripcion=descripcion,
            monto=Decimal(monto), tipo='cargo', moneda='MXN',
            fecha_transaccion=datetime(2028, 2, 16, 12, tzinfo=timezone.utc),
            fecha_refresh=datetime(2028, 3, 1, tzinfo=timezone.utc),
            extra_raw={'source': 'manual_csv', 'archivo_hash': 'a' * 64, 'referencia': referencia, 'raw': {}})

    def _crear_linea_nativa(self, *, codigo):
        from reportes.models import AreaPresupuesto, RubroPresupuesto, LineaPresupuestoMensual
        area = AreaPresupuesto.objects.create(codigo=codigo, nombre=codigo)
        rubro = RubroPresupuesto.objects.create(area=area, concepto=f'Comisiones {codigo}', tipo='EGRESO',
            metadata={'presupuesto_nativo': {'naturaleza': 'OPERACION'}})
        return LineaPresupuestoMensual.objects.create(rubro=rubro, periodo=self.linea.periodo,
            version='REVISADO', monto_presupuesto=Decimal('10'),
            metadata={'presupuesto_nativo': {'naturaleza': 'OPERACION'},
                      'fuente_nativa': self.contrato, 'source_rule_ids': []})

    def _render_pvr(self, username):
        from django.contrib.auth import get_user_model
        from django.urls import reverse
        user = get_user_model().objects.create_superuser(username, password='fixture')
        self.client.force_login(user)
        url = reverse('reportes:presupuesto_vs_real')
        return self.client.get(url, {'year': 2028, 'month': 2, 'version': 'REVISADO'})

    def test_banco_mayor_que_fiscal_acredita_grupo_y_separa_diferencia(self):
        self._cambiar_monto(0, '101')  # comisión de sucursal 100 -> 101; CFDI sigue en 100
        monto, ref = self.leer()
        self.assertEqual(monto, Decimal('101'))
        conc = ref['conciliacion_fiscal']
        self.assertEqual(conc['estado'], 'diferencia')
        self.assertEqual(conc['diferencia'], {'base': '1.00', 'iva': '0.00'})
        self.assertTrue(any('Diferencia fiscal' in p for p in ref['pendientes']))

    def test_solo_iva_difiere_base_igual(self):
        self._cambiar_monto(1, '16.03')  # IVA de sucursal 16 -> 16.03
        monto, ref = self.leer()
        self.assertEqual(monto, Decimal('100'))
        self.assertEqual(ref['iva_separado'], '16.03')
        self.assertEqual(ref['conciliacion_fiscal']['diferencia'], {'base': '0.00', 'iva': '0.03'})

    def test_banco_menor_que_fiscal_acredita_identificado_y_marca_parcial(self):
        self._cambiar_monto(0, '90')  # banco documentado por debajo del CFDI
        monto, ref = self.leer()
        self.assertEqual(monto, Decimal('90'))
        self.assertEqual(ref['conciliacion_fiscal']['diferencia']['base'], '-10.00')
        self.assertEqual(ref['cobertura_bancaria'], 'parcial')

    def test_coincidencia_exacta_sigue_marcando_cobertura_parcial(self):
        with CaptureQueriesContext(connection) as queries:
            monto, ref = self.leer()
        self.assertEqual(monto, Decimal('100'))
        self.assertEqual(ref['conciliacion_fiscal']['estado'], 'conciliado')
        self.assertEqual(ref['conciliacion_fiscal']['diferencia'], {'base': '0.00', 'iva': '0.00'})
        self.assertEqual(ref['cobertura_bancaria'], 'parcial')
        self.assertTrue(any('ventana' in p for p in ref['pendientes']))
        # El lector no escribe banco/SAT/gastos.
        self.assertFalse(any(q['sql'].lstrip().split()[0].upper() in {'INSERT', 'UPDATE', 'DELETE'}
                             for q in queries))

    def test_movimiento_desconocido_no_se_absorbe_en_central(self):
        self._agregar_movimiento(descripcion='COMISION SERVICIO DESCONOCIDO', referencia='', monto='50')
        self.contrato['filtros']['grupo'] = 'CENTRAL'
        monto, ref = self.leer()
        self.assertEqual(monto, Decimal('15'))  # ecommerce 5 + paquete 10; no los 50 desconocidos
        self.assertEqual(len(ref['movimientos_sin_asignar']), 1)
        self.assertEqual(Decimal(ref['importe_sin_asignar']['base']), Decimal('50'))

    def test_moneda_ajena_sigue_bloqueando(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        self.movimientos[0].moneda = 'USD'
        self.movimientos[0].save(update_fields=['moneda'])
        with self.assertRaises(CoberturaIncompletaFuente):
            self.leer()

    def test_cfdi_cancelado_sigue_bloqueando(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        self.cfdi.estatus = 'cancelado'
        self.cfdi.save(update_fields=['estatus'])
        with self.assertRaises(CoberturaIncompletaFuente):
            self.leer()

    def test_consumidor_nativo_actualiza_linea_y_preserva_marca_parcial(self):
        from reportes.models import AreaPresupuesto, RubroPresupuesto, LineaPresupuestoMensual
        from reportes.services_presupuesto_nativo import _actualizar_contrato
        self._cambiar_monto(0, '101')
        area = AreaPresupuesto.objects.create(codigo='banco_parcial', nombre='Banco parcial')
        rubro = RubroPresupuesto.objects.create(area=area, concepto='Comisiones parcial', tipo='EGRESO',
            metadata={'presupuesto_nativo': {'naturaleza': 'OPERACION'}})
        linea = LineaPresupuestoMensual.objects.create(rubro=rubro, periodo=self.linea.periodo,
            version='REVISADO', monto_presupuesto=Decimal('10'),
            metadata={'presupuesto_nativo': {'naturaleza': 'OPERACION'},
                      'fuente_nativa': self.contrato, 'source_rule_ids': []})
        resumen = {'actualizadas': 0, 'pendientes': 0}
        _actualizar_contrato(None, linea, [], resumen)
        linea.refresh_from_db()
        self.assertEqual(linea.monto_real, Decimal('101'))
        recibo = linea.metadata['real_nativo']
        self.assertTrue(recibo['pendientes'])
        self.assertIn('conciliacion_fiscal', recibo['referencias'])
        self.assertEqual(resumen['pendientes'], 1)
        self.assertEqual(recibo['referencias']['conciliacion_fiscal']['diferencia']['base'], '1.00')
        # El consumidor real de vista conserva parcial, acumulados y protección de exportación.
        from django.contrib.auth import get_user_model
        from django.urls import reverse
        user = get_user_model().objects.create_superuser('banco_parcial', password='fixture')
        self.client.force_login(user)
        url = reverse('reportes:presupuesto_vs_real')
        parametros = {'year': 2028, 'month': 2, 'version': 'REVISADO'}
        respuesta = self.client.get(url, parametros)
        self.assertEqual(respuesta.status_code, 200)
        self.assertTrue(respuesta.context['parcial_nativo'])
        self.assertContains(respuesta, 'Parcial · subtotal documentado')
        fila = next(r for r in respuesta.context['detalle'] if r['concepto'] == rubro.concepto)
        self.assertEqual(fila['real'], Decimal('101'))
        self.assertTrue(fila['parcial'])
        self.assertIsNone(fila['varianza'])
        self.assertTrue(any(r['anual_parcial'] for r in respuesta.context['matriz']))
        for formato in ('csv', 'xlsx'):
            self.assertEqual(self.client.get(url, {**parametros, 'export': formato}).status_code, 409)

    def test_html_expone_conciliacion_fiscal_con_diferencia(self):
        from reportes.services_presupuesto_nativo import _actualizar_contrato
        self._cambiar_monto(0, '101')
        linea = self._crear_linea_nativa(codigo='banco_concilia')
        _actualizar_contrato(None, linea, [], {'actualizadas': 0, 'pendientes': 0})
        respuesta = self._render_pvr('banco_concilia')
        fila = next(r for r in respuesta.context['detalle'] if r['concepto'] == linea.rubro.concepto)
        conc = fila['conciliacion_fiscal']
        self.assertIsNotNone(conc['rango_observado'])
        self.assertEqual(conc, {
            'estado': 'diferencia',
            'control_bancario': {'base': '116.00', 'iva': '18.40'},
            'control_fiscal': {'base': '115.00', 'iva': '18.40'},
            'diferencia': {'base': '1.00', 'iva': '0.00'},
            'rango_observado': conc['rango_observado'],
        })
        contenido = respuesta.content.decode()
        self.assertIn('Conciliación bancaria y fiscal', contenido)
        self.assertIn('Banco: base $116.00, IVA $18.40', contenido)
        self.assertIn('Fiscal (CFDI): base $115.00, IVA $18.40', contenido)
        self.assertIn('Diferencia banco − CFDI: base $1.00, IVA $0.00', contenido)
        self.assertIn('Estado: diferencia fiscal separada', contenido)
        self.assertIn('Cobertura bancaria parcial. No acredita cierre ni recuperación fiscal.', contenido)
        self.assertIn('Son controles de cuenta: no se suman al subtotal del grupo ni entre partidas.', contenido)

    def test_html_expone_conciliacion_fiscal_conciliada(self):
        from reportes.services_presupuesto_nativo import _actualizar_contrato
        linea = self._crear_linea_nativa(codigo='banco_igual')
        _actualizar_contrato(None, linea, [], {'actualizadas': 0, 'pendientes': 0})
        respuesta = self._render_pvr('banco_igual')
        fila = next(r for r in respuesta.context['detalle'] if r['concepto'] == linea.rubro.concepto)
        self.assertEqual(fila['conciliacion_fiscal']['estado'], 'conciliado')
        self.assertEqual(fila['conciliacion_fiscal']['diferencia'], {'base': '0.00', 'iva': '0.00'})
        self.assertIn('Estado: controles conciliados', respuesta.content.decode())

    def test_conciliacion_fiscal_ausente_para_captura_manual(self):
        from reportes.models import AreaPresupuesto, RubroPresupuesto, LineaPresupuestoMensual
        area = AreaPresupuesto.objects.create(codigo='manual_sin_conciliacion', nombre='Manual')
        rubro = RubroPresupuesto.objects.create(area=area, concepto='Gasto manual', tipo='EGRESO')
        LineaPresupuestoMensual.objects.create(rubro=rubro, periodo=self.linea.periodo,
            version='REVISADO', monto_presupuesto=Decimal('10'), monto_real=Decimal('10'),
            fuente_real='MANUAL:alguien')
        respuesta = self._render_pvr('manual_sin_conciliacion')
        fila = next(r for r in respuesta.context['detalle'] if r['concepto'] == rubro.concepto)
        self.assertIsNone(fila['conciliacion_fiscal'])
        self.assertNotIn('Conciliación bancaria y fiscal', respuesta.content.decode())

    def test_conciliacion_fiscal_ausente_cuando_fuente_sin_datos(self):
        from reportes.services_presupuesto_nativo import _actualizar_contrato
        self.cfdi.delete()
        linea = self._crear_linea_nativa(codigo='banco_sin_datos')
        _actualizar_contrato(None, linea, [], {'actualizadas': 0, 'pendientes': 0})
        linea.refresh_from_db()
        self.assertIsNone(linea.monto_real)
        respuesta = self._render_pvr('banco_sin_datos')
        fila = next(r for r in respuesta.context['detalle'] if r['concepto'] == linea.rubro.concepto)
        self.assertIsNone(fila['conciliacion_fiscal'])
        self.assertNotIn('Conciliación bancaria y fiscal', respuesta.content.decode())

    def test_conciliacion_fiscal_ausente_cuando_recibo_esta_desactualizado(self):
        from reportes.services_presupuesto_nativo import _actualizar_contrato
        linea = self._crear_linea_nativa(codigo='banco_stale')
        _actualizar_contrato(None, linea, [], {'actualizadas': 0, 'pendientes': 0})
        linea.refresh_from_db()
        meta = dict(linea.metadata)
        meta['real_nativo'] = {**meta['real_nativo'], 'contrato_sha256': 'f' * 64}
        linea.metadata = meta
        linea.save(update_fields=['metadata'])
        respuesta = self._render_pvr('banco_stale')
        fila = next(r for r in respuesta.context['detalle'] if r['concepto'] == linea.rubro.concepto)
        self.assertIsNone(fila['real'])
        self.assertIsNone(fila['conciliacion_fiscal'])
        self.assertNotIn('Conciliación bancaria y fiscal', respuesta.content.decode())

    def test_nota_de_rango_observado_se_escapa_automaticamente(self):
        from reportes.services_presupuesto_nativo import _actualizar_contrato
        linea = self._crear_linea_nativa(codigo='banco_escape')
        _actualizar_contrato(None, linea, [], {'actualizadas': 0, 'pendientes': 0})
        linea.refresh_from_db()
        meta = dict(linea.metadata)
        referencias = dict(meta['real_nativo']['referencias'])
        conciliacion = dict(referencias['conciliacion_fiscal'])
        conciliacion['rango_observado'] = {**conciliacion['rango_observado'], 'nota': '<script>alert(1)</script>'}
        referencias['conciliacion_fiscal'] = conciliacion
        meta['real_nativo'] = {**meta['real_nativo'], 'referencias': referencias}
        linea.metadata = meta
        linea.save(update_fields=['metadata'])
        # Unidad de escape HTML: la vigencia se prueba por separado. Sin este
        # aislamiento, la referencia alterada se rechaza antes de llegar al template.
        from unittest.mock import patch
        with patch('reportes.services_presupuesto_nativo.real_nativo_vigente', return_value=True):
            respuesta = self._render_pvr('banco_escape')
        contenido = respuesta.content.decode()
        self.assertNotIn('<script>alert(1)</script>', contenido)
        self.assertIn('&lt;script&gt;alert(1)&lt;/script&gt;', contenido)


class ConciliacionFiscalEsquemaTests(SimpleTestCase):
    def test_metadatos_malformados_no_se_presentan_como_conciliacion(self):
        from reportes.views_presupuesto_real import _conciliacion_fiscal_detalle
        for metadata in ({}, {'real_nativo': []}, {'real_nativo': {'referencias': []}},
                         {'real_nativo': {'referencias': {'conciliacion_fiscal': {'estado': []}}}}):
            with self.subTest(metadata=metadata):
                self.assertIsNone(_conciliacion_fiscal_detalle(metadata))

    def test_importes_fuera_del_esquema_no_se_convierten_en_numeros(self):
        from reportes.views_presupuesto_real import _conciliacion_fiscal_campo
        for valor in ('NaN', 'Infinity', '1E1000000', '0.001', '<b>10</b>', 10):
            with self.subTest(valor=valor):
                self.assertIsNone(_conciliacion_fiscal_campo({'base': valor, 'iva': '0.00'}))


class ParticionSubtotalesEstrictaTests(SimpleTestCase):
    """El wrapper estricto conserva su contrato: una diferencia de un centavo
    entre banco y control fiscal sigue bloqueando el corte."""

    def _fila(self):
        return [dict(id=1, referencia='9425979', monto=Decimal('100'), tipo='cargo', moneda='MXN',
                     descripcion='COMISION APLICACION DE TASAS DE DESCUENTO',
                     archivo_hash='a' * 64, raw_tipo='', raw={})]

    def test_un_centavo_de_diferencia_sigue_fallando(self):
        from reportes.services_comisiones_bancarias_parciales import particionar_subtotales_conciliados
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        with self.assertRaises(CoberturaIncompletaFuente):
            particionar_subtotales_conciliados(self._fila(), afiliaciones_sucursales=['9425979'],
                afiliaciones_ecommerce=['8059713'], control_base=Decimal('100.01'), control_iva=Decimal('0'))

    def test_coincidencia_exacta_concilia_sin_exponer_control_bancario(self):
        from reportes.services_comisiones_bancarias_parciales import particionar_subtotales_conciliados
        corte = particionar_subtotales_conciliados(self._fila(), afiliaciones_sucursales=['9425979'],
            afiliaciones_ecommerce=['8059713'], control_base=Decimal('100'), control_iva=Decimal('0'))
        self.assertEqual(corte['particion']['SUCURSALES']['base'], Decimal('100'))
        self.assertNotIn('control_bancario', corte)  # firma previa intacta
