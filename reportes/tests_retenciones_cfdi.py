from copy import deepcopy
from datetime import date, datetime, timezone
from decimal import Decimal
from uuid import uuid4

from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError
from django.db import connection
from django.test import TestCase
from django.test.utils import CaptureQueriesContext

from core.models import Sucursal
from sat_client.models import CfdiDescargado
from reportes.models import (
    AreaPresupuesto, CategoriaGasto, CentroCosto, GastoOperativoMensual,
    LineaPresupuestoMensual, ObligacionGasto, RubroPresupuesto,
)
from reportes.services_fuentes_nativas import (
    CoberturaIncompletaFuente, ContratoInvalido, leer_corte_contrato,
    validar_contrato_fuente_erp, estado_conexiones,
)
from reportes.services_presupuesto_nativo import (
    _validar_particion_contratos, planificar_fuentes, actualizar_reales_nativos, real_nativo_vigente,
)


class RetencionesCfdiTests(TestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_superuser('retenciones', password='fixture')
        self.periodo = date(2028, 2, 1)
        self.area = AreaPresupuesto.objects.create(codigo='retenciones', nombre='Sintética')
        self.origen = RubroPresupuesto.objects.create(area=self.area, concepto='Honorario primario')
        self.neto = RubroPresupuesto.objects.create(area=self.area, concepto='Neto',
            metadata={'naturaleza_financiera': 'OPERACION'})
        self.destino = RubroPresupuesto.objects.create(area=self.area, concepto='Retenciones',
            metadata={'naturaleza_financiera': 'OPERACION'})
        self.contrato = dict(contrato='fuente-erp-v1', lector='CFDI_RETENCIONES_RUBROS',
            filtros={'rubro_ids': [self.origen.pk], 'rubro_neto_id': self.neto.pk,
                     'rfc_empresa': 'BBB010101BBB'},
            evidencia='Componente fiscal global del neto sintético', aprobado_por=self.user.pk)
        self.contrato_neto = {**self.contrato, 'lector': 'OBLIGACIONES_RUBROS',
                              'filtros': {'rubro_ids': [self.origen.pk]}}
        for mes in range(1, 13):
            LineaPresupuestoMensual.objects.create(rubro=self.neto, periodo=date(2028, mes, 1),
                version='REVISADO', monto_presupuesto=900,
                metadata={'fuente_nativa': self.contrato_neto})
            LineaPresupuestoMensual.objects.create(rubro=self.destino, periodo=date(2028, mes, 1),
                version='REVISADO', monto_presupuesto=100)
        self.linea = LineaPresupuestoMensual.objects.get(rubro=self.destino, periodo=self.periodo)
        sucursal = Sucursal.objects.create(codigo='RT', nombre='Sintética')
        self.centro = CentroCosto.objects.create(codigo='RT', nombre='Sintético',
            tipo='SUCURSAL_VENTA', sucursal=sucursal)
        self.categoria = CategoriaGasto.objects.create(codigo='RT', nombre='Honorario', capa_objetivo='SUCURSAL')
        self.cfdi = self.crear_cfdi()
        self.obligacion = self.crear_obligacion(self.cfdi)

    def crear_cfdi(self):
        uid = str(uuid4()).upper()
        xml = f'''<c:Comprobante xmlns:c="http://www.sat.gob.mx/cfd/4" Version="4.0"
            TipoDeComprobante="I" Moneda="MXN" SubTotal="1000" Total="900">
            <c:Emisor Rfc="AAA010101AAA"/><c:Receptor Rfc="BBB010101BBB"/>
            <c:Impuestos TotalImpuestosRetenidos="100"><c:Retenciones>
            <c:Retencion Impuesto="001" Importe="100"/></c:Retenciones></c:Impuestos>
            <c:Complemento><t:TimbreFiscalDigital xmlns:t="http://www.sat.gob.mx/TimbreFiscalDigital"
            UUID="{uid}"/></c:Complemento></c:Comprobante>'''
        return CfdiDescargado.objects.create(uuid=uid, rfc_emisor='AAA010101AAA',
            rfc_receptor='BBB010101BBB', subtotal=1000, total=900, moneda='MXN',
            tipo_comprobante='I', tipo_cfdi='recibido', estatus='vigente', xml_raw=xml,
            fecha_emision=datetime(2028, 3, 5, tzinfo=timezone.utc))

    def crear_obligacion(self, cfdi):
        gasto = GastoOperativoMensual.objects.create(periodo=self.periodo,
            centro_costo=self.centro, categoria_gasto=self.categoria, monto=900, cfdi_soporte=cfdi)
        return ObligacionGasto.objects.create(origen='VARIABLE', area=self.area, rubro=self.origen,
            centro_costo=self.centro, categoria_gasto=self.categoria, concepto='Sintético',
            periodo=self.periodo, fecha_gasto=self.periodo, fecha_vencimiento=self.periodo,
            monto_reconocido=900, gasto_operativo=gasto)

    def leer(self):
        return leer_corte_contrato(self.linea, self.contrato)

    def test_mes_economico_y_conservacion_sin_dml(self):
        with CaptureQueriesContext(connection) as queries:
            importe, referencias = self.leer()
        self.assertEqual(importe, Decimal('100'))
        componente = referencias['componentes'][0]
        self.assertEqual(componente['periodo'], '2028-02-01')
        self.assertEqual(Decimal(componente['neto']) + importe, Decimal(componente['bruto_documentado']))
        self.assertEqual(Decimal(componente['bruto_documentado']), Decimal('1000'))
        self.assertEqual(componente['retenciones_por_impuesto'], {'001': '100'})
        self.assertFalse(any(q['sql'].lstrip().split()[0].upper() in {'INSERT', 'UPDATE', 'DELETE'} for q in queries))
        self.linea.refresh_from_db()
        self.assertIsNone(self.linea.monto_real)

    def test_retencion_global_no_se_duplica_con_conceptos(self):
        conceptos = '''<c:Conceptos><c:Concepto><c:Impuestos><c:Retenciones>
            <c:Retencion Impuesto="001" Importe="100"/>
            </c:Retenciones></c:Impuestos></c:Concepto></c:Conceptos>'''
        self.cfdi.xml_raw = self.cfdi.xml_raw.replace('<c:Impuestos Total', conceptos + '<c:Impuestos Total', 1)
        self.cfdi.save(update_fields=['xml_raw'])
        self.assertEqual(self.leer()[0], Decimal('100'))

    def test_sin_comprobante_no_es_cero(self):
        self.cfdi.xml_raw = ''
        self.cfdi.save(update_fields=['xml_raw'])
        with self.assertRaises(CoberturaIncompletaFuente):
            self.leer()

    def test_cambios_fiscales_no_aceptan_un_real(self):
        for campo, valor in [('estatus', 'cancelado'), ('rfc_receptor', 'CCC010101CCC'),
                             ('uuid', str(uuid4())), ('moneda', 'USD'), ('tipo_comprobante', 'P')]:
            original = getattr(self.cfdi, campo)
            setattr(self.cfdi, campo, valor)
            self.cfdi.save(update_fields=[campo])
            with self.subTest(campo=campo), self.assertRaises(CoberturaIncompletaFuente):
                self.leer()
            setattr(self.cfdi, campo, original)
            self.cfdi.save(update_fields=[campo])

    def test_reconocimiento_bruto_no_duplica_retencion(self):
        self.obligacion.monto_reconocido = 1000
        self.obligacion.save(update_fields=['monto_reconocido'])
        with self.assertRaises(CoberturaIncompletaFuente):
            self.leer()

    def test_uuid_compartido_incluso_otro_mes_requiere_reparto(self):
        segunda = self.crear_obligacion(self.cfdi)
        segunda.periodo = date(2028, 3, 1)
        segunda.save(update_fields=['periodo'])
        with self.assertRaises(CoberturaIncompletaFuente):
            self.leer()

    def test_cobertura_multimensual_no_se_infiere(self):
        gasto = self.obligacion.gasto_operativo
        gasto.cobertura_mes_inicio = self.periodo
        gasto.cobertura_mes_fin = date(2028, 3, 1)
        gasto.save(update_fields=['cobertura_mes_inicio', 'cobertura_mes_fin'])
        with self.assertRaises(CoberturaIncompletaFuente):
            self.leer()

    def test_neto_cambiado_y_captura_manual_conservada(self):
        neto = LineaPresupuestoMensual.objects.get(rubro=self.neto, periodo=self.periodo)
        neto.monto_real, neto.fuente_real = Decimal('800'), 'MANUAL:fixture'
        neto.save(update_fields=['monto_real', 'fuente_real'])
        with self.assertRaises(CoberturaIncompletaFuente):
            self.leer()
        neto.refresh_from_db()
        self.assertEqual(neto.monto_real, Decimal('800'))
        neto.metadata = {'fuente_nativa': {**self.contrato_neto, 'lector': 'LINEAS_REALES',
                                         'filtros': {'rubro_ids': [self.origen.pk], 'version': 'ORIGINAL'}}}
        neto.save(update_fields=['metadata'])
        with self.assertRaises(CoberturaIncompletaFuente):
            self.leer()

    def test_particion_solo_permite_complemento_del_neto_declarado(self):
        contratos = {self.neto.pk: self.contrato_neto, self.destino.pk: self.contrato}
        _validar_particion_contratos(contratos)
        _validar_particion_contratos(dict(reversed(list(contratos.items()))))
        duplicado = deepcopy(self.contrato)
        with self.assertRaises(ValidationError):
            _validar_particion_contratos({**contratos, 999999: duplicado})
        otro_neto = deepcopy(self.contrato)
        otro_neto['filtros']['rubro_neto_id'] = 999998
        with self.assertRaises(ValidationError):
            _validar_particion_contratos({self.neto.pk: self.contrato_neto, self.destino.pk: otro_neto})

    def test_plan_de_enlace_conserva_importes(self):
        plan = planificar_fuentes(ejercicio=2028, version='REVISADO', enlaces=[{
            'rubro_id': self.destino.pk, 'fuente_nativa': self.contrato, 'evidencia': 'Componente sintético revisado'}])
        self.assertEqual(len(plan['lineas_afectadas']), 12)
        self.assertFalse(LineaPresupuestoMensual.objects.filter(rubro=self.destino, monto_real__isnull=False).exists())

    def test_filtros_cerrados_y_tipos_exactos(self):
        for clave, valor in [('rubro_neto_id', True), ('rubro_ids', [True]), ('rfc_empresa', 'BBB'), ('extra', 'x')]:
            contrato = deepcopy(self.contrato)
            contrato['filtros'][clave] = valor
            with self.subTest(clave=clave), self.assertRaises(ContratoInvalido):
                validar_contrato_fuente_erp(contrato)

    def test_iva_y_descuento_se_conservan_separados_del_neto(self):
        self.cfdi.xml_raw = self.cfdi.xml_raw.replace('SubTotal="1000" Total="900"',
            'SubTotal="1000" Descuento="100" Total="944"').replace(
            '<c:Impuestos TotalImpuestosRetenidos="100">',
            '<c:Impuestos TotalImpuestosRetenidos="100" TotalImpuestosTrasladados="144">').replace(
            '</c:Retenciones></c:Impuestos>',
            '</c:Retenciones><c:Traslados><c:Traslado Impuesto="002" Importe="144"/></c:Traslados></c:Impuestos>')
        self.cfdi.descuento, self.cfdi.total = Decimal('100'), Decimal('944')
        self.cfdi.save(update_fields=['xml_raw', 'descuento', 'total'])
        gasto = self.obligacion.gasto_operativo
        gasto.monto = Decimal('944')
        gasto.save(update_fields=['monto'])
        self.obligacion.monto_reconocido = Decimal('944')
        self.obligacion.save(update_fields=['monto_reconocido'])
        importe, referencias = self.leer()
        componente = referencias['componentes'][0]
        self.assertEqual(importe, Decimal('100'))
        self.assertEqual(Decimal(componente['subtotal']) - Decimal(componente['descuento'])
            + Decimal(componente['trasladados']), Decimal(componente['neto']) + importe)
        self.assertEqual(componente['trasladados'], '144')
        self.assertEqual(componente['bruto_documentado'], '1044')

    def test_editor_muestra_fuente_sin_consolidar(self):
        self.linea.metadata = {'fuente_nativa': self.contrato}
        self.linea.save(update_fields=['metadata'])
        with CaptureQueriesContext(connection) as queries:
            estado = estado_conexiones(self.periodo, 'REVISADO')
        self.assertIn('Retenciones documentadas del honorario neto', str(estado))
        self.assertFalse(any(q['sql'].lstrip().split()[0].upper()
            in {'INSERT', 'UPDATE', 'DELETE'} for q in queries))
        self.linea.refresh_from_db()
        self.assertIsNone(self.linea.monto_real)

    def test_actualizacion_vigencia_y_proteccion_manual_del_editor(self):
        self.linea.metadata = {'fuente_nativa': self.contrato}
        self.linea.save(update_fields=['metadata'])
        actualizar_reales_nativos(self.user, periodo=self.periodo, version='REVISADO')
        self.linea.refresh_from_db()
        self.assertEqual(self.linea.monto_real, Decimal('100'))
        self.assertTrue(real_nativo_vigente(self.linea, {}))
        self.cfdi.estatus = 'cancelado'
        self.cfdi.save(update_fields=['estatus'])
        self.assertFalse(real_nativo_vigente(self.linea, {}))
        self.linea.monto_real, self.linea.fuente_real = Decimal('55'), 'MANUAL:fixture'
        self.linea.save(update_fields=['monto_real', 'fuente_real'])
        resumen = actualizar_reales_nativos(self.user, periodo=self.periodo, version='REVISADO')
        self.linea.refresh_from_db()
        self.assertEqual(resumen['protegidas'], 1)
        self.assertEqual(self.linea.monto_real, Decimal('55'))
        self.assertEqual(self.linea.fuente_real, 'MANUAL:fixture')

    def test_xml_ambiguo_o_inconsistente_permanece_pendiente(self):
        original = self.cfdi.xml_raw
        casos = [
            '<!DOCTYPE c:Comprobante [<!ENTITY x "100">]>' + original,
            original.replace('Importe="100"', 'Importe="NaN"'),
            original.replace('Impuesto="001"', 'Impuesto="ISR"'),
            original.replace('TotalImpuestosRetenidos="100"', 'TotalImpuestosRetenidos="101"'),
            original.replace('Total="900"', 'Total="901"'),
            original.replace('</c:Impuestos>', '</c:Impuestos><c:Impuestos/>'),
        ]
        for indice, xml in enumerate(casos):
            self.cfdi.xml_raw = xml
            self.cfdi.save(update_fields=['xml_raw'])
            with self.subTest(caso=indice), self.assertRaises(CoberturaIncompletaFuente):
                self.leer()

    def test_no_publica_cobertura_completa_si_falta_un_rubro(self):
        origen_sin_documentos = RubroPresupuesto.objects.create(area=self.area, concepto='Otro honorario')
        self.contrato['filtros']['rubro_ids'].append(origen_sin_documentos.pk)
        neto = LineaPresupuestoMensual.objects.get(rubro=self.neto, periodo=self.periodo)
        neto.metadata = {'fuente_nativa': {**self.contrato_neto,
            'filtros': {'rubro_ids': list(self.contrato['filtros']['rubro_ids'])}}}
        neto.save(update_fields=['metadata'])
        with self.assertRaises(CoberturaIncompletaFuente):
            self.leer()
