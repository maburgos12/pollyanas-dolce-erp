from datetime import date, datetime, timezone
from types import SimpleNamespace
from uuid import uuid4
from django.test import TestCase
from django.db import connection
from django.test.utils import CaptureQueriesContext
from copy import deepcopy
from decimal import Decimal
from django.test import SimpleTestCase
from reportes.services_fuentes_nativas import validar_contrato_fuente_erp, ContratoInvalido


class ComisionesBancariasContratoTests(SimpleTestCase):
    def contrato(self):
        return dict(contrato='fuente-erp-v1', lector='COMISIONES_BANCARIAS',
            filtros={'cuenta_id':1,'cuenta_documento':'1111111111111','rfc_empresa':'BBB010101BBB',
                'grupo':'SUCURSALES','afiliaciones_sucursales':['9425979'],
                'afiliaciones_ecommerce':['8059713']},
            evidencia='Identidades documentadas y modelo Excel, fixture', aprobado_por=2)

    def test_contrato_acotado_de_particion_bancaria(self):
        c=self.contrato()
        try:
            normalized=validar_contrato_fuente_erp(c)
        except ContratoInvalido as exc:
            self.fail(f'No existe el lector bancario tipado: {exc}')
        self.assertEqual(normalized,c)

    def test_no_acepta_porcentajes_presupuestarios_como_reales(self):
        c=self.contrato();c['filtros']['porcentaje']=0.5
        with self.assertRaises(ContratoInvalido):validar_contrato_fuente_erp(c)

    def test_grupo_json_malformado_es_error_de_contrato(self):
        c=self.contrato();c['filtros']['grupo']=[]
        with self.assertRaises(ContratoInvalido):validar_contrato_fuente_erp(c)


class ParticionComisionesTests(SimpleTestCase):
    def funcion(self):
        from reportes import services_comisiones_bancarias as fuentes
        funcion=getattr(fuentes, 'particionar_comisiones_bancarias', None)
        self.assertIsNotNone(funcion, 'Falta partición ejecutable; no basta registrar un lector')
        return funcion

    def movimientos(self):
        # Importes de componentes cotejados contra estado/CFDI de octubre;
        # agrupación de prueba, no simulación de registros operativos.
        items=[('9425979','COMISION APLICACION DE TASAS DE DESCUENTO','19850.40'),
               ('9425979','IVA COMISION APLICACION DE TASAS DE DESCUENTO','3175.99'),
               ('8059713','COMISION APLICACION DE TASAS DE DESCUENTO','45.41'),
               ('8059713','IVA COMISION APLICACION DE TASAS DE DESCUENTO','7.26'),
               ('','COMISION PAQUETE CUENTA','375'),('','IVA COMISION PAQUETE CUENTA','60'),
               ('9604449','COMISION PENALIZACION BAJA FACTURACION','260'),
               ('9604449','IVA COMISION PENALIZACION BAJA FACTURACION','41.60'),
               ('','COMISION ALTA DE AFILIACION','350'),('','IVA COMISION ALTA DE AFILIACION','56')]
        return [dict(id=i,referencia=ref,descripcion=desc,monto=Decimal(monto),tipo='cargo',
                     moneda='MXN',archivo_hash='a'*64,raw_tipo='')
                for i,(ref,desc,monto) in enumerate(items,1)]

    def leer(self, rows=None, base='20880.81', iva='3340.85'):
        return self.funcion()(self.movimientos() if rows is None else rows,
            afiliaciones_sucursales=['9425979','9604449'], afiliaciones_ecommerce=['8059713'],
            control_base=Decimal(base), control_iva=Decimal(iva))

    def test_octubre_conserva_total_y_separa_iva_y_ecommerce(self):
        r=self.leer()
        self.assertEqual(r['SUCURSALES']['base'],Decimal('19850.40'))
        self.assertEqual(r['SUCURSALES']['iva'],Decimal('3175.99'))
        self.assertEqual(r['CENTRAL']['base'],Decimal('1030.41'))
        self.assertEqual(r['CENTRAL']['iva'],Decimal('164.86'))
        self.assertEqual(sum(x['base'] for x in r.values()),Decimal('20880.81'))

    def test_representacion_xml_no_se_suma_como_otro_cargo(self):
        rows=self.movimientos();rows.append({**rows[0],'id':99,'raw_tipo':'cfdi_bajio_estado_cuenta',
            'monto':Decimal('23026.39'),'archivo_hash':'b'*64})
        self.assertEqual(self.leer(rows),self.leer())

    def test_bonificacion_resta_base_e_iva_una_vez(self):
        rows=self.movimientos()
        for i,monto,desc in [(90,'2.59','COMISION APLICACION DE TASAS DE DESCUENTO'),
                             (91,'0.41','IVA COMISION APLICACION DE TASAS DE DESCUENTO')]:
            rows.append({**rows[0],'id':i,'monto':Decimal(monto),'tipo':'abono','descripcion':desc})
        r=self.leer(rows,base='20878.22',iva='3340.44')
        self.assertEqual(r['SUCURSALES']['base'],Decimal('19847.81'))
        self.assertEqual(r['SUCURSALES']['iva'],Decimal('3175.58'))

    def test_ausencia_no_es_cero(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        with self.assertRaises(CoberturaIncompletaFuente):self.leer([])

    def test_afiliacion_desconocida_bloquea_particion(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        rows=self.movimientos();rows[0]['referencia']='1111111'
        with self.assertRaises(CoberturaIncompletaFuente):self.leer(rows)

    def test_referencia_csv_sufijo001_no_es_afiliacion(self):
        rows=self.movimientos();rows[0]['referencia']='9425979001'
        self.assertEqual(self.leer(rows),self.leer())

    def test_multiples_representaciones_csv_no_se_eligen_por_importe(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        rows=self.movimientos();rows[0]['archivo_hash']='b'*64
        with self.assertRaises(CoberturaIncompletaFuente):self.leer(rows)

    def test_diferencia_de_un_centavo_no_se_rellena(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        with self.assertRaises(CoberturaIncompletaFuente):self.leer(base='20880.82')

    def test_moneda_ajena_no_se_convierte(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        rows=self.movimientos();rows[0]['moneda']='USD'
        with self.assertRaises(CoberturaIncompletaFuente):self.leer(rows)

    def test_concepto_desconocido_no_se_absorbe_en_central(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        rows=self.movimientos();rows[0]['descripcion']='INTERESES DEL PRESTAMO'
        with self.assertRaises(CoberturaIncompletaFuente):self.leer(rows)

    def test_servicios_de_cuenta_documentados_no_se_confunden_con_tpv(self):
        rows=self.movimientos()
        for i,label,amount in [(101,'COMISION POR ADMINISTRACION DE TARJETA ADICIONAL','425'),
                               (102,'IVA COMISION POR ADMINISTRACION DE TARJETA ADICIONAL','68'),
                               (103,'COMISION EMI.CHEQ - LIB.CHEQUE; (VENTANILLA)','26'),
                               (104,'IVA COMISION EMI.CHEQ - LIB.CHEQUE; (VENTANILLA)','4.16')]:
            rows.append({**rows[0],'id':i,'referencia':'','descripcion':label,'monto':Decimal(amount)})
        r=self.leer(rows,base='21331.81',iva='3413.01')
        self.assertEqual(r['CENTRAL']['base'],Decimal('1481.41'))

    def test_variantes_documentales_optblue_amex_siguen_su_afiliacion_fisica(self):
        rows=self.movimientos()
        rows[0]['descripcion']='COMISION APLICACION TASAS DE DESCUENTO CR; VTAS. AL DETALLE OPTBLUE AMEX'
        rows[1]['descripcion']='IVA COMISION APLICACION TASAS DESCUENTO CR; VTAS AL DETALLE OPTBLUE AMEX'
        self.assertEqual(self.leer(rows),self.leer())


class ComisionesParticionIntegracionTests(SimpleTestCase):
    def test_no_puede_repetirse_grupo_bancario_en_dos_partidas(self):
        from django.core.exceptions import ValidationError
        from reportes.services_presupuesto_nativo import _validar_particion_contratos
        c=ComisionesBancariasContratoTests().contrato()
        with self.assertRaises(ValidationError):_validar_particion_contratos({1:c,2:c})

    def test_central_y_sucursales_deben_conservar_misma_particion(self):
        from reportes.services_presupuesto_nativo import _validar_particion_contratos
        c=ComisionesBancariasContratoTests().contrato();otro=deepcopy(c);otro['filtros']['grupo']='CENTRAL'
        try:_validar_particion_contratos({1:c,2:otro})
        except Exception as exc:self.fail(f'No conserva partición complementaria: {exc}')

    def test_identidades_distintas_no_pueden_compartir_la_misma_cuenta(self):
        from django.core.exceptions import ValidationError
        from reportes.services_presupuesto_nativo import _validar_particion_contratos
        c=ComisionesBancariasContratoTests().contrato();otro=deepcopy(c);otro['filtros']['grupo']='CENTRAL'
        otro['filtros']['afiliaciones_sucursales']=['1111111']
        with self.assertRaises(ValidationError):_validar_particion_contratos({1:c,2:otro})


class ComisionesLectorBancarioTests(TestCase):
    def setUp(self):
        from syncfy_client.models import CuentaBancaria, MovimientoBancario
        from conciliacion.models import CuentaBancariaPropia, CuentaContableConciliacion, ImportacionBancaria
        from sat_client.models import CfdiDescargado
        self.cuenta=CuentaBancaria.objects.create(banco='banbajio',nombre_display='Cuenta sintética',
            id_site_syncfy='fixture',numero_cuenta='1111111111111',origen='manual')
        contable=CuentaContableConciliacion.objects.create(codigo='BANK-FIXTURE',nombre='Sintética',
            tipo='activo',naturaleza='deudora')
        self.propia=CuentaBancariaPropia.objects.create(cuenta_bancaria=self.cuenta,alias='Sintética',
            empresa_rfc='BBB010101BBB',clabe='030000000000000000',cuenta_contable=contable,moneda='MXN')
        self.contrato=ComisionesBancariasContratoTests().contrato()
        self.contrato['filtros'].update(cuenta_id=self.cuenta.pk,cuenta_documento='1111111111111',rfc_empresa='BBB010101BBB')
        self.linea=SimpleNamespace(periodo=date(2028,2,1))
        self.movimientos=[]
        for i,(ref,desc,amount) in enumerate([
            ('9425979','COMISION APLICACION DE TASAS DE DESCUENTO','100'),
            ('9425979','IVA COMISION APLICACION DE TASAS DE DESCUENTO','16'),
            ('8059713','COMISION APLICACION DE TASAS DE DESCUENTO','5'),
            ('8059713','IVA COMISION APLICACION DE TASAS DE DESCUENTO','0.80'),
            ('','COMISION PAQUETE CUENTA','10'),('','IVA COMISION PAQUETE CUENTA','1.60')]):
            self.movimientos.append(MovimientoBancario.objects.create(cuenta=self.cuenta,
                id_transaction=f'bank-fixture-{i}',descripcion=desc,monto=Decimal(amount),tipo='cargo',
                moneda='MXN',fecha_transaccion=datetime(2028,2,15,12,tzinfo=timezone.utc),
                fecha_refresh=datetime(2028,3,1,tzinfo=timezone.utc),
                extra_raw={'source':'manual_csv','archivo_hash':'a'*64,'referencia':ref,'raw':{}}))
        ImportacionBancaria.objects.create(cuenta=self.cuenta,fuente='manual_csv',estado='importada',
            archivo_nombre='fixture.csv',archivo_hash='a'*64,total_filas=6,movimientos_nuevos=6)
        uid=str(uuid4()).upper()
        conceptos=''.join(f'<c:Concepto NoIdentificacion="012028021500{j}" Descripcion="{desc}, de la cuenta 1111111111111" Importe="{base}"><c:Impuestos><c:Traslados><c:Traslado Impuesto="002" Importe="{tax}"/></c:Traslados></c:Impuestos></c:Concepto>'
            for j,desc,base,tax in [(1,'COMISION APLICACION DE TASAS DE DESCUENTO','100','16'),
                (2,'COMISION APLICACION DE TASAS DE DESCUENTO','5','0.80'),(3,'COMISION PAQUETE CUENTA','10','1.60')])
        xml=f'<c:Comprobante xmlns:c="http://www.sat.gob.mx/cfd/4" Version="4.0" Moneda="MXN" TipoDeComprobante="I" SubTotal="115" Total="133.40"><c:Emisor Rfc="BBA940707IE1"/><c:Receptor Rfc="BBB010101BBB"/><c:Conceptos>{conceptos}</c:Conceptos><c:Impuestos TotalImpuestosTrasladados="18.40"><c:Traslados><c:Traslado Impuesto="002" Importe="18.40"/></c:Traslados></c:Impuestos><c:Complemento><t:TimbreFiscalDigital xmlns:t="http://www.sat.gob.mx/TimbreFiscalDigital" UUID="{uid}"/></c:Complemento></c:Comprobante>'
        self.cfdi=CfdiDescargado.objects.create(uuid=uid,rfc_emisor='BBA940707IE1',rfc_receptor='BBB010101BBB',
            subtotal=115,total=Decimal('133.40'),moneda='MXN',tipo_comprobante='I',tipo_cfdi='recibido',
            fecha_emision=datetime(2028,3,5,tzinfo=timezone.utc),xml_raw=xml)

    def leer(self):
        from reportes.services_fuentes_nativas import leer_corte_contrato
        return leer_corte_contrato(self.linea,self.contrato)

    def agregar_cfdi_credito(self, descripciones):
        from sat_client.models import CfdiDescargado
        uid = str(uuid4()).upper()
        total = Decimal('29.74') * len(descripciones)
        conceptos = ''.join(f'<c:Concepto Descripcion="{d}" Importe="29.74"/>' for d in descripciones)
        xml = (f'<c:Comprobante xmlns:c="http://www.sat.gob.mx/cfd/4" Version="4.0" Moneda="MXN" '
               f'TipoDeComprobante="I" SubTotal="{total}" Total="{total}">'
               '<c:Emisor Rfc="BBA940707IE1"/><c:Receptor Rfc="BBB010101BBB"/>'
               f'<c:Conceptos>{conceptos}</c:Conceptos><c:Complemento>'
               f'<t:TimbreFiscalDigital xmlns:t="http://www.sat.gob.mx/TimbreFiscalDigital" UUID="{uid}"/>'
               '</c:Complemento></c:Comprobante>')
        return CfdiDescargado.objects.create(uuid=uid, rfc_emisor='BBA940707IE1',
            rfc_receptor='BBB010101BBB', subtotal=total, total=total, moneda='MXN',
            tipo_comprobante='I', tipo_cfdi='recibido',
            fecha_emision=datetime(2028,3,5,tzinfo=timezone.utc), xml_raw=xml)

    def test_intereses_de_credito_documentados_no_bloquean_comisiones(self):
        self.agregar_cfdi_credito(['Total Intereses de la linea de credito 0000000001'])
        self.agregar_cfdi_credito(['Intereses Devengados de la linea de credito 0000000001'])
        self.assertEqual(self.leer()[0], Decimal('100'))

    def test_factura_mixta_no_se_excluye_como_intereses(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        self.agregar_cfdi_credito(['Total Intereses de la linea de credito 0000000001',
                                  'COMISION DE CREDITO'])
        with self.assertRaises(CoberturaIncompletaFuente):
            self.leer()

    def test_intereses_no_omiten_incoherencia_sat(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        cfdi = self.agregar_cfdi_credito(['Total Intereses de la linea de credito 0000000001'])
        cfdi.xml_raw = cfdi.xml_raw.replace(cfdi.uuid, str(uuid4()).upper())
        cfdi.save(update_fields=['xml_raw'])
        with self.assertRaises(CoberturaIncompletaFuente):
            self.leer()

    def test_fuente_real_conciliada_sin_modificar_banco_ni_sat(self):
        with CaptureQueriesContext(connection) as queries:
            try: monto,ref=self.leer()
            except KeyError as exc:self.fail(f'Falta lector ejecutable: {exc}')
        self.assertEqual(monto,Decimal('100'))
        self.assertEqual(ref['control_base'],'115.00')
        self.assertEqual(ref['iva_separado'],'16.00')
        self.assertFalse(any(q['sql'].lstrip().split()[0].upper() in {'INSERT','UPDATE','DELETE'} for q in queries))
        self.contrato['filtros']['grupo']='CENTRAL'
        self.assertEqual(self.leer()[0],Decimal('15'))

    def test_sin_comprobante_del_mes_no_infiere_cero(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        self.cfdi.delete()
        with self.assertRaises(CoberturaIncompletaFuente):self.leer()

    def test_rfc_de_cuenta_distinto_bloquea(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        self.propia.empresa_rfc='CCC010101CCC';self.propia.save(update_fields=['empresa_rfc'])
        with self.assertRaises(CoberturaIncompletaFuente):self.leer()

    def test_cfdi_cancelado_no_es_control_de_gasto_vigente(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        self.cfdi.estatus='cancelado';self.cfdi.save(update_fields=['estatus'])
        with self.assertRaises(CoberturaIncompletaFuente):self.leer()

    def test_no_se_usa_fecha_de_emision_si_no_hay_fecha_de_operacion(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        self.cfdi.xml_raw=self.cfdi.xml_raw.replace('0120280215001','sin-fecha')
        self.cfdi.save(update_fields=['xml_raw'])
        with self.assertRaises(CoberturaIncompletaFuente):self.leer()

    def test_xml_y_registro_sat_deben_conservar_uuid(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        self.cfdi.xml_raw=self.cfdi.xml_raw.replace(self.cfdi.uuid,str(uuid4()).upper())
        self.cfdi.save(update_fields=['xml_raw'])
        with self.assertRaises(CoberturaIncompletaFuente):self.leer()


    def test_central_bajio_no_se_presenta_como_cobertura_de_todos_los_proveedores(self):
        self.contrato['filtros']['grupo']='CENTRAL'
        monto,ref=self.leer()
        self.assertEqual(monto,Decimal('15'))
        self.assertTrue(ref.get('pendientes'), 'Faltan BBVA y otros servicios; subtotal no es cierre de1839')

    def test_version_xml_distinta_no_se_acepta_por_namespace(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        self.cfdi.xml_raw=self.cfdi.xml_raw.replace('Version="4.0"','Version="9.0"')
        self.cfdi.save(update_fields=['xml_raw'])
        with self.assertRaises(CoberturaIncompletaFuente):self.leer()

    def test_concepto_con_descuento_no_se_omite_en_control(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        self.cfdi.xml_raw=self.cfdi.xml_raw.replace('Importe="100"','Importe="100" Descuento="1"',1)
        self.cfdi.save(update_fields=['xml_raw'])
        with self.assertRaises(CoberturaIncompletaFuente):self.leer()

    def test_mes_no_inicia_en_dia_uno_no_se_normaliza_silenciosamente(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        self.linea.periodo=date(2028,2,15)
        with self.assertRaisesRegex(CoberturaIncompletaFuente,'primer día'):self.leer()

    def test_procedencia_malformada_se_reporta_como_pendiente(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        self.movimientos[0].extra_raw=['no','es','objeto'];self.movimientos[0].save(update_fields=['extra_raw'])
        with self.assertRaises(CoberturaIncompletaFuente):self.leer()

    def test_raw_malformado_no_rompe_el_consumidor(self):
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        self.movimientos[0].extra_raw={'raw':['invalido']};self.movimientos[0].save(update_fields=['extra_raw'])
        with self.assertRaises(CoberturaIncompletaFuente):self.leer()


class ComisionesEstadoConexionesTests(TestCase):
    def test_contrato_bancario_se_muestra_sin_inventar_real_del_mes(self):
        from reportes.models import AreaPresupuesto, RubroPresupuesto, LineaPresupuestoMensual
        from reportes.services_fuentes_nativas import estado_conexiones
        area = AreaPresupuesto.objects.create(codigo='banco_fixture', nombre='Banco fixture')
        rubro = RubroPresupuesto.objects.create(area=area, concepto='Comisiones fixture', tipo='EGRESO')
        LineaPresupuestoMensual.objects.create(rubro=rubro, periodo=date(2027, 1, 1), version='REVISADO',
            monto_presupuesto=Decimal('10'), metadata={
                'presupuesto_nativo': {'naturaleza': 'OPERACION'},
                'fuente_nativa': ComisionesBancariasContratoTests().contrato()})
        estado = estado_conexiones(date(2027, 1, 1), 'REVISADO')
        self.assertEqual(estado['conectadas'], 1)
        self.assertEqual(estado['documentadas'], 0)
        self.assertEqual(estado['filas'][0]['fuente'], 'Comisiones bancarias documentadas')
        self.assertEqual(estado['filas'][0]['estado'], 'Fuente conectada · falta real del mes')
