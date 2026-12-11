"""Regresiones de custodia, identidad fiscal y consumidor documental sin posting."""
from copy import deepcopy
from datetime import date
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import stat
import tempfile
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

from django.contrib.auth import get_user_model
from django.core.exceptions import PermissionDenied, ValidationError
from django.test import SimpleTestCase, TestCase, override_settings

from reportes.services_comisiones_documentales import (
    ControlComisionesDocumentalesError as ControlError,
    guardar_control_documental, _root_controles_comisiones,
    _abrir_directorio_custodia, _leer_relativo_seguro,
)
from reportes.services_comisiones_documentales_filas import normalizar_filas_documentales
from reportes.services_fuentes_nativas import (
    CoberturaIncompletaFuente, ContratoInvalido, leer_corte_contrato,
    validar_contrato_fuente_erp,
)
from reportes.services_presupuesto_nativo import _validar_particion_contratos


class FilasDocumentalesTests(SimpleTestCase):
    def fila(self, **cambios):
        return dict(day=29, page=1, tipo='comision', importe='-2.59',
                    concepto='9425979 COMISION APLICACION DE TASAS DE DESCUENTO',
                    afiliacion='9425979', **cambios)

    def normalizar(self, filas):
        return normalizar_filas_documentales(filas, date(2028, 2, 1), 'a'*64)

    def test_bonificacion_y_deposito_validado_sin_mutar(self):
        filas=[self.fila(), {**self.fila(), 'tipo':'deposito', 'importe':'15.00'}]
        copia=deepcopy(filas);r=self.normalizar(filas)
        self.assertEqual(filas,copia);self.assertEqual(len(r),1)
        self.assertEqual(r[0]['monto'],Decimal('2.59'));self.assertEqual(r[0]['tipo'],'abono')
        self.assertTrue(r[0]['descripcion'].startswith('COMISION'))
        self.assertEqual(r[0]['referencia'],'9425979')

    def test_rechaza_campos_invalidos_incluso_en_depositos(self):
        malos={'day':[True,0,30], 'page':[False,0,1001], 'tipo':[[],{},'interes'],
               'importe':['0','NaN','Infinity','1.001','1e2',1.0,True],
               'concepto':['','   ',None], 'afiliacion':['１２３４５６７','123456',False]}
        for campo, valores in malos.items():
            for valor in valores:
                with self.subTest(campo=campo,valor=valor),self.assertRaises(ValueError):
                    self.normalizar([{**self.fila(),campo:valor}])
        with self.assertRaises(ValueError):
            self.normalizar([self.fila(),{**self.fila(),'tipo':'deposito','importe':'0'}])
        with self.assertRaises(ValueError):self.normalizar([{**self.fila(),'tipo':'deposito'}])

    def test_prefijo_solo_si_es_exacto(self):
        r=self.normalizar([{**self.fila(),'concepto':'9425979001 COMISION PAQUETE'}])
        self.assertEqual(r[0]['descripcion'],'9425979001 COMISION PAQUETE')


class CustodiaDirectorioTests(SimpleTestCase):
    def test_no_cambia_permisos_ancestros_y_rechaza_symlink_fifo(self):
        with tempfile.TemporaryDirectory() as tmp:
            base=Path(tmp).resolve();base.chmod(0o755)
            root=base/'controles_financieros'/'comisiones'
            fd=_abrir_directorio_custodia(str(root),crear=True)
            try:
                self.assertEqual(stat.S_IMODE(base.stat().st_mode),0o755)
                self.assertEqual(stat.S_IMODE(root.stat().st_mode),0o700)
                os.mkfifo(root/'fifo',0o600)
                with self.assertRaises(ControlError):_leer_relativo_seguro(fd,'fifo',100)
                (root/'link').symlink_to(base/'outside')
                with self.assertRaises(OSError):_leer_relativo_seguro(fd,'link',100)
            finally:os.close(fd)
            (base/'alias').symlink_to(base/'controles_financieros',target_is_directory=True)
            with self.assertRaises(ControlError):
                _abrir_directorio_custodia(str(base/'alias'/'comisiones'),crear=True)


class ComisionesDocumentalesTests(TestCase):
    def setUp(self):
        # Reutiliza la factura sintética del lector existente; retira sus
        # movimientos/importación para demostrar que esta fuente no los crea.
        from reportes.tests_comisiones_bancarias import ComisionesLectorBancarioTests
        from syncfy_client.models import MovimientoBancario
        from conciliacion.models import ImportacionBancaria
        ComisionesLectorBancarioTests.setUp(self)
        MovimientoBancario.objects.all().delete();ImportacionBancaria.objects.all().delete()
        self.user=get_user_model().objects.create_superuser(username='doc-review',password='synthetic')
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.base=Path(self.temp.name).resolve()
        self.override=override_settings(BASE_DIR=self.base);self.override.enable();self.addCleanup(self.override.disable)
        self.nas=self.base/'nas';self.nas.mkdir()
        self.naspatch=patch('conciliacion.services.creditos_documentados.NAS_CONTABILIDAD_ROOT',str(self.nas))
        self.naspatch.start();self.addCleanup(self.naspatch.stop)
        pdf=b'%PDF-1.4\nsynthetic statement fixture\n';(self.nas/'estado.pdf').write_bytes(pdf)
        filas=[]
        for ref,desc,amount in [('9425979','COMISION APLICACION DE TASAS DE DESCUENTO','100'),
            ('9425979','IVA COMISION APLICACION DE TASAS DE DESCUENTO','16'),
            ('8059713','COMISION APLICACION DE TASAS DE DESCUENTO','5'),
            ('8059713','IVA COMISION APLICACION DE TASAS DE DESCUENTO','0.80'),
            (None,'COMISION PAQUETE CUENTA','10'),(None,'IVA COMISION PAQUETE CUENTA','1.60')]:
            filas.append(dict(day=15,page=1,tipo='iva' if desc.startswith('IVA') else 'comision',
                importe=amount,concepto=(ref+' ' if ref else '')+desc,afiliacion=ref))
        self.payload=dict(contrato='control-comisiones-documentales-v1',periodo='2028-02-01',
            cuenta_id=self.cuenta.pk,rfc_empresa='BBB010101BBB',cuenta_documento='1111111111111',
            revisado_por=self.user.pk,estado_cuenta=dict(ruta_relativa='estado.pdf',sha256=hashlib.sha256(pdf).hexdigest(),tamano=len(pdf)),
            movimientos=filas,cfdi_control_ids=[self.cfdi.pk],gastos_control_ids=[],extras_central_gasto_ids=[])
        self.contrato['lector']='COMISIONES_DOCUMENTALES';self.contrato['aprobado_por']=self.user.pk

    def guardar(self,payload=None):
        ref=guardar_control_documental(self.user,payload or self.payload)
        self.contrato['filtros']['controles_documentales']={'2028-02-01':ref}
        return ref

    def leer(self,grupo='SUCURSALES'):
        c=deepcopy(self.contrato);c['filtros']['grupo']=grupo
        return leer_corte_contrato(self.linea,c)

    def gasto(self,cfdi=None):
        from reportes.models import CentroCosto,CategoriaGasto,GastoOperativoMensual
        centro,_=CentroCosto.objects.get_or_create(codigo='DOC-CENTRAL',defaults={'nombre':'Central','tipo':CentroCosto.TIPO_CORPORATIVO})
        categoria,_=CategoriaGasto.objects.get_or_create(codigo='DOC-COMISION',defaults={'nombre':'Comisiones'})
        cfdi=cfdi or self.cfdi
        return GastoOperativoMensual.objects.create(periodo=date(2028,2,1),centro_costo=centro,
            categoria_gasto=categoria,monto=cfdi.total,cfdi_soporte=cfdi,tipo_dato='REAL',es_estimado=False)

    def test_consumidor_dos_grupos_e_idempotencia_sin_posting(self):
        from syncfy_client.models import MovimientoBancario
        from conciliacion.models import ImportacionBancaria
        from reportes.models import GastoOperativoMensual
        g=self.gasto();self.payload['gastos_control_ids']=[g.pk]
        ref=self.guardar();self.assertEqual(ref,self.guardar())
        monto,refs=self.leer();central,rc=self.leer('CENTRAL')
        self.assertEqual(monto,Decimal('100.00'));self.assertEqual(central,Decimal('15.00'))
        self.assertEqual(refs['iva_separado'],'16.00');self.assertEqual(rc['iva_separado'],'2.40')
        self.assertEqual(refs['origen'],'CONTROL_DOCUMENTAL');self.assertIs(refs['importacion_bancaria'],False)
        self.assertEqual(refs['gastos_reconocidos'],[g.pk]);self.assertTrue(rc['pendientes'])
        self.assertEqual(GastoOperativoMensual.objects.count(),1)
        self.assertEqual(MovimientoBancario.objects.count(),0);self.assertEqual(ImportacionBancaria.objects.count(),0)
        path=Path(_root_controles_comisiones())/ref['archivo'];self.assertEqual(stat.S_IMODE(path.stat().st_mode),0o600)
        self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(),ref['sha256'])

    def test_tamper_json_no_fallback_y_tamper_pdf(self):
        ref=self.guardar();p=Path(_root_controles_comisiones())/ref['archivo'];original=p.read_bytes()
        p.write_bytes(original+b' ')
        with patch('reportes.services_comisiones_bancarias.corte_comisiones') as fallback:
            with self.assertRaises(CoberturaIncompletaFuente):self.leer()
            fallback.assert_not_called()
        p.write_bytes(original);(self.nas/'estado.pdf').write_bytes(b'changed')
        with self.assertRaises(CoberturaIncompletaFuente):self.leer()

    def test_symlink_json_y_pdf_rechazados(self):
        ref=self.guardar();p=Path(_root_controles_comisiones())/ref['archivo'];raw=p.read_bytes()
        outside=self.base/'other.json';outside.write_bytes(raw);p.unlink();p.symlink_to(outside)
        with self.assertRaises(CoberturaIncompletaFuente):self.leer()
        p.unlink();p.write_bytes(raw);pdf=self.nas/'estado.pdf';pdf.unlink();pdf.symlink_to(outside)
        with self.assertRaises(CoberturaIncompletaFuente):self.leer()

    def test_mes_sin_control_delega_y_futuro_no_hereda(self):
        self.guardar();self.linea=SimpleNamespace(periodo=date(2029,2,1))
        with patch('reportes.services_comisiones_bancarias.corte_comisiones',side_effect=CoberturaIncompletaFuente('sin movimientos')) as fallback:
            with self.assertRaises(CoberturaIncompletaFuente):self.leer()
            self.assertEqual(fallback.call_count,1)

    def test_cuenta_revisor_y_cfdi_vigentes_en_cada_lectura(self):
        self.guardar()
        for obj,field,value in [(self.propia,'activa',False),(self.cfdi,'estatus','cancelado'),
                                  (self.cfdi,'rfc_receptor','XXX010101XXX'),(self.user,'is_active',False)]:
            old=getattr(obj,field);setattr(obj,field,value);obj.save(update_fields=[field])
            with self.subTest(field=field),self.assertRaises(CoberturaIncompletaFuente):self.leer()
            setattr(obj,field,old);obj.save(update_fields=[field])

    def test_gasto_nuevo_no_declarado_monto_alterado_o_duplicado_bloquea(self):
        self.guardar();g=self.gasto()
        with self.assertRaises(CoberturaIncompletaFuente):self.leer()
        self.payload['gastos_control_ids']=[g.pk];self.guardar()
        g.monto=Decimal('133.41');g.save(update_fields=['monto'])
        with self.assertRaises(CoberturaIncompletaFuente):self.leer()
        g.monto=self.cfdi.total;g.save(update_fields=['monto']);self.gasto()
        with self.assertRaises(CoberturaIncompletaFuente):self.leer()

    def test_writer_permisos_revisor_limites_y_totales(self):
        otro=get_user_model().objects.create_user(username='sin-permiso')
        with self.assertRaises(PermissionDenied):guardar_control_documental(otro,self.payload)
        p=deepcopy(self.payload);p['revisado_por']=otro.pk
        with self.assertRaises(ControlError):self.guardar(p)
        for mutate in [lambda p:p['movimientos'][0].update(importe='100.01'),
                       lambda p:p['estado_cuenta'].update(ruta_relativa='../estado.pdf'),
                       lambda p:p.update(cfdi_control_ids=[self.cfdi.pk,self.cfdi.pk]),
                       lambda p:p['estado_cuenta'].update(tamano=1)]:
            p=deepcopy(self.payload);mutate(p)
            with self.assertRaises(ValidationError):self.guardar(p)
        with patch('reportes.services_comisiones_documentales._MAX_JSON_BYTES',20):
            with self.assertRaises(ControlError):self.guardar()

    def test_contratos_particion_y_fechas_invalidas(self):
        self.guardar();c=deepcopy(self.contrato);c['filtros']['grupo']='CENTRAL'
        _validar_particion_contratos({1:self.contrato,2:c})
        for cambio in ['duplicado','mixto','otro_control','afiliacion']:
            otro=deepcopy(c)
            if cambio=='duplicado':otro['filtros']['grupo']='SUCURSALES'
            if cambio=='mixto':otro['lector']='COMISIONES_BANCARIAS';otro['filtros'].pop('controles_documentales')
            if cambio=='otro_control':otro['filtros']['controles_documentales']['2028-02-01']={'archivo':'b'*64+'.json','sha256':'b'*64}
            if cambio=='afiliacion':otro['filtros']['afiliaciones_sucursales']=['9999999']
            with self.subTest(cambio=cambio),self.assertRaises(ValidationError):_validar_particion_contratos({1:self.contrato,2:otro})
        c=deepcopy(self.contrato);c['filtros']['controles_documentales']['0000-02-01']=c['filtros']['controles_documentales'].pop('2028-02-01')
        with self.assertRaises(ContratoInvalido):validar_contrato_fuente_erp(c)

    def extra_bbva(self):
        from sat_client.models import CfdiDescargado
        from conciliacion.models import ContraparteConciliacion
        from datetime import datetime,timezone
        uid=str(uuid4()).upper()
        xml=f'''<c:Comprobante xmlns:c="http://www.sat.gob.mx/cfd/4" Version="4.0" Moneda="MXN" TipoDeComprobante="I" SubTotal="321.50" Total="372.94"><c:Emisor Rfc="BBA830831LJ2"/><c:Receptor Rfc="BBB010101BBB"/><c:Conceptos><c:Concepto Descripcion="TOTAL COMISIONES" Importe="321.50"><c:Impuestos><c:Traslados><c:Traslado Impuesto="002" Importe="51.44"/></c:Traslados></c:Impuestos></c:Concepto></c:Conceptos><c:Impuestos TotalImpuestosTrasladados="51.44"/><c:Complemento><t:TimbreFiscalDigital xmlns:t="http://www.sat.gob.mx/TimbreFiscalDigital" UUID="{uid}"/></c:Complemento></c:Comprobante>'''
        cfdi=CfdiDescargado.objects.create(uuid=uid,rfc_emisor='BBA830831LJ2',rfc_receptor='BBB010101BBB',
            subtotal='321.50',total='372.94',moneda='MXN',tipo_comprobante='I',tipo_cfdi='recibido',
            fecha_emision=datetime(2028,2,28,18,tzinfo=timezone.utc),xml_raw=xml)
        ContraparteConciliacion.objects.create(tipo='banco',rfc='BBA830831LJ2',nombre='BBVA',activa=True)
        g=self.gasto(cfdi);self.payload['extras_central_gasto_ids']=[g.pk]
        return cfdi,g

    def test_extra_bbva_suma_neto_una_vez_solo_central(self):
        self.extra_bbva();self.guardar()
        self.assertEqual(self.leer('CENTRAL')[0],Decimal('336.50'))
        self.assertEqual(self.leer('CENTRAL')[1]['iva_separado'],'53.84')
        self.assertEqual(self.leer()[0],Decimal('100.00'))
        self.assertTrue(self.leer('CENTRAL')[1]['pendientes'])

    def test_extra_bbva_adulteracion_identidad_concepto_iva_fecha_o_doble_gasto(self):
        cfdi,g=self.extra_bbva();self.guardar();original=cfdi.xml_raw
        for antes,despues in [('BBA830831LJ2','XXX010101XXX'),('BBB010101BBB','XXX010101XXX'),
                              (cfdi.uuid,str(uuid4())),('TOTAL COMISIONES','INTERESES'),
                              ('TotalImpuestosTrasladados="51.44"','TotalImpuestosTrasladados="51.45"'),
                              ('Version="4.0"','Version="3.3"'),('Moneda="MXN"','Moneda="USD"')]:
            cfdi.xml_raw=original.replace(antes,despues);cfdi.save(update_fields=['xml_raw'])
            with self.subTest(antes=antes),self.assertRaises(CoberturaIncompletaFuente):self.leer('CENTRAL')
        cfdi.xml_raw=original;cfdi.save(update_fields=['xml_raw']);self.gasto(cfdi)
        with self.assertRaises(CoberturaIncompletaFuente):self.leer('CENTRAL')

    def test_pdf_mayor_limite_importador_solo_cotejo_sin_importacion(self):
        pdf=b"%PDF-1.4\n"+b"x"*(11*1024*1024)
        (self.nas/'estado.pdf').write_bytes(pdf)
        self.payload['estado_cuenta'].update(sha256=hashlib.sha256(pdf).hexdigest(),tamano=len(pdf))
        self.guardar();self.assertEqual(self.leer()[0],Decimal('100.00'))
        from conciliacion.models import ImportacionBancaria
        self.assertFalse(ImportacionBancaria.objects.exists())

    def test_control_existente_inmutable_y_archivo_no_pdf_rechazado(self):
        ref=self.guardar();p=Path(_root_controles_comisiones())/ref['archivo'];p.write_bytes(b'alterado')
        with self.assertRaises(ControlError):self.guardar()
        p.unlink();pdf=b'not a PDF';(self.nas/'estado.pdf').write_bytes(pdf)
        self.payload['estado_cuenta'].update(sha256=hashlib.sha256(pdf).hexdigest(),tamano=len(pdf))
        with self.assertRaises(ControlError):self.guardar()
