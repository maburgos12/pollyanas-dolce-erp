from datetime import date, datetime
from decimal import Decimal
from unittest.mock import patch
from zoneinfo import ZoneInfo

from django.contrib.auth import get_user_model
from django.core.exceptions import PermissionDenied, ValidationError
from django.test import SimpleTestCase, TestCase

from core.models import AuditLog, UserModuleAccess
from sat_client.models import CfdiDescargado
from .models import (AreaPresupuesto, CategoriaGasto, CentroCosto, GastoOperativoMensual,
                     LineaPresupuestoMensual, ObligacionGasto, PagoObligacionGasto, ReglaFuenteRubro, RubroPresupuesto)
from .services_cfdi_gastos import ErrorCfdiGasto, periodo_residuos, reconocer_pasa, validar_config
from .services_fuentes_nativas import CoberturaIncompletaFuente, leer_corte_contrato


class PeriodoPasaTests(SimpleTestCase):
    prefijo = '- Manejo de los Residuos de su Empresa del '

    def test_mes_completo_bisiesto_y_diciembre(self):
        for fechas, esperado in [('01/02/2032 al 29/02/2032', (date(2032, 2, 1), date(2032, 3, 1))),
                                 ('01/12/2032 al 31/12/2032', (date(2032, 12, 1), date(2033, 1, 1)))]:
            self.assertEqual(periodo_residuos(self.prefijo + fechas), esperado)

    def test_ambiguos_y_ausentes_no_inventan_mes(self):
        for texto in [None, 'Fecha 01/01/2032', self.prefijo + '01/02/2031 al 29/02/2031',
                      self.prefijo + '02/02/2032 al 29/02/2032', self.prefijo + '01/02/2032 al 28/02/2032',
                      self.prefijo + '０１/02/2032 al 29/02/2032',
                      '\n'.join([self.prefijo + '01/02/2032 al 29/02/2032'] * 2)]:
            with self.subTest(texto=texto), self.assertRaises(ErrorCfdiGasto):
                periodo_residuos(texto)

    def test_config_cerrada_sin_coerciones(self):
        cfg = dict(lector='PASA_MENSUAL', rubro_id=1, centro_costo_id=2,
                   categoria_gasto_id=3, contrato_servicio='QA-001')
        self.assertEqual(validar_config(cfg), cfg)
        for extra in [{'rubro_id': True}, {'categoria_gasto_id': '3'}, {'contrato_servicio': '../archivo'},
                      {'lector': 'LIBRE'}, {'sql': 'consulta'}]:
            with self.subTest(extra=extra), self.assertRaises(ErrorCfdiGasto):
                validar_config({**cfg, **extra})


class ReconocerPasaTests(TestCase):
    def setUp(self):
        self.actor = get_user_model().objects.create_user(username='qa_pasa')
        UserModuleAccess.objects.create(user=self.actor, module='reportes', access='MANAGE')
        self.area, _ = AreaPresupuesto.objects.get_or_create(codigo='produccion', defaults={'nombre': 'Producción'})
        self.rubro = RubroPresupuesto.objects.create(area=self.area, concepto='QA PASA', codigo_cuenta='QA-PASA')
        self.regla = ReglaFuenteRubro.objects.create(rubro=self.rubro, tipo_fuente='OBLIGACION_GASTO',
            filtros={'desde': '2026-01'}, origen='ADMIN')
        self.centro = CentroCosto.objects.create(codigo='QA-PASA', nombre='QA planta', tipo='PRODUCCION')
        self.categoria, _ = CategoriaGasto.objects.get_or_create(codigo='INDIRECTO_PROD', defaults={
            'nombre': 'Indirectos', 'capa_objetivo': CategoriaGasto.CAPA_FABRICACION,
            'bucket': CategoriaGasto.BUCKET_INDIRECTO})
        self.config = dict(lector='PASA_MENSUAL', rubro_id=self.rubro.pk,
                           centro_costo_id=self.centro.pk, categoria_gasto_id=self.categoria.pk,
                           contrato_servicio='QA-001')
        self.uuid = '11111111-2222-4333-8444-555555555555'
        self.xml = f'''<cfdi:Comprobante xmlns:cfdi="http://www.sat.gob.mx/cfd/4" Version="4.0"
            Fecha="2026-01-03T10:00:00" Total="116.00" SubTotal="100.00" Moneda="MXN"
            TipoDeComprobante="I" MetodoPago="PPD" FormaPago="99" CondicionesDePago="15 días"
            Sello="QA-SELLO" Certificado="QA-CERTIFICADO">
            <cfdi:Emisor Rfc="PAL940723AG1"/><cfdi:Receptor Rfc="GEF211230KR2"/>
            <cfdi:Conceptos><cfdi:Concepto ClaveProdServ="76121500" NoIdentificacion="RM00056"
                Cantidad="1" Importe="100.00"/></cfdi:Conceptos>
            <cfdi:Complemento><tfd:TimbreFiscalDigital xmlns:tfd="http://www.sat.gob.mx/TimbreFiscalDigital"
                UUID="{self.uuid}" SelloSAT="QA-SAT"/></cfdi:Complemento></cfdi:Comprobante>'''.encode()
        self.cfdi = CfdiDescargado.objects.create(uuid=self.uuid, rfc_emisor='PAL940723AG1',
            rfc_receptor='GEF211230KR2', subtotal=100, total=116, moneda='MXN', tipo_comprobante='I',
            tipo_cfdi='recibido', estatus='vigente', xml_raw=self.xml.decode(),
            fecha_emision=datetime(2026, 1, 3, 10, tzinfo=ZoneInfo('America/Mazatlan')))
        self.texto = (f'{self.uuid}\nPAL940723AG1\nGEF211230KR2\nContrato: QA-001\nFecha vencimiento: 18/01/2026\n'
                      '- Manejo de los Residuos de su Empresa del 01/01/2026 al 31/01/2026')
        self.pdf = 'PDF sintético; extracción probada aparte en proceso acotado'.encode()

    def reconocer(self, texto=None, **cambios):
        import hashlib
        args = dict(usuario=self.actor, cfdi_id=self.cfdi.pk, xml=self.xml, pdf=self.pdf,
                    config=self.config, rfc_empresa='GEF211230KR2')
        with patch('reportes.services_cfdi_gastos.leer_pdf_acotado', return_value={
                'texto': self.texto if texto is None else texto,
                'sha256': hashlib.sha256(self.pdf).hexdigest()}):
            return reconocer_pasa(**{**args, **cambios})

    def test_crea_consume_una_vez_y_no_crea_pago(self):
        creado = self.reconocer()
        gasto = GastoOperativoMensual.objects.get(pk=creado['gasto_id'])
        obli = ObligacionGasto.objects.get(pk=creado['obligacion_id'])
        self.assertEqual(gasto.monto, Decimal('116.00'))
        self.assertEqual(obli.fecha_vencimiento, date(2026, 1, 18))
        self.assertEqual(obli.plazo_cantidad, 15)
        self.assertEqual(PagoObligacionGasto.objects.count(), 0)
        auditorias = AuditLog.objects.count()
        self.assertEqual(self.reconocer(), {**creado, 'created': False})
        self.assertEqual(AuditLog.objects.count(), auditorias)
        destino = RubroPresupuesto.objects.create(area=self.area, concepto='QA consumidor')
        contrato = dict(contrato='fuente-erp-v1', lector='GASTOS_DOCUMENTADOS',
                        filtros={'rubro_ids': [self.rubro.pk]}, evidencia='QA nativa', aprobado_por=self.actor.pk)
        linea = LineaPresupuestoMensual.objects.create(rubro=destino, periodo=date(2026, 1, 1),
            version='REVISADO', monto_presupuesto=0, metadata={'fuente_nativa': contrato})
        monto, refs = leer_corte_contrato(linea, contrato)
        self.assertEqual(monto, gasto.monto)
        self.assertEqual(len(refs['documentos']), 1)
        self.cfdi.estatus = 'cancelado'
        self.cfdi.save(update_fields=['estatus'])
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(linea, contrato)

    def test_error_vinculo_revierte_obligacion_gasto_y_auditorias(self):
        antes = (ObligacionGasto.objects.count(), GastoOperativoMensual.objects.count(), AuditLog.objects.count())
        with patch('reportes.services_gastos_compromisos.vincular_cfdi_soporte', side_effect=ValidationError('QA')):
            with self.assertRaises(ValidationError):
                self.reconocer()
        self.assertEqual(antes, (ObligacionGasto.objects.count(), GastoOperativoMensual.objects.count(), AuditLog.objects.count()))

    def test_xml_proveedor_con_addenda_y_sat_sin_addenda_reconoce_una_sola_vez(self):
        from lxml import etree
        sat = etree.fromstring(self.xml, etree.XMLParser(remove_blank_text=True))
        self.cfdi.xml_raw = '\ufeff' + etree.tostring(sat, encoding='unicode')
        self.cfdi.save(update_fields=['xml_raw'])
        proveedor = self.xml.replace(b'</cfdi:Comprobante>',
            b'<cfdi:Addenda><qa:Contrato xmlns:qa="urn:qa" Codigo="QA-001"/></cfdi:Addenda></cfdi:Comprobante>')
        proveedor = proveedor.replace(b'cfdi:', b'c:').replace(b'xmlns:cfdi=', b'xmlns:c=')
        creado = self.reconocer(xml=proveedor)
        self.assertTrue(creado['created'])
        auditorias = AuditLog.objects.count()
        for variante, xml in enumerate((proveedor, self.xml, b'\xef\xbb\xbf' + proveedor)):
            with self.subTest(variante=variante):
                self.assertEqual(self.reconocer(xml=xml), {**creado, 'created': False})
                self.assertEqual(AuditLog.objects.count(), auditorias)
        self.assertEqual(ObligacionGasto.objects.count(), 1)
        self.assertEqual(GastoOperativoMensual.objects.count(), 1)
        self.assertFalse(PagoObligacionGasto.objects.exists())

    def test_xml_fiscal_distinto_no_crea_gastos_ni_auditorias(self):
        antes = (ObligacionGasto.objects.count(), GastoOperativoMensual.objects.count(), AuditLog.objects.count())
        cambios = [
            (b'Importe="100.00"', b'Importe="101.00"'),
            (b'Total="116.00"', b'Total="117.00"'),
            (b'Sello="QA-SELLO"', b'Sello="OTRO"'),
            (b'Certificado="QA-CERTIFICADO"', b'Certificado="OTRO"'),
            (b'SelloSAT="QA-SAT"', b'SelloSAT="OTRO"'),
            (self.uuid.encode(), b'aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee'),
            (b'</cfdi:Comprobante>', b'<cfdi:Otro/></cfdi:Comprobante>'),
            (b'</cfdi:Comprobante>', b'<Addenda xmlns="urn:otro"/></cfdi:Comprobante>'),
            (b'</cfdi:Comprobante>', b'<cfdi:Addenda/><cfdi:Addenda/></cfdi:Comprobante>'),
            (b'</cfdi:Comprobante>', b'<cfdi:Addenda/> texto </cfdi:Comprobante>'),
            (b'<cfdi:Emisor ', b'contenido<cfdi:Emisor '),
        ]
        for original, reemplazo in cambios:
            with self.subTest(cambio=reemplazo), self.assertRaises(ErrorCfdiGasto):
                self.reconocer(xml=self.xml.replace(original, reemplazo))
            self.assertEqual(antes, (ObligacionGasto.objects.count(), GastoOperativoMensual.objects.count(), AuditLog.objects.count()))

    def test_xml_sat_invalido_entidades_o_excesivo_rechazado(self):
        for raw in ('<corrupto>', '<!DOCTYPE x [<!ENTITY e "valor">]><x>&e;</x>',
                    'x' * (2 * 1024 * 1024 + 1), '\ud800'):
            with self.subTest(caso=raw[:20]), self.assertRaises(ErrorCfdiGasto):
                # El caso Unicode inválido no puede almacenarse en PostgreSQL; usa el objeto ya bloqueado.
                with patch('sat_client.models.CfdiDescargado.objects.select_for_update') as locked:
                    locked.return_value.get.return_value = self.cfdi
                    self.cfdi.xml_raw = raw
                    self.reconocer()
        self.assertFalse(ObligacionGasto.objects.exists())
        self.assertFalse(GastoOperativoMensual.objects.exists())

    def test_pdf_otro_uuid_contrato_empresa_o_mes_rechazado(self):
        for texto in [self.texto.replace(self.uuid, 'aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee'),
                      self.texto.replace('QA-001', 'QA-002'), self.texto.replace('GEF211230KR2', 'XAXX010101000'),
                      self.texto.replace('18/01/2026', '19/01/2026'),
                      self.texto + '\n- Manejo de los Residuos de su Empresa del 01/01/2026 al 31/01/2026']:
            with self.subTest(texto=texto), self.assertRaises(ErrorCfdiGasto):
                self.reconocer(texto=texto)
        self.assertFalse(ObligacionGasto.objects.exists())

    def test_legado_sin_cfdi_no_se_duplica(self):
        GastoOperativoMensual.objects.create(periodo=date(2026, 1, 1), centro_costo=self.centro,
            categoria_gasto=self.categoria, monto=116, tipo_dato='REAL')
        with self.assertRaises(ErrorCfdiGasto):
            self.reconocer()
        self.assertFalse(ObligacionGasto.objects.exists())

    def test_sin_vigencia_aprobada_no_crea_regla_ni_gasto(self):
        for filtros in ({}, {'desde': '2026-02'}, {'desde': 'fecha inválida'}):
            self.regla.filtros = filtros
            self.regla.save(update_fields=['filtros'])
            with self.subTest(filtros=filtros), self.assertRaises(ErrorCfdiGasto):
                self.reconocer()
        self.assertFalse(ObligacionGasto.objects.exists())
        self.assertEqual(ReglaFuenteRubro.objects.count(), 1)

    def test_cfdi_otro_servicio_credito_o_relacion_no_se_reconoce(self):
        for original, reemplazo in [
            (b'76121500', b'99999999'), (b'RM00056', b'OTRO'),
            (b'MetodoPago="PPD"', b'MetodoPago="PUE"'),
            ('15 días'.encode(), b'30 dias'),
            (b'<cfdi:Complemento>', b'<cfdi:CfdiRelacionados/><cfdi:Complemento>'),
        ]:
            xml = self.xml.replace(original, reemplazo)
            self.cfdi.xml_raw = xml.decode()
            self.cfdi.save(update_fields=['xml_raw'])
            with self.subTest(original=original), self.assertRaises(ErrorCfdiGasto):
                self.reconocer(xml=xml)
        self.assertFalse(ObligacionGasto.objects.exists())

    def test_otra_empresa_no_utiliza_el_perfil(self):
        for rfc in ('', None, 'AAA010101AAA'):
            with self.subTest(rfc=rfc), self.assertRaises(ErrorCfdiGasto):
                self.reconocer(rfc_empresa=rfc)

    def test_cancelado_destino_inactivo_y_actor_sin_permiso(self):
        self.cfdi.estatus = 'cancelado'
        self.cfdi.save(update_fields=['estatus'])
        with self.assertRaises(ValidationError):
            self.reconocer()
        self.cfdi.estatus = 'vigente'
        self.cfdi.save(update_fields=['estatus'])
        self.rubro.activo = False
        self.rubro.save(update_fields=['activo'])
        with self.assertRaises(ErrorCfdiGasto):
            self.reconocer()
        otro = get_user_model().objects.create_user(username='qa_sin_permiso')
        with self.assertRaises(PermissionDenied):
            self.reconocer(usuario=otro)
