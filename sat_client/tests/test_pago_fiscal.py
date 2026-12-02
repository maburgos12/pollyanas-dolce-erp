from io import BytesIO, StringIO
from decimal import Decimal
import hashlib
import json
import tempfile
from pathlib import Path

from django.contrib.auth import get_user_model
from django.contrib.auth.models import Group
from django.core.exceptions import ValidationError
from django.core.management import call_command
from django.test import TestCase
from django.db import IntegrityError, transaction
from reportlab.pdfgen import canvas

from sat_client.models import DocumentoFiscal, OperacionFiscal
from sat_client.services.historial import importar_documento_fiscal


def pdf_lineas(lineas):
    out = BytesIO()
    c = canvas.Canvas(out, invariant=1)
    for n, line in enumerate(lineas):
        c.drawString(40, 800 - n * 22, line)
    c.save()
    return out.getvalue()


def acuse_sintetico(operacion="10001", ultimo="1", importe="100"):
    return pdf_lineas(['ACUSE DE RECIBO', 'RFC: AAA010101AAA', 'Nombre: CONTRIBUYENTE DE PRUEBA',
                      'Tipo de declaración: Normal', 'Período de la declaración: Marzo Ejercicio: 2026',
                      f'Número de operación: {operacion}', '20/04/2026 10:00',
                      'Concepto de pago 1: ISR personas físicas', f'Cantidad a pagar: {importe}',
                      'SECCIÓN LÍNEA DE CAPTURA', 'Línea de Captura:', f'0000 ABCD 0000 0000 000{ultimo}',
                      f'Importe total a pagar: ${importe}', 'Vigente hasta: 30/04/2026'])


def banco_sintetico(nombre='CONTRIBUYENTE DE PRUEBA', linea='0000 ABCD 0000 0000 0001', importe='100', fecha='24/04/2026', referencia='123456'):
    return pdf_lineas(['Recibo Bancario de Pago de Contribuciones, Productos', 'y Aprovechamientos Federales',
                      f'Nombre o Razón Social: {nombre}', f'Línea de Captura: {linea}',
                      f'Importe Pagado: ${importe}', f'Fecha y Hora de Pago: {fecha} 15:15 Hrs.',
                      f'Número de Operación: {referencia}', 'Llave de Pago: ABCD123456',
                      'Medio de Presentación: Internet (BBVA.MX)',
                      'Certificación de Pago:', 'ABCDEF0123456789ABCDEF0123456789'])


class PagoFiscalTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.dg = get_user_model().objects.create_user(username='direccion-pagos')
        cls.dg.groups.add(Group.objects.get_or_create(name='DG')[0])

    def setUp(self):
        self.acuse, _ = importar_documento_fiscal(contenido=acuse_sintetico(), usuario=self.dg, datos=dict(
            rfc='AAA010101AAA', ejercicio=2026, periodicidad='mensual', periodo=3, numero_operacion='10001',
            tipo_declaracion='Normal', fecha_presentacion='2026-04-20T10:00:00-07:00', clase='acuse',
            nombre_original='acuse.pdf', fuente='Fuente sintética'))
        self.datos = dict(clase='comprobante', acuse_sha256=self.acuse.sha256, rfc='AAA010101AAA',
                          nombre_original='comprobante.pdf', fuente='Fuente sintética',
                          linea_captura='0000ABCD000000000001', importe_pagado='100.00',
                          fecha_pago='2026-04-24', referencia_pago='BBVA:123456')

    def importar(self, content=None, **changes):
        return importar_documento_fiscal(contenido=content or banco_sintetico(), datos=dict(self.datos, **changes), usuario=self.dg)

    def test_pago_vinculado_original_privado_y_reintento_cero(self):
        doc, created = self.importar()
        again, repeated = self.importar()
        self.assertTrue(created)
        self.assertFalse(repeated)
        self.assertEqual(doc.pk, again.pk)
        self.assertEqual(doc.acuse_pago_id, self.acuse.pk)
        self.assertEqual(doc.operacion_id, self.acuse.operacion_id)
        self.assertEqual(doc.importe_pagado, Decimal('100.00'))
        self.assertEqual(str(doc.fecha_pago), '2026-04-24')
        self.assertEqual(doc.linea_captura, '0000ABCD000000000001')
        self.assertEqual(OperacionFiscal.objects.count(), 1)
        self.assertEqual(DocumentoFiscal.objects.count(), 2)
        self.client.force_login(self.dg)
        page = self.client.get('/sat/historial/')
        self.assertContains(page, 'Pago acreditado')
        self.assertContains(page, 'BBVA:123456')
        response = self.client.get(f'/sat/historial/documentos/{doc.pk}/')
        self.assertEqual(response.content, banco_sintetico())
        self.assertIn('no-store', response['Cache-Control'])
        self.client.logout()
        self.assertEqual(self.client.get(f'/sat/historial/documentos/{doc.pk}/').status_code, 302)

    def test_identidad_linea_importe_fecha_y_avisos_no_acreditan(self):
        examples = [banco_sintetico(nombre='OTRO CONTRIBUYENTE'), banco_sintetico(linea='0000 ABCD 0000 0000 0002'),
                    banco_sintetico(importe='99'), banco_sintetico(importe='1,00'), banco_sintetico(fecha='19/04/2026'),
                    banco_sintetico(fecha='01/05/2026'), pdf_lineas(['BBVA pendiente de autorizar'])]
        for content in examples:
            with self.subTest(sha=hashlib.sha256(content).hexdigest()), self.assertRaises(ValidationError):
                self.importar(content)
        for change in [dict(rfc='BBB010101BBB'), dict(acuse_sha256='0'*64), dict(importe_pagado='99'),
                       dict(fecha_pago='2026-04-25'), dict(referencia_pago='BBVA:000000')]:
            with self.subTest(change=change), self.assertRaises(ValidationError):
                self.importar(**change)
        self.assertEqual(DocumentoFiscal.objects.count(), 1)

    def test_referencia_bancaria_repetida_no_duplica_ni_sobrescribe(self):
        doc, _ = self.importar()
        with self.assertRaises(ValidationError):
            self.importar(banco_sintetico() + b'\n% copia distinta')
        doc.refresh_from_db()
        self.assertEqual(bytes(doc.contenido), banco_sintetico())
        self.assertEqual(DocumentoFiscal.objects.count(), 2)

    def test_base_impide_marcar_pago_sin_procedencia(self):
        with self.assertRaises(IntegrityError), transaction.atomic():
            DocumentoFiscal.objects.filter(pk=self.acuse.pk).update(clase='comprobante')
        self.acuse.refresh_from_db()
        self.assertEqual(self.acuse.clase, 'acuse')

    def test_permisos_y_comando_preview_apply_reintento(self):
        reader = get_user_model().objects.create_user(username='lector-pagos')
        with self.assertRaises(PermissionError):
            importar_documento_fiscal(contenido=banco_sintetico(), datos=self.datos, usuario=reader)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            content = banco_sintetico()
            (root/'comprobante.pdf').write_bytes(content)
            row = dict(self.datos, file='comprobante.pdf', source='Fuente sintética', sha256=hashlib.sha256(content).hexdigest())
            manifest = root/'manifest.json'; manifest.write_text(json.dumps([row]))
            for apply, expected_new in [(False, None), (True, 1), (True, 0)]:
                out = StringIO()
                call_command('importar_historial_fiscal', manifest=str(manifest), documentos_dir=str(root), usuario_id=self.dg.pk, apply=apply, stdout=out)
                result = json.loads(out.getvalue())
                if not apply:
                    self.assertEqual(DocumentoFiscal.objects.count(), 1)
                else:
                    self.assertEqual(result['nuevos'], expected_new)
                    self.assertEqual(result['pagos_acreditados'], 1)
            doc = DocumentoFiscal.objects.get(clase='comprobante')
            self.client.force_login(reader)
            self.assertEqual(self.client.get(f'/sat/historial/documentos/{doc.pk}/').status_code, 403)

    def test_banbajio_un_original_dos_pagos_y_reexportacion(self):
        segundo, _ = importar_documento_fiscal(
            contenido=acuse_sintetico('10002', '2', '250'), usuario=self.dg,
            datos=dict(clase='acuse', rfc='AAA010101AAA', ejercicio=2026, periodicidad='mensual',
                       periodo=3, numero_operacion='10002', tipo_declaracion='Normal',
                       fecha_presentacion='2026-04-20T10:00:00-07:00', nombre_original='acuse2.pdf',
                       fuente='Fuente sintética'))
        encabezado = ('CONTRIBUYENTE DE PRUEBA,100,Conecta BanBajio,04,01-May-2026,12:00:00,'
                      'Mes Anterior,TODOS,01-Abr-2026 al 30-Abr-2026\n'
                      '#,Fecha Movimiento,Hora,Recibo,Descripción,Cargos,Abonos,Saldo\n')

        def movimiento(n, importe, folio):
            return (f'{n},24-Abr-2026,15:00:00,900{n},Retiro de Recursos Pago de impuestos RFC | '
                    f'Pago Referenciado | Folio: {folio} por BajioNet | por ({importe}) mxn |  '
                    f'REF. 0000ABCD00000000000{n} | Beneficiario | TESOFE INGRESOS FEDERALES REC | '
                    f'Hora: 15:00:00 | Recibo # 900{n},{importe},,50.00\n')

        fila1, fila2 = movimiento(1, '100.00', '10025'), movimiento(2, '250.00', '10026')
        contenido = (encabezado + fila1 + fila2).encode()
        datos1 = dict(self.datos, nombre_original='banbajio.txt', referencia_pago='BANBAJIO:10025')
        datos2 = dict(datos1, acuse_sha256=segundo.sha256, linea_captura='0000ABCD000000000002',
                      importe_pagado='250.00', referencia_pago='BANBAJIO:10026')
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'banbajio.txt').write_bytes(contenido)
            manifest = root / 'manifest.json'
            manifest.write_text(json.dumps([
                dict(datos, file='banbajio.txt', source='Fuente sintética', sha256=hashlib.sha256(contenido).hexdigest())
                for datos in [datos1, datos2]
            ]))
            for apply, nuevos in [(False, None), (True, 2), (True, 0)]:
                out = StringIO()
                call_command('importar_historial_fiscal', manifest=str(manifest), documentos_dir=str(root),
                             usuario_id=self.dg.pk, apply=apply, stdout=out)
                self.assertEqual(json.loads(out.getvalue()).get('nuevos'), nuevos)

        cambios = [
            (contenido.replace(b'10025', b'10099'), dict(datos1, referencia_pago='BANBAJIO:10099')),
            (contenido.replace(b'100.00,,', b'99.00,,'), datos1),
            (contenido.replace(b'CONTRIBUYENTE DE PRUEBA', b'OTRO CONTRIBUYENTE'), datos1),
            (contenido + fila1.encode(), datos1),
        ]
        for entrada, datos in cambios:
            with self.assertRaises(ValidationError):
                importar_documento_fiscal(contenido=entrada, datos=datos, usuario=self.dg)
        self.assertEqual(DocumentoFiscal.objects.filter(clase='comprobante').count(), 2)
        self.assertEqual(OperacionFiscal.objects.count(), 2)
        self.client.force_login(self.dg)
        for acuse, datos in [(self.acuse, datos1), (segundo, datos2)]:
            doc, created = importar_documento_fiscal(
                contenido=(encabezado + fila2 + fila1).encode(), datos=datos, usuario=self.dg)
            self.assertFalse(created)
            self.assertEqual(doc.acuse_pago_id, acuse.pk)
            self.assertEqual(doc.sha256, hashlib.sha256(contenido).hexdigest())
            response = self.client.get(f'/sat/historial/documentos/{doc.pk}/')
            self.assertEqual(response.content, contenido)
            self.assertEqual(response['Content-Type'], 'text/plain; charset=utf-8')
            self.assertIn('attachment', response['Content-Disposition'])
