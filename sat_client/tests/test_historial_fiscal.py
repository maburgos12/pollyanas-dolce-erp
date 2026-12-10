from io import BytesIO, StringIO

from django.contrib.auth import get_user_model
from django.contrib.auth.models import Group
from django.core.exceptions import ValidationError
from django.test import TestCase
from reportlab.pdfgen import canvas

from sat_client.models import DocumentoFiscal, OperacionFiscal
from sat_client.services.historial import importar_documento_fiscal


def pdf_sintetico(operacion='10001', rfc='AAA010101AAA', periodo='Marzo', clase='acuse', tipo='Normal', lineas_conceptos=()):
    out = BytesIO()
    c = canvas.Canvas(out, invariant=1)
    title = 'ACUSE DE RECIBO' if clase == 'acuse' else 'DECLARACIÓN DEL EJERCICIO'
    for n, line in enumerate([title, f'RFC: {rfc}', f'Tipo de declaración: {tipo}',
                              f'Período de la declaración: {periodo} Ejercicio: 2026',
                              f'Número de operación: {operacion}', '20/04/2026 10:00'] + list(lineas_conceptos)):
        c.drawString(50, 800 - n * 30, line)
    c.save()
    return out.getvalue()


class HistorialFiscalTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.dg = get_user_model().objects.create_user(username='direccion-fiscal')
        cls.dg.groups.add(Group.objects.get_or_create(name='DG')[0])

    def importar(self, contenido=None, **changes):
        data = dict(rfc='AAA010101AAA', ejercicio=2026, periodicidad='mensual', periodo=3,
                    numero_operacion='10001', tipo_declaracion='Normal', fecha_presentacion='2026-04-20T10:00:00-07:00',
                    clase='acuse', nombre_original='acuse.pdf', fuente='Correo validado')
        data.update(changes)
        return importar_documento_fiscal(contenido=contenido or pdf_sintetico(), datos=data, usuario=self.dg)

    def test_reimportacion_idempotente_y_original_exacto(self):
        doc, created = self.importar()
        repeated, second = self.importar()
        self.assertTrue(created)
        self.assertFalse(second)
        self.assertEqual(doc.pk, repeated.pk)
        self.assertEqual(bytes(doc.contenido), pdf_sintetico())
        self.assertEqual(OperacionFiscal.objects.count(), 1)
        self.assertEqual(DocumentoFiscal.objects.count(), 1)

    def test_acuse_y_declaracion_no_se_confunden(self):
        self.importar()
        self.importar(pdf_sintetico(clase='declaracion'), clase='declaracion')
        self.assertEqual(OperacionFiscal.objects.count(), 1)
        self.assertEqual(DocumentoFiscal.objects.count(), 2)

    def test_rfc_periodo_ejercicio_operacion_deben_coincidir_con_pdf(self):
        for changes in [dict(rfc='BBB010101BBB'), dict(periodo=4), dict(ejercicio=2025), dict(numero_operacion='999'), dict(fecha_presentacion='2026-04-21T10:00:00-07:00')]:
            with self.subTest(changes=changes), self.assertRaises(ValidationError):
                self.importar(**changes)
        self.assertEqual(DocumentoFiscal.objects.count(), 0)

    def test_conflicto_no_modifica_operacion_original(self):
        self.importar()
        with self.assertRaises(ValidationError):
            self.importar(tipo_declaracion='Complementaria')
        self.assertEqual(OperacionFiscal.objects.get().tipo_declaracion, 'Normal')

    def test_pdf_distinto_conserva_versiones_sin_sobrescribir(self):
        a, _ = self.importar()
        b, created = self.importar(pdf_sintetico() + b'\n% segunda copia')
        self.assertTrue(created)
        self.assertNotEqual(a.sha256, b.sha256)
        self.assertEqual(DocumentoFiscal.objects.count(), 2)

    def test_pdf_invalido_y_pago_sin_acreditar_rechazados(self):
        for content, changes in [(b'no pdf', {}), (pdf_sintetico(), dict(clase='comprobante'))]:
            with self.subTest(changes=changes), self.assertRaises(ValidationError):
                self.importar(content, **changes)
        self.assertEqual(OperacionFiscal.objects.count(), 0)

    def test_usuarios_sin_direccion_no_importan_ni_leen(self):
        doc, _ = self.importar()
        for group, staff in [('ADMIN', True), ('LECTURA', False)]:
            user = get_user_model().objects.create_user(username=group, is_staff=staff)
            user.groups.add(Group.objects.get_or_create(name=group)[0])
            self.client.force_login(user)
            self.assertEqual(self.client.get('/sat/historial/').status_code, 403)
            self.assertEqual(self.client.get(f'/sat/historial/documentos/{doc.pk}/').status_code, 403)
            with self.assertRaises(PermissionError):
                importar_documento_fiscal(contenido=pdf_sintetico(), datos={}, usuario=user)

    def test_anonymous_redirect_y_descarga_privada_dg(self):
        original = pdf_sintetico()
        doc, _ = self.importar(original)
        url = f'/sat/historial/documentos/{doc.pk}/'
        self.assertEqual(self.client.get(url).status_code, 302)
        self.client.force_login(self.dg)
        response = self.client.get(url)
        self.assertEqual(response.content, original)
        self.assertIn('no-store', response['Cache-Control'])
        self.assertIn('private', response['Cache-Control'])
        self.assertEqual(response['X-Content-Type-Options'], 'nosniff')
        self.assertEqual(response['Content-Type'], 'application/pdf')
        self.assertContains(self.client.get('/sat/historial/'), 'Sin pago acreditado')
        self.assertContains(self.client.get('/sat/'), '/sat/historial/')

    def test_filtros_separan_contribuyentes_y_no_cargan_binarios(self):
        self.importar()
        self.importar(pdf_sintetico(operacion='20002', rfc='BBB010101BBB'), rfc='BBB010101BBB', numero_operacion='20002')
        self.client.force_login(self.dg)
        response = self.client.get('/sat/historial/?rfc=AAA010101AAA&ejercicio=2026')
        self.assertContains(response, 'AAA010101AAA')
        self.assertEqual(len(response.context['operaciones']), 1)
        with self.assertNumQueries(0):
            self.assertIn('contenido', response.context['operaciones'][0].documentos.all()[0].get_deferred_fields())

    def test_importacion_comando_preview_reintento_y_rollback_lote(self):
        import hashlib
        import json
        import tempfile
        from pathlib import Path
        from django.core.management import call_command
        from django.core.management.base import CommandError
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            content = pdf_sintetico()
            (root / 'acuse.pdf').write_bytes(content)
            item = dict(rfc='AAA010101AAA', ejercicio=2026, periodicidad='mensual', periodo=3,
                        numero_operacion='10001', tipo_declaracion='Normal', fecha_presentacion='2026-04-20T10:00:00-07:00',
                        clase='acuse', file='acuse.pdf', source='Fuente sintética', sha256=hashlib.sha256(content).hexdigest())
            manifest = root / 'manifest.json'
            manifest.write_text(json.dumps([item]))
            args = dict(manifest=str(manifest), documentos_dir=str(root), usuario_id=self.dg.pk)
            call_command('importar_historial_fiscal', **args, stdout=StringIO())
            self.assertEqual(DocumentoFiscal.objects.count(), 0)
            for expected in (1, 0):
                output = StringIO()
                call_command('importar_historial_fiscal', **args, apply=True, stdout=output)
                self.assertEqual(json.loads(output.getvalue())['nuevos'], expected)
            manifest.write_text(json.dumps([dict(item, numero_operacion='999')]))
            with self.assertRaises(CommandError):
                call_command('importar_historial_fiscal', **args, apply=True)
            self.assertEqual(DocumentoFiscal.objects.count(), 1)

    def test_importes_del_acuse_no_se_marcan_pagados(self):
        out = BytesIO()
        c = canvas.Canvas(out, invariant=1)
        lines = ['ACUSE DE RECIBO', 'RFC: AAA010101AAA', 'Tipo de declaración: Normal',
                 'Período de la declaración: Marzo Ejercicio: 2026', 'Número de operación: 10001', '20/04/2026 10:00',
                 'Concepto de pago 1: ISR', 'Cantidad a pagar: 1,200',
                 'Concepto de pago 2: IVA', 'A favor: 300', 'Cantidad a pagar: 0']
        for i, line in enumerate(lines):
            c.drawString(50, 800-i*30, line)
        c.save()
        doc, _ = self.importar(out.getvalue())
        self.assertEqual(doc.conceptos, [{'concepto': 'ISR', 'por_pagar': '1200'},
                                        {'concepto': 'IVA', 'por_pagar': '0', 'saldo_favor': '300'}])
        self.client.force_login(self.dg)
        self.assertContains(self.client.get('/sat/historial/'), 'Sin pago acreditado')

    def test_concepto_continua_en_segunda_pagina(self):
        out = BytesIO()
        c = canvas.Canvas(out, invariant=1)
        for i, line in enumerate(['ACUSE DE RECIBO', 'RFC: AAA010101AAA', 'Tipo de declaración: Normal',
                                  'Período de la declaración: Marzo Ejercicio: 2026', 'Número de operación: 10001',
                                  '20/04/2026 10:00', 'Concepto de pago 1: IVA retenciones']):
            c.drawString(50, 800-i*30, line)
        c.showPage()
        c.drawString(50, 800, 'Impuesto a cargo: 23,000')
        c.drawString(50, 770, 'Recargos: 129')
        c.drawString(50, 740, 'Cantidad a pagar: 23,129')
        c.save()
        doc, _ = self.importar(out.getvalue())
        self.assertEqual(doc.conceptos, [{'concepto': 'IVA retenciones', 'por_pagar': '23129',
                                        'impuesto_a_cargo': '23000', 'recargos': '129'}])

    def test_complementaria_conserva_normal_y_lote_revierte_conflicto(self):
        import hashlib
        import json
        import tempfile
        from pathlib import Path
        from django.core.management import call_command
        from django.core.management.base import CommandError
        self.importar()
        content = pdf_sintetico(operacion='20002', tipo='Complementaria')
        self.importar(content, numero_operacion='20002', tipo_declaracion='Complementaria')
        self.assertEqual(OperacionFiscal.objects.count(), 2)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            rows = []
            for operation, tipo in [('00001', 'Normal'), ('10001', 'Complementaria')]:
                content = pdf_sintetico(operacion=operation, tipo=tipo)
                name = operation + '.pdf'
                (root / name).write_bytes(content)
                rows.append(dict(rfc='AAA010101AAA', ejercicio=2026, periodicidad='mensual', periodo=3,
                                 numero_operacion=operation, tipo_declaracion=tipo,
                                 fecha_presentacion='2026-04-20T10:00:00-07:00', clase='acuse', file=name,
                                 source='Fuente sintética', sha256=hashlib.sha256(content).hexdigest()))
            manifest = root / 'manifest.json'
            manifest.write_text(json.dumps(rows))
            with self.assertRaises(CommandError):
                call_command('importar_historial_fiscal', manifest=str(manifest), documentos_dir=str(root),
                             usuario_id=self.dg.pk, apply=True, stdout=StringIO())
            self.assertEqual(OperacionFiscal.objects.count(), 2)
            self.assertEqual(DocumentoFiscal.objects.count(), 2)

    def test_desglose_por_concepto_no_confunde_total_con_impuesto(self):
        pdf = pdf_sintetico(lineas_conceptos=[
            'Concepto de pago 1: ISR personas morales', 'Impuesto a cargo: 1,000.00',
            'Parte actualizada: 0.00', 'Cantidad a pagar: 1,000.00',
            'Concepto de pago 2: IVA', 'Cantidad a cargo: 205.00',
            'Recargos: 5.00', 'Cantidad a pagar: 205.00'])
        doc, _ = self.importar(pdf)
        self.assertEqual(doc.conceptos, [
            {'concepto': 'ISR personas morales', 'por_pagar': '1000.00',
             'impuesto_a_cargo': '1000.00', 'parte_actualizada': '0.00'},
            {'concepto': 'IVA', 'por_pagar': '205.00', 'recargos': '5.00'}])
        self.assertIsNone(doc.importe_pagado)
        self.assertIsNone(doc.fecha_pago)

    def test_desglose_ausente_no_equivale_a_cero_y_pago_no_es_devengo(self):
        doc, _ = self.importar(pdf_sintetico(lineas_conceptos=[
            'Concepto de pago 1: ISR personas morales', 'Cantidad a pagar: 500']))
        self.assertEqual(doc.conceptos, [{'concepto': 'ISR personas morales', 'por_pagar': '500'}])
        self.assertIsNone(doc.importe_pagado)

    def test_desglose_ambiguo_rechaza_el_documento_sin_escrituras(self):
        for campos in [
            ['Recargos: 5.00', 'Recargos: 5.00'],
            ['Recargos: -5.00'], ['Parte actualizada: 1,23.00'],
            ['Impuesto a cargo: 100.00X'], ['Recargos: 1.234'],
        ]:
            pdf = pdf_sintetico(lineas_conceptos=[
                'Concepto de pago 1: ISR personas morales', *campos, 'Cantidad a pagar: 100'])
            with self.subTest(campos=campos), self.assertRaises(ValidationError):
                self.importar(pdf)
        self.assertEqual(OperacionFiscal.objects.count(), 0)
        self.assertEqual(DocumentoFiscal.objects.count(), 0)

    def test_normal_y_complementaria_conservan_componentes_sin_sumarse(self):
        normal, _ = self.importar(pdf_sintetico(lineas_conceptos=[
            'Concepto de pago 1: ISR personas morales', 'Recargos: 10', 'Cantidad a pagar: 110']))
        complementaria, _ = self.importar(pdf_sintetico(operacion='20002', tipo='Complementaria',
            lineas_conceptos=['Concepto de pago 1: ISR personas morales',
                'A cargo: 50.00', 'Recargos: 0.00', 'Cantidad a pagar: 50.00']),
            numero_operacion='20002', tipo_declaracion='Complementaria')
        self.assertNotEqual(normal.operacion_id, complementaria.operacion_id)
        self.assertEqual(normal.conceptos[0]['recargos'], '10')
        self.assertEqual(complementaria.conceptos[0]['recargos'], '0.00')
        self.assertEqual(complementaria.conceptos[0]['impuesto_a_cargo'], '50.00')
        self.assertEqual(DocumentoFiscal.objects.count(), 2)
