import unittest
import hashlib
import json
import subprocess
from types import SimpleNamespace
from unittest.mock import patch, Mock
from copy import deepcopy
from dataclasses import replace
from decimal import Decimal
from datetime import date
from conciliacion.services.bajio_ocr import ErrorOCR, validar_filas, dinero, fecha, clabe_valida
from conciliacion.services import bajio_ocr_worker as worker
from conciliacion.services.importador import generar_preview, PDFSinMovimientosError, ImportacionBancariaError, PreviewImportacion
from django.core.files.uploadedfile import SimpleUploadedFile
from orquestacion.services.ingesta_financiera import _validar_identidad_bancaria, IngestaFinancieraError
from django.test import TestCase
from conciliacion.services.importador import confirmar_importacion
from conciliacion.models import CuentaBancariaPropia, CuentaContableConciliacion, ImportacionBancaria
from syncfy_client.models import CuentaBancaria, MovimientoBancario
from conciliacion.services.importador import _read_pdf_dataframe


class PDFSinCaracteresTests(unittest.TestCase):
    def pagina(self, texto, caracteres):
        pagina = Mock()
        pagina.extract_text.return_value = texto
        pagina.chars = caracteres
        return pagina

    def test_paginas_sin_caracteres_no_buscan_tablas_y_liberan_cache(self):
        paginas = [self.pagina('', []) for _ in range(6)]
        pdf = Mock(pages=paginas)
        with patch('pdfplumber.open') as abrir, \
                patch('conciliacion.services.importador._pdf_rows_from_tables', return_value=[]) as tablas:
            abrir.return_value.__enter__.return_value = pdf
            with self.assertRaises(PDFSinMovimientosError):
                _read_pdf_dataframe(b'pdf-sintetico')
        tablas.assert_not_called()
        for pagina in paginas:
            pagina.close.assert_called()

    def test_pdf_mixto_conserva_tablas_de_paginas_con_caracteres(self):
        vacia = self.pagina('', [])
        textual = self.pagina('Fecha Descripcion Cargo', [{'text': 'F'}])
        fila = {'fecha': '02/01/2026', 'descripcion': 'Sintetica', 'cargo': '10.00'}
        with patch('pdfplumber.open') as abrir, \
                patch('conciliacion.services.importador._pdf_rows_from_tables', return_value=[fila]) as tablas:
            abrir.return_value.__enter__.return_value = Mock(pages=[vacia, textual])
            resultado = _read_pdf_dataframe(b'pdf-sintetico')
        self.assertEqual(resultado.to_dict('records'), [fila])
        tablas.assert_called_once_with(textual, page_number=2)
        textual.close.assert_called()


class TestOCRLimites(unittest.TestCase):

    def _base(self, n=1, **kw):
        """Genera fila sintética con valores por defecto."""
        d = {
            'secuencia': str(n), 'fecha': '01-Ene-2026', 'hora': '12:00:00',
            'recibo': f'REC{n}', 'descripcion': 'Test', 'cargo': '10.00',
            'abono': '', 'saldo': '100.00'
        }
        d.update(kw)
        return {'page': 1, 'row_on_page': n, 'cells': d}

    def test_hora_invalida(self):
        """Rechaza hora fuera de rango."""
        filas = [self._base(1, hora='25:00:00')]
        with self.assertRaises(ErrorOCR):
            validar_filas(filas, {'movimientos': 1, 'cargos': Decimal('10.00'), 'abonos': Decimal('0.00')})

    def test_cargo_abono_simultaneos(self):
        """Rechaza cargo y abono ambos presentes."""
        filas = [self._base(1, cargo='10.00', abono='5.00')]
        with self.assertRaises(ErrorOCR):
            validar_filas(filas, {'movimientos': 1, 'cargos': Decimal('10.00'), 'abonos': Decimal('5.00')})

    def test_doble_signo(self):
        """Rechaza doble signo negativo."""
        with self.assertRaises(ErrorOCR):
            dinero('$--25.50')

    def test_recibo_vacio(self):
        """Rechaza recibo vacío."""
        filas = [self._base(1, recibo='')]
        with self.assertRaises(ErrorOCR):
            validar_filas(filas, {'movimientos': 1, 'cargos': Decimal('10.00'), 'abonos': Decimal('0.00')})

    def test_fecha_imposible(self):
        """Rechaza fecha inválida como 31-Feb."""
        with self.assertRaises(ErrorOCR):
            fecha('31-Feb-2026')

    def test_secuencia_alterada(self):
        """Rechaza secuencia no correlativa."""
        filas = [self._base(1), self._base(2, secuencia='3')]
        with self.assertRaises(ErrorOCR):
            validar_filas(filas, {'movimientos': 2, 'cargos': Decimal('20.00'), 'abonos': Decimal('0.00')})

    def test_raw_sin_mutar(self):
        """Verifica que raw conserva cells sin mutación."""
        filas = [self._base(1)]
        original = deepcopy(filas)
        movimientos, _ = validar_filas(filas, {'movimientos': 1, 'cargos': Decimal('10.00'), 'abonos': Decimal('0.00')})
        self.assertEqual(filas, original)
        self.assertEqual(movimientos[0]['raw'], original[0]['cells'])

    def test_importes_sin_gramatica_o_identidad_sin_checksum_se_rechazan(self):
        for texto in ('NaN', 'Infinity', '1.234', '1,2,3.45', '-1.00', '', '1e2'):
            with self.subTest(texto=texto), self.assertRaises(ErrorOCR):
                dinero(texto)
        self.assertEqual(dinero('$1,099,44'), Decimal('1099.44'))
        self.assertFalse(clabe_valida('000000000000000001'))

    def test_totales_cantidad_y_saldos_en_un_solo_orden_global(self):
        filas = [self._base(1, cargo='3.00', saldo='95.00'),
                 self._base(2, cargo='2.00', saldo='98.00')]
        header = dict(movimientos=2, cargos=Decimal('5.00'), abonos=Decimal('0.00'))
        self.assertEqual(len(validar_filas(filas, header)[0]), 2)
        for error in ('saldo', 'total', 'omision', 'desorden'):
            f, h = deepcopy(filas), dict(header)
            if error == 'saldo':
                f[0]['cells']['saldo'] = '94.00'
            elif error == 'total':
                h['cargos'] = Decimal('4.00')
            elif error == 'omision':
                f.pop()
            else:
                f[0]['cells']['fecha'] = '31-Dic-2025'
            with self.subTest(error=error), self.assertRaises(ErrorOCR):
                validar_filas(f, h)


class OCRIntegracionTests(unittest.TestCase):
    def setUp(self):
        self.pdf = b'%PDF-sintetico-no-se-abre'
        self.propia = SimpleNamespace(activa=True, empresa_rfc='AAA010101AAA', clabe='000000000000000000', moneda='MXN')
        self.cuenta = SimpleNamespace(pk=1, banco='banbajio', catalogo_conciliacion=self.propia)
        self.resultado = {'cabecera': {'clabe': self.propia.clabe, 'movimientos': 1},
            'evidencia': {'document_sha256': hashlib.sha256(self.pdf).hexdigest(), 'cobertura_mes_completo': False},
            'movimientos': [{'fecha': '2026-01-02', 'hora': '12:34:56', 'descripcion': 'Prueba sintética',
                'recibo': '123', 'cargo': '10.00', 'abono': None, 'saldo': '100.00',
                'pagina': 1, 'fila': 1, 'raw': {'cargo': '10.00'}}]}

    def preview(self):
        with patch('conciliacion.services.importador._read_dataframe', side_effect=PDFSinMovimientosError), \
                patch.object(worker, 'extraer_acotado', return_value=self.resultado) as lector:
            preview = generar_preview(cuenta=self.cuenta, uploaded_file=SimpleUploadedFile('sintetico.pdf', self.pdf))
            lector.assert_called_once_with(self.pdf)
            return preview

    def test_preview_reutiliza_normalizacion_hash_y_evidencia_sin_inventar_cierre(self):
        preview = self.preview()
        self.assertEqual(preview.archivo_hash, hashlib.sha256(self.pdf).hexdigest())
        self.assertEqual(preview.fuente, 'manual_pdf')
        self.assertEqual(preview.movimientos[0].fecha.hour, 12)
        self.assertEqual(preview.movimientos[0].fecha.date(), date(2026,1,2))
        self.assertEqual(preview.movimientos[0].monto, Decimal('10.00'))
        self.assertFalse(preview.evidencia_documental['cobertura_mes_completo'])
        restaurado = PreviewImportacion.from_session_payload(preview.to_session_payload())
        self.assertEqual(restaurado.evidencia_documental, preview.evidencia_documental)
        fuente = SimpleNamespace(rfc_empresa='AAA010101AAA')
        _validar_identidad_bancaria(self.cuenta, fuente, self.pdf, 'sintetico.pdf', preview=preview)
        with self.assertRaises(IngestaFinancieraError):
            _validar_identidad_bancaria(self.cuenta, fuente, b'otro PDF', 'sintetico.pdf', preview=preview)

    def test_clabe_distinta_rechaza_aunque_banco_y_totales_coincidan(self):
        self.resultado['cabecera']['clabe'] = '000000000000000001'
        with self.assertRaises(ImportacionBancariaError):
            self.preview()

    def test_no_infiere_moneda_de_signo_pesos(self):
        self.propia.moneda = 'USD'
        with self.assertRaises(ImportacionBancariaError):
            self.preview()

    def test_ocr_no_se_activa_en_pdf_de_otro_banco(self):
        self.cuenta.banco = 'bbva'
        with patch('conciliacion.services.importador._read_dataframe', side_effect=PDFSinMovimientosError), \
                patch.object(worker, 'extraer_acotado') as lector:
            with self.assertRaises(PDFSinMovimientosError):
                generar_preview(cuenta=self.cuenta, uploaded_file=SimpleUploadedFile('sintetico.pdf', self.pdf))
            lector.assert_not_called()

    def test_plazo_global_mata_grupo_propio_y_recoge_salida(self):
        proceso = Mock(pid=12345)
        proceso.communicate.side_effect = [subprocess.TimeoutExpired('ocr', 180), (b'', b'')]
        with patch.object(worker.subprocess, 'Popen', return_value=proceso), patch.object(worker.os, 'killpg') as matar:
            with self.assertRaises(ErrorOCR):
                worker.extraer_acotado(self.pdf)
            matar.assert_called_once_with(12345, worker.signal.SIGKILL)
            self.assertEqual(proceso.communicate.call_count, 2)

    def test_worker_no_admite_respuesta_de_otro_documento(self):
        proceso = Mock(returncode=0)
        self.resultado['evidencia']['document_sha256'] = 'incorrecto'
        proceso.communicate.return_value = (json.dumps(self.resultado).encode(), b'')
        with patch.object(worker.subprocess, 'Popen', return_value=proceso):
            with self.assertRaises(ErrorOCR):
                worker.extraer_acotado(self.pdf)


class OCRGuardarTests(TestCase):
    def setUp(self):
        self.cuenta = CuentaBancaria.objects.create(banco='banbajio', nombre_display='Sintética')
        auxiliar = CuentaContableConciliacion.objects.create(codigo='SYN', nombre='Sintético',
            tipo='activo', naturaleza='deudora')
        self.propia = CuentaBancariaPropia.objects.create(cuenta_bancaria=self.cuenta,
            cuenta_contable=auxiliar, alias='Sintética', empresa_rfc='AAA010101AAA',
            clabe='000000000000000000')
        self.preview = generar_preview(cuenta=self.cuenta, uploaded_file=SimpleUploadedFile('sintetico.csv',
            b'Fecha,Concepto,Cargo,Abono,Saldo,Referencia\n02/01/2026,Prueba,10.00,,100.00,REC1\n'))
        evidencia = {'formato':'banbajio_conecta_ocr_v1',
            'document_sha256':self.preview.archivo_hash, 'cabecera':{'clabe':self.propia.clabe},
            'empresa_rfc_catalogo':self.propia.empresa_rfc, 'cobertura_mes_completo':False}
        self.preview = replace(self.preview, fuente='manual_pdf', evidencia_documental=evidencia)

    def test_importacion_repetida_conserva_evidencia_sin_duplicar_movimiento(self):
        first = confirmar_importacion(preview=self.preview, user=None)
        second = confirmar_importacion(preview=self.preview, user=None)
        self.assertEqual((first.movimientos_nuevos, second.movimientos_duplicados), (1, 1))
        self.assertEqual(MovimientoBancario.objects.count(), 1)
        self.assertEqual(MovimientoBancario.objects.get().extra_raw['evidencia_documental'],
                         self.preview.evidencia_documental)

    def test_cambio_de_identidad_entre_preview_y_guardado_aborta_sin_escrituras(self):
        self.propia.clabe = '000000000000000001'
        self.propia.save(update_fields=['clabe'])
        with self.assertRaises(ImportacionBancariaError):
            confirmar_importacion(preview=self.preview, user=None)
        self.assertFalse(MovimientoBancario.objects.exists())
        self.assertFalse(ImportacionBancaria.objects.exists())
