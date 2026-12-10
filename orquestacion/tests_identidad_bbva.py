from types import SimpleNamespace
from unittest.mock import patch
from django.test import SimpleTestCase
from orquestacion.services import identidad_bbva as m
from orquestacion.services.ingesta_financiera import _validar_identidad_bancaria, IngestaFinancieraError

def clabe(prefijo='012', numero='0000000123'):
    base = prefijo + '733' + '0' + numero
    return base + str(-sum((int(c) * [3, 7, 1][i % 3] for i, c in enumerate(base))) % 10)

class IdentidadBBVARegressionTests(SimpleTestCase):

    def run_case(self, numero='0000000123', banco='012', rfc='XAXX010101000', transform=lambda s: s, extra=''):
        c = clabe(banco)
        text = transform('Estado de Cuenta\nMAESTRA PYME BBVA\nNo. de Cuenta 0000000123\nR.F.C ' + rfc + '\nNo. Cuenta CLABE ' + c + '\n' + extra + '\nInformación Financiera')
        return m.validar_identidad_bbva_maestra_pyme(text, cuenta=SimpleNamespace(banco='bbva', numero_cuenta=numero), propia=SimpleNamespace(activa=True, empresa_rfc=rfc, clabe=c), rfc_fuente=rfc)

    def test_legacy_no_numerico(self):
        with self.assertRaises(ValueError):
            self.run_case(numero='abcdefghij0000000123')

    def test_clabe_otro_banco(self):
        with self.assertRaises(ValueError):
            self.run_case(banco='021')

    def test_rfc_enie_valido(self):
        self.assertTrue(self.run_case(rfc='AÑE010101AB1'))

    def test_cuenta_unicode_lookalike(self):
        with self.assertRaises(ValueError):
            self.run_case(transform=lambda t: t.replace('No. de Cuenta 0000000123', 'No. de Cuenta ０００００００１２３'))

    def test_formato_reconocido_sin_titulo_no_fallback(self):
        with self.assertRaises(ValueError):
            self.run_case(transform=lambda t: t.replace('Estado de Cuenta\n', ''))

    def test_segundo_rfc_malformado_rechazado(self):
        with self.assertRaises(ValueError):
            self.run_case(extra='R.F.C MALO')

    def test_cuenta_documental_valida(self):
        self.assertTrue(self.run_case())

    def test_cuenta_legada_valida_con_clabe_aprobada(self):
        self.assertTrue(self.run_case(numero='00741744000000000123'))

    def test_formato_distinto_deja_ruta_generica(self):
        self.assertFalse(self.run_case(transform=lambda t: t.replace('MAESTRA PYME BBVA', 'OTRO PRODUCTO')))

    def test_cuenta_no_admite_longitudes_arbitrarias(self):
        for n in ['00000000123', '1234567890000000123', '1234567890100000000123', '００７４１７４４０００００００００１２３', '']:
            with self.subTest(numero=n), self.assertRaises(ValueError):
                self.run_case(numero=n)

    def test_identidad_documental_incompleta_o_ambigua(self):
        changes = [lambda t: t.replace('R.F.C XAXX010101000', 'R.F.C XXX010101AAA'), lambda t: t.replace('R.F.C XAXX010101000', ''), lambda t: t.replace('No. de Cuenta 0000000123', 'No. de Cuenta 0000000124'), lambda t: t.replace('No. de Cuenta 0000000123', ''), lambda t: t.replace('No. Cuenta CLABE ' + clabe(), ''), lambda t: t.replace(clabe(), clabe()[:-1] + str((int(clabe()[-1]) + 1) % 10)), lambda t: t.replace('MAESTRA PYME BBVA', 'MAESTRA PYME BBVA\nMAESTRA PYME BBVA'), lambda t: t.replace('Estado de Cuenta', 'Estado de Cuenta\nEstado de Cuenta')]
        for i, fn in enumerate(changes):
            with self.subTest(case=i), self.assertRaises(ValueError):
                self.run_case(transform=fn)

    def test_campos_duplicados_incluso_identicos_o_vacios(self):
        for line in ['R.F.C XAXX010101000', 'No. de Cuenta 0000000123', 'No. Cuenta CLABE ' + clabe(), 'R.F.C', 'No. de Cuenta', 'No. Cuenta CLABE']:
            with self.subTest(line=line), self.assertRaises(ValueError):
                self.run_case(extra=line)

    def test_footer_no_suple_rfc_del_titular(self):
        with self.assertRaises(ValueError):
            self.run_case(transform=lambda t: t.replace('R.F.C XAXX010101000', '') + '\nR.F.C XAXX010101000')

    def test_catalogo_y_fuente_deben_acreditar_identidad(self):
        text = 'Estado de Cuenta\nMAESTRA PYME BBVA\nNo. de Cuenta 0000000123\nR.F.C XAXX010101000\nNo. Cuenta CLABE ' + clabe() + '\nInformación Financiera'
        account = SimpleNamespace(banco='bbva', numero_cuenta='0000000123')
        own = SimpleNamespace(activa=True, empresa_rfc='XAXX010101000', clabe=clabe())
        cases = [(SimpleNamespace(banco='amex', numero_cuenta='0000000123'), own, ''), (account, None, ''), (account, SimpleNamespace(activa=False, empresa_rfc=own.empresa_rfc, clabe=own.clabe), ''), (account, SimpleNamespace(activa=True, empresa_rfc='XXX010101AAA', clabe=own.clabe), ''), (account, SimpleNamespace(activa=True, empresa_rfc=own.empresa_rfc, clabe=clabe(numero='0000000124')), ''), (account, own, 'XXX010101AAA')]
        for i, (a, o, r) in enumerate(cases):
            with self.subTest(case=i), self.assertRaises(ValueError):
                m.validar_identidad_bbva_maestra_pyme(text, cuenta=a, propia=o, rfc_fuente=r)

    def test_wrapper_acepta_original_y_rechaza_sin_fallback(self):
        text = 'Estado de Cuenta\nMAESTRA PYME BBVA\nNo. de Cuenta 0000000123\nR.F.C XAXX010101000\nNo. Cuenta CLABE ' + clabe() + '\nInformación Financiera'
        a = SimpleNamespace(banco='bbva', numero_cuenta='0000000123')
        own = SimpleNamespace(activa=True, empresa_rfc='XAXX010101000', clabe=clabe())
        source = SimpleNamespace(rfc_empresa=own.empresa_rfc)
        with patch('pdfplumber.open') as pdf:
            page = pdf.return_value.__enter__.return_value.pages.__getitem__.return_value
            page.extract_text.return_value = text
            _validar_identidad_bancaria(a, source, b'%PDF-synthetic', 'estado.pdf', propia=own)
            page.extract_text.return_value = text.replace('R.F.C XAXX010101000', 'R.F.C XXX010101AAA')
            with self.assertRaises(IngestaFinancieraError):
                _validar_identidad_bancaria(a, source, b'%PDF-synthetic', 'estado.pdf', propia=own)
