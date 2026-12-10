from decimal import Decimal

from django.test import SimpleTestCase

from conciliacion.services.bbva_control_documental import (
    ControlDocumentalError,
    extraer_control_bbva_maestra,
    importe_a_decimal,
    resolver_direccion_n06,
    verificar_control_bbva_maestra,
)


def _palabra(text, x0, x1, top=535.79):
    return {"text": text, "x0": x0, "x1": x1, "top": top}


HEADER_CARGOS = _palabra("CARGOS", 377.19, 413.18, top=133.04)
HEADER_ABONOS = _palabra("ABONOS", 434.42, 470.41, top=133.04)


def _fila_n06(amount_x0, amount_x1, *, amount_text="4,844.71", top=535.79):
    return [
        _palabra("N06", 85.73, 100.77, top=top),
        _palabra("PAGO", 103.05, 126.75, top=top),
        _palabra(amount_text, amount_x0, amount_x1, top=top),
    ]


class ResolverDireccionN06Tests(SimpleTestCase):
    def test_campos_financieros_fuera_de_fila_no_son_otro_encabezado(self):
        words = [HEADER_CARGOS, HEADER_ABONOS, *_fila_n06(376, 408),
                 _palabra('Cargos', 300, 333, top=35), _palabra('Abonos', 300, 333, top=55)]
        self.assertEqual(resolver_direccion_n06(words, '4,844.71'), 'cargo')

    def test_importe_fuera_de_ambas_columnas_rechazado(self):
        with self.assertRaises(ControlDocumentalError):
            resolver_direccion_n06([HEADER_CARGOS, HEADER_ABONOS, *_fila_n06(50, 81)], '4,844.71')

    def test_coordenadas_no_finitas_rechazadas(self):
        with self.assertRaises(ControlDocumentalError):
            resolver_direccion_n06([HEADER_CARGOS, HEADER_ABONOS, *_fila_n06(float('nan'), 81)], '4,844.71')

    def test_importe_presente_solo_como_saldo_no_se_confunde(self):
        words = [HEADER_CARGOS, HEADER_ABONOS, *_fila_n06(376, 408, amount_text='100.00'),
                 _palabra('4,844.71', 485, 535)]
        with self.assertRaises(ControlDocumentalError):
            resolver_direccion_n06(words, '4,844.71')

    def test_importe_junto_a_cargos_es_cargo(self):
        words = [HEADER_CARGOS, HEADER_ABONOS, *_fila_n06(376.01, 407.93)]

        self.assertEqual(resolver_direccion_n06(words, "4,844.71"), "cargo")

    def test_importe_junto_a_abonos_es_abono(self):
        words = [HEADER_CARGOS, HEADER_ABONOS, *_fila_n06(433.0, 464.9, amount_text="335.00")]

        self.assertEqual(resolver_direccion_n06(words, "335.00"), "abono")

    def test_sin_encabezados_falla_cerrado(self):
        words = [*_fila_n06(376.01, 407.93)]

        with self.assertRaises(ControlDocumentalError):
            resolver_direccion_n06(words, "4,844.71")

    def test_encabezados_repetidos_falla_cerrado(self):
        words = [HEADER_CARGOS, HEADER_ABONOS, HEADER_CARGOS, *_fila_n06(376.01, 407.93)]

        with self.assertRaises(ControlDocumentalError):
            resolver_direccion_n06(words, "4,844.71")

    def test_sin_fila_n06_falla_cerrado(self):
        words = [HEADER_CARGOS, HEADER_ABONOS]

        with self.assertRaises(ControlDocumentalError):
            resolver_direccion_n06(words, "4,844.71")

    def test_importe_ambiguo_en_dos_filas_n06_falla_cerrado(self):
        fila_1 = _fila_n06(376.01, 407.93, amount_text="100.00", top=535.79)
        fila_2 = _fila_n06(433.0, 464.9, amount_text="100.00", top=600.0)
        words = [HEADER_CARGOS, HEADER_ABONOS, *fila_1, *fila_2]

        with self.assertRaises(ControlDocumentalError):
            resolver_direccion_n06(words, "100.00")

    def test_importe_duplicado_en_la_misma_fila_falla_cerrado(self):
        top = 535.79
        words = [
            HEADER_CARGOS,
            HEADER_ABONOS,
            _palabra("N06", 85.73, 100.77, top=top),
            _palabra("4,844.71", 200.0, 231.9, top=top),
            _palabra("4,844.71", 376.01, 407.93, top=top),
        ]

        with self.assertRaises(ControlDocumentalError):
            resolver_direccion_n06(words, "4,844.71")

    def test_distancia_empatada_falla_cerrado(self):
        cargos = _palabra("CARGOS", 300.0, 336.0, top=133.0)
        abonos = _palabra("ABONOS", 400.0, 436.0, top=133.0)
        words = [cargos, abonos, *_fila_n06(358.0, 378.0, amount_text="50.00")]

        with self.assertRaises(ControlDocumentalError):
            resolver_direccion_n06(words, "50.00")

    def test_importe_casi_en_division_de_columnas_es_ambiguo(self):
        words = [_palabra('CARGOS', 300, 336, top=133),
                 _palabra('ABONOS', 400, 436, top=133),
                 *_fila_n06(358.1, 378.1, amount_text='50.00')]
        with self.assertRaises(ControlDocumentalError):
            resolver_direccion_n06(words, '50.00')


class ExtraerControlBBVAMaestraTests(SimpleTestCase):
    def test_cabecera_original_con_otro_campo_en_la_misma_linea(self):
        text = ('Saldo Promedio 1,969,983.58 Saldo de Liquidación Inicial 1,990,980.09\n'
                'Tasa Bruta Anual % 0.000 Depósitos / Abonos (+) 15 780,102.93\n'
                'Saldo Promedio Gravable 1,969,983.58 Retiros / Cargos (-) 18 623,672.24\n'
                'Intereses a Favor (+) 0.00 Saldo Final (+) 2,147,410.78\n')
        self.assertEqual(extraer_control_bbva_maestra(text).cargos_total, Decimal('623672.24'))
        with self.assertRaises(ControlDocumentalError):
            extraer_control_bbva_maestra(text + 'Retiros / Cargos (-) 18 MAL\n')

    def test_extrae_los_cuatro_controles(self):
        texto = (
            "Estado de Cuenta\n"
            "Retiros / Cargos (-) 18 623,672.24\n"
            "Depósitos / Abonos (+) 15 780,102.93\n"
            "Saldo de Liquidación Inicial 1,990,980.09\n"
            "Saldo Final (+) 2,147,410.78\n"
        )

        control = extraer_control_bbva_maestra(texto)

        self.assertEqual(control.cargos_count, 18)
        self.assertEqual(control.cargos_total, Decimal("623672.24"))
        self.assertEqual(control.abonos_count, 15)
        self.assertEqual(control.abonos_total, Decimal("780102.93"))
        self.assertEqual(control.saldo_inicial, Decimal("1990980.09"))
        self.assertEqual(control.saldo_final, Decimal("2147410.78"))

    def test_control_ausente_falla_cerrado(self):
        texto = "Estado de Cuenta sin controles reconocibles\n"

        with self.assertRaises(ControlDocumentalError):
            extraer_control_bbva_maestra(texto)

    def test_control_duplicado_falla_cerrado(self):
        texto = (
            "Retiros / Cargos (-) 18 623,672.24\n"
            "Retiros / Cargos (-) 18 623,672.24\n"
            "Depósitos / Abonos (+) 15 780,102.93\n"
            "Saldo de Liquidación Inicial 1,990,980.09\n"
            "Saldo Final (+) 2,147,410.78\n"
        )

        with self.assertRaises(ControlDocumentalError):
            extraer_control_bbva_maestra(texto)

    def test_control_malformado_falla_cerrado(self):
        texto = (
            "Retiros / Cargos (-) 18 623,672.2A\n"
            "Depósitos / Abonos (+) 15 780,102.93\n"
            "Saldo de Liquidación Inicial 1,990,980.09\n"
            "Saldo Final (+) 2,147,410.78\n"
        )

        with self.assertRaises(ControlDocumentalError):
            extraer_control_bbva_maestra(texto)


class VerificarControlBBVAMaestraTests(SimpleTestCase):
    def setUp(self):
        self.control = extraer_control_bbva_maestra(
            "Retiros / Cargos (-) 18 623,672.24\n"
            "Depósitos / Abonos (+) 15 780,102.93\n"
            "Saldo de Liquidación Inicial 1,990,980.09\n"
            "Saldo Final (+) 2,147,410.78\n"
        )

    def test_controles_consistentes_no_lanza(self):
        cargos = [Decimal("4844.71")] * 17 + [Decimal("623672.24") - Decimal("4844.71") * 17]
        abonos = [Decimal("52006.86")] * 14 + [Decimal("52006.89")]
        self.assertEqual(len(cargos), 18)
        self.assertEqual(sum(cargos), Decimal("623672.24"))
        self.assertEqual(sum(abonos), Decimal("780102.93"))

        verificar_control_bbva_maestra(control=self.control, cargos=cargos, abonos=abonos)

    def test_conteo_de_cargos_incorrecto_falla_cerrado(self):
        cargos = [Decimal("623672.24")]
        abonos = [Decimal("780102.93")]

        with self.assertRaises(ControlDocumentalError):
            verificar_control_bbva_maestra(control=self.control, cargos=cargos, abonos=abonos)

    def test_suma_de_abonos_incorrecta_falla_cerrado(self):
        cargos = [Decimal("623672.24")] + [Decimal("0")] * 17
        abonos = [Decimal("780102.92")] + [Decimal("0")] * 14

        with self.assertRaises(ControlDocumentalError):
            verificar_control_bbva_maestra(control=self.control, cargos=cargos, abonos=abonos)

    def test_saldo_inicial_mas_abonos_menos_cargos_no_cuadra_falla_cerrado(self):
        control = extraer_control_bbva_maestra(
            "Retiros / Cargos (-) 1 100.00\n"
            "Depósitos / Abonos (+) 1 100.00\n"
            "Saldo de Liquidación Inicial 1,000.00\n"
            "Saldo Final (+) 999.00\n"
        )

        with self.assertRaises(ControlDocumentalError):
            verificar_control_bbva_maestra(control=control, cargos=[Decimal("100.00")], abonos=[Decimal("100.00")])

    def test_precision_decimal_exacta(self):
        self.assertEqual(importe_a_decimal("1,990,980.09"), Decimal("1990980.09"))
        self.assertNotEqual(importe_a_decimal("1,990,980.09"), 1990980.09)
