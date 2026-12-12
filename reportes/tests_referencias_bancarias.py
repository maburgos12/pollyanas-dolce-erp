import unittest
from reportes.services_referencias_bancarias import limpiar_pie_referencia


class TestLimpiarPieReferencia(unittest.TestCase):
    # 7 y 10 dígitos intactos (sin separador)
    def test_7_digitos_sin_separador(self):
        self.assertEqual(limpiar_pie_referencia('1234567'), '1234567')

    def test_10_digitos_sin_separador(self):
        self.assertEqual(limpiar_pie_referencia('1234567890'), '1234567890')

    # None
    def test_none_input(self):
        self.assertEqual(limpiar_pie_referencia(None), '')

    # Espacios externos
    def test_espacios_externos(self):
        self.assertEqual(limpiar_pie_referencia('  1234567  '), '1234567')

    def test_espacios_externos_con_separador(self):
        self.assertEqual(limpiar_pie_referencia('  1234567 | NO. REF. /  '), '1234567')

    # NO. REF. / para 7 y 10 dígitos
    def test_7_digitos_con_no_ref_slash(self):
        self.assertEqual(limpiar_pie_referencia('1234567|NO. REF. /'), '1234567')

    def test_10_digitos_con_no_ref_slash(self):
        self.assertEqual(limpiar_pie_referencia('1234567890|NO. REF. /'), '1234567890')

    # Cuatro prefijos (FM, DA, FE, FE) con cuerpo exacto
    def test_fm_prefix_7_digitos(self):
        ref = '1234567|FM BANCO DEL BAJIO, S.A., INSTITUCION DE BANCA MULTIPLE RECIBE LAS CONSULTAS, RECLAMACIONES O ACLARACIONES EN'
        self.assertEqual(limpiar_pie_referencia(ref), '1234567')

    def test_da_prefix_10_digitos(self):
        ref = '1234567890|DA BANCO DEL BAJIO, S.A., INSTITUCION DE BANCA MULTIPLE RECIBE LAS CONSULTAS, RECLAMACIONES O ACLARACIONES EN'
        self.assertEqual(limpiar_pie_referencia(ref), '1234567890')

    def test_fe_prefix_7_digitos(self):
        ref = '1234567|FE BANCO DEL BAJIO, S.A., INSTITUCION DE BANCA MULTIPLE RECIBE LAS CONSULTAS, RECLAMACIONES O ACLARACIONES EN'
        self.assertEqual(limpiar_pie_referencia(ref), '1234567')

    def test_fe_prefix_10_digitos(self):
        ref = '1234567890|FE BANCO DEL BAJIO, S.A., INSTITUCION DE BANCA MULTIPLE RECIBE LAS CONSULTAS, RECLAMACIONES O ACLARACIONES EN'
        self.assertEqual(limpiar_pie_referencia(ref), '1234567890')

    def test_fe_colon_prefix_7_digitos(self):
        ref = '1234567|FE: BANCO DEL BAJIO, S.A., INSTITUCION DE BANCA MULTIPLE RECIBE LAS CONSULTAS, RECLAMACIONES O ACLARACIONES EN'
        self.assertEqual(limpiar_pie_referencia(ref), '1234567')

    def test_fe_colon_prefix_10_digitos(self):
        ref = '1234567890|FE: BANCO DEL BAJIO, S.A., INSTITUCION DE BANCA MULTIPLE RECIBE LAS CONSULTAS, RECLAMACIONES O ACLARACIONES EN'
        self.assertEqual(limpiar_pie_referencia(ref), '1234567890')

    # Acentos normalizados
    def test_sufijo_con_acentos(self):
        ref = '1234567|fm bánco del bájio, s.a., institucion de banca multiple recibe las consultas, reclamaciones o aclaraciones en'
        self.assertEqual(limpiar_pie_referencia(ref), '1234567')

    # Minúsculas normalizadas
    def test_sufijo_minusculas(self):
        ref = '1234567|no. ref. /'
        self.assertEqual(limpiar_pie_referencia(ref), '1234567')

    # Espacios dobles colapsados
    def test_sufijo_espacios_dobles(self):
        ref = '1234567|NO.  REF.  /'
        self.assertEqual(limpiar_pie_referencia(ref), '1234567')

    def test_sufijo_espacios_multiples(self):
        ref = '1234567|no.   ref.   /'
        self.assertEqual(limpiar_pie_referencia(ref), '1234567')

    # Rechazar: letras en prefijo
    def test_letras_en_prefijo(self):
        ref = '123456A|NO. REF. /'
        self.assertEqual(limpiar_pie_referencia(ref), ref)

    def test_letras_mixtas_prefijo(self):
        ref = 'abc1234|NO. REF. /'
        self.assertEqual(limpiar_pie_referencia(ref), ref)

    # Rechazar: 6 dígitos
    def test_6_digitos(self):
        ref = '123456|NO. REF. /'
        self.assertEqual(limpiar_pie_referencia(ref), ref)

    # Rechazar: 8 dígitos
    def test_8_digitos(self):
        ref = '12345678|NO. REF. /'
        self.assertEqual(limpiar_pie_referencia(ref), ref)

    # Rechazar: 11 dígitos
    def test_11_digitos(self):
        ref = '12345678901|NO. REF. /'
        self.assertEqual(limpiar_pie_referencia(ref), ref)

    # Rechazar: otros sufijos
    def test_sufijo_invalido(self):
        ref = '1234567|INVALID'
        self.assertEqual(limpiar_pie_referencia(ref), ref)

    def test_sufijo_vacio(self):
        ref = '1234567|'
        self.assertEqual(limpiar_pie_referencia(ref), ref)

    # Rechazar: segundo separador
    def test_segundo_separador(self):
        ref = '1234567|NO. REF. /|extra'
        self.assertEqual(limpiar_pie_referencia(ref), ref)

    def test_multiples_separadores(self):
        ref = '1234567|NO. REF. /|more|data'
        self.assertEqual(limpiar_pie_referencia(ref), ref)

    # Rechazar: cola válida seguida de texto o dígitos
    def test_sufijo_mas_texto(self):
        ref = '1234567|NO. REF. / extra'
        self.assertEqual(limpiar_pie_referencia(ref), ref)

    def test_sufijo_mas_digitos(self):
        ref = '1234567|NO. REF. /123'
        self.assertEqual(limpiar_pie_referencia(ref), ref)

    def test_sufijo_casi_valido_falta_barra(self):
        ref = '1234567|NO. REF'
        self.assertEqual(limpiar_pie_referencia(ref), ref)

    # Casos sin separador (preservar entrada)
    def test_sin_separador_valido(self):
        ref = 'NO. REF. /'
        self.assertEqual(limpiar_pie_referencia(ref), ref)

    def test_sin_separador_texto_puro(self):
        ref = 'TEXTO ALEATORIO'
        self.assertEqual(limpiar_pie_referencia(ref), ref)

    # Prefijo válido pero sufijo inválido
    def test_prefijo_valido_sufijo_tipo_diferente(self):
        ref = '1234567|FM OTRO BANCO'
        self.assertEqual(limpiar_pie_referencia(ref), ref)

    # Prefijo con espacios internos (inválido)
    def test_prefijo_espacios_internos(self):
        ref = '123 456 7|NO. REF. /'
        self.assertEqual(limpiar_pie_referencia(ref), ref)

    # Rechazar dígitos árabes (7 caracteres) con sufijo válido
    def test_digitos_arabes_7(self):
        ref = '١٢٣٤٥٦٧|NO. REF. /'
        self.assertEqual(limpiar_pie_referencia(ref), ref)

    # Rechazar dígitos árabes (10 caracteres) con sufijo válido
    def test_digitos_arabes_10(self):
        ref = '١٢٣٤٥٦٧٨٩٠|NO. REF. /'
        self.assertEqual(limpiar_pie_referencia(ref), ref)

    # Rechazar dígitos fullwidth (7 caracteres) con sufijo válido
    def test_digitos_fullwidth_7(self):
        ref = '１２３４５６７|NO. REF. /'
        self.assertEqual(limpiar_pie_referencia(ref), ref)

    # Rechazar dígitos fullwidth (10 caracteres) con sufijo válido
    def test_digitos_fullwidth_10(self):
        ref = '１２３４５６７８９０|NO. REF. /'
        self.assertEqual(limpiar_pie_referencia(ref), ref)


if __name__ == '__main__':
    unittest.main()
