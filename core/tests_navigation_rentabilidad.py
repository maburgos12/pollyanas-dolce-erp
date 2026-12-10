"""Un solo árbol financiero; conserva alcance, periodo y enlaces normales."""
from urllib.parse import parse_qs, urlsplit

from django.test import SimpleTestCase

from core.navigation import _secciones_rentabilidad


class NavegacionRentabilidadTests(SimpleTestCase):
    def items(self, *, rentabilidad=True, reportes=True):
        items = []
        if rentabilidad:
            items.append({'url': '/rentabilidad/', 'label': 'Rentabilidad', 'submodule': 'rentabilidad', '_match_len': 0})
        if reportes:
            items.extend([{'url': '/reportes/estado-resultados/', 'submodule': 'estado_resultados'},
                          {'url': '/reportes/presupuesto-vs-real/', 'submodule': 'presupuesto_vs_real'}])
        return items

    def test_cinco_secciones_en_orden_mismo_mes_y_version(self):
        items = self.items()
        _secciones_rentabilidad(items, '/reportes/presupuesto-vs-real/?year=2027&month=2&version=ORIGINAL')
        self.assertEqual(len(items), 1)
        children = items[0]['children']
        self.assertEqual([c['label'] for c in children], ['Resumen', 'Resultados', 'Presupuesto vs. real',
                                                        'Precios y escenarios', 'Cierre y auditoría'])
        self.assertEqual([c['label'] for c in children if c['active']], ['Presupuesto vs. real'])
        for child in children:
            params = parse_qs(urlsplit(child['url']).query)
            self.assertEqual(params['version'], ['ORIGINAL'])
            self.assertTrue(params.get('periodo') == ['2027-02'] or
                            (params.get('year') == ['2027'] and params.get('month') == ['2']))

    def test_sin_permiso_de_reportes_no_agrega_destinos_de_reportes(self):
        items = self.items(reportes=False)
        _secciones_rentabilidad(items, '/rentabilidad/cierre/?periodo=2027-03')
        self.assertEqual([c['label'] for c in items[0]['children']],
                         ['Resumen', 'Precios y escenarios', 'Cierre y auditoría'])

    def test_reportes_sin_rentabilidad_conserva_accesos_existentes(self):
        items = self.items(rentabilidad=False)
        anterior = [dict(item) for item in items]
        _secciones_rentabilidad(items, '/reportes/estado-resultados/')
        self.assertEqual(items, anterior)

    def test_parametros_invalidos_no_se_propagan_a_enlaces(self):
        items = self.items()
        _secciones_rentabilidad(items, '/rentabilidad/?periodo=<script>&version=otra&sucursal=https://otro')
        for child in items[0]['children']:
            self.assertNotIn('script', child['url'])
            self.assertNotIn('otro', child['url'])

    def test_regresar_a_resumen_conserva_sucursal(self):
        items = self.items()
        _secciones_rentabilidad(items, '/rentabilidad/gestion-precios/?ejercicio=2027&mes=4&sucursal=3')
        self.assertEqual(parse_qs(urlsplit(items[0]['children'][0]['url']).query)['sucursal'], ['3'])
        self.assertEqual([c['label'] for c in items[0]['children'] if c['active']], ['Precios y escenarios'])
