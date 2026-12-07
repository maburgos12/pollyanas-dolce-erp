from datetime import date
from unittest.mock import patch

from django.test import TestCase

from reportes.services_reparto_historico import reparto_historico
from rentabilidad.services_resultado import leer_cierre_conciliado, resumen_cierre_mensual


class RepartoParcialConsumidoresTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        from reportes.tests_reparto_historico import RepartoHistoricoTests
        RepartoHistoricoTests.setUpTestData.__func__(cls)

    def setUp(self):
        self.client.force_login(self.user)
        self.cierre = leer_cierre_conciliado()

    def parcial(self, buckets, lineas):
        result = reparto_historico(buckets, lineas)
        result['parciales'] = [9]
        return result

    def test_mes_y_descarga_del_acumulado_tienen_alcances_distintos(self):
        self.cierre['parciales'] = [9]
        septiembre = resumen_cierre_mensual(self.cierre, date(2026, 9, 1))
        agosto = resumen_cierre_mensual(self.cierre, date(2026, 8, 1))
        self.assertTrue(septiembre['parcial'])
        self.assertFalse(agosto['parcial'])
        self.assertTrue(agosto['reparto_parcial'])
        self.assertEqual(septiembre['total']['utilidad'], agosto['total']['utilidad'])

    def test_lector_actual_sin_clave_conserva_vista_y_exportacion(self):
        self.cierre.pop('parciales', None)
        with patch('rentabilidad.views_rentabilidad.leer_cierre_conciliado', return_value=self.cierre):
            response = self.client.get('/rentabilidad/?periodo=2026-09')
        self.assertContains(response, '>Conciliado<', html=False)
        self.assertNotContains(response, 'Parcial · subtotal documentado')
        self.assertContains(response, '?export=reparto')
        self.assertEqual(self.client.get('/rentabilidad/?export=reparto').status_code, 200)

    def test_resumen_y_diagnostico_no_presentan_parcial_como_conciliado(self):
        self.cierre['parciales'] = [9]
        with patch('rentabilidad.views_rentabilidad.leer_cierre_conciliado', return_value=self.cierre):
            for tab in ('resumen', 'diagnostico'):
                response = self.client.get('/rentabilidad/?periodo=2026-09&tab='+tab)
                self.assertContains(response, 'Parcial · subtotal documentado')
                self.assertNotContains(response, '>Conciliado<', html=False)
                self.assertNotContains(response, '?export=reparto')
                self.assertNotContains(response, 'Ver reparto conciliado y descargar detalle')
                self.assertContains(response, 'Ver reparto y detalle por sucursal')
                self.assertContains(response, 'Bamoa')
            response = self.client.get('/rentabilidad/?periodo=2026-08')
            self.assertContains(response, '>Conciliado<', html=False)
            self.assertNotContains(response, '?export=reparto')

    def test_acumulados_y_exportadores_consumen_contrato_antes_del_lector_nuevo(self):
        with patch('reportes.services_reparto_historico.reparto_historico', side_effect=self.parcial):
            for url in ('/rentabilidad/?tab=reparto', '/reportes/estado-resultados/?year=2026'):
                response = self.client.get(url)
                self.assertContains(response, 'Parcial · subtotal documentado')
                self.assertContains(response, 'Acumulado parcial')
                self.assertNotContains(response, 'Total conciliado enero')
                self.assertNotContains(response, 'export=reparto')
            for url in ('/rentabilidad/?export=reparto', '/reportes/estado-resultados/?year=2026&export=reparto'):
                self.assertEqual(self.client.get(url).status_code, 409)

    def test_informe_mensual_conserva_marca_y_excluye_del_total_cerrado(self):
        self.cierre['parciales'] = [9]
        with patch('rentabilidad.services_resultado.leer_cierre_conciliado', return_value=self.cierre):
            response = self.client.get('/rentabilidad/reporte-mensual/?hasta=2026-09')
        self.assertEqual(response.status_code, 200)
        fila = next(f for f in response.context['filas'] if f['periodo']==date(2026,9,1))
        self.assertEqual(fila['alcance'], 'REPARTO_PARCIAL')
        self.assertIsNotNone(fila['financiero'])
        self.assertEqual(response.context['reporte']['meses_con_cierre'], 8)
        self.assertEqual(response.context['reporte']['financiero_total']['ventas'], 800)
        self.assertContains(response, 'Parcial · subtotal documentado')
