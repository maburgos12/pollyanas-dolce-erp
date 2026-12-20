"""Cortes financieros sintéticos: idempotencia, cobertura y revisión independiente."""
from datetime import date
from decimal import Decimal
from uuid import uuid4
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError
from django.test import TestCase

from reportes.models import AreaPresupuesto, RubroPresupuesto, LineaPresupuestoMensual
from .models import EscenarioRentabilidad, RevisionCierreRentabilidad
from rentabilidad.tests_referencia_presupuesto import libro_sintetico
from rentabilidad.services_referencia_presupuesto import leer_referencia, guardar_referencia


class CierreNativoTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.autor = get_user_model().objects.create_superuser('cierre_autor', password='fixture')
        cls.auditor = get_user_model().objects.create_superuser('cierre_auditor', password='fixture')
        cls.ref = guardar_referencia(cls.autor, ejercicio=2027, version='ORIGINAL',
            documento=leer_referencia(libro_sintetico(), ejercicio=2027))
        cls.periodo = date(2027, 2, 1)

    def linea(self, *, area='administracion', monto='10', real='8', fuente='MANUAL:comprobante'):
        a, _ = AreaPresupuesto.objects.get_or_create(codigo=area, defaults={'nombre': area})
        r = RubroPresupuesto.objects.create(area=a, concepto='Concepto sintético', tipo='EGRESO')
        return LineaPresupuestoMensual.objects.create(rubro=r, periodo=self.periodo,
            version='ORIGINAL', monto_presupuesto=Decimal(monto),
            monto_real=None if real is None else Decimal(real), fuente_real=fuente)

    def preparar(self):
        from rentabilidad.services_cierre_nativo import preparar_cierre
        return preparar_cierre(self.autor, periodo=self.periodo, referencia_id=self.ref.pk)

    def test_reintento_recupera_revision_y_cambio_crea_sucesora(self):
        l = self.linea()
        uno = self.preparar()
        self.assertEqual(self.preparar().pk, uno.pk)
        l.monto_real = Decimal('9'); l.save()
        dos = self.preparar()
        self.assertNotEqual(uno.pk, dos.pk)
        self.assertEqual(dos.anterior_id, uno.pk)
        uno.refresh_from_db()
        self.assertEqual(uno.contenido['lineas'][0]['real_documentado'], '8.00')

    def test_revision_no_admite_actualizar_ni_borrar(self):
        r = self.preparar()
        with self.assertRaises(ValidationError): r.save()
        with self.assertRaises(ValidationError): type(r).objects.filter(pk=r.pk).update(digest='0'*64)
        with self.assertRaises(ValidationError): r.delete()

    def test_mismo_autor_no_dictamina(self):
        from rentabilidad.services_cierre_nativo import registrar_acto
        r = self.preparar()
        with self.assertRaises(ValidationError):
            registrar_acto(self.autor, revision_id=r.pk, tipo='AUDITORIA', resultado='APROBADO',
                motivo='No debe autoaprobar', intento=uuid4(), digest_esperado=r.digest)

    def test_incompleto_no_publica_aunque_tenga_dictamen(self):
        from rentabilidad.services_cierre_nativo import registrar_acto
        self.linea(real=None, fuente='')
        r = self.preparar()
        registrar_acto(self.auditor, revision_id=r.pk, tipo='AUDITORIA', resultado='APROBADO',
            motivo='Se revisa el corte parcial', intento=uuid4(), digest_esperado=r.digest)
        with self.assertRaises(ValidationError):
            registrar_acto(self.autor, revision_id=r.pk, tipo='PUBLICACION', resultado='APROBADO',
                motivo='No debe publicar completo', intento=uuid4(), digest_esperado=r.digest)
        self.assertFalse(r.contenido['completo'])
        self.assertIsNone(r.contenido['resultado_operativo_real'])

    def test_cambio_de_fuente_invalida_dictamen_tardio(self):
        from rentabilidad.services_cierre_nativo import registrar_acto
        l = self.linea()
        r = self.preparar()
        l.monto_real = Decimal('7'); l.save()
        with self.assertRaises(ValidationError):
            registrar_acto(self.auditor, revision_id=r.pk, tipo='AUDITORIA', resultado='APROBADO',
                motivo='Fuente cambió', intento=uuid4(), digest_esperado=r.digest)

    def test_permiso_revocado_no_crea_revision(self):
        from django.core.exceptions import PermissionDenied
        from rentabilidad.services_cierre_nativo import preparar_cierre
        user = get_user_model().objects.create_user('sin_acceso')
        with self.assertRaises(PermissionDenied):
            preparar_cierre(user, periodo=self.periodo, referencia_id=self.ref.pk)

    def test_vista_y_post_progresivo_conservan_corte(self):
        from django.urls import reverse
        self.client.force_login(self.autor)
        url = reverse('rentabilidad_cierre_nativo')
        self.assertEqual(self.client.get(url).status_code, 200)
        response = self.client.post(url, {'accion': 'preparar', 'periodo': '2027-02',
            'referencia': self.ref.pk}, HTTP_ACCEPT='application/json')
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.json()['ok'])
        self.assertIn('Corte parcial', response.json()['html'])
        self.assertEqual(self.client.get(url+'?revision=invalida').status_code, 404)

    def test_presupuesto_no_conciliado_no_se_certifica_por_tener_fuentes(self):
        l = self.linea()
        r = self.preparar()
        self.assertFalse(r.contenido['completo'])
        self.assertTrue(any(not c['aprobado'] for c in r.contenido['controles']))

    def captura_con_fondos(self, cambios=None):
        from rentabilidad.services_conciliacion_fuentes import leer_conciliacion
        from rentabilidad.services_cierre_nativo import _capturar
        data = leer_conciliacion(self.periodo, 'ORIGINAL')
        valores = {'ingresos': '100', 'costos': '30', 'operacion': '20',
                   'intereses': '5', 'isr': '4', 'capital': '3', 'capex_equipo': '2'}
        for fondo in data['fondos']:
            if fondo['clave'] in valores:
                fondo.update(lineas=1, origen=Decimal(valores[fondo['clave']]),
                             real_documentado=Decimal(valores[fondo['clave']]), reales_pendientes=0)
            fondo.update((cambios or {}).get(fondo['clave'], {}))
        with patch('rentabilidad.services_cierre_nativo.leer_conciliacion', return_value=data):
            return _capturar(self.periodo, self.ref)[1]

    def test_pendiente_con_subtotal_conserva_resultados_sin_certificar_cierre(self):
        contenido = self.captura_con_fondos({'operacion': {'lineas': 2, 'reales_pendientes': 1}})
        self.assertEqual(Decimal(contenido['resultado_operativo_real']), Decimal('50'))
        self.assertEqual(Decimal(contenido['resultado_despues_isr_real']), Decimal('41'))
        self.assertEqual(Decimal(contenido['flujo_despues_deuda_real']), Decimal('36'))
        self.assertTrue(contenido['resultados_parciales'])
        self.assertFalse(contenido['completo'])
        self.assertIn('operacion: 1 reales pendientes', contenido['pendientes'])

    def test_intereses_desconocidos_no_borran_resultado_operativo(self):
        contenido = self.captura_con_fondos({'intereses': {'real_documentado': None, 'reales_pendientes': 1}})
        self.assertEqual(Decimal(contenido['resultado_operativo_real']), Decimal('50'))
        self.assertIsNone(contenido['resultado_despues_isr_real'])
        self.assertIsNone(contenido['flujo_despues_deuda_real'])

    def test_fondo_operativo_desconocido_no_se_convierte_en_cero(self):
        contenido = self.captura_con_fondos({'costos': {'real_documentado': None, 'reales_pendientes': 1}})
        self.assertIsNone(contenido['resultado_operativo_real'])
        self.assertIsNone(contenido['resultado_despues_isr_real'])

    def test_cero_documentado_participa_en_el_resultado(self):
        contenido = self.captura_con_fondos({'costos': {'real_documentado': Decimal('0')}})
        self.assertEqual(Decimal(contenido['resultado_operativo_real']), Decimal('80'))

    def test_otros_periodos_no_usan_el_lector_canonico_de_octubre(self):
        with patch('rentabilidad.services_resultado.resultado_operativo_documentado') as mocked:
            contenido = self.captura_con_fondos()
        mocked.assert_not_called()
        self.assertIsNone(contenido.get('resultado_operativo_documentado'))

    def test_navegacion_y_resumen_conservan_la_misma_revision(self):
        from core.navigation import build_nav_groups
        from urllib.parse import parse_qs, urlsplit
        from django.urls import reverse
        revision = self.preparar()
        path = reverse('rentabilidad_cierre_nativo')+'?revision='+str(revision.pk)
        groups = build_nav_groups(self.autor, path)
        sections = next(g['active_sections'] for g in groups if g['key'] == 'direccion')
        self.assertEqual(len(sections), 4)
        for section in sections:
            params = parse_qs(urlsplit(section['url']).query)
            self.assertEqual(params['revision'], [str(revision.pk)])
            self.assertEqual(params['digest'], [revision.digest])
        self.client.force_login(self.autor)
        resumen = self.client.get(sections[0]['url'])
        self.assertEqual(resumen.status_code, 200)
        self.assertEqual(resumen.context['corte_revision_id'], revision.pk)
        self.assertContains(resumen, 'aria-label="Apartados de rentabilidad"')

    def test_get_planeacion_redirige_sin_escrituras_y_conserva_parametros(self):
        from django.urls import reverse
        self.client.force_login(self.autor)
        url = reverse('rentabilidad_planeacion_integral')
        revisions = RevisionCierreRentabilidad.objects.count()
        escenarios = EscenarioRentabilidad.objects.count()
        # periodo=2026-11 debe conservarse; params desconocidos deben caer
        response = self.client.get(url + '?periodo=2026-11&version=ORIGINAL&sucursal=3&extra=no')
        self.assertEqual(response.status_code, 302)
        self.assertEqual(response['Location'], reverse('rentabilidad_dashboard') +
                         '?periodo=2026-11&version=ORIGINAL&sucursal=3')
        self.assertEqual(RevisionCierreRentabilidad.objects.count(), revisions)
        self.assertEqual(EscenarioRentabilidad.objects.count(), escenarios)

    def test_get_planeacion_periodo_invalido_no_falla(self):
        from django.urls import reverse
        self.client.force_login(self.autor)
        url = reverse('rentabilidad_planeacion_integral')
        # periodo inválido cae silenciosamente; no genera redirect externo ni error 500
        response = self.client.get(url + '?periodo=no-es-fecha&sucursal=abc')
        self.assertEqual(response.status_code, 302)
        self.assertEqual(response['Location'], reverse('rentabilidad_dashboard'))

    def test_post_preparar_planeacion_fue_retirado_sin_crear_revision(self):
        from django.urls import reverse
        self.client.force_login(self.autor)
        count = RevisionCierreRentabilidad.objects.count()
        response = self.client.post(reverse('rentabilidad_planeacion_integral'), {'accion': 'preparar'})
        self.assertEqual(response.status_code, 410)
        self.assertEqual(RevisionCierreRentabilidad.objects.count(), count)

    def test_post_guardar_plan_planeacion_fue_retirado_sin_crear_escenario(self):
        from django.urls import reverse
        self.client.force_login(self.autor)
        count = EscenarioRentabilidad.objects.count()
        response = self.client.post(reverse('rentabilidad_planeacion_integral'), {'accion': 'guardar_plan'})
        self.assertEqual(response.status_code, 410)
        self.assertEqual(EscenarioRentabilidad.objects.count(), count)

    def test_post_planeacion_xhr_devuelve_json_410(self):
        from django.urls import reverse
        self.client.force_login(self.autor)
        response = self.client.post(reverse('rentabilidad_planeacion_integral'), {'accion': 'autorizar'},
                                    HTTP_X_REQUESTED_WITH='XMLHttpRequest')
        self.assertEqual(response.status_code, 410)
        self.assertEqual(response.json(), {'ok': False, 'toast': 'Esta funcion fue retirada'})

    def test_retiro_conserva_revision_y_digest_del_corte_existente(self):
        from django.urls import reverse
        from urllib.parse import parse_qs, urlsplit
        self.client.force_login(self.autor)
        revision = self.preparar()
        count = RevisionCierreRentabilidad.objects.count()
        response = self.client.get(reverse("rentabilidad_planeacion_integral"),
            {"revision": revision.pk, "digest": revision.digest})
        self.assertEqual(response.status_code, 302)
        self.assertEqual(parse_qs(urlsplit(response["Location"]).query),
            {"revision": [str(revision.pk)], "digest": [revision.digest]})
        self.assertEqual(RevisionCierreRentabilidad.objects.count(), count)

    def test_retiro_conserva_autenticacion_y_permiso_de_lectura(self):
        from django.urls import reverse
        url = reverse("rentabilidad_planeacion_integral")
        self.assertEqual(self.client.get(url).status_code, 302)
        sin_acceso = get_user_model().objects.create_user("retiro_sin_acceso")
        self.client.force_login(sin_acceso)
        self.assertEqual(self.client.get(url).status_code, 403)


class CierreOctubrePuntoTests(TestCase):
    periodo = date(2026, 10, 1)

    @classmethod
    def setUpTestData(cls):
        from reportes.models import ReglaFuenteRubro
        from .services_presupuesto_erp import digest, guardar_base, leer_base

        cls.autor = get_user_model().objects.create_superuser('point_autor', password='fixture')
        area, _ = AreaPresupuesto.objects.get_or_create(codigo='resultados', defaults={'nombre': 'Resultados'})
        for concepto, tipo, presupuesto, real, source in [
            ('Ventas de prueba', RubroPresupuesto.TIPO_INGRESO, '120', '900', 'VENTA_POS'),
            ('Costos de prueba', RubroPresupuesto.TIPO_COSTO, '35', '800', 'COSTO_REVENTA'),
        ]:
            rubro = RubroPresupuesto.objects.create(area=area, concepto=concepto, tipo=tipo)
            ReglaFuenteRubro.objects.create(rubro=rubro, tipo_fuente=source)
            LineaPresupuestoMensual.objects.create(
                rubro=rubro, periodo=cls.periodo, version='ORIGINAL',
                monto_presupuesto=Decimal(presupuesto), monto_real=Decimal(real),
                fuente_real=f'AUTO:{source}',
            )
        cls.ref = guardar_base(cls.autor, ejercicio=2026, version='ORIGINAL',
                               esperado=digest(leer_base(ejercicio=2026, version='ORIGINAL')))

    def _fuente(self, **cambios):
        return dict({
            'disponible': True, 'pendientes': [], 'pendientes_cobertura': [],
            'ventas_netas': Decimal('100.00'), 'costo_variable': Decimal('30.00'),
            'gasto_fijo_comercial': Decimal('20.00'), 'costos_centrales': Decimal('10.00'),
            'subtotal': Decimal('40.00'),
            'por_sucursal': [{'sucursal_id': 1, 'ventas_netas': Decimal('100.00')}],
            'fuentes': ['V2_FACT'], 'alcance': 'Perímetro sintético de prueba.',
        }, **cambios)

    def _preparar(self, fuente):
        from .services_cierre_nativo import preparar_cierre
        with patch('rentabilidad.services_resultado.resultado_operativo_documentado', return_value=fuente):
            return preparar_cierre(self.autor, periodo=self.periodo, referencia_id=self.ref.pk)

    def test_suma_el_real_canonico_y_conserva_el_presupuesto_de_los_controles(self):
        r = self._preparar(self._fuente())
        fondos = {f['clave']: f for f in r.contenido['fondos']}
        self.assertEqual(Decimal(fondos['ingresos']['origen']), Decimal('120'))
        self.assertEqual(Decimal(fondos['costos']['origen']), Decimal('35'))
        self.assertEqual(fondos['ingresos']['real_documentado'], '100.00')
        self.assertEqual(fondos['costos']['real_documentado'], '30.00')
        self.assertEqual(r.contenido['resultado_operativo_real'], '40.00')
        self.assertTrue(all(c['aprobado'] for c in r.contenido['controles']))
        self.assertNotIn('Las partidas del mes cambiaron respecto de la base ERP aprobada', r.contenido['pendientes'])
        self.assertEqual(r.manifiesto['resultado_operativo_documentado'], r.contenido['resultado_operativo_documentado'])
        self.assertEqual(len(r.manifiesto['excluidas']), 2)
        self.assertFalse(r.contenido['completo'])

        from django.urls import reverse

        self.client.force_login(self.autor)
        response = self.client.get(reverse('rentabilidad_dashboard'), {'revision':r.pk, 'digest':r.digest})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.context['corte_resultados']['resultado_operativo_real'], Decimal('40.00'))
        self.assertContains(response, 'Parcial · subtotal documentado')

    def test_presupuesto_sin_gasto_no_exige_captura_ni_cambia_el_real_point(self):
        from .services_presupuesto_erp import digest, guardar_base, leer_base

        area, _ = AreaPresupuesto.objects.get_or_create(
            codigo='gastos-venta', defaults={'nombre': 'Gastos de venta'})
        rubro = RubroPresupuesto.objects.create(area=area, concepto='Computadora', tipo=RubroPresupuesto.TIPO_EGRESO)
        linea = LineaPresupuestoMensual.objects.create(
            rubro=rubro, periodo=self.periodo, version='ORIGINAL', monto_presupuesto=Decimal('250'))
        self.ref = guardar_base(self.autor, ejercicio=2026, version='ORIGINAL',
                                esperado=digest(leer_base(ejercicio=2026, version='ORIGINAL')))
        revision = self._preparar(self._fuente())
        fila = next(f for f in revision.contenido['lineas'] if f['id'] == linea.pk)
        self.assertEqual(fila['estado_real'], 'REFERENCIA_PRESUPUESTARIA_SIN_REAL')
        self.assertIsNone(fila['real_documentado'])
        self.assertEqual(revision.contenido['resultado_operativo_real'], '40.00')
        self.assertFalse(any(p.startswith('gastos-venta:') for p in revision.contenido['pendientes']))

    def test_una_incidencia_real_bloquea_aunque_no_tenga_partida_de_presupuesto(self):
        fuente = {
            'origen': 'POINT_TRANSFERENCIA', 'registro_id': 58572, 'concepto': 'Limpieza',
            'sucursal_id': 19, 'monto_original': None, 'detalle': 'Recepción por verificar',
            'soporte': {'incidencias_point': [(58572, 'RECEPCION_SIN_VALOR_UNICO')]},
        }
        with patch('reportes.services_rentabilidad_mensual.leer_costos_mensuales',
                   return_value={'pendientes': [fuente]}):
            revision = self._preparar(self._fuente())

        self.assertFalse(revision.contenido['completo'])
        self.assertEqual(revision.contenido['resultado_operativo_real'], '40.00')
        self.assertIn('1 registros o fuentes operativas por conciliar', revision.contenido['pendientes'])
        evidencia, = revision.contenido['revision_gastos']['fuentes']
        self.assertEqual(evidencia['registro_id'], 58572)
        self.assertEqual(evidencia['incidencias'], [[58572, 'RECEPCION_SIN_VALOR_UNICO']])

    def test_bloquea_ventas_no_conciliadas_y_no_asume_cero(self):
        mensaje = 'Ventas Point no concilian por sucursal contra la fuente fiscal del mes.'
        r = self._preparar(self._fuente(disponible=False, pendientes=[mensaje],
            ventas_netas=None, costo_variable=None, subtotal=None, por_sucursal=[]))
        self.assertIn(mensaje, r.contenido['pendientes'])
        self.assertIsNone(r.contenido['resultado_operativo_real'])
        self.assertFalse(r.contenido['completo'])
        self.assertIsNone(r.contenido['resultado_operativo_documentado']['ventas_netas'])

    def test_cambia_el_digest_si_cambia_el_perimetro(self):
        r = self._preparar(self._fuente())
        self.assertEqual(self._preparar(self._fuente()).pk, r.pk)
        s = self._preparar(self._fuente(por_sucursal=[{'sucursal_id': 2, 'ventas_netas': Decimal('100.00')}]))
        self.assertNotEqual(s.digest, r.digest)
        self.assertEqual(s.anterior_id, r.pk)

    def test_presupuesto_cambiado_se_detecta_en_la_linea_de_control(self):
        LineaPresupuestoMensual.objects.filter(periodo=self.periodo, rubro__tipo='INGRESO').update(
            monto_presupuesto=Decimal('121'))
        r = self._preparar(self._fuente())
        self.assertIn('Los importes o naturalezas cambiaron respecto de la base ERP aprobada', r.contenido['pendientes'])
        self.assertFalse(r.contenido['completo'])

    def test_lector_point_concilia_venta_por_sucursal_y_conserva_costo_cedis(self):
        from types import SimpleNamespace
        from core.models import Sucursal
        from reportes.models import FactVentaDiaria
        from .services_resultado import resultado_operativo_documentado

        tienda = Sucursal.objects.create(codigo='OCT-TEST-VENTA', nombre='Tienda de prueba')
        cedis = Sucursal.objects.create(codigo='OCT-TEST-CEDIS', nombre='Almacén de prueba')
        fact = FactVentaDiaria.objects.create(
            fecha=self.periodo.replace(day=12), sucursal=tienda, producto_clave='TEST-1', producto_nombre='Muestra',
            source_kind='V2_FACT', cantidad=1, venta_neta=100, venta_total=100, costo_estimado=25,
            metadata={'costing': {'source':'producto_costo_operativo_mensual', 'period':self.periodo.isoformat()}},
        )
        registros = [
            SimpleNamespace(sucursal_id=tienda.pk, sucursal=tienda,
                ventas_netas=Decimal('100'), costo_variable_total=Decimal('25'),
                gasto_fijo_total=Decimal('20'), utilidad_operativa=Decimal('55'),
                en_perimetro_ventas=True, en_perimetro_fuente=True,
                costos_pendientes=[], fuente_gastos_incompleta=False),
            SimpleNamespace(sucursal_id=cedis.pk, sucursal=cedis,
                ventas_netas=Decimal('0'), costo_variable_total=Decimal('5'),
                gasto_fijo_total=Decimal('0'), utilidad_operativa=Decimal('-5'),
                en_perimetro_ventas=False, en_perimetro_fuente=True,
                costos_pendientes=[], fuente_gastos_incompleta=True),
        ]
        costos = {'resultado': {'central_registrado': Decimal('10')}, 'sucursales_centrales': {cedis.pk}}
        with patch('rentabilidad.services_resultado.registros_del_mes', return_value=registros):
            corte = resultado_operativo_documentado(self.periodo, costos)
            self.assertEqual(corte['ventas_netas'], Decimal('100'))
            self.assertEqual(corte['costo_variable'], Decimal('30'))
            self.assertEqual(corte['subtotal'], Decimal('40'))
            self.assertFalse(corte['pendientes_cobertura'])
            FactVentaDiaria.objects.filter(pk=fact.pk).update(venta_neta=Decimal('101'))
            self.assertIsNone(resultado_operativo_documentado(self.periodo, costos)['subtotal'])


class CierreNoviembrePuntoTests(CierreOctubrePuntoTests):
    periodo = date(2026, 11, 1)

    def test_costo_faltante_impide_cerrar_noviembre(self):
        mensaje = '1 sucursal(es) con costos pendientes del mes.'
        revision = self._preparar(self._fuente(disponible=False, pendientes=[mensaje],
            ventas_netas=None, costo_variable=None, subtotal=None, por_sucursal=[]))
        self.assertIn(mensaje, revision.contenido['pendientes'])
        self.assertFalse(revision.contenido['completo'])
        self.assertIsNone(revision.contenido['resultado_operativo_real'])

    def test_diciembre_no_usa_el_lector_canonico(self):
        from .services_cierre_nativo import _capturar

        with patch('rentabilidad.services_resultado.resultado_operativo_documentado') as mocked:
            _, contenido = _capturar(date(2026, 12, 1), self.ref)
        mocked.assert_not_called()
        self.assertIsNone(contenido.get('resultado_operativo_documentado'))

    def test_version_revisado_no_usa_el_lector_canonico(self):
        from .services_cierre_nativo import _capturar
        from .services_presupuesto_erp import digest, guardar_base, leer_base

        for linea in LineaPresupuestoMensual.objects.filter(periodo=self.periodo, version='ORIGINAL'):
            linea.pk = None
            linea.version = 'REVISADO'
            linea.save()
        ref_revisado = guardar_base(self.autor, ejercicio=2026, version='REVISADO',
            esperado=digest(leer_base(ejercicio=2026, version='REVISADO')))
        with patch('rentabilidad.services_resultado.resultado_operativo_documentado') as mocked:
            _, contenido = _capturar(self.periodo, ref_revisado)
        mocked.assert_not_called()
        self.assertIsNone(contenido.get('resultado_operativo_documentado'))
