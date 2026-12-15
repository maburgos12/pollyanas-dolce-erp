"""Carga inicial autorizada, no duplicación y cálculo financiero con datos sintéticos."""
from datetime import date
from decimal import Decimal as D
from uuid import uuid4

from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError
from django.test import TestCase, TransactionTestCase

from reportes.models import AreaPresupuesto, RubroPresupuesto, LineaPresupuestoMensual
from reportes.services_presupuesto_nativo import FILAS, naturaleza, planificar_semilla, aplicar_semilla
from rentabilidad.services_historial import digest
from rentabilidad.services_referencia_presupuesto import leer_referencia, guardar_referencia, COL_GENERAL
from rentabilidad.tests_referencia_presupuesto import libro_sintetico


class PresupuestoNativoTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.user = get_user_model().objects.create_superuser('semilla_autor', password='fixture')
        cls.auditor = get_user_model().objects.create_superuser('semilla_auditor', password='fixture')
        cls.ref = guardar_referencia(cls.user, ejercicio=2027, version='ORIGINAL',
            documento=leer_referencia(libro_sintetico(), ejercicio=2027))

    def semilla(self):
        return {'schema':'semilla-presupuesto-nativo/1','exercise':2027,'currency':'MXN',
            'source':{'sha256_before':self.ref.sha256,'sha256_after':self.ref.sha256},
            'records':[{'row':r,'sheet':'GENERAL','source_key':f'GENERAL!B{r}','label':f'Partida {r}',
                'nature':naturaleza(r),'months':[{'period':date(2027,m,1).isoformat(),
                    'cell':COL_GENERAL[m-1]+str(r),'amount':'0.00'} for m in range(1,13)]} for r in sorted(FILAS)]}

    def aplicar(self):
        semilla = self.semilla()
        plan = planificar_semilla(semilla,self.ref.pk)
        return aplicar_semilla(self.user,semilla=semilla,referencia_id=self.ref.pk,plan_digest=digest(plan))

    def test_carga_idempotente_y_lineas_previas_como_control_sin_alterar_valores(self):
        area = AreaPresupuesto.objects.create(codigo='fixture_old',nombre='Previo')
        rubro = RubroPresupuesto.objects.create(area=area,concepto='Previo',tipo='EGRESO')
        linea = LineaPresupuestoMensual.objects.create(rubro=rubro,periodo=date(2027,2,1),
            version='ORIGINAL',monto_presupuesto=D('19.23'),monto_real=D('18'),fuente_real='MANUAL:fuente',metadata={'propio':'conservar'})
        self.assertTrue(self.aplicar()['created'])
        self.assertFalse(self.aplicar()['created'])
        self.assertEqual(LineaPresupuestoMensual.objects.filter(rubro__area__codigo='presupuesto-integral').count(),996)
        linea.refresh_from_db()
        self.assertEqual(linea.monto_presupuesto,D('19.23'))
        self.assertEqual(linea.monto_real,D('18'))
        self.assertEqual(linea.metadata['propio'],'conservar')
        self.assertEqual(linea.metadata['control_presupuesto_nativo'],self.ref.pk)

    def test_un_cambio_invalida_el_plan_sin_captura(self):
        semilla=self.semilla();plan=planificar_semilla(semilla,self.ref.pk)
        semilla['records'][0]['months'][0]['amount']='NaN'
        with self.assertRaises(ValidationError):
            aplicar_semilla(self.user,semilla=semilla,referencia_id=self.ref.pk,plan_digest=digest(plan))
        self.assertFalse(LineaPresupuestoMensual.objects.exists())

    def test_maestro_nativo_sin_reales_abre_y_no_calcula_varianza(self):
        from django.urls import reverse
        from reportes.services_presupuesto_maestro import PresupuestoMaestroService
        self.aplicar()
        linea = LineaPresupuestoMensual.objects.filter(periodo=date(2027,2,1),
            rubro__tipo='INGRESO').first()
        linea.monto_presupuesto = D('1000'); linea.save()
        kpis = PresupuestoMaestroService().executive_kpis(year=2027, month=2)
        self.assertIsNone(kpis['real_month'])
        self.assertIsNone(kpis['variance'])
        self.assertIsNone(kpis['variance_pct'])
        self.client.force_login(self.user)
        respuesta = self.client.get(reverse('reportes:presupuesto_maestro'), {'year':2027, 'month':2})
        self.assertEqual(respuesta.status_code, 200)
        self.assertContains(respuesta, 'Sin datos')
        linea.monto_real = D('0'); linea.fuente_real='MANUAL:fixture'; linea.save()
        kpis = PresupuestoMaestroService().executive_kpis(year=2027, month=2)
        self.assertEqual(kpis['real_month'], D('0'))
        self.assertIsNone(kpis['variance'])
        self.assertIn('parcial', kpis['real_note'])

    def test_no_acepta_detalle_duplicado_ni_otra_naturaleza(self):
        s=self.semilla();s['records'][0]['nature']='OPERACION'
        with self.assertRaises(ValidationError):planificar_semilla(s,self.ref.pk)
        s=self.semilla();s['records'].append(s['records'][0])
        with self.assertRaises(ValidationError):planificar_semilla(s,self.ref.pk)

    def test_editor_agregados_sin_datos_parciales_y_ceros_confirmados(self):
        from reportes.services_presupuesto_maestro import PresupuestoMaestroService
        self.aplicar()
        service = PresupuestoMaestroService()
        def agregado():
            return service.build_consolidado(periodo='2027-02')['areas'][0]
        self.assertIsNone(agregado()['total_real'])
        self.assertIsNone(agregado()['total_varianza'])
        linea = LineaPresupuestoMensual.objects.filter(periodo=date(2027,2,1)).first()
        linea.monto_real = D('0'); linea.fuente_real = 'MANUAL:fixture'; linea.save()
        parcial = agregado()
        self.assertEqual(parcial['total_real'], D('0'))
        self.assertTrue(parcial['parcial'])
        self.assertIsNone(parcial['varianza_pct'])
        self.assertIsNone(parcial['total_varianza'])
        LineaPresupuestoMensual.objects.filter(periodo=date(2027,2,1)).update(
            monto_real=D('0'), fuente_real='MANUAL:fixture')
        completo = agregado()
        self.assertFalse(completo['parcial'])
        self.assertEqual(completo['total_real'], D('0'))
        self.assertEqual(completo['total_varianza'], D('0'))

    def test_editor_separa_ingresos_salidas_y_saldo_sin_sumarlos_como_resultado(self):
        from reportes.services_presupuesto_maestro import PresupuestoMaestroService
        self.aplicar()
        for naturaleza, importe in [('INGRESO','1000'),('CONSUMO','200'),('CAPITAL','50')]:
            linea = LineaPresupuestoMensual.objects.filter(periodo=date(2027,2,1),
                rubro__metadata__presupuesto_nativo__naturaleza=naturaleza).first()
            linea.monto_presupuesto = D(importe); linea.monto_real = D(importe)
            linea.fuente_real = 'MANUAL:fixture'; linea.save()
        service = PresupuestoMaestroService()
        matriz = service.annual_matrix(year=2027, version='ORIGINAL')
        total = matriz['area_totals'][0]
        self.assertEqual(total['ingresos'], D('1000'))
        self.assertEqual(total['salidas'], D('250'))
        self.assertEqual(total['signed_total'], D('750'))
        resumen = service.build_consolidado(periodo='2027-02')
        consolidado = resumen['areas'][0]
        self.assertEqual(consolidado['saldo_real'], D('750'))
        self.assertEqual(resumen['totales']['presupuesto'], D('750'))
        self.assertEqual(resumen['totales']['real'], D('750'))
        self.assertTrue(consolidado['parcial'])
        self.client.force_login(self.user)
        from django.urls import reverse
        respuesta = self.client.get(reverse('reportes:presupuesto_maestro'), {'year':2027,'month':2})
        self.assertContains(respuesta, 'Saldo presupuestado')
        self.assertContains(respuesta, 'Subtotal documentado')
        respuesta = self.client.get(reverse('api_presupuesto_consolidado'), {'periodo':'2027-02'})
        self.assertEqual(respuesta.status_code,200)
        self.assertEqual(D(respuesta.json()['totales']['real']),D('750'))
        self.assertIsNone(respuesta.json()['totales']['varianza'])
        self.assertTrue(respuesta.json()['areas'][0]['parcial'])

        area = AreaPresupuesto.objects.create(codigo='extra_fixture',nombre='Área adicional')
        rubro = RubroPresupuesto.objects.create(area=area,concepto='Gasto adicional',tipo='EGRESO')
        LineaPresupuestoMensual.objects.create(rubro=rubro,periodo=date(2027,2,1),
            monto_presupuesto=D('100'),monto_real=D('100'),fuente_real='MANUAL:fixture')
        mixto = service.build_consolidado(periodo='2027-02')
        self.assertEqual(mixto['totales']['presupuesto'],D('650'))
        self.assertEqual(mixto['totales']['real'],D('650'))

    def test_enlazar_fuentes_despues_de_cargar_preserva_importes_y_exige_plan_vigente(self):
        from reportes.models import ReglaFuenteRubro
        from reportes.services_presupuesto_nativo import planificar_fuentes, aplicar_fuentes
        self.ref = guardar_referencia(self.user, ejercicio=2027, version='REVISADO',
            documento=leer_referencia(libro_sintetico(), ejercicio=2027))
        self.aplicar()
        area = AreaPresupuesto.objects.create(codigo='fixture_fuente',nombre='Fuente')
        rubro = RubroPresupuesto.objects.create(area=area,concepto='Combustible',tipo='EGRESO')
        regla = ReglaFuenteRubro.objects.create(rubro=rubro,tipo_fuente='COMBUSTIBLE_UNIDAD',
            filtros={'unidades':['FIXTURE-A']})
        enlaces = [{'codigo_cuenta':'P27:GENERAL:B69','source_rule_ids':[regla.pk],
            'evidencia':'recibo revisado fixture, no inferencia por nombre'}]
        args = dict(ejercicio=2027,version='REVISADO',enlaces=enlaces)
        plan = planificar_fuentes(**args)
        import json
        from io import StringIO
        from tempfile import NamedTemporaryFile
        from django.core.management import call_command
        with NamedTemporaryFile(mode='w+',suffix='.json') as archivo:
            json.dump(args,archivo); archivo.flush()
            salida = StringIO()
            call_command('presupuesto_fuentes_nativas',enlaces=archivo.name,
                actor=self.user.username,stdout=salida)
        self.assertEqual(json.loads(salida.getvalue())['plan_digest'],digest(plan))
        with self.assertRaisesMessage(ValidationError,'configuración del cierre'):
            aplicar_fuentes(self.user,**args,plan_digest=digest(plan))
        from orquestacion.services.cierre_financiero import configurar_cierre
        cierre = configurar_cierre(self.user,referencia_id=self.ref.pk,enabled=False)
        linea = LineaPresupuestoMensual.objects.filter(rubro__codigo_cuenta='P27:GENERAL:B69',
            periodo=date(2027,2,1),version='REVISADO').get()
        linea.monto_real = D('123.45'); linea.fuente_real = 'MANUAL:fixture'; linea.save()
        with self.assertRaises(ValidationError):
            aplicar_fuentes(self.user,**args,plan_digest=digest(plan))
        plan = planificar_fuentes(**args)
        importe_anterior = linea.monto_presupuesto
        resultado = aplicar_fuentes(self.user,**args,plan_digest=digest(plan))
        self.assertTrue(resultado['created'])
        self.assertEqual(resultado['lineas'],12)
        linea.refresh_from_db()
        self.assertEqual(linea.monto_real,D('123.45'))
        self.assertEqual(linea.fuente_real,'MANUAL:fixture')
        self.assertEqual(linea.monto_presupuesto,importe_anterior)
        self.assertEqual(linea.metadata['source_rule_ids'],[regla.pk])
        self.assertFalse(aplicar_fuentes(self.user,**args,plan_digest=digest(plan))['created'])
        cierre.refresh_from_db()
        self.assertFalse(cierre.is_active)
        repetido = {**enlaces[0],'codigo_cuenta':'P27:GENERAL:B68'}
        with self.assertRaises(ValidationError):
            planificar_fuentes(ejercicio=2027,version='REVISADO',enlaces=enlaces+[repetido])
        with self.assertRaises(ValidationError):
            planificar_fuentes(ejercicio=2027,version='ORIGINAL',enlaces=enlaces)
        otro = LineaPresupuestoMensual.objects.get(rubro__codigo_cuenta='P27:GENERAL:B68',
            periodo=date(2027,2,1),version='REVISADO')
        otro.metadata['source_rule_ids'] = [regla.pk]; otro.save()
        with self.assertRaises(ValidationError):
            planificar_fuentes(**args)

    def test_fuente_fuera_de_vigencia_no_publica_real_ni_cero(self):
        from unittest.mock import patch
        from reportes.models import ReglaFuenteRubro
        from reportes.services_presupuesto_nativo import actualizar_reales_nativos
        self.aplicar()
        origen = RubroPresupuesto.objects.create(area=AreaPresupuesto.objects.get(codigo='presupuesto-integral'),
            concepto='Fuente limitada',tipo='EGRESO')
        regla = ReglaFuenteRubro.objects.create(rubro=origen,tipo_fuente='OBLIGACION_GASTO',
            filtros={'hasta':'2026-12'})
        linea = LineaPresupuestoMensual.objects.get(rubro__codigo_cuenta='P27:GENERAL:B98',periodo=date(2027,2,1))
        linea.metadata['source_rule_ids'] = [regla.pk]; linea.save()
        with patch('reportes.services_presupuesto_real.PresupuestoRealConsolidacionService._monto_regla') as motor:
            actualizar_reales_nativos(self.user,periodo=date(2027,2,1),version='ORIGINAL')
        motor.assert_not_called()
        linea.refresh_from_db()
        self.assertIsNone(linea.monto_real)
        self.assertEqual(linea.metadata['real_nativo']['pendientes'],[regla.pk])

    def test_cierre_completo_con_ceros_confirmados_dictamen_y_reintento(self):
        from rentabilidad.services_cierre_nativo import preparar_cierre,registrar_acto
        self.aplicar()
        LineaPresupuestoMensual.objects.filter(periodo=date(2027,2,1)).update(monto_real=D('0'),fuente_real='MANUAL:fixture_revisada')
        revision=preparar_cierre(self.user,periodo=date(2027,2,1),referencia_id=self.ref.pk)
        self.assertTrue(revision.contenido['completo'],revision.contenido['pendientes'])
        registrar_acto(self.auditor,revision_id=revision.pk,tipo='AUDITORIA',resultado='APROBADO',
            motivo='Cero confirmado por fuente sintética',intento=uuid4(),digest_esperado=revision.digest)
        intento=uuid4()
        acto=registrar_acto(self.user,revision_id=revision.pk,tipo='PUBLICACION',resultado='APROBADO',
            motivo='Se publica el fixture completo',intento=intento,digest_esperado=revision.digest)
        dos=registrar_acto(self.user,revision_id=revision.pk,tipo='PUBLICACION',resultado='APROBADO',
            motivo='Se publica el fixture completo',intento=intento,digest_esperado=revision.digest)
        self.assertEqual(acto.pk,dos.pk)

    def test_precio_volumen_gasto_y_deuda_en_el_mismo_presupuesto(self):
        from rentabilidad.services_planeacion_integral import simular_presupuesto
        self.aplicar()
        importes={'INGRESO':'1000','CONSUMO':'200','OPERACION':'300','INTERESES':'10','ISR':'20','INVERSION':'40','CAPITAL':'30'}
        for n,monto in importes.items():
            l=LineaPresupuestoMensual.objects.filter(periodo=date(2027,2,1),rubro__metadata__presupuesto_nativo__naturaleza=n).first()
            l.monto_presupuesto=D(monto);l.save()
        result=simular_presupuesto(date(2027,2,1),'ORIGINAL',precio_pct='10')
        self.assertEqual(result['resultado_operativo'],D('600'))
        self.assertEqual(result['resultado_despues_isr'],D('570'))
        self.assertEqual(result['flujo_presupuestado'],D('500'))
        with self.assertRaises(ValueError):simular_presupuesto(date(2027,2,1),'ORIGINAL',volumen_pct='10')
        result=simular_presupuesto(date(2027,2,1),'ORIGINAL',precio_pct='10',volumen_pct='10',variable_base='200')
        self.assertEqual(result['efecto_precio'],D('100'))
        self.assertEqual(result['efecto_volumen'],D('110'))
        self.assertEqual(result['resultado_operativo'],D('690'))
        self.assertIsNone(result['ahorro_realizado'])

    def test_alternativa_integral_es_inmutable_reproducible_e_idempotente(self):
        from rentabilidad.services_cierre_nativo import preparar_cierre
        from rentabilidad.services_planeacion_integral import guardar_planeacion
        from rentabilidad.services_historial import reproducir, ConflictoIntento, documento
        self.aplicar()
        periodo = date(2027, 2, 1)
        ingreso = LineaPresupuestoMensual.objects.filter(periodo=periodo,
            rubro__metadata__presupuesto_nativo__naturaleza='INGRESO').first()
        ingreso.monto_presupuesto = D('1000'); ingreso.save()
        revision = preparar_cierre(self.user, periodo=periodo, referencia_id=self.ref.pk)
        datos = dict(revision=revision, nombre='Precio +10%', intento=uuid4(),
            hipotesis={'precio_pct':'10','volumen_pct':'0','variable_base':None,'meta_resultado':None,'medidas':[]})
        guardado = guardar_planeacion(self.user, **datos)
        self.assertEqual(guardar_planeacion(self.user, **datos).pk, guardado.pk)
        with self.assertRaises(ConflictoIntento):
            guardar_planeacion(self.user, **{**datos, 'nombre':'Otro intento'})
        self.assertEqual(documento(reproducir(guardado)), guardado.resultado)
        self.assertEqual(reproducir(guardado)['ingreso_simulado'], D('1100'))
        ingreso.monto_presupuesto = D('900'); ingreso.save()
        self.assertEqual(reproducir(guardado)['ingreso_simulado'], D('1100'))
        self.assertEqual(guardar_planeacion(self.user, **datos).pk, guardado.pk)
        with self.assertRaises(ValidationError):
            guardar_planeacion(self.user, **{**datos, 'intento':uuid4()})
        guardado.base = {**guardado.base, 'revision_digest':'0'*64}
        with self.assertRaises(ValidationError): guardado.full_clean()

    def test_retiro_conserva_consulta_del_historial_integral_existente(self):
        from django.urls import reverse
        from rentabilidad.services_cierre_nativo import preparar_cierre
        from rentabilidad.models import EscenarioRentabilidad
        self.aplicar()
        revision = preparar_cierre(self.user, periodo=date(2027,2,1), referencia_id=self.ref.pk)
        self.client.force_login(self.user)
        response = self.client.post(reverse('rentabilidad_planeacion_integral'), {
            'accion':'guardar_plan', 'revision':revision.pk, 'digest':revision.digest,
            'nombre':'Gasto contenido', 'intento':str(uuid4()), 'precio_pct':'0', 'volumen_pct':'0'},
            HTTP_ACCEPT='application/json')
        self.assertEqual(response.status_code, 410, response.content)
        self.assertFalse(EscenarioRentabilidad.objects.filter(nombre='Gasto contenido').exists())
        # El historial anterior al retiro sigue consultable. Crear el fixture
        # mediante el servicio evita depender de la pantalla ya retirada.
        from rentabilidad.services_planeacion_integral import guardar_planeacion
        escenario = guardar_planeacion(self.user, revision=revision,
            nombre='Gasto contenido', intento=uuid4(),
            hipotesis={'precio_pct':'0', 'volumen_pct':'0', 'variable_base':None,
                      'meta_resultado':None, 'medidas':[]})
        detalle = self.client.get(reverse('rentabilidad_escenario', args=[escenario.pk]))
        self.assertEqual(detalle.status_code, 200)
        self.assertContains(detalle, 'Saldo analítico después de inversión y deuda')
        seguimiento = self.client.get(reverse('rentabilidad_seguimiento_escenario', args=[escenario.pk]))
        self.assertEqual(seguimiento.status_code, 200)
        self.assertContains(seguimiento, 'No acreditado; requiere evidencia de ejecución')
        self.assertIsNone(seguimiento.context['seguimiento']['diferencia_operativa'])

    def test_nueva_partida_clasificada_crea_doce_meses_sin_cargar_capital_a_operacion(self):
        from reportes.services_presupuesto_catalogos import PresupuestoCatalogoService
        from reportes.services_estado_resultados import clasificar_lineas_estado_resultados
        from reportes.services_presupuesto_maestro import PresupuestoMaestroService
        self.aplicar()
        servicio = PresupuestoCatalogoService()
        datos = dict(user=self.user, area_code='presupuesto-integral', concepto='Principal nuevo crédito',
                     tipo='EGRESO', year=2027, version='ORIGINAL')
        for naturaleza in ('', 'INVALIDA', 'INGRESO'):
            with self.assertRaises(ValueError): servicio.create_rubro(**datos, naturaleza=naturaleza)
        self.assertFalse(RubroPresupuesto.objects.filter(concepto=datos['concepto']).exists())
        rubro = servicio.create_rubro(**datos, naturaleza='CAPITAL').rubro
        lineas = LineaPresupuestoMensual.objects.filter(rubro=rubro).select_related('rubro__area')
        self.assertEqual(lineas.count(), 12)
        self.assertEqual({clave for linea, clave in clasificar_lineas_estado_resultados(lineas)}, {'capital'})
        matriz = PresupuestoMaestroService().annual_matrix(year=2027, version='ORIGINAL', area='presupuesto-integral')
        self.assertTrue(any(row['rubro'].pk == rubro.pk and row['total'] == 0 for row in matriz['rows']))

    def test_estado_resultados_separa_naturalezas_y_no_asume_reales_faltantes_en_cero(self):
        from django.urls import reverse
        from rentabilidad.services_cierre_nativo import preparar_cierre
        self.aplicar()
        periodo = date(2027,2,1)
        LineaPresupuestoMensual.objects.filter(periodo=periodo).update(monto_real=D('0'), fuente_real='MANUAL:fixture')
        importes = {'INGRESO':'1000', 'CONSUMO':'200', 'OPERACION':'300',
                    'INTERESES':'10', 'ISR':'20', 'INVERSION':'40', 'CAPITAL':'30'}
        for naturaleza, monto in importes.items():
            linea = LineaPresupuestoMensual.objects.filter(periodo=periodo,
                rubro__metadata__presupuesto_nativo__naturaleza=naturaleza).first()
            linea.monto_real=D(monto); linea.save()
        revision = preparar_cierre(self.user, periodo=periodo, referencia_id=self.ref.pk)
        self.client.force_login(self.user)
        url = reverse('reportes:estado_resultados')+'?year=2027'
        response = self.client.get(url)
        self.assertEqual(response.status_code, 200)
        filas = {fila['label']:fila for fila in response.context['filas']}
        self.assertEqual(filas['Utilidad operativa']['meses'][1]['real'], D('500'))
        self.assertEqual(filas['Resultado después de provisión ISR']['meses'][1]['real'], D('470'))
        self.assertEqual(filas['Saldo analítico después de inversión y deuda']['meses'][1]['real'], D('400'))
        self.assertEqual(D(revision.contenido['resultado_operativo_real']), D('500'))
        pvr = self.client.get(reverse('reportes:presupuesto_vs_real')+'?year=2027&month=2')
        self.assertEqual(pvr.context['kpis']['dif_real'], D('500'))
        self.assertEqual(pvr.context['kpis']['real_capex'], D('40'))
        self.assertEqual({r['nombre']:r['real'] for r in pvr.context['naturalezas_separadas']},
                         {'Intereses':D('10'),'Provisión ISR':D('20'),'Principal de créditos':D('30')})
        self.assertEqual(len(pvr.context['matriz']),7)
        self.assertFalse(pvr.context['parcial_nativo'])
        self.assertEqual(self.client.get(reverse('reportes:presupuesto_vs_real'),
            {'year':2027, 'month':2, 'export':'csv'}).status_code, 200)

        LineaPresupuestoMensual.objects.filter(periodo=periodo,
            rubro__metadata__presupuesto_nativo__naturaleza='INTERESES').update(monto_real=None)
        response = self.client.get(url)
        filas = {fila['label']:fila for fila in response.context['filas']}
        self.assertEqual(filas['Utilidad operativa']['meses'][1]['real'], D('500'))
        self.assertIsNone(filas['Resultado después de provisión ISR']['meses'][1]['real'])
        self.assertIsNone(filas['Resultado después de provisión ISR']['meses'][1]['real_parcial'])

    def test_edicion_y_partida_nativas_no_exigen_rehacer_el_excel_de_origen(self):
        from rentabilidad.services_cierre_nativo import preparar_cierre
        from reportes.services_presupuesto_catalogos import PresupuestoCatalogoService
        self.aplicar()
        periodo = date(2027, 2, 1)
        anterior = preparar_cierre(self.user, periodo=periodo, referencia_id=self.ref.pk)
        linea = LineaPresupuestoMensual.objects.filter(periodo=periodo,
            rubro__metadata__presupuesto_nativo__naturaleza='OPERACION').first()
        linea.monto_presupuesto = D('123.45'); linea.save()
        rubro = PresupuestoCatalogoService().create_rubro(user=self.user,
            area_code='presupuesto-integral', concepto='Nuevo gasto autorizado',
            tipo='EGRESO', year=2027, version='ORIGINAL', naturaleza='OPERACION').rubro
        LineaPresupuestoMensual.objects.filter(periodo=periodo).update(
            monto_real=D('0'), fuente_real='MANUAL:fuente_revisada')
        nueva = preparar_cierre(self.user, periodo=periodo, referencia_id=self.ref.pk)
        self.assertNotEqual(anterior.pk, nueva.pk)
        self.assertTrue(nueva.contenido['completo'], nueva.contenido['pendientes'])
        control = next(c for c in nueva.contenido['controles'] if 'operativo' in c['nombre'])
        self.assertFalse(control['aprobado'])
        self.assertTrue(control['comparacion_base'])
        self.assertEqual(D(control['diferencia']), D('-123.45'))
        self.assertEqual(D(anterior.contenido['resultado_operativo_presupuesto']), D('0'))

    def test_enlaces_explicitamente_revisados_reusan_motor_y_conservan_parciales(self):
        from unittest.mock import patch
        from reportes.models import ReglaFuenteRubro
        from reportes.services_presupuesto_nativo import actualizar_reales_nativos
        from rentabilidad.services_conciliacion_fuentes import leer_conciliacion
        from rentabilidad.services_cierre_nativo import preparar_cierre, vigente
        area = AreaPresupuesto.objects.create(codigo='logistica',nombre='Logística')
        reglas = []
        for unidad in ('FIXTURE-A','FIXTURE-B'):
            rubro = RubroPresupuesto.objects.create(area=area,concepto=unidad,tipo='EGRESO')
            reglas.append(ReglaFuenteRubro.objects.create(rubro=rubro,tipo_fuente='MANTENIMIENTO_UNIDAD',
                filtros={'unidad_codigo':unidad}))
        semilla = self.semilla()
        registro = next(r for r in semilla['records'] if r['row']==69)
        registro['source_rule_ids'] = [r.pk for r in reglas]
        plan = planificar_semilla(semilla,self.ref.pk)
        aplicar_semilla(self.user,semilla=semilla,referencia_id=self.ref.pk,plan_digest=digest(plan))
        periodo = date(2027,2,1)
        with patch('reportes.services_presupuesto_real.PresupuestoRealConsolidacionService._monto_regla',
                   side_effect=[(D('12.50'),True),(D('0'),False)]) as motor:
            resultado = actualizar_reales_nativos(self.user,periodo=periodo,version='ORIGINAL')
        self.assertEqual(motor.call_count,2)
        self.assertEqual(resultado['pendientes'],1)
        linea = LineaPresupuestoMensual.objects.get(periodo=periodo,rubro__codigo_cuenta='P27:GENERAL:B69')
        self.assertEqual(linea.monto_real,D('12.50'))
        from reportes.services_presupuesto_catalogos import PresupuestoCatalogoService
        catalogo = PresupuestoCatalogoService().list_rows(period=periodo,version='ORIGINAL',area_code='presupuesto-integral')
        ficha = next(f for f in catalogo if f['rubro'].pk == linea.rubro_id)
        self.assertEqual(ficha['source_state'],'AUTO_CON_DATOS')
        self.assertNotEqual(ficha['source_label'],'Sin regla asignada')

        lectura = leer_conciliacion(periodo,'ORIGINAL')
        fila = next(f for f in lectura['lineas'] if f['id']==linea.pk)
        self.assertEqual(fila['real_documentado'],D('12.50'))
        fondo = next(f for f in lectura['fondos'] if f['clave']=='operacion')
        self.assertGreater(fondo['reales_pendientes'],0)
        from django.urls import reverse
        self.client.force_login(self.user)
        url = reverse('reportes:presupuesto_vs_real')
        respuesta = self.client.get(url, {'year':2027,'month':2})
        self.assertTrue(respuesta.context['parcial_nativo'])
        self.assertContains(respuesta, 'Parcial · subtotal documentado')
        self.assertNotContains(respuesta, 'Exportar CSV')
        parcial = next(r for r in respuesta.context['detalle'] if r['concepto']==linea.rubro.concepto)
        self.assertEqual(parcial['real'],D('12.50'))
        self.assertTrue(parcial['parcial'])
        self.assertIsNone(parcial['varianza'])
        for formato in ('csv','xlsx'):
            self.assertEqual(self.client.get(url, {'year':2027,'month':2,'export':formato}).status_code,409)
        revision = preparar_cierre(self.user,periodo=periodo,referencia_id=self.ref.pk)
        reglas[0].filtros={'unidad_codigo':'OTRA'};reglas[0].save()
        self.assertFalse(vigente(revision))
        lectura = leer_conciliacion(periodo,'ORIGINAL')
        fila = next(f for f in lectura['lineas'] if f['id']==linea.pk)
        self.assertIsNone(fila['real_documentado'])
        linea.fuente_real='MANUAL:recibo';linea.monto_real=D('20');linea.save()
        with patch('reportes.services_presupuesto_real.PresupuestoRealConsolidacionService._monto_regla') as motor:
            resultado = actualizar_reales_nativos(self.user,periodo=periodo,version='ORIGINAL')
        motor.assert_not_called()
        self.assertEqual(resultado['protegidas'],1)
        linea.refresh_from_db(); self.assertEqual(linea.monto_real,D('20'))
        fila = next(f for f in leer_conciliacion(periodo,'ORIGINAL')['lineas'] if f['id']==linea.pk)
        self.assertEqual(fila['pendientes_fuentes'],0)

    def test_enlazar_fuentes_en_otro_ejercicio_y_partida_nueva_por_rubro_id(self):
        """Generalización: ni el ejercicio ni la identidad quedan atados a 2027/P27:Bxx.

        Una partida creada para 2028 (fuera del adaptador legado) se enlaza por
        ``rubro_id`` canónico, con los mismos permisos/locks/aislamiento de cierre
        que el camino legado por ``codigo_cuenta``.
        """
        from reportes.models import ReglaFuenteRubro
        from reportes.services_presupuesto_catalogos import PresupuestoCatalogoService
        from reportes.services_presupuesto_nativo import aplicar_fuentes, planificar_fuentes
        from orquestacion.services.cierre_financiero import configurar_cierre
        legado = self.aplicar()
        self.assertTrue(legado['created'])  # el adaptador legado 2027 sigue intacto
        area_fuente = AreaPresupuesto.objects.create(codigo='fixture_fuente_2028', nombre='Fuente 2028')
        rubro_fuente = RubroPresupuesto.objects.create(area=area_fuente, concepto='Combustible 2028', tipo='EGRESO')
        regla = ReglaFuenteRubro.objects.create(rubro=rubro_fuente, tipo_fuente='COMBUSTIBLE_UNIDAD',
            filtros={'unidades': ['FIXTURE-2028']})
        nuevo = PresupuestoCatalogoService().create_rubro(
            user=self.user, area_code='presupuesto-integral', concepto='Gasto nativo 2028',
            tipo='EGRESO', year=2028, version='REVISADO', naturaleza='OPERACION').rubro
        self.assertEqual(LineaPresupuestoMensual.objects.filter(rubro=nuevo).count(), 12)
        enlaces = [{'rubro_id': nuevo.pk, 'source_rule_ids': [regla.pk],
            'evidencia': 'Fixture revisado para ejercicio 2028, identidad por rubro_id (no 2027/P27).'}]
        args = dict(ejercicio=2028, version='REVISADO', enlaces=enlaces)
        plan = planificar_fuentes(**args)
        self.assertIn(nuevo.pk, [linea.rubro_id for linea in LineaPresupuestoMensual.objects.filter(
            periodo__year=2028, version='REVISADO', rubro=nuevo)])
        with self.assertRaisesMessage(ValidationError, 'configuración del cierre'):
            aplicar_fuentes(self.user, **args, plan_digest=digest(plan))
        configurar_cierre(self.user, referencia_id=self.ref.pk, enabled=False)
        resultado = aplicar_fuentes(self.user, **args, plan_digest=digest(plan))
        self.assertTrue(resultado['created'])
        self.assertEqual(resultado['lineas'], 12)
        linea = LineaPresupuestoMensual.objects.get(rubro=nuevo, periodo=date(2028, 2, 1), version='REVISADO')
        self.assertEqual(linea.metadata['source_rule_ids'], [regla.pk])
        # Idempotente: una segunda aplicación con el mismo plan no vuelve a escribir.
        self.assertFalse(aplicar_fuentes(self.user, **args, plan_digest=digest(plan))['created'])
        # El adaptador legado 2027 no se vio afectado por enlazar un ejercicio distinto.
        self.assertFalse(self.aplicar()['created'])

    def test_plan_rechaza_reglas_duplicadas_y_su_cambio_invalida_delta(self):
        from reportes.models import ReglaFuenteRubro
        area=AreaPresupuesto.objects.create(codigo='fixture_fuente',nombre='Fuente')
        rubro=RubroPresupuesto.objects.create(area=area,concepto='Combustible')
        regla=ReglaFuenteRubro.objects.create(rubro=rubro,tipo_fuente='COMBUSTIBLE_UNIDAD')
        semilla=self.semilla()
        semilla['records'][0]['source_rule_ids']=[regla.pk]
        semilla['records'][1]['source_rule_ids']=[regla.pk]
        with self.assertRaises(ValidationError):planificar_semilla(semilla,self.ref.pk)
        semilla['records'][1]['source_rule_ids']=[]
        plan=planificar_semilla(semilla,self.ref.pk)
        regla.signo=-1;regla.save()
        with self.assertRaises(ValidationError):
            aplicar_semilla(self.user,semilla=semilla,referencia_id=self.ref.pk,plan_digest=digest(plan))
        self.assertFalse(LineaPresupuestoMensual.objects.exists())

class EnlacesFuentesConcurrenciaTests(TransactionTestCase):
    def test_espera_al_cierre_antes_de_tomar_lineas_o_advisory(self):
        from concurrent.futures import ThreadPoolExecutor
        from django.db import connection, connections, transaction, OperationalError
        from orquestacion.models import AgentDefinition, OrchestrationRule
        from reportes.models import ReglaFuenteRubro
        from reportes.services_presupuesto_nativo import planificar_fuentes, aplicar_fuentes
        from rentabilidad.services_cierre_nativo import _bloquear
        user = get_user_model().objects.create_superuser('enlace_concurrente',password='fixture')
        area = AreaPresupuesto.objects.create(codigo='fuente_fixture',nombre='Fuente fixture')
        rubro = RubroPresupuesto.objects.create(area=area,concepto='Combustible',tipo='EGRESO',
            codigo_cuenta='P27:GENERAL:B88')
        regla = ReglaFuenteRubro.objects.create(rubro=rubro,tipo_fuente='COMBUSTIBLE_UNIDAD',
            filtros={'unidades':['FIXTURE-A']})
        for mes in range(1,13):
            LineaPresupuestoMensual.objects.create(rubro=rubro,periodo=date(2027,mes,1),version='REVISADO',
                monto_presupuesto=D('10'),metadata={'presupuesto_nativo':{'naturaleza':'OPERACION'}})
        agente = AgentDefinition.objects.create(code='fpa_coordinador',name='Coordinación fixture')
        cierre = OrchestrationRule.objects.create(code='financial_month_close',name='Cierre fixture',
            primary_agent=agente,trigger_type='event',is_active=False)
        args = dict(ejercicio=2027,version='REVISADO',enlaces=[{'codigo_cuenta':rubro.codigo_cuenta,
            'source_rule_ids':[regla.pk],'evidencia':'Fuente sintética revisada'}])
        firma = digest(planificar_fuentes(**args))

        def enlazar():
            try:
                with connection.cursor() as cursor:
                    cursor.execute("SET lock_timeout = '250ms'")
                    cursor.execute("SET statement_timeout = '2s'")
                aplicar_fuentes(user,**args,plan_digest=firma)
            except OperationalError as exc:
                return getattr(exc.__cause__,'sqlstate',None) or getattr(exc.__cause__,'pgcode',None)
            finally:
                connections.close_all()

        with transaction.atomic():
            OrchestrationRule.objects.select_for_update().get(pk=cierre.pk)
            with ThreadPoolExecutor(max_workers=1) as pool:
                self.assertEqual(pool.submit(enlazar).result(timeout=4),'55P03')
            _bloquear(date(2027,1,1),'REVISADO')
            self.assertFalse(LineaPresupuestoMensual.objects.filter(metadata__has_key='source_rule_ids').exists())
        self.assertTrue(aplicar_fuentes(user,**args,plan_digest=firma)['created'])
