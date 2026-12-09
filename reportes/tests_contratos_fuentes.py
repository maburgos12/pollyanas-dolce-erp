from datetime import date
from decimal import Decimal as D

from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError
from django.test import TestCase

from orquestacion.models import AgentDefinition, OrchestrationRule
from reportes.models import AreaPresupuesto, RubroPresupuesto, LineaPresupuestoMensual
from reportes.services_presupuesto_nativo import (
    planificar_fuentes, aplicar_fuentes, actualizar_reales_nativos, real_nativo_vigente,
)
from rentabilidad.services_historial import digest
from rrhh.models import Empleado, NominaPeriodo, NominaLinea, NominaConceptoLinea


class ContratosFuentesTests(TestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_superuser('contratos', password='fixture')
        self.area = AreaPresupuesto.objects.create(codigo='contratos', nombre='Contratos')
        self.rubro = RubroPresupuesto.objects.create(area=self.area, concepto='Sueldos',
            metadata={'naturaleza_financiera':'OPERACION'})
        self.lineas = [LineaPresupuestoMensual.objects.create(rubro=self.rubro, periodo=date(2028,mes,1),
            version='REVISADO', monto_presupuesto='120') for mes in range(1,13)]
        agente = AgentDefinition.objects.create(code='contratos', name='Contratos')
        OrchestrationRule.objects.create(code='financial_month_close', name='Cierre', primary_agent=agente, is_active=False)
        self.contrato = dict(contrato='fuente-erp-v1', lector='NOMINA_CONCEPTOS',
            filtros={'codigos_nomina':['1']}, evidencia='Contrato sintético: conceptos de nómina cerrada', aprobado_por=self.user.pk)

    def args(self, contrato=None):
        return dict(ejercicio=2028, version='REVISADO', enlaces=[dict(rubro_id=self.rubro.pk,
            fuente_nativa=contrato or self.contrato, evidencia='Identidad revisada de la fuente sintética')])

    def enlazar(self):
        args = self.args()
        plan = planificar_fuentes(**args)
        return aplicar_fuentes(self.user, **args, plan_digest=digest(plan))

    def nomina(self, sueldo='100', conceptos='100', codigo='1'):
        empleado = Empleado.objects.create(codigo='C1', nombre='Fixture')
        periodo = NominaPeriodo.objects.create(folio='C-202802', fecha_inicio=date(2028,2,1),
            fecha_fin=date(2028,2,29), estatus='PAGADA')
        linea = NominaLinea.objects.create(periodo=periodo, empleado=empleado, salario_base=D(sueldo))
        NominaConceptoLinea.objects.create(linea=linea, tipo='PERCEPCION', codigo_concepto=codigo,
            nombre='Sueldo', importe=D(conceptos))
        return linea

    def actualizar(self):
        resultado = actualizar_reales_nativos(self.user, periodo=date(2028,2,1), version='REVISADO')
        linea = LineaPresupuestoMensual.objects.select_related('rubro').get(pk=self.lineas[1].pk)
        return resultado, linea

    def test_reserva_no_inventa_gasto_y_conserva_presupuesto(self):
        destino = RubroPresupuesto.objects.create(area=self.area, concepto='Mantenimiento real',
            metadata={'naturaleza_financiera':'OPERACION'})
        for mes in range(1,13):
            LineaPresupuestoMensual.objects.create(rubro=destino, periodo=date(2028,mes,1),
                version='REVISADO', monto_presupuesto='50')
        contrato = {**self.contrato, 'lector':'NO_ADITIVO',
            'filtros':{'tratamiento':'RESERVA','contabilizado_en':[destino.pk]}}
        args = self.args(contrato)
        plan = planificar_fuentes(**args)
        aplicar_fuentes(self.user, **args, plan_digest=digest(plan))
        _, linea = self.actualizar()
        self.assertEqual(linea.monto_presupuesto, D('120'))
        self.assertEqual(linea.monto_real, D('0'))
        self.assertTrue(linea.metadata['real_nativo']['referencias']['no_aditivo'])
        self.assertTrue(real_nativo_vigente(linea, {}))
        from reportes.services_fuentes_nativas import estado_conexiones
        estado = estado_conexiones(date(2028,2,1),'REVISADO')
        self.assertEqual(estado['documentadas'], 0)
        self.assertEqual(estado['conectadas'], 1)
        self.assertIn('Sin gasto adicional', next(f['estado'] for f in estado['filas'] if f['configurada']))
        self.assertFalse(LineaPresupuestoMensual.objects.filter(rubro=destino, monto_real__isnull=False).exists())
        linea.monto_real = D('9')
        linea.fuente_real = 'MANUAL:fixture'
        linea.save(update_fields=['monto_real','fuente_real'])
        estado = estado_conexiones(date(2028,2,1),'REVISADO')
        self.assertEqual(estado['documentadas'], 1)
        self.assertEqual(next(f['estado'] for f in estado['filas'] if f['configurada']),
                         'Captura manual conservada')

    def test_no_aditivo_no_admite_ciclos_ni_destinos_de_otro_presupuesto(self):
        contrato = {**self.contrato, 'lector':'NO_ADITIVO',
            'filtros':{'tratamiento':'RESERVA','contabilizado_en':[self.rubro.pk]}}
        with self.assertRaises(ValidationError):
            planificar_fuentes(**self.args(contrato))
        contrato['filtros']['contabilizado_en'] = [999999]
        with self.assertRaises(ValidationError):
            planificar_fuentes(**self.args(contrato))

    def test_particion_point_separa_regalos_y_conserva_ventas(self):
        from pos_bridge.models import PointProductCategory
        from pos_bridge.models.sales_pipeline import PointSalesDailyProductFact
        from reportes.services_fuentes_nativas import leer_corte_contrato
        contrato = {**self.contrato, 'lector':'VENTAS_POS_PARTICION', 'filtros':{
            'grupo':'COMPLEMENTOS', 'complementos_nombres':['Letrero Chispas HB 1','VELA REPUESTO'],
            'separados_nombres':['TARJETA DE REGALO']}}
        for nombre, importe in [('Pastel',100),('Letrero Chispas HB 1',20),
                ('VELA REPUESTO',5),('TARJETA DE REGALO',50)]:
            PointSalesDailyProductFact.objects.create(sale_date=date(2028,2,2),
                sucursal_nombre='Fixture',categoria='Categoría histórica errónea',
                producto_nombre_historico=nombre,total_venta=importe,total_venta_neta=importe)
        PointProductCategory.objects.create(codigo_point='F-GIFT',nombre='TARJETA DE REGALO',category='SERVICIO_ACCESORIO')
        linea=self.lineas[1]
        complementos,ref=leer_corte_contrato(linea,contrato)
        postres,ref_postres=leer_corte_contrato(linea,{**contrato,'filtros':{**contrato['filtros'],'grupo':'POSTRES'}})
        self.assertEqual((postres,complementos),(D('100'),D('25')))
        self.assertEqual(D(ref['venta_separada']),D('50'))
        self.assertEqual(postres+complementos+D(ref['venta_separada']),D('175'))
        self.assertEqual(ref['origen_sha256'],ref_postres['origen_sha256'])
        self.assertEqual(ref['pendientes'],['aplicacion_tarjetas_regalo'])

    def test_particion_point_sin_mes_no_inventa_cero(self):
        from reportes.services_fuentes_nativas import leer_corte_contrato, FuenteNativaError
        contrato={**self.contrato,'lector':'VENTAS_POS_PARTICION','filtros':{
            'grupo':'POSTRES','complementos_nombres':['VELA REPUESTO'],
            'separados_nombres':['TARJETA DE REGALO']}}
        with self.assertRaises(FuenteNativaError):
            leer_corte_contrato(self.lineas[1],contrato)

    def pareja_point(self):
        from copy import deepcopy
        contrato={**self.contrato,'lector':'VENTAS_POS_PARTICION','filtros':{
            'grupo':'POSTRES','complementos_nombres':['VELA REPUESTO'],
            'separados_nombres':['TARJETA DE REGALO']}}
        segundo=RubroPresupuesto.objects.create(area=self.area,concepto='Complementos',
            metadata={'naturaleza_financiera':'OPERACION'})
        for mes in range(1,13):
            LineaPresupuestoMensual.objects.create(rubro=segundo,periodo=date(2028,mes,1),
                version='REVISADO',monto_presupuesto='10')
        args=self.args(contrato)
        complemento=deepcopy(contrato);complemento['filtros']['grupo']='COMPLEMENTOS'
        args['enlaces'].append(dict(rubro_id=segundo.pk,fuente_nativa=complemento,
            evidencia='Partición sintética explícita de Point'))
        return args

    def test_particion_point_exige_pareja_mismo_criterio_y_no_doble_total(self):
        from reportes.models import ReglaFuenteRubro
        args=self.pareja_point()
        planificar_fuentes(**args)
        with self.assertRaises(ValidationError):
            planificar_fuentes(**{**args,'enlaces':args['enlaces'][:1]})
        otro=args['enlaces'][1]['fuente_nativa']['filtros']
        otro['grupo']='POSTRES'
        with self.assertRaises(ValidationError):
            planificar_fuentes(**args)
        otro['grupo']='COMPLEMENTOS';otro['separados_nombres']=['OTRO REGALO']
        with self.assertRaises(ValidationError):
            planificar_fuentes(**args)
        otro['separados_nombres']=['TARJETA DE REGALO']
        tercero=RubroPresupuesto.objects.create(area=self.area,concepto='Otro total Point',
            metadata={'naturaleza_financiera':'OPERACION'})
        regla=ReglaFuenteRubro.objects.create(rubro=tercero,tipo_fuente='VENTA_POS',
            filtros={'total_empresa':True},modo_asignacion='CANONICA')
        for mes in range(1,13):
            LineaPresupuestoMensual.objects.create(rubro=tercero,periodo=date(2028,mes,1),
                version='REVISADO',monto_presupuesto='10',metadata={'source_rule_ids':[regla.pk]})
        with self.assertRaises(ValidationError):
            planificar_fuentes(**args)

    def test_particion_point_persistida_es_parcial_y_caduca_si_cambia_fuente(self):
        from pos_bridge.models.sales_pipeline import PointSalesDailyProductFact
        from reportes.services_fuentes_nativas import estado_conexiones
        args=self.pareja_point();plan=planificar_fuentes(**args)
        aplicar_fuentes(self.user,**args,plan_digest=digest(plan))
        venta=PointSalesDailyProductFact.objects.create(sale_date=date(2028,2,2),
            sucursal_nombre='Fixture',categoria='Regalos',producto_nombre_historico='TARJETA DE REGALO',
            total_venta='50',total_venta_neta='50')
        resultado,linea=self.actualizar()
        self.assertEqual(resultado['pendientes'],2)
        self.assertEqual(linea.monto_real,D('0'))  # Hay datos; el mes documenta sólo ventas separadas.
        self.assertTrue(real_nativo_vigente(linea,{}))
        estados=estado_conexiones(date(2028,2,1),'REVISADO')
        self.assertEqual({f['estado'] for f in estados['filas']},{'Parcial · subtotal documentado'})
        self.assertIn('aplicación',estados['filas'][0]['motivo'])
        from django.urls import reverse
        self.client.force_login(self.user)
        response=self.client.get(reverse('rentabilidad_cierre_nativo'),{'periodo':'2028-02','version':'REVISADO'})
        self.assertContains(response,'Parcial · subtotal documentado')
        self.assertContains(response,'Tarjetas de regalo separadas')
        venta.total_venta=D('55');venta.save()
        self.assertFalse(real_nativo_vigente(linea,{}))

    def test_particion_point_no_se_suma_a_linea_primaria_de_las_mismas_ventas(self):
        from reportes.models import ReglaFuenteRubro
        args=self.pareja_point()
        origen=RubroPresupuesto.objects.create(area=self.area,concepto='Venta primaria')
        ReglaFuenteRubro.objects.create(rubro=origen,tipo_fuente='VENTA_POS',
            filtros={'total_empresa':True},modo_asignacion='CONTROL')
        destino=RubroPresupuesto.objects.create(area=self.area,concepto='Copia del total',
            metadata={'naturaleza_financiera':'OPERACION'})
        for mes in range(1,13):
            LineaPresupuestoMensual.objects.create(rubro=destino,periodo=date(2028,mes,1),
                version='REVISADO',monto_presupuesto='10')
        contrato={**self.contrato,'lector':'LINEAS_REALES','filtros':{'rubro_ids':[origen.pk],'version':'ORIGINAL'}}
        args['enlaces'].append(dict(rubro_id=destino.pk,fuente_nativa=contrato,evidencia='Fuente primaria sintética'))
        with self.assertRaises(ValidationError):
            planificar_fuentes(**args)

    def test_particion_point_respeta_reglas_fijas_y_rechaza_identidades_superpuestas(self):
        from pos_bridge.models import PointProductCategory
        from pos_bridge.models.sales_pipeline import PointSalesDailyProductFact
        from reportes.models import ProductBusinessRule
        from reportes.services_fuentes_nativas import leer_corte_contrato, FuenteNativaError
        args=self.pareja_point();contrato=args['enlaces'][1]['fuente_nativa']
        ProductBusinessRule.objects.create(product_name='Café fijo',classification='REVENTA',is_fixed=True)
        ProductBusinessRule.objects.create(product_name='Fabricado fijo',classification='FABRICADO',is_fixed=True)
        PointProductCategory.objects.create(codigo_point='F-OLD',nombre='Fabricado fijo',category='REVENTA')
        for nombre in ('Café fijo','Fabricado fijo'):
            PointSalesDailyProductFact.objects.create(sale_date=date(2028,2,2),sucursal_nombre='Fixture',
                categoria='Histórica',producto_nombre_historico=nombre,total_venta='10',total_venta_neta='10')
        self.assertEqual(leer_corte_contrato(self.lineas[1],contrato)[0],D('10'))
        contrato['filtros']['separados_nombres']=['vela REPUESTO']
        with self.assertRaises(FuenteNativaError):
            leer_corte_contrato(self.lineas[1],contrato)

    def test_particion_point_no_confiere_identidad_por_sku_compartido(self):
        from pos_bridge.models import PointProduct
        from pos_bridge.models.sales_pipeline import PointSalesDailyProductFact
        from reportes.services_fuentes_nativas import leer_corte_contrato
        args=self.pareja_point();contrato=args['enlaces'][1]['fuente_nativa']
        for external_id,sku,nombre in [('g','0308','TARJETA DE REGALO'),
                ('p','0308',"Media Plancha Snicker's"),('v','0314','VELA REPUESTO'),
                ('c','0314','Caja Besitos Nuez')]:
            producto=PointProduct.objects.create(external_id=external_id,sku=sku,name=nombre)
            PointSalesDailyProductFact.objects.create(sale_date=date(2028,2,2),sucursal_nombre='Fixture',
                categoria='Histórica',producto_nombre_historico=nombre,point_product=producto,
                total_venta='10',total_venta_neta='10')
        self.assertEqual(leer_corte_contrato(self.lineas[1],contrato)[0],D('10'))
        postres={**contrato,'filtros':{**contrato['filtros'],'grupo':'POSTRES'}}
        monto,ref=leer_corte_contrato(self.lineas[1],postres)
        self.assertEqual(monto,D('20'))
        self.assertEqual(D(ref['venta_separada']),D('10'))

    def test_enlace_solo_metadata_y_cierre_lee_fuente_sin_excel(self):
        self.assertEqual(self.enlazar()['lineas'],12)
        self.nomina()
        resultado, linea = self.actualizar()
        self.assertEqual(resultado['actualizadas'],1)
        self.assertEqual(linea.monto_presupuesto,D('120'))
        self.assertEqual(linea.monto_real,D('100'))
        self.assertTrue(real_nativo_vigente(linea, {}))
        self.assertTrue(linea.metadata['real_nativo']['referencias']['nomina_lineas'])
        from reportes.services_fuentes_nativas import estado_conexiones
        estado=estado_conexiones(date(2028,2,1),'REVISADO')
        self.assertEqual((estado['partidas'],estado['conectadas'],estado['documentadas']),(1,1,1))
        # El editor y el Estado de Resultados consumen el mismo recibo.
        from reportes.services_presupuesto_maestro import PresupuestoMaestroService
        self.assertEqual(PresupuestoMaestroService()._line_actual(linea,{},set(),{})[0],D('100'))
        linea.metadata['fuente_nativa']['filtros']['codigos_nomina']=['24']
        self.assertFalse(real_nativo_vigente(linea,{}))

    def test_editor_reconoce_contrato_y_ausencia_nativa_sin_fallback_agregado(self):
        from reportes.services_presupuesto_catalogos import source_state_for, SOURCE_AUTO_WITHOUT_DATA, SOURCE_AUTO_WITH_DATA
        from reportes.services_presupuesto_maestro import PresupuestoMaestroService
        self.enlazar()
        linea = LineaPresupuestoMensual.objects.select_related('rubro').get(pk=self.lineas[1].pk)
        self.assertEqual(source_state_for(linea.rubro,linea),SOURCE_AUTO_WITHOUT_DATA)
        self.nomina()
        _,linea=self.actualizar()
        self.assertEqual(source_state_for(linea.rubro,linea),SOURCE_AUTO_WITH_DATA)
        self.assertEqual(PresupuestoMaestroService()._line_actual(self.lineas[2],{'nomina':D('900')},set(),{})[0],None)

    def test_ausencia_no_es_cero_ni_cierre_completo(self):
        self.enlazar()
        resultado, linea = self.actualizar()
        self.assertEqual(resultado['sin_enlace'],0)
        self.assertEqual(resultado['pendientes'],1)
        self.assertIsNone(linea.monto_real)
        self.assertFalse(real_nativo_vigente(linea,{}))

    def test_residual_por_linea_no_publica_subtotal(self):
        self.enlazar(); self.nomina(conceptos='90')
        _, linea = self.actualizar()
        self.assertIsNone(linea.monto_real)
        self.assertIn('Conservación por línea', linea.metadata['real_nativo']['motivo'])

    def test_captura_manual_se_conserva(self):
        self.enlazar()
        linea=self.lineas[1]
        linea.refresh_from_db()
        linea.monto_real=D('17'); linea.fuente_real='MANUAL:fixture'; linea.save()
        resultado,linea=self.actualizar()
        self.assertEqual(resultado['protegidas'],1)
        self.assertEqual(linea.monto_real,D('17'))

    def test_plan_caduco_no_cambia_contrato(self):
        args=self.args(); plan=planificar_fuentes(**args)
        self.rubro.metadata['otro']='Cambio concurrente'; self.rubro.save()
        with self.assertRaises(ValidationError):
            aplicar_fuentes(self.user,**args,plan_digest=digest(plan))
        self.rubro.refresh_from_db()
        self.assertNotIn('fuente_nativa',self.rubro.metadata)

    def test_no_admite_actor_falso_ni_claves_libres_ni_particion_superpuesta(self):
        args=self.args({**self.contrato,'aprobado_por':self.user.pk+100})
        plan=planificar_fuentes(**args)
        with self.assertRaises(ValidationError):
            aplicar_fuentes(self.user,**args,plan_digest=digest(plan))
        with self.assertRaises(ValidationError):
            planificar_fuentes(**self.args({**self.contrato,'sql':'SELECT *'}))
        segundo=RubroPresupuesto.objects.create(area=self.area, concepto='Duplicado', metadata={'naturaleza_financiera':'OPERACION'})
        for mes in range(1,13):
            LineaPresupuestoMensual.objects.create(rubro=segundo,periodo=date(2028,mes,1),version='REVISADO')
        args=self.args(); args['enlaces'].append({**args['enlaces'][0], 'rubro_id':segundo.pk})
        with self.assertRaisesMessage(ValidationError,'comparten conceptos'):
            planificar_fuentes(**args)

    def test_contrato_no_se_extiende_a_otro_ejercicio_ni_original(self):
        otra = LineaPresupuestoMensual.objects.create(rubro=self.rubro,periodo=date(2029,2,1),version='REVISADO')
        original = LineaPresupuestoMensual.objects.create(rubro=self.rubro,periodo=date(2028,2,1),version='ORIGINAL')
        self.enlazar()
        self.rubro.refresh_from_db(); otra.refresh_from_db(); original.refresh_from_db()
        self.assertNotIn('fuente_nativa',self.rubro.metadata)
        self.assertNotIn('fuente_nativa',otra.metadata)
        self.assertNotIn('fuente_nativa',original.metadata)

    def obligacion(self, origen, monto='25', estado='PENDIENTE', gasto=None):
        from reportes.models import CentroCosto, CategoriaGasto, ObligacionGasto
        centro,_=CentroCosto.objects.get_or_create(codigo='C-OBL',defaults={'nombre':'Centro fixture','tipo':'CORPORATIVO'})
        categoria,_=CategoriaGasto.objects.get_or_create(codigo='C-OBL',defaults={'nombre':'Categoría fixture','capa_objetivo':'EMPRESA'})
        return ObligacionGasto.objects.create(origen='VARIABLE',area=self.area,rubro=origen,
            centro_costo=centro,categoria_gasto=categoria,concepto='Obligación fixture',
            periodo=date(2028,2,1),fecha_gasto=date(2028,2,1),fecha_vencimiento=date(2028,2,28),
            monto_reconocido=D(monto),estado=estado,gasto_operativo=gasto)

    def test_obligacion_reconocida_no_es_pago_y_subtotal_conserva_pendientes(self):
        origen=RubroPresupuesto.objects.create(area=self.area,concepto='Papelería origen')
        faltante=RubroPresupuesto.objects.create(area=self.area,concepto='Papelería otro centro')
        self.contrato={**self.contrato,'lector':'OBLIGACIONES_RUBROS','filtros':{'rubro_ids':[origen.pk,faltante.pk]}}
        self.enlazar()
        obligacion=self.obligacion(origen)
        _,linea=self.actualizar()
        self.assertEqual(linea.monto_real,D('25'))
        self.assertEqual(linea.metadata['real_nativo']['pendientes'],[faltante.pk])
        self.assertEqual(linea.metadata['real_nativo']['referencias']['obligaciones'],[obligacion.pk])
        self.assertTrue(real_nativo_vigente(linea,{}))
        obligacion.estado='CANCELADO'; obligacion.save()
        _,linea=self.actualizar()
        self.assertIsNone(linea.monto_real)
        self.assertFalse(real_nativo_vigente(linea,{}))

    def test_gasto_documentado_reutiliza_devengo_anual_y_preserva_centavos(self):
        from unittest.mock import patch
        from reportes.models import GastoOperativoMensual, ReglaFuenteRubro
        from reportes.services_fuentes_nativas import leer_corte_contrato, CoberturaIncompletaFuente
        origen = RubroPresupuesto.objects.create(area=self.area, concepto='Licencia anual')
        obligacion = self.obligacion(origen, monto='100.01')
        obligacion.periodo = date(2028,1,1)
        obligacion.categoria_gasto.codigo = 'SISTEMAS_SUC'
        obligacion.categoria_gasto.save()
        gasto = GastoOperativoMensual.objects.create(periodo=date(2028,1,1),
            centro_costo=obligacion.centro_costo, categoria_gasto=obligacion.categoria_gasto,
            monto=D('100.01'), tipo_dato='REAL', capturado_por=self.user, archivo_soporte='fixture.pdf',
            cobertura_mes_inicio=date(2028,1,1), cobertura_mes_fin=date(2028,12,1))
        obligacion.gasto_operativo=gasto
        obligacion.save()
        ReglaFuenteRubro.objects.create(rubro=origen, tipo_fuente='OBLIGACION_GASTO',
            categoria_gasto=obligacion.categoria_gasto, centro_costo=obligacion.centro_costo,
            filtros={'desde':'2028-01'}, modo_asignacion='CANONICA')
        contrato = {**self.contrato, 'lector':'GASTOS_DOCUMENTADOS', 'filtros':{'rubro_ids':[origen.pk]}}
        with patch('reportes.services_rentabilidad_gastos._archivo_disponible', return_value=True):
            montos = [leer_corte_contrato(l, contrato)[0] for l in self.lineas]
        self.assertEqual(sum(montos), D('100.01'))
        self.assertEqual(montos[1], D('8.33'))
        self.assertEqual(montos[-1], D('8.38'))
        faltante = RubroPresupuesto.objects.create(area=self.area, concepto='Otro contrato sin recibo')
        self.contrato = {**contrato, 'filtros':{'rubro_ids':[origen.pk, faltante.pk]}}
        self.enlazar()
        with patch('reportes.services_rentabilidad_gastos._archivo_disponible', return_value=True):
            _, linea = self.actualizar()
        self.assertEqual(linea.monto_real, D('8.33'))
        self.assertEqual(linea.metadata['real_nativo']['pendientes'], [faltante.pk])
        with patch('reportes.services_rentabilidad_gastos._archivo_disponible', return_value=False):
            with self.assertRaises(CoberturaIncompletaFuente):
                leer_corte_contrato(self.lineas[1], contrato)
        gasto.refresh_from_db(); obligacion.refresh_from_db()
        self.assertEqual(gasto.monto, D('100.01'))
        self.assertEqual(obligacion.monto_reconocido, D('100.01'))

    def test_reparto_documentado_no_regresa_al_rubro_del_contrato(self):
        from unittest.mock import patch
        from reportes.models import GastoOperativoMensual, GastoRecurrente, GastoRecurrenteVersion, ReglaFuenteRubro
        from reportes.services_fuentes_nativas import leer_corte_contrato, CoberturaIncompletaFuente
        origen = RubroPresupuesto.objects.create(area=self.area, concepto='Contrato de licencia')
        obligacion = self.obligacion(origen, monto='100')
        obligacion.categoria_gasto.codigo = 'SISTEMAS_SUC'
        obligacion.categoria_gasto.save()
        recurrente = GastoRecurrente.objects.create(area=self.area, rubro=origen,
            centro_costo=obligacion.centro_costo, categoria_gasto=obligacion.categoria_gasto,
            concepto='Contrato de licencia')
        version = GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente,
            vigencia_inicio=date(2028,2,1), monto=D('100'))
        gasto = GastoOperativoMensual.objects.create(periodo=date(2028,2,1),
            centro_costo=obligacion.centro_costo, categoria_gasto=obligacion.categoria_gasto,
            monto=D('100'), tipo_dato='REAL', capturado_por=self.user,
            archivo_soporte='fixture.pdf', cobertura_mes_inicio=date(2028,2,1),
            cobertura_mes_fin=date(2028,2,1))
        obligacion.gasto_operativo = gasto
        obligacion.gasto_recurrente = recurrente
        obligacion.version_recurrente = version
        obligacion.save()
        destinos = []
        for porcentaje in (40, 60):
            destino = RubroPresupuesto.objects.create(area=self.area, concepto=f'Destino {porcentaje}')
            destinos.append(destino)
            ReglaFuenteRubro.objects.create(rubro=destino, tipo_fuente='GASTO_OPERATIVO',
                categoria_gasto=obligacion.categoria_gasto, centro_costo=obligacion.centro_costo,
                modo_asignacion='DISTRIBUCION', filtros={'desde':'2028-02','porcentaje':porcentaje})
        contrato = {**self.contrato, 'lector':'GASTOS_DOCUMENTADOS', 'filtros':{'rubro_ids':[origen.pk]}}
        with patch('reportes.services_rentabilidad_gastos._archivo_disponible', return_value=True):
            with self.assertRaises(CoberturaIncompletaFuente):
                leer_corte_contrato(self.lineas[1], contrato)
            contrato['filtros']['rubro_ids'] = [destinos[0].pk]
            self.assertEqual(leer_corte_contrato(self.lineas[1], contrato)[0], D('40'))

    def test_gastos_documentados_no_se_solapan_con_obligaciones_ni_lineas(self):
        from django.core.exceptions import ValidationError
        origen = RubroPresupuesto.objects.create(area=self.area, concepto='Fuente compartida')
        otro = RubroPresupuesto.objects.create(area=self.area, concepto='Destino duplicado',
            metadata={'naturaleza_financiera':'OPERACION'})
        for mes in range(1,13):
            LineaPresupuestoMensual.objects.create(rubro=otro, periodo=date(2028,mes,1), version='REVISADO')
        gastos = {**self.contrato, 'lector':'GASTOS_DOCUMENTADOS', 'filtros':{'rubro_ids':[origen.pk]}}
        args = self.args(gastos)
        args['enlaces'].append({'rubro_id':otro.pk, 'evidencia':'Misma fuente explícita',
            'fuente_nativa':{**self.contrato,'lector':'OBLIGACIONES_RUBROS','filtros':{'rubro_ids':[origen.pk]}}})
        with self.assertRaises(ValidationError):
            planificar_fuentes(**args)

    def test_gasto_documentado_y_regla_generica_del_mismo_rubro_no_se_duplican(self):
        from reportes.models import CategoriaGasto, CentroCosto, ReglaFuenteRubro
        origen = RubroPresupuesto.objects.create(area=self.area, concepto='Gasto primario')
        categoria = CategoriaGasto.objects.create(codigo='ADMIN_CORP', nombre='Administración')
        centro = CentroCosto.objects.create(codigo='FUENTE-DOC', nombre='Corporativo', tipo='CORPORATIVO')
        regla = ReglaFuenteRubro.objects.create(rubro=origen, tipo_fuente='GASTO_OPERATIVO',
            categoria_gasto=categoria, centro_costo=centro, modo_asignacion='CANONICA')
        otro = RubroPresupuesto.objects.create(area=self.area, concepto='Otro destino',
            metadata={'naturaleza_financiera':'OPERACION'})
        for mes in range(1,13):
            LineaPresupuestoMensual.objects.create(rubro=otro, periodo=date(2028,mes,1), version='REVISADO')
        contrato = {**self.contrato, 'lector':'GASTOS_DOCUMENTADOS', 'filtros':{'rubro_ids':[origen.pk]}}
        args = self.args(contrato)
        args['enlaces'].append({'rubro_id':otro.pk, 'source_rule_ids':[regla.pk],
            'evidencia':'Regla de la misma fuente primaria'})
        with self.assertRaises(ValidationError):
            planificar_fuentes(**args)

    def test_obligacion_y_gasto_vinculado_se_suman_una_vez_en_cierre_nativo(self):
        self.comprobar_gasto_unico('OBLIGACIONES_RUBROS')

    def test_linea_primaria_y_su_gasto_vinculado_se_suman_una_vez(self):
        self.comprobar_gasto_unico('LINEAS_REALES')

    def comprobar_gasto_unico(self, lector):
        from reportes.models import GastoOperativoMensual, ReglaFuenteRubro
        origen=RubroPresupuesto.objects.create(area=self.area,concepto='Papelería origen')
        filtros={'rubro_ids':[origen.pk]}
        if lector == 'LINEAS_REALES':
            filtros['version']='ORIGINAL'
            LineaPresupuestoMensual.objects.create(rubro=origen,periodo=date(2028,2,1),version='ORIGINAL',
                monto_real=D('25'),fuente_real='MANUAL:fixture')
        self.contrato={**self.contrato,'lector':lector,'filtros':filtros}
        self.enlazar()
        obligacion=self.obligacion(origen)
        gasto=GastoOperativoMensual.objects.create(periodo=date(2028,2,1),centro_costo=obligacion.centro_costo,
            categoria_gasto=obligacion.categoria_gasto,monto=D('25'),tipo_dato='REAL',capturado_por=self.user)
        obligacion.gasto_operativo=gasto; obligacion.save()
        legado=RubroPresupuesto.objects.create(area=self.area,concepto='Otro gasto')
        regla=ReglaFuenteRubro.objects.create(rubro=legado,tipo_fuente='GASTO_OPERATIVO',categoria_gasto=obligacion.categoria_gasto)
        segunda=LineaPresupuestoMensual.objects.create(rubro=legado,periodo=date(2028,2,1),version='REVISADO',
            metadata={'presupuesto_nativo':True,'source_rule_ids':[regla.pk]})
        _,linea=self.actualizar(); segunda.refresh_from_db()
        self.assertEqual(linea.monto_real,D('25'))
        self.assertIsNone(segunda.monto_real)
        # El lector compartido conserva el comportamiento anterior fuera del cierre nativo.
        from reportes.services_presupuesto_real import PresupuestoRealConsolidacionService
        self.assertEqual(PresupuestoRealConsolidacionService._build_gasto_index(date(2028,2,1))[0]['monto'],D('25'))

    def test_lector_de_control_reutiliza_motor_y_cambio_de_regla_invalida_recibo(self):
        from unittest.mock import patch
        from reportes.models import ReglaFuenteRubro
        from reportes.services_presupuesto_nativo import CAMPOS_REGLA
        origen=RubroPresupuesto.objects.create(area=self.area,concepto='Consumo total origen')
        regla=ReglaFuenteRubro.objects.create(rubro=origen,tipo_fuente='CONSUMO_MP',modo_asignacion='CONTROL',
            filtros={'desde':'2028-01','total_empresa':True})
        firma=digest(ReglaFuenteRubro.objects.filter(pk=regla.pk).values(*CAMPOS_REGLA).get())
        self.contrato={**self.contrato,'lector':'CONTROL_ERP','filtros':{'regla_id':regla.pk,'firma':firma}}
        self.enlazar()
        with patch('reportes.services_presupuesto_real.PresupuestoRealConsolidacionService._monto_regla',return_value=(D('80'),True)) as motor:
            _,linea=self.actualizar()
        self.assertEqual(linea.monto_real,D('80'))
        self.assertEqual(motor.call_args.args[0].pk,regla.pk)
        self.assertTrue(real_nativo_vigente(linea,{}))
        regla.filtros={'total_empresa':False};regla.save()
        self.assertFalse(real_nativo_vigente(linea,{}))

    def test_contrato_nomina_y_regla_nomina_no_pueden_duplicarse(self):
        from reportes.models import ReglaFuenteRubro
        otro=RubroPresupuesto.objects.create(area=self.area,concepto='Sueldo duplicado',metadata={'naturaleza_financiera':'OPERACION'})
        regla=ReglaFuenteRubro.objects.create(rubro=otro,tipo_fuente='NOMINA_CONCEPTO',filtros={'tipo_concepto':'PERCEPCION','codigos_concepto':['1']})
        for mes in range(1,13):
            LineaPresupuestoMensual.objects.create(rubro=otro,periodo=date(2028,mes,1),version='REVISADO',metadata={'source_rule_ids':[regla.pk]})
        with self.assertRaisesMessage(ValidationError,'partición común'):
            planificar_fuentes(**self.args())

    def test_control_costo_no_certifica_subtotal_con_productos_sin_costo(self):
        from unittest.mock import patch
        from reportes.models import ReglaFuenteRubro
        from reportes.services_presupuesto_nativo import CAMPOS_REGLA
        from reportes.services_fuentes_nativas import leer_corte_contrato, CoberturaIncompletaFuente
        origen = RubroPresupuesto.objects.create(area=self.area, concepto='Costo reventa origen')
        regla = ReglaFuenteRubro.objects.create(rubro=origen, tipo_fuente='COSTO_REVENTA', modo_asignacion='CONTROL')
        contrato = {**self.contrato, 'lector':'CONTROL_ERP', 'filtros':{'regla_id':regla.pk,
            'firma':digest(ReglaFuenteRubro.objects.filter(pk=regla.pk).values(*CAMPOS_REGLA).get())}}
        with patch('reportes.services_presupuesto_real.PresupuestoRealConsolidacionService._build_costo_reventa_index',
                return_value={'total':D('80'), 'con_datos':True, 'sin_costo':1}):
            with self.assertRaises(CoberturaIncompletaFuente):
                leer_corte_contrato(self.lineas[1], contrato)

    def test_control_merma_sin_receta_no_certifica_real_cero(self):
        from control.models import MermaPOS
        from reportes.models import ReglaFuenteRubro
        from reportes.services_presupuesto_nativo import CAMPOS_REGLA
        from reportes.services_fuentes_nativas import leer_corte_contrato, CoberturaIncompletaFuente
        origen = RubroPresupuesto.objects.create(area=self.area, concepto='Merma origen')
        regla = ReglaFuenteRubro.objects.create(rubro=origen, tipo_fuente='MERMA_PRODUCTO', modo_asignacion='CONTROL')
        contrato = {**self.contrato, 'lector':'CONTROL_ERP', 'filtros':{'regla_id':regla.pk,
            'firma':digest(ReglaFuenteRubro.objects.filter(pk=regla.pk).values(*CAMPOS_REGLA).get())}}
        MermaPOS.objects.create(fecha=date(2028,2,2), producto_texto='Sin receta', cantidad=2)
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self.lineas[1], contrato)

    def test_costo_complementos_sigue_particion_y_no_omite_identidades_sin_fk(self):
        from pos_bridge.models import PointProduct, PointProductCategory
        from pos_bridge.models.sales_pipeline import PointSalesDailyProductFact
        from reportes.models import ProductoReventaCosto, ProductBusinessRule, ReglaFuenteRubro
        from reportes.services_presupuesto_nativo import CAMPOS_REGLA
        from reportes.services_fuentes_nativas import leer_corte_contrato, CoberturaIncompletaFuente
        origen = RubroPresupuesto.objects.create(area=self.area, concepto='Costo complementos')
        regla = ReglaFuenteRubro.objects.create(rubro=origen, tipo_fuente='COSTO_REVENTA', modo_asignacion='CONTROL')
        contrato = {**self.contrato, 'lector':'CONTROL_ERP', 'filtros':{'regla_id':regla.pk,
            'firma':digest(ReglaFuenteRubro.objects.filter(pk=regla.pk).values(*CAMPOS_REGLA).get())}}
        comp = RubroPresupuesto.objects.create(area=self.area, concepto='Ingreso complementos')
        politica = {**self.contrato, 'lector':'VENTAS_POS_PARTICION', 'filtros':{
            'grupo':'COMPLEMENTOS', 'complementos_nombres':['VELA REPUESTO'],
            'separados_nombres':['TARJETA DE REGALO']}}
        LineaPresupuestoMensual.objects.create(rubro=comp, periodo=date(2028,2,1), version='REVISADO',
            metadata={'fuente_nativa':politica})
        for nombre in ('Pastel', 'TARJETA DE REGALO'):
            PointProductCategory.objects.create(codigo_point=nombre, nombre=nombre, category='REVENTA')
        ProductBusinessRule.objects.create(product_name='Pastel', classification='FABRICADO', is_fixed=True)
        for nombre in ('Pastel', 'TARJETA DE REGALO', 'VELA REPUESTO'):
            PointSalesDailyProductFact.objects.create(sale_date=date(2028,2,2), sucursal_nombre='Fixture',
                producto_nombre_historico=nombre, total_cantidad=2, total_venta=25, total_venta_neta=25)
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self.lineas[1], contrato)
        producto = PointProduct.objects.create(external_id='COSTO-VELA', name='Nombre comercial actualizado')
        PointSalesDailyProductFact.objects.filter(producto_nombre_historico='VELA REPUESTO').update(point_product=producto)
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self.lineas[1], contrato)
        ProductoReventaCosto.objects.create(producto_point=producto, costo_unitario=D('4.50'),
            fecha_vigencia=date(2028,2,1), fuente='TEST', source_hash='costo-vela')
        from reportes.services_fuentes_nativas import _corte_ventas_pos
        from reportes.services_presupuesto_real import PresupuestoRealConsolidacionService
        _, seleccion = _corte_ventas_pos(self.lineas[1], politica)
        self.assertEqual(seleccion['complementos_fact_ids'], list(PointSalesDailyProductFact.objects.filter(
            producto_nombre_historico='VELA REPUESTO').values_list('pk', flat=True)))
        indice = PresupuestoRealConsolidacionService()._build_costo_reventa_index(
            date(2028,2,1), fact_ids=seleccion['complementos_fact_ids'])
        self.assertEqual(indice['sin_costo'], 0, indice)
        monto, refs = leer_corte_contrato(self.lineas[1], contrato)
        self.assertEqual(monto, D('9'))
        self.assertEqual(refs['venta_separada'], '25.00')
        self.assertEqual(refs['pendientes'], ['aplicacion_tarjetas_regalo'])

    def test_reales_erp_reutiliza_captura_y_no_presupuesto_ni_reales_obsoletos(self):
        origen=RubroPresupuesto.objects.create(area=self.area,concepto='Papelería capturada')
        self.contrato={**self.contrato,'lector':'LINEAS_REALES','filtros':{'rubro_ids':[origen.pk],'version':'ORIGINAL'}}
        self.enlazar()
        fuente=LineaPresupuestoMensual.objects.create(rubro=origen,periodo=date(2028,2,1),version='ORIGINAL',
            monto_presupuesto=D('500'),monto_real=D('40'),fuente_real='MANUAL:fixture')
        _,linea=self.actualizar()
        self.assertEqual(linea.monto_real,D('40'))
        self.assertTrue(real_nativo_vigente(linea,{}))
        fuente.monto_real=D('45');fuente.save()
        self.assertFalse(real_nativo_vigente(linea,{}))
        _,linea=self.actualizar()
        self.assertEqual(linea.monto_real,D('45'))
        fuente.metadata={'sin_datos_fuente':True};fuente.save()
        _,linea=self.actualizar()
        self.assertIsNone(linea.monto_real)

    def test_reales_erp_no_puede_leer_otro_agregado_nativo(self):
        origen=RubroPresupuesto.objects.create(area=self.area,concepto='Origen agregado')
        self.contrato={**self.contrato,'lector':'LINEAS_REALES','filtros':{'rubro_ids':[origen.pk],'version':'ORIGINAL'}}
        self.enlazar()
        LineaPresupuestoMensual.objects.create(rubro=origen,periodo=date(2028,2,1),version='ORIGINAL',
            monto_real=D('40'),fuente_real='AUTO:NATIVO')
        _,linea=self.actualizar()
        self.assertIsNone(linea.monto_real)
        self.assertIn('registro primario',linea.metadata['real_nativo']['motivo'])

    def test_cambio_concurrente_no_firma_un_importe_con_otro_estado(self):
        from unittest.mock import patch
        from reportes.services_fuentes_nativas import _lineas_reales_origen
        origen=RubroPresupuesto.objects.create(area=self.area,concepto='Origen concurrente')
        self.contrato={**self.contrato,'lector':'LINEAS_REALES','filtros':{'rubro_ids':[origen.pk],'version':'ORIGINAL'}}
        self.enlazar()
        fuente=LineaPresupuestoMensual.objects.create(rubro=origen,periodo=date(2028,2,1),version='ORIGINAL',
            monto_real=D('40'),fuente_real='MANUAL:fixture')
        def leer_y_cambiar(*args):
            corte=_lineas_reales_origen(*args)
            fuente.monto_real=D('45');fuente.save()
            return corte
        with patch('reportes.services_fuentes_nativas._lineas_reales_origen',side_effect=leer_y_cambiar) as lector:
            _,linea=self.actualizar()
        self.assertEqual(lector.call_count,1)
        self.assertEqual(linea.monto_real,D('40'))
        self.assertFalse(real_nativo_vigente(linea,{}))
