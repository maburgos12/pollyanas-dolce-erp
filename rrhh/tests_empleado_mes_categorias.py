from concurrent.futures import ThreadPoolExecutor
from datetime import date
from threading import Barrier

from django.contrib.auth import get_user_model
from django.core.exceptions import PermissionDenied, ValidationError
from django.db import close_old_connections, connection
from scripts.migration_test_executor import MigrationTestExecutor as MigrationExecutor
from django.test import TestCase, TransactionTestCase
from django.urls import reverse

from core.models import Sucursal
from core.navigation import build_nav_groups
from rrhh import services_empleado_mes as s
from rrhh.models import Empleado, PeriodoEmpleadoMes, EvaluacionEmpleadoMes
from rrhh.models_empleado_mes import CRITERIOS
from rrhh import tests_empleado_mes as backend


class CategoriaFixture:
    @classmethod
    def setUpTestData(cls):
        backend.EmpleadoMesTests.setUpTestData.__func__(cls)
        user = get_user_model().objects.create_user('jefa_ventas_categorias')
        cls.jefes['VENTAS'] = user
        cls.jv = Empleado.objects.create(nombre='Jefa Ventas', codigo='CATJV', departamento='VENTAS', nivel_organizacional='JEFATURA', usuario_erp=user)
        cls.matriz = Sucursal.objects.create(codigo='CAT_MATRIZ', nombre='Matriz comercial')
        cls.otra = Sucursal.objects.create(codigo='CAT_OTRA', nombre='Otra sucursal')
        cls.cedis, _ = Sucursal.objects.get_or_create(codigo='CEDIS', defaults={'nombre': 'CEDIS'})
        cls.equipos['VENTAS'] = [Empleado.objects.create(nombre=f'Vendedor {i}', codigo=f'CATV{i}', departamento='VENTAS', departamento_origen='VENTAS', jefe_directo=cls.jv, sucursal_ref=sucursal) for i, sucursal in enumerate((cls.matriz, cls.otra, cls.cedis))]
        cls.lv = [Empleado.objects.create(nombre=f'Repartidor {i}', codigo=f'CATLV{i}', departamento='VENTAS', departamento_origen='LOGISTICA', puesto_operativo='REPARTIDOR', jefe_directo=cls.jv, sucursal_ref=cls.matriz) for i in range(3)]
        jp = cls.equipos['PRODUCCION'][0].jefe_directo
        cls.lp = [Empleado.objects.create(nombre=f'Logistica Produccion {i}', codigo=f'CATLP{i}', departamento='PRODUCCION', departamento_origen='LOGISTICA', puesto_operativo=puesto, jefe_directo=jp) for i, puesto in enumerate(('ENVIO_SUCURSAL', 'CUARTOS_FRIOS', 'ENVIO_SUCURSAL'))]

    def abrir(self, categoria):
        return s.abrir_periodo(self.rh, self.hoy.replace(day=1), categoria=categoria)

    def enviar(self, user, periodo, empleado):
        e = s.postular(user, periodo.pk, empleado.pk)
        return s.guardar_evaluacion(user, e.pk, calificaciones=dict.fromkeys(CRITERIOS, 5), comentarios={}, reconocimiento=False, reconocimiento_detalle='', recomienda=True, justificacion='Evidencia ficticia', version=0, enviar=True)


class EmpleadoMesCategoriasTests(CategoriaFixture, TestCase):
    def test_cuatro_periodos_del_mismo_mes_con_evaluadores_propios(self):
        for categoria, evaluador in [('CEDIS', self.jefes['PRODUCCION']), ('VENTAS', self.jefes['VENTAS']), ('LOGISTICA_VENTAS', self.jefes['VENTAS']), ('LOGISTICA_PRODUCCION', self.jefes['PRODUCCION'])]:
            p = self.abrir(categoria)
            self.assertEqual(p.categoria, categoria)
            self.assertTrue(s.periodos_visibles(evaluador).filter(pk=p.pk).exists())
            with self.assertRaises(ValidationError):
                self.abrir(categoria)
        self.assertEqual(PeriodoEmpleadoMes.objects.count(), 4)
        with self.assertRaises(ValidationError):
            self.abrir('INVENTADA')

    def test_equipos_separados_por_origen_y_dependencia_no_area(self):
        ventas = self.abrir('VENTAS')
        lv = self.abrir('LOGISTICA_VENTAS')
        lp = self.abrir('LOGISTICA_PRODUCCION')
        cedis = self.abrir('CEDIS')
        self.assertCountEqual(s.candidatos(self.jefes['VENTAS'], ventas), self.equipos['VENTAS'][:2])
        self.assertCountEqual(s.candidatos(self.jefes['VENTAS'], lv), self.lv)
        self.assertCountEqual(s.candidatos(self.jefes['PRODUCCION'], lp), self.lp)
        self.assertCountEqual(s.candidatos(self.jefes['PRODUCCION'], cedis), self.equipos['PRODUCCION'])
        Empleado.objects.filter(pk=self.lp[1].pk).update(area='VENTAS')
        self.assertIn(self.lp[1], s.candidatos(self.jefes['PRODUCCION'], lp))
        self.assertFalse(s.candidatos(self.jefes['VENTAS'], lp).exists())
        self.assertFalse(s.candidatos(self.jefes['PRODUCCION'], lv).exists())
        for empleado in (self.equipos['VENTAS'][2], self.lv[0]):
            with self.assertRaises(PermissionDenied):
                s.postular(self.jefes['VENTAS'], ventas.pk, empleado.pk)

    def test_ventas_rechaza_sucursal_ausente_inactiva_y_relacion_ajena(self):
        p = self.abrir('VENTAS')
        empleado = self.equipos['VENTAS'][0]
        for cambios in ({'sucursal_ref': None}, {'activo': False}, {'tipo_personal': 'EXTERNO'}, {'jefe_directo': self.equipos['PRODUCCION'][0].jefe_directo}):
            with self.subTest(cambios=cambios):
                original = Empleado.objects.get(pk=empleado.pk)
                Empleado.objects.filter(pk=empleado.pk).update(**cambios)
                with self.assertRaises(PermissionDenied):
                    s.postular(self.jefes['VENTAS'], p.pk, empleado.pk)
                Empleado.objects.filter(pk=empleado.pk).update(**{k: getattr(original, k) for k in cambios})
        self.matriz.activa = False
        self.matriz.save()
        self.assertNotIn(empleado, s.candidatos(self.jefes['VENTAS'], p))

    def test_ventas_accede_sin_permiso_global_y_no_ve_cedis(self):
        ventas = self.abrir('VENTAS')
        cedis = self.abrir('CEDIS')
        self.assertTrue(s.puede_acceder(self.jefes['VENTAS']))
        self.assertFalse(s.puede_ver_todo(self.jefes['VENTAS']))
        self.assertFalse(s.periodos_visibles(self.jefes['VENTAS']).filter(pk=cedis.pk).exists())
        self.assertFalse(s.periodos_visibles(self.jefes['PRODUCCION']).filter(pk=ventas.pk).exists())
        self.assertIn('/rrhh/empleado-del-mes/', str(build_nav_groups(self.jefes['VENTAS'], '/')))

    def test_doble_postulacion_mensual_incluye_periodo_anterior(self):
        cedis = self.abrir('CEDIS')
        PeriodoEmpleadoMes.objects.filter(pk=cedis.pk).update(incluye_logistica_cedis=True)
        cedis.refresh_from_db()
        lp = self.abrir('LOGISTICA_PRODUCCION')
        s.postular(self.jefes['PRODUCCION'], cedis.pk, self.lp[0].pk)
        self.assertNotIn(self.lp[0], s.candidatos(self.jefes['PRODUCCION'], lp))
        with self.assertRaises(ValidationError):
            s.postular(self.jefes['PRODUCCION'], lp.pk, self.lp[0].pk)
        self.assertEqual(EvaluacionEmpleadoMes.objects.count(), 1)

    def test_ciclo_independiente_de_cada_categoria(self):
        for categoria, dep, equipo in [('VENTAS', 'VENTAS', self.equipos['VENTAS']), ('LOGISTICA_VENTAS', 'VENTAS', self.lv), ('LOGISTICA_PRODUCCION', 'PRODUCCION', self.lp)]:
            with self.subTest(categoria=categoria):
                p = self.abrir(categoria)
                e = self.enviar(self.jefes[dep], p, equipo[0])
                with self.assertRaises(ValidationError):
                    s.elegir(self.rh, p.pk, e.pk, 'Evidencia', 0)
                self.enviar(self.jefes[dep], p, equipo[1])
                with self.assertRaises(ValidationError):
                    s.postular(self.jefes[dep], p.pk, equipo[0].pk)
                p = s.elegir(self.rh, p.pk, e.pk, 'Contribucion documentada', 0)
                p = s.aprobar_premio(self.rh, p.pk, 'vales', 'Premio ficticio', '500.00', p.version)
                s.entregar(self.rh, p.pk, self.hoy, 'RRHH', 'Acuse ficticio', p.version)
        self.assertEqual(PeriodoEmpleadoMes.objects.exclude(entregado_en=None).count(), 3)

    def test_falta_de_jefatura_o_cuenta_inactiva_impide_apertura(self):
        self.jefes['VENTAS'].is_active = False
        self.jefes['VENTAS'].save()
        with self.assertRaises(ValidationError):
            self.abrir('VENTAS')
        self.assertEqual(self.abrir('CEDIS').categoria, 'CEDIS')

    def test_http_selector_categoria_aislamiento_y_respuesta_progresiva(self):
        self.client.force_login(self.rh)
        url = reverse('rrhh:empleado_mes')
        r = self.client.post(url, {'mes': self.hoy.strftime('%Y-%m'), 'categoria': 'VENTAS'}, HTTP_ACCEPT='application/json')
        self.assertEqual(r.status_code, 200)
        self.assertTrue(r.json()['ok'])
        p = PeriodoEmpleadoMes.objects.get(categoria='VENTAS')
        detalle = reverse('rrhh:empleado_mes_detalle', args=[p.pk])
        self.assertIn(detalle, r.json()['redirect'])
        self.assertContains(self.client.get(url), 'Logística de Producción')
        self.assertContains(self.client.get(detalle), 'Ventas')
        self.client.force_login(self.jefes['PRODUCCION'])
        self.assertEqual(self.client.get(detalle).status_code, 404)
        self.client.force_login(self.jefes['VENTAS'])
        r = self.client.post(detalle, {'accion':'postular','empleado':self.equipos['VENTAS'][0].pk}, HTTP_ACCEPT='application/json')
        self.assertTrue(r.json()['ok'])
        r = self.client.post(detalle, {'accion':'postular','empleado':self.equipos['VENTAS'][2].pk}, HTTP_ACCEPT='application/json')
        self.assertEqual(r.status_code, 400)
        self.assertFalse(r.json()['ok'])
        self.assertEqual(p.evaluaciones.count(), 1)

    def test_json_evaluacion_conserva_validacion_y_cierre_independiente(self):
        p = self.abrir('VENTAS')
        otro = self.abrir('LOGISTICA_VENTAS')
        self.client.force_login(self.jefes['VENTAS'])
        for empleado in self.equipos['VENTAS'][:2]:
            e = s.postular(self.jefes['VENTAS'], p.pk, empleado.pk)
            url = reverse('rrhh:empleado_mes_evaluacion', args=[e.pk])
            incompleto = self.client.post(url, {'accion':'enviar','version':0,'nota_metas':'4','recomienda':'si','reconocimiento':'no','justificacion':'Conservar texto'}, HTTP_ACCEPT='application/json')
            self.assertEqual(incompleto.status_code, 400)
            self.assertIn('14 criterios', incompleto.json()['toast']['message'])
            e.refresh_from_db()
            self.assertEqual(e.version, 0)
            datos = {'accion':'enviar','version':0,'recomienda':'si','reconocimiento':'no','justificacion':'Evidencia ficticia', **{f'nota_{k}':'5' for k in CRITERIOS}}
            enviado = self.client.post(url, datos, HTTP_ACCEPT='application/json')
            self.assertTrue(enviado.json()['ok'])
            self.assertIn('#evaluacion', enviado.json()['redirect'])
        self.client.force_login(self.rh)
        detalle = reverse('rrhh:empleado_mes_detalle', args=[p.pk])
        elegido = self.client.post(detalle, {'accion':'elegir','evaluacion':p.evaluaciones.first().pk,'motivo':'Evidencia ficticia','version':0}, HTTP_ACCEPT='application/json')
        self.assertTrue(elegido.json()['ok'])
        p.refresh_from_db(); otro.refresh_from_db()
        self.assertIsNotNone(p.ganador_id)
        self.assertIsNone(otro.ganador_id)
        premio = self.client.post(detalle, {'accion':'premio','tipo':'vales','detalle':'Ficticio','importe':'500','version':p.version}, HTTP_ACCEPT='application/json')
        self.assertTrue(premio.json()['ok'])
        p.refresh_from_db()
        entrega = self.client.post(detalle, {'accion':'entregar','fecha':self.hoy.isoformat(),'responsable':'RRHH','version':p.version}, HTTP_ACCEPT='application/json')
        self.assertTrue(entrega.json()['ok'])

    def test_error_json_identifica_el_campo_y_formulario_usa_captura_segura(self):
        self.client.force_login(self.rh)
        url = reverse('rrhh:empleado_mes')
        r = self.client.post(url, {'categoria':'VENTAS'}, HTTP_ACCEPT='application/json')
        self.assertEqual(r.status_code, 400)
        self.assertIn('Mes evaluado', r.json()['toast']['message'])
        self.assertContains(self.client.get(url), 'data-capture-snapshot="true"')


class EmpleadoMesCategoriasConcurrenciaTests(CategoriaFixture, TransactionTestCase):
    def test_misma_persona_en_dos_categorias_solo_se_postula_una_vez(self):
        self.setUpTestData()
        cedis = self.abrir('CEDIS')
        PeriodoEmpleadoMes.objects.filter(pk=cedis.pk).update(incluye_logistica_cedis=True)
        lp = self.abrir('LOGISTICA_PRODUCCION')
        barrera = Barrier(2)
        empleado_id = self.lp[0].pk
        usuario_id = self.jefes['PRODUCCION'].pk

        def postular(periodo_id):
            close_old_connections()
            try:
                user = get_user_model().objects.get(pk=usuario_id)
                barrera.wait(timeout=15)
                try:
                    s.postular(user, periodo_id, empleado_id)
                    return 'creada'
                except ValidationError:
                    return 'duplicada'
            finally:
                close_old_connections()

        with ThreadPoolExecutor(max_workers=2) as executor:
            resultados = list(executor.map(postular, [cedis.pk, lp.pk]))
        self.assertCountEqual(resultados, ['creada', 'duplicada'])
        self.assertEqual(EvaluacionEmpleadoMes.objects.filter(empleado_id=empleado_id).count(), 1)


class EmpleadoMesCategoriasMigracionTests(TransactionTestCase):
    def test_migracion_conserva_periodo_y_evaluacion_anterior(self):
        antes = ('rrhh', '0070_clima_limite_codigos')
        despues = ('rrhh', '0071_empleado_mes_categorias')
        executor = MigrationExecutor(connection)
        finales = executor.loader.graph.leaf_nodes()
        executor.migrate([antes])
        try:
            apps = executor.loader.project_state([antes]).apps
            User = apps.get_model('auth', 'User')
            user = User.objects.create(username='historico_empleado_mes')
            EmpleadoHistorico = apps.get_model('rrhh', 'Empleado')
            empleado = EmpleadoHistorico.objects.create(nombre='Historico', codigo='HIST_EM')
            Periodo = apps.get_model('rrhh', 'PeriodoEmpleadoMes')
            p = Periodo.objects.create(mes=date(2026, 10, 1), evaluador_produccion_id=user.pk, evaluador_administracion_id=user.pk, creado_por_id=user.pk)
            Evaluacion = apps.get_model('rrhh', 'EvaluacionEmpleadoMes')
            e = Evaluacion.objects.create(periodo_id=p.pk, empleado_id=empleado.pk, evaluador_id=user.pk, nombre_snapshot='Nombre conservado', departamento_snapshot='PRODUCCION', calificaciones={'metas':4}, version=2)
            executor = MigrationExecutor(connection)
            executor.migrate([despues])
            p_actual = PeriodoEmpleadoMes.objects.get(pk=p.pk)
            self.assertEqual(p_actual.categoria, 'CEDIS')
            self.assertTrue(p_actual.incluye_logistica_cedis)
            self.assertEqual(p_actual.evaluador_produccion_id, user.pk)
            e_actual = EvaluacionEmpleadoMes.objects.get(pk=e.pk)
            self.assertEqual(e_actual.calificaciones, {'metas':4})
            self.assertEqual(e_actual.nombre_snapshot, 'Nombre conservado')
            self.assertEqual(e_actual.version, 2)
        finally:
            MigrationExecutor(connection).migrate(finales)
