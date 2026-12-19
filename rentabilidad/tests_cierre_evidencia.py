from datetime import date, datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase
from django.utils.timezone import make_aware

from core.models import Sucursal
from logistica.models import ReparacionUnidad, ReporteUnidad, Unidad

from .services_cierre_evidencia import (
    acreditar_ausencias_operativas, acreditar_evidencia_gastos, acreditar_rcv_ya_devengado,
    distinguir_previsiones_sin_cargo,
    acreditar_unidades_sin_movimiento, revisar_cobertura_gastos,
)


class CierreEvidenciaTests(SimpleTestCase):
    periodo = date(2026, 11, 1)

    def fila(self, rubro=8, sucursal=3, regla=10):
        return dict(rubro_id=rubro, area='gastos-venta', clave='gastos-venta', sucursal_id=sucursal,
                    estado_real='SIN_DATOS_FUENTE', real_observado=None, real_documentado=None,
                    reglas=[{'id': regla}])

    def fondo(self, pendientes=1):
        return {'gastos-venta': dict(reales_pendientes=pendientes, reales_documentados=3,
                                     real_documentado=Decimal('200'), real_erp=Decimal('200'))}

    def aplicar(self, filas, datos, *, contrato=8, tipo='OBLIGACION_GASTO'):
        fondos = self.fondo(len(filas))
        reglas = {f['reglas'][0]['id']: SimpleNamespace(
            pk=f['reglas'][0]['id'], activa=True, rubro_id=f['rubro_id'], modo_asignacion='CANONICA',
            tipo_fuente=tipo, categoria_gasto_id=None, centro_costo_id=None) for f in filas}
        with (patch('rentabilidad.services_cierre_evidencia.ReglaFuenteRubro.objects.in_bulk', return_value=reglas),
              patch('rentabilidad.services_cierre_evidencia.GastoRecurrenteVersion.objects.filter') as contratos,
              patch('rentabilidad.services_cierre_evidencia.leer_gastos_mensuales', return_value=datos)):
            contratos.return_value.values_list.return_value = [(7, contrato)]
            acreditar_evidencia_gastos(self.periodo, filas, fondos)
        return fondos['gastos-venta']

    def renta(self, **opciones):
        return dict(dict(familia='renta', estado='COMPLETO', origen='GASTO_OPERATIVO', regla_id=None,
                         version_recurrente_id=7, registro_id=9, referencia_soporte='CFDI prueba',
                         cobertura_inicio=self.periodo, cobertura_fin=self.periodo, sucursal_id=3,
                         area='gastos-venta', monto_mensual=Decimal('80.00')), **opciones)

    def ciclo(self, **opciones):
        return dict(dict(regla_id=10, familia='electricidad', sucursal_id=3, area='gastos-venta',
                         gasto_id=11, uuid='recibo', mes_factura=date(2026, 10, 1), monto_mensual=None), **opciones)

    def test_renta_usa_identidad_del_contrato_y_el_importe_del_lector(self):
        fila = self.fila()
        caja = self.aplicar([fila], {'filas': [self.renta()]})
        self.assertEqual(fila['evidencia_integral']['gasto_id'], 9)
        self.assertEqual(fila['real_documentado'], Decimal('80'))
        self.assertEqual(caja['real_documentado'], Decimal('280'))
        self.assertEqual(caja['reales_pendientes'], 0)

    def test_no_reconoce_centro_contrato_o_soporte_incorrecto_y_rechaza_dos_fuentes(self):
        for rentas, contrato in [([self.renta(sucursal_id=4)], 8), ([self.renta()], 99),
                                 ([self.renta(referencia_soporte='')], 8),
                                 ([self.renta(), self.renta(registro_id=21)], 8)]:
            with self.subTest(rentas=rentas, contrato=contrato):
                fila = self.fila()
                caja = self.aplicar([fila], {'filas': rentas}, contrato=contrato)
                self.assertNotIn('evidencia_integral', fila)
                self.assertEqual(caja['reales_pendientes'], 1)

    def test_ciclo_documenta_ausencia_del_cargo_sin_cambiar_importes(self):
        fila = self.fila()
        caja = self.aplicar([fila], {'filas': [], 'ciclos_facturacion': [self.ciclo()]},
                            tipo='GASTO_OPERATIVO')
        self.assertEqual(fila['estado_real'], 'CICLO_SIN_FACTURA_DEL_MES')
        self.assertEqual(fila['evidencia_integral']['anterior']['gasto_id'], 11)
        self.assertIsNone(fila['real_documentado'])
        self.assertEqual(caja['real_documentado'], Decimal('200'))
        self.assertEqual(caja['reales_pendientes'], 0)

    def test_ciclo_no_interpreta_otro_centro_o_mes_como_ausencia_propia(self):
        for ciclo in (self.ciclo(regla_id=22), self.ciclo(sucursal_id=2), self.ciclo(mes_factura=self.periodo)):
            with self.subTest(ciclo=ciclo):
                fila = self.fila()
                caja = self.aplicar([fila], {'filas': [], 'ciclos_facturacion': [ciclo]}, tipo='GASTO_OPERATIVO')
                self.assertIsNone(fila['real_documentado'])
                self.assertEqual(caja['reales_pendientes'], 1)


    def test_ausencia_documentada_cubre_solo_rubro_regla_y_centro_exactos(self):
        ausencia = dict(origen='CUOTA_SERVICIO_INCLUIDO', registro_id=104,
                        rubro_id=8, sucursal_id=3, area='gastos-venta', regla_id=10)
        for ausencias, excluye in (
            ([ausencia], True),
            ([{**ausencia, 'sucursal_id': 7}], False),
            ([{**ausencia, 'regla_id': 11}], False),
            ([ausencia, {**ausencia, 'registro_id': 108}], False),
        ):
            with self.subTest(ausencias=ausencias):
                fila = self.fila()
                caja = self.aplicar([fila], {'filas': [], 'ausencias_documentadas': ausencias},
                                     tipo='GASTO_OPERATIVO')
                self.assertEqual(fila['estado_real'], 'NO_APLICA' if excluye else 'SIN_DATOS_FUENTE')
                self.assertEqual(caja['reales_pendientes'], 0 if excluye else 1)
                self.assertIsNone(fila['real_documentado'])

    def test_renta_registrada_prevalece_sobre_ausencia_conflictiva(self):
        fila = self.fila()
        ausencia = dict(origen='CUOTA_SERVICIO_INCLUIDO', registro_id=104,
                        rubro_id=8, sucursal_id=3, area='gastos-venta', regla_id=10)
        self.aplicar([fila], {'filas': [self.renta()], 'ausencias_documentadas': [ausencia]})
        self.assertEqual(fila['evidencia_integral']['tipo'], 'RENTA_RECONOCIDA')
        self.assertEqual(fila['real_documentado'], Decimal('80'))

    def test_rcv_en_nomina_acredita_cobertura_sin_crear_un_control_fiscal(self):
        base = dict(self.fila(rubro=1069, sucursal=1), concepto="Infonavit",
                    reglas=[{"modo": "CANONICA", "clave_fuente": ""}],
                    estado_real="SIN_FUENTE", fuente_real="", enlaces_reales=[], pendientes_fuentes=0)
        evidencia = {
            "por_sucursal": {1: Decimal("9380.40")}, "referencia": "Conceptos mensuales M202611",
            "remanente_empresa": Decimal("58448.51"),
        }
        corporativo = {"rubro_id": 745, "sucursal_id": None, "concepto": "Infonavit-RCV"}
        casos = [({}, self.periodo, evidencia, True),
                 (corporativo, self.periodo, evidencia, True),
                 (corporativo, self.periodo, evidencia | {"remanente_empresa": Decimal("0")}, False),
                 ({"rubro_id": 1034}, self.periodo, evidencia, False),
                 ({"fuente_real": "AUTO:SIPARE"}, self.periodo, evidencia, False),
                 ({"reglas": [{"modo": "CANONICA", "clave_fuente": "SIPARE"}]}, self.periodo, evidencia, False),
                 ({}, date(2026, 10, 1), evidencia, False),
                 ({}, self.periodo, None, False)]
        for cambios, periodo, soporte, acredita in casos:
            with self.subTest(cambios=cambios, periodo=periodo, soporte=soporte):
                fila = base | cambios
                fondos = self.fondo()
                acreditar_rcv_ya_devengado(periodo, [fila], fondos, soporte)
                self.assertEqual(fila["estado_real"], "INCLUIDO_EN_REAL" if acredita else "SIN_FUENTE")
                self.assertIsNone(fila["real_documentado"])
                self.assertEqual(fondos["gastos-venta"]["real_documentado"], Decimal("200"))
                self.assertEqual(fondos["gastos-venta"]["reales_documentados"], 3)
                self.assertEqual(fondos["gastos-venta"]["reales_pendientes"], 0 if acredita else 1)


class RevisionCoberturaGastosTests(SimpleTestCase):
    def test_separa_partidas_sin_vinculo_desgloses_y_fuentes_operativas(self):
        base = dict(clave="gastos-venta", real_observado=None, real_documentado=None,
                    pendientes_fuentes=0, estado_real="SIN_FUENTE")
        filas = [
            base, dict(base, estado_real="REFERENCIA_PRESUPUESTARIA_SIN_REAL"),
            dict(base, estado_real="SIN_DATOS_FUENTE"),
            dict(base, real_observado=Decimal("90"), estado_real="DESGLOSE_NO_CONCILIA"),
            dict(base, real_documentado=Decimal("25"), pendientes_fuentes=1),
            dict(base, evidencia_integral={"tipo": "POINT_TRANSFERENCIA"}),
            dict(base, clave="costos"),
        ]
        costos = {"pendientes": [
            dict(origen="GASTO_OPERATIVO", concepto="Renta", registro_id=80, sucursal_id=2,
                 monto_original=Decimal("110"), detalle="Falta soporte"),
            dict(origen="POINT_TRANSFERENCIA", concepto="Limpieza", registro_id=99, sucursal_id=3,
                 monto_original=None, detalle="Recepción inconsistente",
                 soporte={"incidencias_point": [(99, "RECEPCION_SIN_VALOR_UNICO")]}),
        ]}

        revision = revisar_cobertura_gastos(filas, costos, {"gastos-venta"})

        self.assertEqual(revision["sin_enlace"], {"gastos-venta": 1})
        self.assertEqual(revision["fuentes_sin_datos"], {"gastos-venta": 1})
        self.assertEqual(revision["desgloses"], {"gastos-venta": 2})
        self.assertEqual(revision["fuentes"][0]["importe_origen"], Decimal("110"))
        self.assertEqual(revision["fuentes"][1]["incidencias"], [(99, "RECEPCION_SIN_VALOR_UNICO")])


class PrevisionesSinCargoTests(SimpleTestCase):
    def fila(self, **cambios):
        return {
            'clave': 'gastos-venta', 'concepto': 'Computadora', 'rubro_id': 5,
            'presupuesto': Decimal('0'), 'estado_real': 'SIN_FUENTE',
            'real_observado': None, 'real_documentado': None, 'fuente_real': '',
            'enlaces_reales': [], 'pendientes_fuentes': 0, 'reglas': [],
        } | cambios

    def test_conserva_la_referencia_con_real_nulo_sin_exigir_captura(self):
        filas = [
            self.fila(),
            self.fila(concepto='Artículos para aseo y limpieza', presupuesto=Decimal('100')),
            self.fila(concepto='Decoración', presupuesto=Decimal('200')),
        ]
        gastos = {'reales_pendientes': len(filas), 'real_documentado': Decimal('80')}
        for _ in range(2):
            distinguir_previsiones_sin_cargo(filas, {'gastos-venta': gastos})
        for fila in filas:
            self.assertEqual(fila['estado_real'], 'REFERENCIA_PRESUPUESTARIA_SIN_REAL')
            self.assertIsNone(fila['real_documentado'])
        self.assertEqual(gastos, {'reales_pendientes': 0, 'real_documentado': Decimal('80')})

    def test_conserva_cargos_y_fuentes_pendientes(self):
        cambios = (
            {'real_observado': Decimal('30')},
            {'estado_real': 'SIN_DATOS_FUENTE'},
            {'fuente_real': 'AUTO:NATIVO'},
            {'enlaces_reales': [3]},
            {'pendientes_fuentes': 1},
            {'evidencia_integral': {'incidencia_pendiente': True}},
            {'concepto': 'Arrendamiento local', 'presupuesto': Decimal('5000')},
            {'concepto': 'Teléfono e internet', 'presupuesto': Decimal('200')},
        )
        filas = [self.fila(**cambio) for cambio in cambios]
        antes = [f.copy() for f in filas]
        gastos = {'reales_pendientes': len(filas)}
        distinguir_previsiones_sin_cargo(filas, {'gastos-venta': gastos})
        self.assertEqual(filas, antes)
        self.assertEqual(gastos['reales_pendientes'], len(filas))

    def test_la_regla_manual_debe_corresponder_al_rubro_y_carecer_de_fuente(self):
        for clave, rubro, tipo, excluye in (
            ('', 5, 'MANUAL', True), ('proveedor', 5, 'MANUAL', False),
            ('', 8, 'MANUAL', False), ('', 5, 'GASTO_OPERATIVO', False),
        ):
            with self.subTest(clave=clave, rubro=rubro, tipo=tipo):
                fila = self.fila(reglas=[{'id': 6}])
                gastos = {'reales_pendientes': 1}
                regla = SimpleNamespace(activa=True, rubro_id=rubro, tipo_fuente=tipo,
                                        modo_asignacion='CANONICA', clave_fuente=clave)
                with patch('rentabilidad.services_cierre_evidencia.ReglaFuenteRubro.objects.in_bulk',
                           return_value={6: regla}):
                    distinguir_previsiones_sin_cargo([fila], {'gastos-venta': gastos})
                self.assertEqual(gastos['reales_pendientes'], 0 if excluye else 1)



class CierreUnidadSinMovimientoTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        sucursal = Sucursal.objects.create(codigo="FLOTA", nombre="Flota")
        cls.unidad = Unidad.objects.create(codigo="U01", sucursal=sucursal, descripcion="Unidad de prueba")

    def test_el_presupuesto_no_exige_gasto_y_una_reparacion_sin_importe_aun_requiere_revision(self):
        periodo = date(2026, 11, 1)
        regla = SimpleNamespace(rubro_id=8, tipo_fuente="MANTENIMIENTO_UNIDAD",
                                modo_asignacion="CANONICA", activa=True, filtros={"unidad_codigo": "U01"})

        def corte():
            fila = dict(rubro_id=8, area="logistica", clave="logistica", estado_real="SIN_DATOS_FUENTE",
                        presupuesto=Decimal("2000"), real_observado=None, real_documentado=None, fuente_real="",
                        enlaces_reales=[], pendientes_fuentes=[], reglas=[{"id": 10}])
            fondo = dict(reales_pendientes=1, reales_documentados=0, real_documentado=None, real_erp=None)
            return fila, {"logistica": fondo}

        with patch("rentabilidad.services_cierre_evidencia.ReglaFuenteRubro.objects.in_bulk",
                   return_value={10: regla}):
            reporte = ReporteUnidad.objects.create(
                unidad=self.unidad, tipo=ReporteUnidad.TIPO_FALLA, descripcion="Aviso histórico sin servicio",
            )
            ReporteUnidad.objects.filter(pk=reporte.pk).update(fecha_reporte=make_aware(datetime(2026, 10, 20)))
            ReparacionUnidad.objects.create(unidad=self.unidad, fecha_ingreso=date(2026, 8, 12),
                                            descripcion_falla="Referencia de un costo histórico sin fecha de entrega")
            fila, fondos = corte()
            acreditar_unidades_sin_movimiento(periodo, [fila], fondos)
            acreditar_unidades_sin_movimiento(periodo, [fila], fondos)
            self.assertEqual(fila["estado_real"], "NO_APLICA")
            self.assertEqual(fila["real_documentado"], Decimal("0.00"))
            self.assertEqual(fondos["logistica"]["reales_pendientes"], 0)
            self.assertEqual(fondos["logistica"]["reales_documentados"], 1)

            ReporteUnidad.objects.filter(pk=reporte.pk).update(
                costo_servicio=Decimal("250"), actualizado_en=make_aware(datetime(2026, 11, 12)),
            )
            fila, fondos = corte()
            acreditar_unidades_sin_movimiento(periodo, [fila], fondos)
            self.assertIsNone(fila["real_documentado"])

            ReporteUnidad.objects.filter(pk=reporte.pk).update(costo_servicio=None)
            ReparacionUnidad.objects.create(unidad=self.unidad, fecha_ingreso=date(2026, 11, 2),
                                            descripcion_falla="Pendiente de diagnóstico")
            fila, fondos = corte()
            acreditar_unidades_sin_movimiento(periodo, [fila], fondos)
            self.assertEqual(fila["estado_real"], "SIN_DATOS_FUENTE")
            self.assertIsNone(fila["real_documentado"])
            self.assertEqual(fondos["logistica"]["reales_pendientes"], 1)

            regla.filtros["unidad_codigo"] = "NO-EXISTE"
            fila, fondos = corte()
            acreditar_unidades_sin_movimiento(periodo, [fila], fondos)
            self.assertIsNone(fila["real_documentado"])



class CierreAusenciasOperativasTests(TestCase):
    def test_mantenimiento_sin_trabajo_libera_presupuesto_pero_gasto_pendiente_conserva_revision(self):
        sucursal = Sucursal.objects.create(codigo="EQUIPO", nombre="Sucursal prueba")
        regla = SimpleNamespace(pk=10, rubro_id=8, tipo_fuente="MANTENIMIENTO_EQUIPO",
                                modo_asignacion="CANONICA", activa=True, filtros={"por_sucursal": True})
        periodo = date(2026, 11, 1)
        base = dict(rubro_id=8, area="gastos-venta", clave="gastos-venta", sucursal_id=sucursal.pk,
                    concepto="Mantenimiento equipo/maquinaria", presupuesto=Decimal("100"),
                    estado_real="SIN_DATOS_FUENTE", real_observado=None, real_documentado=None, fuente_real="",
                    enlaces_reales=[], pendientes_fuentes=[], reglas=[{"id": 10}])
        gasto = dict(area="gastos-venta", familia="mantenimiento", sucursal_id=sucursal.pk)
        with patch("rentabilidad.services_cierre_evidencia.ReglaFuenteRubro.objects.in_bulk", return_value={10: regla}):
            for incidencias, estado, restantes in (([], "NO_APLICA", 0), ([gasto], "SIN_DATOS_FUENTE", 1)):
                with self.subTest(estado=estado):
                    fila = base.copy()
                    fondo = dict(reales_pendientes=1, reales_documentados=0, real_documentado=None, real_erp=None)
                    acreditar_ausencias_operativas(periodo, [fila], {"gastos-venta": fondo},
                                                   {"filas": [], "pendientes": incidencias})
                    self.assertEqual(fila["estado_real"], estado)
                    self.assertEqual(fondo["reales_pendientes"], restantes)
                    self.assertEqual(fila["real_documentado"], None if restantes else Decimal("0.00"))
