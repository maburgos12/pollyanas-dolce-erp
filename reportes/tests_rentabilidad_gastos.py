"""Lectura económica de gastos: pruebas contra PostgreSQL, sin mocks de fuentes."""
from datetime import date
from decimal import Decimal
import importlib.util

from django.test import SimpleTestCase, TestCase
from django.db import connection
from django.test.utils import CaptureQueriesContext
from django.utils import timezone
from core.models import Sucursal
from .models import (AreaPresupuesto, CategoriaGasto, CentroCosto, GastoOperativoMensual,
                     GastoRecurrente, GastoRecurrenteVersion, LineaPresupuestoMensual,
                     ObligacionGasto, PagoObligacionGasto, ReglaFuenteRubro, RubroPresupuesto)


class ContratoLectorGastosTests(SimpleTestCase):
    def test_existe_lector_mensual_independiente_de_la_consolidacion(self):
        self.assertIsNotNone(importlib.util.find_spec("reportes.services_rentabilidad_gastos"))

    def test_importe_mensual_reserva_centavo_para_ultimo_mes(self):
        from . import services_rentabilidad_gastos as servicio
        self.assertTrue(callable(getattr(servicio, "_importe_mensual", None)))
        self.assertEqual(servicio._importe_mensual(Decimal("100.01"), date(2026, 1, 1), date(2026, 2, 1), date(2026, 1, 1)), Decimal("50.00"))
        self.assertEqual(servicio._importe_mensual(Decimal("100.01"), date(2026, 1, 1), date(2026, 2, 1), date(2026, 2, 1)), Decimal("50.01"))


class LectorGastosMensualesTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.mes = date(2026, 1, 1)
        cls.sucursal = Sucursal.objects.create(codigo="LECTOR", nombre="Sucursal lector")
        cls.area = AreaPresupuesto.objects.create(codigo="gastos-venta", nombre="Venta lector")
        cls.produccion = AreaPresupuesto.objects.create(codigo="produccion", nombre="Producción lector")
        cls.categoria = CategoriaGasto.objects.create(codigo="RENTA", nombre="Renta", capa_objetivo="SUCURSAL")
        cls.centro = CentroCosto.objects.create(codigo="LECTOR", nombre="Sucursal", tipo="SUCURSAL_VENTA", sucursal=cls.sucursal)
        cls.compartido = CentroCosto.objects.create(codigo="LECTOR-COM", nombre="Compartido", tipo="COMPARTIDO")
        cls.rubro = RubroPresupuesto.objects.create(area=cls.area, concepto="Arrendamiento local", tipo="EGRESO", sucursal=cls.sucursal)

    def leer(self, mes=None):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        return leer_gastos_mensuales(mes or self.mes)

    def gasto(self, **extra):
        datos = dict(periodo=self.mes, centro_costo=self.centro, categoria_gasto=self.categoria,
                     monto=Decimal("13242.00"), archivo_soporte="recibos/renta.pdf")
        datos.update(extra)
        return GastoOperativoMensual.objects.create(**datos)

    def regla(self, **extra):
        datos = dict(rubro=self.rubro, tipo_fuente="GASTO_OPERATIVO", categoria_gasto=self.categoria,
                     filtros={"desde": "2026-01"})
        datos.update(extra)
        return ReglaFuenteRubro.objects.create(**datos)

    def obligacion(self, gasto=None, **extra):
        datos = dict(origen="VARIABLE", area=self.area, rubro=self.rubro, centro_costo=self.centro,
                     categoria_gasto=self.categoria, concepto="Renta", periodo=self.mes,
                     fecha_gasto=self.mes, fecha_vencimiento=date(2026, 3, 1),
                     monto_reconocido=Decimal("13242.00"), gasto_operativo=gasto,
                     archivo_soporte="recibos/renta.pdf")
        datos.update(extra)
        return ObligacionGasto.objects.create(**datos)

    def test_real_directo_no_reaplica_porcentaje(self):
        gasto = self.gasto()
        self.regla(modo_asignacion="DISTRIBUCION", filtros={"desde": "2026-01", "porcentaje": 20})
        resultado = self.leer()
        self.assertEqual(len(resultado["filas"]), 1)
        fila = resultado["filas"][0]
        self.assertEqual(fila["registro_id"], gasto.pk)
        self.assertEqual(fila["monto_mensual"], Decimal("13242.00"))
        self.assertEqual(fila["familia"], "renta")

    def test_recibo_compartido_20_80_conserva_centavos_y_area(self):
        self.gasto(centro_costo=self.compartido, monto=Decimal("66210.12"))
        rubro_prod = RubroPresupuesto.objects.create(area=self.produccion, concepto="Renta complejo", tipo="EGRESO")
        self.regla(centro_costo=self.compartido, modo_asignacion="DISTRIBUCION", filtros={"desde": "2026-01", "porcentaje": 20})
        self.regla(rubro=rubro_prod, centro_costo=self.compartido, modo_asignacion="DISTRIBUCION", filtros={"desde": "2026-01", "porcentaje": 80})
        filas = self.leer()["filas"]
        self.assertEqual(sorted(f["monto_mensual"] for f in filas), [Decimal("13242.02"), Decimal("52968.10")])
        self.assertIsNone(next(f for f in filas if f["area"] == "produccion")["sucursal_id"])

    def test_cobertura_bimestral_devenga_con_residuo_no_fecha_pago(self):
        self.regla()
        self.gasto(periodo=date(2026, 3, 1), monto=Decimal("100.01"),
                   cobertura_mes_inicio=self.mes, cobertura_mes_fin=date(2026, 2, 1))
        self.assertEqual(self.leer()["filas"][0]["monto_mensual"], Decimal("50.00"))
        self.assertEqual(self.leer(date(2026, 2, 1))["filas"][0]["monto_mensual"], Decimal("50.01"))
        self.assertEqual(self.leer(date(2026, 3, 1))["filas"], [])

    def test_sin_cobertura_preserva_mes_capturado(self):
        self.regla()
        self.gasto(periodo=date(2026, 3, 1))
        self.assertFalse(self.leer()["filas"])
        self.assertEqual(self.leer(date(2026, 3, 1))["filas"][0]["monto_mensual"], Decimal("13242.00"))

    def test_obligacion_y_gasto_vinculado_son_una_fuente(self):
        self.regla(tipo_fuente="OBLIGACION_GASTO", categoria_gasto=None)
        gasto = self.gasto()
        obligacion = self.obligacion(gasto)
        filas = self.leer()["filas"]
        self.assertEqual(len(filas), 1)
        self.assertEqual(filas[0]["monto_original"], obligacion.monto_reconocido)
        self.assertIn(str(obligacion.pk), str(filas[0]["soporte"]))

    def test_cancelada_excluye_tambien_gasto_vinculado(self):
        self.regla()
        self.obligacion(self.gasto(), estado="CANCELADO")
        self.assertEqual(self.leer()["filas"], [])

    def test_estimada_presupuesto_y_nomina_no_suman(self):
        self.regla()
        self.gasto(es_estimado=True)
        self.gasto(tipo_dato="PRESUPUESTO")
        categoria = CategoriaGasto.objects.create(codigo="NOMINA_SUC", nombre="Nómina", capa_objetivo="SUCURSAL")
        self.gasto(categoria_gasto=categoria, fuente="IMPORTADA")
        self.assertEqual(self.leer()["filas"], [])

    def test_control_no_se_suma_y_espejo_automatico_no_duplica(self):
        self.regla()
        self.regla(modo_asignacion="CONTROL")
        self.gasto()
        LineaPresupuestoMensual.objects.create(rubro=self.rubro, periodo=self.mes, monto_real=Decimal("13242.00"), fuente_real="AUTO:GASTO_OPERATIVO")
        self.assertEqual(len(self.leer()["filas"]), 1)

    def test_categoria_desconocida_no_se_convierte_en_otros(self):
        categoria = CategoriaGasto.objects.create(codigo="DESCONOCIDO", nombre="Desconocido", capa_objetivo="SUCURSAL")
        gasto = self.gasto(categoria_gasto=categoria)
        resultado = self.leer()
        self.assertFalse(resultado["filas"])
        self.assertEqual(resultado["pendientes"][0]["registro_id"], gasto.pk)

    def test_gasto_sin_regla_queda_pendiente(self):
        gasto = self.gasto(centro_costo=self.compartido)
        resultado = self.leer()
        self.assertFalse(resultado["filas"])
        self.assertEqual(resultado["pendientes"][0]["registro_id"], gasto.pk)

    def test_reparto_sin_historia_no_retroaplica(self):
        self.regla(centro_costo=self.compartido, modo_asignacion="DISTRIBUCION", filtros={"porcentaje": 20})
        self.gasto(centro_costo=self.compartido)
        resultado = self.leer()
        self.assertFalse(resultado["filas"])
        self.assertTrue(any("hist" in f["detalle"].lower() for f in resultado["pendientes"]))

    def test_regla_faltante_genera_pendiente_aunque_no_haya_recibo(self):
        regla = self.regla()
        resultado = self.leer()
        self.assertFalse(resultado["filas"])
        self.assertTrue(any(f["regla_id"] == regla.pk and f["monto_mensual"] is None for f in resultado["pendientes"]))

    def test_manual_inequivoco_solo_original(self):
        self.rubro.metadata = {"familia": "renta"}
        self.rubro.save(update_fields=["metadata"])
        for version, monto in [("ORIGINAL", "111.00"), ("REVISADO", "222.00")]:
            LineaPresupuestoMensual.objects.create(rubro=self.rubro, periodo=self.mes, version=version, monto_real=Decimal(monto), fuente_real="MANUAL:responsable")
        self.assertEqual([f["monto_mensual"] for f in self.leer()["filas"]], [Decimal("111.00")])

    def test_manual_posible_espejo_queda_pendiente(self):
        self.regla()
        self.gasto()
        self.rubro.metadata = {"familia": "renta"}
        self.rubro.save(update_fields=["metadata"])
        LineaPresupuestoMensual.objects.create(rubro=self.rubro, periodo=self.mes, monto_real=Decimal("13242.00"), fuente_real="MANUAL:responsable")
        resultado = self.leer()
        self.assertEqual(len(resultado["filas"]), 1)
        self.assertTrue(any(f["origen"] == "LINEA_PRESUPUESTO" for f in resultado["pendientes"]))

    def test_bimestral_conocido_sin_cobertura_queda_pendiente(self):
        recurrente = GastoRecurrente.objects.create(area=self.area, rubro=self.rubro, centro_costo=self.centro,
                                                   categoria_gasto=self.categoria, concepto="Servicio bimestral")
        version = GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente, vigencia_inicio=self.mes,
                                                       monto=Decimal("100.01"), periodicidad_meses=2)
        self.obligacion(self.gasto(monto=Decimal("100.01")), gasto_recurrente=recurrente,
                        version_recurrente=version, monto_reconocido=Decimal("100.01"))
        resultado = self.leer()
        self.assertFalse(resultado["filas"])
        self.assertTrue(any("cobertura" in f["detalle"].lower() for f in resultado["pendientes"]))

    def test_lectura_sin_ninguna_escritura_y_sin_soporte_no_completa(self):
        self.regla()
        self.gasto(archivo_soporte="", fuente="IMPORTADA")
        with CaptureQueriesContext(connection) as capturas:
            resultado = self.leer()
        self.assertFalse(any(q["sql"].lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE")) for q in capturas))
        self.assertNotEqual(resultado["filas"][0]["estado"], "COMPLETO")

    def test_centro_sucursal_inequivoco_no_requiere_regla_extra(self):
        self.gasto()
        filas = self.leer()["filas"]
        self.assertEqual(len(filas), 1)
        self.assertEqual(filas[0]["sucursal_id"], self.sucursal.pk)
        self.assertEqual(filas[0]["area"], "gastos-venta")

    def test_fabricacion_y_empaque_no_se_vuelven_gasto_fijo_sucursal(self):
        self.categoria.capa_objetivo = "FABRICACION"
        self.categoria.save(update_fields=["capa_objetivo"])
        self.gasto()
        empaque = CategoriaGasto.objects.create(codigo="EMPAQUE", nombre="Empaque", capa_objetivo="SUCURSAL", bucket="EMPAQUE_PROD")
        self.gasto(categoria_gasto=empaque)
        resultado = self.leer()
        self.assertEqual(resultado, {"filas": [], "pendientes": [], "previstos": []})

    def test_consolidado_incluye_indirecto_planta_sin_sumar_fabricacion_y_empaque(self):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        centro = CentroCosto.objects.create(codigo="PLANTA", nombre="Planta", tipo="PRODUCCION")
        indirecto = CategoriaGasto.objects.create(codigo="INDIRECTO_PROD", nombre="Indirecto planta",
            capa_objetivo="FABRICACION", bucket="INDIRECTO_PROD")
        rubro = RubroPresupuesto.objects.create(area=self.produccion,
            concepto="Fumigación y sanitización", tipo="EGRESO")
        self.regla(rubro=rubro, centro_costo=centro, categoria_gasto=indirecto)
        gasto = self.gasto(centro_costo=centro, categoria_gasto=indirecto, monto=Decimal("511.56"))
        self.categoria.capa_objetivo = "FABRICACION"
        self.categoria.save(update_fields=["capa_objetivo"])
        self.gasto()
        empaque = CategoriaGasto.objects.create(codigo="EMPAQUE", nombre="Empaque",
            capa_objetivo="FABRICACION", bucket="EMPAQUE_PROD")
        self.gasto(categoria_gasto=empaque)
        self.assertFalse(self.leer()["filas"])
        filas = leer_gastos_mensuales(self.mes, incluir_indirectos_produccion=True)["filas"]
        self.assertEqual([(f["registro_id"], f["monto_mensual"], f["area"], f["sucursal_id"])
            for f in filas], [(gasto.pk, Decimal("511.56"), "produccion", None)])

    def test_referencia_por_dias_no_modifica_importe_real(self):
        gasto = self.gasto(monto=Decimal("12060.20"), servicio_desde=date(2026, 8, 17),
            servicio_hasta=date(2026, 10, 19), periodo=date(2026, 10, 1))
        fila = self.leer(date(2026, 10, 1))["filas"][0]
        self.assertEqual(fila["monto_mensual"], Decimal("12060.20"))
        referencia = fila['referencia_servicio']
        self.assertEqual(referencia['dias'], 63)
        self.assertEqual(referencia['dias_mes'], 31)
        self.assertEqual(referencia['referencia_mensual'], Decimal('5934.38'))
        gasto.refresh_from_db()
        self.assertEqual(gasto.monto, Decimal('12060.20'))

    def test_periodo_servicio_exige_dos_fechas_y_duracion_positiva(self):
        from django.core.exceptions import ValidationError
        from django.db import IntegrityError, transaction
        gasto = self.gasto()
        for desde, hasta in [(self.mes, None), (None, self.mes), (self.mes, self.mes),
                              (date(2026, 2, 1), self.mes)]:
            gasto.servicio_desde, gasto.servicio_hasta = desde, hasta
            with self.assertRaises(ValidationError):
                gasto.full_clean()
            with self.assertRaises(IntegrityError), transaction.atomic():
                gasto.save(update_fields=['servicio_desde', 'servicio_hasta'])

    def test_rutas_alternativas_no_exigen_segundo_recibo_del_mismo_rubro(self):
        from django.core.files.base import ContentFile
        from django.core.files.storage import default_storage
        archivo = default_storage.save('test/ruta-alternativa.txt', ContentFile(b'soporte'))
        self.addCleanup(default_storage.delete, archivo)
        self.gasto(archivo_soporte=archivo)
        self.regla(centro_costo=self.centro)
        self.regla(centro_costo=self.compartido, modo_asignacion='DISTRIBUCION',
            filtros={'desde':'2026-01','porcentaje':100})
        resultado = self.leer()
        self.assertEqual(len(resultado['filas']), 1)
        self.assertEqual(resultado['pendientes'], [])
        otro = RubroPresupuesto.objects.create(area=self.area, concepto='Otro arrendamiento',
            tipo='EGRESO', sucursal=self.sucursal)
        contrato = GastoRecurrente.objects.create(area=self.area, rubro=otro,
            centro_costo=self.centro, categoria_gasto=self.categoria, concepto='Otro contrato')
        version = GastoRecurrenteVersion.objects.create(gasto_recurrente=contrato,
            vigencia_inicio=self.mes, monto=Decimal('300'))
        self.assertTrue(any(f['origen']=='GASTO_RECURRENTE_VERSION' and f['registro_id']==version.pk
            for f in self.leer()['pendientes']))

    def test_categoria_generica_usa_rubro_exacto_no_keyword(self):
        categoria = CategoriaGasto.objects.create(codigo="SERVICIOS", nombre="Servicios", capa_objetivo="SUCURSAL")
        self.gasto(categoria_gasto=categoria)
        self.regla(categoria_gasto=categoria)
        self.assertEqual([f["familia"] for f in self.leer()["filas"]], ["renta"])

    def test_sistemas_y_alarmas_por_conceptos_exactos_observados(self):
        categoria = CategoriaGasto.objects.create(codigo="SERVICIOS", nombre="Servicios", capa_objetivo="SUCURSAL")
        self.gasto(categoria_gasto=categoria)
        self.regla(categoria_gasto=categoria)
        for concepto, familia in [("Licencias y servicios de sistemas", "sistemas"),
                                   ("Servicio de monitoreo de alarmas y seguridad", "alarmas")]:
            with self.subTest(concepto=concepto):
                self.rubro.concepto = concepto
                self.rubro.save(update_fields=["concepto"])
                self.assertEqual([f["familia"] for f in self.leer()["filas"]], [familia])

    def test_pago_es_evidencia_y_no_otro_gasto(self):
        gasto = self.gasto()
        obligacion = self.obligacion(gasto)
        pago = PagoObligacionGasto.objects.create(obligacion=obligacion, fecha_pago=date(2026, 3, 1), monto=Decimal("13242.00"), metodo_pago="TRANSFERENCIA", referencia="RECIBO")
        filas = self.leer()["filas"]
        self.assertEqual(len(filas), 1)
        self.assertEqual(filas[0]["soporte"]["pagos"][0]["id"], pago.pk)
        self.assertEqual(filas[0]["soporte"]["pagos"][0]["fecha_pago"], date(2026, 3, 1))

    def test_regla_centro_explicito_precede_tipo_y_sucursal_heredada(self):
        self.gasto(centro_costo=self.compartido)
        self.regla(centro_costo=self.compartido, filtros={"desde": "2026-01", "centro_tipo": "NO_COINCIDE"})
        filas = self.leer()["filas"]
        self.assertEqual(len(filas), 1)
        self.assertEqual(filas[0]["sucursal_id"], self.sucursal.pk)

    def test_contrato_sin_recibo_no_extrapola_su_monto(self):
        recurrente = GastoRecurrente.objects.create(area=self.area, rubro=self.rubro, centro_costo=self.centro,
                                                   categoria_gasto=self.categoria, concepto="Renta mensual")
        version = GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente, vigencia_inicio=self.mes, monto=Decimal("100.00"))
        resultado = self.leer()
        self.assertEqual(resultado["filas"], [])
        self.assertTrue(any(f["registro_id"] == version.pk and f["monto_mensual"] is None for f in resultado["pendientes"]))

    def test_reparto_incompleto_no_certifica_importe_completo(self):
        self.gasto(centro_costo=self.compartido)
        self.regla(centro_costo=self.compartido, modo_asignacion="DISTRIBUCION", filtros={"desde": "2026-01", "porcentaje": 20})
        resultado = self.leer()
        self.assertTrue(resultado["pendientes"])
        self.assertEqual(resultado["filas"][0]["estado"], "PARCIAL")

    def test_primero_reparte_por_sucursal_despues_mensualiza(self):
        self.gasto(centro_costo=self.compartido, monto=Decimal("100.03"), cobertura_mes_inicio=self.mes, cobertura_mes_fin=date(2026, 2, 1))
        rubro_prod = RubroPresupuesto.objects.create(area=self.produccion, concepto="Renta complejo", tipo="EGRESO")
        self.regla(centro_costo=self.compartido, modo_asignacion="DISTRIBUCION", filtros={"desde": "2026-01", "porcentaje": 20})
        self.regla(rubro=rubro_prod, centro_costo=self.compartido, modo_asignacion="DISTRIBUCION", filtros={"desde": "2026-01", "porcentaje": 80})
        enero, febrero = self.leer()["filas"], self.leer(date(2026, 2, 1))["filas"]
        renta_branch = [f["monto_mensual"] for f in enero + febrero if f["sucursal_id"] == self.sucursal.pk]
        self.assertEqual(renta_branch, [Decimal("10.00"), Decimal("10.01")])
        self.assertEqual(sum(f["monto_mensual"] for f in enero + febrero), Decimal("100.03"))

    def test_cobertura_se_divide_por_vigencias_historicas_explicitas(self):
        self.gasto(centro_costo=self.compartido, monto=Decimal("100.03"),
                   cobertura_mes_inicio=self.mes, cobertura_mes_fin=date(2026, 2, 1))
        rubro_prod = RubroPresupuesto.objects.create(area=self.produccion, concepto="Renta complejo", tipo="EGRESO")
        for desde, hasta, venta in [("2026-01", "2026-01", 20), ("2026-02", "2026-02", 40)]:
            for rubro, porcentaje in [(self.rubro, venta), (rubro_prod, 100 - venta)]:
                self.regla(rubro=rubro, centro_costo=self.compartido, modo_asignacion="DISTRIBUCION",
                           filtros={"desde": desde, "hasta": hasta, "porcentaje": porcentaje})
        enero = self.leer()
        febrero = self.leer(date(2026, 2, 1))
        self.assertEqual(len(enero["filas"]), 2)
        self.assertEqual(len(febrero["filas"]), 2)
        self.assertEqual(next(f["monto_mensual"] for f in enero["filas"] if f["sucursal_id"]), Decimal("10.00"))
        self.assertEqual(next(f["monto_mensual"] for f in febrero["filas"] if f["sucursal_id"]), Decimal("20.01"))
        self.assertEqual(sum(f["monto_mensual"] for f in enero["filas"] + febrero["filas"]), Decimal("100.03"))
        self.assertEqual(enero["pendientes"] + febrero["pendientes"], [])

    def test_recibo_ambiguo_no_satisface_dos_contratos_distintos(self):
        versiones = []
        for numero in (1, 2):
            recurrente = GastoRecurrente.objects.create(area=self.area, rubro=self.rubro,
                                                       centro_costo=self.centro, categoria_gasto=self.categoria,
                                                       concepto=f"Contrato {numero}")
            versiones.append(GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente,
                              vigencia_inicio=self.mes, monto=Decimal("100.00")))
        self.gasto()
        resultado = self.leer()
        self.assertEqual({f["registro_id"] for f in resultado["pendientes"]
                          if f["origen"] == "GASTO_RECURRENTE_VERSION"}, {v.pk for v in versiones})

    def test_version_enlazada_solo_satisface_su_contrato(self):
        versiones = []
        for numero in (1, 2):
            recurrente = GastoRecurrente.objects.create(area=self.area, rubro=self.rubro,
                                                       centro_costo=self.centro, categoria_gasto=self.categoria,
                                                       concepto=f"Contrato {numero}")
            versiones.append(GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente,
                              vigencia_inicio=self.mes, monto=Decimal("100.00")))
        self.obligacion(self.gasto(), gasto_recurrente=versiones[0].gasto_recurrente,
                        version_recurrente=versiones[0])
        resultado = self.leer()
        self.assertEqual({f["registro_id"] for f in resultado["pendientes"]
                          if f["origen"] == "GASTO_RECURRENTE_VERSION"}, {versiones[1].pk})

    def test_version_sustituida_no_se_exige_como_otro_gasto_del_mismo_mes(self):
        recurrente = GastoRecurrente.objects.create(area=self.area, rubro=self.rubro,
            centro_costo=self.centro, categoria_gasto=self.categoria, concepto="Renta vigente")
        GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente,
            vigencia_inicio=date(2025, 1, 1), monto=Decimal("90.00"))
        vigente = GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente,
            vigencia_inicio=self.mes, monto=Decimal("100.00"))
        self.obligacion(self.gasto(monto=Decimal("100.00")), gasto_recurrente=recurrente,
            version_recurrente=vigente, monto_reconocido=Decimal("100.00"))
        resultado = self.leer()
        self.assertEqual(sum(f["monto_mensual"] for f in resultado["filas"]), Decimal("100.00"))
        self.assertFalse(any(f["origen"] == "GASTO_RECURRENTE_VERSION" for f in resultado["pendientes"]))

    def test_facturas_globales_acreditan_contratos_solo_con_reparto_e_importe_completos(self):
        from django.core.files.base import ContentFile
        from django.core.files.storage import default_storage
        archivo = default_storage.save("test/factura-global.txt", ContentFile(b"soporte de prueba"))
        self.addCleanup(default_storage.delete, archivo)
        otra = Sucursal.objects.create(codigo="LECTOR-GLOBAL", nombre="Otra")
        otro_centro = CentroCosto.objects.create(codigo="LECTOR-GLOBAL", nombre="Otra",
            tipo="SUCURSAL_VENTA", sucursal=otra)
        otro_rubro = RubroPresupuesto.objects.create(area=self.area, concepto="Arrendamiento local",
            tipo="EGRESO", sucursal=otra)
        for rubro, centro, monto in [(self.rubro, self.centro, 20), (otro_rubro, otro_centro, 80)]:
            recurrente = GastoRecurrente.objects.create(area=self.area, rubro=rubro,
                centro_costo=centro, categoria_gasto=self.categoria, concepto="Contrato mensual")
            GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente,
                vigencia_inicio=self.mes, monto=Decimal(monto))
            self.regla(rubro=rubro, centro_costo=self.compartido, modo_asignacion="DISTRIBUCION",
                filtros={"desde":"2026-01", "porcentaje":monto})
            self.regla(rubro=rubro, tipo_fuente="OBLIGACION_GASTO", categoria_gasto=None)
            self.regla(rubro=rubro, centro_costo=centro)
        for monto in (40, 60):
            self.gasto(centro_costo=self.compartido, monto=Decimal(monto), archivo_soporte=archivo)
        resultado = self.leer()
        self.assertEqual(sum(f["monto_mensual"] for f in resultado["filas"]), Decimal(100))
        self.assertEqual(resultado["pendientes"], [])
        default_storage.delete(archivo)
        self.assertEqual(sum(f["origen"] == "GASTO_RECURRENTE_VERSION"
            for f in self.leer()["pendientes"]), 2)

    def test_factura_indirecta_compartida_acredita_contrato_planta_por_rubro_exacto(self):
        from django.core.files.base import ContentFile
        from django.core.files.storage import default_storage
        archivo = default_storage.save("test/fumigacion-global.txt", ContentFile(b"soporte"))
        self.addCleanup(default_storage.delete, archivo)
        origen = CategoriaGasto.objects.create(codigo="INDIRECTO_SUC", nombre="Indirecto sucursal")
        destino = CategoriaGasto.objects.create(codigo="INDIRECTO_PROD", nombre="Indirecto planta",
            bucket="INDIRECTO_PROD", capa_objetivo="FABRICACION", metadata={"familia":"otros"})
        centro = CentroCosto.objects.create(codigo="PLANTA", nombre="Planta", tipo="PRODUCCION")
        rubro = RubroPresupuesto.objects.create(area=self.produccion, concepto="Fumigación", tipo="EGRESO")
        recurrente = GastoRecurrente.objects.create(area=self.produccion, rubro=rubro,
            centro_costo=centro, categoria_gasto=destino, concepto="Fumigación planta")
        version = GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente,
            vigencia_inicio=self.mes, monto=Decimal("100"))
        self.regla(rubro=rubro, categoria_gasto=origen, centro_costo=self.compartido,
            modo_asignacion="DISTRIBUCION", filtros={"desde":"2026-01", "porcentaje":100})
        self.regla(rubro=rubro, tipo_fuente="OBLIGACION_GASTO", categoria_gasto=None)
        self.gasto(centro_costo=self.compartido, categoria_gasto=origen,
            monto=Decimal("100"), archivo_soporte=archivo)
        resultado = self.leer()
        self.assertEqual(resultado["pendientes"], [])
        self.assertEqual(sum(f["monto_mensual"] for f in resultado["filas"]), Decimal("100"))
        destino.codigo = "SERVICIO_DISTINTO"
        destino.save(update_fields=["codigo"])
        self.assertTrue(any(f["registro_id"] == version.pk and f["origen"] == "GASTO_RECURRENTE_VERSION"
            for f in self.leer()["pendientes"]))

    def test_regla_sin_historia_deja_pendiente_especifico_sucursal(self):
        regla = self.regla(centro_costo=self.compartido, modo_asignacion="DISTRIBUCION",
                           filtros={"porcentaje": 20})
        self.gasto(centro_costo=self.compartido)
        resultado = self.leer()
        self.assertEqual(resultado["filas"], [])
        self.assertTrue(any(f["sucursal_id"] == self.sucursal.pk and f["regla_id"] == regla.pk
                            for f in resultado["pendientes"]))

    def test_total_compartido_100_sin_historia_no_certifica_mes_anterior(self):
        self.gasto(centro_costo=self.compartido)
        self.regla(centro_costo=self.compartido, filtros={"porcentaje": 100})
        resultado = self.leer()
        self.assertFalse(resultado["filas"])
        self.assertTrue(any("historia" in f["detalle"] for f in resultado["pendientes"]))

    def test_cobertura_anual_no_bloquea_mes_con_reparto_ya_registrado(self):
        self.gasto(centro_costo=self.compartido, monto=Decimal("120.01"),
                   cobertura_mes_inicio=self.mes, cobertura_mes_fin=date(2026, 12, 1))
        regla = self.regla(centro_costo=self.compartido, filtros={"porcentaje": 100})
        ReglaFuenteRubro.objects.filter(pk=regla.pk).update(
            actualizado_en=timezone.now().replace(year=2026, month=9, day=1))
        octubre = self.leer(date(2026, 10, 1))
        diciembre = self.leer(date(2026, 12, 1))
        self.assertEqual([f["monto_mensual"] for f in octubre["filas"]], [Decimal("10.00")])
        self.assertEqual([f["monto_mensual"] for f in diciembre["filas"]], [Decimal("10.01")])
        self.assertEqual(octubre["pendientes"], [])
        self.assertEqual(self.leer()["filas"], [])

    def test_fila_contrato_conserva_version_vigencia_y_base_asignada(self):
        recurrente = GastoRecurrente.objects.create(area=self.area, rubro=self.rubro,
                                                   centro_costo=self.centro, categoria_gasto=self.categoria,
                                                   concepto="Contrato documentado")
        version = GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente,
                                                        vigencia_inicio=self.mes, monto=Decimal("100.00"))
        self.obligacion(self.gasto(monto=Decimal("100.00")), gasto_recurrente=recurrente,
                        version_recurrente=version, monto_reconocido=Decimal("100.00"))
        filas = self.leer()["filas"]
        self.assertEqual(len(filas), 1)
        self.assertEqual(filas[0].get("version_recurrente_id"), version.pk)
        self.assertEqual(filas[0].get("vigencia_inicio"), self.mes)
        self.assertEqual(filas[0].get("base_asignada"), Decimal("100.00"))

    def test_fila_regla_conserva_vigencia_y_base_asignada(self):
        self.gasto(centro_costo=self.compartido, monto=Decimal("100.03"),
                   cobertura_mes_inicio=self.mes, cobertura_mes_fin=date(2026, 2, 1))
        self.regla(centro_costo=self.compartido, filtros={"desde": "2026-01", "hasta": "2026-02", "porcentaje": 100})
        fila = self.leer()["filas"][0]
        self.assertEqual(fila.get("base_asignada"), Decimal("100.03"))
        self.assertEqual(fila.get("vigencia_inicio"), self.mes)
        self.assertEqual(fila.get("vigencia_fin"), date(2026, 2, 1))

    def test_otro_recibo_valido_no_oculta_pendiente_compartido_en_sucursal(self):
        otra = Sucursal.objects.create(codigo="LECTOR-2", nombre="Otra sucursal")
        centro = CentroCosto.objects.create(codigo="LECTOR-2", nombre="Otra", tipo="SUCURSAL_VENTA", sucursal=otra)
        rubro = RubroPresupuesto.objects.create(area=self.area, concepto="Arrendamiento local", tipo="EGRESO", sucursal=otra)
        self.regla(centro_costo=self.compartido, modo_asignacion="DISTRIBUCION", filtros={"desde": "2026-01", "porcentaje": 20})
        regla_otra = self.regla(rubro=rubro, centro_costo=self.compartido, modo_asignacion="DISTRIBUCION", filtros={"desde": "2026-01", "porcentaje": 80})
        recurrente = GastoRecurrente.objects.create(area=self.area, rubro=self.rubro, centro_costo=self.compartido,
                                                   categoria_gasto=self.categoria, concepto="Contrato compartido")
        version = GastoRecurrenteVersion.objects.create(gasto_recurrente=recurrente, vigencia_inicio=self.mes,
                                                        monto=Decimal("100.00"), periodicidad_meses=2)
        self.obligacion(self.gasto(centro_costo=self.compartido), centro_costo=self.compartido,
                        gasto_recurrente=recurrente, version_recurrente=version)
        self.obligacion(self.gasto(centro_costo=centro), centro_costo=centro, rubro=rubro)
        resultado = self.leer()
        self.assertTrue(any(f["sucursal_id"] == otra.pk for f in resultado["filas"]))
        self.assertTrue(any(f["sucursal_id"] == otra.pk and f["regla_id"] == regla_otra.pk
                            and "cobertura" in f["detalle"].lower() for f in resultado["pendientes"]))

    def test_rubro_compuesto_no_oculta_regla_sin_su_fuente(self):
        from django.core.files.base import ContentFile
        from django.core.files.storage import default_storage
        archivo = default_storage.save('test/rubro-compuesto.txt', ContentFile(b'soporte'))
        self.addCleanup(default_storage.delete, archivo)
        self.regla()
        self.gasto(archivo_soporte=archivo)
        telefono = CategoriaGasto.objects.create(codigo="TELEFONO_SUC", nombre="Teléfono", capa_objetivo="SUCURSAL")
        regla_faltante = self.regla(categoria_gasto=telefono)
        resultado = self.leer()
        self.assertEqual(len(resultado["filas"]), 1)
        self.assertTrue(any(f["regla_id"] == regla_faltante.pk and f["sucursal_id"] == self.sucursal.pk
                            for f in resultado["pendientes"]))

    def test_regla_obligacion_y_regla_gasto_del_mismo_origen_no_exigen_otro_recibo(self):
        self.regla()
        self.regla(tipo_fuente="OBLIGACION_GASTO", categoria_gasto=None)
        self.obligacion(self.gasto())
        resultado = self.leer()
        self.assertEqual(len(resultado["filas"]), 1)
        self.assertEqual(resultado["pendientes"], [])


class PrevistoMensualTests(TestCase):
    """PREVISTOS: derivados de contratos/versiones recurrentes vigentes, nunca
    de un GastoOperativoMensual REAL ni de generar_obligacion_recurrente."""

    @classmethod
    def setUpTestData(cls):
        cls.sucursal = Sucursal.objects.create(codigo="PREV", nombre="Sucursal previsto")
        cls.area = AreaPresupuesto.objects.create(codigo="gastos-venta", nombre="Venta previsto")
        cls.categoria = CategoriaGasto.objects.create(codigo="RENTA", nombre="Renta", capa_objetivo="SUCURSAL")
        cls.centro = CentroCosto.objects.create(
            codigo="PREV", nombre="Sucursal previsto", tipo="SUCURSAL_VENTA", sucursal=cls.sucursal)
        cls.rubro = RubroPresupuesto.objects.create(
            area=cls.area, concepto="Arrendamiento previsto", tipo="EGRESO", sucursal=cls.sucursal)

    def leer(self, mes):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        return leer_gastos_mensuales(mes)

    def contrato(self, **extra):
        recurrente = GastoRecurrente.objects.create(
            area=self.area, rubro=self.rubro, centro_costo=self.centro,
            categoria_gasto=self.categoria, concepto="Renta previsto")
        datos = dict(gasto_recurrente=recurrente, vigencia_inicio=date(2026, 1, 1),
                     periodicidad_meses=1, monto=Decimal("1200.00"))
        datos.update(extra)
        return GastoRecurrenteVersion.objects.create(**datos)

    def gasto(self, mes, **extra):
        datos = dict(periodo=mes, centro_costo=self.centro, categoria_gasto=self.categoria,
                     monto=Decimal("1200.00"), archivo_soporte="recibos/previsto.pdf")
        datos.update(extra)
        return GastoOperativoMensual.objects.create(**datos)

    def previstos_de(self, resultado):
        return [p for p in resultado["previstos"] if p["sucursal_id"] == self.sucursal.pk]

    def test_previsto_sin_real_aparece_con_monto_util(self):
        self.contrato()
        resultado = self.leer(date(2026, 2, 1))
        previstos = self.previstos_de(resultado)
        self.assertEqual(len(previstos), 1)
        self.assertEqual(previstos[0]["monto_previsto"], Decimal("1200.00"))
        self.assertEqual(previstos[0]["familia"], "renta")
        self.assertEqual(previstos[0]["concepto"], "Renta previsto")

    def test_cadencia_bimestral_prorratea_el_previsto_mensual(self):
        self.contrato(periodicidad_meses=2, monto=Decimal("1000.00"))
        resultado = self.leer(date(2026, 2, 1))
        previstos = self.previstos_de(resultado)
        self.assertEqual(previstos[0]["monto_previsto"], Decimal("500.00"))

    def test_mes_fuera_de_vigencia_no_aparece(self):
        self.contrato(vigencia_inicio=date(2026, 3, 1))
        resultado = self.leer(date(2026, 2, 1))
        self.assertEqual(self.previstos_de(resultado), [])

    def test_cambiar_mes_recalcula_vigencia_sin_persistir_nada(self):
        self.contrato(vigencia_inicio=date(2026, 3, 1))
        self.assertEqual(self.previstos_de(self.leer(date(2026, 2, 1))), [])
        antes = GastoRecurrenteVersion.objects.count()
        self.assertEqual(len(self.previstos_de(self.leer(date(2026, 3, 1)))), 1)
        self.assertEqual(len(self.previstos_de(self.leer(date(2026, 4, 1)))), 1)
        self.assertEqual(GastoRecurrenteVersion.objects.count(), antes)  # nada se persistió

    def test_real_sustituye_previsto_del_mismo_destino_sin_doble_conteo(self):
        mes = date(2026, 2, 1)
        self.contrato()
        self.gasto(mes)
        resultado = self.leer(mes)
        self.assertEqual(self.previstos_de(resultado), [])
        reales = [f for f in resultado["filas"] if f["sucursal_id"] == self.sucursal.pk]
        self.assertTrue(reales)

    def test_real_de_otro_mes_no_apaga_el_previsto_del_mes_sin_recibo(self):
        self.contrato()
        self.gasto(date(2026, 1, 1))
        resultado = self.leer(date(2026, 2, 1))
        self.assertEqual(len(self.previstos_de(resultado)), 1)

    def test_real_parcial_sustituye_previsto_del_mismo_destino(self):
        """Un real sin soporte (PARCIAL) ya es un registro de ese destino:
        sustituye el previsto aunque no cuente como cobertura documental."""
        mes = date(2026, 2, 1)
        version = self.contrato()
        self.gasto(mes, archivo_soporte="")  # sin soporte -> PARCIAL
        resultado = self.leer(mes)
        reales = [f for f in resultado["filas"] if f["sucursal_id"] == self.sucursal.pk]
        self.assertEqual([f["estado"] for f in reales], ["PARCIAL"])
        self.assertEqual(self.previstos_de(resultado), [])

    def test_reparto_ambiguo_no_inventa_destino_al_100(self):
        """Ante reglas superpuestas (``_repartir`` lanza ValueError), el
        previsto no inventa el destino único del contrato al 100%."""
        mes = date(2026, 2, 1)
        self.contrato()
        ReglaFuenteRubro.objects.create(
            rubro=self.rubro, tipo_fuente="GASTO_OPERATIVO", categoria_gasto=self.categoria,
            centro_costo=self.centro, modo_asignacion="DISTRIBUCION")
        ReglaFuenteRubro.objects.create(
            rubro=self.rubro, tipo_fuente="GASTO_OPERATIVO", categoria_gasto=self.categoria,
            centro_costo=self.centro, modo_asignacion="DISTRIBUCION")
        resultado = self.leer(mes)
        self.assertEqual(self.previstos_de(resultado), [])

    def test_candidatas_no_mezclan_reglas_de_otro_contrato_mismo_centro_y_categoria(self):
        """Dos contratos distintos comparten centro compartido y categoría;
        cada uno reparte sólo con la regla de SU rubro, no con la del otro."""
        mes = date(2026, 2, 1)
        compartido = CentroCosto.objects.create(codigo="PREV-COMP2", nombre="Compartido previsto 2", tipo="CORPORATIVO")
        tienda_y = Sucursal.objects.create(codigo="PREV-Y", nombre="Tienda Y")
        rubro_x = RubroPresupuesto.objects.create(area=self.area, concepto="Contrato X", tipo="EGRESO", sucursal=self.sucursal)
        rubro_y = RubroPresupuesto.objects.create(area=self.area, concepto="Contrato Y", tipo="EGRESO", sucursal=tienda_y)
        recurrente_x = GastoRecurrente.objects.create(
            area=self.area, rubro=rubro_x, centro_costo=compartido,
            categoria_gasto=self.categoria, concepto="Contrato X")
        GastoRecurrenteVersion.objects.create(
            gasto_recurrente=recurrente_x, vigencia_inicio=date(2026, 1, 1),
            periodicidad_meses=1, monto=Decimal("600.00"))
        recurrente_y = GastoRecurrente.objects.create(
            area=self.area, rubro=rubro_y, centro_costo=compartido,
            categoria_gasto=self.categoria, concepto="Contrato Y")
        GastoRecurrenteVersion.objects.create(
            gasto_recurrente=recurrente_y, vigencia_inicio=date(2026, 1, 1),
            periodicidad_meses=1, monto=Decimal("900.00"))
        ReglaFuenteRubro.objects.create(
            rubro=rubro_x, tipo_fuente="GASTO_OPERATIVO", categoria_gasto=self.categoria,
            centro_costo=compartido, sucursal=self.sucursal, modo_asignacion="DISTRIBUCION",
            filtros={"porcentaje": 100})
        ReglaFuenteRubro.objects.create(
            rubro=rubro_y, tipo_fuente="GASTO_OPERATIVO", categoria_gasto=self.categoria,
            centro_costo=compartido, sucursal=tienda_y, modo_asignacion="DISTRIBUCION",
            filtros={"porcentaje": 100})
        resultado = self.leer(mes)
        previstos_x = [p for p in resultado["previstos"]
                       if p["sucursal_id"] == self.sucursal.pk and p["concepto"] == "Contrato X"]
        previstos_y = [p for p in resultado["previstos"]
                       if p["sucursal_id"] == tienda_y.pk and p["concepto"] == "Contrato Y"]
        self.assertEqual(len(previstos_x), 1)
        self.assertEqual(previstos_x[0]["monto_previsto"], Decimal("600.00"))
        self.assertEqual(len(previstos_y), 1)
        self.assertEqual(previstos_y[0]["monto_previsto"], Decimal("900.00"))

    def test_renovar_version_no_duplica_el_previsto_del_contrato(self):
        version_vieja = self.contrato(monto=Decimal("1000.00"))
        GastoRecurrenteVersion.objects.create(
            gasto_recurrente=version_vieja.gasto_recurrente, vigencia_inicio=date(2026, 3, 1),
            periodicidad_meses=1, monto=Decimal("1100.00"))
        version_vieja.vigencia_fin = date(2026, 2, 28)
        version_vieja.save(update_fields=["vigencia_fin"])
        resultado = self.leer(date(2026, 3, 1))
        previstos = self.previstos_de(resultado)
        self.assertEqual(len(previstos), 1)
        self.assertEqual(previstos[0]["monto_previsto"], Decimal("1100.00"))


class RepartoDocumentadoCosteoTests(LectorGastosMensualesTests):
    def test_septiembre_lee_reparto_guardado_y_conserva_el_total_compartido(self):
        from .services_rentabilidad_mensual import leer_costos_mensuales, costos_de_sucursal
        self.mes = date(2026, 9, 1)
        monto = Decimal('100.03')
        venta = self.regla(centro_costo=self.compartido, modo_asignacion='DISTRIBUCION',
                           filtros={'porcentaje': 35})
        rubro_prod = RubroPresupuesto.objects.create(
            area=self.produccion, concepto='Arrendamiento compartido', tipo='EGRESO')
        produccion = self.regla(rubro=rubro_prod, centro_costo=self.compartido,
                               modo_asignacion='DISTRIBUCION', filtros={'porcentaje': 65})
        for mes in (self.mes, date(2026, 10, 1)):
            self.gasto(periodo=mes, centro_costo=self.compartido, monto=monto)
            for regla, parte in ((venta, '35.01'), (produccion, '65.02')):
                LineaPresupuestoMensual.objects.create(
                    periodo=mes, rubro=regla.rubro, monto_real=Decimal(parte),
                    fuente_real='AUTO:GASTO_OPERATIVO', metadata={'real_breakdown': [
                        {'regla_id': regla.pk, 'tipo_fuente': 'GASTO_OPERATIVO', 'monto': parte}]})
        antes = list(LineaPresupuestoMensual.objects.order_by('pk').values())
        resultado = leer_costos_mensuales(self.mes)
        renta = [f for f in resultado['filas'] if f['familia'] == 'renta']
        self.assertEqual(sum((f['monto_mensual'] for f in renta), Decimal(0)), monto)
        self.assertEqual(costos_de_sucursal(resultado, self.sucursal.pk)['totales']['renta'], Decimal('35.01'))
        self.assertEqual(next(f['monto_mensual'] for f in renta if f['area'] == 'produccion'), Decimal('65.02'))
        octubre = leer_costos_mensuales(date(2026, 10, 1))
        self.assertFalse(any(f['familia'] == 'renta' for f in octubre['filas']))
        self.assertEqual(list(LineaPresupuestoMensual.objects.order_by('pk').values()), antes)

    def test_costeo_acepta_reparto_guardado_sin_inventar_vigencia(self):
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        self.gasto(centro_costo=self.compartido, monto=Decimal('100'))
        regla = self.regla(centro_costo=self.compartido, filtros={'porcentaje': 100})
        linea = LineaPresupuestoMensual.objects.create(
            periodo=self.mes, rubro=self.rubro, version='ORIGINAL', monto_real=100,
            fuente_real='AUTO:GASTO_OPERATIVO', metadata={'real_breakdown': [
                {'regla_id': regla.pk, 'tipo_fuente': 'GASTO_OPERATIVO', 'monto': '100'}]})
        self.assertEqual(self.leer()['filas'], [])
        filas = leer_gastos_mensuales(self.mes, usar_reparto_consolidado=True)['filas']
        self.assertEqual(sum(f['monto_mensual'] for f in filas), Decimal('100'))
        linea.metadata['sin_datos_fuente'] = True
        linea.save(update_fields=['metadata'])
        self.assertEqual(leer_gastos_mensuales(self.mes, usar_reparto_consolidado=True)['filas'], [])


class RepartoAlcePostgreSQLTests(TestCase):
    def test_lector_distribuye_cuentas_facturadas_y_preserva_total(self):
        from uuid import uuid4

        from sat_client.models import CfdiDescargado
        from .services_rentabilidad_gastos import leer_gastos_mensuales
        from .services_reparto_alce import ALCE_RFC
        from .tests_reparto_alce import _xml

        mes = date(2026, 10, 1)
        folio = str(uuid4()).upper()
        receptor = 'AAA010101AAA'
        xml = _xml('2382', '2130', '2416').replace(
            '</Comprobante>',
            f'<Receptor Rfc="{receptor}"/><Complemento>'
            f'<TimbreFiscalDigital xmlns="http://www.sat.gob.mx/TimbreFiscalDigital" UUID="{folio}"/>'
            '</Complemento></Comprobante>')
        cfdi = CfdiDescargado.objects.create(
            uuid=folio, rfc_emisor=ALCE_RFC, rfc_receptor=receptor, subtotal=1200, total=1392,
            tipo_comprobante='I', tipo_cfdi='recibido', fecha_emision=timezone.now(), xml_raw=xml)
        centro = CentroCosto.objects.create(codigo='TEST-ALCE', nombre='ALCE', tipo='COMPARTIDO')
        categoria = CategoriaGasto.objects.create(codigo='RENTA', nombre='ALCE', capa_objetivo='SUCURSAL')
        adm = AreaPresupuesto.objects.create(codigo='administracion', nombre='Administración')
        ventas = AreaPresupuesto.objects.create(codigo='gastos-venta', nombre='Ventas')
        colosio = Sucursal.objects.create(codigo='TEST-COLOSIO', nombre='Colosio')
        sinaloa = Sucursal.objects.create(codigo='TEST-SINALOA', nombre='Sinaloa')
        sin_cargo = None
        rubro_sinaloa = None
        centro_sinaloa_venta = CentroCosto.objects.create(
            codigo='TEST-SINALOA-V', nombre='Sinaloa venta', tipo='SUCURSAL_VENTA', sucursal=sinaloa)
        for cuenta, area, sucursal, concepto in (
            ('2382', ventas, colosio, 'Alarmas Colosio'),
            ('2130', adm, None, 'Alarmas oficina'),
            ('2416', adm, None, 'Gastos personales'),
            ('2496', ventas, sinaloa, 'Alarmas Sinaloa'),
        ):
            rubro = RubroPresupuesto.objects.create(area=area, sucursal=sucursal, concepto=concepto, tipo='EGRESO')
            regla = ReglaFuenteRubro(
                rubro=rubro, modo_asignacion='DISTRIBUCION', tipo_fuente='GASTO_OPERATIVO',
                centro_costo=centro, categoria_gasto=categoria,
                filtros={'desde': '2026-10', 'cuenta_alce': cuenta})
            regla.full_clean()
            regla.save()
            if cuenta == '2496':
                sin_cargo = rubro.pk
                rubro_sinaloa = rubro
        # Contrato plano "obsoleto" del mismo rubro de Sinaloa: el real de
        # ALCE ya determinó este mes que esa cuenta no se facturó/excluyó, así
        # que no debe resucitar como previsto (no se hardcodean montos/IDs: se
        # usa el mismo rubro que ``rubros_alce_sin_cargo`` detectó).
        recurrente_obsoleto = GastoRecurrente.objects.create(
            area=ventas, rubro=rubro_sinaloa, centro_costo=centro_sinaloa_venta,
            categoria_gasto=categoria, concepto='Alarmas Sinaloa (plano obsoleto)')
        GastoRecurrenteVersion.objects.create(
            gasto_recurrente=recurrente_obsoleto, vigencia_inicio=date(2026, 1, 1),
            periodicidad_meses=1, monto=Decimal('489.78'))
        rubro_sin_cuenta = RubroPresupuesto.objects.create(
            area=ventas, sucursal=sinaloa, concepto='Alarma sin cuenta', tipo='EGRESO')
        sin_cuenta = GastoRecurrente.objects.create(
            area=ventas, rubro=rubro_sin_cuenta, centro_costo=centro_sinaloa_venta,
            categoria_gasto=categoria, concepto='Contrato sin cuenta mapeada')
        version_sin_cuenta = GastoRecurrenteVersion.objects.create(
            gasto_recurrente=sin_cuenta, vigencia_inicio=date(2026, 1, 1),
            periodicidad_meses=1, monto=Decimal('123.45'))
        otra_categoria = CategoriaGasto.objects.create(
            codigo='TELEFONO_SUC', nombre='Telefonía', capa_objetivo='SUCURSAL')
        otro_servicio = GastoRecurrente.objects.create(
            area=ventas, rubro=rubro_sin_cuenta, centro_costo=centro_sinaloa_venta,
            categoria_gasto=otra_categoria, concepto='Telefonía independiente')
        otra_version = GastoRecurrenteVersion.objects.create(
            gasto_recurrente=otro_servicio, vigencia_inicio=date(2026, 1, 1),
            periodicidad_meses=1, monto=Decimal('321.09'))
        gasto = GastoOperativoMensual.objects.create(
            periodo=mes, centro_costo=centro, categoria_gasto=categoria,
            monto=1392, cfdi_soporte=cfdi)
        resultado = leer_gastos_mensuales(mes)
        filas = {f['cuenta_servicio_alce']: f for f in resultado['filas'] if f['registro_id'] == gasto.pk}
        self.assertEqual(set(filas), {'2382', '2130', '2416'})
        self.assertEqual(sum(f['monto_mensual'] for f in filas.values()), Decimal('1392'))
        self.assertTrue(all(f['estado'] == 'COMPLETO' for f in filas.values()))
        self.assertEqual(filas['2382']['sucursal_id'], colosio.pk)
        self.assertEqual((filas['2130']['area'], filas['2130']['sucursal_id']), ('administracion', None))
        self.assertEqual((filas['2416']['area'], filas['2416']['sucursal_id'], filas['2416']['concepto']),
                         ('administracion', None, 'Gastos personales'))
        self.assertEqual(resultado['rubros_alce_sin_cargo'], [sin_cargo])
        # El previsto del contrato obsoleto de Sinaloa no resucita: el real de
        # ALCE ya respondió (sin cargo) por ese rubro este mes.
        previstos_sinaloa = [p for p in resultado['previstos'] if p['sucursal_id'] == sinaloa.pk]
        self.assertEqual(
            {p['version_recurrente_id'] for p in previstos_sinaloa}, {otra_version.pk})
        self.assertFalse(ReglaFuenteRubro.objects.filter(rubro=rubro_sin_cuenta).exists())
        self.assertNotIn(version_sin_cuenta.pk,
                         {p['version_recurrente_id'] for p in resultado['previstos']})
        # Sin factura global en el mes siguiente, ambos contratos se proyectan.
        noviembre = leer_gastos_mensuales(date(2026, 11, 1))
        self.assertTrue({version_sin_cuenta.pk, otra_version.pk}.issubset(
            {p['version_recurrente_id'] for p in noviembre['previstos']}))
        from .services_presupuesto_real import PresupuestoRealConsolidacionService

        regla = ReglaFuenteRubro.objects.get(pk=filas['2416']['regla_id'])
        self.assertEqual(PresupuestoRealConsolidacionService()._monto_regla(regla, mes, {}),
                         (Decimal('464'), True))
