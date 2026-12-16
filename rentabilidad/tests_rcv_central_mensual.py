"""Regresiones del consumidor real: RCV directo + remanente = costo empresa."""
from datetime import date
from decimal import Decimal as D

from django.core.serializers.json import DjangoJSONEncoder
from django.test import TestCase
import json

from rrhh.models import NominaConceptoLinea, NominaLinea
from reportes.models import AreaPresupuesto, ExpedienteCedulaIMSS, LineaPresupuestoMensual, RubroPresupuesto
from reportes.services_personal_registrado import leer_personal_registrado
from reportes.services_rentabilidad_personal import leer_personal_mensual
from reportes.tests_rentabilidad_rcv_nomina import (
    MES, PREFIJO, crear_sucursal, crear_periodos, crear_empleado, crear_cargas_rcv,
)
from .services_resultado import leer_resultado_mensual


class RcvCentralMensualTests(TestCase):
    def setUp(self):
        self.sucursal = crear_sucursal("RCV-INTEGRAL")
        self.primera, self.segunda = crear_periodos()
        self.caja = crear_empleado(self.sucursal, codigo="RCV-CAJA-INTEGRAL")
        self.produccion = crear_empleado(self.sucursal, departamento="PRODUCCION", codigo="RCV-PROD-INTEGRAL")
        for empleado in (self.caja, self.produccion):
            NominaLinea.objects.create(empleado=empleado, periodo=self.primera, salario_base=100)
            linea = NominaLinea.objects.create(empleado=empleado, periodo=self.segunda, salario_base=100)
            crear_cargas_rcv(linea, av=D(10) if empleado == self.caja else D(900),
                             ax=D(5) if empleado == self.caja else D(900),
                             bb=D(3) if empleado == self.caja else D(900))
        self.area, _ = AreaPresupuesto.objects.get_or_create(codigo="produccion", defaults={"nombre": "Producción"})
        self.rubro = RubroPresupuesto.objects.create(area=self.area, concepto="Infonavit-RCV", tipo="EGRESO")
        self.central = LineaPresupuestoMensual.objects.create(rubro=self.rubro, periodo=MES,
            metadata={"sin_datos_fuente": True})

    def rcv_central(self, resultado):
        return [f for f in resultado["centrales"] if f.get("personal_clave") == "rcv" and not f["pendiente"]]

    def test_consumidor_real_concilia_directo_central_y_empresa_sin_duplicar(self):
        antes = list(NominaConceptoLinea.objects.order_by("pk").values())
        personal = leer_personal_mensual(MES)
        resultado = leer_resultado_mensual(MES)
        directos = [f for f in personal["filas"] if f["concepto"] == "RCV · registrado en nómina"]
        self.assertEqual(sum(f["monto_mensual"] for f in directos), D(18))
        centrales = self.rcv_central(resultado)
        self.assertEqual(len(centrales), 1)
        self.assertEqual(centrales[0]["monto"], D(2700))
        self.assertEqual(resultado["central_registrado"], D(2700))
        registrado = leer_personal_registrado(MES, date(2026, 10, 1))[MES]
        self.assertEqual(registrado["rcv_nomina"], D(2718))
        self.assertEqual(D(18) + centrales[0]["monto"], registrado["rcv_nomina"])
        self.assertIn("no acredita pago", centrales[0]["fuente"])
        self.assertEqual(list(NominaConceptoLinea.objects.order_by("pk").values()), antes)
        # También se consume en JSON/CSV: ningún set interno puede escapar.
        json.dumps(registrado, cls=DjangoJSONEncoder)

    def test_reparto_documentado_traslada_rcv_del_remanente_sin_duplicar(self):
        from django.contrib.auth import get_user_model
        from reportes.tests_reparto_nomina_documentado import crear_soporte

        segunda_sucursal = crear_sucursal("RCV-INTEGRAL-B")
        NominaLinea.objects.filter(empleado=self.caja).update(
            sucursal_snapshot=None, snapshot_origen="HISTORICA",
            departamento_snapshot="VENTAS", puesto_operativo_snapshot="CAJAS")
        lineas = list(NominaLinea.objects.filter(empleado=self.caja).order_by("periodo_id"))
        dg = get_user_model().objects.create_user(username="dg-rcv-integral")
        crear_soporte(lineas, {self.sucursal.pk: D("0.5"), segunda_sucursal.pk: D("0.5")},
                     user=dg, empleado_id=self.caja.pk, archivo_sufijo="consumidor")

        rcv = {f["sucursal_id"]: f["monto_mensual"] for f in leer_personal_mensual(MES)["filas"]
               if f["concepto"] == "RCV · registrado en nómina"}
        self.assertEqual(rcv, {self.sucursal.pk: D(9), segunda_sucursal.pk: D(9)})
        central = self.rcv_central(leer_resultado_mensual(MES))
        self.assertEqual([f["monto"] for f in central], [D(2700)])
        registrado = leer_personal_registrado(MES, date(2026, 10, 1))[MES]
        self.assertEqual(sum(rcv.values()) + central[0]["monto"], registrado["rcv_nomina"])

    def test_varios_rubros_vacios_no_multiplican_el_costo_central(self):
        admin, _ = AreaPresupuesto.objects.get_or_create(codigo="administracion", defaults={"nombre": "Administración"})
        for nombre in ("Infonavit", "Infonavit-RCV"):
            rubro = RubroPresupuesto.objects.create(area=admin, concepto=nombre, tipo="EGRESO")
            LineaPresupuestoMensual.objects.create(rubro=rubro, periodo=MES)
        resultado = leer_resultado_mensual(MES)
        self.assertEqual(len(self.rcv_central(resultado)), 1)
        self.assertEqual(resultado["central_registrado"], D(2700))
        self.assertFalse(any(f["concepto"] in {"Infonavit", "Infonavit-RCV"} for f in resultado["centrales"]))

    def test_otras_familias_y_sus_pendientes_permanecen_intactos(self):
        for concepto, monto in (("IMSS", D(30)), ("ISN", None), ("Nómina", D(100))):
            rubro = RubroPresupuesto.objects.create(area=self.area, concepto=concepto, tipo="EGRESO")
            LineaPresupuestoMensual.objects.create(rubro=rubro, periodo=MES, monto_real=monto)
        resultado = leer_resultado_mensual(MES)
        filas = {f["concepto"]: f for f in resultado["centrales"]}
        self.assertEqual((filas["IMSS"]["monto"], filas["IMSS"]["pendiente"]), (D(30), False))
        self.assertEqual((filas["ISN"]["monto"], filas["ISN"]["pendiente"]), (None, True))
        self.assertEqual(filas["Nómina"]["monto"], D(100))
        self.assertEqual(resultado["central_registrado"], D(2830))

    def test_intento_oficial_invalido_no_se_oculta_con_fuente_nomina(self):
        self.central.fuente_real = "AUTO:SIPARE"
        self.central.metadata = {"expediente_cedula_imss_id": 999999}
        self.central.save()
        resultado = leer_resultado_mensual(MES)
        self.assertEqual(self.rcv_central(resultado), [])
        self.assertTrue(next(f for f in resultado["centrales"] if f["id"] == self.central.pk)["pendiente"])
        self.assertFalse(any(f["concepto"] == "RCV · registrado en nómina" for f in leer_personal_mensual(MES)["filas"]))

    def test_control_oficial_comercial_gana_sin_mezclar_remanente_nomina(self):
        area, _ = AreaPresupuesto.objects.get_or_create(codigo="gastos-venta", defaults={"nombre": "Ventas"})
        rubro = RubroPresupuesto.objects.create(area=area, sucursal=self.sucursal, concepto="Infonavit-RCV", tipo="EGRESO")
        LineaPresupuestoMensual.objects.create(rubro=rubro, periodo=MES, monto_real=D("999.99"),
            fuente_real="AUTO:SIPARE", metadata={"cedula_imss": {"tipo": "BIMESTRAL", "registro_patronal": "E5240157100"}})
        personal = leer_personal_mensual(MES)
        rcv = [f for f in personal["filas"] if f["concepto"].startswith("RCV ·")]
        self.assertEqual([f["monto_mensual"] for f in rcv], [D("999.99")])
        self.assertEqual(self.rcv_central(leer_resultado_mensual(MES)), [])

    def test_control_global_sin_sucursal_tambien_bloquea_mezcla(self):
        area, _ = AreaPresupuesto.objects.get_or_create(codigo="nomina", defaults={"nombre": "Nómina"})
        rubro = RubroPresupuesto.objects.create(area=area, concepto="Infonavit", tipo="EGRESO")
        LineaPresupuestoMensual.objects.create(rubro=rubro, periodo=MES, monto_real=100, fuente_real="MANUAL:CONTROL")
        self.assertEqual(self.rcv_central(leer_resultado_mensual(MES)), [])
        self.assertFalse(any(f["concepto"] == "RCV · registrado en nómina" for f in leer_personal_mensual(MES)["filas"]))

    def test_familia_incompleta_conserva_pendiente_central(self):
        NominaConceptoLinea.objects.filter(linea__empleado=self.produccion, codigo_concepto=PREFIJO+"BB").delete()
        resultado = leer_resultado_mensual(MES)
        self.assertEqual(self.rcv_central(resultado), [])
        self.assertTrue(next(f for f in resultado["centrales"] if f["id"] == self.central.pk)["pendiente"])

    def test_costo_con_adscripcion_desconocida_permanece_en_empresa_sin_imputarlo_a_tienda(self):
        NominaLinea.objects.filter(empleado=self.caja).update(sucursal_snapshot=None,
            snapshot_origen="HISTORICA", departamento_snapshot="VENTAS", puesto_operativo_snapshot="CAJAS")
        personal = leer_personal_mensual(MES)
        self.assertFalse(any(f["concepto"] == "RCV · registrado en nómina" for f in personal["filas"]))
        self.assertTrue(any(f["sucursal_id"] is None and f["familia"] == "nomina" for f in personal["pendientes"]))
        central = self.rcv_central(leer_resultado_mensual(MES))
        self.assertEqual(central[0]["monto"], D(2718))
        self.assertEqual(central[0]["area"], "Sin distribución histórica")

    def test_cero_documentado_de_tres_componentes_no_es_ausencia(self):
        NominaConceptoLinea.objects.filter(tipo="OBLIGACION").update(importe=0)
        resultado = leer_resultado_mensual(MES)
        self.assertEqual(self.rcv_central(resultado)[0]["monto"], D(0))
        self.assertFalse(self.rcv_central(resultado)[0]["pendiente"])

    def test_fuente_manual_central_no_se_reemplaza_ni_se_suma_otra_vez(self):
        self.central.monto_real = D(800)
        self.central.fuente_real = "MANUAL:RCV"
        self.central.metadata = {}
        self.central.save()
        resultado = leer_resultado_mensual(MES)
        self.assertEqual(resultado["central_registrado"], D(800))
        self.assertEqual(self.rcv_central(resultado), [])

    def test_expediente_aplicado_sin_materializar_y_registro_formateado_bloquea_respaldo(self):
        ExpedienteCedulaIMSS.objects.create(tipo="BIMESTRAL", periodo=date(2026, 10, 1),
            registro_patronal="E52-40157-10-0", estado="APLICADO", total_patronal=100)
        self.assertEqual(self.rcv_central(leer_resultado_mensual(MES)), [])
        self.assertFalse(any(f["concepto"] == "RCV · registrado en nómina" for f in leer_personal_mensual(MES)["filas"]))
