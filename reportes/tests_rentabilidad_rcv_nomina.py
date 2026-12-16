"""RCV de respaldo en Rentabilidad por Sucursal: reutiliza la nómina ya
registrada cuando falta el control oficial SUA/SIPARE, sin certificar pago,
pero acreditándolo como costo mensual completo (regla DG).
"""
from datetime import date
from decimal import Decimal

from django.db import transaction
from django.test import TestCase

from core.models import Sucursal
from rrhh.models import Empleado, NominaConceptoLinea, NominaLinea, NominaPeriodo

from .models import AreaPresupuesto, LineaPresupuestoMensual, RubroPresupuesto
from .services_rentabilidad_personal import leer_personal_mensual

MES = date(2026, 9, 1)
PREFIJO = f"M{MES:%Y%m}:"


def crear_sucursal(codigo):
    return Sucursal.objects.create(codigo=codigo, nombre=codigo.title())


def crear_periodos():
    return (
        NominaPeriodo.objects.create(fecha_inicio=date(2026, 9, 1), fecha_fin=date(2026, 9, 15), estatus="PAGADA"),
        NominaPeriodo.objects.create(fecha_inicio=date(2026, 9, 16), fecha_fin=date(2026, 9, 30), estatus="PAGADA"),
    )


def crear_empleado(sucursal, *, departamento="VENTAS", codigo="EMP-RCV", puesto_operativo="CAJAS"):
    # CAJAS clasifica a 'tienda'; sin puesto cae en 'ventas_pendiente', que no
    # acredita RCV de sucursal (regla confirmada por Codex/DG).
    return Empleado.objects.create(codigo=codigo, nombre="Sin nombre a exportar",
        departamento=departamento, sucursal_ref=sucursal, puesto_operativo=puesto_operativo)


def crear_cargas_rcv(linea, *, av=Decimal("10"), ax=Decimal("5"), bb=Decimal("3")):
    for columna, importe in (("AV", av), ("AX", ax), ("BB", bb)):
        NominaConceptoLinea.objects.create(linea=linea, tipo="OBLIGACION",
            codigo_concepto=f"{PREFIJO}{columna}", nombre=columna, importe=importe)


def crear_rubro_rcv(sucursal, **campos):
    area = AreaPresupuesto.objects.get_or_create(codigo="gastos-venta", defaults={"nombre": "Ventas"})[0]
    rubro = RubroPresupuesto.objects.create(area=area, sucursal=sucursal, concepto="Infonavit-RCV", tipo="EGRESO")
    return LineaPresupuestoMensual.objects.create(rubro=rubro, periodo=MES, **campos)


class RcvFallbackNominaTests(TestCase):
    def leer(self):
        return leer_personal_mensual(MES)

    def test_rcv_completo_sin_control_oficial_se_acredita_como_costo_completo_sin_exigir_nueve_componentes(self):
        sucursal = crear_sucursal("RCV-A")
        primera, segunda = crear_periodos()
        empleado = crear_empleado(sucursal)
        NominaLinea.objects.create(empleado=empleado, periodo=primera, salario_base=Decimal("1000"))
        linea2 = NominaLinea.objects.create(empleado=empleado, periodo=segunda, salario_base=Decimal("1000"))
        crear_cargas_rcv(linea2)  # sólo los 3 componentes RCV, no los 9 de cargas mensuales completas

        resultado = self.leer()
        rcv = next(f for f in resultado["filas"]
                   if f["sucursal_id"] == sucursal.pk and f["familia"] == "cargas_patronales")
        self.assertIn("registrado en nómina", rcv["concepto"])
        self.assertEqual(rcv["monto_mensual"], Decimal("18"))
        # Regla DG: fuente mensual completa acredita el costo aunque no sea SUA/pago.
        self.assertEqual(rcv["estado"], "COMPLETO")
        self.assertIn("no es comprobante de pago ni expediente fiscal", rcv["detalle"])
        self.assertFalse(any(p["sucursal_id"] == sucursal.pk and "RCV" in p["detalle"]
                              for p in resultado["pendientes"]))
        self.assertTrue(any(p["sucursal_id"] == sucursal.pk and "IMSS" in p["detalle"]
                             for p in resultado["pendientes"]))

    def test_sua_oficial_prioriza_y_preserva_importe_exacto(self):
        sucursal = crear_sucursal("RCV-B")
        primera, segunda = crear_periodos()
        empleado = crear_empleado(sucursal)
        NominaLinea.objects.create(empleado=empleado, periodo=primera, salario_base=Decimal("1000"))
        linea2 = NominaLinea.objects.create(empleado=empleado, periodo=segunda, salario_base=Decimal("1000"))
        crear_cargas_rcv(linea2)  # el respaldo existiría, pero no debe usarse habiendo control oficial

        crear_rubro_rcv(sucursal, monto_real=Decimal("999.99"), fuente_real="AUTO:SIPARE",
            metadata={"cedula_imss": {"tipo": "BIMESTRAL", "registro_patronal": "E52-40157-10-0"}})

        cargas = [f for f in self.leer()["filas"]
                  if f["sucursal_id"] == sucursal.pk and f["familia"] == "cargas_patronales"]
        self.assertEqual(len(cargas), 1)
        self.assertEqual(cargas[0]["monto_mensual"], Decimal("999.99"))
        self.assertNotIn("registrado en nómina", cargas[0]["concepto"])

    def test_intento_oficial_invalido_bloquea_el_respaldo_y_conserva_el_pendiente(self):
        """Un control con datos (aunque inválido) no se mezcla con el respaldo."""
        sucursal = crear_sucursal("RCV-C")
        primera, segunda = crear_periodos()
        empleado = crear_empleado(sucursal)
        NominaLinea.objects.create(empleado=empleado, periodo=primera, salario_base=Decimal("1000"))
        linea2 = NominaLinea.objects.create(empleado=empleado, periodo=segunda, salario_base=Decimal("1000"))
        crear_cargas_rcv(linea2)  # fuente mensual completa; de cualquier forma no debe usarse

        linea_rcv = crear_rubro_rcv(sucursal, monto_real=Decimal("50"), fuente_real="AUTO:SIPARE", metadata={})

        resultado = self.leer()
        self.assertFalse(any(f["sucursal_id"] == sucursal.pk and "registrado en nómina" in f["concepto"]
                              for f in resultado["filas"]))
        self.assertTrue(any(p["sucursal_id"] == sucursal.pk and p["registro_id"] == linea_rcv.pk
                             for p in resultado["pendientes"]))

    def test_presupuesto_rcv_vacio_se_sustituye_sin_dejar_pendiente_falso(self):
        """Renglón ORIGINAL sin importe ni fuente intentada: el respaldo lo sustituye,
        sin dejar su aviso de ausencia (pero sí conserva otros conflictos reales)."""
        sucursal = crear_sucursal("RCV-D")
        primera, segunda = crear_periodos()
        empleado = crear_empleado(sucursal)
        NominaLinea.objects.create(empleado=empleado, periodo=primera, salario_base=Decimal("1000"))
        linea2 = NominaLinea.objects.create(empleado=empleado, periodo=segunda, salario_base=Decimal("1000"))
        crear_cargas_rcv(linea2)

        linea_vacia = crear_rubro_rcv(sucursal)  # sin monto_real ni fuente_real: placeholder puro

        resultado = self.leer()
        self.assertFalse(any(p["registro_id"] == linea_vacia.pk for p in resultado["pendientes"]))
        rcv = next(f for f in resultado["filas"]
                   if f["sucursal_id"] == sucursal.pk and f["familia"] == "cargas_patronales")
        self.assertIn("registrado en nómina", rcv["concepto"])
        self.assertEqual(rcv["estado"], "COMPLETO")
        self.assertEqual(rcv["monto_mensual"], Decimal("18"))

    def test_rcv_incompleto_duplicado_o_de_otro_mes_no_activa_el_respaldo(self):
        casos = ("persona_ausente", "componente_ausente", "componente_duplicado",
                 "persona_duplicada", "otro_mes", "mes_incompleto")
        for caso in casos:
            with self.subTest(caso=caso), transaction.atomic():
                sucursal = crear_sucursal(f"RCV-{caso[:6]}")
                primera, segunda = crear_periodos()
                empleado = crear_empleado(sucursal, codigo=f"EMP-{caso[:6]}")
                linea1 = NominaLinea.objects.create(empleado=empleado, periodo=primera, salario_base=Decimal("1000"))
                linea2 = NominaLinea.objects.create(empleado=empleado, periodo=segunda, salario_base=Decimal("1000"))
                crear_cargas_rcv(linea2)
                if caso == "persona_ausente":
                    NominaConceptoLinea.objects.filter(linea=linea2, tipo="OBLIGACION").delete()
                elif caso == "componente_ausente":
                    NominaConceptoLinea.objects.filter(linea=linea2, codigo_concepto=f"{PREFIJO}AX").delete()
                elif caso == "componente_duplicado":
                    duplicado = NominaConceptoLinea.objects.get(linea=linea2, codigo_concepto=f"{PREFIJO}AV")
                    duplicado.pk = None
                    duplicado.save()
                elif caso == "persona_duplicada":
                    crear_cargas_rcv(linea1)
                elif caso == "otro_mes":
                    for concepto in NominaConceptoLinea.objects.filter(linea=linea2, tipo="OBLIGACION"):
                        concepto.codigo_concepto = concepto.codigo_concepto.replace(PREFIJO, "M202608:")
                        concepto.save(update_fields=["codigo_concepto"])
                else:
                    primera.delete()

                resultado = self.leer()
                self.assertFalse(any(f["sucursal_id"] == sucursal.pk and "registrado en nómina" in f["concepto"]
                                      for f in resultado["filas"]))
                self.assertTrue(any(p["sucursal_id"] == sucursal.pk and "RCV" in p.get("detalle", "")
                                     for p in resultado["pendientes"]))
                transaction.set_rollback(True)

    def test_fallback_respeta_la_sucursal_historica_no_el_puesto_actual(self):
        historica = crear_sucursal("RCV-HIST")
        actual = crear_sucursal("RCV-ACTUAL")
        periodo = NominaPeriodo.objects.create(fecha_inicio=date(2026, 9, 1), fecha_fin=date(2026, 9, 30), estatus="PAGADA")
        # El traslado posterior a otra sucursal/departamento no debe reasignar el histórico.
        empleado = Empleado.objects.create(codigo="EMP-HIST", nombre="Sin nombre a exportar",
            departamento="ADMINISTRACION", sucursal_ref=actual)
        linea = NominaLinea.objects.create(
            empleado=empleado, periodo=periodo, salario_base=Decimal("1000"),
            sucursal_snapshot=historica, departamento_snapshot="VENTAS",
            puesto_operativo_snapshot="CAJAS", nivel_organizacional_snapshot="COLABORADOR",
            snapshot_origen=NominaLinea.SNAPSHOT_HISTORICA,
        )
        crear_cargas_rcv(linea)

        resultado = self.leer()
        self.assertTrue(any(f["sucursal_id"] == historica.pk and "registrado en nómina" in f["concepto"]
                             for f in resultado["filas"]))
        self.assertFalse(any(f["sucursal_id"] == actual.pk and "registrado en nómina" in f["concepto"]
                              for f in resultado["filas"]))

    def test_historica_sin_funcion_clasificada_no_acredita_rcv(self):
        """'ventas_pendiente' (puesto sin clasificar) nunca completa el RCV de sucursal."""
        sucursal = crear_sucursal("RCV-SINFUN")
        periodo = NominaPeriodo.objects.create(fecha_inicio=date(2026, 9, 1), fecha_fin=date(2026, 9, 30), estatus="PAGADA")
        empleado = Empleado.objects.create(codigo="EMP-SINFUN", nombre="Sin nombre a exportar",
            departamento="VENTAS", sucursal_ref=sucursal)
        linea = NominaLinea.objects.create(
            empleado=empleado, periodo=periodo, salario_base=Decimal("1000"),
            sucursal_snapshot=sucursal, departamento_snapshot="VENTAS",
            puesto_operativo_snapshot=None, nivel_organizacional_snapshot=None,
            snapshot_origen=NominaLinea.SNAPSHOT_HISTORICA,
        )
        crear_cargas_rcv(linea)

        resultado = self.leer()
        self.assertFalse(any(f["sucursal_id"] == sucursal.pk and "registrado en nómina" in f["concepto"]
                              for f in resultado["filas"]))
        self.assertTrue(any(p["sucursal_id"] == sucursal.pk and "RCV" in p.get("detalle", "")
                             for p in resultado["pendientes"]))

    def test_cero_legitimo_se_acredita_como_costo_sin_confundirse_con_desconocido(self):
        sucursal = crear_sucursal("RCV-CERO")
        periodo = NominaPeriodo.objects.create(fecha_inicio=date(2026, 9, 1), fecha_fin=date(2026, 9, 30), estatus="PAGADA")
        empleado = crear_empleado(sucursal, codigo="EMP-CERO")
        linea = NominaLinea.objects.create(empleado=empleado, periodo=periodo, salario_base=Decimal("1000"))
        crear_cargas_rcv(linea, av=Decimal("0"), ax=Decimal("0"), bb=Decimal("0"))

        rcv = next(f for f in self.leer()["filas"]
                   if f["sucursal_id"] == sucursal.pk and f["familia"] == "cargas_patronales")
        self.assertEqual(rcv["estado"], "COMPLETO")
        self.assertEqual(rcv["monto_mensual"], Decimal("0"))
        self.assertIn("no es comprobante de pago", rcv["detalle"])

    def test_cargas_centrales_no_se_imputan_al_respaldo_de_la_sucursal(self):
        sucursal = crear_sucursal("RCV-CENTRAL")
        periodo = NominaPeriodo.objects.create(fecha_inicio=date(2026, 9, 1), fecha_fin=date(2026, 9, 30), estatus="PAGADA")
        vendedor = crear_empleado(sucursal, codigo="EMP-VENTA")
        produccion = crear_empleado(sucursal, departamento="PRODUCCION", codigo="EMP-PROD", puesto_operativo="HORNOS")
        linea_venta = NominaLinea.objects.create(empleado=vendedor, periodo=periodo, salario_base=Decimal("1000"))
        linea_prod = NominaLinea.objects.create(empleado=produccion, periodo=periodo, salario_base=Decimal("1000"))
        crear_cargas_rcv(linea_venta, av=Decimal("10"), ax=Decimal("5"), bb=Decimal("3"))
        crear_cargas_rcv(linea_prod, av=Decimal("900"), ax=Decimal("900"), bb=Decimal("900"))

        rcv = next(f for f in self.leer()["filas"]
                   if f["sucursal_id"] == sucursal.pk and f["familia"] == "cargas_patronales")
        self.assertEqual(rcv["monto_mensual"], Decimal("18"))

    def test_cedis_no_exige_ni_recibe_respaldo_de_rcv(self):
        cedis, _ = Sucursal.objects.update_or_create(codigo="CEDIS", defaults={"nombre": "Centro", "activa": True})
        resultado = self.leer()
        self.assertFalse(any(p["sucursal_id"] == cedis.pk for p in resultado["pendientes"]))
        self.assertFalse(any(f["sucursal_id"] == cedis.pk for f in resultado["filas"]))
