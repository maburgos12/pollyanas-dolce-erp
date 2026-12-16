"""Reparto histórico documentado (DG) de nómina/RCV entre dos sucursales para
una persona en ambas quincenas de un mes. Sólo lectura: la evidencia ya debe
existir en NominaImportacion (SOPORTE) + AuditLog; estas pruebas no crean
tablas ni alteran NominaLinea.
"""
import hashlib
from datetime import date
from decimal import Decimal

from django.contrib.auth import get_user_model
from django.test import TestCase

from core.models import AuditLog, Sucursal
from rrhh.models import Empleado, NominaConceptoLinea, NominaImportacion, NominaLinea, NominaPeriodo

from .models import AreaPresupuesto, LineaPresupuestoMensual, RubroPresupuesto
from .services_rentabilidad_personal import leer_personal_mensual
from .services_reparto_nomina_documentado import firma_linea_reparto

MES = date(2026, 11, 1)
PREFIJO = f"M{MES:%Y%m}:"


def crear_sucursal(codigo):
    return Sucursal.objects.create(codigo=codigo, nombre=codigo.title())


def crear_periodos_noviembre():
    return (
        NominaPeriodo.objects.create(fecha_inicio=date(2026, 11, 1), fecha_fin=date(2026, 11, 15), estatus="PAGADA"),
        NominaPeriodo.objects.create(fecha_inicio=date(2026, 11, 16), fecha_fin=date(2026, 11, 30), estatus="PAGADA"),
    )


def crear_empleado(sucursal, codigo="EMP-REP"):
    return Empleado.objects.create(codigo=codigo, nombre="Sin nombre a exportar",
        departamento="VENTAS", sucursal_ref=sucursal, puesto_operativo="CAJAS")


def crear_linea_historica(empleado, periodo, salario_base):
    return NominaLinea.objects.create(
        empleado=empleado, periodo=periodo, salario_base=salario_base,
        sucursal_snapshot=None, departamento_snapshot="VENTAS",
        puesto_operativo_snapshot="CAJAS", nivel_organizacional_snapshot="COLABORADOR",
        snapshot_origen=NominaLinea.SNAPSHOT_HISTORICA,
    )


def crear_cargas_rcv(linea, *, av=Decimal("10"), ax=Decimal("5"), bb=Decimal("3")):
    for columna, importe in (("AV", av), ("AX", ax), ("BB", bb)):
        NominaConceptoLinea.objects.create(linea=linea, tipo="OBLIGACION",
            codigo_concepto=f"{PREFIJO}{columna}", nombre=columna, importe=importe)


def crear_soporte(lineas, porcentajes, *, user, empleado_id, archivo_sufijo, datos_override=None):
    """Captura el contrato completo: NominaImportacion SOPORTE + AuditLog DOCUMENT."""
    contenido = f"soporte-reparto-{archivo_sufijo}".encode("utf-8")
    archivo_hash = hashlib.sha256(contenido).hexdigest()
    importacion = NominaImportacion.objects.create(
        archivo_nombre=f"soporte-{archivo_sufijo}.pdf", archivo_hash=archivo_hash,
        archivo_contenido=contenido, periodo=lineas[-1].periodo,
        estatus=NominaImportacion.ESTATUS_SOPORTE, resumen={},
    )
    datos = {
        "version": 1, "periodo": f"{lineas[-1].periodo.fecha_fin:%Y-%m}", "empleado_id": empleado_id,
        "lineas": {str(linea.pk): firma_linea_reparto(linea) for linea in lineas},
        "sucursales": {str(sid): str(pct) for sid, pct in porcentajes.items()},
        "autorizacion": {"source": "mcp__codex_app__read_thread", "thread_id": "t1",
            "turn_id": "turno1", "message_id": "m1", "answer": "autorizado",
            "scope": "reparto_nomina_rcv_noviembre"},
    }
    if datos_override:
        datos.update(datos_override)
    audit = AuditLog.objects.create(action="DOCUMENT", model="rrhh.NominaImportacion",
        object_id=str(importacion.pk), user=user,
        payload={"reparto": datos, "source_sha256": archivo_hash})
    importacion.resumen = {"repartos_historicos_sucursal": [
        {"soporte_audit_id": audit.pk, "datos": datos},
    ]}
    importacion.save(update_fields=["resumen"])
    return importacion, audit


class RepartoNominaDocumentadoTests(TestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_user(username="dg-reparto")

    def leer(self):
        return leer_personal_mensual(MES)

    def _preparar_persona_repartida(self, matriz, bamoa, *, pct_matriz=Decimal("0.5"), pct_bamoa=Decimal("0.5"),
                                      salario_base=Decimal("1000.01"), empleado_codigo="EMP-REP"):
        primera, segunda = crear_periodos_noviembre()
        empleado = crear_empleado(matriz, codigo=empleado_codigo)
        linea1 = crear_linea_historica(empleado, primera, salario_base)
        linea2 = crear_linea_historica(empleado, segunda, salario_base)
        crear_cargas_rcv(linea2)
        return empleado, linea1, linea2, {matriz.pk: pct_matriz, bamoa.pk: pct_bamoa}

    def test_reparto_valido_divide_percepciones_y_rcv_sin_perder_centavos(self):
        matriz, bamoa = crear_sucursal("MATRIZ-R1"), crear_sucursal("BAMOA-R1")
        empleado, linea1, linea2, porcentajes = self._preparar_persona_repartida(matriz, bamoa)
        crear_soporte([linea1, linea2], porcentajes, user=self.user, empleado_id=empleado.pk, archivo_sufijo="ok")

        resultado = self.leer()
        filas_nomina = {f["sucursal_id"]: f for f in resultado["filas"]
                         if f["familia"] == "nomina" and f["sucursal_id"] in (matriz.pk, bamoa.pk)}
        self.assertEqual(set(filas_nomina), {matriz.pk, bamoa.pk})
        total_nomina = sum((f["monto_mensual"] for f in filas_nomina.values()), Decimal("0"))
        self.assertEqual(total_nomina, linea1.total_percepciones + linea2.total_percepciones)
        for f in filas_nomina.values():
            self.assertEqual(f["monto_mensual"], Decimal("1000.01"))
            self.assertEqual(f["estado"], "COMPLETO")
            self.assertIn("reparto histórico", f["detalle"])
            self.assertNotIn("Sin nombre a exportar", f["detalle"])

        filas_rcv = {f["sucursal_id"]: f for f in resultado["filas"]
                     if f["familia"] == "cargas_patronales" and f["sucursal_id"] in (matriz.pk, bamoa.pk)}
        self.assertEqual(set(filas_rcv), {matriz.pk, bamoa.pk})
        total_rcv = sum((f["monto_mensual"] for f in filas_rcv.values()), Decimal("0"))
        self.assertEqual(total_rcv, Decimal("18"))
        for f in filas_rcv.values():
            self.assertEqual(f["monto_mensual"], Decimal("9"))
            self.assertEqual(f["estado"], "COMPLETO")
            self.assertIn("reparto histórico de RCV", f["detalle"])

        # Sólo lectura: la línea histórica conserva su sucursal NULL y sus montos.
        linea1.refresh_from_db()
        linea2.refresh_from_db()
        self.assertIsNone(linea1.sucursal_snapshot_id)
        self.assertIsNone(linea2.sucursal_snapshot_id)
        self.assertEqual(linea2.neto_calculado, linea2.total_percepciones)

    def test_hash_alterado_no_asigna_y_conserva_pendiente(self):
        matriz, bamoa = crear_sucursal("MATRIZ-R2"), crear_sucursal("BAMOA-R2")
        empleado, linea1, linea2, porcentajes = self._preparar_persona_repartida(matriz, bamoa)
        datos_falsos = {"lineas": {str(linea1.pk): "0" * 64, str(linea2.pk): "0" * 64}}
        crear_soporte([linea1, linea2], porcentajes, user=self.user, empleado_id=empleado.pk,
            archivo_sufijo="alterado", datos_override=datos_falsos)

        resultado = self.leer()
        self.assertFalse(any(f["sucursal_id"] in (matriz.pk, bamoa.pk) and f["familia"] == "nomina"
                              for f in resultado["filas"]))
        self.assertTrue(any(p["familia"] == "nomina" and p["sucursal_id"] is None
                             for p in resultado["pendientes"]))

    def test_porcentajes_que_no_suman_uno_no_asignan(self):
        matriz, bamoa = crear_sucursal("MATRIZ-R3"), crear_sucursal("BAMOA-R3")
        empleado, linea1, linea2, _ = self._preparar_persona_repartida(
            matriz, bamoa, pct_matriz=Decimal("0.5"), pct_bamoa=Decimal("0.4"))
        crear_soporte([linea1, linea2], {matriz.pk: Decimal("0.5"), bamoa.pk: Decimal("0.4")},
            user=self.user, empleado_id=empleado.pk, archivo_sufijo="malsuma")

        resultado = self.leer()
        self.assertFalse(any(f["sucursal_id"] in (matriz.pk, bamoa.pk) and f["familia"] == "nomina"
                              for f in resultado["filas"]))

    def test_evidencia_duplicada_y_contradictoria_no_asigna(self):
        matriz, bamoa = crear_sucursal("MATRIZ-R4"), crear_sucursal("BAMOA-R4")
        empleado, linea1, linea2, porcentajes = self._preparar_persona_repartida(matriz, bamoa)
        crear_soporte([linea1, linea2], porcentajes, user=self.user, empleado_id=empleado.pk, archivo_sufijo="dup1")
        crear_soporte([linea1, linea2], {matriz.pk: Decimal("0.6"), bamoa.pk: Decimal("0.4")},
            user=self.user, empleado_id=empleado.pk, archivo_sufijo="dup2")

        resultado = self.leer()
        self.assertFalse(any(f["sucursal_id"] in (matriz.pk, bamoa.pk) and f["familia"] == "nomina"
                              for f in resultado["filas"]))

    def test_sin_autorizacion_no_asigna_aunque_el_audit_y_el_soporte_coincidan(self):
        matriz, bamoa = crear_sucursal("MATRIZ-R9"), crear_sucursal("BAMOA-R9")
        empleado, linea1, linea2, porcentajes = self._preparar_persona_repartida(matriz, bamoa)
        crear_soporte([linea1, linea2], porcentajes, user=self.user, empleado_id=empleado.pk,
            archivo_sufijo="sin-autorizacion", datos_override={"autorizacion": {}})

        self.assertFalse(any(f["familia"] == "nomina" for f in self.leer()["filas"]))

    def test_mes_distinto_en_la_evidencia_no_asigna(self):
        matriz, bamoa = crear_sucursal("MATRIZ-R5"), crear_sucursal("BAMOA-R5")
        empleado, linea1, linea2, porcentajes = self._preparar_persona_repartida(matriz, bamoa)
        crear_soporte([linea1, linea2], porcentajes, user=self.user, empleado_id=empleado.pk,
            archivo_sufijo="otromes", datos_override={"periodo": "2026-10"})

        resultado = self.leer()
        self.assertFalse(any(f["sucursal_id"] in (matriz.pk, bamoa.pk) and f["familia"] == "nomina"
                              for f in resultado["filas"]))

    def test_adscripcion_ya_conocida_no_historica_no_se_reparte(self):
        """Una línea con sucursal ya asignada (no NULL) no es candidata a reparto,
        aunque la evidencia intente referenciarla; sigue su ruta original."""
        matriz, bamoa = crear_sucursal("MATRIZ-R6"), crear_sucursal("BAMOA-R6")
        primera, segunda = crear_periodos_noviembre()
        empleado = crear_empleado(matriz, codigo="EMP-CONOCIDO")
        linea1 = NominaLinea.objects.create(empleado=empleado, periodo=primera, salario_base=Decimal("1000"))
        linea2 = NominaLinea.objects.create(empleado=empleado, periodo=segunda, salario_base=Decimal("1000"))
        crear_cargas_rcv(linea2)
        crear_soporte([linea1, linea2], {matriz.pk: Decimal("0.5"), bamoa.pk: Decimal("0.5")},
            user=self.user, empleado_id=empleado.pk, archivo_sufijo="conocido")

        resultado = self.leer()
        self.assertFalse(any(f["sucursal_id"] == bamoa.pk and f["familia"] == "nomina" for f in resultado["filas"]))
        fila_matriz = next(f for f in resultado["filas"]
                            if f["sucursal_id"] == matriz.pk and f["familia"] == "nomina")
        self.assertEqual(fila_matriz["monto_mensual"], linea1.total_percepciones + linea2.total_percepciones)

    def test_control_rcv_oficial_bloquea_respaldo_pero_nomina_si_se_reparte(self):
        matriz, bamoa = crear_sucursal("MATRIZ-R7"), crear_sucursal("BAMOA-R7")
        empleado, linea1, linea2, porcentajes = self._preparar_persona_repartida(matriz, bamoa)
        crear_soporte([linea1, linea2], porcentajes, user=self.user, empleado_id=empleado.pk, archivo_sufijo="ctrl")

        area = AreaPresupuesto.objects.get_or_create(codigo="gastos-venta", defaults={"nombre": "Ventas"})[0]
        rubro = RubroPresupuesto.objects.create(area=area, sucursal=matriz, concepto="Infonavit-RCV", tipo="EGRESO")
        LineaPresupuestoMensual.objects.create(rubro=rubro, periodo=MES, monto_real=Decimal("50"),
            fuente_real="AUTO:SIPARE", metadata={})  # intento inválido: bloquea el respaldo global

        resultado = self.leer()
        self.assertFalse(any(f["sucursal_id"] in (matriz.pk, bamoa.pk) and f["familia"] == "cargas_patronales"
                              and "registrado en nómina" in f["concepto"] for f in resultado["filas"]))
        filas_nomina = {f["sucursal_id"]: f for f in resultado["filas"]
                        if f["familia"] == "nomina" and f["sucursal_id"] in (matriz.pk, bamoa.pk)}
        self.assertEqual(set(filas_nomina), {matriz.pk, bamoa.pk})

    def test_get_sin_escrituras_en_nomina(self):
        matriz, bamoa = crear_sucursal("MATRIZ-R8"), crear_sucursal("BAMOA-R8")
        empleado, linea1, linea2, porcentajes = self._preparar_persona_repartida(matriz, bamoa)
        crear_soporte([linea1, linea2], porcentajes, user=self.user, empleado_id=empleado.pk, archivo_sufijo="getonly")
        antes = list(NominaLinea.objects.values_list("pk", "sucursal_snapshot_id", "total_percepciones"))

        self.leer()

        despues = list(NominaLinea.objects.values_list("pk", "sucursal_snapshot_id", "total_percepciones"))
        self.assertEqual(antes, despues)
