"""Cobertura explícita de un servicio incluido en otra cuota combinada ya
documentada (``cobertura_en_cuota_documentada``): no duplica gasto/importe,
exime el pendiente sólo con identidad exacta y emite referencia no económica.
"""
import hashlib
from datetime import date
from decimal import Decimal

from django.core.files.base import ContentFile
from django.core.files.storage import default_storage
from django.test import TestCase

from core.models import Sucursal

from .models import (AreaPresupuesto, CategoriaGasto, CentroCosto,
                     GastoOperativoMensual, ObligacionGasto,
                     ReglaFuenteRubro, RubroPresupuesto)
from .services_rentabilidad_gastos import leer_gastos_mensuales


class CoberturaCuotaDocumentadaTests(TestCase):
    """Caso real: regla de agua del Túnel cubierta por la cuota combinada
    GOM2743 (agua+basura), con referencia de autorización explícita.
    """

    @classmethod
    def setUpTestData(cls):
        cls.sucursal = Sucursal.objects.create(codigo="TUNEL", nombre="El Túnel")
        cls.area_venta = AreaPresupuesto.objects.create(codigo="gastos-venta", nombre="Gastos venta")
        cls.cat_agua = CategoriaGasto.objects.create(
            codigo="AGUA_SUC", nombre="Agua sucursal",
            capa_objetivo="SUCURSAL", bucket="COMERCIAL_SUCURSAL")
        cls.cat_combinada = CategoriaGasto.objects.create(
            codigo="INDIRECTO_SUC", nombre="Indirecto sucursal",
            capa_objetivo="SUCURSAL", bucket="COMERCIAL_SUCURSAL")
        cls.centro = CentroCosto.objects.create(
            codigo="TUNEL-CENTRO", nombre="Centro Túnel",
            tipo=CentroCosto.TIPO_SUCURSAL, sucursal=cls.sucursal)
        cls.rubro_agua = RubroPresupuesto.objects.create(
            area=cls.area_venta, concepto="Agua y basura", tipo="EGRESO", sucursal=cls.sucursal)
        cls.rubro_cuota = RubroPresupuesto.objects.create(
            area=cls.area_venta, concepto="Cuota combinada servicios", tipo="EGRESO", sucursal=cls.sucursal)
        cls.regla_cuota = ReglaFuenteRubro.objects.create(
            rubro=cls.rubro_cuota, tipo_fuente="GASTO_OPERATIVO",
            categoria_gasto=cls.cat_combinada, centro_costo=cls.centro)
        cls.periodo = date(2026, 11, 1)
        cls.archivo = default_storage.save(
            "soportes/2026-11/caja-chica-2115d6e3987.xlsx", ContentFile(b"soporte-cuota"))
        cls.external_key = "CAJA_CHICA_2115d6e3987_R429,600MXN"
        cls.gasto_cuota = GastoOperativoMensual.objects.create(
            periodo=cls.periodo, centro_costo=cls.centro, categoria_gasto=cls.cat_combinada,
            monto=Decimal("600.00"), external_key=cls.external_key,
            archivo_soporte=cls.archivo, tipo_dato="REAL", es_estimado=False)

    @classmethod
    def tearDownClass(cls):
        default_storage.delete(cls.archivo)
        super().tearDownClass()

    def _regla_agua(self, cobertura=None):
        filtros = {}
        if cobertura is not None:
            filtros["cobertura_en_cuota_documentada"] = cobertura
        return ReglaFuenteRubro.objects.create(
            rubro=self.rubro_agua, tipo_fuente="GASTO_OPERATIVO",
            categoria_gasto=self.cat_agua, centro_costo=self.centro, filtros=filtros)

    def _entrada(self, regla, **overrides):
        base = dict(
            gasto_operativo_id=self.gasto_cuota.pk, external_key=self.external_key,
            categoria_gasto_id=self.cat_combinada.pk, centro_costo_id=self.centro.pk,
            monto="600.00", archivo_soporte=self.archivo, regla_fuente_id=self.regla_cuota.pk,
            soporte_sha256=hashlib.sha256(b"soporte-cuota").hexdigest(),
            referencia_autorizacion="Confirmación DG: cuota incluye agua y basura, Nov2026")
        base.update(overrides)
        return base

    def _resultado(self):
        return leer_gastos_mensuales(self.periodo)

    # ── Caso positivo ────────────────────────────────────────────────────

    def test_cuota_cubre_agua_pendiente_desaparece_y_queda_referencia(self):
        regla = self._regla_agua()
        regla.filtros = {"cobertura_en_cuota_documentada": {"2026-11": self._entrada(regla)}}
        regla.save()
        resultado = self._resultado()
        # La cuota combinada aparece exactamente una vez como fila COMPLETA.
        filas_cuota = [f for f in resultado["filas"] if f["registro_id"] == self.gasto_cuota.pk]
        self.assertEqual(len(filas_cuota), 1)
        self.assertEqual(filas_cuota[0]["monto_mensual"], Decimal("600.00"))
        # No hay pendiente de agua para esta regla.
        self.assertFalse(any(p["regla_id"] == regla.pk for p in resultado["pendientes"]))
        # Hay una referencia no económica (sin importe) del servicio incluido.
        ausencias = [a for a in resultado.get("ausencias_documentadas", [])
                     if a["regla_id"] == regla.pk]
        self.assertEqual(len(ausencias), 1)
        ausencia = ausencias[0]
        self.assertEqual(ausencia["origen"], "CUOTA_SERVICIO_INCLUIDO")
        self.assertEqual(ausencia["registro_id"], self.gasto_cuota.pk)
        self.assertEqual(ausencia["sucursal_id"], self.sucursal.pk)
        self.assertEqual(ausencia["area"], "gastos-venta")
        self.assertNotIn("monto", ausencia)
        self.assertNotIn("monto_mensual", ausencia)

    def test_consumidor_conserva_cuota_sin_duplicar_servicio(self):
        from .services_rentabilidad_mensual import costos_de_sucursal
        regla = self._regla_agua()
        regla.filtros = {"cobertura_en_cuota_documentada": {"2026-11": self._entrada(regla)}}
        regla.save()
        consumidor = costos_de_sucursal(self._resultado(), self.sucursal.pk)
        self.assertEqual(consumidor["total"], Decimal("600.00"))
        self.assertEqual(len(consumidor["ausencias_documentadas"]), 1)
        self.assertFalse(any(p.get("regla_id") == regla.pk for p in consumidor["pendientes"]))

    def test_regla_economica_alterada_no_exime(self):
        regla = self._regla_agua()
        regla.filtros = {"cobertura_en_cuota_documentada": {
            "2026-11": self._entrada(regla, regla_fuente_id=regla.pk)}}
        regla.save()
        self._assert_no_exime(regla)

    def test_mismo_archivo_con_contenido_distinto_no_exime(self):
        regla = self._regla_agua()
        regla.filtros = {"cobertura_en_cuota_documentada": {
            "2026-11": self._entrada(regla, soporte_sha256="0" * 64)}}
        regla.save()
        self._assert_no_exime(regla)

    def test_fila_de_cuota_repartida_parcialmente_no_exime(self):
        from .services_rentabilidad_gastos import _cuota_servicio_incluida
        regla = self._regla_agua()
        regla.filtros = {"cobertura_en_cuota_documentada": {"2026-11": self._entrada(regla)}}
        resultado = self._resultado()
        for fila in resultado["filas"]:
            if fila["origen"] == "GASTO_OPERATIVO" and fila["registro_id"] == self.gasto_cuota.pk:
                fila["porcentaje"] = Decimal("50")
                fila["monto_mensual"] = Decimal("300")
        self.assertIsNone(_cuota_servicio_incluida(regla, self.periodo, resultado))

    def test_octubre_igual_monto_no_infiere_cobertura(self):
        # Mismo GOM/clave/monto, pero sólo noviembre está en la cobertura: el
        # mes distinto no se infiere ni se exime automáticamente.
        regla = self._regla_agua()
        regla.filtros = {"cobertura_en_cuota_documentada": {"2026-11": self._entrada(regla)}}
        regla.save()
        octubre = date(2026, 10, 1)
        resultado_oct = leer_gastos_mensuales(octubre)
        self.assertTrue(any(p["regla_id"] == regla.pk for p in resultado_oct["pendientes"]))
        self.assertFalse(resultado_oct.get("ausencias_documentadas"))

    # ── Alteraciones que deben conservar el pendiente (fail-closed) ───────

    def _assert_no_exime(self, regla):
        resultado = self._resultado()
        self.assertTrue(any(p["regla_id"] == regla.pk for p in resultado["pendientes"]))
        self.assertFalse([a for a in resultado.get("ausencias_documentadas", [])
                           if a["regla_id"] == regla.pk])

    def test_categoria_alterada_no_exime(self):
        regla = self._regla_agua()
        regla.filtros = {"cobertura_en_cuota_documentada": {
            "2026-11": self._entrada(regla, categoria_gasto_id=self.cat_agua.pk)}}
        regla.save()
        self._assert_no_exime(regla)

    def test_centro_alterado_no_exime(self):
        otro_centro = CentroCosto.objects.create(
            codigo="OTRO-CENTRO", nombre="Otro centro", tipo=CentroCosto.TIPO_SUCURSAL)
        regla = self._regla_agua()
        regla.filtros = {"cobertura_en_cuota_documentada": {
            "2026-11": self._entrada(regla, centro_costo_id=otro_centro.pk)}}
        regla.save()
        self._assert_no_exime(regla)

    def test_clave_externa_alterada_no_exime(self):
        regla = self._regla_agua()
        regla.filtros = {"cobertura_en_cuota_documentada": {
            "2026-11": self._entrada(regla, external_key="OTRA_CLAVE")}}
        regla.save()
        self._assert_no_exime(regla)

    def test_monto_alterado_no_exime(self):
        regla = self._regla_agua()
        regla.filtros = {"cobertura_en_cuota_documentada": {
            "2026-11": self._entrada(regla, monto="600.01")}}
        regla.save()
        self._assert_no_exime(regla)

    def test_soporte_alterado_no_exime(self):
        regla = self._regla_agua()
        regla.filtros = {"cobertura_en_cuota_documentada": {
            "2026-11": self._entrada(regla, archivo_soporte="soportes/otro.xlsx")}}
        regla.save()
        self._assert_no_exime(regla)

    def test_archivo_faltante_no_exime(self):
        ruta = "soportes/2026-11/no-existe.xlsx"
        gasto_sin_archivo = GastoOperativoMensual.objects.create(
            periodo=self.periodo, centro_costo=self.centro, categoria_gasto=self.cat_combinada,
            monto=Decimal("600.00"), external_key="CAJA_CHICA_SIN_ARCHIVO",
            archivo_soporte=ruta, tipo_dato="REAL", es_estimado=False)
        regla = self._regla_agua()
        regla.filtros = {"cobertura_en_cuota_documentada": {
            "2026-11": self._entrada(
                regla, gasto_operativo_id=gasto_sin_archivo.pk,
                external_key="CAJA_CHICA_SIN_ARCHIVO", archivo_soporte=ruta)}}
        regla.save()
        self._assert_no_exime(regla)

    def test_estimado_no_exime(self):
        gasto_estimado = GastoOperativoMensual.objects.create(
            periodo=self.periodo, centro_costo=self.centro, categoria_gasto=self.cat_combinada,
            monto=Decimal("600.00"), external_key="CAJA_CHICA_ESTIMADO",
            archivo_soporte=self.archivo, tipo_dato="REAL", es_estimado=True)
        regla = self._regla_agua()
        regla.filtros = {"cobertura_en_cuota_documentada": {
            "2026-11": self._entrada(
                regla, gasto_operativo_id=gasto_estimado.pk, external_key="CAJA_CHICA_ESTIMADO")}}
        regla.save()
        self._assert_no_exime(regla)

    def test_fila_economica_no_completa_no_exime(self):
        # La fila de la cuota existe pero no está COMPLETA (sin soporte ni
        # CFDI): no alcanza para eximir, aunque monto/clave coincidan.
        self.gasto_cuota.archivo_soporte = ""
        self.gasto_cuota.save(update_fields=["archivo_soporte"])
        regla = self._regla_agua()
        regla.filtros = {"cobertura_en_cuota_documentada": {
            "2026-11": self._entrada(regla, archivo_soporte="")}}
        regla.save()
        self._assert_no_exime(regla)

    def test_entrada_malformada_tipos_no_exime(self):
        regla = self._regla_agua()
        malformadas = [
            # bool como id (type(True) is bool, no int)
            self._entrada(regla, gasto_operativo_id=True),
            self._entrada(regla, categoria_gasto_id=True),
            self._entrada(regla, centro_costo_id=True),
            self._entrada(regla, regla_fuente_id=True),
            # monto no string
            self._entrada(regla, monto=600.00),
            # referencia_autorizacion vacía
            self._entrada(regla, referencia_autorizacion=""),
            self._entrada(regla, referencia_autorizacion="   "),
            # regla_fuente_id apunta a otra regla
            self._entrada(regla, regla_fuente_id=self.regla_cuota.pk + 1),
        ]
        for entrada in malformadas:
            with self.subTest(entrada=entrada):
                regla.filtros = {"cobertura_en_cuota_documentada": {"2026-11": entrada}}
                regla.save()
                self._assert_no_exime(regla)

    def test_mapa_no_dict_no_exime(self):
        regla = self._regla_agua()
        for valor in ["2026-11", ["2026-11"], None, 123]:
            with self.subTest(valor=valor):
                regla.filtros = {"cobertura_en_cuota_documentada": valor}
                regla.save()
                self._assert_no_exime(regla)

    def test_obligacion_cancelada_no_exime(self):
        ObligacionGasto.objects.create(
            origen="VARIABLE", area=self.area_venta, rubro=self.rubro_agua,
            centro_costo=self.centro, categoria_gasto=self.cat_combinada,
            concepto="Agua y basura cuota", periodo=self.periodo,
            fecha_gasto=self.periodo, fecha_vencimiento=date(2026, 12, 1),
            monto_reconocido=Decimal("600.00"), gasto_operativo=self.gasto_cuota,
            estado="CANCELADO")
        regla = self._regla_agua()
        regla.filtros = {"cobertura_en_cuota_documentada": {"2026-11": self._entrada(regla)}}
        regla.save()
        # La obligación cancelada ya excluye la cuota del resultado: no hay
        # fila COMPLETA que acreditarla, y el pendiente se conserva.
        self._assert_no_exime(regla)

    def test_no_quita_otras_reglas_ni_categorias(self):
        # Una segunda regla sin cobertura documentada en otra categoría sigue
        # pendiente con normalidad; el mecanismo no retira reglas/categorías.
        regla_cubierta = self._regla_agua()
        regla_cubierta.filtros = {"cobertura_en_cuota_documentada": {
            "2026-11": self._entrada(regla_cubierta)}}
        regla_cubierta.save()
        otra_cat = CategoriaGasto.objects.create(
            codigo="LUZ_SUC", nombre="Luz sucursal",
            capa_objetivo="SUCURSAL", bucket="COMERCIAL_SUCURSAL")
        otro_rubro = RubroPresupuesto.objects.create(
            area=self.area_venta, concepto="Luz", tipo="EGRESO", sucursal=self.sucursal)
        otra_regla = ReglaFuenteRubro.objects.create(
            rubro=otro_rubro, tipo_fuente="GASTO_OPERATIVO",
            categoria_gasto=otra_cat, centro_costo=self.centro, filtros={})
        resultado = self._resultado()
        self.assertFalse(any(p["regla_id"] == regla_cubierta.pk for p in resultado["pendientes"]))
        self.assertTrue(any(p["regla_id"] == otra_regla.pk for p in resultado["pendientes"]))
