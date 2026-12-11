from __future__ import annotations

import copy
import hashlib
import io
import os
import tempfile
from datetime import datetime
from decimal import Decimal
from unittest import mock

from django.contrib.auth import get_user_model
from django.contrib.auth.models import Permission
from django.core.exceptions import PermissionDenied
from django.test import TestCase
from django.utils import timezone
from openpyxl import Workbook, load_workbook

from conciliacion.models import (
    ContraparteConciliacion,
    CuentaBancariaPropia,
    CuentaContableConciliacion,
    InstrumentoFinancieroConciliacion,
    PagoCreditoDocumentado,
)
from conciliacion.services import capital_stm_documentado as svc
from conciliacion.services import creditos_documentados as creditos_svc
from conciliacion.tests.test_creditos_documentados import _cfdi_xml
from sat_client.models import CfdiDescargado
from syncfy_client.models import CuentaBancaria, MovimientoBancario

CONTRATO_COMPLETO = "0009988776"
EMPRESA_RFC = "GEF211230KR2"
CONTRAPARTE_RFC = "FFS1512071T1"
CONTRAPARTE_NOMBRE = "STM FINANCIAL SA DE CV SOFOM ER"
CUENTA_NUMERO = "7001122334"
CAPITAL = Decimal("5000.00")
INTERESES = Decimal("800.00")
IVA = Decimal("0.00")
TOTAL_MOV = CAPITAL + INTERESES + IVA  # 5800.00
UUID_CFDI = "99999999-9999-9999-9999-999999999999"

CODIGO_BANCO = "1002-0004-0000"
CODIGO_PASIVO = "2051-0004-0000"
CODIGO_INTERES = "7001-0001-0000"

FECHA_POLIZA = "2026-06-29"
FECHA_POLIZA_TXT = "29/Jun/2026"
TIPO_POLIZA = "Egresos"
NUMERO_POLIZA = 911
REFERENCIA_POLIZA = "F-0009988776"
REFERENCIA_EXTRA_RAW = "9001234"
PERIODO_TEXTO = "del 01/Ene/2026 al 31/Jul/2026"

FILA_CAB_BANCO, FILA_DECOY_BANCO, FILA_BANCO, FILA_TOTAL_BANCO = 10, 11, 12, 13
FILA_CAB_PASIVO, FILA_DECOY_PASIVO, FILA_PASIVO, FILA_TOTAL_PASIVO = 20, 21, 22, 23
FILA_CAB_INTERES, FILA_DECOY_INTERES, FILA_INTERES, FILA_TOTAL_INTERES = 30, 31, 32, 33

_ROLES = {
    "banco": (FILA_CAB_BANCO, FILA_DECOY_BANCO, FILA_BANCO, FILA_TOTAL_BANCO, "abono"),
    "pasivo": (FILA_CAB_PASIVO, FILA_DECOY_PASIVO, FILA_PASIVO, FILA_TOTAL_PASIVO, "cargo"),
    "interes": (FILA_CAB_INTERES, FILA_DECOY_INTERES, FILA_INTERES, FILA_TOTAL_INTERES, "cargo"),
}


def _spec_default() -> dict:
    comunes = dict(
        fecha=FECHA_POLIZA_TXT, tipo=TIPO_POLIZA, numero=NUMERO_POLIZA, referencia=REFERENCIA_POLIZA,
        concepto="PAGO PRESTAMO STM FINANCIAL", decoy_a=None, decoy_e=None,
    )
    return {
        "titulo": svc.TITULO_CONTPAQI,
        "empresa": svc.EMPRESA_ESPERADA,
        "periodo": PERIODO_TEXTO,
        "moneda": svc.MONEDA_ESPERADA,
        "banco": {
            **comunes, "codigo": CODIGO_BANCO, "nombre": "Bancos BanBajio",
            "saldo_inicial_literal": "Saldo inicial :", "saldo_inicial": "100000.00",
            "cargo": None, "abono": str(TOTAL_MOV), "saldo": "94200.00",
            "total_e": "Total:", "total_f": "0.00", "total_g": str(TOTAL_MOV), "total_h": "94200.00",
        },
        "pasivo": {
            **comunes, "codigo": CODIGO_PASIVO, "nombre": "Prestamo STM Financial",
            "saldo_inicial_literal": "Saldo inicial :", "saldo_inicial": "50000.00",
            "cargo": str(CAPITAL), "abono": None, "saldo": "45000.00",
            "total_e": "Total:", "total_f": str(CAPITAL), "total_g": "0.00", "total_h": "45000.00",
        },
        "interes": {
            **comunes, "codigo": CODIGO_INTERES, "nombre": "Intereses normales STM",
            "saldo_inicial_literal": "Saldo inicial :", "saldo_inicial": "0.00",
            "cargo": str(INTERESES), "abono": None, "saldo": "800.00",
            "total_e": "Total:", "total_f": str(INTERESES), "total_g": "0.00", "total_h": "800.00",
        },
    }


def _deep_merge(base: dict, overrides: dict | None) -> dict:
    resultado = copy.deepcopy(base)
    for clave, valor in (overrides or {}).items():
        if isinstance(valor, dict) and isinstance(resultado.get(clave), dict):
            resultado[clave] = _deep_merge(resultado[clave], valor)
        else:
            resultado[clave] = valor
    return resultado


def _construir_libro(spec: dict) -> bytes:
    wb = Workbook()
    ws = wb.active
    ws.title = svc.HOJA_ESPERADA
    ws.cell(row=1, column=1, value=spec["titulo"])
    ws.cell(row=1, column=4, value=spec["empresa"])
    ws.cell(row=3, column=1, value=spec["periodo"])
    ws.cell(row=4, column=1, value=spec["moneda"])

    for rol, (fila_cab, fila_decoy, fila_det, fila_tot, col_activa) in _ROLES.items():
        datos = spec[rol]
        ws.cell(row=fila_cab, column=1, value=datos["codigo"])
        ws.cell(row=fila_cab, column=2, value=datos["nombre"])
        ws.cell(row=fila_cab, column=7, value=datos["saldo_inicial_literal"])
        ws.cell(row=fila_cab, column=8, value=datos["saldo_inicial"])

        ws.cell(row=fila_decoy, column=1, value=datos.get("decoy_a"))
        ws.cell(row=fila_decoy, column=5, value=datos.get("decoy_e"))

        ws.cell(row=fila_det, column=1, value=datos["fecha"])
        ws.cell(row=fila_det, column=2, value=datos["tipo"])
        ws.cell(row=fila_det, column=3, value=datos["numero"])
        ws.cell(row=fila_det, column=4, value=datos["concepto"])
        ws.cell(row=fila_det, column=5, value=datos["referencia"])
        if datos.get("cargo") is not None:
            ws.cell(row=fila_det, column=6, value=datos["cargo"])
        if datos.get("abono") is not None:
            ws.cell(row=fila_det, column=7, value=datos["abono"])
        ws.cell(row=fila_det, column=8, value=datos["saldo"])

        ws.cell(row=fila_tot, column=5, value=datos.get("total_e"))
        ws.cell(row=fila_tot, column=6, value=datos.get("total_f"))
        ws.cell(row=fila_tot, column=7, value=datos.get("total_g"))
        ws.cell(row=fila_tot, column=8, value=datos.get("total_h"))

    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


class RegistrarPagoCapitalStmDocumentadoTests(TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmpdir.cleanup)
        self.tmpdir_root = os.path.realpath(self.tmpdir.name)
        self.root_patcher = mock.patch.object(creditos_svc, "NAS_CONTABILIDAD_ROOT", self.tmpdir_root)
        self.root_patcher.start()
        self.addCleanup(self.root_patcher.stop)

        self.actor = get_user_model().objects.create_superuser(
            username="dg_stm", email="dg_stm@example.com", password="x",
        )

        self.cc_banco = CuentaContableConciliacion.objects.create(
            codigo="1105-10", nombre="Bancos BanBajio STM", tipo=CuentaContableConciliacion.TIPO_ACTIVO,
            naturaleza=CuentaContableConciliacion.NATURALEZA_DEUDORA, cuenta_contpaqi=CODIGO_BANCO,
        )
        self.cc_pasivo = CuentaContableConciliacion.objects.create(
            codigo="2105-10", nombre="Prestamo STM Financial", tipo=CuentaContableConciliacion.TIPO_PASIVO,
            naturaleza=CuentaContableConciliacion.NATURALEZA_ACREEDORA, cuenta_contpaqi=CODIGO_PASIVO,
        )
        self.cc_interes = CuentaContableConciliacion.objects.create(
            codigo="6105-10", nombre="Intereses STM", tipo=CuentaContableConciliacion.TIPO_GASTO,
            naturaleza=CuentaContableConciliacion.NATURALEZA_DEUDORA, cuenta_contpaqi=CODIGO_INTERES,
        )
        self.cuenta = CuentaBancaria.objects.create(
            banco=CuentaBancaria.BANCO_BANBAJIO, nombre_display="BanBajio Conecta",
            id_site_syncfy="site-banbajio-stm", numero_cuenta=CUENTA_NUMERO, activa=True,
        )
        self.propia = CuentaBancariaPropia.objects.create(
            cuenta_bancaria=self.cuenta, alias="BanBajio Conecta", empresa_rfc=EMPRESA_RFC,
            clabe="012000070011223344", ultimos_digitos=CUENTA_NUMERO[-4:], cuenta_contable=self.cc_banco,
            moneda="MXN", activa=True,
        )
        self.contraparte = ContraparteConciliacion.objects.create(
            tipo=ContraparteConciliacion.TIPO_OTRO, nombre=CONTRAPARTE_NOMBRE, rfc=CONTRAPARTE_RFC, activa=True,
        )
        self.instrumento = InstrumentoFinancieroConciliacion.objects.create(
            tipo=InstrumentoFinancieroConciliacion.TIPO_PRESTAMO_AMORTIZABLE,
            nombre="Prestamo STM sintetico", institucion="STM Financial", numero_referencia=CONTRATO_COMPLETO,
            contraparte=self.contraparte, cuenta_bancaria_pago=self.propia,
            cuenta_contable_pasivo=self.cc_pasivo, cuenta_contable_intereses=self.cc_interes, activo=True,
        )
        self.movimiento = MovimientoBancario.objects.create(
            id_transaction="sintetico:pago-stm-1", cuenta=self.cuenta,
            descripcion="PAGO PRESTAMO STM FINANCIAL", monto=TOTAL_MOV, tipo=MovimientoBancario.TIPO_CARGO,
            moneda="MXN", fecha_transaccion=timezone.make_aware(datetime(2026, 6, 29)),
            fecha_refresh=timezone.now(), extra_raw={"referencia": REFERENCIA_EXTRA_RAW},
        )
        self.cfdi = CfdiDescargado.objects.create(
            uuid=UUID_CFDI, rfc_emisor=CONTRAPARTE_RFC, nombre_emisor="STM FINANCIAL TEST",
            rfc_receptor=EMPRESA_RFC, nombre_receptor="EMPRESA TEST", subtotal=INTERESES,
            total=INTERESES + IVA, moneda="MXN", tipo_comprobante="I",
            tipo_cfdi=CfdiDescargado.TIPO_RECIBIDO, fecha_emision=timezone.make_aware(datetime(2026, 6, 30, 10)),
            estatus="vigente",
            xml_raw=_cfdi_xml(
                folio=CONTRATO_COMPLETO, subtotal=INTERESES, iva=IVA, rfc_emisor=CONTRAPARTE_RFC,
                rfc_receptor=EMPRESA_RFC, fecha="2026-06-30T10:00:00", uuid=UUID_CFDI,
                traslado_xml='<cfdi:Traslado Impuesto="002" TipoFactor="Exento"/>',
            ),
        )

        self._auxiliar_rel = b"STM/auxiliares/reporte_compac.xlsx"
        self._auxiliar_sha = self._escribir(self._auxiliar_rel, _construir_libro(_spec_default()))

    def _escribir(self, relativa: bytes, datos: bytes) -> str:
        absoluta = os.path.join(self.tmpdir_root, os.fsdecode(relativa))
        os.makedirs(os.path.dirname(absoluta), exist_ok=True)
        with open(absoluta, "wb") as fh:
            fh.write(datos)
        return hashlib.sha256(datos).hexdigest()

    def _escribir_spec(self, overrides: dict | None, *, ruta: bytes | None = None) -> tuple[bytes, str]:
        ruta = ruta if ruta is not None else self._auxiliar_rel
        spec = _deep_merge(_spec_default(), overrides)
        sha = self._escribir(ruta, _construir_libro(spec))
        return ruta, sha

    def base_kwargs(self, **overrides):
        kwargs = dict(
            actor=self.actor,
            instrumento_id=self.instrumento.pk,
            movimiento_id=self.movimiento.pk,
            cfdi_intereses_id=self.cfdi.pk,
            iva_intereses=str(IVA),
            contrato_completo=CONTRATO_COMPLETO,
            auxiliar_ruta_relativa=self._auxiliar_rel,
            auxiliar_sha256=self._auxiliar_sha,
            fecha_poliza=FECHA_POLIZA,
            tipo_poliza=TIPO_POLIZA,
            numero_poliza=NUMERO_POLIZA,
            referencia_poliza=REFERENCIA_POLIZA,
            fila_banco=FILA_BANCO,
            fila_pasivo=FILA_PASIVO,
            fila_interes=FILA_INTERES,
        )
        kwargs.update(overrides)
        return kwargs

    # -- camino valido / idempotencia -------------------------------------

    def test_registro_valido_y_idempotente(self):
        pago = svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())
        self.assertEqual(pago.capital, CAPITAL)
        self.assertEqual(pago.intereses, INTERESES)
        self.assertEqual(pago.iva_intereses, IVA)
        self.assertEqual(pago.evidencia["discriminador"], svc.DISCRIMINADOR_STM)
        self.assertEqual(PagoCreditoDocumentado.objects.count(), 1)

        pago_repetido = svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())
        self.assertEqual(pago.pk, pago_repetido.pk)
        self.assertEqual(PagoCreditoDocumentado.objects.count(), 1)

    def test_revalidar_pago_registrado_es_verdadero(self):
        pago = svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())
        self.assertTrue(creditos_svc.revalidar_pago_credito_documentado(pago))
        self.assertTrue(svc.revalidar_pago_capital_stm_documentado(pago))

    def test_conflicto_mismo_movimiento_otra_transcripcion(self):
        svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())
        ruta2, sha2 = self._escribir_spec({"pasivo": {"saldo": "1.00"}}, ruta=b"STM/auxiliares/otro.xlsx")
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(
                **self.base_kwargs(auxiliar_ruta_relativa=ruta2, auxiliar_sha256=sha2)
            )

    def test_duplicado_por_destino_mismo_cfdi_otro_movimiento(self):
        svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())
        otro_movimiento = MovimientoBancario.objects.create(
            id_transaction="sintetico:pago-stm-2", cuenta=self.cuenta,
            descripcion="PAGO PRESTAMO STM FINANCIAL 2", monto=TOTAL_MOV, tipo=MovimientoBancario.TIPO_CARGO,
            moneda="MXN", fecha_transaccion=timezone.make_aware(datetime(2026, 6, 29)),
            fecha_refresh=timezone.now(), extra_raw={"referencia": REFERENCIA_EXTRA_RAW},
        )
        with self.assertRaises(svc.ConflictoPagoCreditoDocumentado):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(movimiento_id=otro_movimiento.pk))

    def test_duplicado_misma_fila_pasivo_entre_instrumentos_distintos(self):
        svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

        contraparte2 = ContraparteConciliacion.objects.create(
            tipo=ContraparteConciliacion.TIPO_OTRO, nombre=CONTRAPARTE_NOMBRE, rfc=CONTRAPARTE_RFC, activa=True,
        )
        instrumento2 = InstrumentoFinancieroConciliacion.objects.create(
            tipo=InstrumentoFinancieroConciliacion.TIPO_PRESTAMO_AMORTIZABLE,
            nombre="Otro prestamo STM", institucion="STM Financial", numero_referencia=CONTRATO_COMPLETO,
            contraparte=contraparte2, cuenta_bancaria_pago=self.propia,
            cuenta_contable_pasivo=self.cc_pasivo, cuenta_contable_intereses=self.cc_interes, activo=True,
        )
        movimiento2 = MovimientoBancario.objects.create(
            id_transaction="sintetico:pago-stm-otro-instrumento", cuenta=self.cuenta,
            descripcion="PAGO PRESTAMO STM FINANCIAL OTRO", monto=TOTAL_MOV, tipo=MovimientoBancario.TIPO_CARGO,
            moneda="MXN", fecha_transaccion=timezone.make_aware(datetime(2026, 6, 29)),
            fecha_refresh=timezone.now(), extra_raw={"referencia": REFERENCIA_EXTRA_RAW},
        )
        cfdi2 = CfdiDescargado.objects.create(
            uuid="88888888-8888-8888-8888-888888888888", rfc_emisor=CONTRAPARTE_RFC, nombre_emisor="STM TEST",
            rfc_receptor=EMPRESA_RFC, nombre_receptor="EMPRESA TEST", subtotal=INTERESES,
            total=INTERESES + IVA, moneda="MXN", tipo_comprobante="I",
            tipo_cfdi=CfdiDescargado.TIPO_RECIBIDO, fecha_emision=timezone.make_aware(datetime(2026, 6, 30, 10)),
            estatus="vigente",
            xml_raw=_cfdi_xml(
                folio=CONTRATO_COMPLETO, subtotal=INTERESES, iva=IVA, rfc_emisor=CONTRAPARTE_RFC,
                rfc_receptor=EMPRESA_RFC, fecha="2026-06-30T10:00:00", uuid="88888888-8888-8888-8888-888888888888",
                traslado_xml='<cfdi:Traslado Impuesto="002" TipoFactor="Exento"/>',
            ),
        )
        # Mismo archivo/hoja/fila de pasivo, aunque es otro instrumento,
        # movimiento y CFDI: es la misma fila documental y no puede
        # respaldar dos pagos.
        with self.assertRaises(svc.ConflictoPagoCreditoDocumentado):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(
                instrumento_id=instrumento2.pk, movimiento_id=movimiento2.pk, cfdi_intereses_id=cfdi2.pk,
                contrato_completo=CONTRATO_COMPLETO,
            ))

    # -- permisos -----------------------------------------------------------

    def test_actor_sin_permiso_add_falla(self):
        actor = get_user_model().objects.create_user(username="stm_sin_permiso", password="x", is_active=True)
        with self.assertRaises(PermissionDenied):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(actor=actor))

    def test_actor_sin_vista_modulo_reportes_falla(self):
        actor = get_user_model().objects.create_user(username="stm_sin_modulo", password="x", is_active=True)
        permiso = Permission.objects.get(
            content_type__app_label="conciliacion", codename="add_pagocreditodocumentado"
        )
        actor.user_permissions.add(permiso)
        with self.assertRaises(PermissionDenied):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(actor=actor))

    # -- entradas invalidas: tipos/escalares --------------------------------

    def test_instrumento_id_bool_es_invalido(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(instrumento_id=True))

    def test_numero_poliza_float_es_invalido(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(numero_poliza=float(NUMERO_POLIZA)))

    def test_fila_pasivo_cero_es_invalida(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(fila_pasivo=0))

    def test_iva_con_notacion_cientifica_es_invalido(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(iva_intereses="1E3"))

    def test_contrato_con_caracteres_no_permitidos_es_invalido(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(contrato_completo="abc-123"))

    def test_fecha_poliza_mal_formada_es_invalida(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(fecha_poliza="29-06-2026"))

    def test_tipo_poliza_con_caracteres_invalidos(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(tipo_poliza="Egresos#1"))

    def test_referencia_poliza_vacia_es_invalida(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(referencia_poliza=""))

    def test_filas_repetidas_son_invalidas(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(fila_interes=FILA_PASIVO))

    # -- documentos originales: SHA / ruta / symlink ------------------------

    def test_sha256_original_alterado_falla(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(auxiliar_sha256="0" * 64))

    def test_documento_alterado_en_disco_detecta_sha_distinto(self):
        absoluta = os.path.join(self.tmpdir_root, os.fsdecode(self._auxiliar_rel))
        with open(absoluta, "wb") as fh:
            fh.write(b"contenido alterado despues de calcular el SHA original")
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    def test_ruta_relativa_con_navegacion_rechazada(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(
                **self.base_kwargs(auxiliar_ruta_relativa=b"../fuera/archivo.xlsx")
            )

    def test_ruta_relativa_absoluta_rechazada(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(
                **self.base_kwargs(auxiliar_ruta_relativa=b"/etc/passwd")
            )

    def test_ruta_relativa_symlink_rechazada(self):
        objetivo = os.path.join(self.tmpdir_root, "fuera_de_raiz.xlsx")
        with open(objetivo, "wb") as fh:
            fh.write(_construir_libro(_spec_default()))
        enlace_rel = b"STM/auxiliares/enlace.xlsx"
        enlace_abs = os.path.join(self.tmpdir_root, os.fsdecode(enlace_rel))
        os.makedirs(os.path.dirname(enlace_abs), exist_ok=True)
        os.symlink(objetivo, enlace_abs)
        sha = hashlib.sha256(_construir_libro(_spec_default())).hexdigest()
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(
                **self.base_kwargs(auxiliar_ruta_relativa=enlace_rel, auxiliar_sha256=sha)
            )

    # -- formulas en identidad/importes seleccionados ------------------------

    def test_formula_en_importe_pasivo_rechazada(self):
        ruta, sha = self._escribir_spec({"pasivo": {"cargo": "=1+1"}})
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(
                **self.base_kwargs(auxiliar_ruta_relativa=ruta, auxiliar_sha256=sha)
            )

    def test_formula_en_fecha_rechazada(self):
        ruta, sha = self._escribir_spec({"pasivo": {"fecha": "=A1"}})
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(
                **self.base_kwargs(auxiliar_ruta_relativa=ruta, auxiliar_sha256=sha)
            )

    def test_formula_en_codigo_cabecera_rechazada(self):
        ruta, sha = self._escribir_spec({"pasivo": {"codigo": "=A1"}})
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(
                **self.base_kwargs(auxiliar_ruta_relativa=ruta, auxiliar_sha256=sha)
            )

    # -- hoja / layout del auxiliar ------------------------------------------

    def test_hoja_distinta_rechazada(self):
        spec = _spec_default()
        datos = _construir_libro(spec)
        libro = load_workbook(io.BytesIO(datos))
        libro[svc.HOJA_ESPERADA].title = "Otra hoja"
        buf = io.BytesIO()
        libro.save(buf)
        sha = self._escribir(self._auxiliar_rel, buf.getvalue())
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(auxiliar_sha256=sha))

    def test_titulo_contpaqi_incorrecto_rechazado(self):
        ruta, sha = self._escribir_spec({"titulo": "Otro Sistema"})
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(
                **self.base_kwargs(auxiliar_ruta_relativa=ruta, auxiliar_sha256=sha)
            )

    def test_empresa_incorrecta_rechazada(self):
        ruta, sha = self._escribir_spec({"empresa": "OTRA EMPRESA SA DE CV"})
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(
                **self.base_kwargs(auxiliar_ruta_relativa=ruta, auxiliar_sha256=sha)
            )

    def test_moneda_incorrecta_rechazada(self):
        ruta, sha = self._escribir_spec({"moneda": "Moneda: Dolar"})
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(
                **self.base_kwargs(auxiliar_ruta_relativa=ruta, auxiliar_sha256=sha)
            )

    def test_fecha_fuera_de_periodo_rechazada(self):
        self.movimiento.fecha_transaccion = timezone.make_aware(datetime(2026, 8, 1))
        self.movimiento.save(update_fields=["fecha_transaccion"])
        self.cfdi.fecha_emision = timezone.make_aware(datetime(2026, 8, 2, 10))
        self.cfdi.xml_raw = _cfdi_xml(
            folio=CONTRATO_COMPLETO, subtotal=INTERESES, iva=IVA, rfc_emisor=CONTRAPARTE_RFC,
            rfc_receptor=EMPRESA_RFC, fecha="2026-08-02T10:00:00", uuid=UUID_CFDI,
            traslado_xml='<cfdi:Traslado Impuesto="002" TipoFactor="Exento"/>',
        )
        self.cfdi.save(update_fields=["fecha_emision", "xml_raw"])
        ruta, sha = self._escribir_spec({
            "banco": {"fecha": "01/Ago/2026"}, "pasivo": {"fecha": "01/Ago/2026"}, "interes": {"fecha": "01/Ago/2026"},
        })
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(
                **self.base_kwargs(auxiliar_ruta_relativa=ruta, auxiliar_sha256=sha, fecha_poliza="2026-08-01")
            )

    # -- cuenta / poliza / filas ---------------------------------------------

    def test_fila_sin_cabecera_previa_falla(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(fila_pasivo=2))

    def test_fila_pasivo_en_bloque_de_otra_cuenta_falla(self):
        # FILA_DECOY_INTERES cae dentro del bloque de la cuenta de intereses
        # (su cabecera inmediata es la de intereses, no la de pasivo).
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(fila_pasivo=FILA_DECOY_INTERES))

    def test_fila_cruza_cierre_total_antes_de_cabecera_falla(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(fila_pasivo=FILA_TOTAL_PASIVO + 1))

    def test_tipo_poliza_no_coincide_con_celda_falla(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(tipo_poliza="Ingresos"))

    def test_numero_poliza_no_coincide_con_celda_falla(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(numero_poliza=NUMERO_POLIZA + 1))

    def test_referencia_poliza_no_coincide_con_celda_falla(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(referencia_poliza="F-OTRA"))

    def test_fecha_de_una_fila_distinta_a_las_demas_falla(self):
        ruta, sha = self._escribir_spec({"banco": {"fecha": "30/Jun/2026"}})
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(
                **self.base_kwargs(auxiliar_ruta_relativa=ruta, auxiliar_sha256=sha)
            )

    def test_columna_opuesta_no_en_blanco_falla(self):
        ruta, sha = self._escribir_spec({"pasivo": {"abono": "1.00"}})
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(
                **self.base_kwargs(auxiliar_ruta_relativa=ruta, auxiliar_sha256=sha)
            )

    def test_importe_en_blanco_no_se_trata_como_cero(self):
        ruta, sha = self._escribir_spec({"pasivo": {"cargo": None}})
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(
                **self.base_kwargs(auxiliar_ruta_relativa=ruta, auxiliar_sha256=sha)
            )

    def test_abono_banco_no_concilia_con_capital_mas_intereses_falla(self):
        ruta, sha = self._escribir_spec({"banco": {"abono": "1.00"}})
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(
                **self.base_kwargs(auxiliar_ruta_relativa=ruta, auxiliar_sha256=sha)
            )

    def test_codigo_cuenta_banco_no_coincide_con_catalogo_falla(self):
        ruta, sha = self._escribir_spec({"banco": {"codigo": "9999-9999-9999"}})
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(
                **self.base_kwargs(auxiliar_ruta_relativa=ruta, auxiliar_sha256=sha)
            )

    # -- subtotal jerarquico: no se confunde con cierre de cuenta -----------

    def test_subtotal_jerarquico_entre_cabecera_y_detalle_no_rompe_lectura(self):
        ruta, sha = self._escribir_spec({
            "pasivo": {"decoy_a": "T o t a l  C o n t a b l e", "decoy_e": "Total GENERAL"},
        })
        pago = svc.registrar_pago_capital_stm_documentado(
            **self.base_kwargs(auxiliar_ruta_relativa=ruta, auxiliar_sha256=sha)
        )
        self.assertEqual(pago.capital, CAPITAL)

    # -- instrumento / contraparte / cuenta / moneda -------------------------

    def test_cuenta_no_banbajio_falla_cerrado(self):
        self.cuenta.banco = CuentaBancaria.BANCO_BBVA
        self.cuenta.save(update_fields=["banco"])
        with self.assertRaises(svc.AlcanceNoSoportadoCapitalStm):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    def test_contraparte_tipo_banco_falla(self):
        self.contraparte.tipo = ContraparteConciliacion.TIPO_BANCO
        self.contraparte.save(update_fields=["tipo"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    def test_contrato_no_coincide_numero_referencia_instrumento(self):
        self.instrumento.numero_referencia = "0001110000"
        self.instrumento.save(update_fields=["numero_referencia"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    def test_propia_moneda_no_mxn_falla(self):
        self.propia.moneda = "USD"
        self.propia.save(update_fields=["moneda"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    def test_movimiento_moneda_no_mxn_falla(self):
        self.movimiento.moneda = "USD"
        self.movimiento.save(update_fields=["moneda"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    def test_movimiento_tipo_abono_falla(self):
        self.movimiento.tipo = MovimientoBancario.TIPO_ABONO
        self.movimiento.save(update_fields=["tipo"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    def test_descripcion_sin_acreditar_contraparte_falla(self):
        self.movimiento.descripcion = "CARGO SIN RELACION ALGUNA"
        self.movimiento.save(update_fields=["descripcion"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    def test_extra_raw_sin_referencia_autentica_falla(self):
        self.movimiento.extra_raw = {}
        self.movimiento.save(update_fields=["extra_raw"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    # -- CFDI: rfc / vigencia / mes / IVA / moneda --------------------------

    def test_cfdi_rfc_receptor_no_coincide(self):
        self.cfdi.rfc_receptor = "XYZ991231XY1"
        self.cfdi.save(update_fields=["rfc_receptor"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    def test_cfdi_cancelado_falla(self):
        self.cfdi.estatus = "cancelado"
        self.cfdi.save(update_fields=["estatus"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    def test_cfdi_moneda_no_mxn_falla(self):
        self.cfdi.moneda = "USD"
        self.cfdi.save(update_fields=["moneda"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    def test_cfdi_mes_distinto_al_pago_falla(self):
        self.cfdi.fecha_emision = timezone.make_aware(datetime(2026, 7, 1, 10))
        self.cfdi.save(update_fields=["fecha_emision"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    def test_contrato_no_coincide_con_folio_cfdi(self):
        self.cfdi.xml_raw = _cfdi_xml(
            folio="0000000001", subtotal=INTERESES, iva=IVA, rfc_emisor=CONTRAPARTE_RFC,
            rfc_receptor=EMPRESA_RFC, fecha="2026-06-30T10:00:00", uuid=UUID_CFDI,
            traslado_xml='<cfdi:Traslado Impuesto="002" TipoFactor="Exento"/>',
        )
        self.cfdi.save(update_fields=["xml_raw"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    def test_cfdi_traslado_iva_exento_con_importe_falla(self):
        self.cfdi.xml_raw = _cfdi_xml(
            folio=CONTRATO_COMPLETO, subtotal=INTERESES, iva=IVA, rfc_emisor=CONTRAPARTE_RFC,
            rfc_receptor=EMPRESA_RFC, fecha="2026-06-30T10:00:00", uuid=UUID_CFDI,
            traslado_xml='<cfdi:Traslado Impuesto="002" TipoFactor="Exento" Importe="0.00"/>',
        )
        self.cfdi.save(update_fields=["xml_raw"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    def test_cfdi_concepto_no_es_interes_falla(self):
        self.cfdi.xml_raw = _cfdi_xml(
            folio=CONTRATO_COMPLETO, subtotal=INTERESES, iva=IVA, rfc_emisor=CONTRAPARTE_RFC,
            rfc_receptor=EMPRESA_RFC, fecha="2026-06-30T10:00:00", uuid=UUID_CFDI,
            clave_prod_serv="80141600", traslado_xml='<cfdi:Traslado Impuesto="002" TipoFactor="Exento"/>',
        )
        self.cfdi.save(update_fields=["xml_raw"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    # -- revalidacion detecta deriva despues del registro --------------------

    def test_revalidacion_detecta_instrumento_inactivo(self):
        pago = svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())
        self.instrumento.activo = False
        self.instrumento.save(update_fields=["activo"])
        self.assertFalse(svc.revalidar_pago_capital_stm_documentado(pago))

    def test_revalidacion_detecta_cfdi_cancelado(self):
        pago = svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())
        self.cfdi.estatus = "cancelado"
        self.cfdi.save(update_fields=["estatus"])
        self.assertFalse(svc.revalidar_pago_capital_stm_documentado(pago))

    def test_revalidacion_detecta_auxiliar_desaparecido(self):
        pago = svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())
        os.remove(os.path.join(self.tmpdir_root, os.fsdecode(self._auxiliar_rel)))
        self.assertFalse(svc.revalidar_pago_capital_stm_documentado(pago))

    def test_revalidacion_detecta_auxiliar_alterado(self):
        pago = svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())
        self._escribir_spec({"pasivo": {"cargo": "9999.99"}})
        self.assertFalse(svc.revalidar_pago_capital_stm_documentado(pago))

    def test_revalidacion_detecta_movimiento_cambia_de_cargo_a_abono(self):
        pago = svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())
        self.movimiento.tipo = MovimientoBancario.TIPO_ABONO
        self.movimiento.save(update_fields=["tipo"])
        self.assertFalse(svc.revalidar_pago_capital_stm_documentado(pago))

    def test_revalidacion_detecta_huella_alterada(self):
        pago = svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())
        pago.huella = "0" * 64
        pago.save(update_fields=["huella"])
        self.assertFalse(svc.revalidar_pago_capital_stm_documentado(pago))

    def test_revalidacion_pago_bbva_no_se_cuela_por_este_camino(self):
        # Un pago sin discriminador STM (como los de BBVA) jamas debe ser
        # aceptado por este revalidador: debe fallar cerrado.
        pago = PagoCreditoDocumentado(
            instrumento=self.instrumento, movimiento=self.movimiento, cfdi_intereses=self.cfdi,
            capital=CAPITAL, intereses=INTERESES, iva_intereses=IVA,
            huella="a" * 64, calendario_identidad="BBVA:algo",
            evidencia={"version": 2, "snapshot": {}}, actor=self.actor,
        )
        self.assertFalse(svc.revalidar_pago_capital_stm_documentado(pago))

    def test_referencia_auxiliar_de_otro_contrato_falla(self):
        ruta, sha = self._escribir_spec({rol: {"referencia": "F-OTRO1234"} for rol in _ROLES})
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(
                auxiliar_ruta_relativa=ruta, auxiliar_sha256=sha,
                referencia_poliza="F-OTRO1234"))

    def test_revalidacion_detecta_cambio_procedencia_importacion(self):
        pago = svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())
        self.movimiento.extra_raw = {**self.movimiento.extra_raw, "archivo_hash": "otra-fuente"}
        self.movimiento.save(update_fields=["extra_raw"])
        self.assertFalse(creditos_svc.revalidar_pago_credito_documentado(pago))

    def test_contraparte_no_se_acredita_por_palabra_financial(self):
        self.movimiento.descripcion = "OTRA FINANCIAL PAGO PRESTAMO"
        self.movimiento.save(update_fields=["descripcion"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    def test_cuenta_contable_inactiva_rechazada(self):
        self.cc_pasivo.activa = False
        self.cc_pasivo.save(update_fields=["activa"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    def test_lectura_xlsx_una_pasada_sin_acceso_aleatorio(self):
        from openpyxl.worksheet._read_only import ReadOnlyWorksheet
        with mock.patch.object(ReadOnlyWorksheet, "cell", side_effect=AssertionError("acceso XML repetido")):
            pago = svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())
            self.assertTrue(creditos_svc.revalidar_pago_credito_documentado(pago))

    def test_csv_referencia_larga_acredita_rfc_sin_nombre_en_descripcion(self):
        self.movimiento.descripcion = "RETIRO POR DOMICILIACION"
        self.movimiento.extra_raw = {"referencia": "REFERENCIA: BPRES:36 REFB[0040810] | RFC: " + CONTRAPARTE_RFC}
        self.movimiento.save(update_fields=["descripcion", "extra_raw"])
        pago = svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())
        self.assertTrue(creditos_svc.revalidar_pago_credito_documentado(pago))

    def test_csv_detallado_refb_en_descripcion_y_referencia_vacia(self):
        self.movimiento.descripcion = "Retiro por domiciliacion STM FINANCIAL S.A.P.I. DE C.V. RefB[0040810]"
        self.movimiento.extra_raw = {"referencia": "", "raw": {"referencia": "    ", "descripcion": self.movimiento.descripcion}}
        self.movimiento.save(update_fields=["descripcion", "extra_raw"])
        pago = svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())
        self.assertTrue(creditos_svc.revalidar_pago_credito_documentado(pago))

    def test_referencias_bancarias_contradictorias_fallan(self):
        self.movimiento.extra_raw = {"referencia": "RefB[0040810]", "raw": {"descripcion": "RefB[9999999]"}}
        self.movimiento.save(update_fields=["extra_raw"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    def test_saldo_auxiliar_negativo_no_se_trata_como_cargo_negativo(self):
        ruta, sha = self._escribir_spec({"banco": {"saldo": "-135149.20"}})
        pago = svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(
            auxiliar_ruta_relativa=ruta, auxiliar_sha256=sha))
        self.assertEqual(pago.capital, CAPITAL)
        self.assertEqual(pago.evidencia["auxiliar"]["filas"]["banco"]["saldo"], "-135149.20")

    def test_numero_poliza_fraccionario_en_original_no_se_trunca(self):
        ruta, sha = self._escribir_spec({"pasivo": {"numero": 911.5}})
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs(
                auxiliar_ruta_relativa=ruta, auxiliar_sha256=sha))

    def test_xml_exento_decimales_equivalentes_sin_modificar_original(self):
        detalle = '<cfdi:Traslado Base="800.0" Impuesto="002" TipoFactor="Exento"/>'
        global_ = '<cfdi:Impuestos><cfdi:Traslados><cfdi:Traslado Base="800.00" Impuesto="002" TipoFactor="Exento"/></cfdi:Traslados></cfdi:Impuestos>'
        original = self.cfdi.xml_raw.replace('<cfdi:Traslado Impuesto="002" TipoFactor="Exento"/>', detalle)
        original = original.replace('</cfdi:Conceptos>', '</cfdi:Conceptos>' + global_)
        self.cfdi.xml_raw = original
        self.cfdi.save(update_fields=["xml_raw"])
        pago = svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())
        self.cfdi.refresh_from_db()
        self.assertEqual(self.cfdi.xml_raw, original)
        self.assertEqual(pago.evidencia["snapshot"]["cfdi"]["xml_sha256"], hashlib.sha256(original.encode()).hexdigest())
        self.assertTrue(creditos_svc.revalidar_pago_credito_documentado(pago))
        self.cfdi.xml_raw = original.replace('Base="800.00"', 'Base="800.01"')
        self.cfdi.save(update_fields=["xml_raw"])
        self.assertFalse(creditos_svc.revalidar_pago_credito_documentado(pago))
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    def test_auxiliar_fonsma_no_acredita_empresa_distinta(self):
        self.propia.empresa_rfc = "OTR991231AB1"
        self.propia.save(update_fields=["empresa_rfc"])
        with self.assertRaises(svc.AlcanceNoSoportadoCapitalStm):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())

    def test_clabe_de_original_nativo_no_corresponde_a_propia(self):
        self.movimiento.extra_raw = {"referencia": REFERENCIA_EXTRA_RAW, "raw": {"cuenta_bancaria": "012000099988877766"}}
        self.movimiento.save(update_fields=["extra_raw"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_capital_stm_documentado(**self.base_kwargs())
