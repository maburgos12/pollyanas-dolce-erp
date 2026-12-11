from __future__ import annotations

import hashlib
import os
import tempfile
from datetime import datetime
from datetime import timezone as dt_timezone
from decimal import Decimal
from unittest import mock

from django.contrib.auth import get_user_model
from django.contrib.auth.models import Permission
from django.core.exceptions import PermissionDenied
from django.test import TestCase
from django.utils import timezone

from conciliacion.models import (
    ContraparteConciliacion,
    CuentaBancariaPropia,
    CuentaContableConciliacion,
    InstrumentoFinancieroConciliacion,
    PagoCreditoDocumentado,
)
from conciliacion.services import creditos_documentados as svc
from conciliacion.tests.test_importador import _minimal_text_pdf
from sat_client.models import CfdiDescargado
from syncfy_client.models import CuentaBancaria, MovimientoBancario

CONTRATO_COMPLETO = "TESTCTR0001234567"
SUFIJO = CONTRATO_COMPLETO[-10:]
EMPRESA_RFC = "ABC991231AB1"
BANCO_RFC = "BAN850101XY2"
CUENTA10 = "4106418902"
CAPITAL = Decimal("1002.56")
INTERESES = Decimal("200.00")
IVA = Decimal("32.00")
TOTAL_MOV = CAPITAL + INTERESES + IVA  # 1234.56
UUID_CFDI = "11111111-1111-1111-1111-111111111111"


def _clabe_con_checksum(clabe17: str) -> str:
    weights = ([3, 7, 1] * 6)[:17]
    total = sum(int(d) * w for d, w in zip(clabe17, weights))
    check = (10 - total % 10) % 10
    return clabe17 + str(check)


CLABE = _clabe_con_checksum("012" + "0001" + CUENTA10)


def _estado_cuenta_pdf_bytes(*, referencia_sufijo: str = SUFIJO, dia: str = "15", mes_abbr: str = "MAR") -> bytes:
    lines = [
        "Estado de Cuenta",
        "MAESTRA PYME BBVA",
        f"RFC: {EMPRESA_RFC}",
        f"No. de Cuenta: {CUENTA10}",
        f"No. Cuenta CLABE: {CLABE}",
        "Periodo DEL 01/03/2027 AL 31/03/2027",
        "Saldo de Liquidación Inicial 10,000.00",
        "Depósitos / Abonos (+) 0 0.00",
        f"Retiros / Cargos (-) 1 {TOTAL_MOV:,.2f}",
        f"Saldo Final (+) {Decimal('10000.00') - TOTAL_MOV:,.2f}",
        "Detalle de Movimientos Realizados",
        "OPER LIQ COD. DESCRIPCIÓN REFERENCIA CARGOS ABONOS OPERACIÓN LIQUIDACIÓN",
        f"{dia}/{mes_abbr} {dia}/{mes_abbr} P14 PAGO PRESTAMO BBVA {TOTAL_MOV:,.2f}",
        f"Ref. PRESTAMO {referencia_sufijo}",
    ]
    return _minimal_text_pdf(lines)


def _cfdi_xml(*, folio: str = CONTRATO_COMPLETO, subtotal: Decimal = INTERESES, iva: Decimal = IVA,
              total: Decimal | None = None, rfc_emisor: str = BANCO_RFC, rfc_receptor: str = EMPRESA_RFC,
              moneda: str = "MXN", fecha: str = "2027-03-20T10:00:00", clave_prod_serv: str = "84121500",
              descripcion_concepto: str = "INTERESES", uuid: str = UUID_CFDI,
              traslado_xml: str | None = None) -> str:
    if total is None:
        total = subtotal + iva
    if traslado_xml is None:
        if iva == 0:
            traslado_xml = '<cfdi:Traslado Impuesto="002" TipoFactor="Exento"/>'
        else:
            traslado_xml = (
                f'<cfdi:Traslado Base="{subtotal}" Impuesto="002" TipoFactor="Tasa" '
                f'TasaOCuota="0.160000" Importe="{iva}"/>'
            )
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<cfdi:Comprobante xmlns:cfdi="http://www.sat.gob.mx/cfd/4" Version="4.0" Fecha="{fecha}"
    Folio="{folio}" SubTotal="{subtotal}" Total="{total}" Descuento="0" Moneda="{moneda}"
    TipoDeComprobante="I" MetodoPago="PUE" FormaPago="03">
  <cfdi:Emisor Rfc="{rfc_emisor}" Nombre="BANCO TEST"/>
  <cfdi:Receptor Rfc="{rfc_receptor}" Nombre="EMPRESA TEST" UsoCFDI="G03"/>
  <cfdi:Conceptos>
    <cfdi:Concepto ClaveProdServ="{clave_prod_serv}" Cantidad="1" ClaveUnidad="E48"
        Descripcion="{descripcion_concepto}" ValorUnitario="{subtotal}" Importe="{subtotal}">
      <cfdi:Impuestos>
        <cfdi:Traslados>
          {traslado_xml}
        </cfdi:Traslados>
      </cfdi:Impuestos>
    </cfdi:Concepto>
  </cfdi:Conceptos>
  <cfdi:Complemento>
    <tfd:TimbreFiscalDigital xmlns:tfd="http://www.sat.gob.mx/TimbreFiscalDigital"
        UUID="{uuid}" FechaTimbrado="{fecha}"/>
  </cfdi:Complemento>
</cfdi:Comprobante>"""


class RegistrarPagoCreditoDocumentadoTests(TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmpdir.cleanup)
        # realpath: en macOS /var es symlink a /private/var; el lector seguro
        # rechaza symlinks en cualquier componente del camino absoluto.
        self.tmpdir_root = os.path.realpath(self.tmpdir.name)
        self.root_patcher = mock.patch.object(svc, "NAS_CONTABILIDAD_ROOT", self.tmpdir_root)
        self.root_patcher.start()
        self.addCleanup(self.root_patcher.stop)

        self.actor = get_user_model().objects.create_superuser(
            username="dg_credito", email="dg@example.com", password="x",
        )

        self.cuenta = CuentaBancaria.objects.create(
            banco=CuentaBancaria.BANCO_BBVA, nombre_display="BBVA Maestra Pyme",
            id_site_syncfy="site-bbva", numero_cuenta=CUENTA10, activa=True,
        )
        cuenta_contable_activo = CuentaContableConciliacion.objects.create(
            codigo="1105-01", nombre="Bancos BBVA", tipo=CuentaContableConciliacion.TIPO_ACTIVO,
            naturaleza=CuentaContableConciliacion.NATURALEZA_DEUDORA,
        )
        self.propia = CuentaBancariaPropia.objects.create(
            cuenta_bancaria=self.cuenta, alias="BBVA Maestra Pyme", empresa_rfc=EMPRESA_RFC,
            clabe=CLABE, ultimos_digitos=CUENTA10[-4:], cuenta_contable=cuenta_contable_activo,
            moneda="MXN", activa=True,
        )
        self.contraparte = ContraparteConciliacion.objects.create(
            tipo=ContraparteConciliacion.TIPO_BANCO, nombre="BBVA", rfc=BANCO_RFC, activa=True,
        )
        cuenta_contable_pasivo = CuentaContableConciliacion.objects.create(
            codigo="2105-01", nombre="Prestamo BBVA", tipo=CuentaContableConciliacion.TIPO_PASIVO,
            naturaleza=CuentaContableConciliacion.NATURALEZA_ACREEDORA,
        )
        self.instrumento = InstrumentoFinancieroConciliacion.objects.create(
            tipo=InstrumentoFinancieroConciliacion.TIPO_PRESTAMO_AMORTIZABLE,
            nombre="Prestamo BBVA sintetico", institucion="BBVA", numero_referencia=CONTRATO_COMPLETO,
            contraparte=self.contraparte, cuenta_bancaria_pago=self.propia,
            cuenta_contable_pasivo=cuenta_contable_pasivo, activo=True,
        )
        self.movimiento = MovimientoBancario.objects.create(
            id_transaction="sintetico:pago-credito-1", cuenta=self.cuenta,
            descripcion="P14 PAGO PRESTAMO BBVA", monto=TOTAL_MOV, tipo=MovimientoBancario.TIPO_CARGO,
            moneda="MXN", fecha_transaccion=timezone.make_aware(datetime(2027, 3, 15)),
            fecha_refresh=timezone.now(),
        )
        self.cfdi = CfdiDescargado.objects.create(
            uuid=UUID_CFDI, rfc_emisor=BANCO_RFC, nombre_emisor="BANCO TEST",
            rfc_receptor=EMPRESA_RFC, nombre_receptor="EMPRESA TEST", subtotal=INTERESES,
            total=INTERESES + IVA, moneda="MXN", tipo_comprobante="I",
            tipo_cfdi=CfdiDescargado.TIPO_RECIBIDO, fecha_emision=timezone.make_aware(datetime(2027, 3, 20, 10)),
            estatus="vigente", xml_raw=_cfdi_xml(),
        )

        self._estado_cuenta_rel = b"BBVA/estados/test_estado.pdf"
        self._calendario_rel = b"BBVA/calendarios/test_calendario.txt"
        self._escribir(self._estado_cuenta_rel, _estado_cuenta_pdf_bytes())
        self._escribir(self._calendario_rel, b"Calendario de pagos revisado - fila sintetica de prueba.")

    def _escribir(self, relativa: bytes, datos: bytes) -> str:
        absoluta = os.path.join(self.tmpdir_root, os.fsdecode(relativa))
        os.makedirs(os.path.dirname(absoluta), exist_ok=True)
        with open(absoluta, "wb") as fh:
            fh.write(datos)
        return hashlib.sha256(datos).hexdigest()

    def base_kwargs(self, **overrides):
        estado_cuenta_sha = hashlib.sha256(_estado_cuenta_pdf_bytes()).hexdigest()
        calendario_sha = hashlib.sha256(b"Calendario de pagos revisado - fila sintetica de prueba.").hexdigest()
        kwargs = dict(
            actor=self.actor,
            instrumento_id=self.instrumento.pk,
            movimiento_id=self.movimiento.pk,
            cfdi_intereses_id=self.cfdi.pk,
            capital=str(CAPITAL),
            intereses=str(INTERESES),
            iva_intereses=str(IVA),
            contrato_completo=CONTRATO_COMPLETO,
            estado_cuenta_ruta_relativa=self._estado_cuenta_rel,
            estado_cuenta_sha256=estado_cuenta_sha,
            estado_cuenta_pagina=1,
            estado_cuenta_fila=13,
            calendario_ruta_relativa=self._calendario_rel,
            calendario_sha256=calendario_sha,
            calendario_pagina=1,
            calendario_fila=1,
            calendario_desglose={
                "fecha": "2027-03-15", "capital": str(CAPITAL), "intereses": str(INTERESES),
                "iva": str(IVA), "total": str(TOTAL_MOV),
            },
        )
        kwargs.update(overrides)
        return kwargs

    # -- camino valido / idempotencia -------------------------------------

    def test_registro_valido_y_idempotente(self):
        pago = svc.registrar_pago_credito_documentado(**self.base_kwargs())
        self.assertEqual(pago.capital, CAPITAL)
        self.assertEqual(pago.intereses, INTERESES)
        self.assertEqual(pago.iva_intereses, IVA)
        self.assertEqual(PagoCreditoDocumentado.objects.count(), 1)

        pago_repetido = svc.registrar_pago_credito_documentado(**self.base_kwargs())
        self.assertEqual(pago.pk, pago_repetido.pk)
        self.assertEqual(PagoCreditoDocumentado.objects.count(), 1)

    def test_conflicto_mismo_movimiento_otro_desglose(self):
        svc.registrar_pago_credito_documentado(**self.base_kwargs())
        otros = self.base_kwargs(capital=str(CAPITAL - Decimal("1.00")))
        otros["calendario_desglose"] = {
            **otros["calendario_desglose"], "capital": str(CAPITAL - Decimal("1.00")),
            "total": str(TOTAL_MOV - Decimal("1.00")),
        }
        # El monto del movimiento ya no coincide con el nuevo desglose, pero lo
        # relevante aqui es que el conflicto de huella se detecta aun cuando el
        # movimiento fisico es el mismo.
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**otros)

    def test_duplicado_por_destino_mismo_cfdi_otro_movimiento(self):
        svc.registrar_pago_credito_documentado(**self.base_kwargs())
        otro_movimiento = MovimientoBancario.objects.create(
            id_transaction="sintetico:pago-credito-2", cuenta=self.cuenta,
            descripcion="P14 PAGO PRESTAMO BBVA 2", monto=TOTAL_MOV, tipo=MovimientoBancario.TIPO_CARGO,
            moneda="MXN", fecha_transaccion=timezone.make_aware(datetime(2027, 3, 15)),
            fecha_refresh=timezone.now(),
        )
        with self.assertRaises(svc.ConflictoPagoCreditoDocumentado):
            svc.registrar_pago_credito_documentado(**self.base_kwargs(movimiento_id=otro_movimiento.pk))

    # -- permisos -----------------------------------------------------------

    def test_actor_sin_permiso_add_falla(self):
        actor = get_user_model().objects.create_user(username="sin_permiso", password="x", is_active=True)
        with self.assertRaises(PermissionDenied):
            svc.registrar_pago_credito_documentado(**self.base_kwargs(actor=actor))

    def test_actor_sin_vista_modulo_reportes_falla(self):
        actor = get_user_model().objects.create_user(username="sin_modulo", password="x", is_active=True)
        permiso = Permission.objects.get(
            content_type__app_label="conciliacion", codename="add_pagocreditodocumentado"
        )
        actor.user_permissions.add(permiso)
        with self.assertRaises(PermissionDenied):
            svc.registrar_pago_credito_documentado(**self.base_kwargs(actor=actor))

    # -- entradas invalidas: tipos/escalares --------------------------------

    def test_instrumento_id_bool_es_invalido(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs(instrumento_id=True))

    def test_capital_float_es_invalido(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs(capital=float(CAPITAL)))

    def test_capital_con_notacion_cientifica_es_invalido(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs(capital="1E3"))

    def test_capital_cero_es_invalido(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs(capital="0.00"))

    def test_contrato_con_caracteres_no_permitidos_es_invalido(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs(contrato_completo="abc-123"))

    def test_desglose_con_llave_extra_es_invalido(self):
        kwargs = self.base_kwargs()
        kwargs["calendario_desglose"] = {**kwargs["calendario_desglose"], "extra": "1"}
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**kwargs)

    def test_desglose_no_coincide_con_capital_declarado(self):
        kwargs = self.base_kwargs()
        kwargs["calendario_desglose"] = {**kwargs["calendario_desglose"], "capital": "1.00"}
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**kwargs)

    def test_desglose_total_no_concilia(self):
        kwargs = self.base_kwargs()
        kwargs["calendario_desglose"] = {**kwargs["calendario_desglose"], "total": "1.00"}
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**kwargs)

    def test_desglose_fecha_no_coincide_con_movimiento(self):
        kwargs = self.base_kwargs()
        kwargs["calendario_desglose"] = {**kwargs["calendario_desglose"], "fecha": "2027-03-16"}
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**kwargs)

    # -- cuenta / banco -------------------------------------------------------

    def test_cuenta_no_bbva_falla_cerrado(self):
        self.cuenta.banco = CuentaBancaria.BANCO_BANBAJIO
        self.cuenta.save(update_fields=["banco"])
        with self.assertRaises(svc.AlcanceNoSoportado):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())

    def test_movimiento_moneda_no_mxn_falla(self):
        self.movimiento.moneda = "USD"
        self.movimiento.save(update_fields=["moneda"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())

    def test_movimiento_tipo_abono_falla(self):
        self.movimiento.tipo = MovimientoBancario.TIPO_ABONO
        self.movimiento.save(update_fields=["tipo"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())

    # -- CFDI: rfc / vigencia / mes / IVA / moneda --------------------------

    def test_cfdi_rfc_receptor_no_coincide(self):
        self.cfdi.rfc_receptor = "XYZ991231XY1"
        self.cfdi.save(update_fields=["rfc_receptor"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())

    def test_cfdi_cancelado_falla(self):
        self.cfdi.estatus = "cancelado"
        self.cfdi.save(update_fields=["estatus"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())

    def test_cfdi_moneda_no_mxn_falla(self):
        self.cfdi.moneda = "USD"
        self.cfdi.save(update_fields=["moneda"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())

    def test_cfdi_mes_distinto_al_pago_falla(self):
        self.cfdi.fecha_emision = timezone.make_aware(datetime(2027, 4, 1, 10))
        self.cfdi.save(update_fields=["fecha_emision"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())

    def test_cfdi_iva_inconsistente_falla(self):
        self.cfdi.total = INTERESES + IVA + Decimal("1.00")
        self.cfdi.save(update_fields=["total"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())

    def test_contrato_no_coincide_con_folio_cfdi(self):
        self.cfdi.xml_raw = _cfdi_xml(folio="OTROCONTRATO0000001")
        self.cfdi.save(update_fields=["xml_raw"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())

    # -- documentos originales: SHA / ruta / symlink ------------------------

    def test_sha256_original_alterado_falla(self):
        kwargs = self.base_kwargs(estado_cuenta_sha256="0" * 64)
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**kwargs)

    def test_documento_alterado_en_disco_detecta_sha_distinto(self):
        absoluta = os.path.join(self.tmpdir_root, os.fsdecode(self._estado_cuenta_rel))
        with open(absoluta, "wb") as fh:
            fh.write(b"contenido alterado despues de calcular el SHA original")
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())

    def test_ruta_relativa_con_navegacion_rechazada(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(
                **self.base_kwargs(estado_cuenta_ruta_relativa=b"../fuera/archivo.pdf")
            )

    def test_ruta_relativa_absoluta_rechazada(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(
                **self.base_kwargs(estado_cuenta_ruta_relativa=b"/etc/passwd")
            )

    def test_ruta_relativa_con_nul_rechazada(self):
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(
                **self.base_kwargs(estado_cuenta_ruta_relativa=b"BBVA/estados/malo\x00.pdf")
            )

    def test_ruta_relativa_symlink_rechazada(self):
        objetivo = os.path.join(self.tmpdir_root, "fuera_de_raiz.pdf")
        with open(objetivo, "wb") as fh:
            fh.write(_estado_cuenta_pdf_bytes())
        enlace_rel = b"BBVA/estados/enlace.pdf"
        enlace_abs = os.path.join(self.tmpdir_root, os.fsdecode(enlace_rel))
        os.makedirs(os.path.dirname(enlace_abs), exist_ok=True)
        os.symlink(objetivo, enlace_abs)
        sha = hashlib.sha256(_estado_cuenta_pdf_bytes()).hexdigest()
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(
                **self.base_kwargs(estado_cuenta_ruta_relativa=enlace_rel, estado_cuenta_sha256=sha)
            )

    # -- referencia bancaria contra sufijo del contrato ----------------------

    def test_referencia_bancaria_sin_sufijo_de_contrato_falla(self):
        datos = _estado_cuenta_pdf_bytes(referencia_sufijo="0000000000")
        sha = self._escribir(self._estado_cuenta_rel, datos)
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs(estado_cuenta_sha256=sha))

    # -- contrato vs instrumento / contraparte BBVA / moneda propia ----------

    def test_contrato_no_coincide_numero_referencia_instrumento(self):
        self.instrumento.numero_referencia = "OTRONUMERO0000001"
        self.instrumento.save(update_fields=["numero_referencia"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())

    def test_contraparte_sin_marcador_bbva_falla(self):
        self.contraparte.nombre = "Banco Cualquiera"
        self.contraparte.save(update_fields=["nombre"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())

    def test_propia_moneda_no_mxn_falla(self):
        self.propia.moneda = "USD"
        self.propia.save(update_fields=["moneda"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())

    # -- XML del CFDI de intereses: conceptos exclusivos / IVA coherente -----

    def test_cfdi_concepto_no_es_interes_falla(self):
        self.cfdi.xml_raw = _cfdi_xml(clave_prod_serv="80141600")  # comisiones, no intereses
        self.cfdi.save(update_fields=["xml_raw"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())

    def test_cfdi_concepto_cantidad_valor_no_concilia_falla(self):
        xml = _cfdi_xml().replace(
            f'ValorUnitario="{INTERESES}" Importe="{INTERESES}"',
            f'ValorUnitario="{INTERESES}" Importe="{INTERESES + Decimal("1.00")}"',
        )
        self.cfdi.xml_raw = xml
        self.cfdi.save(update_fields=["xml_raw"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())

    def test_cfdi_traslado_iva_exento_con_importe_falla(self):
        # IVA declarado en 0 pero el XML trae un traslado exento con importe.
        self.cfdi.xml_raw = _cfdi_xml(
            subtotal=INTERESES, iva=Decimal("0.00"), total=INTERESES,
            traslado_xml='<cfdi:Traslado Impuesto="002" TipoFactor="Exento" Importe="0.00"/>',
        )
        self.cfdi.subtotal = INTERESES
        self.cfdi.total = INTERESES
        self.cfdi.save(update_fields=["xml_raw", "subtotal", "total"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(
                **self.base_kwargs(
                    intereses=str(INTERESES), iva_intereses="0.00",
                    capital=str(TOTAL_MOV - INTERESES),
                    calendario_desglose={
                        "fecha": "2027-03-15", "capital": str(TOTAL_MOV - INTERESES),
                        "intereses": str(INTERESES), "iva": "0.00", "total": str(TOTAL_MOV),
                    },
                )
            )

    def test_cfdi_traslado_iva_tasa_importe_no_coincide_falla(self):
        xml = _cfdi_xml().replace(f'Importe="{IVA}"', f'Importe="{IVA + Decimal("1.00")}"')
        self.cfdi.xml_raw = xml
        self.cfdi.save(update_fields=["xml_raw"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())

    def test_cfdi_rfc_emisor_xml_diverge_de_columna_falla(self):
        # El XML trae un RFC emisor distinto al guardado en la columna del CFDI.
        self.cfdi.xml_raw = _cfdi_xml(rfc_emisor="OTR850101XY2")
        self.cfdi.save(update_fields=["xml_raw"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())

    def test_cfdi_sin_conceptos_falla(self):
        xml = _cfdi_xml()
        inicio = xml.index("<cfdi:Conceptos>")
        fin = xml.index("</cfdi:Conceptos>") + len("</cfdi:Conceptos>")
        self.cfdi.xml_raw = xml[:inicio] + xml[fin:]
        self.cfdi.save(update_fields=["xml_raw"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())

    # -- duplicado de la misma fila de calendario entre pagos distintos ------

    def test_duplicado_misma_fila_calendario_entre_instrumentos_distintos(self):
        svc.registrar_pago_credito_documentado(**self.base_kwargs())

        # Segundo instrumento/movimiento/CFDI totalmente independientes, pero
        # declarando la MISMA fila de calendario (sha/pagina/fila): aunque no
        # comparten movimiento ni CFDI, es la misma captura documental y no
        # puede respaldar dos pagos.
        contraparte2 = ContraparteConciliacion.objects.create(
            tipo=ContraparteConciliacion.TIPO_BANCO, nombre="BBVA", rfc=BANCO_RFC, activa=True,
        )
        instrumento2 = InstrumentoFinancieroConciliacion.objects.create(
            tipo=InstrumentoFinancieroConciliacion.TIPO_PRESTAMO_AMORTIZABLE,
            nombre="Otro prestamo BBVA", institucion="BBVA", numero_referencia="OTROCTR0009999999",
            contraparte=contraparte2, cuenta_bancaria_pago=self.propia,
            cuenta_contable_pasivo=self.instrumento.cuenta_contable_pasivo, activo=True,
        )
        movimiento2 = MovimientoBancario.objects.create(
            id_transaction="sintetico:pago-credito-otro-instrumento", cuenta=self.cuenta,
            descripcion="P14 PAGO PRESTAMO BBVA OTRO", monto=TOTAL_MOV, tipo=MovimientoBancario.TIPO_CARGO,
            moneda="MXN", fecha_transaccion=timezone.make_aware(datetime(2027, 3, 15)),
            fecha_refresh=timezone.now(),
        )
        cfdi2 = CfdiDescargado.objects.create(
            uuid="22222222-2222-2222-2222-222222222222", rfc_emisor=BANCO_RFC, nombre_emisor="BANCO TEST",
            rfc_receptor=EMPRESA_RFC, nombre_receptor="EMPRESA TEST", subtotal=INTERESES,
            total=INTERESES + IVA, moneda="MXN", tipo_comprobante="I",
            tipo_cfdi=CfdiDescargado.TIPO_RECIBIDO, fecha_emision=timezone.make_aware(datetime(2027, 3, 20, 10)),
            estatus="vigente",
            xml_raw=_cfdi_xml(folio="OTROCTR0009999999", uuid="22222222-2222-2222-2222-222222222222"),
        )
        estado2_rel = b"BBVA/estados/test_estado_otro.pdf"
        estado2_sha = self._escribir(
            estado2_rel,
            _estado_cuenta_pdf_bytes(referencia_sufijo="OTROCTR0009999999"[-10:]),
        )
        with self.assertRaises(svc.ConflictoPagoCreditoDocumentado):
            svc.registrar_pago_credito_documentado(**self.base_kwargs(
                instrumento_id=instrumento2.pk, movimiento_id=movimiento2.pk, cfdi_intereses_id=cfdi2.pk,
                contrato_completo="OTROCTR0009999999",
                estado_cuenta_ruta_relativa=estado2_rel, estado_cuenta_sha256=estado2_sha,
            ))

    # -- idempotencia revalida fuentes antes de retornar ---------------------

    def test_idempotencia_falla_si_instrumento_se_desactiva_antes_de_repetir(self):
        pago = svc.registrar_pago_credito_documentado(**self.base_kwargs())
        self.instrumento.activo = False
        self.instrumento.save(update_fields=["activo"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())
        self.assertEqual(PagoCreditoDocumentado.objects.filter(pk=pago.pk).count(), 1)

    # -- fecha local America/Mazatlan vs UTC ---------------------------------

    def test_mes_local_mazatlan_coincide_pese_a_frontera_utc(self):
        # CFDI emitido 2027-04-01T02:00 UTC == 2027-03-31T19:00 Mazatlan (UTC-7).
        # El pago es 2027-03-31T23:00 UTC == 2027-03-31T16:00 Mazatlan.
        # En UTC el CFDI cae en ABRIL y el pago en MARZO (meses UTC
        # distintos); en hora local de Mazatlan ambos son MARZO. Una
        # comparacion naive en UTC rechazaria este caso correcto.
        self.movimiento.fecha_transaccion = datetime(2027, 3, 31, 23, 0, tzinfo=dt_timezone.utc)
        self.movimiento.save(update_fields=["fecha_transaccion"])
        self.cfdi.fecha_emision = datetime(2027, 4, 1, 2, 0, tzinfo=dt_timezone.utc)
        self.cfdi.xml_raw = _cfdi_xml(fecha="2027-03-31T19:00:00")
        self.cfdi.save(update_fields=["fecha_emision", "xml_raw"])
        datos = _estado_cuenta_pdf_bytes(dia="31", mes_abbr="MAR")
        sha = self._escribir(self._estado_cuenta_rel, datos)
        kwargs = self.base_kwargs(estado_cuenta_sha256=sha)
        kwargs["calendario_desglose"] = {**kwargs["calendario_desglose"], "fecha": "2027-03-31"}
        pago = svc.registrar_pago_credito_documentado(**kwargs)
        self.assertEqual(pago.capital, CAPITAL)

    def test_cfdi_dia31_vs_pago_dia2_siguiente_mes_sigue_fallando(self):
        # Caso de frontera opuesto: dia 31 de un mes contra dia 2 del
        # siguiente son, legitimamente, meses locales distintos; la
        # correccion a hora local NO debe relajar este caso.
        self.movimiento.fecha_transaccion = timezone.make_aware(datetime(2027, 4, 2, 10, 0))
        self.movimiento.save(update_fields=["fecha_transaccion"])
        datos = _estado_cuenta_pdf_bytes(dia="02", mes_abbr="ABR")
        sha = self._escribir(self._estado_cuenta_rel, datos)
        kwargs = self.base_kwargs(estado_cuenta_sha256=sha)
        kwargs["calendario_desglose"] = {**kwargs["calendario_desglose"], "fecha": "2027-04-02"}
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**kwargs)

    def test_clave_bancaria_con_descripcion_comision_no_es_interes(self):
        self.cfdi.xml_raw = _cfdi_xml(descripcion_concepto="COMISION BANCARIA")
        self.cfdi.save(update_fields=["xml_raw"])
        with self.assertRaises(svc.CreditoDocumentadoError):
            svc.registrar_pago_credito_documentado(**self.base_kwargs())

    def test_impuestos_detalle_y_resumen_no_duplican_iva(self):
        from lxml import etree
        ns = "{http://www.sat.gob.mx/cfd/4}"
        root = etree.fromstring(_cfdi_xml().encode())
        impuestos = etree.SubElement(root, ns + "Impuestos")
        traslados = etree.SubElement(impuestos, ns + "Traslados")
        traslado = root.find(ns + "Conceptos/" + ns + "Concepto/" + ns + "Impuestos/" + ns + "Traslados/" + ns + "Traslado")
        etree.SubElement(traslados, ns + "Traslado", **dict(traslado.attrib))
        self.cfdi.xml_raw = etree.tostring(root, encoding="unicode")
        self.cfdi.save(update_fields=["xml_raw"])
        pago = svc.registrar_pago_credito_documentado(**self.base_kwargs())
        self.assertEqual(pago.capital, CAPITAL)
