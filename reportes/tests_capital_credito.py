from __future__ import annotations

import hashlib
import os
import tempfile
from datetime import date, datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest import mock

from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError
from django.test import TestCase
from django.utils import timezone

from conciliacion.models import (
    ContraparteConciliacion,
    CuentaBancariaPropia,
    CuentaContableConciliacion,
    InstrumentoFinancieroConciliacion,
)
from conciliacion.services import creditos_documentados as creditos_svc
from conciliacion.tests.test_creditos_documentados import (
    BANCO_RFC,
    CAPITAL,
    CLABE,
    CONTRATO_COMPLETO,
    CUENTA10,
    EMPRESA_RFC,
    INTERESES,
    IVA,
    TOTAL_MOV,
    UUID_CFDI,
    _cfdi_xml,
    _estado_cuenta_pdf_bytes,
)
from reportes.services_fuentes_nativas import (
    LECTOR_CAPITAL_CREDITO_DOCUMENTADO,
    CoberturaIncompletaFuente,
    ContratoInvalido,
    leer_corte_contrato,
    validar_contrato_fuente_erp,
)
from reportes.services_presupuesto_nativo import _validar_particion_contratos
from sat_client.models import CfdiDescargado
from syncfy_client.models import CuentaBancaria, MovimientoBancario


class CapitalCreditoDocumentadoLectorTests(TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmpdir.cleanup)
        self.tmpdir_root = os.path.realpath(self.tmpdir.name)
        self.root_patcher = mock.patch.object(creditos_svc, "NAS_CONTABILIDAD_ROOT", self.tmpdir_root)
        self.root_patcher.start()
        self.addCleanup(self.root_patcher.stop)

        self.actor = get_user_model().objects.create_superuser(
            username="dg_capital", email="dg_capital@example.com", password="x",
        )
        self.cuenta = CuentaBancaria.objects.create(
            banco=CuentaBancaria.BANCO_BBVA, nombre_display="BBVA Maestra Pyme",
            id_site_syncfy="site-capital", numero_cuenta=CUENTA10, activa=True,
        )
        cuenta_contable_activo = CuentaContableConciliacion.objects.create(
            codigo="1105-02", nombre="Bancos BBVA capital", tipo=CuentaContableConciliacion.TIPO_ACTIVO,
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
            codigo="2105-02", nombre="Prestamo BBVA capital", tipo=CuentaContableConciliacion.TIPO_PASIVO,
            naturaleza=CuentaContableConciliacion.NATURALEZA_ACREEDORA,
        )
        self.instrumento = InstrumentoFinancieroConciliacion.objects.create(
            tipo=InstrumentoFinancieroConciliacion.TIPO_PRESTAMO_AMORTIZABLE,
            nombre="Prestamo BBVA sintetico (lector)", institucion="BBVA", numero_referencia=CONTRATO_COMPLETO,
            contraparte=self.contraparte, cuenta_bancaria_pago=self.propia,
            cuenta_contable_pasivo=cuenta_contable_pasivo, activo=True,
        )
        self.movimiento = MovimientoBancario.objects.create(
            id_transaction="sintetico:lector-capital-1", cuenta=self.cuenta,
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
        estado_datos = _estado_cuenta_pdf_bytes()
        calendario_datos = b"Calendario de pagos revisado - fila sintetica de prueba."
        self._estado_cuenta_sha = self._escribir(self._estado_cuenta_rel, estado_datos)
        self._calendario_sha = self._escribir(self._calendario_rel, calendario_datos)

        self.pago = creditos_svc.registrar_pago_credito_documentado(
            actor=self.actor,
            instrumento_id=self.instrumento.pk,
            movimiento_id=self.movimiento.pk,
            cfdi_intereses_id=self.cfdi.pk,
            capital=str(CAPITAL),
            intereses=str(INTERESES),
            iva_intereses=str(IVA),
            contrato_completo=CONTRATO_COMPLETO,
            estado_cuenta_ruta_relativa=self._estado_cuenta_rel,
            estado_cuenta_sha256=self._estado_cuenta_sha,
            estado_cuenta_pagina=1,
            estado_cuenta_fila=13,
            calendario_ruta_relativa=self._calendario_rel,
            calendario_sha256=self._calendario_sha,
            calendario_pagina=1,
            calendario_fila=1,
            calendario_desglose={
                "fecha": "2027-03-15", "capital": str(CAPITAL), "intereses": str(INTERESES),
                "iva": str(IVA), "total": str(TOTAL_MOV),
            },
        )

        self.contrato = {
            "contrato": "fuente-erp-v1",
            "lector": LECTOR_CAPITAL_CREDITO_DOCUMENTADO,
            "filtros": {"instrumento_id": self.instrumento.pk, "rfc_empresa": EMPRESA_RFC},
            "evidencia": "Capital documentado del prestamo BBVA sintetico de prueba.",
            "aprobado_por": self.actor.pk,
        }

    def _escribir(self, relativa: bytes, datos: bytes) -> str:
        absoluta = os.path.join(self.tmpdir_root, os.fsdecode(relativa))
        os.makedirs(os.path.dirname(absoluta), exist_ok=True)
        with open(absoluta, "wb") as fh:
            fh.write(datos)
        return hashlib.sha256(datos).hexdigest()

    def _linea(self, periodo: date) -> SimpleNamespace:
        return SimpleNamespace(periodo=periodo, rubro=SimpleNamespace(metadata={"presupuesto_nativo": {"naturaleza": "CAPITAL"}}))

    # -- lectura correcta -----------------------------------------------------

    def test_lector_suma_solo_capital_del_mes(self):
        total, referencias = leer_corte_contrato(self._linea(date(2027, 3, 1)), self.contrato)
        self.assertEqual(total, CAPITAL)
        self.assertNotEqual(total, CAPITAL + INTERESES)
        self.assertIn(self.pago.pk, referencias["pagos_credito_documentados"])
        self.assertIn("origen_sha256", referencias)

    def test_lector_no_cambia_estado_del_movimiento_ni_del_cfdi(self):
        leer_corte_contrato(self._linea(date(2027, 3, 1)), self.contrato)
        self.movimiento.refresh_from_db()
        self.cfdi.refresh_from_db()
        self.assertFalse(self.movimiento.conciliado)
        self.assertFalse(self.cfdi.conciliado)

    # -- cobertura incompleta: nunca cero, nunca calendario futuro -----------

    def test_mes_sin_pago_documentado_no_es_cero(self):
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self._linea(date(2027, 4, 1)), self.contrato)

    def test_mes_futuro_sin_pago_no_se_proyecta_como_pagado(self):
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self._linea(date(2030, 1, 1)), self.contrato)

    def test_revalidacion_detecta_evidencia_alterada(self):
        self.pago.evidencia = {
            **self.pago.evidencia,
            "estado_cuenta": {**self.pago.evidencia["estado_cuenta"], "sha256": "0" * 64},
        }
        self.pago.save(update_fields=["evidencia"])
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self._linea(date(2027, 3, 1)), self.contrato)

    def test_revalidacion_detecta_instrumento_inactivo(self):
        self.instrumento.activo = False
        self.instrumento.save(update_fields=["activo"])
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self._linea(date(2027, 3, 1)), self.contrato)

    def test_revalidacion_detecta_cfdi_cancelado_despues_del_registro(self):
        self.cfdi.estatus = "cancelado"
        self.cfdi.save(update_fields=["estatus"])
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self._linea(date(2027, 3, 1)), self.contrato)

    def test_revalidacion_detecta_rfc_empresa_distinto(self):
        self.propia.empresa_rfc = "ZZZ991231ZZ1"
        self.propia.save(update_fields=["empresa_rfc"])
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self._linea(date(2027, 3, 1)), self.contrato)

    # -- deriva: el movimiento o el CFDI cambian sin tocar los importes ------

    def test_revalidacion_detecta_movimiento_que_cambia_de_cargo_a_abono(self):
        self.movimiento.tipo = MovimientoBancario.TIPO_ABONO
        self.movimiento.save(update_fields=["tipo"])
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self._linea(date(2027, 3, 1)), self.contrato)

    def test_revalidacion_detecta_cambio_de_descripcion_del_movimiento(self):
        self.movimiento.descripcion = "OTRA DESCRIPCION DISTINTA A LA REGISTRADA"
        self.movimiento.save(update_fields=["descripcion"])
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self._linea(date(2027, 3, 1)), self.contrato)

    def test_revalidacion_detecta_cambio_de_cuenta_del_movimiento(self):
        # ``banco`` es unico por fila: no puede haber dos cuentas BBVA, asi
        # que el cambio de identidad de cuenta mas representable es moverlo
        # a otra cuenta propia (otro banco), que de inmediato deja de ser
        # BBVA y de pertenecer al instrumento.
        otra_cuenta = CuentaBancaria.objects.create(
            banco=CuentaBancaria.BANCO_BANBAJIO, nombre_display="Otra cuenta BanBajio",
            id_site_syncfy="site-otra", numero_cuenta="9999999999", activa=True,
        )
        self.movimiento.cuenta = otra_cuenta
        self.movimiento.save(update_fields=["cuenta"])
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self._linea(date(2027, 3, 1)), self.contrato)

    def test_revalidacion_detecta_cambio_de_rfc_emisor_del_cfdi(self):
        self.cfdi.rfc_emisor = "ZZZ850101XY2"
        self.cfdi.save(update_fields=["rfc_emisor"])
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self._linea(date(2027, 3, 1)), self.contrato)

    def test_revalidacion_detecta_cambio_de_folio_en_el_xml_del_cfdi(self):
        self.cfdi.xml_raw = _cfdi_xml(folio="OTROFOLIO000000001")
        self.cfdi.save(update_fields=["xml_raw"])
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self._linea(date(2027, 3, 1)), self.contrato)

    def test_revalidacion_detecta_cambio_de_moneda_del_cfdi(self):
        self.cfdi.moneda = "USD"
        self.cfdi.save(update_fields=["moneda"])
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self._linea(date(2027, 3, 1)), self.contrato)

    # -- un candidato invalido del mes nunca suma un subconjunto parcial -----

    def test_dos_pagos_mismo_mes_uno_con_deriva_no_suma_parcial(self):
        # El segundo pago documentado se registra sobre el MISMO instrumento
        # que el contrato lee (otro movimiento/CFDI del mismo mes), para que
        # ambos cuenten en el corte antes de introducir la deriva.
        otro_movimiento = MovimientoBancario.objects.create(
            id_transaction="sintetico:lector-capital-2", cuenta=self.cuenta,
            descripcion="P14 PAGO PRESTAMO BBVA 2", monto=TOTAL_MOV, tipo=MovimientoBancario.TIPO_CARGO,
            moneda="MXN", fecha_transaccion=timezone.make_aware(datetime(2027, 3, 16)),
            fecha_refresh=timezone.now(),
        )
        otro_cfdi = CfdiDescargado.objects.create(
            uuid="33333333-3333-3333-3333-333333333333", rfc_emisor=BANCO_RFC, nombre_emisor="BANCO TEST",
            rfc_receptor=EMPRESA_RFC, nombre_receptor="EMPRESA TEST", subtotal=INTERESES,
            total=INTERESES + IVA, moneda="MXN", tipo_comprobante="I",
            tipo_cfdi=CfdiDescargado.TIPO_RECIBIDO, fecha_emision=timezone.make_aware(datetime(2027, 3, 21, 10)),
            estatus="vigente",
            xml_raw=_cfdi_xml(uuid="33333333-3333-3333-3333-333333333333"),
        )
        estado2_rel = b"BBVA/estados/test_estado_segundo.pdf"
        estado2_sha = self._escribir(estado2_rel, _estado_cuenta_pdf_bytes(dia="16"))
        calendario2_rel = b"BBVA/calendarios/test_calendario_segundo.txt"
        calendario2_sha = self._escribir(calendario2_rel, b"Calendario revisado - segunda fila sintetica.")

        pago2 = creditos_svc.registrar_pago_credito_documentado(
            actor=self.actor,
            instrumento_id=self.instrumento.pk,
            movimiento_id=otro_movimiento.pk,
            cfdi_intereses_id=otro_cfdi.pk,
            capital=str(CAPITAL), intereses=str(INTERESES), iva_intereses=str(IVA),
            contrato_completo=CONTRATO_COMPLETO,
            estado_cuenta_ruta_relativa=estado2_rel, estado_cuenta_sha256=estado2_sha,
            estado_cuenta_pagina=1, estado_cuenta_fila=1,
            calendario_ruta_relativa=calendario2_rel, calendario_sha256=calendario2_sha,
            calendario_pagina=1, calendario_fila=2,
            calendario_desglose={
                "fecha": "2027-03-16", "capital": str(CAPITAL), "intereses": str(INTERESES),
                "iva": str(IVA), "total": str(TOTAL_MOV),
            },
        )
        # Ambos pagos (self.pago y pago2) son del mismo instrumento y mes.
        total_antes, _ = leer_corte_contrato(self._linea(date(2027, 3, 1)), self.contrato)
        self.assertEqual(total_antes, CAPITAL + CAPITAL)

        # Mover un pago a otro mes no debe ocultarlo del mes documentado.
        fecha_original = otro_movimiento.fecha_transaccion
        otro_movimiento.fecha_transaccion = timezone.make_aware(datetime(2027, 4, 16))
        otro_movimiento.save(update_fields=["fecha_transaccion"])
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self._linea(date(2027, 3, 1)), self.contrato)
        otro_movimiento.fecha_transaccion = fecha_original
        otro_movimiento.save(update_fields=["fecha_transaccion"])

        # El segundo pago sufre deriva (su CFDI se cancela); el mes completo
        # debe fallar, nunca sumar solo el primero.
        otro_cfdi.estatus = "cancelado"
        otro_cfdi.save(update_fields=["estatus"])
        self.assertEqual(pago2.capital, CAPITAL)
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self._linea(date(2027, 3, 1)), self.contrato)

    # -- proteccion de la naturaleza CAPITAL del destino ---------------------

    def test_naturaleza_destino_distinta_de_capital_falla(self):
        linea_con_rubro = SimpleNamespace(
            periodo=date(2027, 3, 1),
            rubro=SimpleNamespace(metadata={"naturaleza_financiera": "OPERACION"}),
        )
        with self.assertRaises(ContratoInvalido):
            leer_corte_contrato(linea_con_rubro, self.contrato)

    def test_naturaleza_destino_capital_no_falla(self):
        linea_con_rubro = SimpleNamespace(
            periodo=date(2027, 3, 1),
            rubro=SimpleNamespace(metadata={"naturaleza_financiera": "CAPITAL"}),
        )
        total, _ = leer_corte_contrato(linea_con_rubro, self.contrato)
        self.assertEqual(total, CAPITAL)

    # -- filtros cerrados del contrato ---------------------------------------

    def test_filtros_instrumento_id_bool_invalido(self):
        contrato = {**self.contrato, "filtros": {"instrumento_id": True, "rfc_empresa": EMPRESA_RFC}}
        with self.assertRaises(ContratoInvalido):
            validar_contrato_fuente_erp(contrato)

    def test_filtros_rfc_malformado_invalido(self):
        contrato = {**self.contrato, "filtros": {"instrumento_id": self.instrumento.pk, "rfc_empresa": "no-rfc"}}
        with self.assertRaises(ContratoInvalido):
            validar_contrato_fuente_erp(contrato)

    def test_filtros_con_llave_extra_invalido(self):
        contrato = {**self.contrato, "filtros": {
            "instrumento_id": self.instrumento.pk, "rfc_empresa": EMPRESA_RFC, "extra": 1,
        }}
        with self.assertRaises(ContratoInvalido):
            validar_contrato_fuente_erp(contrato)

    # -- doble conteo entre dos partidas del mismo instrumento ---------------

    def test_dos_destinos_canonicos_mismo_instrumento_no_duplican(self):
        contratos = {
            1: self.contrato,
            2: {**self.contrato, "filtros": {"instrumento_id": self.instrumento.pk, "rfc_empresa": EMPRESA_RFC}},
        }
        with self.assertRaises(ValidationError):
            _validar_particion_contratos(contratos)

    def test_dos_instrumentos_distintos_no_duplican(self):
        otro_instrumento = InstrumentoFinancieroConciliacion.objects.create(
            tipo=InstrumentoFinancieroConciliacion.TIPO_PRESTAMO_AMORTIZABLE,
            nombre="Otro prestamo", institucion="BBVA", numero_referencia="OTRO0000001",
            contraparte=self.contraparte, cuenta_bancaria_pago=self.propia,
            cuenta_contable_pasivo=self.instrumento.cuenta_contable_pasivo, activo=True,
        )
        contratos = {
            1: self.contrato,
            2: {**self.contrato, "filtros": {"instrumento_id": otro_instrumento.pk, "rfc_empresa": EMPRESA_RFC}},
        }
        _validar_particion_contratos(contratos)

    def test_cambiar_rfc_no_permite_repetir_instrumento(self):
        with self.assertRaises(ValidationError):
            _validar_particion_contratos({
                1: self.contrato,
                2: {**self.contrato, "filtros": {"instrumento_id": self.instrumento.pk,
                                                 "rfc_empresa": "ZZZ991231ZZ1"}},
            })

    def test_calendario_fila_alterada_no_revalida(self):
        self.pago.evidencia["calendario"]["fila"] += 1
        self.pago.save(update_fields=["evidencia"])
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self._linea(date(2027, 3, 1)), self.contrato)

    def test_huella_alterada_no_revalida(self):
        self.pago.huella = "0" * 64
        self.pago.save(update_fields=["huella"])
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self._linea(date(2027, 3, 1)), self.contrato)

    def test_naturaleza_nativa_operacion_no_admite_capital(self):
        linea = SimpleNamespace(periodo=date(2027, 3, 1), rubro=SimpleNamespace(metadata={"presupuesto_nativo": {"naturaleza": "OPERACION"}}))
        with self.assertRaises(ContratoInvalido):
            leer_corte_contrato(linea, self.contrato)

    def test_naturaleza_ausente_no_admite_capital(self):
        with self.assertRaises(ContratoInvalido):
            leer_corte_contrato(SimpleNamespace(periodo=date(2027, 3, 1)), self.contrato)


class CapitalStmDocumentadoLectorTests(TestCase):
    """El contrato compartido consume STM sin tratarlo como banco BBVA."""
    def setUp(self):
        from conciliacion.tests.test_capital_stm_documentado import RegistrarPagoCapitalStmDocumentadoTests
        from conciliacion.services.capital_stm_documentado import registrar_pago_capital_stm_documentado
        RegistrarPagoCapitalStmDocumentadoTests.setUp(self)
        self.pago = registrar_pago_capital_stm_documentado(**self.base_kwargs())
        self.contrato = {
            "contrato": "fuente-erp-v1", "lector": LECTOR_CAPITAL_CREDITO_DOCUMENTADO,
            "filtros": {"instrumento_id": self.instrumento.pk, "rfc_empresa": self.propia.empresa_rfc},
            "evidencia": "Capital STM sintetico cotejado contra auxiliar y CFDI.",
            "aprobado_por": self.actor.pk,
        }

    def _escribir(self, relativa, datos):
        from conciliacion.tests.test_capital_stm_documentado import RegistrarPagoCapitalStmDocumentadoTests
        return RegistrarPagoCapitalStmDocumentadoTests._escribir(self, relativa, datos)

    def base_kwargs(self, **overrides):
        from conciliacion.tests.test_capital_stm_documentado import RegistrarPagoCapitalStmDocumentadoTests
        return RegistrarPagoCapitalStmDocumentadoTests.base_kwargs(self, **overrides)

    def _linea(self, periodo):
        return SimpleNamespace(periodo=periodo, rubro=SimpleNamespace(metadata={
            "presupuesto_nativo": {"naturaleza": "CAPITAL"}}))

    def test_lector_stm_solo_capital_historico(self):
        total, refs = leer_corte_contrato(self._linea(date(2026, 6, 1)), self.contrato)
        self.assertEqual(total, self.pago.capital)
        self.assertNotEqual(total, self.pago.capital + self.pago.intereses)
        self.assertIn(self.pago.pk, refs["pagos_credito_documentados"])
        self.movimiento.refresh_from_db()
        self.cfdi.refresh_from_db()
        self.assertFalse(self.movimiento.conciliado)
        self.assertFalse(self.cfdi.conciliado)

    def test_lector_stm_futuro_sin_pago_pendiente(self):
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self._linea(date(2027, 6, 1)), self.contrato)

    def test_lector_stm_original_desaparecido_no_es_cero(self):
        os.unlink(os.path.join(self.tmpdir_root, os.fsdecode(self._auxiliar_rel)))
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(self._linea(date(2026, 6, 1)), self.contrato)
