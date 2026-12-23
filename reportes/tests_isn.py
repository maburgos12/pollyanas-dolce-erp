from calendar import monthrange
from datetime import UTC, date, datetime
from decimal import Decimal as D
from io import StringIO
import threading
from unittest.mock import patch

from django.contrib import admin
from django.contrib.auth import get_user_model
from django.core.management import call_command
from django.core.management.base import CommandError
from django.db import close_old_connections, connection
from django.db import IntegrityError, transaction
from django.db.models import Sum
from django.db.models.deletion import ProtectedError
from django.test import RequestFactory, SimpleTestCase, TestCase, TransactionTestCase
from django.test.utils import CaptureQueriesContext
from django.utils import timezone

from core.models import AuditLog, Sucursal
from reportes.models import DistribucionISNEmpleado, ExpedienteISN
from reportes.services_isn import (
    MAX_CFDI_XML_BYTES,
    _validar_lineas_nomina_mes,
    bases_gravadas_empleados,
    calcular_isn_sinaloa,
    extraer_isn_cfdi,
    aplicar_expediente_isn,
    preparar_expediente_isn,
    prorratear_isn,
)
from rrhh.models import (
    Empleado,
    NominaConceptoLinea,
    NominaImportacion,
    NominaLinea,
    NominaPeriodo,
)
from sat_client.models import CfdiDescargado


class ISNAdminTests(SimpleTestCase):
    def setUp(self):
        self.request = RequestFactory().get("/admin/reportes/")
        self.request.user = get_user_model()(
            username="auditor-isn",
            is_staff=True,
            is_superuser=True,
        )

    def test_registra_expediente_y_distribucion_con_campos_de_auditoria(self):
        expediente_admin = admin.site._registry[ExpedienteISN]
        distribucion_admin = admin.site._registry[DistribucionISNEmpleado]

        self.assertEqual(
            expediente_admin.list_display,
            (
                "periodo",
                "revision",
                "estado",
                "importe_pagado",
                "base_gravada_calculada",
                "base_declarada",
                "uuid",
            ),
        )
        self.assertEqual(
            expediente_admin.list_filter,
            ("periodo", "estado", "revision"),
        )
        self.assertEqual(
            expediente_admin.search_fields,
            ("uuid", "cfdi__uuid"),
        )
        self.assertEqual(
            distribucion_admin.list_display,
            (
                "periodo",
                "revision",
                "estado",
                "uuid",
                "empleado",
                "sucursal",
                "area_codigo",
                "base_gravada",
                "monto_isn",
            ),
        )
        self.assertEqual(
            distribucion_admin.list_filter,
            (
                "expediente__periodo",
                "expediente__estado",
                "sucursal",
                "area_codigo",
            ),
        )
        self.assertEqual(
            distribucion_admin.search_fields,
            (
                "expediente__uuid",
                "empleado__codigo",
                "empleado__nombre",
                "sucursal__codigo",
                "sucursal__nombre",
                "area_codigo",
            ),
        )

    def test_admins_permiten_ver_detalle_pero_prohiben_mutaciones(self):
        for model in (ExpedienteISN, DistribucionISNEmpleado):
            with self.subTest(model=model.__name__):
                model_admin = admin.site._registry[model]
                campos = {field.name for field in model._meta.fields}

                self.assertEqual(
                    set(model_admin.get_readonly_fields(self.request)),
                    campos,
                )
                self.assertTrue(model_admin.has_view_permission(self.request))
                self.assertFalse(model_admin.has_add_permission(self.request))
                self.assertFalse(model_admin.has_change_permission(self.request))
                self.assertFalse(model_admin.has_delete_permission(self.request))


class ISNMathTests(SimpleTestCase):
    def test_tarifa_progresiva_sinaloa(self):
        self.assertEqual(calcular_isn_sinaloa(D("500000.00")), D("12000.00"))
        self.assertEqual(calcular_isn_sinaloa(D("660307.70")), D("16168.00"))
        self.assertEqual(calcular_isn_sinaloa(D("707079.82")), D("17398.23"))
        self.assertEqual(calcular_isn_sinaloa(D("1000000.00")), D("25800.00"))

    def test_prorrateo_cierra_exactamente_a_centavos(self):
        result = prorratear_isn({3: D("1"), 1: D("1"), 2: D("1")}, D("10.00"))

        self.assertEqual(sum(result.values(), D("0")), D("10.00"))
        self.assertEqual(result, {1: D("3.34"), 2: D("3.33"), 3: D("3.33")})


class ISNSourceTests(TestCase):
    CFDI_XML = """<?xml version="1.0" encoding="UTF-8"?>
    <cfdi:Comprobante xmlns:cfdi="http://www.sat.gob.mx/cfd/4">
      <cfdi:Conceptos>
        <cfdi:Concepto NoIdentificacion="OTRO" Descripcion="Otro cobro" Importe="999.99" />
        <cfdi:Concepto NoIdentificacion=" 202608   2-003 " Descripcion="Servicio estatal" Importe="16168.00" />
      </cfdi:Conceptos>
    </cfdi:Comprobante>
    """

    def _crear_cfdi(self, **overrides):
        datos = {
            "uuid": "CFDI-ISN-FUENTE",
            "rfc_emisor": " ges8101015i7 ",
            "rfc_receptor": " gef211230kr2 ",
            "subtotal": D("16168.00"),
            "total": D("16168.00"),
            "tipo_comprobante": "I",
            "tipo_cfdi": CfdiDescargado.TIPO_RECIBIDO,
            "fecha_emision": datetime(2026, 9, 17, tzinfo=UTC),
            "estatus": " VIGENTE ",
            "xml_raw": self.CFDI_XML,
        }
        datos.update(overrides)
        return CfdiDescargado.objects.create(**datos)

    def _crear_empleado(self, codigo="E-ISN", **overrides):
        sucursal = overrides.pop("sucursal_ref", None)
        if sucursal is None:
            sucursal = Sucursal.objects.create(
                codigo=f"S-{codigo}",
                nombre=f"Sucursal {codigo}",
            )
        datos = {
            "codigo": codigo,
            "nombre": f"Empleado {codigo}",
            "departamento": Empleado.DEP_VENTAS,
            "sucursal_ref": sucursal,
        }
        datos.update(overrides)
        return Empleado.objects.create(**datos)

    def _crear_periodo(
        self,
        *,
        empleado,
        estatus,
        fecha_fin,
        conceptos,
        fecha_inicio=None,
        tipo_periodo=NominaPeriodo.TIPO_QUINCENAL,
    ):
        periodo = NominaPeriodo.objects.create(
            fecha_inicio=fecha_inicio or fecha_fin.replace(day=1),
            fecha_fin=fecha_fin,
            estatus=estatus,
            tipo_periodo=tipo_periodo,
        )
        total_percepciones = sum(
            (importe for codigo, importe in conceptos if codigo.strip() != "32"),
            D("0"),
        )
        linea = NominaLinea.objects.create(
            periodo=periodo,
            empleado=empleado,
            salario_base=total_percepciones,
        )
        for codigo, importe in (conceptos or (("1", D("0.00")),)):
            NominaConceptoLinea.objects.create(
                linea=linea,
                tipo=NominaConceptoLinea.TIPO_PERCEPCION,
                codigo_concepto=codigo,
                nombre=f"Concepto {codigo}",
                importe=importe,
            )
        return periodo

    def _crear_mes_valido(
        self,
        *,
        empleado,
        anio,
        mes,
        conceptos_primera=(),
        conceptos_segunda=(),
    ):
        ultimo_dia = monthrange(anio, mes)[1]
        primera = self._crear_periodo(
            empleado=empleado,
            estatus=NominaPeriodo.ESTATUS_CERRADA,
            fecha_inicio=date(anio, mes, 1),
            fecha_fin=date(anio, mes, 15),
            conceptos=conceptos_primera,
        )
        segunda = self._crear_periodo(
            empleado=empleado,
            estatus=NominaPeriodo.ESTATUS_PAGADA,
            fecha_inicio=date(anio, mes, 16),
            fecha_fin=date(anio, mes, ultimo_dia),
            conceptos=conceptos_segunda,
        )
        return primera, segunda

    def test_extrae_periodo_del_concepto_y_no_de_fecha_emision(self):
        cfdi = self._crear_cfdi()

        periodo, importe = extraer_isn_cfdi(cfdi)

        self.assertEqual(periodo, date(2026, 8, 1))
        self.assertEqual(importe, D("16168.00"))

    def test_acepta_identificador_completo_del_isn_sinaloa(self):
        xml = self.CFDI_XML.replace(
            "202608   2-003",
            "202608 2-003-001-0006",
        )
        cfdi = self._crear_cfdi(uuid="CFDI-ISN-SINALOA-COMPLETO", xml_raw=xml)

        periodo, importe = extraer_isn_cfdi(cfdi)

        self.assertEqual(periodo, date(2026, 8, 1))
        self.assertEqual(importe, D("16168.00"))

    def test_rechaza_cfdi_que_no_es_ingreso_recibido_vigente_de_la_empresa(self):
        casos = (
            ("rfc_emisor", "AAA010101AAA"),
            ("rfc_receptor", "BBB010101BBB"),
            ("estatus", "cancelado"),
            ("tipo_cfdi", CfdiDescargado.TIPO_EMITIDO),
            ("tipo_comprobante", "E"),
        )
        for indice, (campo, valor) in enumerate(casos, start=1):
            with self.subTest(campo=campo):
                cfdi = self._crear_cfdi(uuid=f"CFDI-INVALIDO-{indice}", **{campo: valor})
                with self.assertRaises(ValueError):
                    extraer_isn_cfdi(cfdi)

    def test_rechaza_xml_sin_periodo_o_con_periodos_ambiguos(self):
        xml_sin_periodo = self.CFDI_XML.replace("202608   2-003", "SIN-PERIODO")
        xml_ambiguo = self.CFDI_XML.replace(
            "</cfdi:Conceptos>",
            '<cfdi:Concepto NoIdentificacion="202607 2-003" '
            'Descripcion="Impuesto sobre nomina" Importe="15000.00" />'
            "</cfdi:Conceptos>",
        )
        for indice, xml in enumerate(("<xml", xml_sin_periodo, xml_ambiguo), start=1):
            with self.subTest(indice=indice):
                cfdi = self._crear_cfdi(uuid=f"CFDI-XML-{indice}", xml_raw=xml)
                with self.assertRaises(ValueError):
                    extraer_isn_cfdi(cfdi)

    def test_suma_multiples_conceptos_canonicos_del_mismo_periodo(self):
        xml = self.CFDI_XML.replace(
            "</cfdi:Conceptos>",
            '<cfdi:Concepto NoIdentificacion="202608 2-003" '
            'Descripcion="Segundo" Importe="1.00" />'
            "</cfdi:Conceptos>",
        )
        cfdi = self._crear_cfdi(uuid="CFDI-MULTIPLES", xml_raw=xml)

        periodo, importe = extraer_isn_cfdi(cfdi)

        self.assertEqual(periodo, date(2026, 8, 1))
        self.assertEqual(importe, D("16169.00"))

    def test_acepta_legacy_aaaamm_con_descripcion_nomina(self):
        xml = self.CFDI_XML.replace(" 202608   2-003 ", "202608").replace(
            "Servicio estatal",
            "Impuesto sobre nomina",
        )
        cfdi = self._crear_cfdi(uuid="CFDI-LEGACY", xml_raw=xml)

        periodo, importe = extraer_isn_cfdi(cfdi)

        self.assertEqual(periodo, date(2026, 8, 1))
        self.assertEqual(importe, D("16168.00"))

    def test_descripcion_legacy_normaliza_acento(self):
        xml = self.CFDI_XML.replace(" 202608   2-003 ", "202608").replace(
            "Servicio estatal",
            "Impuesto Sobre NÓMINA",
        )
        cfdi = self._crear_cfdi(uuid="CFDI-LEGACY-ACENTO", xml_raw=xml)

        periodo, importe = extraer_isn_cfdi(cfdi)

        self.assertEqual(periodo, date(2026, 8, 1))
        self.assertEqual(importe, D("16168.00"))

    def test_rechaza_codigo_distinto_con_descripcion_generica(self):
        for indice, codigo in enumerate(("9-999", "2-003-001-9999"), start=1):
            with self.subTest(codigo=codigo):
                xml = self.CFDI_XML.replace(
                    "202608   2-003",
                    f"202608 {codigo}",
                )
                cfdi = self._crear_cfdi(
                    uuid=f"CFDI-CODIGO-DISTINTO-{indice}",
                    xml_raw=xml,
                )

                with self.assertRaises(ValueError):
                    extraer_isn_cfdi(cfdi)

    def test_rechaza_mezcla_con_codigo_fiscal_no_clasificable(self):
        xml = self.CFDI_XML.replace(
            "</cfdi:Conceptos>",
            '<cfdi:Concepto NoIdentificacion="202608 9-999" '
            'Descripcion="Impuesto sobre nomina" Importe="1.00" />'
            "</cfdi:Conceptos>",
        )
        cfdi = self._crear_cfdi(uuid="CFDI-MEZCLA", xml_raw=xml)

        with self.assertRaises(ValueError):
            extraer_isn_cfdi(cfdi)

    def test_rechaza_importe_no_positivo_o_no_finito(self):
        for indice, importe in enumerate(("0", "-0.01", "NaN", "Infinity"), start=1):
            with self.subTest(importe=importe):
                xml = self.CFDI_XML.replace('Importe="16168.00"', f'Importe="{importe}"')
                cfdi = self._crear_cfdi(uuid=f"CFDI-IMPORTE-{indice}", xml_raw=xml)
                with self.assertRaises(ValueError):
                    extraer_isn_cfdi(cfdi)

    def test_rechaza_xml_vacio_excesivo_o_con_declaraciones_peligrosas(self):
        casos = (
            "",
            "x" * (MAX_CFDI_XML_BYTES + 1),
            '<!DOCTYPE foo SYSTEM "externo"><foo />',
            '<!ENTITY xxe SYSTEM "externo"><foo />',
        )
        for indice, xml in enumerate(casos, start=1):
            with self.subTest(indice=indice):
                cfdi = self._crear_cfdi(uuid=f"CFDI-SEGURO-{indice}", xml_raw=xml)
                with self.assertRaises(ValueError):
                    extraer_isn_cfdi(cfdi)

    def test_calcula_base_por_empleado_con_exenciones_de_codigos_y_aguinaldo(self):
        empleado = self._crear_empleado()
        self._crear_mes_valido(
            empleado=empleado,
            anio=2026,
            mes=8,
            conceptos_primera=(
                ("1", D("10000.00")),
                ("20", D("1000.00")),
                ("22", D("2000.00")),
                ("24", D("4000.00")),
                ("26", D("300.00")),
                ("32", D("400.00")),
            ),
        )

        bases = bases_gravadas_empleados(date(2026, 8, 1))

        self.assertEqual(bases, {empleado.id: D("10480.70")})

    def test_politica_exenta_admite_proporcion_parcial_y_valida_rango(self):
        empleado = self._crear_empleado(codigo="E-EXENCION-PARCIAL")
        self._crear_mes_valido(
            empleado=empleado,
            anio=2026,
            mes=8,
            conceptos_primera=(("1", D("1000.00")), ("32", D("400.00"))),
        )

        bases = bases_gravadas_empleados(
            date(2026, 8, 1),
            politica_exenciones={"20": D("1"), "22": D("1"), "26": D("1"), "32": D("0.5")},
        )

        self.assertEqual(bases, {empleado.id: D("1200.00")})
        for proporcion in (D("-0.01"), D("1.01")):
            with self.subTest(proporcion=proporcion), self.assertRaisesMessage(ValueError, "entre 0 y 1"):
                bases_gravadas_empleados(
                    date(2026, 8, 1),
                    politica_exenciones={"32": proporcion},
                )

    def test_admite_alta_en_segunda_quincena_con_mes_completo(self):
        ancla = self._crear_empleado(codigo="E-ANCLA-ALTA")
        alta = self._crear_empleado(codigo="E-ALTA-SEGUNDA")
        primera, segunda = self._crear_mes_valido(
            empleado=ancla,
            anio=2026,
            mes=8,
            conceptos_primera=(("1", D("100.00")),),
            conceptos_segunda=(("1", D("100.00")),),
        )
        linea = NominaLinea.objects.create(
            periodo=segunda, empleado=alta, salario_base=D("300.00")
        )
        NominaConceptoLinea.objects.create(
            linea=linea,
            tipo=NominaConceptoLinea.TIPO_PERCEPCION,
            codigo_concepto="1",
            nombre="Sueldo",
            importe=D("300.00"),
        )

        bases = bases_gravadas_empleados(date(2026, 8, 1))

        self.assertEqual(bases[alta.id], D("300.00"))

    def test_admite_baja_en_primera_quincena_con_mes_completo(self):
        ancla = self._crear_empleado(codigo="E-ANCLA-BAJA")
        baja = self._crear_empleado(codigo="E-BAJA-PRIMERA")
        primera, segunda = self._crear_mes_valido(
            empleado=ancla,
            anio=2026,
            mes=8,
            conceptos_primera=(("1", D("100.00")),),
            conceptos_segunda=(("1", D("100.00")),),
        )
        linea = NominaLinea.objects.create(
            periodo=primera, empleado=baja, salario_base=D("250.00")
        )
        NominaConceptoLinea.objects.create(
            linea=linea,
            tipo=NominaConceptoLinea.TIPO_PERCEPCION,
            codigo_concepto="1",
            nombre="Sueldo",
            importe=D("250.00"),
        )

        bases = bases_gravadas_empleados(date(2026, 8, 1))

        self.assertEqual(bases[baja.id], D("250.00"))

    def test_rechaza_linea_sin_conceptos_aunque_total_sea_cero(self):
        empleado = self._crear_empleado(codigo="E-SIN-CONCEPTOS")
        self._crear_mes_valido(empleado=empleado, anio=2026, mes=8)
        NominaLinea.objects.filter(
            empleado=empleado,
            periodo__fecha_inicio=date(2026, 8, 16),
        ).get().conceptos.all().delete()

        with self.assertRaisesMessage(ValueError, "conceptos de percepcion"):
            bases_gravadas_empleados(date(2026, 8, 1))

    def test_rechaza_total_percepciones_que_no_cuadra_con_conceptos(self):
        empleado = self._crear_empleado(codigo="E-CUADRE")
        periodos = self._crear_mes_valido(
            empleado=empleado,
            anio=2026,
            mes=8,
            conceptos_primera=(("1", D("1000.00")),),
            conceptos_segunda=(("1", D("500.00")),),
        )
        NominaLinea.objects.filter(periodo=periodos[0], empleado=empleado).update(
            total_percepciones=D("999.98")
        )

        with self.assertRaisesMessage(ValueError, "total_percepciones"):
            bases_gravadas_empleados(date(2026, 8, 1))

    def test_despensa_no_forma_parte_del_total_pagado_de_lista_de_raya(self):
        empleado = self._crear_empleado(codigo="E-DESPENSA-CUADRE")
        periodos = self._crear_mes_valido(
            empleado=empleado,
            anio=2026,
            mes=8,
            conceptos_primera=(("1", D("1000.00")), ("32", D("300.00"))),
            conceptos_segunda=(("1", D("500.00")), ("32", D("200.00"))),
        )
        NominaLinea.objects.filter(periodo=periodos[0], empleado=empleado).update(
            total_percepciones=D("1000.00")
        )
        NominaLinea.objects.filter(periodo=periodos[1], empleado=empleado).update(
            total_percepciones=D("500.00")
        )

        bases = bases_gravadas_empleados(date(2026, 8, 1))

        self.assertEqual(bases[empleado.id], D("1500.00"))

    def test_aguinaldo_consume_tope_anual_sin_arrastrar_salario_previo(self):
        empleado = self._crear_empleado(codigo="E-AGUINALDO-YTD")
        self._crear_mes_valido(
            empleado=empleado,
            anio=2026,
            mes=1,
            conceptos_primera=(("1", D("9000.00")), (" 24 ", D("2000.00"))),
        )
        self._crear_mes_valido(
            empleado=empleado,
            anio=2026,
            mes=8,
            conceptos_primera=(("24", D("2000.00")),),
        )

        bases = bases_gravadas_empleados(date(2026, 8, 1))

        self.assertEqual(bases, {empleado.id: D("480.70")})

    def test_agrupa_por_empleado_solo_periodos_cerrados_o_pagados_que_terminan_en_mes(self):
        empleado = self._crear_empleado(codigo="E-AGRUPADO")
        casos = (
            (NominaPeriodo.ESTATUS_CERRADA, date(2026, 8, 7), D("100.00")),
            (NominaPeriodo.ESTATUS_PAGADA, date(2026, 8, 31), D("200.00")),
            (NominaPeriodo.ESTATUS_BORRADOR, date(2026, 8, 15), D("400.00")),
            (NominaPeriodo.ESTATUS_CERRADA, date(2026, 9, 7), D("800.00")),
        )
        inicios = (date(2026, 8, 1), date(2026, 8, 8), date(2026, 8, 16), date(2026, 9, 1))
        for (estatus, fecha_fin, importe), fecha_inicio in zip(casos, inicios):
            self._crear_periodo(
                empleado=empleado,
                estatus=estatus,
                fecha_fin=fecha_fin,
                conceptos=(("1", importe),),
                fecha_inicio=fecha_inicio,
            )

        bases = bases_gravadas_empleados(date(2026, 8, 1))

        self.assertEqual(bases, {empleado.id: D("300.00")})

    def test_rechaza_anio_sin_uma_configurada(self):
        with self.assertRaisesMessage(ValueError, "UMA"):
            bases_gravadas_empleados(date(2027, 1, 1))

    def test_uma_cambia_en_la_frontera_de_febrero_2026(self):
        empleado_enero = self._crear_empleado(codigo="E-UMA-ENERO")
        self._crear_mes_valido(
            empleado=empleado_enero,
            anio=2026,
            mes=1,
            conceptos_primera=(("24", D("3400.00")),),
        )
        empleado_febrero = self._crear_empleado(codigo="E-UMA-FEBRERO")
        self._crear_mes_valido(
            empleado=empleado_febrero,
            anio=2026,
            mes=2,
            conceptos_primera=(("24", D("3520.00")),),
        )

        self.assertEqual(
            bases_gravadas_empleados(date(2026, 1, 31)),
            {empleado_enero.id: D("5.80")},
        )
        self.assertEqual(
            bases_gravadas_empleados(date(2026, 2, 1)),
            {empleado_febrero.id: D("0.70")},
        )

    def test_rechaza_mes_sin_periodos_cerrados_o_pagados(self):
        empleado = self._crear_empleado(codigo="E-SIN-VALIDO")
        self._crear_periodo(
            empleado=empleado,
            estatus=NominaPeriodo.ESTATUS_BORRADOR,
            fecha_fin=date(2026, 8, 15),
            conceptos=(("1", D("100.00")),),
        )

        with self.assertRaisesMessage(ValueError, "periodos"):
            bases_gravadas_empleados(date(2026, 8, 1))

    def test_rechaza_mes_con_una_sola_quincena(self):
        empleado = self._crear_empleado(codigo="E-UNA-QUINCENA")
        self._crear_periodo(
            empleado=empleado,
            estatus=NominaPeriodo.ESTATUS_CERRADA,
            fecha_inicio=date(2026, 8, 1),
            fecha_fin=date(2026, 8, 15),
            conceptos=(("1", D("100.00")),),
        )

        with self.assertRaisesMessage(ValueError, "dos periodos"):
            bases_gravadas_empleados(date(2026, 8, 1))

    def test_rechaza_quincena_vacia(self):
        empleado = self._crear_empleado(codigo="E-QUINCENA-VACIA")
        self._crear_periodo(
            empleado=empleado,
            estatus=NominaPeriodo.ESTATUS_CERRADA,
            fecha_inicio=date(2026, 8, 1),
            fecha_fin=date(2026, 8, 15),
            conceptos=(),
        )
        NominaPeriodo.objects.create(
            fecha_inicio=date(2026, 8, 16),
            fecha_fin=date(2026, 8, 31),
            estatus=NominaPeriodo.ESTATUS_PAGADA,
            tipo_periodo=NominaPeriodo.TIPO_QUINCENAL,
        )

        with self.assertRaisesMessage(ValueError, "vacia"):
            bases_gravadas_empleados(date(2026, 8, 1))

    def test_rechaza_hueco_y_rango_invertido(self):
        casos = (
            ((1, 14), (16, 31), "hueco"),
            ((1, 15), (20, 16), "invertido"),
        )
        for indice, (primera, segunda, mensaje) in enumerate(casos, start=1):
            with self.subTest(mensaje=mensaje):
                empleado = self._crear_empleado(codigo=f"E-RANGO-{indice}")
                self._crear_periodo(
                    empleado=empleado,
                    estatus=NominaPeriodo.ESTATUS_CERRADA,
                    fecha_inicio=date(2026, 8, primera[0]),
                    fecha_fin=date(2026, 8, primera[1]),
                    conceptos=(),
                )
                self._crear_periodo(
                    empleado=empleado,
                    estatus=NominaPeriodo.ESTATUS_PAGADA,
                    fecha_inicio=date(2026, 8, segunda[0]),
                    fecha_fin=date(2026, 8, segunda[1]),
                    conceptos=(),
                )
                with self.assertRaisesMessage(ValueError, mensaje):
                    bases_gravadas_empleados(date(2026, 8, 1))
                NominaPeriodo.objects.all().delete()

    def test_rechaza_cobertura_incompleta_del_mes(self):
        empleado = self._crear_empleado(codigo="E-COBERTURA")
        self._crear_periodo(
            empleado=empleado,
            estatus=NominaPeriodo.ESTATUS_CERRADA,
            fecha_inicio=date(2026, 8, 2),
            fecha_fin=date(2026, 8, 15),
            conceptos=(),
        )
        self._crear_periodo(
            empleado=empleado,
            estatus=NominaPeriodo.ESTATUS_PAGADA,
            fecha_inicio=date(2026, 8, 16),
            fecha_fin=date(2026, 8, 31),
            conceptos=(),
        )

        with self.assertRaisesMessage(ValueError, "cobertura completa"):
            bases_gravadas_empleados(date(2026, 8, 1))

    def test_rechaza_mes_historico_de_aguinaldo_con_rangos_invalidos(self):
        for indice, rangos in enumerate(
            (
                ((1, 15), (1, 15)),
                ((1, 20), (15, 31)),
            ),
            start=1,
        ):
            with self.subTest(indice=indice):
                empleado = self._crear_empleado(codigo=f"E-HIST-{indice}")
                for numero, (inicio, fin) in enumerate(rangos):
                    self._crear_periodo(
                        empleado=empleado,
                        estatus=(
                            NominaPeriodo.ESTATUS_CERRADA
                            if numero == 0
                            else NominaPeriodo.ESTATUS_PAGADA
                        ),
                        fecha_inicio=date(2026, 1, inicio),
                        fecha_fin=date(2026, 1, fin),
                        conceptos=((" 24 ", D("2000.00")),) if numero == 0 else (),
                    )
                self._crear_mes_valido(
                    empleado=empleado,
                    anio=2026,
                    mes=8,
                    conceptos_primera=(("24", D("2000.00")),),
                )

                with self.assertRaises(ValueError):
                    bases_gravadas_empleados(date(2026, 8, 1))
                NominaPeriodo.objects.all().delete()

    def test_numero_de_consultas_no_crece_con_los_conceptos(self):
        empleado = self._crear_empleado(codigo="E-QUERIES")
        primera, _ = self._crear_mes_valido(
            empleado=empleado,
            anio=2026,
            mes=8,
            conceptos_primera=(("1", D("100.00")),),
        )
        linea = primera.lineas.get(empleado=empleado)

        with CaptureQueriesContext(connection) as pocas:
            bases_gravadas_empleados(date(2026, 8, 1))
        NominaConceptoLinea.objects.bulk_create(
            [
                NominaConceptoLinea(
                    linea=linea,
                    tipo=NominaConceptoLinea.TIPO_PERCEPCION,
                    codigo_concepto="20",
                    nombre="Exento",
                    importe=D("1.00"),
                )
                for _ in range(25)
            ]
        )
        NominaLinea.objects.filter(pk=linea.pk).update(total_percepciones=D("125.00"))
        with CaptureQueriesContext(connection) as muchas:
            bases_gravadas_empleados(date(2026, 8, 1))

        self.assertEqual(len(pocas), len(muchas))
        self.assertLessEqual(len(muchas), 6)

    def test_rechaza_periodos_con_rango_duplicado_o_solapado(self):
        empleado = self._crear_empleado(codigo="E-RANGOS")
        periodo = self._crear_periodo(
            empleado=empleado,
            estatus=NominaPeriodo.ESTATUS_CERRADA,
            fecha_inicio=date(2026, 8, 1),
            fecha_fin=date(2026, 8, 15),
            conceptos=(("1", D("100.00")),),
        )
        for indice, (inicio, fin) in enumerate(
            ((date(2026, 8, 1), date(2026, 8, 15)), (date(2026, 8, 15), date(2026, 8, 31))),
            start=1,
        ):
            with self.subTest(indice=indice):
                segundo = NominaPeriodo.objects.create(
                    fecha_inicio=inicio,
                    fecha_fin=fin,
                    estatus=NominaPeriodo.ESTATUS_PAGADA,
                )
                NominaLinea.objects.create(periodo=segundo, empleado=empleado)
                with self.assertRaises(ValueError):
                    bases_gravadas_empleados(date(2026, 8, 1))
                segundo.delete()
        periodo.delete()

    def test_rechaza_mezcla_de_tipo_periodo_en_el_mes(self):
        empleado = self._crear_empleado(codigo="E-TIPOS")
        self._crear_periodo(
            empleado=empleado,
            estatus=NominaPeriodo.ESTATUS_CERRADA,
            fecha_inicio=date(2026, 8, 1),
            fecha_fin=date(2026, 8, 15),
            conceptos=(("1", D("100.00")),),
            tipo_periodo=NominaPeriodo.TIPO_QUINCENAL,
        )
        NominaPeriodo.objects.create(
            fecha_inicio=date(2026, 8, 16),
            fecha_fin=date(2026, 8, 31),
            estatus=NominaPeriodo.ESTATUS_PAGADA,
            tipo_periodo=NominaPeriodo.TIPO_SEMANAL,
        )

        with self.assertRaisesMessage(ValueError, "tipo"):
            bases_gravadas_empleados(date(2026, 8, 1))

    def test_incluye_empleado_sin_percepciones_con_base_cero(self):
        empleado = self._crear_empleado(codigo="E-SIN-PERCEPCIONES")
        self._crear_mes_valido(
            empleado=empleado,
            anio=2026,
            mes=8,
        )

        self.assertEqual(
            bases_gravadas_empleados(date(2026, 8, 1)),
            {empleado.id: D("0.00")},
        )

    def test_rechaza_empleado_sin_metadatos_aunque_no_tenga_percepciones(self):
        empleado = self._crear_empleado(codigo="E-CERO-SIN-DEP", departamento="")
        self._crear_mes_valido(
            empleado=empleado,
            anio=2026,
            mes=8,
        )

        with self.assertRaises(ValueError):
            bases_gravadas_empleados(date(2026, 8, 1))

    def test_rechaza_percepcion_negativa(self):
        empleado = self._crear_empleado(codigo="E-NEGATIVO")
        self._crear_mes_valido(
            empleado=empleado,
            anio=2026,
            mes=8,
            conceptos_primera=(("1", D("-0.01")),),
        )

        with self.assertRaisesMessage(ValueError, "negativa"):
            bases_gravadas_empleados(date(2026, 8, 1))

    def test_rechaza_linea_duplicada_por_periodo_y_empleado(self):
        linea_a = type("Linea", (), {"periodo_id": 1, "empleado_id": 7})()
        linea_b = type("Linea", (), {"periodo_id": 1, "empleado_id": 7})()

        with self.assertRaisesMessage(ValueError, "duplicada"):
            _validar_lineas_nomina_mes([linea_a, linea_b])

    def test_rechaza_empleado_sin_sucursal(self):
        empleado = self._crear_empleado(codigo="E-SIN-SUCURSAL")
        empleado.sucursal_ref = None
        empleado.save(update_fields={"sucursal_ref"})
        self._crear_mes_valido(
            empleado=empleado,
            anio=2026,
            mes=8,
            conceptos_primera=(("1", D("100.00")),),
        )

        with self.assertRaises(ValueError):
            bases_gravadas_empleados(date(2026, 8, 1))

    def test_rechaza_empleado_sin_departamento(self):
        empleado = self._crear_empleado(
            codigo="E-SIN-DEPARTAMENTO",
            departamento="",
        )
        self._crear_mes_valido(
            empleado=empleado,
            anio=2026,
            mes=8,
            conceptos_primera=(("1", D("100.00")),),
        )

        with self.assertRaises(ValueError):
            bases_gravadas_empleados(date(2026, 8, 1))

    def test_normal_total_incluye_32_sigue_rechazada(self):
        """Línea normal con total_percepciones = suma incluyendo 32 → sigue rechazada."""
        empleado = self._crear_empleado(codigo="E-NORMAL-32-TOTAL")
        periodos = self._crear_mes_valido(
            empleado=empleado,
            anio=2026,
            mes=8,
            conceptos_primera=(("1", D("1000.00")), ("32", D("300.00"))),
            conceptos_segunda=(("1", D("500.00")),),
        )
        # Fijamos total_percepciones incluyendo 32 (convención incorrecta para línea normal)
        NominaLinea.objects.filter(periodo=periodos[0], empleado=empleado).update(
            total_percepciones=D("1300.00")
        )

        with self.assertRaisesMessage(ValueError, "total_percepciones"):
            bases_gravadas_empleados(date(2026, 8, 1))


    def test_historica_con_sucursal_acepta_32_incluido_sin_cambiar_base(self):
        empleado = self._crear_empleado(codigo="E-HIST-SUC-32")
        periodos = self._crear_mes_valido(
            empleado=empleado, anio=2026, mes=8,
            conceptos_primera=(("1", D("1000.00")), ("32", D("300.00"))),
            conceptos_segunda=(("1", D("500.00")),),
        )
        base_original = bases_gravadas_empleados(date(2026, 8, 1))
        lineas = NominaLinea.objects.filter(periodo__in=periodos, empleado=empleado)
        self.assertFalse(lineas.filter(sucursal_snapshot__isnull=True).exists())
        lineas.update(snapshot_origen=NominaLinea.SNAPSHOT_HISTORICA)
        lineas.filter(periodo=periodos[0]).update(total_percepciones=D("1300.00"))
        self.assertEqual(bases_gravadas_empleados(date(2026, 8, 1)), base_original)

    def test_historica_con_sucursal_rechaza_diferencia_no_explicada(self):
        empleado = self._crear_empleado(codigo="E-HIST-SUC-ERROR")
        periodos = self._crear_mes_valido(
            empleado=empleado, anio=2026, mes=8,
            conceptos_primera=(("1", D("1000.00")), ("32", D("300.00"))),
            conceptos_segunda=(("1", D("500.00")),),
        )
        lineas = NominaLinea.objects.filter(periodo__in=periodos, empleado=empleado)
        lineas.update(snapshot_origen=NominaLinea.SNAPSHOT_HISTORICA)
        lineas.filter(periodo=periodos[0]).update(total_percepciones=D("1305.00"))
        with self.assertRaisesMessage(ValueError, "total_percepciones"):
            bases_gravadas_empleados(date(2026, 8, 1))


class ISNApplicationTests(TestCase):
    PERIODO = date(2026, 8, 1)

    def _crear_cfdi(self, uuid, importe="96.00"):
        xml = f"""<?xml version="1.0" encoding="UTF-8"?>
        <cfdi:Comprobante xmlns:cfdi="http://www.sat.gob.mx/cfd/4">
          <cfdi:Conceptos>
            <cfdi:Concepto NoIdentificacion="202608 2-003"
              Descripcion="Impuesto sobre nomina" Importe="{importe}" />
          </cfdi:Conceptos>
        </cfdi:Comprobante>
        """
        return CfdiDescargado.objects.create(
            uuid=uuid,
            rfc_emisor="GES8101015I7",
            rfc_receptor="GEF211230KR2",
            subtotal=D(importe),
            total=D(importe),
            tipo_comprobante="I",
            tipo_cfdi=CfdiDescargado.TIPO_RECIBIDO,
            fecha_emision=datetime(2026, 9, 17, tzinfo=UTC),
            estatus="VIGENTE",
            xml_raw=xml,
        )

    def _crear_empleado(self, codigo, departamento=Empleado.DEP_VENTAS):
        sucursal = Sucursal.objects.create(
            codigo=f"S-{codigo}",
            nombre=f"Sucursal {codigo}",
        )
        return Empleado.objects.create(
            codigo=codigo,
            nombre=f"Empleado {codigo}",
            departamento=departamento,
            sucursal_ref=sucursal,
        )

    def _crear_nomina_completa(self, bases):
        periodos = (
            NominaPeriodo.objects.create(
                fecha_inicio=date(2026, 8, 1),
                fecha_fin=date(2026, 8, 15),
                estatus=NominaPeriodo.ESTATUS_CERRADA,
                tipo_periodo=NominaPeriodo.TIPO_QUINCENAL,
            ),
            NominaPeriodo.objects.create(
                fecha_inicio=date(2026, 8, 16),
                fecha_fin=date(2026, 8, 31),
                estatus=NominaPeriodo.ESTATUS_PAGADA,
                tipo_periodo=NominaPeriodo.TIPO_QUINCENAL,
            ),
        )
        for empleado, base in bases:
            for indice, periodo in enumerate(periodos):
                linea = NominaLinea.objects.create(
                    periodo=periodo,
                    empleado=empleado,
                    salario_base=base if indice == 0 else D("0.00"),
                )
                NominaConceptoLinea.objects.create(
                    linea=linea,
                    tipo=NominaConceptoLinea.TIPO_PERCEPCION,
                    codigo_concepto="1",
                    nombre="Sueldo",
                    importe=base if indice == 0 else D("0.00"),
                )

    def test_dry_run_no_escribe_y_muestra_preview(self):
        empleado = self._crear_empleado("E-DRY")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-DRY")
        stdout = StringIO()

        call_command(
            "materializar_isn",
            periodo="2026-08",
            uuid=cfdi.uuid,
            base_declarada=D("4000.02"),
            stdout=stdout,
        )

        self.assertEqual(ExpedienteISN.objects.count(), 0)
        self.assertEqual(DistribucionISNEmpleado.objects.count(), 0)
        self.assertIn("CFDI-ISN-DRY", stdout.getvalue())
        self.assertIn("base_calculada=4000.00", stdout.getvalue())
        self.assertIn("base_declarada=4000.02", stdout.getvalue())
        self.assertIn("diferencia=0.02", stdout.getvalue())
        self.assertIn("estado_previsto=DISCREPANCIA", stdout.getvalue())
        self.assertIn("DRY-RUN: sin cambios", stdout.getvalue())

    def test_tarifa_controla_estado_aunque_base_declarada_coincida_o_falte(self):
        empleado = self._crear_empleado("E-TARIFA")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-TARIFA", "100.00")

        for base_declarada in (None, D("4000.00")):
            with self.subTest(base_declarada=base_declarada):
                preview = preparar_expediente_isn(
                    self.PERIODO,
                    uuid=cfdi.uuid,
                    base_declarada=base_declarada,
                )
                self.assertEqual(preview.isn_calculado, D("96.00"))
                self.assertEqual(preview.diferencia_isn, D("4.00"))
                self.assertEqual(preview.estado_previsto, ExpedienteISN.ESTADO_DISCREPANCIA)
                self.assertIn("isn_calculado=96.00", preview.render())
                self.assertIn("diferencia_isn=4.00", preview.render())

    def test_transferencia_posterior_no_altera_snapshot_del_preview(self):
        empleado = self._crear_empleado("E-TRANSFERENCIA")
        sucursal_origen_id = empleado.sucursal_ref_id
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-TRANSFERENCIA", "96.00")
        sucursal_destino = Sucursal.objects.create(codigo="S-DESTINO", nombre="Destino")
        empleado.departamento = Empleado.DEP_PRODUCCION
        empleado.sucursal_ref = sucursal_destino
        empleado.save(update_fields=["departamento", "sucursal_ref"])

        preview = preparar_expediente_isn(self.PERIODO, uuid=cfdi.uuid)

        self.assertEqual(preview.filas[0].area_codigo, Empleado.DEP_VENTAS)
        self.assertEqual(preview.filas[0].sucursal_id, sucursal_origen_id)

    def test_rechaza_snapshots_distintos_entre_quincenas(self):
        empleado = self._crear_empleado("E-SNAP-INC")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-SNAPSHOT-INCONSISTENTE", "96.00")
        otra = Sucursal.objects.create(codigo="S-OTRA-SNAPSHOT", nombre="Otra")
        segunda = NominaLinea.objects.filter(empleado=empleado).order_by("periodo__fecha_inicio").last()
        NominaLinea.objects.filter(pk=segunda.pk).update(sucursal_snapshot=otra)

        with self.assertRaisesMessage(ValueError, "snapshot inconsistente"):
            preparar_expediente_isn(self.PERIODO, uuid=cfdi.uuid)

    def test_aplicacion_guarda_politica_y_controles_de_tarifa_en_metadata(self):
        empleado = self._crear_empleado("E-META")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-METADATA-CONTROLES", "96.00")

        expediente = aplicar_expediente_isn(
            preparar_expediente_isn(self.PERIODO, uuid=cfdi.uuid)
        )

        self.assertEqual(expediente.metadata["isn_calculado"], "96.00")
        self.assertEqual(expediente.metadata["diferencia_isn"], "0.00")
        self.assertEqual(expediente.metadata["tolerancia_isn"], "1.00")
        self.assertEqual(expediente.metadata["politica_exenciones"]["32"], "1")

    def test_override_parcial_se_mezcla_con_defaults_y_se_persiste(self):
        empleado = self._crear_empleado("E-POLITICA-PARCIAL")
        self._crear_nomina_completa(((empleado, D("1000.00")),))
        primera = NominaLinea.objects.order_by("periodo__fecha_inicio").first()
        NominaConceptoLinea.objects.create(
            linea=primera,
            tipo=NominaConceptoLinea.TIPO_PERCEPCION,
            codigo_concepto="32",
            nombre="Concepto parcialmente exento",
            importe=D("400.00"),
        )
        cfdi = self._crear_cfdi("CFDI-ISN-POLITICA-PARCIAL", "28.80")

        preview = preparar_expediente_isn(
            self.PERIODO,
            uuid=cfdi.uuid,
            politica_exenciones={"32": D("0.50")},
        )
        expediente = aplicar_expediente_isn(preview)

        self.assertEqual(preview.base_gravada_total, D("1200.00"))
        self.assertEqual(dict(preview.politica_exenciones)["20"], D("1"))
        self.assertIn("exenciones=20:1,22:1,26:1,32:0.5", preview.render())
        self.assertEqual(expediente.metadata["politica_exenciones"]["32"], "0.5")

    def test_comando_exencion_parcial_dry_run_apply_e_idempotencia(self):
        empleado = self._crear_empleado("E-CMD-EXENCION")
        self._crear_nomina_completa(((empleado, D("1000.00")),))
        primera = NominaLinea.objects.order_by("periodo__fecha_inicio").first()
        NominaConceptoLinea.objects.create(
            linea=primera,
            tipo=NominaConceptoLinea.TIPO_PERCEPCION,
            codigo_concepto="32",
            nombre="Parcial",
            importe=D("400.00"),
        )
        cfdi = self._crear_cfdi("CFDI-ISN-CMD-EXENCION", "28.80")
        stdout = StringIO()

        call_command(
            "materializar_isn", periodo="2026-08", uuid=cfdi.uuid,
            exencion=["32=0.50"], stdout=stdout,
        )
        self.assertEqual(ExpedienteISN.objects.count(), 0)
        self.assertIn("base_calculada=1200.00", stdout.getvalue())
        call_command(
            "materializar_isn", periodo="2026-08", uuid=cfdi.uuid,
            exencion=["32=0.50"], apply=True, stdout=StringIO(),
        )
        call_command(
            "materializar_isn", periodo="2026-08", uuid=cfdi.uuid,
            exencion=["32=0.50"], apply=True, stdout=StringIO(),
        )
        self.assertEqual(ExpedienteISN.objects.count(), 1)
        with self.assertRaisesMessage(CommandError, "Conflicto de reintento ISN"):
            call_command(
                "materializar_isn", periodo="2026-08", uuid=cfdi.uuid,
                apply=True, stdout=StringIO(),
            )

    def test_reintento_canoniza_escala_de_exencion_y_rechaza_valor_distinto(self):
        empleado = self._crear_empleado("E-CANON-EXENCION")
        self._crear_nomina_completa(((empleado, D("1000.00")),))
        primera = NominaLinea.objects.order_by("periodo__fecha_inicio").first()
        NominaConceptoLinea.objects.create(
            linea=primera,
            tipo=NominaConceptoLinea.TIPO_PERCEPCION,
            codigo_concepto="32",
            nombre="Parcial canonizable",
            importe=D("400.00"),
        )
        cfdi = self._crear_cfdi("CFDI-ISN-CANON-EXENCION", "28.80")

        preview_primero = preparar_expediente_isn(
            self.PERIODO,
            uuid=cfdi.uuid,
            politica_exenciones={"32": D("0.50")},
        )
        primero = aplicar_expediente_isn(preview_primero)
        preview_reintento = preparar_expediente_isn(
            self.PERIODO,
            uuid=cfdi.uuid,
            politica_exenciones={"32": D("0.5")},
        )
        segundo = aplicar_expediente_isn(preview_reintento)

        self.assertEqual(segundo.pk, primero.pk)
        self.assertEqual(dict(preview_primero.politica_exenciones)["32"], D("0.5"))
        self.assertEqual(
            preview_reintento.politica_exenciones,
            preview_primero.politica_exenciones,
        )
        self.assertEqual(segundo.metadata["politica_exenciones"]["32"], "0.5")

        preview_distinto = preparar_expediente_isn(
            self.PERIODO,
            uuid=cfdi.uuid,
            politica_exenciones={"32": D("0.4")},
        )
        with self.assertRaisesMessage(ValueError, "Conflicto de reintento ISN"):
            aplicar_expediente_isn(preview_distinto)

    def test_comando_rechaza_exenciones_invalidas_sin_escribir(self):
        empleado = self._crear_empleado("E-CMD-EX-INV")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-CMD-EXENCION-INVALIDA")

        for valor in ("32", "=0.5", "32=no", "32=-0.01", "32=1.01"):
            with self.subTest(valor=valor), self.assertRaises(CommandError):
                call_command(
                    "materializar_isn", periodo="2026-08", uuid=cfdi.uuid,
                    exencion=[valor], apply=True, stdout=StringIO(),
                )
        self.assertEqual(ExpedienteISN.objects.count(), 0)

    def test_preparar_sin_uuid_exige_candidato_unico(self):
        empleado = self._crear_empleado("E-CANDIDATO")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        unico = self._crear_cfdi("CFDI-ISN-UNICO")

        preview = preparar_expediente_isn(self.PERIODO)

        self.assertEqual(preview.cfdi.pk, unico.pk)

        self._crear_cfdi("CFDI-ISN-AMBIGUO")
        with self.assertRaisesMessage(ValueError, "unico CFDI candidato"):
            preparar_expediente_isn(self.PERIODO)

    def test_candidato_sin_uuid_prefiltra_antes_de_parsear_xml(self):
        empleado = self._crear_empleado("E-PREFILTRO")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        valido = self._crear_cfdi("CFDI-ISN-PREFILTRO")
        ajeno = self._crear_cfdi("CFDI-AJENO-PREFILTRO")
        CfdiDescargado.objects.filter(pk=ajeno.pk).update(
            rfc_emisor="AAA010101AAA",
            xml_raw="<xml-invalido",
        )

        with patch(
            "reportes.services_isn.extraer_isn_cfdi",
            wraps=extraer_isn_cfdi,
        ) as extraer:
            preview = preparar_expediente_isn(self.PERIODO)

        self.assertEqual(preview.cfdi.pk, valido.pk)
        ids_parseados = {llamada.args[0].pk for llamada in extraer.call_args_list}
        self.assertNotIn(ajeno.pk, ids_parseados)

    def test_apply_crea_expediente_y_linea_por_empleado_incluso_base_cero(self):
        empleado_a = self._crear_empleado("E-APPLY-A")
        empleado_b = self._crear_empleado("E-APPLY-B", Empleado.DEP_PRODUCCION)
        self._crear_nomina_completa(
            ((empleado_a, D("4000.00")), (empleado_b, D("0.00")))
        )
        cfdi = self._crear_cfdi("CFDI-ISN-APPLY")

        preview = preparar_expediente_isn(self.PERIODO, uuid=cfdi.uuid)
        expediente = aplicar_expediente_isn(
            preview,
            base_declarada=D("4000.00"),
        )

        self.assertEqual(expediente.estado, ExpedienteISN.ESTADO_APLICADO)
        self.assertEqual(expediente.revision, 1)
        self.assertEqual(expediente.base_declarada, D("4000.00"))
        lineas = list(expediente.distribuciones.order_by("empleado_id"))
        self.assertEqual(len(lineas), 2)
        self.assertEqual(
            sum((linea.base_gravada for linea in lineas), D("0")),
            D("4000.00"),
        )
        self.assertEqual(
            sum((linea.monto_isn for linea in lineas), D("0")),
            D("96.00"),
        )
        linea_cero = next(
            linea for linea in lineas if linea.empleado_id == empleado_b.id
        )
        self.assertEqual(linea_cero.base_gravada, D("0.00"))
        self.assertEqual(linea_cero.monto_isn, D("0.00"))
        self.assertEqual(linea_cero.area_codigo, Empleado.DEP_PRODUCCION)
        self.assertEqual(linea_cero.sucursal_id, empleado_b.sucursal_ref_id)

    def test_reaplicar_mismo_uuid_es_idempotente(self):
        empleado = self._crear_empleado("E-IDEMPOTENTE")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-IDEMPOTENTE")
        preview = preparar_expediente_isn(self.PERIODO, uuid=cfdi.uuid)

        primero = aplicar_expediente_isn(preview)
        segundo = aplicar_expediente_isn(preview)

        self.assertEqual(segundo.pk, primero.pk)
        self.assertEqual(ExpedienteISN.objects.count(), 1)
        self.assertEqual(DistribucionISNEmpleado.objects.count(), 1)

    def test_reintento_enriquece_base_declarada_conciliada_antes_ausente(self):
        empleado = self._crear_empleado("E-ENRIQUECIMIENTO")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-ENRIQUECIMIENTO")
        original = aplicar_expediente_isn(
            preparar_expediente_isn(self.PERIODO, uuid=cfdi.uuid)
        )
        aplicado_en = original.aplicado_en

        enriquecido = aplicar_expediente_isn(
            preparar_expediente_isn(
                self.PERIODO,
                uuid=cfdi.uuid,
                base_declarada=D("4000.01"),
            )
        )

        enriquecido.refresh_from_db()
        self.assertEqual(enriquecido.pk, original.pk)
        self.assertEqual(enriquecido.estado, ExpedienteISN.ESTADO_APLICADO)
        self.assertEqual(enriquecido.aplicado_en, aplicado_en)
        self.assertEqual(enriquecido.base_declarada, D("4000.01"))
        self.assertEqual(enriquecido.metadata["diferencia_base"], "0.01")
        self.assertEqual(ExpedienteISN.objects.count(), 1)

        with self.assertRaisesMessage(ValueError, "base declarada"):
            aplicar_expediente_isn(
                preparar_expediente_isn(
                    self.PERIODO,
                    uuid=cfdi.uuid,
                    base_declarada=D("4000.00"),
                )
            )
        enriquecido.refresh_from_db()
        self.assertEqual(enriquecido.base_declarada, D("4000.01"))

    def test_reintento_discrepante_no_degrada_aplicado(self):
        empleado = self._crear_empleado("E-REINT-DISC")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-REINTENTO-DISCREPANTE")
        original = aplicar_expediente_isn(
            preparar_expediente_isn(self.PERIODO, uuid=cfdi.uuid)
        )

        with self.assertRaisesMessage(ValueError, "Conflicto de reintento ISN"):
            aplicar_expediente_isn(
                preparar_expediente_isn(
                    self.PERIODO,
                    uuid=cfdi.uuid,
                    base_declarada=D("4000.02"),
                )
            )

        original.refresh_from_db()
        self.assertEqual(original.estado, ExpedienteISN.ESTADO_APLICADO)
        self.assertIsNone(original.base_declarada)
        self.assertEqual(ExpedienteISN.objects.count(), 1)

    def test_reintento_ignora_transferencia_posterior_y_conserva_snapshot(self):
        empleado = self._crear_empleado("E-NOMINA-MUTADA")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-NOMINA-MUTADA")
        original = aplicar_expediente_isn(
            preparar_expediente_isn(self.PERIODO, uuid=cfdi.uuid)
        )
        empleado.departamento = Empleado.DEP_PRODUCCION
        empleado.save(update_fields={"departamento"})

        reintento = aplicar_expediente_isn(
            preparar_expediente_isn(self.PERIODO, uuid=cfdi.uuid)
        )

        original.refresh_from_db()
        self.assertEqual(reintento.pk, original.pk)
        self.assertEqual(original.base_gravada_calculada, D("4000.00"))
        self.assertEqual(
            original.distribuciones.get().area_codigo,
            Empleado.DEP_VENTAS,
        )

    def test_aplicacion_toma_lock_asesor_estable_del_periodo(self):
        empleado = self._crear_empleado("E-LOCK-ASESOR")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-LOCK-ASESOR")
        preview = preparar_expediente_isn(self.PERIODO, uuid=cfdi.uuid)

        with CaptureQueriesContext(connection) as queries:
            aplicar_expediente_isn(preview)

        locks = [
            query["sql"]
            for query in queries.captured_queries
            if "pg_advisory_xact_lock" in query["sql"]
        ]
        self.assertEqual(len(locks), 1)
        self.assertIn("202608", locks[0])

    def test_tolerancia_de_un_centavo_conserva_estado_aplicado(self):
        empleado = self._crear_empleado("E-TOLERANCIA")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-TOLERANCIA")

        preview = preparar_expediente_isn(
            self.PERIODO,
            uuid=cfdi.uuid,
            base_declarada=D("4000.01"),
        )
        expediente = aplicar_expediente_isn(preview)

        self.assertEqual(preview.diferencia_base, D("0.01"))
        self.assertEqual(preview.estado_previsto, ExpedienteISN.ESTADO_APLICADO)
        self.assertEqual(expediente.estado, ExpedienteISN.ESTADO_APLICADO)

    def test_cfdi_correctivo_crea_revision_y_reemplaza_sin_borrar_aplicado_en(self):
        empleado = self._crear_empleado("E-CORRECTIVO")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi_original = self._crear_cfdi("CFDI-ISN-ORIGINAL", "96.00")
        original = aplicar_expediente_isn(
            preparar_expediente_isn(self.PERIODO, uuid=cfdi_original.uuid)
        )
        aplicado_en_original = original.aplicado_en
        cfdi_correctivo = self._crear_cfdi("CFDI-ISN-CORRECTIVO", "97.00")

        correctivo = aplicar_expediente_isn(
            preparar_expediente_isn(self.PERIODO, uuid=cfdi_correctivo.uuid)
        )

        original.refresh_from_db()
        self.assertEqual(original.estado, ExpedienteISN.ESTADO_REEMPLAZADO)
        self.assertEqual(original.aplicado_en, aplicado_en_original)
        self.assertEqual(correctivo.revision, 2)
        self.assertEqual(correctivo.estado, ExpedienteISN.ESTADO_APLICADO)
        self.assertEqual(correctivo.importe_pagado, D("97.00"))
        self.assertEqual(ExpedienteISN.objects.count(), 2)

    def test_discrepancia_material_no_desplaza_aplicado_previo(self):
        empleado = self._crear_empleado("E-DISCREPANCIA")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi_original = self._crear_cfdi("CFDI-ISN-APLICADO-PREVIO")
        original = aplicar_expediente_isn(
            preparar_expediente_isn(self.PERIODO, uuid=cfdi_original.uuid)
        )
        cfdi_discrepante = self._crear_cfdi("CFDI-ISN-DISCREPANTE", "110.00")
        preview = preparar_expediente_isn(
            self.PERIODO,
            uuid=cfdi_discrepante.uuid,
            base_declarada=D("4000.02"),
        )

        discrepante = aplicar_expediente_isn(preview)

        original.refresh_from_db()
        self.assertEqual(original.estado, ExpedienteISN.ESTADO_APLICADO)
        self.assertEqual(discrepante.estado, ExpedienteISN.ESTADO_DISCREPANCIA)
        self.assertIsNone(discrepante.aplicado_en)
        self.assertEqual(discrepante.distribuciones.count(), 1)
        self.assertEqual(
            discrepante.distribuciones.aggregate(total=Sum("monto_isn"))["total"],
            D("110.00"),
        )
        stdout = StringIO()
        call_command(
            "materializar_isn",
            periodo="2026-08",
            uuid=cfdi_discrepante.uuid,
            base_declarada=D("4000.02"),
            apply=True,
            stdout=stdout,
        )
        self.assertIn(
            f"DISCREPANCIA expediente={discrepante.pk}",
            stdout.getvalue(),
        )
        self.assertNotIn(
            f"APLICADO expediente={discrepante.pk}",
            stdout.getvalue(),
        )
        self.assertEqual(ExpedienteISN.objects.count(), 2)

    def test_diferencia_historica_aceptada_aplica_pago_y_conserva_observacion(self):
        empleado = self._crear_empleado("E-HIST-OBS")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-HISTORICO-OBSERVADO", "110.00")
        preview = preparar_expediente_isn(self.PERIODO, uuid=cfdi.uuid)

        expediente = aplicar_expediente_isn(
            preview,
            aceptar_diferencia_isn=True,
            motivo_diferencia_isn=(
                "Regularizacion historica: CFDI pagado sin base declarada disponible."
            ),
        )
        reintento = aplicar_expediente_isn(
            preview,
            aceptar_diferencia_isn=True,
            motivo_diferencia_isn=(
                "Regularizacion historica: CFDI pagado sin base declarada disponible."
            ),
        )

        self.assertEqual(reintento.pk, expediente.pk)
        self.assertEqual(ExpedienteISN.objects.count(), 1)
        self.assertEqual(expediente.estado, ExpedienteISN.ESTADO_APLICADO)
        self.assertIsNotNone(expediente.aplicado_en)
        self.assertTrue(expediente.metadata["diferencia_isn_aceptada"])
        self.assertEqual(expediente.metadata["diferencia_isn"], "14.00")
        self.assertIn("sin base declarada", expediente.metadata["motivo_diferencia_isn"])
        self.assertEqual(
            expediente.distribuciones.aggregate(total=Sum("monto_isn"))["total"],
            D("110.00"),
        )

    def test_aceptar_diferencia_historica_exige_motivo_explicito(self):
        empleado = self._crear_empleado("E-HIST-SIN-MOT")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-HISTORICO-SIN-MOTIVO", "110.00")
        preview = preparar_expediente_isn(self.PERIODO, uuid=cfdi.uuid)

        with self.assertRaisesMessage(ValueError, "motivo"):
            aplicar_expediente_isn(preview, aceptar_diferencia_isn=True)

        self.assertEqual(ExpedienteISN.objects.count(), 0)

    def test_comando_aplica_diferencia_historica_solo_con_bandera_y_motivo(self):
        empleado = self._crear_empleado("E-CMD-HIST-OBS")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-CMD-HISTORICO-OBSERVADO", "110.00")
        stdout = StringIO()

        call_command(
            "materializar_isn",
            periodo="2026-08",
            uuid=cfdi.uuid,
            apply=True,
            aceptar_diferencia_isn=True,
            motivo_diferencia_isn="CFDI historico pagado; base estatal no disponible.",
            stdout=stdout,
        )

        expediente = ExpedienteISN.objects.get(uuid=cfdi.uuid)
        self.assertEqual(expediente.estado, ExpedienteISN.ESTADO_APLICADO)
        self.assertIn(f"APLICADO expediente={expediente.pk}", stdout.getvalue())

    def test_comando_reporta_estado_real_del_expediente(self):
        empleado = self._crear_empleado("E-ESTADO-COMANDO")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi_original = self._crear_cfdi("CFDI-ISN-COMANDO-ORIGINAL")
        original = aplicar_expediente_isn(
            preparar_expediente_isn(self.PERIODO, uuid=cfdi_original.uuid)
        )
        cfdi_correctivo = self._crear_cfdi("CFDI-ISN-COMANDO-CORRECTIVO")
        aplicar_expediente_isn(
            preparar_expediente_isn(self.PERIODO, uuid=cfdi_correctivo.uuid)
        )
        original.refresh_from_db()
        self.assertEqual(original.estado, ExpedienteISN.ESTADO_REEMPLAZADO)
        stdout = StringIO()

        call_command(
            "materializar_isn",
            periodo="2026-08",
            uuid=cfdi_original.uuid,
            apply=True,
            stdout=stdout,
        )

        self.assertIn(f"REEMPLAZADO expediente={original.pk}", stdout.getvalue())
        self.assertNotIn(f"APLICADO expediente={original.pk}", stdout.getvalue())

    def test_cfdi_cancelado_despues_del_preview_aborta_sin_escribir(self):
        empleado = self._crear_empleado("E-CANCELADO")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-CANCELADO")
        preview = preparar_expediente_isn(self.PERIODO, uuid=cfdi.uuid)
        CfdiDescargado.objects.filter(pk=cfdi.pk).update(estatus="CANCELADO")

        with self.assertRaises(ValueError):
            aplicar_expediente_isn(preview)

        self.assertEqual(ExpedienteISN.objects.count(), 0)
        self.assertEqual(DistribucionISNEmpleado.objects.count(), 0)

    def test_cfdi_modificado_despues_del_preview_aborta_sin_escribir(self):
        empleado = self._crear_empleado("E-CFDI-CAMBIADO")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-CAMBIADO")
        preview = preparar_expediente_isn(self.PERIODO, uuid=cfdi.uuid)
        xml_cambiado = cfdi.xml_raw.replace('Importe="96.00"', 'Importe="97.00"')
        CfdiDescargado.objects.filter(pk=cfdi.pk).update(xml_raw=xml_cambiado)

        with self.assertRaisesMessage(ValueError, "cambio"):
            aplicar_expediente_isn(preview)

        self.assertEqual(ExpedienteISN.objects.count(), 0)

    def test_nomina_parcial_despues_del_preview_aborta_antes_de_escribir(self):
        empleado = self._crear_empleado("E-NOMINA-PARCIAL")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-NOMINA-PARCIAL")
        preview = preparar_expediente_isn(self.PERIODO, uuid=cfdi.uuid)
        NominaLinea.objects.filter(
            empleado=empleado,
            periodo__fecha_inicio=date(2026, 8, 16),
        ).get().conceptos.all().delete()

        with self.assertRaisesMessage(ValueError, "conceptos de percepcion"):
            aplicar_expediente_isn(preview)

        self.assertEqual(ExpedienteISN.objects.count(), 0)
        self.assertEqual(DistribucionISNEmpleado.objects.count(), 0)

    def test_nomina_incompleta_falla_antes_de_escribir(self):
        empleado = self._crear_empleado("E-INCOMPLETO")
        periodo = NominaPeriodo.objects.create(
            fecha_inicio=date(2026, 8, 1),
            fecha_fin=date(2026, 8, 15),
            estatus=NominaPeriodo.ESTATUS_CERRADA,
            tipo_periodo=NominaPeriodo.TIPO_QUINCENAL,
        )
        NominaLinea.objects.create(periodo=periodo, empleado=empleado)
        cfdi = self._crear_cfdi("CFDI-ISN-INCOMPLETO")

        with self.assertRaises(ValueError):
            preparar_expediente_isn(self.PERIODO, uuid=cfdi.uuid)

        self.assertEqual(ExpedienteISN.objects.count(), 0)
        self.assertEqual(DistribucionISNEmpleado.objects.count(), 0)

    def test_comando_rechaza_base_declarada_no_decimal_sin_traceback(self):
        with self.assertRaisesMessage(CommandError, "numero decimal"):
            call_command(
                "materializar_isn",
                "--periodo",
                "2026-08",
                "--base-declarada",
                "no-es-decimal",
            )

    def test_base_declarada_rechaza_valores_no_representables_sin_escribir(self):
        empleado = self._crear_empleado("E-BASE-INVALIDA")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-BASE-INVALIDA")
        casos = (
            ("1e999999", "maximo"),
            ("NaN", "finita"),
            ("Infinity", "finita"),
            ("1.001", "dos decimales"),
            ("1000000000000.00", "maximo"),
        )

        for valor, mensaje in casos:
            with self.subTest(valor=valor, flujo="servicio-dry-run"):
                with self.assertRaisesMessage(ValueError, mensaje):
                    preparar_expediente_isn(
                        self.PERIODO,
                        uuid=cfdi.uuid,
                        base_declarada=D(valor),
                    )
                self.assertEqual(ExpedienteISN.objects.count(), 0)

            preview = preparar_expediente_isn(self.PERIODO, uuid=cfdi.uuid)
            with self.subTest(valor=valor, flujo="servicio-apply"):
                with self.assertRaisesMessage(ValueError, mensaje):
                    aplicar_expediente_isn(preview, base_declarada=D(valor))
                self.assertEqual(ExpedienteISN.objects.count(), 0)
                self.assertEqual(DistribucionISNEmpleado.objects.count(), 0)

            for aplicar in (False, True):
                flujo = "cli-apply" if aplicar else "cli-dry-run"
                argumentos = [
                    "--periodo",
                    "2026-08",
                    "--uuid",
                    cfdi.uuid,
                    "--base-declarada",
                    valor,
                ]
                if aplicar:
                    argumentos.append("--apply")
                with self.subTest(valor=valor, flujo=flujo):
                    with self.assertRaisesMessage(CommandError, mensaje):
                        call_command("materializar_isn", *argumentos)
                    self.assertEqual(ExpedienteISN.objects.count(), 0)
                    self.assertEqual(DistribucionISNEmpleado.objects.count(), 0)

    def test_base_declarada_acepta_maximo_representable(self):
        empleado = self._crear_empleado("E-BASE-MAXIMA")
        self._crear_nomina_completa(((empleado, D("4000.00")),))
        cfdi = self._crear_cfdi("CFDI-ISN-BASE-MAXIMA")

        preview = preparar_expediente_isn(
            self.PERIODO,
            uuid=cfdi.uuid,
            base_declarada=D("999999999999.99"),
        )

        self.assertEqual(preview.base_declarada, D("999999999999.99"))
        self.assertEqual(ExpedienteISN.objects.count(), 0)


class ISNConcurrencyTests(TransactionTestCase):
    PERIODO = date(2026, 8, 1)

    def _crear_cfdi(self, uuid, importe):
        xml = f"""<cfdi:Comprobante xmlns:cfdi="http://www.sat.gob.mx/cfd/4">
          <cfdi:Conceptos>
            <cfdi:Concepto NoIdentificacion="202608 2-003"
              Descripcion="Impuesto sobre nomina" Importe="{importe}" />
          </cfdi:Conceptos>
        </cfdi:Comprobante>"""
        return CfdiDescargado.objects.create(
            uuid=uuid,
            rfc_emisor="GES8101015I7",
            rfc_receptor="GEF211230KR2",
            subtotal=D(importe),
            total=D(importe),
            tipo_comprobante="I",
            tipo_cfdi=CfdiDescargado.TIPO_RECIBIDO,
            fecha_emision=datetime(2026, 9, 17, tzinfo=UTC),
            estatus="VIGENTE",
            xml_raw=xml,
        )

    def setUp(self):
        sucursal = Sucursal.objects.create(codigo="S-CONC", nombre="Concurrente")
        empleado = Empleado.objects.create(
            codigo="E-CONC",
            nombre="Empleado concurrente",
            departamento=Empleado.DEP_VENTAS,
            sucursal_ref=sucursal,
        )
        for inicio, fin, estatus in (
            (date(2026, 8, 1), date(2026, 8, 15), NominaPeriodo.ESTATUS_CERRADA),
            (date(2026, 8, 16), date(2026, 8, 31), NominaPeriodo.ESTATUS_PAGADA),
        ):
            periodo = NominaPeriodo.objects.create(
                fecha_inicio=inicio,
                fecha_fin=fin,
                estatus=estatus,
                tipo_periodo=NominaPeriodo.TIPO_QUINCENAL,
            )
            importe = D("4000.00") if inicio.day == 1 else D("0.00")
            linea = NominaLinea.objects.create(
                periodo=periodo,
                empleado=empleado,
                salario_base=importe,
            )
            NominaConceptoLinea.objects.create(
                linea=linea,
                tipo=NominaConceptoLinea.TIPO_PERCEPCION,
                codigo_concepto="1",
                nombre="Sueldo",
                importe=importe,
            )

    def test_correctivos_simultaneos_crean_revisiones_secuenciales(self):
        original_cfdi = self._crear_cfdi("CFDI-CONC-ORIGINAL", "96.00")
        aplicar_expediente_isn(
            preparar_expediente_isn(self.PERIODO, uuid=original_cfdi.uuid)
        )
        previews = [
            preparar_expediente_isn(
                self.PERIODO,
                uuid=self._crear_cfdi(f"CFDI-CONC-{indice}", importe).uuid,
            )
            for indice, importe in ((1, "97.00"), (2, "95.00"))
        ]
        barrera = threading.Barrier(2)
        resultados = []
        errores = []

        def aplicar(preview):
            close_old_connections()
            try:
                barrera.wait(timeout=5)
                expediente = aplicar_expediente_isn(preview)
                resultados.append(expediente.pk)
            except Exception as exc:
                errores.append(exc)
            finally:
                close_old_connections()

        hilos = [
            threading.Thread(target=aplicar, args=(preview,))
            for preview in previews
        ]
        for hilo in hilos:
            hilo.start()
        for hilo in hilos:
            hilo.join(timeout=10)

        self.assertFalse(any(hilo.is_alive() for hilo in hilos))
        self.assertFalse(errores, errores)
        self.assertEqual(len(resultados), 2)
        expedientes = list(ExpedienteISN.objects.order_by("revision"))
        self.assertEqual([item.revision for item in expedientes], [1, 2, 3])
        self.assertEqual(
            sum(item.estado == ExpedienteISN.ESTADO_APLICADO for item in expedientes),
            1,
        )


class ISNModelTests(TestCase):
    def _crear_cfdi(self, uuid):
        return CfdiDescargado.objects.create(
            uuid=uuid,
            rfc_emisor="GES8101015I7",
            rfc_receptor="GEF211230KR2",
            subtotal=D("100.00"),
            total=D("100.00"),
            tipo_comprobante="I",
            tipo_cfdi=CfdiDescargado.TIPO_RECIBIDO,
            fecha_emision=timezone.now(),
        )

    def _datos_expediente(self, *, cfdi, **overrides):
        datos = {
            "periodo": date(2026, 8, 1),
            "revision": 1,
            "uuid": "A",
            "cfdi": cfdi,
            "importe_pagado": D("100.00"),
            "base_gravada_calculada": D("4000.00"),
            "estado": ExpedienteISN.ESTADO_APLICADO,
            "aplicado_en": timezone.now(),
        }
        datos.update(overrides)
        return datos

    def _crear_expediente(self, *, cfdi, **overrides):
        return ExpedienteISN.objects.create(
            **self._datos_expediente(cfdi=cfdi, **overrides)
        )

    def test_solo_hay_un_expediente_aplicado_por_periodo(self):
        self._crear_expediente(cfdi=self._crear_cfdi("CFDI-A"))

        with self.assertRaises(IntegrityError), transaction.atomic():
            self._crear_expediente(
                cfdi=self._crear_cfdi("CFDI-B"),
                uuid="B",
                revision=2,
            )

    def test_empleado_no_se_duplica_en_un_expediente(self):
        sucursal = Sucursal.objects.create(codigo="S1", nombre="Sucursal 1")
        empleado = Empleado.objects.create(codigo="E1", nombre="Empleado 1")
        expediente = self._crear_expediente(cfdi=self._crear_cfdi("CFDI-C"))
        datos = {
            "expediente": expediente,
            "empleado": empleado,
            "base_gravada": D("4000.00"),
            "monto_isn": D("100.00"),
            "area_codigo": "VENTAS",
            "sucursal": sucursal,
        }
        DistribucionISNEmpleado.objects.create(**datos)

        with self.assertRaises(IntegrityError), transaction.atomic():
            DistribucionISNEmpleado.objects.create(**datos)

    def test_periodo_debe_ser_el_primer_dia_del_mes(self):
        datos = self._datos_expediente(
            cfdi=self._crear_cfdi("CFDI-PERIODO"),
            periodo=date(2026, 8, 15),
        )

        with self.assertRaises(IntegrityError), transaction.atomic():
            ExpedienteISN.objects.create(**datos)

    def test_revision_debe_ser_mayor_o_igual_a_uno(self):
        datos = self._datos_expediente(
            cfdi=self._crear_cfdi("CFDI-REVISION"),
            revision=0,
        )

        with self.assertRaises(IntegrityError), transaction.atomic():
            ExpedienteISN.objects.create(**datos)

    def test_importe_pagado_debe_ser_positivo(self):
        datos = self._datos_expediente(
            cfdi=self._crear_cfdi("CFDI-IMPORTE"),
            importe_pagado=D("0.00"),
        )

        with self.assertRaises(IntegrityError), transaction.atomic():
            ExpedienteISN.objects.create(**datos)

    def test_bases_del_expediente_no_admiten_negativos(self):
        casos = (
            ("base_gravada_calculada", "CFDI-BASE-CALCULADA"),
            ("base_declarada", "CFDI-BASE-DECLARADA"),
        )
        for revision, (campo, cfdi_uuid) in enumerate(casos, start=1):
            with self.subTest(campo=campo):
                datos = self._datos_expediente(
                    cfdi=self._crear_cfdi(cfdi_uuid),
                    uuid=cfdi_uuid,
                    revision=revision,
                    estado=ExpedienteISN.ESTADO_VALIDO,
                    aplicado_en=None,
                    **{campo: D("-0.01")},
                )
                with self.assertRaises(IntegrityError), transaction.atomic():
                    ExpedienteISN.objects.create(**datos)

    def test_estado_debe_ser_un_valor_permitido(self):
        datos = self._datos_expediente(
            cfdi=self._crear_cfdi("CFDI-ESTADO"),
            estado="INVENTADO",
            aplicado_en=None,
        )

        with self.assertRaises(IntegrityError), transaction.atomic():
            ExpedienteISN.objects.create(**datos)

    def test_estados_aplicados_exigen_fecha_de_aplicacion(self):
        for revision, estado in enumerate(
            (ExpedienteISN.ESTADO_APLICADO, ExpedienteISN.ESTADO_REEMPLAZADO),
            start=1,
        ):
            with self.subTest(estado=estado):
                datos = self._datos_expediente(
                    cfdi=self._crear_cfdi(f"CFDI-{estado}-SIN-FECHA"),
                    revision=revision,
                    estado=estado,
                    aplicado_en=None,
                )
                with self.assertRaises(IntegrityError), transaction.atomic():
                    ExpedienteISN.objects.create(**datos)

    def test_estados_sin_aplicacion_rechazan_fecha(self):
        for revision, estado in enumerate(
            (ExpedienteISN.ESTADO_VALIDO, ExpedienteISN.ESTADO_DISCREPANCIA),
            start=1,
        ):
            with self.subTest(estado=estado):
                datos = self._datos_expediente(
                    cfdi=self._crear_cfdi(f"CFDI-{estado}-CON-FECHA"),
                    revision=revision,
                    estado=estado,
                )
                with self.assertRaises(IntegrityError), transaction.atomic():
                    ExpedienteISN.objects.create(**datos)

    def test_reemplazado_conserva_fecha_de_aplicacion(self):
        expediente = self._crear_expediente(
            cfdi=self._crear_cfdi("CFDI-REEMPLAZADO-CON-FECHA")
        )
        aplicado_en = expediente.aplicado_en

        expediente.estado = ExpedienteISN.ESTADO_REEMPLAZADO
        try:
            with transaction.atomic():
                expediente.save(update_fields={"estado"})
        except IntegrityError:
            self.fail("REEMPLAZADO debe conservar la fecha de aplicación")

        expediente.refresh_from_db()
        self.assertEqual(expediente.estado, ExpedienteISN.ESTADO_REEMPLAZADO)
        self.assertEqual(expediente.aplicado_en, aplicado_en)

    def test_distribucion_no_admite_montos_negativos(self):
        sucursal = Sucursal.objects.create(codigo="S2", nombre="Sucursal 2")
        expediente = self._crear_expediente(cfdi=self._crear_cfdi("CFDI-DISTRIBUCION"))
        for numero, campo in enumerate(("base_gravada", "monto_isn"), start=1):
            with self.subTest(campo=campo):
                empleado = Empleado.objects.create(
                    codigo=f"E2-{numero}",
                    nombre=f"Empleado {numero}",
                )
                datos = {
                    "expediente": expediente,
                    "empleado": empleado,
                    "base_gravada": D("100.00"),
                    "monto_isn": D("10.00"),
                    "area_codigo": "VENTAS",
                    "sucursal": sucursal,
                }
                invalidos = {**datos, campo: D("-0.01")}
                with self.assertRaises(IntegrityError), transaction.atomic():
                    DistribucionISNEmpleado.objects.create(**invalidos)

    def test_uuid_se_sincroniza_desde_el_cfdi(self):
        cfdi = self._crear_cfdi("CFDI-UUID-CANONICO")

        expediente = self._crear_expediente(cfdi=cfdi, uuid="UUID-DIVERGENTE")

        expediente.refresh_from_db()
        self.assertEqual(expediente.uuid, cfdi.uuid)

    def test_update_fields_cfdi_explicito_persiste_cfdi_y_uuid_como_pareja(self):
        cfdi_a = self._crear_cfdi("CFDI-PAREJA-A")
        cfdi_b = self._crear_cfdi("CFDI-PAREJA-B")
        expediente = self._crear_expediente(cfdi=cfdi_a)

        expediente.cfdi = cfdi_b
        expediente.save(update_fields={"cfdi"})

        expediente.refresh_from_db()
        self.assertEqual(expediente.cfdi_id, cfdi_b.pk)
        self.assertEqual(expediente.uuid, expediente.cfdi.uuid)

    def test_update_fields_cfdi_id_explicito_persiste_pareja(self):
        cfdi_a = self._crear_cfdi("CFDI-ID-PAREJA-A")
        cfdi_b = self._crear_cfdi("CFDI-ID-PAREJA-B")
        expediente = self._crear_expediente(cfdi=cfdi_a)

        expediente.cfdi_id = cfdi_b.pk
        expediente.save(update_fields={"cfdi_id"})

        expediente.refresh_from_db()
        self.assertEqual(expediente.cfdi_id, cfdi_b.pk)
        self.assertEqual(expediente.uuid, expediente.cfdi.uuid)

    def test_update_fields_metadata_ignora_cfdi_y_uuid_incidentales(self):
        cfdi_a = self._crear_cfdi("CFDI-METADATA-A")
        cfdi_b = self._crear_cfdi("CFDI-METADATA-B")
        expediente = self._crear_expediente(cfdi=cfdi_a)

        expediente.cfdi = cfdi_b
        expediente.uuid = "UUID-INCIDENTAL"
        expediente.metadata = {"revision": "parcial"}
        expediente.save(update_fields={"metadata"})

        expediente.refresh_from_db()
        self.assertEqual(expediente.cfdi_id, cfdi_a.pk)
        self.assertEqual(expediente.uuid, cfdi_a.uuid)
        self.assertEqual(expediente.metadata, {"revision": "parcial"})

    def test_update_fields_uuid_aislado_se_rechaza_sin_divergir(self):
        cfdi = self._crear_cfdi("CFDI-UUID-AISLADO")
        expediente = self._crear_expediente(cfdi=cfdi)
        expediente.uuid = "UUID-AISLADO"

        with self.assertRaisesMessage(
            ValueError,
            "uuid solo puede actualizarse junto con cfdi",
        ):
            expediente.save(update_fields={"uuid"})

        expediente.refresh_from_db()
        self.assertEqual(expediente.uuid, expediente.cfdi.uuid)

    def test_update_fields_vacio_es_no_op(self):
        cfdi_a = self._crear_cfdi("CFDI-NO-OP-A")
        cfdi_b = self._crear_cfdi("CFDI-NO-OP-B")
        expediente = self._crear_expediente(cfdi=cfdi_a)
        expediente.cfdi = cfdi_b
        expediente.uuid = "UUID-NO-OP"
        expediente.metadata = {"no": "persistir"}

        with self.assertNumQueries(0):
            expediente.save(update_fields=[])

        expediente.refresh_from_db()
        self.assertEqual(expediente.cfdi_id, cfdi_a.pk)
        self.assertEqual(expediente.uuid, cfdi_a.uuid)
        self.assertEqual(expediente.metadata, {})

    def test_cfdi_de_un_expediente_esta_protegido(self):
        cfdi = self._crear_cfdi("CFDI-PROTEGIDO")
        self._crear_expediente(
            cfdi=cfdi,
            estado=ExpedienteISN.ESTADO_VALIDO,
            aplicado_en=None,
        )

        with self.assertRaises(ProtectedError):
            cfdi.delete()


# ---------------------------------------------------------------------------
# Tests de reparto histórico en ISN
# ---------------------------------------------------------------------------

import hashlib as _hashlib

from reportes.services_reparto_nomina_documentado import firma_linea_reparto as _firma


PERIODO_NOV = date(2026, 11, 1)
_XML_NOV = """<?xml version="1.0" encoding="UTF-8"?>
<cfdi:Comprobante xmlns:cfdi="http://www.sat.gob.mx/cfd/4">
  <cfdi:Conceptos>
    <cfdi:Concepto NoIdentificacion="202611 2-003"
      Descripcion="Impuesto sobre nomina" Importe="{importe}" />
  </cfdi:Conceptos>
</cfdi:Comprobante>
"""


def _cfdi_nov(uuid, importe="17245.00"):
    xml = _XML_NOV.format(importe=importe)
    return CfdiDescargado.objects.create(
        uuid=uuid, rfc_emisor="GES8101015I7", rfc_receptor="GEF211230KR2",
        subtotal=D(importe), total=D(importe), tipo_comprobante="I",
        tipo_cfdi=CfdiDescargado.TIPO_RECIBIDO,
        fecha_emision=datetime(2026, 12, 5, tzinfo=UTC),
        estatus="VIGENTE", xml_raw=xml,
    )


def _periodos_nov():
    p1 = NominaPeriodo.objects.create(
        fecha_inicio=date(2026, 11, 1), fecha_fin=date(2026, 11, 15),
        estatus=NominaPeriodo.ESTATUS_CERRADA, tipo_periodo=NominaPeriodo.TIPO_QUINCENAL,
    )
    p2 = NominaPeriodo.objects.create(
        fecha_inicio=date(2026, 11, 16), fecha_fin=date(2026, 11, 30),
        estatus=NominaPeriodo.ESTATUS_PAGADA, tipo_periodo=NominaPeriodo.TIPO_QUINCENAL,
    )
    return p1, p2


def _linea_normal(periodo, empleado, importe):
    linea = NominaLinea.objects.create(periodo=periodo, empleado=empleado, salario_base=importe)
    NominaConceptoLinea.objects.create(
        linea=linea, tipo=NominaConceptoLinea.TIPO_PERCEPCION,
        codigo_concepto="1", nombre="Sueldo", importe=importe,
    )
    return linea


def _linea_historica(periodo, empleado, importe):
    linea = NominaLinea.objects.create(
        periodo=periodo, empleado=empleado, salario_base=importe,
        sucursal_snapshot=None, departamento_snapshot="VENTAS",
        puesto_operativo_snapshot="CAJAS", nivel_organizacional_snapshot="COLABORADOR",
        snapshot_origen=NominaLinea.SNAPSHOT_HISTORICA,
    )
    NominaConceptoLinea.objects.create(
        linea=linea, tipo=NominaConceptoLinea.TIPO_PERCEPCION,
        codigo_concepto="1", nombre="Sueldo", importe=importe,
    )
    return linea


def _cargas_rcv(linea, prefijo="M202611:"):
    for col, imp in (("AV", D("10")), ("AX", D("5")), ("BB", D("3"))):
        NominaConceptoLinea.objects.create(
            linea=linea, tipo="OBLIGACION",
            codigo_concepto=f"{prefijo}{col}", nombre=col, importe=imp,
        )


def _soporte_reparto(lineas, porcentajes, *, user, empleado_id):
    contenido = f"soporte-{empleado_id}".encode("utf-8")
    archivo_hash = _hashlib.sha256(contenido).hexdigest()
    importacion = NominaImportacion.objects.create(
        archivo_nombre=f"soporte-{empleado_id}.pdf", archivo_hash=archivo_hash,
        archivo_contenido=contenido, periodo=lineas[-1].periodo,
        estatus=NominaImportacion.ESTATUS_SOPORTE, resumen={},
    )
    for linea in lineas:
        linea.refresh_from_db()
    datos = {
        "version": 1, "periodo": "2026-11", "empleado_id": empleado_id,
        "lineas": {str(l.pk): _firma(l) for l in lineas},
        "sucursales": {str(sid): str(pct) for sid, pct in porcentajes.items()},
        "autorizacion": {
            "source": "mcp__codex_app__read_thread",
            "thread_id": "t-isn-test", "turn_id": "turno-isn",
            "message_id": "m-isn", "answer": "autorizado",
            "scope": "reparto_isn_noviembre",
        },
    }
    audit = AuditLog.objects.create(
        action="DOCUMENT", model="rrhh.NominaImportacion",
        object_id=str(importacion.pk), user=user,
        payload={"reparto": datos, "source_sha256": archivo_hash},
    )
    importacion.resumen = {"repartos_historicos_sucursal": [
        {"soporte_audit_id": audit.pk, "datos": datos},
    ]}
    importacion.save(update_fields=["resumen"])
    return importacion, audit


class ISNRepartoHistoricoTests(TestCase):
    """ISN con reparto histórico documentado (empleado sin sucursal_snapshot)."""

    def setUp(self):
        self.user = get_user_model().objects.create_user(username="dg-isn-reparto")
        self.matriz = Sucursal.objects.create(codigo="MATRIZ-ISN", nombre="Matriz ISN")
        self.bamoa = Sucursal.objects.create(codigo="BAMOA-ISN", nombre="Bamoa ISN")
        # Empleado normal (ancla): tiene sucursal snapshot
        self.emp_normal = Empleado.objects.create(
            codigo="E-NORMAL-ISN", nombre="Normal", departamento="VENTAS",
            sucursal_ref=self.matriz,
        )
        # Empleado con reparto histórico 50/50
        self.emp_reparto = Empleado.objects.create(
            codigo="E-REPARTO-ISN", nombre="Luis Daniel", departamento="VENTAS",
            sucursal_ref=self.matriz,
        )
        self.p1, self.p2 = _periodos_nov()

    def _preparar_nomina_con_reparto(self, base_normal=D("100.00"), base_reparto=D("100.01")):
        """Nómina de noviembre con un empleado normal y uno con reparto 50/50."""
        _linea_normal(self.p1, self.emp_normal, base_normal)
        _linea_normal(self.p2, self.emp_normal, D("0.00"))
        l1 = _linea_historica(self.p1, self.emp_reparto, base_reparto)
        l2 = _linea_historica(self.p2, self.emp_reparto, D("0.00"))
        _cargas_rcv(l2)
        pcts = {self.matriz.pk: D("0.5"), self.bamoa.pk: D("0.5")}
        _soporte_reparto([l1, l2], pcts, user=self.user, empleado_id=self.emp_reparto.pk)
        return l1, l2

    def test_split_50_50_base_e_isn_suman_exactamente_al_empleado(self):
        base_normal = D("100.00")
        base_reparto = D("100.01")
        self._preparar_nomina_con_reparto(base_normal, base_reparto)
        cfdi = _cfdi_nov("CFDI-ISN-SPLIT50", importe="4.80")

        preview = preparar_expediente_isn(PERIODO_NOV, uuid=cfdi.uuid)
        expediente = aplicar_expediente_isn(preview)

        distribuciones = list(
            expediente.distribuciones.order_by("empleado_id", "sucursal_id")
        )
        # 1 fila para el empleado normal + 2 para el reparto
        self.assertEqual(len(distribuciones), 3)

        # Las dos filas del empleado con reparto deben sumar exactamente su base e ISN.
        filas_rep = [d for d in distribuciones if d.empleado_id == self.emp_reparto.pk]
        self.assertEqual(len(filas_rep), 2)
        self.assertSetEqual(
            {d.sucursal_id for d in filas_rep}, {self.matriz.pk, self.bamoa.pk}
        )
        suma_base = sum(d.base_gravada for d in filas_rep)
        suma_isn = sum(d.monto_isn for d in filas_rep)
        # Buscar las filas del empleado normal para derivar el total.
        filas_nor = [d for d in distribuciones if d.empleado_id == self.emp_normal.pk]
        total_base = sum(d.base_gravada for d in distribuciones)
        total_isn = sum(d.monto_isn for d in distribuciones)
        # El total cuadra con el CFDI.
        self.assertEqual(total_isn, D("4.80"))
        self.assertEqual(total_base, base_normal + base_reparto)
        # Suma exacta por empleado de reparto.
        # La base del empleado de reparto en el preview es la suma de las dos filas.
        self.assertEqual(
            suma_base + filas_nor[0].base_gravada,
            total_base,
        )
        # Cada fila del reparto tiene la misma sucursal que se documentó.
        for fila in filas_rep:
            self.assertIn(fila.sucursal_id, {self.matriz.pk, self.bamoa.pk})
            self.assertEqual(fila.area_codigo, "VENTAS")
        # Suma de ISN de las dos filas + normal = total CFDI
        self.assertEqual(suma_isn + filas_nor[0].monto_isn, D("4.80"))
        # El expediente es idempotente
        self.assertEqual(ExpedienteISN.objects.count(), 1)

    def test_sin_reparto_historico_bloquea_linea_historica(self):
        """Sin evidencia de reparto, una línea SNAPSHOT_HISTORICA debe bloquear."""
        # Solo lineas históricas sin soporte creado
        l1 = _linea_historica(self.p1, self.emp_reparto, D("5000.00"))
        l2 = _linea_historica(self.p2, self.emp_reparto, D("5000.00"))
        _linea_normal(self.p1, self.emp_normal, D("1000.00"))
        _linea_normal(self.p2, self.emp_normal, D("0.00"))
        _cfdi_nov("CFDI-ISN-SIN-REPARTO")

        with self.assertRaisesMessage(ValueError, "reparto documentado y autorizado"):
            preparar_expediente_isn(PERIODO_NOV, uuid="CFDI-ISN-SIN-REPARTO")

    def test_no_fallback_a_sucursal_actual_del_empleado(self):
        """La sucursal de reparto nunca cae al sucursal_ref actual del empleado."""
        # El empleado tiene sucursal_ref=Matriz; el reparto autoriza Bamoa solamente.
        # Si el código cayera a sucursal_ref, la fila apuntaría a Matriz.
        bamoa_exclusiva = Sucursal.objects.create(codigo="BAMOA-EX", nombre="Bamoa Excl")
        emp = Empleado.objects.create(
            codigo="E-NOFALL", nombre="No Fallback", departamento="VENTAS",
            sucursal_ref=self.matriz,
        )
        _linea_normal(self.p1, self.emp_normal, D("1000.00"))
        _linea_normal(self.p2, self.emp_normal, D("0.00"))
        l1 = _linea_historica(self.p1, emp, D("2000.00"))
        l2 = _linea_historica(self.p2, emp, D("0.00"))
        _cargas_rcv(l2)
        pcts = {self.bamoa.pk: D("0.5"), bamoa_exclusiva.pk: D("0.5")}
        _soporte_reparto([l1, l2], pcts, user=self.user, empleado_id=emp.pk)
        cfdi = _cfdi_nov("CFDI-ISN-NOFALL")

        preview = preparar_expediente_isn(PERIODO_NOV, uuid=cfdi.uuid)

        filas_emp = [f for f in preview.filas if f.empleado_id == emp.pk]
        self.assertEqual(len(filas_emp), 2)
        sucursales_usadas = {f.sucursal_id for f in filas_emp}
        # Debe usar Bamoa y bamoa_exclusiva, NOT self.matriz (sucursal_ref)
        self.assertNotIn(self.matriz.pk, sucursales_usadas)
        self.assertSetEqual(sucursales_usadas, {self.bamoa.pk, bamoa_exclusiva.pk})

    def test_reintento_mismo_uuid_no_duplica_con_reparto(self):
        self._preparar_nomina_con_reparto()
        cfdi = _cfdi_nov("CFDI-ISN-IDEMP-REPARTO")

        preview = preparar_expediente_isn(PERIODO_NOV, uuid=cfdi.uuid)
        exp1 = aplicar_expediente_isn(preview)
        exp2 = aplicar_expediente_isn(preview)

        self.assertEqual(exp1.pk, exp2.pk)
        self.assertEqual(ExpedienteISN.objects.count(), 1)
        # 1 normal + 2 split = 3 filas, no hay duplicados
        self.assertEqual(DistribucionISNEmpleado.objects.count(), 3)

    def test_evidencia_cambia_entre_preview_y_aplicacion_rechaza(self):
        """Si la evidencia de reparto cambia tras el preview, la aplicación debe fallar."""
        self._preparar_nomina_con_reparto()
        cfdi = _cfdi_nov("CFDI-ISN-EVIDENCIA-CAMBIA")
        preview = preparar_expediente_isn(PERIODO_NOV, uuid=cfdi.uuid)

        # Invalidar la evidencia: borrar el NominaImportacion
        NominaImportacion.objects.filter(estatus=NominaImportacion.ESTATUS_SOPORTE).delete()

        with self.assertRaisesMessage(ValueError, "reparto documentado y autorizado"):
            aplicar_expediente_isn(preview)

        self.assertEqual(ExpedienteISN.objects.count(), 0)

    def test_expediente_antiguo_una_sola_sucursal_mantiene_resultados(self):
        """Empleados con snapshot normal (una sucursal) siguen produciendo una sola fila."""
        emp_a = Empleado.objects.create(
            codigo="E-ANCLA-A", nombre="Ancla A", departamento="VENTAS",
            sucursal_ref=self.matriz,
        )
        emp_b = Empleado.objects.create(
            codigo="E-ANCLA-B", nombre="Ancla B", departamento="PRODUCCION",
            sucursal_ref=self.bamoa,
        )
        _linea_normal(self.p1, emp_a, D("4000.00"))
        _linea_normal(self.p2, emp_a, D("0.00"))
        _linea_normal(self.p1, emp_b, D("0.00"))
        _linea_normal(self.p2, emp_b, D("0.00"))
        cfdi = _cfdi_nov("CFDI-ISN-ANCLA", importe="96.00")

        preview = preparar_expediente_isn(PERIODO_NOV, uuid=cfdi.uuid)
        expediente = aplicar_expediente_isn(preview)

        distribuciones = list(expediente.distribuciones.order_by("empleado_id"))
        self.assertEqual(len(distribuciones), 2)
        # Cada empleado tiene exactamente una fila
        for dist in distribuciones:
            self.assertIn(dist.empleado_id, {emp_a.pk, emp_b.pk})
        dist_a = next(d for d in distribuciones if d.empleado_id == emp_a.pk)
        dist_b = next(d for d in distribuciones if d.empleado_id == emp_b.pk)
        # La sucursal es la del snapshot, no la actual
        self.assertEqual(dist_a.sucursal_id, self.matriz.pk)
        self.assertEqual(dist_b.sucursal_id, self.bamoa.pk)
        # Totales cuadran
        self.assertEqual(dist_a.base_gravada + dist_b.base_gravada, D("4000.00"))
        self.assertEqual(dist_a.monto_isn + dist_b.monto_isn, D("96.00"))

    def test_cfdi_sustitucion_preserva_unico_aplicado(self):
        """La sustitución por un CFDI nuevo deja sólo uno APLICADO."""
        self._preparar_nomina_con_reparto()
        cfdi_a = _cfdi_nov("CFDI-ISN-SUST-A", importe="4.80")
        cfdi_b = _cfdi_nov("CFDI-ISN-SUST-B", importe="4.80")

        preview_a = preparar_expediente_isn(PERIODO_NOV, uuid=cfdi_a.uuid)
        exp_a = aplicar_expediente_isn(preview_a)
        self.assertEqual(exp_a.estado, ExpedienteISN.ESTADO_APLICADO)

        # Marcar el primer CFDI como cancelado para que no sea candidato auto-detectado
        CfdiDescargado.objects.filter(pk=cfdi_a.pk).update(estatus="CANCELADO")
        preview_b = preparar_expediente_isn(PERIODO_NOV, uuid=cfdi_b.uuid)
        exp_b = aplicar_expediente_isn(preview_b)

        self.assertEqual(exp_b.estado, ExpedienteISN.ESTADO_APLICADO)
        exp_a.refresh_from_db()
        self.assertEqual(exp_a.estado, ExpedienteISN.ESTADO_REEMPLAZADO)
        self.assertEqual(
            ExpedienteISN.objects.filter(estado=ExpedienteISN.ESTADO_APLICADO).count(), 1
        )

    def test_evidencia_duplicada_bloquea(self):
        """Dos soportes contradictorios para el mismo empleado deben bloquear."""
        _linea_normal(self.p1, self.emp_normal, D("100.00"))
        _linea_normal(self.p2, self.emp_normal, D("0.00"))
        l1 = _linea_historica(self.p1, self.emp_reparto, D("100.01"))
        l2 = _linea_historica(self.p2, self.emp_reparto, D("0.00"))
        _cargas_rcv(l2)
        pcts = {self.matriz.pk: D("0.5"), self.bamoa.pk: D("0.5")}
        # Crear dos soportes para el mismo empleado
        _soporte_reparto([l1, l2], pcts, user=self.user, empleado_id=self.emp_reparto.pk)
        # Segundo soporte con porcentajes distintos (duplicado contradictorio)
        contenido2 = b"soporte-duplicado-2"
        hash2 = _hashlib.sha256(contenido2).hexdigest()
        pcts2 = {self.matriz.pk: D("0.6"), self.bamoa.pk: D("0.4")}
        datos2 = {
            "version": 1, "periodo": "2026-11", "empleado_id": self.emp_reparto.pk,
            "lineas": {str(l1.pk): _firma(l1), str(l2.pk): _firma(l2)},
            "sucursales": {str(sid): str(pct) for sid, pct in pcts2.items()},
            "autorizacion": {
                "source": "mcp__codex_app__read_thread",
                "thread_id": "t-dup", "turn_id": "t-dup", "message_id": "m-dup",
                "answer": "autorizado", "scope": "reparto_isn_noviembre",
            },
        }
        imp2 = NominaImportacion.objects.create(
            archivo_nombre="soporte-dup.pdf", archivo_hash=hash2,
            archivo_contenido=contenido2, periodo=l2.periodo,
            estatus=NominaImportacion.ESTATUS_SOPORTE, resumen={},
        )
        audit2 = AuditLog.objects.create(
            action="DOCUMENT", model="rrhh.NominaImportacion",
            object_id=str(imp2.pk), user=self.user,
            payload={"reparto": datos2, "source_sha256": hash2},
        )
        imp2.resumen = {"repartos_historicos_sucursal": [
            {"soporte_audit_id": audit2.pk, "datos": datos2},
        ]}
        imp2.save(update_fields=["resumen"])
        _cfdi_nov("CFDI-ISN-DUPLICADO")

        with self.assertRaisesMessage(ValueError, "reparto documentado y autorizado"):
            preparar_expediente_isn(PERIODO_NOV, uuid="CFDI-ISN-DUPLICADO")

    def test_evidencia_alterada_bloquea(self):
        """Un soporte cuyo hash no cuadra no debe asignar reparto."""
        _linea_normal(self.p1, self.emp_normal, D("100.00"))
        _linea_normal(self.p2, self.emp_normal, D("0.00"))
        l1 = _linea_historica(self.p1, self.emp_reparto, D("100.01"))
        l2 = _linea_historica(self.p2, self.emp_reparto, D("0.00"))
        _cargas_rcv(l2)
        pcts = {self.matriz.pk: D("0.5"), self.bamoa.pk: D("0.5")}
        importacion, _ = _soporte_reparto(
            [l1, l2], pcts, user=self.user, empleado_id=self.emp_reparto.pk
        )
        # Alterar el contenido sin actualizar el hash → falla de verificación
        NominaImportacion.objects.filter(pk=importacion.pk).update(
            archivo_contenido=b"contenido-alterado"
        )
        _cfdi_nov("CFDI-ISN-ALTERADO")

        with self.assertRaisesMessage(ValueError, "reparto documentado y autorizado"):
            preparar_expediente_isn(PERIODO_NOV, uuid="CFDI-ISN-ALTERADO")

    def test_historicos_con_sucursal_valida_conservan_snapshot(self):
        # En producción sólo dos líneas de noviembre carecen de sucursal;
        # los demás históricos ya la tienen y no requieren otro soporte.
        self._preparar_nomina_con_reparto()
        normales = NominaLinea.objects.filter(empleado=self.emp_normal)
        normales.update(snapshot_origen=NominaLinea.SNAPSHOT_HISTORICA)
        cfdi = _cfdi_nov("ISN-MIXTO-HISTORICO", importe="4.80")
        preview = preparar_expediente_isn(PERIODO_NOV, uuid=cfdi.uuid)
        expediente = aplicar_expediente_isn(preview)
        self.assertEqual(expediente.distribuciones.count(), 3)
        self.assertEqual(expediente.metadata["empleados"], 2)
        self.assertIn("empleados=2", preview.render())
        normal = expediente.distribuciones.get(empleado=self.emp_normal)
        self.assertEqual(normal.sucursal_id, self.matriz.pk)
        self.assertEqual(normal.base_gravada, D("100.00"))
        self.assertEqual(normal.monto_isn, D("2.40"))

    def test_preview_no_puede_redistribuir_impuesto_conservando_total(self):
        from dataclasses import replace
        self._preparar_nomina_con_reparto()
        cfdi = _cfdi_nov("ISN-PREVIEW-MONTO", importe="4.80")
        preview = preparar_expediente_isn(PERIODO_NOV, uuid=cfdi.uuid)
        filas = list(preview.filas)
        filas[0] = replace(filas[0], monto_isn=filas[0].monto_isn + D("0.01"))
        filas[1] = replace(filas[1], monto_isn=filas[1].monto_isn - D("0.01"))
        adulterado = replace(preview, filas=tuple(filas))
        with self.assertRaisesMessage(ValueError, "nomina cambio"):
            aplicar_expediente_isn(adulterado)
        self.assertFalse(ExpedienteISN.objects.exists())

    def test_split_50_50_cierra_centavo_impar_del_impuesto(self):
        self._preparar_nomina_con_reparto()
        cfdi = _cfdi_nov("ISN-CENTAVO-IMPAR", importe="4.81")
        preview = preparar_expediente_isn(PERIODO_NOV, uuid=cfdi.uuid)
        expediente = aplicar_expediente_isn(preview)
        destinos = list(expediente.distribuciones.filter(
            empleado=self.emp_reparto).order_by("sucursal_id"))
        self.assertEqual([d.monto_isn for d in destinos], [D("1.20"), D("1.21")])
        self.assertEqual([d.base_gravada for d in destinos], [D("50.00"), D("50.01")])
        self.assertEqual(expediente.distribuciones.aggregate(t=Sum("monto_isn"))["t"], cfdi.total)

    # --- Validación de doble convención de total_percepciones (concepto 32) ---

    def _nomina_historica_con_32(self, total_percepcion, importe_base=D("100.01"), importe_32=D("300.00")):
        """Nómina de noviembre: empleado normal + empleado histórico con concepto 32.

        La firma del soporte se calcula con ``total_percepcion`` ya aplicado, de
        modo que la verificación de integridad pasa independientemente del valor
        elegido.  Devuelve (l1, l2) del empleado con reparto histórico.
        """
        _linea_normal(self.p1, self.emp_normal, D("100.00"))
        _linea_normal(self.p2, self.emp_normal, D("0.00"))
        l1 = _linea_historica(self.p1, self.emp_reparto, importe_base)
        l2 = _linea_historica(self.p2, self.emp_reparto, D("0.00"))
        NominaConceptoLinea.objects.create(
            linea=l1, tipo=NominaConceptoLinea.TIPO_PERCEPCION,
            codigo_concepto="32", nombre="Despensa", importe=importe_32,
        )
        # El lector firmado requiere las tres obligaciones mensuales de RCV.
        _cargas_rcv(l2)
        # Fijar total_percepciones ANTES de calcular la firma del soporte.
        NominaLinea.objects.filter(pk=l1.pk).update(total_percepciones=total_percepcion)
        pcts = {self.matriz.pk: D("0.5"), self.bamoa.pk: D("0.5")}
        _soporte_reparto([l1, l2], pcts, user=self.user, empleado_id=self.emp_reparto.pk)
        return l1, l2

    def test_historica_total_incluye_32_pasa_validacion(self):
        """HISTORICA con total_percepciones = base + 32 (convención histórica) → válido."""
        importe_base = D("100.01")
        importe_32 = D("300.00")
        self._nomina_historica_con_32(
            total_percepcion=importe_base + importe_32,
            importe_base=importe_base, importe_32=importe_32,
        )

        bases = bases_gravadas_empleados(PERIODO_NOV)

        self.assertIn(self.emp_reparto.id, bases)

    def test_historica_total_excluye_32_pasa_validacion(self):
        """HISTORICA con total_percepciones = base sin 32 (convención normal) → válido."""
        importe_base = D("100.01")
        importe_32 = D("300.00")
        self._nomina_historica_con_32(
            total_percepcion=importe_base,
            importe_base=importe_base, importe_32=importe_32,
        )

        bases = bases_gravadas_empleados(PERIODO_NOV)

        self.assertIn(self.emp_reparto.id, bases)

    def test_historica_diferencia_ajena_a_32_rechazada(self):
        """HISTORICA con total_percepciones ≠ base±32 en más de 1 centavo → rechazada."""
        importe_base = D("100.01")
        importe_32 = D("300.00")
        # Total que no coincide ni sin-32 ni con-32
        self._nomina_historica_con_32(
            total_percepcion=importe_base + D("50.00"),
            importe_base=importe_base, importe_32=importe_32,
        )

        with self.assertRaisesMessage(ValueError, "total_percepciones"):
            bases_gravadas_empleados(PERIODO_NOV)

    def test_base_e_impuesto_identicos_independiente_de_convencion_total(self):
        bases, filas = [], []
        for total in (D("400.01"), D("100.01")):
            # Cada representación conserva evidencia firmada coherente y se revierte
            # antes del siguiente caso; no se modifica un soporte ya validado.
            with transaction.atomic():
                self._nomina_historica_con_32(total_percepcion=total)
                bases.append(bases_gravadas_empleados(PERIODO_NOV))
                cfdi = _cfdi_nov("ISN-DOS-CONVENCIONES", importe="4.81")
                filas.append(preparar_expediente_isn(PERIODO_NOV, uuid=cfdi.uuid).filas)
                transaction.set_rollback(True)
        self.assertEqual(bases[0], bases[1])
        self.assertEqual(filas[0], filas[1])
