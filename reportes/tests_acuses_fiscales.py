"""Tests de regresión: lector fiscal tipado para ISR_PROPIO y RECARGOS.

TDD: escribe regresiones, ejecuta rojo, implementa, verde.
Usa PostgreSQL 16 con valores reales extraídos de acuses PDF sintéticos.
"""
from datetime import date, datetime, timezone
from decimal import Decimal
from io import BytesIO

from django.contrib.auth import get_user_model
from django.contrib.auth.models import Group
from django.core.exceptions import ValidationError
from django.db import connection
from django.test import TestCase
from django.test.utils import CaptureQueriesContext
from reportlab.pdfgen import canvas

from reportes.models import (
    AreaPresupuesto, LineaPresupuestoMensual, RubroPresupuesto,
)
from reportes.services_fuentes_nativas import (
    CoberturaIncompletaFuente, ContratoInvalido,
    leer_corte_contrato, validar_contrato_fuente_erp,
)
from sat_client.models import OperacionFiscal, DocumentoFiscal
from sat_client.services.historial import importar_documento_fiscal


def pdf_sintetico_acuse(operacion='10001', rfc='AAA010101AAA', periodo='Marzo',
                        tipo='Normal', conceptos_lineas=()):
    """Genera PDF sintético de acuse compatible con el parser validar_documento_fiscal.

    Args:
        conceptos_lineas: tupla de (concepto_texto, lista_de_lineas_contenido)
            ej: ('ISR personas morales', ['Impuesto a cargo: 150', 'Cantidad a pagar: 0'])
    """
    out = BytesIO()
    c = canvas.Canvas(out, invariant=1)

    # Header requerido por validar_documento_fiscal
    lineas = [
        'ACUSE DE RECIBO',
        f'RFC: {rfc}',
        f'Tipo de declaración: {tipo}',
        f'Período de la declaración: {periodo} Ejercicio: 2026',
        f'Número de operación: {operacion}',
        '20/04/2026 10:00',
    ]

    # Conceptos con línea de contenido
    for concepto_num, (concepto_texto, lineas_contenido) in enumerate(conceptos_lineas, 1):
        lineas.append(f'Concepto de pago {concepto_num}: {concepto_texto}')
        lineas.extend(lineas_contenido)

    # Dibujar todas las líneas
    for n, line in enumerate(lineas):
        c.drawString(50, 800 - n * 20, line)
    c.save()
    return out.getvalue()


class AcusesFiscalesTests(TestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_superuser('fiscal', password='fixture')
        # Agregar al grupo DG para pasar puede_ver_historial
        dg_group, _ = Group.objects.get_or_create(name='DG')
        self.user.groups.add(dg_group)

        self.periodo = date(2026, 3, 1)
        self.area = AreaPresupuesto.objects.create(codigo='fiscal', nombre='Acuses Fiscales')

        # Rubros para ISR_PROPIO y RECARGOS
        self.rubro_isr = RubroPresupuesto.objects.create(
            area=self.area, concepto='ISR propio',
            metadata={'naturaleza_financiera': 'OPERACION'})
        self.rubro_recargos = RubroPresupuesto.objects.create(
            area=self.area, concepto='Recargos fiscales',
            metadata={'naturaleza_financiera': 'OPERACION'})

    def importar_acuse(self, conceptos_lineas=(), numero_operacion='10001'):
        """Importa un acuse y retorna DocumentoFiscal.

        Args:
            conceptos_lineas: tupla de (concepto_texto, lista_de_lineas_contenido)
            numero_operacion: str del número de operación (default '10001')
        """
        contenido = pdf_sintetico_acuse(operacion=numero_operacion, conceptos_lineas=conceptos_lineas)
        datos = dict(
            rfc='AAA010101AAA', ejercicio=2026, periodicidad='mensual', periodo=3,
            numero_operacion=numero_operacion, tipo_declaracion='Normal',
            fecha_presentacion='2026-04-20T17:00:00+00:00',  # 2026-04-20 10:00 America/Mazatlan
            clase='acuse', nombre_original=f'acuse_{numero_operacion}.pdf', fuente='Correo validado')
        doc, _ = importar_documento_fiscal(contenido=contenido, datos=datos, usuario=self.user)
        return doc

    # =========================================================================
    # REGRESIONES: Exactitud de extracción, contrato cerrado, referencia SHA
    # =========================================================================

    def test_contrato_tipado_valida_rfc_12_13_digitos(self):
        """RFC debe cumplir regex [A-ZÑ&]{3,4}[0-9]{6}[A-Z0-9]{3}."""
        for rfc_invalido in ['aaa010101aaa', 'AAA010101', 'AAA010101AAAA', 'ABC12345XYZ']:
            with self.subTest(rfc=rfc_invalido):
                contrato = dict(
                    contrato='fuente-erp-v1', lector='ACUSES_FISCALES',
                    filtros={'rfc_empresa': rfc_invalido, 'componente': 'ISR_PROPIO'},
                    evidencia='Test', aprobado_por=self.user.pk)
                with self.assertRaises(ContratoInvalido):
                    validar_contrato_fuente_erp(contrato)

        # ABC123456XYZ es válido (12 chars: 3 letras + 6 números + 3 alfanuméricos)
        contrato_valido = dict(
            contrato='fuente-erp-v1', lector='ACUSES_FISCALES',
            filtros={'rfc_empresa': 'ABC123456XYZ', 'componente': 'ISR_PROPIO'},
            evidencia='Test', aprobado_por=self.user.pk)
        validado = validar_contrato_fuente_erp(contrato_valido)
        self.assertEqual(validado['filtros']['rfc_empresa'], 'ABC123456XYZ')

    def test_contrato_tipado_valida_componente_cerrado(self):
        """Componente debe ser ISR_PROPIO o RECARGOS, nunca otros."""
        for componente_invalido in ['ISR_TOTAL', 'PAGOS', 'CONCEPTO', 'OTRO']:
            with self.subTest(componente=componente_invalido):
                contrato = dict(
                    contrato='fuente-erp-v1', lector='ACUSES_FISCALES',
                    filtros={'rfc_empresa': 'AAA010101AAA', 'componente': componente_invalido},
                    evidencia='Test', aprobado_por=self.user.pk)
                with self.assertRaises(ContratoInvalido):
                    validar_contrato_fuente_erp(contrato)

    def test_contrato_tipado_permite_solo_isr_propio_recargos(self):
        """Componente ISR_PROPIO y RECARGOS son válidos."""
        for componente_valido in ['ISR_PROPIO', 'RECARGOS']:
            with self.subTest(componente=componente_valido):
                contrato = dict(
                    contrato='fuente-erp-v1', lector='ACUSES_FISCALES',
                    filtros={'rfc_empresa': 'AAA010101AAA', 'componente': componente_valido},
                    evidencia='Test', aprobado_por=self.user.pk)
                validado = validar_contrato_fuente_erp(contrato)
                self.assertEqual(validado['filtros']['componente'], componente_valido)

    def test_extraccion_isr_personas_morales_cargo(self):
        """Extrae ISR personas morales monto impuesto_a_cargo (nunca por_pagar/saldo)."""
        linea = LineaPresupuestoMensual.objects.create(
            rubro=self.rubro_isr, periodo=self.periodo, version='REVISADO',
            monto_presupuesto=0,
            metadata={'fuente_nativa': dict(
                contrato='fuente-erp-v1', lector='ACUSES_FISCALES',
                filtros={'rfc_empresa': 'AAA010101AAA', 'componente': 'ISR_PROPIO'},
                evidencia='Test ISR', aprobado_por=self.user.pk)})

        # Importar acuse con ISR personas morales cargado en 150 para op 10001
        self.importar_acuse(
            conceptos_lineas=(
                ('ISR personas morales', ['Impuesto a cargo: 150', 'Cantidad a pagar: 0']),
            ),
            numero_operacion='10001'
        )

        # Leer: debe devolver 150, refs con componente
        with CaptureQueriesContext(connection) as queries:
            importe, referencias = leer_corte_contrato(linea, linea.metadata['fuente_nativa'])

        self.assertEqual(importe, Decimal('150'))
        self.assertIn('componente', referencias)
        self.assertEqual(referencias['componente'], 'ISR_PROPIO')
        self.assertIn('pendientes', referencias)
        # NO debe haber INSERT/UPDATE/DELETE durante lectura
        self.assertFalse(any(q['sql'].lstrip().split()[0].upper() in {'INSERT', 'UPDATE', 'DELETE'}
                            for q in queries))

    def test_extraccion_recargos_suma_solo_recargos_explicitos(self):
        """Extrae recargos: suma SOLO campos recargos explícitos, no parte_actualizada."""
        linea = LineaPresupuestoMensual.objects.create(
            rubro=self.rubro_recargos, periodo=self.periodo, version='REVISADO',
            monto_presupuesto=0,
            metadata={'fuente_nativa': dict(
                contrato='fuente-erp-v1', lector='ACUSES_FISCALES',
                filtros={'rfc_empresa': 'AAA010101AAA', 'componente': 'RECARGOS'},
                evidencia='Test recargos', aprobado_por=self.user.pk)})

        # Importar acuse con parte_actualizada=3 y recargos=2 para op 10001
        self.importar_acuse(
            conceptos_lineas=(
                ('ISR', ['Parte actualizada: 3', 'Recargos: 2', 'Cantidad a pagar: 5']),
                ('IVA', ['Impuesto a cargo: 10', 'Cantidad a pagar: 10']),
            ),
            numero_operacion='10001'
        )

        # Leer: debe devolver 2 (solo recargos), no 5 (parte_actualizada + recargos)
        importe, referencias = leer_corte_contrato(linea, linea.metadata['fuente_nativa'])
        self.assertEqual(importe, Decimal('2'))
        self.assertEqual(len(referencias['campos_faltantes']), 1)

    def test_sin_acuse_conserva_cobertura_incompleta(self):
        """Si no existe acuse para RFC+mes, conserva cobertura incompleta."""
        # Crear operación sin documentos
        OperacionFiscal.objects.create(
            rfc='BBB010101BBB', ejercicio=2026, periodicidad='mensual',
            periodo=3, numero_operacion='20001', tipo_declaracion='Normal',
            fecha_presentacion=datetime(2026, 4, 20, 10, 0, tzinfo=timezone.utc))

        linea = LineaPresupuestoMensual.objects.create(
            rubro=self.rubro_isr, periodo=self.periodo, version='REVISADO',
            monto_presupuesto=0,
            metadata={'fuente_nativa': dict(
                contrato='fuente-erp-v1', lector='ACUSES_FISCALES',
                filtros={'rfc_empresa': 'BBB010101BBB', 'componente': 'ISR_PROPIO'},
                evidencia='Test', aprobado_por=self.user.pk)})

        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(linea, linea.metadata['fuente_nativa'])

    def test_duplicado_isr_en_misma_op_rechazado(self):
        """Si hay 2 ISR PERSONAS MORALES en la misma operación, rechaza."""
        # Importar acuse con 2 ISR PERSONAS MORALES (duplicado)
        self.importar_acuse(
            conceptos_lineas=(
                ('ISR personas morales', ['Impuesto a cargo: 150', 'Cantidad a pagar: 0']),
                ('ISR personas morales', ['Impuesto a cargo: 100', 'Cantidad a pagar: 0']),
            ),
            numero_operacion='10001'
        )

        linea = LineaPresupuestoMensual.objects.create(
            rubro=self.rubro_isr, periodo=self.periodo, version='REVISADO',
            monto_presupuesto=0,
            metadata={'fuente_nativa': dict(
                contrato='fuente-erp-v1', lector='ACUSES_FISCALES',
                filtros={'rfc_empresa': 'AAA010101AAA', 'componente': 'ISR_PROPIO'},
                evidencia='Test', aprobado_por=self.user.pk)})

        # Lectura falla: hay 2 ISR en la misma operación
        with self.assertRaises(CoberturaIncompletaFuente) as ctx:
            leer_corte_contrato(linea, linea.metadata['fuente_nativa'])
        self.assertIn('duplicado', str(ctx.exception))

    def test_referencia_usa_sha_estable_no_pdf_crudo(self):
        """Referencias usan SHA256 del PDF, no contenido binario."""
        linea = LineaPresupuestoMensual.objects.create(
            rubro=self.rubro_isr, periodo=self.periodo, version='REVISADO',
            monto_presupuesto=0,
            metadata={'fuente_nativa': dict(
                contrato='fuente-erp-v1', lector='ACUSES_FISCALES',
                filtros={'rfc_empresa': 'AAA010101AAA', 'componente': 'ISR_PROPIO'},
                evidencia='Test', aprobado_por=self.user.pk)})

        self.importar_acuse(
            conceptos_lineas=(
                ('ISR personas morales', ['Impuesto a cargo: 150', 'Cantidad a pagar: 0']),
            ),
            numero_operacion='10001'
        )

        _, referencias = leer_corte_contrato(linea, linea.metadata['fuente_nativa'])

        # Referencia debe tener SHAs de documentos
        self.assertIn('documentos_sha256', referencias)
        self.assertTrue(all(len(s) == 64 for s in referencias['documentos_sha256']))
        self.assertNotIn('contenido', referencias)
        self.assertNotIn('pdf', referencias)

    def test_siempre_pendiente_cobertura_parcial(self):
        """Siempre devuelve pendiente: 'El expediente contiene acuses disponibles...'"""
        linea = LineaPresupuestoMensual.objects.create(
            rubro=self.rubro_isr, periodo=self.periodo, version='REVISADO',
            monto_presupuesto=0,
            metadata={'fuente_nativa': dict(
                contrato='fuente-erp-v1', lector='ACUSES_FISCALES',
                filtros={'rfc_empresa': 'AAA010101AAA', 'componente': 'ISR_PROPIO'},
                evidencia='Test', aprobado_por=self.user.pk)})

        self.importar_acuse(
            conceptos_lineas=(
                ('ISR personas morales', ['Impuesto a cargo: 150', 'Cantidad a pagar: 0']),
            ),
            numero_operacion='10001'
        )

        _, referencias = leer_corte_contrato(linea, linea.metadata['fuente_nativa'])

        # Siempre contiene pendiente
        self.assertIn('pendientes', referencias)
        self.assertTrue(any('El expediente contiene acuses disponibles' in p
                           for p in referencias.get('pendientes', [])))

    def test_operacion_normal_exactamente_un_acuse(self):
        """Operación tipo Normal debe tener exactamente 1 acuse, no más."""
        self.importar_acuse(
            conceptos_lineas=(
                ('ISR personas morales', ['Impuesto a cargo: 150', 'Cantidad a pagar: 0']),
            ),
            numero_operacion='10001'
        )

        # Esta es la prueba: una operación Normal con exactamente 1 acuse es OK
        self.assertEqual(
            DocumentoFiscal.objects.filter(operacion__tipo_declaracion='Normal', clase='acuse').count(),
            1)

    def test_guardable_en_linea_presupuesto(self):
        """El contrato guardado en metadata de LineaPresupuestoMensual es persistible."""
        # Importar un acuse primero
        self.importar_acuse(
            conceptos_lineas=(
                ('ISR personas morales', ['Impuesto a cargo: 150', 'Cantidad a pagar: 0']),
            ),
            numero_operacion='10001'
        )

        contrato = dict(
            contrato='fuente-erp-v1', lector='ACUSES_FISCALES',
            filtros={'rfc_empresa': 'AAA010101AAA', 'componente': 'ISR_PROPIO'},
            evidencia='Test', aprobado_por=self.user.pk)

        linea = LineaPresupuestoMensual.objects.create(
            rubro=self.rubro_isr, periodo=self.periodo, version='REVISADO',
            monto_presupuesto=0, metadata={'fuente_nativa': contrato})

        linea.refresh_from_db()
        self.assertEqual(linea.metadata['fuente_nativa']['lector'], 'ACUSES_FISCALES')

        # Verificar que se puede leer sin error
        importe, referencias = leer_corte_contrato(linea, contrato)
        self.assertEqual(importe, Decimal('150'))


    def linea_fiscal(self, componente):
        """Helper: crea LineaPresupuestoMensual con contrato fuente-erp-v1 ACUSES_FISCALES."""
        rubro = self.rubro_isr if componente == 'ISR_PROPIO' else self.rubro_recargos
        return LineaPresupuestoMensual.objects.create(
            rubro=rubro, periodo=self.periodo, version='REVISADO', monto_presupuesto=0,
            metadata={'fuente_nativa': dict(
                contrato='fuente-erp-v1', lector='ACUSES_FISCALES',
                filtros={'rfc_empresa': 'AAA010101AAA', 'componente': componente},
                evidencia='Test', aprobado_por=self.user.pk)})

    def test_dos_operaciones_isr_150_sueldos_900_extrae_exacto(self):
        """Op 10001: ISR 150 cargo, pagar 0. Op 10002: sueldos 900. Ambas exactas, sin mezcla."""
        self.importar_acuse(
            conceptos_lineas=(('ISR personas morales', ['Impuesto a cargo: 150', 'Cantidad a pagar: 0']),),
            numero_operacion='10001')
        self.importar_acuse(
            conceptos_lineas=(('Sueldos y salarios', ['Total a cargo: 900', 'Cantidad a pagar: 900']),),
            numero_operacion='10002')
        linea = self.linea_fiscal('ISR_PROPIO')
        importe, referencias = leer_corte_contrato(linea, linea.metadata['fuente_nativa'])
        self.assertEqual(importe, Decimal('150'))
        self.assertIn('pendientes', referencias)

    def test_subtotal_dos_acuses_ignora_json_legacy_y_no_escribe(self):
        principal = self.importar_acuse(conceptos_lineas=(
            ('ISR personas morales', ['Impuesto a cargo: 150', 'Cantidad a pagar: 0']),
            ('ISR retenciones por salarios', ['Impuesto a cargo: 900', 'Cantidad a pagar: 900']),))
        otro = self.importar_acuse(numero_operacion='10002', conceptos_lineas=(
            ('ISR retenciones profesionales', ['Impuesto a cargo: 20', 'Parte actualizada: 3', 'Recargos: 2', 'Cantidad a pagar: 25']),
            ('ISR retenciones arrendamiento', ['Impuesto a cargo: 10', 'Parte actualizada: 0', 'Recargos: 0', 'Cantidad a pagar: 10']),))
        legado = [{'concepto': 'ISR personas morales', 'impuesto_a_cargo': '999999'}]
        DocumentoFiscal.objects.filter(pk=principal.pk).update(conceptos=legado)
        for componente, esperado in [('ISR_PROPIO', '150.00'), ('RECARGOS', '2.00')]:
            linea = self.linea_fiscal(componente)
            with CaptureQueriesContext(connection) as consultas:
                importe, refs = leer_corte_contrato(linea, linea.metadata['fuente_nativa'])
            self.assertEqual(importe, Decimal(esperado))
            self.assertFalse(any(q['sql'].lstrip().split()[0].upper() in {'INSERT','UPDATE','DELETE'} for q in consultas))
            lecturas = [q for q in consultas if 'SELECT' in q['sql'].upper() and 'sat_client_operacionfiscal' in q['sql']]
            self.assertEqual(len(lecturas), 1)
            self.assertEqual(refs['documentos_sha256'], [principal.sha256, otro.sha256])
            if componente == 'RECARGOS':
                self.assertEqual(len(refs['campos_faltantes']), 2)
                self.assertTrue(refs['pendientes'])
        principal.refresh_from_db()
        self.assertEqual(principal.conceptos, legado)

    def test_isr_duplicado_entre_operaciones_no_se_suma(self):
        for numero in ['10001', '10002']:
            self.importar_acuse(numero_operacion=numero, conceptos_lineas=(
                ('ISR personas morales', ['Impuesto a cargo: 150', 'Cantidad a pagar: 0']),))
        linea = self.linea_fiscal('ISR_PROPIO')
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(linea, linea.metadata['fuente_nativa'])

    def test_sha_incorrecta_y_complementaria_no_se_eligen_por_fecha(self):
        doc = self.importar_acuse(conceptos_lineas=(('ISR personas morales', ['Impuesto a cargo: 150', 'Cantidad a pagar: 0']),))
        linea = self.linea_fiscal('ISR_PROPIO')
        DocumentoFiscal.objects.filter(pk=doc.pk).update(sha256='0' * 64)
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(linea, linea.metadata['fuente_nativa'])
        DocumentoFiscal.objects.filter(pk=doc.pk).update(sha256=doc.sha256)
        OperacionFiscal.objects.filter(pk=doc.operacion_id).update(tipo_declaracion='Complementaria')
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(linea, linea.metadata['fuente_nativa'])

    def test_cero_recargos_explicito_y_ausencia_no_son_equivalentes(self):
        doc = self.importar_acuse(conceptos_lineas=(('Retencion profesional', ['Impuesto a cargo: 20', 'Recargos: 0', 'Cantidad a pagar: 20']),))
        linea = self.linea_fiscal('RECARGOS')
        importe, refs = leer_corte_contrato(linea, linea.metadata['fuente_nativa'])
        self.assertEqual(importe, Decimal('0.00'))
        self.assertTrue(refs['pendientes'])
        DocumentoFiscal.objects.filter(pk=doc.pk).delete()
        self.importar_acuse(conceptos_lineas=(('Retencion profesional', ['Impuesto a cargo: 20', 'Cantidad a pagar: 20']),))
        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(linea, linea.metadata['fuente_nativa'])

    def test_contratos_tipos_particion_y_estado_futuro(self):
        from copy import deepcopy
        from reportes.services_presupuesto_nativo import _validar_particion_contratos
        from reportes.services_fuentes_nativas import estado_conexiones
        linea = self.linea_fiscal('ISR_PROPIO')
        contrato = linea.metadata['fuente_nativa']
        for valor in ([], {}, None, 0):
            invalido = deepcopy(contrato)
            invalido['filtros']['componente'] = valor
            with self.assertRaises(ContratoInvalido):
                validar_contrato_fuente_erp(invalido)
        recargos = deepcopy(contrato)
        recargos['filtros']['componente'] = 'RECARGOS'
        _validar_particion_contratos({1: contrato, 2: recargos})
        with self.assertRaises(ValidationError):
            _validar_particion_contratos({1: contrato, 2: contrato})
        linea.periodo = date(2027, 3, 1)
        linea.save(update_fields=['periodo'])
        estado = estado_conexiones(linea.periodo, linea.version)
        self.assertEqual(estado['conectadas'], 1)
        self.assertEqual(estado['documentadas'], 0)
        self.assertIn('Acuses', estado['filas'][0]['fuente'])


    def test_despachos_publicos_y_consolidacion_conservan_parcial(self):
        from reportes.services_fuentes_nativas import (
            leer_contrato_fuente_erp, referencias_no_personales_contrato, estado_conexiones)
        from reportes.services_presupuesto_nativo import _actualizar_contrato
        self.importar_acuse(conceptos_lineas=(('ISR personas morales', ['Impuesto a cargo: 150', 'Cantidad a pagar: 0']),))
        linea = self.linea_fiscal('ISR_PROPIO')
        contrato = linea.metadata['fuente_nativa']
        self.assertEqual(leer_contrato_fuente_erp(linea, contrato), Decimal('150.00'))
        self.assertTrue(referencias_no_personales_contrato(linea, contrato)['origen_sha256'])
        resumen = {'actualizadas': 0, 'pendientes': 0}
        _actualizar_contrato(self.user, linea, [], resumen)
        linea.refresh_from_db()
        self.assertEqual(linea.monto_real, Decimal('150.00'))
        self.assertEqual(resumen, {'actualizadas': 1, 'pendientes': 1})
        estado = estado_conexiones(linea.periodo, linea.version)
        self.assertEqual(estado['filas'][0]['estado'], 'Parcial · subtotal documentado')

    def test_limite_de_filas_se_aplica_antes_de_parsear(self):
        OperacionFiscal.objects.bulk_create([
            OperacionFiscal(rfc='AAA010101AAA', ejercicio=2026, periodicidad='mensual',
                periodo=3, numero_operacion=str(30000 + n), tipo_declaracion='Normal',
                fecha_presentacion=datetime(2026, 4, 20, 17, tzinfo=timezone.utc))
            for n in range(21)])
        linea = self.linea_fiscal('ISR_PROPIO')
        with self.assertRaisesMessage(CoberturaIncompletaFuente, '20 filas'):
            leer_corte_contrato(linea, linea.metadata['fuente_nativa'])

class AcusesFiscalesEdgeCasesTests(TestCase):
    """Casos límite: SHA equivocado, RFC equivocado, período equivocado, etc."""

    def setUp(self):
        self.user = get_user_model().objects.create_superuser('fiscal', password='fixture')
        # Agregar al grupo DG para pasar puede_ver_historial
        dg_group, _ = Group.objects.get_or_create(name='DG')
        self.user.groups.add(dg_group)

        self.periodo = date(2026, 3, 1)
        self.area = AreaPresupuesto.objects.create(codigo='fiscal', nombre='Acuses Fiscales')
        self.rubro = RubroPresupuesto.objects.create(
            area=self.area, concepto='ISR propio',
            metadata={'naturaleza_financiera': 'OPERACION'})

    def test_rfc_en_contrato_no_coincide_con_operacion_genera_error(self):
        """Si la operación tiene RFC BBB pero contrato busca AAA, falla."""
        # Crear operación con RFC BBB
        OperacionFiscal.objects.create(
            rfc='BBB010101BBB', ejercicio=2026, periodicidad='mensual',
            periodo=3, numero_operacion='20001', tipo_declaracion='Normal',
            fecha_presentacion=datetime(2026, 4, 20, 10, 0, tzinfo=timezone.utc))

        linea = LineaPresupuestoMensual.objects.create(
            rubro=self.rubro, periodo=self.periodo, version='REVISADO',
            monto_presupuesto=0,
            metadata={'fuente_nativa': dict(
                contrato='fuente-erp-v1', lector='ACUSES_FISCALES',
                filtros={'rfc_empresa': 'AAA010101AAA', 'componente': 'ISR_PROPIO'},
                evidencia='Test', aprobado_por=self.user.pk)})

        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(linea, linea.metadata['fuente_nativa'])

    def test_periodo_day_distinto_1_error(self):
        """Si período no es día 1, genera error."""
        linea = LineaPresupuestoMensual.objects.create(
            rubro=self.rubro, periodo=date(2026, 3, 15), version='REVISADO',
            monto_presupuesto=0,
            metadata={'fuente_nativa': dict(
                contrato='fuente-erp-v1', lector='ACUSES_FISCALES',
                filtros={'rfc_empresa': 'AAA010101AAA', 'componente': 'ISR_PROPIO'},
                evidencia='Test', aprobado_por=self.user.pk)})

        with self.assertRaises(ContratoInvalido) as ctx:
            leer_corte_contrato(linea, linea.metadata['fuente_nativa'])
        self.assertIn('día 15', str(ctx.exception))

    def test_futuro_2027_sin_documentos_lanza_pendiente(self):
        """Año futuro sin documentos conserva pendiente, no copia 2026."""
        # No crear operación de 2027: simula el caso futuro
        linea = LineaPresupuestoMensual.objects.create(
            rubro=self.rubro, periodo=date(2027, 3, 1), version='REVISADO',
            monto_presupuesto=0,
            metadata={'fuente_nativa': dict(
                contrato='fuente-erp-v1', lector='ACUSES_FISCALES',
                filtros={'rfc_empresa': 'AAA010101AAA', 'componente': 'ISR_PROPIO'},
                evidencia='Test', aprobado_por=self.user.pk)})

        with self.assertRaises(CoberturaIncompletaFuente):
            leer_corte_contrato(linea, linea.metadata['fuente_nativa'])
