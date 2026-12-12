import unittest
from copy import deepcopy
from datetime import date, datetime
from decimal import Decimal
from django.test import TestCase
from django.db import connection

from reportes.services_comisiones_bancarias_parciales import (
    normalizar_alias_concepto, normalizar_referencia, particionar_subtotales_conciliados,
)
from reportes.services_comisiones_bancarias_parejas import (
    emparejar_iva_sin_concepto, _entero, _prueba_fila,
)
from reportes import tests_comisiones_bancarias_parciales as fixtures_parciales

FECHA = datetime(2026, 7, 1, 12, 0, 0)
HASH = 'a' * 64


def _fila_base(id=1, folio='25558233', secuencia='65', monto='375', fecha=FECHA, hash_=HASH,
               cuenta_origen='111', cuenta_bancaria='222', tipo='cargo', moneda='MXN'):
    return dict(id=id, referencia='', monto=Decimal(monto), tipo=tipo, moneda=moneda, archivo_hash=hash_,
        raw_tipo='', fecha_transaccion=fecha, descripcion=(
            'Comisión | Administración de paquete de servicios Fecha de comision:01jul2026 '
            'por(375.00)mxn | $60.00 IVA Comisión | Recibo #117773032103'),
        raw={'folio': folio, 'secuencia': secuencia, 'cuenta_origen': cuenta_origen, 'cuenta_bancaria': cuenta_bancaria})


def _fila_iva(id=2, folio='25558233', secuencia='66', monto='60.00', fecha=FECHA, hash_=HASH,
              cuenta_origen='111', cuenta_bancaria='222', tipo='cargo', moneda='MXN',
              autorizacion='117773032103'):
    return dict(id=id, referencia='', monto=Decimal(monto), tipo=tipo, moneda=moneda, archivo_hash=hash_,
        raw_tipo='', fecha_transaccion=fecha, descripcion=(
            f'IVA Comisión | Número de Referencia: 5204-602 | Número de Autorización: {autorizacion}'),
        raw={'folio': folio, 'secuencia': secuencia, 'cuenta_origen': cuenta_origen, 'cuenta_bancaria': cuenta_bancaria})


_BASES = [{'id': 1, 'grupo': 'CENTRAL'}]
_PENDIENTES = [{'id': 2, 'componente': 'iva', 'importe': '60.00', 'causa': 'x'}]


class AliasConceptoLectorParcialTests(unittest.TestCase):
    """Alias textuales verificados: sólo en el lector parcial, prefijo exacto."""

    def test_chequera_dos_puntos_normaliza_a_etiqueta_reconocida(self):
        entrada = 'COMISION POR EMISION DE CHEQUERA - LIBRAMIENTO DE CHEQUE: (VENTANILLA)13.00'
        self.assertEqual(normalizar_alias_concepto(entrada), 'COMISION EMI.CHEQ - LIB.CHEQUE13.00')

    def test_chequera_punto_y_coma_normaliza(self):
        entrada = 'COMISION POR EMISION DE CHEQUERA - LIBRAMIENTO DE CHEQUE; (VENTANILLA)13.00'
        self.assertEqual(normalizar_alias_concepto(entrada), 'COMISION EMI.CHEQ - LIB.CHEQUE13.00')

    def test_chequera_variante_iva_conserva_prefijo_iva(self):
        entrada = 'IVA COMISION POR EMISION DE CHEQUERA - LIBRAMIENTO DE CHEQUE: (VENTANILLA)2.08'
        self.assertEqual(normalizar_alias_concepto(entrada), 'IVA COMISION EMI.CHEQ - LIB.CHEQUE2.08')

    def test_contratacion_dos_puntos_normaliza(self):
        entrada = 'COMISION CONTRATACION - AFILIACION DE COMERCIO: FISICO350.00'
        self.assertEqual(normalizar_alias_concepto(entrada), 'COMISION ALTA DE AFILIACION350.00')

    def test_contratacion_variante_iva_punto_y_coma(self):
        entrada = 'IVA COMISION CONTRATACION - AFILIACION DE COMERCIO; FISICO56.00'
        self.assertEqual(normalizar_alias_concepto(entrada), 'IVA COMISION ALTA DE AFILIACION56.00')

    def test_variante_ambigua_sin_parentesis_no_se_normaliza(self):
        entrada = 'COMISION POR EMISION DE CHEQUERA - LIBRAMIENTO DE CHEQUE: VENTANILLA'
        self.assertEqual(normalizar_alias_concepto(entrada), entrada)

    def test_fisico_sin_limite_no_absorbe_fisicologia(self):
        entrada = 'COMISION CONTRATACION - AFILIACION DE COMERCIO: FISICOLOGIA'
        self.assertEqual(normalizar_alias_concepto(entrada), entrada)

    def test_ventanilla_sin_limite_no_absorbe_otra(self):
        entrada = 'COMISION POR EMISION DE CHEQUERA - LIBRAMIENTO DE CHEQUE: (VENTANILLA)OTRA'
        self.assertEqual(normalizar_alias_concepto(entrada), entrada)

    def test_prefijo_distinto_no_absorbe_tpv_desconocido(self):
        entrada = 'TPV COMISION POR EMISION DE CHEQUERA - LIBRAMIENTO DE CHEQUE: (VENTANILLA)'
        self.assertEqual(normalizar_alias_concepto(entrada), entrada)

    def test_contratacion_otro_tipo_no_se_normaliza(self):
        entrada = 'COMISION CONTRATACION - AFILIACION DE COMERCIO: MORAL'
        self.assertEqual(normalizar_alias_concepto(entrada), entrada)

    def test_concepto_sin_coincidencia_queda_intacto(self):
        self.assertEqual(normalizar_alias_concepto('COMISION PAQUETE'), 'COMISION PAQUETE')


class PipelineChequeraContratacionTests(unittest.TestCase):
    """El lector parcial integrado con el clasificador estricto, sin cambiar su semántica."""

    def test_formatos_chequera_y_contratacion_clasifican_como_central(self):
        rows = [
            dict(id=1, referencia='', descripcion='COMISION POR EMISION DE CHEQUERA - LIBRAMIENTO DE CHEQUE: (VENTANILLA)',
                 monto=Decimal('13.00'), tipo='cargo', moneda='MXN', archivo_hash=HASH, raw_tipo=''),
            dict(id=2, referencia='', descripcion='IVA COMISION POR EMISION DE CHEQUERA - LIBRAMIENTO DE CHEQUE: (VENTANILLA)',
                 monto=Decimal('2.08'), tipo='cargo', moneda='MXN', archivo_hash=HASH, raw_tipo=''),
            dict(id=3, referencia='', descripcion='COMISION CONTRATACION - AFILIACION DE COMERCIO: FISICO',
                 monto=Decimal('350'), tipo='cargo', moneda='MXN', archivo_hash=HASH, raw_tipo=''),
            dict(id=4, referencia='', descripcion='IVA COMISION CONTRATACION - AFILIACION DE COMERCIO: FISICO',
                 monto=Decimal('56'), tipo='cargo', moneda='MXN', archivo_hash=HASH, raw_tipo=''),
        ]
        antes = deepcopy(rows)
        corte = particionar_subtotales_conciliados(rows, afiliaciones_sucursales=[], afiliaciones_ecommerce=[],
            control_base=Decimal('363'), control_iva=Decimal('58.08'))
        self.assertEqual(rows, antes)
        self.assertEqual(corte['pendientes'], [])
        self.assertEqual(corte['particion']['CENTRAL'], {'base': Decimal('363.00'), 'iva': Decimal('58.08')})
        self.assertEqual({b['id'] for b in corte['bases_verificadas']}, {1, 3})

    def test_variante_ambigua_sin_parentesis_queda_pendiente(self):
        rows = [dict(id=1, referencia='', monto=Decimal('13.00'), tipo='cargo', moneda='MXN',
            archivo_hash=HASH, raw_tipo='',
            descripcion='COMISION POR EMISION DE CHEQUERA - LIBRAMIENTO DE CHEQUE: VENTANILLA')]
        corte = particionar_subtotales_conciliados(rows, afiliaciones_sucursales=[], afiliaciones_ecommerce=[],
            control_base=Decimal('13.00'), control_iva=Decimal('0'))
        self.assertEqual([p['id'] for p in corte['pendientes']], [1])
        self.assertEqual(corte['bases_verificadas'], [])


class PieYContradiccionBeneTests(unittest.TestCase):
    """El normalizador parcial limpia el pie ANTES de comparar con BENE."""

    def test_pie_valido_no_oculta_contradiccion_bene(self):
        texto, referencia, conflicto = normalizar_referencia(
            'BENE 1234567 COMISION PAQUETE', '7654321 | NO. REF. /')
        self.assertEqual(texto, 'COMISION PAQUETE')
        self.assertEqual(referencia, '7654321')
        self.assertTrue(conflicto)

    def test_pie_valido_sin_contradiccion_conserva_referencia_limpia(self):
        texto, referencia, conflicto = normalizar_referencia(
            'BENE 1234567 COMISION PAQUETE', '1234567 | NO. REF. /')
        self.assertEqual(referencia, '1234567')
        self.assertFalse(conflicto)

    def test_sin_bene_pie_invalido_no_inventa_afiliacion(self):
        texto, referencia, conflicto = normalizar_referencia(
            'COMISION PAQUETE', '1234567 | COLA DESCONOCIDA')
        self.assertEqual(referencia, '1234567 | COLA DESCONOCIDA')
        self.assertFalse(conflicto)

    def test_cola_desconocida_con_prefijo_numerico_no_la_pisa_bene_y_conserva_conflicto(self):
        # limpiar_pie_referencia dejó una cola `|` desconocida con prefijo 7
        # dígitos distinto del BENE: no se sobreescribe y queda en conflicto.
        texto, referencia, conflicto = normalizar_referencia(
            'BENE 1234567 COMISION APLICACION DE TASAS DE DESCUENTO', '7654321 | COLA DESCONOCIDA')
        self.assertEqual(referencia, '7654321 | COLA DESCONOCIDA')
        self.assertTrue(conflicto)

    def test_cola_desconocida_prefijo_10_digitos_tampoco_se_pisa(self):
        texto, referencia, conflicto = normalizar_referencia(
            'BENE 1234567 COMISION PAQUETE', '7654321890 | COLA DESCONOCIDA')
        self.assertEqual(referencia, '7654321890 | COLA DESCONOCIDA')
        self.assertTrue(conflicto)

    def test_cola_desconocida_con_prefijo_igual_al_bene_se_conserva_sin_conflicto(self):
        # Mismo prefijo que el BENE pero con cola desconocida: no se limpia a 7
        # dígitos (quedará pendiente aguas abajo), y no inventa conflicto.
        texto, referencia, conflicto = normalizar_referencia(
            'BENE 1234567 COMISION PAQUETE', '1234567 | COLA DESCONOCIDA')
        self.assertEqual(referencia, '1234567 | COLA DESCONOCIDA')
        self.assertFalse(conflicto)

    def test_referencia_basura_sin_prefijo_bancario_sigue_politica_bene(self):
        for ref in ('', 'ABCDEF | XYZ', '12345678', '99'):
            with self.subTest(ref=ref):
                _, referencia, conflicto = normalizar_referencia(
                    'BENE 1234567 COMISION PAQUETE', ref)
                self.assertEqual(referencia, '1234567')
                self.assertFalse(conflicto)


class ControlGlobalSigueBloqueandoTests(unittest.TestCase):
    def test_un_centavo_de_diferencia_sigue_bloqueando(self):
        rows = fixtures_parciales.SubtotalesConciliadosTests().rows()
        from reportes.services_fuentes_nativas import CoberturaIncompletaFuente
        with self.assertRaises(CoberturaIncompletaFuente):
            particionar_subtotales_conciliados(rows, afiliaciones_sucursales=['9425979'],
                afiliaciones_ecommerce=['8059713'], control_base=Decimal('115.01'), control_iva=Decimal('18.40'))


class EmparejarIvaSinConceptoTests(unittest.TestCase):
    def test_pareja_valida_se_asigna_al_grupo_de_la_base(self):
        base, iva = _fila_base(), _fila_iva()
        resultado = emparejar_iva_sin_concepto([base, iva], bases_verificadas=_BASES, pendientes_iva=_PENDIENTES)
        self.assertEqual(resultado[2]['base_id'], 1)
        self.assertEqual(resultado[2]['grupo'], 'CENTRAL')
        prueba = resultado[2]['prueba']
        self.assertEqual(prueba['recibo'], '117773032103')
        self.assertEqual(prueba['monto_iva'], '60.00')
        self.assertNotIn('cuenta_origen', prueba)
        self.assertNotIn('cuenta_bancaria', prueba)

    def test_orden_de_entrada_no_afecta_el_resultado(self):
        base, iva = _fila_base(), _fila_iva()
        r1 = emparejar_iva_sin_concepto([base, iva], bases_verificadas=_BASES, pendientes_iva=_PENDIENTES)
        r2 = emparejar_iva_sin_concepto([iva, base], bases_verificadas=list(reversed(_BASES)),
            pendientes_iva=list(reversed(_PENDIENTES)))
        self.assertEqual(r1, r2)

    def test_ninguna_escritura_ni_mutacion(self):
        base, iva = _fila_base(), _fila_iva()
        filas = [base, iva]
        antes_filas, antes_bases, antes_pend = deepcopy(filas), deepcopy(_BASES), deepcopy(_PENDIENTES)
        emparejar_iva_sin_concepto(filas, bases_verificadas=_BASES, pendientes_iva=_PENDIENTES)
        self.assertEqual(filas, antes_filas)
        self.assertEqual(_BASES, antes_bases)
        self.assertEqual(_PENDIENTES, antes_pend)

    def test_sin_metadata_de_folio_secuencia_o_cuenta_sigue_pendiente(self):
        base, iva = _fila_base(), _fila_iva()
        for cambio in ({'raw': {}}, {'raw': {**iva['raw'], 'folio': ''}},
                       {'raw': {**iva['raw'], 'cuenta_origen': ''}}):
            iva_sin_meta = {**iva, **cambio}
            with self.subTest(cambio=cambio):
                resultado = emparejar_iva_sin_concepto([base, iva_sin_meta], bases_verificadas=_BASES,
                    pendientes_iva=_PENDIENTES)
                self.assertEqual(resultado, {})

    def test_rechaza_campos_distintos_o_ausentes(self):
        base = _fila_base()
        casos = {
            'hash_distinto': _fila_iva(hash_='b' * 64),
            'fecha_distinta': _fila_iva(fecha=datetime(2026, 7, 2, 12, 0, 0)),
            'tipo_distinto': _fila_iva(tipo='abono'),
            'moneda_distinta': _fila_iva(moneda='USD'),
            'cuenta_origen_distinta': _fila_iva(cuenta_origen='999'),
            'cuenta_bancaria_distinta': _fila_iva(cuenta_bancaria='999'),
            'folio_distinto': _fila_iva(folio='1'),
            'secuencia_no_consecutiva': _fila_iva(secuencia='70'),
            'autorizacion_distinta_del_recibo': _fila_iva(autorizacion='000000000000'),
            'monto_iva_distinto_del_declarado': _fila_iva(monto='61.00'),
        }
        for nombre, iva in casos.items():
            with self.subTest(caso=nombre):
                resultado = emparejar_iva_sin_concepto([base, iva], bases_verificadas=_BASES,
                    pendientes_iva=_PENDIENTES)
                self.assertEqual(resultado, {}, nombre)

    def test_base_desconocida_no_se_empareja(self):
        iva = _fila_iva()
        resultado = emparejar_iva_sin_concepto([iva], bases_verificadas=[{'id': 99, 'grupo': 'CENTRAL'}],
            pendientes_iva=_PENDIENTES)
        self.assertEqual(resultado, {})

    def test_dos_bases_candidatas_dejan_el_iva_pendiente(self):
        base1, base2, iva = _fila_base(id=1), _fila_base(id=5), _fila_iva()
        bases = [{'id': 1, 'grupo': 'CENTRAL'}, {'id': 5, 'grupo': 'SUCURSALES'}]
        resultado = emparejar_iva_sin_concepto([base1, base2, iva], bases_verificadas=bases,
            pendientes_iva=_PENDIENTES)
        self.assertEqual(resultado, {})

    def test_dos_ivas_candidatos_para_la_misma_base_dejan_ambos_pendientes(self):
        base, iva1, iva2 = _fila_base(), _fila_iva(id=2), _fila_iva(id=4)
        pendientes = [{'id': 2, 'componente': 'iva', 'importe': '60.00', 'causa': 'x'},
                      {'id': 4, 'componente': 'iva', 'importe': '60.00', 'causa': 'x'}]
        resultado = emparejar_iva_sin_concepto([base, iva1, iva2], bases_verificadas=_BASES, pendientes_iva=pendientes)
        self.assertEqual(resultado, {})

    def test_folio_grande_se_conserva_sin_redondeo(self):
        folio = '9007199254740993'  # 2^53 + 1: un float lo colapsaría
        base, iva = _fila_base(folio=folio), _fila_iva(folio=folio)
        resultado = emparejar_iva_sin_concepto([base, iva], bases_verificadas=_BASES, pendientes_iva=_PENDIENTES)
        self.assertEqual(resultado[2]['prueba']['folio'], folio)

    def test_folio_sufijo_punto_cero_se_acepta_como_entero(self):
        base, iva = _fila_base(folio='25558233.0'), _fila_iva(folio='25558233.0')
        resultado = emparejar_iva_sin_concepto([base, iva], bases_verificadas=_BASES, pendientes_iva=_PENDIENTES)
        self.assertEqual(resultado[2]['prueba']['folio'], '25558233')

    def test_folio_no_entero_rechaza_el_emparejamiento(self):
        for folio in ('NaN', 'Infinity', '-5', '6.5', '1e5', '9,007', '1.01'):
            base, iva = _fila_base(folio=folio), _fila_iva(folio=folio)
            with self.subTest(folio=folio):
                resultado = emparejar_iva_sin_concepto([base, iva], bases_verificadas=_BASES,
                    pendientes_iva=_PENDIENTES)
                self.assertEqual(resultado, {})

    def test_evidencia_ausente_fecha_moneda_o_tipo_no_empareja(self):
        base = _fila_base()
        iva_sin_fecha = {**_fila_iva(), 'fecha_transaccion': None}
        iva_sin_moneda = {k: v for k, v in _fila_iva().items() if k != 'moneda'}
        iva_sin_tipo = {k: v for k, v in _fila_iva().items() if k != 'tipo'}
        for nombre, iva in (('sin_fecha', iva_sin_fecha), ('sin_moneda', iva_sin_moneda),
                            ('sin_tipo', iva_sin_tipo)):
            with self.subTest(caso=nombre):
                self.assertEqual(emparejar_iva_sin_concepto([base, iva], bases_verificadas=_BASES,
                    pendientes_iva=_PENDIENTES), {})

    def test_dos_fechas_faltantes_no_se_consideran_iguales(self):
        base = {**_fila_base(), 'fecha_transaccion': None}
        iva = {**_fila_iva(), 'fecha_transaccion': None}
        self.assertEqual(emparejar_iva_sin_concepto([base, iva], bases_verificadas=_BASES,
            pendientes_iva=_PENDIENTES), {})

    def test_iva_con_concepto_explicito_no_se_transforma_aunque_tenga_token(self):
        # Cabecera antes del primer `|` no es exactamente IVA COMISION: es IVA de
        # una TPV con descripción propia; no debe emparejarse aunque tenga folio,
        # secuencia, cuentas y token de autorización coincidentes.
        iva = _fila_iva()
        iva['descripcion'] = ('IVA Comisión Aplicación de Tasas de Descuento '
                              '| Número de Autorización: 117773032103')
        base = _fila_base()
        self.assertEqual(emparejar_iva_sin_concepto([base, iva], bases_verificadas=_BASES,
            pendientes_iva=_PENDIENTES), {})

    def test_autorizacion_ambigua_en_el_iva_no_se_elige_por_orden(self):
        iva = _fila_iva()
        iva['descripcion'] += ' | Número de Autorización: 222222222222'
        base = _fila_base()
        self.assertEqual(emparejar_iva_sin_concepto([base, iva], bases_verificadas=_BASES,
            pendientes_iva=_PENDIENTES), {})

    def test_recibo_ambiguo_en_la_base_no_se_elige_por_orden(self):
        base = _fila_base()
        base['descripcion'] += ' | Recibo #999999999999'
        iva = _fila_iva()
        self.assertEqual(emparejar_iva_sin_concepto([base, iva], bases_verificadas=_BASES,
            pendientes_iva=_PENDIENTES), {})

    def test_iva_declarado_ambiguo_en_la_base_no_se_elige_por_orden(self):
        base = _fila_base()
        base['descripcion'] += ' | $70.00 IVA Comisión'
        iva = _fila_iva()
        self.assertEqual(emparejar_iva_sin_concepto([base, iva], bases_verificadas=_BASES,
            pendientes_iva=_PENDIENTES), {})


class EnteroExactoTests(unittest.TestCase):
    def test_acepta_digitos_y_sufijo_punto_cero(self):
        self.assertEqual(_entero('65'), 65)
        self.assertEqual(_entero('25558233.0'), 25558233)
        self.assertEqual(_entero('  65  '), 65)

    def test_conserva_numeros_grandes_sin_redondeo(self):
        grande = '9' * 20
        self.assertEqual(_entero(grande), int(grande))

    def test_rechaza_no_enteros_y_fuera_de_rango(self):
        for valor in (None, '', 'NaN', 'Infinity', '-5', '+5', '6.5', '1e5',
                      '1.01', '12,3', '0x10', '.0', '12.', '9' * 21):
            with self.subTest(valor=valor):
                self.assertIsNone(_entero(valor))


class PruebaFilaTests(unittest.TestCase):
    def test_fila_valida_devuelve_folio_y_secuencia_enteros(self):
        prueba = _prueba_fila(_fila_base())
        self.assertEqual(prueba['folio'], 25558233)
        self.assertEqual(prueba['secuencia'], 65)

    def test_fecha_date_es_aceptada(self):
        self.assertIsNotNone(_prueba_fila({**_fila_base(), 'fecha_transaccion': date(2026, 7, 1)}))

    def test_rechaza_evidencia_ausente(self):
        casos = [
            {'fecha_transaccion': None},
            {'moneda': 'USD'},
            {'tipo': 'cheque'},
            {'archivo_hash': None},
            {'archivo_hash': ''},
            {'raw': {'folio': '1', 'secuencia': '2', 'cuenta_origen': '', 'cuenta_bancaria': '222'}},
            {'raw': {'folio': '1', 'secuencia': '2', 'cuenta_origen': '111', 'cuenta_bancaria': ''}},
            {'raw': {'folio': 'x', 'secuencia': '2', 'cuenta_origen': '111', 'cuenta_bancaria': '222'}},
        ]
        for cambio in casos:
            with self.subTest(cambio=cambio):
                self.assertIsNone(_prueba_fila({**_fila_base(), **cambio}))


class EmparejamientoIvaIntegracionTests(TestCase):
    """Integración nativa: lector consume movimientos emparejados, sin mock."""

    def setUp(self):
        from reportes.tests_comisiones_bancarias import ComisionesLectorBancarioTests
        self.fixture = ComisionesLectorBancarioTests()
        self.fixture.setUp()
        self.linea = self.fixture.linea
        self.contrato = self.fixture.contrato
        self.cuenta = self.fixture.cuenta
        self.movimientos = self.fixture.movimientos

    def test_consumidor_nativo_empareja_iva_sin_concepto_y_registra_ids_exactos(self):
        """Caso 1: base 15 e IVA 2.40, parejaIDs exactos, sin pendientes sin asignar."""
        from django.test.utils import CaptureQueriesContext

        # Reemplazar índices 4/5: solo descripciones y metadata de raw (sin cambiar montos)
        self.movimientos[4].descripcion = 'COMISION PAQUETE CUENTA | $1.60 IVA COMISION | Recibo #123456789'
        self.movimientos[4].extra_raw = {
            'source': 'manual_csv', 'archivo_hash': 'a'*64, 'referencia': '',
            'raw': {'folio': '12345.0', 'secuencia': '65', 'cuenta_origen': '111', 'cuenta_bancaria': '222'}
        }
        self.movimientos[4].save(update_fields=['descripcion', 'extra_raw'])

        self.movimientos[5].descripcion = 'IVA COMISION | Numero de Autorizacion:123456789'
        self.movimientos[5].extra_raw = {
            'source': 'manual_csv', 'archivo_hash': 'a'*64, 'referencia': '',
            'raw': {'folio': '12345.0', 'secuencia': '66', 'cuenta_origen': '111', 'cuenta_bancaria': '222'}
        }
        self.movimientos[5].save(update_fields=['descripcion', 'extra_raw'])

        self.contrato['filtros']['grupo'] = 'CENTRAL'
        from reportes.services_fuentes_nativas import leer_corte_contrato
        monto, ref = leer_corte_contrato(self.linea, self.contrato)

        self.assertEqual(monto, Decimal('15'))
        self.assertEqual(Decimal(ref['iva_separado']), Decimal('2.40'))
        self.assertNotIn('importe_sin_asignar', ref)
        self.assertIn('emparejamientos_iva', ref)
        emparejamientos = ref['emparejamientos_iva']
        self.assertEqual(len(emparejamientos), 1)
        pareja = emparejamientos[0]
        self.assertEqual(pareja['iva_id'], self.movimientos[5].id)
        self.assertEqual(pareja['base_id'], self.movimientos[4].id)
        self.assertEqual(pareja['grupo'], 'CENTRAL')
        self.assertEqual(pareja['prueba']['recibo'], '123456789')
        self.assertEqual(pareja['prueba']['folio'], '12345')

        with CaptureQueriesContext(connection) as queries:
            monto2, ref2 = leer_corte_contrato(self.linea, self.contrato)
        self.assertEqual(monto2, monto)
        self.assertEqual(ref2['emparejamientos_iva'], emparejamientos)
        dml_count = sum(1 for q in queries if q['sql'].lstrip().split()[0].upper() in {'INSERT','UPDATE','DELETE'})
        self.assertEqual(dml_count, 0)
        from syncfy_client.models import MovimientoBancario
        from reportes.models import GastoOperativoMensual
        self.assertEqual(MovimientoBancario.objects.count(), 6)
        self.assertEqual(GastoOperativoMensual.objects.count(), 0)

    def test_sin_folio_iva_deja_iva_pendiente_y_base_sin_inventar(self):
        """Caso 2: quitar folio del IVA (índice 5) deja IVA 1.60 pendiente, central IVA 0.80."""
        # Base con folio y metadata completa
        self.movimientos[4].descripcion = 'COMISION PAQUETE CUENTA | $1.60 IVA COMISION | Recibo #123456789'
        self.movimientos[4].extra_raw = {
            'source': 'manual_csv', 'archivo_hash': 'a'*64, 'referencia': '',
            'raw': {'folio': '12345.0', 'secuencia': '65', 'cuenta_origen': '111', 'cuenta_bancaria': '222'}
        }
        self.movimientos[4].save(update_fields=['descripcion', 'extra_raw'])

        # IVA sin folio: no emparejable (mantiene monto 1.60)
        self.movimientos[5].descripcion = 'IVA COMISION | Numero de Autorizacion:123456789'
        self.movimientos[5].extra_raw = {
            'source': 'manual_csv', 'archivo_hash': 'a'*64, 'referencia': '',
            'raw': {'secuencia': '66', 'cuenta_origen': '111', 'cuenta_bancaria': '222'}
        }
        self.movimientos[5].save(update_fields=['descripcion', 'extra_raw'])

        self.contrato['filtros']['grupo'] = 'CENTRAL'
        from reportes.services_fuentes_nativas import leer_corte_contrato
        monto, ref = leer_corte_contrato(self.linea, self.contrato)

        self.assertEqual(monto, Decimal('15'))
        self.assertNotIn('emparejamientos_iva', ref)
        self.assertIn('importe_sin_asignar', ref)
        self.assertEqual(Decimal(ref['importe_sin_asignar']['iva']), Decimal('1.60'))
        self.assertEqual(Decimal(ref['iva_separado']), Decimal('0.80'))

    def test_iva_distinto_permanece_sin_pareja_y_diferencia_fiscal_visible(self):
        """El criterio parcial no rellena ni empareja un IVA cuyo monto contradice la prueba."""

        # Base con metadata para emparejamiento (monto 10 sin cambiar)
        self.movimientos[4].descripcion = 'COMISION PAQUETE CUENTA | $1.60 IVA COMISION | Recibo #123456789'
        self.movimientos[4].extra_raw = {
            'source': 'manual_csv', 'archivo_hash': 'a'*64, 'referencia': '',
            'raw': {'folio': '12345.0', 'secuencia': '65', 'cuenta_origen': '111', 'cuenta_bancaria': '222'}
        }
        self.movimientos[4].save(update_fields=['descripcion', 'extra_raw'])

        # IVA distinto del control CFDI (1.60 en CFDI, 1.61 en movimiento)
        self.movimientos[5].descripcion = 'IVA COMISION | Numero de Autorizacion:123456789'
        self.movimientos[5].monto = Decimal('1.61')
        self.movimientos[5].extra_raw = {
            'source': 'manual_csv', 'archivo_hash': 'a'*64, 'referencia': '',
            'raw': {'folio': '12345.0', 'secuencia': '66', 'cuenta_origen': '111', 'cuenta_bancaria': '222'}
        }
        self.movimientos[5].save(update_fields=['descripcion', 'monto', 'extra_raw'])

        self.contrato['filtros']['grupo'] = 'CENTRAL'
        from reportes.services_fuentes_nativas import leer_corte_contrato
        monto, ref = leer_corte_contrato(self.linea, self.contrato)
        self.assertEqual(monto, Decimal('15'))
        self.assertNotIn('emparejamientos_iva', ref)
        self.assertEqual(Decimal(ref['iva_separado']), Decimal('0.80'))
        self.assertEqual(Decimal(ref['importe_sin_asignar']['iva']), Decimal('1.61'))
        self.assertEqual(ref['conciliacion_fiscal']['diferencia'], {'base': '0.00', 'iva': '0.01'})
        self.assertTrue(any('Diferencia fiscal' in p for p in ref['pendientes']))


if __name__ == '__main__':
    unittest.main()
