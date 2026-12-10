"""Lector fiscal tipado para partidas 1825/1838: ISR propio y recargos desde acuses PDF.

Lee TODAS las operaciones del mes (sin filtro tipo), valida cada una,
extrae componente exacto con validacion strict.
"""
import hashlib
import re
from decimal import Decimal, InvalidOperation
from typing import Any

from django.db.models import Q, FilteredRelation

from sat_client.services.historial import validar_documento_fiscal
from sat_client.models import OperacionFiscal
from reportes.services_fuentes_nativas import (
    CoberturaIncompletaFuente, ContratoInvalido,
)
from rentabilidad.services_historial import digest

CENT = Decimal('0.01')
RFC_PATTERN = r'[A-ZÑ&]{3,4}[0-9]{6}[A-Z0-9]{3}'
DECIMAL_PATTERN = r'(?:0|[1-9][0-9]{0,15})(?:\.[0-9]{1,2})?'

_MAX_ROWS = 20
_MAX_TOTAL_MIB = 20
_MAX_DOC_MIB = 10
_MAX_CONCEPTS_PER_DOC = 50
_MAX_CONCEPTS_TOTAL = 100


def _parse_decimal(valor: Any) -> Decimal:
    """Parsea Decimal desde string con validacion strict."""
    if not isinstance(valor, str):
        raise ValueError(f'Decimal debe ser string, no {type(valor).__name__}')
    if not re.fullmatch(DECIMAL_PATTERN, valor.strip()):
        raise ValueError(f'Formato invalido: {valor!r}')
    try:
        d = Decimal(valor.strip())
        if not d.is_finite() or d < 0:
            raise ValueError(f'Debe ser finito y >=0: {d}')
        return d.quantize(CENT)
    except InvalidOperation as exc:
        raise ValueError(str(exc)) from exc


def _corte_acuses_fiscales(linea, contrato):
    """Lector ACUSES_FISCALES: single SQL, FilteredRelation, iterator chunk_size=1."""
    filtros = contrato['filtros']

    # Validar tipos ANTES membership
    rfc = filtros.get('rfc_empresa')
    if not isinstance(rfc, str):
        raise ContratoInvalido(f'rfc_empresa debe ser str, no {type(rfc).__name__}')
    rfc = rfc.strip().upper()
    if not re.fullmatch(RFC_PATTERN, rfc):
        raise ContratoInvalido(f'RFC invalido: {rfc!r}')

    componente = filtros.get('componente')
    if not isinstance(componente, str):
        raise ContratoInvalido(f'componente debe ser str, no {type(componente).__name__}')
    if componente not in ('ISR_PROPIO', 'RECARGOS'):
        raise ContratoInvalido(f'componente debe ser ISR_PROPIO o RECARGOS, no {componente!r}')

    periodo = linea.periodo
    if periodo.day != 1:
        raise ContratoInvalido(f'El período debe comenzar el día 1, no el día {periodo.day}')

    # Single SQL: ops LEFT JOIN acuse (clase=acuse) via FilteredRelation
    qs = (
        OperacionFiscal.objects
        .filter(rfc=rfc, ejercicio=periodo.year, periodicidad='mensual', periodo=periodo.month)
        .annotate(acuse=FilteredRelation('documentos', condition=Q(documentos__clase='acuse')))
        .values(
            'id', 'numero_operacion', 'tipo_declaracion',
            'ejercicio', 'periodicidad', 'periodo', 'fecha_presentacion',
            'acuse__id', 'acuse__sha256', 'acuse__contenido',
            'acuse__nombre_original', 'acuse__fuente',
        )
        .order_by('id', 'acuse__id')
        .iterator(chunk_size=1)
    )

    rows = []
    row_count = 0
    total_bytes = 0

    for row in qs:
        row_count += 1
        # Row 21 fails BEFORE parse
        if row_count > _MAX_ROWS:
            raise CoberturaIncompletaFuente(
                f'Consulta retorno mas de {_MAX_ROWS} filas (ops x acuses); limite superado.'
            )
        # Byte limit guard as we stream
        contenido = row['acuse__contenido']
        if contenido is not None:
            doc_bytes = len(bytes(contenido))
            if doc_bytes > _MAX_DOC_MIB * 1024 * 1024:
                raise CoberturaIncompletaFuente(
                    f'PDF acuse {row["acuse__id"]} > {_MAX_DOC_MIB} MiB.'
                )
            total_bytes += doc_bytes
            if total_bytes > _MAX_TOTAL_MIB * 1024 * 1024:
                raise CoberturaIncompletaFuente(
                    f'Total acuses > {_MAX_TOTAL_MIB} MiB.'
                )
        rows.append(row)

    if not rows:
        # Contrato existe pero sin registros -> CoberturaIncompletaFuente (no SinConfiguracion)
        raise CoberturaIncompletaFuente(
            f'No hay operaciones de {rfc} para {periodo:%Y-%m}.'
        )

    # Group rows by op id; duplicate op id = multiple acuses on that op
    ops_seen: dict = {}
    for row in rows:
        op_id = row['id']
        ops_seen.setdefault(op_id, []).append(row)

    for op_id, op_rows in ops_seen.items():
        if len(op_rows) > 1:
            raise CoberturaIncompletaFuente(
                f'Operacion {op_rows[0]["numero_operacion"]} tiene {len(op_rows)} acuses; '
                'se requiere exactamente 1.'
            )

    op_rows_list = [v[0] for v in ops_seen.values()]

    # Validate all Normal and have acuse
    for row in op_rows_list:
        if row['tipo_declaracion'] != 'Normal':
            raise CoberturaIncompletaFuente(
                f'Operacion {row["numero_operacion"]} no es Normal '
                f'(es {row["tipo_declaracion"]}); se requieren solo operaciones Normal.'
            )
        if row['acuse__id'] is None:
            raise CoberturaIncompletaFuente(
                f'Operacion {row["numero_operacion"]} no tiene acuse incorporado.'
            )

    # Validar identidad y extraer conceptos del PDF original con el parser vigente.
    concepto_meta = []  # (op_id, acuse_id, sha256, concepto_dict)
    total_concepts = 0

    for row in op_rows_list:
        contenido_bytes = bytes(row['acuse__contenido'])
        computed_sha = hashlib.sha256(contenido_bytes).hexdigest()
        if computed_sha != row['acuse__sha256']:
            raise CoberturaIncompletaFuente(
                f'SHA256 no coincide en acuse {row["acuse__id"]} '
                f'(op {row["numero_operacion"]}).'
            )

        datos = {key: row[key] for key in ('numero_operacion', 'tipo_declaracion',
            'ejercicio', 'periodicidad', 'periodo')}
        datos.update(rfc=rfc, fecha_presentacion=row['fecha_presentacion'].isoformat(),
            clase='acuse', nombre_original=row['acuse__nombre_original'], fuente=row['acuse__fuente'])
        try:
            _, _, _, _, conceptos, sha_validado = validar_documento_fiscal(
                contenido=contenido_bytes, datos=datos)
        except Exception as exc:
            raise CoberturaIncompletaFuente(
                f'No se pudo validar el acuse {row["acuse__id"]}.') from exc
        if sha_validado != computed_sha:
            raise CoberturaIncompletaFuente('La validación del acuse devolvió una huella diferente.')
        if len(conceptos) > _MAX_CONCEPTS_PER_DOC:
            raise CoberturaIncompletaFuente(
                f'Acuse {row["acuse__id"]} tiene {len(conceptos)} conceptos; '
                f'max {_MAX_CONCEPTS_PER_DOC}.'
            )
        total_concepts += len(conceptos)
        if total_concepts > _MAX_CONCEPTS_TOTAL:
            raise CoberturaIncompletaFuente(
                f'Total conceptos {total_concepts} > {_MAX_CONCEPTS_TOTAL}.'
            )

        for concepto_dict in conceptos:
            concepto_meta.append((
                row['id'], row['acuse__id'], row['acuse__sha256'], concepto_dict
            ))

    # Track duplicate normalized concept identity globally (per op) -> fail closed
    concepto_norm_seen: set = set()
    for op_id, acuse_id, sha256, concepto_dict in concepto_meta:
        concepto_texto = (concepto_dict.get('concepto') or '').strip()
        norm_key = ' '.join(concepto_texto.upper().split())
        if norm_key in concepto_norm_seen:
            raise CoberturaIncompletaFuente(
                f'Concepto duplicado "{concepto_texto}" en operacion {op_id}; '
                'fallo cerrado.'
            )
        concepto_norm_seen.add(norm_key)

    # Extract component
    monto = Decimal('0')
    # recibos_por_concepto: list of dicts with op_id, acuse_id, sha256, concepto, campo, monto
    recibos_por_concepto = []
    campos_missing = []  # (acuse_id, op_id, concepto, campo_faltante)

    if componente == 'ISR_PROPIO':
        isr_hits = []
        for op_id, acuse_id, sha256, concepto_dict in concepto_meta:
            concepto_texto = (concepto_dict.get('concepto') or '').strip()
            concepto_norm = ' '.join(concepto_texto.upper().split())
            if concepto_norm == 'ISR PERSONAS MORALES':
                isr_hits.append((op_id, acuse_id, sha256, concepto_dict))

        if len(isr_hits) == 0:
            raise CoberturaIncompletaFuente(
                'No se encontro concepto exacto "ISR PERSONAS MORALES"; '
                'CoberturaIncompletaFuente.'
            )

        # ISR duplicado globalmente -> rechazar (en misma op o en ops distintas)
        if len(isr_hits) > 1:
            raise CoberturaIncompletaFuente(
                f'ISR PERSONAS MORALES aparece {len(isr_hits)} veces; '
                'duplicado global rechazado.'
            )

        op_id, acuse_id, sha256, concepto_dict = isr_hits[0]
        if 'impuesto_a_cargo' not in concepto_dict:
            raise CoberturaIncompletaFuente(
                'ISR PERSONAS MORALES falta campo impuesto_a_cargo; '
                'CoberturaIncompletaFuente.'
            )
        try:
            monto = _parse_decimal(concepto_dict['impuesto_a_cargo'])
        except ValueError as exc:
            raise CoberturaIncompletaFuente(f'ISR impuesto_a_cargo: {exc}') from exc

        recibos_por_concepto.append({
            'campo': 'impuesto_a_cargo',
            'acuse_id': acuse_id,
            'op_id': op_id,
            'sha256_pdf': sha256,
            'concepto': 'ISR PERSONAS MORALES',
            'monto': str(monto),
            'periodo_declarado': periodo.isoformat(),
        })

    elif componente == 'RECARGOS':
        # Suma solo campo recargos explicito incl 0; sin recargos -> missing pending
        for op_id, acuse_id, sha256, concepto_dict in concepto_meta:
            concepto_texto = (concepto_dict.get('concepto') or '').strip()
            if 'recargos' in concepto_dict:
                try:
                    valor = _parse_decimal(concepto_dict['recargos'])
                    monto += valor
                    recibos_por_concepto.append({
                        'campo': 'recargos',
                        'acuse_id': acuse_id,
                        'op_id': op_id,
                        'sha256_pdf': sha256,
                        'concepto': concepto_texto,
                        'monto': str(valor),
                        'periodo_declarado': periodo.isoformat(),
                    })
                except ValueError as exc:
                    raise CoberturaIncompletaFuente(f'Recargos invalido: {exc}') from exc
            else:
                campos_missing.append({
                    'acuse_id': acuse_id,
                    'op_id': op_id,
                    'concepto': concepto_texto,
                    'campo_faltante': 'recargos',
                })

        if not recibos_por_concepto:
            raise CoberturaIncompletaFuente(
                'Ningun concepto tiene campo recargos.'
            )

    # Referencias: IDs op/doc, SHA PDF, concepto, componente/monto, periodo declarado
    # Digest incluye PDF SHAs (no solo importe+ID)
    referencias = {
        'operaciones_ids': [row['id'] for row in op_rows_list],
        'acuses_ids': [row['acuse__id'] for row in op_rows_list],
        'documentos_sha256': [row['acuse__sha256'] for row in op_rows_list],
        'componente': componente,
        'monto': str(monto),
        'periodo': periodo.isoformat(),
        'recibos_por_concepto': recibos_por_concepto,
        'origen_sha256': digest({'recibos': recibos_por_concepto,
            'documentos': [row['acuse__sha256'] for row in op_rows_list],
            'componente': componente, 'periodo': periodo.isoformat()}),
        'pendientes': [
            'El expediente contiene acuses disponibles; '
            'no acredita cierre fiscal ni declaraciones fuera de este archivo.'
        ],
    }

    if campos_missing:
        referencias['campos_faltantes'] = campos_missing
        referencias['pendientes'].append(
            f'Faltaron campos recargos en {len(campos_missing)} concepto(s); pendiente fiscal.'
        )

    return monto, referencias


def corte_acuses_fiscales(linea, contrato):
    """Despacha el lector con validacion de contrato."""
    return _corte_acuses_fiscales(linea, contrato)
