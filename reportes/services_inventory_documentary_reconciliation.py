"""Explain documentary cut differences without changing balances or approving stock."""
import base64
from datetime import datetime, timezone as utc
from decimal import Decimal
import hashlib
import json
import re
from zoneinfo import ZoneInfo

from django.core.exceptions import PermissionDenied
from django.db import transaction
from pos_bridge.models import PointProductHistoryRow, PointTransferLine
from pos_bridge.services.audit_stock_history_service import AuditStockHistoryError
from pos_bridge.services.historical_inventory_capture import HistoricalInventoryCaptureError
from reportes.models import ProductInventoryAuditCase, ProductInventoryAuditEvent

CONTRACT = 'POINT_DOCUMENTARY_CUT_RECONCILIATION_V1'
LOCAL = ZoneInfo('America/Mazatlan')
ZERO = Decimal(0)


def require(condition):
    if not condition:
        raise ValueError('La evidencia documental no acredita el cruce completo.')


def number(value):
    require(not isinstance(value, bool))
    result = Decimal(str(value))
    require(result.is_finite())
    return result


def payload(proof, path, params):
    require(proof['path'] == path and json.dumps(proof['params'], sort_keys=True) == json.dumps(params, sort_keys=True) and proof['status'] == 200)
    wire = base64.b64decode(proof['wire_base64'], validate=True)
    require(hashlib.sha256(wire).hexdigest() == proof['wire_sha256'])
    require(len(wire) <= 2_000_000)
    data = json.loads(wire)
    # JSON booleans/numbers retain their types; a hash alone does not bind edited payloads.
    require(json.dumps(data, sort_keys=True) == json.dumps(proof['payload'], sort_keys=True))
    require(datetime.fromisoformat(proof['retrieved_at']).tzinfo is not None)
    return data


def only(rows):
    require(isinstance(rows, list) and len(rows) == 1 and isinstance(rows[0], dict))
    return rows[0]


def instant(value, stock=False):
    result = datetime.fromisoformat(value.replace('Z', '+00:00'))
    return result.replace(tzinfo=utc.utc if stock else LOCAL) if result.tzinfo is None else result


def in_month(case, value):
    return value.astimezone(LOCAL).date().replace(day=1) == case.month


def folio(value):
    match = re.fullmatch(r'(?:NOTA-)?0*(\d+)', str(value))
    require(match is not None)
    require(int(match[1]) > 0)
    return int(match[1])


def stock_documents(case, proof, movement):
    mid = proof['movement_id']
    require(type(mid) is int and movement['FK_Movimiento'] == mid and movement['Cancelado'] is False)
    header = payload(proof['stock_header'], '/Stock/GetHeader', {'idMov': mid})
    detail = payload(proof['stock_detail'], '/Stock/GetDetalle', {'idMov': mid})
    line = only([r for r in detail if r.get('Articulo') == case.product.name])
    require(number(line['Cantidad']) == number(movement['Cantidad']) > ZERO)
    return header


def sale_delta(case, proof, movement):
    header = stock_documents(case, proof, movement)
    require(movement['Movimiento'] == 'VENTA' and isinstance(header, dict))
    nid = proof['note_id']
    require(type(nid) is int and nid > 0)
    lookup = proof['listing']['params']
    require(str(lookup['idProducto']) == case.product.external_id and str(lookup['idSucursal']) == case.branch.external_id)
    require(lookup['fechaInicio'] == lookup['fechaFin'])
    listing = payload(proof['listing'], '/Ventas/getVentasByProducto', lookup)
    listed = only([r for r in listing if r.get('PK_Nota') == nid])
    require(listed['Cancelada'] is False and str(listed['PK_Sucursal']) == case.branch.external_id)
    note = only(payload(proof['note_header'], '/Clientes/get_encabezado_nota/', {'id_nota': nid}))
    lines = payload(proof['note_detail'], '/Clientes/get_detalle_nota/', {'id_nota': nid})
    line = only([r for r in lines if r.get('Codigo') == case.product.sku])
    require(str(note['FK_Sucursal']) == case.branch.external_id and header['Sucursal'] == case.branch.name)
    require(folio(note['Folio']) == folio(header['Folio']) == folio(listed['Folio']))
    require(header['Fecha'] == movement['Fecha'] and number(line['Cantidad']) == number(movement['Cantidad']))
    commercial = instant(note['Fecha_Hora'])
    require(in_month(case, commercial) and not in_month(case, instant(movement['Fecha'], stock=True)))
    require(instant(listed['Fecha_hora']).date() == commercial.date())
    require(datetime.fromtimestamp(lookup['fechaInicio']/1000, utc.utc).astimezone(LOCAL).date() == commercial.date())
    return number(line['Cantidad'])


def transfer_identity(case, proof, movement, rows):
    header = only(stock_documents(case, proof, movement))
    first = rows[0]
    require(all(r.origin_branch_id == first.origin_branch_id and r.destination_branch_id == first.destination_branch_id for r in rows))
    raw = first.raw_payload['transfer']
    require(raw.get('Cancelado') is False and raw.get('isRecibido') is True)
    for source, target in (('Sucursal_Provee','Sucursal_origen'),('Sucursal_Solicitante','Sucursal_destino'),
                           ('Fecha_registro','Fecha_registro'),('Fecha_envio','Fecha_envio'),('Fecha_recepcion','Fecha_recepcion')):
        require(raw[source] == header[target])
    for row in rows:
        detail = row.raw_payload['detail']
        require(detail['isInsumo'] is False and str(detail['FK_articulo']) == case.product.external_id)
        require(row.raw_payload['transfer'] == raw)
    incoming = first.destination_branch_id == case.branch_id
    require(incoming or first.origin_branch_id == case.branch_id)
    field = 'Fecha_recepcion' if incoming else 'Fecha_envio'
    require(movement['Movimiento'] == ('ENTRADA POR TRANSFERENCIA' if incoming else 'SALIDA POR TRANSFERENCIA'))
    # SQL rounding differs by milliseconds; this compares the same recorded second, never an offset.
    require(instant(header[field], stock=True).replace(microsecond=0) == instant(movement['Fecha'], stock=True).replace(microsecond=0))
    return incoming


def transfer_delta(case, proof, movement, rows):
    require(len(rows) == 1)
    incoming = transfer_identity(case, proof, movement, rows)
    row = rows[0]
    quantity = number(row.raw_payload['detail']['Recibido' if incoming else 'Enviado'])
    require(quantity == number(movement['Cantidad']))
    commercial = row.received_at if incoming else row.sent_at
    require(commercial is not None and commercial.tzinfo is not None)
    stock_in = in_month(case, instant(movement['Fecha'], stock=True))
    commercial_in = in_month(case, commercial)
    require(stock_in != commercial_in)
    return quantity * (int(stock_in)-int(commercial_in)) * (1 if incoming else -1)


def transfer_rows(ids):
    require(ids and all(type(pk) is int and pk > 0 for pk in ids) and len(ids) == len(set(ids)))
    rows = list(PointTransferLine.objects.filter(pk__in=ids))
    require(len(rows) == len(ids))
    first = rows[0]
    raw = first.raw_payload['transfer']
    candidates = PointTransferLine.objects.filter(origin_branch_id=first.origin_branch_id,
        destination_branch_id=first.destination_branch_id,
        raw_payload__transfer__Fecha_registro=raw['Fecha_registro'],
        raw_payload__transfer__Fecha_envio=raw['Fecha_envio'],
        raw_payload__transfer__Fecha_recepcion=raw['Fecha_recepcion']).values_list('transfer_external_id', flat=True).distinct()
    require(set(candidates) == {first.transfer_external_id})
    return rows


def verify(case, packet):
    require(type(packet['case_id']) is int)
    require(packet['contract'] == CONTRACT and packet['case_id'] == case.pk
            and packet['calculation_fingerprint'] == case.calculation_fingerprint)
    trace = case.source_trace or {}
    history = trace.get('point_history', {})
    require(history.get('unknown_movement_ids', []) == [])
    imports = set()
    batch_evidence = [history['original_batch_evidence']] if history.get('original_batch_evidence') else []
    if history.get('original_batch_evidence', {}).get('import_id'):
        imports.add(history['original_batch_evidence']['import_id'])
    gaps = {}
    for proof in trace.get('historical_boundary_evidence', {}).values():
        cut = proof.get('cut_boundary_evidence') or proof.get('original_cut_boundary_evidence') or {}
        iid = cut.get('original_batch_evidence', {}).get('import_id')
        if iid:
            imports.add(iid)
            batch_evidence.append(cut['original_batch_evidence'])
        for gap in cut.get('monthly_stock_chain_gaps', []):
            gaps[gap['current_movement_id'] if 'current_movement_id' in gap else gap['movement_id']] = gap
    from pos_bridge.services.monthly_product_balance_service import has_documentary_boundary
    require(imports and all(has_documentary_boundary(trace, side) for side in ('opening', 'closing')))
    require(not history or (history.get('coverage_status') == 'COMPLETE' and number(history.get('unexplained_remainder', 1)) == ZERO))
    all_proofs = packet.get('sales', []) + packet.get('transfers', []) + packet.get('grouped_transfers', []) + packet.get('unlinked_movements', [])
    ids = [proof['movement_id'] for proof in all_proofs]
    require(ids and all(type(mid) is int and mid > 0 for mid in ids) and len(ids) == len(set(ids)))
    prior_ids = {g['previous_movement_id'] for g in gaps.values()}
    rows = PointProductHistoryRow.objects.filter(import_record_id__in=imports, row_number__in=set(ids) | prior_ids,
        import_record__point_branch_id=case.branch_id, import_record__point_product_id=case.product_id)
    movements = {row.raw_payload['FK_Movimiento']: row.raw_payload for row in rows}
    require(set(movements) == set(ids) | prior_ids)
    delta = ZERO
    sale_correction = ZERO
    grouped_in = ZERO
    grouped_out = ZERO
    for proof in packet.get('sales', []):
        sale_correction += sale_delta(case, proof, movements[proof['movement_id']])
    delta += sale_correction
    for proof in packet.get('transfers', []):
        source = transfer_rows(proof['source_ids'])
        require(len(source) == len(proof['source_ids']))
        delta += transfer_delta(case, proof, movements[proof['movement_id']], source)
    for proof in packet.get('grouped_transfers', []):
        mid = proof['movement_id']; movement = movements[mid]
        source = transfer_rows(proof['source_ids'])
        require(len(source) == len(proof['source_ids']) > 1 and len({r.detail_external_id for r in source}) == len(source))
        incoming = transfer_identity(case, proof, movement, source)
        tid = source[0].transfer_external_id
        original = payload(proof['transfer_detail'], '/Transfer/GetDetalle', {'idTransfer': int(tid)})
        details = [r for r in original if str(r.get('FK_articulo')) == case.product.external_id and r.get('isInsumo') is False]
        require({str(r['PK_Transf_Det']) for r in details} == {r.detail_external_id for r in source})
        require(all(r.raw_payload['detail'] in details and r.transfer_external_id == tid for r in source))
        field = 'Recibido' if incoming else 'Enviado'
        total = sum((number(r[field]) for r in details), ZERO)
        if incoming:
            grouped_in += total-number(movement['Cantidad'])
        else:
            grouped_out += total-number(movement['Cantidad'])
        gap = gaps.pop(mid)
        require(number(gap['previous_stock']) == number(movements[gap['previous_movement_id']]['Existencia_nueva']))
        require(number(gap['current_previous_stock']) == number(movement['Existencia_anterior']))
        require((number(gap['current_previous_stock'])-number(gap['previous_stock'])) == (total-number(movement['Cantidad']))*(1 if incoming else -1))
    require(not gaps)
    sales = number(history.get('aggregate_comparison', {}).get('sales', {}).get('aggregate', case.sales))
    calculated = (case.opening_point+case.production+case.transfer_in+case.conversion_in+case.identified_adjustment
                  -sales-case.waste-case.transfer_out-case.conversion_out)
    from pos_bridge.services.audit_stock_history_service import AuditStockHistoryService
    ledger = AuditStockHistoryService().reconcile(case.branch, case.product, case.month)
    require(ledger.coverage_status == 'COMPLETE' and not ledger.unknown_movement_ids)
    require(ledger.original_batch_evidence and ledger.original_batch_evidence.get('raw_sha256')
            and ledger.original_batch_evidence.get('source_signature'))
    require(any(all(ledger.original_batch_evidence.get(key) == proof.get(key) for key in
                    ('import_id', 'raw_sha256', 'source_signature')) for proof in batch_evidence))
    require(sales-ledger.sales == sale_correction)
    require(all(number(getattr(ledger, field)) == number(getattr(case, field)) for field in
                ('production', 'waste', 'conversion_in', 'conversion_out', 'identified_adjustment')))
    stock_calculated = ledger.expected_closing(case.opening_point)+grouped_in-grouped_out
    require(stock_calculated == case.point_closing)
    difference = case.point_closing-calculated
    remaining = difference-delta
    require(difference != ZERO)
    orphan_total = ZERO
    for proof in packet.get('unlinked_movements', []):
        movement = movements[proof['movement_id']]
        require(stock_documents(case, proof, movement) == []
                and movement['Movimiento'] == 'SALIDA POR TRANSFERENCIA'
                and in_month(case, instant(movement['Fecha'], stock=True)))
        orphan_total += number(movement['Cantidad'])
    if orphan_total:
        require(remaining == -orphan_total)
    note = ('Diferencia explicada por fechas de registro entre ventas, transferencias e inventario de Point. Los saldos originales se conservan.'
            if remaining == ZERO else f'Los renglones de la transferencia explican el salto del historial. Queda una diferencia de {remaining.normalize():f} piezas por aclarar; no se ajustó inventario.')
    if orphan_total:
        note = f'El salto del historial queda explicado por los dos renglones de la transferencia. Queda una salida adicional de {orphan_total.normalize():f} piezas sin cabecera en Point; requiere aclaración del registro, sin ajustar inventario.'
    return {'difference':str(difference), 'explained':str(delta), 'remaining':str(remaining), 'note':note}


def read_explanation(case):
    if case.difference == ZERO:
        return None
    if hasattr(case, '_documentary_reconciliation'):
        return case._documentary_reconciliation
    events = getattr(case, '_documentary_events', None)
    event = (events[0] if events else None) if events is not None else case.events.filter(action='EXPLAIN',reason_code=CONTRACT).order_by('-id').first()
    if event is None:
        return None
    try:
        result = verify(case,event.metadata['documentary_reconciliation'])
        case._documentary_reconciliation = result
        return result
    except (ValueError, KeyError, TypeError, ArithmeticError, IndexError, AuditStockHistoryError, HistoricalInventoryCaptureError):
        return None


@transaction.atomic
def record(case_id, packet, *, actor):
    if not actor.has_perm('reportes.change_productinventoryauditcase'):
        raise PermissionDenied
    case = ProductInventoryAuditCase.objects.select_for_update().select_related('branch','product').get(pk=case_id)
    result = verify(case,packet)
    previous = case.events.filter(action='EXPLAIN',reason_code=CONTRACT).order_by('-id').first()
    if previous and previous.metadata.get('documentary_reconciliation') == packet:
        return previous, False
    event = ProductInventoryAuditEvent.objects.create(case=case,action='EXPLAIN',reason_code=CONTRACT,
        notes=result['note'],actor=actor,metadata={'documentary_reconciliation':packet,'automatic_approval':False})
    return event, True
