"""Private pilot reads: existing policies and projections, no business writes."""
from datetime import date
from decimal import Decimal

from django.conf import settings
from django.core.exceptions import PermissionDenied
from django.db import connection, transaction
from django.db.models import OuterRef, Subquery
from django.utils import timezone
from rest_framework.exceptions import ValidationError

from api import ai_gateway_business_reads as business
from api.ai_gateway_assets import StrictArguments, StrictIntegerField, StrictStringField, fresh_asset_user, json_dto
from core.access import can_view_reportes
from core.audit import log_event
from orquestacion.services.agent_pilot import can_use_read_agent
from reportes.models import ProductInventoryAuditCase, ProductInventoryDocumentaryEvent
from reportes.services_inventory_audit_report import read_audit_report
from ventas.services.sales_read_service import get_sales_range, get_sales_range_grouped


class InventoryReadArguments(StrictArguments):
    month = StrictStringField(min_length=7, max_length=7)
    branch = StrictStringField(required=False, max_length=180)
    limit = StrictIntegerField(min_value=1, max_value=100, default=20)
    page = StrictIntegerField(min_value=1, max_value=100000, default=1)

    def validate_month(self, value):
        try:
            parsed = date.fromisoformat(value + '-01')
        except ValueError:
            raise ValidationError('Indica un mes YYYY-MM válido.')
        if parsed.strftime('%Y-%m') != value:
            raise ValidationError('Indica un mes YYYY-MM válido.')
        return parsed


def _admit(user):
    actor = fresh_asset_user(user)
    if not can_use_read_agent(actor) or not can_view_reportes(actor):
        raise PermissionDenied('Consulta no autorizada para el participante READ vigente.')
    return actor


def _sales(arguments, branch_ids):
    filters = dict(start_date=arguments['start_date'], end_date=arguments['end_date'],
                   sucursales=branch_ids, coverage_policy='prefer_complete')
    selected = get_sales_range(**filters)
    grouped = get_sales_range_grouped(**filters, dimension='branch')
    available = selected['source'] != 'none'
    same_source = all(selected.get(k) == grouped.get(k) for k in ('source', 'source_detail'))
    rows = [{k: v for k, v in row.items() if k != 'total_tickets'} for row in grouped['rows']]
    matches = (sum((r['total_sales'] for r in rows), Decimal('0')) == selected['monto']) if available and same_source else None
    return {
        'status': 'no_data' if not available else 'ok' if same_source and matches else 'source_mismatch',
        'amount_mxn': selected['monto'] if available else None,
        'quantity': selected['cantidad'] if available else None,
        'source': selected['source'], 'source_detail': selected.get('source_detail'),
        **{k: selected.get(k) for k in ('coverage_accepted', 'coverage_reason', 'coverage_days', 'coverage_branches')},
        'operational_contexts': selected.get('operational_contexts', []),
        'branches': rows if available and same_source else [],
        'branch_sum_matches': matches, 'total_tickets': None,
        'limitations': ['No acredita cantidad de tickets ni ticket promedio.',
                        'La suma de cantidades no prueba equivalencia entre presentaciones.'],
    }


def _inventory(arguments, branch_ids):
    report = read_audit_report(arguments['month'], branch=str(branch_ids[0]) if branch_ids else '')
    # Reuse the whole-month projection; the limit bounds output, not DB work.
    items = sorted(({**case, 'product_id': row['product_id'], 'product_name': row['receta'],
                     'recipe_id': row['receta_id']} for row in report['rows'] for case in row['cases']),
                   key=lambda case: case['id'])
    total = len(items)
    offset = (arguments['page'] - 1) * arguments['limit']
    page = items[offset:offset + arguments['limit']]
    latest = ProductInventoryDocumentaryEvent.objects.filter(month=OuterRef('month'),
        branch_id=OuterRef('branch_id'), product_id=OuterRef('product_id')).order_by('-id')
    records = {row['id']: row for row in ProductInventoryAuditCase.objects.filter(pk__in=[c['id'] for c in page])
        .annotate(documentary_action=Subquery(latest.values('action')[:1]))
        .values('id', 'branch_id', 'branch__erp_branch_id', 'movement_status', 'physical_status',
                'point_closing_status', 'documentary_action')}
    for case in page:
        row = records[case['id']]
        case.update(point_branch_id=row['branch_id'], erp_branch_id=row['branch__erp_branch_id'],
                    movement_status=row['movement_status'], physical_status=row['physical_status'],
                    point_closing_status=row['point_closing_status'],
                    documentary_status='CLOSED' if row['documentary_action'] == 'CLOSE' else 'PENDING')
    run = report['run']
    incomplete = run and (run.status == 'SOURCE_INCOMPLETE' or report['stale'] or report['partial'] or report['counts']['incomplete'])
    return {
        'status': 'unavailable' if run is None else 'source_incomplete' if incomplete else 'ok' if total else 'no_data',
        'source': 'reportes.ProductInventoryAuditCase',
        'run': {'id': run.pk, 'month': run.month, 'status': run.status, 'rebuilt_at': run.rebuilt_at,
                'last_successful_rebuild_at': run.last_successful_rebuild_at} if run else None,
        'stale': report['stale'], 'partial': report['partial'], 'updated_at': report['updated_at'],
        'counts': report['counts'], 'items': page, 'total': total,
        'page': arguments['page'], 'limit': arguments['limit'], 'truncated': offset + len(page) < total,
        'next_page': arguments['page'] + 1 if offset + len(page) < total else None,
        'limitations': ['Proyección mensual guardada; no consulta Point ni reconstruye el mes.',
                        'Saldo, trazabilidad, cierre documental y evidencia física son estados distintos.',
                        'El límite acota la salida; el lector existente procesa el mes completo.'],
    }


def read(*, user, kind, arguments):
    if connection.vendor != 'postgresql' or connection.in_atomic_block:
        raise ValueError('El comando requiere PostgreSQL fuera de una transacción previa.')
    actor, safe, scope = None, {}, {}
    try:
        actor = _admit(user)
        fingerprint = business.access_fingerprint(actor)
        if kind not in ('sales', 'inventory-differences'):
            raise ValidationError('Consulta no disponible.')
        serializer = (business.SalesArguments if kind == 'sales' else InventoryReadArguments)(data=arguments)
        serializer.is_valid(raise_exception=True)
        safe = serializer.validated_data
        with transaction.atomic():
            with connection.cursor() as cursor:
                cursor.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
                cursor.execute("SET LOCAL statement_timeout = '15000ms'")
                cursor.execute("SET LOCAL lock_timeout = '1500ms'")
            ids, scope, ambiguity = business._resolve_branch(actor, dict(safe))
            if ambiguity:
                raise ValidationError('Sucursal ambigua; selecciona su código ERP exacto.')
            scope['resolved_branch_ids'] = ids
            result = _sales(safe, ids) if kind == 'sales' else _inventory(safe, ids)
            response = json_dto({'mode': 'READ', 'as_of': timezone.now(), 'timezone': settings.TIME_ZONE,
                                 'data_is_authority': False, 'filters': safe, 'scope': scope, 'result': result})
        # A fresh transaction sees permission revocations committed during the snapshot.
        actor = _admit(actor)
        if business.access_fingerprint(actor) != fingerprint:
            raise PermissionDenied('El acceso cambió durante la consulta.')
    except Exception as exc:
        log_event(actor, 'ERP_CLI_READ', 'orquestacion.cli_reads', kind,
                  {'operation_type': 'read', 'status': 'denied' if isinstance(exc, PermissionDenied)
                   else 'invalid_arguments' if isinstance(exc, ValidationError) else 'failed'})
        raise
    log_event(actor, 'ERP_CLI_READ', 'orquestacion.cli_reads', kind,
              {'operation_type': 'read', 'status': result['status'], 'filters': json_dto(safe), 'scope': scope})
    return response
