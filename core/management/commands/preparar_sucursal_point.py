import json
from datetime import date

from django.core.management.base import BaseCommand, CommandError
from django.db import transaction

from core.models import AuditLog, Sucursal
from pos_bridge.models import PointBranch


class Command(BaseCommand):
    help = 'Preparar una sucursal para RRHH o activarla con Point y fecha reales. Dry-run por defecto.'

    def add_arguments(self, parser):
        parser.add_argument('--codigo', required=True)
        parser.add_argument('--nombre')
        parser.add_argument('--activar', action='store_true')
        parser.add_argument('--point-id', help='external_id real de PointBranch ya descubierto')
        parser.add_argument('--fecha-apertura', help='Fecha real YYYY-MM-DD')
        parser.add_argument('--apply', action='store_true')

    @transaction.atomic
    def handle(self, *args, **options):
        codigo = options['codigo'].strip().upper()
        if not codigo or len(codigo) > 20:
            raise CommandError('Código requerido, máximo 20 caracteres.')
        branch = Sucursal.objects.select_for_update().filter(codigo=codigo).first()
        before = None if branch is None else {
            'activa': branch.activa, 'en_preparacion': branch.en_preparacion,
            'fecha_apertura': branch.fecha_apertura.isoformat() if branch.fecha_apertura else None,
        }
        point = None
        changed = False
        if options['activar']:
            if branch is None:
                raise CommandError('Primero preparar la sucursal ERP existente.')
            if not options['point_id'] or not options['fecha_apertura']:
                raise CommandError('Activar exige --point-id real y --fecha-apertura real.')
            try:
                opening = date.fromisoformat(options['fecha_apertura'])
            except ValueError as exc:
                raise CommandError('Fecha de apertura inválida: usar YYYY-MM-DD.') from exc
            point = PointBranch.objects.select_for_update().filter(external_id=options['point_id']).first()
            if point is None or point.status != PointBranch.STATUS_ACTIVE:
                raise CommandError('PointBranch inexistente o no ACTIVE; sincronizar catálogo real primero.')
            if point.erp_branch_id not in (None, branch.pk):
                raise CommandError('Ese Point ya está vinculado a otra sucursal ERP.')
            if PointBranch.objects.select_for_update().filter(erp_branch=branch).exclude(pk=point.pk).exists():
                raise CommandError('La sucursal ERP ya tiene otro Point vinculado.')
            if not branch.en_preparacion:
                if not (branch.activa and branch.fecha_apertura == opening and point.erp_branch_id == branch.pk):
                    raise CommandError('Sucursal ya activada: no cambiar apertura ni vínculo Point.')
            else:
                if branch.fecha_apertura is not None and branch.fecha_apertura != opening:
                    raise CommandError('La fecha de apertura registrada no coincide.')
                branch.activa = True
                branch.en_preparacion = False
                branch.fecha_apertura = opening
                changed = True
        else:
            if options['point_id'] or options['fecha_apertura']:
                raise CommandError('--point-id y --fecha-apertura requieren --activar.')
            if branch is None:
                nombre = (options['nombre'] or '').strip()
                if not nombre or len(nombre) > 120:
                    raise CommandError('Crear exige --nombre, máximo 120 caracteres.')
                branch = Sucursal(codigo=codigo, nombre=nombre, activa=True, en_preparacion=True)
                changed = True
            elif not branch.en_preparacion or not branch.activa or branch.fecha_apertura is not None:
                raise CommandError('No se puede poner en preparación una sucursal operativa o con apertura registrada.')
            if options['nombre'] and options['nombre'].strip() != branch.nombre:
                raise CommandError('El nombre no coincide con la sucursal existente; no se renombra.')
        receipt = {
            'modo': 'APLICADO' if options['apply'] else 'DRY-RUN',
            'codigo': codigo, 'sucursal_id': branch.pk, 'nombre': branch.nombre,
            'antes': before,
            'despues': {'activa': branch.activa, 'en_preparacion': branch.en_preparacion,
                'fecha_apertura': branch.fecha_apertura.isoformat() if branch.fecha_apertura else None},
            'point_external_id': point.external_id if point else None, 'cambios': changed,
        }
        if options['apply'] and changed:
            branch.full_clean()
            branch.save()
            receipt['sucursal_id'] = branch.pk
            if point is not None:
                point.erp_branch = branch
                point.save(update_fields=['erp_branch', 'updated_at'])
            AuditLog.objects.create(action='UPDATE' if before else 'CREATE', model='core.Sucursal',
                object_id=str(branch.pk), payload={'command': 'preparar_sucursal_point', **receipt})
        self.stdout.write(json.dumps(receipt, ensure_ascii=False, sort_keys=True))
