"""Administrative CLI; actor identifies the existing READ participant, not a login."""
import json

from django.contrib.auth import get_user_model
from django.core.exceptions import PermissionDenied
from django.core.management.base import BaseCommand, CommandError
from rest_framework.exceptions import ValidationError

from orquestacion.services.cli_reads import read


class Command(BaseCommand):
    help = 'Piloto privado READ: ventas canónicas y auditoría mensual persistida; no sincroniza ni corrige datos.'

    def add_arguments(self, parser):
        commands = parser.add_subparsers(dest='kind', required=True)
        for kind in ('sales', 'inventory-differences'):
            command = commands.add_parser(kind)
            command.add_argument('--actor', required=True, help='Username del participante READ ya autorizado.')
            command.add_argument('--branch', help='Código ERP exacto; se conserva el alcance del actor.')
            command.add_argument('--json', action='store_true', help='Salida JSON (también es el formato predeterminado).')
            if kind == 'sales':
                command.add_argument('--from', dest='start_date', required=True)
                command.add_argument('--to', dest='end_date', required=True)
            else:
                command.add_argument('--month', required=True, help='Mes YYYY-MM.')
                command.add_argument('--limit', type=int, default=20, help='Casos por página, 1–100; no limita el cálculo mensual.')
                command.add_argument('--page', type=int, default=1)

    def handle(self, *args, **options):
        names = ('start_date', 'end_date', 'branch') if options['kind'] == 'sales' else ('month', 'branch', 'limit', 'page')
        arguments = {key: options[key] for key in names if options.get(key) is not None}
        user = get_user_model().objects.filter(username=options['actor']).first()
        try:
            result = read(user=user, kind=options['kind'], arguments=arguments)
        except (PermissionDenied, ValidationError, ValueError) as exc:
            raise CommandError(str(exc)) from exc
        except Exception as exc:
            raise CommandError('No fue posible completar la consulta; no se publicó un resultado.') from exc
        self.stdout.write(json.dumps(result, ensure_ascii=False, allow_nan=False))
