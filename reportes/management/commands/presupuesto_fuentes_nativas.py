"""Enlaces revisados a fuentes existentes, independientes de OneDrive."""
import json
from pathlib import Path

from django.contrib.auth import get_user_model
from django.core.exceptions import PermissionDenied, ValidationError
from django.core.management.base import BaseCommand, CommandError
from django.db import connection

from reportes.services_presupuesto_nativo import planificar_fuentes, aplicar_fuentes
from rentabilidad.services_historial import digest


class Command(BaseCommand):
    help = 'Prepara o aplica un plan exacto de fuentes reales sin cambiar importes.'

    def add_arguments(self, parser):
        parser.add_argument('--enlaces', required=True, help='JSON de enlaces y referencias de evidencia revisadas.')
        parser.add_argument('--actor', required=True)
        parser.add_argument('--aplicar', action='store_true')
        parser.add_argument('--plan-digest')

    def handle(self, *args, **options):
        if connection.vendor != 'postgresql':
            raise CommandError('Sólo PostgreSQL.')
        try:
            user = get_user_model().objects.get(username=options['actor'], is_active=True)
            from orquestacion.services.presupuesto_sincronizacion import _permisos
            _permisos(user)
            path = Path(options['enlaces'])
            if path.stat().st_size > 200000:
                raise CommandError('El archivo supera 200KB.')
            datos = json.loads(path.read_text())
            parametros = {k:datos[k] for k in ('ejercicio','version','enlaces')}
            if options['aplicar']:
                if not options['plan_digest']:
                    raise CommandError('Aplicar requiere el digest exacto del plan revisado.')
                resultado = aplicar_fuentes(user, **parametros, plan_digest=options['plan_digest'])
            else:
                plan = planificar_fuentes(**parametros)
                resultado = {'plan':plan,'plan_digest':digest(plan),'aplicado':False}
            self.stdout.write(json.dumps(resultado, ensure_ascii=False))
        except (ValidationError, PermissionDenied, get_user_model().DoesNotExist) as exc:
            raise CommandError('; '.join(exc.messages) if isinstance(exc,ValidationError)
                else 'Actor inexistente o sin permisos.') from exc
        except (OSError, ValueError, TypeError, KeyError) as exc:
            raise CommandError('Archivo de enlaces inválido; no se aplicó la operación.') from exc
