"""El plan es sólo lectura; aplicar exige actor, referencia y digest revisado."""
import json
from pathlib import Path
from django.contrib.auth import get_user_model
from django.core.management.base import BaseCommand, CommandError
from django.db import connection
from reportes.services_presupuesto_nativo import planificar_semilla, aplicar_semilla
from rentabilidad.services_historial import digest


class Command(BaseCommand):
    help = 'Prepara o aplica la semilla revisada al presupuesto nativo, sin sobrescribir partidas iniciales.'

    def add_arguments(self, parser):
        parser.add_argument('--semilla', required=True)
        parser.add_argument('--referencia', type=int, required=True)
        parser.add_argument('--actor')
        parser.add_argument('--aplicar', action='store_true')
        parser.add_argument('--plan-digest')

    def handle(self, *args, **options):
        if connection.vendor != 'postgresql': raise CommandError('Sólo PostgreSQL.')
        path = Path(options['semilla'])
        if path.stat().st_size > 1_000_000: raise CommandError('Semilla superior a1MB.')
        semilla = json.loads(path.read_text())
        if options['aplicar']:
            if not options['actor'] or not options['plan_digest']:
                raise CommandError('Aplicar requiere actor y digest del plan revisado.')
            user = get_user_model().objects.get(username=options['actor'], is_active=True)
            result = aplicar_semilla(user,semilla=semilla,referencia_id=options['referencia'],plan_digest=options['plan_digest'])
        else:
            plan = planificar_semilla(semilla,options['referencia'])
            result = {'plan':plan,'plan_digest':digest(plan),'aplicado':False}
        self.stdout.write(json.dumps(result,ensure_ascii=False))
