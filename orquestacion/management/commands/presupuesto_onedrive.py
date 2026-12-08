"""Operación explícita de la conexión; nunca acepta contraseñas o tokens por CLI."""
import json
from pathlib import Path

from django.contrib.auth import get_user_model
from django.core.exceptions import PermissionDenied, ValidationError
from django.core.management.base import BaseCommand, CommandError
from django.db import connection

from orquestacion.services.presupuesto_onedrive import LectorOneDrive, LIBROS
from orquestacion.services.presupuesto_sincronizacion import configurar, sincronizar, estado, _permisos
from reportes.services_presupuesto_nativo import aplicar_semilla, planificar_semilla
from reportes.services_presupuesto_sincronizacion import leer_actualizacion
from rentabilidad.services_historial import digest
from rentabilidad.services_referencia_presupuesto import guardar_referencia


class Command(BaseCommand):
    help = 'Consulta estado, prepara/carga base o configura la sincronización de OneDrive en REVISADO.'

    def add_arguments(self, parser):
        acciones = parser.add_mutually_exclusive_group(required=True)
        for accion in ('estado', 'preparar-base', 'cargar-base', 'configurar', 'ejecutar'):
            acciones.add_argument('--' + accion, action='store_true')
        parser.add_argument('--actor')
        parser.add_argument('--identidades', help='JSON revisado con los ocho IDs de archivo; no contiene tokens.')
        parser.add_argument('--plan-digest')
        parser.add_argument('--habilitar', action='store_true')

    def handle(self, *args, **options):
        if connection.vendor != 'postgresql':
            raise CommandError('Sólo PostgreSQL.')
        try:
            if options['estado']:
                resultado = {k: v for k, v in estado().items() if k != 'fecha'}
            elif options['ejecutar']:
                resultado = sincronizar()
            else:
                if not options['actor'] or not options['identidades']:
                    raise CommandError('La operación requiere actor e identidades de los ocho libros.')
                user = get_user_model().objects.get(username=options['actor'], is_active=True)
                _permisos(user)
                path = Path(options['identidades'])
                if path.stat().st_size > 10000:
                    raise CommandError('El archivo de identidades supera10KB.')
                ids = json.loads(path.read_text())
                if (not isinstance(ids, dict) or set(ids) != set(LIBROS)
                        or any(not isinstance(v, str) or not v or len(v) > 200 for v in ids.values())):
                    raise CommandError('Se requieren exactamente los ocho IDs acreditados.')
                if options['configurar']:
                    resultado = configurar(user, identidades=ids, habilitar=options['habilitar'])
                else:
                    if options['cargar_base'] and not options['plan_digest']:
                        raise CommandError('Cargar requiere el digest del plan exacto revisado.')
                    lector = LectorOneDrive()
                    datos, manifiesto = lector.leer(identidades=ids)
                    doc, semilla = leer_actualizacion(datos)
                    ref = guardar_referencia(user, ejercicio=2027, version='REVISADO', documento=doc)
                    if options['cargar_base']:
                        resultado = aplicar_semilla(user, semilla=semilla, referencia_id=ref.pk,
                            plan_digest=options['plan_digest'])
                    else:
                        plan = planificar_semilla(semilla, ref.pk)
                        resultado = {'plan': plan, 'plan_digest': digest(plan),
                            'origen': manifiesto, 'partidas_aplicadas': False}
            self.stdout.write(json.dumps(resultado, ensure_ascii=False))
        except (ValidationError, PermissionDenied, get_user_model().DoesNotExist) as exc:
            message = '; '.join(exc.messages) if isinstance(exc, ValidationError) else 'Actor inexistente o sin permisos vigentes.'
            raise CommandError(message) from exc
        except (OSError, ValueError, TypeError) as exc:
            raise CommandError('No se pudo leer la configuración de identidades; no se aplicó la operación.') from exc
