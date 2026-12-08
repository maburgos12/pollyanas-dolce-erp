"""Plan/aplicación de la ingesta incremental de documentos financieros del NAS.

No crea agenda ni corrida programada: cada invocación es manual y explícita.
Modo por defecto es ``--plan`` (sólo lectura); ``--aplicar`` exige actor y el
``--plan-digest`` exacto del plan ya revisado.
"""
import json
from pathlib import Path

from django.contrib.auth import get_user_model
from django.core.exceptions import PermissionDenied, ValidationError
from django.core.management.base import BaseCommand, CommandError
from django.db import connection

from orquestacion.services.ingesta_financiera import aplicar, planificar

MAX_CONFIG_BYTES = 200_000


class Command(BaseCommand):
    help = "Lee de forma incremental y verificable documentos financieros autorizados del NAS (plan/aplicar)."

    def add_arguments(self, parser):
        modo = parser.add_mutually_exclusive_group(required=True)
        modo.add_argument("--plan", action="store_true", help="Inspecciona y genera un plan de sólo lectura.")
        modo.add_argument("--aplicar", action="store_true", help="Aplica el plan exacto revisado (requiere --actor y --plan-digest).")
        parser.add_argument("--config", required=True, help="Ruta a JSON con 'empresa' y 'fuentes' autorizadas explícitas.")
        parser.add_argument("--actor", help="Username exacto del actor autorizado; requerido para --aplicar.")
        parser.add_argument("--plan-digest", help="Digest exacto del plan revisado; requerido para --aplicar.")

    def handle(self, *args, **options):
        if connection.vendor != "postgresql":
            raise CommandError("Sólo PostgreSQL.")
        try:
            config = self._leer_config(options["config"])
            if options["plan"]:
                resultado = planificar(config)
            else:
                if not options["actor"] or not options["plan_digest"]:
                    raise CommandError("Aplicar requiere --actor y --plan-digest del plan exacto revisado.")
                actor = get_user_model().objects.get(username=options["actor"], is_active=True)
                resultado = aplicar(actor=actor, config=config, plan_digest=options["plan_digest"])
            self.stdout.write(json.dumps(resultado, ensure_ascii=False, default=str))
        except (ValidationError, PermissionDenied, get_user_model().DoesNotExist) as exc:
            message = "; ".join(exc.messages) if isinstance(exc, ValidationError) else "Actor inexistente, inactivo o sin permisos vigentes."
            raise CommandError(message) from exc
        except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
            raise CommandError(f"No se pudo leer la configuración: {exc}") from exc

    def _leer_config(self, ruta: str) -> dict:
        path = Path(ruta)
        if path.stat().st_size > MAX_CONFIG_BYTES:
            raise CommandError(f"El archivo de configuración supera {MAX_CONFIG_BYTES} bytes.")
        return json.loads(path.read_text())
