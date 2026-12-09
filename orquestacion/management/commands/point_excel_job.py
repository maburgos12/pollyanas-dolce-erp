"""Private SSH transport; no HTTP API and no free-form command execution."""
import json
import sys

from django.core.management.base import BaseCommand, CommandError
from orquestacion.services import point_excel_jobs


class Command(BaseCommand):
    help = "Transporte privado del ejecutor Point/Excel bajo demanda."

    def add_arguments(self, parser):
        parser.add_argument("action", choices=["claim", "reports", "authorize", "finish", "status"])

    def handle(self, *args, **options):
        try:
            raw = sys.stdin.read(65537)
            if len(raw.encode("utf-8")) > 65536:
                raise ValueError("invalid_request")
            payload = json.loads(raw or "{}")
            if not isinstance(payload, dict):
                raise ValueError("invalid_request")
            result = getattr(point_excel_jobs, options["action"])(**payload)
            self.stdout.write(json.dumps(result, ensure_ascii=False, allow_nan=False))
        except (ValueError, TypeError, KeyError) as exc:
            code = str(exc) if str(exc) in point_excel_jobs.ERRORS else "invalid_request"
            self.stdout.write(json.dumps({"error": code}))
            raise CommandError("point_excel_request_rejected") from None
        except Exception:
            # Point HTTP failures must not leak credentials, URLs or response bodies.
            self.stdout.write(json.dumps({"error": "point_unavailable"}))
            raise CommandError("point_excel_source_unavailable") from None
