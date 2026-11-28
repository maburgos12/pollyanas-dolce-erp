import json
from datetime import date

from django.core.exceptions import ValidationError
from django.core.management.base import BaseCommand, CommandError

from logistica.services_vencimientos import registrar_aviso_manual


class Command(BaseCommand):
    help = "Conciliar correo Resend entregado con avisos de licencia. Simula por defecto; nunca envía correo."

    def add_arguments(self, parser):
        parser.add_argument("--repartidor", type=int, required=True)
        parser.add_argument("--correo", required=True)
        parser.add_argument("--resend-id", required=True)
        parser.add_argument("--vencimiento", required=True, help="AAAA-MM-DD o sin-fecha")
        parser.add_argument("--aplicar", action="store_true")
        parser.add_argument("--confirmar-contenido", action="store_true",
                            help="Confirma que se cotejaron persona y documento en el mensaje del proveedor.")

    def handle(self, *args, **options):
        try:
            fecha = None if options["vencimiento"] == "sin-fecha" else date.fromisoformat(options["vencimiento"])
            resultado = registrar_aviso_manual(
                repartidor_id=options["repartidor"], destinatario=options["correo"],
                resend_id=options["resend_id"], fecha_vencimiento=fecha,
                aplicar=options["aplicar"], contenido_confirmado=options["confirmar_contenido"],
            )
        except (ValidationError, ValueError) as exc:
            raise CommandError(str(exc)) from exc
        self.stdout.write(json.dumps(resultado, ensure_ascii=False))
