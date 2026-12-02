import hashlib
import json
from pathlib import Path

from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError
from django.core.management.base import BaseCommand, CommandError
from django.db import transaction

from sat_client.models import DocumentoFiscal
from sat_client.services.historial import importar_documento_fiscal, validar_documento_fiscal, validar_comprobante_fiscal, puede_ver_historial


class Command(BaseCommand):
    help = 'Incorpora originales fiscales y comprobantes bancarios validados, sin generar gastos ni asientos.'

    def add_arguments(self, parser):
        parser.add_argument('--manifest', required=True)
        parser.add_argument('--documentos-dir', required=True)
        parser.add_argument('--usuario-id', type=int, required=True)
        parser.add_argument('--apply', action='store_true')

    def handle(self, *args, **options):
        try:
            usuario = get_user_model().objects.get(pk=options['usuario_id'], is_active=True)
            if not puede_ver_historial(usuario):
                raise PermissionError()
            records = json.loads(Path(options['manifest']).read_text())
            if not isinstance(records, list) or not 0 < len(records) <= 100:
                raise ValueError()
            root = Path(options['documentos_dir']).resolve(strict=True)
            prepared = []
            for record in records:
                name = record['file']
                if not isinstance(name, str) or Path(name).name != name:
                    raise ValueError()
                path = (root / name).resolve(strict=True)
                if path.parent != root or not path.is_file() or path.stat().st_size > 10 * 1024 * 1024:
                    raise ValueError()
                contenido = path.read_bytes()
                if hashlib.sha256(contenido).hexdigest() != record['sha256']:
                    raise ValueError()
                datos = dict(record, nombre_original=name, fuente=record['source'])
                validar = validar_comprobante_fiscal if datos.get('clase') == 'comprobante' else validar_documento_fiscal
                validar(contenido=contenido, datos=datos)
                prepared.append((datos, contenido))
            if not options['apply']:
                self.stdout.write(json.dumps({'validados': len(prepared), 'aplicado': False}))
                return
            nuevos = 0
            ids = []
            # Un lote conserva orden de candados y revierte completo ante conflictos.
            with transaction.atomic():
                for datos, contenido in sorted(prepared, key=lambda pair: (pair[0]['rfc'], pair[0].get('ejercicio', 0), pair[0].get('periodo', 0), pair[0].get('numero_operacion', ''), pair[0]['sha256'])):
                    documento, created = importar_documento_fiscal(contenido=contenido, datos=datos, usuario=usuario)
                    nuevos += int(created)
                    ids.append(documento.pk)
            self.stdout.write(json.dumps({'nuevos': nuevos, 'reutilizados': len(records) - nuevos, 'documentos_ids': ids,
                                          'pagos_acreditados': DocumentoFiscal.objects.filter(pk__in=ids, clase='comprobante').count()}))
        except (KeyError, TypeError, ValueError, OSError, ValidationError, PermissionError, get_user_model().DoesNotExist):
            # No incluir RFC, rutas, operaciones ni contenido fiscal en logs de error.
            raise CommandError('Lote no incorporado: revisa identidad, archivo, huella, permisos y conflictos.') from None
