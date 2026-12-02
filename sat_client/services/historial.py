"""Custodia transaccional de originales fiscales; no genera gastos ni pagos."""
import hashlib
import re
from io import BytesIO

import pdfplumber
from django.core.exceptions import ValidationError
from django.db import transaction
from django.utils.dateparse import parse_datetime
from django.utils import timezone

from core.access import ROLE_DG, can_view_submodule, has_any_role
from sat_client.models import DocumentoFiscal, OperacionFiscal

MESES = ['Enero', 'Febrero', 'Marzo', 'Abril', 'Mayo', 'Junio', 'Julio', 'Agosto', 'Septiembre', 'Octubre', 'Noviembre', 'Diciembre']


def puede_ver_historial(user):
    return bool(user and user.is_authenticated and user.is_active
                and has_any_role(user, ROLE_DG) and can_view_submodule(user, 'conciliacion', 'fiscal'))


def validar_documento_fiscal(*, contenido, datos):
    if not contenido.startswith(b'%PDF-') or not 0 < len(contenido) <= 10 * 1024 * 1024:
        raise ValidationError('Selecciona un PDF válido de hasta 10 MiB.')
    campos = ['rfc', 'ejercicio', 'periodicidad', 'periodo', 'numero_operacion', 'tipo_declaracion', 'fecha_presentacion']
    try:
        valores = {key: datos[key] for key in campos}
        valores['rfc'] = valores['rfc'].strip().upper()
        valores['fecha_presentacion'] = parse_datetime(valores['fecha_presentacion'])
        operacion = OperacionFiscal(**valores)
        operacion.full_clean(validate_unique=False, validate_constraints=False)
        if not re.fullmatch(r'[A-ZÑ&]{3,4}\d{6}[A-Z0-9]{3}', operacion.rfc):
            raise ValueError()
        if not re.fullmatch(r'\d{1,30}', operacion.numero_operacion):
            raise ValueError()
        if not 2000 <= operacion.ejercicio <= timezone.localdate().year:
            raise ValueError()
        if not ((operacion.periodicidad == 'anual' and operacion.periodo == 0)
                or (operacion.periodicidad == 'mensual' and 1 <= operacion.periodo <= 12)):
            raise ValueError()
        if not operacion.fecha_presentacion or timezone.is_naive(operacion.fecha_presentacion):
            raise ValueError()
        clase = datos['clase']
        if clase not in dict(DocumentoFiscal._meta.get_field('clase').choices):
            raise ValueError()
        with pdfplumber.open(BytesIO(contenido)) as pdf:
            pages = [page.extract_text(x_tolerance=1) or '' for page in pdf.pages]
            conceptos_texto = '\n'.join(page.extract_text(x_tolerance=1, use_text_flow=True) or '' for page in pdf.pages)
            text = pages[0]
        expected = [rf'RFC:\s*{re.escape(operacion.rfc)}\b',
                    rf'Ejercicio:\s*{operacion.ejercicio}\b',
                    rf'N[uú]mero de operaci[oó]n:\s*{re.escape(operacion.numero_operacion)}\b',
                    rf'Tipo de declaraci[oó]n:\s*{operacion.tipo_declaracion}\b',
                    rf'Per[ií]odo de la declaraci[oó]n:\s*{MESES[operacion.periodo-1] if operacion.periodo else "Del Ejercicio"}\b',
                    'ACUSE DE RECIBO' if clase == 'acuse' else r'DECLARACI[ÓO]N DEL EJERCICIO']
        fecha_pdf = timezone.localtime(operacion.fecha_presentacion).strftime('%d/%m/%Y %H:%M')
        expected.append(re.escape(fecha_pdf).replace(r'\ ', r'\s+'))
        if not all(re.search(pattern, text, re.I) for pattern in expected):
            raise ValueError()
        nombre = datos['nombre_original']
        fuente = datos['fuente']
        if not fuente.strip() or not nombre or len(nombre) > 255 or any(c in nombre for c in '/\\\r\n'):
            raise ValueError()
    except (KeyError, TypeError, ValueError, IndexError) as exc:
        raise ValidationError('Los datos fiscales no coinciden con el PDF o están incompletos.') from exc
    except ValidationError:
        raise
    except Exception as exc:
        raise ValidationError('No se pudo leer el PDF fiscal.') from exc
    conceptos = []
    if clase == 'acuse':
        blocks = re.finditer(r'Concepto de pago\s+\d+:\s*([^\n]+)\n(.*?)(?=\nConcepto (?:de pago|presentado)\s+\d+:|\Z)', conceptos_texto, re.S | re.I)
        for block in blocks:
            continuation = re.split(r'\n?(?:Impuesto a cargo|Impuesto a favor|A cargo|A favor|Parte actualizada|Recargos|Cantidad a cargo|Cantidad a pagar):', block[2], maxsplit=1, flags=re.I)[0]
            label = re.sub(r'^\d+\s*', '', block[1]).strip()
            fields = {'concepto': ' '.join((label + ' ' + continuation).split())}
            for key, pattern in [('por_pagar', r'Cantidad a pagar:\s*([\d,]+(?:\.\d{2})?)'),
                                 ('saldo_favor', r'(?:Impuesto a favor|A favor):\s*([\d,]+(?:\.\d{2})?)')]:
                match = re.search(pattern, block[2], re.I)
                if match:
                    fields[key] = match[1].replace(',', '')
            if 'por_pagar' not in fields:
                raise ValidationError('No se pudo extraer completo el importe por concepto; revisar el PDF antes de incorporarlo.')
            conceptos.append(fields)
    sha = hashlib.sha256(contenido).hexdigest()
    return operacion, clase, nombre, fuente, conceptos, sha


def importar_documento_fiscal(*, contenido, datos, usuario):
    if not puede_ver_historial(usuario):
        raise PermissionError('Sólo Dirección puede incorporar documentos fiscales.')
    operacion, clase, nombre, fuente, conceptos, sha = validar_documento_fiscal(contenido=contenido, datos=datos)
    campos = ['rfc', 'ejercicio', 'periodicidad', 'periodo', 'numero_operacion', 'tipo_declaracion', 'fecha_presentacion']
    clave = {key: getattr(operacion, key) for key in campos[:5]}
    with transaction.atomic():
        saved, _ = OperacionFiscal.objects.get_or_create(**clave, defaults={key: getattr(operacion, key) for key in campos[5:]})
        saved = OperacionFiscal.objects.select_for_update().get(pk=saved.pk)
        if any(getattr(saved, key) != getattr(operacion, key) for key in campos[5:]):
            raise ValidationError('La operación ya existe con datos diferentes; revisar el conflicto sin sobrescribirla.')
        doc, created = DocumentoFiscal.objects.get_or_create(sha256=sha, defaults={
            'operacion': saved, 'clase': clase, 'nombre_original': nombre,
            'contenido': contenido, 'fuente': fuente, 'conceptos': conceptos, 'incorporado_por': usuario})
        if doc.operacion_id != saved.pk or doc.clase != clase:
            raise ValidationError('El mismo PDF ya está registrado con otra identidad fiscal.')
        return doc, created
