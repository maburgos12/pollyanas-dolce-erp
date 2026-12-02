"""Custodia de originales fiscales sin asientos ni movimientos bancarios."""
import hashlib
import re
import unicodedata
from datetime import datetime
from decimal import Decimal
from io import BytesIO

import pdfplumber
from django.core.exceptions import ValidationError
from django.db import IntegrityError, transaction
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
        if clase not in ('acuse', 'declaracion'):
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
    if datos.get('clase') == 'comprobante':
        valores = validar_comprobante_fiscal(contenido=contenido, datos=datos)
        try:
            with transaction.atomic():
                OperacionFiscal.objects.select_for_update().get(pk=valores['operacion'].pk)
                doc, created = DocumentoFiscal.objects.get_or_create(sha256=valores['sha256'], defaults=dict(valores, incorporado_por=usuario))
                if any(getattr(doc, key) != valores[key] for key in ['operacion', 'acuse_pago', 'referencia_pago', 'linea_captura', 'importe_pagado', 'fecha_pago', 'clase']):
                    raise ValidationError('El comprobante ya existe con otra identidad fiscal.')
                return doc, created
        except IntegrityError:
            raise ValidationError('La transacción bancaria ya tiene otro original; revisar sin sobrescribir.') from None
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


def validar_comprobante_fiscal(*, contenido, datos):
    # shortcut: sólo recibos BBVA de este formato y acuses ya incorporados; ampliar con formatos verificados.
    if not contenido.startswith(b'%PDF-') or not 0 < len(contenido) <= 10 * 1024 * 1024:
        raise ValidationError('Selecciona un PDF válido de hasta 10 MiB.')
    try:
        acuse = DocumentoFiscal.objects.select_related('operacion').get(sha256=datos['acuse_sha256'], clase='acuse')
    except (KeyError, DocumentoFiscal.DoesNotExist):
        raise ValidationError('Se requiere la huella de un acuse ya incorporado.') from None

    def campo(pattern, text):
        match = re.search(pattern, text, re.I | re.S)
        if not match:
            raise ValueError()
        return match[1]

    def nombre(text):
        return ' '.join(unicodedata.normalize('NFKD', text).encode('ascii', 'ignore').decode().upper().split())

    try:
        if hashlib.sha256(bytes(acuse.contenido)).hexdigest() != acuse.sha256:
            raise ValueError()
        with pdfplumber.open(BytesIO(contenido)) as pdf:
            text = '\n'.join(page.extract_text(x_tolerance=1) or '' for page in pdf.pages)
        with pdfplumber.open(BytesIO(bytes(acuse.contenido))) as pdf:
            acuse_text = '\n'.join(page.extract_text(x_tolerance=1) or '' for page in pdf.pages)
        if not re.search(r'Recibo Bancario de Pago de Contribuciones, Productos\s+y Aprovechamientos Federales', text, re.I) or 'BBVA.MX' not in text.upper():
            raise ValueError()
        campo(r'Llave de Pago:\s*([A-Z0-9]+)', text)
        campo(r'Certificaci[oó]n de Pago:\s*([A-Z0-9]{20,})', text)
        if nombre(campo(r'Nombre o Raz[oó]n Social:\s*([^\n]+)', text)) != nombre(campo(r'Nombre:\s*([^\n]+)', acuse_text)):
            raise ValueError()
        if datos['rfc'] != acuse.operacion.rfc or not re.search(rf'RFC:\s*{re.escape(acuse.operacion.rfc)}\b', acuse_text):
            raise ValueError()
        seccion = campo(r'SECCI[ÓO]N L[ÍI]NEA DE CAPTURA(.*?)Vigente hasta:', acuse_text)
        linea = re.sub(r'\s', '', campo(r'L[ií]nea de Captura:\s*([A-Z0-9]{4}(?:\s+[A-Z0-9]{4}){4})\b', text))
        linea_acuse = re.sub(r'\s', '', campo(r'\b([A-Z0-9]{4}(?:\s+[A-Z0-9]{4}){4})\b', seccion))
        moneda = r'((?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d{2})?)(?![\d,.])'
        importe = Decimal(campo(r'Importe Pagado:\s*\$' + moneda, text).replace(',', ''))
        total = Decimal(campo(r'\$' + moneda, seccion).replace(',', ''))
        fecha = datetime.strptime(campo(r'Fecha y Hora de Pago:\s*(\d{2}/\d{2}/\d{4})\s+\d{2}:\d{2}', text), '%d/%m/%Y').date()
        limite = datetime.strptime(campo(r'Vigente hasta:\s*(\d{2}/\d{2}/\d{4})', acuse_text), '%d/%m/%Y').date()
        referencia = 'BBVA:' + campo(r'N[uú]mero de Operaci[oó]n:\s*(\d{1,30})\b', text)
        if not (linea == linea_acuse == datos['linea_captura'] and importe == total == Decimal(datos['importe_pagado']) and importe > 0
                and acuse.operacion.fecha_presentacion.date() <= fecha <= min(limite, timezone.localdate())
                and fecha.isoformat() == datos['fecha_pago'] and referencia == datos['referencia_pago']):
            raise ValueError()
        valores = dict(operacion=acuse.operacion, acuse_pago=acuse, clase='comprobante', referencia_pago=referencia,
                       linea_captura=linea, importe_pagado=importe, fecha_pago=fecha, nombre_original=datos['nombre_original'],
                       fuente=datos['fuente'], contenido=contenido, sha256=hashlib.sha256(contenido).hexdigest())
        if any(c in valores['nombre_original'] for c in '/\\\r\n') or not valores['fuente'].strip():
            raise ValueError()
    except Exception:
        raise ValidationError('El recibo BBVA no acredita identidad, línea, importe y fecha del acuse indicado.') from None
    DocumentoFiscal(**valores).full_clean(exclude=['incorporado_por'], validate_unique=False, validate_constraints=False)
    return valores
