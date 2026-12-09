"""Reconocimiento optativo de un servicio documentado; no importa CFDI ni pagos."""
import hashlib
import io
import json
import os
import re
import subprocess
import sys
from calendar import monthrange
from datetime import date, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo


class ErrorCfdiGasto(ValueError):
    pass


def validar_config(config):
    claves = {'lector', 'rubro_id', 'centro_costo_id', 'categoria_gasto_id', 'contrato_servicio'}
    if (not isinstance(config, dict) or set(config) != claves
            or config['lector'] != 'PASA_MENSUAL'
            or any(type(config[k]) is not int or config[k] < 1
                   for k in ('rubro_id', 'centro_costo_id', 'categoria_gasto_id'))
            or not isinstance(config['contrato_servicio'], str)
            or not re.fullmatch(r'[A-Z0-9-]{1,60}', config['contrato_servicio'])):
        raise ErrorCfdiGasto('Configuración cerrada de servicio PASA inválida.')
    return dict(config)


def _mismo_xml_fiscal(doc, texto_sat):
    from lxml import etree

    if not isinstance(texto_sat, str) or not 0 < len(texto_sat) <= 2 * 1024 * 1024:
        return False
    try:
        datos = texto_sat.encode('utf-8')
        if (len(datos) > 2 * 1024 * 1024 or b'<!DOCTYPE' in datos.upper()
                or b'<!ENTITY' in datos.upper()):
            return False
        sat = etree.fromstring(datos, etree.XMLParser(
            resolve_entities=False, no_network=True, recover=False))

        def contenido(texto):
            return texto if texto and texto.strip() else None

        def arbol(elemento, raiz=False):
            if not isinstance(elemento.tag, str):
                raise ValueError
            hijos = list(elemento)
            if raiz:
                addendas = [h for h in hijos if h.tag == '{http://www.sat.gob.mx/cfd/4}Addenda']
                if len(addendas) > 1 or any(contenido(h.tail) for h in addendas):
                    raise ValueError
                hijos = [h for h in hijos if h not in addendas]
            return (elemento.tag, sorted(elemento.attrib.items()), contenido(elemento.text),
                    contenido(elemento.tail), [arbol(h) for h in hijos])

        # SAT omite la Addenda del proveedor; sellos y todo el árbol fiscal siguen siendo exactos.
        return arbol(doc, True) == arbol(sat, True)
    except (etree.XMLSyntaxError, UnicodeEncodeError, ValueError):
        return False


def periodo_residuos(texto):
    if not isinstance(texto, str) or len(texto) > 100000:
        raise ErrorCfdiGasto('Texto de servicio ausente o excesivo.')
    prefijo = '- Manejo de los Residuos de su Empresa del '
    lineas = [' '.join(l.split()) for l in texto.splitlines()
              if ' '.join(l.split()).casefold().startswith(prefijo.casefold())]
    patron = re.escape(prefijo) + r'([0-9]{2}/[0-9]{2}/[0-9]{4}) al ([0-9]{2}/[0-9]{2}/[0-9]{4})'
    m = re.fullmatch(patron, lineas[0], re.IGNORECASE) if len(lineas) == 1 else None
    if m:
        try:
            a, b = [date(int(s[6:]), int(s[3:5]), int(s[:2])) for s in m.groups()]
            if (2000 <= a.year <= 2099 and a.day == 1 and (a.year, a.month) == (b.year, b.month)
                    and b.day == monthrange(b.year, b.month)[1]):
                return a, b + timedelta(days=1)
        except ValueError:
            pass
    raise ErrorCfdiGasto('El soporte no acredita un único mes completo de servicio.')


def leer_pdf_acotado(datos):
    if not isinstance(datos, bytes) or not 0 < len(datos) <= 2 * 1024 * 1024:
        raise ErrorCfdiGasto('PDF vacío o superior a dos MiB.')
    raiz = str(Path(__file__).resolve().parents[1])
    try:
        p = subprocess.run([sys.executable, '-m', 'reportes.services_cfdi_gastos'], input=datos,
                           capture_output=True, timeout=10, cwd=raiz,
                           env={'PATH': os.environ.get('PATH', '/usr/bin:/bin'), 'PYTHONPATH': raiz,
                                'PYTHONDONTWRITEBYTECODE': '1', 'OMP_THREAD_LIMIT': '1'})
    except subprocess.TimeoutExpired:
        raise ErrorCfdiGasto('El PDF de servicio excedió su plazo.') from None
    try:
        d = json.loads(p.stdout) if not p.returncode and len(p.stdout) <= 512000 else None
        if (not isinstance(d, dict) or set(d) != {'texto', 'sha256'}
                or d['sha256'] != hashlib.sha256(datos).hexdigest()
                or not isinstance(d['texto'], str) or not 0 < len(d['texto']) <= 100000):
            raise ValueError
    except (ValueError, TypeError):
        raise ErrorCfdiGasto('El PDF no produjo texto completo dentro de sus límites.') from None
    return d


def _worker():
    import resource
    resource.setrlimit(resource.RLIMIT_AS, (256 * 1024 * 1024,) * 2)
    resource.setrlimit(resource.RLIMIT_CPU, (5, 5))
    resource.setrlimit(resource.RLIMIT_NOFILE, (64, 64))
    try:
        import pdfplumber
        datos = sys.stdin.buffer.read(2 * 1024 * 1024 + 1)
        if not datos or len(datos) > 2 * 1024 * 1024:
            raise ValueError
        with pdfplumber.open(io.BytesIO(datos)) as pdf:
            if len(pdf.pages) != 1:
                raise ValueError
            texto = pdf.pages[0].extract_text() or ''
        if not 0 < len(texto) <= 100000:
            raise ValueError
        sys.stdout.write(json.dumps({'texto': texto, 'sha256': hashlib.sha256(datos).hexdigest()}))
    except Exception:
        # No devolver texto del documento ni excepciones del parser a los logs.
        raise SystemExit(1) from None


def reconocer_pasa(*, usuario, cfdi_id, xml, pdf, config, rfc_empresa):
    from django.core.exceptions import PermissionDenied
    from django.db import transaction
    from django.db.models import Q
    from django.utils import timezone
    from lxml import etree
    from sat_client.models import CfdiDescargado
    from .models import RubroPresupuesto, CentroCosto, CategoriaGasto, GastoOperativoMensual, ObligacionGasto, ReglaFuenteRubro
    from .services_rentabilidad_gastos import _fecha_filtro, _vigente
    from .services_gastos_compromisos import _autorizar_area, crear_gasto_variable, vincular_cfdi_soporte, validar_cfdi_soporte

    cfg = validar_config(config)
    if rfc_empresa != 'GEF211230KR2':
        raise ErrorCfdiGasto('Este perfil sólo reconoce servicios de Grupo Empresarial Fonsma.')
    if not getattr(usuario, 'is_active', False) or not getattr(usuario, 'is_authenticated', False):
        raise PermissionDenied('Se requiere un actor activo.')
    rubro = RubroPresupuesto.objects.select_related('area').get(pk=cfg['rubro_id'])
    _autorizar_area(usuario, rubro.area)
    soporte = leer_pdf_acotado(pdf)
    texto = soporte['texto']
    inicio, hasta = periodo_residuos(texto)
    if (not isinstance(xml, bytes) or not 0 < len(xml) <= 2 * 1024 * 1024
            or b'<!DOCTYPE' in xml.upper() or b'<!ENTITY' in xml.upper()):
        raise ErrorCfdiGasto('XML de servicio inválido.')
    try:
        xml.decode('utf-8-sig')
        doc = etree.fromstring(xml, etree.XMLParser(resolve_entities=False, no_network=True, recover=False))
        ns = {'c': 'http://www.sat.gob.mx/cfd/4'}
        conceptos = doc.findall('c:Conceptos/c:Concepto', ns)
        if (doc.tag != '{http://www.sat.gob.mx/cfd/4}Comprobante' or len(conceptos) != 1
                or conceptos[0].get('ClaveProdServ') != '76121500'
                or conceptos[0].get('NoIdentificacion') != 'RM00056'
                or doc.get('MetodoPago') != 'PPD' or doc.get('FormaPago') != '99'
                or ' '.join(doc.get('CondicionesDePago', '').split()).casefold() != '15 días'
                or doc.find('c:CfdiRelacionados', ns) is not None):
            raise ErrorCfdiGasto('El CFDI no corresponde al servicio mensual y crédito documentados.')
    except (etree.XMLSyntaxError, UnicodeDecodeError):
        raise ErrorCfdiGasto('XML de servicio corrupto.') from None
    uuids = {s.upper() for s in re.findall(r'\b[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\b', texto, re.I)}
    contratos = re.findall(r'\bContrato:[ \t]*([^\s]+)', texto, re.I)
    if contratos != [cfg['contrato_servicio']]:
        raise ErrorCfdiGasto('El PDF no identifica inequívocamente el contrato de servicio.')

    with transaction.atomic():
        cfdi = CfdiDescargado.objects.select_for_update().get(pk=cfdi_id)
        rubro = RubroPresupuesto.objects.select_for_update().select_related('area').get(pk=rubro.pk)
        centro = CentroCosto.objects.select_for_update().get(pk=cfg['centro_costo_id'])
        categoria = CategoriaGasto.objects.select_for_update().get(pk=cfg['categoria_gasto_id'])
        _autorizar_area(usuario, rubro.area)
        if (not rubro.activo or rubro.area.codigo != 'produccion' or not centro.activo
                or centro.tipo != CentroCosto.TIPO_PRODUCCION or not categoria.activo
                or categoria.codigo != 'INDIRECTO_PROD'
                or categoria.capa_objetivo != CategoriaGasto.CAPA_FABRICACION
                or categoria.bucket != CategoriaGasto.BUCKET_INDIRECTO):
            raise ErrorCfdiGasto('La clasificación de Producción cambió o no está activa.')
        if (cfdi.rfc_emisor != 'PAL940723AG1' or cfdi.rfc_receptor != rfc_empresa
                or uuids != {cfdi.uuid.upper()}
                or not all(re.search(r'(?<![A-Z0-9])' + re.escape(rfc) + r'(?![A-Z0-9])', texto, re.I)
                           for rfc in (cfdi.rfc_emisor, cfdi.rfc_receptor))
                or not _mismo_xml_fiscal(doc, cfdi.xml_raw)):
            raise ErrorCfdiGasto('XML, PDF y CFDI SAT no acreditan la misma identidad y empresa.')
        validar_cfdi_soporte(GastoOperativoMensual(monto=cfdi.total), cfdi)
        reglas = list(ReglaFuenteRubro.objects.select_for_update().filter(rubro=rubro, activa=True))
        if len(reglas) != 1 or reglas[0].tipo_fuente != 'OBLIGACION_GASTO':
            raise ErrorCfdiGasto('Se requiere una única regla de obligación aprobada para este rubro.')
        try:
            desde = _fecha_filtro((reglas[0].filtros or {}).get('desde'))
        except (ValueError, TypeError):
            desde = None
        if desde is None or not _vigente(reglas[0], inicio):
            raise ErrorCfdiGasto('La regla no acredita vigencia para el mes documentado.')
        emitido = timezone.localtime(cfdi.fecha_emision, ZoneInfo('America/Mazatlan')).date()
        vence = emitido + timedelta(days=15)
        vencimientos = re.findall(r'\bFecha vencimiento:[ \t]*([0-9]{2}/[0-9]{2}/[0-9]{4})', texto, re.I)
        if vencimientos != [vence.strftime('%d/%m/%Y')]:
            raise ErrorCfdiGasto('El vencimiento del PDF no coincide con el crédito documentado del CFDI.')
        anteriores = list(GastoOperativoMensual.objects.select_for_update().filter(cfdi_soporte=cfdi)[:2])
        if anteriores:
            gasto = anteriores[0]
            obli = ObligacionGasto.objects.select_for_update().filter(gasto_operativo=gasto).first()
            if (len(anteriores) != 1 or obli is None or obli.estado == 'CANCELADO'
                    or obli.rubro_id != rubro.pk or gasto.centro_costo_id != centro.pk
                    or gasto.categoria_gasto_id != categoria.pk or gasto.periodo != inicio
                    or gasto.monto != cfdi.total or obli.monto_reconocido != cfdi.total
                    or gasto.tipo_dato != 'REAL' or gasto.es_estimado
                    or gasto.cobertura_mes_inicio != inicio or gasto.cobertura_mes_fin != inicio
                    or obli.fecha_vencimiento != vence or obli.condicion_pago != 'CREDITO'
                    or obli.tipo_credito != ObligacionGasto.CREDITO_UNICO
                    or obli.plazo_cantidad != 15 or obli.plazo_unidad != 'DIAS'):
                raise ErrorCfdiGasto('El UUID ya está reconocido con otra clasificación o cobertura.')
            return {'created': False, 'gasto_id': gasto.pk, 'obligacion_id': obli.pk}
        legado = GastoOperativoMensual.objects.filter(
            centro_costo=centro, categoria_gasto=categoria, monto=cfdi.total, cfdi_soporte__isnull=True,
        ).filter(Q(periodo=inicio) | Q(cobertura_mes_inicio__lte=inicio, cobertura_mes_fin__gte=inicio))
        if legado.exists() or ObligacionGasto.objects.filter(rubro=rubro, periodo=inicio).exclude(estado='CANCELADO').exists():
            raise ErrorCfdiGasto('Hay reconocimiento previo o legado ambiguo; requiere cotejo, no otra alta.')
        motivo = (f'CFDI {cfdi.uuid}; XML SHA256 {hashlib.sha256(xml).hexdigest()}; '
                  f'PDF SHA256 {soporte["sha256"]}; servicio {inicio}/{hasta} exclusivo.')
        obli = crear_gasto_variable(
            usuario=usuario, area=rubro.area, rubro=rubro, centro_costo=centro, categoria_gasto=categoria,
            concepto='Servicio mensual de recolección de residuos · PASA', periodo=inicio,
            fecha_gasto=emitido, fecha_vencimiento=vence, monto=cfdi.total,
            condicion_pago=ObligacionGasto.CONDICION_CREDITO, tipo_credito=ObligacionGasto.CREDITO_UNICO,
            plazo_cantidad=15, plazo_unidad=ObligacionGasto.PLAZO_DIAS,
            cobertura_mes_inicio=inicio, cobertura_mes_fin=inicio, notas=motivo, proveedor='PAL940723AG1',
        )
        vincular_cfdi_soporte(obli.gasto_operativo, cfdi, usuario=usuario, motivo=motivo)
        return {'created': True, 'gasto_id': obli.gasto_operativo_id, 'obligacion_id': obli.pk}


if __name__ == '__main__':
    _worker()
