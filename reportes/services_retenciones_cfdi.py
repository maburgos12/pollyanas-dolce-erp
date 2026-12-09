"""Componentes globales de un CFDI; la vinculación y el mes se verifican aparte."""
from decimal import Decimal
import re
from uuid import UUID
from hashlib import sha256
from lxml import etree


def leer_retenciones(xml):
    if not isinstance(xml, bytes) or len(xml) > 2 * 1024 * 1024:
        raise ValueError("XML ausente o excedido")
    try:
        root = etree.fromstring(xml, etree.XMLParser(resolve_entities=False, no_network=True, recover=False))
    except etree.XMLSyntaxError as exc:
        raise ValueError("XML malformado") from exc
    if root.getroottree().docinfo.doctype:
        raise ValueError("DOCTYPE no permitido")
    uri = etree.QName(root).namespace
    versions = {"http://www.sat.gob.mx/cfd/4": "4.0", "http://www.sat.gob.mx/cfd/3": "3.3"}
    if root.tag != f"{{{uri}}}Comprobante" or root.get("Version") != versions.get(uri) or uri not in versions:
        raise ValueError("Comprobante/version no admitidos")
    def one(parent, name):
        found = parent.findall(f"{{{uri}}}{name}")
        if len(found) != 1:
            raise ValueError("Nodo obligatorio o unico: " + name)
        return found[0]
    def amount(value):
        if not isinstance(value, str) or re.fullmatch(r"[0-9]+(?:\.[0-9]{1,6})?", value) is None:
            raise ValueError("Importe SAT invalido")
        return Decimal(value)
    emisor, receptor = one(root, "Emisor"), one(root, "Receptor")
    if not emisor.get("Rfc") or not receptor.get("Rfc") or not root.get("Moneda"):
        raise ValueError("Identidad/moneda ausente")
    complemento = one(root, "Complemento")
    timbres = complemento.findall("{http://www.sat.gob.mx/TimbreFiscalDigital}TimbreFiscalDigital")
    if len(timbres) != 1:
        raise ValueError("Timbre obligatorio y unico")
    text_uuid = timbres[0].get("UUID", "")
    try:
        uid = str(UUID(text_uuid)).upper()
    except ValueError as exc:
        raise ValueError("UUID invalido") from exc
    taxes = one(root, "Impuestos")
    ret = one(taxes, "Retenciones")
    items = ret.findall(f"{{{uri}}}Retencion")
    if not items:
        raise ValueError("Retenciones no documentadas")
    retenidos_por_impuesto = {}
    for item in items:
        impuesto = item.get("Impuesto", "")
        if re.fullmatch(r"[0-9]{3}", impuesto) is None:
            raise ValueError("Codigo de impuesto invalido")
        retenidos_por_impuesto[impuesto] = retenidos_por_impuesto.get(impuesto, Decimal(0)) + amount(item.get("Importe"))
    retenidos = sum(retenidos_por_impuesto.values(), Decimal(0))
    if retenidos != amount(taxes.get("TotalImpuestosRetenidos")):
        raise ValueError("Control de retenciones inconsistente")
    transfers = taxes.findall(f"{{{uri}}}Traslados")
    if len(transfers) > 1:
        raise ValueError("Traslados duplicados")
    trasladados = Decimal(0)
    if transfers:
        entries = transfers[0].findall(f"{{{uri}}}Traslado")
        if not entries:
            raise ValueError("Traslados vacios")
        trasladados = sum((amount(i.get("Importe")) for i in entries), Decimal(0))
        if trasladados != amount(taxes.get("TotalImpuestosTrasladados")):
            raise ValueError("Control de traslados inconsistente")
    elif taxes.get("TotalImpuestosTrasladados") not in (None, "0", "0.00"):
        raise ValueError("Traslados no documentados")
    subtotal, descuento, total = amount(root.get("SubTotal")), amount(root.get("Descuento", "0")), amount(root.get("Total"))
    if descuento > subtotal or abs(total - (subtotal - descuento + trasladados - retenidos)) > Decimal("0.01"):
        raise ValueError("Total inconsistente")
    return dict(uuid=uid, emisor_rfc=emisor.get("Rfc"), receptor_rfc=receptor.get("Rfc"), moneda=root.get("Moneda"),
                subtotal=subtotal, descuento=descuento, trasladados=trasladados, retenidos=retenidos, total=total, retenidos_por_impuesto=retenidos_por_impuesto)


def corte_retenciones(linea, contrato):
    """Complemento del neto presupuestario, sin inferir pago o deducibilidad."""
    from calendar import monthrange
    from datetime import timedelta
    from django.core.exceptions import ValidationError
    from django.db.models import Count
    from reportes.models import LineaPresupuestoMensual, ObligacionGasto, RubroPresupuesto
    from reportes.services_gastos_compromisos import validar_cfdi_soporte
    from reportes.services_presupuesto_real import PresupuestoRealConsolidacionService
    from reportes.services_fuentes_nativas import (
        CENT, CoberturaIncompletaFuente, contrato_fuente_erp_de_linea,
    )
    from rentabilidad.services_historial import digest

    filtros = contrato['filtros']
    ids = filtros['rubro_ids']
    if set(RubroPresupuesto.objects.filter(pk__in=ids, activo=True).values_list('pk', flat=True)) != set(ids):
        raise CoberturaIncompletaFuente('Los rubros primarios requieren revisión.')
    try:
        neto = LineaPresupuestoMensual.objects.get(
            rubro_id=filtros['rubro_neto_id'], periodo=linea.periodo, version=linea.version)
    except (LineaPresupuestoMensual.DoesNotExist, LineaPresupuestoMensual.MultipleObjectsReturned) as exc:
        raise CoberturaIncompletaFuente('Falta la mensualidad neta inequívoca.') from exc
    neto_contrato = contrato_fuente_erp_de_linea(neto)
    if (neto.pk == linea.pk or not neto_contrato
            or neto_contrato['lector'] != 'OBLIGACIONES_RUBROS'
            or set(neto_contrato['filtros']['rubro_ids']) != set(ids)):
        raise CoberturaIncompletaFuente('El neto no conserva la misma fuente primaria de obligaciones.')
    obligaciones = list(PresupuestoRealConsolidacionService._obligaciones_del_mes(linea.periodo)
        .filter(rubro_id__in=ids).select_related('gasto_operativo__cfdi_soporte').order_by('pk')[:501])
    if (not obligaciones or len(obligaciones) > 500
            or {o.rubro_id for o in obligaciones} != set(ids)):
        raise CoberturaIncompletaFuente('No hay un corte acotado de obligaciones reconocidas del mes.')
    cfdi_ids = {o.gasto_operativo.cfdi_soporte_id for o in obligaciones if o.gasto_operativo_id}
    duplicados = set(ObligacionGasto.objects.filter(gasto_operativo__cfdi_soporte_id__in=cfdi_ids)
        .exclude(estado=ObligacionGasto.ESTADO_CANCELADO)
        .values('gasto_operativo__cfdi_soporte_id').annotate(cantidad=Count('pk'))
        .filter(cantidad__gt=1).values_list('gasto_operativo__cfdi_soporte_id', flat=True))
    if duplicados:
        raise CoberturaIncompletaFuente('Un comprobante respalda varias obligaciones; falta un reparto acreditado.')
    fin_mes = linea.periodo + timedelta(days=monthrange(linea.periodo.year, linea.periodo.month)[1])
    componentes, vistos = [], set()
    for obligacion in obligaciones:
        gasto = obligacion.gasto_operativo
        if (gasto is None or gasto.cfdi_soporte_id is None or gasto.tipo_dato != 'REAL'
                or gasto.es_estimado or gasto.periodo != linea.periodo
                or (gasto.cobertura_mes_inicio, gasto.cobertura_mes_fin)
                    not in {(None, None), (linea.periodo, linea.periodo)}
                or (gasto.servicio_desde is not None and (
                    gasto.servicio_desde < linea.periodo or gasto.servicio_hasta > fin_mes))
                or obligacion.monto_reconocido != gasto.monto):
            raise CoberturaIncompletaFuente('Falta soporte real, neto o cobertura de un único mes económico.')
        cfdi = gasto.cfdi_soporte
        try:
            validar_cfdi_soporte(gasto, cfdi)
            datos = leer_retenciones((cfdi.xml_raw or '').encode('utf-8'))
        except (ValidationError, ValueError, UnicodeError, ArithmeticError) as exc:
            raise CoberturaIncompletaFuente('El comprobante y sus retenciones requieren revisión.') from exc
        if (datos['uuid'] in vistos or datos['uuid'] != cfdi.uuid.upper()
                or datos['receptor_rfc'] != filtros['rfc_empresa']
                or datos['subtotal'] != cfdi.subtotal or datos['descuento'] != cfdi.descuento
                or datos['total'] != obligacion.monto_reconocido):
            raise CoberturaIncompletaFuente('Identidad, reconocimiento neto o unicidad del CFDI no acreditados.')
        vistos.add(datos['uuid'])
        componentes.append({
            'obligacion_id': obligacion.pk, 'gasto_id': gasto.pk, 'cfdi_id': cfdi.pk,
            'periodo': obligacion.periodo.isoformat(), 'uuid': datos['uuid'],
            'neto': str(datos['total']), 'retenciones': str(datos['retenidos']),
            'subtotal': str(datos['subtotal']), 'descuento': str(datos['descuento']),
            'trasladados': str(datos['trasladados']),
            'bruto_documentado': str(datos['total'] + datos['retenidos']),
            'retenciones_por_impuesto': {k: str(v) for k, v in datos['retenidos_por_impuesto'].items()},
            'xml_sha256': sha256(cfdi.xml_raw.encode('utf-8')).hexdigest(),
            'registro_fiscal_sha256': digest({k: str(getattr(cfdi, k)) for k in (
                'uuid', 'rfc_emisor', 'rfc_receptor', 'estatus', 'moneda', 'subtotal', 'descuento', 'total')}),
        })
    neto_reconocido = sum((o.monto_reconocido for o in obligaciones), Decimal(0))
    if (neto.fuente_real or '').startswith('MANUAL') and neto.monto_real != neto_reconocido:
        raise CoberturaIncompletaFuente('El neto manual difiere de los comprobantes; se conserva pendiente.')
    return sum((Decimal(c['retenciones']) for c in componentes), Decimal(0)).quantize(CENT), {
        'obligaciones': [o.pk for o in obligaciones],
        'rubros_sin_registro': sorted(set(ids) - {o.rubro_id for o in obligaciones}),
        'componentes': componentes, 'origen_sha256': digest(componentes),
    }
