"""Partición de cargos bancarios existentes; el CFDI es control, no otro egreso."""
from decimal import Decimal
import re
import unicodedata
from datetime import date, datetime, timedelta
from hashlib import sha256
from zoneinfo import ZoneInfo


def _control_cfdi(cfdi, periodo, filtros):
    """Reutiliza conceptos BanBajío; jamás sustituye fecha ausente por emisión."""
    from lxml import etree
    from conciliacion.services.importador import _read_bajio_statement_cfdi_dataframe, _fecha_bajio_no_identificacion
    from .services_fuentes_nativas import CoberturaIncompletaFuente

    def error(texto):
        raise CoberturaIncompletaFuente(texto)

    xml = (cfdi.xml_raw or '').encode()
    if not xml or len(xml) > 2 * 1024 * 1024:
        error('XML bancario ausente o excedido.')
    try:
        root = etree.fromstring(xml, etree.XMLParser(resolve_entities=False, no_network=True, recover=False))
        ns = etree.QName(root).namespace
        if (root.getroottree().docinfo.doctype or ns not in {'http://www.sat.gob.mx/cfd/4', 'http://www.sat.gob.mx/cfd/3'}
                or root.tag != f'{{{ns}}}Comprobante'
                or root.get('Version') != {'http://www.sat.gob.mx/cfd/4': '4.0', 'http://www.sat.gob.mx/cfd/3': '3.3'}.get(ns)):
            raise ValueError('Comprobante no admitido')
        def unico(nombre):
            nodos = root.findall(f'{{{ns}}}{nombre}')
            if len(nodos) != 1:
                raise ValueError('Nodo ausente o duplicado')
            return nodos[0]
        def importe(valor):
            if not isinstance(valor, str) or re.fullmatch(r'[0-9]+(?:\.[0-9]{1,6})?', valor) is None:
                raise ValueError('Importe ausente o inválido')
            return Decimal(valor)
        emisor, receptor = unico('Emisor'), unico('Receptor')
        timbres = unico('Complemento').findall('{http://www.sat.gob.mx/TimbreFiscalDigital}TimbreFiscalDigital')
        if (len(timbres) != 1 or timbres[0].get('UUID', '').upper() != cfdi.uuid.upper()
                or emisor.get('Rfc') != cfdi.rfc_emisor or cfdi.rfc_emisor != 'BBA940707IE1'
                or receptor.get('Rfc') != cfdi.rfc_receptor or cfdi.rfc_receptor != filtros['rfc_empresa']
                or root.get('Moneda') != 'MXN' or cfdi.moneda != 'MXN'
                or root.get('TipoDeComprobante') != cfdi.tipo_comprobante
                or cfdi.tipo_comprobante not in {'I', 'E'}
                or importe(root.get('SubTotal')) != cfdi.subtotal
                or importe(root.get('Total')) != cfdi.total
                or importe(root.get('Descuento', '0')) != 0 or cfdi.descuento != 0):
            raise ValueError('XML/registro SAT incoherentes')
        conceptos = unico('Conceptos').findall(f'{{{ns}}}Concepto')
        if not conceptos:
            raise ValueError('Sin conceptos')
        # Intereses de crédito se conservan en su fuente, fuera de comisiones.
        if all(re.fullmatch(
                r'(?:Total Intereses|Intereses Devengados) de la linea de credito [0-9]{10}',
                c.get('Descripcion') or '', flags=re.IGNORECASE) for c in conceptos):
            return None
        for c in conceptos:
            descripcion = c.get('Descripcion', '')
            if re.search(r'\b' + re.escape(filtros['cuenta_documento']) + r'\b', descripcion) is None:
                raise ValueError('Cuenta documental distinta o ausente')
            fecha = date.fromisoformat(_fecha_bajio_no_identificacion(c.get('NoIdentificacion')))
            if fecha.year < 2000:
                raise ValueError('Fecha no acreditada')
            importe(c.get('Importe'))
            if importe(c.get('Descuento', '0')) != 0:
                raise ValueError('Descuento de concepto pendiente de partición')
            traslados = c.findall(f'{{{ns}}}Impuestos/{{{ns}}}Traslados/{{{ns}}}Traslado')
            if not traslados or any(t.get('Impuesto') != '002' for t in traslados):
                raise ValueError('IVA no acreditado')
            for t in traslados:
                importe(t.get('Importe'))
        filas = _read_bajio_statement_cfdi_dataframe(root).to_dict('records')
        base = sum((importe(f['importe_base']) for f in filas), Decimal(0))
        iva = sum((importe(f['impuesto']) for f in filas), Decimal(0))
        impuestos = unico('Impuestos')
        if (base != cfdi.subtotal or iva.quantize(Decimal('.01')) != importe(impuestos.get('TotalImpuestosTrasladados'))
                or (base + iva).quantize(Decimal('.01')) != cfdi.total
                or impuestos.find(f'{{{ns}}}Retenciones') is not None):
            raise ValueError('Control fiscal no conservado')
        seleccion = [f for f in filas if date.fromisoformat(f['fecha']).replace(day=1) == periodo]
        if not seleccion:
            return None
        signo = -1 if cfdi.tipo_comprobante == 'E' else 1
        return (signo * sum((importe(f['importe_base']) for f in seleccion), Decimal(0)),
                signo * sum((importe(f['impuesto']) for f in seleccion), Decimal(0)),
                {'id': cfdi.pk, 'uuid': cfdi.uuid, 'xml_sha256': sha256(xml).hexdigest(),
                 'conceptos_del_mes': len(seleccion)})
    except (etree.XMLSyntaxError, ValueError, ArithmeticError, TypeError, KeyError) as exc:
        error(f'El CFDI bancario {cfdi.pk} no acredita cuenta, concepto, fecha y controles: {exc}')


def corte_comisiones(linea, contrato):
    from conciliacion.models import CuentaBancariaPropia, ImportacionBancaria
    from syncfy_client.models import MovimientoBancario
    from sat_client.models import CfdiDescargado
    from reportes.models import GastoOperativoMensual
    from rentabilidad.services_historial import digest
    from .services_fuentes_nativas import CoberturaIncompletaFuente

    f = contrato['filtros']
    propia = CuentaBancariaPropia.objects.filter(cuenta_bancaria_id=f['cuenta_id'], activa=True,
        cuenta_bancaria__activa=True, cuenta_bancaria__banco='banbajio', moneda='MXN',
        empresa_rfc=f['rfc_empresa']).select_related('cuenta_bancaria').first()
    if propia is None or not propia.clabe:
        raise CoberturaIncompletaFuente('La cuenta propia activa, moneda y empresa no están acreditadas.')
    periodo = linea.periodo
    if not isinstance(periodo, date) or periodo.day != 1:
        raise CoberturaIncompletaFuente('El periodo debe ser el primer día del mes, sin normalizar fechas ambiguas.')
    siguiente = (periodo.replace(day=28) + timedelta(days=4)).replace(day=1)
    zona = ZoneInfo('America/Mazatlan')
    inicio = datetime.combine(periodo, datetime.min.time(), zona)
    fin = datetime.combine(siguiente, datetime.min.time(), zona)
    movimientos = list(MovimientoBancario.objects.filter(cuenta_id=f['cuenta_id'],
        fecha_transaccion__gte=inicio, fecha_transaccion__lt=fin, descripcion__icontains='comisi')
        .order_by('pk').values('id', 'descripcion', 'monto', 'tipo', 'moneda', 'fecha_transaccion', 'extra_raw')[:10001])
    if len(movimientos) > 10000:
        raise CoberturaIncompletaFuente('Corte bancario excedido; requiere revisión acotada.')
    filas = []
    for mov in movimientos:
        extra = mov['extra_raw'] or {}
        if not isinstance(extra, dict) or not isinstance(extra.get('raw', {}), dict):
            raise CoberturaIncompletaFuente('La procedencia bancaria está incompleta o malformada.')
        raw = extra.get('raw') or {}
        if raw.get('raw_tipo') == 'cfdi_bajio_estado_cuenta':
            continue
        if extra.get('source') != 'manual_csv':
            raise CoberturaIncompletaFuente('El origen bancario requiere el contrato CSV acreditado, sin mezclar representaciones.')
        filas.append({**mov, 'archivo_hash': extra.get('archivo_hash'), 'referencia': extra.get('referencia'),
                      'raw_tipo': '', 'raw': raw})
    recibos = list(ImportacionBancaria.objects.filter(cuenta_id=f['cuenta_id'], fuente='manual_csv',
        estado='importada', filas_con_error=0, archivo_hash__in={x['archivo_hash'] for x in filas})
        .order_by('pk').values('id', 'archivo_hash', 'estado', 'filas_con_error'))
    if not filas or {x['archivo_hash'] for x in filas} != {x['archivo_hash'] for x in recibos}:
        raise CoberturaIncompletaFuente('Falta el corte bancario y su recibo de importación sin errores; no equivale a cero.')
    # Ventana acotada de búsqueda: mes y hasta dos ciclos posteriores de emisión.
    # No es un plazo legal ni prueba de cierre SAT. Se exige un XML válido;
    # la diferencia con el banco se expone aparte como pendiente.
    documentos = list(CfdiDescargado.objects.filter(rfc_emisor='BBA940707IE1', rfc_receptor=f['rfc_empresa'],
        tipo_cfdi='recibido', estatus__iexact='vigente', fecha_emision__gte=inicio,
        fecha_emision__lt=fin + timedelta(days=62)).order_by('pk')[:201])
    if len(documentos) > 200:
        raise CoberturaIncompletaFuente('Corte fiscal excedido.')
    controles = [c for doc in documentos if (c := _control_cfdi(doc, periodo, f)) is not None]
    if not controles:
        raise CoberturaIncompletaFuente('No hay control fiscal vigente del mes económico; no se usó presupuesto o emisión como sustituto.')
    ids = [c[2]['id'] for c in controles]
    if GastoOperativoMensual.objects.filter(cfdi_soporte_id__in=ids).exists():
        raise CoberturaIncompletaFuente('Un CFDI bancario ya respalda un gasto operativo; falta partición contra duplicación.')
    base = sum((c[0] for c in controles), Decimal(0)).quantize(Decimal('.01'))
    iva = sum((c[1] for c in controles), Decimal(0)).quantize(Decimal('.01'))
    from .services_comisiones_bancarias_parciales import particionar_universo_bancario
    from .services_comisiones_bancarias_parejas import emparejar_iva_sin_concepto
    corte = particionar_universo_bancario(filas, afiliaciones_sucursales=f['afiliaciones_sucursales'],
        afiliaciones_ecommerce=f['afiliaciones_ecommerce'])
    pendientes_iva = [p for p in corte['pendientes'] if p['componente'] == 'iva']
    emparejamientos = emparejar_iva_sin_concepto(filas, bases_verificadas=corte['bases_verificadas'],
        pendientes_iva=pendientes_iva)
    for iva_id, pareja in emparejamientos.items():
        monto_iva = Decimal(next(p['importe'] for p in corte['pendientes'] if p['id'] == iva_id))
        corte['particion'][pareja['grupo']]['iva'] += monto_iva
        corte['sin_asignar']['iva'] -= monto_iva
    if emparejamientos:
        corte['pendientes'] = [p for p in corte['pendientes'] if p['id'] not in emparejamientos]
    if corte['pendientes'] and not corte['bases_identificadas'][f['grupo']]:
        raise CoberturaIncompletaFuente('No hay comisiones base identificadas para este grupo; los importes sin asignar no acreditan real cero.')
    # Conciliación fiscal exacta: el banco identificado puede diferir del CFDI del
    # mes. La diferencia se separa y se hace visible en pendientes; no rellena, no
    # se atribuye al grupo ni bloquea el subtotal identificado. control_base y
    # control_iva (fiscales) se conservan tal cual por compatibilidad.
    banco = {campo: corte['control_bancario'][campo].quantize(Decimal('.01')) for campo in ('base', 'iva')}
    diferencia = {'base': banco['base'] - base, 'iva': banco['iva'] - iva}
    concilia = diferencia['base'] == 0 and diferencia['iva'] == 0
    conciliacion_fiscal = {
        'estado': 'conciliado' if concilia else 'diferencia',
        'control_bancario': {campo: str(banco[campo]) for campo in ('base', 'iva')},
        'control_fiscal': {'base': str(base), 'iva': str(iva)},
        'diferencia': {campo: str(diferencia[campo]) for campo in ('base', 'iva')}}
    if filas:
        fechas = [m['fecha_transaccion'] for m in filas]
        conciliacion_fiscal['rango_observado'] = {
            'desde': min(fechas).astimezone(zona).date().isoformat(),
            'hasta': max(fechas).astimezone(zona).date().isoformat(),
            'nota': 'Rango de las filas bancarias importadas; no prueba el cierre del mes.'}
    pendientes = ['BBVA y otros servicios de pago no incluidos en este subtotal BanBajío.'] if f['grupo'] == 'CENTRAL' else []
    # La ventana importada nunca acredita el mes completo: la cobertura bancaria es
    # SIEMPRE parcial, aunque banco y CFDI coincidan al centavo.
    pendientes.append('Cobertura bancaria parcial: la ventana de movimientos importada no acredita el mes completo ni es prueba de cierre.')
    if not concilia:
        pendientes.append(
            'Diferencia fiscal separada entre el subtotal bancario y el control CFDI del mes: '
            f"base {diferencia['base']}, IVA {diferencia['iva']}. No se atribuye al grupo identificado.")
    referencias_parciales = {}
    if corte['pendientes']:
        pendientes.append(f"{len(corte['pendientes'])} movimientos bancarios sin clasificación: "
            f"base {corte['sin_asignar']['base']}, IVA {corte['sin_asignar']['iva']}. No incluidos en el importe atribuido.")
        referencias_parciales.update(movimientos_sin_asignar=corte['pendientes'],
            importe_sin_asignar={k: str(v) for k, v in corte['sin_asignar'].items()})
    if corte['depositos_excluidos']:
        referencias_parciales['depositos_netos_excluidos'] = corte['depositos_excluidos']
    if emparejamientos:
        referencias_parciales['emparejamientos_iva'] = [
            {'iva_id': iva_id, 'base_id': pareja['base_id'], 'grupo': pareja['grupo'], 'prueba': pareja['prueba']}
            for iva_id, pareja in emparejamientos.items()]
    grupo = corte['particion'][f['grupo']]
    return grupo['base'].quantize(Decimal('.01')), {
        'movimientos_bancarios': [m['id'] for m in filas], 'importaciones': recibos,
        'cfdi_control': [c[2] for c in controles], 'control_base': str(base), 'control_iva': str(iva),
        'iva_separado': str(grupo['iva'].quantize(Decimal('.01'))),
        'conciliacion_fiscal': conciliacion_fiscal, 'cobertura_bancaria': 'parcial',
        'periodo': periodo.isoformat(), 'grupo': f['grupo'],
        'alcance': 'Sólo BanBajío: cargos y bonificaciones documentados del mes; IVA separado, sin inferir recuperación fiscal.',
        'pendientes': pendientes, **referencias_parciales,
        'origen_sha256': digest({'movimientos': movimientos, 'recibos': recibos, 'controles': controles,
                                 'cuenta_id': propia.pk, 'rfc': propia.empresa_rfc, 'clabe': propia.clabe})}


def particionar_comisiones_bancarias(movimientos, *, afiliaciones_sucursales,
                                    afiliaciones_ecommerce, control_base, control_iva):
    from .services_fuentes_nativas import CoberturaIncompletaFuente

    def error(texto):
        raise CoberturaIncompletaFuente(texto)

    filas = [f for f in movimientos if f.get('raw_tipo') != 'cfdi_bajio_estado_cuenta']
    if not filas:
        error('No hay movimientos bancarios independientes del CFDI; ausencia no es cero.')
    huellas = {f.get('archivo_hash') for f in filas}
    if (len(huellas) != 1 or any(not isinstance(h, str) or re.fullmatch(r'[a-f0-9]{64}', h) is None for h in huellas)):
        error('El mes requiere un único origen bancario acreditado, sin representaciones superpuestas.')
    if len({f['id'] for f in filas}) != len(filas):
        error('Un movimiento aparece más de una vez.')
    resultado = {grupo: {'base': Decimal(0), 'iva': Decimal(0)} for grupo in ('CENTRAL', 'SUCURSALES')}
    tiendas, ecommerce = set(afiliaciones_sucursales), set(afiliaciones_ecommerce)
    for fila in filas:
        if (fila.get('moneda') != 'MXN' or fila.get('tipo') not in {'cargo', 'abono'}
                or not isinstance(fila.get('monto'), Decimal) or not fila['monto'].is_finite()
                or fila['monto'] <= 0):
            error('Moneda, signo o importe bancario sin acreditar.')
        texto = ''.join(c for c in unicodedata.normalize('NFKD', fila['descripcion'].upper())
                        if not unicodedata.combining(c))
        texto = re.sub(r'\s+', ' ', texto).strip()
        es_iva = texto.startswith('IVA COMISION')
        if not (texto.startswith('COMISION') or es_iva):
            error('Concepto bancario sin clasificación documentada.')
        grupo = 'CENTRAL'
        if re.search(r'APLICACION (?:DE )?TASAS (?:DE )?DESCUENTO', texto):
            referencia = str(fila.get('referencia', '')).strip()
            if re.fullmatch(r'[0-9]{7}(?:001)?', referencia) is None:
                error('La comisión TPV carece de afiliación bancaria inequívoca.')
            afiliacion = referencia[:7]
            if afiliacion in tiendas:
                grupo = 'SUCURSALES'
            elif afiliacion not in ecommerce:
                error('Afiliación desconocida; no se repartió por ventas o presupuesto.')
        elif not any(etiqueta in texto for etiqueta in (
                'PAQUETE', 'ALTA DE AFILIACION', 'CONTRA - AFILIA', 'BAJA FACTURACION',
                'ADMINISTRACION DE TARJETA ADICIONAL', 'EMI.CHEQ - LIB.CHEQUE')):
            error('Comisión bancaria pendiente de clasificación; no se absorbió en central.')
        campo = 'iva' if es_iva else 'base'
        signo = 1 if fila['tipo'] == 'cargo' else -1
        resultado[grupo][campo] += signo * fila['monto']
    for campo, control in (('base', control_base), ('iva', control_iva)):
        if sum((v[campo] for v in resultado.values()), Decimal(0)) != control:
            error(f'Los movimientos no concilian el control fiscal de {campo}; corte incompleto o superpuesto.')
    return resultado
