"""Desglose del CFDI de ALCE por cuenta de servicio."""
import re
from decimal import Decimal, ROUND_HALF_UP
from xml.etree import ElementTree

_NS = '{http://www.sat.gob.mx/cfd/4}'
_CENTAVO = Decimal('0.01')
_MESES = ('ENERO', 'FEBRERO', 'MARZO', 'ABRIL', 'MAYO', 'JUNIO', 'JULIO', 'AGOSTO',
          'SEPTIEMBRE', 'OCTUBRE', 'NOVIEMBRE', 'DICIEMBRE')
_CONCEPTO = re.compile(r'MONITOREO DE ALARMA\s*#\s*([0-9]{4}) DEL MES DE ([A-Z]+) DE ([0-9]{4})', re.I)
ALCE_RFC = 'YIRC6303316Z5'
CUENTAS_ADMINISTRACION = {'2130', '2416'}  # Oficina y gastos personales, respectivamente.


def _importe(texto):
    if not re.fullmatch(r'[0-9]{1,12}(?:\.[0-9]{1,6})?', texto or ''):
        raise ValueError('Importe inválido en CFDI de ALCE.')
    return Decimal(texto)


def leer_montos_por_cuenta(xml, *, total_esperado, periodo):
    if not isinstance(xml, str) or len(xml.encode('utf-8')) > 256 * 1024 or '\0' in xml or '<!' in xml:
        raise ValueError('XML de ALCE inválido o fuera de alcance.')
    try:
        root = ElementTree.fromstring(xml)
    except ElementTree.ParseError as exc:
        raise ValueError('XML de ALCE inválido.') from exc
    emisor = root.find(f'{_NS}Emisor')
    if (root.tag != f'{_NS}Comprobante' or root.get('TipoDeComprobante') != 'I'
            or root.get('Moneda') != 'MXN' or emisor is None or emisor.get('Rfc') != ALCE_RFC
            or _importe(root.get('Descuento', '0')) or root.findall(f'.//{_NS}Retencion')):
        raise ValueError('El comprobante no es un ingreso ordinario de ALCE en MXN.')
    cuentas = {}
    base_total = iva_total = Decimal(0)
    for concepto in root.findall(f'./{_NS}Conceptos/{_NS}Concepto'):
        desc = ' '.join((concepto.get('Descripcion') or '').upper().split())
        match = _CONCEPTO.fullmatch(desc)
        if not match or match.groups()[1:] != (_MESES[periodo.month - 1], str(periodo.year)):
            raise ValueError('Cuenta o mes de servicio de ALCE sin identificar.')
        cuenta = match[1]
        if cuenta in cuentas or _importe(concepto.get('Descuento', '0')):
            raise ValueError('Cuenta repetida o con descuento en CFDI de ALCE.')
        base = _importe(concepto.get('Importe'))
        impuestos = concepto.findall(f'./{_NS}Impuestos/{_NS}Traslados/{_NS}Traslado')
        if len(impuestos) != 1:
            raise ValueError('Desglose de IVA de ALCE incompleto.')
        iva = impuestos[0]
        impuesto = _importe(iva.get('Importe'))
        if (iva.get('Impuesto') != '002' or iva.get('TipoFactor') != 'Tasa'
                or _importe(iva.get('Base')) != base
                or impuesto != (base * _importe(iva.get('TasaOCuota'))).quantize(_CENTAVO, rounding=ROUND_HALF_UP)):
            raise ValueError('IVA por cuenta de ALCE no conciliado.')
        cuentas[cuenta] = base + impuesto
        base_total += base
        iva_total += impuesto
    globales = root.findall(f'./{_NS}Impuestos')
    if (not cuentas or len(globales) != 1 or base_total != _importe(root.get('SubTotal'))
            or iva_total != _importe(globales[0].get('TotalImpuestosTrasladados'))
            or base_total + iva_total != _importe(root.get('Total'))
            or base_total + iva_total != total_esperado):
        raise ValueError('El desglose de ALCE no conserva el total del CFDI y del gasto.')
    return cuentas


def asignaciones_alce(cuentas, reglas, monto):
    por_cuenta = {}
    destinos = set()
    for regla in reglas:
        cuenta = (regla.filtros or {}).get('cuenta_alce')
        sucursal = regla.sucursal_efectiva()
        sucursal_id = sucursal.pk if sucursal else None
        area = regla.rubro.area.codigo
        if (not isinstance(cuenta, str) or not re.fullmatch(r'[0-9]{4}', cuenta)
                or regla.tipo_fuente != 'GASTO_OPERATIVO' or regla.modo_asignacion != 'DISTRIBUCION' or regla.signo != 1
                or cuenta in por_cuenta or regla.rubro_id in destinos
                or (cuenta in CUENTAS_ADMINISTRACION and (area != 'administracion' or sucursal_id is not None))
                or (cuenta not in CUENTAS_ADMINISTRACION and (area != 'gastos-venta' or sucursal_id is None))):
            raise ValueError('Configuración de cuentas de ALCE incompleta o ambigua.')
        destinos.add(regla.rubro_id)
        por_cuenta[cuenta] = regla, area, sucursal_id
    if monto <= 0 or cuentas.keys() - por_cuenta.keys():
        raise ValueError('Hay cuentas de ALCE facturadas sin destino autorizado.')
    return [(regla, importe * 100 / monto, importe, area, sucursal_id)
            for cuenta, importe in cuentas.items()
            for regla, area, sucursal_id in (por_cuenta[cuenta],)]
