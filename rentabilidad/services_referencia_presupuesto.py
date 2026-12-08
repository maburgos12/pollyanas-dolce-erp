"""Adaptador 2027 de caches XLSX: sólo agregados, nunca ejecuta ni conserva el libro."""
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from hashlib import sha256
from io import BytesIO
import json
import re
import zlib
from zipfile import BadZipFile, ZipFile, ZIP_DEFLATED, ZIP_STORED
from xml.etree.ElementTree import ParseError

from django.core.exceptions import ValidationError
from openpyxl import load_workbook
from openpyxl.utils import get_column_letter
from openpyxl.utils.exceptions import InvalidFileException
try:
    from lxml.etree import XMLSyntaxError
except ImportError:
    XMLSyntaxError = ParseError

CONTRATO = 'consolidado-2027-v1'
PROPIETARIO = 'CONSOLIDADO PRESUPUESTO 2027.xlsx'
MAX_ARCHIVO = 8 * 1024 * 1024
MAX_ENTRADAS = 512
MAX_DESCOMPRIMIDO = 64 * 1024 * 1024
MAX_JSON = 160000
TOLERANCIA = Decimal('0.01')
MESES = ['Enero', 'Febrero', 'Marzo', 'Abril', 'Mayo', 'Junio', 'Julio',
         'Agosto', 'Septiembre', 'Octubre', 'Noviembre', 'Diciembre']
CENTROS = ['Matriz', 'Leyva', 'Payán', 'Glorias', 'Colosio', 'Nío', 'El Túnel',
           'Guamúchil', 'Bamoa', 'Sinaloa de Leyva', 'Naranjo']
COL_GENERAL = [get_column_letter(6 + 3*i) for i in range(12)] + ['C']
COL_MES = [get_column_letter(i) for i in range(2, 15)]
PUENTE = {107:'Ingresos presupuestados', 108:'Insumos, complementos y merma',
    109:'Personal integral y operación de planta', 110:'Costo de producción presupuestado',
    111:'Resultado bruto · antes de depreciación', 113:'Operación de tiendas, logística y administración',
    114:'Resultado operativo · antes de depreciación', 116:'Intereses y otros gastos financieros',
    117:'Resultado antes de provisión de ISR', 119:'Provisión de ISR de la empresa',
    120:'Resultado después de provisión de ISR', 122:'Inversión en equipo y mobiliario',
    123:'Saldo tras ISR e inversión · antes de capital', 125:'Amortización de capital BBVA',
    126:'Amortización de capital STM', 127:'Capital total de créditos',
    128:'Flujo presupuestado después del servicio de deuda', 131:'Control · saldo antes de capital',
    132:'Control · flujo después de deuda'}
GENERAL = {5: 'INGRESOS', 8: 'COSTOS', 9: 'Costos insumos/productos', 10: 'Costos complementos',
    11: 'Merma', 13: 'EGRESOS BASE · clasificados en estado financiero',
    **PUENTE, 129: 'Saldo tras ISR e inversión · antes de capital',
    134: 'Patrocinio · límite $2,000 mensual', 140: 'SERVICIO AGUA GUAMICHIL',
    141: 'Agua Colosio · efectivo sin CFDI', 142: 'Renta Bamoa · depósito sin CFDI',
    143: 'Renta Naranjo · depósito sin CFDI', 145: None, 152: 'Amortización de capital BBVA',
    153: 'Saldo presupuestado después de capital BBVA', 154: 'Amortización de capital STM',
    155: 'Cuota STM · incluye interés ya descontado', 156: 'Capital total BBVA + STM',
    157: 'Flujo presupuestado después del servicio de deuda'}
REPARTO = {6: 'Ingresos empresa', 7: 'Costo directo de sucursales', 8: 'Merma presupuestada',
    9: 'Gastos empresa + efectivo neto', 10: 'Gastos propios de sucursales',
    11: 'Gastos centrales por repartir', 12: 'Producción central identificada', 13: 'Logística',
    14: 'Otros centrales', 15: 'Insumos: base de producción y merma', 17: 'Total centrales y merma',
    18: 'Resultado empresa', 20: 'Diferencia ingresos', 21: 'Diferencia costos',
    22: 'Diferencia gastos', 23: 'Diferencia resultado', 24: 'Merma sin repartir',
    25: 'Producción sin repartir', 26: 'Logística sin repartir', 27: 'Otros centrales sin repartir'}
RESULTADO = {1: 'Ingresos', 2: 'Costo directo', 3: 'Gastos propios', 4: 'RESULTADO DIRECTO',
    6: 'Merma asignada', 7: 'Producción central asignada', 8: 'Logística asignada',
    9: 'Otros centrales asignados', 10: 'Total centrales y merma', 11: 'Saldo después de cargos centrales'}

ETIQUETAS = {'GENERAL': {'B1': 'Presupuesto general 2027 · MXN', 'C3': 'TOTAL ANUAL',
    **{c+'3': m.upper() for c, m in zip(COL_GENERAL[:12], MESES)},
    **{'B'+str(r): label for r, label in GENERAL.items() if label is not None}},
    'REPARTO CENTRAL': {'A5': 'Bolsas y bases mensuales', **{'A'+str(r): l for r,l in REPARTO.items()}},
    'RESULTADOS SUCURSALES': {'A5': 'CONTRIBUCIÓN DIRECTA · MXN', 'A20': 'SALDO DESPUÉS DE CARGOS CENTRALES · MXN',
        'A17': 'Total directo', 'A32': 'Total después de centrales',
        'A34': 'Saldo empresa · después de ISR e inversión, antes de capital', 'A35': 'Diferencia contra empresa'},
    'DETALLE CENTRALES': {'A6': 'Concepto', 'N6': 'Empresa anual',
        'A47': 'TOTAL OTROS CENTRALES', 'A48': 'DIFERENCIA VS REPARTO',
        'A49': 'Patrocinio · límite $2,000 mensual',
        **{c+'6': m for c,m in zip(COL_MES[:12], ['Ene','Feb','Mar','Abr','May','Jun','Jul','Ago','Sep','Oct','Nov','Dic'])}},
    'COTEJO GENERAL': {}}
# Los títulos de presentación aprobados conservan las mismas celdas y controles.
ROTULOS_COMPATIBLES = {
    ('GENERAL', 'B128'): 'RESULTADO FINAL · después de efectivo y créditos',
    ('GENERAL', 'B129'): 'Referencia · antes de capital (no es cierre final)',
}
for hoja, filas in [('REPARTO CENTRAL', [5] + [32+5*i for i in range(11)]),
                    ('RESULTADOS SUCURSALES', [5,20] + [40+18*i for i in range(11)])]:
    for fila in filas:
        ETIQUETAS[hoja].update({c+str(fila): m for c,m in zip(COL_MES, MESES+['Anual'])})
for i, centro in enumerate(CENTROS):
    h, r = 32+5*i, 40+18*i
    ETIQUETAS['REPARTO CENTRAL'].update({'A'+str(h): centro, **{'A'+str(h+d): l for d,l in
        {1:'Ingresos', 2:'Costo directo (incluye bolsas)', 3:'Gastos propios (incluye nómina)', 4:'Insumos: base de reparto'}.items()}})
    ETIQUETAS['RESULTADOS SUCURSALES'].update({'A'+str(r): centro, 'A'+str(6+i): centro,
        'A'+str(21+i): centro, **{'A'+str(r+d): l for d,l in RESULTADO.items()}})

FILAS = {'GENERAL': list(GENERAL),
    'REPARTO CENTRAL': list(REPARTO) + [32+5*i+d for i in range(11) for d in range(1,5)],
    'RESULTADOS SUCURSALES': list(range(6,18))+list(range(21,33))+[34,35]+
        [40+18*i+d for i in range(11) for d in RESULTADO],
    'DETALLE CENTRALES': list(range(7,50)), 'COTEJO GENERAL': [6]}
CELDAS = {hoja: {c+str(r) for c in (COL_GENERAL if hoja=='GENERAL' else COL_MES) for r in filas}
          for hoja,filas in FILAS.items()}


def _dinero(valor, referencia):
    if type(valor) not in (str, int, float, Decimal) or (isinstance(valor, str) and not re.fullmatch(r'-?\d{1,16}(?:\.\d{1,20})?', valor)):
        raise ValidationError(f'{referencia}: se requiere importe numérico guardado, finito y no vacío.')
    try:
        dinero = Decimal(str(valor))
    except (InvalidOperation, ValueError) as exc:
        raise ValidationError(f'{referencia}: importe inválido.') from exc
    if not dinero.is_finite() or abs(dinero) > Decimal('9999999999999999'):
        raise ValidationError(f'{referencia}: importe fuera de límite.')
    return dinero


def controles_contenido(contenido):
    """Igualdades independientes; anual se controla con los caches anuales de origen."""
    hojas = contenido['hojas']
    controles = []
    def valor(hoja, col, fila):
        return Decimal(hojas[hoja][col+str(fila)])
    def cotejar(nombre, a, b):
        delta = a-b
        if abs(delta) > TOLERANCIA:
            raise ValidationError(f'Control no conciliado: {nombre}; diferencia {delta} MXN.')
        controles.append({'control': nombre, 'diferencia': str(delta)})
    for gcol, col in zip(COL_GENERAL, COL_MES):
        g = lambda r: valor('GENERAL', gcol, r)
        p = lambda r: valor('REPARTO CENTRAL', col, r)
        s = lambda r: valor('RESULTADOS SUCURSALES', col, r)
        d = lambda r: valor('DETALLE CENTRALES', col, r)
        check = lambda n,a,b: cotejar(f'{col} · {n}',a,b)
        check('GENERAL costos', g(8), g(9)+g(10)+g(11))
        check('GENERAL resultado', g(129), g(5)-g(8)-g(13)-(g(145)-g(140)-g(141)-g(142)-g(143)))
        check('Capital', g(156), g(152)+g(154))
        check('Después de BBVA', g(153), g(129)-g(152))
        check('Después de capital', g(157), g(129)-g(156))
        for fila, esperado in [(107,g(5)),(108,g(8)),(110,g(108)+g(109)),
                (111,g(107)-g(110)),(114,g(111)-g(113)),(117,g(114)-g(116)),
                (120,g(117)-g(119)),(123,g(120)-g(122)),(123,g(129)),
                (125,g(152)),(126,g(154)),(127,g(156)),(128,g(123)-g(127)),
                (128,g(157)),(131,Decimal(0)),(132,Decimal(0))]:
            check('Puente financiero '+str(fila),g(fila),esperado)
        check('Ingresos empresa', p(6), g(5))
        check('Costo directo', p(7), g(9)+g(10))
        check('Merma empresa', p(8), g(11))
        check('Gastos + efectivo neto', p(9), g(13)+g(145)-g(140)-g(141)-g(142)-g(143))
        check('Centrales', p(11), p(9)-p(10))
        check('Otros centrales', p(14), p(11)-p(12)-p(13))
        check('Fondos sin duplicar', p(12)+p(13)+p(14), p(11))
        check('Centrales + merma', p(17), p(8)+p(11))
        check('Resultado empresa', p(18), g(129))
        for origen, offset, residual in [(6,1,20),(7,2,21),(10,3,22),(15,4,None)]:
            asignado = sum(valor('REPARTO CENTRAL', col,32+5*i+offset) for i in range(11))
            check('Suma centros '+str(origen), p(origen), asignado+(p(residual) if residual else 0))
        for i in range(11):
            h, r = 40+18*i, 32+5*i
            check(CENTROS[i]+' ingresos', s(h+1), valor('REPARTO CENTRAL',col,r+1))
            check(CENTROS[i]+' costo', s(h+2), valor('REPARTO CENTRAL',col,r+2))
            check(CENTROS[i]+' gasto', s(h+3), valor('REPARTO CENTRAL',col,r+3))
            check(CENTROS[i]+' directo', s(h+4), s(h+1)-s(h+2)-s(h+3))
            check(CENTROS[i]+' total centrales', s(h+10), sum(s(h+v) for v in [6,7,8,9]))
            check(CENTROS[i]+' posterior', s(h+11), s(h+4)-s(h+10))
            check(CENTROS[i]+' resumen directo', s(6+i), s(h+4))
            check(CENTROS[i]+' resumen posterior', s(21+i), s(h+11))
        for origen, offset, residual in [(8,6,24),(12,7,25),(13,8,26),(14,9,27)]:
            check('Asignación fondo '+str(origen), p(origen),
                  sum(s(40+18*i+offset) for i in range(11))+p(residual))
        check('Suma resultados', p(18), sum(s(40+18*i+11) for i in range(11))+p(23))
        check('Resumen directo', s(17), sum(s(6+i) for i in range(11)))
        check('Resumen posterior', s(32), sum(s(21+i) for i in range(11)))
        check('Resumen empresa', s(34), p(18))
        check('Diferencia resumen', s(35), s(32)-s(34))
        check('Detalle otros centrales', d(47), sum(d(r) for r in list(range(7,47))+[49]))
        check('Detalle vs fondo', d(47), p(14))
        check('Patrocinio', d(49), g(134))
        for fila in range(20,28):
            check('Control REPARTO '+str(fila), p(fila), Decimal(0))
        check('Control DETALLE', d(48), Decimal(0))
        check('Control COTEJO', valor('COTEJO GENERAL',col,6), Decimal(0))
    for hoja, filas in FILAS.items():
        columnas = COL_GENERAL if hoja=='GENERAL' else COL_MES
        for fila in filas:
            meses = [valor(hoja,c,fila) for c in columnas[:12]]
            # GENERAL129 suma meses redondeados en la fuente; no ajusta los caches originales.
            if hoja=='GENERAL' and fila==129:
                meses = [m.quantize(Decimal('.01'), rounding=ROUND_HALF_UP) for m in meses]
            cotejar(f'{hoja}!{columnas[-1]}{fila} · anual vs doce meses',
                    valor(hoja,columnas[-1],fila), sum(meses))
    return controles


def validar_contenido(contenido):
    try:
        if len(json.dumps(contenido, allow_nan=False, ensure_ascii=False).encode()) > MAX_JSON:
            raise ValidationError('La referencia agregada supera el límite JSON.')
        if type(contenido) is not dict or set(contenido) != {'hojas'} or type(contenido['hojas']) is not dict or set(contenido['hojas']) != set(CELDAS):
            raise ValidationError('Estructura de referencia inválida.')
        for hoja, celdas in CELDAS.items():
            valores = contenido['hojas'][hoja]
            if type(valores) is not dict or set(valores) != celdas:
                raise ValidationError(f'{hoja}: faltan métricas o hay celdas fuera del contrato.')
            for celda, valor in valores.items():
                if type(valor) is not str:
                    raise ValidationError(f'{hoja}!{celda}: se requiere cadena Decimal.')
                _dinero(valor, f'{hoja}!{celda}')
        return controles_contenido(contenido)
    except (ValueError, TypeError, KeyError, RecursionError) as exc:
        raise ValidationError('Documento agregado inválido.') from exc


def leer_referencia(datos, *, ejercicio):
    if type(ejercicio) is not int or ejercicio != 2027:
        raise ValidationError('Sólo está acreditado el diseño del Consolidado 2027; no se sustituyó otro ejercicio.')
    if not isinstance(datos, bytes) or not 1 <= len(datos) <= MAX_ARCHIVO:
        raise ValidationError('Selecciona un archivo XLSX de hasta 8 MB.')
    try:
        with ZipFile(BytesIO(datos)) as archivo:
            entradas = archivo.infolist()
            nombres = [i.filename for i in entradas]
            if len(entradas)>MAX_ENTRADAS or sum(i.file_size for i in entradas)>MAX_DESCOMPRIMIDO:
                raise ValidationError('El contenido ZIP supera los límites permitidos.')
            if any(i.compress_type not in (ZIP_STORED,ZIP_DEFLATED) for i in entradas):
                raise ValidationError('El XLSX contiene un método de compresión no admitido.')
            if len(nombres)!=len(set(nombres)) or any(i.flag_bits & 1 for i in entradas):
                raise ValidationError('El archivo está cifrado o contiene entradas duplicadas.')
            if '[Content_Types].xml' not in nombres or 'xl/workbook.xml' not in nombres:
                raise ValidationError('El archivo no es un XLSX acreditado.')
            tipos = archivo.read('[Content_Types].xml').lower()
            if any('vbaproject' in n.lower() for n in nombres) or b'macroenabled' in tipos or b'vbaproject' in tipos:
                raise ValidationError('No se admiten macros ni VBA.')
            for entrada in entradas:
                if entrada.filename.lower().endswith(('.xml','.rels')):
                    with archivo.open(entrada) as xml:
                        cola = b''
                        while bloque := xml.read(65536):
                            texto = (cola+bloque).lower()
                            if b'<!doctype' in texto or b'<!entity' in texto:
                                raise ValidationError('No se admiten declaraciones DTD ni entidades XML.')
                            cola = texto[-16:]
        wb = load_workbook(BytesIO(datos), read_only=True, data_only=True, keep_links=False)
        try:
            hojas = {}
            for nombre, celdas in CELDAS.items():
                if nombre not in wb.sheetnames:
                    raise ValidationError(f'Falta la hoja {nombre}.')
                ws = wb[nombre]
                seleccion = celdas | set(ETIQUETAS[nombre])
                valores = {}
                max_fila = max(int(re.search(r'\d+$',c).group()) for c in seleccion)
                for fila in ws.iter_rows(min_row=1, max_row=max_fila, max_col=41 if nombre=='GENERAL' else 14):
                    for celda in fila:
                        if getattr(celda, 'coordinate', None) in seleccion:
                            valores[celda.coordinate] = celda
                for celda, etiqueta in ETIQUETAS[nombre].items():
                    if celda not in valores or valores[celda].value not in (
                            etiqueta, ROTULOS_COMPATIBLES.get((nombre, celda), etiqueta)):
                        raise ValidationError(f'{nombre}!{celda}: encabezado, mes o centro distinto al diseño 2027.')
                hojas[nombre] = {}
                for celda in celdas:
                    cache = valores.get(celda)
                    if cache is None or cache.data_type != 'n' or type(cache.value) not in (int,float,Decimal):
                        raise ValidationError(f'{nombre}!{celda}: falta un importe guardado válido; no se recalcula el libro.')
                    hojas[nombre][celda] = format(_dinero(cache.value, f'{nombre}!{celda}'), 'f')
        finally:
            wb.close()
    except ValidationError:
        raise
    except (BadZipFile, InvalidFileException, ParseError, XMLSyntaxError, zlib.error, KeyError, ValueError, TypeError, OSError, EOFError) as exc:
        raise ValidationError('No se pudo leer el XLSX; revisa formato, cifrado y valores guardados.') from exc
    contenido = {'hojas': hojas}
    validar_contenido(contenido)
    return dict(contrato=CONTRATO, propietario=PROPIETARIO, sha256=sha256(datos).hexdigest(), contenido=contenido)


def presentar_referencia(contenido):
    controles = validar_contenido(contenido)
    meses = []
    for indice, (gcol,col) in enumerate(zip(COL_GENERAL,COL_MES)):
        filas = []
        for fila, nombre in [(5,'Ingresos'),(8,'Consumo y merma presupuestados'),(13,'Egresos base'),
                (129,GENERAL[129]),(156,'Principal de créditos · caja'),(157,GENERAL[157])]:
            filas.append(dict(nombre=nombre, monto=Decimal(contenido['hojas']['GENERAL'][gcol+str(fila)]), celda='GENERAL!'+gcol+str(fila)))
        centros = []
        for i, centro in enumerate(CENTROS):
            h = 40+18*i
            centros.append(dict(nombre=centro, sucursal_id=None, estado='Equivalencia ERP pendiente',
                filas=[dict(nombre=nombre, monto=Decimal(contenido['hojas']['RESULTADOS SUCURSALES'][col+str(h+d)]),
                            celda='RESULTADOS SUCURSALES!'+col+str(h+d)) for d,nombre in RESULTADO.items()]))
        puente = [dict(nombre=nombre, monto=Decimal(contenido['hojas']['GENERAL'][gcol+str(fila)]),
                       celda='GENERAL!'+gcol+str(fila)) for fila,nombre in PUENTE.items() if fila not in [131,132]]
        fondos = []
        for origen,offset,residual,nombre in [(8,6,24,'Merma'),(12,7,25,'Producción central'),
                                             (13,8,26,'Logística'),(14,9,27,'Otros centrales')]:
            fondos.append(dict(nombre=nombre,
                origen=Decimal(contenido['hojas']['REPARTO CENTRAL'][col+str(origen)]),
                asignado=sum(Decimal(contenido['hojas']['RESULTADOS SUCURSALES'][col+str(40+18*i+offset)]) for i in range(11)),
                residual=Decimal(contenido['hojas']['REPARTO CENTRAL'][col+str(residual)]),
                celda='REPARTO CENTRAL!'+col+str(origen), celda_residual='REPARTO CENTRAL!'+col+str(residual)))
        meses.append(dict(numero=indice+1 if indice<12 else None,
            nombre=MESES[indice] if indice<12 else 'Anual de origen', filas=filas, centros=centros, puente=puente, fondos=fondos))
    return dict(meses=meses[:12], anual=meses[12], controles=controles,
                max_diferencia=max(abs(Decimal(c['diferencia'])) for c in controles))


def guardar_referencia(autor, *, ejercicio, version, documento):
    from .models import ReferenciaPresupuestoRentabilidad
    if type(documento) is not dict or set(documento) != {'contrato','propietario','sha256','contenido'}:
        raise ValidationError('Documento de referencia inválido.')
    candidato = ReferenciaPresupuestoRentabilidad(autor=autor, ejercicio=ejercicio, version=version, **documento)
    candidato.full_clean(validate_unique=False, validate_constraints=False)
    referencia, _ = ReferenciaPresupuestoRentabilidad.objects.get_or_create(
        ejercicio=ejercicio, version=version, sha256=documento['sha256'],
        defaults={k:v for k,v in {**documento, 'autor':autor}.items() if k!='sha256'})
    if any(getattr(referencia, campo) != documento[campo] for campo in ['contrato','propietario','contenido']):
        raise ValidationError('La misma identidad de archivo ya tiene otro contenido. No se sustituyó la referencia.')
    return referencia
