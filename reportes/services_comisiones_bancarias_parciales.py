"""Subtotales bancarios: control fiscal entero, clasificación pendiente explícita.

No atribuye una afiliación nueva ni convierte depósitos netos en gasto.
La partición estricta sigue acreditando cada movimiento asignado.
"""
from decimal import Decimal
import re
import unicodedata

from .services_referencias_bancarias import limpiar_pie_referencia

# Encabezados textuales verificados (chequera/contratación), prefijo exacto
# traducido a la etiqueta ya reconocida por el clasificador estricto. Sólo
# aplica aquí; el clasificador estricto no cambia su semántica.
# El `(?![A-Z])` marca el final exacto del prefijo: `FISICO` no absorbe
# `FISICOLOGIA` ni `(VENTANILLA)` absorbe `(VENTANILLA)OTRA`. Un dígito, espacio
# o fin de cadena sí cierra el prefijo (casos reales chequera/contratación).
_ALIAS_PREFIJOS_CONCEPTO = (
    (re.compile(r'^COMISION POR EMISION DE CHEQUERA - LIBRAMIENTO DE CHEQUE[:;] ?\(VENTANILLA\)(?![A-Z])'),
     'COMISION EMI.CHEQ - LIB.CHEQUE'),
    (re.compile(r'^COMISION CONTRATACION - AFILIACION DE COMERCIO[:;] ?FISICO(?![A-Z])'),
     'COMISION ALTA DE AFILIACION'),
    # Nombre bancario exacto de la afiliación de adquirente (concepto5 COMISION_TPV,
    # regla3 "Comisiones bancarias y de terminal"). Anclado a fin (`$`): es el cuerpo
    # completo, no un prefijo; no absorbe "(ADQUIRENTE) NETO" ni depósitos netos.
    (re.compile(r'^COMISION POR DEPOSITO NEGOCIOS AFILIADOS \(ADQUIRENTE\)$'),
     'COMISION APLICACION DE TASAS DE DESCUENTO'),
)


def normalizar_alias_concepto(texto):
    """Traduce sólo el prefijo exacto; preserva el resto de la descripción y
    no absorbe conceptos TPV desconocidos."""
    prefijo_iva, cuerpo = ('IVA ', texto[4:]) if texto.startswith('IVA ') else ('', texto)
    for patron, etiqueta in _ALIAS_PREFIJOS_CONCEPTO:
        coincidencia = patron.match(cuerpo)
        if coincidencia:
            return prefijo_iva + etiqueta + cuerpo[coincidencia.end():]
    return texto


def normalizar_referencia(descripcion, referencia):
    texto = ''.join(c for c in unicodedata.normalize('NFKD', descripcion.upper())
                    if not unicodedata.combining(c))
    texto = re.sub(r'\s+', ' ', texto).strip()
    # Quitar el pie bancario antes de comparar con BENE: un pie válido no debe
    # ocultar una contradicción real entre la referencia y el BENE declarado.
    referencia = limpiar_pie_referencia(referencia)
    bene = re.match(r'^BENE ([0-9]{7})\s+', texto)
    conflicto = False
    if bene:
        valido = re.fullmatch(r'[0-9]{7}(?:[0-9]{3})?', referencia)
        # Si al limpiar el pie quedó una cola `|` desconocida pero con un prefijo
        # bancario de 7/10 dígitos, el BENE no la pisa: se conserva la referencia
        # y se marca conflicto si su identidad difiere del BENE.
        prefijo = re.match(r'^([0-9]{7})(?:[0-9]{3})?(?![0-9])', referencia)
        if valido:
            conflicto = referencia[:7] != bene.group(1)
        elif prefijo:
            conflicto = prefijo.group(1) != bene.group(1)
        else:
            # Referencia ausente o basura sin prefijo bancario: política BENE.
            referencia = bene.group(1)
        texto = texto[bene.end():]
    if texto.startswith('DEPOSITOS MISCELANEOS.') and 'BONIFICACION' in texto:
        texto = texto.split('BONIFICACION', 1)[1].strip()
    return texto, referencia, conflicto


def _particionar_universo_bancario(movimientos, *, afiliaciones_sucursales, afiliaciones_ecommerce):
    """Núcleo compartido: normaliza, valida y parte el universo bancario en
    grupos identificados y pendientes, sin cotejar aún contra el control fiscal.

    Devuelve además ``control_bancario`` (la suma firmada real de lo asignado
    más lo no identificado, excluyendo depósitos netos): es el total del banco
    tal como se importó, base de la conciliación fiscal del corte. No absorbe lo
    desconocido en CENTRAL ni lo convierte en cero acreditado."""
    from .services_comisiones_bancarias import particionar_comisiones_bancarias
    from .services_fuentes_nativas import CoberturaIncompletaFuente

    def error(texto):
        raise CoberturaIncompletaFuente(texto)

    filas = [f for f in movimientos if f.get('raw_tipo') != 'cfdi_bajio_estado_cuenta']
    if not filas:
        error('No hay movimientos bancarios independientes del CFDI; ausencia no es cero.')
    if len({f['id'] for f in filas}) != len(filas):
        error('Un movimiento aparece más de una vez.')
    huellas = {f.get('archivo_hash') for f in filas}
    if len(huellas) != 1 or any(not isinstance(h, str) or re.fullmatch(r'[a-f0-9]{64}', h) is None for h in huellas):
        error('El mes requiere un único origen bancario acreditado, sin representaciones superpuestas.')
    resultado = {g: {'base': Decimal(0), 'iva': Decimal(0)} for g in ('CENTRAL', 'SUCURSALES')}
    sin_asignar = {'base': Decimal(0), 'iva': Decimal(0)}
    pendientes, depositos, bases_verificadas = [], [], []
    bases_identificadas = {g: 0 for g in resultado}
    causas_clasificacion = {
        'Afiliación desconocida; no se repartió por ventas o presupuesto.',
        'La comisión TPV carece de afiliación bancaria inequívoca.',
        'Comisión bancaria pendiente de clasificación; no se absorbió en central.',
    }
    for fila in filas:
        if (fila.get('moneda') != 'MXN' or fila.get('tipo') not in {'cargo', 'abono'}
                or not isinstance(fila.get('monto'), Decimal) or not fila['monto'].is_finite()
                or fila['monto'] <= 0 or not isinstance(fila.get('descripcion'), str)):
            error('Moneda, signo o importe bancario sin acreditar.')
        texto, referencia, conflicto = normalizar_referencia(fila['descripcion'], fila.get('referencia'))
        if fila['tipo'] == 'abono' and texto.startswith('DEPOSITO NEGOCIOS AFILIADOS POR '):
            depositos.append(fila['id'])
            continue
        texto = normalizar_alias_concepto(texto)
        es_iva = texto.startswith('IVA COMISION')
        if not (texto.startswith('COMISION') or es_iva):
            error('Concepto bancario sin clasificación documentada.')
        campo = 'iva' if es_iva else 'base'
        importe = fila['monto'] * (1 if fila['tipo'] == 'cargo' else -1)
        # El banco agrega un sufijo de terminal; la identidad aprobada sigue siendo de siete dígitos.
        afiliacion = referencia[:7] if re.fullmatch(r'[0-9]{10}', referencia) else referencia
        normalizada = {**fila, 'descripcion': texto, 'referencia': afiliacion}
        try:
            if conflicto:
                raise CoberturaIncompletaFuente('Referencias bancarias contradictorias para el mismo movimiento.')
            parte = particionar_comisiones_bancarias([normalizada],
                afiliaciones_sucursales=afiliaciones_sucursales,
                afiliaciones_ecommerce=afiliaciones_ecommerce,
                control_base=importe if campo == 'base' else Decimal(0),
                control_iva=importe if campo == 'iva' else Decimal(0))
        except CoberturaIncompletaFuente as exc:
            causa = str(exc)
            if causa not in causas_clasificacion and not conflicto:
                raise
            sin_asignar[campo] += importe
            pendientes.append({'id': fila['id'], 'componente': campo, 'importe': str(importe), 'causa': causa})
        else:
            for grupo, valores in parte.items():
                for componente, valor in valores.items():
                    resultado[grupo][componente] += valor
                if valores['base']:
                    bases_identificadas[grupo] += 1
                    if campo == 'base':
                        bases_verificadas.append({'id': fila['id'], 'grupo': grupo})
    control_bancario = {campo: sum((v[campo] for v in resultado.values()), sin_asignar[campo])
                        for campo in ('base', 'iva')}
    return {'particion': resultado, 'sin_asignar': sin_asignar, 'pendientes': pendientes,
            'depositos_excluidos': depositos, 'bases_identificadas': bases_identificadas,
            'bases_verificadas': bases_verificadas, 'control_bancario': control_bancario}


def particionar_subtotales_conciliados(movimientos, *, afiliaciones_sucursales,
                                      afiliaciones_ecommerce, control_base, control_iva):
    """Wrapper estricto: concilia el universo bancario contra el control fiscal
    exacto. Conserva firma, mensajes y comportamiento previos — una diferencia de
    un centavo entre banco y CFDI sigue bloqueando el corte."""
    from .services_fuentes_nativas import CoberturaIncompletaFuente

    corte = _particionar_universo_bancario(movimientos,
        afiliaciones_sucursales=afiliaciones_sucursales,
        afiliaciones_ecommerce=afiliaciones_ecommerce)
    for campo, control in (('base', control_base), ('iva', control_iva)):
        if corte['control_bancario'][campo] != control:
            raise CoberturaIncompletaFuente(
                f'Los movimientos no concilian el control fiscal de {campo}; corte incompleto o superpuesto.')
    return {k: v for k, v in corte.items() if k != 'control_bancario'}


def particionar_universo_bancario(movimientos, *, afiliaciones_sucursales, afiliaciones_ecommerce):
    """Wrapper bancario: parte el universo validado del banco y devuelve
    ``control_bancario`` (asignado + no identificado), sin cotejarlo contra el
    control fiscal. El corte calcula aparte la diferencia banco-fiscal."""
    return _particionar_universo_bancario(movimientos,
        afiliaciones_sucursales=afiliaciones_sucursales,
        afiliaciones_ecommerce=afiliaciones_ecommerce)
