"""Subtotales bancarios: control fiscal entero, clasificación pendiente explícita.

No atribuye una afiliación nueva ni convierte depósitos netos en gasto.
La partición estricta sigue acreditando cada movimiento asignado.
"""
from decimal import Decimal
import re
import unicodedata


def normalizar_referencia(descripcion, referencia):
    texto = ''.join(c for c in unicodedata.normalize('NFKD', descripcion.upper())
                    if not unicodedata.combining(c))
    texto = re.sub(r'\s+', ' ', texto).strip()
    referencia = str(referencia or '').strip()
    bene = re.match(r'^BENE ([0-9]{7})\s+', texto)
    conflicto = False
    if bene:
        valido = re.fullmatch(r'[0-9]{7}(?:[0-9]{3})?', referencia)
        conflicto = bool(valido and referencia[:7] != bene.group(1))
        if not valido:
            referencia = bene.group(1)
        texto = texto[bene.end():]
    if texto.startswith('DEPOSITOS MISCELANEOS.') and 'BONIFICACION' in texto:
        texto = texto.split('BONIFICACION', 1)[1].strip()
    return texto, referencia, conflicto


def particionar_subtotales_conciliados(movimientos, *, afiliaciones_sucursales,
                                      afiliaciones_ecommerce, control_base, control_iva):
    """Concilia el universo; conserva fuera del gasto atribuido lo no identificado."""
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
    pendientes, depositos = [], []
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
    for campo, control in (('base', control_base), ('iva', control_iva)):
        if sum((v[campo] for v in resultado.values()), sin_asignar[campo]) != control:
            error(f'Los movimientos no concilian el control fiscal de {campo}; corte incompleto o superpuesto.')
    return {'particion': resultado, 'sin_asignar': sin_asignar, 'pendientes': pendientes,
            'depositos_excluidos': depositos, 'bases_identificadas': bases_identificadas}
