"""Historial append-only: snapshot acotado, reproducción aislada y seguimiento explícito."""
from datetime import date
from decimal import Decimal, InvalidOperation
import hashlib
import json
import re

from django.core import signing
from django.core.exceptions import ValidationError
from django.core.serializers.json import DjangoJSONEncoder
from django.db import IntegrityError, transaction
from django.utils import timezone

from .models import EscenarioRentabilidad, DecisionEscenarioRentabilidad
from .services_escenarios import CONTRATO, BLOQUEO, leer_base, simular
from .views_rentabilidad import _require_manage_rentabilidad


class ConflictoIntento(ValidationError):
    pass


def documento(value):
    return json.loads(json.dumps(value, cls=DjangoJSONEncoder, sort_keys=True, separators=(',', ':')))


def digest(value):
    return hashlib.sha256(json.dumps(documento(value), sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def _campos(value, campos):
    if not isinstance(value, dict) or set(value) != set(campos.split()):
        raise ValidationError('Documento de historial con campos desconocidos o incompletos.')


def _texto(value, limite=200):
    if not isinstance(value, str) or len(value) > limite or any(ord(c) < 32 for c in value if c not in '\n\r\t'):
        raise ValidationError('Texto inválido o demasiado largo en el historial.')


def _entero(value, nullable=False):
    if nullable and value is None:
        return
    if type(value) is not int or value <= 0 or value > 9223372036854775807:
        raise ValidationError('Identificador inválido en el historial.')


def _fecha(value):
    try:
        if not isinstance(value, str) or date.fromisoformat(value).isoformat() != value:
            raise ValueError
        return date.fromisoformat(value)
    except (ValueError, TypeError):
        raise ValidationError('Fecha de historial inválida.')


def _decimal(value):
    try:
        if not isinstance(value, str) or len(value) > 64:
            raise ValueError
        n = Decimal(value)
        if not n.is_finite() or abs(n) > Decimal('1e24') or n.as_tuple().exponent < -32:
            raise ValueError
        return n
    except (InvalidOperation, ValueError):
        raise ValidationError('El importe debe ser un decimal finito en texto y dentro de límites.')


def _hash(value):
    if not isinstance(value, str) or not re.fullmatch('[0-9a-f]{64}', value):
        raise ValidationError('Huella de historial inválida.')


FILA = 'clave sucursal_id sucursal producto_id producto sku receta_id cantidad venta_neta simulable origen origen_ids origen_filas corte'
ORIGEN = 'id sale_date sucursal_historica_id receta_id product_id gross_amount tax_amount discount_amount quantity'


def snapshot(base, claves):
    filas = []
    for f in base['filas']:
        if f['clave'] in claves:
            fila = {k: f[k] for k in FILA.split()}
            # Sólo campos financieros e identificadores; excluye metadata, URLs y texto de personal.
            fila['origen_filas'] = [{**{k: o[k] for k in ORIGEN.split()},
                'source_hash': digest(o), 'source_kind': o.get('source_kind', '')} for o in f['origen_filas']]
            filas.append(fila)
    return documento(dict(contrato=CONTRATO, fingerprint=base['fingerprint'],
        periodo=base['periodo'], hasta=base['hasta'], version=base['version'], sucursal_id=base['sucursal_id'],
        filas=filas, bloqueo=BLOQUEO, alcance='Sólo presentaciones seleccionadas; cobertura original incompleta o sin acreditar.',
        cobertura=[{k: c[k] for k in ('area','sucursal_id','lineas','reales')} for c in base['cobertura']],
        referencias=dict(lineas=[l['id'] for l in base['lineas']],
            contribuciones=[c['id'] for c in base['contribuciones']], costos_operativos=base['costos_operativos'])))


def validar_base(base):
    _campos(base, 'contrato fingerprint periodo hasta version sucursal_id filas bloqueo alcance cobertura referencias')
    if len(json.dumps(base).encode()) > 2_000_000:
        raise ValidationError('La selección excede 2 MB; guarda menos presentaciones.')
    if base['contrato'] != CONTRATO or base['bloqueo'] != BLOQUEO:
        raise ValidationError('Versión de cálculo o límites de evidencia inválidos.')
    _hash(base['fingerprint'])
    inicio, fin = _fecha(base['periodo']), _fecha(base['hasta'])
    if inicio.day != 1 or inicio.year < 2000 or inicio.year > 2100 or fin < inicio or (fin.year, fin.month) != (inicio.year, inicio.month):
        raise ValidationError('Periodo de historial inválido.')
    if base['version'] not in ('ORIGINAL', 'REVISADO'):
        raise ValidationError('Versión presupuestaria inválida.')
    _entero(base['sucursal_id'], nullable=True)
    _texto(base['alcance'], 200)
    if not isinstance(base['filas'], list) or not 1 <= len(base['filas']) <= 500:
        raise ValidationError('Selecciona de 1 a 500 presentaciones.')
    claves = set()
    for f in base['filas']:
        _campos(f, FILA)
        if not isinstance(f['clave'], str) or not re.fullmatch('[0-9a-f]{24}', f['clave']) or f['clave'] in claves:
            raise ValidationError('Clave repetida o inválida.')
        claves.add(f['clave'])
        for k in ('sucursal_id','producto_id','receta_id'):
            _entero(f[k], nullable=k in ('receta_id','producto_id','product_id'))
        for k in ('sucursal','producto','sku','origen'):
            _texto(f[k], 255 if k == 'producto' else 250)
        if f['simulable'] is not True or _decimal(f['cantidad']) <= 0 or _decimal(f['venta_neta']) < 0:
            raise ValidationError('La fila carece de cantidad y venta comparables.')
        if not inicio <= _fecha(f['corte']) <= fin:
            raise ValidationError('Corte fuera del periodo.')
        if not isinstance(f['origen_ids'], list) or not isinstance(f['origen_filas'], list) or len(f['origen_ids']) > 10000 or len(f['origen_filas']) > 10000:
            raise ValidationError('Demasiadas referencias de origen.')
        for ident in f['origen_ids']:
            _entero(ident)
        for o in f['origen_filas']:
            _campos(o, ORIGEN + ' source_hash source_kind')
            _hash(o['source_hash'])
            _texto(o['source_kind'], 64)
            for k in ('id','sucursal_historica_id','receta_id','product_id'):
                _entero(o[k], nullable=k in ('receta_id','producto_id','product_id'))
            if not inicio <= _fecha(o['sale_date']) <= fin:
                raise ValidationError('Origen fuera del periodo.')
            for k in ('gross_amount','tax_amount','discount_amount','quantity'):
                _decimal(o[k])
    if not isinstance(base['cobertura'], list) or len(base['cobertura']) > 2000:
        raise ValidationError('Cobertura inválida.')
    for c in base['cobertura']:
        _campos(c, 'area sucursal_id lineas reales')
        _texto(c['area'], 64)
        _entero(c['sucursal_id'], nullable=True)
        if any(type(c[k]) is not int or not 0 <= c[k] <= 100000 for k in ('lineas','reales')) or c['reales'] > c['lineas']:
            raise ValidationError('Cobertura fuera de límites.')
    _campos(base['referencias'], 'lineas contribuciones costos_operativos')
    for k in ('lineas','contribuciones'):
        ids = base['referencias'][k]
        if not isinstance(ids, list) or len(ids) > 10000:
            raise ValidationError('Referencias fuera de límites.')
        for ident in ids:
            _entero(ident)
    count = base['referencias']['costos_operativos']
    if type(count) is not int or not 0 <= count <= 100000:
        raise ValidationError('Conteo inválido.')


def reproducir(escenario):
    """Contrato v1: sólo convierte los números necesarios; nunca consulta fuentes vivas."""
    from .services_planeacion_integral import CONTRATO as INTEGRAL, reproducir_planeacion
    if escenario.contrato == INTEGRAL:
        return reproducir_planeacion(escenario)
    validar_base(escenario.base)
    h = escenario.hipotesis
    _campos(h, 'filas precio_pct volumen_pct')
    if not isinstance(h['filas'], list) or not 1 <= len(h['filas']) <= 500 or any(not isinstance(k, str) for k in h['filas']):
        raise ValidationError('Hipótesis de selección inválida.')
    base = {**escenario.base, 'filas': [{**f, 'cantidad': _decimal(f['cantidad']),
            'venta_neta': _decimal(f['venta_neta'])} for f in escenario.base['filas']]}
    try:
        return simular(base, h['filas'], _decimal(h['precio_pct']), _decimal(h['volumen_pct']))
    except (ValueError, TypeError, KeyError) as exc:
        raise ValidationError('Hipótesis incompatible con la base.') from exc


def validar_escenario(e):
    _hash(e.digest_intento)
    _hash(e.huella_base)
    _campos(e.filtros, 'periodo sucursal_id version')
    from .services_planeacion_integral import CONTRATO as INTEGRAL
    if e.contrato == INTEGRAL:
        if e.anterior_id:
            anterior = EscenarioRentabilidad.objects.filter(pk=e.anterior_id, contrato=INTEGRAL).first()
            if not anterior or anterior.filtros != e.filtros:
                raise ValidationError('La revisión anterior debe conservar contrato, periodo y alcance.')
        if documento(reproducir(e)) != e.resultado:
            raise ValidationError('El resultado no reproduce el corte e hipótesis guardadas.')
        return
    if e.contrato != CONTRATO or e.huella_base != e.base.get('fingerprint'):
        raise ValidationError('Contrato o huella no corresponde a la base.')
    if any(e.filtros[k] != e.base.get(k) for k in e.filtros) or e.ejercicio != _fecha(e.filtros['periodo']).year:
        raise ValidationError('Los filtros no corresponden a la base.')
    if e.anterior_id:
        _entero(e.anterior_id)
        anterior = EscenarioRentabilidad.objects.filter(pk=e.anterior_id).values('filtros').first()
        if not anterior or anterior['filtros'] != e.filtros:
            raise ValidationError('La revisión debe conservar el periodo y alcance de un escenario anterior existente.')
    if documento(reproducir(e)) != e.resultado:
        raise ValidationError('El resultado no reproduce la base e hipótesis guardadas.')


def validar_acto(a):
    _hash(a.digest_intento)
    if a.tipo not in ('REVISION','DECISION') or not a.nota or not a.nota.strip():
        raise ValidationError('Registra tipo y dictamen del acto.')
    _texto(a.nota, 2000)
    hoy = timezone.localdate()
    for valor in (a.vigente_hasta, a.proxima_revision):
        if valor and (valor < hoy or valor.year > 2100):
            raise ValidationError('La vigencia y próxima revisión no pueden ser anteriores al registro ni posteriores a 2100.')
    if a.vigente_hasta and a.proxima_revision and a.proxima_revision > a.vigente_hasta:
        raise ValidationError('La próxima revisión debe ser dentro de la vigencia declarada.')


def _recibo(model, autor, intento, huella):
    previo = model.objects.filter(autor=autor, intento=intento).first()
    if previo and previo.digest_intento != huella:
        raise ConflictoIntento('El intento ya fue usado con otros datos. Inicia una nueva revisión.')
    return previo


def _crear(model, autor, intento, huella, **campos):
    try:
        with transaction.atomic():
            return model.objects.create(autor=autor, intento=intento, digest_intento=huella, **campos)
    except IntegrityError:
        previo = _recibo(model, autor, intento, huella)
        if previo:
            return previo
        raise


def guardar_escenario(autor, entrada):
    _require_manage_rentabilidad(autor)
    huella = digest(entrada)
    previo = _recibo(EscenarioRentabilidad, autor, entrada['intento'], huella)
    if previo:
        return previo
    try:
        firmada = signing.loads(entrada['huella'], salt='rentabilidad-escenario', max_age=3600)
    except signing.BadSignature as exc:
        raise ValidationError('La referencia de base venció o no es válida. Consulta de nuevo.') from exc
    base = leer_base(entrada['periodo'], sucursal_id=entrada['sucursal_id'], version=entrada['version'])
    if firmada != base['fingerprint']:
        raise ValidationError('La base cambió. Consulta y simula de nuevo antes de guardar.')
    try:
        resultado = simular(base, entrada['filas'], entrada['precio_pct'], entrada['volumen_pct'])
    except ValueError as exc:
        raise ValidationError(str(exc)) from exc
    return _crear(EscenarioRentabilidad, autor, entrada['intento'], huella,
        nombre=entrada['nombre'], ejercicio=entrada['periodo'].year, contrato=CONTRATO,
        anterior_id=entrada['anterior_id'], huella_base=base['fingerprint'],
        filtros=documento({k: base[k] for k in ('periodo','sucursal_id','version')}),
        base=snapshot(base, entrada['filas']), hipotesis=documento({k: entrada[k] for k in ('filas','precio_pct','volumen_pct')}),
        resultado=documento(resultado))


def registrar_acto(autor, escenario, entrada):
    _require_manage_rentabilidad(autor)
    huella = digest({**entrada, 'escenario_id':escenario.pk})
    previo = _recibo(DecisionEscenarioRentabilidad, autor, entrada['intento'], huella)
    if previo:
        return previo
    return _crear(DecisionEscenarioRentabilidad, autor, entrada['intento'], huella,
        escenario=escenario, **{k: entrada[k] for k in ('tipo','nota','vigente_hasta','proxima_revision')})


def seguimiento(escenario):
    """Compara sólo mismo periodo/alcance y presentaciones con cantidad homogénea."""
    from .services_planeacion_integral import CONTRATO as INTEGRAL, revision_guardada
    if escenario.contrato == INTEGRAL:
        from .services_cierre_nativo import _capturar
        revision = revision_guardada(escenario)
        manifiesto, actual = _capturar(revision.periodo, revision.referencia_presupuesto)
        simulado = reproducir(escenario)
        operativo = actual['resultado_operativo_real']
        return dict(integral=True, real=actual, simulado=simulado,
            diferencia_operativa=None if operativo is None else Decimal(operativo)-simulado['resultado_operativo'],
            huella_actual=digest([manifiesto, actual]),
            bloqueo='Comparación del mismo mes y empresa; una desviación favorable no acredita ahorro ejecutado. '
                    'Los importes pendientes conservan el carácter parcial del resultado.')
    f = escenario.filtros
    actual = leer_base(_fecha(f['periodo']), sucursal_id=f['sucursal_id'], version=f['version'])
    guardado = reproducir(escenario)
    actuales = {r['clave']: r for r in actual['filas']}
    seleccion = {r['clave']: r for r in escenario.base['filas']}
    comparables, no_comparables = [], []
    identificadores = ('clave', 'sucursal_id', 'sucursal', 'producto_id', 'producto', 'sku', 'receta_id')
    for r in guardado['detalle']:
        identidad = {k: seleccion[r['clave']][k] for k in identificadores}
        vivo = actuales.get(r['clave'])
        if not vivo or not vivo['simulable'] or r['cantidad1'] <= 0:
            no_comparables.append(dict(**identidad, motivo='Sin presentación/cantidad comparable en ambas bases.'))
            continue
        q0, v0 = r['cantidad1'], r['venta1']
        q1, v1 = vivo['cantidad'], vivo['venta_neta']
        efecto_precio = (v1 / q1 - v0 / q0) * q0
        delta = v1-v0
        centavo = Decimal('0.01')
        presentacion = {k: v.quantize(centavo) for k,v in
            dict(venta_escenario=v0, venta_real=v1, efecto_precio=efecto_precio).items()}
        presentacion['delta_venta'] = presentacion['venta_real']-presentacion['venta_escenario']
        presentacion['efecto_volumen'] = presentacion['delta_venta']-presentacion['efecto_precio']
        comparables.append(dict(**identidad, presentacion=presentacion,
            venta_escenario=v0, venta_real=v1, delta_venta=delta,
            efecto_precio=efecto_precio, efecto_volumen=delta-efecto_precio))
    nuevas = [{k: r[k] for k in identificadores} for r in actual['filas'] if r['clave'] not in seleccion]
    return dict(comparables=comparables, no_comparables=no_comparables, fuera_seleccion=nuevas,
        delta_venta=sum((r['delta_venta'] for r in comparables), Decimal('0')) if comparables else None,
        huella_actual=actual['fingerprint'], bloqueo='Comparación parcial sólo de presentaciones comparables. Mezcla, costos, contribución y utilidad pendientes; ausencias y presentaciones fuera de selección no se asumen cero.')
