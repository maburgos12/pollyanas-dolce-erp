"""Sensibilidad presupuestaria integral; hipótesis explícitas, nunca precios operativos."""
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP

from .services_conciliacion_fuentes import leer_conciliacion

CONTRATO = 'planeacion-integral-v1'


def _numero(value, nombre, minimo, maximo):
    if isinstance(value, bool) or not isinstance(value,(str,int,Decimal)) or len(str(value))>40:
        raise ValueError(nombre+': indica un número finito.')
    try: n = Decimal(str(value))
    except InvalidOperation: raise ValueError(nombre+': número inválido.') from None
    if not n.is_finite() or not minimo <= n <= maximo:
        raise ValueError(nombre+': fuera de límites.')
    return n


def simular_presupuesto(periodo, version, *, precio_pct='0', volumen_pct='0', variable_base=None, medidas=None, meta_resultado=None, revision=None):
    if revision is not None:
        if revision.periodo != periodo or revision.version_presupuesto != version:
            raise ValueError('El corte pertenece a otro mes o versión.')
        data = revision.contenido
    else:
        data = leer_conciliacion(periodo,version)
    nativas = [l for l in data['lineas'] if l['area']=='presupuesto-integral']
    if not nativas:
        raise ValueError('Primero integra el presupuesto nativo revisado; no se sustituyó por otro año ni por ventas históricas.')
    fondos = {f['clave']: Decimal(str(f['origen'])) if f['origen'] is not None else None for f in data['fondos']}
    claves = ('ingresos','costos','operacion','intereses','isr','capital','capex_equipo')
    if any(fondos.get(k) is None for k in claves):
        raise ValueError('Faltan componentes del presupuesto integral, incluidos los ceros confirmados.')
    precio = _numero(precio_pct,'Precio',Decimal('-100'),Decimal('1000'))/100
    volumen = _numero(volumen_pct,'Volumen',Decimal('-100'),Decimal('1000'))/100
    ingreso = fondos['ingresos']
    costo = fondos['costos']+fondos['operacion']
    if volumen and variable_base is None:
        raise ValueError('Para cambiar volumen declara el costo variable como hipótesis o acredita su clasificación.')
    variable = Decimal('0') if variable_base is None else _numero(variable_base,'Costo variable hipotético',Decimal('0'),costo)
    if not isinstance(medidas or [],list) or len(medidas or [])>50:
        raise ValueError('Selecciona hasta50 medidas identificadas.')
    por_id = {l['id']:l for l in data['lineas'] if l['clave']=='operacion'}
    vistos, reduccion, transicion = set(), Decimal('0'), Decimal('0')
    for m in medidas or []:
        if not isinstance(m,dict) or set(m) != {'linea_id','reduccion','transicion'} or type(m['linea_id']) is not int:
            raise ValueError('Cada medida requiere partida, reducción y costo de transición.')
        pk = m['linea_id']
        if pk in vistos or pk not in por_id:
            raise ValueError('Partida repetida o fuera de los gastos del mes y versión.')
        vistos.add(pk)
        reduccion += _numero(m['reduccion'],'Reducción',Decimal('0'),Decimal(str(por_id[pk]['presupuesto'])))
        transicion += _numero(m['transicion'],'Transición',Decimal('0'),Decimal('999999999999.99'))
    efecto_precio = ingreso*precio
    efecto_volumen = ingreso*(1+precio)*volumen
    venta_nueva = ingreso+efecto_precio+efecto_volumen
    costo_nuevo = costo+variable*volumen-reduccion+transicion
    if costo+variable*volumen-reduccion < 0:
        raise ValueError('Las reducciones y el cambio de volumen exceden el costo disponible; revisa su solapamiento.')
    operativo = venta_nueva-costo_nuevo
    despues_isr = operativo-fondos['intereses']-fondos['isr']
    caja = despues_isr-fondos['capex_equipo']-fondos['capital']
    meta = None if meta_resultado in (None,'') else _numero(meta_resultado,'Meta de resultado',Decimal('-999999999999.99'),Decimal('999999999999.99'))
    precio_meta = None
    if meta is not None and ingreso>0 and not volumen:
        precio_meta = ((meta+costo_nuevo+fondos['intereses']+fondos['isr'])/ingreso-1)*100
    q = lambda v: v.quantize(Decimal('0.01'),rounding=ROUND_HALF_UP) if v is not None else None
    return dict(periodo=periodo,version=version,ingreso_base=q(ingreso),ingreso_simulado=q(venta_nueva),
        efecto_precio=q(efecto_precio),efecto_volumen=q(efecto_volumen),costo_base=q(costo),costo_simulado=q(costo_nuevo),
        reduccion_presupuestaria=q(reduccion),costo_transicion=q(transicion),resultado_operativo=q(operativo),
        intereses=q(fondos['intereses']),provision_isr=q(fondos['isr']),resultado_despues_isr=q(despues_isr),
        inversion=q(fondos['capex_equipo']),principal=q(fondos['capital']),flujo_presupuestado=q(caja),
        precio_meta_pct=q(precio_meta),ahorro_realizado=None,
        limite='Hipótesis sin elasticidad ni aprobación de mercado. ISR es la provisión presupuestada, no impuesto recalculado. El saldo analítico no acredita flujo bancario. Reducción de presupuesto no acredita ahorro realizado; no modifica recetas, personal ni precios Point.')


def revision_guardada(escenario):
    from django.core.exceptions import ValidationError
    from .models import RevisionCierreRentabilidad
    from .services_historial import _campos, _entero, _hash
    from .services_cierre_nativo import validar_revision
    _campos(escenario.base, 'revision_id revision_digest')
    _entero(escenario.base['revision_id'])
    _hash(escenario.base['revision_digest'])
    revision = RevisionCierreRentabilidad.objects.select_related('referencia_presupuesto').filter(
        pk=escenario.base['revision_id'], digest=escenario.base['revision_digest']).first()
    if revision is None:
        raise ValidationError('La revisión conservada de esta alternativa no está disponible.')
    validar_revision(revision)
    esperado = {'periodo': revision.periodo.isoformat(), 'version': revision.version_presupuesto, 'sucursal_id': None}
    if (escenario.contrato != CONTRATO or escenario.huella_base != revision.digest
            or escenario.filtros != esperado or escenario.ejercicio != revision.periodo.year):
        raise ValidationError('La alternativa no corresponde al periodo, alcance o huella del cierre.')
    return revision


def reproducir_planeacion(escenario):
    from django.core.exceptions import ValidationError
    from .services_historial import _campos
    revision = revision_guardada(escenario)
    _campos(escenario.hipotesis, 'precio_pct volumen_pct variable_base medidas meta_resultado')
    try:
        return simular_presupuesto(revision.periodo, revision.version_presupuesto,
                                   revision=revision, **escenario.hipotesis)
    except (ValueError, TypeError, KeyError, InvalidOperation) as exc:
        raise ValidationError('Hipótesis incompatible con el corte presupuestario.') from exc


def guardar_planeacion(user, *, revision, nombre, intento, hipotesis):
    from django.core.exceptions import ValidationError
    from django.db import transaction
    from .models import EscenarioRentabilidad
    from .services_historial import documento, digest, _crear, _recibo, _texto
    from .services_cierre_nativo import vigente
    from .views_rentabilidad import _require_manage_rentabilidad
    _require_manage_rentabilidad(user)
    _texto(nombre, 120)
    if not nombre.strip():
        raise ValidationError('Escribe un nombre para conservar la alternativa.')
    huella = digest([revision.pk, revision.digest, nombre.strip(), hipotesis])
    with transaction.atomic():
        previo = _recibo(EscenarioRentabilidad, user, intento, huella)
        if previo:
            return previo
        if not vigente(revision):
            raise ValidationError('Las fuentes cambiaron; prepara otra revisión antes de guardar.')
        resultado = simular_presupuesto(revision.periodo, revision.version_presupuesto,
                                       revision=revision, **hipotesis)
        escenario = _crear(EscenarioRentabilidad, user, intento, huella, nombre=nombre.strip(),
            ejercicio=revision.periodo.year, contrato=CONTRATO, huella_base=revision.digest,
            filtros={'periodo': revision.periodo.isoformat(), 'version': revision.version_presupuesto, 'sucursal_id': None},
            base={'revision_id': revision.pk, 'revision_digest': revision.digest},
            hipotesis=documento(hipotesis), resultado=documento(resultado))
        if not vigente(revision):
            raise ValidationError('Las fuentes cambiaron durante el guardado; no se conservó la alternativa.')
        return escenario
