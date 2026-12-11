"""Lectores tipados de fuentes ERP, con recibos verificables por mes y versión.

Reutilizan nómina, cédulas, obligaciones, reglas y reales documentados.
La configuración vive en cada mensualidad; no depende de Excel ni de un
catálogo fijo de pendientes. Ninguna ausencia se convierte en un real cero.
"""
from __future__ import annotations

from datetime import date
from decimal import Decimal, ROUND_HALF_UP
import re

from django.db.models import Sum, Count, Q

from .models import LineaPresupuestoMensual, ReglaFuenteRubro, RubroPresupuesto
from rentabilidad.services_historial import digest

CENT = Decimal("0.01")


# ---------------------------------------------------------------------------
# Excepciones: ausencia de dato/configuración/identidad nunca es 0.
# ---------------------------------------------------------------------------

class FuenteNativaError(Exception):
    """Base: el lector no pudo acreditar un importe real para la partida."""


class SinConfiguracionFuente(FuenteNativaError):
    """No existe ninguna regla, contrato o metadata declarada para la
    partida: ausencia de configuración, distinto de tener fuente configurada
    pero sin datos del periodo."""


class CoberturaIncompletaFuente(FuenteNativaError):
    """La fuente está configurada (regla activa, identidad acreditada) pero
    el periodo consultado no tiene registro, costo, permiso o concepto
    disponible todavía."""


class IdentidadNoAcreditada(FuenteNativaError):
    """La equivalencia entre la partida y su fuente del ERP no está
    confirmada: requiere revisión humana (partición de un agregado,
    semántica de nómina pendiente, identidad de concepto dudosa, etc.). No
    se infiere por parecido de nombre ni se asigna por código."""


class TratamientoNoAditivo(FuenteNativaError):
    """La partida es RESERVA, PROVISION o NO_ADITIVO: su dato (si existe) se
    conserva en ``LineaPresupuestoMensual`` pero no se lee aquí como real
    aditivo de otro agregado — evita sumar reservas, provisiones fiscales o
    bolsas legadas ya cubiertas por otra fuente."""


class ContratoInvalido(FuenteNativaError):
    """``linea.metadata['fuente_nativa']`` no cumple el esquema cerrado del
    contrato tipado ``fuente-erp-v1`` (tipo de lector enumerado, filtros
    explícitos permitidos, evidencia y aprobación). No se interpretan
    kwargs libres, rutas SQL/ORM arbitrarias ni lectores no enumerados."""


class ContratoYReglaSimultaneos(FuenteNativaError):
    """La partida declara ``source_rule_ids`` (regla actual) y contrato
    tipado ``fuente_nativa`` a la vez: son fuentes alternativas excluyentes
    de la misma partida; aceptar ambas sumaría el mismo real dos veces."""


CONTRATO_FUENTE_ERP_V1 = "fuente-erp-v1"
LECTOR_NOMINA_CONCEPTOS = "NOMINA_CONCEPTOS"
LECTOR_IMSS_PATRONAL = "IMSS_PATRONAL"
LECTOR_RCV_PATRONAL = "RCV_PATRONAL"
LECTOR_LINEAS = "LINEAS_REALES"
LECTOR_CONTROL = "CONTROL_ERP"
LECTOR_OBLIGACIONES = "OBLIGACIONES_RUBROS"
LECTOR_GASTOS = "GASTOS_DOCUMENTADOS"
LECTOR_VENTAS = "VENTAS_POS_PARTICION"
LECTOR_NO_ADITIVO = "NO_ADITIVO"
LECTOR_RETENCIONES = "CFDI_RETENCIONES_RUBROS"
LECTOR_COMISIONES = "COMISIONES_BANCARIAS"
LECTOR_COMISIONES_DOCUMENTALES = "COMISIONES_DOCUMENTALES"
LECTOR_ACUSES_FISCALES = "ACUSES_FISCALES"
LECTOR_CAPITAL_CREDITO_DOCUMENTADO = "CAPITAL_CREDITO_DOCUMENTADO"
LECTORES_VALIDOS = {LECTOR_NOMINA_CONCEPTOS, LECTOR_IMSS_PATRONAL, LECTOR_RCV_PATRONAL, LECTOR_OBLIGACIONES, LECTOR_GASTOS, LECTOR_CONTROL, LECTOR_LINEAS, LECTOR_VENTAS, LECTOR_NO_ADITIVO, LECTOR_RETENCIONES, LECTOR_COMISIONES, LECTOR_COMISIONES_DOCUMENTALES, LECTOR_ACUSES_FISCALES, LECTOR_CAPITAL_CREDITO_DOCUMENTADO}
_FILA_POR_LECTOR_PATRONAL = {LECTOR_IMSS_PATRONAL: 21, LECTOR_RCV_PATRONAL: 22}


def _validar_filtros_nomina_conceptos(filtros: dict) -> tuple[list[str], int | None]:
    codigos = filtros.get("codigos_nomina")
    if (
        not isinstance(codigos, list)
        or not (1 <= len(codigos) <= 20)
        or any(not isinstance(c, str) or not c.strip() or len(c) > 20 for c in codigos)
        or len(codigos) != len(set(codigos))
    ):
        raise ContratoInvalido(
            "codigos_nomina debe ser una lista explícita de 1 a 20 códigos de texto distintos."
        )
    sucursal_id = filtros.get("sucursal_id")
    if sucursal_id is not None and (isinstance(sucursal_id, bool) or not isinstance(sucursal_id, int) or sucursal_id < 1):
        raise ContratoInvalido("sucursal_id debe ser un entero o estar ausente.")
    extra = set(filtros) - {"codigos_nomina", "sucursal_id"}
    if extra:
        raise ContratoInvalido(f"Filtros no permitidos en el contrato: {sorted(extra)}.")
    return list(codigos), sucursal_id


def _validar_filtros_comisiones_base(filtros: dict, *, claves_extra: frozenset = frozenset()) -> None:
    """Filtros comunes a ``COMISIONES_BANCARIAS`` y ``COMISIONES_DOCUMENTALES``:
    cuenta/RFC/documento/grupo e identidades de afiliación disjuntas."""
    claves = {'cuenta_id', 'cuenta_documento', 'rfc_empresa', 'grupo',
              'afiliaciones_sucursales', 'afiliaciones_ecommerce'} | claves_extra
    if (set(filtros) != claves or type(filtros['cuenta_id']) is not int
            or filtros['cuenta_id'] < 1 or not isinstance(filtros['grupo'], str)
            or filtros['grupo'] not in {'CENTRAL', 'SUCURSALES'}
            or not isinstance(filtros['cuenta_documento'], str)
            or re.fullmatch(r'[0-9]{10,18}', filtros['cuenta_documento']) is None
            or not isinstance(filtros['rfc_empresa'], str)
            or re.fullmatch(r'[A-Z&Ñ]{3,4}[0-9]{6}[A-Z0-9]{3}', filtros['rfc_empresa']) is None):
        raise ContratoInvalido('Comisiones requiere cuenta, RFC, grupo e identidades explícitas.')
    conjuntos = []
    for clave in ('afiliaciones_sucursales', 'afiliaciones_ecommerce'):
        valores = filtros[clave]
        if (not isinstance(valores, list) or not 1 <= len(valores) <= 50
                or any(not isinstance(v, str) or re.fullmatch(r'[0-9]{7}', v) is None for v in valores)
                or len(set(valores)) != len(valores)):
            raise ContratoInvalido('Afiliaciones requiere identidades de siete dígitos distintas.')
        conjuntos.append(set(valores))
    if conjuntos[0] & conjuntos[1]:
        raise ContratoInvalido('Una afiliación no puede ser sucursal y comercio electrónico.')


def validar_contrato_fuente_erp(contrato) -> dict:
    """Valida el esquema cerrado del contrato tipado ``fuente-erp-v1``.

    No admite kwargs libres, rutas SQL/ORM arbitrarias ni lectores distintos
    de los lectores enumerados. Devuelve el contrato normalizado (mismas claves,
    sin claves adicionales ocultas).
    """
    if not isinstance(contrato, dict) or contrato.get("contrato") != CONTRATO_FUENTE_ERP_V1:
        raise ContratoInvalido("El contrato debe declarar 'contrato': 'fuente-erp-v1'.")
    if set(contrato) - {"contrato", "lector", "filtros", "evidencia", "aprobado_por"}:
        raise ContratoInvalido("El contrato contiene claves desconocidas.")
    lector = contrato.get("lector")
    if lector not in LECTORES_VALIDOS:
        raise ContratoInvalido(
            f"Lector desconocido: {lector!r}; valores válidos: {sorted(LECTORES_VALIDOS)}."
        )
    filtros = contrato.get("filtros")
    filtros = {} if filtros is None else filtros
    if not isinstance(filtros, dict):
        raise ContratoInvalido("filtros debe ser un objeto.")
    if lector == LECTOR_NOMINA_CONCEPTOS:
        _validar_filtros_nomina_conceptos(filtros)
    elif lector == LECTOR_ACUSES_FISCALES:
        if (set(filtros) != {'rfc_empresa', 'componente'}
                or not isinstance(filtros['rfc_empresa'], str)
                or re.fullmatch(r'[A-Z&Ñ]{3,4}[0-9]{6}[A-Z0-9]{3}', filtros['rfc_empresa']) is None
                or not isinstance(filtros['componente'], str)
                or filtros['componente'] not in {'ISR_PROPIO', 'RECARGOS'}):
            raise ContratoInvalido('Acuses requiere rfc_empresa válido (12 o 13 caracteres) y componente cerrado (ISR_PROPIO|RECARGOS).')
    elif lector == LECTOR_CAPITAL_CREDITO_DOCUMENTADO:
        if (set(filtros) != {'instrumento_id', 'rfc_empresa'}
                or type(filtros['instrumento_id']) is not int or filtros['instrumento_id'] < 1
                or not isinstance(filtros['rfc_empresa'], str)
                or re.fullmatch(r'[A-Z&Ñ]{3,4}[0-9]{6}[A-Z0-9]{3}', filtros['rfc_empresa']) is None):
            raise ContratoInvalido('Capital de credito documentado requiere instrumento_id y rfc_empresa exactos.')
    elif lector == LECTOR_COMISIONES:
        _validar_filtros_comisiones_base(filtros)
    elif lector == LECTOR_COMISIONES_DOCUMENTALES:
        _validar_filtros_comisiones_base(filtros, claves_extra={'controles_documentales'})
        controles = filtros['controles_documentales']
        if not isinstance(controles, dict) or not 1 <= len(controles) <= 24:
            raise ContratoInvalido('controles_documentales requiere de 1 a 24 periodos explícitos.')
        for clave_periodo, ref in controles.items():
            if not isinstance(clave_periodo, str) or re.fullmatch(r'\d{4}-(?:0[1-9]|1[0-2])-01', clave_periodo) is None:
                raise ContratoInvalido('Cada clave de controles_documentales debe ser YYYY-MM-01 explícita.')
            try:
                date.fromisoformat(clave_periodo)
            except ValueError as exc:
                raise ContratoInvalido('El periodo documental no es una fecha válida.') from exc
            if (not isinstance(ref, dict) or set(ref) != {'archivo', 'sha256'}
                    or not isinstance(ref.get('archivo'), str)
                    or re.fullmatch(r'[0-9a-f]{64}\.json', ref['archivo']) is None
                    or not isinstance(ref.get('sha256'), str)
                    or re.fullmatch(r'[0-9a-f]{64}', ref['sha256']) is None
                    or ref['archivo'] != f"{ref['sha256']}.json"):
                raise ContratoInvalido('Cada control documental requiere archivo y sha256 coherentes, sin claves extra.')
    elif lector == LECTOR_VENTAS:
        from .services_presupuesto_maestro import normalize_header_text
        if set(filtros) != {'grupo','complementos_nombres','separados_nombres'} or filtros['grupo'] not in {'POSTRES','COMPLEMENTOS'}:
            raise ContratoInvalido('La partición POS requiere grupo y listas de nombres revisadas.')
        grupos = []
        for clave in ('complementos_nombres','separados_nombres'):
            nombres=filtros[clave]
            if (not isinstance(nombres,list) or not 1 <= len(nombres) <= 200
                    or any(not isinstance(n,str) or not n.strip() or len(n)>255 for n in nombres)):
                raise ContratoInvalido('Las identidades POS deben ser nombres explícitos, acotados y no vacíos.')
            grupo={normalize_header_text(n) for n in nombres}
            if len(grupo) != len(nombres):
                raise ContratoInvalido('Una identidad POS aparece más de una vez.')
            grupos.append(grupo)
        if grupos[0] & grupos[1]:
            raise ContratoInvalido('Una identidad POS no puede ser complemento y documento separado.')
    elif lector == LECTOR_CONTROL:
        if (set(filtros) != {'regla_id','firma'} or type(filtros['regla_id']) is not int
                or filtros['regla_id'] < 1 or not isinstance(filtros['firma'],str) or len(filtros['firma']) != 64):
            raise ContratoInvalido('El control requiere regla_id y firma exactos del lector revisado.')
        _control_erp(filtros)
    elif lector == LECTOR_NO_ADITIVO:
        ids = filtros.get('contabilizado_en')
        if (set(filtros) != {'tratamiento','contabilizado_en'}
                or not isinstance(filtros['tratamiento'],str)
                or filtros['tratamiento'] not in {'RESERVA','LEGADO_DUPLICADO'}
                or not isinstance(ids,list) or not 1 <= len(ids) <= 20
                or any(type(pk) is not int or pk < 1 for pk in ids) or len(ids) != len(set(ids))):
            raise ContratoInvalido('El tratamiento no aditivo requiere motivo y partidas de destino explícitas.')
    elif lector in {LECTOR_OBLIGACIONES, LECTOR_GASTOS, LECTOR_LINEAS, LECTOR_RETENCIONES}:
        if lector == LECTOR_LINEAS and filtros.get('version') not in {'ORIGINAL','REVISADO'}:
            raise ContratoInvalido('El lector de líneas requiere versión de origen explícita.')
        ids = filtros.get('rubro_ids')
        claves = ({'rubro_ids', 'version'} if lector == LECTOR_LINEAS else
                  {'rubro_ids', 'rubro_neto_id', 'rfc_empresa'} if lector == LECTOR_RETENCIONES else {'rubro_ids'})
        if lector == LECTOR_LINEAS and 'exigir_periodos_excluyentes' in filtros:
            claves = claves | {'exigir_periodos_excluyentes'}
            if filtros['exigir_periodos_excluyentes'] is not True or not isinstance(ids, list) or len(ids) < 2:
                raise ContratoInvalido('La exclusividad mensual requiere true y al menos dos fuentes explícitas.')
        if (set(filtros) != claves or not isinstance(ids,list) or not 1 <= len(ids) <= 200
                or any(type(pk) is not int or pk < 1 for pk in ids) or len(ids) != len(set(ids))):
            raise ContratoInvalido('Obligaciones requiere 1–200 rubro_ids explícitos, positivos y distintos.')
        if lector == LECTOR_RETENCIONES and (
                type(filtros['rubro_neto_id']) is not int or filtros['rubro_neto_id'] < 1
                or not isinstance(filtros['rfc_empresa'], str)
                or re.fullmatch(r'[A-Z&Ñ]{3,4}[0-9]{6}[A-Z0-9]{3}', filtros['rfc_empresa']) is None):
            raise ContratoInvalido('Retenciones requiere el destino neto y el RFC de empresa explícitos.')
    elif filtros:
        raise ContratoInvalido(f"{lector} no admite filtros: usa el perímetro patronal autorizado.")
    evidencia = contrato.get("evidencia")
    if not isinstance(evidencia, str) or not evidencia.strip() or len(evidencia) > 1000:
        raise ContratoInvalido("El contrato requiere evidencia explícita (texto no vacío, máx. 1000).")
    aprobado_por = contrato.get("aprobado_por")
    if not isinstance(aprobado_por, int) or isinstance(aprobado_por, bool) or aprobado_por < 1:
        raise ContratoInvalido("El contrato requiere aprobado_por (id entero del usuario que aprobó).")
    return {
        "contrato": CONTRATO_FUENTE_ERP_V1,
        "lector": lector,
        "filtros": filtros,
        "evidencia": evidencia,
        "aprobado_por": aprobado_por,
    }


def firma_contrato(contrato: dict) -> str:
    """Firma estable del contrato normalizado: identifica inequívocamente
    tipo, lector, filtros, evidencia y aprobación para el recibo vigente."""
    return digest(validar_contrato_fuente_erp(contrato))


def contrato_fuente_erp_de_linea(linea: LineaPresupuestoMensual) -> dict | None:
    """Contrato tipado aprobado y persistido del rubro, o ``None`` si no
    declara ninguno. Levanta ``ContratoInvalido`` si lo declarado no cumple
    el esquema cerrado (nunca se repara silenciosamente)."""
    bruto = (linea.metadata or {}).get("fuente_nativa")
    if bruto is None:
        return None
    return validar_contrato_fuente_erp(bruto)


def _nomina_lineas_perimetro(periodo: date, sucursal_id: int | None):
    from rrhh.models import NominaLinea, NominaPeriodo

    cerrados = [NominaPeriodo.ESTATUS_CERRADA, NominaPeriodo.ESTATUS_PAGADA]
    qs = NominaLinea.objects.filter(
        periodo__fecha_fin__year=periodo.year,
        periodo__fecha_fin__month=periodo.month,
        periodo__estatus__in=cerrados,
    )
    if sucursal_id is not None:
        # SNAPSHOT del periodo de nómina: nunca el departamento/sucursal actual del empleado.
        qs = qs.filter(sucursal_snapshot_id=sucursal_id)
    return qs


def _corte_nomina_conceptos(linea, contrato):
    codigos, sucursal_id = _validar_filtros_nomina_conceptos(contrato['filtros'])
    percepcion = Q(conceptos__tipo='PERCEPCION')
    filas = list(_nomina_lineas_perimetro(linea.periodo,sucursal_id).order_by('pk')
        .values('id','total_percepciones').annotate(
            control_conceptos=Sum('conceptos__importe',filter=percepcion),
            seleccion=Sum('conceptos__importe',filter=percepcion & Q(conceptos__codigo_concepto__in=codigos)),
            cantidad=Count('conceptos',filter=percepcion)))
    if not filas:
        raise SinConfiguracionFuente('No hay nómina CERRADA/PAGADA del mes y perímetro; no equivale a cero.')
    if any(not f['cantidad'] or f['control_conceptos'] != f['total_percepciones'] for f in filas):
        raise CoberturaIncompletaFuente('Conservación por línea incompleta: los conceptos no concilian el control de cada recibo.')
    total=sum((f['seleccion'] or Decimal('0') for f in filas),Decimal('0')).quantize(CENT)
    return total, {'nomina_lineas':[f['id'] for f in filas], 'origen_sha256':digest(filas)}


def leer_nomina_conceptos(linea, contrato):
    contrato=validar_contrato_fuente_erp(contrato)
    if contrato['lector'] != LECTOR_NOMINA_CONCEPTOS:
        raise ContratoInvalido('El lector no corresponde a nómina por conceptos.')
    return _corte_nomina_conceptos(linea,contrato)[0]


def _referencias_nomina_conceptos(linea, contrato):
    return _corte_nomina_conceptos(linea,contrato)[1]


def leer_imss_patronal_contrato(linea: LineaPresupuestoMensual, contrato: dict) -> Decimal:
    """Lector ``IMSS_PATRONAL``: reutiliza ``leer_imss_rcv_patronal`` (B21),
    sin nuevo enum/modelo ni filtros adicionales (perímetro patronal único)."""
    contrato = validar_contrato_fuente_erp(contrato)
    if contrato["lector"] != LECTOR_IMSS_PATRONAL:
        raise ValueError("leer_imss_patronal_contrato sólo aplica al lector IMSS_PATRONAL.")
    return leer_imss_rcv_patronal(linea.periodo.replace(day=1), _FILA_POR_LECTOR_PATRONAL[LECTOR_IMSS_PATRONAL])


def leer_rcv_patronal_contrato(linea: LineaPresupuestoMensual, contrato: dict) -> Decimal:
    """Lector ``RCV_PATRONAL``: reutiliza ``leer_imss_rcv_patronal`` (B22),
    sin nuevo enum/modelo ni filtros adicionales (perímetro patronal único)."""
    contrato = validar_contrato_fuente_erp(contrato)
    if contrato["lector"] != LECTOR_RCV_PATRONAL:
        raise ValueError("leer_rcv_patronal_contrato sólo aplica al lector RCV_PATRONAL.")
    return leer_imss_rcv_patronal(linea.periodo.replace(day=1), _FILA_POR_LECTOR_PATRONAL[LECTOR_RCV_PATRONAL])


def _control_erp(filtros):
    from .services_presupuesto_nativo import CAMPOS_REGLA
    qs = ReglaFuenteRubro.objects.filter(pk=filtros['regla_id'], activa=True,
        rubro__activo=True, modo_asignacion='CONTROL', tipo_fuente__in={
            'VENTA_POS','CONSUMO_MP','COSTO_REVENTA','MERMA_PRODUCTO'})
    firma = qs.values(*CAMPOS_REGLA).first()
    if not firma or digest(firma) != filtros['firma']:
        raise ContratoInvalido('El control de origen cambió o no es un lector de ventas/consumo/merma autorizado.')
    return qs.select_related('rubro','rubro__area').get()


def _corte_control_erp(linea, contrato):
    from .services_presupuesto_real import PresupuestoRealConsolidacionService
    from .services_rentabilidad_gastos import _vigente
    regla = _control_erp(contrato['filtros'])
    if not _vigente(regla,linea.periodo):
        raise CoberturaIncompletaFuente('El lector de control no tiene vigencia en este mes.')
    servicio = PresupuestoRealConsolidacionService()
    indices = {}
    referencias = {'regla_control_id':regla.pk}
    try:
        if regla.tipo_fuente == 'COSTO_REVENTA':
            particiones = [contrato_fuente_erp_de_linea(l) for l in LineaPresupuestoMensual.objects.filter(
                periodo=linea.periodo, version=linea.version, rubro__activo=True,
                metadata__fuente_nativa__lector=LECTOR_VENTAS,
                metadata__fuente_nativa__filtros__grupo='COMPLEMENTOS')]
            if len(particiones) != 1:
                raise CoberturaIncompletaFuente('El costo de complementos requiere una única partición revisada de sus ventas.')
            _, referencias_ventas = _corte_ventas_pos(linea, particiones[0])
            referencias.update(referencias_ventas)
            referencias['particion_firma'] = firma_contrato(particiones[0])
            indices['costo_reventa'] = servicio._build_costo_reventa_index(
                linea.periodo, fact_ids=referencias_ventas['complementos_fact_ids'])
            referencias['costos_sha256'] = digest(indices['costo_reventa'])
            if indices['costo_reventa']['sin_costo']:
                raise CoberturaIncompletaFuente('Hay productos vendidos sin costo de reventa documentado; el subtotal no es el costo completo.')
        elif regla.tipo_fuente == 'MERMA_PRODUCTO':
            indices['merma_producto'] = servicio._build_merma_producto_total(linea.periodo, exigir_costos=True)
        monto, disponible = servicio._monto_regla(regla,linea.periodo,indices)
    except (ValueError,ArithmeticError) as exc:
        raise CoberturaIncompletaFuente(str(exc)) from exc
    if not disponible:
        raise CoberturaIncompletaFuente('El lector de origen no tiene registros completos del mes; no equivale a cero.')
    return (monto * regla.signo).quantize(CENT), referencias


def leer_control_erp(linea, contrato):
    return _corte_control_erp(linea, contrato)[0]


def _lineas_reales_origen(linea, contrato):
    from rentabilidad.services_conciliacion_fuentes import _estado_real
    ids = contrato['filtros']['rubro_ids']
    if linea.rubro_id in ids:
        raise ContratoInvalido('Una partida no puede leerse a sí misma como fuente.')
    fuentes = list(LineaPresupuestoMensual.objects.filter(rubro_id__in=ids,rubro__activo=True,
        periodo=linea.periodo,version=contrato['filtros']['version']).order_by('pk').select_related('rubro').prefetch_related('rubro__reglas_fuente'))
    if contrato['filtros'].get('exigir_periodos_excluyentes') is True:
        if set(RubroPresupuesto.objects.filter(pk__in=ids, activo=True).values_list('pk', flat=True)) != set(ids):
            raise CoberturaIncompletaFuente('Una fuente exclusiva desapareció o está inactiva; revisa el contrato.')
        # También cuentan cero y los reales aún sin soporte: no ocultar coexistencia.
        if sum(f.monto_real is not None for f in fuentes) > 1:
            raise CoberturaIncompletaFuente('Existen reales coexistentes en el mismo mes; revisa consolidado y detalle antes de continuar.')
    aceptadas, pendientes, estado = [], set(ids), []
    for fuente in fuentes:
        if fuente.fuente_real == 'AUTO:NATIVO':
            raise ContratoInvalido('La fuente debe ser un registro primario, no otro agregado nativo.')
        reglas = [r for r in fuente.rubro.reglas_fuente.all() if r.activa]
        estado.append({'id':fuente.pk,'rubro_id':fuente.rubro_id,'real':fuente.monto_real,
            'fuente':fuente.fuente_real,'metadata':fuente.metadata})
        if _estado_real(fuente,reglas) == 'REGISTRADO_CON_FUENTE':
            aceptadas.append(fuente)
            pendientes.discard(fuente.rubro_id)
    referencias = {'lineas_origen':[f.pk for f in aceptadas], 'rubros_sin_registro':sorted(pendientes),
        'origen_sha256':digest(estado)}
    return aceptadas,referencias


def leer_lineas_reales(linea, contrato):
    fuentes,_ = _lineas_reales_origen(linea,contrato)
    if not fuentes:
        raise CoberturaIncompletaFuente('Los rubros de origen no tienen reales documentados de este mes; no se sustituyeron por presupuesto ni por cero.')
    return sum((f.monto_real for f in fuentes),Decimal('0')).quantize(CENT)


def _corte_obligaciones(linea, contrato):
    from .services_presupuesto_real import PresupuestoRealConsolidacionService
    ids = contrato['filtros']['rubro_ids']
    if set(RubroPresupuesto.objects.filter(pk__in=ids,activo=True).values_list('pk',flat=True)) != set(ids):
        raise CoberturaIncompletaFuente('Un rubro de origen desapareció o está inactivo; revisa el contrato.')
    filas = list(PresupuestoRealConsolidacionService._obligaciones_del_mes(linea.periodo)
        .filter(rubro_id__in=ids).order_by('pk').values('id','rubro_id','monto_reconocido'))
    if not filas:
        raise CoberturaIncompletaFuente('No hay obligaciones reconocidas del mes en los rubros aprobados; no equivale a cero ni a pago.')
    presentes={f['rubro_id'] for f in filas}
    return sum((f['monto_reconocido'] for f in filas),Decimal('0')).quantize(CENT), {
        'obligaciones':[f['id'] for f in filas], 'rubros_sin_registro':sorted(set(ids)-presentes),
        'origen_sha256':digest(filas)}


def leer_obligaciones_rubros(linea, contrato):
    return _corte_obligaciones(linea,contrato)[0]


def _referencias_obligaciones(linea, contrato):
    return _corte_obligaciones(linea,contrato)[1]


def _corte_gastos_documentados(linea, contrato):
    from .models import GastoRecurrenteVersion
    from .services_rentabilidad_gastos import leer_gastos_mensuales
    ids = set(contrato['filtros']['rubro_ids'])
    if set(RubroPresupuesto.objects.filter(pk__in=ids, activo=True).values_list('pk', flat=True)) != ids:
        raise CoberturaIncompletaFuente('Un rubro de gasto de origen desapareció o está inactivo.')
    reglas = dict(ReglaFuenteRubro.objects.filter(rubro_id__in=ids).values_list('pk', 'rubro_id'))
    versiones = dict(GastoRecurrenteVersion.objects.filter(gasto_recurrente__rubro_id__in=ids)
        .values_list('pk', 'gasto_recurrente__rubro_id'))
    corte = leer_gastos_mensuales(linea.periodo, usar_reparto_consolidado=True, incluir_indirectos_produccion=True)
    def destino(fila):
        if fila.get('regla_id') is not None:
            return reglas.get(fila['regla_id'])
        return (fila.get('soporte') or {}).get('rubro_id') or versiones.get(fila.get('version_recurrente_id'))
    filas = [f for f in corte['filas'] if destino(f) in ids]
    pendientes = [f for f in corte['pendientes'] if destino(f) in ids]
    completas = [f for f in filas if f['estado'] == 'COMPLETO' and f['monto_mensual'] is not None]
    if not completas:
        raise CoberturaIncompletaFuente('No hay gastos mensuales respaldados en los rubros aprobados; contratos o capturas sin soporte no equivalen a real cero.')
    cubiertos = {destino(f) for f in completas}
    sin_cargo = set(corte.get('rubros_alce_sin_cargo', ())) & ids
    faltantes = ids - cubiertos - sin_cargo | {destino(f) for f in filas if f['estado'] != 'COMPLETO'} | {destino(f) for f in pendientes}
    evidencia = {'filas': filas, 'pendientes': pendientes}
    if sin_cargo:
        evidencia['rubros_alce_sin_cargo'] = sorted(sin_cargo)
    return sum((f['monto_mensual'] for f in completas), Decimal('0')).quantize(CENT), {
        'origen_sha256':digest(evidencia),
        'documentos':[{'origen':f['origen'], 'registro_id':f['registro_id'], 'regla_id':f['regla_id']} for f in completas],
        'pendientes':sorted(faltantes),
        'motivo':'Hay gastos o contratos sin respaldo completo del mes.' if faltantes else ''}


def _corte_ventas_pos(linea, contrato):
    from pos_bridge.models import PointProductCategory
    from pos_bridge.models.sales_pipeline import PointSalesDailyProductFact
    from .models import ProductBusinessRule
    from .services_presupuesto_maestro import normalize_header_text
    filas=list(PointSalesDailyProductFact.objects.filter(sale_date__year=linea.periodo.year,
        sale_date__month=linea.periodo.month).order_by('pk').values(
        'id','sale_date','branch_id','categoria','producto_nombre_historico',
        'total_venta','total_venta_neta','source_hash'))
    if not filas:
        raise CoberturaIncompletaFuente('Point no tiene detalle canónico del mes; no equivale a cero.')
    catalogo=list(PointProductCategory.objects.order_by('pk').values('id','nombre','category'))
    reglas=list(ProductBusinessRule.objects.order_by('pk').values('id','normalized_name','classification','is_fixed'))
    complementos={normalize_header_text(n) for n in contrato['filtros']['complementos_nombres']}
    separados={normalize_header_text(n) for n in contrato['filtros']['separados_nombres']}
    complementos.update(normalize_header_text(c['nombre']) for c in catalogo
        if c['category'] in {'REVENTA','SERVICIO_ACCESORIO','TOPPING'})
    complementos.update(normalize_header_text(r['normalized_name']) for r in reglas
        if r['is_fixed'] and r['classification'] in {'REVENTA','ACCESORIO','SERVICIO'})
    fabricados={normalize_header_text(r['normalized_name']) for r in reglas
        if r['is_fixed'] and r['classification']=='FABRICADO'}
    complementos.difference_update(fabricados)
    complementos.update(normalize_header_text(n) for n in contrato['filtros']['complementos_nombres'])
    totales={'POSTRES':Decimal('0'),'COMPLEMENTOS':Decimal('0'),'SEPARADOS':Decimal('0')}
    ids_separados=[]
    ids_complementos=[]
    for fila in filas:
        nombre=normalize_header_text(fila['producto_nombre_historico'])
        if not nombre:
            raise IdentidadNoAcreditada('Una venta Point no tiene identidad de producto; revisa el detalle.')
        if not fila['total_venta'].is_finite():
            raise CoberturaIncompletaFuente('Point contiene un importe no finito; no se publicó un subtotal.')
        # La exclusión aprobada prevalece sobre una categoría antigua de accesorio.
        grupo='SEPARADOS' if nombre in separados else 'COMPLEMENTOS' if nombre in complementos else 'POSTRES'
        totales[grupo]+=fila['total_venta']
        if grupo=='SEPARADOS':
            ids_separados.append(fila['id'])
        elif grupo=='COMPLEMENTOS':
            ids_complementos.append(fila['id'])
    referencias={'origen_sha256':digest({'filas':filas,'catalogo':catalogo,'reglas':reglas}),
        'venta_separada':str(totales['SEPARADOS'].quantize(CENT)),
        'ventas_separadas_ids':ids_separados,
        'complementos_fact_ids':ids_complementos,
        'pendientes':['aplicacion_tarjetas_regalo'] if ids_separados else [],
        'motivo':'Tarjetas de regalo separadas: falta comprobar su aplicación.' if ids_separados else ''}
    return totales[contrato['filtros']['grupo']].quantize(CENT),referencias


def _corte_no_aditivo(linea, contrato):
    ids = set(contrato['filtros']['contabilizado_en'])
    fuentes = list(LineaPresupuestoMensual.objects.filter(rubro_id__in=ids,
        rubro__activo=True, periodo=linea.periodo, version=linea.version).select_related('rubro'))
    if (linea.rubro_id in ids or len(fuentes) != len(ids)
            or {f.rubro_id for f in fuentes} != ids
            or any(((f.metadata or {}).get('fuente_nativa') or {}).get('lector') == LECTOR_NO_ADITIVO for f in fuentes)):
        raise ContratoInvalido('El tratamiento no aditivo requiere destinos existentes y directos, sin ciclos.')
    return Decimal('0.00'), {
        'no_aditivo': True, 'tratamiento': contrato['filtros']['tratamiento'],
        'contabilizado_en': sorted(ids),
        'motivo': 'No genera otro gasto real: se conserva el presupuesto y el gasto se reconoce en las partidas indicadas.',
        'origen_sha256': digest([{'id':f.pk,'rubro_id':f.rubro_id,'metadata':f.rubro.metadata} for f in fuentes]),
    }


_LECTORES_CONTRATO = {
    LECTOR_ACUSES_FISCALES: lambda linea, contrato: leer_corte_contrato(linea,contrato)[0],
    LECTOR_CAPITAL_CREDITO_DOCUMENTADO: lambda linea, contrato: leer_corte_contrato(linea,contrato)[0],
    LECTOR_COMISIONES: lambda linea, contrato: leer_corte_contrato(linea,contrato)[0],
    LECTOR_COMISIONES_DOCUMENTALES: lambda linea, contrato: leer_corte_contrato(linea,contrato)[0],
    LECTOR_RETENCIONES: lambda linea, contrato: leer_corte_contrato(linea,contrato)[0],
    LECTOR_NO_ADITIVO: lambda linea, contrato: _corte_no_aditivo(linea,contrato)[0],
    LECTOR_VENTAS: lambda linea, contrato: _corte_ventas_pos(linea,contrato)[0],
    LECTOR_LINEAS: leer_lineas_reales,
    LECTOR_CONTROL: leer_control_erp,
    LECTOR_OBLIGACIONES: leer_obligaciones_rubros,
    LECTOR_GASTOS: lambda linea, contrato: _corte_gastos_documentados(linea,contrato)[0],
    LECTOR_NOMINA_CONCEPTOS: leer_nomina_conceptos,
    LECTOR_IMSS_PATRONAL: leer_imss_patronal_contrato,
    LECTOR_RCV_PATRONAL: leer_rcv_patronal_contrato,
}
_REFERENCIAS_CONTRATO = {
    LECTOR_ACUSES_FISCALES: lambda linea, contrato: leer_corte_contrato(linea,contrato)[1],
    LECTOR_CAPITAL_CREDITO_DOCUMENTADO: lambda linea, contrato: leer_corte_contrato(linea,contrato)[1],
    LECTOR_COMISIONES: lambda linea, contrato: leer_corte_contrato(linea,contrato)[1],
    LECTOR_COMISIONES_DOCUMENTALES: lambda linea, contrato: leer_corte_contrato(linea,contrato)[1],
    LECTOR_RETENCIONES: lambda linea, contrato: leer_corte_contrato(linea,contrato)[1],
    LECTOR_NO_ADITIVO: lambda linea, contrato: _corte_no_aditivo(linea,contrato)[1],
    LECTOR_VENTAS: lambda linea, contrato: _corte_ventas_pos(linea,contrato)[1],
    LECTOR_LINEAS: lambda linea, contrato: _lineas_reales_origen(linea,contrato)[1],
    LECTOR_CONTROL: lambda linea, contrato: _corte_control_erp(linea,contrato)[1],
    LECTOR_OBLIGACIONES: _referencias_obligaciones,
    LECTOR_GASTOS: lambda linea, contrato: _corte_gastos_documentados(linea,contrato)[1],
    LECTOR_NOMINA_CONCEPTOS: _referencias_nomina_conceptos,
    LECTOR_IMSS_PATRONAL: lambda linea, contrato: leer_imss_rcv_patronal(linea.periodo,21,con_referencias=True)[1],
    LECTOR_RCV_PATRONAL: lambda linea, contrato: leer_imss_rcv_patronal(linea.periodo,22,con_referencias=True)[1],
}


def leer_corte_contrato(linea, contrato):
    """Importe y referencias del mismo corte SQL, sin firmar una segunda lectura."""
    contrato=validar_contrato_fuente_erp(contrato)
    if contrato['lector'] == LECTOR_ACUSES_FISCALES:
        from .services_acuses_fiscales import corte_acuses_fiscales
        return corte_acuses_fiscales(linea, contrato)
    if contrato['lector'] == LECTOR_COMISIONES:
        from .services_comisiones_bancarias import corte_comisiones
        return corte_comisiones(linea, contrato)
    if contrato['lector'] == LECTOR_COMISIONES_DOCUMENTALES:
        from .services_comisiones_documentales import corte_comisiones_documentales
        return corte_comisiones_documentales(linea, contrato)
    if contrato['lector'] == LECTOR_RETENCIONES:
        from .services_retenciones_cfdi import corte_retenciones
        return corte_retenciones(linea, contrato)
    if contrato['lector'] == LECTOR_CAPITAL_CREDITO_DOCUMENTADO:
        from .services_capital_credito import corte_capital_credito_documentado
        return corte_capital_credito_documentado(linea, contrato)
    if contrato['lector'] == LECTOR_NO_ADITIVO:
        return _corte_no_aditivo(linea,contrato)
    if contrato['lector'] == LECTOR_VENTAS:
        return _corte_ventas_pos(linea,contrato)
    if contrato['lector'] == LECTOR_CONTROL:
        return _corte_control_erp(linea,contrato)
    if contrato['lector'] in {LECTOR_IMSS_PATRONAL,LECTOR_RCV_PATRONAL}:
        return leer_imss_rcv_patronal(linea.periodo,_FILA_POR_LECTOR_PATRONAL[contrato['lector']],con_referencias=True)
    if contrato['lector'] == LECTOR_NOMINA_CONCEPTOS:
        return _corte_nomina_conceptos(linea,contrato)
    if contrato['lector'] == LECTOR_OBLIGACIONES:
        return _corte_obligaciones(linea,contrato)
    if contrato['lector'] == LECTOR_GASTOS:
        return _corte_gastos_documentados(linea,contrato)
    if contrato['lector'] == LECTOR_LINEAS:
        fuentes,referencias=_lineas_reales_origen(linea,contrato)
        if not fuentes:
            raise CoberturaIncompletaFuente('Los rubros de origen no tienen reales documentados de este mes.')
        return sum((f.monto_real for f in fuentes),Decimal('0')).quantize(CENT),referencias
    return _LECTORES_CONTRATO[contrato['lector']](linea,contrato), _REFERENCIAS_CONTRATO[contrato['lector']](linea,contrato)


def leer_contrato_fuente_erp(linea: LineaPresupuestoMensual, contrato: dict) -> Decimal:
    """Despacha al lector ejecutable declarado por el contrato tipado."""
    contrato = validar_contrato_fuente_erp(contrato)
    return _LECTORES_CONTRATO[contrato["lector"]](linea, contrato)


def referencias_no_personales_contrato(linea: LineaPresupuestoMensual, contrato: dict) -> dict:
    """Referencias de registros del lector, sin exponer datos personales
    (nombres, RFC, etc.): sólo IDs internos y el lector usado."""
    contrato = validar_contrato_fuente_erp(contrato)
    return _REFERENCIAS_CONTRATO[contrato["lector"]](linea, contrato)


# ---------------------------------------------------------------------------
# Nómina: conciliación de total_percepciones (CONTROL) vs. conceptos.
# ---------------------------------------------------------------------------

def conciliar_total_percepciones(periodo: date) -> dict:
    """Compara ``NominaLinea.total_percepciones`` (CONTROL) contra la suma de
    ``NominaConceptoLinea`` tipo PERCEPCION del mismo periodo cerrado/pagado.

    No decide a qué partida (B14...B105) corresponde cada código de
    percepción — eso permanece pendiente de identidad acreditada. Sólo
    expone el residual documentado para que ``total_percepciones`` se trate
    como control y no como un gasto adicional sumado a sus componentes.
    La ausencia total de nómina cerrada/pagada del periodo es una excepción,
    nunca un resultado de 0.
    """
    from rrhh.models import NominaConceptoLinea, NominaLinea, NominaPeriodo

    periodo = periodo.replace(day=1)
    cerrados = [NominaPeriodo.ESTATUS_CERRADA, NominaPeriodo.ESTATUS_PAGADA]
    lineas = NominaLinea.objects.filter(
        periodo__fecha_fin__year=periodo.year,
        periodo__fecha_fin__month=periodo.month,
        periodo__estatus__in=cerrados,
    )
    total_control = lineas.aggregate(total=Sum("total_percepciones"))["total"]
    if total_control is None:
        raise SinConfiguracionFuente(
            f"No hay nómina CERRADA/PAGADA para {periodo:%Y-%m}; la ausencia de periodo no "
            "equivale a 0."
        )
    total_conceptos = NominaConceptoLinea.objects.filter(
        tipo=NominaConceptoLinea.TIPO_PERCEPCION,
        linea__periodo__fecha_fin__year=periodo.year,
        linea__periodo__fecha_fin__month=periodo.month,
        linea__periodo__estatus__in=cerrados,
    ).aggregate(total=Sum("importe"))["total"] or Decimal("0")
    residual = total_control - total_conceptos
    estado = "CONCILIA" if residual == 0 else "RESIDUAL_DETECTADO"
    return {
        "periodo": periodo,
        "total_percepciones_control": total_control,
        "suma_conceptos_percepcion": total_conceptos,
        "residual": residual,
        "estado": estado,
        "nota": "total_percepciones es CONTROL, no se suma como gasto adicional a sus componentes.",
    }


# ---------------------------------------------------------------------------
# IMSS/RCV patronal (B21/B22): reutiliza el motor de personal histórico ya
# verificado en services_rentabilidad_personal / services_planeacion_personal
# (ExpedienteCedulaIMSS APLICADO, registro patronal autorizado, distribución
# MENSUAL=IMSS completo y BIMESTRAL=RCV/Infonavit repartido 50/50 entre el
# mes que abre y el mes que cierra el bimestre), sin copiar importes
# históricos de 2026 a otro ejercicio.
# ---------------------------------------------------------------------------

def leer_imss_rcv_patronal(periodo: date, fila: int, *, con_referencias=False):
    """Componente patronal de IMSS (B21) o Infonavit-RCV (B22) del periodo.

    B21 usa la cédula MENSUAL completa del mes; B22 usa la cédula BIMESTRAL
    y reparte su costo patronal 50/50 entre el mes que abre y el que cierra
    el bimestre, igual que ``services_planeacion_personal.build_personnel_plan``.
    """
    from .models import ExpedienteCedulaIMSS
    from .services_cedula_pago import leer_pago_conciliado
    from .services_rentabilidad_personal import (
        REGISTRO_PATRONAL_AUTORIZADO,
        _expediente_certifica_linea,
        _mes_siguiente,
        _normalizar_registro_patronal,
    )

    fila = int(fila)
    if fila not in (21, 22):
        raise ValueError("leer_imss_rcv_patronal sólo aplica a B21 (Imss) y B22 (Infonavit-RCV).")
    periodo = periodo.replace(day=1)
    tipo_esperado = ExpedienteCedulaIMSS.TIPO_MENSUAL if fila == 21 else ExpedienteCedulaIMSS.TIPO_BIMESTRAL
    candidatos_periodo = {periodo} if tipo_esperado == ExpedienteCedulaIMSS.TIPO_MENSUAL else {
        periodo, _mes_siguiente(periodo)
    }
    expedientes = [
        expediente
        for expediente in ExpedienteCedulaIMSS.objects.filter(
            tipo=tipo_esperado,
            estado=ExpedienteCedulaIMSS.ESTADO_APLICADO,
            periodo__in=candidatos_periodo,
        )
        if _expediente_certifica_linea(expediente, tipo_esperado=tipo_esperado, periodo=periodo)
        and _normalizar_registro_patronal(expediente.registro_patronal) == REGISTRO_PATRONAL_AUTORIZADO
    ]
    if not expedientes:
        etiqueta = "mensual" if tipo_esperado == ExpedienteCedulaIMSS.TIPO_MENSUAL else "bimestral"
        raise CoberturaIncompletaFuente(
            f"B{fila}: no hay cédula IMSS {etiqueta} APLICADA del registro patronal "
            f"autorizado para {periodo:%Y-%m}."
        )
    total = Decimal("0")
    for expediente in expedientes:
        try:
            pago = leer_pago_conciliado(expediente)
        except ValueError as exc:
            raise CoberturaIncompletaFuente(f"B{fila}: {exc}") from exc
        costo = pago["gasto_empresa"] if pago else expediente.total_patronal
        if tipo_esperado == ExpedienteCedulaIMSS.TIPO_MENSUAL:
            total += costo
            continue
        primera_mitad = (costo / 2).quantize(CENT, rounding=ROUND_HALF_UP)
        total += primera_mitad if expediente.periodo != periodo else (costo - primera_mitad)
    monto = total.quantize(CENT)
    if con_referencias:
        return monto, {'expedientes':[e.pk for e in expedientes], 'origen_sha256':digest([
            {'id':e.pk,'revision':e.revision,'total_patronal':e.total_patronal,'metadata':e.metadata}
            for e in expedientes])}
    return monto


def estado_conexiones(periodo, version):
    """Consulta estado y vigencia del ERP, sin consolidar, escribir ni llamar a IA."""
    from .services_presupuesto_nativo import Q_LINEA_NATIVA, reglas_reales_nativas, real_nativo_vigente
    lineas = list(LineaPresupuestoMensual.objects.filter(Q_LINEA_NATIVA,
        periodo=periodo, version=version, rubro__activo=True).exclude(
        metadata__has_key='control_presupuesto_nativo').select_related('rubro').order_by('rubro__concepto','pk'))
    reglas = reglas_reales_nativas(lineas)
    filas = []
    for linea in lineas:
        meta = linea.metadata or {}
        ids = meta.get('source_rule_ids', [])
        fuente, configurada, motivo = '', False, ''
        contrato = None
        try:
            contrato = contrato_fuente_erp_de_linea(linea)
            if contrato and ids:
                raise ContratoYReglaSimultaneos('Contrato y reglas simultáneos: requiere corregir el enlace.')
            if contrato:
                fuente, configurada = {'NOMINA_CONCEPTOS':'Nómina por conceptos',
                    'IMSS_PATRONAL':'Cédula IMSS patronal', 'RCV_PATRONAL':'Cédula RCV patronal',
                    'VENTAS_POS_PARTICION':'Ventas Point con partición revisada',
                    'COMISIONES_BANCARIAS':'Comisiones bancarias documentadas',
                    'COMISIONES_DOCUMENTALES':'Comisiones documentales (estado de cuenta cotejado)',
                    'ACUSES_FISCALES':'Acuses de operación fiscal',
                    'LINEAS_REALES':'Reales documentados del ERP', 'OBLIGACIONES_RUBROS':'Obligaciones reconocidas del ERP', 'GASTOS_DOCUMENTADOS':'Gastos respaldados y distribuidos por mes', 'CONTROL_ERP':'Lector de ventas, consumo o merma del ERP', 'NO_ADITIVO':'Tratamiento no aditivo revisado', 'CFDI_RETENCIONES_RUBROS':'Retenciones documentadas del honorario neto',
                    'CAPITAL_CREDITO_DOCUMENTADO':'Capital de crédito documentado'}[contrato['lector']], True
            elif ids:
                fuente, configurada = 'Reglas del ERP', True
        except FuenteNativaError as exc:
            motivo = str(exc)
        manual = linea.fuente_real.startswith('MANUAL:') and linea.monto_real is not None
        documentada = manual or (linea.fuente_real == 'AUTO:NATIVO' and real_nativo_vigente(linea,reglas)
            and not meta.get('sin_datos_fuente'))
        estado = ('Captura manual conservada' if manual else 'Real documentado' if documentada
            else 'Fuente conectada · falta real del mes' if configurada else 'Falta conectar la fuente')
        if documentada and (meta.get('real_nativo') or {}).get('pendientes'):
            estado='Parcial · subtotal documentado'
        if contrato and contrato['lector'] == LECTOR_NO_ADITIVO and configurada and not manual:
            estado, documentada = 'Sin gasto adicional · contabilizado en otras partidas', False
        if not motivo:
            motivo = (meta.get('real_nativo') or {}).get('motivo','')
        filas.append(dict(concepto=linea.rubro.concepto, fuente=fuente or 'Sin conexión automática',
            configurada=configurada, documentada=documentada, estado=estado, motivo=motivo))
    return dict(partidas=len(filas), conectadas=sum(f['configurada'] for f in filas),
        sin_enlace=sum(not f['configurada'] for f in filas),
        documentadas=sum(f['documentada'] for f in filas), filas=filas)
