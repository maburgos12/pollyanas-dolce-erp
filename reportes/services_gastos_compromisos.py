from __future__ import annotations

import calendar
from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP
from xml.etree import ElementTree

from django.core.exceptions import PermissionDenied, ValidationError
from django.db import models, transaction

from core.access import can_manage_module

from .models import (
    AreaPresupuesto,
    AreaPresupuestoResponsable,
    CategoriaGasto,
    CentroCosto,
    GastoOperativoMensual,
    GastoRecurrente,
    GastoRecurrenteVersion,
    ObligacionGasto,
    PagoObligacionGasto,
    ParcialidadObligacionGasto,
    ReglaFuenteRubro,
    RubroPresupuesto,
)

CENTAVO = Decimal("0.01")


def validar_cfdi_soporte(gasto, cfdi):
    """Contrasta el comprobante conservado por SAT, sin copiarlo ni inferir un pago."""
    if cfdi.estatus.lower() != 'vigente':
        raise ValidationError('El CFDI debe ser recibido, vigente, de ingreso, en MXN y por el importe del gasto.')
    return _validar_identidad_cfdi_soporte(gasto, cfdi)


def _validar_identidad_cfdi_soporte(gasto, cfdi):
    if (cfdi.tipo_cfdi != 'recibido' or cfdi.tipo_comprobante != 'I'
            or cfdi.moneda != 'MXN'
            or cfdi.total != gasto.monto):
        raise ValidationError('El CFDI debe ser recibido, de ingreso, en MXN y por el importe del gasto.')
    xml = cfdi.xml_raw or ''
    if not xml or len(xml) > 10_000_000 or '<!DOCTYPE' in xml.upper() or '<!ENTITY' in xml.upper():
        raise ValidationError('El XML del comprobante no es verificable.')
    try:
        root = ElementTree.fromstring(xml)
        timbre = root.find('.//{http://www.sat.gob.mx/TimbreFiscalDigital}TimbreFiscalDigital')
        emisor = next((e for e in root if e.tag.endswith('}Emisor')), None)
        receptor = next((e for e in root if e.tag.endswith('}Receptor')), None)
        if (timbre is None or timbre.get('UUID', '').upper() != cfdi.uuid.upper()
                or Decimal(root.get('Total', 'NaN')) != cfdi.total
                or root.get('Moneda') != 'MXN' or root.get('TipoDeComprobante') != 'I'
                or emisor is None or emisor.get('Rfc') != cfdi.rfc_emisor
                or receptor is None or receptor.get('Rfc') != cfdi.rfc_receptor):
            raise ValueError('El XML no coincide con el registro fiscal.')
    except (ElementTree.ParseError, ValueError, ArithmeticError) as exc:
        raise ValidationError('El XML no coincide con UUID, moneda e importe del CFDI.') from exc
    return root


def _validar_sustitucion_cfdi(gasto, anterior, nuevo, xml_nuevo):
    if anterior.estatus.lower() != 'cancelado':
        raise ValidationError('El CFDI anterior debe estar cancelado.')
    if (anterior.rfc_emisor, anterior.rfc_receptor) != (nuevo.rfc_emisor, nuevo.rfc_receptor):
        raise ValidationError('La sustitución debe conservar al emisor y receptor del gasto.')
    _validar_identidad_cfdi_soporte(gasto, anterior)
    ns = {'cfdi': 'http://www.sat.gob.mx/cfd/4'}
    if xml_nuevo.tag == '{http://www.sat.gob.mx/cfd/3}Comprobante':
        ns['cfdi'] = 'http://www.sat.gob.mx/cfd/3'
    relaciones = xml_nuevo.findall("./cfdi:CfdiRelacionados[@TipoRelacion='04']/cfdi:CfdiRelacionado", ns)
    if [nodo.get('UUID', '').upper() for nodo in relaciones] != [anterior.uuid.upper()]:
        raise ValidationError('El CFDI vigente debe declarar una única relación 04 con el CFDI anterior.')
    if GastoOperativoMensual.objects.filter(cfdi_soporte=anterior).exclude(pk=gasto.pk).exists():
        raise ValidationError('El CFDI anterior respalda otro gasto; requiere conciliación.')


@transaction.atomic
def vincular_cfdi_soporte(gasto, cfdi, *, usuario, motivo, sustituye_id=None):
    from core.models import AuditLog

    gasto = GastoOperativoMensual.objects.select_for_update().get(pk=gasto.pk)
    if not can_manage_module(usuario, 'reportes'):
        raise PermissionDenied('Se requiere gestión de reportes para vincular el comprobante.')
    if not motivo.strip():
        raise ValidationError('Documenta la coincidencia de concepto, proveedor y periodo antes de vincular.')
    ids = [cfdi.pk] if sustituye_id is None else [cfdi.pk, sustituye_id]
    comprobantes = type(cfdi).objects.select_for_update().filter(pk__in=ids).order_by('pk')
    comprobantes = {comprobante.pk: comprobante for comprobante in comprobantes}
    cfdi = comprobantes.get(cfdi.pk)
    if cfdi is None:
        raise ValidationError('El CFDI indicado no existe.')
    xml_nuevo = validar_cfdi_soporte(gasto, cfdi)
    if GastoOperativoMensual.objects.filter(cfdi_soporte=cfdi).exclude(pk=gasto.pk).exists():
        raise ValidationError('Este CFDI ya respalda otro gasto; no duplicar el importe.')
    anterior = comprobantes.get(sustituye_id)
    if gasto.cfdi_soporte_id == cfdi.pk:
        if sustituye_id is not None and not AuditLog.objects.filter(
            model='reportes.GastoOperativoMensual', object_id=str(gasto.pk), action='UPDATE',
            payload__antes__cfdi_soporte_id=sustituye_id, payload__despues__cfdi_soporte_id=cfdi.pk,
        ).exists():
            raise ValidationError('La sustitución indicada no coincide con la auditoría del gasto.')
        return gasto
    if gasto.cfdi_soporte_id or sustituye_id is not None:
        if anterior is None or gasto.cfdi_soporte_id != anterior.pk:
            raise ValidationError('El CFDI a sustituir debe coincidir con el soporte actual del gasto.')
        _validar_sustitucion_cfdi(gasto, anterior, cfdi, xml_nuevo)
    antes = {'cfdi_soporte_id': gasto.cfdi_soporte_id}
    if anterior:
        antes['uuid'] = anterior.uuid
    gasto.cfdi_soporte = cfdi
    gasto.save(update_fields=['cfdi_soporte', 'actualizado_en'])
    AuditLog.objects.create(user=usuario, action='UPDATE', model='reportes.GastoOperativoMensual',
        object_id=str(gasto.pk), payload={'antes': antes,
            'despues': {'cfdi_soporte_id': cfdi.pk}, 'uuid': cfdi.uuid, 'motivo': motivo})
    return gasto


def usuario_puede_capturar_area(usuario, area: AreaPresupuesto) -> bool:
    if not getattr(usuario, "is_authenticated", False):
        return False
    if can_manage_module(usuario, "reportes"):
        return True
    return AreaPresupuestoResponsable.objects.filter(
        area=area,
        usuario=usuario,
        puede_capturar=True,
    ).exists()


def _autorizar_area(usuario, area: AreaPresupuesto) -> None:
    if not usuario_puede_capturar_area(usuario, area):
        raise PermissionDenied("No eres responsable de esta área de presupuesto.")


def _monto(valor) -> Decimal:
    try:
        monto = Decimal(str(valor)).quantize(CENTAVO, rounding=ROUND_HALF_UP)
    except Exception as exc:  # noqa: BLE001
        raise ValidationError("Captura un monto válido.") from exc
    if monto <= 0:
        raise ValidationError("El monto debe ser mayor que cero.")
    return monto


def _validar_clasificacion(*, area, rubro, condicion_pago, tipo_credito, plazo_cantidad, plazo_unidad, numero_parcialidades):
    if rubro.area_id != area.id:
        raise ValidationError("El rubro no pertenece al área seleccionada.")
    if condicion_pago == ObligacionGasto.CONDICION_CONTADO:
        return "", None, "", 1
    if condicion_pago != ObligacionGasto.CONDICION_CREDITO:
        raise ValidationError("Selecciona si la compra fue de contado o a crédito.")
    if tipo_credito not in {ObligacionGasto.CREDITO_UNICO, ObligacionGasto.CREDITO_DIFERIDO}:
        raise ValidationError("Selecciona el tipo de crédito.")
    if not plazo_cantidad or int(plazo_cantidad) < 1:
        raise ValidationError("Indica el plazo del crédito.")
    if plazo_unidad not in {ObligacionGasto.PLAZO_DIAS, ObligacionGasto.PLAZO_MESES}:
        raise ValidationError("Indica si el plazo está expresado en días o meses.")
    parcialidades = int(numero_parcialidades or 1)
    if tipo_credito == ObligacionGasto.CREDITO_DIFERIDO and parcialidades < 2:
        raise ValidationError("Un crédito diferido debe tener al menos dos parcialidades.")
    if tipo_credito == ObligacionGasto.CREDITO_UNICO:
        parcialidades = 1
    return tipo_credito, int(plazo_cantidad), plazo_unidad, parcialidades


def _regla_gasto_coincide(regla, *, centro_costo, categoria_gasto) -> bool:
    if regla.categoria_gasto_id != categoria_gasto.id:
        return False
    if regla.centro_costo_id:
        return regla.centro_costo_id == centro_costo.id
    centro_tipo = (regla.filtros or {}).get("centro_tipo")
    if centro_tipo and centro_tipo != centro_costo.tipo:
        return False
    sucursal = regla.sucursal_efectiva()
    return sucursal is None or sucursal.id == centro_costo.sucursal_id


def _asegurar_fuente_rubro(*, rubro, centro_costo, categoria_gasto, periodo=None) -> None:
    reglas = list(rubro.reglas_fuente.filter(activa=True).exclude(tipo_fuente=ReglaFuenteRubro.FUENTE_MANUAL))
    if any(regla.tipo_fuente == ReglaFuenteRubro.FUENTE_OBLIGACION_GASTO for regla in reglas):
        return
    reglas_gasto = [
        regla for regla in reglas if regla.tipo_fuente == ReglaFuenteRubro.FUENTE_GASTO_OPERATIVO
    ]
    otras = [
        regla
        for regla in reglas
        if regla.tipo_fuente
        not in {ReglaFuenteRubro.FUENTE_GASTO_OPERATIVO, ReglaFuenteRubro.FUENTE_OBLIGACION_GASTO}
    ]
    if otras:
        raise ValidationError(
            "Este rubro ya se llena desde otra fuente automática; registra el gasto en su módulo de origen."
        )
    if reglas_gasto:
        if not any(
            _regla_gasto_coincide(
                regla, centro_costo=centro_costo, categoria_gasto=categoria_gasto
            )
            for regla in reglas_gasto
        ):
            raise ValidationError(
                "La categoría o el centro de costo no coincide con la fuente configurada para este rubro."
            )
        return
    # filtros["desde"] ancla la vigencia al periodo de la obligación;
    # sin él, _asignar_cobertura rechaza el real histórico cuando actualizado_en
    # cae después del mes objetivo ("Sin historia verificable").
    filtros = {"desde": periodo.isoformat()} if periodo is not None else {}
    ReglaFuenteRubro.objects.create(
        rubro=rubro,
        tipo_fuente=ReglaFuenteRubro.FUENTE_OBLIGACION_GASTO,
        origen=ReglaFuenteRubro.ORIGEN_ADMIN,
        notas="Fuente creada al habilitar captura estructurada de obligaciones.",
        filtros=filtros,
    )


def _sumar_meses(fecha: date, meses: int) -> date:
    indice = fecha.month - 1 + meses
    anio = fecha.year + indice // 12
    mes = indice % 12 + 1
    dia = min(fecha.day, calendar.monthrange(anio, mes)[1])
    return date(anio, mes, dia)


def _fecha_parcialidad(obligacion: ObligacionGasto, indice: int) -> date:
    if indice == 0:
        return obligacion.fecha_vencimiento
    cantidad = int(obligacion.plazo_cantidad or obligacion.numero_parcialidades)
    paso = max(1, cantidad // obligacion.numero_parcialidades)
    if obligacion.plazo_unidad == ObligacionGasto.PLAZO_MESES:
        return _sumar_meses(obligacion.fecha_vencimiento, paso * indice)
    return obligacion.fecha_vencimiento + timedelta(days=paso * indice)


def _crear_parcialidades(obligacion: ObligacionGasto) -> None:
    if not (
        obligacion.condicion_pago == ObligacionGasto.CONDICION_CREDITO
        and obligacion.tipo_credito == ObligacionGasto.CREDITO_DIFERIDO
    ):
        return
    base = (obligacion.monto_reconocido / obligacion.numero_parcialidades).quantize(
        CENTAVO, rounding=ROUND_HALF_UP
    )
    acumulado = Decimal("0.00")
    filas = []
    for indice in range(obligacion.numero_parcialidades):
        monto = base
        if indice == obligacion.numero_parcialidades - 1:
            monto = obligacion.monto_reconocido - acumulado
        acumulado += monto
        filas.append(
            ParcialidadObligacionGasto(
                obligacion=obligacion,
                numero=indice + 1,
                fecha_vencimiento=_fecha_parcialidad(obligacion, indice),
                monto=monto,
            )
        )
    ParcialidadObligacionGasto.objects.bulk_create(filas)


def _reconocer_gasto(obligacion: ObligacionGasto, *, cobertura_mes_inicio=None,
                     cobertura_mes_fin=None) -> GastoOperativoMensual:
    gasto = GastoOperativoMensual.objects.create(
        periodo=obligacion.periodo,
        centro_costo=obligacion.centro_costo,
        categoria_gasto=obligacion.categoria_gasto,
        external_key=f"OBLIGACION-GASTO-{obligacion.pk}",
        monto=obligacion.monto_reconocido,
        tipo_dato=GastoOperativoMensual.TIPO_DATO_REAL,
        fuente=GastoOperativoMensual.FUENTE_MANUAL,
        comentario=f"{obligacion.concepto} · obligación #{obligacion.pk}",
        archivo_soporte=obligacion.archivo_soporte,
        capturado_por=obligacion.creado_por,
        cobertura_mes_inicio=cobertura_mes_inicio,
        cobertura_mes_fin=cobertura_mes_fin,
    )
    obligacion.gasto_operativo = gasto
    obligacion.save(update_fields=["gasto_operativo", "actualizado_en"])
    return gasto


def _crear_obligacion(*, usuario, origen, area, rubro, centro_costo, categoria_gasto, concepto, periodo,
                      fecha_gasto, fecha_vencimiento, monto, proveedor="", condicion_pago=ObligacionGasto.CONDICION_CONTADO,
                      metodo_pago_previsto="", tipo_credito="", plazo_cantidad=None, plazo_unidad="",
                      numero_parcialidades=1, gasto_recurrente=None, version_recurrente=None,
                      archivo_soporte="", notas="", cobertura_mes_inicio=None,
                      cobertura_mes_fin=None) -> ObligacionGasto:
    _autorizar_area(usuario, area)
    GastoOperativoMensual(
        cobertura_mes_inicio=cobertura_mes_inicio, cobertura_mes_fin=cobertura_mes_fin,
    ).clean()
    tipo_credito, plazo_cantidad, plazo_unidad, numero_parcialidades = _validar_clasificacion(
        area=area,
        rubro=rubro,
        condicion_pago=condicion_pago,
        tipo_credito=tipo_credito,
        plazo_cantidad=plazo_cantidad,
        plazo_unidad=plazo_unidad,
        numero_parcialidades=numero_parcialidades,
    )
    if not concepto.strip():
        raise ValidationError("Escribe el concepto del gasto.")
    if fecha_vencimiento < fecha_gasto:
        raise ValidationError("La fecha de vencimiento no puede ser anterior a la fecha del gasto.")
    _asegurar_fuente_rubro(
        rubro=rubro,
        centro_costo=centro_costo,
        categoria_gasto=categoria_gasto,
        periodo=periodo.replace(day=1),
    )
    obligacion = ObligacionGasto.objects.create(
        origen=origen,
        gasto_recurrente=gasto_recurrente,
        version_recurrente=version_recurrente,
        area=area,
        rubro=rubro,
        centro_costo=centro_costo,
        categoria_gasto=categoria_gasto,
        concepto=concepto.strip(),
        proveedor=proveedor.strip(),
        periodo=periodo.replace(day=1),
        fecha_gasto=fecha_gasto,
        fecha_vencimiento=fecha_vencimiento,
        monto_reconocido=_monto(monto),
        condicion_pago=condicion_pago,
        metodo_pago_previsto=metodo_pago_previsto,
        tipo_credito=tipo_credito,
        plazo_cantidad=plazo_cantidad,
        plazo_unidad=plazo_unidad,
        numero_parcialidades=numero_parcialidades,
        archivo_soporte=archivo_soporte,
        notas=notas,
        creado_por=usuario,
    )
    _crear_parcialidades(obligacion)
    _reconocer_gasto(
        obligacion, cobertura_mes_inicio=cobertura_mes_inicio, cobertura_mes_fin=cobertura_mes_fin,
    )
    return obligacion


@transaction.atomic
def crear_gasto_variable(**kwargs) -> ObligacionGasto:
    return _crear_obligacion(origen=ObligacionGasto.ORIGEN_VARIABLE, **kwargs)


@transaction.atomic
def crear_gasto_recurrente(*, usuario, area, rubro, centro_costo, categoria_gasto, concepto,
                           vigencia_inicio, monto, dia_vencimiento, condicion_pago,
                           metodo_pago_previsto="", proveedor="", tipo_credito="",
                           plazo_cantidad=None, plazo_unidad="", numero_parcialidades=1,
                           motivo="", periodicidad_meses=1, archivo_soporte="") -> GastoRecurrente:
    _autorizar_area(usuario, area)
    periodicidad_meses = _validar_periodicidad(periodicidad_meses)
    _validar_inicio_ciclo(vigencia_inicio, periodicidad_meses)
    tipo_credito, plazo_cantidad, plazo_unidad, numero_parcialidades = _validar_clasificacion(
        area=area,
        rubro=rubro,
        condicion_pago=condicion_pago,
        tipo_credito=tipo_credito,
        plazo_cantidad=plazo_cantidad,
        plazo_unidad=plazo_unidad,
        numero_parcialidades=numero_parcialidades,
    )
    if not 1 <= int(dia_vencimiento) <= 31:
        raise ValidationError("El día de vencimiento debe estar entre 1 y 31.")
    if not concepto.strip():
        raise ValidationError("Escribe el concepto del gasto fijo.")
    recurrente = GastoRecurrente.objects.create(
        area=area,
        rubro=rubro,
        centro_costo=centro_costo,
        categoria_gasto=categoria_gasto,
        concepto=concepto.strip(),
        proveedor=proveedor.strip(),
        creado_por=usuario,
    )
    GastoRecurrenteVersion.objects.create(
        gasto_recurrente=recurrente,
        vigencia_inicio=vigencia_inicio,
        periodicidad_meses=periodicidad_meses,
        monto=_monto(monto),
        dia_vencimiento=int(dia_vencimiento),
        condicion_pago=condicion_pago,
        metodo_pago_previsto=metodo_pago_previsto,
        tipo_credito=tipo_credito,
        plazo_cantidad=plazo_cantidad,
        plazo_unidad=plazo_unidad,
        numero_parcialidades=numero_parcialidades,
        motivo=motivo.strip(),
        archivo_soporte=archivo_soporte.strip(),
        creado_por=usuario,
    )
    return recurrente


@transaction.atomic
def editar_gasto_recurrente(*, usuario, recurrente, vigencia_inicio, monto, dia_vencimiento,
                            condicion_pago, metodo_pago_previsto="", tipo_credito="",
                            plazo_cantidad=None, plazo_unidad="", numero_parcialidades=1,
                            motivo="", periodicidad_meses=None, archivo_soporte="") -> GastoRecurrenteVersion:
    _autorizar_area(usuario, recurrente.area)
    GastoRecurrente.objects.select_for_update().get(pk=recurrente.pk)
    if not motivo.strip():
        raise ValidationError("Explica el motivo de la modificación.")
    if not 1 <= int(dia_vencimiento) <= 31:
        raise ValidationError("El día de vencimiento debe estar entre 1 y 31.")
    actual = (
        GastoRecurrenteVersion.objects.select_for_update()
        .filter(gasto_recurrente=recurrente, vigencia_fin__isnull=True)
        .order_by("-vigencia_inicio", "-id")
        .first()
    )
    if actual is None:
        raise ValidationError("El gasto fijo no tiene una versión vigente.")
    periodicidad_meses = _validar_periodicidad(
        actual.periodicidad_meses if periodicidad_meses is None else periodicidad_meses
    )
    _validar_inicio_ciclo(vigencia_inicio, periodicidad_meses)
    if vigencia_inicio <= actual.vigencia_inicio:
        raise ValidationError("La nueva vigencia debe ser posterior a la versión actual.")
    meses_desde_inicio = (vigencia_inicio.year - actual.vigencia_inicio.year) * 12 + vigencia_inicio.month - actual.vigencia_inicio.month
    if actual.periodicidad_meses > 1 and (
        vigencia_inicio.day != 1 or meses_desde_inicio % actual.periodicidad_meses
    ):
        raise ValidationError(
            "La nueva vigencia no puede cortar un ciclo de "
            f"{actual.periodicidad_meses} meses de la versión anterior."
        )
    _validar_cobertura_sin_solapamiento(recurrente, vigencia_inicio.replace(day=1))
    tipo_credito, plazo_cantidad, plazo_unidad, numero_parcialidades = _validar_clasificacion(
        area=recurrente.area,
        rubro=recurrente.rubro,
        condicion_pago=condicion_pago,
        tipo_credito=tipo_credito,
        plazo_cantidad=plazo_cantidad,
        plazo_unidad=plazo_unidad,
        numero_parcialidades=numero_parcialidades,
    )
    actual.vigencia_fin = vigencia_inicio - timedelta(days=1)
    actual.save(update_fields=["vigencia_fin"])
    return GastoRecurrenteVersion.objects.create(
        gasto_recurrente=recurrente,
        vigencia_inicio=vigencia_inicio,
        periodicidad_meses=periodicidad_meses,
        monto=_monto(monto),
        dia_vencimiento=int(dia_vencimiento),
        condicion_pago=condicion_pago,
        metodo_pago_previsto=metodo_pago_previsto,
        tipo_credito=tipo_credito,
        plazo_cantidad=plazo_cantidad,
        plazo_unidad=plazo_unidad,
        numero_parcialidades=numero_parcialidades,
        motivo=motivo.strip(),
        archivo_soporte=archivo_soporte.strip(),
        creado_por=usuario,
    )


def _validar_periodicidad(valor):
    permitidas = {str(v) for v in GastoRecurrenteVersion.PERIODICIDADES}
    if str(valor) not in permitidas:
        etiquetas = ", ".join(
            label.lower() for _, label in GastoRecurrenteVersion.PERIODICIDAD_CHOICES
        )
        raise ValidationError(f"La periodicidad debe ser {etiquetas}.")
    return int(valor)


def _validar_inicio_ciclo(vigencia_inicio, periodicidad_meses):
    # Un ciclo de varios meses se factura por mes completo: si arranca a media
    # cobertura no hay forma de saber qué periodo cubre el cargo.
    if periodicidad_meses > 1 and vigencia_inicio.day != 1:
        raise ValidationError(
            "Una vigencia de más de un mes debe comenzar el primer día del mes de cobertura."
        )


def _validar_cobertura_sin_solapamiento(recurrente, inicio, fin=None):
    fin = fin or inicio
    obligaciones = ObligacionGasto.objects.filter(gasto_recurrente=recurrente).exclude(
        estado=ObligacionGasto.ESTADO_CANCELADO,
    ).select_related("gasto_operativo", "version_recurrente")
    for obligacion in obligaciones:
        gasto = obligacion.gasto_operativo
        cobertura_inicio = gasto.cobertura_mes_inicio if gasto else None
        cobertura_fin = gasto.cobertura_mes_fin if gasto else None
        cobertura_inicio = cobertura_inicio or obligacion.periodo
        if cobertura_fin is None:
            frecuencia = obligacion.version_recurrente.periodicidad_meses if obligacion.version_recurrente else 1
            indice = cobertura_inicio.year * 12 + cobertura_inicio.month - 1 + frecuencia - 1
            cobertura_fin = date(indice // 12, indice % 12 + 1, 1)
        if cobertura_inicio <= fin and inicio <= cobertura_fin:
            raise ValidationError(
                f"La obligación #{obligacion.pk} ya cubre ese mes. No se solapan cargos ni se alteran pagos existentes."
            )


@transaction.atomic
def generar_obligacion_recurrente(*, usuario, recurrente: GastoRecurrente, periodo: date):
    _autorizar_area(usuario, recurrente.area)
    GastoRecurrente.objects.select_for_update().get(pk=recurrente.pk)
    periodo = periodo.replace(day=1)
    existente = ObligacionGasto.objects.filter(gasto_recurrente=recurrente, periodo=periodo).first()
    if existente:
        return existente, False
    # Una captura real sin obligación también llega a Rentabilidad aunque su regla esté inactiva.
    previas = GastoOperativoMensual.objects.filter(
        centro_costo_id=recurrente.centro_costo_id,
        categoria_gasto_id=recurrente.categoria_gasto_id,
        periodo=periodo, tipo_dato=GastoOperativoMensual.TIPO_DATO_REAL,
        es_estimado=False, obligacion_gasto__isnull=True,
    )
    if previas.exists():
        raise ValidationError(
            "Ya existe una captura real de esta categoría, centro y mes sin enlazar. "
            "Concíliala con el contrato antes de generar otra obligación."
        )
    version = (
        recurrente.versiones.filter(vigencia_inicio__lte=periodo)
        .filter(models.Q(vigencia_fin__isnull=True) | models.Q(vigencia_fin__gte=periodo))
        .order_by("-vigencia_inicio")
        .first()
    )
    if version is None:
        raise ValidationError("No existe una versión vigente para el periodo solicitado.")
    meses = (periodo.year - version.vigencia_inicio.year) * 12 + periodo.month - version.vigencia_inicio.month
    if meses % version.periodicidad_meses:
        raise ValidationError(
            f"Este mes está cubierto por el ciclo de {version.periodicidad_meses} meses "
            "anterior; no genera otro cargo."
        )
    siguiente = periodo.year * 12 + periodo.month - 1 + version.periodicidad_meses - 1
    cobertura_fin = date(siguiente // 12, siguiente % 12 + 1, 1)
    _validar_cobertura_sin_solapamiento(recurrente, periodo, cobertura_fin)
    dia = min(version.dia_vencimiento, calendar.monthrange(periodo.year, periodo.month)[1])
    obligacion = _crear_obligacion(
        usuario=usuario,
        origen=ObligacionGasto.ORIGEN_RECURRENTE,
        gasto_recurrente=recurrente,
        version_recurrente=version,
        area=recurrente.area,
        rubro=recurrente.rubro,
        centro_costo=recurrente.centro_costo,
        categoria_gasto=recurrente.categoria_gasto,
        concepto=recurrente.concepto,
        proveedor=recurrente.proveedor,
        periodo=periodo,
        fecha_gasto=periodo,
        fecha_vencimiento=date(periodo.year, periodo.month, dia),
        monto=version.monto,
        condicion_pago=version.condicion_pago,
        metodo_pago_previsto=version.metodo_pago_previsto,
        tipo_credito=version.tipo_credito,
        plazo_cantidad=version.plazo_cantidad,
        plazo_unidad=version.plazo_unidad,
        numero_parcialidades=version.numero_parcialidades,
        cobertura_mes_inicio=periodo,
        cobertura_mes_fin=cobertura_fin,
        archivo_soporte=version.archivo_soporte,
    )
    return obligacion, True


@transaction.atomic
def registrar_pago(*, usuario, obligacion: ObligacionGasto, fecha_pago: date, monto,
                   metodo_pago: str, referencia="", notas="", parcialidad=None) -> PagoObligacionGasto:
    _autorizar_area(usuario, obligacion.area)
    obligacion = ObligacionGasto.objects.select_for_update().get(pk=obligacion.pk)
    if obligacion.estado == ObligacionGasto.ESTADO_CANCELADO:
        raise ValidationError("No se puede pagar una obligación cancelada.")
    monto = _monto(monto)
    if monto > obligacion.saldo_pendiente:
        raise ValidationError("El pago excede el saldo pendiente.")
    if metodo_pago not in dict(PagoObligacionGasto.METODO_CHOICES):
        raise ValidationError("Selecciona un medio de pago válido.")
    pago = PagoObligacionGasto.objects.create(
        obligacion=obligacion,
        parcialidad=parcialidad,
        fecha_pago=fecha_pago,
        monto=monto,
        metodo_pago=metodo_pago,
        referencia=referencia.strip(),
        notas=notas.strip(),
        registrado_por=usuario,
    )
    saldo = obligacion.monto_reconocido - obligacion.total_pagado
    obligacion.estado = ObligacionGasto.ESTADO_PAGADO if saldo <= 0 else ObligacionGasto.ESTADO_PARCIAL
    obligacion.save(update_fields=["estado", "actualizado_en"])
    return pago
