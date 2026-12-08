"""Base presupuestaria inmutable desde las partidas del ERP, sin libro externo."""
from datetime import date
from decimal import Decimal
import json

from django.core.exceptions import PermissionDenied, ValidationError
from django.db import transaction

from core.access import can_manage_module
from reportes.models import LineaPresupuestoMensual
from reportes.services_estado_resultados import clasificar_lineas_estado_resultados
from .services_historial import documento, digest
from .views_rentabilidad import _require_manage_rentabilidad

CONTRATO = 'presupuesto-erp-v1'
PROPIETARIO = 'Presupuesto nativo del ERP'


def validar_contenido(contenido, *, ejercicio, version):
    if (type(contenido) is not dict or set(contenido) != {'ejercicio', 'version', 'moneda', 'lineas'}
            or contenido['ejercicio'] != ejercicio or contenido['version'] != version
            or type(ejercicio) is not int or not 2000 <= ejercicio <= 2100
            or type(version) is not str or version not in dict(LineaPresupuestoMensual.VERSION_CHOICES)
            or contenido['moneda'] != 'MXN' or type(contenido['lineas']) is not list
            or not 1 <= len(contenido['lineas']) <= 10000):
        raise ValidationError('Base nativa inválida: revisa ejercicio, versión y partidas.')
    vistos = set()
    for fila in contenido['lineas']:
        if type(fila) is not dict or set(fila) != {'id', 'rubro_id', 'mes', 'fondo', 'presupuesto'}:
            raise ValidationError('Partida de base nativa incompleta o con campos desconocidos.')
        if (any(type(fila[k]) is not int or fila[k] <= 0 for k in ('id', 'rubro_id', 'mes'))
                or fila['mes'] > 12 or fila['id'] in vistos
                or type(fila['fondo']) is not str or fila['fondo'] not in {
                    'ingresos', 'costos', 'operacion', 'intereses', 'isr', 'capital',
                    'capex_equipo', 'capex_proyectos', 'gastos-venta', 'administracion', 'produccion', 'logistica'}):
            raise ValidationError('Identidad, mes o naturaleza inválidos en la base nativa.')
        from .services_historial import _decimal
        monto = _decimal(fila['presupuesto'])
        if monto != monto.quantize(Decimal('.01')) or abs(monto) >= Decimal('1e12'):
            raise ValidationError('Importe presupuestado fuera de precisión o límites.')
        vistos.add(fila['id'])
    if len(json.dumps(contenido).encode()) > 2_000_000:
        raise ValidationError('La base presupuestaria supera 2 MB.')


def leer_base(*, ejercicio, version):
    if type(ejercicio) is not int or not 2000 <= ejercicio <= 2100 or version not in dict(LineaPresupuestoMensual.VERSION_CHOICES):
        raise ValidationError('Selecciona un ejercicio y una versión válidos.')
    lineas = LineaPresupuestoMensual.objects.filter(
        periodo__year=ejercicio, version=version, rubro__activo=True,
    ).select_related('rubro', 'rubro__area').order_by('pk')
    contenido = documento(dict(ejercicio=ejercicio, version=version, moneda='MXN', lineas=[
        dict(id=l.pk, rubro_id=l.rubro_id, mes=l.periodo.month, fondo=fondo,
             presupuesto=format(l.monto_presupuesto, '.2f'))
        for l, fondo in clasificar_lineas_estado_resultados(lineas)]))
    validar_contenido(contenido, ejercicio=ejercicio, version=version)
    return contenido


def controles_mes(contenido, mes):
    fondos = {}
    for fila in contenido['lineas']:
        if fila['mes'] == mes:
            fondos[fila['fondo']] = fondos.get(fila['fondo'], Decimal('0')) + Decimal(fila['presupuesto'])
    ingreso, costo = fondos.get('ingresos'), fondos.get('costos')
    operacion = sum((fondos.get(k, Decimal('0')) for k in
                    ('operacion', 'gastos-venta', 'administracion', 'produccion', 'logistica')), Decimal('0'))
    return (ingreso, costo, None if ingreso is None or costo is None else ingreso - costo - operacion)


@transaction.atomic
def guardar_base(user, *, ejercicio, version, esperado):
    _require_manage_rentabilidad(user)
    if not can_manage_module(user, 'reportes'):
        raise PermissionDenied('Se requiere gestionar Reportes para aprobar una base presupuestaria.')
    if type(ejercicio) is not int or not 2000 <= ejercicio <= 2100 or version not in dict(LineaPresupuestoMensual.VERSION_CHOICES):
        raise ValidationError('Selecciona un ejercicio y una versión válidos.')
    from orquestacion.models import OrchestrationRule
    from reportes.models import RubroPresupuesto
    from .models import ReferenciaPresupuestoRentabilidad
    from .services_cierre_nativo import _bloquear
    OrchestrationRule.objects.select_for_update().filter(code='financial_month_close').first()
    for mes in range(1, 13):
        _bloquear(date(ejercicio, mes, 1), version)
    ids = LineaPresupuestoMensual.objects.filter(periodo__year=ejercicio, version=version).values('rubro_id')
    list(RubroPresupuesto.objects.select_for_update().filter(pk__in=ids).order_by('pk'))
    contenido = leer_base(ejercicio=ejercicio, version=version)
    firma = digest(contenido)
    if firma != esperado:
        raise ValidationError('SOURCE_CHANGED: revisa otra vez el presupuesto antes de aprobar la base.')
    referencia, creada = ReferenciaPresupuestoRentabilidad.objects.get_or_create(
        ejercicio=ejercicio, version=version, sha256=firma,
        defaults=dict(contrato=CONTRATO, propietario=PROPIETARIO, contenido=contenido, autor=user))
    if creada:
        from core.audit import log_event
        log_event(user, 'base_presupuesto_erp_aprobada', 'rentabilidad.ReferenciaPresupuestoRentabilidad',
            str(referencia.pk), {'ejercicio': ejercicio, 'version': version, 'sha256': firma})
    return referencia
