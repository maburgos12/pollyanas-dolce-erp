"""Base identificada y sensibilidad de ingresos; ninguna operación persiste datos."""
from calendar import monthrange
from datetime import date
from decimal import Decimal
import hashlib
import json

from django.core.serializers.json import DjangoJSONEncoder
from django.db.models import Q

from core.models import Sucursal
from reportes.models import (LineaPresupuestoMensual, ProductoCostoOperativoMensual,
                             ProductoSucursalContribucionMensual)
from .services_resultado import ventas_para_costeo

ZERO = Decimal('0')
CONTRATO = 'sensibilidad-ingresos-v1'
AREAS = {'ventas': 'Ventas', 'produccion': 'Producción', 'resultados': 'Resultados',
         'administracion': 'Administración', 'logistica': 'Logística', 'nomina': 'Nómina (control)',
         'gastos-venta': 'Gastos de venta', 'capex': 'Capex (inversión)'}
BLOQUEO = ('Contribución, utilidad, equilibrio y ahorro de personal no calculables: falta '
           'clasificación documentada variable/fijo, capacidad y cobertura completa. '
           'Fabricación y gastos asignados no son costo variable. Las medidas de gasto '
           'requieren gasto identificado, método, fecha efectiva y costo de transición.')


def leer_base(periodo, sucursal_id=None, version='ORIGINAL'):
    """Conserva SKU/presentación, receta e identidad histórica; nunca busca otro año."""
    fin = date(periodo.year, periodo.month, monthrange(periodo.year, periodo.month)[1])
    ventas = ventas_para_costeo(periodo, fin)
    if sucursal_id is not None:
        ventas = ventas.filter(sucursal_historica_id=sucursal_id)
    catalogo = list(Sucursal.objects.order_by('pk').values_list('pk', 'nombre', 'activa'))
    sucursales = {pk: nombre for pk, nombre, activa in catalogo}
    costos = {c.receta_id: c for c in ProductoCostoOperativoMensual.objects.filter(periodo=periodo)}
    contribuciones = ProductoSucursalContribucionMensual.objects.filter(periodo=periodo)
    if sucursal_id is not None:
        contribuciones = contribuciones.filter(sucursal_id=sucursal_id)
    contribuciones = list(contribuciones.order_by('pk').values('id', 'receta_id', 'sucursal_id', 'actualizado_en'))
    grupos = {}
    campos = ('id', 'sale_date', 'sucursal_historica_id', 'receta_id', 'product_id',
              'product__sku', 'product__name', 'gross_amount', 'tax_amount', 'discount_amount', 'quantity')
    fuente = ventas.model._meta.label
    disponibles = {f.name for f in ventas.model._meta.fields}
    campos += tuple(f for f in ('source_endpoint', 'source_kind', 'updated_at', 'actualizado_en') if f in disponibles)
    for venta in ventas.order_by('pk').values(*campos):
        identidad = (venta['sucursal_historica_id'], venta['product_id'], venta['product__sku'],
                     venta['product__name'], venta['receta_id'])
        # El nombre es descriptivo: un cambio de etiqueta no cambia la presentación.
        clave = hashlib.sha256(json.dumps((fuente, identidad[0], identidad[1], identidad[2], identidad[4])).encode()).hexdigest()[:24]
        fila = grupos.setdefault(clave, dict(clave=clave, sucursal_id=identidad[0],
            sucursal=sucursales.get(identidad[0], 'Sin identidad histórica confirmada'),
            producto_id=identidad[1], sku=identidad[2], producto=identidad[3], receta_id=identidad[4],
            venta_neta=ZERO, cantidad=ZERO, origen=fuente, origen_ids=[], origen_filas=[],
            corte=None, unidad='Unidad de presentación vendida (fuente ERP)', completa=True))
        fila['origen_ids'].append(venta['id'])
        fila['origen_filas'].append(venta)
        fila['corte'] = max(fila['corte'] or venta['sale_date'], venta['sale_date'])
        if any(venta[c] is None for c in ('gross_amount', 'tax_amount', 'discount_amount', 'quantity')):
            fila['completa'] = False
        else:
            fila['venta_neta'] += venta['gross_amount'] - venta['tax_amount'] - venta['discount_amount']
            fila['cantidad'] += venta['quantity']
    filas = list(grupos.values())
    for fila in filas:
        costo = costos.get(fila['receta_id'])
        metadata = costo.metadata if costo else {}
        guardrail = bool(metadata.get('guardrail_applied'))
        fila.update(costo_id=costo.pk if costo else None,
            costo_confiable=False,
            estado_costo=('NO_CONFIABLE_GUARDRAIL' if guardrail else
                          'REGISTRADO_SIN_ACREDITACION' if costo else 'SIN_COSTO'),
            motivo_costo=(metadata.get('guardrail_reason') or 'Guardrail aplicado') if guardrail else
                         ('Costo de fabricación registrado; cobertura de componentes sin acreditar' if costo else 'Sin costo documentado'),
            costo_fabricacion=costo.costo_fabricacion_unit if costo and not guardrail else None,
            costo_metadata=metadata,
            costo_actualizado=costo.actualizado_en if costo else None)
        if not fila['completa']:
            fila['venta_neta'] = fila['cantidad'] = None
        fila['simulable'] = (fila['completa'] and fila['sucursal_id'] is not None
                             and (fila['producto_id'] is not None or bool(fila['sku']))
                             and fila['cantidad'] > ZERO and fila['venta_neta'] >= ZERO)
        fila['precio_neto'] = fila['venta_neta'] / fila['cantidad'] if fila['simulable'] else None
    lineas_qs = LineaPresupuestoMensual.objects.filter(periodo=periodo, version=version,
        rubro__activo=True).select_related('rubro__area', 'rubro__sucursal')
    # Los centros corporativos permanecen sin asignación incluso al filtrar una sucursal.
    if sucursal_id is not None:
        lineas_qs = lineas_qs.filter(Q(rubro__sucursal_id=sucursal_id) | Q(rubro__sucursal__isnull=True))
    lineas = []
    for l in lineas_qs.order_by('pk'):
        meta = l.metadata or {}
        real_documentado = l.monto_real is not None and bool(l.fuente_real.strip())
        lineas.append(dict(id=l.pk, area=l.rubro.area.codigo, area_nombre=l.rubro.area.nombre,
            concepto=l.rubro.concepto, sucursal_id=l.rubro.sucursal_id,
            centro=l.rubro.sucursal.nombre if l.rubro.sucursal_id else 'Corporativo sin asignación',
            presupuesto=l.monto_presupuesto, real=l.monto_real if real_documentado else None,
            estado_real='Real documentado' if real_documentado else 'Desconocido / pendiente de fuente',
            fuente_real=l.fuente_real, fuente_presupuesto=meta.get('source_file', ''),
            referencia_presupuesto=meta.get('source', ''), actualizado=l.actualizado_en,
            es_control=l.rubro.area.codigo == 'nomina'))
    areas = {**AREAS, **{l['area']: l['area_nombre'] for l in lineas}}
    observados = {f['sucursal_id'] for f in filas} | {l['sucursal_id'] for l in lineas}
    centros = {None: 'Corporativo sin asignación'}
    centros.update({pk: nombre for pk, nombre, activa in catalogo
                    if (pk == sucursal_id if sucursal_id is not None else activa or pk in observados)})
    cobertura = []
    for key, nombre in areas.items():
        for sid, centro in centros.items():
            grupo = [l for l in lineas if l['area'] == key and l['sucursal_id'] == sid]
            cobertura.append(dict(area=key, nombre=nombre, sucursal_id=sid, centro=centro,
                                  lineas=len(grupo), reales=sum(l['real'] is not None for l in grupo)))
    base = dict(contrato=CONTRATO, periodo=periodo, hasta=fin, version=version,
                sucursal_id=sucursal_id, filas=filas, lineas=lineas, cobertura=cobertura,
                contribuciones=contribuciones, costos_operativos=len(costos), bloqueo=BLOQUEO)
    base['fingerprint'] = hashlib.sha256(json.dumps(base, cls=DjangoJSONEncoder,
        sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    return base


def simular(base, claves, precio_pct, volumen_pct):
    """Descompone precio + volumen (con interacción una sola vez); sólo Decimal."""
    if any(not isinstance(v, Decimal) or not v.is_finite() or v < -100 or v > 1000
           for v in (precio_pct, volumen_pct)):
        raise ValueError('Precio y volumen deben estar entre −100% y 1000%, con valores finitos.')
    if not claves or len(claves) != len(set(claves)):
        raise ValueError('Selecciona filas existentes sin duplicados.')
    filas = {f['clave']: f for f in base['filas']}
    if any(k not in filas or not filas[k]['simulable'] for k in claves):
        raise ValueError('La selección no pertenece a esta base o carece de cantidad/venta homogénea.')
    detalle = []
    for clave in claves:
        f = filas[clave]
        q0, venta0 = f['cantidad'], f['venta_neta']
        p0 = venta0 / q0
        factor_precio = 1 + precio_pct / 100
        factor_volumen = 1 + volumen_pct / 100
        p1 = p0 * factor_precio
        q1 = q0 * factor_volumen
        # La forma algebraica evita perder identidad al dividir netos entre tres unidades.
        venta1 = venta0 * factor_precio * factor_volumen
        detalle.append(dict(clave=clave, cantidad0=q0, cantidad1=q1, precio0=p0, precio1=p1,
            venta0=venta0, venta1=venta1, delta_venta=venta1 - venta0,
            efecto_precio=venta0 * (factor_precio - 1),
            efecto_volumen=venta0 * factor_precio * (factor_volumen - 1)))
    resultado = {key: sum((f[key] for f in detalle), ZERO) for key in
                 ('cantidad0', 'cantidad1', 'venta0', 'venta1', 'delta_venta', 'efecto_precio', 'efecto_volumen')}
    resultado.update(detalle=detalle, precio_pct=precio_pct, volumen_pct=volumen_pct,
                     contribucion=None, utilidad=None, equilibrio=None, ahorro_personal=None,
                     bloqueo=BLOQUEO, fingerprint=base['fingerprint'], contrato=CONTRATO)
    # Sólo la presentación lleva centavos; el efecto volumen absorbe su redondeo visual.
    centavo = Decimal('0.01')
    resultado['presentacion'] = {k: resultado[k].quantize(centavo) for k in
                                 ('venta0', 'venta1', 'efecto_precio')}
    presentacion = resultado['presentacion']
    presentacion['delta_venta'] = presentacion['venta1'] - presentacion['venta0']
    presentacion['efecto_volumen'] = presentacion['delta_venta'] - presentacion['efecto_precio']
    return resultado
