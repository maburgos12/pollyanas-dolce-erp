"""Imputación mensual de insumos recibidos por tiendas desde Point."""
from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal, ROUND_HALF_UP

from django.db.models import F, Q

from inventario.models import ConsumoInsumoMensual
from pos_bridge.models import PointTransferLine
from recetas.models import LineaReceta
from reportes.models import GastoOperativoMensual, LineaPresupuestoMensual
from reportes.services_rentabilidad_gastos import _fila

CONCEPTO = "Artículos para aseo y limpieza"
CATEGORIAS_LIMPIEZA = ("LIMPIEZA", "HIGIENE Y LIMPIEZA")
CONCEPTO_EMPAQUE_MATRIZ = "Caja Cheesecake Grande recibida en Matriz"
_INSUMO_CAJA_MATRIZ = 173
_RUBRO_EMPAQUE_MATRIZ = 1080
_PERIODOS_VERIFICADOS = {date(2026, 10, 1), date(2026, 11, 1)}
_CENTAVO = Decimal("0.01")


def _identidad(linea):
    return linea.origin_branch_id, linea.transfer_external_id, linea.detail_external_id


def _recepciones(periodo, sucursales_centrales, **insumos):
    return list(
        PointTransferLine.objects.filter(
            received_at__year=periodo.year, received_at__month=periodo.month,
            is_current_snapshot=True, is_received=True, is_cancelled=False,
            is_insumo=True, received_quantity__gt=0,
            **insumos,
        )
        .exclude(erp_destination_branch_id__in=sucursales_centrales)
        .exclude(erp_destination_branch_id=F("erp_origin_branch_id"))
        .only("id", "origin_branch_id", "erp_destination_branch_id", "transfer_external_id",
              "detail_external_id", "insumo_id", "received_quantity", "sent_quantity", "unit_cost")
        .order_by("id")
    )


def leer_limpieza_recibida(periodo, sucursales_centrales):
    """Calcula gasto por recepción verificable, sin repetir un gasto reconocido."""
    if periodo not in _PERIODOS_VERIFICADOS:
        return {"filas": [], "pendientes": []}

    lineas = _recepciones(periodo, sucursales_centrales, insumo__categoria__in=CATEGORIAS_LIMPIEZA)
    if not lineas:
        return {"filas": [], "pendientes": []}

    ids_insumos = {linea.insumo_id for linea in lineas}
    en_receta = set(LineaReceta.objects.filter(insumo_id__in=ids_insumos, cantidad__gt=0)
                    .values_list("insumo_id", flat=True))
    consumo_reconocido = set(ConsumoInsumoMensual.objects.filter(
        periodo=periodo, insumo_id__in=ids_insumos, costo_real__gt=0,
    ).exclude(alerta=ConsumoInsumoMensual.ALERTA_SIN_DATOS).values_list("insumo_id", flat=True))
    centros_con_gasto = set(
        GastoOperativoMensual.objects.filter(
            Q(periodo=periodo) | Q(cobertura_mes_inicio__lte=periodo, cobertura_mes_fin__gte=periodo),
            categoria_gasto__codigo="HIGIENE", tipo_dato=GastoOperativoMensual.TIPO_DATO_REAL,
            monto__gt=0,
        ).values_list("centro_costo__sucursal_id", flat=True)
    )
    centros_con_gasto.update(LineaPresupuestoMensual.objects.filter(
        periodo=periodo, version="ORIGINAL", rubro__activo=True, rubro__concepto__iexact=CONCEPTO,
        monto_real__gt=0,
    ).values_list("rubro__sucursal_id", flat=True))
    return _valorar_limpieza(lineas, periodo, en_receta | consumo_reconocido, centros_con_gasto)


def leer_empaque_matriz_recibido(periodo, sucursales_centrales):
    """Reconoce sólo las cajas 8058 del corte conciliado de Matriz."""
    if periodo not in _PERIODOS_VERIFICADOS:
        return {"filas": [], "pendientes": []}

    lineas = _recepciones(
        periodo, sucursales_centrales, insumo_id=_INSUMO_CAJA_MATRIZ,
        insumo__codigo_point="8058", insumo__tipo_item="EMPAQUE",
        erp_destination_branch__codigo="MATRIZ",
    )
    if not lineas:
        return {"filas": [], "pendientes": []}

    destinos = {l.erp_destination_branch_id for l in lineas}
    costo_en_producto = (
        LineaReceta.objects.filter(insumo_id=_INSUMO_CAJA_MATRIZ, cantidad__gt=0).exists()
        or ConsumoInsumoMensual.objects.filter(
            periodo=periodo, insumo_id=_INSUMO_CAJA_MATRIZ, costo_real__gt=0,
        ).exists()
    )
    otro_gasto = GastoOperativoMensual.objects.filter(
        Q(periodo=periodo) | Q(cobertura_mes_inicio__lte=periodo, cobertura_mes_fin__gte=periodo),
        Q(centro_costo__sucursal_id__in=destinos | sucursales_centrales)
        | Q(centro_costo__sucursal__isnull=True),
        Q(categoria_gasto__codigo="EMPAQUE") | Q(categoria_gasto__bucket="EMPAQUE_PROD"),
        tipo_dato=GastoOperativoMensual.TIPO_DATO_REAL,
        monto__gt=0,
    ).exists() or LineaPresupuestoMensual.objects.filter(
        periodo=periodo, version="ORIGINAL", rubro_id=_RUBRO_EMPAQUE_MATRIZ,
        rubro__sucursal_id__in=destinos, rubro__activo=True, monto_real__gt=0,
    ).exists()
    return _valorar_limpieza(
        lineas, periodo, {_INSUMO_CAJA_MATRIZ} if costo_en_producto else set(),
        destinos if otro_gasto else set(), concepto=CONCEPTO_EMPAQUE_MATRIZ,
    )


def _valorar_limpieza(lineas, periodo, insumos_reconocidos, centros_con_gasto, *, concepto=CONCEPTO):
    identidades = Counter(_identidad(linea) for linea in lineas)
    importes = defaultdict(Decimal)
    ids_recibidos = defaultdict(list)
    incidencias = defaultdict(list)

    for linea in lineas:
        destino = linea.erp_destination_branch_id
        identidad = _identidad(linea)
        if (destino is None or not all(identidad) or identidades[identidad] != 1
                or linea.received_quantity > linea.sent_quantity or linea.unit_cost <= 0):
            incidencias[destino].append((linea.pk, "RECEPCION_SIN_VALOR_UNICO"))
        elif linea.insumo_id in insumos_reconocidos or destino in centros_con_gasto or None in centros_con_gasto:
            incidencias[destino].append((linea.pk, "POSIBLE_COSTO_YA_RECONOCIDO"))
        else:
            importes[destino] += linea.received_quantity * linea.unit_cost
            ids_recibidos[destino].append(linea.pk)

    filas = []
    for destino, importe in sorted(importes.items()):
        monto = importe.quantize(_CENTAVO, rounding=ROUND_HALF_UP)
        fila = _fila(
            "POINT_TRANSFERENCIA", ids_recibidos[destino][0], sucursal_id=destino,
            area="gastos-venta", familia="otros", concepto=concepto,
            monto=monto, inicio=periodo, fin=periodo,
            soporte={"lineas_point": ids_recibidos[destino]},
        )
        filas.append({**fila, "monto_mensual": monto, "estado": "COMPLETO"})
    pendientes = []
    for destino, detalles in incidencias.items():
        fila = _fila(
            "POINT_TRANSFERENCIA", detalles[0][0], sucursal_id=destino,
            area="gastos-venta", familia="otros", concepto=concepto,
            inicio=periodo, fin=periodo, soporte={"incidencias_point": detalles},
        )
        pendientes.append({**fila, "detalle": "Recepción por verificar o costo posiblemente ya registrado."})
    return {"filas": filas, "pendientes": pendientes}


def acreditar_limpieza_en_cierre(filas, fondos, transferencias):
    """Enlaza el total de la sucursal a una sola partida sin repetir el real."""
    if not transferencias or not transferencias["filas"]:
        return
    por_destino = {f["sucursal_id"]: f for f in transferencias["filas"]}
    con_incidencias = {f["sucursal_id"] for f in transferencias["pendientes"]}
    partidas = defaultdict(list)
    for fila in filas:
        if fila["area"] == "gastos-venta" and fila["concepto"].strip().casefold() == CONCEPTO.casefold():
            partidas[fila["sucursal_id"]].append(fila)
    for destino, transferencia in por_destino.items():
        lineas = partidas[destino]
        if destino in con_incidencias or len(lineas) != 1:
            continue
        fila, = lineas
        if (fila["estado_real"] not in {"SIN_FUENTE", "SIN_DATOS_FUENTE"}
                or fila["real_observado"] is not None or fila["real_documentado"] is not None
                or fila["enlaces_reales"] or fila["pendientes_fuentes"]):
            continue
        monto = transferencia["monto_mensual"]
        fila["real_documentado"] = monto
        fila["estado_real"] = "REGISTRADO_CON_FUENTE"
        fila["evidencia_integral"] = {"tipo": "POINT_TRANSFERENCIA", **transferencia["soporte"]}
        fondo = fondos[fila["clave"]]
        fondo["reales_pendientes"] -= 1
        fondo["reales_documentados"] += 1
        fondo["real_documentado"] = (fondo["real_documentado"] or Decimal("0")) + monto
        if fondo["real_erp"] is not None:
            fondo["diferencia_real_erp"] = fondo["real_documentado"] - fondo["real_erp"]
