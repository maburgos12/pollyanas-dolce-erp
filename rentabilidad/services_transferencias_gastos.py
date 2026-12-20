"""Imputación mensual de insumos de limpieza recibidos por tiendas desde Point."""
from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal, ROUND_HALF_UP

from django.db.models import F, Q

from inventario.models import ConsumoInsumoMensual
from logistica.models import RutaCargaChecklistLinea, RutaEntrega
from pos_bridge.models import PointTransferLine
from recetas.models import LineaReceta
from reportes.models import GastoOperativoMensual, LineaPresupuestoMensual
from reportes.services_rentabilidad_gastos import _fila

CONCEPTO = "Artículos para aseo y limpieza"
CATEGORIAS_LIMPIEZA = ("LIMPIEZA", "HIGIENE Y LIMPIEZA")
CONCEPTO_EMPAQUE_MATRIZ = "Caja Cheesecake Grande recibida en Matriz"
CONCEPTO_DOMO = "Domo 6 Bollos M2416 recibido en sucursal"
_INSUMO_CAJA_MATRIZ = 173
_RUBRO_EMPAQUE_MATRIZ = 1080
_INSUMO_DOMO_POINT = 426
_DOMOS_PARA_COTEJO = (192, _INSUMO_DOMO_POINT)
_PERIODOS_VERIFICADOS = {date(2026, 10, 1), date(2026, 11, 1)}
_CENTAVO = Decimal("0.01")


def _identidad(linea):
    return linea.origin_branch_id, linea.transfer_external_id, linea.detail_external_id


def _carga_conciliada_40019(linea, periodo):
    """Usa el despacho validado de Plaza Nío para el detalle con recepción duplicada."""
    if (
        periodo != date(2026, 10, 1)
        or (linea.transfer_external_id, linea.detail_external_id) != ("40019", "554514")
        or not linea.is_finalized
        or (linea.unit, linea.sent_quantity, linea.received_quantity) != ("GLI", 1, 2)
    ):
        return None

    return (
        RutaCargaChecklistLinea.objects.filter(
            pk=39996,
            checklist_id=222,
            checklist__ruta_id=225,
            checklist__ruta__estatus=RutaEntrega.ESTATUS_COMPLETADA,
            parada_id=1057,
            parada__ruta_id=225,
            point_transfer_line_id=linea.pk,
            transfer_external_id=linea.transfer_external_id,
            detail_external_id=linea.detail_external_id,
            source_hash=linea.source_hash,
            erp_origin_branch_id=linea.erp_origin_branch_id,
            erp_destination_branch_id=linea.erp_destination_branch_id,
            unit=linea.unit,
            cantidad_enviada_esperada=linea.sent_quantity,
            cantidad_cargada=linea.sent_quantity,
            estatus=RutaCargaChecklistLinea.ESTATUS_CARGADA,
            validado_por__isnull=False,
            validado_en__isnull=False,
            discrepancias__isnull=True,
        )
        .exclude(client_event_id__startswith="manual-carga-")
        .values("id", "checklist_id", "checklist__ruta_id", "cantidad_cargada")
        .first()
    )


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
              "detail_external_id", "insumo_id", "received_quantity", "sent_quantity", "unit_cost", "unit", "source_hash", "is_finalized")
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


def leer_empaque_matriz_recibido(periodo, sucursales_centrales, *, lineas_capturadas=()):
    """Reconoce sólo las cajas 8058 del corte conciliado de Matriz."""
    if periodo not in _PERIODOS_VERIFICADOS:
        return {"filas": [], "pendientes": []}

    lineas = _recepciones(
        periodo, sucursales_centrales, insumo_id=_INSUMO_CAJA_MATRIZ,
        insumo__codigo_point="8058", insumo__tipo_item="EMPAQUE",
        erp_destination_branch__codigo="MATRIZ",
    )
    return _valorar_empaques(
        [linea for linea in lineas if linea.pk not in lineas_capturadas],
        periodo, sucursales_centrales, CONCEPTO_EMPAQUE_MATRIZ,
        insumos_a_cotejar={_INSUMO_CAJA_MATRIZ}, filtro_rubro={"rubro_id": _RUBRO_EMPAQUE_MATRIZ},
    )


def leer_domo_recibido(periodo, sucursales_centrales, *, lineas_capturadas=()):
    """Imputa los detalles Point M2416; el homónimo sólo participa en la guarda."""
    if periodo not in _PERIODOS_VERIFICADOS:
        return {"filas": [], "pendientes": []}
    lineas = _recepciones(
        periodo, sucursales_centrales, insumo_id=_INSUMO_DOMO_POINT,
        insumo__codigo_point="M2416", insumo__tipo_item="EMPAQUE",
    )
    return _valorar_empaques(
        [linea for linea in lineas if linea.pk not in lineas_capturadas],
        periodo, sucursales_centrales, CONCEPTO_DOMO,
        insumos_a_cotejar=set(_DOMOS_PARA_COTEJO),
        filtro_rubro={"rubro__concepto__iexact": "Etiquetas, bolsas, cajas y empaques"},
        excluir_consumo_sin_datos=True,
    )


def _valorar_empaques(
    lineas, periodo, sucursales_centrales, concepto, *, insumos_a_cotejar, filtro_rubro,
    excluir_consumo_sin_datos=False,
):
    if not lineas:
        return {"filas": [], "pendientes": []}
    destinos = {linea.erp_destination_branch_id for linea in lineas}
    consumo = ConsumoInsumoMensual.objects.filter(
        periodo=periodo, costo_real__gt=0, insumo_id__in=insumos_a_cotejar,
    )
    if excluir_consumo_sin_datos:
        consumo = consumo.exclude(alerta=ConsumoInsumoMensual.ALERTA_SIN_DATOS)
    costo_en_producto = LineaReceta.objects.filter(cantidad__gt=0, insumo_id__in=insumos_a_cotejar).exists() or consumo.exists()
    otro_gasto = GastoOperativoMensual.objects.filter(
        Q(periodo=periodo) | Q(cobertura_mes_inicio__lte=periodo, cobertura_mes_fin__gte=periodo),
        Q(centro_costo__sucursal_id__in=destinos | sucursales_centrales)
        | Q(centro_costo__sucursal__isnull=True),
        Q(categoria_gasto__codigo="EMPAQUE") | Q(categoria_gasto__bucket="EMPAQUE_PROD"),
        tipo_dato=GastoOperativoMensual.TIPO_DATO_REAL,
        monto__gt=0,
    ).exists() or LineaPresupuestoMensual.objects.filter(
        periodo=periodo, version="ORIGINAL", rubro__sucursal_id__in=destinos,
        rubro__activo=True, monto_real__gt=0, **filtro_rubro,
    ).exists()
    return _valorar_limpieza(
        lineas, periodo, insumos_a_cotejar if costo_en_producto else set(),
        destinos if otro_gasto else set(), concepto=concepto,
    )


def _valorar_limpieza(lineas, periodo, insumos_reconocidos, centros_con_gasto, *, concepto=CONCEPTO):
    identidades = Counter(_identidad(linea) for linea in lineas)
    importes = defaultdict(Decimal)
    ids_recibidos = defaultdict(list)
    cargas_conciliadas = defaultdict(list)
    incidencias = defaultdict(list)

    for linea in lineas:
        destino = linea.erp_destination_branch_id
        identidad = _identidad(linea)
        if (destino is None or not all(identidad) or identidades[identidad] != 1
                or linea.unit_cost <= 0):
            incidencias[destino].append((linea.pk, "RECEPCION_SIN_VALOR_UNICO"))
            continue

        cantidad = linea.received_quantity
        carga = None
        if cantidad > linea.sent_quantity:
            carga = _carga_conciliada_40019(linea, periodo)
            if carga is None:
                incidencias[destino].append((linea.pk, "RECEPCION_SIN_VALOR_UNICO"))
                continue
            cantidad = carga["cantidad_cargada"]

        if linea.insumo_id in insumos_reconocidos or destino in centros_con_gasto or None in centros_con_gasto:
            incidencias[destino].append((linea.pk, "POSIBLE_COSTO_YA_RECONOCIDO"))
            continue

        importes[destino] += cantidad * linea.unit_cost
        ids_recibidos[destino].append(linea.pk)
        if carga is not None:
            cargas_conciliadas[destino].append({
                "linea_point_id": linea.pk,
                "folio": linea.transfer_external_id,
                "detalle": linea.detail_external_id,
                "linea_checklist_id": carga["id"],
                "checklist_id": carga["checklist_id"],
                "ruta_id": carga["checklist__ruta_id"],
                "unidad": linea.unit,
                "cantidad_recibida_point": str(linea.received_quantity),
                "cantidad_valorada": str(cantidad),
            })

    filas = []
    for destino, importe in sorted(importes.items()):
        monto = importe.quantize(_CENTAVO, rounding=ROUND_HALF_UP)
        soporte = {"lineas_point": ids_recibidos[destino]}
        if destino in cargas_conciliadas:
            soporte["cargas_conciliadas"] = cargas_conciliadas[destino]
        fila = _fila(
            "POINT_TRANSFERENCIA", ids_recibidos[destino][0], sucursal_id=destino,
            area="gastos-venta", familia="otros", concepto=concepto,
            monto=monto, inicio=periodo, fin=periodo,
            soporte=soporte,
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
    """Devuelve evidencia del real y enlaza el rubro cuando es inequívoco."""
    if not transferencias or not transferencias["filas"]:
        return []
    por_destino = {f["sucursal_id"]: f for f in transferencias["filas"]}
    con_incidencias = {f["sucursal_id"] for f in transferencias["pendientes"]}
    partidas = defaultdict(list)
    for fila in filas:
        if fila["area"] == "gastos-venta" and fila["concepto"].strip().casefold() == CONCEPTO.casefold():
            partidas[fila["sucursal_id"]].append(fila)
    evidencia = []
    for destino, transferencia in por_destino.items():
        prueba = {
            "sucursal_id": destino, "monto": transferencia["monto_mensual"],
            **transferencia["soporte"], "partida_id": None,
            "incidencia_pendiente": destino in con_incidencias,
        }
        evidencia.append(prueba)
        lineas = partidas[destino]
        if len(lineas) != 1:
            continue
        fila, = lineas
        if (fila["estado_real"] not in {"SIN_FUENTE", "SIN_DATOS_FUENTE"}
                or fila["real_observado"] is not None or fila["real_documentado"] is not None
                or fila.get("fuente_real") or fila["enlaces_reales"] or fila["pendientes_fuentes"]):
            continue
        prueba["partida_id"] = fila["id"]
        fila["evidencia_integral"] = {"tipo": "POINT_TRANSFERENCIA", **transferencia["soporte"]}
        if prueba["incidencia_pendiente"]:
            fila["evidencia_integral"].update(monto=prueba["monto"], incidencia_pendiente=True)
            continue
        monto = prueba["monto"]
        fila["real_documentado"] = monto
        fila["estado_real"] = "REGISTRADO_CON_FUENTE"
        fondo = fondos[fila["clave"]]
        fondo["reales_pendientes"] -= 1
        fondo["reales_documentados"] += 1
        fondo["real_documentado"] = (fondo["real_documentado"] or Decimal("0")) + monto
        if fondo["real_erp"] is not None:
            fondo["diferencia_real_erp"] = fondo["real_documentado"] - fondo["real_erp"]
    return evidencia
