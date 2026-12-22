"""
sucursales/views_rentabilidad.py

Vista principal del dashboard de rentabilidad.
URL: /sucursales/rentabilidad/
URL detalle: /sucursales/rentabilidad/<pk>/
URL API analizar: POST /sucursales/rentabilidad/<pk>/analizar/
"""

from django.shortcuts import render, get_object_or_404, redirect
from django.contrib.auth.decorators import login_required, permission_required
from django.core.exceptions import PermissionDenied
from django.http import JsonResponse
from django.views.decorators.http import require_POST
from django.db.models import Sum, Avg, Count, Q, Max
from django.utils import timezone
from datetime import date
from decimal import Decimal
import calendar

from .agente_rentabilidad import diagnostico_vigente
from .models_rentabilidad import SucursalRentabilidad, EstadoRentabilidad
from .services_costos import asignar_costos_filas
from .services_resultado import registros_del_mes, leer_cierre_conciliado, resumen_cierre_mensual, ventas_para_costeo
from reportes.sales_confidence import build_sales_confidence, reconcile_branch_sales, selected_sales_facts
from core.access import can_manage_rentabilidad, can_view_rentabilidad
from reportes.services_rentabilidad_mensual import (
    aplicar_costos_en_memoria, leer_costos_mensuales, costos_de_sucursal, ETIQUETAS,
    _sucursales_centrales,
)

# Palabras clave que identifican productos de tipo anticipo/pasivo
# (tarjetas de regalo, vales). Contablemente son un pasivo hasta redención,
# no una venta con margen normal. Se excluyen de alertas de "sin costo".
_ANTICIPO_KEYWORDS = ("tarjeta de regalo", "gift card", "vale de regalo", "e-gift")
_REVENTA_FISICA_KEYWORDS = ("dia de las madres", "día de las madres", "mothers day")


def _es_anticipo(nombre: str) -> bool:
    """Retorna True si el nombre del producto corresponde a un anticipo/pasivo."""
    lower = (nombre or "").lower()
    if any(kw in lower for kw in _REVENTA_FISICA_KEYWORDS):
        return False
    return any(kw in lower for kw in _ANTICIPO_KEYWORDS)


def _require_view_rentabilidad(user):
    if not can_view_rentabilidad(user):
        raise PermissionDenied("No tienes permisos para ver rentabilidad")


def _require_manage_rentabilidad(user):
    if not can_manage_rentabilidad(user):
        raise PermissionDenied("No tienes permisos para gestionar rentabilidad")


def _get_periodo(request):
    """Lee ?periodo=YYYY-MM o usa el último mes con datos."""
    param = request.GET.get("periodo")
    if param:
        try:
            year, month = map(int, param.split("-"))
            return date(year, month, 1)
        except (ValueError, AttributeError):
            pass
    ultimo = SucursalRentabilidad.objects.order_by("-periodo").first()
    if ultimo:
        return ultimo.periodo
    hoy = date.today()
    return hoy.replace(day=1)


def _colores_estado(estado):
    mapa = {
        EstadoRentabilidad.SUBSIDIADA:   {"bg": "#FEE2E2", "text": "#991B1B", "badge": "#EF4444"},
        EstadoRentabilidad.EQUILIBRIO:   {"bg": "#FEF9C3", "text": "#854D0E", "badge": "#EAB308"},
        EstadoRentabilidad.RECUPERACION: {"bg": "#DBEAFE", "text": "#1E3A5F", "badge": "#3B82F6"},
        EstadoRentabilidad.RENTABLE:     {"bg": "#DCFCE7", "text": "#14532D", "badge": "#22C55E"},
        EstadoRentabilidad.ESTRELLA:     {"bg": "#FEF3C7", "text": "#78350F", "badge": "#C9A84C"},
        EstadoRentabilidad.SIN_DATOS:    {"bg": "#F3F4F6", "text": "#6B7280", "badge": "#9CA3AF"},
    }
    return mapa.get(estado, mapa[EstadoRentabilidad.SIN_DATOS])


def _pct(numerador, denominador):
    if not denominador:
        return Decimal("0")
    return (Decimal(numerador or 0) / Decimal(denominador or 0) * Decimal("100")).quantize(Decimal("0.01"))


def _periodo_bounds(periodo):
    _, ultimo_dia = calendar.monthrange(periodo.year, periodo.month)
    return periodo, date(periodo.year, periodo.month, ultimo_dia)



def _build_productos_panel(periodo, fecha_inicio, fecha_fin):
    rows = list(ventas_para_costeo(fecha_inicio, fecha_fin).values(
        "product_id", "product__name", "product__category", "product__sku", "receta_id"
    ).annotate(venta=Sum("gross_amount") - Sum("tax_amount") - Sum("discount_amount"),
               neto=Sum("net_amount"), cantidad=Sum("quantity"), sucursales=Count("branch", distinct=True)))
    asignar_costos_filas(rows, periodo, fecha_fin, aplicar_componentes_incrementales=True)
    consolidated_rows = []
    incremental_rows = {}
    for row in rows:
        evidence = row["cost_evidence"]
        if evidence and evidence.get("treatment") == "INCREMENTAL_COMPONENTS":
            previous = incremental_rows.get(row["product_id"])
            if previous is not None:
                previous["cantidad"] += row["cantidad"] or Decimal("0")
                previous["venta"] += row["venta"] or Decimal("0")
                continue
            incremental_rows[row["product_id"]] = row
        consolidated_rows.append(row)

    productos = []
    costo_faltante = 0
    costo_faltante_reventa = 0
    costo_faltante_fabricado = 0
    costo_faltante_anticipo = 0  # tarjetas/vales: pasivo, no alerta de costo
    for row in consolidated_rows:
        cantidad = Decimal(row["cantidad"] or 0)
        venta = Decimal(row["venta"] or 0)
        costo_unitario = Decimal("0")
        tipo = "Sin clasificar"
        tiene_costo = False
        nombre_producto = row["product__name"] or "Producto sin nombre"
        es_anticipo = _es_anticipo(nombre_producto)

        evidence = row["cost_evidence"]
        if evidence:
            costo_unitario = evidence["cost"]
            tiene_costo = costo_unitario > 0 or bool(evidence.get("authorized"))
        tipo = "Anticipo" if es_anticipo else "Reventa" if row["cost_is_resale"] else "Fabricado"
        if evidence and evidence.get("treatment") == "INCREMENTAL_COMPONENTS":
            tipo = "Complemento incremental"
        if evidence and evidence.get("treatment") == "UNALLOCATED_SERVICE":
            tipo = "Servicio sin costo asignado"
            tiene_costo = False  # No presentar margen de servicio como si fuera gratuito.

        costo_total = (costo_unitario * cantidad).quantize(Decimal("0.01"))
        if evidence and evidence.get("treatment") == "INCREMENTAL_COMPONENTS":
            ventas_complemento = ventas_para_costeo(fecha_inicio, fecha_fin).filter(product_id=row["product_id"])
            if evidence.get("zero_net_only"):
                ventas_complemento = ventas_complemento.filter(receta_id=row["receta_id"])
            sucursales = list(ventas_complemento.values("sucursal_historica_id").annotate(cantidad=Sum("quantity")))
            row["sucursales"] = len(sucursales)
            costo_total = sum(((s["cantidad"] * costo_unitario).quantize(Decimal("0.01"))
                               for s in sucursales), Decimal("0"))
        utilidad = venta - costo_total if tiene_costo and not es_anticipo else None
        margen = _pct(utilidad, venta) if utilidad is not None and venta > 0 else None
        if not tiene_costo and venta > 0 and not (evidence and evidence.get("authorized")):
            costo_faltante += 1
            if es_anticipo:
                costo_faltante_anticipo += 1
                # Anticipos no se alertan como "sin costo de adquisición"
            elif tipo == "Reventa":
                costo_faltante_reventa += 1
            elif tipo == "Fabricado":
                costo_faltante_fabricado += 1
        productos.append({
            "nombre": nombre_producto,
            "categoria": row["product__category"] or "Sin categoría",
            "tipo": tipo,
            "es_anticipo": es_anticipo,
            "servicio_sin_costo_asignado": bool(evidence and evidence.get("treatment") == "UNALLOCATED_SERVICE"),
            "cantidad": cantidad,
            "venta": venta,
            "costo_unitario": costo_unitario,
            "costo_total": costo_total,
            "utilidad": utilidad,
            "margen": margen,
            "sucursales": row["sucursales"],
            "tiene_costo": tiene_costo,
        })

    return {
        "top_utilidad": sorted([row for row in productos if row["utilidad"] is not None], key=lambda row: row["utilidad"], reverse=True)[:12],
        "riesgo_margen": sorted(
            [row for row in productos if row["venta"] > 0 and not row["servicio_sin_costo_asignado"]],
            key=lambda row: (row["margen"] is not None, row["margen"] or Decimal("0"), -row["venta"]),
        )[:12],
        "costo_faltante": costo_faltante,
        "costo_faltante_reventa": costo_faltante_reventa,
        "costo_faltante_fabricado": costo_faltante_fabricado,
        "costo_faltante_anticipo": costo_faltante_anticipo,
        "productos_revisados": len(productos),
    }


def _build_gastos_panel(resultado, sucursal_ids):
    from collections import defaultdict
    from core.models import Sucursal

    por_categoria = defaultdict(lambda: {"total": Decimal("0"), "registros": 0})
    por_sucursal, pendientes, globales, previstos = [], [], [], []
    total_general, registros_general = Decimal("0"), 0
    total_previsto_general = Decimal("0")
    sucursal_ids = set(sucursal_ids)
    # Un mes futuro o una sucursal sin ventas/real queda fuera de
    # `registros_del_mes` y por tanto de `sucursal_ids`; su previsto (contrato
    # vigente sin recibo) sigue siendo visible aquí sin inventar ventas ni
    # costos reales: sólo se agrega para la lectura de previstos, no al total,
    # registros, categorías ni cobertura por sucursal (financieros).
    ids_con_previsto = {p["sucursal_id"] for p in resultado.get("previstos", []) if p.get("sucursal_id")}
    for sucursal in Sucursal.objects.filter(pk__in=sucursal_ids | ids_con_previsto):
        resumen = costos_de_sucursal(resultado, sucursal.pk)
        total_previsto_general += resumen["total_previsto"]
        for fila in resumen["previstos"]:
            previstos.append({**fila, "sucursal_nombre": sucursal.nombre})
        if sucursal.pk not in sucursal_ids:
            continue
        globales = resumen["pendientes_globales"]
        pendientes.extend(resumen["pendientes"])
        total_general += resumen["total"]
        registros_general += len(resumen["filas"])
        # Un centro central (CEDIS) no es tienda minorista: no aparece en la
        # tabla de cobertura por tienda ni exige familias de piso de venta,
        # pero su costo real y sus pendientes propios no se pierden: siguen
        # sumando al total, por categoría y a la lista de pendientes.
        if resumen["es_comercial"]:
            por_sucursal.append({
                "centro_costo__sucursal__nombre": sucursal.nombre, "total": resumen["total"],
                "registros": len(resumen["filas"]), "completo": resumen["completo"],
                "cobertura_pct": resumen["cobertura_pct"],
                "faltantes": resumen["familias_faltantes_display"],
                "previsto": resumen["total_previsto"],
            })
        for fila in resumen["filas"]:
            categoria = por_categoria[fila["familia"]]
            categoria.update(categoria_gasto__codigo=fila["familia"], categoria_gasto__nombre=ETIQUETAS[fila["familia"]])
            categoria["total"] += fila["monto_mensual"]
            categoria["registros"] += 1
    return {
        "total": total_general,
        "registros": registros_general,
        "por_categoria": sorted(por_categoria.values(), key=lambda f: f["total"], reverse=True),
        "por_sucursal": sorted(por_sucursal, key=lambda f: f["total"], reverse=True),
        "pendientes": pendientes + globales,
        "pendientes_globales": globales,
        # Previsto: contratos vigentes sin real que los sustituya; nunca se
        # suma al total confirmado ni al punto de equilibrio/utilidad.
        "previstos": sorted(previstos, key=lambda f: (f["sucursal_nombre"], f["familia"])),
        "total_previsto": total_previsto_general,
        "cobertura_pct": (
            int(round(sum(f["cobertura_pct"] for f in por_sucursal) / len(por_sucursal)))
            if por_sucursal else 0
        ),
        "completo": bool(por_sucursal) and all(f["completo"] for f in por_sucursal),
    }


def _build_alertas_panel(sucursales_data, productos_panel, gastos_panel, max_sale_date, periodo, centrales=None):
    alertas = []
    for item in sucursales_data:
        r = item["obj"]
        # Centros centrales (CEDIS) no tienen alertas comerciales de piso de venta.
        if item.get("es_central") or (centrales and r.sucursal_id in centrales):
            continue
        es_comercial = (getattr(r, "gastos_mensuales", None) or {}).get("es_comercial", True)
        if es_comercial and r.ventas_netas > 0 and r.gasto_fijo_total == 0:
            alertas.append({
                "nivel": "alto",
                "titulo": f"{r.sucursal.nombre}: sin gastos reales",
                "detalle": "Tiene ventas en el periodo, pero gasto fijo total en cero. Revisar captura/importación de gastos.",
            })
        if r.ventas_netas > 0 and r.porcentaje_margen_bruto < 40:
            alertas.append({
                "nivel": "alto",
                "titulo": f"{r.sucursal.nombre}: margen bruto bajo",
                "detalle": f"Margen bruto {r.porcentaje_margen_bruto}%. Revisar mezcla de venta, costos de producción/reventa y descuentos.",
            })
        if es_comercial and r.gasto_fijo_total > 0 and r.fuente_gastos_incompleta:
            faltan = ", ".join(r.gastos_faltantes_display) or "algunas fuentes"
            alertas.append({
                "nivel": "medio",
                "titulo": f"{r.sucursal.nombre}: gastos parciales ({r.cobertura_gastos_pct}% cargado)",
                "detalle": (
                    f"El punto de equilibrio y la utilidad se calculan solo con lo confirmado, "
                    f"así que el PE está subestimado. Falta: {faltan}."
                ),
            })
        if r.punto_equilibrio_mensual > 0 and r.porcentaje_avance_pe < 100:
            alertas.append({
                "nivel": "medio",
                "titulo": f"{r.sucursal.nombre}: debajo del punto de equilibrio",
                "detalle": f"Avance PE {r.porcentaje_avance_pe}%. Faltan ${r.brecha_pe.quantize(Decimal('0.01')):,.2f} aprox. para cubrir estructura fija.",
            })

    if productos_panel["costo_faltante_reventa"]:
        n = productos_panel["costo_faltante_reventa"]
        n_anticipo = productos_panel["costo_faltante_anticipo"]
        nota_anticipo = (
            f" ({n_anticipo} tarjeta{'s' if n_anticipo > 1 else ''} de regalo excluida{'s' if n_anticipo > 1 else ''} — son anticipos/pasivos)"
            if n_anticipo else ""
        )
        alertas.append({
            "nivel": "alto",
            "titulo": f"{n} producto{'s' if n > 1 else ''} de reventa sin costo de adquisición",
            "detalle": (
                f"{n} productos de reventa vendidos no tienen costo en ProductoReventaCosto "
                f"(velas, pirotecnia, refrescos, decorativos, bebidas, etc.). "
                f"Capturar costo real de factura/proveedor en /maestros/costos-adquisicion/.{nota_anticipo}"
            ),
        })
    if productos_panel["costo_faltante_fabricado"]:
        n = productos_panel["costo_faltante_fabricado"]
        alertas.append({
            "nivel": "alto",
            "titulo": f"{n} producto{'s' if n > 1 else ''} fabricado{'s' if n > 1 else ''} sin costo de receta",
            "detalle": (
                f"{n} productos fabricados del ranking no tienen RecetaCostoVersion vigente. "
                f"Revisar costeo de recetas."
            ),
        })
    if gastos_panel["registros"] == 0:
        alertas.append({
            "nivel": "medio",
            "titulo": "Sin gastos reales cargados",
            "detalle": "Faltan fuentes ERP trazables del mes; el punto de equilibrio no es calculable.",
        })
    if max_sale_date and max_sale_date < periodo:
        alertas.append({
            "nivel": "alto",
            "titulo": "Ventas fuente fuera de periodo",
            "detalle": "La última venta fuente es anterior al periodo seleccionado. Revisar sync de Point.",
        })
    return alertas


def _render_cierre_dashboard(request, cierre, periodo, sucursal_id=None):
    context = resumen_cierre_mensual(cierre, periodo, sucursal_id)
    for fila in [*context["filas"], context["total"]]:
        fila["gastos_operativos"] = fila["gasto_directo"] + fila["administracion"] + fila["logistica"]
    # Marcar centros centrales (CEDIS) para que el template los omita de la tabla
    # comercial; sus costos siguen sumando al total empresa.
    _centrales = _sucursales_centrales()
    for fila in context["filas"]:
        fila["es_central"] = fila.get("sucursal_id") in _centrales
    ranking = sorted(
        (fila for fila in context["filas"] if not fila.get("es_central")),
        key=lambda fila: fila["utilidad"], reverse=True
    )
    periodos = set(SucursalRentabilidad.objects.values_list("periodo", flat=True))
    periodos.update(date(2026, fila["mes"], 1) for fila in cierre["detalle"])
    periodos.update(selected_sales_facts(start_date=date(2025, 1, 1),
        end_date=date(2025, 12, 31)).dates("fecha", "month"))
    periodos.add(periodo)
    context.update(cierre_conciliado=True, active_tab="diagnostico" if request.GET.get("tab") == "diagnostico" else "resumen",
                   periodos_disponibles=sorted(periodos, reverse=True)[:24],
                   mayor_resultado=ranking[0] if ranking else None,
                   menor_resultado=ranking[-1] if ranking else None)
    return render(request, "rentabilidad/dashboard.html", context,
                  status=409 if cierre["errores"] else 200)


@login_required
def dashboard_rentabilidad(request):
    _require_view_rentabilidad(request.user)
    if request.GET.get('revision'):
        from reportes.views_presupuesto_real import _respuesta_corte_revision
        return _respuesta_corte_revision(request, estado_resultados=True, resumen=True)
    periodo = _get_periodo(request)
    if request.GET.get("tab") == "reparto" or request.GET.get("export") == "reparto":
        from reportes.services_estado_resultados import leer_estado_resultados
        from reportes.services_reparto_historico import reparto_historico, exportar_reparto
        buckets, _, lineas = leer_estado_resultados(2026, "ORIGINAL")
        reparto = reparto_historico(buckets, lineas)
        if request.GET.get("export") == "reparto":
            if reparto.get("parciales"):
                from django.http import HttpResponse
                return HttpResponse("Reparto parcial: subtotal documentado; descarga no disponible.", status=409)
            return exportar_reparto(reparto)
        return render(request, "rentabilidad/reparto.html", {"reparto": reparto, "periodo": periodo})
    active_tab = request.GET.get("tab", "resumen")
    tabs_validos = {"resumen", "diagnostico", "productos", "gastos", "alertas"}
    if active_tab not in tabs_validos:
        active_tab = "resumen"
    cierre = None
    if not request.GET.get("periodo") and active_tab in {"resumen", "diagnostico"}:
        cierre = leer_cierre_conciliado()
        if cierre is not None:
            periodo = date(2026, 9, 1)
    fecha_inicio, fecha_fin = _periodo_bounds(periodo)
    if active_tab in {"resumen", "diagnostico"} and date(2026, 1, 1) <= periodo <= date(2026, 9, 1):
        cierre = cierre if cierre is not None else leer_cierre_conciliado()
        if cierre is not None:
            sid = request.GET.get("sucursal", "")
            sid = int(sid) if sid.isdigit() else None
            return _render_cierre_dashboard(request, cierre, periodo, sid)
    costos_mensuales = leer_costos_mensuales(periodo)

    # Periodos disponibles para el selector
    periodos_disponibles = (
        SucursalRentabilidad.objects
        .values_list("periodo", flat=True)
        .distinct()
        .order_by("-periodo")[:24]
    )
    historicos = selected_sales_facts(start_date=date(2025, 1, 1),
        end_date=date(2025, 12, 31)).dates("fecha", "month")
    periodos_disponibles = sorted({periodo, *periodos_disponibles, *historicos}, reverse=True)

    # Registros del periodo seleccionado
    registros = registros_del_mes(periodo, costos_mensuales)

    # Enriquecer con colores y datos calculados para el template
    sucursales_data = []
    for r in registros:
        # Recalcular en memoria para que snapshots históricos creados antes de
        # las guardas de integridad no se presenten como rentables si carecen
        # de gastos reales. No modifica la base durante una consulta.
        colores = _colores_estado(r.estado)
        costo_variable_pct = _pct(r.costo_variable_total, r.ventas_netas)
        gasto_fijo_pct = _pct(r.gasto_fijo_total, r.ventas_netas)
        sucursales_data.append({
            "obj": r,
            "diagnostico_vigente": diagnostico_vigente(r),
            "colores": colores,
            "semaforo_margen":  "verde" if r.porcentaje_margen_bruto >= 55 else ("amarillo" if r.porcentaje_margen_bruto >= 40 else "rojo"),
            "semaforo_pe":      "verde" if r.porcentaje_avance_pe >= 100 else ("amarillo" if r.porcentaje_avance_pe >= 85 else "rojo"),
            "semaforo_utilidad":"verde" if r.utilidad_operativa > 0 else "rojo",
            "semaforo_roi":     "verde" if (r.roi_anualizado or 0) >= 25 else ("amarillo" if (r.roi_anualizado or 0) >= 10 else "rojo"),
            "costo_variable_pct": costo_variable_pct,
            "gasto_fijo_pct": gasto_fijo_pct,
            "peso_venta": Decimal("0"),
        })

    # Identificar centros centrales (CEDIS) para excluirlos de la tabla comercial
    # y de los rankings. Sus costos/merma siguen sumando al total empresa.
    _centrales = costos_mensuales.get("sucursales_centrales") or set()
    for item in sucursales_data:
        item["es_central"] = item["obj"].sucursal_id in _centrales

    totales = {
        "ventas_brutas":      sum(r["obj"].ventas_brutas        for r in sucursales_data),
        "ventas_netas":       sum(r["obj"].ventas_netas         for r in sucursales_data),
        "costo_variable":     sum(r["obj"].costo_variable_total for r in sucursales_data),
        "gasto_fijo":         sum(r["obj"].gasto_fijo_total     for r in sucursales_data),
        "utilidad_operativa": sum(r["obj"].utilidad_operativa   for r in sucursales_data),
        "costo_produccion":   sum(r["obj"].costo_materia_prima  for r in sucursales_data),
        "costo_reventa":      sum(r["obj"].costo_reventa        for r in sucursales_data),
        "empaque":            sum(r["obj"].empaque              for r in sucursales_data),
    }
    if totales["ventas_netas"]:
        totales["pct_utilidad"] = round(totales["utilidad_operativa"] / totales["ventas_netas"] * 100, 2)
        totales["pct_margen_bruto"] = round((totales["ventas_netas"] - totales["costo_variable"]) / totales["ventas_netas"] * 100, 2)
        totales["pct_costo_variable"] = round(totales["costo_variable"] / totales["ventas_netas"] * 100, 2)
        totales["pct_gasto_fijo"] = round(totales["gasto_fijo"] / totales["ventas_netas"] * 100, 2)
    else:
        totales["pct_utilidad"] = None
        totales["pct_margen_bruto"] = None
        totales["pct_costo_variable"] = 0
        totales["pct_gasto_fijo"] = 0

    for item in sucursales_data:
        item["peso_venta"] = _pct(item["obj"].ventas_netas, totales["ventas_netas"])

    conteo_estados = {}
    for estado in EstadoRentabilidad:
        conteo_estados[estado.value] = sum(
            1 for r in sucursales_data
            if r["obj"].estado == estado and not r.get("es_central")
        )

    # Alertas urgentes (alerta_nivel == 2) — sólo sucursales comerciales
    alertas_urgentes = [r for r in sucursales_data if r["obj"].alerta_nivel == 2 and not r.get("es_central")]

    resultado = costos_mensuales["resultado"]
    ventas_fuente = dict(resultado["fuente"])
    fiscal = selected_sales_facts(start_date=fecha_inicio, end_date=fecha_fin).values(
        "sucursal_id", "sucursal__nombre").annotate(total=Sum("venta_neta"))
    ventas_fuente["by_branch"] = [{"branch_id": row["sucursal_id"], "name": row["sucursal__nombre"] or "Sin asignar", "total": row["total"] or Decimal("0")} for row in fiscal]
    if date(2026, 1, 1) <= periodo <= date(2026, 6, 1):
        from core.models import Sucursal
        crucero = Sucursal.objects.filter(codigo="CRUCERO").first()
        bamoa_id = Sucursal.objects.filter(codigo="BAMOA").values_list("pk", flat=True).first()
        if crucero:
            for row in ventas_fuente["by_branch"]:
                if bamoa_id is not None and row["branch_id"] == bamoa_id:
                    row.update(branch_id=crucero.pk, name=crucero.nombre)
    # La fuente fiscal puede contener ambos IDs del mismo local histórico.
    agrupadas = {}
    for row in ventas_fuente["by_branch"]:
        if row["branch_id"] in agrupadas:
            agrupadas[row["branch_id"]]["total"] += row["total"]
        else:
            agrupadas[row["branch_id"]] = dict(row)
    ventas_fuente["by_branch"] = list(agrupadas.values())
    ventas_fuente["total"] = sum((r["total"] for r in ventas_fuente["by_branch"]), Decimal("0"))
    totales["central_registrado"] = resultado["central_registrado"]
    totales["resultado_empresa_parcial"] = totales["utilidad_operativa"] - resultado["central_registrado"]
    fuente_estado = {
        "max_sale_date": ventas_fuente["max_sale_date"],
        "rows": ventas_fuente["rows"],
        "total": ventas_fuente["total"],
        "rentabilidad_total": totales["ventas_netas"],
        "diferencia": ventas_fuente["total"] - totales["ventas_netas"],
        "max_calculado_en": max((r.calculado_en for r in registros if r.calculado_en), default=None),
    }
    conciliacion = reconcile_branch_sales(
        source_rows=ventas_fuente["by_branch"],
        snapshot_rows=[{"branch_id": item["obj"].sucursal_id, "name": item["obj"].sucursal.nombre, "total": item["obj"].ventas_netas} for item in sucursales_data if item["obj"].en_perimetro_ventas],
    )
    fuente_estado["cuadra"] = conciliacion["reconciled"]
    fuente_estado["discrepancias"] = conciliacion["discrepancies"]

    sales_confidence = build_sales_confidence(start_date=fecha_inicio, end_date=fecha_fin,
                                            aplicar_componentes_incrementales=True)
    # Global: protegido mientras CUALQUIER sucursal (incluido CEDIS) tenga costos
    # pendientes; los costos de CEDIS suman al total empresa, así que sus pendientes
    # sí invalidan el margen global.
    totales["margen_disponible"] = bool(
        fuente_estado["cuadra"] and sales_confidence["margin"] is not None
        and all(not item["obj"].costos_pendientes for item in sucursales_data
                if item["obj"].en_perimetro_fuente)
    )
    if not totales["margen_disponible"]:
        totales["pct_margen_bruto"] = None
        totales["pct_utilidad"] = None
    # Por sucursal: cada tienda usa SU propia existencia en la fuente fiscal y su
    # ausencia de discrepancias individuales y su evidencia de costo/identidad.
    _branch_sources = {row["branch_id"] for row in ventas_fuente["by_branch"] if row["total"] > 0}
    _discrepancy_ids = {d["branch_id"] for d in conciliacion["discrepancies"]}
    for item in sucursales_data:
        r = item["obj"]
        if item.get("es_central") or not r.en_perimetro_ventas or r.ventas_netas <= 0 or r.costos_pendientes:
            item["margen_disponible"] = False
            continue
        item["margen_disponible"] = False
        if r.sucursal_id in _branch_sources and r.sucursal_id not in _discrepancy_ids:
            confianza = build_sales_confidence(
                start_date=fecha_inicio, end_date=fecha_fin,
                aplicar_componentes_incrementales=True, sucursal_id=r.sucursal_id,
            )
            item["margen_disponible"] = confianza["margin"] is not None

    diagnostico = {
        # ranking_margen: sólo items con margen individual disponible; independiente del bloqueo global.
        "ranking_margen": sorted(
            (item for item in sucursales_data if item.get("margen_disponible") and not item.get("es_central")),
            key=lambda item: item["obj"].porcentaje_margen_bruto,
        ),
        "ranking_utilidad": sorted(
            (item for item in sucursales_data if not item.get("es_central")),
            key=lambda item: item["obj"].utilidad_operativa, reverse=True,
        ) if totales["margen_disponible"] else [],
        "ranking_pe": sorted(
            (item for item in sucursales_data if not item.get("es_central")),
            key=lambda item: item["obj"].porcentaje_avance_pe,
        ),
        "interpretacion": [
            {
                "titulo": "Margen bruto",
                "valor": f"{totales['pct_margen_bruto']}%" if totales["pct_margen_bruto"] is not None else "N/D",
                "detalle": "Mide cuánto queda después de producción, reventa y empaque.",
            },
            {
                "titulo": "Carga fija",
                "valor": f"{totales['pct_gasto_fijo']}%",
                "detalle": "Parte de la venta absorbida por renta, nómina, servicios y estructura.",
            },
            {
                "titulo": "Resultado operativo",
                "valor": f"{totales['pct_utilidad']}%" if totales["pct_utilidad"] is not None else "N/D",
                "detalle": "Utilidad después de costo variable y gasto fijo.",
            },
        ],
    }
    productos_panel = _build_productos_panel(periodo, fecha_inicio, fecha_fin)
    gastos_panel = _build_gastos_panel(costos_mensuales, [r.sucursal_id for r in registros])
    totales["gastos_completos"] = gastos_panel["completo"]
    if not gastos_panel["completo"]:
        diagnostico["ranking_utilidad"] = []
    alertas_panel = _build_alertas_panel(
        sucursales_data,
        productos_panel,
        gastos_panel,
        fuente_estado["max_sale_date"],
        periodo,
        centrales=_centrales,
    )

    context = {
        "periodo":              periodo,
        "active_tab":           active_tab,
        "periodos_disponibles": periodos_disponibles,
        "sucursales_data":      sucursales_data,
        "sucursales_count":     sum(1 for item in sucursales_data if not item.get("es_central")),
        "totales":              totales,
        "costos_centrales": resultado["centrales"],
        "conteo_estados":       conteo_estados,
        "alertas_urgentes":     alertas_urgentes,
        "fuente_estado":        fuente_estado,
        "sales_confidence": sales_confidence,
        "diagnostico":          diagnostico,
        "productos_panel":      productos_panel,
        "gastos_panel":         gastos_panel,
        "alertas_panel":        alertas_panel,
        "EstadoRentabilidad":   EstadoRentabilidad,
    }
    return render(request, "rentabilidad/dashboard.html", context)


@login_required
def detalle_sucursal(request, pk):
    _require_view_rentabilidad(request.user)
    rent = get_object_or_404(SucursalRentabilidad, pk=pk)
    if date(2026, 1, 1) <= rent.periodo <= date(2026, 9, 1):
        cierre = leer_cierre_conciliado()
        if cierre is not None:
            return _render_cierre_dashboard(request, cierre, rent.periodo, rent.sucursal_id)
    costos_por_mes = {rent.periodo: leer_costos_mensuales(rent.periodo)}
    aplicar_costos_en_memoria(rent, costos_por_mes[rent.periodo])

    # Historial de los últimos 12 meses para gráfica de tendencia
    historial = list(
        SucursalRentabilidad.objects
        .filter(sucursal=rent.sucursal, periodo__lte=rent.periodo)
        .order_by("-periodo")[:12]
    )
    for item in historial:
        if item.periodo not in costos_por_mes:
            costos_por_mes[item.periodo] = leer_costos_mensuales(item.periodo)
        aplicar_costos_en_memoria(item, costos_por_mes[item.periodo])

    context = {
        "rent":     rent,
        "diagnostico_vigente": diagnostico_vigente(rent),
        "colores":  _colores_estado(rent.estado),
        "historial": list(reversed(historial)),
    }
    return render(request, "rentabilidad/detalle.html", context)


@login_required
@require_POST
def analizar_con_ia(request, pk):
    """Actualiza el diagnóstico de una sucursal y devuelve el resultado."""
    _require_manage_rentabilidad(request.user)
    from .agente_rentabilidad import analizar_sucursal

    rent = get_object_or_404(SucursalRentabilidad, pk=pk)
    try:
        resultado = analizar_sucursal(rent, guardar=True)
        return JsonResponse({"ok": True, "resultado": resultado})
    except Exception as e:
        return JsonResponse({"ok": False, "error": str(e)}, status=500)


@login_required
@require_POST
def analizar_todas(request):
    """Actualiza los diagnósticos de todas las sucursales del periodo."""
    _require_manage_rentabilidad(request.user)
    from .agente_rentabilidad import analizar_todas_sucursales
    periodo = _get_periodo(request)
    resultados = analizar_todas_sucursales(periodo=periodo)
    return JsonResponse({"ok": True, "resultados": resultados})


@login_required
def reporte_mensual(request):
    """Reporte mensual consolidado (últimos 12 meses).

    Presenta el cierre financiero mensual; personal y horas extra como desglose.
    Los meses sin fuente no se convierten en ventas cero ni caídas anuales.
    ?formato=json|csv exporta; ?sucursal=<id> filtra a una sucursal.
    """
    from django.http import HttpResponse

    from core.models import Sucursal
    from .services_reporte_mensual import (
        build_reporte_mensual_consolidado,
        reporte_a_json,
    )

    _require_view_rentabilidad(request.user)

    hasta = None
    param_hasta = request.GET.get("hasta")
    if param_hasta:
        try:
            year, month = map(int, param_hasta.split("-"))
            hasta = date(year, month, 1)
        except (ValueError, AttributeError):
            hasta = None

    sucursal_id = None
    param_sucursal = request.GET.get("sucursal")
    if param_sucursal and param_sucursal.isdigit():
        sucursal_id = int(param_sucursal)

    try:
        reporte = build_reporte_mensual_consolidado(hasta=hasta, meses=12, sucursal_id=sucursal_id)
    except ValueError as exc:
        if request.GET.get("formato") in {"json", "csv"}:
            return JsonResponse({"error": str(exc)}, status=409)
        return render(request, "rentabilidad/cierre_mensual.html", {"errores": [str(exc)]}, status=409)

    formato = request.GET.get("formato", "html")
    if formato == "json":
        return JsonResponse(reporte_a_json(reporte))
    if formato == "csv":
        from .management.commands.reporte_mensual_consolidado import Command

        response = HttpResponse(Command()._render_csv(reporte, detalle=True),
                                content_type="text/csv; charset=utf-8")
        response["Content-Disposition"] = (
            f"attachment; filename=reporte_mensual_{reporte['hasta'].strftime('%Y_%m')}.csv"
        )
        return response

    sucursales = Sucursal.objects.all().order_by("nombre")
    filas = list(reversed(reporte["filas"]))  # más reciente primero en pantalla
    return render(request, "rentabilidad/reporte_mensual.html", {
        "reporte": reporte,
        "filas": filas,
        "sucursales": sucursales,
        "sucursal_id": sucursal_id,
        "hasta_str": reporte["hasta"].strftime("%Y-%m"),
    })
