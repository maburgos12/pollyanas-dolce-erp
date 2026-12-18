"""Proyección mensual de lectura. Conserva los snapshots y las fuentes operativas."""
from calendar import monthrange
from collections import defaultdict
from datetime import date
from decimal import Decimal

from django.db.models import Sum, Max, Count, F, Value, DecimalField
from unidecode import unidecode
from reportes.services_reparto_historico import ventas_con_identidad_historica
from control.models import MermaMensualSucursal
from reportes.models import LineaPresupuestoMensual, ReglaFuenteRubro
from .services_costos import _costos_recetas_para_periodo, asignar_costos_filas

ZERO = Decimal("0")
CENTRALES = {"produccion", "logistica", "administracion"}


def _personal_historico(periodo, centrales):
    """Reconoce el gasto corporativo sin inventar su distribución por sucursal."""
    from reportes.services_planeacion_personal import _build_personnel_plan
    from reportes.services_rentabilidad_personal import leer_personal_mensual

    fin = date(periodo.year, periodo.month, monthrange(periodo.year, periodo.month)[1])
    selected = _build_personnel_plan(fin, solo_actuals=True)
    registered = selected["registered"]
    montos = {"nomina": registered["total"] if registered else None,
              **{key: selected[key] for key in ("imss", "rcv", "isn", "fees")}}
    if any(s.get("reconciled") is False and s["kind"].startswith("ISN") for s in selected["sources"]):
        montos["isn"] = None
    for fila in centrales:
        for key in fila.get("personal_en_conflicto", []):
            montos[key] = None
    # Los controles de los mismos recibos no son otro gasto sobre la nómina real.
    centrales = [f for f in centrales if montos.get(f.get("personal_clave")) is None]
    directos = defaultdict(lambda: ZERO)
    for fila in leer_personal_mensual(periodo)["filas"]:
        if fila["familia"] == "nomina":
            directos["nomina"] += fila["monto_mensual"]
        elif fila["familia"] == "cargas_patronales":
            key = "imss" if fila["concepto"].startswith("IMSS ·") else "rcv"
            directos[key] += fila["monto_mensual"]
    for key, label in (("nomina", "Nómina real de empresa"), ("imss", "IMSS conciliado"),
                       ("rcv", "RCV / Infonavit conciliado"), ("isn", "ISN conciliado"),
                       ("fees", "Servicio de vales")):
        monto = montos[key]
        pendiente = monto is None or directos[key] < ZERO or directos[key] > monto
        if key == "nomina":
            referencia = "Periodos de nómina: " + ", ".join(str(p["id"]) for p in (registered or {}).get("periodos", []))
        else:
            referencia = "; ".join(f"{s['kind']} #{s['id']}" for s in selected["sources"]
                                   if s["kind"].lower().startswith(key if key != "fees" else "servicio de vales"))
        centrales.append(dict(id=None, area="Sin distribución histórica", concepto=label,
            monto=None if pendiente else monto - directos[key], pendiente=pendiente,
            fuente=(f"Total empresa: ${monto}; ya reconocido por sucursal: ${directos[key]}. "
                    "El remanente no se prorratea." if not pendiente else
                    "Falta fuente conciliada, hay un control mixto por conciliar o el importe por sucursal excede el control de empresa."),
            referencia=referencia))
    return centrales


def ventas_para_costeo(desde, hasta):
    """Recupera meses históricos oficiales sin sumar su espejo de Point."""
    ventas = ventas_con_identidad_historica(desde, hasta)
    if ventas.exists():
        return ventas
    from reportes.sales_confidence import selected_sales_facts

    # Los históricos fiscales ya expresan neto sin impuesto; costo_estimado
    # no acredita adquisición ni receta vigente y nunca alimenta el costeo.
    return selected_sales_facts(start_date=desde, end_date=hasta).annotate(**{
        "sale_date": F("fecha"),
        "sucursal_historica_id": F("sucursal_id"),
        "branch": F("sucursal_id"),
        "product_id": F("point_product_id"),
        "product__sku": F("producto_clave"),
        "product__name": F("producto_nombre"),
        "product__category": F("categoria"),
        "gross_amount": F("venta_neta") + F("descuento"),
        "tax_amount": Value(ZERO, output_field=DecimalField()),
        "discount_amount": F("descuento"),
        "quantity": F("cantidad"),
        "net_amount": F("venta_neta"),
    })


def _completar_rcv_central_mensual(periodo, centrales):
    """Reconocer una sola vez el RCV de empresa que no se asignó a tiendas.

    El tabular acredita costo mensual, no pago ni reparto histórico. El
    remanente conserva producción, administración, logística y lo aún sin
    adscripción; no se reparte por ubicación ni se suma sobre otro control.
    """
    from reportes.services_personal_registrado import leer_personal_registrado
    from reportes.services_rentabilidad_personal import hay_control_rcv, leer_personal_mensual
    from reportes.services_presupuesto_maestro import normalize_header_text

    inicio = periodo.replace(day=1)
    if inicio.year != 2026 or hay_control_rcv(inicio):
        return
    fin = date(inicio.year + 1, 1, 1) if inicio.month == 12 else inicio.replace(month=inicio.month + 1)
    registrado = leer_personal_registrado(inicio, fin).get(inicio) or {}
    if not registrado.get("rcv_cubierto"):
        return
    total = registrado["rcv_nomina"]
    filas = leer_personal_mensual(inicio)["filas"]
    directos = sum((f["monto_mensual"] for f in filas
                    if f["familia"] == "cargas_patronales"
                    and f["concepto"] == "RCV · registrado en nómina"), ZERO)
    if not total.is_finite() or not directos.is_finite() or not ZERO <= directos <= total:
        return
    # Varios rubros vacíos del presupuesto no representan varios gastos. Se
    # sustituyen sus avisos por un remanente, nunca por el total en cada rubro.
    centrales[:] = [f for f in centrales if normalize_header_text(f["concepto"])
                    not in {"infonavit", "infonavit rcv"}]
    centrales.append(dict(id=None, area="Sin distribución histórica", personal_clave="rcv",
        concepto="RCV · registrado en nómina · remanente de empresa", monto=total - directos,
        pendiente=False,
        fuente=(f"Costo mensual empresa: ${total}; reconocido directamente: ${directos}. "
                "Remanente sin prorrateo por sucursal; no acredita pago ni expediente SUA/SIPARE."),
        referencia="Conceptos mensuales M" + inicio.strftime("%Y%m")))


def _completar_nomina_cedis_octubre(centrales):
    """Enlaza el costo del mes conciliado con la nómina registrada de Cuartos Fríos."""
    from reportes.services_personal_registrado import leer_personal_registrado
    from reportes.services_rentabilidad_gastos import _vigente

    periodo = date(2026, 10, 1)
    registrado = leer_personal_registrado(periodo, date(2026, 11, 1)).get(periodo)
    if not registrado or not registrado["mes_cubierto"] or registrado["pendientes"]:
        return
    grupos = [grupo for grupo in registrado["grupos"] if grupo["destino"] == "cedis"]
    if not grupos:
        return

    sucursales_cedis = {grupo["sucursal_id"] for grupo in grupos}
    lineas_nomina = [fila["id"] for fila in centrales
                     if fila["id"] is not None and not fila["pendiente"]
                     and fila["personal_clave"] == "nomina"]
    reglas = ReglaFuenteRubro.objects.filter(
        activa=True,
        tipo_fuente__in=(ReglaFuenteRubro.FUENTE_NOMINA, ReglaFuenteRubro.FUENTE_NOMINA_CONCEPTO),
        rubro__lineas_mensuales__id__in=lineas_nomina,
    ).select_related("rubro", "rubro__sucursal", "sucursal")
    for regla in reglas:
        filtros = regla.filtros or {}
        if not _vigente(regla, periodo) or str(filtros.get("destino") or "").strip().upper() not in ("", "CEDIS"):
            continue
        sucursal = regla.sucursal_efectiva()
        if sucursal is not None and sucursal.pk not in sucursales_cedis:
            continue
        if regla.tipo_fuente == ReglaFuenteRubro.FUENTE_NOMINA:
            departamentos = [filtros.get("departamento")] if filtros.get("departamento") else []
        else:
            departamentos = filtros.get("departamentos") or []
        if not departamentos or "PRODUCCION" in {departamento.strip().upper() for departamento in departamentos}:
            return

    monto = sum((grupo["total"] + grupo["ajuste_pago_real"] for grupo in grupos), ZERO)
    centrales.append(dict(
        id=None, area="Producción", personal_clave="nomina",
        concepto="Nómina CEDIS · Cuartos Fríos", monto=monto, pendiente=False,
        fuente="Percepciones y despensa conciliadas del destino CEDIS en la nómina del ERP.",
        referencia="Periodos de nómina: " + ", ".join(str(p["id"]) for p in registrado["periodos"]),
    ))


def leer_resultado_mensual(periodo):
    fin = date(periodo.year, periodo.month, monthrange(periodo.year, periodo.month)[1])
    ventas = ventas_para_costeo(periodo, fin)
    filas = list(ventas.values("sucursal_historica_id", "receta_id", "product_id", "product__sku", "product__name")
                 .annotate(brutas=Sum("gross_amount"), impuestos=Sum("tax_amount"),
                           descuentos=Sum("discount_amount"), cantidad=Sum("quantity"), neto=Sum("net_amount")))
    asignar_costos_filas(filas, periodo, fin, aplicar_componentes_incrementales=True)
    mermas = list(MermaMensualSucursal.objects.filter(periodo=periodo))
    receta_ids = {f["receta_id"] for f in filas if f["receta_id"]}
    receta_ids.update(m.receta_id for m in mermas if m.receta_id)
    recetas = _costos_recetas_para_periodo(receta_ids, periodo, fin)
    sucursales = defaultdict(lambda: {"ventas_brutas": ZERO, "descuentos": ZERO,
        "costo_materia_prima": ZERO, "costo_reventa": ZERO, "merma": ZERO, "pendientes": [], "advertencias": [], "tiene_ventas": False})
    material_incremental = defaultdict(lambda: ZERO)
    for fila in filas:
        suc = sucursales[fila["sucursal_historica_id"]]
        suc["tiene_ventas"] = True
        neto = fila["neto"] or ZERO
        suc["ventas_brutas"] += neto + (fila["descuentos"] or ZERO)
        suc["descuentos"] += fila["descuentos"] or ZERO
        evidence = fila["cost_evidence"]
        costo = evidence["cost"] if evidence else ZERO
        campo = "costo_reventa" if fila["cost_is_resale"] else "costo_materia_prima"
        importe = costo * (fila["cantidad"] or ZERO)
        if evidence and evidence.get("treatment") == "INCREMENTAL_COMPONENTS":
            material_incremental[fila["sucursal_historica_id"]] += importe
        else:
            suc[campo] += importe
        if neto > 0 and costo * (fila["cantidad"] or ZERO) > neto:
            suc["advertencias"].append(f"Revisar costo/unidad superior a venta: producto {fila['product_id']}")
        if costo <= 0 and fila["cantidad"] and not (evidence and evidence.get("authorized")):
            suc["pendientes"].append(f"Costo sin confirmar: producto {fila['product_id']}, receta {fila['receta_id']}")
    for sucursal_id, importe in material_incremental.items():
        suc = sucursales[sucursal_id]
        suc["costo_materia_prima"] = (
            suc["costo_materia_prima"].quantize(Decimal("0.01"))
            + importe.quantize(Decimal("0.01"))
        )
    for merma in mermas:
        suc = sucursales[merma.sucursal_id]
        costo_merma = merma.costo_merma
        if not costo_merma and merma.receta_id and recetas.get(merma.receta_id):
            costo_merma = (merma.unidades_merma * recetas[merma.receta_id]).quantize(Decimal("0.01"))
        suc["merma"] += costo_merma
        if merma.unidades_merma and not costo_merma:
            suc["pendientes"].append(f"Merma sin costo: {merma.nombre_producto}")
    # Una única versión por rubro: nunca sumar presupuesto, revisado o consumo MP
    # encima del material de las unidades vendidas y de la merma.
    rubros_mp = set(ReglaFuenteRubro.objects.filter(activa=True, tipo_fuente="CONSUMO_MP").values_list("rubro_id", flat=True))
    from maestros.models import Insumo
    nombres_mp = set(Insumo.objects.filter(activo=True, tipo_item=Insumo.TIPO_MATERIA_PRIMA).values_list("nombre_normalizado", flat=True))
    nombres_mp.add("costo de produccion")
    centrales = []
    for linea in LineaPresupuestoMensual.objects.filter(
        periodo=periodo, version="ORIGINAL", rubro__activo=True,
        rubro__area__codigo__in=CENTRALES, rubro__tipo__in=("COSTO", "EGRESO"),
    ).select_related("rubro__area"):
        meta = linea.metadata or {}
        if " ".join(unidecode(linea.rubro.concepto).lower().split()) in nombres_mp or linea.rubro_id in rubros_mp or "CONSUMO_MP" in linea.fuente_real or any(
            x.get("tipo_fuente") == "CONSUMO_MP" for x in meta.get("real_breakdown", [])
        ):
            continue
        fuentes = {x["tipo_fuente"] for x in meta.get("real_breakdown", []) if x.get("tipo_fuente")}
        if linea.fuente_real.startswith("AUTO:"):
            fuentes.update(linea.fuente_real.removeprefix("AUTO:").split("+"))
        fuentes_nomina = {"NOMINA", "NOMINA_CONCEPTO", "BONO_PRODUCCION", "BONO_VENTAS"}
        personales = {"nomina"} if fuentes & fuentes_nomina else set()
        if "ISN_CFDI" in fuentes:
            personales.add("isn")
        if "SIPARE" in fuentes:
            clave_sipare = {"imss": "imss", "infonavit": "rcv", "infonavit rcv": "rcv"}.get(
                " ".join(unidecode(linea.rubro.concepto).lower().split()))
            personales.update({clave_sipare} if clave_sipare else {"imss", "rcv"})
        mixto = len(personales) > 1 or bool(fuentes - fuentes_nomina - {"ISN_CFDI", "SIPARE"})
        centrales.append({"id": linea.pk, "area": linea.rubro.area.nombre,
            "concepto": linea.rubro.concepto, "monto": linea.monto_real,
            "fuente": linea.fuente_real,
            "personal_clave": next(iter(personales)) if len(personales) == 1 and not mixto else None,
            "personal_en_conflicto": sorted(personales) if mixto else [],
            "pendiente": linea.monto_real is None or bool(meta.get("sin_datos_fuente"))})
    # shortcut: el cierre documentado y conciliado corresponde a 2025.
    if periodo.year == 2025:
        centrales = _personal_historico(periodo, centrales)
    elif periodo.year == 2026:
        _completar_rcv_central_mensual(periodo, centrales)
        if periodo == date(2026, 10, 1):
            _completar_nomina_cedis_octubre(centrales)
    return {"sucursales": dict(sucursales), "centrales": centrales,
        "central_registrado": sum((f["monto"] for f in centrales if not f["pendiente"]), ZERO),
        "fuente": ventas.aggregate(max_sale_date=Max("sale_date"), rows=Count("id"))}


def aplicar_resultado(rent, resultado):
    suc = resultado["sucursales"].get(rent.sucursal_id)
    rent.en_perimetro_fuente = suc is not None
    rent.en_perimetro_ventas = bool(suc and suc["tiene_ventas"])
    rent.advertencias_costos = list(suc["advertencias"]) if suc else []
    rent.costos_pendientes = list(suc["pendientes"]) if suc else ["Sin ventas o merma fuente del mes"]
    for campo in ("ventas_brutas", "descuentos", "costo_materia_prima", "costo_reventa"):
        setattr(rent, campo, (suc[campo] if suc else ZERO).quantize(Decimal("0.01")))
    rent.devoluciones = ZERO  # Point entrega los descuentos en discount_amount.
    rent.merma_registrada = suc["merma"] if suc else ZERO
    rent.otros_costos_variables = rent.merma_registrada
    rent.empaque = ZERO  # El empaque de receta ya forma parte del costo material.
    rent.resultado_integral_pendiente = True
    rent.costos_centrales = resultado["centrales"]
    rent.central_registrado = resultado["central_registrado"]


def registros_del_mes(periodo, costos=None):
    from reportes.services_rentabilidad_mensual import leer_costos_mensuales, aplicar_costos_en_memoria
    from .models_rentabilidad import SucursalRentabilidad
    costos = costos if costos is not None else leer_costos_mensuales(periodo)
    registros = list(SucursalRentabilidad.objects.filter(periodo=periodo).select_related("sucursal"))
    from core.models import Sucursal
    existentes = {r.sucursal_id for r in registros}
    gastos_historicos = set()
    if periodo.year == 2025:
        gastos_historicos = {f["sucursal_id"] for f in costos["filas"]
                            if f["estado"] == "COMPLETO" and f.get("monto_mensual")}
    faltantes = (set(costos["resultado"]["sucursales"]) | gastos_historicos) - existentes - {None}
    registros.extend(SucursalRentabilidad(sucursal=s, periodo=periodo)
                     for s in Sucursal.objects.filter(pk__in=faltantes))
    for rent in registros:
        aplicar_costos_en_memoria(rent, costos)
    return [r for r in registros if r.en_perimetro_fuente
            or ((r.sucursal.activa or r.sucursal_id in gastos_historicos) and r.gasto_fijo_total)]


def _evidencia_rcv_de_noviembre(periodo, costos):
    if periodo != date(2026, 11, 1):
        return None
    remanentes = [
        f for f in costos["resultado"].get("centrales", [])
        if f["concepto"] == "RCV · registrado en nómina · remanente de empresa"
        and f["personal_clave"] == "rcv" and not f["pendiente"]
    ]
    directos = [
        f for f in costos.get("filas", [])
        if f["concepto"] == "RCV · registrado en nómina" and f["origen"] == "NOMINA"
        and f["estado"] == "COMPLETO"
    ]
    por_sucursal = {f["sucursal_id"]: f["monto_mensual"] for f in directos}
    if len(remanentes) != 1 or not por_sucursal or None in por_sucursal or len(por_sucursal) != len(directos):
        return None
    remanente, = remanentes
    return {"referencia": remanente["referencia"], "remanente_empresa": remanente["monto"],
            "por_sucursal": por_sucursal}


def resultado_operativo_documentado(periodo, costos=None):
    """Mismo perímetro y guardas que el dashboard de Rentabilidad: ventas Point
    conciliadas por sucursal (``reconcile_branch_sales``), costo variable de
    esos registros (incluye reventa, merma y centros) y costos centrales
    registrados una sola vez. Bloqueado sin datos, con ventas no conciliadas,
    costos pendientes o sin margen acreditado por ``build_sales_confidence``;
    los renglones legados del presupuesto son trazabilidad, nunca se suman
    sobre este subtotal canónico.
    """
    from reportes.sales_confidence import build_sales_confidence, reconcile_branch_sales, selected_sales_facts
    from reportes.services_rentabilidad_mensual import leer_costos_mensuales
    fin = date(periodo.year, periodo.month, monthrange(periodo.year, periodo.month)[1])
    costos = costos if costos is not None else leer_costos_mensuales(periodo)
    registros = sorted(registros_del_mes(periodo, costos), key=lambda r: r.sucursal_id)
    pendientes = []
    if not registros:
        pendientes.append('Sin registros de sucursal del mes.')
    fiscal = selected_sales_facts(start_date=periodo, end_date=fin).values(
        "sucursal_id", "sucursal__nombre").annotate(total=Sum("venta_neta"))
    fuente_por_sucursal = [{"branch_id": f["sucursal_id"], "name": f["sucursal__nombre"] or "Sin asignar",
                             "total": f["total"] or ZERO} for f in fiscal]
    conciliacion = reconcile_branch_sales(
        source_rows=fuente_por_sucursal,
        snapshot_rows=[{"branch_id": r.sucursal_id, "name": r.sucursal.nombre, "total": r.ventas_netas}
                       for r in registros if r.en_perimetro_ventas])
    if not conciliacion["reconciled"]:
        pendientes.append("Ventas Point no concilian por sucursal contra la fuente fiscal del mes.")
    con_costos_pendientes = [r for r in registros if r.en_perimetro_fuente and r.costos_pendientes]
    if con_costos_pendientes:
        pendientes.append(f"{len(con_costos_pendientes)} sucursal(es) con costos pendientes del mes.")
    confianza = build_sales_confidence(start_date=periodo, end_date=fin, aplicar_componentes_incrementales=True)
    if confianza["margin"] is None:
        pendientes.append("La confianza de ventas no acredita margen del mes.")
    comerciales = [r for r in registros if r.sucursal_id not in costos['sucursales_centrales']]
    pendientes_cobertura = []
    if not comerciales or any(r.fuente_gastos_incompleta for r in comerciales):
        pendientes_cobertura.append("La cobertura del gasto fijo comercial del mes es incompleta.")
    transferencias = costos.get("transferencias_gastos")
    empaques = costos.get("transferencias_empaques")
    if transferencias and any(f["sucursal_id"] is None for f in transferencias["pendientes"]):
        pendientes_cobertura.append("Hay recepciones Point de limpieza sin sucursal asignada.")
    disponible = not pendientes
    ventas_netas = sum((r.ventas_netas for r in registros), ZERO)
    costo_variable = sum((r.costo_variable_total for r in registros), ZERO)
    gasto_fijo = sum((r.gasto_fijo_total for r in registros), ZERO)
    costos_centrales = costos["resultado"]["central_registrado"]
    subtotal = ventas_netas - costo_variable - gasto_fijo - costos_centrales
    rcv_nomina = _evidencia_rcv_de_noviembre(periodo, costos) if disponible else None
    return dict(disponible=disponible, pendientes=pendientes, pendientes_cobertura=pendientes_cobertura,
        ventas_netas=ventas_netas if disponible else None,
        costo_variable=costo_variable if disponible else None,
        gasto_fijo_comercial=gasto_fijo if disponible else None,
        costos_centrales=costos_centrales if disponible else None,
        subtotal=subtotal if disponible else None,
        por_sucursal=[dict(sucursal_id=r.sucursal_id, ventas_netas=r.ventas_netas,
            costo_variable=r.costo_variable_total, gasto_fijo=r.gasto_fijo_total,
            utilidad_operativa=r.utilidad_operativa) for r in registros] if disponible else [],
        fuentes=sorted(confianza["sources"]),
        **({"transferencias_gastos": transferencias} if transferencias and
           (transferencias["filas"] or transferencias["pendientes"]) else {}),
        **({"transferencias_empaques": empaques} if empaques and
           (empaques["filas"] or empaques["pendientes"]) else {}),
        **({"rcv_nomina": rcv_nomina} if rcv_nomina else {}),
        alcance="Ventas netas Point menos costo variable (incluye reventa, merma y centros), "
                "menos gasto fijo comercial una vez y costos centrales registrados una vez. "
                "Renglones legados del presupuesto son trazabilidad/diagnóstico; no se suman aquí.")


def leer_cierre_conciliado():
    """Cierre gerencial autorizado; comparte importes y guardas con el P&L."""
    from reportes.services_estado_resultados import leer_estado_resultados
    from reportes.services_reparto_historico import reparto_historico
    if not LineaPresupuestoMensual.objects.filter(
        periodo__year=2026, periodo__month__lte=9, version="ORIGINAL",
        rubro__activo=True, rubro__area__codigo="resultados",
    ).exclude(fuente_real="").exists():
        return None
    buckets, _, lineas = leer_estado_resultados(2026, "ORIGINAL")
    cierre = reparto_historico(buckets, lineas)
    from reportes.services_costeo_logistica import repartir_centavos
    combustible = defaultdict(lambda: ZERO)
    gastos = defaultdict(list)
    for linea in lineas:
        if linea.periodo.month > 9 or not str(linea.fuente_real or '').strip():
            continue
        area = linea.rubro.area.codigo
        concepto = ' '.join(unidecode(linea.rubro.concepto).lower().split())
        if area == 'logistica' and concepto in {'diesel', 'gasolina'}:
            combustible[linea.periodo.month] += linea.monto_real or ZERO
        if area == 'gastos-venta' and linea.monto_real:
            gastos[(linea.periodo.month, linea.rubro.sucursal_id)].append({
                'concepto': linea.rubro.concepto, 'monto': linea.monto_real,
                'fuente': linea.fuente_real, 'linea_id': linea.pk,
            })
    for mes in range(1, 10):
        filas = [f for f in cierre['detalle'] if f['mes'] == mes]
        fondo = sum((f['logistica'] for f in filas), ZERO)
        # Combustible sigue el reparto autorizado; el resto conserva el gasto del mes.
        cuotas = (repartir_centavos(combustible[mes], {f['sucursal_id']: f['ventas'] for f in filas})
                  if ZERO <= combustible[mes] <= fondo else None)
        for fila in filas:
            cuota = cuotas.get(fila['sucursal_id'], ZERO) if cuotas is not None else None
            fila['combustible'] = cuota if cuota is not None and cuota <= fila['logistica'] else None
            fila['desglose_directo'] = gastos[(mes, fila['sucursal_id'])]
    return cierre


def resumen_cierre_mensual(cierre, periodo, sucursal_id=None):
    filas = [dict(f) for f in cierre["detalle"] if f["mes"] == periodo.month
             and (sucursal_id is None or f["sucursal_id"] == sucursal_id)]
    campos = ("ventas", "costos", "produccion", "gasto_directo", "administracion", "logistica", "utilidad")
    total = {k: sum((f[k] for f in filas), ZERO) for k in campos}
    for fila in [*filas, total]:
        fila["costos_produccion"] = fila["costos"] + fila["produccion"]
        fila["margen"] = fila["ventas"] - fila["costos_produccion"]
        fila["margen_pct"] = fila["margen"] / fila["ventas"] * 100 if fila["ventas"] else None
        fila["utilidad_pct"] = fila["utilidad"] / fila["ventas"] * 100 if fila["ventas"] else None
    total['combustible'] = (sum((f.get('combustible') for f in filas), ZERO)
                            if all(f.get('combustible') is not None for f in filas) else None)
    for fila in [*filas, total]:
        combustible = fila.get('combustible')
        fila['punto_equilibrio'] = None
        fila['motivo_pe'] = ''
        if combustible is None:
            fila['motivo_pe'] = 'Revisar combustible contra el fondo de logística.'
            continue
        fila['logistica_restante'] = fila['logistica'] - combustible
        fila['costo_variable'] = fila['costos'] + combustible
        fila['gasto_fijo_escenario'] = (fila['gasto_directo'] + fila['produccion']
                                       + fila['administracion'] + fila['logistica_restante'])
        contribucion = fila['ventas'] - fila['costo_variable']
        fila['contribucion_pct'] = contribucion / fila['ventas'] * 100 if fila['ventas'] else None
        if fila['ventas'] <= ZERO:
            fila['motivo_pe'] = 'Sin ventas del mes para calcular la proporción variable.'
        elif contribucion <= ZERO:
            fila['motivo_pe'] = 'La venta no cubre el costo variable; no hay equilibrio con esta proporción.'
        elif fila['gasto_fijo_escenario'] < ZERO:
            fila['motivo_pe'] = 'Revisar gastos mensuales negativos.'
        else:
            fila['punto_equilibrio'] = (fila['gasto_fijo_escenario'] * fila['ventas'] / contribucion).quantize(Decimal('.01'))
            fila['diferencia_pe'] = fila['ventas'] - fila['punto_equilibrio']
    return {"filas": filas, "total": total, "errores": cierre["errores"], "periodo": periodo,
            "sucursal_id": sucursal_id, "parcial": periodo.month in cierre.get("parciales", []),
            "reparto_parcial": bool(cierre.get("parciales"))}
