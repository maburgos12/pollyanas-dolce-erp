"""Diagnóstico de sucursal construido a partir de los datos vigentes del ERP."""

import logging

logger = logging.getLogger(__name__)


def _actualizar_fuentes(rent):
    if not hasattr(rent, "resultado_integral_pendiente"):
        from reportes.services_rentabilidad_mensual import aplicar_costos_en_memoria, leer_costos_mensuales
        aplicar_costos_en_memoria(rent, leer_costos_mensuales(rent.periodo))


def _frase_equilibrio(rent):
    punto = rent.punto_equilibrio_mensual
    if rent.ventas_netas <= 0 or punto <= 0:
        return "Punto de equilibrio no calculable con los importes registrados."
    brecha = rent.brecha_pe
    base = f"El punto de equilibrio con los costos registrados de la sucursal es de ${punto:,.2f}."
    if brecha > 0:
        return f"{base} Faltan ${brecha:,.2f} de ventas para alcanzarlo."
    if brecha < 0:
        return f"{base} Las ventas lo superan por ${abs(brecha):,.2f}."
    return f"{base} Las ventas alcanzan exactamente ese punto."


def diagnostico_vigente(rent):
    """Produce texto y alertas de alcance local sin inferir un margen neto."""
    _actualizar_fuentes(rent)
    datos_pendientes = bool(getattr(rent, "costos_pendientes", None) or rent.fuente_gastos_incompleta)
    if rent.ventas_netas > 0:
        resumen = (
            f"El margen bruto registrado es de {rent.porcentaje_margen_bruto:.2f}%. "
            f"El resultado operativo de sucursal es de ${rent.utilidad_operativa:,.2f} "
            f"({rent.porcentaje_utilidad_operativa:.2f}% de ventas netas)."
        )
    else:
        resumen = "Margen porcentual no calculable sin ventas netas positivas."
    alcance = "Los costos centrales se presentan en el resultado de la empresa."
    central_registrado = getattr(rent, "central_registrado", None)
    if central_registrado is not None:
        alcance = f"Los costos centrales registrados a nivel empresa suman ${central_registrado:,.2f}."
    cobertura = (
        "La cobertura de costos y gastos de la sucursal es parcial."
        if datos_pendientes else "Las fuentes de la sucursal no reportan costos ni gastos pendientes."
    )
    recomendaciones = []
    if datos_pendientes:
        recomendaciones.append(dict(
            prioridad=1, accion="Revisar los costos y gastos pendientes que muestra la ficha.", impacto="medio"))
    return dict(
        diagnostico=" ".join((cobertura, resumen, _frase_equilibrio(rent), alcance)),
        resumen_ejecutivo=resumen,
        recomendaciones=recomendaciones,
        alerta_nivel=int(datos_pendientes or (rent.punto_equilibrio_mensual > 0 and rent.brecha_pe > 0)),
    )


def _construir_contexto(rent) -> str:
    """Convierte el objeto SucursalRentabilidad en un bloque de texto para el prompt."""
    _actualizar_fuentes(rent)
    lines = [
        "RESULTADO PARCIAL: no es utilidad neta ni permite concluir rentabilidad integral o recuperación.",
        "Producción, logística y administración se informan a nivel empresa, sin reparto a sucursales.",
        f"Costos centrales registrados del mes (empresa): ${rent.central_registrado:,.2f}; cobertura no certificada.",
        f"Costos pendientes: {rent.costos_pendientes}; gastos pendientes: {rent.gastos_faltantes_display}",
        f"SUCURSAL: {rent.sucursal.nombre if hasattr(rent.sucursal, 'nombre') else rent.sucursal}",
        f"PERIODO: {rent.periodo.strftime('%B %Y')}",
        f"MESES OPERANDO: {rent.meses_operando or 'N/D'}",
        "",
        "=== INGRESOS ===",
        f"Ventas brutas:         ${rent.ventas_brutas:,.2f}",
        f"Descuentos/devoluc.:   ${rent.descuentos + rent.devoluciones:,.2f}",
        f"Ventas netas:          ${rent.ventas_netas:,.2f}",
        "",
        "=== COSTOS VARIABLES ===",
        f"Materia prima (CMV):   ${rent.costo_materia_prima:,.2f}",
        f"Reventa:               ${rent.costo_reventa:,.2f}",
        f"Empaque:               ${rent.empaque:,.2f}",
        f"Otros variables:       ${rent.otros_costos_variables:,.2f}",
        f"Total costos variables:${rent.costo_variable_total:,.2f}",
        f"Margen bruto:          ${rent.margen_bruto:,.2f}  ({rent.porcentaje_margen_bruto}%)",
        "",
        "=== GASTOS FIJOS ===",
        f"Renta:                 ${rent.renta:,.2f}",
        f"Nómina directa:        ${rent.nomina_directa:,.2f}",
        f"Servicios:             ${rent.servicios_luz_agua:,.2f}",
        f"Mantenimiento:         ${rent.mantenimiento:,.2f}",
        f"Admin prorrateado:     ${rent.gastos_admin_prorrateados:,.2f}",
        f"Otros fijos:           ${rent.otros_gastos_fijos:,.2f}",
        f"Total gastos fijos:    ${rent.gasto_fijo_total:,.2f}",
        "",
        "=== RENTABILIDAD ===",
        f"Resultado parcial de sucursal:    ${rent.utilidad_operativa:,.2f}  ({rent.porcentaje_utilidad_operativa}%)",
        f"Punto de equilibrio:   ${rent.punto_equilibrio_mensual:,.2f}",
        f"Avance sobre PE:       {rent.porcentaje_avance_pe}%",
        _frase_equilibrio(rent),
        f"Estado actual:         {rent.estado}",
        "",
        "=== INVERSIÓN Y RECUPERACIÓN ===",
        f"Inversión inicial:     ${rent.inversion_inicial:,.2f}",
        "Recuperación, ROI y payback: no calculables hasta conciliar costos integrales e historial.",
    ]

    if rent.es_subsidiada:
        lines += [
            "",
            "=== ALERTA: SUBSIDIO ===",
            f"Esta sucursal está siendo subsidiada.",
            f"Monto subsidio implícito este mes: ${rent.monto_subsidio_implicito:,.2f}",
        ]

    return "\n".join(lines)


def analizar_sucursal(rent, guardar=True) -> dict:
    """Conserva el contrato de resultados del endpoint y de las tareas existentes."""
    resultado = diagnostico_vigente(rent)
    if guardar:
        rent.diagnostico_ia = resultado["diagnostico"]
        rent.recomendaciones_ia = resultado["recomendaciones"]
        rent.calculado_por_agente = False
        # El modelo recalcula su alerta integral en save(); el diagnóstico usa el alcance de sucursal.
        rent.save(update_fields=[
            "diagnostico_ia", "recomendaciones_ia", "alerta_nivel", "calculado_por_agente",
        ])
    return resultado


def analizar_todas_sucursales(periodo=None):
    """
    Analiza todas las sucursales para un periodo dado.
    Si periodo es None, usa el mes actual.

    Conserva el resultado por sucursal para los consumidores del análisis por lote.
    """
    from .models import SucursalRentabilidad  # import local para evitar circular
    from datetime import date

    if periodo is None:
        hoy = date.today()
        periodo = hoy.replace(day=1)

    qs = SucursalRentabilidad.objects.filter(periodo=periodo)
    resultados = []
    for rent in qs:
        try:
            r = analizar_sucursal(rent, guardar=True)
            resultados.append({"sucursal": str(rent.sucursal), "estado": rent.estado, "ok": True})
        except Exception as e:
            resultados.append({"sucursal": str(rent.sucursal), "error": str(e), "ok": False})
            logger.error(f"[AgentRentabilidad] Fallo en {rent}: {e}")

    return resultados
