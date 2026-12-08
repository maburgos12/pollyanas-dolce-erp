"""Fondos del estado de resultados compartidos con Rentabilidad, sin escrituras."""
from decimal import Decimal
from .models import LineaPresupuestoMensual, ReglaFuenteRubro, RubroPresupuesto

ZERO = Decimal("0")
NATURALEZAS_FINANCIERAS = {
    'INGRESO': ('ingresos', 'Ingresos'), 'CONSUMO': ('costos', 'Consumo y merma'),
    'OPERACION': ('operacion', 'Operación'), 'INTERESES': ('intereses', 'Intereses'),
    'ISR': ('isr', 'Provisión ISR'), 'INVERSION': ('capex_equipo', 'Inversión'),
    'CAPITAL': ('capital', 'Principal de créditos'),
}

_ER_AREAS_EGRESO = [
    ("gastos-venta", "Gastos de venta"),
    ("administracion", "Administración"),
    ("produccion", "Producción (sin materia prima)"),
    ("logistica", "Logística"),
    ("operacion", "Operación empresa · sin reparto"),
]


def _er_bucket() -> dict[int, dict[str, object]]:
    # real conserva el subtotal documentado; pendientes impide tratarlo como total.
    return {m: {"ppto": ZERO, "real": ZERO, "con_real": False, "pendientes": 0, "sin_fuente": 0} for m in range(1, 13)}


def clasificar_lineas_estado_resultados(lineas):
    rubros_mp = set(
        ReglaFuenteRubro.objects.filter(
            tipo_fuente=ReglaFuenteRubro.FUENTE_CONSUMO_MP, activa=True
        ).values_list("rubro_id", flat=True)
    )
    # La hoja de producción del Excel traía su roll-up "Costo de producción"
    # (idéntico al renglón Costos del P&L) MÁS el detalle por insumo; ambos
    # duplicarían "Costos", así que también se excluyen los rubros cuyo nombre
    # es un insumo de materia prima del catálogo.
    from unidecode import unidecode

    from maestros.models import Insumo

    def _norm(texto: str) -> str:
        return " ".join(unidecode(texto or "").lower().strip().split())

    nombres_mp = set(
        Insumo.objects.filter(
            activo=True, tipo_item=Insumo.TIPO_MATERIA_PRIMA
        ).values_list("nombre_normalizado", flat=True)
    )
    nombres_mp.add("costo de produccion")

    def _es_materia_prima(linea) -> bool:
        return (
            linea.rubro_id in rubros_mp
            or _norm(linea.rubro.concepto) in nombres_mp
        )

    egreso_keys = {clave for clave, _ in _ER_AREAS_EGRESO}
    for linea in lineas:
        if (linea.metadata or {}).get("control_presupuesto_nativo"):
            continue
        nativo = (linea.rubro.metadata or {}).get("presupuesto_nativo", {})
        naturaleza = (linea.rubro.metadata or {}).get('naturaleza_financiera') or nativo.get('naturaleza')
        if nativo or naturaleza:
            clave = NATURALEZAS_FINANCIERAS.get(naturaleza, (None, ''))[0]
            if clave:
                yield linea, clave
            continue
        area = linea.rubro.area.codigo
        if area == "resultados":
            clave = "ingresos" if linea.rubro.tipo == RubroPresupuesto.TIPO_INGRESO else "costos"
        elif area == "produccion" and _es_materia_prima(linea):
            continue  # la materia prima ya está en "Costos" del P&L
        elif area == "capex":
            clave = (
                "capex_proyectos"
                if linea.rubro.concepto.upper().startswith("CAPEX")
                else "capex_equipo"
            )
        elif area in egreso_keys:
            clave = area
        else:
            continue  # ventas por producto ya vive en Ingresos; nómina es control
        yield linea, clave


def leer_estado_resultados(selected_year, selected_version):
    buckets = {clave: _er_bucket() for clave, _ in _ER_AREAS_EGRESO}
    # Las inversiones NO se revuelven (regla de dirección): los proyectos de
    # apertura (rubros "CAPEX <proyecto> ...") se muestran aparte del equipo
    # ordinario (adquisiciones/mesas/hornos de producción).
    buckets.update(
        ingresos=_er_bucket(), costos=_er_bucket(),
        capex_proyectos=_er_bucket(), capex_equipo=_er_bucket(),
        intereses=_er_bucket(), isr=_er_bucket(), capital=_er_bucket(),
    )
    # Desglose por concepto (pestaña GENERAL del Excel): cada concepto sumado
    # entre sucursales, agrupado por bloque del P&L, para auditar renglón a
    # renglón de dónde sale cada total.
    detalle: dict[tuple[str, str], dict] = {}

    lineas = LineaPresupuestoMensual.objects.filter(
        periodo__year=selected_year, version=selected_version, rubro__activo=True
    ).select_related("rubro", "rubro__area")
    from .services_presupuesto_nativo import reglas_reales_nativas, real_nativo_vigente
    reglas_nativas = reglas_reales_nativas(lineas)
    for linea, clave in clasificar_lineas_estado_resultados(lineas):
        celda_det = detalle.setdefault((clave, linea.rubro.concepto), _er_bucket())[linea.periodo.month]
        for celda in (buckets[clave][linea.periodo.month], celda_det):
            celda["ppto"] += linea.monto_presupuesto or ZERO
            if not str(linea.fuente_real or "").strip():
                celda["sin_fuente"] += 1
            elif (linea.fuente_real == 'AUTO:NATIVO' and
                  ((linea.metadata or {}).get('sin_datos_fuente') or not real_nativo_vigente(linea, reglas_nativas))):
                celda['pendientes'] += 1
            elif linea.monto_real is not None:
                celda["real"] += linea.monto_real
                celda["con_real"] = True
                if linea.fuente_real == 'AUTO:NATIVO':
                    celda["pendientes"] += len(((linea.metadata or {}).get("real_nativo") or {}).get("pendientes", []))
            else:
                celda["pendientes"] += 1

    return buckets, detalle, lineas
