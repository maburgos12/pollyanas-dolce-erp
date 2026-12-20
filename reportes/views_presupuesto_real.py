"""Tablero Presupuesto vs Real — comparativo por área/sucursal/mes.

Lee ``LineaPresupuestoMensual`` (presupuesto + real consolidado por
``PresupuestoRealConsolidacionService``) y presenta la matriz área×mes,
el detalle por rubro con semáforos y el estado de cobertura del mapeo.
"""

from __future__ import annotations

import csv
import re
from collections import defaultdict
from datetime import date
from decimal import Decimal, InvalidOperation
from io import BytesIO

from django.contrib import messages
from django.contrib.auth.decorators import login_required
from django.core import signing
from django.core.exceptions import PermissionDenied, ValidationError
from django.db.models import Prefetch, Q
from django.http import HttpRequest, HttpResponse, JsonResponse
from django.shortcuts import get_object_or_404, redirect, render
from django.urls import reverse
from django.utils import timezone
from django.views.decorators.http import require_POST

from core.access import can_manage_module, can_view_reportes

from .models import (
    AreaPresupuesto,
    AreaPresupuestoResponsable,
    CategoriaGasto,
    CentroCosto,
    DocumentoCedulaIMSS,
    ExpedienteCedulaIMSS,
    GastoRecurrente,
    GastoRecurrenteVersion,
    LineaPresupuestoMensual,
    ObligacionGasto,
    PagoObligacionGasto,
    ReglaFuenteRubro,
    RubroPresupuesto,
)
from .services_gastos_compromisos import (
    crear_gasto_recurrente,
    crear_gasto_variable,
    editar_gasto_recurrente,
    generar_obligacion_recurrente,
    registrar_pago,
)
from .services_budget_vs_actual import budget_tone, variance_pct
from .services_estado_resultados import _ER_AREAS_EGRESO, _er_bucket, leer_estado_resultados
from .services_presupuesto_maestro import (
    MONTH_COLUMNS,
    normalize_area_code,
    normalize_version,
)

ZERO = Decimal("0")

# El área "Nómina" replica los sueldos que ya viven dentro de cada área
# (Gastos de Venta, Administración, Logística, Producción). Se muestra como
# vista de control pero NO se suma a los KPI globales para no duplicar dinero.
AREAS_NO_SUMABLES = {"nomina", "resultados"}
CEDULA_PREVIEW_SALT = "reportes.cedula-imss.preview.v1"
CEDULA_PREVIEW_MAX_AGE = 15 * 60
_FECHA_ISO_RE = re.compile(r"\d{4}-\d{2}-\d{2}")


def _conciliacion_fiscal_campo(valor: object) -> dict[str, str] | None:
    """Esquema acotado ``{"base": str, "iva": str}`` con Decimal finito; una
    metadata externa malformada o un importe no numérico nunca se convierte
    en una cifra válida (devuelve ``None``)."""
    if not isinstance(valor, dict) or set(valor) != {"base", "iva"}:
        return None
    salida: dict[str, str] = {}
    for campo in ("base", "iva"):
        texto = valor.get(campo)
        if not isinstance(texto, str) or re.fullmatch(r"-?[0-9]{1,20}(?:\.[0-9]{1,2})?", texto) is None:
            return None
        try:
            monto = Decimal(texto)
        except (InvalidOperation, ValueError):
            return None
        if not monto.is_finite():
            return None
        salida[campo] = texto
    return salida


def _conciliacion_fiscal_detalle(metadata: dict) -> dict[str, object] | None:
    """Conciliación fiscal separada (control bancario vs. control fiscal del
    CFDI del mes) lista para el detalle PVR, sin IDs/cuentas/RFC/XML de las
    referencias originales. El caller ya acreditó con ``real_nativo_vigente``
    que el real AUTO:NATIVO sigue vigente; aquí sólo se exige el esquema
    acotado de la conciliación."""
    recibo = metadata.get("real_nativo")
    if not isinstance(recibo, dict) or not isinstance(recibo.get("referencias"), dict):
        return None
    conciliacion = recibo["referencias"].get("conciliacion_fiscal")
    if not isinstance(conciliacion, dict) or conciliacion.get("estado") not in ("conciliado", "diferencia"):
        return None
    control_bancario = _conciliacion_fiscal_campo(conciliacion.get("control_bancario"))
    control_fiscal = _conciliacion_fiscal_campo(conciliacion.get("control_fiscal"))
    diferencia = _conciliacion_fiscal_campo(conciliacion.get("diferencia"))
    if control_bancario is None or control_fiscal is None or diferencia is None:
        return None
    resultado: dict[str, object] = {
        "estado": conciliacion["estado"],
        "control_bancario": control_bancario,
        "control_fiscal": control_fiscal,
        "diferencia": diferencia,
        "rango_observado": None,
    }
    rango = conciliacion.get("rango_observado")
    if (
        isinstance(rango, dict) and set(rango) == {"desde", "hasta", "nota"}
        and isinstance(rango.get("nota"), str)
        and isinstance(rango.get("desde"), str) and _FECHA_ISO_RE.fullmatch(rango["desde"])
        and isinstance(rango.get("hasta"), str) and _FECHA_ISO_RE.fullmatch(rango["hasta"])
    ):
        try:
            date.fromisoformat(rango["desde"])
            date.fromisoformat(rango["hasta"])
        except ValueError:
            pass
        else:
            resultado["rango_observado"] = {
                "desde": rango["desde"], "hasta": rango["hasta"], "nota": rango["nota"],
            }
    return resultado


def _parse_int(value, default: int) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _fuente_display(
    fuente_real: str, source_types: tuple[str, ...] = ()
) -> dict[str, str]:
    """Traduce el namespace de fuente_real a un badge legible."""
    valor = str(fuente_real or "").strip()
    if valor.startswith("MANUAL:"):
        usuario = valor.split(":", 1)[1]
        return {"kind": "manual", "label": f"Capturado · {usuario}", "capture_help": ""}
    fuentes = set(source_types)
    if valor.startswith("AUTO:"):
        fuentes.update(valor.split(":", 1)[1].split("+"))
    fuentes.discard(ReglaFuenteRubro.FUENTE_MANUAL)
    fuentes_registradas = {
        ReglaFuenteRubro.FUENTE_GASTO_OPERATIVO,
        ReglaFuenteRubro.FUENTE_OBLIGACION_GASTO,
    }
    if fuentes and fuentes.issubset(fuentes_registradas):
        return {
            "kind": "recorded",
            "label": "Calculado desde gastos registrados",
            "capture_help": (
                "Registra el recibo o gasto en la sección Gastos del área; "
                "este renglón se actualizará solo."
            ),
        }
    if fuentes:
        etiquetas = {
            "NOMINA": "Nómina",
            "NOMINA_CONCEPTO": "Concepto de nómina",
            "VENTA_POS": "Ventas Point",
            "BONO_PRODUCCION": "Bonos producción",
            "BONO_VENTAS": "Bonos ventas",
            "CONSUMO_MP": "Consumo MP",
            "LEGADO": "Importado",
        }
        partes = [etiquetas.get(parte, parte) for parte in sorted(fuentes)]
        origen = " + ".join(partes)
        return {
            "kind": "auto",
            "label": "Automático · " + origen,
            "capture_help": f"Este renglón se actualiza desde {origen}; no lo captures aquí.",
        }
    if valor:
        return {"kind": "otro", "label": valor, "capture_help": ""}
    return {"kind": "pendiente", "label": "Pendiente", "capture_help": ""}


def _cobertura_por_area(area_codes: list[str] | None = None) -> list[dict[str, object]]:
    """Rubros activos por área: automatizados, manuales explícitos y sin mapear."""
    filtros = {"activo": True}
    if area_codes is not None:
        filtros["area__codigo__in"] = area_codes
    rubros = (
        RubroPresupuesto.objects.filter(**filtros)
        .select_related("area")
        .prefetch_related(
            Prefetch("reglas_fuente", queryset=ReglaFuenteRubro.objects.filter(activa=True))
        )
    )
    acumulado: dict[str, dict[str, object]] = {}
    for rubro in rubros:
        bucket = acumulado.setdefault(
            rubro.area.codigo,
            {"area": rubro.area.nombre, "codigo": rubro.area.codigo, "orden": rubro.area.orden,
             "total": 0, "auto": 0, "manual": 0, "sin_mapear": 0},
        )
        bucket["total"] += 1
        reglas = list(rubro.reglas_fuente.all())
        if any(r.tipo_fuente != ReglaFuenteRubro.FUENTE_MANUAL for r in reglas):
            bucket["auto"] += 1
        elif reglas:
            bucket["manual"] += 1
        else:
            bucket["sin_mapear"] += 1
    filas = sorted(acumulado.values(), key=lambda item: item["orden"])
    for fila in filas:
        fila["pct_auto"] = int(round(fila["auto"] * 100 / fila["total"])) if fila["total"] else 0
        # Con fuente = automatizado + manual declarado (un rubro MANUAL está
        # resuelto por diseño, no pendiente — ej. CAPEX se captura a mano).
        fila["pct_con_fuente"] = (
            int(round((fila["auto"] + fila["manual"]) * 100 / fila["total"])) if fila["total"] else 0
        )
    return filas


def _areas_resumen_permitidas(user) -> list[str] | None:
    """Áreas visibles en el resumen; None significa alcance global.

    Una responsabilidad explícita prevalece sobre el permiso de lectura general
    para que una jefatura vea únicamente lo que le corresponde. Los perfiles con
    gestión del módulo conservan el tablero completo.
    """
    if can_manage_module(user, "reportes"):
        return None
    codigos = list(
        AreaPresupuestoResponsable.objects.filter(
            usuario=user, puede_capturar=True, area__activa=True
        )
        .order_by("area__orden", "area__nombre")
        .values_list("area__codigo", flat=True)
    )
    if codigos:
        return codigos
    if can_view_reportes(user):
        return None
    raise PermissionDenied("No tienes áreas de presupuesto asignadas.")


def _build_context(request: HttpRequest, area_codes: list[str] | None = None) -> dict[str, object]:
    from .views import _reportes_module_tabs  # import tardío: views.py es pesado

    hoy = timezone.localdate()
    selected_year = max(2020, min(_parse_int(request.GET.get("year"), hoy.year), 2035))
    selected_month = max(1, min(_parse_int(request.GET.get("month"), hoy.month), 12))
    selected_version = normalize_version(request.GET.get("version"))
    selected_area = normalize_area_code(request.GET.get("area") or "")
    if area_codes is not None and selected_area not in area_codes:
        selected_area = ""
    periodo = date(selected_year, selected_month, 1)

    lineas = (
        LineaPresupuestoMensual.objects.filter(
            periodo__year=selected_year, version=selected_version, rubro__activo=True
        )
        .exclude(metadata__has_key="control_presupuesto_nativo")
        .select_related("rubro", "rubro__area", "rubro__sucursal")
        .order_by("rubro__area__orden", "rubro__concepto", "rubro__sucursal__codigo")
    )
    if area_codes is not None:
        lineas = lineas.filter(rubro__area__codigo__in=area_codes)

    from .services_presupuesto_nativo import reglas_reales_nativas, real_nativo_vigente
    from .services_estado_resultados import NATURALEZAS_FINANCIERAS
    reglas_nativas = reglas_reales_nativas(lineas)
    integral = lineas.filter(metadata__has_key='presupuesto_nativo').exists()

    # ---- matriz área × mes -------------------------------------------------
    matriz: dict[str, dict[str, object]] = {}
    detalle: list[dict[str, object]] = []
    for linea in lineas:
        area = linea.rubro.area
        naturaleza = ((linea.rubro.metadata or {}).get('naturaleza_financiera') or
            ((linea.rubro.metadata or {}).get('presupuesto_nativo') or {}).get('naturaleza'))
        real = linea.monto_real
        if linea.fuente_real == 'AUTO:NATIVO' and (
                (linea.metadata or {}).get('sin_datos_fuente') or not real_nativo_vigente(linea, reglas_nativas)):
            real = None
        parcial = bool(naturaleza and (real is None or (linea.fuente_real == 'AUTO:NATIVO'
            and (linea.metadata or {}).get('real_nativo', {}).get('pendientes'))))
        fila = matriz.setdefault(
            (area.codigo,naturaleza) if naturaleza else area.codigo,
            {
                "area": dict((k,v[1]) for k,v in NATURALEZAS_FINANCIERAS.items()).get(naturaleza,area.nombre),
                "codigo": area.codigo,
                "orden": area.orden,
                "meses": {m: {"presupuesto": ZERO, "real": ZERO, "con_real": False, "parcial": False} for _, m in MONTH_COLUMNS},
                "anual_presupuesto": ZERO,
                "anual_real": None,
                "anual_parcial": False,
            },
        )
        mes = linea.periodo.month
        celda = fila["meses"][mes]
        celda["presupuesto"] += linea.monto_presupuesto or ZERO
        celda['parcial'] = celda['parcial'] or parcial
        fila['anual_parcial'] = fila['anual_parcial'] or parcial
        fila["anual_presupuesto"] += linea.monto_presupuesto or ZERO
        if real is not None:
            celda["real"] += real
            celda["con_real"] = True
            fila["anual_real"] = (fila["anual_real"] or ZERO) + real

        # ---- detalle del mes seleccionado ---------------------------------
        if linea.periodo == periodo and (not selected_area or area.codigo == selected_area):
            presupuesto = linea.monto_presupuesto or ZERO
            varianza = (real - presupuesto) if real is not None and not parcial else None
            metadata = linea.metadata or {}
            detalle.append(
                {
                    "area": area.nombre,
                    "area_codigo": area.codigo,
                    "concepto": linea.rubro.concepto,
                    "sucursal": linea.rubro.sucursal.codigo if linea.rubro.sucursal_id else "",
                    "tipo": linea.rubro.tipo,
                    "naturaleza": naturaleza,
                    "parcial": parcial,
                    "presupuesto": presupuesto,
                    "real": real,
                    "varianza": varianza,
                    "varianza_pct": variance_pct(varianza, presupuesto) if varianza is not None else None,
                    "tone": budget_tone(linea.rubro.tipo, varianza) if varianza is not None else "neutral",
                    "fuente": _fuente_display(linea.fuente_real),
                    "sin_datos_fuente": bool(metadata.get("sin_datos_fuente")),
                    "breakdown": metadata.get("real_breakdown") or [],
                    "conciliacion_fiscal": (
                        _conciliacion_fiscal_detalle(metadata)
                        if real is not None and linea.fuente_real == "AUTO:NATIVO"
                        and (metadata.get("fuente_nativa") or {}).get("lector")
                        in ("COMISIONES_BANCARIAS", "COMISIONES_DOCUMENTALES")
                        else None
                    ),
                }
            )

    filas_matriz = sorted(matriz.values(), key=lambda item: item["orden"])
    for fila in filas_matriz:
        fila["meses_lista"] = [
            {"mes": m, **fila["meses"][m]} for _, m in MONTH_COLUMNS
        ]
        celda = fila["meses"][selected_month]
        fila["mes_presupuesto"] = celda["presupuesto"]
        fila["mes_real"] = celda["real"] if celda["con_real"] else None
        fila['mes_parcial'] = celda['parcial']
        varianza = (celda["real"] - celda["presupuesto"]) if celda["con_real"] and not celda['parcial'] else None
        fila["mes_varianza"] = varianza
        fila["mes_varianza_pct"] = variance_pct(varianza, celda["presupuesto"]) if varianza is not None else None

    # ---- KPIs del mes ------------------------------------------------------
    # Sin área seleccionada, las áreas de control (Nómina) no se suman: sus
    # sueldos ya están dentro de las demás áreas y duplicarían el total.
    # Ingresos y egresos NUNCA se suman juntos: un "total general" que los
    # mezcla cuadra al peso pero no significa nada para el negocio (hallazgo
    # de dirección: mayo mostraba $8.9M "presupuestados" = venta + gasto).
    kpis = {
        "ppto_ingresos": ZERO, "real_ingresos": None,
        "ppto_egresos": ZERO, "real_egresos": None,
        "ppto_capex": ZERO, "real_capex": None,
        "capturado": 0, "pendiente": 0, "retenidos": 0,
    }
    separados = {n:{'nombre':nombre, 'presupuesto':ZERO, 'real':None} for n,nombre in
        [('INTERESES','Intereses'),('ISR','Provisión ISR'),('CAPITAL','Principal de créditos')]}
    for row in detalle:
        if row['naturaleza'] in separados:
            item = separados[row['naturaleza']]
            item['presupuesto'] += row['presupuesto']
            if row['real'] is not None:
                item['real'] = (item['real'] or ZERO) + row['real']
            continue
        if area_codes is None and not selected_area and row["area_codigo"] in AREAS_NO_SUMABLES:
            continue
        if row["area_codigo"] == "capex" or row["naturaleza"] == "INVERSION":
            # CAPEX es inversión (se capitaliza y entra al resultado vía
            # depreciación), no gasto del periodo: se muestra aparte y no
            # entra a los egresos ni a la diferencia operativa. Mismo criterio
            # que estado_resultados (CAPEX después de la utilidad operativa).
            ppto_key, real_key = "ppto_capex", "real_capex"
        elif row["tipo"] == RubroPresupuesto.TIPO_INGRESO:
            ppto_key, real_key = "ppto_ingresos", "real_ingresos"
        else:
            ppto_key, real_key = "ppto_egresos", "real_egresos"
        kpis[ppto_key] += row["presupuesto"]
        if row["real"] is not None:
            kpis[real_key] = (kpis[real_key] or ZERO) + row["real"]
            kpis["capturado"] += 1
            if row["sin_datos_fuente"]:
                # Valor retenido de una consolidación previa (fuente sin datos
                # este mes): se suma, pero se advierte que puede estar viejo.
                kpis["retenidos"] += 1
        else:
            kpis["pendiente"] += 1
    kpis["dif_real"] = (kpis["real_ingresos"] or ZERO) - (kpis["real_egresos"] or ZERO)
    kpis["dif_ppto"] = kpis["ppto_ingresos"] - kpis["ppto_egresos"]
    kpis["varianza_egresos"] = (kpis["real_egresos"] or ZERO) - kpis["ppto_egresos"]

    if integral and not selected_area and area_codes is None:
        from rentabilidad.services_conciliacion_fuentes import leer_conciliacion
        fondos = {f['clave']:f for f in leer_conciliacion(periodo,selected_version)['fondos']}
        if any(fondos[k]['real_documentado'] is None or fondos[k]['reales_pendientes'] for k in ('ingresos','costos','operacion')):
            kpis['dif_real'] = None

    # ---- ventas por unidades (regla de dirección: unidades × precio actual) --
    ventas_unidades = None
    puede_ver_ventas = area_codes is None or "ventas" in area_codes
    if puede_ver_ventas and (not selected_area or selected_area == "ventas"):
        from .services_ventas_unidades import comparativo_ventas_unidades

        ventas_unidades = comparativo_ventas_unidades(periodo)

    resumen_limitado = area_codes is not None
    module_tabs = _reportes_module_tabs("presupuesto_vs_real")
    if resumen_limitado:
        module_tabs = [
            {
                "key": "presupuesto_vs_real",
                "url": reverse("reportes:presupuesto_vs_real"),
                "label": "Resumen",
                "active": True,
            },
            {
                "key": "presupuesto_real_captura",
                "url": reverse("reportes:presupuesto_real_captura"),
                "label": "Captura",
                "active": False,
            },
        ]
    areas = AreaPresupuesto.objects.filter(activa=True)
    if area_codes is not None:
        areas = areas.filter(codigo__in=area_codes)
    return {
        'parcial_nativo': any(row['parcial'] for row in detalle),
        "module_tabs": module_tabs,
        "ventas_unidades": ventas_unidades,
        "estado_integral": integral, "naturalezas_separadas": list(separados.values()) if integral else [],
        "areas": areas.order_by("orden", "nombre"),
        "versions": [v for v, _ in LineaPresupuestoMensual.VERSION_CHOICES],
        "month_options": MONTH_COLUMNS,
        "selected_year": selected_year,
        "selected_month": selected_month,
        "selected_month_name": dict((m, name) for name, m in MONTH_COLUMNS)[selected_month],
        "selected_version": selected_version,
        "selected_area": selected_area,
        "matriz": filas_matriz,
        "detalle": detalle,
        "kpis": kpis,
        "cobertura": _cobertura_por_area(area_codes),
        "resumen_limitado": resumen_limitado,
        "puede_capturar": can_manage_module(request.user, "reportes")
        or AreaPresupuestoResponsable.objects.filter(
            usuario=request.user, puede_capturar=True, area__activa=True
        ).exists(),
        "puede_subir_cedulas": _puede_subir_cedulas(request.user),
    }


EXPORT_HEADERS = [
    "Área", "Concepto", "Sucursal", "Tipo", "Presupuesto", "Real", "Varianza", "Varianza %", "Fuente",
]


def _celda_segura(valor: object) -> str:
    """Neutraliza inyección de fórmulas en hojas de cálculo (=, +, -, @, tab, CR)."""
    texto = str(valor or "")
    if texto.startswith(("=", "+", "-", "@", "\t", "\r")):
        return "'" + texto
    return texto


def _export_rows(detalle: list[dict[str, object]]) -> list[list[object]]:
    rows = []
    for row in detalle:
        rows.append(
            [
                _celda_segura(row["area"]),
                _celda_segura(row["concepto"]),
                _celda_segura(row["sucursal"]),
                _celda_segura(row["tipo"]),
                f"{row['presupuesto']:.2f}",
                f"{row['real']:.2f}" if row["real"] is not None else "",
                f"{row['varianza']:.2f}" if row["varianza"] is not None else "",
                f"{row['varianza_pct']:.2f}" if row["varianza_pct"] is not None else "",
                _celda_segura(row["fuente"]["label"]),
            ]
        )
    return rows


def _export_csv(context: dict[str, object]) -> HttpResponse:
    filename = f"presupuesto_vs_real_{context['selected_year']}-{context['selected_month']:02d}.csv"
    response = HttpResponse(content_type="text/csv; charset=utf-8")
    response["Content-Disposition"] = f'attachment; filename="{filename}"'
    writer = csv.writer(response)
    writer.writerow(EXPORT_HEADERS)
    writer.writerows(_export_rows(context["detalle"]))
    return response


def _export_xlsx(context: dict[str, object]) -> HttpResponse:
    from openpyxl import Workbook

    workbook = Workbook()
    sheet = workbook.active
    sheet.title = f"{context['selected_year']}-{context['selected_month']:02d}"
    sheet.append(EXPORT_HEADERS)
    for row in _export_rows(context["detalle"]):
        sheet.append(row)
    buffer = BytesIO()
    workbook.save(buffer)
    filename = f"presupuesto_vs_real_{context['selected_year']}-{context['selected_month']:02d}.xlsx"
    response = HttpResponse(
        buffer.getvalue(),
        content_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )
    response["Content-Disposition"] = f'attachment; filename="{filename}"'
    return response


def _respuesta_corte_revision(request, *, estado_resultados=False, area_codes=None, resumen=False):
    from .services_corte_reportes import leer_corte_reportes
    from .views import _reportes_module_tabs

    try:
        if request.GET.get("export"):
            raise ValidationError("La vista de revisión conserva el corte en pantalla; retira export para consultarlo.")
        context = leer_corte_reportes(revision_id=request.GET.get("revision"),
            digest_esperado=request.GET.get("digest"), area_codes=area_codes)
    except ValidationError as exc:
        return render(request, "reportes/corte_revision.html", {"corte_error": " ".join(exc.messages), "corte_es_er": estado_resultados}, status=400)
    context.update(corte_es_er=estado_resultados, corte_resumen=resumen,
        module_tabs=_reportes_module_tabs("estado_resultados" if estado_resultados else "presupuesto_vs_real"))
    return render(request, "reportes/corte_revision.html", context)


@login_required
def presupuesto_vs_real(request: HttpRequest) -> HttpResponse:
    area_codes = _areas_resumen_permitidas(request.user)
    if "revision" in request.GET or "digest" in request.GET:
        return _respuesta_corte_revision(request, area_codes=area_codes)
    context = _build_context(request, area_codes)
    export = (request.GET.get("export") or "").strip().lower()
    if export in ('csv', 'xlsx') and context['parcial_nativo']:
        return HttpResponse('Parcial · subtotal documentado. Completa los reales antes de descargar.', status=409)
    if export == "csv":
        return _export_csv(context)
    if export == "xlsx":
        return _export_xlsx(context)
    return render(request, "reportes/presupuesto_vs_real.html", context)


# ---------------------------------------------------------------------- #
# Captura distribuida por área                                            #
# ---------------------------------------------------------------------- #


def _areas_capturables(user):
    """Áreas donde puede capturar; None = todas (gestión de reportes)."""
    if can_manage_module(user, "reportes"):
        return None
    codigos = list(
        AreaPresupuestoResponsable.objects.filter(
            usuario=user, puede_capturar=True, area__activa=True
        ).values_list("area__codigo", flat=True)
    )
    if not codigos:
        raise PermissionDenied("No eres responsable de ningún área de presupuesto.")
    return codigos


def _linea_es_capturable(linea: LineaPresupuestoMensual) -> bool:
    """Editable solo lo que NO llena el sistema: sin regla automática activa.

    Una línea consolidada por AUTO nunca se captura a mano (el motor la
    recalcularía); las MANUAL o pendientes sí.
    """
    tiene_regla_auto = any(
        r.activa and r.tipo_fuente != ReglaFuenteRubro.FUENTE_MANUAL
        for r in linea.rubro.reglas_fuente.all()
    )
    return not (tiene_regla_auto or (linea.metadata or {}).get("source_rule_ids"))


def _wants_json(request: HttpRequest) -> bool:
    return (
        "application/json" in request.headers.get("Accept", "")
        or request.headers.get("X-Requested-With") == "XMLHttpRequest"
    )


def _es_admin_presupuesto(user) -> bool:
    return bool(user and user.is_authenticated and (user.is_superuser or can_manage_module(user, "reportes")))


@login_required
def presupuesto_real_captura(request: HttpRequest) -> HttpResponse:
    from .views import _reportes_module_tabs

    areas_permitidas = _areas_capturables(request.user)
    es_admin = _es_admin_presupuesto(request.user)

    hoy = timezone.localdate()
    selected_year = max(2020, min(_parse_int(request.GET.get("year"), hoy.year), 2035))
    selected_month = max(1, min(_parse_int(request.GET.get("month"), hoy.month), 12))
    periodo = date(selected_year, selected_month, 1)

    areas_qs = AreaPresupuesto.objects.filter(activa=True).order_by("orden", "nombre")
    if areas_permitidas is not None:
        areas_qs = areas_qs.filter(codigo__in=areas_permitidas)
    areas = list(areas_qs)
    selected_area = normalize_area_code(request.GET.get("area") or "")
    if selected_area not in {a.codigo for a in areas}:
        selected_area = areas[0].codigo if areas else ""
    selected_area_obj = next((area for area in areas if area.codigo == selected_area), None)

    lineas = (
        LineaPresupuestoMensual.objects.filter(
            periodo=periodo,
            version=LineaPresupuestoMensual.VERSION_ORIGINAL,
            rubro__area__codigo=selected_area,
            rubro__activo=True,
        )
        .select_related("rubro", "rubro__sucursal")
        .prefetch_related("rubro__reglas_fuente")
        .order_by("rubro__concepto", "rubro__sucursal__codigo")
    )

    filas = []
    completos = 0
    for linea in lineas:
        capturable = _linea_es_capturable(linea)
        con_real = linea.monto_real is not None
        if con_real:
            completos += 1
        filas.append(
            {
                "linea": linea,
                "capturable": capturable,
                # Dirección puede sobrescribir un automático (motivo obligatorio)
                # y liberar una captura manual para que vuelva al automático.
                "puede_sobrescribir": es_admin and not capturable,
                "puede_liberar": es_admin and str(linea.fuente_real or "").startswith("MANUAL:"),
                "con_real": con_real,
                "fuente": _fuente_display(
                    linea.fuente_real,
                    tuple(
                        regla.tipo_fuente
                        for regla in linea.rubro.reglas_fuente.all()
                        if regla.activa
                    ),
                ),
            }
        )

    rubros_candidatos = RubroPresupuesto.objects.filter(
        area__codigo=selected_area,
        activo=True,
        tipo__in=[RubroPresupuesto.TIPO_EGRESO, RubroPresupuesto.TIPO_COSTO, RubroPresupuesto.TIPO_CAPEX],
    ).prefetch_related("reglas_fuente").order_by("concepto", "sucursal__codigo")
    fuentes_compatibles = {
        ReglaFuenteRubro.FUENTE_GASTO_OPERATIVO,
        ReglaFuenteRubro.FUENTE_OBLIGACION_GASTO,
        ReglaFuenteRubro.FUENTE_MANUAL,
    }
    rubros_gasto = [
        rubro
        for rubro in rubros_candidatos
        if all(
            not regla.activa or regla.tipo_fuente in fuentes_compatibles
            for regla in rubro.reglas_fuente.all()
        )
    ]
    gastos_recurrentes = list(
        GastoRecurrente.objects.filter(area__codigo=selected_area, activo=True)
        .select_related("area", "rubro", "centro_costo", "categoria_gasto")
        .prefetch_related("versiones")
        .order_by("concepto")
    )
    for recurrente in gastos_recurrentes:
        recurrente.version_actual = next(
            (version for version in recurrente.versiones.all() if version.vigencia_fin is None),
            None,
        )
    obligaciones = list(
        ObligacionGasto.objects.filter(area__codigo=selected_area)
        .filter(
            Q(periodo=periodo)
            | Q(estado__in=[ObligacionGasto.ESTADO_PENDIENTE, ObligacionGasto.ESTADO_PARCIAL])
        )
        .select_related("rubro", "centro_costo", "categoria_gasto", "gasto_recurrente")
        .prefetch_related("pagos", "parcialidades")
        .order_by("fecha_vencimiento", "concepto")[:50]
    )
    for obligacion in obligaciones:
        obligacion.total_pagado_mostrado = sum(
            (pago.monto for pago in obligacion.pagos.all()), Decimal("0.00")
        )
        obligacion.saldo_mostrado = obligacion.monto_reconocido - obligacion.total_pagado_mostrado

    return render(
        request,
        "reportes/presupuesto_real_captura.html",
        {
            "module_tabs": _reportes_module_tabs("presupuesto_vs_real") if can_view_reportes(request.user) else [],
            "areas": areas,
            "selected_area": selected_area,
            "selected_area_obj": selected_area_obj,
            "selected_year": selected_year,
            "selected_month": selected_month,
            "selected_month_name": dict((m, name) for name, m in MONTH_COLUMNS)[selected_month],
            "selected_period_iso": periodo.isoformat(),
            "today_iso": hoy.isoformat(),
            "month_options": MONTH_COLUMNS,
            "filas": filas,
            "completos": completos,
            "total_filas": len(filas),
            "es_admin": es_admin,
            "rubros_gasto": rubros_gasto,
            "centros_costo": CentroCosto.objects.filter(activo=True).order_by("tipo", "nombre"),
            "categorias_gasto": CategoriaGasto.objects.filter(activo=True).order_by("nombre"),
            "gastos_recurrentes": gastos_recurrentes,
            "obligaciones": obligaciones,
            "condiciones_pago": ObligacionGasto.CONDICION_CHOICES,
            "periodicidades": GastoRecurrenteVersion.PERIODICIDAD_CHOICES,
            "tipos_credito": ObligacionGasto.CREDITO_CHOICES,
            "unidades_plazo": ObligacionGasto.PLAZO_CHOICES,
            "metodos_pago": ObligacionGasto.METODO_CHOICES,
        },
    )


def _fecha_post(request: HttpRequest, campo: str, *, default: date | None = None) -> date:
    valor = (request.POST.get(campo) or "").strip()
    if not valor and default is not None:
        return default
    try:
        return date.fromisoformat(valor)
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"Captura una fecha válida para {campo.replace('_', ' ')}.") from exc


def _entero_post(request: HttpRequest, campo: str, *, default=None):
    valor = (request.POST.get(campo) or "").strip()
    if not valor:
        return default
    try:
        return int(valor)
    except ValueError as exc:
        raise ValidationError(f"Captura un número válido para {campo.replace('_', ' ')}.") from exc


def _mes_cobertura_post(request, campo):
    valor = (request.POST.get(campo) or "").strip()
    if not valor:
        return None
    try:
        return date.fromisoformat(valor + "-01")
    except ValueError as exc:
        raise ValidationError("Captura los meses de cobertura con formato AAAA-MM.") from exc


def _respuesta_gasto(request: HttpRequest, ok: bool, mensaje: str, *, status=200, fragmento="gastos-area"):
    if _wants_json(request):
        payload = {
            "ok": ok,
            "toast": {
                "type": "success" if ok else "error",
                "message": mensaje,
                "persistent": not ok,
            },
        }
        if ok:
            destino = request.POST.get("return_to") or reverse("reportes:presupuesto_real_captura")
            if not destino.startswith("/") or destino.startswith("//"):
                destino = reverse("reportes:presupuesto_real_captura")
            payload.update({"redirect": f"{destino.split('#', 1)[0]}#{fragmento}", "reload": True})
        return JsonResponse(payload, status=status)
    from django.contrib import messages

    (messages.success if ok else messages.error)(request, mensaje)
    destino = request.POST.get("return_to") or reverse("reportes:presupuesto_real_captura")
    if not destino.startswith("/") or destino.startswith("//"):
        destino = reverse("reportes:presupuesto_real_captura")
    return redirect(f"{destino.split('#', 1)[0]}#{fragmento}")


def _error_gasto(request: HttpRequest, exc: ValidationError):
    mensaje = " ".join(exc.messages) if hasattr(exc, "messages") else str(exc)
    return _respuesta_gasto(request, False, mensaje, status=400)


@login_required
@require_POST
def presupuesto_gasto_variable_crear(request: HttpRequest) -> HttpResponse:
    try:
        fecha_gasto = _fecha_post(request, "fecha_gasto")
        obligacion = crear_gasto_variable(
            usuario=request.user,
            area=get_object_or_404(AreaPresupuesto, pk=_parse_int(request.POST.get("area_id"), 0)),
            rubro=get_object_or_404(RubroPresupuesto, pk=_parse_int(request.POST.get("rubro_id"), 0)),
            centro_costo=get_object_or_404(CentroCosto, pk=_parse_int(request.POST.get("centro_costo_id"), 0)),
            categoria_gasto=get_object_or_404(
                CategoriaGasto, pk=_parse_int(request.POST.get("categoria_gasto_id"), 0)
            ),
            concepto=request.POST.get("concepto") or "",
            proveedor=request.POST.get("proveedor") or "",
            periodo=_fecha_post(request, "periodo"),
            fecha_gasto=fecha_gasto,
            fecha_vencimiento=_fecha_post(request, "fecha_vencimiento", default=fecha_gasto),
            monto=request.POST.get("monto"),
            condicion_pago=request.POST.get("condicion_pago") or ObligacionGasto.CONDICION_CONTADO,
            metodo_pago_previsto=request.POST.get("metodo_pago_previsto") or "",
            tipo_credito=request.POST.get("tipo_credito") or "",
            plazo_cantidad=_entero_post(request, "plazo_cantidad"),
            plazo_unidad=request.POST.get("plazo_unidad") or "",
            numero_parcialidades=_entero_post(request, "numero_parcialidades", default=1),
            archivo_soporte=request.POST.get("archivo_soporte") or "",
            notas=request.POST.get("notas") or "",
            cobertura_mes_inicio=_mes_cobertura_post(request, "cobertura_mes_inicio"),
            cobertura_mes_fin=_mes_cobertura_post(request, "cobertura_mes_fin"),
        )
    except ValidationError as exc:
        return _error_gasto(request, exc)
    return _respuesta_gasto(
        request,
        True,
        f"Gasto registrado y obligación #{obligacion.pk} creada por ${obligacion.monto_reconocido:,.2f}.",
    )


@login_required
@require_POST
def presupuesto_gasto_recurrente_crear(request: HttpRequest) -> HttpResponse:
    try:
        recurrente = crear_gasto_recurrente(
            usuario=request.user,
            area=get_object_or_404(AreaPresupuesto, pk=_parse_int(request.POST.get("area_id"), 0)),
            rubro=get_object_or_404(RubroPresupuesto, pk=_parse_int(request.POST.get("rubro_id"), 0)),
            centro_costo=get_object_or_404(CentroCosto, pk=_parse_int(request.POST.get("centro_costo_id"), 0)),
            categoria_gasto=get_object_or_404(
                CategoriaGasto, pk=_parse_int(request.POST.get("categoria_gasto_id"), 0)
            ),
            concepto=request.POST.get("concepto") or "",
            proveedor=request.POST.get("proveedor") or "",
            vigencia_inicio=_fecha_post(request, "vigencia_inicio"),
            monto=request.POST.get("monto"),
            dia_vencimiento=_entero_post(request, "dia_vencimiento", default=1),
            periodicidad_meses=_entero_post(request, "periodicidad_meses", default=1),
            condicion_pago=request.POST.get("condicion_pago") or ObligacionGasto.CONDICION_CONTADO,
            metodo_pago_previsto=request.POST.get("metodo_pago_previsto") or "",
            tipo_credito=request.POST.get("tipo_credito") or "",
            plazo_cantidad=_entero_post(request, "plazo_cantidad"),
            plazo_unidad=request.POST.get("plazo_unidad") or "",
            numero_parcialidades=_entero_post(request, "numero_parcialidades", default=1),
            motivo=request.POST.get("motivo") or "",
            archivo_soporte=request.POST.get("archivo_soporte") or "",
        )
    except ValidationError as exc:
        return _error_gasto(request, exc)
    return _respuesta_gasto(request, True, f"Gasto fijo “{recurrente.concepto}” agregado.", fragmento="gastos-fijos")


@login_required
@require_POST
def presupuesto_gasto_recurrente_editar(request: HttpRequest, recurrente_id: int) -> HttpResponse:
    recurrente = get_object_or_404(GastoRecurrente.objects.select_related("area", "rubro"), pk=recurrente_id)
    try:
        editar_gasto_recurrente(
            usuario=request.user,
            recurrente=recurrente,
            vigencia_inicio=_fecha_post(request, "vigencia_inicio"),
            monto=request.POST.get("monto"),
            dia_vencimiento=_entero_post(request, "dia_vencimiento", default=1),
            periodicidad_meses=_entero_post(request, "periodicidad_meses"),
            condicion_pago=request.POST.get("condicion_pago") or ObligacionGasto.CONDICION_CONTADO,
            metodo_pago_previsto=request.POST.get("metodo_pago_previsto") or "",
            tipo_credito=request.POST.get("tipo_credito") or "",
            plazo_cantidad=_entero_post(request, "plazo_cantidad"),
            plazo_unidad=request.POST.get("plazo_unidad") or "",
            numero_parcialidades=_entero_post(request, "numero_parcialidades", default=1),
            motivo=request.POST.get("motivo") or "",
            archivo_soporte=request.POST.get("archivo_soporte") or "",
        )
    except ValidationError as exc:
        return _error_gasto(request, exc)
    return _respuesta_gasto(request, True, "Nueva versión guardada; el historial anterior se conserva.", fragmento="gastos-fijos")


@login_required
@require_POST
def presupuesto_gasto_recurrente_generar(request: HttpRequest, recurrente_id: int) -> HttpResponse:
    recurrente = get_object_or_404(GastoRecurrente.objects.select_related("area"), pk=recurrente_id)
    try:
        obligacion, creada = generar_obligacion_recurrente(
            usuario=request.user,
            recurrente=recurrente,
            periodo=_fecha_post(request, "periodo"),
        )
    except ValidationError as exc:
        return _error_gasto(request, exc)
    mensaje = (
        f"Obligación #{obligacion.pk} generada para el periodo."
        if creada
        else f"La obligación #{obligacion.pk} ya existía; no se duplicó."
    )
    return _respuesta_gasto(request, True, mensaje, fragmento="obligaciones-pagos")


@login_required
@require_POST
def presupuesto_obligacion_pagar(request: HttpRequest, obligacion_id: int) -> HttpResponse:
    obligacion = get_object_or_404(ObligacionGasto.objects.select_related("area"), pk=obligacion_id)
    try:
        pago = registrar_pago(
            usuario=request.user,
            obligacion=obligacion,
            fecha_pago=_fecha_post(request, "fecha_pago"),
            monto=request.POST.get("monto"),
            metodo_pago=request.POST.get("metodo_pago") or "",
            referencia=request.POST.get("referencia") or "",
            notas=request.POST.get("notas") or "",
        )
    except ValidationError as exc:
        return _error_gasto(request, exc)
    return _respuesta_gasto(
        request,
        True,
        f"Pago #{pago.pk} registrado por ${pago.monto:,.2f} mediante {pago.get_metodo_pago_display()}.",
        fragmento="obligaciones-pagos",
    )


@login_required
@require_POST
def presupuesto_real_captura_guardar(request: HttpRequest) -> HttpResponse:
    areas_permitidas = _areas_capturables(request.user)
    wants_json = _wants_json(request)

    def responder(ok: bool, mensaje: str, *, tipo: str = "success", status: int = 200):
        if wants_json:
            return JsonResponse(
                {"ok": ok, "toast": {"type": tipo, "message": mensaje, "persistent": not ok}},
                status=status,
            )
        from django.contrib import messages

        (messages.success if ok else messages.error)(request, mensaje)
        destino = request.POST.get("return_to") or reverse("reportes:presupuesto_real_captura")
        if not destino.startswith("/") or destino.startswith("//"):
            destino = reverse("reportes:presupuesto_real_captura")
        fragmento = f"#linea-{request.POST.get('linea_id', '')}"
        return redirect(destino + fragmento)

    monto_raw = (request.POST.get("monto") or "").strip().replace(",", "").replace("$", "")
    try:
        monto = Decimal(monto_raw).quantize(Decimal("0.01"))
    except Exception:  # noqa: BLE001
        return responder(False, "Captura un monto válido (ej. 1250.50).", tipo="error", status=400)
    if monto < 0:
        return responder(False, "El monto no puede ser negativo.", tipo="error", status=400)

    from django.db import transaction

    # Transacción + bloqueo de fila (recomendación de auditoría): la captura,
    # la consolidación Celery y otro guardado simultáneo no pueden intercalarse.
    with transaction.atomic():
        try:
            linea = (
                LineaPresupuestoMensual.objects.select_for_update()
                .select_related("rubro", "rubro__area")
                .get(pk=_parse_int(request.POST.get("linea_id"), 0))
            )
        except LineaPresupuestoMensual.DoesNotExist:
            return responder(False, "La línea de presupuesto no existe.", tipo="error", status=404)

        if areas_permitidas is not None and linea.rubro.area.codigo not in areas_permitidas:
            return responder(False, "No eres responsable de esta área.", tipo="error", status=403)
        motivo = (request.POST.get("motivo") or "").strip()
        if not _linea_es_capturable(linea):
            # Sobrescribir un automático: solo dirección y con motivo (queda
            # como MANUAL:<usuario>, que el motor respeta — auditoría).
            if not _es_admin_presupuesto(request.user):
                return responder(
                    False,
                    "Este concepto se llena automáticamente desde el sistema; no se captura a mano.",
                    tipo="error",
                    status=409,
                )
            if not motivo:
                return responder(
                    False,
                    "Para sobrescribir un dato automático escribe el motivo (obligatorio).",
                    tipo="error",
                    status=400,
                )

        metadata = dict(linea.metadata or {})
        historial = list(metadata.get("capturas") or [])
        historial.append(
            {
                "usuario": request.user.get_username(),
                "monto": str(monto),
                "anterior": str(linea.monto_real) if linea.monto_real is not None else None,
                "fecha": timezone.now().isoformat(),
                **({"motivo": motivo[:200]} if motivo else {}),
            }
        )
        metadata["capturas"] = historial[-20:]  # historial acotado, nunca se borra lo capturado
        metadata.pop("sin_datos_fuente", None)
        metadata.pop("fuente_sin_datos_en", None)

        linea.monto_real = monto
        linea.fuente_real = f"MANUAL:{request.user.get_username()}"[:100]
        linea.metadata = metadata
        linea.save(update_fields=["monto_real", "fuente_real", "metadata", "actualizado_en"])

    return responder(
        True,
        f"Capturado {linea.rubro.concepto}: ${monto:,.2f}.",
    )


# ---------------------------------------------------------------------- #
# Cédulas IMSS / SIPARE                                                   #
# ---------------------------------------------------------------------- #


def _puede_subir_cedulas(user) -> bool:
    """Administración de reportes, o responsable del área Nómina."""
    from core.access import can_manage_module

    if can_manage_module(user, "reportes"):
        return True
    return AreaPresupuestoResponsable.objects.filter(
        usuario=user, puede_capturar=True, area__codigo="nomina", area__activa=True
    ).exists()


def _nss_enmascarado(nss: str) -> str:
    digitos = "".join(caracter for caracter in str(nss or "") if caracter.isdigit())
    return f"•••• {digitos[-4:]}" if digitos else "Sin NSS"


def _mensaje_cedula_seguro(mensaje: object) -> str:
    return re.sub(r"(?<!\d)\d{7}(\d{4})(?!\d)", r"•••• \1", str(mensaje))


def _serializar_preview_cedula(preview) -> dict[str, object]:
    documentos_registrados = {
        documento.sha256: documento
        for documento in DocumentoCedulaIMSS.objects.filter(
            sha256__in=[documento.sha256 for documento in preview.documentos]
        ).select_related("expediente")
    }
    etiquetas_clase = dict(DocumentoCedulaIMSS.CLASE_CHOICES)
    meses_es = (
        "enero",
        "febrero",
        "marzo",
        "abril",
        "mayo",
        "junio",
        "julio",
        "agosto",
        "septiembre",
        "octubre",
        "noviembre",
        "diciembre",
    )
    meses = [
        {"iso": mes.strftime("%Y-%m"), "label": f"{meses_es[mes.month - 1]} de {mes.year}"}
        for mes in preview.parseada.meses
    ]
    destinos = {("nomina", None)}
    destinos.update(
        (detalle.area_codigo, detalle.sucursal_id)
        for detalle in preview.detalles
        if detalle.empleado_id is not None
    )
    return {
        "tipo": preview.parseada.tipo,
        "registro_patronal": preview.parseada.registro_patronal,
        "meses": meses,
        "total_patronal": str(preview.total_patronal),
        "total_detalle": str(preview.total_detalle),
        "documentos": [
            {
                "clase": documento.clase,
                "clase_label": etiquetas_clase[documento.clase],
                "nombre": documento.nombre_original,
                "tamano": documento.tamano,
                "duplicado": documento.sha256 in documentos_registrados,
                "expediente_id": (
                    documentos_registrados[documento.sha256].expediente_id
                    if documento.sha256 in documentos_registrados
                    else None
                ),
            }
            for documento in preview.documentos
        ],
        "efecto_estimado": {
            "lineas_maximas": len(meses) * len(destinos),
            "destinos": len(destinos),
        },
        "trabajadores": len(preview.detalles),
        "cruzados": sum(detalle.empleado_id is not None for detalle in preview.detalles),
        "sin_cruce": sum(detalle.empleado_id is None for detalle in preview.detalles),
        "detalles": [
            {
                "nss": _nss_enmascarado(detalle.nss),
                "nombre": detalle.nombre_origen,
                "cuota_patronal": str(detalle.cuota_patronal),
                "estado": "Cruzado con RRHH" if detalle.empleado_id else "Sin cruce en RRHH",
            }
            for detalle in preview.detalles
        ],
    }


def _datos_comprobante_preview_cedula(preview, usuario) -> dict[str, object]:
    return {
        "usuario_id": usuario.pk,
        "sha256": sorted(documento.sha256 for documento in preview.documentos),
        "tipo": preview.parseada.tipo,
        "periodo": preview.parseada.periodo.isoformat(),
        "registro_patronal": preview.parseada.registro_patronal,
    }


def _firmar_preview_cedula(preview, usuario) -> str:
    return signing.dumps(
        _datos_comprobante_preview_cedula(preview, usuario),
        salt=CEDULA_PREVIEW_SALT,
        compress=True,
    )


def _validar_comprobante_preview_cedula(token: str, preview, usuario) -> None:
    if not token:
        raise ValueError("Previsualiza los documentos antes de aplicar el expediente.")
    try:
        datos = signing.loads(
            token,
            salt=CEDULA_PREVIEW_SALT,
            max_age=CEDULA_PREVIEW_MAX_AGE,
        )
    except signing.SignatureExpired as exc:
        raise ValueError(
            "La previsualización expiró. Previsualiza nuevamente antes de aplicar."
        ) from exc
    except signing.BadSignature as exc:
        raise ValueError(
            "La previsualización no es válida. Previsualiza nuevamente antes de aplicar."
        ) from exc
    if datos != _datos_comprobante_preview_cedula(preview, usuario):
        raise ValueError(
            "Los documentos o el usuario no coinciden con la previsualización. "
            "Previsualiza nuevamente antes de aplicar."
        )


@login_required
def cedula_imss_importar(request: HttpRequest) -> HttpResponse:
    from .views import _reportes_module_tabs

    if not _puede_subir_cedulas(request.user):
        raise PermissionDenied("No tienes permisos para subir cédulas del IMSS.")

    resumen = None
    preview_token = ""
    error = None
    if request.method == "POST":
        from .services_cedula_expediente import aplicar_expediente, preparar_expediente

        archivos = request.FILES.getlist("documentos")
        if not archivos:
            error = "Selecciona una cédula SUA .xls y, si la tienes, su evidencia EMA o EBA en PDF."
        else:
            try:
                preview = preparar_expediente(archivos, usuario=request.user)
                resumen = _serializar_preview_cedula(preview)
                if "aplicar" in request.POST:
                    _validar_comprobante_preview_cedula(
                        request.POST.get("preview_token", ""), preview, request.user
                    )
                    expediente = aplicar_expediente(preview, usuario=request.user)
                    destino = reverse("reportes:cedula_imss_detalle", args=[expediente.pk])
                    mensaje = "Expediente aplicado y conciliado."
                    if _wants_json(request):
                        return JsonResponse(
                            {
                                "ok": True,
                                "redirect": destino,
                                "toast": {"type": "success", "message": mensaje},
                            }
                        )
                    messages.success(request, mensaje)
                    return redirect(destino)
                preview_token = _firmar_preview_cedula(preview, request.user)
                if _wants_json(request):
                    return JsonResponse(
                        {
                            "ok": True,
                            "preview": resumen,
                            "preview_token": preview_token,
                            "toast": {
                                "type": "info",
                                "message": "Previsualización lista. No se guardó ningún dato.",
                            },
                        }
                    )
            except (RuntimeError, ValueError) as exc:
                error = _mensaje_cedula_seguro(exc)

        if error and _wants_json(request):
            return JsonResponse(
                {
                    "ok": False,
                    "toast": {"type": "error", "message": error, "persistent": True},
                },
                status=400,
            )

    return render(
        request,
        "reportes/cedula_imss_importar.html",
        {
            "module_tabs": _reportes_module_tabs("presupuesto_vs_real")
            if can_view_reportes(request.user)
            else [],
            "resumen": resumen,
            "preview_token": preview_token,
            "error": error,
        },
    )


@login_required
def cedula_imss_detalle(request: HttpRequest, pk: int) -> HttpResponse:
    from .views import _reportes_module_tabs
    from .services_cedula_pago import leer_pago_conciliado

    if not _puede_subir_cedulas(request.user):
        raise PermissionDenied("No tienes permisos para consultar expedientes del IMSS.")
    expediente = get_object_or_404(
        ExpedienteCedulaIMSS.objects.prefetch_related("documentos__detalles__empleado"),
        pk=pk,
    )
    documentos = list(expediente.documentos.all())
    pago_conciliado, error_pago = None, ''
    try:
        pago_conciliado = leer_pago_conciliado(expediente)
    except ValueError as exc:
        error_pago = str(exc)
    pago_bimestral = None
    if expediente.tipo == ExpedienteCedulaIMSS.TIPO_BIMESTRAL:
        referencia_pago = expediente.metadata or {}
        documento_id = referencia_pago.get("comprobante_sipare_documento_id")
        if documento_id:
            candidato = DocumentoCedulaIMSS.objects.select_related("expediente").filter(
                pk=documento_id,
                sha256=referencia_pago.get("comprobante_sipare_sha256"),
                clase=DocumentoCedulaIMSS.CLASE_SIPARE_PDF,
                expediente__tipo=ExpedienteCedulaIMSS.TIPO_MENSUAL,
                expediente__periodo=expediente.periodo,
                expediente__registro_patronal=expediente.registro_patronal,
            ).first()
            if candidato and (candidato.metadata or {}).get("periodo_bimestral") == expediente.periodo.isoformat():
                pago_bimestral = candidato
    sua = next(
        (
            documento
            for documento in documentos
            if documento.clase in (DocumentoCedulaIMSS.CLASE_SUA_XLS, DocumentoCedulaIMSS.CLASE_SUA_PDF)
        ),
        None,
    )
    detalles = []
    if sua is not None:
        detalles = [
            {
                "nss": _nss_enmascarado(detalle.nss),
                "nombre": detalle.nombre_origen,
                "dias": detalle.dias,
                "sdi": detalle.sdi,
                "cuota_patronal": detalle.cuota_patronal,
                "cruce": detalle.get_cruce_estado_display(),
                "empleado": detalle.empleado,
            }
            for detalle in sua.detalles.all()
        ]
    return render(
        request,
        "reportes/cedula_imss_detalle.html",
        {
            "module_tabs": _reportes_module_tabs("presupuesto_vs_real")
            if can_view_reportes(request.user)
            else [],
            "expediente": expediente,
            "documentos": documentos,
            "pago_bimestral": pago_bimestral,
            "pago_conciliado": pago_conciliado,
            "error_pago": error_pago,
            "detalles": detalles,
        },
    )


@login_required
@require_POST
def presupuesto_real_liberar(request: HttpRequest) -> HttpResponse:
    """Devuelve una captura manual al flujo automático (solo dirección).

    Limpia fuente_real: la consolidación nocturna (o la siguiente corrida)
    vuelve a llenar el dato desde su fuente. El historial se conserva.
    """
    from django.contrib import messages
    from django.db import transaction

    if not _es_admin_presupuesto(request.user):
        raise PermissionDenied("Solo dirección puede liberar capturas.")

    wants_json = _wants_json(request)

    def responder(ok: bool, mensaje: str, *, status: int = 200):
        if wants_json:
            return JsonResponse(
                {"ok": ok, "toast": {"type": "success" if ok else "error", "message": mensaje, "persistent": not ok}},
                status=status,
            )
        (messages.success if ok else messages.error)(request, mensaje)
        destino = request.POST.get("return_to") or reverse("reportes:presupuesto_real_captura")
        if not destino.startswith("/") or destino.startswith("//"):
            destino = reverse("reportes:presupuesto_real_captura")
        return redirect(destino + f"#linea-{request.POST.get('linea_id', '')}")

    with transaction.atomic():
        try:
            linea = LineaPresupuestoMensual.objects.select_for_update().select_related("rubro").get(
                pk=_parse_int(request.POST.get("linea_id"), 0)
            )
        except LineaPresupuestoMensual.DoesNotExist:
            return responder(False, "La línea no existe.", status=404)
        if not str(linea.fuente_real or "").startswith("MANUAL:"):
            return responder(False, "Esta línea no tiene captura manual que liberar.", status=409)

        metadata = dict(linea.metadata or {})
        historial = list(metadata.get("capturas") or [])
        historial.append(
            {
                "usuario": request.user.get_username(),
                "accion": "liberado_a_automatico",
                "anterior": str(linea.monto_real) if linea.monto_real is not None else None,
                "fecha": timezone.now().isoformat(),
            }
        )
        metadata["capturas"] = historial[-20:]
        linea.fuente_real = ""
        linea.metadata = metadata
        linea.save(update_fields=["fuente_real", "metadata", "actualizado_en"])

    return responder(True, f"{linea.rubro.concepto}: liberado — el automático lo rellenará en la próxima consolidación.")


# ---------------------------------------------------------------------------
# Estado de resultados (P&L empresa completa)
# ---------------------------------------------------------------------------
# Réplica honesta de la pestaña "GENERAL" del Excel de administración:
# Ingresos − Costos = Utilidad bruta − Egresos por área = Utilidad operativa
# − Inversiones (CAPEX) = Resultado final. A diferencia del Excel, los
# egresos incluyen TODAS las áreas de gasto (no solo administración), y a
# producción se le excluye la materia prima porque ya está en "Costos".



def _er_fila(label: str, bucket, kind: str = "linea", area: str = "", hasta_mes: int = 12) -> dict[str, object]:
    meses = []
    anual_ppto = ZERO
    anual_real = ZERO
    hay_real = False
    pendientes = 0
    sin_fuente = 0
    for m in range(1, 13):
        celda = bucket[m]
        ppto = celda["ppto"]
        pendiente = celda.get("pendientes", 0)
        real = celda["real"] if celda["con_real"] and not pendiente else None
        anual_ppto += ppto
        if m <= hasta_mes:
            pendientes += pendiente
            sin_fuente += celda.get("sin_fuente", 0)
            if celda["con_real"]:
                anual_real += celda["real"]
                hay_real = True
        meses.append({
            "ppto": ppto,
            "real": real,
            "pendientes": pendiente,
            "sin_fuente": celda.get("sin_fuente", 0),
            "real_parcial": celda["real"] if celda["con_real"] and pendiente else None,
            "var": (real - ppto) if real is not None else None,
        })
    return {
        "label": label,
        "kind": kind,
        "area": area,
        "meses": meses,
        "anual_ppto": anual_ppto,
        "anual_real": anual_real if hay_real and not pendientes else None,
        "anual_var": (anual_real - anual_ppto) if hay_real and not pendientes and hasta_mes == 12 else None,
        "pendientes": pendientes,
        "sin_fuente": sin_fuente,
        "anual_real_parcial": anual_real if hay_real and pendientes else None,
    }


def _er_resta(bucket_a, bucket_b) -> dict[int, dict[str, object]]:
    """a − b por mes; el real solo existe donde a lo tiene (gate: ingresos)."""
    out = _er_bucket()
    for m in range(1, 13):
        out[m]["ppto"] = bucket_a[m]["ppto"] - bucket_b[m]["ppto"]
        out[m]["sin_fuente"] = bucket_a[m].get("sin_fuente", 0) + bucket_b[m].get("sin_fuente", 0)
        out[m]["pendientes"] = bucket_a[m].get("pendientes", 0) + bucket_b[m].get("pendientes", 0)
        if bucket_a[m]["con_real"]:
            real_b = bucket_b[m]["real"] if bucket_b[m]["con_real"] else ZERO
            out[m]["real"] = bucket_a[m]["real"] - real_b
            out[m]["con_real"] = True
    return out


def _er_suma(*buckets) -> dict[int, dict[str, object]]:
    out = _er_bucket()
    for m in range(1, 13):
        for b in buckets:
            out[m]["ppto"] += b[m]["ppto"]
            out[m]["pendientes"] += b[m].get("pendientes", 0)
            out[m]["sin_fuente"] += b[m].get("sin_fuente", 0)
            if b[m]["con_real"]:
                out[m]["real"] += b[m]["real"]
                out[m]["con_real"] = True
    return out


@login_required
def estado_resultados(request: HttpRequest) -> HttpResponse:
    if not can_view_reportes(request.user):
        raise PermissionDenied("No tienes permisos para ver Reportes.")

    if "revision" in request.GET or "digest" in request.GET:
        return _respuesta_corte_revision(request, estado_resultados=True)

    from .views import _reportes_module_tabs  # import tardío: views.py es pesado

    hoy = timezone.localdate()
    selected_year = max(2020, min(_parse_int(request.GET.get("year"), hoy.year), 2035))
    selected_version = normalize_version(request.GET.get("version"))

    buckets, detalle, lineas = leer_estado_resultados(selected_year, selected_version)
    reparto = None
    if selected_year == 2026 and selected_version == "ORIGINAL":
        from .services_reparto_historico import reparto_historico
        reparto = reparto_historico(buckets, lineas)
        netas = defaultdict(lambda: ZERO)
        for fila in reparto["detalle"]:
            netas[fila["mes"]] += fila["ventas"]
        for mes, neto in netas.items():
            ingreso = buckets["ingresos"][mes]
            ajuste = neto - ingreso["real"]
            if ajuste:
                # Los conceptos originales conservan su traza. El ajuste
                # concilia su suma con las ventas netas del mismo universo Point.
                puente = detalle.setdefault(("ingresos", "Ajuste a ventas netas de Point"), _er_bucket())
                puente[mes].update(real=ajuste, con_real=True)
                ingreso["real"] = neto

    integral = any(grupo in ('operacion', 'intereses', 'isr', 'capital') for grupo, concepto in detalle)
    meses_con_ingresos = [m for m, celda in buckets["ingresos"].items() if celda["con_real"]]
    hasta_mes_real = max(meses_con_ingresos, default=0)
    egreso_keys = {clave for clave, _ in _ER_AREAS_EGRESO}

    utilidad_bruta = _er_resta(buckets["ingresos"], buckets["costos"])
    egresos_total = _er_suma(*(buckets[clave] for clave in egreso_keys))
    utilidad_operativa = _er_resta(utilidad_bruta, egresos_total)
    if integral:
        for mes in range(1, 13):
            utilidad_operativa[mes]['con_real'] = all(buckets[clave][mes]['con_real']
                for clave in ('ingresos', 'costos', 'operacion'))
    inversion_total = _er_suma(buckets["capex_proyectos"], buckets["capex_equipo"])
    despues_isr = _er_resta(utilidad_operativa, _er_suma(buckets['intereses'], buckets['isr']))
    if integral:
        for mes in range(1, 13):
            despues_isr[mes]['con_real'] = (utilidad_operativa[mes]['con_real']
                and all(buckets[clave][mes]['con_real'] for clave in ('intereses', 'isr')))
    resultado_final = (_er_resta(despues_isr, _er_suma(inversion_total, buckets['capital']))
        if integral else _er_resta(utilidad_operativa, inversion_total))
    resultado_final_label = 'Saldo analítico después de inversión y deuda' if integral else 'Resultado final'
    if integral:
        for mes in range(1, 13):
            resultado_final[mes]['con_real'] = (despues_isr[mes]['con_real']
                and all(buckets[clave][mes]['con_real'] for clave in ('capex_equipo', 'capital')))

    filas = [
        _er_fila("Ingresos", buckets["ingresos"], area="resultados", hasta_mes=hasta_mes_real),
        _er_fila("Costos", buckets["costos"], area="resultados", hasta_mes=hasta_mes_real),
        _er_fila("Utilidad bruta", utilidad_bruta, kind="total", hasta_mes=hasta_mes_real),
    ]
    filas.extend(
        _er_fila(nombre, buckets[clave], area=clave, hasta_mes=hasta_mes_real) for clave, nombre in _ER_AREAS_EGRESO
    )
    filas.append(_er_fila("Utilidad operativa", utilidad_operativa, kind="total", hasta_mes=hasta_mes_real))
    if integral:
        filas.extend([_er_fila('Intereses', buckets['intereses'], hasta_mes=hasta_mes_real),
            _er_fila('Provisión ISR', buckets['isr'], hasta_mes=hasta_mes_real),
            _er_fila('Resultado después de provisión ISR', despues_isr, kind='total', hasta_mes=hasta_mes_real)])
    filas.append(_er_fila("Inversión en proyectos (aperturas)", buckets["capex_proyectos"], area="capex", hasta_mes=hasta_mes_real))
    filas.append(_er_fila("Compras de equipo", buckets["capex_equipo"], area="capex", hasta_mes=hasta_mes_real))
    if integral:
        filas.append(_er_fila('Principal de créditos', buckets['capital'], hasta_mes=hasta_mes_real))
    filas.append(_er_fila(resultado_final_label, resultado_final, kind="total", hasta_mes=hasta_mes_real))

    # ---- desglose por concepto (orden y nombres de los bloques del P&L) ----
    NOMBRES_GRUPO = {
        "ingresos": "Ingresos",
        "costos": "Costos",
        **dict(_ER_AREAS_EGRESO),
        "capex_proyectos": "Inversión en proyectos (aperturas)",
        "capex_equipo": "Compras de equipo",
        'intereses': 'Intereses', 'isr': 'Provisión ISR', 'capital': 'Principal de créditos',
    }
    orden_grupos = ["ingresos", "costos"] + [c for c, _ in _ER_AREAS_EGRESO] + [
        'intereses', 'isr', "capex_proyectos", "capex_equipo", 'capital',
    ]
    desglose = []
    for grupo in orden_grupos:
        conceptos = [
            _er_fila(concepto, bucket, hasta_mes=hasta_mes_real)
            for (g, concepto), bucket in detalle.items()
            if g == grupo
        ]
        if not conceptos:
            continue
        conceptos.sort(key=lambda f: -(f["anual_real"] if f["anual_real"] is not None else ZERO))
        desglose.append({"grupo": NOMBRES_GRUPO[grupo], "conceptos": conceptos})

    por_label = {fila["label"]: fila for fila in filas}
    kpis = {
        "ingresos_real": por_label["Ingresos"]["anual_real"],
        "utilidad_bruta_real": por_label["Utilidad bruta"]["anual_real"],
        "utilidad_operativa_real": por_label["Utilidad operativa"]["anual_real"],
        "resultado_final_real": por_label[resultado_final_label]["anual_real"],
    }
    if kpis["ingresos_real"] and kpis["utilidad_operativa_real"] is not None:
        kpis["margen_operativo_pct"] = (
            kpis["utilidad_operativa_real"] / kpis["ingresos_real"] * 100
        )
    else:
        kpis["margen_operativo_pct"] = None

    if request.GET.get("export") == "reparto":
        from .services_reparto_historico import exportar_reparto
        if reparto and reparto.get("parciales"):
            return HttpResponse("Reparto parcial: subtotal documentado; descarga no disponible.", status=409)
        return exportar_reparto(reparto)

    return render(request, "reportes/estado_resultados.html", {
        "module_tabs": _reportes_module_tabs("estado_resultados"),
        "filas": filas,
        "reparto": reparto,
        "desglose": desglose,
        "kpis": kpis,
        "hasta_mes_real": hasta_mes_real,
        "corte_real_label": dict((m, name) for name, m in MONTH_COLUMNS).get(hasta_mes_real),
        "month_options": MONTH_COLUMNS,
        "selected_year": selected_year,
        'estado_integral': integral,
        "selected_version": selected_version,
        "versions": [v for v, _ in LineaPresupuestoMensual.VERSION_CHOICES],
    })
