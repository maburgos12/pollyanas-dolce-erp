"""Resultado mensual compartido por la tarea y las vistas de Rentabilidad."""
from collections import defaultdict
from decimal import Decimal
from urllib.parse import urlsplit

from .services_rentabilidad_gastos import leer_gastos_mensuales
from .services_rentabilidad_personal import leer_personal_mensual

ZERO = Decimal("0")
ETIQUETAS = {
    "renta": "Renta", "electricidad": "Electricidad (CFE)",
    "telefono": "Teléfono e internet", "sistemas": "Sistemas",
    "alarmas": "Alarmas y seguridad", "mantenimiento": "Mantenimiento",
    "otros": "Otros gastos recurrentes", "nomina": "Nómina ERP",
    "cargas_patronales": "Cargas patronales",
}
CAMPO_FAMILIA = {
    "renta": "renta", "nomina": "nomina_directa", "cargas_patronales": "nomina_directa",
    "electricidad": "servicios_luz_agua", "telefono": "servicios_luz_agua",
    "sistemas": "otros_gastos_fijos", "alarmas": "otros_gastos_fijos", "otros": "otros_gastos_fijos",
    "mantenimiento": "mantenimiento",
}
REQUERIDAS = {"renta", "electricidad", "telefono", "sistemas", "alarmas", "nomina", "cargas_patronales"}
# SIPARE ya alimenta cargas patronales; su ausencia sí reduce la cobertura.
SIN_FUENTE_ACTIVA = set()
AREAS_EXCLUIDAS = {"produccion", "nomina", "resultados", "logistica", "administracion"}


def _campo(fila):
    if fila.get("area") == "administracion":
        return "gastos_admin_prorrateados"
    return CAMPO_FAMILIA.get(fila.get("familia"))


def _sucursales_centrales():
    """Sucursales que son un centro central (CEDIS, logística, planta) y no piso
    de venta: no exigen las familias minoristas aunque tengan ventas Point; su
    costo vive en los costos centrales y el reparto.

    Se identifican por el catálogo canónico de centros de costo, no por nombre ni
    ID. Ante la duda —sin centro registrado— la sucursal se trata como tienda.

    El código ``CEDIS`` de ``core.Sucursal`` es una identidad canónica aparte:
    un centro de costo legado puede seguir tipado ``SUCURSAL_VENTA`` (p. ej.
    ``SUC_CEDIS``) sin que eso lo convierta en piso de venta real.
    """
    from core.models import Sucursal
    from reportes.models import CentroCosto
    cedis_canonico = set(Sucursal.objects.filter(codigo="CEDIS").values_list("id", flat=True))
    con_venta = set(CentroCosto.objects.filter(
        tipo=CentroCosto.TIPO_SUCURSAL, sucursal__isnull=False
    ).exclude(sucursal_id__in=cedis_canonico).values_list("sucursal_id", flat=True))
    centrales = set(CentroCosto.objects.filter(activo=True, sucursal__isnull=False)
                    .exclude(tipo=CentroCosto.TIPO_SUCURSAL)
                    .values_list("sucursal_id", flat=True))
    return (centrales | cedis_canonico) - con_venta


def leer_costos_mensuales(periodo):
    """Sin efectos laterales; las fuentes y el catálogo de centrales se consultan
    una sola vez por mes. `costos_de_sucursal` es un adaptador puro: no consulta
    la base, así que necesita este catálogo ya resuelto en `resultado`.
    """
    from rentabilidad.services_resultado import leer_resultado_mensual
    from rentabilidad.services_transferencias_gastos import (
        leer_domo_recibido, leer_empaque_matriz_recibido, leer_limpieza_recibida,
    )
    gastos = leer_gastos_mensuales(periodo, usar_reparto_consolidado=(periodo.year == 2026 and periodo.month <= 9))
    personal = leer_personal_mensual(periodo)
    centrales = _sucursales_centrales()
    transferencias = leer_limpieza_recibida(periodo, centrales)
    empaques_capturados = {pk for fila in gastos["filas"] for pk in fila["soporte"].get("lineas_point_empaque", ())}
    empaques = leer_empaque_matriz_recibido(periodo, centrales, lineas_capturadas=empaques_capturados)
    domos = leer_domo_recibido(periodo, centrales, lineas_capturadas=empaques_capturados)
    return {
        "periodo": periodo.replace(day=1),
        "resultado": leer_resultado_mensual(periodo),
        "filas": gastos["filas"] + personal["filas"] + transferencias["filas"] + empaques["filas"] + domos["filas"],
        "pendientes": gastos["pendientes"] + personal["pendientes"] + transferencias["pendientes"] + empaques["pendientes"] + domos["pendientes"],
        "previstos": gastos.get("previstos", []),
        "ciclos_facturacion": gastos.get("ciclos_facturacion", []),
        "ausencias_documentadas": gastos.get("ausencias_documentadas", []),
        "espejos_acreditados": gastos.get("espejos_acreditados", []),
        "sucursales_centrales": centrales,
        "transferencias_gastos": transferencias,
    }


def costos_de_sucursal(resultado, sucursal_id):
    """Cobertura por sucursal: mide qué se pudo cargar en vez de aprobar o reprobar.

    Adaptador puro: nunca ejecuta una consulta, incluso con un `resultado`
    sintético (p. ej. en `SimpleTestCase` o consumidores que no pasan por
    `leer_costos_mensuales`). El catálogo de centrales viaja en
    `resultado["sucursales_centrales"]`; si el llamador no lo incluye, la
    sucursal se trata de forma conservadora como comercial (exige las 7
    familias), que es el comportamiento previo a distinguir centrales.

    Un pendiente sin sucursal asignada es un problema del catálogo, no de esta
    sucursal: se informa aparte y no reduce su cobertura.
    """
    filas = [dict(f) for f in resultado["filas"]
             if f["sucursal_id"] == sucursal_id and f["area"] not in AREAS_EXCLUIDAS]
    pendientes = [dict(f) for f in resultado["pendientes"]
                  if f["sucursal_id"] == sucursal_id and f["area"] not in AREAS_EXCLUIDAS]
    previstos = [dict(f) for f in resultado.get("previstos", [])
                 if f["sucursal_id"] == sucursal_id and f["area"] not in AREAS_EXCLUIDAS]
    pendientes_globales = [dict(f) for f in resultado["pendientes"]
                           if f["sucursal_id"] is None and f["area"] not in AREAS_EXCLUIDAS]
    ciclos = [c for c in resultado.get("ciclos_facturacion", [])
              if c["sucursal_id"] == sucursal_id and c["area"] not in AREAS_EXCLUIDAS]
    # Ausencia documentada (p. ej. cuenta ALCE sin cargo en el periodo): no es
    # una fila económica ni cuenta como pendiente, pero sí cubre la familia
    # para no exigir un real ficticio de un contrato que el propio periodo
    # acredita como ausente.
    ausencias = [dict(f) for f in resultado.get("ausencias_documentadas", [])
                 if f["sucursal_id"] == sucursal_id and f["area"] not in AREAS_EXCLUIDAS]
    centrales = resultado.get("sucursales_centrales")
    es_comercial = sucursal_id not in centrales if centrales is not None else True
    # Un centro central no exige las familias minoristas; sólo se mide lo que
    # realmente tiene fuente, sin inventar faltantes de piso de venta.
    requeridas = REQUERIDAS if es_comercial else set()
    presentes = {f["familia"] for f in filas} | {c["familia"] for c in ciclos} | {a["familia"] for a in ausencias}
    faltantes = requeridas - presentes
    ya_pendientes = {f["familia"] for f in pendientes}
    for familia in sorted(faltantes - ya_pendientes):
        pendientes.append({
            "familia": familia, "concepto": ETIQUETAS[familia], "sucursal_id": sucursal_id,
            "origen": "COBERTURA", "registro_id": None, "estado": "PENDIENTE",
            "detalle": "Falta confirmar el gasto del mes o documentar que no aplica a esta sucursal.",
        })
    totales = defaultdict(lambda: ZERO)
    campos = defaultdict(lambda: ZERO)
    for fila in filas:
        familia = fila["familia"]
        soporte = fila.get("soporte") or {}
        archivo = soporte.get("archivo", "") if isinstance(soporte, dict) else soporte
        fila["soporte_referencia"] = archivo
        try:
            url = urlsplit(archivo)
            fila["soporte_url"] = archivo if url.scheme in {"http", "https"} and url.netloc else ""
        except ValueError:
            fila["soporte_url"] = ""
        fila["familia_display"] = ETIQUETAS.get(familia, "Pendiente de clasificación")
        totales[familia] += fila["monto_mensual"]
        campo = _campo(fila)
        if campo:
            campos[campo] += fila["monto_mensual"]
    exigibles = requeridas - SIN_FUENTE_ACTIVA
    cubiertas = exigibles & presentes
    faltantes_exigibles = exigibles - presentes
    bloqueantes = [p for p in pendientes if p["familia"] not in SIN_FUENTE_ACTIVA]
    totales_previsto = defaultdict(lambda: ZERO)
    for fila in previstos:
        fila["familia_display"] = ETIQUETAS.get(fila["familia"], "Pendiente de clasificación")
        totales_previsto[fila["familia"]] += fila["monto_previsto"]
    return {
        "filas": filas, "pendientes": pendientes, "pendientes_globales": pendientes_globales,
        "previstos": previstos, "totales_previsto": dict(totales_previsto),
        "total_previsto": sum(totales_previsto.values(), ZERO),
        "ciclos_facturacion": ciclos, "ausencias_documentadas": ausencias, "es_comercial": es_comercial,
        "totales": dict(totales), "campos": dict(campos), "total": sum(totales.values(), ZERO),
        "familias_cubiertas": sorted(cubiertas),
        "familias_faltantes": sorted(faltantes_exigibles),
        "familias_faltantes_display": [ETIQUETAS[f] for f in sorted(faltantes_exigibles)],
        "familias_sin_fuente": sorted(SIN_FUENTE_ACTIVA & faltantes),
        "cobertura_pct": int(round(100 * len(cubiertas) / len(exigibles))) if exigibles else 100,
        "completo": bool(filas) and not bloqueantes and not faltantes_exigibles
        and all(f["estado"] == "COMPLETO" for f in filas),
    }


def aplicar_costos_en_memoria(rentabilidad, resultado):
    """Único adaptador del snapshot. Nunca guarda; el caller decide la escritura.

    Los importes previos sin fuente se conservan en BD, fuera de la lectura
    actual. Un componente conocido sustituye el total anterior; no lo maximiza.
    """
    resumen = costos_de_sucursal(resultado, rentabilidad.sucursal_id)
    conservados = []
    for campo in set(CAMPO_FAMILIA.values()) | {"gastos_admin_prorrateados"}:
        if campo in resumen["campos"]:
            setattr(rentabilidad, campo, resumen["campos"][campo])
        elif getattr(rentabilidad, campo):
            conservados.append(campo)
            if "resultado" in resultado:
                setattr(rentabilidad, campo, ZERO)
    if "resultado" in resultado:
        from rentabilidad.services_resultado import aplicar_resultado
        aplicar_resultado(rentabilidad, resultado["resultado"])
    resumen["campos_previos_conservados"] = conservados
    resumen["completo"] = resumen["completo"] and not conservados
    rentabilidad.gastos_mensuales = resumen
    rentabilidad._fuente_gastos_completa = resumen["completo"]
    rentabilidad.calcular_estado()
    return resumen
