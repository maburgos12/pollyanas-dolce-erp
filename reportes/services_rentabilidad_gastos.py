"""Lectura de gastos mensuales reales; nunca consolida ni modifica sus fuentes."""
from datetime import date, timedelta
from calendar import monthrange
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_HALF_UP
import re
import hashlib

from django.db.models import Q
from django.core.exceptions import ValidationError
from django.core.exceptions import SuspiciousFileOperation
from django.core.files.storage import default_storage

from .models import (GastoOperativoMensual, GastoRecurrenteVersion,
                     LineaPresupuestoMensual, ObligacionGasto, ReglaFuenteRubro)

CENTAVO = Decimal("0.01")
FAMILIAS = {"renta", "electricidad", "telefono", "sistemas", "alarmas", "mantenimiento", "otros"}
# Códigos existentes en el catálogo ERP; no se clasifica por fragmentos de texto.
FAMILIA_CODIGO = {"RENTA": "renta", "RENTA_SUC": "renta", "LUZ_SUC": "electricidad",
                  "TELEFONO_SUC": "telefono", "SISTEMAS_CORP": "sistemas",
                  "SISTEMAS_SUC": "sistemas", "ALARMAS_SUC": "alarmas",
                  "MANTENIMIENTO": "mantenimiento", "AGUA_SUC": "otros",
                  "INDIRECTO_SUC": "otros", "SEGUROS_ESTABLECIMIENTO": "otros",
                  "ADMIN_CORP": "otros", "INDIRECTO_PROD": "otros"}
FAMILIA_CONCEPTO = {"arrendamiento local": "renta", "energía eléctrica": "electricidad",
                    "teléfono e internet": "telefono", "mantenimiento equipo/maquinaria": "mantenimiento",
                    "licencias y servicios de sistemas": "sistemas",
                    "servicio de monitoreo de alarmas y seguridad": "alarmas"}
PERSONAL_FUENTES = {"NOMINA", "NOMINA_CONCEPTO", "BONO_PRODUCCION", "BONO_VENTAS"}
PERSONAL_CODIGOS = {"NOMINA", "NOMINA_SUC", "NOMINA_PROD", "NOMINA_CORP", "SIPARE", "IMSS", "INFONAVIT"}


def _archivo_disponible(nombre):
    if not nombre:
        return False
    try:
        return default_storage.exists(nombre) and default_storage.size(nombre) > 0
    except (OSError, SuspiciousFileOperation, ValueError):
        return False


def _empaque_point_documentado(gasto, periodo):
    """Reconoce las asignaciones internas respaldadas por Point."""
    from core.models import AuditLog

    destino = gasto.centro_costo.sucursal_id
    if (gasto.periodo != periodo or not destino
            or gasto.external_key != f"POINT-EMPAQUE-{periodo:%Y-%m}-SUC-{destino}"):
        return None
    eventos = list(AuditLog.objects.filter(
        action__in=("CREATE", "UPDATE"), model="reportes.GastoOperativoMensual", object_id=str(gasto.pk),
        payload__tipo="TRANSFERENCIA_POINT_EMPAQUE_CONFIRMADA", payload__recibo=gasto.archivo_soporte,
    ).values_list("payload", flat=True)[:2])
    if len(eventos) != 1:
        return None
    evidencia = eventos[0]
    ids = evidencia.get("point")
    huella = evidencia.get("sha256") or ""
    if (not isinstance(ids, list) or not ids or not all(type(i) is int and i > 0 for i in ids)
            or len(set(ids)) != len(ids) or evidencia.get("periodo") != periodo.isoformat()
            or evidencia.get("importe") != str(gasto.monto)
            or not isinstance(huella, str) or not re.fullmatch(r"[a-f0-9]{64}", huella)
            or gasto.archivo_soporte != f"reportes/soportes/{periodo:%Y-%m}/point-empaque-{huella[:22]}.json"):
        return None
    try:
        with default_storage.open(gasto.archivo_soporte, "rb") as recibo:
            datos = recibo.read(200_001)
            if len(datos) > 200_000 or hashlib.sha256(datos).hexdigest() != huella:
                return None
    except (OSError, SuspiciousFileOperation, ValueError):
        return None
    return evidencia


def _familia(categoria=None, rubro=None):
    if categoria and (categoria.codigo in PERSONAL_CODIGOS or categoria.bucket == "MANO_OBRA_PROD"):
        return None
    for objeto in (categoria, rubro):
        valor = (getattr(objeto, "metadata", None) or {}).get("familia")
        if valor in FAMILIAS:
            return valor
    if categoria and categoria.codigo in FAMILIA_CODIGO:
        return FAMILIA_CODIGO[categoria.codigo]
    return FAMILIA_CONCEPTO.get(str(getattr(rubro, "concepto", "")).strip().lower())


def _fecha_filtro(valor):
    if not valor:
        return None
    texto = str(valor)
    return date.fromisoformat(texto + "-01" if len(texto) == 7 else texto)


def _cobertura_mes_activa(filtros, periodo):
    """True si cobertura_mensual_documentada del filtro cubre el periodo.

    Acepta string YYYY-MM (valor histórico) o lista explícita de strings YYYY-MM.
    Lista vacía, tipo incorrecto o cualquier elemento inválido → False sin
    habilitar ningún mes. No infiere rangos ni amplía cobertura implícita.
    """
    if not isinstance(filtros, dict):
        return False
    valor = filtros.get('cobertura_mensual_documentada')
    mes_str = f'{periodo:%Y-%m}'
    if isinstance(valor, str):
        return valor == mes_str
    if isinstance(valor, list):
        if not valor:
            return False
        for item in valor:
            if not isinstance(item, str) or not re.fullmatch(r'\d{4}-\d{2}', item):
                return False
            try:
                date.fromisoformat(item + '-01')
            except ValueError:
                return False
        return mes_str in valor
    return False


def _vigente(regla, periodo):
    filtros = regla.filtros or {}
    try:
        desde, hasta = _fecha_filtro(filtros.get("desde")), _fecha_filtro(filtros.get("hasta"))
    except (TypeError, ValueError):
        return False
    return (desde is None or desde <= periodo) and (hasta is None or periodo <= hasta)


def _sucursal(regla):
    return regla.sucursal_id or regla.rubro.sucursal_id


def _reglas_del_mes(reglas, periodo):
    vigentes = [r for r in reglas if _vigente(r, periodo)]
    exactas = [r for r in vigentes if r.tipo_fuente == "OBLIGACION_GASTO"]
    return sorted(exactas or vigentes, key=lambda r: r.pk)


def _repartir(monto, centro, reglas):
    asignaciones = []
    for regla in reglas:
        directo = centro.tipo == "SUCURSAL_VENTA" and centro.sucursal_id == _sucursal(regla)
        try:
            porcentaje = Decimal("100") if directo else Decimal(str((regla.filtros or {}).get("porcentaje", 100)))
            if not porcentaje.is_finite() or not Decimal("0") < porcentaje <= Decimal("100"):
                raise ValueError
        except (ValueError, InvalidOperation):
            raise ValueError("Porcentaje de reparto inválido.") from None
        asignaciones.append((regla, porcentaje, (monto * porcentaje / 100).quantize(CENTAVO, rounding=ROUND_HALF_UP),
                             regla.rubro.area.codigo, _sucursal(regla)))
    total = sum(a[1] for a in asignaciones)
    if total > 100 or (len(asignaciones) > 1 and any(a[0].modo_asignacion != "DISTRIBUCION" for a in asignaciones)):
        raise ValueError("Reglas superpuestas: riesgo de contar dos veces el mismo origen.")
    if total == 100:
        ultima = asignaciones[-1]
        asignaciones[-1] = (*ultima[:2], monto - sum(a[2] for a in asignaciones[:-1]), *ultima[3:])
    return asignaciones, total != 100


def _asignar_cobertura(monto, centro, reglas, inicio, fin, periodo, reparto_documentado=None):
    """Conserva el recibo completo, incluso si cambia su reparto entre meses."""
    meses = [date((inicio.year * 12 + inicio.month - 1 + n) // 12,
                  (inicio.year * 12 + inicio.month - 1 + n) % 12 + 1, 1)
             for n in range((fin.year - inicio.year) * 12 + fin.month - inicio.month + 1)]
    juegos = {}
    historia_incompleta = False
    for mes in meses:
        vigentes = _reglas_del_mes(reglas, mes)
        if not vigentes:
            if mes != periodo:
                historia_incompleta = True
                continue
            raise ValueError("Falta historia de reparto para un mes de la cobertura.")
        verificables = True
        for regla in vigentes:
            directo = centro.tipo == "SUCURSAL_VENTA" and centro.sucursal_id == _sucursal(regla)
            if not directo and not (regla.filtros or {}).get("desde") and regla.actualizado_en.date().replace(day=1) > mes:
                documentado = (reparto_documentado or {}).get(regla.pk)
                esperado = _repartir(monto, centro, [regla])[0][0][2]
                if inicio != fin or documentado != esperado:
                    if mes == periodo:
                        raise ValueError("Sin historia verificable para aplicar el reparto actual.")
                    verificables = False
        if not verificables:
            historia_incompleta = True
            continue
        juegos[mes] = _repartir(monto, centro, vigentes)
    # Cambiar solo la identidad/version de una regla no cambia sus proporciones.
    def firma(asignaciones):
        return sorted((a[3], a[4] or 0, a[1], a[0].signo) for a in asignaciones)
    actual, incompleto = juegos[periodo]
    cambio = historia_incompleta or any(firma(asignaciones) != firma(actual) for asignaciones, _ in juegos.values())
    if cambio:
        if any(parcial for _, parcial in juegos.values()):
            raise ValueError("La historia de reparto no cubre el 100% de cada mes del recibo.")
        actual, incompleto = _repartir(_importe_mensual(monto, inicio, fin, periodo), centro,
                                       _reglas_del_mes(reglas, periodo))
    return actual, cambio, incompleto


def _coincide(regla, centro, categoria_id, obligacion=None):
    if regla.tipo_fuente == "OBLIGACION_GASTO":
        return obligacion is not None and regla.rubro_id == obligacion.rubro_id
    if regla.tipo_fuente != "GASTO_OPERATIVO" or regla.categoria_gasto_id != categoria_id:
        return False
    if regla.centro_costo_id:
        return centro.pk == regla.centro_costo_id
    centro_tipo = (regla.filtros or {}).get("centro_tipo")
    if centro_tipo:
        return centro.tipo == centro_tipo
    return _sucursal(regla) is None or centro.sucursal_id == _sucursal(regla)


def _fila(origen, registro_id, *, sucursal_id=None, area="", familia=None, concepto="",
          monto=None, inicio=None, fin=None, soporte=None, regla=None):
    return dict(origen=origen, registro_id=registro_id, clave=f"{origen}:{registro_id}",
                sucursal_id=sucursal_id, area=area, familia=familia, concepto=concepto,
                monto_original=monto, monto_mensual=None, cobertura_inicio=inicio,
                cobertura_fin=fin, regla_id=regla.pk if regla else None,
                version_recurrente_id=None, vigencia_inicio=None, vigencia_fin=None, base_asignada=None,
                porcentaje=None, soporte=soporte or {}, estado="PENDIENTE", detalle="")


def _pendiente(resultado, fila, motivo):
    resultado["pendientes"].append({**fila, "monto_mensual": None, "estado": "PENDIENTE", "detalle": motivo})


def _pendiente_destinos(resultado, fila, motivo, reglas):
    """Una fuente compartida incompleta afecta a cada destino, no solo al centro."""
    if not reglas:
        _pendiente(resultado, fila, motivo)
        return
    for regla in reglas:
        _pendiente(resultado, {**fila, "regla_id": regla.pk, "sucursal_id": _sucursal(regla),
                              "area": regla.rubro.area.codigo}, motivo)


def _importe_mensual(monto, inicio, fin, periodo):
    meses = (fin.year - inicio.year) * 12 + fin.month - inicio.month + 1
    base = (monto / meses).quantize(Decimal("0.01"), rounding=ROUND_DOWN)
    return monto - base * (meses - 1) if periodo == fin else base


def _prorrateo_aprobado(gasto, reglas, periodo):
    """Admite sólo la porción identificada y aprobada; conserva su carácter estimado."""
    aprobaciones = [(r.filtros or {}).get("prorrateos_aprobados", {}).get(gasto.external_key)
        for r in reglas if _vigente(r, periodo) and _coincide(r, gasto.centro_costo, gasto.categoria_gasto_id)
        and isinstance((r.filtros or {}).get("prorrateos_aprobados"), dict)]
    aprobaciones = [a for a in aprobaciones if isinstance(a, dict)]
    if len(aprobaciones) != 1 or gasto.categoria_gasto.codigo != "LUZ_SUC":
        return None
    aprobacion = aprobaciones[0]
    desde, hasta = gasto.servicio_desde, gasto.servicio_hasta
    if (not aprobacion.get("aprobacion") or not re.fullmatch(r"[0-9a-f]{64}", str(aprobacion.get("sha256_pdf", "")))
            or not desde or not hasta or not 1 <= (hasta - desde).days <= 75
            or str(desde) != aprobacion.get("servicio_desde") or str(hasta) != aprobacion.get("servicio_hasta")
            or gasto.archivo_soporte != aprobacion.get("archivo_soporte")
            or gasto.periodo != periodo or gasto.cobertura_mes_inicio != periodo or gasto.cobertura_mes_fin != periodo):
        return None
    try:
        total = Decimal(str(aprobacion["importe_facturado"]))
        if not total.is_finite() or total <= 0:
            return None
        mes, restante, parte = desde.replace(day=1), total, None
        while mes < hasta:
            siguiente = (mes + timedelta(days=32)).replace(day=1)
            dias = (min(hasta, siguiente) - max(desde, mes)).days
            importe = restante if siguiente >= hasta else (total * dias / (hasta - desde).days).quantize(CENTAVO, rounding=ROUND_HALF_UP)
            restante -= importe
            if mes == periodo:
                parte = importe
            mes = siguiente
        if parte != gasto.monto:
            return None
    except (KeyError, TypeError, ValueError, InvalidOperation):
        return None
    return {"importe_facturado": total, "monto_mensual": parte}


def _ciclos_cfe_intermedios(periodo, reglas):
    """Explica el mes intermedio; no genera consumo, devengo ni un importe cero."""
    from .services_gastos_compromisos import validar_cfdi_soporte
    anterior = (periodo - timedelta(days=1)).replace(day=1)
    siguiente = (periodo + timedelta(days=32)).replace(day=1)
    meses_factura = (anterior, siguiente) if periodo == date(2026, 9, 1) else (anterior,)
    candidatos = []
    for gasto in GastoOperativoMensual.objects.filter(
            periodo__in=meses_factura, tipo_dato="REAL", es_estimado=False,
            categoria_gasto__codigo="LUZ_SUC", cfdi_soporte__rfc_emisor="CFE370814QI0",
            cfdi_soporte__rfc_receptor="GEF211230KR2",
            servicio_desde__isnull=False, servicio_hasta__isnull=False
            ).exclude(obligacion_gasto__estado="CANCELADO").select_related(
                "cfdi_soporte", "centro_costo", "categoria_gasto"):
        desde, hasta, cfdi = gasto.servicio_desde, gasto.servicio_hasta, gasto.cfdi_soporte
        mes_factura = gasto.periodo
        if (hasta.replace(day=1) != mes_factura
                or (hasta.year - desde.year) * 12 + hasta.month - desde.month != 2
                or not 45 <= (hasta - desde).days <= 75
                or not cfdi.fecha_emision or cfdi.fecha_emision.date().replace(day=1) != mes_factura
                or gasto.cobertura_mes_inicio not in (None, mes_factura)
                or gasto.cobertura_mes_fin not in (None, mes_factura)):
            continue
        try:
            validar_cfdi_soporte(gasto, cfdi)
        except ValidationError:
            continue
        candidatos.append(gasto)
    ciclos = {}
    for regla in reglas:
        coincidentes = [g for g in candidatos if _coincide(regla, g.centro_costo, g.categoria_gasto_id)]
        # Para septiembre, el CFDI de octubre que cubre el mes completo es
        # evidencia directa del ciclo. El cargo permanece donde ya se registró.
        posteriores = [g for g in coincidentes if g.periodo == siguiente
                       and g.servicio_desde <= periodo and g.servicio_hasta >= siguiente]
        coincidentes = posteriores or [g for g in coincidentes if g.periodo == anterior]
        if len(coincidentes) != 1:
            continue
        gasto = coincidentes[0]
        ciclos[regla.pk] = dict(
            regla_id=regla.pk, gasto_id=gasto.pk, uuid=gasto.cfdi_soporte.uuid,
            sucursal_id=_sucursal(regla), centro=gasto.centro_costo.nombre,
            area=regla.rubro.area.codigo, familia="electricidad", concepto=regla.rubro.concepto,
            mes_factura=gasto.periodo, importe_facturado=gasto.monto, monto_mensual=None,
            servicio_desde=gasto.servicio_desde, servicio_hasta=gasto.servicio_hasta,
            detalle="Mes intermedio de facturación bimestral CFE. La factura se conserva en su mes; "
                    "no se suma otra vez ni representa consumo cero o una estimación del mes.")
    return ciclos


def _previsto_version(version, reglas, periodo):
    """Reparte el previsto mensual de un contrato vigente con las reglas reales
    de SU PROPIO rubro vigentes del mes; si no hay ninguna, el destino único
    del contrato. Si el reparto es ambiguo o inválido (``_repartir`` lo
    rechaza), no inventa un destino al 100%: regresa vacío y el contrato
    queda sólo como pendiente documental, sin previsto asignado.

    El importe es prorrateado por cadencia (monto / periodicidad_meses): una
    referencia contractual mensual, nunca el recibo real del ciclo.

    ``candidatas`` se restringe al rubro del contrato (no a toda regla con
    igual categoría/centro): dos contratos distintos pueden compartir
    categoría y centro compartido sin compartir reparto.
    """
    recurrente = version.gasto_recurrente
    monto_mensual = (version.monto / version.periodicidad_meses).quantize(CENTAVO, rounding=ROUND_HALF_UP)
    historicas = [r for r in reglas if r.rubro_id == recurrente.rubro_id
                  and _coincide(r, recurrente.centro_costo, recurrente.categoria_gasto_id)]
    candidatas = _reglas_del_mes(historicas, periodo)
    if not candidatas:
        return [(None, Decimal("100"), monto_mensual, recurrente.area.codigo,
                 recurrente.rubro.sucursal_id or recurrente.centro_costo.sucursal_id)]
    try:
        asignaciones, _ = _repartir(monto_mensual, recurrente.centro_costo, candidatas)
    except ValueError:
        return []
    return asignaciones


def _filas_mantenimiento_equipo(resultado, periodo):
    """Real nativo de mantenimiento de equipo (órdenes/fallas cerradas del
    propio periodo), reutilizando la misma política de índice/monto de
    ``PresupuestoRealConsolidacionService`` que ya usa la consolidación de
    presupuesto — nunca el espejo ``AUTO:`` como prueba por sí mismo.

    ``excluir_capturados`` evita sumar aquí un trabajo que ya tiene su propio
    gasto real capturado (confirmación documental o referencia canónica de
    ``external_key`` del mismo periodo): esta lectura no debe repetir lo que
    el bucle de ``GastoOperativoMensual`` ya reconoció por su recibo/CFDI
    propio. ``excluir_estimado`` descarta reportes de falla sin costo_real
    capturado: un estimado histórico nunca se marca como real respaldado aquí.

    ``modo_asignacion`` CONTROL (espejo, no sumable) se excluye igual que en
    el lector principal. ``clave_fuente`` —la huella estable que el propio
    modelo calcula para impedir doble conteo— es la selección canónica: dos
    reglas que coincidan en ella representan el mismo origen económico, así
    que sólo la primera (por ``pk``) se suma; una regla sin huella identificable
    no se acredita aquí (su distribución no está probada) y queda a la
    exigencia normal, nunca repetida como importe completo. El signo de la
    regla se aplica igual que en el lector principal.

    Devuelve ``{rubro_id: (familia, area, sucursal_id)}`` con el real
    respaldado por cierres documentados (ni estimados, ni órdenes abiertas,
    ni trabajos ya capturados por otra fuente, ni reglas de control o
    solapadas): sirve para no reportar pendiente el espejo automático de ese
    rubro ni exigir doble una regla GASTO_OPERATIVO/OBLIGACION_GASTO vacía
    del MISMO destino (familia+área+sucursal), nunca de otra categoría.
    """
    from .services_presupuesto_real import PresupuestoRealConsolidacionService
    reglas = sorted((r for r in ReglaFuenteRubro.objects.filter(
        activa=True, rubro__activo=True, tipo_fuente=ReglaFuenteRubro.FUENTE_MANTENIMIENTO_EQUIPO,
    ).exclude(modo_asignacion=ReglaFuenteRubro.MODO_CONTROL).select_related(
        "rubro__area", "rubro__sucursal", "categoria_gasto") if _vigente(r, periodo)), key=lambda r: r.pk)
    if not reglas:
        return {}
    servicio = PresupuestoRealConsolidacionService()
    index = servicio._build_mant_equipo_index(
        periodo, excluir_capturados=True, excluir_estimado=True, con_fuentes=True)
    rubros_con_real = {}
    claves_vistas = set()
    for regla in reglas:
        clave = regla.clave_fuente
        familia = _familia(regla.categoria_gasto, regla.rubro)
        if not familia:
            continue
        if regla.modo_asignacion != ReglaFuenteRubro.MODO_CANONICA or not clave or clave in claves_vistas:
            fila = _fila("REGLA_FUENTE", regla.pk,
                         sucursal_id=None if regla.rubro.area.codigo == "produccion" else _sucursal(regla),
                         area=regla.rubro.area.codigo, familia=familia,
                         concepto=regla.rubro.concepto, inicio=periodo, fin=periodo, regla=regla)
            _pendiente(resultado, fila, "Asignación de mantenimiento sin origen canónico único; requiere conciliar el reparto.")
            continue
        monto, hubo_datos, fuentes = servicio._monto_mantenimiento_equipo(regla, index, periodo, con_fuentes=True)
        if not hubo_datos or monto <= 0 or not familia:
            continue
        claves_vistas.add(clave)
        area = regla.rubro.area.codigo
        sucursal_id = None if area == "produccion" else _sucursal(regla)
        monto_firmado = monto * regla.signo
        fila = _fila("MANTENIMIENTO_EQUIPO", regla.pk, sucursal_id=sucursal_id,
                     area=area, familia=familia, concepto=regla.rubro.concepto, monto=monto_firmado,
                     inicio=periodo, fin=periodo, regla=regla,
                     soporte={"origen": "ordenes_y_fallas_cerradas", "filtros": regla.filtros, "fuentes": fuentes})
        fila.update(monto_mensual=monto_firmado, porcentaje=Decimal("100"), estado="COMPLETO",
                    referencia_soporte="Órdenes/fallas de mantenimiento cerradas del periodo")
        resultado["filas"].append(fila)
        rubros_con_real[regla.rubro_id] = (familia, area, sucursal_id)
    return rubros_con_real


def _espejo_refacciones_acreditado(linea, filas, gastos):
    """Reconcilia el consolidado auditado sólo contra sus dos fuentes activas."""
    meta = linea.metadata or {}
    soporte = meta.get("soporte_refacciones_batidora")
    reclasificacion = meta.get("reclasificacion_real")
    partes = meta.get("real_breakdown")
    if (not isinstance(soporte, dict) or not isinstance(reclasificacion, dict)
            or type(reclasificacion.get("orden_id")) is not int
            or not isinstance(partes, list) or len(partes) != 2):
        return None

    gasto = next((g for g in gastos if g.pk == soporte.get("gasto_id")), None)
    if not gasto or not gasto.cfdi_soporte_id or gasto.cfdi_soporte_id != soporte.get("cfdi_id"):
        return None

    try:
        por_tipo = {p["tipo_fuente"]: (p["regla_id"], Decimal(str(p["monto"])), p["filtros"])
                    for p in partes}
    except (KeyError, TypeError, InvalidOperation, ValueError):
        return None
    if set(por_tipo) != {"GASTO_OPERATIVO", "MANTENIMIENTO_EQUIPO"}:
        return None
    if any(type(pk) is not int or not monto.is_finite() or monto <= 0
           for pk, monto, _ in por_tipo.values()):
        return None

    reglas = {r.tipo_fuente: (r.pk, r.filtros) for r in ReglaFuenteRubro.objects.filter(
        pk__in=[pk for pk, _, _ in por_tipo.values()], activa=True, rubro_id=linea.rubro_id,
        modo_asignacion=ReglaFuenteRubro.MODO_CANONICA,
    )}
    if reglas != {tipo: (pk, filtros) for tipo, (pk, _, filtros) in por_tipo.items()}:
        return None
    if sum(monto for _, monto, _ in por_tipo.values()) != linea.monto_real:
        return None

    evidencias = []
    for tipo, (pk, monto, _) in por_tipo.items():
        candidatas = [f for f in filas if f["origen"] == tipo and f["regla_id"] == pk]
        if len(candidatas) != 1:
            return None
        fila, = candidatas
        if (fila["estado"] != "COMPLETO" or fila["monto_mensual"] != monto
                or fila["area"] != "produccion" or fila["sucursal_id"] is not None):
            return None
        if tipo == "GASTO_OPERATIVO" and fila["registro_id"] != gasto.pk:
            return None
        if tipo == "MANTENIMIENTO_EQUIPO":
            ordenes = (fila.get("soporte") or {}).get("fuentes") or []
            if not ordenes or any(o["tipo"] == "orden" and o["id"] == reclasificacion["orden_id"] for o in ordenes):
                return None
        evidencias.append({"regla_id": pk, "origen": tipo, "registro_id": fila["registro_id"], "monto": monto})
    return {"linea_id": linea.pk, "monto": linea.monto_real, "cfdi_id": gasto.cfdi_soporte_id, "fuentes": evidencias}


def _alce_exclusion_documentada(rubro, periodo, factura_validada, cache):
    """Ausencia de servicio ALCE ya aprobada y acreditada contra ``core.AuditLog``.

    Contrato mínimo reutilizando campos existentes (sin modelo/API nueva):
    ``RubroPresupuesto.metadata['alce_exclusion_documentada']['audit_id']``
    referencia un ``AuditLog`` con ``action='UPDATE'``, ``model='reportes.RubroPresupuesto'``,
    ``object_id`` igual al propio rubro, y
    ``payload['alce_exclusion_documentada']`` con ``estado='SIN_SERVICIO'``,
    el mismo ``rubro_id`` y, por periodo ``YYYY-MM``, los IDs/UUID/hash del
    CFDI global ALCE que la acreditó. Sólo exime cuando la factura global
    ALCE del PROPIO periodo ya fue validada por el lector (``factura_validada``)
    y coincide exactamente con esos cuatro campos; nunca por nombre, motivo
    o coincidencia parcial. Cualquier tipo, periodo o dato inconsistente —o
    la ausencia de la propia factura validada— conserva el pendiente; nunca
    una excepción silenciosa marca cubierto.
    """
    if rubro.pk in cache:
        return cache[rubro.pk]
    evidencia = None
    if factura_validada is not None:
        try:
            referencia = (rubro.metadata or {}).get("alce_exclusion_documentada")
            audit_id = referencia.get("audit_id") if isinstance(referencia, dict) else None
            if type(audit_id) is int and 0 < audit_id <= 2**63 - 1:
                from core.models import AuditLog
                audit = AuditLog.objects.filter(
                    pk=int(audit_id), model="reportes.RubroPresupuesto",
                    object_id=str(rubro.pk), action="UPDATE").first()
                payload = audit.payload if audit else None
                exclusion = payload.get("alce_exclusion_documentada") if isinstance(payload, dict) else None
                if (isinstance(exclusion, dict) and exclusion.get("estado") == "SIN_SERVICIO"
                        and exclusion.get("rubro_id") == rubro.pk):
                    prueba = (exclusion.get("periodos") or {}).get(f"{periodo:%Y-%m}")
                    if (isinstance(prueba, dict)
                            and prueba.get("gasto_operativo_id") == factura_validada["gasto_operativo_id"]
                            and prueba.get("cfdi_id") == factura_validada["cfdi_id"]
                            and prueba.get("cfdi_uuid") == factura_validada["cfdi_uuid"]
                            and prueba.get("xml_sha256") == factura_validada["xml_sha256"]):
                        evidencia = {"audit_id": int(audit_id), "cfdi_uuid": factura_validada["cfdi_uuid"],
                                     "gasto_operativo_id": factura_validada["gasto_operativo_id"]}
        except (TypeError, ValueError, AttributeError):
            evidencia = None
    cache[rubro.pk] = evidencia
    return evidencia


def _cuota_servicio_incluida(regla, periodo, resultado):
    """Servicio ya incluido en una cuota combinada de OTRO gasto, ya emitido
    como fila económica COMPLETA del propio mes. Contrato mínimo sin modelo
    nuevo: ``ReglaFuenteRubro.filtros['cobertura_en_cuota_documentada'][YYYY-MM]``
    con identidad exacta (``gasto_operativo_id``, ``external_key``,
    ``categoria_gasto_id``, ``centro_costo_id``, ``monto`` como string,
    ``archivo_soporte``, ``regla_fuente_id`` de la fila económica existente) y una
    ``referencia_autorizacion`` no vacía. Exige, contra la fila real del
    propio ``resultado`` y contra ``GastoOperativoMensual`` vigente:
    mes/periodo exactos, REAL no estimado, cada campo de identidad exacto,
    soporte disponible y misma sucursal/área que esta regla. Nunca por monto
    o nombre; una obligación cancelada ya queda fuera de ``resultado`` y de
    la consulta. Cualquier tipo, dato o coincidencia parcial conserva el
    pendiente (fail-closed); nunca inventa un segundo gasto ni importe.
    """
    mapa = (regla.filtros or {}).get("cobertura_en_cuota_documentada")
    if not isinstance(mapa, dict):
        return None
    entrada = mapa.get(f"{periodo:%Y-%m}")
    if not isinstance(entrada, dict):
        return None
    for campo in ("gasto_operativo_id", "categoria_gasto_id", "centro_costo_id", "regla_fuente_id"):
        if type(entrada.get(campo)) is not int or entrada[campo] <= 0:
            return None
    for campo in ("external_key", "monto", "archivo_soporte"):
        if not isinstance(entrada.get(campo), str) or not entrada[campo]:
            return None
    huella = entrada.get("soporte_sha256")
    if not isinstance(huella, str) or not re.fullmatch(r"[0-9a-f]{64}", huella):
        return None
    referencia = entrada.get("referencia_autorizacion")
    if not isinstance(referencia, str) or not referencia.strip():
        return None
    fila = next((f for f in resultado["filas"] if f["estado"] == "COMPLETO"
                 and f["origen"] == "GASTO_OPERATIVO"
                 and f.get("regla_id") == entrada["regla_fuente_id"]
                 and f["soporte"].get("gasto_operativo_id") == entrada["gasto_operativo_id"]), None)
    if (fila is None or fila["sucursal_id"] != _sucursal(regla)
            or fila["area"] != regla.rubro.area.codigo):
        return None
    gasto = (GastoOperativoMensual.objects
             .filter(pk=entrada["gasto_operativo_id"], tipo_dato="REAL", es_estimado=False, periodo=periodo)
             .filter(Q(cobertura_mes_inicio__isnull=True) | Q(cobertura_mes_inicio=periodo))
             .filter(Q(cobertura_mes_fin__isnull=True) | Q(cobertura_mes_fin=periodo))
             .exclude(obligacion_gasto__estado="CANCELADO").first())
    if (gasto is None or gasto.external_key != entrada["external_key"]
            or gasto.categoria_gasto_id != entrada["categoria_gasto_id"]
            or gasto.centro_costo_id != entrada["centro_costo_id"]
            or str(gasto.monto) != entrada["monto"]
            or gasto.archivo_soporte != entrada["archivo_soporte"]
            or not _archivo_disponible(gasto.archivo_soporte)):
        return None
    if (fila.get("porcentaje") != Decimal("100")
            or fila.get("monto_mensual") != gasto.monto
            or fila.get("base_asignada") != gasto.monto):
        return None
    try:
        with default_storage.open(gasto.archivo_soporte, "rb") as archivo:
            digest = hashlib.sha256()
            for fragmento in archivo.chunks():
                digest.update(fragmento)
        if digest.hexdigest() != huella:
            return None
    except (OSError, SuspiciousFileOperation, ValueError):
        return None
    return {"gasto_operativo_id": gasto.pk, "soporte_sha256": huella,
            "referencia_autorizacion": referencia, "regla_fuente_id": entrada["regla_fuente_id"]}


def leer_gastos_mensuales(periodo, *, usar_reparto_consolidado=False, incluir_indirectos_produccion=False):
    """Devuelve filas económicas, pendientes y previstos; importes originales
    siempre intactos.

    ``filas`` contiene importes sumables COMPLETO/PARCIAL. ``pendientes`` nunca
    contiene un importe mensual sumable. ``previstos`` tampoco se suma a lo
    financiero: es la lectura de contratos recurrentes vigentes del mes cuyo
    destino aún no tiene un real que lo sustituya (ver ``destinos_cubiertos``).
    Las fechas de vencimiento/pago son evidencia, no determinan el devengo.
    No invoca consolidación ni recálculos.
    """
    periodo = periodo.replace(day=1)
    resultado = {"filas": [], "pendientes": [], "previstos": []}
    reparto_documentado = {}
    if usar_reparto_consolidado:
        # El desglose guardado prueba el reparto del mes, no una vigencia inventada.
        for linea in LineaPresupuestoMensual.objects.filter(
                periodo=periodo, version="ORIGINAL", rubro__activo=True,
                fuente_real="AUTO:GASTO_OPERATIVO", monto_real__isnull=False):
            meta = linea.metadata or {}
            partes = meta.get("real_breakdown", [])
            if meta.get("sin_datos_fuente") or not isinstance(partes, list) or not partes:
                continue
            try:
                montos = [Decimal(str(p["monto"])) for p in partes]
                if any(not m.is_finite() or m < 0 for m in montos) or sum(montos) != linea.monto_real:
                    continue
                for parte, monto in zip(partes, montos):
                    if parte.get("tipo_fuente") == "GASTO_OPERATIVO":
                        reparto_documentado[int(parte["regla_id"])] = monto
            except (KeyError, TypeError, ValueError, InvalidOperation):
                continue
    reglas = list(ReglaFuenteRubro.objects.filter(activa=True, rubro__activo=True)
                  .select_related("rubro__area", "rubro__sucursal", "categoria_gasto", "centro_costo"))
    personal_rubros = {r.rubro_id for r in reglas if r.tipo_fuente in PERSONAL_FUENTES}
    reglas = [r for r in reglas if r.modo_asignacion != "CONTROL" and r.rubro_id not in personal_rubros
              and r.tipo_fuente in {"GASTO_OPERATIVO", "OBLIGACION_GASTO", "MANUAL"}]
    versiones = list(GastoRecurrenteVersion.objects.filter(
        gasto_recurrente__activo=True, vigencia_inicio__lte=periodo)
        .filter(Q(vigencia_fin__isnull=True) | Q(vigencia_fin__gte=periodo))
        .order_by("gasto_recurrente_id", "-vigencia_inicio", "-pk").distinct("gasto_recurrente_id")
        .select_related("gasto_recurrente__area", "gasto_recurrente__rubro",
                        "gasto_recurrente__categoria_gasto", "gasto_recurrente__centro_costo"))
    claves_aprobadas = {clave for r in reglas if _vigente(r, periodo)
        for clave in ((r.filtros or {}).get("prorrateos_aprobados", {})
                      if isinstance((r.filtros or {}).get("prorrateos_aprobados"), dict) else {})}
    gastos = list(GastoOperativoMensual.objects.filter(tipo_dato="REAL")
                  .filter(Q(es_estimado=False) | Q(external_key__in=claves_aprobadas))
                  .filter(Q(periodo=periodo) | Q(cobertura_mes_inicio__lte=periodo, cobertura_mes_fin__gte=periodo))
                  .exclude(obligacion_gasto__estado="CANCELADO")
                  .select_related("categoria_gasto", "centro_costo", "obligacion_gasto__rubro",
                                  "obligacion_gasto__area", "obligacion_gasto__version_recurrente",
                                  "cfdi_soporte")
                  .prefetch_related("obligacion_gasto__pagos")
                  .order_by("pk"))
    fuentes = [(g, getattr(g, "obligacion_gasto", None)) for g in gastos]
    fuentes += [(None, o) for o in ObligacionGasto.objects.filter(periodo=periodo, gasto_operativo__isnull=True)
                .exclude(estado="CANCELADO").select_related("categoria_gasto", "centro_costo", "rubro", "area", "version_recurrente")
                .prefetch_related("pagos")]
    vistas_reglas, vistas_versiones, rubros_con_fuente = set(), set(), set()
    destinos_cubiertos = set()
    destinos_cubiertos_rubro = set()
    # Para previstos: un real PARCIAL (sin soporte acreditado) ya es un
    # registro de ese destino y sustituye al previsto, aunque no cuente como
    # "cubierto" para la exigencia documental de ``destinos_cubiertos``.
    destinos_con_real = set()
    categorias_alce_con_factura = set()
    rubros_mantenimiento_real = _filas_mantenimiento_equipo(resultado, periodo)
    rubros_con_fuente.update(rubros_mantenimiento_real)
    # Referencia de fuente (no el conjunto público ``rubros_alce_sin_cargo``)
    # para acompañar, con CFDI/cuenta concretos, la ausencia documentada que
    # sustituye la exigencia de recibo de ese contrato puntual.
    alce_sin_cargo_evidencia = {}
    # Huella de la factura global ALCE validada de este periodo (si alguna lo
    # fue): única prueba contra la que se coteja una exclusión documentada
    # (p. ej. Túnel "sin servicio"); None mientras no haya factura validada.
    alce_factura_validada = None
    alce_exclusion_cache = {}
    rubros_alce_exclusion_registrada = set()
    for gasto, obligacion in fuentes:
        periodificacion = _prorrateo_aprobado(gasto, reglas, periodo) if gasto and gasto.es_estimado else None
        if gasto and gasto.es_estimado and not periodificacion:
            continue
        fuente = gasto or obligacion
        categoria, centro = fuente.categoria_gasto, fuente.centro_costo
        cobertura_documentada = any(
            _cobertura_mes_activa(r.filtros, periodo)
            and _vigente(r, periodo) and _coincide(r, centro, categoria.pk, obligacion)
            for r in reglas) if categoria.bucket == 'INDIRECTO_PROD' else False
        es_empaque_point = bool(gasto and categoria.codigo == "EMPAQUE"
                               and periodo in (date(2026, 10, 1), date(2026, 11, 1))
                               and (gasto.external_key or "").startswith(f"POINT-EMPAQUE-{periodo:%Y-%m}-SUC-"))
        empaque = _empaque_point_documentado(gasto, periodo) if es_empaque_point else None
        if not es_empaque_point and (categoria.codigo in PERSONAL_CODIGOS | {"INVERSION", "CAPEX"}
                or categoria.bucket in {"MANO_OBRA_PROD", "EMPAQUE_PROD"}
                or (categoria.capa_objetivo == "FABRICACION" and not (
                    (incluir_indirectos_produccion or cobertura_documentada) and categoria.bucket == "INDIRECTO_PROD"))):
            continue
        if categoria.codigo == "OPEX_TOTAL_SUC":
            continue  # Agregado de otras fuentes, nunca una fuente adicional.
        rubro = obligacion.rubro if obligacion else None
        if rubro and rubro.pk in personal_rubros:
            continue
        historicas = [r for r in reglas if _coincide(r, centro, categoria.pk, obligacion)]
        candidatas = _reglas_del_mes(historicas, periodo)
        familia = _familia(categoria, rubro)
        destino_empaque_valido = empaque and (
            (len(candidatas) == 1 and (
                candidatas[0].pk, candidatas[0].rubro_id, candidatas[0].signo,
            ) == (empaque.get("regla"), empaque.get("rubro"), 1))
            or (not candidatas and centro.tipo == "SUCURSAL_VENTA"
                and empaque.get("destino_directo") == centro.sucursal_id)
        )
        if es_empaque_point and not destino_empaque_valido:
            _pendiente(resultado, _fila(
                "GASTO_OPERATIVO", gasto.pk, sucursal_id=centro.sucursal_id, area="gastos-venta",
                familia="otros", concepto="Empaques recibidos de Point", monto=gasto.monto,
            ), "El recibo de Point o su regla de destino requiere conciliación.")
            continue
        if empaque:
            familia = "otros"
        if not familia:
            familias = {_familia(categoria, r.rubro) for r in candidatas}
            familias.discard(None)
            if len(familias) == 1:
                familia = familias.pop()
        inicio = gasto.cobertura_mes_inicio if gasto else None
        fin = gasto.cobertura_mes_fin if gasto else None
        monto = gasto.monto if gasto else obligacion.monto_reconocido
        archivo = (gasto.archivo_soporte if gasto else "") or (obligacion.archivo_soporte if obligacion else "")
        archivo_disponible = _archivo_disponible(archivo)
        referencia_cfdi = ''
        error_cfdi = ''
        if gasto and gasto.cfdi_soporte_id:
            from .services_gastos_compromisos import validar_cfdi_soporte
            try:
                validar_cfdi_soporte(gasto, gasto.cfdi_soporte)
                referencia_cfdi = gasto.cfdi_soporte.uuid
            except ValidationError as exc:
                error_cfdi = '; '.join(exc.messages)
        soporte = {"archivo": archivo, "gasto_operativo_id": gasto.pk if gasto else None}
        if empaque:
            soporte["lineas_point_empaque"] = empaque["point"]
        if obligacion:
            soporte.update(obligacion_id=obligacion.pk, monto_obligacion=obligacion.monto_reconocido,
                           fecha_vencimiento=obligacion.fecha_vencimiento, estado_pago=obligacion.estado,
                           pagos=[{"id": p.pk, "fecha_pago": p.fecha_pago, "monto": p.monto,
                                   "metodo_pago": p.metodo_pago, "referencia": p.referencia}
                                  for p in obligacion.pagos.all()])
        fila = _fila("GASTO_OPERATIVO" if gasto else "OBLIGACION_GASTO", fuente.pk,
                     sucursal_id=centro.sucursal_id, area=obligacion.area.codigo if obligacion else "",
                     familia=familia, concepto=obligacion.concepto if obligacion else categoria.nombre,
                     monto=monto, inicio=inicio or fuente.periodo, fin=fin or fuente.periodo, soporte=soporte)
        if not fila["familia"]:
            _pendiente_destinos(resultado, fila, "Categoría sin clasificación económica inequívoca.", candidatas)
            continue
        contratos = [v for v in versiones if v.gasto_recurrente.categoria_gasto_id == categoria.pk
                     and v.gasto_recurrente.centro_costo_id == centro.pk
                     and (not rubro or v.gasto_recurrente.rubro_id == rubro.pk)]
        version = obligacion.version_recurrente if obligacion else None
        version_fuente = version or (contratos[0] if not obligacion and len(contratos) == 1
            and all(r.rubro_id == contratos[0].gasto_recurrente.rubro_id for r in candidatas) else None)
        # Real sin obligación ni regla aplicable (regla=None en la asignación)
        # cuyo único vínculo es el contrato recurrente nativo inequívoco de SU
        # PROPIA categoría/centro: identifica el rubro con la misma certeza que
        # una regla, sin comparar nombre ni importe. Acotado a la familia
        # "renta" (alcance de los seis enlaces de este cambio): no amplía
        # cobertura automática a otros servicios recurrentes.
        contrato_unico_sin_obligacion = (version_fuente is not None and obligacion is None
                                          and len(contratos) == 1 and familia == "renta")
        if version_fuente:
            fila.update(version_recurrente_id=version_fuente.pk, vigencia_inicio=version_fuente.vigencia_inicio,
                        vigencia_fin=version_fuente.vigencia_fin)
        if (inicio is None) != (fin is None) or (inicio and (inicio > fin or inicio.day != 1 or fin.day != 1)):
            _pendiente_destinos(resultado, fila, "Cobertura inválida o incompleta.", candidatas)
            continue
        if not inicio and ((version and version.periodicidad_meses > 1)
                           or any(v.periodicidad_meses > 1 for v in contratos)):
            _pendiente_destinos(
                resultado, fila,
                "Servicio de ciclo multimensual conocido sin cobertura explícita.",
                candidatas,
            )
            continue
        inicio, fin = inicio or fuente.periodo, fin or fuente.periodo
        if not inicio <= periodo <= fin:
            continue
        directo_sucursal = centro.tipo == "SUCURSAL_VENTA" and centro.sucursal_id is not None
        if not candidatas and len(contratos) != 1 and not directo_sucursal:
            _pendiente_destinos(resultado, fila, "Falta regla aplicable o contrato recurrente inequívoco.", historicas)
            continue
        reparto_incompleto = False
        asignacion_mensualizada = False
        reparto_alce = False
        if any('cuenta_alce' in (r.filtros or {}) for r in candidatas):
            from .services_reparto_alce import ALCE_RFC, asignaciones_alce, leer_montos_por_cuenta
            try:
                if (not gasto or gasto.es_estimado or inicio != periodo or fin != periodo
                        or not gasto.cfdi_soporte_id or not referencia_cfdi
                        or gasto.cfdi_soporte.rfc_emisor != ALCE_RFC):
                    raise ValueError("Falta un CFDI de ALCE válido para un único mes de servicio.")
                if (obligacion and obligacion.monto_reconocido != monto) or (
                        GastoOperativoMensual.objects.filter(cfdi_soporte_id=gasto.cfdi_soporte_id)
                        .exclude(pk=gasto.pk).exists()):
                    raise ValueError("El CFDI de ALCE tiene un reconocimiento duplicado o no conciliado.")
                cuentas = leer_montos_por_cuenta(
                    gasto.cfdi_soporte.xml_raw, total_esperado=monto, periodo=periodo)
                asignaciones = asignaciones_alce(cuentas, candidatas, monto)
            except ValueError as exc:
                _pendiente_destinos(resultado, fila, str(exc), candidatas)
                continue
            reparto_alce = True
            categorias_alce_con_factura.add(categoria.pk)
            if alce_factura_validada is None:
                import hashlib
                alce_factura_validada = {
                    "gasto_operativo_id": gasto.pk, "cfdi_id": gasto.cfdi_soporte_id,
                    "cfdi_uuid": referencia_cfdi,
                    "xml_sha256": hashlib.sha256(gasto.cfdi_soporte.xml_raw.encode("utf-8")).hexdigest(),
                }
            vistas_reglas.update(r.pk for r in candidatas)
            sin_cargo_candidatas = [r for r in candidatas if r.filtros['cuenta_alce'] not in cuentas]
            resultado.setdefault('rubros_alce_sin_cargo', set()).update(r.rubro_id for r in sin_cargo_candidatas)
            for r in sin_cargo_candidatas:
                alce_sin_cargo_evidencia[r.rubro_id] = {
                    "referencia_cfdi": referencia_cfdi, "cuenta_alce": r.filtros['cuenta_alce'],
                    "gasto_operativo_id": gasto.pk,
                }
        elif not candidatas and len(contratos) == 1:
            contrato = contratos[0].gasto_recurrente
            fila.update(area=contrato.area.codigo, sucursal_id=contrato.rubro.sucursal_id or centro.sucursal_id)
            asignaciones = [(None, Decimal("100"), monto, fila["area"], fila["sucursal_id"])]
        elif not candidatas:
            asignaciones = [(None, Decimal("100"), monto, "gastos-venta", centro.sucursal_id)]
        else:
            try:
                asignaciones, asignacion_mensualizada, reparto_incompleto = _asignar_cobertura(
                    monto, centro, historicas, inicio, fin, periodo, reparto_documentado)
            except ValueError as exc:
                _pendiente_destinos(resultado, fila, str(exc), candidatas)
                continue
            if reparto_incompleto:
                _pendiente_destinos(resultado, fila, "El reparto registrado no cubre el 100% del origen.", candidatas)
        for regla, porcentaje, asignado, area, sucursal_id in asignaciones:
            salida = {**fila, "area": area, "sucursal_id": sucursal_id,
                      "regla_id": regla.pk if regla else None, "porcentaje": porcentaje,
                      "clave": f"{fila['clave']}:REGLA:{regla.pk if regla else 'CONTRATO'}"}
            if reparto_alce:
                salida.update(concepto=regla.rubro.concepto, cuenta_servicio_alce=regla.filtros['cuenta_alce'])
            if area == "produccion":
                salida["sucursal_id"] = None
            elif area == "gastos-venta" and sucursal_id is None:
                _pendiente(resultado, salida, "Sucursal sin resolver; no se reparte entre sucursales.")
                continue
            if regla:
                salida.update(vigencia_inicio=_fecha_filtro((regla.filtros or {}).get("desde")),
                              vigencia_fin=_fecha_filtro((regla.filtros or {}).get("hasta")))
            mensual = asignado if asignacion_mensualizada else _importe_mensual(asignado, inicio, fin, periodo)
            salida.update(monto_mensual=mensual * (regla.signo if regla else 1), base_asignada=asignado,
                          estado="COMPLETO" if (archivo_disponible or referencia_cfdi) and not error_cfdi else "PARCIAL",
                          referencia_soporte=f'CFDI {referencia_cfdi}' if referencia_cfdi else ('Documento adjunto disponible' if archivo_disponible else ''),
                          detalle=error_cfdi or ("" if archivo_disponible or referencia_cfdi else "El soporte no está enlazado a un CFDI ni a un archivo disponible; importe excluido del total respaldado."))
            if obligacion and obligacion.monto_reconocido != monto:
                salida.update(estado="PARCIAL", detalle="El gasto y la obligación difieren; se conserva el gasto y el importe original de la obligación como evidencia.")
            if reparto_incompleto:
                salida.update(estado="PARCIAL", detalle="El reparto registrado no cubre el 100% del origen.")
            if gasto and gasto.servicio_desde and gasto.servicio_hasta:
                dias = (gasto.servicio_hasta - gasto.servicio_desde).days
                if dias > 0:
                    dias_mes = monthrange(periodo.year, periodo.month)[1]
                    if periodificacion:
                        dias_mes = (min(gasto.servicio_hasta, (periodo + timedelta(days=32)).replace(day=1))
                                    - max(gasto.servicio_desde, periodo)).days
                    salida['referencia_servicio'] = dict(gasto_id=gasto.pk,
                        centro=centro.nombre, concepto=fila['concepto'], cfdi=referencia_cfdi,
                        desde=gasto.servicio_desde, hasta=gasto.servicio_hasta,
                        dias=dias, dias_mes=dias_mes,
                        importe_facturado=periodificacion['importe_facturado'] if periodificacion else monto,
                        referencia_mensual=mensual if periodificacion else (monto * dias_mes / dias).quantize(CENTAVO, rounding=ROUND_HALF_UP))
            if periodificacion:
                salida['detalle'] = (salida['detalle'] + " Consumo imputado por días con aprobación registrada; "
                    "la distribución conserva su carácter estimado y el periodo original del recibo.").strip()
            if regla and salida['estado'] == 'COMPLETO':
                destinos_cubiertos.add((regla.rubro_id, categoria.pk, area, salida['sucursal_id']))
                # Destino real COMPLETO sin su propia categoría (p. ej. una
                # regla OBLIGACION_GASTO vacía del mismo rubro): el mismo
                # rubro/área/sucursal ya identifica el contrato de forma
                # inequívoca, sin comparar monto ni nombre.
                destinos_cubiertos_rubro.add((regla.rubro_id, area, salida['sucursal_id']))
            elif contrato_unico_sin_obligacion and salida['estado'] == 'COMPLETO':
                # Sin obligación ni regla GASTO_OPERATIVO aplicable (regla=None):
                # el contrato recurrente nativo inequívoco de la propia
                # categoría/centro del real identifica igual el rubro del
                # destino para la regla OBLIGACION_GASTO vacía del MISMO rubro.
                destinos_cubiertos_rubro.add(
                    (version_fuente.gasto_recurrente.rubro_id, area, salida['sucursal_id']))
            if regla:
                destinos_con_real.add((regla.rubro_id, categoria.pk, area, salida['sucursal_id']))
            resultado["filas"].append(salida)
            if regla:
                vistas_reglas.add(regla.pk)
                rubros_con_fuente.add(regla.rubro_id)
                if regla.tipo_fuente == "OBLIGACION_GASTO":
                    # El gasto enlazado satisface también su regla genérica si
                    # representa exactamente el mismo destino y proporción.
                    # No se agrega una segunda fila ni se cubren otras categorías.
                    for espejo in historicas:
                        if (espejo.tipo_fuente != "GASTO_OPERATIVO" or not _vigente(espejo, periodo)
                                or _sucursal(espejo) != sucursal_id or espejo.rubro.area.codigo != area
                                or espejo.signo != regla.signo):
                            continue
                        try:
                            reparto_espejo, _ = _repartir(monto, centro, [espejo])
                        except ValueError:
                            continue
                        if reparto_espejo[0][1] == porcentaje:
                            vistas_reglas.add(espejo.pk)
            if rubro:
                rubros_con_fuente.add(rubro.pk)
            if version_fuente:
                vistas_versiones.add(version_fuente.pk)
                rubros_con_fuente.add(version_fuente.gasto_recurrente.rubro_id)

    for linea in (LineaPresupuestoMensual.objects.filter(periodo=periodo, version="ORIGINAL", rubro__activo=True)
                  .exclude(monto_real__isnull=True).select_related("rubro__area")):
        rubro = linea.rubro
        if rubro.pk in personal_rubros or rubro.tipo not in {"EGRESO", "COSTO"}:
            continue
        familia = _familia(rubro=rubro)
        if not familia:
            continue
        fila = _fila("LINEA_PRESUPUESTO", linea.pk, sucursal_id=rubro.sucursal_id,
                     area=rubro.area.codigo, familia=familia, concepto=rubro.concepto,
                     monto=linea.monto_real, inicio=periodo, fin=periodo,
                     soporte={"fuente_real": linea.fuente_real, "rubro_id": rubro.pk})
        if linea.fuente_real.startswith("AUTO:"):
            if rubro.pk not in rubros_con_fuente:
                _pendiente(resultado, fila, "Espejo automático sin fuente económica comprobada; no se suma.")
            continue
        mismo_rubro = rubro.pk in rubros_con_fuente
        misma_familia = any(f["sucursal_id"] == rubro.sucursal_id and f["familia"] == familia
                           for f in resultado["filas"])
        if linea.monto_real == 0 and linea.fuente_real.startswith("MANUAL:"):
            capturas = (linea.metadata or {}).get("capturas") or []
            if isinstance(capturas, list) and capturas and isinstance(capturas[-1], dict):
                ultima = capturas[-1]
                if (ultima.get("monto") == "0.00" and ultima.get("motivo")
                        and linea.fuente_real == f"MANUAL:{ultima.get('usuario')}"[:100]):
                    if mismo_rubro or misma_familia:
                        continue
                    conciliacion = (linea.metadata or {}).get("conciliacion_mantenimiento_sin_cargo") or {}
                    if (familia == "mantenimiento" and conciliacion.get("tipo") == "SIN_CARGO_DE_EQUIPO"
                            and conciliacion.get("periodo") == periodo.isoformat()
                            and conciliacion.get("sucursal") == rubro.sucursal_id and conciliacion.get("documento")):
                        resultado.setdefault("ausencias_documentadas", []).append({
                            "origen": "MANTENIMIENTO_SIN_CARGO", "registro_id": linea.pk, "rubro_id": rubro.pk,
                            "sucursal_id": rubro.sucursal_id, "area": rubro.area.codigo, "familia": familia,
                            "concepto": rubro.concepto, "soporte": conciliacion,
                        })
                        continue
        if mismo_rubro:
            espejo = (_espejo_refacciones_acreditado(linea, resultado["filas"], gastos)
                      if linea.fuente_real.startswith("MANUAL:") else None)
            if espejo:
                resultado.setdefault("espejos_acreditados", []).append(espejo)
                continue
            _pendiente(resultado, {**fila, "motivo_revision": "MISMO_RUBRO"},
                       "El mismo rubro tiene otra fuente. Coteja los registros para identificar el gasto.")
        elif misma_familia:
            _pendiente(resultado, {**fila, "motivo_revision": "MISMA_FAMILIA"},
                       "Hay otro gasto de la misma familia en la sucursal. Confirma si corresponde a esta captura.")
        elif not linea.fuente_real.startswith("MANUAL:"):
            _pendiente(resultado, fila, "Fuente consolidada no inequívoca.")
        elif rubro.area.codigo == "gastos-venta" and not rubro.sucursal_id:
            _pendiente(resultado, fila, "Sucursal sin resolver en captura manual.")
        else:
            fila.update(monto_mensual=linea.monto_real, porcentaje=Decimal("100"), estado="PARCIAL",
                        detalle="Real manual identificado; falta comprobar soporte documental.")
            if rubro.area.codigo == "produccion":
                fila["sucursal_id"] = None
            resultado["filas"].append(fila)
            rubros_con_fuente.add(rubro.pk)

    # Una factura global repartida puede acreditar varios contratos, sin copiar el CFDI.
    for version in versiones:
        recurrente = version.gasto_recurrente
        equivalentes = [v for v in versiones if v.gasto_recurrente.rubro_id == recurrente.rubro_id]
        if version.pk in vistas_versiones or version.periodicidad_meses != 1 or len(equivalentes) != 1:
            continue
        reglas_reparto = {r.pk for r in reglas if r.tipo_fuente == "GASTO_OPERATIVO"
            and r.modo_asignacion == "DISTRIBUCION" and r.rubro_id == recurrente.rubro_id
            and (r.categoria_gasto_id == recurrente.categoria_gasto_id or (
                r.categoria_gasto and r.categoria_gasto.codigo in {"INDIRECTO_PROD", "INDIRECTO_SUC"}
                and recurrente.categoria_gasto.codigo in {"INDIRECTO_PROD", "INDIRECTO_SUC"}))}
        partes = [f for f in resultado["filas"] if f["regla_id"] in reglas_reparto
            and f["estado"] == "COMPLETO" and not f["soporte"].get("obligacion_id")
            and f["sucursal_id"] == recurrente.centro_costo.sucursal_id]
        if partes and sum((f["monto_mensual"] for f in partes), Decimal(0)) == version.monto:
            vistas_versiones.add(version.pk)
            vistas_reglas.update(r.pk for r in reglas if r.rubro_id == recurrente.rubro_id
                and _vigente(r, periodo) and (r.tipo_fuente == "OBLIGACION_GASTO" or (
                    r.tipo_fuente == "GASTO_OPERATIVO" and r.modo_asignacion == "CANONICA"
                    and r.categoria_gasto_id == recurrente.categoria_gasto_id
                    and r.centro_costo_id in (None, recurrente.centro_costo_id)
                    and _sucursal(r) == recurrente.centro_costo.sucursal_id)))

    sin_fuente_cfe = [r for r in reglas if r.pk not in vistas_reglas and _vigente(r, periodo)
        and r.tipo_fuente == "GASTO_OPERATIVO" and _familia(r.categoria_gasto, r.rubro) == "electricidad"]
    ciclos_cfe = _ciclos_cfe_intermedios(periodo, sin_fuente_cfe) if sin_fuente_cfe else {}
    for regla in reglas:
        familia = _familia(regla.categoria_gasto, regla.rubro)
        if not _vigente(regla, periodo) or not familia or regla.pk in vistas_reglas:
            continue
        if regla.tipo_fuente == "MANUAL" and regla.rubro_id in rubros_con_fuente:
            continue
        if regla.tipo_fuente == "GASTO_OPERATIVO" and (
                (regla.rubro_id, regla.categoria_gasto_id, regla.rubro.area.codigo,
                 None if regla.rubro.area.codigo == 'produccion' else _sucursal(regla)) in destinos_cubiertos
                # Mismo rubro ya con real nativo de mantenimiento de equipo
                # (órdenes/fallas cerradas): la regla GASTO_OPERATIVO vacía
                # del mismo destino no exige un segundo recibo. Se exige
                # familia+área+sucursal idénticas, no sólo el rubro: una
                # categoría distinta que coincida en rubro no se exime.
                or rubros_mantenimiento_real.get(regla.rubro_id) == (
                    familia, regla.rubro.area.codigo,
                    None if regla.rubro.area.codigo == 'produccion' else _sucursal(regla))):
            continue
        if regla.tipo_fuente == "GASTO_OPERATIVO":
            cuota = _cuota_servicio_incluida(regla, periodo, resultado)
            if cuota:
                resultado.setdefault("ausencias_documentadas", []).append({
                    "origen": "CUOTA_SERVICIO_INCLUIDO", "registro_id": cuota["gasto_operativo_id"],
                    "rubro_id": regla.rubro_id,
                    "sucursal_id": _sucursal(regla), "area": regla.rubro.area.codigo,
                    "familia": familia, "concepto": regla.rubro.concepto, "regla_id": regla.pk,
                    "soporte": cuota,
                    "detalle": "Servicio incluido en una cuota combinada ya reconocida como gasto "
                               "completo del mes; no genera un segundo gasto ni importe.",
                })
                continue
        if regla.tipo_fuente == "OBLIGACION_GASTO":
            # Regla OBLIGACION_GASTO sin categoría/centro propios (el rubro
            # identifica el contrato): un real COMPLETO del mismo
            # rubro/área/sucursal, aunque llegó por una regla GASTO_OPERATIVO
            # distinta y con un importe variable que no coincide con el
            # monto plano del contrato, ya lo acredita. No exime otro
            # rubro/centro ni se basa en nombre o monto.
            if (regla.categoria_gasto_id is None and regla.centro_costo_id is None
                    and (regla.rubro_id, regla.rubro.area.codigo,
                         None if regla.rubro.area.codigo == 'produccion' else _sucursal(regla))
                    in destinos_cubiertos_rubro):
                continue
            evidencia_exclusion = (_alce_exclusion_documentada(
                regla.rubro, periodo, alce_factura_validada, alce_exclusion_cache)
                if familia == "alarmas" else None)
            if evidencia_exclusion:
                if regla.rubro_id not in rubros_alce_exclusion_registrada:
                    resultado.setdefault("ausencias_documentadas", []).append({
                        "origen": "ALCE_EXCLUSION_DOCUMENTADA",
                        "rubro_id": regla.rubro_id,
                        "registro_id": evidencia_exclusion["gasto_operativo_id"],
                        "sucursal_id": _sucursal(regla), "area": regla.rubro.area.codigo,
                        "familia": familia, "concepto": regla.rubro.concepto,
                        "detalle": "Exclusión de servicio ALCE ya aprobada, acreditada contra la factura "
                                   "global validada del periodo.",
                        "referencia_cfdi": evidencia_exclusion["cfdi_uuid"],
                        "audit_id": evidencia_exclusion["audit_id"],
                    })
                    rubros_alce_exclusion_registrada.add(regla.rubro_id)
                continue
        if regla.pk in ciclos_cfe:
            resultado.setdefault("ciclos_facturacion", []).append(ciclos_cfe[regla.pk])
            continue
        fila = _fila("REGLA_FUENTE", regla.pk, sucursal_id=_sucursal(regla), area=regla.rubro.area.codigo,
                     familia=familia, concepto=regla.rubro.concepto, inicio=periodo, fin=periodo, regla=regla)
        _pendiente(resultado, fila, "Falta fuente real o recibo del mes para la regla aplicable.")
    rubros_alce_sin_cargo = resultado.get('rubros_alce_sin_cargo', set())
    for version in versiones:
        recurrente = version.gasto_recurrente
        familia = _familia(recurrente.categoria_gasto, recurrente.rubro)
        if not familia or version.pk in vistas_versiones:
            continue
        # Un gasto real COMPLETO del mismo rubro, categoría, área y sucursal ya
        # acredita este servicio: el contrato plano quedó superado por el desglose
        # y volver a exigirlo sería doble exigencia entre contrato anterior y real
        # validado. La categoría impide que el recibo de otro servicio del mismo
        # rubro lo dé por cubierto; sin real, la sucursal excluida sigue pendiente.
        area_rubro = recurrente.rubro.area.codigo
        destino = (recurrente.rubro_id, recurrente.categoria_gasto_id, area_rubro,
                   None if area_rubro == "produccion"
                   else recurrente.rubro.sucursal_id or recurrente.centro_costo.sucursal_id)
        if destino not in destinos_cubiertos:
            evidencia_sin_cargo = alce_sin_cargo_evidencia.get(recurrente.rubro_id)
            if evidencia_sin_cargo:
                # Ausencia documentada por la factura global de ALCE del propio
                # periodo: esta cuenta no se cobró. No es un pendiente ni una
                # fila económica (sin importe), sólo la referencia de la fuente
                # que acredita la ausencia para este rubro/periodo concretos.
                resultado.setdefault("ausencias_documentadas", []).append({
                    "origen": "ALCE_SIN_CARGO", "registro_id": evidencia_sin_cargo["gasto_operativo_id"],
                    "rubro_id": recurrente.rubro_id,
                    "sucursal_id": recurrente.rubro.sucursal_id or recurrente.centro_costo.sucursal_id,
                    "area": recurrente.area.codigo, "familia": familia, "concepto": recurrente.concepto,
                    "detalle": "Cuenta ALCE sin cargo en la factura global validada del periodo.",
                    "referencia_cfdi": evidencia_sin_cargo["referencia_cfdi"],
                    "cuenta_alce": evidencia_sin_cargo["cuenta_alce"],
                })
            else:
                evidencia_exclusion = (_alce_exclusion_documentada(
                    recurrente.rubro, periodo, alce_factura_validada, alce_exclusion_cache)
                    if familia == "alarmas" else None)
                if evidencia_exclusion:
                    # Exclusión de servicio ALCE ya aprobada y acreditada (DG)
                    # contra la MISMA factura global validada del periodo: no
                    # es un pendiente ni una fila económica, sólo la referencia
                    # auditada que sustenta la ausencia de este rubro/periodo.
                    if recurrente.rubro_id not in rubros_alce_exclusion_registrada:
                        resultado.setdefault("ausencias_documentadas", []).append({
                            "origen": "ALCE_EXCLUSION_DOCUMENTADA",
                            "rubro_id": recurrente.rubro_id,
                            "registro_id": evidencia_exclusion["gasto_operativo_id"],
                            "sucursal_id": recurrente.rubro.sucursal_id or recurrente.centro_costo.sucursal_id,
                            "area": recurrente.area.codigo, "familia": familia, "concepto": recurrente.concepto,
                            "detalle": "Exclusión de servicio ALCE ya aprobada, acreditada contra la factura "
                                       "global validada del periodo.",
                            "referencia_cfdi": evidencia_exclusion["cfdi_uuid"],
                            "audit_id": evidencia_exclusion["audit_id"],
                        })
                        rubros_alce_exclusion_registrada.add(recurrente.rubro_id)
                else:
                    fila = _fila("GASTO_RECURRENTE_VERSION", version.pk, sucursal_id=recurrente.rubro.sucursal_id or recurrente.centro_costo.sucursal_id,
                                 area=recurrente.area.codigo, familia=familia, concepto=recurrente.concepto,
                                 monto=version.monto, inicio=periodo, fin=periodo)
                    _pendiente(resultado, fila, "Contrato vigente sin recibo u obligación real que cubra el mes.")
        # La factura global validada ya determina el cobro ALCE del mes.
        # No revivir contratos planos de esa categoría, incluso sin cuenta
        # mapeada; los pendientes documentales anteriores se conservan.
        if (recurrente.rubro_id in rubros_alce_sin_cargo
                or recurrente.categoria_gasto_id in categorias_alce_con_factura):
            continue
        # El previsto se evalúa por destino repartido, no por el destino único
        # del contrato: una factura real puede cubrir una sucursal del reparto
        # y dejar otra pendiente, y ambas deben seguir siendo visibles. Un real
        # PARCIAL también sustituye su previsto aunque no cuente como cubierto
        # para la exigencia documental (``destinos_cubiertos``).
        for regla, _porcentaje, asignado, area, sucursal_id in _previsto_version(version, reglas, periodo):
            destino_previsto = (regla.rubro_id if regla else recurrente.rubro_id,
                                recurrente.categoria_gasto_id, area,
                                None if area == "produccion" else sucursal_id)
            if destino_previsto in destinos_con_real:
                continue
            resultado["previstos"].append({
                "origen": "GASTO_RECURRENTE_VERSION", "registro_id": version.pk,
                "version_recurrente_id": version.pk, "area": area, "sucursal_id": sucursal_id,
                "familia": familia, "concepto": recurrente.concepto,
                "monto_previsto": asignado, "vigencia_inicio": version.vigencia_inicio,
                "vigencia_fin": version.vigencia_fin, "periodicidad_meses": version.periodicidad_meses,
            })
    if 'rubros_alce_sin_cargo' in resultado:
        resultado['rubros_alce_sin_cargo'] = sorted(resultado['rubros_alce_sin_cargo'])
    return resultado
