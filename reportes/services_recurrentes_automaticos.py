"""Materialización acotada de obligaciones RENTA vía opt-in explícito por rubro.

Reutiliza generar_obligacion_recurrente (locking/idempotencia/cobertura/permisos);
esta capa sólo decide SI corresponde invocarla para un contrato y nunca crea
GastoOperativoMensual/ObligacionGasto directamente. Sin opt-in no se crea nada.

Contrato de opt-in, en RubroPresupuesto.metadata['automatizacion_recurrentes']:
    {"contratos": [<GastoRecurrente.id>, ...], "desde": "YYYY-MM", "autorizacion": "<referencia>",
     "actor_id": <id de usuario, OPCIONAL>}

El actor de cada obligación es, si el opt-in declara un 'actor_id' explícito,
ESE usuario exacto (nunca se sustituye por el creador si resulta inválido);
si no lo declara, es el propio creado_por del contrato (GastoRecurrente) —
útil cuando ese campo es NULL en datos históricos, sin reescribir su historia.
Nunca se autoeleva a un usuario distinto del declarado ni se hardcodea un id
en código; no se crean permisos, grupos ni se toca can_manage_module.

En ambos casos se revalida activo + permiso nativo vigente
(usuario_puede_capturar_area) justo antes de invocar la escritura. Esa
revalidación NO está protegida por los candados de rubro/contrato/centro: un
cambio concurrente de is_active o de AreaPresupuestoResponsable en otra
transacción no se bloquea ni se serializa con ésta — sólo se vuelve a leer
cada vez que corre el lote, igual que el resto del opt-in.

Toda la elegibilidad (opt-in, versión única, actor) se vuelve a leer DESPUÉS de
tomar los candados (orden fijo: rubro → contrato → centro de costo, igual en
cada corrida) para que una edición concurrente del opt-in o de la versión no
pueda colarse entre la lectura inicial y la escritura. El candado sobre
CentroCosto sirve para que dos contratos de RUBROS distintos que apuntan
al mismo destino (centro+categoría) del mismo mes no generen ambos un real.

Si, bajo ese mismo candado, existe OTRO contrato también autorizado (opt-in
propio con su id exacto y vigente) y activo con versión vigente para el MISMO
destino y mes, el destino es ambiguo: no se sabe cuál de los dos es la renta
real, así que NINGUNO de los dos se materializa (no se elige "el primero" por
orden de procesamiento). Un contrato sin opt-in propio o fuera de su propia
vigencia nunca cuenta como competidor ni bloquea a uno autorizado inequívoco.

Cada contrato corre en su propio savepoint: una falla inesperada revierte sólo
su escritura, se registra (nunca se oculta) y no bloquea a los demás contratos
del lote. Al terminar el lote, si hubo al menos una falla inesperada se levanta
ErroresInesperadosMaterializacion para que la tarea existente la capture y
dispare su retry nativo; los contratos que ya se materializaron son
idempotentes, así que un reintento del lote completo no los duplica.
"""
from __future__ import annotations

import logging
from datetime import date

from django.contrib.auth import get_user_model
from django.core.exceptions import PermissionDenied, ValidationError
from django.db import models, transaction

from .models import CentroCosto, GastoOperativoMensual, GastoRecurrente, ObligacionGasto, RubroPresupuesto
from .services_gastos_compromisos import generar_obligacion_recurrente, usuario_puede_capturar_area

logger = logging.getLogger(__name__)

CATEGORIAS_RENTA = {"RENTA", "RENTA_SUC"}

RESULTADO_CREADO = "CREADO"
RESULTADO_OMITIDO = "OMITIDO"
RESULTADO_ERROR = "ERROR"


class ErroresInesperadosMaterializacion(Exception):
    """Al menos un contrato tuvo una falla inesperada (ver 'resultados').

    Se levanta DESPUÉS de intentar todo el lote: no bloquea a otros contratos,
    pero sí hace que la tarea que la invoca no termine en éxito silencioso.
    """

    def __init__(self, resultados: list[dict]):
        self.resultados = resultados
        errores = [f for f in resultados if f["resultado"] == RESULTADO_ERROR]
        detalle = "; ".join(f"contrato={f['contrato_id']} causa={f['causa']}" for f in errores)
        super().__init__(f"{len(errores)} contrato(s) con falla inesperada: {detalle}")


def _parse_mes(valor) -> date | None:
    if not isinstance(valor, str):
        return None
    partes = valor.split("-")
    if len(partes) != 2 or len(partes[0]) != 4 or len(partes[1]) != 2:
        return None
    try:
        return date(int(partes[0]), int(partes[1]), 1)
    except (TypeError, ValueError):
        return None


def _opt_in(rubro: RubroPresupuesto) -> tuple[list[int], date, str, int | None] | None:
    """Opt-in válido del rubro, o None si está ausente o malformado.

    rubro.metadata puede no ser un dict (dato corrupto/legado): se falla
    cerrado (None) en vez de AttributeError. 'actor_id' es OPCIONAL: si está
    presente debe ser un entero positivo estricto (nunca bool); si no lo es,
    el opt-in completo se trata como malformado (falla cerrado), igual que un
    'contratos'/'autorizacion'/'desde' inválidos.
    """
    metadata = rubro.metadata if isinstance(rubro.metadata, dict) else {}
    config = metadata.get("automatizacion_recurrentes")
    if not isinstance(config, dict):
        return None
    contratos = config.get("contratos")
    autorizacion = config.get("autorizacion")
    if (
        not isinstance(contratos, list) or not contratos
        or any(type(c) is not int or c < 1 for c in contratos)
        or len(set(contratos)) != len(contratos)
        or not isinstance(autorizacion, str) or not autorizacion.strip()
    ):
        return None
    desde = _parse_mes(config.get("desde"))
    if desde is None:
        return None
    actor_id = config.get("actor_id")
    if "actor_id" in config and (type(actor_id) is not int or actor_id < 1):
        return None
    return contratos, desde, autorizacion, actor_id


def _destino_cubierto(*, centro_costo_id: int, categoria_gasto_id: int, periodo: date) -> bool:
    """Un real o una obligación ya existente —de CUALQUIER contrato, incluso de
    otro rubro— para el mismo centro+categoría y mes es el mismo destino
    económico. Cubre tanto el real cuyo propio 'periodo' es el buscado como el
    real de otro mes cuya cobertura (cobertura_mes_inicio/fin) ya alcanza este."""
    reales = GastoOperativoMensual.objects.filter(
        centro_costo_id=centro_costo_id, categoria_gasto_id=categoria_gasto_id,
        tipo_dato=GastoOperativoMensual.TIPO_DATO_REAL, es_estimado=False,
    ).filter(
        models.Q(periodo=periodo)
        | models.Q(cobertura_mes_inicio__lte=periodo, cobertura_mes_fin__gte=periodo)
    )
    if reales.exists():
        return True
    return (
        ObligacionGasto.objects
        .filter(centro_costo_id=centro_costo_id, categoria_gasto_id=categoria_gasto_id, periodo=periodo)
        .exclude(estado=ObligacionGasto.ESTADO_CANCELADO)
        .exists()
    )


def _contratos_competidores(*, excluir_id: int, centro_costo_id: int, categoria_gasto_id: int, periodo: date) -> list[int]:
    """Otros GastoRecurrente —de CUALQUIER rubro— que también están activos,
    con opt-in PROPIO válido (su id exacto, vigente para este periodo) y con
    una versión vigente, para el MISMO centro+categoría. Si esta lista no está
    vacía, el destino es ambiguo: ninguno de los dos se materializa.

    Un contrato sin opt-in propio o fuera de su propia vigencia NUNCA cuenta
    aquí, para no bloquear a un contrato autorizado inequívoco.
    """
    competidores: list[int] = []
    candidatos = (
        GastoRecurrente.objects
        .filter(centro_costo_id=centro_costo_id, categoria_gasto_id=categoria_gasto_id, activo=True)
        .exclude(pk=excluir_id)
        .select_related("rubro")
    )
    for candidato in candidatos:
        if not candidato.rubro.activo:
            continue
        opt_in = _opt_in(candidato.rubro)
        if opt_in is None:
            continue
        contratos_ids, desde, _autorizacion, _actor_id = opt_in
        if candidato.pk not in contratos_ids or periodo < desde:
            continue
        tiene_version_vigente = candidato.versiones.filter(vigencia_inicio__lte=periodo).filter(
            models.Q(vigencia_fin__isnull=True) | models.Q(vigencia_fin__gte=periodo)
        ).exists()
        if not tiene_version_vigente:
            continue
        competidores.append(candidato.pk)
    return competidores


def _resolver_actor(*, recurrente: GastoRecurrente, actor_id: int | None):
    """Actor que ejecutará generar_obligacion_recurrente.

    Si el opt-in declaró 'actor_id' explícito, es ESE usuario exacto, sin
    sustituirlo nunca por el creador del contrato si resulta inválido. Si no
    lo declaró, es el propio creado_por del contrato (comportamiento previo).
    En ambos casos se revalida activo + permiso nativo vigente
    (usuario_puede_capturar_area) antes de usarlo. Devuelve (actor, "") o
    (None, causa) sin crear permisos, grupos ni tocar can_manage_module.
    """
    if actor_id is not None:
        User = get_user_model()
        actor = User.objects.filter(pk=actor_id).first()
        origen = "El actor explícito del opt-in"
    else:
        actor = recurrente.creado_por
        origen = "El creador del contrato"
    if actor is None or not actor.is_active:
        return None, f"{origen} no existe o está inactivo; no se autoeleva a otro usuario."
    if not usuario_puede_capturar_area(actor, recurrente.area):
        return None, f"{origen} no tiene permiso vigente para capturar el área del contrato."
    return actor, ""


def _fila(*, rubro_id, contrato_id, periodo, resultado, causa="", obligacion_id=None, autorizacion=None):
    return {
        "rubro_id": rubro_id,
        "contrato_id": contrato_id,
        "periodo": periodo.isoformat(),
        "resultado": resultado,
        "causa": causa,
        "obligacion_id": obligacion_id,
        "autorizacion": autorizacion,
    }


def _procesar_contrato(*, rubro: RubroPresupuesto, contrato_id: int, periodo: date) -> dict:
    """Revalida TODA la elegibilidad bajo candado (orden fijo rubro → contrato
    → centro de costo) justo antes de invocar generar_obligacion_recurrente,
    y aísla cualquier falla inesperada en el savepoint de este contrato."""
    base = dict(rubro_id=rubro.pk, contrato_id=contrato_id, periodo=periodo)
    try:
        with transaction.atomic():
            rubro_fresco = RubroPresupuesto.objects.select_for_update().get(pk=rubro.pk)
            opt_in = _opt_in(rubro_fresco)
            if opt_in is None:
                return _fila(**base, resultado=RESULTADO_OMITIDO,
                    causa="Opt-in ausente o malformado en metadata del rubro (revalidado bajo candado).")
            contratos_ids, desde, autorizacion, actor_id = opt_in
            if contrato_id not in contratos_ids:
                return _fila(**base, resultado=RESULTADO_OMITIDO,
                    causa="El contrato ya no está autorizado en el opt-in vigente del rubro.",
                    autorizacion=autorizacion)
            if periodo < desde:
                return _fila(**base, resultado=RESULTADO_OMITIDO,
                    causa=f"Automatización vigente desde {desde:%Y-%m}; el periodo es anterior.",
                    autorizacion=autorizacion)

            recurrente = (
                GastoRecurrente.objects
                .select_for_update(of=('self',))
                .select_related("centro_costo", "categoria_gasto", "area", "creado_por")
                .filter(pk=contrato_id)
                .first()
            )
            if recurrente is None or recurrente.rubro_id != rubro_fresco.pk:
                return _fila(**base, resultado=RESULTADO_OMITIDO,
                    causa="El contrato no existe o no pertenece a este rubro.", autorizacion=autorizacion)
            if recurrente.categoria_gasto.codigo not in CATEGORIAS_RENTA:
                return _fila(**base, resultado=RESULTADO_OMITIDO,
                    causa=f"Fuera de alcance: categoría '{recurrente.categoria_gasto.codigo}' no es RENTA.",
                    autorizacion=autorizacion)
            if not (
                recurrente.activo and rubro_fresco.activo
                and recurrente.centro_costo.activo and recurrente.categoria_gasto.activo
            ):
                return _fila(**base, resultado=RESULTADO_OMITIDO,
                    causa="Contrato, rubro, centro de costo o categoría inactivos.", autorizacion=autorizacion)

            centro = CentroCosto.objects.select_for_update().get(pk=recurrente.centro_costo_id)
            if _destino_cubierto(
                centro_costo_id=centro.pk, categoria_gasto_id=recurrente.categoria_gasto_id, periodo=periodo,
            ):
                return _fila(**base, resultado=RESULTADO_OMITIDO,
                    causa=(
                        "Ya existe un real u obligación de este centro/categoría/mes "
                        "(de este contrato u otro); no se materializa."
                    ),
                    autorizacion=autorizacion)

            competidores = _contratos_competidores(
                excluir_id=recurrente.pk, centro_costo_id=centro.pk,
                categoria_gasto_id=recurrente.categoria_gasto_id, periodo=periodo,
            )
            if competidores:
                return _fila(**base, resultado=RESULTADO_OMITIDO,
                    causa=(
                        "Destino ambiguo: otro(s) contrato(s) autorizado(s), activo(s) y vigente(s) "
                        f"apuntan al mismo centro/categoría/mes ({sorted(competidores)}); "
                        "no se elige uno arbitrariamente."
                    ),
                    autorizacion=autorizacion)

            versiones_vigentes = list(
                recurrente.versiones.filter(vigencia_inicio__lte=periodo).filter(
                    models.Q(vigencia_fin__isnull=True) | models.Q(vigencia_fin__gte=periodo)
                )
            )
            if len(versiones_vigentes) != 1:
                return _fila(**base, resultado=RESULTADO_OMITIDO,
                    causa=f"No hay una única versión vigente para el periodo ({len(versiones_vigentes)} encontradas).",
                    autorizacion=autorizacion)

            actor, causa_actor = _resolver_actor(recurrente=recurrente, actor_id=actor_id)
            if actor is None:
                return _fila(**base, resultado=RESULTADO_OMITIDO, causa=causa_actor, autorizacion=autorizacion)

            try:
                obligacion, creada = generar_obligacion_recurrente(
                    usuario=actor, recurrente=recurrente, periodo=periodo,
                )
            except (ValidationError, PermissionDenied) as exc:
                return _fila(**base, resultado=RESULTADO_OMITIDO, causa=str(exc), autorizacion=autorizacion)

            return _fila(
                **base,
                resultado=RESULTADO_CREADO if creada else RESULTADO_OMITIDO,
                causa="" if creada else "La obligación de este periodo ya existía (idempotente).",
                obligacion_id=obligacion.pk,
                autorizacion=autorizacion,
            )
    except Exception as exc:  # noqa: BLE001 - aislar la falla de este contrato sin ocultarla
        logger.exception(
            "materializar_contratos_renta_automaticos: falla inesperada contrato=%s periodo=%s",
            contrato_id, periodo,
        )
        return _fila(**base, resultado=RESULTADO_ERROR, causa=f"{type(exc).__name__}: {exc}")


def materializar_contratos_renta_automaticos(periodo: date) -> dict:
    """Crea obligaciones RENTA sólo para contratos con opt-in explícito del mes.

    No consolida presupuesto, no crea reglas ni toca capturas manuales/CFDI:
    sólo invoca generar_obligacion_recurrente por contrato autorizado y
    revalidado bajo candado. Si algún contrato tuvo una falla inesperada,
    levanta ErroresInesperadosMaterializacion una vez agotado el lote.
    """
    periodo = periodo.replace(day=1)
    resultados: list[dict] = []
    rubros = (
        RubroPresupuesto.objects
        .filter(activo=True, metadata__has_key="automatizacion_recurrentes")
        .order_by("pk")
    )
    for rubro in rubros:
        opt_in = _opt_in(rubro)
        if opt_in is None:
            resultados.append(_fila(
                rubro_id=rubro.pk, contrato_id=None, periodo=periodo,
                resultado=RESULTADO_OMITIDO,
                causa="Opt-in ausente o malformado en metadata del rubro.",
            ))
            continue
        contratos_ids, _desde, _autorizacion, _actor_id = opt_in
        for contrato_id in sorted(set(contratos_ids)):
            resultados.append(_procesar_contrato(rubro=rubro, contrato_id=contrato_id, periodo=periodo))

    if any(fila["resultado"] == RESULTADO_ERROR for fila in resultados):
        raise ErroresInesperadosMaterializacion(resultados)
    return {"periodo": periodo.isoformat(), "resultados": resultados}
