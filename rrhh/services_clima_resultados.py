"""Resultados de clima publicables sin exponer respuestas individuales."""

from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path
import re

from core.access import can_manage_rrhh

from .models import DisputaAccesoClima, Empleado, EventoCampanaClima
from .services_clima_verificacion import VerificacionClimaError, _descifrar_respuesta_ref


ACCION_PUBLICAR = "PUBLICAR_RESULTADOS"
ACCION_PUBLICAR_ABIERTAS = "PUBLICAR_ABIERTAS"
ACCION_PUBLICAR_ABIERTAS_LIDER = "PUBLICAR_ABIERTAS_LIDER"
ACCION_AUTORIZAR_REPORTE_DIRECCION = "AUTORIZAR_REPORTE_DIRECCION"
ACCION_REVOCAR_REPORTE_DIRECCION = "REVOCAR_REPORTE_DIRECCION"
MINIMO_GRUPO = 5
EMAIL = re.compile(r"[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}")
TELEFONO = re.compile(r"(?<!\d)(?:\+?52[\s-]?)?\d(?:[\s-]?\d){9}(?!\d)")


def _completa(cuestionario, respuestas):
    if not isinstance(respuestas, dict):
        return False
    preguntas = [pregunta for seccion in cuestionario["sections"] for pregunta in seccion["questions"]]
    for indice, pregunta in enumerate(preguntas):
        valor = respuestas.get(f"q_{indice}")
        if not isinstance(valor, str) or not valor.strip():
            return False
        if pregunta["type"] == "choice" and valor not in pregunta["options"]:
            return False
    return True


def acceso_direccion(usuario):
    empleado = getattr(usuario, "empleado_rrhh", None)
    if empleado:
        return empleado.nivel_organizacional == Empleado.NIVEL_DIRECCION
    # La cuenta administrativa de Dirección puede ser distinta de la cuenta
    # enlazada a su ficha. Sólo se reconoce el alias de superusuario con el
    # mismo correo institucional que la cuenta enlazada a una única ficha.
    if not (usuario.is_superuser and usuario.email
            and usuario.username.casefold() == usuario.email.casefold()):
        return False
    return Empleado.objects.filter(
        nivel_organizacional=Empleado.NIVEL_DIRECCION,
        usuario_erp__email__iexact=usuario.email,
    ).count() == 1


def acceso_reporte_direccion(usuario, campana):
    """Dirección o una cuenta de RR. HH. autorizada para esta campaña concreta."""
    if acceso_direccion(usuario):
        return True
    if not can_manage_rrhh(usuario):
        return False
    decision = EventoCampanaClima.objects.filter(
        campana=campana,
        participante__empleado__usuario_erp_id=usuario.pk,
        detalle=f"usuario_id={usuario.pk}",
        accion__in=(ACCION_AUTORIZAR_REPORTE_DIRECCION, ACCION_REVOCAR_REPORTE_DIRECCION),
    ).select_related("actor").order_by("-id").first()
    return bool(decision and decision.accion == ACCION_AUTORIZAR_REPORTE_DIRECCION
                and acceso_direccion(decision.actor))


def comparacion_2025(datos):
    with (Path(__file__).parent / "data" / "clima_resumen_2025.json").open(encoding="utf-8") as archivo:
        anterior = json.load(archivo)
    total = datos["grupos"][0] if datos["grupos"] else None
    return {
        "fuente": anterior["fuente"],
        "respuestas_2025": anterior["respuestas"],
        "participantes_2025": anterior["participantes"],
        "temas": [
            {"titulo": bloque["titulo"], "actual": bloque["favorables"],
             "anterior": anterior["temas"].get(bloque["titulo"], "Sin conclusión comparable")}
            for bloque in total["secciones"]
        ] if total else [],
    }


def graficos_por_area(datos):
    if not datos["grupos"]:
        return []
    grupos = datos["grupos"][1:]
    return [
        {"titulo": seccion["titulo"], "filas": [
            {"nombre": grupo["nombre"], "total": grupo["total"],
             "porcentaje": next((bloque["favorables"] for bloque in grupo["secciones"]
                                 if bloque["titulo"] == seccion["titulo"]), None)}
            for grupo in grupos
        ]}
        for seccion in datos["grupos"][0]["secciones"]
    ]


def datos_resultados(campana, *, separar_equipo_direccion=False, incluir_abiertas=False):
    """Sólo cuenta envíos completos, únicos y no excluidos, incluso por liga directa."""
    participantes = list(campana.participantes.only(
        "id", "respondio", "autoria_confirmada_en", "respuesta_ref_cifrada", "es_equipo_direccion"
    ))
    respuestas = {respuesta.pk: respuesta for respuesta in campana.respuestas.filter(excluida_de_resultados=False)}
    validas = []
    referencias = set()
    errores = 0
    for persona in participantes:
        if not persona.respondio:
            continue
        if not persona.respuesta_ref_cifrada:
            errores += 1
            continue
        try:
            respuesta_id = _descifrar_respuesta_ref(persona.respuesta_ref_cifrada)
        except VerificacionClimaError:
            errores += 1
            continue
        respuesta = respuestas.get(respuesta_id)
        if respuesta_id in referencias or respuesta is None or not _completa(campana.cuestionario, respuesta.respuestas):
            errores += 1
            continue
        referencias.add(respuesta_id)
        validas.append((persona, respuesta))

    huella_abiertas = "SHA256:" + hashlib.sha256(json.dumps(
        [(str(respuesta.pk), respuesta.respuestas) for _, respuesta in
         sorted(validas, key=lambda item: str(item[1].pk))],
        sort_keys=True, ensure_ascii=False,
    ).encode("utf-8")).hexdigest()

    por_area = defaultdict(list)
    equipo_direccion = []
    for persona, respuesta in validas:
        if separar_equipo_direccion and persona.es_equipo_direccion:
            equipo_direccion.append(respuesta.respuestas)
        else:
            por_area[respuesta.departamento or "Sin departamento"].append(respuesta.respuestas)
    grupos = []
    if len(validas) >= MINIMO_GRUPO and not errores:
        grupos.append(_agregado("Toda la campaña", [r.respuestas for _, r in validas], campana.cuestionario))
        # Fusionar grupos pequeños evita deducirlos al restar los demás del total.
        areas = [(nombre, valores) for nombre, valores in sorted(por_area.items())]
        grandes = [(nombre, valores) for nombre, valores in areas if len(valores) >= MINIMO_GRUPO]
        pequenas = [(nombre, valores) for nombre, valores in areas if len(valores) < MINIMO_GRUPO]
        if pequenas and grandes:
            nombres = [nombre for nombre, _ in pequenas]
            valores = [r for _, grupo in pequenas for r in grupo]
            if len(valores) >= MINIMO_GRUPO:
                grandes.append((" + ".join(nombres), valores))
            else:
                objetivo = min(range(len(grandes)), key=lambda i: len(grandes[i][1]))
                nombre, grupo = grandes[objetivo]
                grandes[objetivo] = (" + ".join([nombre, *nombres]), grupo + valores)
        elif pequenas:
            grandes = []
        base_areas = len(validas) - len(equipo_direccion)
        if len(grandes) > 1 and sum(len(valores) for _, valores in grandes) == base_areas:
            grupos.extend(_agregado(nombre, valores, campana.cuestionario)
                          for nombre, valores in sorted(grandes))
        if separar_equipo_direccion and len(equipo_direccion) >= 4:
            grupos.append(_agregado("Equipo líder · Dirección", equipo_direccion,
                                   campana.cuestionario))
    abiertas = []
    revision = (EventoCampanaClima.objects.filter(campana=campana, accion=ACCION_PUBLICAR_ABIERTAS)
                .order_by("-id").first()) if incluir_abiertas else None
    revision_lider = (EventoCampanaClima.objects.filter(
        campana=campana, accion=ACCION_PUBLICAR_ABIERTAS_LIDER
    ).order_by("-id").first()) if incluir_abiertas else None
    if (incluir_abiertas and separar_equipo_direccion and not errores
            and revision and revision.detalle == huella_abiertas):
        preguntas_abiertas = []
        indice = 0
        for seccion in campana.cuestionario["sections"]:
            for pregunta in seccion["questions"]:
                if pregunta["type"] == "text":
                    preguntas_abiertas.append((indice, pregunta["text"]))
                indice += 1
        por_departamento = defaultdict(list)
        for persona, respuesta in validas:
            if not persona.es_equipo_direccion:
                por_departamento[respuesta.departamento or "Sin departamento"].append(respuesta.respuestas)
        for nombre, respuestas_area in sorted(por_departamento.items()):
            if len(respuestas_area) < MINIMO_GRUPO:
                continue
            preguntas = []
            for indice, texto in preguntas_abiertas:
                textos = []
                for respuesta in respuestas_area:
                    valor = respuesta.get(f"q_{indice}", "").strip()
                    if valor:
                        valor = EMAIL.sub("[correo omitido]", valor)
                        valor = TELEFONO.sub("[teléfono omitido]", valor)
                        textos.append(valor)
                preguntas.append({"texto": texto, "respuestas": sorted(textos, key=str.casefold)})
            abiertas.append({"nombre": nombre, "total": len(respuestas_area), "preguntas": preguntas})
        if (len(equipo_direccion) >= 4 and revision_lider
                and revision_lider.detalle == huella_abiertas):
            preguntas = []
            for indice, texto in preguntas_abiertas:
                textos = []
                for respuesta in equipo_direccion:
                    valor = respuesta.get(f"q_{indice}", "").strip()
                    if valor:
                        valor = EMAIL.sub("[correo omitido]", valor)
                        valor = TELEFONO.sub("[teléfono omitido]", valor)
                        textos.append(valor)
                preguntas.append({"texto": texto, "respuestas": sorted(textos, key=str.casefold)})
            abiertas.append({"nombre": "Equipo líder · Dirección", "total": len(equipo_direccion),
                             "preguntas": preguntas})
    return {
        "total": len(participantes),
        "recibidas": sum(p.respondio for p in participantes),
        "validas": len(validas),
        "participantes_validos": {p.pk for p, _ in validas},
        "confirmadas": sum(bool(p.autoria_confirmada_en) for p, _ in validas),
        "anteriores": sum(not p.autoria_confirmada_en for p, _ in validas),
        "excluidas": campana.respuestas.filter(excluida_de_resultados=True).count(),
        "errores": errores,
        "disputas_pendientes": DisputaAccesoClima.objects.filter(
            participante__campana=campana, estado="PENDIENTE").count(),
        "grupos": grupos,
        "equipo_direccion": len(equipo_direccion),
        "abiertas": abiertas,
        "huella_abiertas": huella_abiertas,
    }


def _agregado(nombre, respuestas, cuestionario, *, detalle_preguntas=True):
    secciones = []
    indice = 0
    for seccion in cuestionario["sections"]:
        preguntas = []
        favorables = 0
        desfavorables = 0
        cantidad_preguntas = 0
        for pregunta in seccion["questions"]:
            if pregunta["type"] == "choice":
                cantidad_preguntas += 1
                conteos = Counter(r[f"q_{indice}"] for r in respuestas)
                favorables += conteos["Totalmente de acuerdo"] + conteos["De acuerdo"]
                desfavorables += conteos["En desacuerdo"] + conteos["Totalmente en desacuerdo"]
                if detalle_preguntas:
                    preguntas.append({"texto": pregunta["text"], "opciones": [
                        {"texto": opcion, "total": conteos[opcion],
                         "porcentaje": round(100 * conteos[opcion] / len(respuestas))}
                        for opcion in pregunta["options"]
                    ]})
            indice += 1
        if cantidad_preguntas:
            base = len(respuestas) * cantidad_preguntas
            secciones.append({"titulo": seccion["title"], "preguntas": preguntas,
                              "favorables": round(100 * favorables / base),
                              "desfavorables": round(100 * desfavorables / base)})
    return {"nombre": nombre, "total": len(respuestas), "secciones": secciones,
            "detalle_preguntas": detalle_preguntas}


def publicada(campana):
    return EventoCampanaClima.objects.filter(campana=campana, accion=ACCION_PUBLICAR).exists()
