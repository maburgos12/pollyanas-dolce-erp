"""Resultados de clima publicables sin exponer respuestas individuales."""

from collections import Counter, defaultdict

from .models import DisputaAccesoClima, EventoCampanaClima
from .services_clima_verificacion import VerificacionClimaError, _descifrar_respuesta_ref


ACCION_PUBLICAR = "PUBLICAR_RESULTADOS"
MINIMO_GRUPO = 5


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


def datos_resultados(campana):
    """Sólo cuenta envíos completos, únicos y no excluidos, incluso por liga directa."""
    participantes = list(campana.participantes.only(
        "id", "respondio", "autoria_confirmada_en", "respuesta_ref_cifrada"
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
        validas.append(respuesta)

    por_area = defaultdict(list)
    for respuesta in validas:
        por_area[respuesta.departamento or "Sin departamento"].append(respuesta.respuestas)
    grupos = []
    if len(validas) >= MINIMO_GRUPO and not errores:
        grupos.append(_agregado("Toda la campaña", [r.respuestas for r in validas], campana.cuestionario))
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
        if len(grandes) > 1 and sum(len(valores) for _, valores in grandes) == len(validas):
            grupos.extend(_agregado(nombre, valores, campana.cuestionario)
                          for nombre, valores in sorted(grandes))
    return {
        "total": len(participantes),
        "recibidas": sum(p.respondio for p in participantes),
        "validas": len(validas),
        "confirmadas": sum(p.respondio and bool(p.autoria_confirmada_en) for p in participantes),
        "anteriores": sum(p.respondio and not p.autoria_confirmada_en for p in participantes),
        "excluidas": campana.respuestas.filter(excluida_de_resultados=True).count(),
        "errores": errores,
        "disputas_pendientes": DisputaAccesoClima.objects.filter(
            participante__campana=campana, estado="PENDIENTE").count(),
        "grupos": grupos,
    }


def _agregado(nombre, respuestas, cuestionario):
    secciones = []
    indice = 0
    for seccion in cuestionario["sections"]:
        preguntas = []
        favorables = 0
        desfavorables = 0
        for pregunta in seccion["questions"]:
            if pregunta["type"] == "choice":
                conteos = Counter(r[f"q_{indice}"] for r in respuestas)
                favorables += conteos["Totalmente de acuerdo"] + conteos["De acuerdo"]
                desfavorables += conteos["En desacuerdo"] + conteos["Totalmente en desacuerdo"]
                preguntas.append({"texto": pregunta["text"], "opciones": [
                    {"texto": opcion, "total": conteos[opcion],
                     "porcentaje": round(100 * conteos[opcion] / len(respuestas))}
                    for opcion in pregunta["options"]
                ]})
            indice += 1
        if preguntas:
            base = len(respuestas) * len(preguntas)
            secciones.append({"titulo": seccion["title"], "preguntas": preguntas,
                              "favorables": round(100 * favorables / base),
                              "desfavorables": round(100 * desfavorables / base)})
    return {"nombre": nombre, "total": len(respuestas), "secciones": secciones}


def publicada(campana):
    return EventoCampanaClima.objects.filter(campana=campana, accion=ACCION_PUBLICAR).exists()
