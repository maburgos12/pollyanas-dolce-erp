"""Conciliación informativa de asistencia para el borrador de prenómina."""

from collections import Counter, defaultdict

from django.utils import timezone

from .models import Empleado, IncidenciaAsistencia
from .services_cobertura_permisos import permiso_personal_dia_completo
from .services_extra_conciliacion import modalidad_marcaje_efectiva
from .services_vacaciones import es_descanso_oficial


TIPOS_FALTA = {IncidenciaAsistencia.TIPO_FALTA, IncidenciaAsistencia.TIPO_FALTA_RETARDOS}
ESTADOS_JORNADA = {
    "laborable": "Programada",
    "descanso": "Descanso programado",
    "festivo": "Festivo",
    "ambigua": "Horario por aclarar",
    "sin_asignacion": "Sin horario confirmado",
}


def _coberturas(contexto, empleado, fecha):
    for registros, etiqueta in (
        (contexto.incapacidades, "Incapacidad"),
        (contexto.suspensiones, "Suspensión"),
        (contexto.vacaciones, "Vacaciones con reserva vigente"),
    ):
        if any(registro.fecha_inicio <= fecha <= registro.fecha_fin for registro in registros.get(empleado.pk, ())):
            yield etiqueta

    if contexto.contingencias.get((empleado.pk, fecha)):
        yield "Permiso empresarial"
    if contexto.permisos.get(empleado.pk) and permiso_personal_dia_completo(empleado, fecha):
        yield "Permiso aprobado de día completo"


def _marcas_del_dia(asistencia):
    if not asistencia:
        return (), False
    marcas = (asistencia.entrada, asistencia.salida_comida, asistencia.regreso_comida, asistencia.salida)
    requiere_comida = modalidad_marcaje_efectiva(asistencia) == Empleado.MARCAJE_CUATRO_MARCAS
    completa = bool(
        marcas[0] and marcas[3]
        and bool(marcas[1]) == bool(marcas[2])
        and (not requiere_comida or marcas[1])
    )
    return tuple(timezone.localtime(marca).strftime("%H:%M") for marca in marcas if marca), completa


def conciliar_asistencia_prenomina(contexto, empleado, fechas, incidencias):
    """Clasifica fechas con fuentes existentes, sin generar incidencias ni marcas."""
    incidencias_por_fecha = defaultdict(list)
    for incidencia in incidencias:
        incidencias_por_fecha[incidencia.fecha].append(incidencia)

    totales = Counter(programados=0, con_checada=0, justificados=0, faltas_confirmadas=0, por_revisar=0)
    filas = []
    hoy = timezone.localdate()
    for fecha in fechas:
        if empleado.fecha_ingreso and fecha < empleado.fecha_ingreso:
            continue

        estado_jornada = (
            "festivo" if es_descanso_oficial(fecha)
            else contexto.estado_jornada_confirmado(empleado.pk, fecha)
        )
        marcas, completa = _marcas_del_dia(contexto.asistencias.get((empleado.pk, fecha)))
        coberturas = list(_coberturas(contexto, empleado, fecha))
        faltas = [i for i in incidencias_por_fecha[fecha] if i.tipo in TIPOS_FALTA]
        conciliadas = [i for i in faltas if i.estado == IncidenciaAsistencia.ESTADO_CONCILIADO]
        # Las faltas ya justificadas por el corte llegan filtradas. Las
        # conciliaciones restantes con un permiso vinculado requieren revisión.
        conciliadas_con_permiso_o_vacaciones = any(i.permiso_id or i.solicitud_vacaciones_id for i in conciliadas)
        confirmadas = [i for i in conciliadas if not (i.permiso_id or i.solicitud_vacaciones_id)]
        motivos = []
        falta_horario = (
            estado_jornada == "sin_asignacion" and fecha <= hoy and not coberturas and not empleado.exento_checador
        )

        if estado_jornada == "ambigua":
            motivos.append("Verifica la vigencia del horario.")
        if marcas and not completa:
            motivos.append("Checada incompleta para la modalidad del colaborador.")
        if marcas and estado_jornada in {"descanso", "festivo"}:
            motivos.append("Hay checada en un día de descanso.")
        if marcas and coberturas:
            motivos.append("Coinciden marcas y una cobertura de día completo.")
        if len(coberturas) > 1:
            motivos.append("Hay más de una cobertura para el mismo día.")
        if confirmadas and (coberturas or estado_jornada in {"descanso", "festivo"}):
            motivos.append("La falta conciliada coincide con una cobertura o un descanso.")
        if marcas and any(i.tipo == IncidenciaAsistencia.TIPO_FALTA for i in confirmadas):
            motivos.append("La falta conciliada coincide con una checada.")
        if conciliadas_con_permiso_o_vacaciones:
            motivos.append("Hay una falta conciliada con un permiso o vacaciones. Verifica la cobertura del turno.")
        if any(i.estado == IncidenciaAsistencia.ESTADO_PENDIENTE for i in faltas):
            motivos.append("Hay una falta pendiente de conciliación.")
        if estado_jornada == "laborable" and fecha <= hoy and not (
            marcas or coberturas or faltas or empleado.exento_checador
        ):
            motivos.append("Día programado sin checada ni justificación registrada.")

        for incidencia in incidencias_por_fecha[fecha]:
            if incidencia.estado == IncidenciaAsistencia.ESTADO_PENDIENTE and incidencia.severidad in {
                IncidenciaAsistencia.SEVERIDAD_ALTA, IncidenciaAsistencia.SEVERIDAD_CRITICA,
            }:
                motivos.append(incidencia.detalle or incidencia.get_tipo_display())

        justificado = (
            any(cobertura != "Suspensión" for cobertura in coberturas)
            and not marcas and not confirmadas and estado_jornada not in {"descanso", "festivo"}
        )
        evidencia = []
        if marcas:
            evidencia.append(" · ".join(marcas) + (" (incompleta)" if not completa else ""))
        if falta_horario:
            if completa and not motivos:
                evidencia.append("Asistencia registrada · horario por documentar")
            else:
                motivos.insert(0, "Falta un horario vigente para esta fecha.")
        evidencia.extend(coberturas)
        if confirmadas:
            evidencia.append("Falta conciliada" if not marcas else "Falta conciliada registrada")
        if not evidencia and empleado.exento_checador:
            evidencia.append("Exento de checador")

        totales["programados"] += estado_jornada == "laborable"
        totales["con_checada"] += bool(marcas)
        totales["justificados"] += justificado
        totales["faltas_confirmadas"] += bool(confirmadas)
        totales["por_revisar"] += bool(motivos)
        filas.append({
            "fecha": fecha.isoformat(),
            "jornada": ESTADOS_JORNADA[estado_jornada],
            "evidencia": evidencia,
            "motivos": list(dict.fromkeys(motivos)),
        })

    return {**totales, "dias": filas}
