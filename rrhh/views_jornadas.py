"""Consulta de la semana efectiva y edición de jornadas individuales."""

from datetime import date, timedelta
from urllib.parse import urlencode

from django import forms
from django.contrib import messages
from django.contrib.auth.decorators import login_required
from django.core.exceptions import PermissionDenied, ValidationError
from django.core.validators import MaxValueValidator
from django.db.models import Prefetch, Q
from django.http import Http404, JsonResponse
from django.shortcuts import get_object_or_404, redirect, render
from django.urls import reverse
from django.utils import timezone
from django.views.decorators.http import require_http_methods

from core.access import can_manage_rrhh, can_view_rrhh
from core.models import Sucursal

from .models import AsignacionJornadaEmpleado, AsignacionTurnoEmpleado, Empleado, JornadaSemanal, JornadaSemanalDia, Turno
from .services_jornadas_empleado import guardar_jornada_personal, revision_jornada_personal
from .services_turnos import horario_programado_para_fecha
from .views import _JORNADA_DIAS, _module_tabs, _resumen_jornada_semanal, _wants_progressive_response


_ULTIMA_SEMANA = date.max - timedelta(days=6)


class FiltrosHorarios(forms.Form):
    fecha = forms.DateField(
        label="Semana de la fecha", required=False, validators=[MaxValueValidator(_ULTIMA_SEMANA)],
        widget=forms.DateInput(attrs={"type": "date"}, format="%Y-%m-%d"),
    )
    area = forms.ChoiceField(label="Área", required=False, choices=[("", "Todas"), *Empleado.DEP_CHOICES, ("sin_area", "Sin área")])
    sucursal = forms.ModelChoiceField(label="Sucursal", required=False, queryset=Sucursal.objects.order_by("nombre"), empty_label="Todas")
    persona = forms.CharField(label="Nombre o código", required=False, max_length=180)
    faltantes = forms.BooleanField(label="Solo personas con días sin horario", required=False)


class JornadaPersonalForm(forms.Form):
    fecha = forms.DateField(
        label="Inicio del cambio", validators=[MaxValueValidator(_ULTIMA_SEMANA)],
        widget=forms.DateInput(attrs={"type": "date"}, format="%Y-%m-%d"),
    )
    fin = forms.DateField(
        label="Fin del horario temporal (opcional)", required=False,
        validators=[MaxValueValidator(_ULTIMA_SEMANA)], widget=forms.DateInput(attrs={"type": "date"}, format="%Y-%m-%d"),
    )
    motivo = forms.CharField(label="Motivo", max_length=200)
    revision = forms.CharField(widget=forms.HiddenInput)

    def __init__(self, *args, turnos, correccion=False, **kwargs):
        super().__init__(*args, **kwargs)
        if correccion:
            self.fields["fecha"].disabled = self.fields["fin"].disabled = True
            self.fields["motivo"].label = "Motivo de la corrección"
        opciones = [("", "Sin horario"), ("descanso", "Descanso")]
        opciones += [(str(t.pk), f"{t.nombre} · {t.hora_entrada:%H:%M}–{t.hora_salida:%H:%M}") for t in turnos]
        for indice, nombre in enumerate(_JORNADA_DIAS):
            self.fields[f"dia_{indice}"] = forms.ChoiceField(label=nombre, choices=[*opciones, ("otro", "Otro horario")])
            self.fields[f"entrada_{indice}"] = forms.TimeField(label="Entrada", required=False, widget=forms.TimeInput(attrs={"type": "time", "aria-label": f"Entrada de {nombre.lower()}"}, format="%H:%M"))
            self.fields[f"salida_{indice}"] = forms.TimeField(label="Salida", required=False, widget=forms.TimeInput(attrs={"type": "time", "aria-label": f"Salida de {nombre.lower()}"}, format="%H:%M"))
        for field in self.fields.values():
            field.widget.attrs["class"] = "input-field"

    def clean(self):
        data = super().clean()
        if data.get("fecha") and data.get("fin") and data["fin"] < data["fecha"]:
            self.add_error("fin", "La fecha final debe ser igual o posterior al inicio.")
        for i in range(7):
            if data.get(f"dia_{i}") == "otro":
                entrada, salida = data.get(f"entrada_{i}"), data.get(f"salida_{i}")
                if not entrada or not salida or entrada == salida:
                    self.add_error(f"dia_{i}", "Indica horas distintas de entrada y salida para este día.")
        return data


def _lunes(fecha):
    return fecha - timedelta(days=fecha.weekday())


def _fechas(semana):
    return [semana + timedelta(days=i) for i in range(7)]


def _catalogo():
    return JornadaSemanal.objects.filter(activo=True).order_by("nombre").prefetch_related(
        Prefetch("dias", queryset=JornadaSemanalDia.objects.select_related("turno"))
    )


def _cargar_semana(empleados, fechas):
    rango = Q(fecha_inicio__lte=fechas[-1]) & (Q(fecha_fin__isnull=True) | Q(fecha_fin__gte=fechas[0]))
    jornadas = AsignacionJornadaEmpleado.objects.filter(rango).select_related("jornada").prefetch_related(
        Prefetch("jornada__dias", queryset=JornadaSemanalDia.objects.select_related("turno"))
    )
    turnos = AsignacionTurnoEmpleado.objects.filter(rango).select_related("turno")
    return empleados.prefetch_related(
        Prefetch("jornadas_asignadas", queryset=jornadas, to_attr="jornadas_de_la_semana"),
        Prefetch("turnos_asignados", queryset=turnos, to_attr="turnos_de_la_semana"),
    )


def _resumen_semana(empleado, fechas):
    celdas = []
    for fecha in fechas:
        try:
            horario = horario_programado_para_fecha(empleado, fecha, jornadas=empleado.jornadas_de_la_semana, turnos=empleado.turnos_de_la_semana)
        except ValidationError:
            celdas.append({"estado": "conflicto", "texto": "Revisar asignación"})
            continue
        texto = {"descanso": "Descanso", "sin_asignacion": "Sin horario"}.get(horario.estado)
        if horario.turno:
            texto = f"{horario.turno.hora_entrada:%H:%M}–{horario.turno.hora_salida:%H:%M}"
        perfil = getattr(horario.asignacion, "jornada", None)
        celdas.append({"estado": horario.estado, "texto": texto, "turno": horario.turno, "perfil": perfil})
    return celdas


@login_required
@require_http_methods(["GET"])
def horarios(request):
    if not can_view_rrhh(request.user):
        raise PermissionDenied
    hoy = timezone.localdate()
    filtros = FiltrosHorarios({"fecha": hoy.isoformat(), **{k: request.GET.get(k) for k in request.GET}})
    validos = filtros.is_valid()
    valores = filtros.cleaned_data if validos else {}
    fechas = _fechas(_lunes(valores.get("fecha") or hoy))
    empleados = Empleado.objects.filter(activo=True, fecha_ingreso__lte=fechas[-1]).select_related("sucursal_ref")
    if valores.get("area"):
        empleados = empleados.filter(departamento="" if valores["area"] == "sin_area" else valores["area"])
    if valores.get("sucursal"):
        empleados = empleados.filter(sucursal_ref=valores["sucursal"])
    if valores.get("persona"):
        empleados = empleados.filter(Q(nombre__icontains=valores["persona"]) | Q(codigo__icontains=valores["persona"]))
    if not validos:
        empleados = empleados.none()
    filas = []
    for empleado in _cargar_semana(empleados.order_by("nombre", "pk"), fechas):
        dias = _resumen_semana(empleado, fechas)
        for fecha, dia in zip(fechas, dias):
            if fecha < empleado.fecha_ingreso:
                dia.update(estado="fuera_vigencia", texto="Antes del ingreso")
        faltan = sum(dia["estado"] in {"sin_asignacion", "conflicto"} for dia in dias)
        if not valores.get("faltantes") or faltan:
            perfiles = sorted({dia["perfil"].nombre for dia in dias if dia.get("perfil")})
            filas.append({"empleado": empleado, "dias": dias, "faltan": faltan, "perfiles": perfiles})
    consulta = urlencode({k: request.GET[k] for k in filtros.fields if k in request.GET})
    return render(request, "rrhh/horarios.html", {
        "module_tabs": _module_tabs("empleados", request.user),
        "filtros": filtros, "filas": filas, "can_manage": can_manage_rrhh(request.user),
        "dias_semana": list(zip(_JORNADA_DIAS, fechas)), "semana": fechas[0], "consulta": consulta,
        "perfiles": [(p, _resumen_jornada_semanal(p)) for p in _catalogo()],
        "mostrar_perfiles": request.GET.get("perfiles") == "1",
    })


@login_required
@require_http_methods(["GET", "POST"])
def editar_horario(request, pk):
    if not can_manage_rrhh(request.user):
        raise PermissionDenied
    hoy = timezone.localdate()
    fecha_consulta = FiltrosHorarios.base_fields["fecha"].clean
    try:
        fecha = fecha_consulta(request.GET.get("semana")) or hoy
    except ValidationError:
        fecha = hoy
    semana = _lunes(fecha)
    fechas = _fechas(semana)
    empleado = get_object_or_404(_cargar_semana(Empleado.objects.filter(activo=True), fechas), pk=pk)
    dias = _resumen_semana(empleado, fechas)
    historicas = [a for a in empleado.jornadas_de_la_semana if a.fecha_inicio < hoy]
    correccion_id = request.GET.get("corregir")
    correccion = next((a for a in historicas if str(a.pk) == correccion_id), None)
    if correccion_id and correccion is None:
        raise Http404

    catalogo = list(_catalogo())
    perfil = next((p for p in catalogo if str(p.pk) == request.GET.get("perfil")), None)
    fecha_inicio = max(fecha, hoy)
    fecha_base = fecha_inicio if fecha_inicio <= fechas[-1] else fecha
    jornada_base = dias[(fecha_base - semana).days].get("perfil")
    plantilla = correccion.jornada if correccion else perfil or jornada_base
    if plantilla:
        configuracion = {d.dia_semana: d.turno_id for d in plantilla.dias.all()}
    else:
        configuracion = {
            i: dia["turno"].pk if dia.get("turno") else None
            for i, dia in enumerate(dias) if dia["estado"] in {"laborable", "descanso"}
        }
    usados = [t for t in configuracion.values() if t]
    turnos = list(Turno.objects.filter(Q(activo=True) | Q(pk__in=usados)).order_by("hora_entrada", "hora_salida", "nombre"))
    horas_turnos = {
        str(t.pk): {"entrada": t.hora_entrada.strftime("%H:%M"), "salida": t.hora_salida.strftime("%H:%M")}
        for t in turnos
    }
    initial = {}
    for i, turno_id in configuracion.items():
        initial[f"dia_{i}"] = str(turno_id) if turno_id else "descanso"
        for campo, hora in horas_turnos.get(str(turno_id), {}).items():
            initial[f"{campo}_{i}"] = hora
    initial.update(fecha=fecha_inicio, revision=revision_jornada_personal(empleado))
    if correccion:
        initial.update(fecha=correccion.fecha_inicio, fin=correccion.fecha_fin)
    form = JornadaPersonalForm(
        request.POST if request.method == "POST" else None, initial=initial, turnos=turnos,
        correccion=correccion is not None,
    )
    filtros_regreso = {k: request.GET[k] for k in FiltrosHorarios.base_fields if k in request.GET}
    filtros_regreso.setdefault("fecha", semana.isoformat())
    regreso = reverse("rrhh:horarios") + "?" + urlencode(filtros_regreso)
    url_editor = reverse("rrhh:editar_horario", args=[pk])
    consulta_semana = {**filtros_regreso, "semana": fecha.isoformat()}
    if request.method == "POST":
        if form.is_valid():
            data = form.cleaned_data
            por_id = {str(t.pk): t for t in turnos}
            try:
                resultado = guardar_jornada_personal(
                    empleado=empleado, actor=request.user, fecha=data["fecha"], fin=data["fin"],
                    motivo=data["motivo"], revision=data["revision"],
                    correccion_id=correccion.pk if correccion else None,
                    turnos=[
                        (data[f"entrada_{i}"], data[f"salida_{i}"]) if data[f"dia_{i}"] == "otro"
                        else por_id.get(data[f"dia_{i}"]) for i in range(7)
                    ],
                )
            except ValidationError as error:
                for mensaje in error.messages:
                    form.add_error(None, mensaje)
            else:
                destino = (
                    {**consulta_semana, "corregir": correccion.pk} if correccion
                    else {**filtros_regreso, "semana": data["fecha"].isoformat()}
                )
                url = url_editor + "?" + urlencode(destino) + "#jornada-personal"
                if _wants_progressive_response(request):
                    return JsonResponse({"ok": True, "toast": {"type": "success", "message": resultado}, "redirect": url, "reload": True})
                messages.success(request, resultado)
                return redirect(url)
        if _wants_progressive_response(request):
            errores = dict(form.errors)
            return JsonResponse({"ok": False, "errors": errores, "toast": {
                "type": "error", "message": next(iter(errores.values()))[0], "persistent": True,
            }}, status=400)
    return render(request, "rrhh/editar_horario.html", {
        "module_tabs": _module_tabs("empleados", request.user), "persona": empleado,
        "form": form, "campos_dia": [(form[f"dia_{i}"], form[f"entrada_{i}"], form[f"salida_{i}"]) for i in range(7)], "semana": semana,
        "dias": list(zip(_JORNADA_DIAS, dias)), "perfil": perfil, "perfiles": catalogo,
        "fecha_jornada_base": fecha_base if jornada_base and not perfil else None,
        "correccion": correccion,
        "volver_edicion": url_editor + "?" + urlencode(consulta_semana),
        "correcciones": [
            (a, url_editor + "?" + urlencode({**consulta_semana, "corregir": a.pk})) for a in historicas
        ],
        "regreso": regreso, "filtros_regreso": filtros_regreso, "horas_turnos": horas_turnos,
    }, status=400 if request.method == "POST" else 200)
