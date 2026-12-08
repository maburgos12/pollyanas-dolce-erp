"""Lectura y acciones progresivas sobre evidencia inmutable."""
from datetime import date
import json
import re
import uuid

from django import forms
from django.contrib import messages
from django.contrib.auth.decorators import login_required
from django.core.exceptions import ValidationError
from django.http import JsonResponse
from django.shortcuts import get_object_or_404, render
from django.template.loader import render_to_string
from django.views.decorators.http import require_GET, require_POST

from reportes.models import LineaPresupuestoMensual
from .models import EscenarioRentabilidad
from core.access import can_manage_rentabilidad
from .services_historial import ConflictoIntento, guardar_escenario, registrar_acto, reproducir, seguimiento
from .views_rentabilidad import _require_view_rentabilidad, _require_manage_rentabilidad


class GuardarEscenarioForm(forms.Form):
    nombre = forms.CharField(label='Nombre de la alternativa', max_length=120)
    anterior_id = forms.IntegerField(label='Escenario anterior (opcional)', min_value=1, required=False,
        widget=forms.HiddenInput)
    intento = forms.UUIDField(widget=forms.HiddenInput)
    periodo = forms.DateField(widget=forms.HiddenInput, input_formats=['%Y-%m-%d'])
    sucursal_id = forms.IntegerField(min_value=1, required=False, widget=forms.HiddenInput)
    version = forms.ChoiceField(choices=LineaPresupuestoMensual.VERSION_CHOICES, widget=forms.HiddenInput)
    huella = forms.CharField(max_length=500, widget=forms.HiddenInput)
    filas = forms.CharField(max_length=20000, widget=forms.HiddenInput)
    precio_pct = forms.DecimalField(min_value=-100, max_value=1000, decimal_places=4, widget=forms.HiddenInput)
    volumen_pct = forms.DecimalField(min_value=-100, max_value=1000, decimal_places=4, widget=forms.HiddenInput)

    def clean_periodo(self):
        p = self.cleaned_data['periodo']
        if p.day != 1 or not 2000 <= p.year <= 2100:
            raise forms.ValidationError('Periodo inválido.')
        return p

    def clean_filas(self):
        try:
            filas = json.loads(self.cleaned_data['filas'])
        except ValueError:
            raise forms.ValidationError('Selección inválida.')
        if not isinstance(filas, list) or not 1 <= len(filas) <= 500 or any(not isinstance(k,str) or not re.fullmatch('[0-9a-f]{24}', k) for k in filas) or len(filas)!=len(set(filas)):
            raise forms.ValidationError('Selecciona hasta 500 presentaciones sin duplicados.')
        return filas


class ActoEscenarioForm(forms.Form):
    intento = forms.UUIDField(widget=forms.HiddenInput)
    tipo = forms.ChoiceField(label='Tipo de acto', choices=[('REVISION','Revisión financiera'), ('DECISION','Decisión de negocio')])
    nota = forms.CharField(label='Dictamen o decisión (sin nombres de empleados ni datos personales)', max_length=2000,
        widget=forms.Textarea(attrs={'rows':4}))
    vigente_hasta = forms.DateField(label='Vigente hasta (opcional)', required=False, widget=forms.DateInput(attrs={'type':'date'}))
    proxima_revision = forms.DateField(label='Próxima revisión (opcional)', required=False, widget=forms.DateInput(attrs={'type':'date'}))


def formulario_guardado(base, simulacion, anterior_id=None, intento=None):
    return GuardarEscenarioForm(prefix='guardar', initial=dict(nombre='', anterior_id=anterior_id,
        intento=intento or uuid.uuid4(), periodo=base['periodo'], sucursal_id=base['sucursal_id'], version=base['version'],
        huella=simulacion.cleaned_data['huella'], filas=json.dumps(simulacion.cleaned_data['filas']),
        precio_pct=simulacion.cleaned_data['precio_pct'], volumen_pct=simulacion.cleaned_data['volumen_pct']))


def _errores(form):
    return ' '.join((str(form.fields[campo].label or campo) + ': ' if campo in form.fields else '') +
        str(error) for campo, errores in form.errors.items() for error in errores)


def _respuesta(request, *, contexto, parcial, mensaje, status=200):
    ok = status == 200
    if 'application/json' in request.headers.get('Accept','') or request.headers.get('X-Requested-With') == 'XMLHttpRequest':
        payload = dict(ok=ok, toast=dict(type='success' if ok else 'error', message=mensaje, persistent=not ok))
        if ok:
            es_guardado = parcial.endswith('_guardar_escenario.html')
            payload.update(target='#guardar-recibo' if es_guardado else '#lista-actos',
                html=render_to_string('rentabilidad/_recibo_escenario.html' if es_guardado else
                    'rentabilidad/_lista_actos_escenario.html', contexto, request=request))
        return JsonResponse(payload, status=status)
    (messages.success if ok else messages.error)(request, mensaje)
    return render(request, 'rentabilidad/accion_historial.html', {**contexto, 'parcial':parcial}, status=status)


@login_required
@require_POST
def guardar(request):
    _require_manage_rentabilidad(request.user)
    form = GuardarEscenarioForm(request.POST, prefix='guardar')
    escenario = None
    status = 400
    if form.is_valid():
        try:
            escenario = guardar_escenario(request.user, form.cleaned_data)
            status = 200
        except ValidationError as exc:
            form.add_error(None, forms.ValidationError(exc.messages))
            status = 409 if isinstance(exc, ConflictoIntento) else 400
    return _respuesta(request, contexto=dict(guardar_form=form, guardado=escenario),
        parcial='rentabilidad/_guardar_escenario.html', mensaje='Alternativa guardada. Conserva límites y faltantes originales.' if escenario else 'No se guardó. '+ _errores(form), status=status)


@login_required
@require_GET
def historial(request):
    _require_view_rentabilidad(request.user)
    # Lista acotada, con paginación; nunca relee ni recalcula fuentes operativas.
    from django.core.paginator import Paginator
    pagina = Paginator(EscenarioRentabilidad.objects.all(), 30).get_page(request.GET.get('pagina'))
    return render(request, 'rentabilidad/historial_escenarios.html', dict(pagina=pagina))


def _detalle_contexto(request, escenario, form=None):
    from .services_planeacion_integral import CONTRATO as INTEGRAL
    _contexto_navegacion(request, escenario)
    return dict(escenario=escenario, resultado=reproducir(escenario),
        escenario_integral=escenario.contrato == INTEGRAL,
        actos=escenario.actos.select_related('escenario'), can_manage=can_manage_rentabilidad(request.user),
        acto_form=form or ActoEscenarioForm(prefix='acto', initial={'intento':uuid.uuid4()}))


def _contexto_navegacion(request, escenario):
    request.contexto_rentabilidad = {'periodo': escenario.filtros['periodo'][:7],
        'version': escenario.filtros['version']}
    from .services_planeacion_integral import CONTRATO as INTEGRAL
    if escenario.contrato == INTEGRAL:
        request.contexto_rentabilidad.update(revision=escenario.base['revision_id'], digest=escenario.huella_base)
    elif escenario.filtros['sucursal_id']:
        request.contexto_rentabilidad['sucursal'] = escenario.filtros['sucursal_id']


@login_required
@require_GET
def detalle(request, pk):
    _require_view_rentabilidad(request.user)
    escenario = get_object_or_404(EscenarioRentabilidad, pk=pk)
    return render(request, 'rentabilidad/escenario_guardado.html', _detalle_contexto(request, escenario))


@login_required
@require_POST
def acto(request, pk):
    _require_manage_rentabilidad(request.user)
    escenario = get_object_or_404(EscenarioRentabilidad, pk=pk)
    form = ActoEscenarioForm(request.POST, prefix='acto')
    status, registrado = 400, False
    if form.is_valid():
        try:
            registrar_acto(request.user, escenario, form.cleaned_data)
            status, registrado = 200, True
        except ValidationError as exc:
            form.add_error(None, forms.ValidationError(exc.messages))
            status = 409 if isinstance(exc, ConflictoIntento) else 400
    contexto = _detalle_contexto(request, escenario, form)
    contexto['acto_registrado'] = registrado
    return _respuesta(request, contexto=contexto, parcial='rentabilidad/_actos_escenario.html',
        mensaje='Acto registrado; no ejecuta cambios operativos ni completa fuentes faltantes.' if registrado else 'No se registró el acto. '+ _errores(form), status=status)


@login_required
@require_GET
def seguimiento_actual(request, pk):
    _require_view_rentabilidad(request.user)
    escenario = get_object_or_404(EscenarioRentabilidad, pk=pk)
    _contexto_navegacion(request, escenario)
    return render(request, 'rentabilidad/seguimiento_escenario.html',
        dict(escenario=escenario, seguimiento=seguimiento(escenario)))
