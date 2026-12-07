"""Consulta y POST transitorio: nunca guarda ni actualiza fuentes financieras."""
from datetime import date
import uuid
from urllib.parse import urlencode

from django import forms
from django.contrib.auth.decorators import login_required
from django.core import signing
from django.shortcuts import render
from django.urls import reverse
from django.utils import timezone
from django.views.decorators.http import require_http_methods

from core.models import Sucursal
from core.access import can_manage_rentabilidad
from .views_historial import formulario_guardado
from reportes.models import LineaPresupuestoMensual
from .services_escenarios import leer_base, simular
from .services_conciliacion_fuentes import leer_conciliacion
from .views_rentabilidad import _require_view_rentabilidad


class FiltrosEscenarioForm(forms.Form):
    ejercicio = forms.IntegerField(label='Ejercicio', min_value=2000, max_value=2100)
    mes = forms.TypedChoiceField(label='Mes', coerce=int, choices=[(m, date(2000, m, 1).strftime('%m')) for m in range(1, 13)])
    sucursal = forms.ModelChoiceField(label='Sucursal', queryset=Sucursal.objects.order_by('nombre'),
        required=False, empty_label='Empresa · todas las sucursales')
    version = forms.ChoiceField(label='Versión de presupuesto', choices=LineaPresupuestoMensual.VERSION_CHOICES)


class SimulacionForm(forms.Form):
    intento = forms.UUIDField(required=False, widget=forms.HiddenInput)
    huella = forms.CharField(widget=forms.HiddenInput)
    filas = forms.MultipleChoiceField(label='Presentaciones a simular', widget=forms.CheckboxSelectMultiple)
    precio_pct = forms.DecimalField(label='Cambio de precio neto (%)', min_value=-100, max_value=1000, decimal_places=4)
    volumen_pct = forms.DecimalField(label='Cambio de volumen (%)', min_value=-100, max_value=1000, decimal_places=4)

    def __init__(self, *args, base, **kwargs):
        super().__init__(*args, **kwargs)
        self.fields['precio_pct'].widget.attrs['aria-describedby'] = 'gp-limites'
        self.fields['volumen_pct'].widget.attrs['aria-describedby'] = 'gp-limites'
        self.fields['filas'].widget.attrs['aria-describedby'] = 'gp-seleccion'
        self.fields['filas'].choices = [(f['clave'], f"{f['sucursal']} · {f['producto']} · {f['sku']}")
                                       for f in base['filas'] if f['simulable']]

    def clean_filas(self):
        filas = self.cleaned_data['filas']
        if len(filas) != len(set(filas)):
            raise forms.ValidationError('No se permiten filas duplicadas.')
        return filas


@login_required
@require_http_methods(['GET', 'POST'])
def gestion_precios(request):
    _require_view_rentabilidad(request.user)
    hoy = timezone.localdate()
    defaults = {'ejercicio': hoy.year, 'mes': hoy.month, 'version': 'ORIGINAL'}
    filtros = FiltrosEscenarioForm({**defaults, **request.GET.dict()})
    context = dict(filtros=filtros, base=None, resultado=None, can_manage=can_manage_rentabilidad(request.user))
    intento = uuid.uuid4()
    if not filtros.is_valid():
        return render(request, 'rentabilidad/gestion_precios.html', context, status=400)
    data = filtros.cleaned_data
    periodo = date(data['ejercicio'], data['mes'], 1)
    sucursal_id = data['sucursal'].pk if data['sucursal'] else None
    base = leer_base(periodo, sucursal_id=sucursal_id, version=data['version'])
    huella = signing.dumps(base['fingerprint'], salt='rentabilidad-escenario')
    form = SimulacionForm(request.POST if request.method == 'POST' else None,
                          base=base, initial={'huella': huella, 'intento': intento})
    status = 200
    if request.method == 'POST':
        status = 400
        if form.is_valid():
            try:
                fingerprint = signing.loads(form.cleaned_data['huella'], salt='rentabilidad-escenario', max_age=3600)
                if fingerprint != base['fingerprint']:
                    raise ValueError('La base cambió. Consulta de nuevo y vuelve a simular con las fuentes actuales.')
                context['resultado'] = simular(base, form.cleaned_data['filas'],
                    form.cleaned_data['precio_pct'], form.cleaned_data['volumen_pct'])
                status = 200
                anterior = request.GET.get('anterior')
                context['guardar_form'] = formulario_guardado(base, form, anterior_id=anterior,
                    intento=form.cleaned_data['intento'] or intento)
                # La siguiente simulación es otro intento; el formulario de guardado conserva el suyo.
                form.data = form.data.copy()
                form.data['intento'] = str(uuid.uuid4())
            except signing.BadSignature:
                form.add_error(None, 'La referencia de base venció o no es válida. Consulta de nuevo.')
            except ValueError as exc:
                form.add_error(None, str(exc))
    back_filters = {'periodo': periodo.strftime('%Y-%m')}
    if sucursal_id:
        back_filters['sucursal'] = sucursal_id
    context.update(base=base, form=form, huella=huella,
        enlace_referencia=(reverse('rentabilidad_referencia_presupuesto')+'?'+urlencode({
            'ejercicio':periodo.year,'mes':periodo.month,'version':data['version'],
            **({'sucursal':sucursal_id} if sucursal_id else {})})),
        conciliacion=leer_conciliacion(periodo, data['version'], sucursal_id),
        volver=reverse('rentabilidad_dashboard') + '?' + urlencode(back_filters),
        enlace_resultados=(reverse('reportes:estado_resultados') + '?' +
            urlencode({'year': periodo.year, 'version': data['version']}))
            if 2020 <= periodo.year <= 2035 else None)
    return render(request, 'rentabilidad/gestion_precios.html', context, status=status)
