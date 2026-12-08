"""Preparación y dictamen del mismo corte visible; POST progresivo compartido."""
from datetime import date
from uuid import uuid4
from urllib.parse import urlencode

from django import forms
from django.contrib import messages
from django.contrib.auth.decorators import login_required
from django.core.exceptions import ValidationError
from django.http import JsonResponse
from django.shortcuts import render, get_object_or_404
from django.template.loader import render_to_string
from django.urls import reverse
from django.utils import timezone
from django.views.decorators.http import require_http_methods

from core.access import can_manage_rentabilidad
from .models import ReferenciaPresupuestoRentabilidad, RevisionCierreRentabilidad
from .services_cierre_nativo import preparar_cierre, registrar_acto, vigente
from .views_rentabilidad import _require_view_rentabilidad, _require_manage_rentabilidad


class PrepararCierreForm(forms.Form):
    periodo = forms.DateField(label='Mes del cierre', input_formats=['%Y-%m'],
        widget=forms.DateInput(format='%Y-%m', attrs={'type': 'month'}))
    automatizar = forms.BooleanField(label='Preparar también los cierres mensuales con esta referencia y mis permisos actuales', required=False)
    referencia = forms.ModelChoiceField(label='Presupuesto de referencia',
        queryset=ReferenciaPresupuestoRentabilidad.objects.none())

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.fields['referencia'].queryset = ReferenciaPresupuestoRentabilidad.objects.defer('contenido').all()
        self.fields['referencia'].label_from_instance = lambda r: f'#{r.pk} · {r.ejercicio} · {r.version} · {r.sha256[:12]}'


class ActoCierreForm(forms.Form):
    revision = forms.IntegerField(min_value=1, widget=forms.HiddenInput)
    digest = forms.CharField(max_length=64, widget=forms.HiddenInput)
    intento = forms.UUIDField(widget=forms.HiddenInput)
    tipo = forms.ChoiceField(label='Acción', choices=[('', 'Selecciona una acción'), ('AUDITORIA', 'Dictaminar'), ('PUBLICACION', 'Publicar cierre completo'), ('REAPERTURA', 'Solicitar nueva revisión')])
    resultado = forms.ChoiceField(label='Dictamen', choices=[('', 'Selecciona un dictamen'), ('APROBADO', 'Aprobado'), ('RECHAZADO', 'Rechazado')])
    motivo = forms.CharField(label='Evidencia y motivo', max_length=2000, widget=forms.Textarea(attrs={'rows': 3}))


class PlaneacionCierreForm(forms.Form):
    revision = forms.IntegerField(min_value=1, widget=forms.HiddenInput)
    digest = forms.CharField(max_length=64, widget=forms.HiddenInput)
    intento = forms.UUIDField(widget=forms.HiddenInput)
    nombre = forms.CharField(label='Nombre de la alternativa para guardarla', max_length=120, required=False)
    precio_pct = forms.DecimalField(label='Cambio de precio (%)', min_value=-100, max_value=1000, decimal_places=4, initial=0)
    volumen_pct = forms.DecimalField(label='Cambio de volumen (%)', min_value=-100, max_value=1000, decimal_places=4, initial=0)
    variable_base = forms.DecimalField(label='Costo variable del mes · hipótesis MXN', min_value=0, required=False, decimal_places=2,
        help_text='Necesario si cambia el volumen. No se deduce del costo de fabricación ni del nombre del gasto.')
    meta_resultado = forms.DecimalField(label='Meta después de provisión ISR · MXN', required=False, decimal_places=2)
    gastos = forms.TypedMultipleChoiceField(label='Partidas de gasto a ajustar', coerce=int, required=False, widget=forms.CheckboxSelectMultiple)

    def __init__(self, *args, revision=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.partidas = [f for f in revision.contenido['lineas'] if f['clave']=='operacion'] if revision else []
        self.fields['gastos'].choices = [(f['id'], f['concepto']+' · $'+str(f['presupuesto'])) for f in self.partidas]
        for f in self.partidas:
            self.fields['reduccion_'+str(f['id'])] = forms.DecimalField(label=f['concepto']+' · reducción MXN',min_value=0,required=False,decimal_places=2)
            self.fields['transicion_'+str(f['id'])] = forms.DecimalField(label=f['concepto']+' · costo de transición MXN',min_value=0,required=False,decimal_places=2,initial=0)

    def medidas(self):
        medidas=[]
        for pk in self.cleaned_data['gastos']:
            reduccion=self.cleaned_data.get('reduccion_'+str(pk))
            transicion=self.cleaned_data.get('transicion_'+str(pk))
            if reduccion is None or transicion is None:
                raise ValidationError('Cada gasto seleccionado requiere reducción y costo de transición explícitos.')
            medidas.append(dict(linea_id=pk,reduccion=reduccion,transicion=transicion))
        return medidas


def _contexto(request, revision=None):
    from orquestacion.services.presupuesto_sincronizacion import estado
    hoy = timezone.localdate().replace(day=1)
    try:
        hoy = date.fromisoformat(request.GET.get('periodo', hoy.strftime('%Y-%m'))+'-01')
    except ValueError:
        pass
    if revision:
        hoy = revision.periodo
        request.contexto_rentabilidad = {'periodo':hoy.strftime('%Y-%m'),
            'version':revision.version_presupuesto, 'revision':revision.pk, 'digest':revision.digest}
    planeacion = request.resolver_match.url_name == 'rentabilidad_planeacion_integral'
    return dict(preparar_form=PrepararCierreForm(initial={'periodo': hoy.strftime('%Y-%m')}),
        es_planeacion=planeacion,
        sincronizacion_presupuesto=estado(),
        productos_url=reverse('rentabilidad_gestion_precios')+'?'+urlencode({
            'ejercicio':hoy.year, 'mes':hoy.month, 'version':revision.version_presupuesto if revision else request.GET.get('version','ORIGINAL')}),
        presupuesto_url=reverse('reportes:presupuesto_maestro')+'?'+urlencode({
            'year':hoy.year, 'month':hoy.month, 'version':revision.version_presupuesto if revision else request.GET.get('version','ORIGINAL')}),
        acto_form=ActoCierreForm(initial={'revision': revision.pk, 'digest': revision.digest, 'intento': uuid4()}) if revision else None,
        revision=revision, vigente=vigente(revision) if revision else None,
        planeacion_form=PlaneacionCierreForm(revision=revision,initial={'revision':revision.pk,'digest':revision.digest,'intento':uuid4()}) if revision else None,
        revisiones=RevisionCierreRentabilidad.objects.select_related('autor').defer('manifiesto', 'contenido')[:24],
        can_manage=can_manage_rentabilidad(request.user),
        accion_url=reverse('rentabilidad_planeacion_integral' if planeacion else 'rentabilidad_cierre_nativo')+'#cierre-resultado')


@login_required
@require_http_methods(['GET', 'POST'])
def cierre_nativo(request, planeacion=False):
    _require_view_rentabilidad(request.user)
    revision = None
    if request.GET.get('revision'):
        valor = request.GET['revision']
        if not valor.isdecimal() or len(valor) > 12:
            from django.http import Http404
            raise Http404('Revisión inválida.')
        revision = get_object_or_404(RevisionCierreRentabilidad, pk=int(valor))
    contexto = _contexto(request, revision)
    status, mensaje = 200, ''
    if request.method == 'POST':
        _require_manage_rentabilidad(request.user)
        accion = request.POST.get('accion')
        if accion in ('planear', 'guardar_plan'):
            pk = request.POST.get('revision','')
            if not pk.isdecimal() or len(pk)>12:
                from django.http import Http404
                raise Http404('Revisión inválida.')
            revision = get_object_or_404(RevisionCierreRentabilidad,pk=int(pk))
            contexto = _contexto(request,revision)
            form = PlaneacionCierreForm(request.POST,revision=revision)
            contexto['planeacion_form'] = form
        else:
            form = PrepararCierreForm(request.POST) if accion == 'preparar' else ActoCierreForm(request.POST)
        if accion not in ('planear', 'guardar_plan'):
            contexto['preparar_form' if accion == 'preparar' else 'acto_form'] = form
        status = 400
        if form.is_valid():
            try:
                d = form.cleaned_data
                if accion == 'preparar':
                    if d['automatizar']:
                        from orquestacion.services.cierre_financiero import _permisos
                        _permisos(request.user)
                    revision = preparar_cierre(request.user, periodo=d['periodo'], referencia_id=d['referencia'].pk)
                    if d['automatizar']:
                        from orquestacion.services.cierre_financiero import configurar_cierre
                        configurar_cierre(request.user, referencia_id=d['referencia'].pk)
                    mensaje = f'Cierre #{revision.pk} conservado con sus fuentes; revisa los pendientes antes de dictaminar.'
                elif accion in ('planear', 'guardar_plan'):
                    from .services_planeacion_integral import simular_presupuesto, guardar_planeacion
                    if d['digest'] != revision.digest or not vigente(revision):
                        raise ValidationError('Las fuentes cambiaron; prepara otra revisión para simular sobre el corte actual.')
                    hipotesis = {**{k:d[k] for k in ('precio_pct','volumen_pct','variable_base','meta_resultado')}, 'medidas':form.medidas()}
                    resultado = simular_presupuesto(revision.periodo,revision.version_presupuesto,revision=revision, **hipotesis)
                    guardado = guardar_planeacion(request.user, revision=revision, nombre=d['nombre'],
                        intento=d['intento'], hipotesis=hipotesis) if accion == 'guardar_plan' else None
                    mensaje = 'Simulación presupuestaria calculada; no se aplicaron cambios operativos.'
                elif accion == 'acto':
                    acto = registrar_acto(request.user, revision_id=d['revision'], tipo=d['tipo'],
                        resultado=d['resultado'], motivo=d['motivo'], intento=d['intento'], digest_esperado=d['digest'])
                    revision = acto.revision
                    mensaje = f'{acto.get_tipo_display()} registrada sobre el cierre #{revision.pk}.'
                else:
                    raise ValidationError('Acción inválida.')
                contexto = _contexto(request, revision)
                if accion in ('planear', 'guardar_plan'):
                    contexto.update(planeacion_form=form,planeacion_resultado=resultado,escenario_guardado=guardado)
                    if guardado:
                        mensaje = f'Alternativa «{guardado.nombre}» guardada con su revisión de origen.'
                        form.data = form.data.copy()
                        form.data['intento'] = str(uuid4())
                status = 200
            except (ValidationError, ValueError, ReferenciaPresupuestoRentabilidad.DoesNotExist,
                    RevisionCierreRentabilidad.DoesNotExist) as exc:
                mensaje = ' '.join(exc.messages) if isinstance(exc, ValidationError) else str(exc) if isinstance(exc,ValueError) else 'La referencia o revisión ya no está disponible.'
                form.add_error(None, mensaje)
        else:
            mensaje = 'Revisa los campos del cierre; no se registró ningún cambio.'
        if request.headers.get('X-Requested-With') == 'XMLHttpRequest' or 'application/json' in request.headers.get('Accept', ''):
            payload = dict(ok=status == 200, toast=dict(type='success' if status == 200 else 'error', message=mensaje))
            if status == 200:
                payload.update(target='#cierre-resultado', html=render_to_string('rentabilidad/_cierre_nativo_resultado.html', contexto, request=request))
            return JsonResponse(payload, status=status)
        (messages.success if status == 200 else messages.error)(request, mensaje)
    return render(request, 'rentabilidad/cierre_nativo.html', contexto, status=status)
