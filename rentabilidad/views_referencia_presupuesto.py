"""Vista previa firmada y conservación explícita de agregados; GET siempre consulta."""
from datetime import date
from decimal import Decimal
from urllib.parse import urlencode

from django import forms
from django.contrib import messages
from django.contrib.auth.decorators import login_required
from django.core import signing
from django.core.exceptions import ValidationError
from django.http import JsonResponse
from django.shortcuts import get_object_or_404, render
from django.template.loader import render_to_string
from django.urls import reverse
from django.utils import timezone
from django.views.decorators.http import require_http_methods

from core.access import can_manage_rentabilidad
from .models import ReferenciaPresupuestoRentabilidad
from .services_conciliacion_fuentes import leer_conciliacion
from .services_referencia_presupuesto import COL_GENERAL, COL_MES, MAX_ARCHIVO, leer_referencia, guardar_referencia, presentar_referencia
from .views_escenarios import FiltrosEscenarioForm
from .views_rentabilidad import _require_view_rentabilidad, _require_manage_rentabilidad

SALT = 'rentabilidad-referencia-presupuesto'
MAX_TOKEN = 240000


class ArchivoReferenciaForm(forms.Form):
    archivo = forms.FileField(label='Consolidado 2027 (.xlsx)',
        widget=forms.FileInput(attrs={'accept':'.xlsx', 'aria-describedby':'referencia-ayuda'}))

    def clean_archivo(self):
        archivo = self.cleaned_data['archivo']
        if not archivo.name.lower().endswith('.xlsx') or archivo.size > MAX_ARCHIVO:
            raise forms.ValidationError('Selecciona un XLSX de hasta 8 MB; no se guarda el archivo.')
        return archivo


class ConfirmarReferenciaForm(forms.Form):
    token = forms.CharField(max_length=MAX_TOKEN, widget=forms.HiddenInput)
    confirmar = forms.BooleanField(label='Revisé los importes y controles; conservar sólo esta referencia agregada')


def _comparacion(contenido, conciliacion, mes):
    """Sin equivalencias revisadas no declara comparabilidad por coincidencia de importes."""
    fondos = {f['clave']: f for f in conciliacion['fondos']}
    gcol, col = COL_GENERAL[mes-1], COL_MES[mes-1]
    filas = []
    for nombre, hoja, celda, clave, motivo in [
        ('Ingresos', 'GENERAL',gcol+'5','ingresos','Cobertura e IVA de origen sin equivalencia revisada con el lector ERP.'),
        ('Consumo y merma presupuestados','GENERAL',gcol+'8','costos','El consumo presupuestado no acredita costo vendido ni el puente de inventario.'),
        ('Producción central','REPARTO CENTRAL',col+'12','produccion','Fondo propietario sin equivalencia revisada de conceptos y cobertura ERP.'),
        ('Logística','REPARTO CENTRAL',col+'13','logistica','Fondo propietario sin equivalencia revisada de conceptos y cobertura ERP.'),
        ('Otros centrales','REPARTO CENTRAL',col+'14','administracion','Otros centrales no equivale a Administración; falta clasificación revisada.'),
        ('Resultado operativo presupuestado','GENERAL',gcol+'114',None,'Clasificación del propietario; universo operativo ERP pendiente de conciliación.'),
        ('Principal de créditos · caja','GENERAL',gcol+'156',None,'Principal y caja no son un gasto del estado de resultados.')]:
        fondo = fondos.get(clave)
        erp = fondo['origen'] if fondo else None
        filas.append(dict(nombre=nombre, fuente=Decimal(contenido['hojas'][hoja][celda]),
            celda=hoja+'!'+celda, erp=erp, diferencia=None, comparable=False,
            estado='SIN_FUENTE_ERP' if erp is None else 'UNIVERSO_PENDIENTE',
            cobertura=fondo['estado'] if fondo else 'Sin universo ERP acreditado',
            motivo=motivo))
    return filas


def _detalle(contexto, documento, mes):
    detalle = presentar_referencia(documento['contenido'])
    contexto.update(documento=documento, detalle=detalle, mes_seleccionado=detalle['meses'][mes-1],
        comparacion=_comparacion(documento['contenido'], contexto['conciliacion'], mes))


@login_required
@require_http_methods(['GET','POST'])
def referencia_presupuesto(request):
    _require_view_rentabilidad(request.user)
    if request.method=='POST':
        _require_manage_rentabilidad(request.user)
    hoy = timezone.localdate()
    filtros = FiltrosEscenarioForm({'ejercicio':hoy.year,'mes':hoy.month,'version':'ORIGINAL',**request.GET.dict()})
    contexto = dict(filtros=filtros, referencia=None, documento=None, detalle=None,
        archivo_form=ArchivoReferenciaForm(), confirmar_form=None, referencias=[],
        can_manage=can_manage_rentabilidad(request.user))
    status, mensaje, accion = 200, '', request.POST.get('accion')
    if not filtros.is_valid():
        status, mensaje = 400, 'Revisa ejercicio, mes, sucursal y versión; no se consultó otro ámbito.'
    else:
        data = filtros.cleaned_data
        ambito = dict(ejercicio=data['ejercicio'],mes=data['mes'],version=data['version'],
                      sucursal=data['sucursal'].pk if data['sucursal'] else '')
        consulta = urlencode(ambito)
        base_url = reverse('rentabilidad_referencia_presupuesto')+'?'+consulta
        from .services_referencia_presupuesto import CONTRATO
        referencias = ReferenciaPresupuestoRentabilidad.objects.filter(ejercicio=data['ejercicio'], version=data['version'], contrato=CONTRATO).select_related('autor').defer('contenido')
        contexto.update(ambito=ambito, accion_url=base_url+'#referencia-resultado',
            volver=reverse('rentabilidad_gestion_precios')+'?'+consulta,
            referencias=referencias, periodo=date(data['ejercicio'],data['mes'],1),
            conciliacion=leer_conciliacion(date(data['ejercicio'],data['mes'],1),data['version']))
        seleccion = request.GET.get('referencia')
        if seleccion:
            if not seleccion.isdecimal() or len(seleccion)>12:
                from django.http import Http404
                raise Http404('Referencia inválida.')
            referencia = get_object_or_404(referencias,pk=int(seleccion))
            contexto['referencia'] = referencia
            _detalle(contexto, {c:getattr(referencia,c) for c in ['contrato','propietario','sha256','contenido']},data['mes'])
        if request.method=='POST':
            status = 400
            try:
                if accion=='previsualizar':
                    form = ArchivoReferenciaForm(request.POST,request.FILES)
                    contexto['archivo_form'] = form
                    if form.is_valid():
                        documento = leer_referencia(form.cleaned_data['archivo'].read(MAX_ARCHIVO+1), ejercicio=data['ejercicio'])
                        token = signing.dumps(dict(autor=request.user.pk,ambito=ambito,documento=documento),salt=SALT)
                        if len(token)>MAX_TOKEN:
                            raise ValidationError('La vista previa supera el límite firmado.')
                        _detalle(contexto,documento,data['mes'])
                        contexto['referencia'] = None
                        contexto['confirmar_form'] = ConfirmarReferenciaForm(initial={'token':token})
                        status,mensaje = 200,'Vista previa validada. Revisa y confirma para conservar los agregados.'
                    else:
                        mensaje = ' '.join(str(e) for errores in form.errors.values() for e in errores)
                elif accion=='confirmar':
                    form = ConfirmarReferenciaForm(request.POST)
                    contexto['confirmar_form'] = form
                    if form.is_valid():
                        firmado = signing.loads(form.cleaned_data['token'],salt=SALT,max_age=1800)
                        if type(firmado) is not dict or set(firmado)!={'autor','ambito','documento'} or firmado['autor']!=request.user.pk or firmado['ambito']!=ambito:
                            raise ValidationError('La vista previa pertenece a otro autor o ámbito; vuelve a previsualizar.')
                        referencia = guardar_referencia(request.user,ejercicio=data['ejercicio'],version=data['version'],documento=firmado['documento'])
                        contexto['referencia'] = referencia
                        _detalle(contexto,firmado['documento'],data['mes'])
                        contexto['enlace_referencia'] = base_url+'&'+urlencode({'referencia':referencia.pk})+'#referencia-resultado'
                        status,mensaje = 200,'Referencia agregada conservada; no se modificaron partidas financieras.'
                    else:
                        mensaje = 'Confirma la revisión y conserva el intento firmado para reintentar.'
                else:
                    raise ValidationError('Acción inválida; selecciona previsualizar o confirmar.')
            except (signing.BadSignature,ValidationError) as exc:
                mensaje = ('La vista previa venció o fue alterada. Vuelve a previsualizar.' if isinstance(exc,signing.BadSignature)
                           else ' '.join(exc.messages))
                form = contexto['confirmar_form'] if accion=='confirmar' else contexto['archivo_form']
                if form.is_bound:
                    form.add_error(None,mensaje)
    if request.method=='POST':
        ok = status==200
        if 'application/json' in request.headers.get('Accept','') or request.headers.get('X-Requested-With')=='XMLHttpRequest':
            payload = dict(ok=ok,toast=dict(type='success' if ok else 'error',message=mensaje,persistent=not ok))
            if ok:
                parcial = 'rentabilidad/_referencia_recibo.html' if accion=='confirmar' else 'rentabilidad/_referencia_resultado.html'
                payload.update(target='#referencia-recibo' if accion=='confirmar' else '#referencia-resultado',
                    html=render_to_string(parcial,contexto,request=request))
            return JsonResponse(payload,status=status)
        (messages.success if ok else messages.error)(request,mensaje)
    return render(request,'rentabilidad/referencia_presupuesto.html',contexto,status=status)
