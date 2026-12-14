"""App y ERP comparten el servicio; ninguna vista escribe inventario operativo."""
from decimal import Decimal
from copy import copy
import json
import logging
from io import BytesIO
from uuid import uuid4
from zoneinfo import ZoneInfo

from django.contrib import messages
from django.contrib.auth.decorators import login_required
from django.contrib.auth.views import redirect_to_login
from django.core.cache import cache
from django.core.exceptions import PermissionDenied, ValidationError
from django.db.models import Q
from django.http import HttpResponse, JsonResponse
from django.shortcuts import get_object_or_404, redirect, render
from django.template.loader import render_to_string
from django.urls import reverse
from django.utils import timezone
from django.utils.dateparse import parse_datetime
from django.views.decorators.cache import never_cache
from django.views.decorators.http import require_GET, require_POST
from openpyxl import Workbook

from maestros.models import Insumo
from pos_bridge.models import PointProduct
from .conteos_access import conteos_visibles, puede_capturar, puede_coordinar, puede_revisar, sucursal_app, sucursales_app
from .forms_conteos import PrepararConteoForm, PrepararMiConteoForm
from .models_conteos import LecturaConteoSucursal
from .services_conteos import ConteoConflict, ejecutar_accion, lecturas_efectivas, preparar_conteo


def _namespace(request):
    return 'operacion:conteos_app' if request.path.startswith('/app/') else 'inventario:conteos_erp'


def _base(request):
    return 'inventario/conteos/base_app.html' if _namespace(request) == 'operacion:conteos_app' else 'base.html'


def _url(request, name, *args):
    return reverse(_namespace(request) + ':' + name, args=args)


def _capture_return_url(request, pk):
    url = _url(request, 'detalle', pk)
    return url + '?capturar=1' if request.GET.get('capturar') == '1' else url


def _renew_capture_session(request):
    # Persist activity at most every five minutes. Django retains its session lifetime policy.
    now = int(timezone.now().timestamp())
    if now - request.session.get('conteos_ultima_actividad', 0) >= 300:
        request.session['conteos_ultima_actividad'] = now


def _visible(request):
    qs = conteos_visibles(request.user)
    if _namespace(request) == 'operacion:conteos_app':
        return qs.filter(sucursal__in=sucursales_app(request.user))
    return qs


def _sucursal_elegida(request):
    """Selección explícita por petición; nunca cambia el perfil ni otra pestaña."""
    allowed = sucursales_app(request.user)
    raw = request.POST.get('sucursal_inventario') if request.method == 'POST' else request.GET.get('sucursal')
    if raw not in (None, ''):
        if not str(raw).isascii() or not str(raw).isdigit() or len(str(raw)) > 19 or int(raw) > 9_223_372_036_854_775_807:
            raise PermissionDenied('Selecciona una sucursal autorizada para inventarios.')
        branch = allowed.filter(pk=int(raw)).first()
        if branch is None:
            raise PermissionDenied('Ya no tienes acceso a esta sucursal de inventario.')
        return branch
    return sucursal_app(request.user) or allowed.first()


def _count(request, pk):
    return get_object_or_404(_visible(request).select_related('sucursal','responsable'), pk=pk)


def _cantidad_visible(value):
    if value is None:
        return ''
    text = format(value, 'f')
    return text.rstrip('0').rstrip('.') if '.' in text else text


def _context(request, count, *, ack='', ack_version=None):
    server_now = timezone.now()
    reviewer = puede_revisar(request.user, count)
    review_recount = reviewer and count.estado == 'RECONTEO' and _namespace(request) == 'inventario:conteos_erp'
    capture_requested = request.GET.get('capturar') == '1'
    editable = puede_capturar(request.user, count) and count.estado in ('CAPTURA','RECONTEO') and (not review_recount or capture_requested)
    readings = (list(LecturaConteoSucursal.objects.filter(linea__conteo=count, ronda=count.ronda).select_related('linea','linea__producto').order_by('linea__nombre')) if editable else lecturas_efectivas(count))
    if review_recount and not editable:
        # The new blind round must not replace the submitted evidence in review.
        readings = list(LecturaConteoSucursal.objects.filter(linea__conteo=count, ronda__lt=count.ronda)
                        .select_related('linea', 'linea__producto').order_by('linea_id', '-ronda').distinct('linea_id'))
    rows = []
    reconciliation = {}
    if reviewer and not editable and count.conciliacion:
        from .conteos_nocturna import huella_lecturas
        if count.conciliacion.get('huella_lecturas') == huella_lecturas(readings):
            reconciliation = {**count.conciliacion,
                'cierre_visible':parse_datetime(count.conciliacion['cierre_en']),
                'procesado_visible':parse_datetime(count.conciliacion['procesado_en'])}
    reference = count.referencia if reviewer and not editable else {}
    for reading in readings:
        line = reading.linea
        source = reference.get('lineas', {}).get(str(line.pk), {})
        nightly = dict(reconciliation.get('lineas',{}).get(str(line.pk),{}))
        for key in ('fisico_al_cierre','point_al_cierre','diferencia'):
            nightly[key+'_visible'] = _cantidad_visible(Decimal(nightly[key])) if nightly.get(key) is not None else ''
        difference = None
        if source.get('cantidad') is not None and reading.cantidad is not None:
            difference = reading.cantidad - Decimal(source['cantidad'])
        rows.append({'lectura':reading, 'linea':line, 'referencia':source, 'conciliacion':nightly, 'diferencia':difference,
                     'cantidad_visible':_cantidad_visible(reading.cantidad),
                     'pendiente':reading.cantidad is None and not reading.incidencia.strip(),
                     'contado_en_input':reading.contado_en.astimezone(ZoneInfo('America/Mazatlan')).strftime('%Y-%m-%dT%H:%M:%S') if reading.contado_en else '',
                     'diferencia_visible':_cantidad_visible(difference)})
    captured = sum(r.cantidad is not None or bool(r.incidencia) for r in readings)
    total_productos = sum(bool(r['linea'].producto_id) for r in rows)
    total_insumos = len(rows) - total_productos
    # Event payloads can contain expected quantities and previous rounds. Never
    # serialize those into a blind capture page (even hidden DOM/JSON).
    events = count.eventos.select_related('actor').order_by('-pk') if reviewer and not editable else []
    history = []
    for event in events:
        payload = event.payload
        summary = payload.get('motivo', '')
        snapshot = payload.get('snapshot', [])
        historical_rows = []
        names = {str(row['linea'].pk):row['linea'].nombre for row in rows}
        for item in snapshot:
            historical_rows.append({'nombre':names.get(str(item['linea_id']), str(item['linea_id'])), **item})
        history.append({'evento':event,'motivo':summary,'lecturas':historical_rows})
    return {'server_now':server_now.isoformat(), 'server_offset_minutes':int(server_now.astimezone(ZoneInfo('America/Mazatlan')).utcoffset().total_seconds()/60),
            'base_template':_base(request),'conteo':count,'rows':rows,'editable':editable,
            'resumen_reconteo':review_recount and not editable,
            'captura_url':_url(request,'detalle',count.pk)+'?capturar=1' if review_recount and puede_capturar(request.user,count) else '',
            'revisor':reviewer,'referencia':reference,'conciliacion':reconciliation,'historial':history,
            'motivo_reconteo':(count.eventos.filter(action='reconteo').order_by('-pk').values_list('payload__motivo',flat=True).first() or '') if editable and count.ronda > 1 else '',
            'capturados':captured,'pendientes':len(readings)-captured,'total':len(readings),'total_productos':total_productos,'total_insumos':total_insumos,
            'avance':round(captured*100/len(readings)) if readings else 0,
            'request_id':str(uuid4()),'action_ids':{key:str(uuid4()) for key in ('start','reference','recount','accept','verify','evidence','cancel')},'ack':ack,'ack_version':ack_version,
            'lista_url':_url(request,'lista')+(f'?sucursal={count.sucursal_id}' if _namespace(request) == 'operacion:conteos_app' else ''),'accion_url':_url(request,'accion',count.pk)+('?capturar=1' if review_recount and capture_requested else ''),
            'detalle_url':_url(request,'detalle',count.pk),'reanudar_url':_capture_return_url(request,count.pk),'export_url':_url(request,'exportar',count.pk),
            'catalogo_url':_url(request,'catalogo',count.pk),
            'diagnostico_url':_url(request,'diagnostico',count.pk),
            'evidencia_url':_url(request,'evidencia',count.pk), 'usuario_id':request.user.pk,
            'evidencias':_evidence_links(request,count,editable)}


def _evidence_links(request,count,editable):
    qs = count.eventos.filter(action='evidencia')
    if editable:
        qs = qs.filter(payload__ronda=count.ronda)
    return [{'nombre':e.payload.get('nombre','Evidencia'),'url':_url(request,'descarga',count.pk,e.pk)} for e in qs]


@login_required
@never_cache
@require_GET
def lista(request):
    qs = _visible(request).select_related('sucursal','responsable')
    es_app = _namespace(request) == 'operacion:conteos_app'
    assigned = _sucursal_elegida(request) if es_app else None
    branch = request.GET.get('sucursal','')
    state = request.GET.get('estado','')
    if es_app:
        qs = qs.filter(sucursal=assigned) if assigned else qs.none()
        branch = str(assigned.pk) if assigned else ''
    elif branch.isdigit(): qs = qs.filter(sucursal_id=branch)
    if state in ('CAPTURA','RECONTEO','ENVIADO','ACEPTADO','CANCELADO'): qs = qs.filter(estado=state)
    from django.core.paginator import Paginator
    page = Paginator(qs,30).get_page(request.GET.get('page'))
    return render(request,'inventario/conteos/lista.html',{'base_template':_base(request),'page':page,
        'rows':[{'conteo':c,'url':_url(request,'detalle',c.pk)} for c in page],
        'es_app':es_app, 'sucursales_autorizadas':sucursales_app(request.user) if es_app else [],
        'sucursal_asignada':assigned if es_app else sucursal_app(request.user), 'puede_coordinar':puede_coordinar(request.user),
        'puede_preparar':bool(assigned) if es_app else puede_coordinar(request.user),'preparar_url':_url(request,'preparar')+(f'?sucursal={assigned.pk}' if es_app and assigned else ''),
        'estado':state,'sucursal':branch})


@login_required
@never_cache
@require_GET
def detalle(request, pk):
    context = _context(request, _count(request, pk))
    if request.GET.get('imprimir') == '1':
        if not context['revisor'] or context['editable']:
            raise PermissionDenied
        return render(request, 'inventario/conteos/imprimir.html', context)
    if context['editable']:
        _renew_capture_session(request)
    return render(request, 'inventario/conteos/detalle.html', context)


def _payload(request, action):
    if action in ('guardar','enviar','agregar'):
        if 'lecturas_json' in request.POST:
            payload = {'lecturas':json.loads(request.POST['lecturas_json']),'observaciones':request.POST.get('observaciones','')}
            if action == 'agregar':
                payload['articulo'] = request.POST.get('articulo','')
            return payload
        ids = {key.removeprefix('cantidad_') for key in request.POST if key.startswith('cantidad_')}
        ids.update(key.removeprefix('incidencia_') for key in request.POST if key.startswith('incidencia_'))
        payload = {'lecturas':{key:{'cantidad':request.POST.get('cantidad_'+key,''),'incidencia':request.POST.get('incidencia_'+key,'')} for key in ids},'observaciones':request.POST.get('observaciones','')}
        for key in ids:
            if 'contado_en_'+key in request.POST:
                payload['lecturas'][key]['contado_en'] = request.POST['contado_en_'+key]
        if action == 'agregar':
            payload['articulo'] = request.POST.get('articulo','')
        return payload
    if action == 'reconteo':
        return {'linea_ids':[int(i) for i in request.POST.getlist('linea_ids')], 'motivo':request.POST.get('motivo','')}
    if action in ('referencia','iniciar'): return {}
    if action == 'validar_referencia': return {'motivo':request.POST.get('motivo',''), 'confirmado':request.POST.get('confirmado') == '1'}
    return {'motivo':request.POST.get('motivo','')}


def _async(request):
    return request.headers.get('X-Requested-With') == 'XMLHttpRequest' or 'application/json' in request.headers.get('Accept','')


def _error(request, count, error, status=400):
    text = ' '.join(error.messages) if isinstance(error,ValidationError) else str(error)
    if _async(request): return JsonResponse({'ok':False,'toast':{'type':'error','message':text,'persistent':True}},status=status)
    context = _context(request,count)
    if context['editable'] and request.POST.get('action') in ('guardar','enviar','agregar'):
        for row in context['rows']:
            row['posted_cantidad'] = request.POST.get(f"cantidad_{row['linea'].pk}", '')
            row['posted_contado_en'] = request.POST.get(f"contado_en_{row['linea'].pk}", '')
            row['posted_incidencia'] = request.POST.get(f"incidencia_{row['linea'].pk}", '')
        context['posted'] = True
        context['posted_observaciones'] = request.POST.get('observaciones','')
    messages.error(request,text)
    return render(request,'inventario/conteos/detalle.html',context,status=status)


@never_cache
@require_POST
def accion(request, pk):
    if not request.user.is_authenticated:
        login = redirect_to_login(_capture_return_url(request, pk))
        if _async(request):
            return JsonResponse({
                'ok': False,
                'login_url': login.url,
                'toast': {'type':'warning','message':'Tu sesión venció. Vuelve a entrar al mismo folio para retomar el conteo.'},
            }, status=401)
        return login
    count = _count(request,pk)
    action = request.POST.get('action','')
    authorized = puede_capturar(request.user,count) if action in ('iniciar','guardar','enviar','agregar') else puede_revisar(request.user,count)
    if not authorized: return _error(request,count,'No tienes permiso para esta acción.',403)
    try:
        old_version = int(request.POST.get('version',''))
        result = ejecutar_accion(conteo_id=count.pk, actor=request.user, action=action, version=old_version,
            request_id=request.POST.get('request_id',''), payload=_payload(request,action))
    except ConteoConflict as exc: return _error(request,count,exc,409)
    except (ValidationError,ValueError,TypeError) as exc: return _error(request,count,exc)
    if action in ('iniciar','guardar','enviar','agregar'):
        _renew_capture_session(request)
    count.refresh_from_db()
    notice = {'iniciar':'Inicio del conteo registrado. Ya puedes capturar.','guardar':'Avance guardado.','enviar':'Conteo enviado a revisión.','agregar':'Artículo agregado. El avance también quedó guardado.','reconteo':'Reconteo solicitado. Se conserva la captura anterior.',
              'aceptar':'Conteo físico aceptado. No se modificaron existencias.','cancelar':'Conteo cancelado. Se conserva su historial.',
              'referencia':'Referencia Point registrada. Revisa fecha, unidad y cobertura.',
              'validar_referencia':'Declaración de revisión del corte registrada.'}.get(action,'Acción registrada.')
    if _async(request):
        html = render_to_string('inventario/conteos/_detalle.html',_context(request,count,ack=request.POST['request_id'],ack_version=old_version),request=request)
        return JsonResponse({'ok':True,'result':result,'target':'#conteo-detail','html':html,'toast':{'type':'success','message':notice}})
    messages.success(request,notice)
    return redirect(_url(request,'detalle',count.pk)+'#conteo-detail')


def _catalogo(tipo, query, sucursal=None, *, diario=False):
    from .conteos_units import unidad_conteo
    from .conteos_catalog import codigos_habituales
    if sucursal is None:
        return []
    if tipo == 'diario':
        return sorted(_catalogo('producto', query, sucursal, diario=True) +
                      _catalogo('insumo', query, sucursal, diario=True), key=lambda x:x['nombre'].casefold())
    terms = [{'rebanadas':'rebanada','fresas':'fresa'}.get(word.casefold(),word) for word in query.split()]
    habitual = codigos_habituales(sucursal, diario=diario) if not query else None
    if tipo == 'insumo':
        qs = Insumo.objects.filter(activo=True).exclude(codigo_point='').select_related('unidad_base')
        if query:
            for term in terms: qs=qs.filter(Q(nombre__icontains=term)|Q(codigo_point__icontains=term))
        else:
            qs=qs.filter(codigo_point__in=habitual)
            if diario:
                qs=qs.filter(tipo_item=Insumo.TIPO_INTERNO).exclude(nombre__icontains='crema')
        return [{'key':f'i{x.pk}','nombre':x.nombre,'codigo':x.codigo_point,'codigo_unico':f'ERP_INSUMO:{x.pk}','unidad':x.unidad_base.codigo if x.unidad_base_id else '',
                 'selected':not query and bool(x.unidad_base_id)} for x in qs.order_by('nombre')[:200]]
    qs = PointProduct.objects.filter(active=True).exclude(sku='')
    from recetas.models import Receta
    # Branches receive and count the baked input, not the presentations made
    # on sale. Keep this same identity rule in initial scope and live search.
    bread = Receta.objects.filter(lineas__insumo__codigo_point='PMH028').exclude(codigo_point='').values('codigo_point')
    qs=qs.exclude(sku__in=bread)
    if query:
        for term in terms: qs=qs.filter(Q(name__icontains=term)|Q(sku__icontains=term)|Q(category__icontains=term))
    else:
        qs=qs.filter(sku__in=habitual)
        if diario:
            from pos_bridge.models import PointProductCategory
            from pos_bridge.models.product import inventory_consumption_filter
            monthly = Receta.objects.filter(modo_costeo__in=['REVENTA','SERVICIO_ACCESORIO']).exclude(codigo_point='').values('codigo_point')
            classified = PointProductCategory.objects.filter(category__in=['REVENTA','SERVICIO_ACCESORIO']).values('codigo_point')
            qs=qs.exclude(sku__in=monthly).exclude(sku__in=classified).exclude(inventory_consumption_filter())
            qs=qs.exclude(sku__in=['0317','0318','COCA450','0313']).exclude(category__iregex=r'caf[eé]|bebida|coca.?cola|accesori|vela|cake topper')
            # Point also places unclassified candles/cards under supplier or dessert categories.
            qs=qs.exclude(name__iregex=r'(^|\s)(velas?|pirotecnia|tarjetas?)(\s|$)')
            qs=qs.exclude(category__in=['Alegría','Glow','Granmark','Pillines','Plásticos','Viva party'])
            qs=qs.exclude(name__iregex=r'^(servicio|extra|recetario)(\s|$)').exclude(name__iexact='Litro crema')
    return [{'key':f'p{x.pk}','nombre':x.name,'codigo':x.sku,'codigo_unico':f'POINT_PRODUCT:{x.external_id}','unidad':unidad_conteo(x)[0],
             'selected':not query and bool(unidad_conteo(x)[0])} for x in qs.order_by('name','pk')[:200]]


@login_required
@never_cache
@require_GET
def catalogo(request, pk):
    count = _count(request, pk)
    if not puede_capturar(request.user, count) or count.estado not in ('CAPTURA','RECONTEO'):
        return JsonResponse({'ok':False,'error':'El conteo no está disponible para captura.'}, status=403)
    query = request.GET.get('q','').strip()[:120]
    tipo = request.GET.get('tipo','producto')
    if tipo not in ('producto','insumo'):
        return JsonResponse({'ok':False,'error':'Catálogo inválido.'}, status=400)
    if not query:
        return JsonResponse({'ok':True,'resultados':[]})
    existing_products = set(count.lineas.exclude(producto=None).values_list('producto_id',flat=True))
    existing_inputs = set(count.lineas.exclude(insumo=None).values_list('insumo_id',flat=True))
    results = [
        item for item in _catalogo(tipo, query, count.sucursal)
        if int(item['key'][1:]) not in (existing_products if tipo == 'producto' else existing_inputs)
    ][:20]
    return JsonResponse({'ok':True,'resultados':results})


@login_required
@never_cache
def preparar(request):
    es_app = _namespace(request) == 'operacion:conteos_app'
    try:
        assigned = _sucursal_elegida(request) if es_app else None
    except PermissionDenied as exc:
        if _async(request):
            return JsonResponse({'ok':False,'toast':{'type':'error','message':str(exc),'persistent':True}},status=403)
        raise
    if es_app:
        if assigned is None:
            if _async(request):
                return JsonResponse({'ok':False,'toast':{'type':'error','message':'Tu cuenta no tiene una sucursal operativa asignada.','persistent':True}},status=403)
            return render(request, 'inventario/conteos/sin_sucursal.html', {
                'base_template':_base(request), 'puede_coordinar':puede_coordinar(request.user)}, status=403)
        # These values are never accepted from clients, including admin sessions.
        if any(key in request.POST for key in ('sucursal','responsable')):
            if _async(request):
                return JsonResponse({'ok':False,'toast':{'type':'error','message':'La sucursal y el responsable se determinan desde tu sesión.','persistent':True}},status=403)
            raise PermissionDenied('La sucursal y el responsable se determinan desde tu sesión.')
    elif not puede_coordinar(request.user):
        raise PermissionDenied
    if request.method not in ('GET','POST'): return HttpResponse(status=405)
    form_class = PrepararMiConteoForm if es_app else PrepararConteoForm
    form = form_class(request.POST if request.method == 'POST' else None, initial={'fecha':timezone.localdate(),'request_id':uuid4()})
    catalog_branch = assigned
    if not es_app:
        branch_id = request.POST.get('sucursal') if request.method == 'POST' else request.GET.get('sucursal')
        if str(branch_id or '').isdigit():
            catalog_branch = form.fields['sucursal'].queryset.filter(pk=branch_id).first()
            form.initial['sucursal'] = catalog_branch
    tipo = request.GET.get('tipo','diario' if es_app else 'producto')
    if tipo not in ('diario','producto','insumo'):
        return HttpResponse(status=400)
    query = request.GET.get('q','').strip()[:120]
    if request.method == 'POST' and form.is_valid():
        try:
            if 'articulos_json' in request.POST:
                items=json.loads(request.POST['articulos_json'])
            else:
                items = []
                for key in request.POST.getlist('articulos'):
                    if len(key)<2 or key[0] not in 'pi' or not key[1:].isdigit(): raise ValidationError('Artículo inválido.')
                    items.append({'producto_id' if key[0]=='p' else 'insumo_id':int(key[1:])})
            identity = {'sucursal':assigned, 'responsable':request.user, 'desde_app':True} if es_app else {}
            count = preparar_conteo(actor=request.user,items=items,**form.cleaned_data,**identity)
        except (ValidationError,ValueError) as exc:
            form.add_error(None,exc)
        else:
            url = _url(request,'detalle',count.pk)
            if _async(request): return JsonResponse({'ok':True,'redirect':url,'toast':{'type':'success','message':'Conteo preparado y asignado.'}})
            messages.success(request,'Conteo preparado y asignado.')
            return redirect(url)
    catalog = _catalogo(tipo,query,catalog_branch)
    if request.method == 'POST':
        for row in catalog:
            row['selected'] = row['key'] in request.POST.getlist('articulos')
        if _async(request):
            return JsonResponse({'ok':False,'toast':{'type':'error','message':' '.join(str(e) for errors in form.errors.values() for e in errors),'persistent':True}},status=400)
    return render(request,'inventario/conteos/preparar.html',{'base_template':_base(request),'es_app':es_app,'sucursal_asignada':assigned,'sucursales_autorizadas':sucursales_app(request.user) if es_app else [],'catalogo_sucursal':catalog_branch,'form':form,'catalogo':catalog,'tipo':tipo,'q':query,'lista_url':_url(request,'lista')+(f'?sucursal={assigned.pk}' if es_app and assigned else '')})


@login_required
@never_cache
@require_POST
def diagnostico(request, pk):
    count = _count(request, pk)
    if not puede_capturar(request.user, count):
        raise PermissionDenied
    code = request.POST.get('code', '')
    if code not in {'captura_incompleta', 'guardado_no_confirmado', 'error_javascript'}:
        return HttpResponse(status=400)
    # Browser reports are diagnostic claims, not evidence of a completed count.
    key = f'conteos-diagnostico:{request.user.pk}:{count.pk}:{code}'
    if cache.add(key, True, 60):
        logging.getLogger(__name__).warning('conteo_cliente %s', json.dumps({
            'code': code, 'conteo_id': count.pk, 'user_id': request.user.pk,
            'version': count.version, 'estado': count.estado,
            'browser': request.headers.get('User-Agent', '')[:300],
        }, ensure_ascii=True))
    return HttpResponse(status=204)


def _excel_text(value):
    value = '' if value is None else str(value)
    return "'"+value if value.lstrip().startswith(('=','+','-','@')) else value


def _excel_number(value):
    if value is None: return None
    return str(value) if len(value.normalize().as_tuple().digits)>15 else float(value)


@login_required
@never_cache
@require_GET
def exportar(request, pk):
    count = _count(request,pk)
    if not puede_revisar(request.user,count): raise PermissionDenied
    context = _context(request,count)
    wb = Workbook()
    sheet=wb.active
    sheet.title='Conteo físico'
    sheet.append(['Folio','Sucursal','Fecha programada','Estado','Código','Código único','Artículo','Unidad','Ronda','Contado','Incidencia','Referencia Point','Diferencia informativa','Extracción','Conciliación','Inicio ronda actual','Último envío','Observaciones','Fuente de unidad','Ciclo Point','Snapshot Point','Lectura actualizada','Hora física declarada','Estado de captura'])
    readings = [row['lectura'] for row in context['rows']] if context['resumen_reconteo'] else lecturas_efectivas(count)
    for r in readings:
        line=r.linea
        ref=count.referencia.get('lineas',{}).get(str(line.pk),{})
        qty=Decimal(ref['cantidad']) if ref.get('cantidad') is not None else None
        sheet.append([f'CF-{count.pk}',_excel_text(count.sucursal.nombre),count.fecha.isoformat(),count.estado,_excel_text(line.codigo),_excel_text(line.codigo_unico),_excel_text(line.nombre),_excel_text(line.unidad),r.ronda,
                      _excel_number(r.cantidad),_excel_text(r.incidencia),_excel_number(qty),
                      _excel_number(r.cantidad-qty) if r.cantidad is not None and qty is not None else None,ref.get('capturado_en',''),
                      'Declaración de corte por revisor' if count.referencia.get('corte_verificado') else 'Pendiente de conciliación temporal',
                      count.iniciado_en.isoformat() if count.iniciado_en else '',count.enviado_en.isoformat() if count.enviado_en else '',
                      _excel_text(count.observaciones),_excel_text(line.fuente_unidad),ref.get('sync_job_id'),ref.get('snapshot_id'),r.actualizado_en.isoformat(),r.contado_en.isoformat() if r.contado_en else '',
                      'Contado' if r.cantidad is not None else 'Incidencia registrada' if r.incidencia.strip() else 'Pendiente de contar'])
    history=wb.create_sheet('Historial')
    history.append(['Fecha','Acción','Usuario','Detalle'])
    readings=wb.create_sheet('Lecturas históricas')
    readings.append(['Evento','Fecha','Acción','Usuario','Artículo','Código','Código único','Ronda','Cantidad','Incidencia','Hora física declarada'])
    references=wb.create_sheet('Referencias históricas')
    references.append(['Evento','Fecha','Artículo','Código','Código único','Cantidad','Unidad','Ciclo Point','Snapshot Point','Extracción','Estado','Corte declarado','Error'])
    lines={str(line.pk):line for line in count.lineas.select_related('producto')}
    import json
    for e in count.eventos.select_related('actor'):
        safe_payload={k:v for k,v in e.payload.items() if k not in {'archivo','snapshot','lecturas','referencia','articulos'}}
        reference=e.payload.get('referencia',{})
        if reference:
            safe_payload['referencia']={k:v for k,v in reference.items() if k!='lineas'}
        historical=e.payload.get('snapshot') or [{'linea_id':key,'ronda':e.payload.get('resultado',{}).get('ronda'),**value} for key,value in e.payload.get('lecturas',{}).items()]
        for item in historical:
            line=lines.get(str(item['linea_id']))
            readings.append([e.pk,e.creado_en.isoformat(),e.action,_excel_text(e.actor.username if e.actor_id else 'Sistema'),_excel_text(line.nombre if line else ''),_excel_text(line.codigo if line else ''),_excel_text(line.codigo_unico if line else ''),item.get('ronda'),_excel_text(item.get('cantidad')),_excel_text(item.get('incidencia')),_excel_text(item.get('contado_en',''))])
        for key,item in reference.get('lineas',{}).items():
            line=lines.get(str(key))
            references.append([e.pk,e.creado_en.isoformat(),_excel_text(line.nombre if line else ''),_excel_text(line.codigo if line else ''),_excel_text(line.codigo_unico if line else ''),_excel_text(item.get('cantidad')),_excel_text(item.get('unidad')),item.get('sync_job_id'),item.get('snapshot_id'),item.get('capturado_en'),reference.get('estado'),bool(reference.get('corte_verificado')),_excel_text(item.get('error'))])
        history.append([e.creado_en.isoformat(),e.action,_excel_text(e.actor.username if e.actor_id else 'Sistema'),_excel_text(json.dumps(safe_payload,ensure_ascii=False))])
    nightly=wb.create_sheet('Conciliación nocturna')
    nightly.append(['Código','Código único','Artículo','Hora física declarada','Cierre','Estado','Físico al cierre','Point al cierre','Diferencia','Motivo pendiente','Movimientos físicos','Movimientos Point','Posteriores al cierre','Snapshot','Ciclo Point','Historial','SHA historial'])
    for row in context['rows']:
        r, line, result = row['lectura'],row['linea'],row['conciliacion']
        number = lambda key: _excel_number(Decimal(result[key])) if result.get(key) is not None else None
        nightly.append([_excel_text(line.codigo),_excel_text(line.codigo_unico),_excel_text(line.nombre),r.contado_en.isoformat() if r.contado_en else '',context['conciliacion'].get('cierre_en',''),
            result.get('estado','PENDIENTE'),number('fisico_al_cierre'),number('point_al_cierre'),number('diferencia'),_excel_text(result.get('motivo','Conciliación nocturna aún no ejecutada.')),
            json.dumps(result.get('movimientos_fisico',[])),json.dumps(result.get('movimientos_point',[])),json.dumps(result.get('posteriores_cierre',[])),
            result.get('snapshot_id'),result.get('sync_job_id'),result.get('historial_id'),result.get('historial_sha256','')])
    for ws in wb:
        ws.freeze_panes='A2'
        ws.auto_filter.ref=ws.dimensions
        for cell in ws[1]:
            font = copy(cell.font)
            font.bold = True
            cell.font = font
        for column in ws.columns:
            ws.column_dimensions[column[0].column_letter].width=min(48,max(14,len(str(column[0].value))+2))
    output=BytesIO(); wb.save(output)
    response=HttpResponse(output.getvalue(),content_type='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')
    response['Content-Disposition']=f'attachment; filename="conteo-CF-{count.pk}.xlsx"'
    return response


@login_required
@never_cache
@require_POST
def evidencia(request, pk):
    from .conteos_evidence import adjuntar_evidencia
    count = _count(request,pk)
    if not (puede_revisar(request.user,count) or puede_capturar(request.user,count)):
        return _error(request,count,'No tienes permiso para adjuntar evidencia.',403)
    try:
        result=adjuntar_evidencia(conteo_id=count.pk,actor=request.user,version=int(request.POST.get('version','')),request_id=request.POST.get('request_id',''),uploaded=request.FILES.get('archivo'))
    except ConteoConflict as exc: return _error(request,count,exc,409)
    except (ValidationError,ValueError,TypeError) as exc: return _error(request,count,exc)
    if _async(request):
        count.refresh_from_db()
        html = render_to_string('inventario/conteos/_detalle.html',_context(request,count),request=request)
        return JsonResponse({'ok':True,'result':result,'target':'#conteo-detail','html':html,'toast':{'type':'success','message':'Evidencia recibida.'}})
    return redirect(_url(request,'detalle',count.pk)+'#evidencias')


@login_required
@never_cache
@require_GET
def descarga(request, pk, event_id):
    from .conteos_evidence import descargar_evidencia
    return descargar_evidencia(_count(request,pk),event_id,request.user)
