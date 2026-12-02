from django.contrib.auth.decorators import login_required
from django.core.exceptions import PermissionDenied
from django.core.paginator import Paginator
from django.db.models import Prefetch
from django.http import HttpResponse
from django.shortcuts import get_object_or_404, render
from django.utils.http import content_disposition_header
from django.views.decorators.cache import never_cache
from django.views.decorators.http import require_GET

from sat_client.models import DocumentoFiscal, OperacionFiscal
from sat_client.services.historial import puede_ver_historial


def _acceso(request):
    if not puede_ver_historial(request.user):
        raise PermissionDenied('Sólo Dirección puede consultar el historial fiscal.')


@login_required
@never_cache
@require_GET
def historial_fiscal(request):
    _acceso(request)
    operaciones = OperacionFiscal.objects.all()
    rfc = request.GET.get('rfc', '').strip().upper()
    ejercicio = request.GET.get('ejercicio', '').strip()
    if rfc:
        operaciones = operaciones.filter(rfc=rfc)
    if ejercicio:
        if not ejercicio.isdigit() or not 2000 <= int(ejercicio) <= 2100:
            return HttpResponse('Ejercicio inválido.', status=400)
        operaciones = operaciones.filter(ejercicio=int(ejercicio))
    operaciones = operaciones.prefetch_related(Prefetch('documentos', queryset=DocumentoFiscal.objects.defer('contenido')))
    page = Paginator(operaciones, 25).get_page(request.GET.get('pagina'))
    for operacion in page.object_list:
        operacion.pagos_acreditados = [doc for doc in operacion.documentos.all() if doc.clase == 'comprobante']
    response = render(request, 'sat_client/historial_fiscal.html', {
        'operaciones': page.object_list, 'pagina': page, 'rfc': rfc, 'ejercicio': ejercicio,
        'rfcs': OperacionFiscal.objects.order_by('rfc').values_list('rfc', flat=True).distinct(),
        'documentos_total': DocumentoFiscal.objects.filter(operacion__in=operaciones).count(),
        'pagos_total': DocumentoFiscal.objects.filter(operacion__in=operaciones, clase='comprobante').count(),
    })
    response['Cache-Control'] = 'private, no-store'
    return response


@login_required
@never_cache
@require_GET
def documento_fiscal(request, documento_id):
    _acceso(request)
    documento = get_object_or_404(DocumentoFiscal, pk=documento_id)
    es_txt = documento.referencia_pago and documento.referencia_pago.startswith('BANBAJIO:')
    content_type = 'text/plain; charset=utf-8' if es_txt else 'application/pdf'
    response = HttpResponse(bytes(documento.contenido), content_type=content_type)
    response['Content-Disposition'] = content_disposition_header(True, documento.nombre_original)
    response['Cache-Control'] = 'private, no-store'
    response['X-Content-Type-Options'] = 'nosniff'
    response['Content-Security-Policy'] = "sandbox; default-src 'none'"
    return response
