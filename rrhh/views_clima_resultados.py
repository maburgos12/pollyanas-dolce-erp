"""Reporte imprimible de resultados publicados de clima laboral."""

from io import BytesIO
from xml.sax.saxutils import escape

from django.contrib.auth.decorators import login_required
from django.core.exceptions import PermissionDenied
from django.http import Http404, HttpResponse
from django.shortcuts import get_object_or_404
from django.utils import timezone
from django.views.decorators.cache import never_cache
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.platypus import Flowable, KeepTogether, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

from core.access import can_manage_rrhh

from .models import CampanaClima
from .services_clima_avisos import _pausa_vigente
from .services_clima_resultados import datos_resultados, publicada


VINO = colors.HexColor("#801a4b")
GRIS = colors.HexColor("#e9e1e4")


class Barra(Flowable):
    def __init__(self, porcentaje):
        super().__init__()
        self.porcentaje = porcentaje
        self.width = 115
        self.height = 10

    def draw(self):
        self.canv.setFillColor(GRIS)
        self.canv.roundRect(0, 1, self.width, 8, 4, stroke=0, fill=1)
        if self.porcentaje:
            self.canv.setFillColor(VINO)
            self.canv.roundRect(0, 1, self.width * self.porcentaje / 100, 8, 4, stroke=0, fill=1)


def _pie(canvas, document):
    canvas.saveState()
    canvas.setFont("Helvetica", 8)
    canvas.setFillColor(colors.HexColor("#66545a"))
    canvas.drawString(42, 30, "Pollyana's Dolce · Clima laboral · Resultados agregados")
    canvas.drawRightString(A4[0] - 42, 30, f"Página {document.page}")
    canvas.restoreState()


def _pdf(campana, datos):
    memoria = BytesIO()
    documento = SimpleDocTemplate(memoria, pagesize=A4, leftMargin=42, rightMargin=42,
                                  topMargin=48, bottomMargin=48, title=f"Resultados · {campana.titulo}")
    estilos = getSampleStyleSheet()
    titulo = ParagraphStyle("TituloClima", parent=estilos["Title"], textColor=VINO, fontSize=20, leading=24,
                            spaceAfter=14)
    seccion = ParagraphStyle("SeccionClima", parent=estilos["Heading1"], textColor=VINO, fontSize=13,
                             leading=17, spaceBefore=18, spaceAfter=8)
    pregunta = ParagraphStyle("PreguntaClima", parent=estilos["Heading2"], fontSize=10, leading=14,
                              spaceBefore=10, spaceAfter=5)
    normal = ParagraphStyle("NormalClima", parent=estilos["BodyText"], fontSize=9, leading=13)
    etiqueta = ParagraphStyle("EtiquetaClima", parent=normal, fontSize=8, leading=10)
    numero = ParagraphStyle("NumeroClima", parent=normal, alignment=TA_CENTER)
    contenido = [Paragraph("Resultados de clima laboral", titulo),
                 Paragraph(escape(campana.titulo), seccion),
                 Paragraph(f"Corte: {timezone.localtime():%d/%m/%Y %H:%M} · "
                           f"{datos['recibidas']} de {datos['total']} formularios completos recibidos "
                           f"({round(100 * datos['recibidas'] / datos['total']) if datos['total'] else 0} %).", normal),
                 Spacer(1, 8),
                 Paragraph(f"Base estadística: {datos['validas']} formularios completos, únicos y no disputados. "
                           f"{datos['confirmadas']} también tienen confirmación de autoría por WhatsApp; "
                           f"{datos['anteriores']} se registraron antes de ese control.", normal),
                 Spacer(1, 7),
                 Paragraph(f"Registros disputados excluidos: {datos['excluidas']}.", normal),
                 Spacer(1, 7),
                 Paragraph("Las respuestas abiertas se reservan para revisión de privacidad. "
                           "No se imprimen respuestas individuales ni grupos pequeños.", normal)]
    for grupo in datos["grupos"]:
        contenido.append(Paragraph(f"{escape(grupo['nombre'])} · {grupo['total']} respuestas", seccion))
        contenido.append(Paragraph("Acuerdo por tema: porcentaje de respuestas «De acuerdo» o "
                                  "«Totalmente de acuerdo» sobre todas las preguntas del tema.", normal))
        resumen = Table([[Paragraph(escape(bloque["titulo"]), etiqueta),
                         Paragraph(f"{bloque['favorables']} %", numero)] for bloque in grupo["secciones"]],
                        colWidths=[405, 64], hAlign="LEFT")
        resumen.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, -1), colors.HexColor("#f8f4f5")),
                                     ("BOTTOMPADDING", (0, 0), (-1, -1), 5),
                                     ("TOPPADDING", (0, 0), (-1, -1), 5)]))
        contenido.extend([Spacer(1, 6), resumen, Spacer(1, 8)])
        for bloque in grupo["secciones"]:
            contenido.append(Paragraph(escape(bloque["titulo"]), seccion))
            for item in bloque["preguntas"]:
                filas = []
                for opcion in item["opciones"]:
                    filas.append([Paragraph(escape(opcion["texto"]), etiqueta),
                                  Paragraph(str(opcion["total"]), numero),
                                  Paragraph(f"{opcion['porcentaje']} %", numero),
                                  Barra(opcion["porcentaje"])])
                tabla = Table(filas, colWidths=[270, 32, 45, 122], hAlign="LEFT")
                tabla.setStyle(TableStyle([("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
                                           ("BOTTOMPADDING", (0, 0), (-1, -1), 5),
                                           ("TOPPADDING", (0, 0), (-1, -1), 5),
                                           ("LINEBELOW", (0, -1), (-1, -1), .4, GRIS)]))
                contenido.append(KeepTogether([Paragraph(escape(item["texto"]), pregunta), tabla]))
    documento.build(contenido, onFirstPage=_pie, onLaterPages=_pie)
    return memoria.getvalue()


@never_cache
@login_required
def reporte_clima_pdf(request, pk):
    if not can_manage_rrhh(request.user):
        raise PermissionDenied
    campana = get_object_or_404(CampanaClima, pk=pk)
    if (not publicada(campana) or _pausa_vigente(campana)
            or campana.recepcion_habilitada and campana.fecha_cierre >= timezone.localdate()):
        raise Http404
    datos = datos_resultados(campana)
    if not datos["grupos"] or datos["disputas_pendientes"]:
        raise Http404
    response = HttpResponse(_pdf(campana, datos), content_type="application/pdf")
    response["Content-Disposition"] = 'inline; filename="clima-resultados.pdf"'
    response["X-Content-Type-Options"] = "nosniff"
    return response
