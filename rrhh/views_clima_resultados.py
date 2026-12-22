"""Reporte imprimible de resultados publicados de clima laboral."""

from io import BytesIO
from pathlib import Path
from xml.sax.saxutils import escape

from django.contrib.auth.decorators import login_required
from django.core.exceptions import PermissionDenied
from django.http import Http404, HttpResponse
from django.shortcuts import get_object_or_404
from django.utils import timezone
from django.views.decorators.cache import never_cache
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import A4, landscape
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.platypus import CondPageBreak, Flowable, Image, KeepTogether, PageBreak, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

from core.access import can_manage_rrhh

from .models import CampanaClima
from .services_clima_avisos import _pausa_vigente
from .services_clima_resultados import (
    acceso_reporte_direccion, comparacion_2025, datos_resultados, graficos_por_area, publicada,
)


VINO = colors.HexColor("#801a4b")
GRIS = colors.HexColor("#e9e1e4")


class Barra(Flowable):
    def __init__(self, porcentaje, width=115):
        super().__init__()
        self.porcentaje = porcentaje
        self.width = width
        self.height = 10

    def draw(self):
        self.canv.setFillColor(GRIS)
        self.canv.roundRect(0, 1, self.width, 8, 4, stroke=0, fill=1)
        if self.porcentaje:
            self.canv.setFillColor(VINO)
            self.canv.roundRect(0, 1, self.width * self.porcentaje / 100, 8, 4, stroke=0, fill=1)


def _pie(canvas, document):
    canvas.saveState()
    ancho, alto = landscape(A4)
    canvas.setFillColor(colors.HexColor("#fff9f1"))
    canvas.rect(0, 0, ancho, alto, fill=1, stroke=0)
    canvas.setFillColor(VINO)
    canvas.rect(0, alto - 12, ancho, 12, fill=1, stroke=0)
    canvas.setFillColor(colors.HexColor("#d5a052"))
    canvas.rect(0, 0, ancho, 7, fill=1, stroke=0)
    canvas.setFont("Helvetica", 8)
    canvas.setFillColor(colors.HexColor("#66545a"))
    canvas.drawString(48, 26, "Pollyana's Dolce · Clima laboral · Resultados agregados")
    canvas.drawRightString(ancho - 48, 26, f"Página {document.page}")
    canvas.restoreState()


def _pdf(campana, datos, comparacion, graficos):
    memoria = BytesIO()
    documento = SimpleDocTemplate(memoria, pagesize=landscape(A4), leftMargin=48, rightMargin=48,
                                  topMargin=38, bottomMargin=44, title=f"Resultados · {campana.titulo}")
    estilos = getSampleStyleSheet()
    titulo = ParagraphStyle("TituloClima", parent=estilos["Title"], textColor=VINO, fontSize=27, leading=32,
                            alignment=0, spaceAfter=12)
    seccion = ParagraphStyle("SeccionClima", parent=estilos["Heading1"], textColor=VINO, fontSize=17,
                             leading=21, spaceBefore=14, spaceAfter=10)
    pregunta = ParagraphStyle("PreguntaClima", parent=estilos["Heading2"], textColor=colors.HexColor("#704b2c"),
                              fontSize=11, leading=15, spaceBefore=10, spaceAfter=6)
    normal = ParagraphStyle("NormalClima", parent=estilos["BodyText"], fontSize=10, leading=15)
    etiqueta = ParagraphStyle("EtiquetaClima", parent=normal, fontSize=9, leading=12)
    numero = ParagraphStyle("NumeroClima", parent=normal, alignment=TA_CENTER)
    logo = Path(__file__).parent.parent / "static" / "operacion" / "pollyanas-logo-transparent.png"
    contenido = [Spacer(1, 30), Image(str(logo), width=245, height=85), Spacer(1, 28),
                 Paragraph("Clima laboral", titulo),
                 Paragraph("Resultados · " + escape(campana.titulo), seccion),
                 Paragraph("Informe de Dirección · corte " + timezone.localtime().strftime("%d/%m/%Y %H:%M")
                           if datos["equipo_direccion"] else
                           "Informe interno · corte " + timezone.localtime().strftime("%d/%m/%Y %H:%M"), normal),
                 Spacer(1, 36),
                 Paragraph(f"{datos['validas']} de {datos['total']} formularios completos recibidos · "
                           f"{round(100 * datos['validas'] / datos['total']) if datos['total'] else 0} % de participación", seccion),
                 Paragraph("Cada formulario incluido está vinculado a una liga individual, abierta desde WhatsApp o QR. Sólo se incluyen formularios completos, únicos y no disputados.", normal),
                 PageBreak(),
                 Paragraph("Panorama de la campaña", titulo),
                 Paragraph(f"2025: {comparacion['respuestas_2025']} de {comparacion['participantes_2025']} personas "
                           f"({100 * comparacion['respuestas_2025'] / comparacion['participantes_2025']:.1f} %). "
                           f"{campana.fecha_cierre.year}: {datos['validas']} de {datos['total']} "
                           f"({round(100 * datos['validas'] / datos['total']) if datos['total'] else 0} %).", normal),
                 Spacer(1, 10),
                 Paragraph(f"Base estadística {campana.fecha_cierre.year}: {datos['validas']} respuestas completas de ligas individuales; "
                           f"{datos['confirmadas']} tienen comprobación adicional por WhatsApp y "
                           f"{datos['anteriores']} no la tienen, pero también cuentan. "
                           f"{datos['excluidas']} registros disputados excluidos.", normal),
                 Spacer(1, 10),
                 Paragraph("La fuente de 2025 contiene interpretaciones por tema, sin conteos comparables "
                           f"por pregunta. Por ello, se presenta junto al porcentaje de acuerdo de {campana.fecha_cierre.year} "
                           "sin calcular una variación entre años.", normal)]
    contenido.extend([Spacer(1, 8), Paragraph("La composición de las campañas también cambió: "
                      "el informe de 2025 incluía Logística y la campaña actual no tiene ese grupo "
                      f"publicable. Los porcentajes de {campana.fecha_cierre.year} describen su propio padrón.", normal)])
    if datos["equipo_direccion"]:
        contenido.extend([Spacer(1, 12), Paragraph(
            f"Equipo líder: {datos['equipo_direccion']} formularios separados de las áreas. "
            "Dirección puede consultar sus conteos por pregunta y, tras revisión, sus comentarios sin nombres.", normal)])
    contenido.append(PageBreak())
    for grafico, anterior in zip(graficos, comparacion["temas"]):
        contenido.extend([Paragraph(escape(grafico["titulo"]), titulo),
                         Paragraph(f"{campana.fecha_cierre.year} · Porcentaje de acuerdo por área", pregunta),
                         Paragraph("Base: respuestas «De acuerdo» o «Totalmente de acuerdo» "
                                   "sobre todas las preguntas del tema.", normal), Spacer(1, 12)])
        filas = []
        for fila in grafico["filas"]:
            if fila["porcentaje"] is not None:
                filas.append([Paragraph(f"{escape(fila['nombre'])} ({fila['total']})", etiqueta),
                              Barra(fila["porcentaje"], width=365),
                              Paragraph(f"{fila['porcentaje']} %", numero)])
        if filas:
            tabla = Table(filas, colWidths=[195, 385, 65], hAlign="LEFT")
            tabla.setStyle(TableStyle([("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
                                       ("ROWBACKGROUNDS", (0, 0), (-1, -1), [colors.white, colors.HexColor("#f9f0e8")]),
                                       ("TOPPADDING", (0, 0), (-1, -1), 11),
                                       ("BOTTOMPADDING", (0, 0), (-1, -1), 11)]))
            contenido.append(tabla)
        contenido.extend([Spacer(1, 18), Paragraph("Lectura del informe 2025", pregunta),
                         Paragraph(escape(anterior["anterior"]), normal),
                         Spacer(1, 8), Paragraph(f"{campana.fecha_cierre.year} · Toda la campaña: {anterior['actual']} % de acuerdo.", normal),
                         PageBreak()])
    contenido.extend([Paragraph("Detalle de preguntas por grupo", titulo),
                     Paragraph("Se muestran conteos agregados por pregunta, sin vincular respuestas "
                               "a personas.", normal)])
    for grupo in datos["grupos"]:
        if not grupo["detalle_preguntas"]:
            continue
        contenido.append(Paragraph(escape(grupo["nombre"]) + f" · {grupo['total']} respuestas", seccion))
        for bloque in grupo["secciones"]:
            contenido.append(CondPageBreak(115))
            contenido.append(Paragraph(escape(bloque["titulo"]), pregunta))
            for item in bloque["preguntas"]:
                filas = [[Paragraph(escape(opcion["texto"]), etiqueta),
                          Paragraph(str(opcion["total"]), numero),
                          Paragraph(f"{opcion['porcentaje']} %", numero),
                          Barra(opcion["porcentaje"], width=215)] for opcion in item["opciones"]]
                tabla = Table(filas, colWidths=[330, 45, 55, 235], hAlign="LEFT")
                tabla.setStyle(TableStyle([("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
                                           ("TOPPADDING", (0, 0), (-1, -1), 4),
                                           ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
                                           ("LINEBELOW", (0, -1), (-1, -1), .4, GRIS)]))
                contenido.append(KeepTogether([Paragraph(escape(item["texto"]), etiqueta), tabla]))
    if datos["abiertas"]:
        contenido.append(PageBreak())
        contenido.append(Paragraph("Preguntas abiertas por grupo", titulo))
        contenido.append(Paragraph("Textos sin atribución individual, publicados después de una revisión "
                                  "de privacidad por grupo. Se excluyen registros disputados; "
                                  "correos y teléfonos se ocultan.", normal))
        for area in datos["abiertas"]:
            contenido.append(CondPageBreak(125))
            contenido.append(Paragraph(f"{escape(area['nombre'])} · {area['total']} formularios", seccion))
            for abierta in area["preguntas"]:
                contenido.append(CondPageBreak(100))
                contenido.append(Paragraph(escape(abierta["texto"]), pregunta))
                filas = [[Paragraph(escape(texto).replace("\n", "<br/>"), etiqueta)]
                         for texto in abierta["respuestas"]]
                if filas:
                    tabla = Table(filas, colWidths=[680], hAlign="LEFT", repeatRows=0)
                    tabla.setStyle(TableStyle([("ROWBACKGROUNDS", (0, 0), (-1, -1),
                                                [colors.white, colors.HexColor("#f9f0e8")]),
                                               ("LEFTPADDING", (0, 0), (-1, -1), 10),
                                               ("RIGHTPADDING", (0, 0), (-1, -1), 10),
                                               ("TOPPADDING", (0, 0), (-1, -1), 3),
                                               ("BOTTOMPADDING", (0, 0), (-1, -1), 3)]))
                    contenido.append(tabla)
    contenido.extend([Spacer(1, 12), Paragraph("Fuente histórica: " + escape(comparacion["fuente"]), etiqueta)])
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
    direccion = acceso_reporte_direccion(request.user, campana)
    datos = datos_resultados(campana, separar_equipo_direccion=direccion, incluir_abiertas=direccion)
    if not datos["grupos"] or datos["disputas_pendientes"]:
        raise Http404
    response = HttpResponse(_pdf(campana, datos, comparacion_2025(datos), graficos_por_area(datos)),
                            content_type="application/pdf")
    response["Content-Disposition"] = 'inline; filename="clima-resultados.pdf"'
    response["X-Content-Type-Options"] = "nosniff"
    return response
