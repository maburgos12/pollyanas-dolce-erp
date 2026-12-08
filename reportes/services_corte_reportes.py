"""Proyección de un cierre conservado; nunca consulta los importes actuales."""
from decimal import Decimal
from urllib.parse import urlencode
import re

from django.core.exceptions import ValidationError
from django.shortcuts import get_object_or_404
from django.urls import reverse

from rentabilidad.models import RevisionCierreRentabilidad
from rentabilidad.services_cierre_nativo import validar_revision


def leer_corte_reportes(*, revision_id, digest_esperado, area_codes=None):
    if (not isinstance(revision_id, str) or not re.fullmatch(r"[1-9][0-9]{0,17}", revision_id)
            or not isinstance(digest_esperado, str) or not re.fullmatch(r"[0-9a-f]{64}", digest_esperado)):
        raise ValidationError("Selecciona el identificador y la huella completa del mismo cierre.")
    revision = get_object_or_404(RevisionCierreRentabilidad.objects.select_related("referencia_presupuesto"), pk=int(revision_id))
    if revision.digest != digest_esperado:
        raise ValidationError("La huella indicada no corresponde a esta revisión.")
    validar_revision(revision)
    for document in (revision.contenido, revision.manifiesto):
        if document.get("periodo") != revision.periodo.isoformat() or document.get("version") != revision.version_presupuesto:
            raise ValidationError("El periodo y la versión del documento no corresponden al cierre.")
    content = revision.contenido
    limited = area_codes is not None
    rows = [dict(row) for row in content["lineas"] if not limited or row["area"] in area_codes]
    excluded = [dict(row) for row in content["excluidas"] if not limited or row["area"] in area_codes]
    funds = []
    for fund in content["fondos"]:
        selected = [row for row in rows if row["clave"] == fund["clave"]]
        if limited and not selected:
            continue
        if limited:
            known = [Decimal(row["real_documentado"]) for row in selected if row["real_documentado"] is not None]
            budget = sum((Decimal(row["presupuesto"]) for row in selected), Decimal("0"))
            actual = sum(known, Decimal("0")) if known else None
            pending = len(selected) - len(known) + sum(row.get('pendientes_fuentes',0)
                for row in selected if row['real_documentado'] is not None)
        else:
            budget = None if fund["origen"] is None else Decimal(fund["origen"])
            actual = None if fund["real_documentado"] is None else Decimal(fund["real_documentado"])
            pending = fund["reales_pendientes"]
        funds.append({"nombre": fund["nombre"], "presupuesto": budget, "real_documentado": actual,
                      "pendientes": pending, "lineas": len(selected)})
    query = urlencode({"revision": revision.pk, "digest": revision.digest})
    return {"corte_revision_id": revision.pk, "corte_digest": revision.digest,
            "corte_periodo": revision.periodo, "corte_version": revision.version_presupuesto,
            "corte_creado_en": revision.creado_en, "corte_limitado": limited,
            "corte_fondos": funds, "corte_lineas": rows, "corte_excluidas": excluded,
            "corte_pendientes": [] if limited else content["pendientes"],
            "corte_completo": content["completo"] if not limited else None,
            "corte_resultados": None if limited else {
                key: None if content.get(key) is None else Decimal(content[key])
                for key in ("resultado_operativo_presupuesto", "resultado_operativo_real",
                            "resultado_despues_isr_real", "flujo_despues_deuda_real")},
            "corte_er_url": reverse("reportes:estado_resultados") + "?" + query,
            "corte_pvr_url": reverse("reportes:presupuesto_vs_real") + "?" + query,
            "corte_cierre_url": reverse("rentabilidad_cierre_nativo") + "?" + urlencode({"revision": revision.pk})}
