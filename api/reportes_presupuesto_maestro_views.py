from __future__ import annotations

from django.shortcuts import get_object_or_404
from rest_framework import status
from rest_framework.permissions import IsAuthenticated
from rest_framework.response import Response
from rest_framework.views import APIView

from core.access import can_manage_module, can_view_reportes
from reportes.models import AreaPresupuesto, LineaPresupuestoMensual, RubroPresupuesto
from reportes.services_presupuesto_maestro import (
    PresupuestoMaestroService,
    ensure_master_budget_areas,
    PresupuestoEditConflict,
    normalize_area_code,
    normalize_version,
)


def _money_payload(value):
    return None if value is None else str(value)


def _area_payload(area: AreaPresupuesto) -> dict[str, object]:
    return {
        "id": area.id,
        "codigo": area.codigo,
        "nombre": area.nombre,
        "orden": area.orden,
        "activa": area.activa,
    }


def _require_reportes(user):
    return can_view_reportes(user)


class PresupuestoAreasView(APIView):
    permission_classes = [IsAuthenticated]

    def get(self, request):
        if not _require_reportes(request.user):
            return Response({"detail": "No tienes permisos para consultar presupuesto."}, status=status.HTTP_403_FORBIDDEN)
        ensure_master_budget_areas()
        areas = AreaPresupuesto.objects.filter(activa=True).order_by("orden", "nombre")
        return Response({"areas": [_area_payload(area) for area in areas]})


class PresupuestoRubrosView(APIView):
    permission_classes = [IsAuthenticated]

    def get(self, request):
        if not _require_reportes(request.user):
            return Response({"detail": "No tienes permisos para consultar presupuesto."}, status=status.HTTP_403_FORBIDDEN)
        ensure_master_budget_areas()
        area_code = normalize_area_code(request.GET.get("area") or "")
        rubros = RubroPresupuesto.objects.select_related("area", "sucursal").filter(activo=True)
        if area_code:
            rubros = rubros.filter(area__codigo=area_code)
        payload = []
        for rubro in rubros.order_by("area__orden", "concepto", "sucursal__codigo"):
            payload.append(
                {
                    "id": rubro.id,
                    "area": _area_payload(rubro.area),
                    "concepto": rubro.concepto,
                    "codigo_cuenta": rubro.codigo_cuenta,
                    "tipo": rubro.tipo,
                    "sucursal": {
                        "id": rubro.sucursal_id,
                        "codigo": rubro.sucursal.codigo if rubro.sucursal_id else "",
                        "nombre": rubro.sucursal.nombre if rubro.sucursal_id else "",
                    },
                    "activo": rubro.activo,
                }
            )
        return Response({"rubros": payload})


class PresupuestoConsolidadoView(APIView):
    permission_classes = [IsAuthenticated]

    def get(self, request):
        if not _require_reportes(request.user):
            return Response({"detail": "No tienes permisos para consultar presupuesto."}, status=status.HTTP_403_FORBIDDEN)
        periodo = request.GET.get("periodo") or ""
        version = normalize_version(request.GET.get("version"))
        area = request.GET.get("area") or None
        try:
            data = PresupuestoMaestroService().build_consolidado(periodo=periodo, version=version, area=area)
            kpis = PresupuestoMaestroService().executive_kpis(
                year=data["periodo"].year,
                month=data["periodo"].month,
                version=version,
                area=area,
            )
        except Exception:
            return Response({"detail": "Periodo inválido. Usa formato YYYY-MM."}, status=status.HTTP_400_BAD_REQUEST)
        return Response(
            {
                "periodo": data["periodo"].isoformat(),
                "version": data["version"],
                "actual_source": data["actual_source"],
                "parcial": data['parcial'],
                "totales": {key: _money_payload(value) for key, value in data["totales"].items()},
                "kpis": {
                    "presupuesto_anual": _money_payload(kpis["annual_budget"]),
                    "presupuesto_mes": _money_payload(kpis["monthly_budget"]),
                    "real_mes": _money_payload(kpis["real_month"]),
                    "varianza_mes": _money_payload(kpis["variance"]),
                    "varianza_pct": _money_payload(kpis["variance_pct"]),
                    "real_source": kpis["real_source"],
                    "real_note": kpis["real_note"],
                    "budget_scope": kpis["budget_scope"],
                },
                "areas": [
                    {
                        "id": area_payload["id"],
                        "codigo": area_payload["codigo"],
                        "nombre": area_payload["nombre"],
                        "total_presupuesto": _money_payload(area_payload["total_presupuesto"]),
                        "total_real": _money_payload(area_payload["total_real"]),
                        "parcial": area_payload['parcial'],
                        "saldo_real": _money_payload(area_payload['saldo_real']),
                        "saldo_presupuesto": _money_payload(area_payload['total_presupuesto_signed']),
                        "total_varianza": _money_payload(area_payload["total_varianza"]),
                        "varianza_pct": _money_payload(area_payload["varianza_pct"]),
                        "rubros": [
                            {
                                **row,
                                "presupuesto": _money_payload(row["presupuesto"]),
                                "real": _money_payload(row["real"]),
                                "varianza": _money_payload(row["varianza"]),
                                "varianza_pct": _money_payload(row["varianza_pct"]),
                            }
                            for row in area_payload["rubros"]
                        ],
                    }
                    for area_payload in data["areas"]
                ],
            }
        )


class PresupuestoRubroLineasView(APIView):
    permission_classes = [IsAuthenticated]

    def post(self, request, rubro_id: int):
        if not can_manage_module(request.user, "reportes"):
            return Response({"detail": "No tienes permisos para editar presupuesto."}, status=status.HTTP_403_FORBIDDEN)
        rubro = get_object_or_404(RubroPresupuesto, pk=rubro_id)
        version = normalize_version(request.data.get("version"))
        try:
            result = PresupuestoMaestroService().update_year_amounts(
                rubro_id=rubro.pk, year=request.data.get("year", 2026), version=version,
                amounts=request.data, user=request.user, motivo=request.data.get("motivo", ""),
                expected_updated_at=request.data.get("expected_updated_at"),
            )
        except PresupuestoEditConflict as exc:
            return Response({"detail": str(exc)}, status=status.HTTP_409_CONFLICT)
        except ValueError as exc:
            return Response({"detail": str(exc)}, status=status.HTTP_400_BAD_REQUEST)
        return Response({"rubro_id": rubro.id, **result}, status=status.HTTP_200_OK)


class PresupuestoLineaView(APIView):
    permission_classes = [IsAuthenticated]

    def put(self, request, line_id: int):
        if not can_manage_module(request.user, "reportes"):
            return Response({"detail": "No tienes permisos para editar presupuesto."}, status=status.HTTP_403_FORBIDDEN)
        expected = {"expected_updated_at": request.data["expected_updated_at"]} if "expected_updated_at" in request.data else {}
        try:
            line = PresupuestoMaestroService().update_line_amount(
                line_id=line_id, amount=request.data.get("monto_presupuesto"), user=request.user,
                motivo=request.data.get("motivo", ""), **expected,
            )
        except LineaPresupuestoMensual.DoesNotExist:
            return Response({"detail": "Línea no encontrada."}, status=status.HTTP_404_NOT_FOUND)
        except PresupuestoEditConflict as exc:
            return Response({"detail": str(exc)}, status=status.HTTP_409_CONFLICT)
        except ValueError as exc:
            return Response({"detail": str(exc)}, status=status.HTTP_400_BAD_REQUEST)
        return Response(
            {
                "id": line.id,
                "rubro_id": line.rubro_id,
                "periodo": line.periodo.isoformat(),
                "version": line.version,
                "monto_presupuesto": str(line.monto_presupuesto),
                "actualizado_en": line.actualizado_en.isoformat(),
            }
        )


class PresupuestoLineaSupuestosView(APIView):
    permission_classes = [IsAuthenticated]

    def get(self, request, linea_id: int):
        from reportes.services_presupuesto_calculos import autorizar_linea, supuestos_payload
        line = get_object_or_404(LineaPresupuestoMensual.objects.select_related("rubro__area"), pk=linea_id)
        autorizar_linea(line, request.user)
        return Response(supuestos_payload(line))

    def post(self, request, linea_id: int):
        from reportes.services_presupuesto_calculos import guardar_supuestos, supuestos_payload
        try:
            line = guardar_supuestos(line_id=linea_id, user=request.user,
                **{field: request.data.get(field) for field in
                   ("cantidad", "unidad", "precio_base", "incremento_pct", "motivo", "expected_updated_at")})
        except LineaPresupuestoMensual.DoesNotExist:
            return Response({"ok": False, "toast": {"type": "error", "message": "Línea no encontrada."}}, status=404)
        except (PresupuestoEditConflict, ValueError) as exc:
            return Response({"ok": False, "detail": str(exc), "toast": {"type": "error", "message": str(exc)}},
                            status=409 if isinstance(exc, PresupuestoEditConflict) else 400)
        return Response({"ok": True, **supuestos_payload(line),
                         "toast": {"type": "success", "message": "Supuestos e importe guardados."}})

    put = post
