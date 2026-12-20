from __future__ import annotations

import hashlib
import time
from decimal import Decimal

from django.conf import settings
from django.core.cache import cache
from django.db import DatabaseError, connection, transaction
from django.db.models import Count
from django.utils.dateparse import parse_date
from django.utils import timezone
from rest_framework import status
from rest_framework.permissions import AllowAny
from rest_framework.response import Response
from rest_framework.views import APIView

from crm.models import Cliente, PedidoCliente
from crm.services import PickupAvailabilityService, PickupReservationError, SucursalResolutionError, resolve_sucursal
from integraciones.models import PublicApiAccessLog, PublicApiClient
from inventario.canonical_point_inventory import canonical_point_inventory_report_rows
from maestros.models import CostoInsumo, Insumo
from recetas.models import LineaReceta, Receta
from recetas.utils.normalizacion import normalizar_nombre


def _bounded_int(value, *, default: int, min_value: int, max_value: int) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        parsed = default
    return max(min_value, min(parsed, max_value))


def _to_decimal(value, *, default: Decimal = Decimal("0")) -> Decimal:
    if value in (None, ""):
        return default
    try:
        return Decimal(str(value))
    except Exception:
        return default


def _log_access(client: PublicApiClient, request, status_code: int):
    PublicApiAccessLog.objects.create(
        client=client,
        endpoint=request.path,
        method=request.method,
        status_code=int(status_code),
    )


def _pickup_availability_timeout_ms() -> int:
    return max(int(getattr(settings, "PICKUP_AVAILABILITY_DB_TIMEOUT_MS", 1500)), 0)


def _get_pickup_availability_with_timeout(service: PickupAvailabilityService, **kwargs):
    timeout_ms = _pickup_availability_timeout_ms()
    if connection.vendor != "postgresql" or timeout_ms <= 0:
        return service.get_availability(**kwargs)

    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute("SET LOCAL statement_timeout = %s", [timeout_ms])
        return service.get_availability(**kwargs)


def _consume_rate_limit(client: PublicApiClient) -> tuple[bool, int]:
    limit = int(getattr(settings, "PUBLIC_API_RATE_LIMIT_PER_MINUTE", 120))
    if limit <= 0:
        return True, 0

    bucket = timezone.now().strftime("%Y%m%d%H%M")
    cache_key = f"public_api_rate:{client.id}:{bucket}"
    if cache.get(cache_key) is None:
        cache.add(cache_key, 0, timeout=90)
    try:
        current = cache.incr(cache_key)
    except ValueError:
        cache.set(cache_key, 1, timeout=90)
        current = 1
    return current <= limit, current


def _auth_public_client(request):
    raw_key = (request.headers.get("X-API-Key") or "").strip()
    if not raw_key:
        return None, Response({"detail": "X-API-Key es obligatorio"}, status=status.HTTP_401_UNAUTHORIZED)

    prefix = raw_key[:12]
    client = PublicApiClient.objects.filter(clave_prefijo=prefix, activo=True).first()
    if not client or not client.validate(raw_key):
        return None, Response({"detail": "API key inválida"}, status=status.HTTP_401_UNAUTHORIZED)

    allowed, current = _consume_rate_limit(client)
    if not allowed:
        _log_access(client, request, status.HTTP_429_TOO_MANY_REQUESTS)
        return None, Response(
            {"detail": "Límite por minuto excedido", "rate_limit_status": {"current": current}},
            status=status.HTTP_429_TOO_MANY_REQUESTS,
        )

    client.mark_used()
    return client, None


def _reservation_error_response(exc: PickupReservationError):
    return Response(
        {
            "detail": str(exc),
            "code": exc.code,
            "payload": exc.payload,
        },
        status=status.HTTP_400_BAD_REQUEST,
    )


class PublicHealthView(APIView):
    permission_classes = [AllowAny]

    def get(self, request):
        return Response(
            {
                "status": "ok",
                "service": "public-api",
                "version": "v1",
                "timestamp": timezone.now().isoformat(),
            },
            status=status.HTTP_200_OK,
        )


class PublicInsumosView(APIView):
    permission_classes = [AllowAny]

    def get(self, request):
        client, error = _auth_public_client(request)
        if error:
            return error

        limit = _bounded_int(request.query_params.get("limit"), default=100, min_value=1, max_value=1000)
        offset = _bounded_int(request.query_params.get("offset"), default=0, min_value=0, max_value=100000)
        q = (request.query_params.get("q") or "").strip()

        qs = Insumo.objects.filter(activo=True).select_related("unidad_base")
        if q:
            qs = qs.filter(nombre__icontains=q)

        total = qs.count()
        rows = list(qs.order_by("nombre", "id")[offset : offset + limit])
        insumo_ids = [row.id for row in rows]

        latest_cost_by_insumo = {}
        for cost in CostoInsumo.objects.filter(insumo_id__in=insumo_ids).order_by("insumo_id", "-fecha", "-id"):
            if cost.insumo_id not in latest_cost_by_insumo:
                latest_cost_by_insumo[cost.insumo_id] = cost

        inventory_by_insumo = {
            row.insumo_id: row
            for row in canonical_point_inventory_report_rows(location="ALMACEN", insumos=rows)
        }

        data = []
        for insumo in rows:
            costo = latest_cost_by_insumo.get(insumo.id)
            ex = inventory_by_insumo.get(insumo.id)
            data.append(
                {
                    "id": insumo.id,
                    "nombre": insumo.nombre,
                    "categoria": insumo.categoria,
                    "unidad": insumo.unidad_base.codigo if insumo.unidad_base else "",
                    "stock_actual": str(ex.stock_actual) if ex and ex.inventory_decision_ready else None,
                    "stock_actual_presentacion": (
                        str(ex.stock_actual_display) if ex and ex.inventory_decision_ready else None
                    ),
                    "punto_reorden": str(ex.punto_reorden) if ex else "0",
                    "punto_reorden_presentacion": str(ex.punto_reorden_display) if ex else "0",
                    "unidad_presentacion": (
                        ex.display_unit
                        if ex
                        else (insumo.unidad_base.codigo if insumo.unidad_base else "")
                    ),
                    "inventario_fuente": "POINT",
                    "inventario_ubicacion": "ALMACEN",
                    "inventario_estado": str(ex.inventory_freshness) if ex else "MISSING",
                    "costo_unitario": str(costo.costo_unitario) if costo else "0",
                    "costo_fecha": costo.fecha.isoformat() if costo else None,
                }
            )

        payload = {
            "count": total,
            "limit": limit,
            "offset": offset,
            "results": data,
        }
        _log_access(client, request, status.HTTP_200_OK)
        return Response(payload, status=status.HTTP_200_OK)


class PublicRecetasView(APIView):
    permission_classes = [AllowAny]

    def get(self, request):
        client, error = _auth_public_client(request)
        if error:
            return error

        limit = _bounded_int(request.query_params.get("limit"), default=100, min_value=1, max_value=1000)
        offset = _bounded_int(request.query_params.get("offset"), default=0, min_value=0, max_value=100000)
        q = (request.query_params.get("q") or "").strip()

        qs = Receta.objects.all()
        if q:
            qs = qs.filter(nombre__icontains=q)

        total = qs.count()
        rows = list(qs.order_by("nombre", "id")[offset : offset + limit])

        line_counts = {
            row["receta_id"]: row["total"]
            for row in LineaReceta.objects.filter(receta_id__in=[r.id for r in rows])
            .exclude(tipo_linea=LineaReceta.TIPO_SUBSECCION)
            .values("receta_id")
            .annotate(total=Count("id"))
        }

        payload = {
            "count": total,
            "limit": limit,
            "offset": offset,
            "results": [
                {
                    "id": r.id,
                    "nombre": r.nombre,
                    "codigo_point": r.codigo_point,
                    "tipo_producto": r.tipo,
                    "rendimiento": str(r.rendimiento_cantidad or Decimal("0")),
                    "unidad_rendimiento": r.rendimiento_unidad.codigo if r.rendimiento_unidad else "",
                    "costo_por_kg_estimado": str(r.costo_por_kg_estimado or Decimal("0")),
                    "lineas": int(line_counts.get(r.id, 0)),
                }
                for r in rows
            ],
        }
        _log_access(client, request, status.HTTP_200_OK)
        return Response(payload, status=status.HTTP_200_OK)


class PublicDomiciliosGeneralesResumenView(APIView):
    """Lectura para que el panel de operaciones del e-commerce muestre los domicilios
    generales (llamada/WhatsApp/redes) capturados en el ERP, sin exponer asignación."""

    permission_classes = [AllowAny]

    def get(self, request):
        client, error = _auth_public_client(request)
        if error:
            return error

        from logistica.models import SolicitudDomicilio

        activos = SolicitudDomicilio.objects.exclude(
            estatus__in=[SolicitudDomicilio.ESTATUS_ENTREGADO, SolicitudDomicilio.ESTATUS_CANCELADO],
        )
        por_canal = {
            row["canal_origen"]: row["total"]
            for row in activos.values("canal_origen").annotate(total=Count("id"))
        }
        payload = {
            "activos_total": activos.count(),
            "por_canal": por_canal,
            "solicitudes": [
                {
                    "id": s.id,
                    "cliente_nombre": s.cliente_nombre,
                    "direccion": s.direccion,
                    "canal_origen": s.canal_origen,
                    "canal_origen_display": s.get_canal_origen_display(),
                    "canal_detalle": s.canal_detalle,
                    "estatus": s.estatus,
                    "repartidor": str(s.repartidor) if s.repartidor else None,
                    "created_at": s.created_at.isoformat(),
                }
                for s in activos.order_by("-created_at")[:50]
            ],
            "timestamp": timezone.now().isoformat(),
        }
        _log_access(client, request, status.HTTP_200_OK)
        return Response(payload, status=status.HTTP_200_OK)


class PublicResumenView(APIView):
    permission_classes = [AllowAny]

    def get(self, request):
        client, error = _auth_public_client(request)
        if error:
            return error

        inventory_rows = canonical_point_inventory_report_rows(location="ALMACEN", limit=2000)
        usable_inventory_rows = [row for row in inventory_rows if row.inventory_decision_ready]
        payload = {
            "insumos_activos": Insumo.objects.filter(activo=True).count(),
            "recetas_activas": Receta.objects.count(),
            "alertas_stock": sum(
                1
                for row in usable_inventory_rows
                if row.stock_actual < row.punto_reorden
            ),
            "stock_critico": sum(1 for row in usable_inventory_rows if row.stock_actual <= 0),
            "inventario_point_no_disponible": len(inventory_rows) - len(usable_inventory_rows),
            "inventario_fuente": "POINT",
            "inventario_ubicacion": "ALMACEN",
            "timestamp": timezone.now().isoformat(),
        }
        _log_access(client, request, status.HTTP_200_OK)
        return Response(payload, status=status.HTTP_200_OK)


class PublicPedidosCreateView(APIView):
    permission_classes = [AllowAny]

    def post(self, request):
        client, error = _auth_public_client(request)
        if error:
            return error

        cliente_nombre = (request.data.get("cliente_nombre") or "").strip()
        descripcion = (request.data.get("descripcion") or "").strip()
        if not cliente_nombre or not descripcion:
            return Response(
                {"detail": "cliente_nombre y descripcion son obligatorios"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        prioridad = (request.data.get("prioridad") or PedidoCliente.PRIORIDAD_MEDIA).strip()
        if prioridad not in {
            PedidoCliente.PRIORIDAD_BAJA,
            PedidoCliente.PRIORIDAD_MEDIA,
            PedidoCliente.PRIORIDAD_ALTA,
            PedidoCliente.PRIORIDAD_URGENTE,
        }:
            prioridad = PedidoCliente.PRIORIDAD_MEDIA

        fecha_compromiso_raw = request.data.get("fecha_compromiso")
        fecha_compromiso = None
        if fecha_compromiso_raw not in (None, ""):
            fecha_compromiso = parse_date(str(fecha_compromiso_raw))
            if fecha_compromiso is None:
                return Response(
                    {"detail": "fecha_compromiso inválida. Usa formato YYYY-MM-DD"},
                    status=status.HTTP_400_BAD_REQUEST,
                )

        cliente = Cliente.objects.filter(nombre_normalizado=normalizar_nombre(cliente_nombre)).first()
        if not cliente:
            cliente = Cliente.objects.create(nombre=cliente_nombre)

        sucursal_raw = (request.data.get("sucursal") or "").strip()
        try:
            sucursal_resolution = resolve_sucursal(sucursal_raw)
        except SucursalResolutionError as exc:
            _log_access(client, request, status.HTTP_400_BAD_REQUEST)
            return Response(
                {
                    "detail": str(exc),
                    "code": exc.code,
                    "payload": exc.payload,
                },
                status=status.HTTP_400_BAD_REQUEST,
            )

        pedido = PedidoCliente.objects.create(
            cliente=cliente,
            descripcion=descripcion,
            sucursal_ref=sucursal_resolution.sucursal,
            canal=PedidoCliente.CANAL_WEB,
            prioridad=prioridad,
            estatus=PedidoCliente.ESTATUS_NUEVO,
            monto_estimado=_to_decimal(request.data.get("monto_estimado")),
            fecha_compromiso=fecha_compromiso,
        )

        payload = {
            "id": pedido.id,
            "folio": pedido.folio,
            "cliente": pedido.cliente.nombre,
            "estatus": pedido.estatus,
            "fecha_compromiso": pedido.fecha_compromiso.isoformat() if pedido.fecha_compromiso else None,
        }
        _log_access(client, request, status.HTTP_201_CREATED)
        return Response(payload, status=status.HTTP_201_CREATED)


class PublicPickupAvailabilityView(APIView):
    permission_classes = [AllowAny]

    def _pay_flavor_stock(self, request, client, *, branch_code, raw):
        from crm.services.pay_flavor_stock import required_pay_flavor_kilograms
        from pos_bridge.services.catalog_recipe_execution import DEADLINE
        from pos_bridge.services.live_inventory_lookup_service import (
            PointLiveInventoryLookupError,
            PointLiveInventoryLookupService,
        )

        try:
            required = required_pay_flavor_kilograms(raw)
            if not branch_code or len(branch_code) > 120:
                raise ValueError("Sucursal inválida.")
            location = resolve_sucursal(branch_code)
        except (ValueError, SucursalResolutionError):
            _log_access(client, request, status.HTTP_400_BAD_REQUEST)
            return Response({"status": "INVALID_SELECTION"}, status=status.HTTP_400_BAD_REQUEST)

        result_status = "UNKNOWN"
        if location.point_branch is not None:
            token = DEADLINE.set(time.monotonic() + 5)
            try:
                reader = PointLiveInventoryLookupService(maya_account=True)
                for code, kilograms in required.items():
                    stock = reader.get_stock(
                        product_codes=[code], sucursal=location.sucursal,
                        point_branch=location.point_branch, maya_ingredient=True,
                    )
                    if (stock is None or stock.product_code != code or not stock.stock_qty.is_finite()
                            or str(stock.raw_payload.get("Unidad") or "").strip().upper() != "KG"):
                        break
                    if stock.stock_qty < kilograms:
                        result_status = "OUT_OF_STOCK"
                        break
                else:
                    result_status = "AVAILABLE"
            except (DatabaseError, PointLiveInventoryLookupError, OSError, TimeoutError):
                pass
            finally:
                DEADLINE.reset(token)

        status_code = status.HTTP_503_SERVICE_UNAVAILABLE if result_status == "UNKNOWN" else status.HTTP_200_OK
        _log_access(client, request, status_code)
        return Response({"status": result_status}, status=status_code)

    def _ingredient_stock(self, request, client, *, code, branch_code):
        from pos_bridge.services.catalog_recipe_execution import DEADLINE
        from pos_bridge.services.live_inventory_lookup_service import (
            PointLiveInventoryLookupError,
            PointLiveInventoryLookupService,
        )

        def reply(payload, status_code):
            _log_access(client, request, status_code)
            return Response(payload, status=status_code)

        if not client.has_capability(PublicApiClient.CAPABILITY_SALES_READ_ONLY):
            return reply({"code": "forbidden"}, status.HTTP_403_FORBIDDEN)
        if code not in {"017", "026", "0317", "01GP13"} or not branch_code or len(branch_code) > 120:
            return reply({"code": "invalid_ingredient_lookup"}, status.HTTP_400_BAD_REQUEST)

        timeout = {"code": "point_ingredient_unconfirmed"}
        token = DEADLINE.set(time.monotonic() + 6)
        try:
            location = resolve_sucursal(branch_code)
            if location.point_branch is None:
                return reply(timeout, status.HTTP_503_SERVICE_UNAVAILABLE)
            result = PointLiveInventoryLookupService(maya_account=True).get_stock(
                product_codes=[code], sucursal=location.sucursal,
                point_branch=location.point_branch, maya_ingredient=True,
            )
        except SucursalResolutionError as exc:
            return reply({"code": exc.code}, status.HTTP_400_BAD_REQUEST)
        except (DatabaseError, PointLiveInventoryLookupError, OSError, TimeoutError):
            return reply(timeout, status.HTTP_503_SERVICE_UNAVAILABLE)
        finally:
            DEADLINE.reset(token)

        unit = str(result.raw_payload.get("Unidad") or "").strip().upper() if result else ""
        if not result or result.product_code != code or not result.stock_qty.is_finite() or unit != "KG":
            return reply(timeout, status.HTTP_503_SERVICE_UNAVAILABLE)
        return reply({
            "point_ingredient_code": result.product_code,
            "ingredient_name": result.product_name,
            "branch_code": location.sucursal.codigo,
            "branch_name": location.sucursal.nombre,
            "quantity": str(result.stock_qty),
            "unit": unit,
            "source": "ERP_POS_BRIDGE_LIVE_POINT",
            "checked_at": result.captured_at.isoformat(),
        }, status.HTTP_200_OK)

    def get(self, request):
        client, error = _auth_public_client(request)
        if error:
            return error

        product_code = (request.query_params.get("product_code") or "").strip()
        branch_code = (request.query_params.get("branch_code") or "").strip()
        if "pay_flavors" in request.query_params:
            return self._pay_flavor_stock(
                request, client, branch_code=branch_code, raw=request.query_params["pay_flavors"],
            )
        if "ingredient_code" in request.query_params:
            return self._ingredient_stock(
                request, client, code=request.query_params["ingredient_code"].strip(), branch_code=branch_code,
            )
        quantity = request.query_params.get("quantity") or "1"
        maya_account = client.has_capability(PublicApiClient.CAPABILITY_SALES_READ_ONLY)
        response_cache_seconds = max(int(getattr(settings, "PICKUP_AVAILABILITY_RESPONSE_CACHE_SECONDS", 3)), 0)
        cache_key = None
        if response_cache_seconds > 0:
            raw_cache_key = (
                f"{product_code.lower()}|{branch_code.lower()}|{str(quantity).strip().lower()}"
            )
            if maya_account:
                raw_cache_key = f"maya|{raw_cache_key}"
            cache_key = f"public_pickup_availability:v2:{hashlib.sha1(raw_cache_key.encode('utf-8')).hexdigest()}"
            cached_payload = cache.get(cache_key)
            if cached_payload is not None:
                _log_access(client, request, status.HTTP_200_OK)
                return Response(cached_payload, status=status.HTTP_200_OK)

        service = PickupAvailabilityService(maya_account=maya_account)
        try:
            availability = _get_pickup_availability_with_timeout(
                service,
                product_code=product_code,
                branch_code=branch_code,
                quantity=quantity,
            )
        except PickupReservationError as exc:
            _log_access(client, request, status.HTTP_400_BAD_REQUEST)
            return _reservation_error_response(exc)
        except DatabaseError:
            _log_access(client, request, status.HTTP_503_SERVICE_UNAVAILABLE)
            return Response(
                {
                    "detail": "Inventario Point tardó demasiado. Intenta de nuevo.",
                    "code": "inventory_timeout",
                },
                status=status.HTTP_503_SERVICE_UNAVAILABLE,
            )

        payload = availability.to_dict()
        if cache_key:
            cache.set(cache_key, payload, timeout=response_cache_seconds)
        _log_access(client, request, status.HTTP_200_OK)
        return Response(payload, status=status.HTTP_200_OK)


class PublicPickupReservationsView(APIView):
    permission_classes = [AllowAny]

    def post(self, request):
        client, error = _auth_public_client(request)
        if error:
            return error

        service = PickupAvailabilityService()
        try:
            reservation = service.create_reservation(
                product_code=(request.data.get("product_code") or "").strip(),
                branch_code=(request.data.get("branch_code") or "").strip(),
                quantity=request.data.get("quantity") or "1",
                client_name=(request.data.get("cliente_nombre") or "").strip(),
                source_client_prefix=client.clave_prefijo,
                external_reference=(request.data.get("external_reference") or "").strip(),
                hold_minutes=_bounded_int(request.data.get("hold_minutes"), default=15, min_value=1, max_value=120),
                metadata={
                    "channel": "public_api",
                    "notes": (request.data.get("notes") or "").strip(),
                },
            )
        except PickupReservationError as exc:
            _log_access(client, request, status.HTTP_400_BAD_REQUEST)
            return _reservation_error_response(exc)

        _log_access(client, request, status.HTTP_201_CREATED)
        return Response(
            {
                "reservation_token": reservation.token,
                "status": reservation.status,
                "product_code": reservation.receta.codigo_point,
                "product_name": reservation.receta.nombre,
                "branch_code": reservation.sucursal.codigo,
                "branch_name": reservation.sucursal.nombre,
                "quantity": str(reservation.quantity),
                "expires_at": reservation.expires_at.isoformat() if reservation.expires_at else None,
            },
            status=status.HTTP_201_CREATED,
        )


class PublicPickupReservationConfirmView(APIView):
    permission_classes = [AllowAny]

    def post(self, request, token: str):
        client, error = _auth_public_client(request)
        if error:
            return error

        cliente_nombre = (request.data.get("cliente_nombre") or "").strip()
        descripcion = (request.data.get("descripcion") or "").strip()
        if not cliente_nombre or not descripcion:
            _log_access(client, request, status.HTTP_400_BAD_REQUEST)
            return Response(
                {"detail": "cliente_nombre y descripcion son obligatorios"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        prioridad = (request.data.get("prioridad") or PedidoCliente.PRIORIDAD_MEDIA).strip()
        if prioridad not in {
            PedidoCliente.PRIORIDAD_BAJA,
            PedidoCliente.PRIORIDAD_MEDIA,
            PedidoCliente.PRIORIDAD_ALTA,
            PedidoCliente.PRIORIDAD_URGENTE,
        }:
            prioridad = PedidoCliente.PRIORIDAD_MEDIA

        fecha_compromiso_raw = request.data.get("fecha_compromiso")
        fecha_compromiso = None
        if fecha_compromiso_raw not in (None, ""):
            fecha_compromiso = parse_date(str(fecha_compromiso_raw))
            if fecha_compromiso is None:
                _log_access(client, request, status.HTTP_400_BAD_REQUEST)
                return Response(
                    {"detail": "fecha_compromiso inválida. Usa formato YYYY-MM-DD"},
                    status=status.HTTP_400_BAD_REQUEST,
                )

        service = PickupAvailabilityService()
        try:
            reservation, pedido = service.confirm_reservation(
                token=token,
                cliente_nombre=cliente_nombre,
                descripcion=descripcion,
                monto_estimado=request.data.get("monto_estimado"),
                fecha_compromiso=fecha_compromiso,
                prioridad=prioridad,
            )
        except PickupReservationError as exc:
            _log_access(client, request, status.HTTP_400_BAD_REQUEST)
            return _reservation_error_response(exc)

        _log_access(client, request, status.HTTP_201_CREATED)
        return Response(
            {
                "reservation_token": reservation.token,
                "reservation_status": reservation.status,
                "pedido_id": pedido.id,
                "folio": pedido.folio,
                "cliente": pedido.cliente.nombre,
                "estatus": pedido.estatus,
                "branch_code": reservation.sucursal.codigo,
                "branch_name": reservation.sucursal.nombre,
            },
            status=status.HTTP_201_CREATED,
        )


class PublicPickupReservationReleaseView(APIView):
    permission_classes = [AllowAny]

    def post(self, request, token: str):
        client, error = _auth_public_client(request)
        if error:
            return error

        reason = (request.data.get("reason") or "").strip()
        service = PickupAvailabilityService()
        try:
            reservation = service.release_reservation(token=token, reason=reason)
        except PickupReservationError as exc:
            _log_access(client, request, status.HTTP_400_BAD_REQUEST)
            return _reservation_error_response(exc)

        _log_access(client, request, status.HTTP_200_OK)
        return Response(
            {
                "reservation_token": reservation.token,
                "status": reservation.status,
                "refund_required": reservation.status == reservation.STATUS_CANCELED,
            },
            status=status.HTTP_200_OK,
        )
