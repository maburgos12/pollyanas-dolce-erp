from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from typing import Any

from django.core.cache import cache
from django.utils import timezone

from core.models import Sucursal
from maestros.models import Insumo
from pos_bridge.config import load_point_bridge_settings, maya_point_credentials
from pos_bridge.models import PointBranch
from pos_bridge.services.point_account_session_lock import (
    MAYA_POINT_ACCOUNT_SESSION_LOCK_ID,
    point_account_session_lock,
)
from pos_bridge.services.point_http_client import PointHttpSessionClient
from pos_bridge.utils.exceptions import AuthenticationError, ConfigurationError, ExtractionError
from pos_bridge.utils.helpers import normalize_text


class PointLiveInventoryLookupError(Exception):
    pass


class PointLiveInventoryBusyError(PointLiveInventoryLookupError):
    """La cuenta compartida está ocupada; no se inició ninguna sesión Point."""


class PointLiveInventoryProductMismatchError(PointLiveInventoryLookupError):
    pass


@dataclass(frozen=True, slots=True)
class PointLiveInventoryResult:
    product_code: str
    product_name: str
    point_product_id: str
    point_branch_id: str
    point_branch_name: str
    stock_qty: Decimal
    captured_at: datetime
    raw_payload: dict[str, Any]


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_int(name: str, default: int, minimum: int = 0) -> int:
    raw = os.getenv(name)
    try:
        value = int(raw) if raw is not None else default
    except (TypeError, ValueError):
        value = default
    return max(minimum, value)


def _decimal(value: Any) -> Decimal:
    try:
        return Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise PointLiveInventoryLookupError("Point devolvió una cantidad de stock inválida.") from exc


def _first_present(row: dict[str, Any], keys: tuple[str, ...]) -> Any:
    for key in keys:
        value = row.get(key)
        if value not in (None, ""):
            return value
    return None


class PointLiveInventoryLookupService:
    def __init__(self, *, client_factory=None, maya_account: bool = False):
        self.maya_account = maya_account
        self.enabled = _env_bool("PICKUP_LIVE_POINT_LOOKUP_ENABLED", False)
        self.timeout_seconds = _env_int("PICKUP_LIVE_POINT_LOOKUP_TIMEOUT_MS", 5000, minimum=1000) / 1000
        self.cache_seconds = _env_int("PICKUP_LIVE_POINT_LOOKUP_CACHE_SECONDS", 20, minimum=0)
        self.client_factory = client_factory or PointHttpSessionClient

    def get_stock(
        self,
        *,
        product_codes: list[str],
        sucursal: Sucursal,
        point_branch: PointBranch | None,
        maya_ingredient: bool = False,
    ) -> PointLiveInventoryResult | None:
        if not self.enabled:
            return None

        codes = [code.strip() for code in product_codes if (code or "").strip()]
        if not codes:
            return None

        cache_key = self._cache_key(codes=codes, sucursal=sucursal, point_branch=point_branch)
        use_cache = self.cache_seconds > 0 and not maya_ingredient
        if use_cache:
            cached = cache.get(cache_key)
            if cached:
                return self._result_from_cache(cached)

        settings = load_point_bridge_settings()
        try:
            dedicated = maya_point_credentials(settings) if self.maya_account else None
            if maya_ingredient and dedicated is None:
                raise ConfigurationError("La cuenta dedicada de Maya es obligatoria para consultar el insumo.")
            lock_options = {"lock_id": MAYA_POINT_ACCOUNT_SESSION_LOCK_ID} if dedicated else {}
            with point_account_session_lock(wait=False, **lock_options) as acquired:
                if not acquired:
                    raise PointLiveInventoryBusyError(
                        "Point está ocupado con una sincronización. Tu captura se conserva."
                    )
                with self.client_factory(dedicated or settings) as client:
                    client.login(branch_hint=sucursal.nombre or sucursal.codigo)
                    product = self._find_product(client=client, codes=codes)
                    product_id = _first_present(product, ("PK", "PK_Producto", "id", "Id"))
                    if product_id is None:
                        raise PointLiveInventoryLookupError("Point no devolvió PK para el producto de stock.")
                    product_code = str(_first_present(product, ("Codigo", "codigo", "SKU", "sku"))).strip()
                    is_insumo = self._is_insumo(product)
                    if maya_ingredient and not is_insumo:
                        raise PointLiveInventoryProductMismatchError("Point no identificó el código como insumo.")
                    if is_insumo:
                        branch_row = self._find_official_insumo_stock(
                            client=client,
                            product_code=product_code,
                            product_id=product_id,
                            point_branch=point_branch,
                        )
                    else:
                        stock_rows = client.get_product_stock(product_id, timeout=self.timeout_seconds)
                        branch_row = self._find_branch_row(
                            stock_rows=stock_rows,
                            sucursal=sucursal,
                            point_branch=point_branch,
                        )
        except (AuthenticationError, ConfigurationError, ExtractionError, OSError, TimeoutError) as exc:
            raise PointLiveInventoryLookupError(str(exc)) from exc

        captured_at = timezone.now()
        result = PointLiveInventoryResult(
            product_code=product_code,
            product_name=str(_first_present(product, ("Nombre", "nombre", "Name", "name")) or ""),
            point_product_id=str(product_id),
            point_branch_id=str(
                _first_present(branch_row, ("PK_Sucursal", "pk_sucursal", "SucursalID", "id_sucursal"))
                or ""
            ),
            point_branch_name=str(
                _first_present(branch_row, ("Sucursal", "sucursal", "NombreSucursal", "name"))
                or ""
            ),
            stock_qty=_decimal(_first_present(branch_row, ("Cantidad", "cantidad", "Stock", "stock"))),
            captured_at=captured_at,
            raw_payload=branch_row,
        )
        if use_cache:
            cache.set(cache_key, self._result_to_cache(result), timeout=self.cache_seconds)
        return result

    def _find_product(self, *, client: PointHttpSessionClient, codes: list[str]) -> dict[str, Any]:
        target_codes = {code.casefold() for code in codes}
        for code in codes:
            rows = client.get_stock_products(text=code, timeout=self.timeout_seconds)
            for row in rows:
                sku = _first_present(row, ("Codigo", "codigo", "SKU", "sku"))
                if sku is not None and str(sku).strip().casefold() in target_codes:
                    return row
        raise PointLiveInventoryProductMismatchError("Point no devolvió un SKU exacto para el producto solicitado.")

    def _is_insumo(self, product: dict[str, Any]) -> bool:
        value = product.get("isInsumo")
        if isinstance(value, str):
            return value.strip().lower() in {"1", "true", "yes", "si", "sí"}
        return bool(value)

    def _find_official_insumo_stock(
        self,
        *,
        client: PointHttpSessionClient,
        product_code: str,
        product_id: int | str,
        point_branch: PointBranch | None,
    ) -> dict[str, Any]:
        if point_branch is None or not str(point_branch.external_id or "").strip():
            raise PointLiveInventoryLookupError(
                "La sucursal no tiene un identificador Point para consultar existencia de insumos."
            )

        insumo = Insumo.objects.filter(activo=True, codigo_point__iexact=product_code).only("categoria").first()
        if insumo is None or not (insumo.categoria or "").strip():
            raise PointLiveInventoryLookupError(
                f"El insumo {product_code} no tiene categoría Point configurada en el catálogo ERP."
            )

        target_category = normalize_text(insumo.categoria)
        category_id = None
        for row in client.get_insumo_categories(timeout=self.timeout_seconds):
            category_name = str(_first_present(row, ("Categoria", "categoria", "Nombre", "nombre")) or "")
            if normalize_text(category_name) == target_category:
                category_id = _first_present(
                    row,
                    ("PK_Categoria_insumo", "pk_categoria_insumo", "PK", "id", "Id"),
                )
                break
        if category_id is None:
            raise PointLiveInventoryLookupError(
                f"Point no devolvió la categoría {insumo.categoria} requerida por el insumo {product_code}."
            )

        rows = client.get_branch_insumos(
            branch_id=str(point_branch.external_id).strip(),
            category_id=category_id,
            timeout=self.timeout_seconds,
        )
        for row in rows:
            row_code = _first_present(row, ("Codigo", "codigo", "SKU", "sku"))
            row_id = _first_present(row, ("PK_articulo", "PK_Articulo", "pk_articulo"))
            if (
                row_code is not None
                and str(row_code).strip().casefold() == product_code.casefold()
                and (row_id is None or str(row_id).strip() == str(product_id).strip())
            ):
                return row
        raise PointLiveInventoryProductMismatchError(
            f"Point no devolvió existencia oficial del insumo {product_code} para {point_branch.name}."
        )

    def _find_branch_row(
        self,
        *,
        stock_rows: list[dict[str, Any]],
        sucursal: Sucursal,
        point_branch: PointBranch | None,
    ) -> dict[str, Any]:
        target_id = str(point_branch.external_id or "").strip() if point_branch else ""
        id_matches = [
            row for row in stock_rows
            if target_id and str(_first_present(row, ("PK_Sucursal", "pk_sucursal", "SucursalID", "id_sucursal")) or "").strip() == target_id
        ]
        if len(id_matches) == 1:
            return id_matches[0]
        if id_matches or target_id.isdigit():
            raise PointLiveInventoryLookupError("Point no devolvió una existencia única para el identificador de sucursal solicitado.")

        names = (point_branch.name,) if point_branch else (sucursal.codigo, sucursal.nombre)
        target_names = {
            normalize_text(value)
            for value in names
            if value
        }
        target_names.discard("")
        name_matches = [
            row for row in stock_rows
            if normalize_text(str(_first_present(row, ("Sucursal", "sucursal", "NombreSucursal", "name")) or "")) in target_names
        ]
        if len(name_matches) == 1:
            return name_matches[0]
        raise PointLiveInventoryLookupError("Point no devolvió una existencia única para la sucursal solicitada.")

    def _cache_key(self, *, codes: list[str], sucursal: Sucursal, point_branch: PointBranch | None) -> str:
        code_key = sha256(repr(tuple(code.casefold() for code in codes)).encode()).hexdigest()
        branch_key = str(point_branch.external_id if point_branch else sucursal.codigo).strip().lower()
        namespace = "v5:maya" if self.maya_account else "v4"
        return f"pos_bridge:pickup_live_point:{namespace}:{code_key}:{branch_key}"

    def _result_to_cache(self, result: PointLiveInventoryResult) -> dict[str, Any]:
        return {
            "product_code": result.product_code,
            "product_name": result.product_name,
            "point_product_id": result.point_product_id,
            "point_branch_id": result.point_branch_id,
            "point_branch_name": result.point_branch_name,
            "stock_qty": str(result.stock_qty),
            "captured_at": result.captured_at.isoformat(),
            "raw_payload": result.raw_payload,
        }

    def _result_from_cache(self, payload: dict[str, Any]) -> PointLiveInventoryResult:
        return PointLiveInventoryResult(
            product_code=payload["product_code"],
            product_name=payload["product_name"],
            point_product_id=payload["point_product_id"],
            point_branch_id=payload["point_branch_id"],
            point_branch_name=payload["point_branch_name"],
            stock_qty=Decimal(str(payload["stock_qty"])),
            captured_at=datetime.fromisoformat(payload["captured_at"]),
            raw_payload=payload.get("raw_payload") or {},
        )
