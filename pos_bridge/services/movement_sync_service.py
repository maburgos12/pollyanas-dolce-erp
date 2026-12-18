from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal

from django.db import transaction
from django.db.models import Q
from django.utils import timezone

from control.models import MermaPOS
from core.audit import log_event
from core.branch_catalog import resolver_sucursal_por_texto
from core.models import Sucursal
from inventario.models import (
    ALMACEN_CHOICES,
    UBICACION_ALMACEN,
    UBICACION_CEDIS,
    UBICACION_CFP_1_1,
    MovimientoInventario,
)
from inventario.services_existencias import aplicar_delta
from pos_bridge.services.unidades import cantidad_en_unidad_erp
from maestros.models import Insumo, PointPendingMatch
from pos_bridge.config import load_point_bridge_settings
from pos_bridge.models import (
    PointBranch,
    PointExtractionLog,
    PointProductionLine,
    PointSyncJob,
    PointTransferLine,
    PointWasteLine,
)
from pos_bridge.services.alert_service import PointAlertService
from pos_bridge.services.inventory_baseline import (
    latest_point_almacen_baseline_run,
    point_transfer_cancelled_return_hash,
    point_transfer_origin_exit_hash,
)
from pos_bridge.services.movement_matching_service import PointMovementMatchingService
from pos_bridge.services.point_account_session_lock import point_account_session_lock
from pos_bridge.services.production_entry_extractor import PointProductionEntryExtractor
from pos_bridge.services.product_month_source_mutex import (
    lock_product_month_sources,
    lock_product_transfer_writer,
)
from pos_bridge.services.transfer_extractor import PointTransferExtractor
from pos_bridge.services.waste_extractor import PointWasteExtractor
from pos_bridge.utils.exceptions import ExtractionError, PersistenceError, PosBridgeError
from pos_bridge.utils.helpers import normalize_text, sanitize_sensitive_data
from pos_bridge.utils.logger import get_job_logger, get_pos_bridge_logger
from pos_bridge.utils.source_retry import source_error_metadata
from recetas.models import InventarioCedisProducto, MovimientoProductoCedis


LOG_LEVELS = {
    PointExtractionLog.LEVEL_DEBUG: 10,
    PointExtractionLog.LEVEL_INFO: 20,
    PointExtractionLog.LEVEL_WARNING: 30,
    PointExtractionLog.LEVEL_ERROR: 40,
}


@dataclass
class MovementMaterializationResult:
    created: int = 0
    updated: int = 0
    skipped_unmatched: int = 0


class PointMovementSyncService:
    WASTE_SOURCE = "POINT_BRIDGE_WASTE"
    PRODUCTION_SOURCE = "POINT_BRIDGE_PRODUCTION"
    TRANSFER_SOURCE = "POINT_BRIDGE_TRANSFER"

    def __init__(
        self,
        waste_extractor: PointWasteExtractor | None = None,
        production_extractor: PointProductionEntryExtractor | None = None,
        transfer_extractor: PointTransferExtractor | None = None,
        matcher: PointMovementMatchingService | None = None,
    ):
        self.settings = load_point_bridge_settings()
        self.waste_extractor = waste_extractor or PointWasteExtractor(self.settings)
        self.production_extractor = production_extractor or PointProductionEntryExtractor(self.settings)
        self.transfer_extractor = transfer_extractor or PointTransferExtractor(self.settings)
        self.matcher = matcher or PointMovementMatchingService()
        self.logger = get_pos_bridge_logger()
        self.alert_service = PointAlertService()
        self._point_almacen_baseline_loaded = False
        self._point_almacen_baseline = None

    def _resolve_erp_branch(self, branch_payload: dict):
        external_id = str(branch_payload.get("external_id") or "").strip()
        name = str(branch_payload.get("name") or "").strip()
        match = None
        if external_id:
            match = Sucursal.objects.filter(codigo__iexact=external_id).first()
        if match is None and name:
            # Resolver canónico (FASE 2): nombre/código normalizado, tolerante a prefijo 'Sucursal ' y acentos.
            match = resolver_sucursal_por_texto(name)
        if match is None and name:
            # Respaldo difuso: coincidencia parcial única (comportamiento previo preservado).
            normalized = normalize_text(name)
            matches = [
                branch
                for branch in Sucursal.objects.all().only("id", "nombre")
                if normalized and normalized in normalize_text(branch.nombre)
            ]
            if len(matches) == 1:
                return matches[0]
        return match

    def _upsert_branch(self, payload: dict) -> PointBranch:
        defaults = {
            "name": payload["name"],
            "status": payload.get("status") or PointBranch.STATUS_ACTIVE,
            "metadata": payload.get("metadata") or {},
            "erp_branch": self._resolve_erp_branch(payload),
            "last_seen_at": timezone.now(),
        }
        branch, _ = PointBranch.objects.update_or_create(external_id=payload["external_id"], defaults=defaults)
        return branch

    def record_log(self, sync_job: PointSyncJob, level: str, message: str, *, context: dict | None = None) -> None:
        context = sanitize_sensitive_data(context or {})
        PointExtractionLog.objects.create(sync_job=sync_job, level=level, message=message, context=context)
        get_job_logger(sync_job.id).log(LOG_LEVELS.get(level, 20), "%s | %s", message, context)

    def create_job(self, *, job_type: str, triggered_by=None, parameters: dict | None = None) -> PointSyncJob:
        return PointSyncJob.objects.create(
            job_type=job_type,
            status=PointSyncJob.STATUS_RUNNING,
            started_at=timezone.now(),
            triggered_by=triggered_by,
            parameters=parameters or {},
        )

    def _resolve_code_for_waste(self, *, receta, insumo) -> str:
        if receta is not None:
            return (receta.codigo_point or "").strip()
        if insumo is not None:
            return (insumo.codigo_point or insumo.codigo or "").strip()
        return ""

    def _operational_date(self, dt_value) -> date:
        if dt_value is None:
            return timezone.localdate()
        if timezone.is_aware(dt_value):
            return timezone.localtime(dt_value).date()
        return dt_value.date()

    def _upsert_pending_match(self, *, tipo: str, codigo: str, nombre: str, payload: dict, method: str = "POINT_BRIDGE_MOVEMENTS") -> None:
        PointPendingMatch.objects.update_or_create(
            tipo=tipo,
            point_codigo=(codigo or "").strip(),
            point_nombre=(nombre or "").strip()[:250],
            defaults={
                "payload": payload,
                "method": method,
            },
        )

    def _upsert_merma(self, *, line: PointWasteLine) -> bool:
        defaults = {
            "receta": line.receta,
            "sucursal": line.erp_branch,
            "fecha": self._operational_date(line.movement_at),
            "codigo_point": self._resolve_code_for_waste(receta=line.receta, insumo=line.insumo),
            "producto_texto": line.item_name,
            "cantidad": line.quantity,
            "motivo": line.justification[:160],
            "responsable_texto": line.responsible[:160],
            "fuente": self.WASTE_SOURCE,
        }
        _, created = MermaPOS.objects.update_or_create(source_hash=line.source_hash, defaults=defaults)
        return created

    def _supersede_stale_waste_rows(self, *, sync_job: PointSyncJob, current_hashes: set[str]) -> tuple[int, int]:
        """Reject missing period rows: absence from Point does not prove cancellation."""
        parameters = getattr(sync_job, "parameters", {}) or {}
        if not parameters.get("start_date") or not parameters.get("end_date"):
            return 0, 0
        if str(parameters.get("branch_filter") or "").strip():
            return 0, 0

        start_date = date.fromisoformat(str(parameters["start_date"]))
        end_date = date.fromisoformat(str(parameters["end_date"]))
        current_tz = timezone.get_current_timezone()
        start_at = timezone.make_aware(datetime.combine(start_date, datetime.min.time()), current_tz)
        end_at = timezone.make_aware(
            datetime.combine(end_date + timedelta(days=1), datetime.min.time()),
            current_tz,
        )
        stale_rows = PointWasteLine.objects.select_for_update().filter(
            movement_at__gte=start_at,
            movement_at__lt=end_at,
        ).exclude(source_hash__in=current_hashes)
        missing_count = stale_rows.count()
        if not missing_count:
            return 0, 0

        missing_sample = list(stale_rows.order_by("id").values(
            "id", "source_hash", "movement_external_id", "branch_id", "item_code", "quantity",
        )[:20])
        for row in missing_sample:
            row["quantity"] = str(row["quantity"])
        # Raised inside persist_waste_lines' transaction so every staged/ledger
        # update rolls back before run_waste_sync records the FAILED job.
        raise PersistenceError(
            f"Extracción de mermas Point omitió {missing_count} filas existentes; "
            "sin evidencia de cancelación no se reemplaza el período.",
            context={
                "start_date": start_date.isoformat(),
                "end_date": end_date.isoformat(),
                "waste_coverage_missing_count": missing_count,
                "waste_coverage_missing_sample": missing_sample,
            },
        )

    def _recover_omitted_waste_lines(self, *, start_date: date, end_date: date, lines: list) -> list:
        recover = getattr(self.waste_extractor, "recover_omitted", None)
        if recover is None:
            return lines
        current_tz = timezone.get_current_timezone()
        start_at = timezone.make_aware(datetime.combine(start_date, datetime.min.time()), current_tz)
        end_at = timezone.make_aware(datetime.combine(end_date + timedelta(days=1), datetime.min.time()), current_tz)
        omitted = list(
            PointWasteLine.objects.select_related("branch")
            .filter(movement_at__gte=start_at, movement_at__lt=end_at)
            .exclude(source_hash__in={line.source_hash for line in lines})
        )
        return [*lines, *recover(rows=omitted)]

    def _point_inventory_location(self, branch: PointBranch | None) -> str | None:
        if branch is None:
            return None
        metadata = dict(branch.metadata or {})
        candidates = [
            metadata.get("inventario_ubicacion"),
            metadata.get("inventory_location"),
            metadata.get("almacen"),
            metadata.get("ubicacion"),
            branch.name,
        ]
        normalized_locations: dict[str, str] = {}
        for code, label in ALMACEN_CHOICES:
            normalized_locations[normalize_text(code.replace("_", " "))] = code
            normalized_locations[normalize_text(label)] = code
        # Point usa estos nombres operativos sin el sufijo interno del ERP.
        normalized_locations[normalize_text("ALMACEN")] = "ALMACEN_1"
        normalized_locations[normalize_text("ALMACEN PRINCIPAL")] = "ALMACEN_1"
        normalized_locations[normalize_text("CEDIS")] = "CUARTO_FRIO"
        for candidate in candidates:
            location = normalized_locations.get(normalize_text(str(candidate or "").replace("_", " ")))
            if location:
                return location
        return None

    def _find_matching_bitacora_movement(
        self,
        *,
        insumo: Insumo,
        cantidad: Decimal,
        fecha: datetime,
        almacen: str,
        unidad_point: str,
    ) -> dict:
        """
        Search for unconsolidated bitacora movement with exact match criteria.
        Returns dict with: 'movement': MovimientoInventario or None, 'count': int, 'reason': str
        """
        fecha_date = fecha.date() if hasattr(fecha, "date") else fecha
        current_tz = timezone.get_current_timezone()
        start_of_day = timezone.make_aware(datetime.combine(fecha_date, datetime.min.time()), current_tz)
        end_of_day = timezone.make_aware(datetime.combine(fecha_date, datetime.max.time()), current_tz)
        ubicaciones_equivalentes = {almacen}
        if almacen == "CUARTO_FRIO":
            ubicaciones_equivalentes.add(UBICACION_CFP_1_1)

        candidates = list(MovimientoInventario.objects.select_for_update().filter(
            insumo=insumo,
            almacen__in=ubicaciones_equivalentes,
            linea_bitacora__isnull=False,  # Must have bitacora origin
            fecha__gte=start_of_day,
            fecha__lte=end_of_day,
            tipo=MovimientoInventario.TIPO_ENTRADA,
        ))
        candidates = [
            movement
            for movement in candidates
            if not (movement.trazabilidad or {}).get("point_source_hash")
        ]
        if not candidates:
            return {'movement': None, 'count': 0, 'reason': 'No bitacora match found'}

        unidad_erp = normalize_text(getattr(insumo.unidad_base, "codigo", ""))
        unidad_point_normalizada = normalize_text(unidad_point or "")
        exact = [
            movement
            for movement in candidates
            if Decimal(str(movement.cantidad)) == Decimal(str(cantidad))
            and (not unidad_point_normalizada or unidad_erp == unidad_point_normalizada)
        ]
        if len(exact) == 1:
            return {'movement': exact[0], 'count': 1, 'reason': 'Exact match found'}
        reason = "Quantity or unit discrepancy" if not exact else f"Multiple exact matches found ({len(exact)})"
        return {'movement': None, 'count': max(len(candidates), len(exact)), 'reason': reason}

    def _apply_inventory_delta(self, *, insumo: Insumo, delta: Decimal, almacen: str) -> None:
        # Flujo automático Point: puede correr antes de la apertura de stock por
        # ubicación (mismo criterio que el consumo por venta en services_consumo_bom).
        # Sin esto, un ajuste de Point con delta negativo aborta el job completo y
        # bloquea la recarga CEDIS de las rutas que dependen de él.
        aplicar_delta(insumo, almacen, delta, permitir_negativo=True)

    def _apply_cedis_delta(self, *, receta, delta: Decimal) -> None:
        inventario, _ = InventarioCedisProducto.objects.get_or_create(receta=receta)
        inventario.stock_actual = Decimal(str(inventario.stock_actual or 0)) + delta
        inventario.save(update_fields=["stock_actual", "actualizado_en"])

    @transaction.atomic
    def _upsert_inventory_movement(self, *, line: PointProductionLine) -> bool:
        almacen = "CUARTO_FRIO"
        fecha = datetime.combine(line.production_date, datetime.min.time(), tzinfo=timezone.get_current_timezone())
        cantidad_erp, _nota = cantidad_en_unidad_erp(
            Decimal(str(line.produced_quantity or 0)), line.unit, line.insumo
        )
        defaults = {
            "fecha": fecha,
            "tipo": MovimientoInventario.TIPO_ENTRADA,
            "insumo": line.insumo,
            "almacen": almacen,
            "cantidad": cantidad_erp,
            "referencia": f"POINT-PROD:{line.production_external_id}",
        }
        existing = MovimientoInventario.objects.select_for_update().filter(source_hash=line.source_hash).first()
        if existing is None:
            reconciled = [
                movement
                for movement in MovimientoInventario.objects.select_for_update().filter(insumo=line.insumo)
                if (movement.trazabilidad or {}).get("point_source_hash") == line.source_hash
            ]
            if reconciled:
                return False
            # Try to reconcile with bitacora movement
            reconciliation = self._find_matching_bitacora_movement(
                insumo=line.insumo,
                cantidad=line.produced_quantity,
                fecha=fecha,
                almacen=almacen,
                unidad_point=line.unit,
            )

            if reconciliation['movement'] is not None:
                # Exact match: link to bitacora movement, don't apply delta
                bitacora_mov = reconciliation['movement']
                bitacora_mov.trazabilidad = {
                    **(bitacora_mov.trazabilidad or {}),
                    "point_source_hash": line.source_hash,
                    "point_external_id": line.production_external_id,
                    "conciliado_en": timezone.now().isoformat(),
                }
                bitacora_mov.save(update_fields=["trazabilidad"])
                return False  # Don't count as new
            elif reconciliation['count'] > 0:
                # Multiple matches: create pending match, don't apply delta
                self._upsert_pending_match(
                    tipo=PointPendingMatch.TIPO_INSUMO,
                    codigo=line.item_code,
                    nombre=line.item_name,
                    payload={"reason": reconciliation['reason'], **line.raw_payload},
                    method="BITACORA_MOVEMENT_RECONCILIATION",
                )
                return False  # Don't count as new
            # Zero matches: proceed with normal Point entry
            MovimientoInventario.objects.create(source_hash=line.source_hash, **defaults)
            self._apply_inventory_delta(
                insumo=line.insumo,
                delta=cantidad_erp,
                almacen=almacen,
            )
            return True
        new_qty = cantidad_erp
        old_qty = Decimal(str(existing.cantidad or 0))
        old_almacen = existing.almacen or almacen
        if existing.insumo_id == line.insumo_id and old_qty == new_qty and old_almacen == almacen:
            if existing.almacen != almacen:
                existing.almacen = almacen
                existing.save(update_fields=["almacen"])
            return False
        if existing.insumo_id == line.insumo_id and old_almacen == almacen:
            self._apply_inventory_delta(
                insumo=line.insumo,
                delta=new_qty - old_qty,
                almacen=almacen,
            )
        else:
            self._apply_inventory_delta(
                insumo=existing.insumo,
                delta=-old_qty,
                almacen=old_almacen,
            )
            self._apply_inventory_delta(
                insumo=line.insumo,
                delta=new_qty,
                almacen=almacen,
            )
        for field, value in defaults.items():
            setattr(existing, field, value)
        existing.save(update_fields=["fecha", "tipo", "insumo", "almacen", "cantidad", "referencia"])
        return False

    def _upsert_cedis_movement(self, *, line: PointProductionLine) -> bool:
        defaults = {
            "fecha": datetime.combine(line.production_date, datetime.min.time(), tzinfo=timezone.get_current_timezone()),
            "tipo": MovimientoProductoCedis.TIPO_ENTRADA,
            "receta": line.receta,
            "cantidad": line.produced_quantity,
            "referencia": f"POINT-PROD:{line.production_external_id}",
        }
        existing = MovimientoProductoCedis.objects.filter(source_hash=line.source_hash).first()
        if existing is None:
            MovimientoProductoCedis.objects.create(source_hash=line.source_hash, **defaults)
            self._apply_cedis_delta(receta=line.receta, delta=Decimal(str(line.produced_quantity or 0)))
            return True
        new_qty = Decimal(str(line.produced_quantity or 0))
        old_qty = Decimal(str(existing.cantidad or 0))
        if existing.receta_id == line.receta_id and old_qty == new_qty:
            return False
        if existing.receta_id == line.receta_id:
            self._apply_cedis_delta(receta=line.receta, delta=new_qty - old_qty)
        else:
            self._apply_cedis_delta(receta=existing.receta, delta=-old_qty)
            self._apply_cedis_delta(receta=line.receta, delta=new_qty)
        for field, value in defaults.items():
            setattr(existing, field, value)
        existing.save(update_fields=["fecha", "tipo", "receta", "cantidad", "referencia"])
        return False

    @transaction.atomic
    def _upsert_transfer_inventory_movement(self, *, line: PointTransferLine) -> bool:
        movement_at = line.received_at or line.sent_at or line.registered_at
        existing = MovimientoInventario.objects.select_for_update().filter(source_hash=line.source_hash).first()
        derived_almacen = self._point_inventory_location(line.destination_branch)
        existing_almacen = existing.almacen if existing and existing.almacen else None
        almacen = derived_almacen or existing_almacen
        if not almacen:
            raise ValueError("La transferencia Point no tiene una ubicación de inventario derivable.")
        # Point reporta en SU unidad (kg/litro); el ERP guarda en la unidad
        # base del insumo (g/ml) — sin convertir, la entrada queda 1000× corta.
        cantidad_erp, _nota = cantidad_en_unidad_erp(
            Decimal(str(line.received_quantity or 0)), line.unit, line.insumo
        )
        defaults = {
            "fecha": movement_at,
            "tipo": MovimientoInventario.TIPO_ENTRADA,
            "insumo": line.insumo,
            "almacen": almacen,
            "cantidad": cantidad_erp,
            "referencia": f"POINT-TRANSFER:{line.transfer_external_id}",
        }
        if existing is None:
            MovimientoInventario.objects.create(source_hash=line.source_hash, **defaults)
            self._apply_inventory_delta(
                insumo=line.insumo,
                almacen=almacen,
                delta=cantidad_erp,
            )
            return True
        new_qty = cantidad_erp
        old_qty = Decimal(str(existing.cantidad or 0))
        old_almacen = existing_almacen or almacen
        if existing.insumo_id == line.insumo_id and old_qty == new_qty and old_almacen == almacen:
            if existing.almacen != almacen:
                existing.almacen = almacen
                existing.save(update_fields=["almacen"])
            return False
        if existing.insumo_id == line.insumo_id and old_almacen == almacen:
            self._apply_inventory_delta(insumo=line.insumo, almacen=almacen, delta=new_qty - old_qty)
        else:
            self._apply_inventory_delta(insumo=existing.insumo, almacen=old_almacen, delta=-old_qty)
            self._apply_inventory_delta(insumo=line.insumo, almacen=almacen, delta=new_qty)
        for field, value in defaults.items():
            setattr(existing, field, value)
        existing.save(update_fields=["fecha", "tipo", "insumo", "almacen", "cantidad", "referencia"])
        return False

    def _point_almacen_baseline_run(self):
        if not self._point_almacen_baseline_loaded:
            self._point_almacen_baseline = latest_point_almacen_baseline_run()
            self._point_almacen_baseline_loaded = True
        return self._point_almacen_baseline

    @transaction.atomic
    def _upsert_transfer_origin_inventory_movement(self, *, line: PointTransferLine) -> str | None:
        baseline_run = self._point_almacen_baseline_run()
        cutover_at = getattr(baseline_run, "finished_at", None)
        sent_at = line.sent_at or line.registered_at
        origin_almacen = self._point_inventory_location(line.origin_branch)
        destination_almacen = self._point_inventory_location(line.destination_branch)
        if (
            not cutover_at
            or not sent_at
            or sent_at <= cutover_at
            or origin_almacen != UBICACION_ALMACEN
            or destination_almacen != UBICACION_CEDIS
        ):
            return None

        cantidad_erp, _nota = cantidad_en_unidad_erp(
            Decimal(str(line.sent_quantity or 0)), line.unit, line.insumo
        )
        source_hash = point_transfer_origin_exit_hash(line.source_hash)
        existing = MovimientoInventario.objects.select_for_update().filter(source_hash=source_hash).first()
        if line.is_cancelled:
            if existing is None:
                return None
            return_hash = point_transfer_cancelled_return_hash(line.source_hash)
            returned = MovimientoInventario.objects.select_for_update().filter(source_hash=return_hash).first()
            return_defaults = {
                "fecha": line.received_at or sent_at,
                "tipo": MovimientoInventario.TIPO_ENTRADA,
                "insumo": existing.insumo,
                "almacen": UBICACION_ALMACEN,
                "cantidad": existing.cantidad,
                "referencia": f"POINT-TRANSFER:{line.transfer_external_id}:CANCELACION",
                "trazabilidad": {
                    "source": "POINT_TRANSFER_CANCELLED_RETURN",
                    "point_source_hash": line.source_hash,
                    "origin_exit_source_hash": source_hash,
                    "baseline_run_id": baseline_run.id,
                    "cutover_at": cutover_at.isoformat(),
                },
            }
            if returned is None:
                MovimientoInventario.objects.create(source_hash=return_hash, **return_defaults)
                self._apply_inventory_delta(
                    insumo=existing.insumo,
                    almacen=UBICACION_ALMACEN,
                    delta=existing.cantidad,
                )
                return "return_created"
            return "return_unchanged"
        defaults = {
            "fecha": sent_at,
            "tipo": MovimientoInventario.TIPO_SALIDA,
            "insumo": line.insumo,
            "almacen": UBICACION_ALMACEN,
            "cantidad": cantidad_erp,
            "referencia": f"POINT-TRANSFER:{line.transfer_external_id}:SALIDA",
            "trazabilidad": {
                "source": "POINT_TRANSFER_ORIGIN_EXIT",
                "point_source_hash": line.source_hash,
                "baseline_run_id": baseline_run.id,
                "cutover_at": cutover_at.isoformat(),
            },
        }
        if existing is None:
            MovimientoInventario.objects.create(source_hash=source_hash, **defaults)
            self._apply_inventory_delta(
                insumo=line.insumo,
                almacen=UBICACION_ALMACEN,
                delta=-cantidad_erp,
            )
            return "exit_created"

        new_qty = cantidad_erp
        old_qty = Decimal(str(existing.cantidad or 0))
        old_almacen = existing.almacen or UBICACION_ALMACEN
        if existing.insumo_id == line.insumo_id and old_qty == new_qty and old_almacen == UBICACION_ALMACEN:
            return "exit_unchanged"
        if existing.insumo_id == line.insumo_id and old_almacen == UBICACION_ALMACEN:
            self._apply_inventory_delta(
                insumo=line.insumo,
                almacen=UBICACION_ALMACEN,
                delta=-(new_qty - old_qty),
            )
        else:
            self._apply_inventory_delta(insumo=existing.insumo, almacen=old_almacen, delta=old_qty)
            self._apply_inventory_delta(insumo=line.insumo, almacen=UBICACION_ALMACEN, delta=-new_qty)
        for field, value in defaults.items():
            setattr(existing, field, value)
        existing.save(
            update_fields=["fecha", "tipo", "insumo", "almacen", "cantidad", "referencia", "trazabilidad"]
        )
        return "exit_updated"

    def _upsert_transfer_cedis_movement(self, *, line: PointTransferLine) -> bool:
        movement_at = line.received_at or line.sent_at or line.registered_at
        defaults = {
            "fecha": movement_at,
            "tipo": MovimientoProductoCedis.TIPO_ENTRADA,
            "receta": line.receta,
            "cantidad": line.received_quantity,
            "referencia": f"POINT-TRANSFER:{line.transfer_external_id}",
        }
        existing = MovimientoProductoCedis.objects.filter(source_hash=line.source_hash).first()
        if existing is None:
            MovimientoProductoCedis.objects.create(source_hash=line.source_hash, **defaults)
            self._apply_cedis_delta(receta=line.receta, delta=Decimal(str(line.received_quantity or 0)))
            return True
        new_qty = Decimal(str(line.received_quantity or 0))
        old_qty = Decimal(str(existing.cantidad or 0))
        if existing.receta_id == line.receta_id and old_qty == new_qty:
            return False
        if existing.receta_id == line.receta_id:
            self._apply_cedis_delta(receta=line.receta, delta=new_qty - old_qty)
        else:
            self._apply_cedis_delta(receta=existing.receta, delta=-old_qty)
            self._apply_cedis_delta(receta=line.receta, delta=new_qty)
        for field, value in defaults.items():
            setattr(existing, field, value)
        existing.save(update_fields=["fecha", "tipo", "receta", "cantidad", "referencia"])
        return False

    def _is_storage_branch(self, branch_name: str) -> bool:
        allowed = {normalize_text(value) for value in self.settings.production_storage_branches if value}
        return normalize_text(branch_name) in allowed

    def _is_transfer_storage_branch(self, branch_name: str) -> bool:
        allowed = {normalize_text(value) for value in self.settings.transfer_storage_branches if value}
        return normalize_text(branch_name) in allowed

    @transaction.atomic
    def persist_waste_lines(self, sync_job: PointSyncJob, extracted_lines: list) -> dict:
        parameters = getattr(sync_job, "parameters", {}) or {}
        scope_dates = [
            date.fromisoformat(str(parameters[key]))
            for key in ("start_date", "end_date")
            if parameters.get(key)
        ]
        lock_product_month_sources([*scope_dates, *(item.movement_at for item in extracted_lines)])
        staged_created = 0
        staged_updated = 0
        ledger_created = 0
        ledger_updated = 0
        unresolved = 0
        justification_warnings = 0
        for item in extracted_lines:
            branch = self._upsert_branch(item.branch)
            receta = self.matcher.resolve_receta(point_name=item.item_name)
            insumo = self.matcher.resolve_insumo(point_name=item.item_name)
            movement_at = item.movement_at
            if timezone.is_naive(movement_at):
                movement_at = timezone.make_aware(movement_at, timezone.get_current_timezone())
            source_warnings = item.raw_payload.get("source_warnings") or []
            justification = item.justification
            if source_warnings:
                justification_warnings += 1
                existing = PointWasteLine.objects.filter(source_hash=item.source_hash).only("justification").first()
                if existing and existing.justification:
                    justification = existing.justification
            defaults = {
                "branch": branch,
                "erp_branch": branch.erp_branch,
                "receta": receta,
                "insumo": insumo,
                "sync_job": sync_job,
                "movement_external_id": item.movement_external_id,
                "movement_at": movement_at,
                "responsible": item.responsible,
                "item_name": item.item_name,
                "item_code": item.item_code,
                "quantity": item.quantity,
                "unit": item.unit,
                "unit_cost": item.unit_cost,
                "total_cost": item.total_cost,
                "justification": justification,
                "source_endpoint": "/Mermas/get_mermas",
                "raw_payload": item.raw_payload,
            }
            _, created = PointWasteLine.objects.update_or_create(source_hash=item.source_hash, defaults=defaults)
            if created:
                staged_created += 1
            else:
                staged_updated += 1
            line = PointWasteLine.objects.get(source_hash=item.source_hash)
            if self._upsert_merma(line=line):
                ledger_created += 1
            else:
                ledger_updated += 1
            if receta is None and insumo is None:
                unresolved += 1
                self._upsert_pending_match(
                    tipo=PointPendingMatch.TIPO_PRODUCTO,
                    codigo=item.item_code,
                    nombre=item.item_name,
                    payload=item.raw_payload,
                )
        waste_lines_superseded, mermas_superseded = self._supersede_stale_waste_rows(
            sync_job=sync_job,
            current_hashes={item.source_hash for item in extracted_lines},
        )
        return {
            "waste_lines_seen": len(extracted_lines),
            "waste_lines_created": staged_created,
            "waste_lines_updated": staged_updated,
            "mermas_created": ledger_created,
            "mermas_updated": ledger_updated,
            "waste_lines_superseded": waste_lines_superseded,
            "mermas_superseded": mermas_superseded,
            "justification_warnings": justification_warnings,
            "unmatched_items": unresolved,
        }

    @transaction.atomic
    def persist_production_lines(self, sync_job: PointSyncJob, extracted_lines: list) -> dict:
        lock_product_month_sources(item.production_date for item in extracted_lines)
        staged_created = 0
        staged_updated = 0
        inventory_entries_created = 0
        inventory_entries_updated = 0
        cedis_entries_created = 0
        cedis_entries_updated = 0
        skipped_non_storage = 0
        unresolved = 0

        for item in extracted_lines:
            branch = self._upsert_branch(item.branch)
            receta = self.matcher.resolve_receta(codigo_point=item.item_code, point_name=item.item_name)
            insumo = self.matcher.resolve_insumo(codigo_point=item.item_code, point_name=item.item_name)
            defaults = {
                "branch": branch,
                "erp_branch": branch.erp_branch,
                "receta": receta,
                "insumo": insumo,
                "sync_job": sync_job,
                "production_external_id": item.production_external_id,
                "detail_external_id": item.detail_external_id,
                "production_date": item.production_date,
                "responsible": item.responsible,
                "item_name": item.item_name,
                "item_code": item.item_code,
                "unit": item.unit,
                "unit_cost": item.unit_cost,
                "requested_quantity": item.requested_quantity,
                "produced_quantity": item.produced_quantity,
                "is_insumo": item.is_insumo,
                "source_endpoint": "/Produccion/getProduccionGeneral",
                "raw_payload": item.raw_payload,
            }
            _, created = PointProductionLine.objects.update_or_create(source_hash=item.source_hash, defaults=defaults)
            if created:
                staged_created += 1
            else:
                staged_updated += 1
            line = PointProductionLine.objects.get(source_hash=item.source_hash)
            if not self._is_storage_branch(branch.name):
                skipped_non_storage += 1
                continue
            if line.is_insumo and line.insumo is not None:
                created_entry = self._upsert_inventory_movement(line=line)
                if created_entry:
                    inventory_entries_created += 1
                else:
                    inventory_entries_updated += 1
                continue
            if (not line.is_insumo) and line.receta is not None:
                created_entry = self._upsert_cedis_movement(line=line)
                if created_entry:
                    cedis_entries_created += 1
                else:
                    cedis_entries_updated += 1
                continue
            unresolved += 1
            self._upsert_pending_match(
                tipo=PointPendingMatch.TIPO_INSUMO if line.is_insumo else PointPendingMatch.TIPO_PRODUCTO,
                codigo=line.item_code,
                nombre=line.item_name,
                payload=line.raw_payload,
            )

        return {
            "production_lines_seen": len(extracted_lines),
            "production_lines_created": staged_created,
            "production_lines_updated": staged_updated,
            "inventory_entries_created": inventory_entries_created,
            "inventory_entries_updated": inventory_entries_updated,
            "cedis_entries_created": cedis_entries_created,
            "cedis_entries_updated": cedis_entries_updated,
            "skipped_non_storage_branch": skipped_non_storage,
            "unmatched_items": unresolved,
        }

    @transaction.atomic
    def persist_transfer_lines(self, sync_job: PointSyncJob, extracted_lines: list, *, apply_inventory: bool = True) -> dict:
        # Every transfer writer takes this stable family lock first. That makes the
        # following row snapshot authoritative and prevents two writers from
        # discovering different historical month sets before either one persists.
        lock_product_transfer_writer()
        parameters = getattr(sync_job, "parameters", {}) or {}
        scope_dates = [
            date.fromisoformat(str(parameters[key]))
            for key in ("start_date", "end_date")
            if parameters.get(key)
        ]
        movement_dates = [
            value
            for item in extracted_lines
            for value in (item.registered_at, item.sent_at, item.received_at)
            if value is not None
        ]
        incoming_hashes = {item.source_hash for item in extracted_lines}
        transfer_ids = {item.transfer_external_id for item in extracted_lines}
        candidates = Q(source_hash__in=incoming_hashes)
        if transfer_ids:
            candidates |= Q(
                transfer_external_id__in=transfer_ids,
                is_current_snapshot=True,
            )
        # The family lock serializes transfer writers before these row locks.
        # Materializers only take month locks and plain-read these rows, so this
        # row-before-month order cannot form a lock cycle with them.
        existing_rows = []
        if incoming_hashes or transfer_ids:
            existing_rows = list(
                PointTransferLine.objects.select_for_update()
                .filter(candidates)
                .only("registered_at", "sent_at", "received_at")
            )
        historical_dates = [
            value
            for row in existing_rows
            for value in (row.registered_at, row.sent_at, row.received_at)
            if value is not None
        ]
        lock_product_month_sources([*scope_dates, *movement_dates, *historical_dates])
        from reportes.services_inventory_audit_refresh import enqueue_inventory_audit_months
        enqueue_inventory_audit_months([*scope_dates, *movement_dates, *historical_dates])
        staged_created = 0
        staged_updated = 0
        inventory_entries_created = 0
        inventory_entries_updated = 0
        inventory_exits_created = 0
        inventory_exits_updated = 0
        inventory_returns_created = 0
        inventory_returns_updated = 0
        cedis_entries_created = 0
        cedis_entries_updated = 0
        skipped_non_storage = 0
        unresolved = 0
        current_detail_ids_by_transfer: dict[str, set[str]] = {}

        for item in extracted_lines:
            current_detail_ids_by_transfer.setdefault(item.transfer_external_id, set()).add(
                item.detail_external_id
            )
            origin_branch = self._upsert_branch(item.origin_branch)
            destination_branch = self._upsert_branch(item.destination_branch)
            receta = self.matcher.resolve_receta(codigo_point=item.item_code, point_name=item.item_name)
            insumo = self.matcher.resolve_insumo(codigo_point=item.item_code, point_name=item.item_name)
            defaults = {
                "origin_branch": origin_branch,
                "destination_branch": destination_branch,
                "erp_origin_branch": origin_branch.erp_branch,
                "erp_destination_branch": destination_branch.erp_branch,
                "receta": receta,
                "insumo": insumo,
                "sync_job": sync_job,
                "transfer_external_id": item.transfer_external_id,
                "detail_external_id": item.detail_external_id,
                "registered_at": item.registered_at,
                "sent_at": item.sent_at,
                "received_at": item.received_at,
                "requested_by": item.requested_by,
                "sent_by": item.sent_by,
                "received_by": item.received_by,
                "item_name": item.item_name,
                "item_code": item.item_code,
                "unit": item.unit,
                "unit_cost": item.unit_cost,
                "requested_quantity": item.requested_quantity,
                "sent_quantity": item.sent_quantity,
                "received_quantity": item.received_quantity,
                "is_insumo": item.is_insumo,
                "is_received": item.is_received,
                "is_cancelled": item.is_cancelled,
                "is_finalized": item.is_finalized,
                "is_open": getattr(item, "is_open", False),
                "is_current_snapshot": True,
                "source_endpoint": "/Transfer/GetTransfer",
                "raw_payload": item.raw_payload,
            }
            _, created = PointTransferLine.objects.update_or_create(source_hash=item.source_hash, defaults=defaults)
            if created:
                staged_created += 1
            else:
                staged_updated += 1
            line = PointTransferLine.objects.get(source_hash=item.source_hash)
            if line.is_insumo and line.insumo is not None and apply_inventory:
                origin_result = self._upsert_transfer_origin_inventory_movement(line=line)
                if origin_result == "exit_created":
                    inventory_exits_created += 1
                elif origin_result in {"exit_updated", "exit_unchanged"}:
                    inventory_exits_updated += 1
                elif origin_result == "return_created":
                    inventory_returns_created += 1
                elif origin_result == "return_unchanged":
                    inventory_returns_updated += 1
            if line.is_cancelled or not line.is_received:
                continue
            if not self._is_transfer_storage_branch(destination_branch.name):
                skipped_non_storage += 1
                continue
            if line.is_insumo and line.insumo is not None:
                if self._point_inventory_location(destination_branch) is None:
                    skipped_non_storage += 1
                    continue
                if not apply_inventory:
                    # Modo snapshot (logística): la ruta se guía por lo que marca
                    # Point, sin escribir el libro de inventario del ERP. La parte
                    # contable la aplica el proceso programado de pos_bridge y sus
                    # fallas no deben poder frenar una recarga de ruta.
                    continue
                created_entry = self._upsert_transfer_inventory_movement(line=line)
                if created_entry:
                    inventory_entries_created += 1
                else:
                    inventory_entries_updated += 1
                continue
            if (not line.is_insumo) and line.receta is not None:
                if not apply_inventory:
                    continue
                created_entry = self._upsert_transfer_cedis_movement(line=line)
                if created_entry:
                    cedis_entries_created += 1
                else:
                    cedis_entries_updated += 1
                continue
            # La cola de matching se siembra también en modo snapshot: detectar un
            # producto Point sin mapear no es contabilidad y no debe esperar al
            # proceso diario para hacerse visible al equipo.
            unresolved += 1
            self._upsert_pending_match(
                tipo=PointPendingMatch.TIPO_INSUMO if line.is_insumo else PointPendingMatch.TIPO_PRODUCTO,
                codigo=line.item_code,
                nombre=line.item_name,
                payload=line.raw_payload,
            )

        superseded_details = 0
        for transfer_external_id, current_detail_ids in current_detail_ids_by_transfer.items():
            superseded_details += (
                PointTransferLine.objects.filter(
                    transfer_external_id=transfer_external_id,
                    is_current_snapshot=True,
                )
                .exclude(detail_external_id__in=current_detail_ids)
                .update(is_open=False, is_current_snapshot=False)
            )

        return {
            "transfer_lines_seen": len(extracted_lines),
            "transfer_lines_created": staged_created,
            "transfer_lines_updated": staged_updated,
            "inventory_entries_created": inventory_entries_created,
            "inventory_entries_updated": inventory_entries_updated,
            "inventory_exits_created": inventory_exits_created,
            "inventory_exits_updated": inventory_exits_updated,
            "inventory_returns_created": inventory_returns_created,
            "inventory_returns_updated": inventory_returns_updated,
            "cedis_entries_created": cedis_entries_created,
            "cedis_entries_updated": cedis_entries_updated,
            "skipped_non_storage_branch": skipped_non_storage,
            "unmatched_items": unresolved,
            "transfer_details_superseded": superseded_details,
        }

    def _mark_success(self, sync_job: PointSyncJob, summary: dict) -> PointSyncJob:
        sync_job.status = PointSyncJob.STATUS_SUCCESS
        sync_job.finished_at = timezone.now()
        sync_job.result_summary = summary
        sync_job.error_message = ""
        sync_job.save(update_fields=["status", "finished_at", "result_summary", "error_message", "updated_at"])
        log_event(sync_job.triggered_by, "POS_BRIDGE_SYNC_SUCCESS", "pos_bridge.PointSyncJob", str(sync_job.id), payload=summary)
        return sync_job

    def _mark_failure(self, sync_job: PointSyncJob, exc: Exception, *, source_exc: Exception | None = None) -> PointSyncJob:
        context = sanitize_sensitive_data(getattr(exc, "context", {}) or {})
        sync_job.status = PointSyncJob.STATUS_FAILED
        sync_job.finished_at = timezone.now()
        sync_job.error_message = str(exc)
        sync_job.result_summary = {**(sync_job.result_summary or {}), **source_error_metadata(source_exc or exc)}
        sync_job.artifacts = {**sync_job.artifacts, **context}
        sync_job.save(update_fields=["status", "finished_at", "error_message", "result_summary", "artifacts", "updated_at"])
        self.record_log(sync_job, PointExtractionLog.LEVEL_ERROR, str(exc), context=context)
        self.alert_service.emit_failure(job_id=sync_job.id, message=str(exc), context=context)
        return sync_job

    def run_waste_sync(self, *, start_date: date, end_date: date, branch_filter: str | None = None, triggered_by=None) -> PointSyncJob:
        parameters = {"start_date": start_date.isoformat(), "end_date": end_date.isoformat(), "branch_filter": branch_filter or ""}
        sync_job = self.create_job(job_type=PointSyncJob.JOB_TYPE_WASTE, triggered_by=triggered_by, parameters=parameters)
        self.record_log(sync_job, PointExtractionLog.LEVEL_INFO, "Inicio de sincronización Point mermas.", context=parameters)
        try:
            with point_account_session_lock(wait=True) as acquired:
                if not acquired:
                    raise ExtractionError("Point está ocupado con otra sincronización de cuenta.")
                lines = self.waste_extractor.extract(
                    start_date=start_date,
                    end_date=end_date,
                    branch_filter=branch_filter,
                )
                if not branch_filter:
                    lines = self._recover_omitted_waste_lines(start_date=start_date, end_date=end_date, lines=lines)
            summary = self.persist_waste_lines(sync_job, lines)
            return self._mark_success(sync_job, summary)
        except PosBridgeError as exc:
            return self._mark_failure(sync_job, exc)
        except Exception as exc:
            return self._mark_failure(sync_job, PersistenceError(f"Error no controlado en sync de mermas Point: {exc}"), source_exc=exc)

    def run_production_sync(self, *, start_date: date, end_date: date, branch_filter: str | None = None, triggered_by=None) -> PointSyncJob:
        parameters = {"start_date": start_date.isoformat(), "end_date": end_date.isoformat(), "branch_filter": branch_filter or ""}
        sync_job = self.create_job(job_type=PointSyncJob.JOB_TYPE_PRODUCTION, triggered_by=triggered_by, parameters=parameters)
        self.record_log(sync_job, PointExtractionLog.LEVEL_INFO, "Inicio de sincronización Point producción.", context=parameters)
        try:
            lines = self.production_extractor.extract(start_date=start_date, end_date=end_date, branch_filter=branch_filter)
            summary = self.persist_production_lines(sync_job, lines)
            return self._mark_success(sync_job, summary)
        except PosBridgeError as exc:
            return self._mark_failure(sync_job, exc)
        except Exception as exc:
            return self._mark_failure(sync_job, PersistenceError(f"Error no controlado en sync de producción Point: {exc}"), source_exc=exc)

    def run_transfer_sync(self, *, start_date: date, end_date: date, branch_filter: str | None = None,
        triggered_by=None, apply_inventory: bool = True, reload_snapshot: bool = False,
    ) -> PointSyncJob:
        parameters = {
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "branch_filter": branch_filter or "",
            "apply_inventory": apply_inventory,
        }
        if reload_snapshot:
            if apply_inventory:
                raise ValueError("El snapshot de recarga no escribe inventario.")
            parameters["reload_snapshot"] = True
        sync_job = self.create_job(job_type=PointSyncJob.JOB_TYPE_TRANSFERS, triggered_by=triggered_by, parameters=parameters)
        self.record_log(sync_job, PointExtractionLog.LEVEL_INFO, "Inicio de sincronización Point transferencias.", context=parameters)
        try:
            if reload_snapshot:
                with point_account_session_lock(wait=True, timeout_seconds=8) as acquired:
                    if not acquired:
                        raise PersistenceError("Point está atendiendo otra actualización. Reintenta en unos momentos.")
                    lines = self.transfer_extractor.extract_reload(
                        start_date=start_date, end_date=end_date, branch_filter=branch_filter,
                    )
            else:
                lines = self.transfer_extractor.extract(start_date=start_date, end_date=end_date, branch_filter=branch_filter)
            summary = self.persist_transfer_lines(sync_job, lines, apply_inventory=apply_inventory)
            return self._mark_success(sync_job, summary)
        except PosBridgeError as exc:
            return self._mark_failure(sync_job, exc)
        except Exception as exc:
            return self._mark_failure(sync_job, PersistenceError(f"Error no controlado en sync de transferencias Point: {exc}"))
