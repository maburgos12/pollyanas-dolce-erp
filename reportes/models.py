from __future__ import annotations

import hashlib
import json
from datetime import date, timedelta
from decimal import Decimal

from django.conf import settings
from django.core.exceptions import ValidationError
from django.db import models
from django.utils import timezone

from reportes.storage import inventory_audit_evidence_storage

from bonos_produccion.models import (
    AREA_ARMADO as _BONOS_AREA_ARMADO,
    AREA_EMBETUNADO as _BONOS_AREA_EMBETUNADO,
    AREA_HORNOS as _BONOS_AREA_HORNOS,
)


PRODUCT_INVENTORY_AUDIT_SUMMARY_KEYS = (
    "created",
    "updated",
    "unchanged",
    "reopened",
    "balanced",
    "exceptions",
    "source_incomplete",
)
PRODUCT_INVENTORY_AUDIT_ISSUE_REQUIRED_KEYS = frozenset({"code", "message"})
PRODUCT_INVENTORY_AUDIT_ISSUE_ALLOWED_KEYS = frozenset(
    {"code", "message", "branch_id", "product_id", "source_ids"}
)


def default_product_inventory_audit_summary() -> dict[str, int]:
    return {key: 0 for key in PRODUCT_INVENTORY_AUDIT_SUMMARY_KEYS}


def _is_non_negative_integer(value) -> bool:
    return type(value) is int and value >= 0


def _is_positive_integer_or_none(value) -> bool:
    return value is None or (type(value) is int and value > 0)


def _validate_product_inventory_audit_summary(summary) -> None:
    if not isinstance(summary, dict):
        raise ValidationError({"summary": "Debe ser un objeto."})
    if set(summary) != set(PRODUCT_INVENTORY_AUDIT_SUMMARY_KEYS):
        raise ValidationError(
            {"summary": "Debe contener exactamente los contadores conocidos."}
        )
    if not all(_is_non_negative_integer(value) for value in summary.values()):
        raise ValidationError(
            {"summary": "Cada contador debe ser un entero no negativo."}
        )


def _validate_product_inventory_audit_source_issues(source_issues) -> None:
    if not isinstance(source_issues, list):
        raise ValidationError({"source_issues": "Debe ser una lista."})
    for issue in source_issues:
        if not isinstance(issue, dict):
            raise ValidationError(
                {"source_issues": "Cada incidencia debe ser un objeto."}
            )
        keys = set(issue)
        if not PRODUCT_INVENTORY_AUDIT_ISSUE_REQUIRED_KEYS.issubset(keys):
            raise ValidationError(
                {"source_issues": "Cada incidencia requiere code y message."}
            )
        if not keys.issubset(PRODUCT_INVENTORY_AUDIT_ISSUE_ALLOWED_KEYS):
            raise ValidationError(
                {"source_issues": "La incidencia contiene campos desconocidos."}
            )
        if not isinstance(issue["code"], str) or not issue["code"].strip():
            raise ValidationError(
                {"source_issues": "code debe ser texto no vacío."}
            )
        if not isinstance(issue["message"], str) or not issue["message"].strip():
            raise ValidationError(
                {"source_issues": "message debe ser texto no vacío."}
            )
        for key in ("branch_id", "product_id"):
            if key in issue and not _is_positive_integer_or_none(issue[key]):
                raise ValidationError(
                    {"source_issues": f"{key} debe ser un entero positivo o null."}
                )
        source_ids = issue.get("source_ids", [])
        if not isinstance(source_ids, list) or not all(
            type(source_id) is int and source_id > 0 for source_id in source_ids
        ):
            raise ValidationError(
                {"source_issues": "source_ids debe ser una lista de enteros positivos."}
            )


def _validate_product_inventory_audit_issue_codes(issue_codes) -> None:
    if not isinstance(issue_codes, list) or not all(
        isinstance(code, str) and code.strip() for code in issue_codes
    ):
        raise ValidationError(
            {"issue_codes": "Debe ser una lista de códigos de texto no vacíos."}
        )


def _validate_product_inventory_audit_source_trace(source_trace) -> None:
    if not isinstance(source_trace, dict):
        raise ValidationError({"source_trace": "Debe ser un objeto."})


def _validate_inventory_audit_choice(*, field: str, value, allowed_values) -> None:
    if value not in allowed_values:
        raise ValidationError({field: "El estado seleccionado no es válido."})


class _NoBulkMutationQuerySet(models.QuerySet):
    _BULK_OPERATION_ERROR = (
        "Este registro no admite operaciones masivas; "
        "debe guardarse individualmente con validación."
    )

    def update(self, **kwargs):
        raise ValidationError(self._BULK_OPERATION_ERROR)

    def bulk_create(self, objs, **kwargs):
        raise ValidationError(self._BULK_OPERATION_ERROR)

    def bulk_update(self, objs, fields, batch_size=None):
        raise ValidationError(self._BULK_OPERATION_ERROR)


class CentroCosto(models.Model):
    TIPO_PRODUCCION = "PRODUCCION"
    TIPO_SUCURSAL = "SUCURSAL_VENTA"
    TIPO_CORPORATIVO = "CORPORATIVO"
    TIPO_LOGISTICA = "LOGISTICA"
    TIPO_CEDIS = "CEDIS"
    TIPO_CHOICES = [
        (TIPO_PRODUCCION, "Producción"),
        (TIPO_SUCURSAL, "Sucursal venta"),
        (TIPO_CORPORATIVO, "Corporativo"),
        (TIPO_LOGISTICA, "Logística"),
        (TIPO_CEDIS, "CEDIS"),
    ]

    codigo = models.CharField(max_length=40, unique=True, db_index=True)
    nombre = models.CharField(max_length=160)
    tipo = models.CharField(max_length=20, choices=TIPO_CHOICES, db_index=True)
    sucursal = models.ForeignKey(
        "core.Sucursal",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="centros_costo",
    )
    activo = models.BooleanField(default=True)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["tipo", "codigo"]
        verbose_name = "Centro de costo"
        verbose_name_plural = "Centros de costo"

    def __str__(self) -> str:
        return f"{self.codigo} - {self.nombre}"


class CategoriaGasto(models.Model):
    CAPA_FABRICACION = "FABRICACION"
    CAPA_SUCURSAL = "SUCURSAL"
    CAPA_EMPRESA = "EMPRESA"
    CAPA_CHOICES = [
        (CAPA_FABRICACION, "Fabricación"),
        (CAPA_SUCURSAL, "Sucursal"),
        (CAPA_EMPRESA, "Empresa"),
    ]

    BUCKET_MANO_OBRA = "MANO_OBRA_PROD"
    BUCKET_INDIRECTO = "INDIRECTO_PROD"
    BUCKET_EMPAQUE = "EMPAQUE_PROD"
    BUCKET_COMERCIAL = "COMERCIAL_SUCURSAL"
    BUCKET_CORPORATIVO = "CORPORATIVO"
    BUCKET_LOGISTICA = "LOGISTICA"
    BUCKET_OTRO = "OTRO"
    BUCKET_CHOICES = [
        (BUCKET_MANO_OBRA, "Mano de obra producción"),
        (BUCKET_INDIRECTO, "Indirecto producción"),
        (BUCKET_EMPAQUE, "Empaque producción"),
        (BUCKET_COMERCIAL, "Comercial sucursal"),
        (BUCKET_CORPORATIVO, "Corporativo"),
        (BUCKET_LOGISTICA, "Logística"),
        (BUCKET_OTRO, "Otro"),
    ]

    codigo = models.CharField(max_length=50, unique=True, db_index=True)
    nombre = models.CharField(max_length=160)
    capa_objetivo = models.CharField(max_length=20, choices=CAPA_CHOICES, db_index=True)
    bucket = models.CharField(max_length=30, choices=BUCKET_CHOICES, default=BUCKET_OTRO, db_index=True)
    impacta_costo_producto = models.BooleanField(default=False)
    impacta_contribucion_sucursal = models.BooleanField(default=False)
    impacta_utilidad_empresa = models.BooleanField(default=True)
    activo = models.BooleanField(default=True)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["codigo"]
        verbose_name = "Categoría de gasto"
        verbose_name_plural = "Categorías de gasto"

    def __str__(self) -> str:
        return f"{self.codigo} - {self.nombre}"


class ReglaAsignacionGasto(models.Model):
    BASE_NONE = "NONE"
    BASE_VENTAS = "VENTAS"
    BASE_UNIDADES = "UNIDADES"
    BASE_COSTO_MP = "COSTO_MP"
    BASE_CHOICES = [
        (BASE_NONE, "Sin reparto"),
        (BASE_VENTAS, "Por ventas"),
        (BASE_UNIDADES, "Por unidades"),
        (BASE_COSTO_MP, "Por costo MP"),
    ]

    nombre = models.CharField(max_length=160)
    categoria_gasto = models.ForeignKey(
        CategoriaGasto,
        on_delete=models.CASCADE,
        related_name="reglas_asignacion",
    )
    centro_costo = models.ForeignKey(
        CentroCosto,
        null=True,
        blank=True,
        on_delete=models.CASCADE,
        related_name="reglas_asignacion",
    )
    base_reparto = models.CharField(max_length=20, choices=BASE_CHOICES, default=BASE_NONE)
    activo = models.BooleanField(default=True)
    prioridad = models.PositiveIntegerField(default=100)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["prioridad", "id"]
        verbose_name = "Regla de asignación de gasto"
        verbose_name_plural = "Reglas de asignación de gasto"

    def __str__(self) -> str:
        return self.nombre


class GastoOperativoMensual(models.Model):
    TIPO_DATO_REAL = "REAL"
    TIPO_DATO_PRESUPUESTO = "PRESUPUESTO"
    TIPO_DATO_CHOICES = [
        (TIPO_DATO_REAL, "Real"),
        (TIPO_DATO_PRESUPUESTO, "Presupuesto"),
    ]

    FUENTE_MANUAL = "MANUAL"
    FUENTE_IMPORTADA = "IMPORTADA"
    FUENTE_CHOICES = [
        (FUENTE_MANUAL, "Manual"),
        (FUENTE_IMPORTADA, "Importada"),
    ]

    periodo = models.DateField(db_index=True)
    cobertura_mes_inicio = models.DateField(null=True, blank=True)
    cobertura_mes_fin = models.DateField(null=True, blank=True)
    servicio_desde = models.DateField(null=True, blank=True)
    servicio_hasta = models.DateField(null=True, blank=True)
    centro_costo = models.ForeignKey(
        CentroCosto,
        on_delete=models.PROTECT,
        related_name="gastos_mensuales",
    )
    categoria_gasto = models.ForeignKey(
        CategoriaGasto,
        on_delete=models.PROTECT,
        related_name="gastos_mensuales",
    )
    external_key = models.CharField(max_length=120, null=True, blank=True, unique=True, db_index=True)
    monto = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    tipo_dato = models.CharField(
        max_length=20,
        choices=TIPO_DATO_CHOICES,
        default=TIPO_DATO_REAL,
        db_index=True,
    )
    fuente = models.CharField(max_length=20, choices=FUENTE_CHOICES, default=FUENTE_MANUAL)
    comentario = models.TextField(blank=True, default="")
    cfdi_soporte = models.ForeignKey(
        "sat_client.CfdiDescargado", null=True, blank=True,
        on_delete=models.PROTECT, related_name="gastos_respaldados",
    )
    archivo_soporte = models.CharField(max_length=300, blank=True, default="")
    es_estimado = models.BooleanField(default=False)
    capturado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="gastos_operativos_capturados",
    )
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-periodo", "centro_costo__codigo", "categoria_gasto__codigo", "id"]
        verbose_name = "Gasto operativo mensual"
        verbose_name_plural = "Gastos operativos mensuales"
        indexes = [
            models.Index(fields=["periodo", "centro_costo"], name="rgasto_periodo_centro_idx"),
        ]
        constraints = [
            models.CheckConstraint(
                check=(
                    models.Q(cobertura_mes_inicio__isnull=True, cobertura_mes_fin__isnull=True)
                    | models.Q(
                        cobertura_mes_inicio__isnull=False, cobertura_mes_fin__isnull=False,
                        cobertura_mes_inicio__day=1, cobertura_mes_fin__day=1,
                        cobertura_mes_fin__gte=models.F("cobertura_mes_inicio"),
                    )
                ),
                name="gasto_cobertura_mensual_valida",
            ),
            models.CheckConstraint(
                check=(models.Q(servicio_desde__isnull=True, servicio_hasta__isnull=True)
                    | models.Q(servicio_desde__isnull=False, servicio_hasta__isnull=False,
                               servicio_hasta__gt=models.F("servicio_desde"))),
                name="gasto_periodo_servicio_valido",
            ),
        ]

    def clean(self):
        super().clean()
        desde, hasta = self.servicio_desde, self.servicio_hasta
        if (desde is None) != (hasta is None) or (desde is not None and hasta <= desde):
            raise ValidationError("El periodo del servicio requiere ambas fechas y una duración positiva.")
        inicio, fin = self.cobertura_mes_inicio, self.cobertura_mes_fin
        if inicio is None and fin is None:
            return
        if inicio is None or fin is None or inicio.day != 1 or fin.day != 1 or inicio > fin:
            raise ValidationError(
                "La cobertura requiere inicio y fin en el primer día del mes, en orden cronológico."
            )

    def __str__(self) -> str:
        return f"{self.periodo:%Y-%m} · {self.centro_costo.codigo} · {self.categoria_gasto.codigo}"


class CargaGastoOperativoArchivo(models.Model):
    STATUS_PENDING = "PENDING"
    STATUS_PROCESSING = "PROCESSING"
    STATUS_SUCCESS = "SUCCESS"
    STATUS_ERROR = "ERROR"
    STATUS_DUPLICATE = "DUPLICATE"
    STATUS_CHOICES = [
        (STATUS_PENDING, "Pendiente"),
        (STATUS_PROCESSING, "Procesando"),
        (STATUS_SUCCESS, "Exitosa"),
        (STATUS_ERROR, "Error"),
        (STATUS_DUPLICATE, "Duplicada"),
    ]

    SOURCE_WEB = "WEB"
    SOURCE_DROPBOX = "DROPBOX"
    SOURCE_COMMAND = "COMMAND"
    SOURCE_CHOICES = [
        (SOURCE_WEB, "Web"),
        (SOURCE_DROPBOX, "Carpeta monitoreada"),
        (SOURCE_COMMAND, "Comando"),
    ]

    original_filename = models.CharField(max_length=255, db_index=True)
    stored_file_path = models.CharField(max_length=500, unique=True)
    file_hash = models.CharField(max_length=64, db_index=True)
    file_size_bytes = models.PositiveBigIntegerField(default=0)
    source_channel = models.CharField(max_length=20, choices=SOURCE_CHOICES, default=SOURCE_WEB, db_index=True)
    status = models.CharField(max_length=20, choices=STATUS_CHOICES, default=STATUS_PENDING, db_index=True)
    target_year = models.PositiveSmallIntegerField(default=2026)
    uploaded_by = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="cargas_gasto_operativo",
    )
    uploaded_at = models.DateTimeField(default=timezone.now, db_index=True)
    processed_at = models.DateTimeField(null=True, blank=True)
    processed_rows = models.PositiveIntegerField(default=0)
    loaded_rows = models.PositiveIntegerField(default=0)
    created_rows = models.PositiveIntegerField(default=0)
    updated_rows = models.PositiveIntegerField(default=0)
    skipped_rows = models.PositiveIntegerField(default=0)
    project_refresh_count = models.PositiveIntegerField(default=0)
    affected_branches = models.JSONField(default=list, blank=True)
    covered_periods = models.JSONField(default=list, blank=True)
    error_log = models.JSONField(default=list, blank=True)
    summary = models.JSONField(default=dict, blank=True)
    metadata = models.JSONField(default=dict, blank=True)
    created_at = models.DateTimeField(default=timezone.now)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-uploaded_at", "-id"]
        verbose_name = "Carga de gasto operativo"
        verbose_name_plural = "Cargas de gasto operativo"
        indexes = [
            models.Index(fields=["status", "uploaded_at"], name="rgopexload_status_uploaded_idx"),
            models.Index(fields=["file_hash", "status"], name="rgopexload_hash_status_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.original_filename} [{self.status}]"


class CierreManoObraMensual(models.Model):
    """Revisión aprobada, con sus fuentes; nunca reemplaza nómina o costos MP."""

    periodo = models.DateField(db_index=True)
    revision = models.PositiveIntegerField()
    fingerprint = models.CharField(max_length=64)
    resultado = models.JSONField()
    aprobado_por = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.PROTECT)
    aprobado_en = models.DateTimeField(default=timezone.now)

    class Meta:
        ordering = ['-periodo', '-revision']
        constraints = [models.UniqueConstraint(fields=['periodo', 'revision'], name='mo_mes_revision_unica')]


class ProductoCostoOperativoMensual(models.Model):
    periodo = models.DateField(db_index=True)
    receta = models.ForeignKey(
        "recetas.Receta",
        on_delete=models.CASCADE,
        related_name="costos_operativos_mensuales",
    )
    unidades_base = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    venta_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    asp = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    costo_mp_unit = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    mano_obra_prod_unit = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    indirecto_prod_unit = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    empaque_prod_unit = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    costo_fabricacion_unit = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-periodo", "receta__nombre"]
        verbose_name = "Costo operativo mensual por producto"
        verbose_name_plural = "Costos operativos mensuales por producto"
        unique_together = [("periodo", "receta")]

    def __str__(self) -> str:
        return f"{self.periodo:%Y-%m} · {self.receta.nombre}"


class ProductoSucursalContribucionMensual(models.Model):
    periodo = models.DateField(db_index=True)
    receta = models.ForeignKey(
        "recetas.Receta",
        on_delete=models.CASCADE,
        related_name="contribuciones_mensuales",
    )
    sucursal = models.ForeignKey(
        "core.Sucursal",
        on_delete=models.CASCADE,
        related_name="contribuciones_producto_mensuales",
    )
    unidades_vendidas = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    venta_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    asp = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    costo_producto_unit = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    costo_producto_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    gasto_comercial_unit = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    gasto_comercial_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    contribucion_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    contribucion_unit = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    margen_contribucion_pct = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-periodo", "sucursal__codigo", "receta__nombre"]
        verbose_name = "Contribución mensual por producto y sucursal"
        verbose_name_plural = "Contribuciones mensuales por producto y sucursal"
        unique_together = [("periodo", "receta", "sucursal")]

    def __str__(self) -> str:
        return f"{self.periodo:%Y-%m} · {self.sucursal.codigo} · {self.receta.nombre}"


class EmpresaResultadoMensual(models.Model):
    periodo = models.DateField(unique=True, db_index=True)
    venta_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    costo_materia_prima_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    costo_reventa_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    mano_obra_prod_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    indirecto_prod_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    empaque_prod_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    costo_fabricacion_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    margen_bruto_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    gasto_comercial_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    contribucion_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    gasto_corporativo_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    utilidad_operativa_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-periodo"]
        verbose_name = "Resultado mensual empresa"
        verbose_name_plural = "Resultados mensuales empresa"

    def __str__(self) -> str:
        return f"{self.periodo:%Y-%m}"


class ProductBusinessRule(models.Model):
    CLASSIFICATION_REVENTA = "REVENTA"
    CLASSIFICATION_ACCESORIO = "ACCESORIO"
    CLASSIFICATION_SERVICIO = "SERVICIO"
    CLASSIFICATION_FABRICADO = "FABRICADO"
    CLASSIFICATION_CHOICES = [
        (CLASSIFICATION_REVENTA, "Reventa"),
        (CLASSIFICATION_ACCESORIO, "Accesorio"),
        (CLASSIFICATION_SERVICIO, "Servicio"),
        (CLASSIFICATION_FABRICADO, "Fabricado"),
    ]

    product_name = models.CharField(max_length=255, unique=True, db_index=True)
    normalized_name = models.CharField(max_length=255, unique=True, db_index=True, editable=False)
    classification = models.CharField(max_length=20, choices=CLASSIFICATION_CHOICES, db_index=True)
    is_fixed = models.BooleanField(default=True, db_index=True)
    created_at = models.DateTimeField(default=timezone.now)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["product_name"]
        verbose_name = "Regla de negocio por producto"
        verbose_name_plural = "Reglas de negocio por producto"

    @staticmethod
    def normalize_product_name(product_name: str) -> str:
        return (product_name or "").strip().upper()

    def save(self, *args, **kwargs):
        self.normalized_name = self.normalize_product_name(self.product_name)
        update_fields = kwargs.get("update_fields")
        if update_fields is not None:
            updated = set(update_fields)
            updated.add("normalized_name")
            kwargs["update_fields"] = list(updated)
        super().save(*args, **kwargs)

    def __str__(self) -> str:
        fixed = "fija" if self.is_fixed else "contextual"
        return f"{self.product_name} · {self.classification} · {fixed}"


class ConfirmacionOperacionSucursal(models.Model):
    sucursal = models.ForeignKey("core.Sucursal", on_delete=models.PROTECT)
    fecha = models.DateField(db_index=True)
    cerrada = models.BooleanField()
    sin_ventas_confirmado = models.BooleanField(default=False)
    autor = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.PROTECT)
    creada_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=("fecha", "sucursal"), name="reportes_confirmacion_operacion_dia_uniq"),
        ]


class CorteOficialDiario(models.Model):
    corte_date = models.DateField(unique=True, db_index=True)
    total_amount = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    total_tickets = models.PositiveIntegerField(default=0)
    avg_ticket = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    contado_amount = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    credito_amount = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    discounts_amount = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    new_customers = models.PositiveIntegerField(default=0)
    branch_scope = models.CharField(max_length=120, blank=True, default="Todas las sucursales")
    source_label = models.CharField(max_length=120, blank=True, default="Corte oficial diario")
    evidence_path = models.CharField(max_length=500, blank=True, default="")
    notes = models.TextField(blank=True, default="")
    metadata = models.JSONField(default=dict, blank=True)
    created_at = models.DateTimeField(default=timezone.now)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-corte_date"]
        verbose_name = "Corte oficial diario"
        verbose_name_plural = "Cortes oficiales diarios"

    def __str__(self) -> str:
        return f"{self.corte_date:%Y-%m-%d} · {self.total_amount}"


class ProductoPricingDecisionMensual(models.Model):
    ACCION_DEFENDER = "DEFENDER"
    ACCION_PROMOVER = "PROMOVER"
    ACCION_CORREGIR_COSTO = "CORREGIR_COSTO"
    ACCION_SUBIR_PRECIO = "SUBIR_PRECIO"
    ACCION_GANCHO = "GANCHO"
    ACCION_REFORMULAR = "REFORMULAR"
    ACCION_CHOICES = [
        (ACCION_DEFENDER, "Defender"),
        (ACCION_PROMOVER, "Promover"),
        (ACCION_CORREGIR_COSTO, "Corregir costo"),
        (ACCION_SUBIR_PRECIO, "Subir precio"),
        (ACCION_GANCHO, "Gancho"),
        (ACCION_REFORMULAR, "Reformular"),
    ]

    periodo = models.DateField(db_index=True)
    receta = models.ForeignKey(
        "recetas.Receta",
        on_delete=models.CASCADE,
        related_name="pricing_decisions_mensuales",
    )
    asp_actual = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    costo_fabricacion_unit = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    contribucion_unit = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    margen_bruto_pct = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    margen_contribucion_pct = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    precio_objetivo_bruto = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    precio_objetivo_contribucion = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    gap_precio = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    impacto_estimado = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    accion_sugerida = models.CharField(max_length=20, choices=ACCION_CHOICES, default=ACCION_DEFENDER, db_index=True)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-periodo", "accion_sugerida", "-impacto_estimado", "receta__nombre"]
        verbose_name = "Decisión mensual de pricing"
        verbose_name_plural = "Decisiones mensuales de pricing"
        unique_together = [("periodo", "receta")]

    def __str__(self) -> str:
        return f"{self.periodo:%Y-%m} · {self.receta.nombre} · {self.accion_sugerida}"


class InsumoCostoHistoricoMensual(models.Model):
    METODO_PROMEDIO_MENSUAL = "MONTHLY_WEIGHTED"
    METODO_ARRASTRE = "ROLLED_FORWARD"
    METODO_POINT_EXISTENCIA = "POINT_EXISTENCIA"
    METODO_EQUIVALENCIA = "ALIAS_RULE"
    METODO_SIGUIENTE = "NEXT_KNOWN"
    METODO_CHOICES = [
        (METODO_PROMEDIO_MENSUAL, "Promedio ponderado mensual"),
        (METODO_ARRASTRE, "Arrastre último costo"),
        (METODO_POINT_EXISTENCIA, "Costo Point existencia"),
        (METODO_EQUIVALENCIA, "Equivalencia histórica"),
        (METODO_SIGUIENTE, "Primer costo posterior"),
    ]

    periodo = models.DateField(db_index=True)
    insumo = models.ForeignKey(
        "maestros.Insumo",
        on_delete=models.CASCADE,
        related_name="costos_historicos_mensuales",
    )
    costo_unitario = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    metodo = models.CharField(max_length=30, choices=METODO_CHOICES, db_index=True)
    source_date = models.DateField(null=True, blank=True)
    sample_count = models.PositiveIntegerField(default=0)
    weighted_quantity = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-periodo", "insumo__nombre"]
        verbose_name = "Costo histórico mensual de insumo"
        verbose_name_plural = "Costos históricos mensuales de insumos"
        unique_together = [("periodo", "insumo")]

    def __str__(self) -> str:
        return f"{self.periodo:%Y-%m} · {self.insumo.nombre}"


class ReglaCostoHistoricoInsumo(models.Model):
    METODO_EQUIVALENCIA = "ALIAS_INSUMO"
    METODO_SIGUIENTE = "NEXT_KNOWN_COST"
    METODO_CHOICES = [
        (METODO_EQUIVALENCIA, "Equivalencia con otro insumo"),
        (METODO_SIGUIENTE, "Usar primer costo posterior"),
    ]

    insumo_origen = models.ForeignKey(
        "maestros.Insumo",
        on_delete=models.CASCADE,
        related_name="reglas_costo_historico_origen",
    )
    metodo = models.CharField(max_length=30, choices=METODO_CHOICES, db_index=True)
    insumo_referencia = models.ForeignKey(
        "maestros.Insumo",
        null=True,
        blank=True,
        on_delete=models.CASCADE,
        related_name="reglas_costo_historico_referencia",
    )
    prioridad = models.PositiveIntegerField(default=100)
    activo = models.BooleanField(default=True)
    notas = models.TextField(blank=True, default="")
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["prioridad", "id"]
        verbose_name = "Regla de costo histórico por insumo"
        verbose_name_plural = "Reglas de costo histórico por insumo"
        unique_together = [("insumo_origen", "metodo", "insumo_referencia")]

    def __str__(self) -> str:
        referencia = self.insumo_referencia.nombre if self.insumo_referencia_id else "mismo insumo"
        return f"{self.insumo_origen.nombre} · {self.metodo} · {referencia}"


class RecetaCostoHistoricoMensual(models.Model):
    periodo = models.DateField(db_index=True)
    receta = models.ForeignKey(
        "recetas.Receta",
        on_delete=models.CASCADE,
        related_name="costos_historicos_mensuales",
    )
    costo_total = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    costo_por_unidad_rendimiento = models.DecimalField(max_digits=18, decimal_places=6, null=True, blank=True)
    lineas_costeadas = models.PositiveIntegerField(default=0)
    lineas_totales = models.PositiveIntegerField(default=0)
    coverage_pct = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-periodo", "receta__nombre"]
        verbose_name = "Costo histórico mensual de receta"
        verbose_name_plural = "Costos históricos mensuales de recetas"
        unique_together = [("periodo", "receta")]

    def __str__(self) -> str:
        return f"{self.periodo:%Y-%m} · {self.receta.nombre}"


class ProductoReventaCosto(models.Model):
    FUENTE_POINT_ALMACEN = "POINT_ALMACEN"
    FUENTE_POINT_HISTORIAL = "POINT_PRODUCT_HISTORY"
    FUENTE_MANUAL = "MANUAL"
    FUENTE_CHOICES = [
        (FUENTE_POINT_ALMACEN, "Point ALMACEN"),
        (FUENTE_POINT_HISTORIAL, "Historial producto Point"),
        (FUENTE_MANUAL, "Manual"),
    ]

    producto_point = models.ForeignKey(
        "pos_bridge.PointProduct",
        on_delete=models.CASCADE,
        related_name="costos_reventa",
    )
    costo_unitario = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    fecha_vigencia = models.DateField(db_index=True)
    fuente = models.CharField(max_length=40, choices=FUENTE_CHOICES, default=FUENTE_POINT_ALMACEN, db_index=True)
    proveedor_nombre = models.CharField(max_length=255, blank=True, default="")
    unidad = models.CharField(max_length=40, blank=True, default="")
    cantidad_snapshot = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    source_hash = models.CharField(max_length=64, unique=True, db_index=True)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha_vigencia", "producto_point__name"]
        verbose_name = "Costo de producto de reventa"
        verbose_name_plural = "Costos de productos de reventa"
        indexes = [
            models.Index(fields=["producto_point", "fecha_vigencia"]),
        ]

    def __str__(self) -> str:
        return f"{self.producto_point.name} · {self.fecha_vigencia:%Y-%m-%d} · {self.costo_unitario}"


class ProductoReventaCostoHistoricoMensual(models.Model):
    METODO_PROMEDIO_MENSUAL = "MONTHLY_WEIGHTED"
    METODO_ARRASTRE = "ROLLED_FORWARD"
    METODO_POINT_ALMACEN = "POINT_ALMACEN"
    METODO_CHOICES = [
        (METODO_PROMEDIO_MENSUAL, "Promedio ponderado mensual"),
        (METODO_ARRASTRE, "Arrastre último costo"),
        (METODO_POINT_ALMACEN, "Costo Point ALMACEN"),
    ]

    periodo = models.DateField(db_index=True)
    producto_point = models.ForeignKey(
        "pos_bridge.PointProduct",
        on_delete=models.CASCADE,
        related_name="costos_reventa_historicos_mensuales",
    )
    costo_promedio = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    metodo = models.CharField(max_length=30, choices=METODO_CHOICES, default=METODO_PROMEDIO_MENSUAL, db_index=True)
    source_date = models.DateField(null=True, blank=True)
    sample_count = models.PositiveIntegerField(default=0)
    weighted_quantity = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-periodo", "producto_point__name"]
        verbose_name = "Costo histórico mensual de producto de reventa"
        verbose_name_plural = "Costos históricos mensuales de productos de reventa"
        unique_together = [("periodo", "producto_point")]

    def __str__(self) -> str:
        return f"{self.periodo:%Y-%m} · {self.producto_point.name}"


class PresupuestoImport(models.Model):
    TIPO_GENERAL = "GENERAL"
    TIPO_DETALLE = "DETALLE"
    TIPO_CHOICES = [
        (TIPO_GENERAL, "General consolidado"),
        (TIPO_DETALLE, "Detalle confiable"),
    ]

    tipo = models.CharField(max_length=20, choices=TIPO_CHOICES, default=TIPO_GENERAL, db_index=True)
    fuente_nombre = models.CharField(max_length=220, db_index=True)
    archivo_ruta = models.CharField(max_length=500)
    archivo_hash = models.CharField(max_length=64, db_index=True)
    sheet_name = models.CharField(max_length=120, default="GENERAL")
    titulo = models.CharField(max_length=220, blank=True, default="")
    metadata = models.JSONField(default=dict, blank=True)
    created_at = models.DateTimeField(default=timezone.now)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-created_at", "fuente_nombre"]
        verbose_name = "Importación de presupuesto"
        verbose_name_plural = "Importaciones de presupuesto"
        unique_together = [("tipo", "fuente_nombre", "sheet_name")]

    def __str__(self) -> str:
        return f"{self.fuente_nombre} · {self.sheet_name}"


class PresupuestoLineaMensual(models.Model):
    AUDIT_PENDING = "PENDING"
    AUDIT_OK = "OK"
    AUDIT_DEVIATION = "DESVIACION"
    AUDIT_BAD_FORMULA = "MALA_FORMULA"
    AUDIT_MISSING_DETAIL = "SIN_SOPORTE_DETALLE"
    AUDIT_EXCLUDED_TOTAL = "EXCLUIDO_TOTALIZADOR"
    AUDIT_EXCLUDED_EXTRA = "EXCLUIDO_EXTRAORDINARIO"
    AUDIT_EXCLUDED_DUPLICATE = "EXCLUIDO_DUPLICADO"
    AUDIT_CHOICES = [
        (AUDIT_PENDING, "Pendiente"),
        (AUDIT_OK, "OK"),
        (AUDIT_DEVIATION, "Desviación"),
        (AUDIT_BAD_FORMULA, "Mala fórmula"),
        (AUDIT_MISSING_DETAIL, "Sin soporte detalle"),
        (AUDIT_EXCLUDED_TOTAL, "Excluido totalizador"),
        (AUDIT_EXCLUDED_EXTRA, "Excluido extraordinario"),
        (AUDIT_EXCLUDED_DUPLICATE, "Excluido duplicado"),
    ]

    importacion = models.ForeignKey(
        PresupuestoImport,
        on_delete=models.CASCADE,
        related_name="lineas_mensuales",
    )
    external_key = models.CharField(max_length=180, unique=True, db_index=True)
    period = models.DateField(db_index=True)
    account_code = models.CharField(max_length=80, blank=True, default="")
    concept = models.CharField(max_length=220, db_index=True)
    annual_budget = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    annual_actual = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    annual_variance = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    monthly_budget = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    monthly_actual = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    monthly_variance = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    row_index = models.PositiveIntegerField(default=0)
    audit_status = models.CharField(max_length=30, choices=AUDIT_CHOICES, default=AUDIT_PENDING, db_index=True)
    audit_source = models.CharField(max_length=60, blank=True, default="")
    metadata = models.JSONField(default=dict, blank=True)
    created_at = models.DateTimeField(default=timezone.now)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-period", "concept", "row_index"]
        verbose_name = "Línea mensual de presupuesto"
        verbose_name_plural = "Líneas mensuales de presupuesto"
        indexes = [
            models.Index(fields=["period", "concept"], name="rpresu_period_concept_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.period:%Y-%m} · {self.concept}"


class PresupuestoResumenMensual(models.Model):
    TIPO_GLOBAL = "GLOBAL"
    TIPO_FUENTE = "FUENTE"
    TIPO_CHOICES = [
        (TIPO_GLOBAL, "Global"),
        (TIPO_FUENTE, "Por fuente"),
    ]

    period = models.DateField(db_index=True)
    tipo = models.CharField(max_length=20, choices=TIPO_CHOICES, db_index=True)
    fuente_nombre = models.CharField(max_length=220, blank=True, default="", db_index=True)
    total_budget = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    total_actual = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    total_variance = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    line_count = models.PositiveIntegerField(default=0)
    metadata = models.JSONField(default=dict, blank=True)
    created_at = models.DateTimeField(default=timezone.now)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-period", "tipo", "fuente_nombre"]
        verbose_name = "Resumen mensual de presupuesto"
        verbose_name_plural = "Resumenes mensuales de presupuesto"
        unique_together = [("period", "tipo", "fuente_nombre")]

    def __str__(self) -> str:
        label = self.fuente_nombre or "GLOBAL"
        return f"{self.period:%Y-%m} · {label}"


class AreaPresupuesto(models.Model):
    nombre = models.CharField(max_length=100, unique=True)
    codigo = models.SlugField(max_length=50, unique=True)
    orden = models.PositiveSmallIntegerField(default=0)
    activa = models.BooleanField(default=True)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["orden", "nombre"]
        verbose_name = "Área de presupuesto"
        verbose_name_plural = "Áreas de presupuesto"

    def __str__(self) -> str:
        return self.nombre


class RubroPresupuesto(models.Model):
    TIPO_INGRESO = "INGRESO"
    TIPO_EGRESO = "EGRESO"
    TIPO_COSTO = "COSTO"
    TIPO_CAPEX = "CAPEX"
    TIPO_CHOICES = [
        (TIPO_INGRESO, "Ingreso"),
        (TIPO_EGRESO, "Egreso"),
        (TIPO_COSTO, "Costo"),
        (TIPO_CAPEX, "Capex"),
    ]

    area = models.ForeignKey(
        AreaPresupuesto,
        on_delete=models.PROTECT,
        related_name="rubros",
    )
    concepto = models.CharField(max_length=200)
    codigo_cuenta = models.CharField(max_length=50, blank=True, default="")
    tipo = models.CharField(max_length=20, choices=TIPO_CHOICES, db_index=True)
    sucursal = models.ForeignKey(
        "core.Sucursal",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="rubros_presupuesto",
    )
    activo = models.BooleanField(default=True)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["area__orden", "area__nombre", "concepto", "sucursal__codigo"]
        verbose_name = "Rubro de presupuesto"
        verbose_name_plural = "Rubros de presupuesto"
        indexes = [
            models.Index(fields=["area", "tipo"], name="rubro_presu_area_tipo_idx"),
            models.Index(fields=["codigo_cuenta"], name="rubro_presu_cuenta_idx"),
        ]
        constraints = [
            models.UniqueConstraint(
                fields=["area", "concepto", "codigo_cuenta", "sucursal"],
                name="uniq_rubro_presu_area_concept_suc",
            )
        ]

    def __str__(self) -> str:
        branch = f" · {self.sucursal.codigo}" if self.sucursal_id else ""
        return f"{self.area.codigo} · {self.concepto}{branch}"


class LineaPresupuestoMensual(models.Model):
    VERSION_ORIGINAL = "ORIGINAL"
    VERSION_REVISADO = "REVISADO"
    VERSION_CHOICES = [
        (VERSION_ORIGINAL, "Original"),
        (VERSION_REVISADO, "Revisado"),
    ]

    rubro = models.ForeignKey(
        RubroPresupuesto,
        on_delete=models.PROTECT,
        related_name="lineas_mensuales",
    )
    periodo = models.DateField(db_index=True)
    version = models.CharField(max_length=20, choices=VERSION_CHOICES, default=VERSION_ORIGINAL, db_index=True)
    monto_presupuesto = models.DecimalField(max_digits=14, decimal_places=2, default=0)
    monto_real = models.DecimalField(max_digits=14, decimal_places=2, null=True, blank=True)
    fuente_real = models.CharField(max_length=100, blank=True, default="")
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-periodo", "rubro__area__orden", "rubro__concepto"]
        verbose_name = "Línea de presupuesto mensual"
        verbose_name_plural = "Líneas de presupuesto mensual"
        unique_together = [("rubro", "periodo", "version")]
        indexes = [
            models.Index(fields=["periodo", "version"], name="linea_presu_period_ver_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.periodo:%Y-%m} · {self.rubro.concepto} · {self.version}"


class AreaPresupuestoResponsable(models.Model):
    """Usuaria responsable de capturar el gasto real de un área del presupuesto.

    Da acceso a la pantalla de captura SOLO para su(s) área(s); únicamente los
    perfiles con gestión del módulo de reportes pueden capturar todas las áreas.
    """

    area = models.ForeignKey(
        AreaPresupuesto,
        on_delete=models.CASCADE,
        related_name="responsables",
    )
    usuario = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="areas_presupuesto",
    )
    puede_capturar = models.BooleanField(default=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = "Responsable de área de presupuesto"
        verbose_name_plural = "Responsables de área de presupuesto"
        constraints = [
            models.UniqueConstraint(fields=["area", "usuario"], name="uniq_area_presu_responsable")
        ]

    def __str__(self) -> str:
        return f"{self.usuario} → {self.area.nombre}"


class ReglaFuenteRubro(models.Model):
    """Mapea un rubro de presupuesto a la fuente ERP que llena su monto real.

    Un rubro puede tener varias reglas (se suman con su signo). Un rubro sin
    regla activa se captura manualmente; el tipo MANUAL marca explícitamente
    "nunca automatizar".
    """

    FUENTE_GASTO_OPERATIVO = "GASTO_OPERATIVO"
    FUENTE_OBLIGACION_GASTO = "OBLIGACION_GASTO"
    FUENTE_NOMINA = "NOMINA"
    FUENTE_NOMINA_CONCEPTO = "NOMINA_CONCEPTO"
    FUENTE_BONO_PRODUCCION = "BONO_PRODUCCION"
    FUENTE_BONO_VENTAS = "BONO_VENTAS"
    FUENTE_VENTA_POS = "VENTA_POS"
    FUENTE_CONSUMO_MP = "CONSUMO_MP"
    FUENTE_MANTENIMIENTO_UNIDAD = "MANTENIMIENTO_UNIDAD"
    FUENTE_COMBUSTIBLE_UNIDAD = "COMBUSTIBLE_UNIDAD"
    FUENTE_MANTENIMIENTO_EQUIPO = "MANTENIMIENTO_EQUIPO"
    FUENTE_COSTO_REVENTA = "COSTO_REVENTA"
    FUENTE_MERMA_PRODUCTO = "MERMA_PRODUCTO"
    FUENTE_ISN_CFDI = "ISN_CFDI"
    FUENTE_MANUAL = "MANUAL"
    FUENTE_CHOICES = [
        (FUENTE_GASTO_OPERATIVO, "Gasto operativo mensual"),
        (FUENTE_OBLIGACION_GASTO, "Obligaciones de gasto por rubro"),
        (FUENTE_NOMINA, "Nómina RRHH"),
        (FUENTE_NOMINA_CONCEPTO, "Concepto de nómina RRHH"),
        (FUENTE_BONO_PRODUCCION, "Bonos producción"),
        (FUENTE_BONO_VENTAS, "Bonos ventas"),
        (FUENTE_VENTA_POS, "Ventas POS Point"),
        (FUENTE_CONSUMO_MP, "Consumo materia prima"),
        (FUENTE_MANTENIMIENTO_UNIDAD, "Mantenimiento de unidad vehicular"),
        (FUENTE_COMBUSTIBLE_UNIDAD, "Combustible de unidad vehicular"),
        (FUENTE_MANTENIMIENTO_EQUIPO, "Mantenimiento de equipos (activos)"),
        (FUENTE_COSTO_REVENTA, "Costo de reventa de complementos"),
        (FUENTE_MERMA_PRODUCTO, "Merma física de producto (módulo mermas)"),
        (FUENTE_ISN_CFDI, "ISN desde CFDI estatal"),
        (FUENTE_MANUAL, "Captura manual"),
    ]

    ORIGEN_SEED = "SEED"
    ORIGEN_ADMIN = "ADMIN"
    ORIGEN_CHOICES = [
        (ORIGEN_SEED, "Seed automático"),
        (ORIGEN_ADMIN, "Ajuste manual"),
    ]

    MODO_CANONICA = "CANONICA"
    MODO_CONTROL = "CONTROL"
    MODO_DISTRIBUCION = "DISTRIBUCION"
    MODO_CHOICES = [
        (MODO_CANONICA, "Fuente canónica"),
        (MODO_CONTROL, "Espejo de control (no sumable)"),
        (MODO_DISTRIBUCION, "Distribución porcentual"),
    ]

    rubro = models.ForeignKey(
        RubroPresupuesto,
        on_delete=models.CASCADE,
        related_name="reglas_fuente",
    )
    tipo_fuente = models.CharField(max_length=30, choices=FUENTE_CHOICES, db_index=True)
    categoria_gasto = models.ForeignKey(
        CategoriaGasto,
        null=True,
        blank=True,
        on_delete=models.PROTECT,
        related_name="reglas_fuente_rubro",
        help_text="Para GASTO_OPERATIVO: categoría a agregar.",
    )
    centro_costo = models.ForeignKey(
        CentroCosto,
        null=True,
        blank=True,
        on_delete=models.PROTECT,
        related_name="reglas_fuente_rubro",
        help_text="Para GASTO_OPERATIVO: centro explícito (si no, se usa la sucursal).",
    )
    sucursal = models.ForeignKey(
        "core.Sucursal",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="reglas_fuente_rubro",
        help_text="Dimensión sucursal; si es nula se usa la del rubro.",
    )
    filtros = models.JSONField(
        default=dict,
        blank=True,
        help_text=(
            'Parámetros por fuente, p.ej. {"departamento": "VENTAS", '
            '"campo_monto": "salario_base", "categoria_pos": "BOLLO", '
            '"producto_pos": "CHOCOLATE", "centro_tipo": "CORPORATIVO"}'
        ),
    )
    signo = models.SmallIntegerField(default=1)
    activa = models.BooleanField(default=True)
    modo_asignacion = models.CharField(
        max_length=20,
        choices=MODO_CHOICES,
        default=MODO_CANONICA,
        db_index=True,
    )
    clave_fuente = models.CharField(
        max_length=64,
        blank=True,
        default="",
        db_index=True,
        editable=False,
        help_text="Huella estable del origen económico para impedir doble conteo.",
    )
    origen = models.CharField(max_length=10, choices=ORIGEN_CHOICES, default=ORIGEN_ADMIN, db_index=True)
    notas = models.CharField(max_length=200, blank=True, default="")
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["rubro__area__orden", "rubro__concepto", "tipo_fuente"]
        verbose_name = "Regla de fuente de rubro"
        verbose_name_plural = "Reglas de fuente de rubro"
        indexes = [
            models.Index(fields=["rubro", "tipo_fuente"], name="regla_fuente_rubro_tipo_idx"),
        ]
        constraints = [
            models.CheckConstraint(
                check=models.Q(signo__in=(1, -1)),
                name="regla_fuente_rubro_signo_valido",
            ),
            models.UniqueConstraint(
                fields=["clave_fuente"],
                condition=(
                    models.Q(activa=True, modo_asignacion="CANONICA")
                    & ~models.Q(clave_fuente="")
                ),
                name="uniq_fuente_canonica_presupuesto",
            ),
        ]

    def __str__(self) -> str:
        return f"{self.rubro} ← {self.tipo_fuente}"

    def sucursal_efectiva(self):
        return self.sucursal or self.rubro.sucursal

    def errores_contrato_corporativo_isn(self) -> list[str]:
        """Dimensiones prohibidas para la fuente fiscal corporativa de ISN."""
        if self.tipo_fuente != self.FUENTE_ISN_CFDI:
            return []
        errores = []
        if self.rubro_id and self.rubro.sucursal_id is not None:
            errores.append("rubro.sucursal")
        if self.sucursal_id is not None:
            errores.append("regla.sucursal")
        if self.categoria_gasto_id is not None:
            errores.append("categoria_gasto")
        if self.centro_costo_id is not None:
            errores.append("centro_costo")
        if self.filtros:
            errores.append("filtros")
        if self.modo_asignacion != self.MODO_CANONICA:
            errores.append("modo_asignacion debe ser CANONICA")
        return errores

    def calcular_clave_fuente(self) -> str:
        if not self.activa or self.tipo_fuente == self.FUENTE_MANUAL:
            return ""
        if self.tipo_fuente == self.FUENTE_ISN_CFDI:
            # Un expediente aplicado es un total corporativo único. Su identidad
            # nunca depende del rubro ni de dimensiones que una escritura directa
            # pudiera haber agregado sin ejecutar full_clean().
            return hashlib.sha256(b"ISN_CFDI:CORPORATIVO").hexdigest()
        filtros = dict(self.filtros or {})
        filtros.pop("porcentaje", None)
        filtros.pop("desde", None)
        filtros_identidad = {
            self.FUENTE_GASTO_OPERATIVO: {"centro_tipo", "cuenta_alce"},
            self.FUENTE_OBLIGACION_GASTO: set(),
            self.FUENTE_NOMINA: {"campo_monto", "departamento"},
            self.FUENTE_NOMINA_CONCEPTO: {
                "tipo_concepto", "codigos_concepto", "departamentos"
            },
            self.FUENTE_BONO_PRODUCCION: {"campo_monto"},
            self.FUENTE_BONO_VENTAS: {"campo_monto"},
            self.FUENTE_VENTA_POS: {
                "campo_monto", "categoria_pos", "productos_pos", "producto_pos",
                "clasificacion_catalogo", "excluir_clasificados", "total_empresa",
            },
            self.FUENTE_CONSUMO_MP: {"insumo_id", "total_empresa"},
            self.FUENTE_MANTENIMIENTO_UNIDAD: {"unidad_codigo"},
            self.FUENTE_COMBUSTIBLE_UNIDAD: {"unidades"},
            self.FUENTE_MANTENIMIENTO_EQUIPO: {
                "sucursal_codigo", "por_sucursal", "ubicaciones_produccion"
            },
            self.FUENTE_COSTO_REVENTA: set(),
            self.FUENTE_MERMA_PRODUCTO: set(),
        }
        permitidos = filtros_identidad.get(self.tipo_fuente, set(filtros))
        filtros = {clave: valor for clave, valor in filtros.items() if clave in permitidos}
        if self.tipo_fuente == self.FUENTE_GASTO_OPERATIVO and not self.categoria_gasto_id:
            return ""
        if self.tipo_fuente == self.FUENTE_CONSUMO_MP and not (
            filtros.get("insumo_id") or filtros.get("total_empresa")
        ):
            return ""
        if self.tipo_fuente == self.FUENTE_VENTA_POS and not (
            filtros.get("categoria_pos")
            or filtros.get("productos_pos")
            or filtros.get("producto_pos")
            or filtros.get("clasificacion_catalogo")
            or filtros.get("excluir_clasificados")
            or filtros.get("total_empresa")
        ):
            return ""
        if self.tipo_fuente == self.FUENTE_MANTENIMIENTO_UNIDAD and not filtros.get(
            "unidad_codigo"
        ):
            return ""
        if self.tipo_fuente == self.FUENTE_COMBUSTIBLE_UNIDAD and not filtros.get("unidades"):
            return ""
        if self.tipo_fuente == self.FUENTE_MANTENIMIENTO_EQUIPO and not (
            filtros.get("sucursal_codigo")
            or filtros.get("por_sucursal")
            or filtros.get("ubicaciones_produccion")
        ):
            return ""

        def normalizar(valor):
            if isinstance(valor, dict):
                return {clave: normalizar(valor[clave]) for clave in sorted(valor)}
            if isinstance(valor, list):
                elementos = [normalizar(elemento) for elemento in valor]
                return sorted(
                    elementos,
                    key=lambda elemento: json.dumps(elemento, sort_keys=True, default=str),
                )
            return valor

        sucursal_id = getattr(self.sucursal_efectiva(), "id", None)
        if self.tipo_fuente == self.FUENTE_GASTO_OPERATIVO and (
            self.centro_costo_id or filtros.get("centro_tipo")
        ):
            sucursal_id = None
        if self.centro_costo_id:
            filtros.pop("centro_tipo", None)
        if self.tipo_fuente in {
            self.FUENTE_CONSUMO_MP,
            self.FUENTE_MERMA_PRODUCTO,
            self.FUENTE_COSTO_REVENTA,
        }:
            sucursal_id = None
        if self.tipo_fuente == self.FUENTE_VENTA_POS and (
            filtros.get("total_empresa")
            or filtros.get("clasificacion_catalogo")
            or filtros.get("excluir_clasificados")
        ):
            sucursal_id = None
        if self.tipo_fuente == self.FUENTE_MANTENIMIENTO_EQUIPO and (
            filtros.get("sucursal_codigo") or filtros.get("ubicaciones_produccion")
        ):
            sucursal_id = None
        payload = {
            "tipo_fuente": self.tipo_fuente,
            "categoria_gasto_id": self.categoria_gasto_id,
            "centro_costo_id": self.centro_costo_id,
            "sucursal_id": sucursal_id,
            "filtros": normalizar(filtros),
        }
        if self.tipo_fuente == self.FUENTE_OBLIGACION_GASTO:
            payload["rubro_id"] = self.rubro_id
        serializado = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
        return hashlib.sha256(serializado.encode("utf-8")).hexdigest()

    def clean(self):
        super().clean()
        errores_isn = self.errores_contrato_corporativo_isn()
        if errores_isn:
            raise ValidationError({
                "tipo_fuente": (
                    "ISN_CFDI solo admite una regla corporativa sin dimensiones. "
                    "Corrige: " + ", ".join(errores_isn) + "."
                )
            })
        if (
            self.modo_asignacion == self.MODO_CANONICA
            and (self.filtros or {}).get("porcentaje") is not None
        ):
            self.modo_asignacion = self.MODO_DISTRIBUCION
        elif (
            self.modo_asignacion == self.MODO_CANONICA
            and self.tipo_fuente != self.FUENTE_ISN_CFDI
            and self.rubro.area.codigo in {"nomina", "resultados"}
        ):
            self.modo_asignacion = self.MODO_CONTROL
        self.clave_fuente = self.calcular_clave_fuente()
        filtros = self.filtros or {}
        if "cuenta_alce" in filtros:
            import re

            from .services_reparto_alce import CUENTAS_ADMINISTRACION

            cuenta = filtros["cuenta_alce"]
            area = self.rubro.area.codigo
            sucursal = self.sucursal_efectiva()
            if (self.tipo_fuente != self.FUENTE_GASTO_OPERATIVO or self.signo != 1
                    or self.modo_asignacion != self.MODO_DISTRIBUCION
                    or not self.centro_costo_id or not self.categoria_gasto_id
                    or not isinstance(cuenta, str) or not re.fullmatch(r"[0-9]{4}", cuenta)
                    or "porcentaje" in filtros
                    or (cuenta in CUENTAS_ADMINISTRACION and (area != "administracion" or sucursal))
                    or (cuenta not in CUENTAS_ADMINISTRACION and (area != "gastos-venta" or not sucursal))):
                raise ValidationError({"filtros": "Cuenta ALCE, centro, categoría o destino inválido."})
            return
        if self.modo_asignacion != self.MODO_DISTRIBUCION or not self.activa:
            return
        try:
            porcentaje = Decimal(str(filtros.get("porcentaje")))
        except (TypeError, ValueError, ArithmeticError):
            raise ValidationError({"filtros": "Una distribución requiere porcentaje numérico."})
        if not porcentaje.is_finite() or porcentaje <= 0 or porcentaje > 100:
            raise ValidationError({"filtros": "El porcentaje debe ser mayor a 0 y máximo 100%."})
        inicio, fin = self._ventana_mensual_distribucion(filtros)
        eventos = {}

        def agregar(desde, hasta, valor):
            if desde <= hasta:
                eventos[desde] = eventos.get(desde, Decimal("0")) + valor
                eventos[hasta + 1] = eventos.get(hasta + 1, Decimal("0")) - valor

        agregar(inicio, fin, porcentaje)
        existentes = type(self).objects.filter(
            activa=True,
            modo_asignacion=self.MODO_DISTRIBUCION,
            clave_fuente=self.clave_fuente,
        ).exclude(pk=self.pk)
        for otros in existentes.values_list("filtros", flat=True):
            desde, hasta = self._ventana_mensual_distribucion(otros or {})
            try:
                valor = Decimal(str((otros or {}).get("porcentaje", 0)))
                if not valor.is_finite() or valor <= 0 or valor > 100:
                    raise ValueError
            except (ValueError, ArithmeticError):
                raise ValidationError({"filtros": "Existe una distribución con porcentaje inválido."})
            agregar(max(inicio, desde), min(fin, hasta), valor)
        acumulado = total = Decimal("0")
        for mes in sorted(eventos):
            acumulado += eventos[mes]
            total = max(total, acumulado)
        if total > 100:
            raise ValidationError({"filtros": f"La distribución de esta fuente supera 100% ({total}%)."})

    @staticmethod
    def _ventana_mensual_distribucion(filtros):
        """Mismos límites inclusivos del lector, evaluados el primero de cada mes."""
        def fecha(valor):
            if not valor:
                return None
            texto = str(valor)
            return date.fromisoformat(texto + "-01" if len(texto) == 7 else texto)

        try:
            desde, hasta = fecha(filtros.get("desde")), fecha(filtros.get("hasta"))
            if desde and hasta and desde > hasta:
                raise ValueError
        except (TypeError, ValueError):
            raise ValidationError({"filtros": "Vigencia inválida: usa fechas ISO y desde no posterior a hasta."})
        inicio = desde.year * 12 + desde.month - 1 + (desde.day > 1) if desde else 0
        fin = hasta.year * 12 + hasta.month - 1 if hasta else 120000
        return inicio, fin

    def save(self, *args, **kwargs):
        if (
            self.modo_asignacion == self.MODO_CANONICA
            and (self.filtros or {}).get("porcentaje") is not None
        ):
            self.modo_asignacion = self.MODO_DISTRIBUCION
        elif (
            self.modo_asignacion == self.MODO_CANONICA
            and self.tipo_fuente != self.FUENTE_ISN_CFDI
            and self.rubro.area.codigo in {"nomina", "resultados"}
        ):
            self.modo_asignacion = self.MODO_CONTROL
        self.clave_fuente = self.calcular_clave_fuente()
        if kwargs.get("update_fields") is not None:
            kwargs["update_fields"] = set(kwargs["update_fields"]) | {
                "modo_asignacion",
                "clave_fuente",
            }
        return super().save(*args, **kwargs)


class FactVentaDiaria(models.Model):
    SOURCE_AUTHORITATIVE = "AUTHORITATIVE"
    SOURCE_V2 = "V2_FACT"
    SOURCE_LEGACY = "LEGACY"
    SOURCE_CHOICES = [
        (SOURCE_AUTHORITATIVE, "Venta autoritativa"),
        (SOURCE_V2, "Fact Point v2"),
        (SOURCE_LEGACY, "Point legacy"),
    ]

    fecha = models.DateField(db_index=True)
    sucursal = models.ForeignKey(
        "core.Sucursal",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="facts_venta_diaria",
    )
    receta = models.ForeignKey(
        "recetas.Receta",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="facts_venta_diaria",
    )
    point_product = models.ForeignKey(
        "pos_bridge.PointProduct",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="facts_venta_diaria",
    )
    producto_clave = models.CharField(max_length=160, db_index=True)
    producto_nombre = models.CharField(max_length=255, blank=True, default="")
    categoria = models.CharField(max_length=200, blank=True, default="")
    cantidad = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    tickets = models.PositiveIntegerField(default=0)
    venta_bruta = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    descuento = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    venta_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    venta_neta = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    costo_estimado = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    margen = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    source_kind = models.CharField(max_length=20, choices=SOURCE_CHOICES, db_index=True)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha", "sucursal__codigo", "producto_nombre", "id"]
        verbose_name = "Fact venta diaria"
        verbose_name_plural = "Facts venta diaria"
        unique_together = [("fecha", "sucursal", "producto_clave", "source_kind")]
        indexes = [
            models.Index(fields=["fecha", "sucursal"], name="rfact_sale_day_branch_idx"),
            models.Index(fields=["fecha", "receta"], name="rfact_sale_day_recipe_idx"),
            models.Index(fields=["source_kind", "fecha"], name="rfact_sale_src_day_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.fecha} · {self.producto_nombre or self.producto_clave}"


class FactInventarioDiario(models.Model):
    fecha = models.DateField(db_index=True)
    insumo = models.ForeignKey(
        "maestros.Insumo",
        on_delete=models.CASCADE,
        related_name="facts_inventario_diario",
    )
    sucursal = models.ForeignKey(
        "core.Sucursal",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="facts_inventario_diario",
    )
    stock_inicial = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    entradas = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    salidas = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    stock_final = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    costo = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha", "insumo__nombre", "id"]
        verbose_name = "Fact inventario diario"
        verbose_name_plural = "Facts inventario diario"
        unique_together = [("fecha", "insumo", "sucursal")]
        indexes = [
            models.Index(fields=["fecha", "insumo"], name="rfact_inv_day_insumo_idx"),
            models.Index(fields=["fecha", "sucursal"], name="rfact_inv_day_branch_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.fecha} · {self.insumo.nombre}"


class FactProduccionDiaria(models.Model):
    fecha = models.DateField(db_index=True)
    sucursal = models.ForeignKey(
        "core.Sucursal",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="facts_produccion_diaria",
    )
    receta = models.ForeignKey(
        "recetas.Receta",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="facts_produccion_diaria",
    )
    producido = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    vendido = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    merma = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    transferido = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha", "sucursal__codigo", "receta__nombre", "id"]
        verbose_name = "Fact producción diaria"
        verbose_name_plural = "Facts producción diaria"
        unique_together = [("fecha", "sucursal", "receta")]
        indexes = [
            models.Index(fields=["fecha", "sucursal"], name="rfact_prod_day_branch_idx"),
            models.Index(fields=["fecha", "receta"], name="rfact_prod_day_recipe_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.fecha} · {self.receta or 'Sin receta'}"


class SnapshotLedgerInventarioMensual(models.Model):
    month_start = models.DateField(unique=True, db_index=True)
    month_end = models.DateField()
    is_partial = models.BooleanField(default=False)
    opening_job_id = models.PositiveIntegerField(null=True, blank=True)
    closing_job_id = models.PositiveIntegerField(null=True, blank=True)
    opening_units = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    production_units = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    sold_units = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    waste_units = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    theoretical_closing = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    actual_closing = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    variance_units = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-month_start"]
        verbose_name = "Snapshot mensual ledger inventario"
        verbose_name_plural = "Snapshots mensuales ledger inventario"

    def __str__(self) -> str:
        return f"{self.month_start:%Y-%m}"


class SnapshotFlujoCentralMensual(models.Model):
    month_start = models.DateField(unique=True, db_index=True)
    month_end = models.DateField()
    is_partial = models.BooleanField(default=False)
    central_source = models.CharField(max_length=30, blank=True, default="")
    production_units = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    transfer_units = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    sold_units = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    waste_units = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    supply_units = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    net_units = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    actual_inventory_closing = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    inventory_variance_units = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-month_start"]
        verbose_name = "Snapshot mensual flujo central"
        verbose_name_plural = "Snapshots mensuales flujo central"

    def __str__(self) -> str:
        return f"{self.month_start:%Y-%m}"


class StockMensualSucursal(models.Model):
    periodo = models.DateField(db_index=True)
    sucursal = models.ForeignKey(
        "core.Sucursal",
        on_delete=models.PROTECT,
        related_name="stock_mensual_producto",
    )
    producto = models.ForeignKey(
        "pos_bridge.PointProduct",
        on_delete=models.PROTECT,
        related_name="stock_mensual_sucursal",
    )
    stock_apertura = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    stock_cierre = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    fuente_apertura = models.DateTimeField()
    fuente_cierre = models.DateTimeField()
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-periodo", "sucursal__codigo", "producto__name"]
        verbose_name = "Stock mensual por sucursal"
        verbose_name_plural = "Stocks mensuales por sucursal"
        unique_together = [("periodo", "sucursal", "producto")]
        indexes = [
            models.Index(fields=["periodo", "sucursal"], name="rstock_mes_branch_idx"),
            models.Index(fields=["periodo", "producto"], name="rstock_mes_product_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.periodo:%Y-%m} · {self.sucursal.codigo} · {self.producto.name}"


class ForecastInput(models.Model):
    fecha = models.DateField(db_index=True)
    receta = models.ForeignKey(
        "recetas.Receta",
        on_delete=models.CASCADE,
        related_name="forecast_inputs",
    )
    sucursal = models.ForeignKey(
        "core.Sucursal",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="forecast_inputs",
    )
    ventas_historicas = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    estacionalidad = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    tendencia = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    moving_avg_7 = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    moving_avg_28 = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    stddev_28 = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    crecimiento_28 = models.DecimalField(max_digits=18, decimal_places=6, default=0)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha", "receta__nombre"]
        verbose_name = "Input de forecast"
        verbose_name_plural = "Inputs de forecast"
        unique_together = [("fecha", "receta", "sucursal")]
        indexes = [
            models.Index(fields=["fecha", "receta"], name="rfcst_day_recipe_idx"),
            models.Index(fields=["fecha", "sucursal"], name="rfcst_day_branch_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.fecha} · {self.receta.nombre}"


class ForecastCalibrationProfile(models.Model):
    PATTERN_MON_WED = "MON_WED"
    PATTERN_THU_SUN = "THU_SUN"
    PATTERN_CHOICES = [
        (PATTERN_MON_WED, "Lunes-Miércoles"),
        (PATTERN_THU_SUN, "Jueves-Domingo"),
    ]

    ROTATION_HIGH = "HIGH"
    ROTATION_LOW = "LOW"
    ROTATION_CHOICES = [
        (ROTATION_HIGH, "Alta rotación"),
        (ROTATION_LOW, "Baja rotación"),
    ]

    reference_date = models.DateField(db_index=True)
    sucursal = models.ForeignKey(
        "core.Sucursal",
        null=True,
        blank=True,
        on_delete=models.CASCADE,
        related_name="forecast_calibration_profiles",
    )
    familia = models.CharField(max_length=120, blank=True, default="", db_index=True)
    weekly_pattern = models.CharField(max_length=16, choices=PATTERN_CHOICES, db_index=True)
    rotation_band = models.CharField(max_length=16, choices=ROTATION_CHOICES, db_index=True)
    sample_size = models.PositiveIntegerField(default=0)
    wape_before_pct = models.DecimalField(max_digits=8, decimal_places=2, default=0)
    wape_after_pct = models.DecimalField(max_digits=8, decimal_places=2, default=0)
    bias_pct = models.DecimalField(max_digits=8, decimal_places=2, default=0)
    hit_rate_before_pct = models.DecimalField(max_digits=8, decimal_places=2, default=0)
    hit_rate_after_pct = models.DecimalField(max_digits=8, decimal_places=2, default=0)
    volatility_pct = models.DecimalField(max_digits=8, decimal_places=2, default=0)
    recent_weight = models.DecimalField(max_digits=6, decimal_places=4, default=0)
    mid_weight = models.DecimalField(max_digits=6, decimal_places=4, default=0)
    older_weight = models.DecimalField(max_digits=6, decimal_places=4, default=0)
    bias_adjustment = models.DecimalField(max_digits=6, decimal_places=4, default=1)
    buffer_multiplier = models.DecimalField(max_digits=6, decimal_places=4, default=1)
    execution_gap_pct = models.DecimalField(max_digits=8, decimal_places=2, default=0)
    metadata = models.JSONField(default=dict, blank=True)
    created_at = models.DateTimeField(default=timezone.now)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-reference_date", "sucursal__codigo", "familia", "weekly_pattern", "rotation_band"]
        verbose_name = "Perfil de calibración de forecast"
        verbose_name_plural = "Perfiles de calibración de forecast"
        unique_together = [("reference_date", "sucursal", "familia", "weekly_pattern", "rotation_band")]
        indexes = [
            models.Index(
                fields=["reference_date", "sucursal", "weekly_pattern", "rotation_band"],
                name="rfcstcal_ref_branch_idx",
            ),
            models.Index(
                fields=["reference_date", "familia", "weekly_pattern", "rotation_band"],
                name="rfcstcal_ref_family_idx",
            ),
        ]

    def __str__(self) -> str:
        branch_label = self.sucursal.codigo if self.sucursal_id else "GLOBAL"
        family_label = self.familia or "SIN_FAMILIA"
        return f"{self.reference_date} · {branch_label} · {family_label}"


class WeeklySalesForecastSnapshot(models.Model):
    """Immutable forecast captured for a Monday-to-Sunday sales week."""

    week_start = models.DateField(unique=True)
    week_end = models.DateField()
    generated_at = models.DateTimeField(default=timezone.now, db_index=True)
    source_cutoff_date = models.DateField(null=True, blank=True)
    forecast_amount = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    forecast_quantity = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    high_scenario_amount = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    high_scenario_quantity = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    forecast_source = models.CharField(max_length=80, blank=True, default="")
    amount_basis = models.CharField(max_length=20, default="venta_total")
    baseline_label = models.CharField(max_length=80, blank=True, default="")
    forecast_products = models.JSONField(default=list, blank=True)

    class Meta:
        ordering = ["-week_start"]
        verbose_name = "Snapshot de pronóstico semanal de ventas"
        verbose_name_plural = "Snapshots de pronóstico semanal de ventas"
        indexes = [models.Index(fields=["week_end", "week_start"], name="rwf_week_end_start_idx")]

    def save(self, *args, **kwargs):
        if self.pk and not self._state.adding:
            raise ValueError("Los snapshots semanales de pronóstico son inmutables.")
        if self.week_end != self.week_start + timedelta(days=6):
            raise ValueError("El snapshot debe cubrir de lunes a domingo.")
        return super().save(*args, **kwargs)

    def __str__(self) -> str:
        return f"{self.week_start}–{self.week_end} · ${self.forecast_amount} · {self.forecast_quantity} piezas"


class AnalyticRefreshWindow(models.Model):
    DATASET_SALES = "FACT_VENTAS"
    DATASET_INVENTORY = "FACT_INVENTARIO"
    DATASET_PRODUCTION = "FACT_PRODUCCION"
    DATASET_FORECAST = "FORECAST_INPUTS"
    DATASET_SNAPSHOT_LEDGER = "SNAPSHOT_LEDGER"
    DATASET_SNAPSHOT_FLOW = "SNAPSHOT_FLOW"
    DATASET_CHOICES = [
        (DATASET_SALES, "Fact ventas"),
        (DATASET_INVENTORY, "Fact inventario"),
        (DATASET_PRODUCTION, "Fact producción"),
        (DATASET_FORECAST, "Forecast inputs"),
        (DATASET_SNAPSHOT_LEDGER, "Snapshot ledger"),
        (DATASET_SNAPSHOT_FLOW, "Snapshot flujo central"),
    ]

    STATUS_PENDING = "PENDING"
    STATUS_PROCESSING = "PROCESSING"
    STATUS_DONE = "DONE"
    STATUS_ERROR = "ERROR"
    STATUS_CHOICES = [
        (STATUS_PENDING, "Pendiente"),
        (STATUS_PROCESSING, "Procesando"),
        (STATUS_DONE, "Atendido"),
        (STATUS_ERROR, "Con error"),
    ]

    dataset = models.CharField(max_length=40, choices=DATASET_CHOICES, db_index=True)
    date_from = models.DateField(db_index=True)
    date_to = models.DateField(db_index=True)
    reason = models.CharField(max_length=160, blank=True, default="")
    status = models.CharField(max_length=20, choices=STATUS_CHOICES, default=STATUS_PENDING, db_index=True)
    last_error = models.TextField(blank=True, default="")
    metadata = models.JSONField(default=dict, blank=True)
    created_at = models.DateTimeField(default=timezone.now)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["status", "date_from", "dataset", "id"]
        verbose_name = "Ventana de refresh analítico"
        verbose_name_plural = "Ventanas de refresh analítico"
        indexes = [
            models.Index(fields=["dataset", "status", "date_from"], name="ran_ref_dataset_stat_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.dataset} {self.date_from}→{self.date_to} [{self.status}]"


class AnalyticAuditLog(models.Model):
    STATUS_OK = "OK"
    STATUS_WARNING = "WARNING"
    STATUS_ERROR = "ERROR"
    STATUS_CHOICES = [
        (STATUS_OK, "OK"),
        (STATUS_WARNING, "Warning"),
        (STATUS_ERROR, "Error"),
    ]

    audit_type = models.CharField(max_length=60, db_index=True)
    status = models.CharField(max_length=20, choices=STATUS_CHOICES, default=STATUS_OK, db_index=True)
    date_from = models.DateField(null=True, blank=True, db_index=True)
    date_to = models.DateField(null=True, blank=True, db_index=True)
    discrepancy_count = models.PositiveIntegerField(default=0)
    message = models.TextField(blank=True, default="")
    payload = models.JSONField(default=dict, blank=True)
    created_at = models.DateTimeField(default=timezone.now)

    class Meta:
        ordering = ["-created_at", "-id"]
        verbose_name = "Auditoría analítica"
        verbose_name_plural = "Auditorías analíticas"
        indexes = [
            models.Index(fields=["audit_type", "created_at"], name="ran_audit_type_created_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.audit_type} · {self.status}"


class DashboardFullSnapshot(models.Model):
    months_window = models.PositiveSmallIntegerField(unique=True, db_index=True)
    payload = models.JSONField(default=dict, blank=True)
    metadata = models.JSONField(default=dict, blank=True)
    generated_at = models.DateTimeField(default=timezone.now, db_index=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["months_window"]
        verbose_name = "Snapshot dashboard ejecutivo"
        verbose_name_plural = "Snapshots dashboard ejecutivo"

    def __str__(self) -> str:
        return f"Dashboard {self.months_window}m"


class DgOperacionSnapshot(models.Model):
    STATUS_READY = "READY"
    STATUS_ERROR = "ERROR"
    STATUS_STALE = "STALE"
    STATUS_CHOICES = [
        (STATUS_READY, "Listo"),
        (STATUS_ERROR, "Error"),
        (STATUS_STALE, "Desactualizado"),
    ]

    fecha_operacion = models.DateField(unique=True, db_index=True)
    payload = models.JSONField(default=dict, blank=True)
    status = models.CharField(max_length=20, choices=STATUS_CHOICES, default=STATUS_READY, db_index=True)
    source_cutoff_at = models.DateTimeField(null=True, blank=True)
    generated_at = models.DateTimeField(default=timezone.now, db_index=True)
    metadata = models.JSONField(default=dict, blank=True)
    last_error = models.TextField(blank=True, default="")
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha_operacion"]
        verbose_name = "Snapshot Operación DG"
        verbose_name_plural = "Snapshots Operación DG"
        indexes = [
            models.Index(fields=["status", "fecha_operacion"], name="rdg_ops_status_date_idx"),
        ]

    def __str__(self) -> str:
        return f"Operación DG {self.fecha_operacion:%Y-%m-%d} [{self.status}]"


class RecetaAreaProduccion(models.Model):
    """Qué área(s) de producción (Hornos/Armado/Embetunado) requiere un
    grupo de mano de obra — un grupo de Receta (Productos) o de Insumo
    (Catálogos), cada uno autocontenido por default (su propio nombre) y
    fusionable con otros que compartan proceso.

    Reutiliza las mismas constantes de área que bonos_produccion (no las
    redefine) — son las mismas 3 áreas de producción que ya clasifican a
    los empleados vía Empleado.puesto_operativo."""

    AREA_HORNOS = _BONOS_AREA_HORNOS
    AREA_ARMADO = _BONOS_AREA_ARMADO
    AREA_EMBETUNADO = _BONOS_AREA_EMBETUNADO
    AREA_CHOICES = [
        (AREA_HORNOS, "Hornos"),
        (AREA_ARMADO, "Armado"),
        (AREA_EMBETUNADO, "Embetunado"),
    ]

    familia = models.CharField(max_length=120, blank=True, default="", db_index=True)
    area = models.CharField(max_length=20, choices=AREA_CHOICES, db_index=True)
    # Distingue si "familia" resuelve contra Receta.grupo_mano_obra/nombre
    # (False, Productos) o Insumo.grupo_mano_obra/nombre (True, Catálogos)
    # — namespaces separados que nunca se cruzan.
    es_grupo_insumo = models.BooleanField(default=False)
    # Captura por lote típico (no por pieza directa): cuántas personas y
    # minutos ACTIVOS toma un lote y cuántas piezas salen de él. Minutos de
    # horno/reposo pasivo NO se capturan aquí — mientras algo se hornea sin
    # que nadie le esté poniendo mano, esa persona ya está en otra tarea que
    # se cuenta aparte.
    lote_personas = models.PositiveSmallIntegerField(null=True, blank=True)
    lote_minutos = models.DecimalField(max_digits=6, decimal_places=2, null=True, blank=True)
    lote_piezas = models.PositiveSmallIntegerField(null=True, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)

    @property
    def minutos_estandar_pieza(self) -> Decimal | None:
        if self.lote_personas and self.lote_minutos and self.lote_piezas:
            return (self.lote_personas * self.lote_minutos) / self.lote_piezas
        return None

    class Meta:
        verbose_name = "Área de producción por grupo de mano de obra"
        verbose_name_plural = "Áreas de producción por grupo de mano de obra"
        constraints = [
            models.UniqueConstraint(
                fields=["familia", "area", "es_grupo_insumo"], name="rap_familia_area_unico"
            ),
        ]

    def __str__(self) -> str:
        return f"{self.familia} · {self.get_area_display()}"


class CostoManoObraDiarioArea(models.Model):
    """Snapshot diario de costo de mano de obra por área de producción:
    nómina real del área (prorrateada del período) entre los minutos-persona
    activos que efectivamente demandó lo producido ese día, según Point."""

    fecha = models.DateField(db_index=True)
    area = models.CharField(max_length=20, choices=RecetaAreaProduccion.AREA_CHOICES, db_index=True)
    nomina_dia_area = models.DecimalField(max_digits=14, decimal_places=2, default=0)
    unidades_producidas = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    minutos_demandados = models.DecimalField(max_digits=14, decimal_places=2, null=True, blank=True)
    minutos_disponibles = models.DecimalField(max_digits=14, decimal_places=2, null=True, blank=True)
    costo_minuto = models.DecimalField(max_digits=14, decimal_places=4, null=True, blank=True)
    es_dia_laborable_esperado = models.BooleanField(default=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha", "area"]
        verbose_name = "Costo de mano de obra diario por área"
        verbose_name_plural = "Costos de mano de obra diarios por área"
        constraints = [
            models.UniqueConstraint(fields=["fecha", "area"], name="cmoda_fecha_area_unico"),
        ]

    def __str__(self) -> str:
        return f"{self.fecha:%Y-%m-%d} · {self.get_area_display()}"


class ProductionExecutionLog(models.Model):
    fecha = models.DateField(db_index=True)
    receta = models.ForeignKey(
        "recetas.Receta",
        on_delete=models.PROTECT,
        related_name="production_execution_logs",
    )
    sucursal = models.ForeignKey(
        "core.Sucursal",
        on_delete=models.PROTECT,
        related_name="production_execution_logs",
    )
    recomendado = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    aprobado = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    producido_real = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    vendido_real = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    merma = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    desviacion = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    stock_visible = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    decision_score = models.DecimalField(max_digits=8, decimal_places=2, default=0)
    recommendation_version = models.CharField(max_length=40, blank=True, default="v1")
    comentario = models.TextField(blank=True, default="")
    usuario = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="production_execution_logs",
    )
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha", "sucursal__codigo", "receta__nombre", "-id"]
        verbose_name = "Bitácora de ejecución de producción"
        verbose_name_plural = "Bitácoras de ejecución de producción"
        unique_together = [("fecha", "receta", "sucursal")]
        indexes = [
            models.Index(fields=["fecha", "sucursal"], name="rprodexec_day_branch_idx"),
            models.Index(fields=["fecha", "receta"], name="rprodexec_day_recipe_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.fecha} · {self.sucursal.codigo} · {self.receta.nombre}"


class ProductionOrder(models.Model):
    STATUS_DRAFT = "DRAFT"
    STATUS_PROPOSED = "PROPOSED"
    STATUS_APPROVED = "APPROVED"
    STATUS_RELEASED = "RELEASED"
    STATUS_EXECUTED = "EXECUTED"
    STATUS_CANCELLED = "CANCELLED"
    STATUS_CHOICES = [
        (STATUS_DRAFT, "Borrador"),
        (STATUS_PROPOSED, "Propuesta"),
        (STATUS_APPROVED, "Aprobada"),
        (STATUS_RELEASED, "Liberada"),
        (STATUS_EXECUTED, "Ejecutada"),
        (STATUS_CANCELLED, "Cancelada"),
    ]

    SOURCE_MANUAL = "MANUAL"
    SOURCE_AUTO = "AUTO"
    SOURCE_CHOICES = [
        (SOURCE_MANUAL, "Manual"),
        (SOURCE_AUTO, "Automática"),
    ]

    fecha = models.DateField(db_index=True)
    sucursal = models.ForeignKey(
        "core.Sucursal",
        on_delete=models.PROTECT,
        related_name="production_orders",
    )
    status = models.CharField(max_length=20, choices=STATUS_CHOICES, default=STATUS_PROPOSED, db_index=True)
    source = models.CharField(max_length=20, choices=SOURCE_CHOICES, default=SOURCE_AUTO, db_index=True)
    recommendation_version = models.CharField(max_length=40, blank=True, default="v1", db_index=True)
    approved_by = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="approved_production_orders",
    )
    created_by = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="created_production_orders",
    )
    approved_at = models.DateTimeField(null=True, blank=True)
    released_at = models.DateTimeField(null=True, blank=True)
    executed_at = models.DateTimeField(null=True, blank=True)
    cancelled_at = models.DateTimeField(null=True, blank=True)
    metadata = models.JSONField(default=dict, blank=True)
    created_at = models.DateTimeField(default=timezone.now)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha", "sucursal__codigo", "-id"]
        verbose_name = "Orden de producción"
        verbose_name_plural = "Órdenes de producción"
        unique_together = [("fecha", "sucursal")]
        indexes = [
            models.Index(fields=["fecha", "status"], name="rprodord_day_status_idx"),
            models.Index(fields=["fecha", "sucursal"], name="rprodord_day_branch_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.fecha} · {self.sucursal.codigo} · {self.status}"


class ProductionOrderLine(models.Model):
    RISK_LOW = "BAJO"
    RISK_MEDIUM = "MEDIO"
    RISK_HIGH = "ALTO"
    RISK_CHOICES = [
        (RISK_LOW, "Bajo"),
        (RISK_MEDIUM, "Medio"),
        (RISK_HIGH, "Alto"),
    ]

    order = models.ForeignKey(
        "reportes.ProductionOrder",
        on_delete=models.CASCADE,
        related_name="lines",
    )
    receta = models.ForeignKey(
        "recetas.Receta",
        on_delete=models.PROTECT,
        related_name="production_order_lines",
    )
    cantidad_recomendada = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    cantidad_aprobada = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    cantidad_ejecutada = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    decision_score = models.DecimalField(max_digits=8, decimal_places=2, default=0)
    riesgo_merma = models.CharField(max_length=16, choices=RISK_CHOICES, default=RISK_LOW)
    motivo = models.TextField(blank=True, default="")
    metadata = models.JSONField(default=dict, blank=True)
    created_at = models.DateTimeField(default=timezone.now)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-decision_score", "receta__nombre", "-id"]
        verbose_name = "Línea de orden de producción"
        verbose_name_plural = "Líneas de orden de producción"
        unique_together = [("order", "receta")]
        indexes = [
            models.Index(fields=["order", "decision_score"], name="rprodline_order_score_idx"),
            models.Index(fields=["receta", "created_at"], name="rprodline_recipe_created_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.order.fecha} · {self.order.sucursal.codigo} · {self.receta.nombre}"


class SupplierLeadTime(models.Model):
    insumo = models.ForeignKey(
        "maestros.Insumo",
        on_delete=models.CASCADE,
        related_name="supplier_lead_times",
    )
    proveedor = models.ForeignKey(
        "maestros.Proveedor",
        on_delete=models.CASCADE,
        related_name="supplier_lead_times",
    )
    lead_time_dias = models.PositiveIntegerField(default=0)
    frecuencia_pedido_dias = models.PositiveIntegerField(default=7)
    lote_minimo = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    activo = models.BooleanField(default=True, db_index=True)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["insumo__nombre", "proveedor__nombre", "-activo", "id"]
        verbose_name = "Lead time por proveedor"
        verbose_name_plural = "Lead times por proveedor"
        unique_together = [("insumo", "proveedor")]
        indexes = [
            models.Index(fields=["insumo", "activo"], name="rsupplt_insumo_active_idx"),
            models.Index(fields=["proveedor", "activo"], name="rsupplt_prov_active_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.insumo.nombre} · {self.proveedor.nombre}"


class AutoControlSettings(models.Model):
    singleton_key = models.PositiveSmallIntegerField(default=1, unique=True, editable=False)
    max_variacion_produccion_pct = models.DecimalField(max_digits=8, decimal_places=2, default=30)
    max_compra_diaria = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    min_stock_seguridad = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    enable_auto_purchase = models.BooleanField(default=False)
    enable_alerts = models.BooleanField(default=True)
    metadata = models.JSONField(default=dict, blank=True)
    actualizado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="auto_control_settings_updates",
    )
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = "Control global de automatización"
        verbose_name_plural = "Control global de automatización"

    def __str__(self) -> str:
        return "Control global de automatización"

    @classmethod
    def get_solo(cls) -> "AutoControlSettings":
        obj, _ = cls.objects.get_or_create(pk=1, defaults={"singleton_key": 1})
        return obj


class AutoPurchaseRequestSnapshot(models.Model):
    solicitud = models.OneToOneField(
        "compras.SolicitudCompra",
        on_delete=models.CASCADE,
        related_name="auto_purchase_snapshot",
    )
    production_order = models.ForeignKey(
        "reportes.ProductionOrder",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="purchase_snapshots",
    )
    fecha = models.DateField(db_index=True)
    sucursal = models.ForeignKey(
        "core.Sucursal",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="auto_purchase_snapshots",
    )
    insumo = models.ForeignKey(
        "maestros.Insumo",
        on_delete=models.CASCADE,
        related_name="auto_purchase_snapshots",
    )
    proveedor = models.ForeignKey(
        "maestros.Proveedor",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="auto_purchase_snapshots",
    )
    fecha_sugerida_compra = models.DateField(null=True, blank=True, db_index=True)
    stock_actual = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    stock_objetivo = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    faltante_inmediato = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    faltante_objetivo = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    cantidad_sugerida = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    purchase_priority_score = models.DecimalField(max_digits=8, decimal_places=2, default=0)
    lead_time_dias = models.PositiveIntegerField(default=0)
    frecuencia_pedido_dias = models.PositiveIntegerField(default=0)
    lote_minimo = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["fecha", "-purchase_priority_score", "sucursal__codigo", "insumo__nombre"]
        verbose_name = "Snapshot de compra automática"
        verbose_name_plural = "Snapshots de compra automática"
        indexes = [
            models.Index(fields=["fecha", "sucursal"], name="rautopurch_day_branch_idx"),
            models.Index(fields=["fecha", "purchase_priority_score"], name="rautopurch_day_score_idx"),
            models.Index(fields=["fecha_sugerida_compra", "fecha"], name="rautopurch_suggest_day_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.fecha} · {self.insumo.nombre}"


class Alert(models.Model):
    TYPE_MERMA = "MERMA"
    TYPE_DESVIACION = "DESVIACION"
    TYPE_OPORTUNIDAD = "OPORTUNIDAD"
    TYPE_STOCK = "STOCK"
    TYPE_CHOICES = [
        (TYPE_MERMA, "Riesgo de merma"),
        (TYPE_DESVIACION, "Desviación de ejecución"),
        (TYPE_OPORTUNIDAD, "Oportunidad de venta"),
        (TYPE_STOCK, "Stock crítico"),
    ]

    SEVERITY_LOW = "LOW"
    SEVERITY_MEDIUM = "MEDIUM"
    SEVERITY_HIGH = "HIGH"
    SEVERITY_CHOICES = [
        (SEVERITY_LOW, "Baja"),
        (SEVERITY_MEDIUM, "Media"),
        (SEVERITY_HIGH, "Alta"),
    ]

    alert_key = models.CharField(max_length=180, unique=True, db_index=True)
    tipo = models.CharField(max_length=20, choices=TYPE_CHOICES, db_index=True)
    severidad = models.CharField(max_length=20, choices=SEVERITY_CHOICES, db_index=True)
    entidad = models.CharField(max_length=200, db_index=True)
    sucursal = models.ForeignKey(
        "core.Sucursal",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="report_alerts",
    )
    receta = models.ForeignKey(
        "recetas.Receta",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="report_alerts",
    )
    insumo = models.ForeignKey(
        "maestros.Insumo",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="report_alerts",
    )
    mensaje = models.TextField(blank=True, default="")
    impacto_estimado = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    fecha = models.DateField(db_index=True)
    resuelta = models.BooleanField(default=False, db_index=True)
    resolved_at = models.DateTimeField(null=True, blank=True)
    resolved_by = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="resolved_report_alerts",
    )
    resolution_note = models.TextField(blank=True, default="")
    metadata = models.JSONField(default=dict, blank=True)
    created_at = models.DateTimeField(default=timezone.now)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["resuelta", "-impacto_estimado", "-created_at", "-id"]
        verbose_name = "Alerta operativa"
        verbose_name_plural = "Alertas operativas"
        indexes = [
            models.Index(fields=["fecha", "resuelta", "severidad"], name="ralert_day_state_sev_idx"),
            models.Index(fields=["tipo", "fecha"], name="ralert_type_day_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.fecha} · {self.tipo} · {self.entidad}"


class OperationsMetricSnapshot(models.Model):
    fecha = models.DateField(unique=True, db_index=True)
    adoption_pct = models.DecimalField(max_digits=8, decimal_places=2, default=0)
    approval_deviation_avg = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    execution_deviation_avg = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    merma_total = models.DecimalField(max_digits=18, decimal_places=3, default=0)
    impacto_economico_estimado = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    impacto_real = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    desviacion_impacto = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    adopcion_real = models.DecimalField(max_digits=8, decimal_places=2, default=0)
    efectividad_recomendaciones = models.DecimalField(max_digits=8, decimal_places=2, default=0)
    payload = models.JSONField(default=dict, blank=True)
    generated_at = models.DateTimeField(default=timezone.now, db_index=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha"]
        verbose_name = "Snapshot de métricas operativas"
        verbose_name_plural = "Snapshots de métricas operativas"

    def __str__(self) -> str:
        return f"{self.fecha} · adopción {self.adoption_pct}%"


class ProyectoInversion(models.Model):
    TIPO_APERTURA_SUCURSAL = "APERTURA_SUCURSAL"
    TIPO_REMODELACION = "REMODELACION"
    TIPO_EXPANSION = "EXPANSION"
    TIPO_REUBICACION = "REUBICACION"
    TIPO_CHOICES = [
        (TIPO_APERTURA_SUCURSAL, "Apertura sucursal"),
        (TIPO_REMODELACION, "Remodelación"),
        (TIPO_EXPANSION, "Expansión"),
        (TIPO_REUBICACION, "Reubicación"),
    ]

    ESTATUS_PLANEACION = "PLANEACION"
    ESTATUS_EJECUCION = "EJECUCION"
    ESTATUS_ACTIVO = "ACTIVO"
    ESTATUS_EN_RECUPERACION = "EN_RECUPERACION"
    ESTATUS_CERRADO = "CERRADO"
    ESTATUS_CANCELADO = "CANCELADO"
    ESTATUS_CHOICES = [
        (ESTATUS_PLANEACION, "Planeación"),
        (ESTATUS_EJECUCION, "Ejecución"),
        (ESTATUS_ACTIVO, "Activo"),
        (ESTATUS_EN_RECUPERACION, "En recuperación"),
        (ESTATUS_CERRADO, "Cerrado"),
        (ESTATUS_CANCELADO, "Cancelado"),
    ]

    RECOVERY_FULL_NET_CASHFLOW = "FULL_NET_CASHFLOW"
    RECOVERY_PERCENTAGE_OF_PROFIT = "PERCENTAGE_OF_PROFIT"
    RECOVERY_PROFIT_AFTER_DEBT_SERVICE = "PROFIT_AFTER_DEBT_SERVICE"
    RECOVERY_CHOICES = [
        (RECOVERY_FULL_NET_CASHFLOW, "100% del flujo neto"),
        (RECOVERY_PERCENTAGE_OF_PROFIT, "Porcentaje de utilidad"),
        (RECOVERY_PROFIT_AFTER_DEBT_SERVICE, "Utilidad después de deuda"),
    ]

    nombre_proyecto = models.CharField(max_length=180, db_index=True)
    tipo_proyecto = models.CharField(max_length=30, choices=TIPO_CHOICES, default=TIPO_APERTURA_SUCURSAL, db_index=True)
    sucursal_relacionada = models.ForeignKey(
        "core.Sucursal",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="proyectos_inversion",
    )
    fecha_inicio = models.DateField(db_index=True)
    fecha_apertura = models.DateField(null=True, blank=True, db_index=True)
    responsable = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="proyectos_inversion_responsable",
    )
    estatus = models.CharField(max_length=30, choices=ESTATUS_CHOICES, default=ESTATUS_PLANEACION, db_index=True)
    monto_inversion_planeado = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    monto_inversion_real = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    capital_inicial_aportado = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    deuda_asociada = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    tasa_interes_anual = models.DecimalField(max_digits=8, decimal_places=4, default=0)
    plazo_deuda_meses = models.PositiveIntegerField(default=0)
    pago_mensual_deuda_estimado = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    discount_rate = models.DecimalField(max_digits=8, decimal_places=4, default=0)
    roi_objetivo = models.DecimalField(max_digits=8, decimal_places=2, default=0)
    payback_objetivo_meses = models.PositiveIntegerField(default=0)
    porcentaje_utilidad_destinado_a_recuperacion = models.DecimalField(max_digits=8, decimal_places=4, default=1)
    recovery_strategy = models.CharField(
        max_length=40,
        choices=RECOVERY_CHOICES,
        default=RECOVERY_FULL_NET_CASHFLOW,
        db_index=True,
    )
    recovery_percentage = models.DecimalField(max_digits=8, decimal_places=4, default=1)
    cierre_por_recuperacion_total = models.BooleanField(default=True)
    cierre_por_liquidacion_deuda = models.BooleanField(default=False)
    cierre_por_roi_minimo = models.BooleanField(default=False)
    roi_minimo_cierre = models.DecimalField(max_digits=8, decimal_places=2, default=0)
    cierre_manual_habilitado = models.BooleanField(default=True)
    auto_cierre_habilitado = models.BooleanField(default=True)
    observaciones = models.TextField(blank=True, default="")
    fecha_cierre = models.DateField(null=True, blank=True)
    kpis_cierre = models.JSONField(default=dict, blank=True)
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha_inicio", "-id"]
        verbose_name = "Proyecto de inversión"
        verbose_name_plural = "Proyectos de inversión"
        indexes = [
            models.Index(fields=["estatus", "fecha_inicio"], name="rpinv_status_start_idx"),
            models.Index(fields=["sucursal_relacionada", "estatus"], name="rpinv_branch_status_idx"),
        ]

    def __str__(self) -> str:
        return self.nombre_proyecto


class ProyectoInversionGasto(models.Model):
    TIPO_PLANEADO = "PLANEADO"
    TIPO_REAL = "REAL"
    TIPO_REGISTRO_CHOICES = [
        (TIPO_PLANEADO, "Presupuesto planeado"),
        (TIPO_REAL, "Gasto real"),
    ]

    CATEGORIA_OBRA_CIVIL = "OBRA_CIVIL"
    CATEGORIA_EQUIPAMIENTO = "EQUIPAMIENTO"
    CATEGORIA_MOBILIARIO = "MOBILIARIO"
    CATEGORIA_TRAMITES = "TRAMITES"
    CATEGORIA_MARKETING_APERTURA = "MARKETING_APERTURA"
    CATEGORIA_INVENTARIO_INICIAL = "INVENTARIO_INICIAL"
    CATEGORIA_TECNOLOGIA = "TECNOLOGIA"
    CATEGORIA_OTROS = "OTROS"
    CATEGORIA_CHOICES = [
        (CATEGORIA_OBRA_CIVIL, "Obra civil"),
        (CATEGORIA_EQUIPAMIENTO, "Equipamiento"),
        (CATEGORIA_MOBILIARIO, "Mobiliario"),
        (CATEGORIA_TRAMITES, "Trámites"),
        (CATEGORIA_MARKETING_APERTURA, "Marketing apertura"),
        (CATEGORIA_INVENTARIO_INICIAL, "Inventario inicial"),
        (CATEGORIA_TECNOLOGIA, "Tecnología"),
        (CATEGORIA_OTROS, "Otros"),
    ]

    proyecto = models.ForeignKey(
        ProyectoInversion,
        on_delete=models.CASCADE,
        related_name="gastos_inversion",
    )
    tipo_registro = models.CharField(
        max_length=12,
        choices=TIPO_REGISTRO_CHOICES,
        default=TIPO_REAL,
        db_index=True,
    )
    fecha = models.DateField(db_index=True)
    categoria = models.CharField(max_length=30, choices=CATEGORIA_CHOICES, db_index=True)
    subcategoria = models.CharField(max_length=120, blank=True, default="")
    descripcion = models.CharField(max_length=255)
    proveedor = models.ForeignKey(
        "maestros.Proveedor",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="gastos_proyecto_inversion",
    )
    proveedor_nombre = models.CharField(max_length=160, blank=True, default="")
    monto = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    iva = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    monto_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    metodo_pago = models.CharField(max_length=80, blank=True, default="")
    financiado = models.BooleanField(default=False)
    referencia_compra = models.CharField(max_length=120, blank=True, default="")
    referencia_contable = models.CharField(max_length=120, blank=True, default="")
    orden_compra = models.ForeignKey(
        "compras.OrdenCompra",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="gastos_capex_proyecto",
    )
    recepcion_compra = models.ForeignKey(
        "compras.RecepcionCompra",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="gastos_capex_proyecto",
    )
    evidencia_url = models.CharField(max_length=500, blank=True, default="")
    notas = models.TextField(blank=True, default="")
    capturado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="gastos_proyecto_inversion_capturados",
    )
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha", "-id"]
        verbose_name = "Gasto de inversión"
        verbose_name_plural = "Gastos de inversión"
        indexes = [
            models.Index(fields=["proyecto", "fecha"], name="rpinvexp_project_date_idx"),
            models.Index(fields=["categoria", "fecha"], name="rpinvexp_cat_date_idx"),
            models.Index(fields=["proyecto", "tipo_registro"], name="rpinvexp_project_type_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.proyecto.nombre_proyecto} · {self.fecha} · {self.descripcion}"

    def save(self, *args, **kwargs):
        if not self.monto_total:
            self.monto_total = (self.monto or 0) + (self.iva or 0)
        if self.proveedor_id and not self.proveedor_nombre:
            self.proveedor_nombre = self.proveedor.nombre
        super().save(*args, **kwargs)


class ProyectoInversionPagoDeuda(models.Model):
    proyecto = models.ForeignKey(
        ProyectoInversion,
        on_delete=models.CASCADE,
        related_name="pagos_deuda",
    )
    fecha_pago = models.DateField(db_index=True)
    monto_pago = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    interes_pagado = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    capital_amortizado = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    saldo_insoluto = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    referencia = models.CharField(max_length=120, blank=True, default="")
    notas = models.TextField(blank=True, default="")
    capturado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="pagos_deuda_proyecto_capturados",
    )
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["fecha_pago", "id"]
        verbose_name = "Pago de deuda del proyecto"
        verbose_name_plural = "Pagos de deuda del proyecto"
        indexes = [
            models.Index(fields=["proyecto", "fecha_pago"], name="rpinvdebt_project_date_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.proyecto.nombre_proyecto} · {self.fecha_pago} · {self.monto_pago}"


class ProyectoInversionEscenario(models.Model):
    TIPO_CONSERVADOR = "CONSERVADOR"
    TIPO_BASE = "BASE"
    TIPO_OPTIMISTA = "OPTIMISTA"
    TIPO_PERSONALIZADO = "PERSONALIZADO"
    TIPO_CHOICES = [
        (TIPO_CONSERVADOR, "Conservador"),
        (TIPO_BASE, "Base"),
        (TIPO_OPTIMISTA, "Optimista"),
        (TIPO_PERSONALIZADO, "Personalizado"),
    ]

    ESTATUS_EN_REVISION = "EN_REVISION"
    ESTATUS_CANDIDATO = "CANDIDATO"
    ESTATUS_DESCARTADO = "DESCARTADO"
    ESTATUS_APROBADO_PRELIMINAR = "APROBADO_PRELIMINAR"
    ESTATUS_CHOICES = [
        (ESTATUS_EN_REVISION, "En revision"),
        (ESTATUS_CANDIDATO, "Candidato"),
        (ESTATUS_DESCARTADO, "Descartado"),
        (ESTATUS_APROBADO_PRELIMINAR, "Aprobado preliminar"),
    ]

    proyecto = models.ForeignKey(
        ProyectoInversion,
        on_delete=models.CASCADE,
        related_name="escenarios",
    )
    nombre = models.CharField(max_length=120)
    tipo_escenario = models.CharField(max_length=20, choices=TIPO_CHOICES, default=TIPO_BASE, db_index=True)
    ventas_promedio_mensuales = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    crecimiento_mensual_pct = models.DecimalField(max_digits=8, decimal_places=4, default=0)
    margen_bruto_pct = models.DecimalField(max_digits=8, decimal_places=4, default=0)
    gastos_operativos_mensuales = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    recovery_strategy_override = models.CharField(
        max_length=40,
        choices=ProyectoInversion.RECOVERY_CHOICES,
        blank=True,
        default="",
    )
    recovery_percentage_override = models.DecimalField(max_digits=8, decimal_places=4, null=True, blank=True)
    horizonte_meses = models.PositiveIntegerField(default=24)
    simulacion_hash = models.CharField(max_length=64, blank=True, default="", db_index=True)
    estatus_simulacion = models.CharField(
        max_length=30,
        choices=ESTATUS_CHOICES,
        default=ESTATUS_EN_REVISION,
        db_index=True,
    )
    capturado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="proyectos_inversion_escenarios_capturados",
    )
    notas = models.TextField(blank=True, default="")
    resultados = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["proyecto_id", "tipo_escenario", "nombre"]
        verbose_name = "Escenario del proyecto"
        verbose_name_plural = "Escenarios del proyecto"
        unique_together = [("proyecto", "nombre")]

    def __str__(self) -> str:
        return f"{self.proyecto.nombre_proyecto} · {self.nombre}"


class ProyectoInversionSnapshotMensual(models.Model):
    DATA_SOURCE_FACT = "FACT"
    DATA_SOURCE_FALLBACK = "FALLBACK"
    DATA_SOURCE_ESTIMATED = "ESTIMATED"
    DATA_SOURCE_CHOICES = [
        (DATA_SOURCE_FACT, "Fact"),
        (DATA_SOURCE_FALLBACK, "Fallback"),
        (DATA_SOURCE_ESTIMATED, "Estimado"),
    ]

    HEALTH_GREEN = "GREEN"
    HEALTH_YELLOW = "YELLOW"
    HEALTH_RED = "RED"
    HEALTH_STATUS_CHOICES = [
        (HEALTH_GREEN, "Verde"),
        (HEALTH_YELLOW, "Amarillo"),
        (HEALTH_RED, "Rojo"),
    ]

    proyecto = models.ForeignKey(
        ProyectoInversion,
        on_delete=models.CASCADE,
        related_name="snapshots_mensuales",
    )
    periodo = models.DateField(db_index=True)
    periodo_fin = models.DateField()
    es_parcial = models.BooleanField(default=False)
    ventas_mensuales = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    costo_venta_mensual = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    utilidad_bruta = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    gastos_operativos = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    nomina = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    renta = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    servicios = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    marketing = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    otros_gastos = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    utilidad_operativa = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    flujo_operativo = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    servicio_deuda = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    interes_pagado = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    capital_amortizado = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    saldo_insoluto = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    flujo_libre = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    flujo_para_recuperacion = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    flujo_neto = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    monto_recuperacion_mes = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    recuperacion_acumulada = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    saldo_pendiente = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    porcentaje_recuperado = models.DecimalField(max_digits=8, decimal_places=4, null=True, blank=True)
    cash_on_cash = models.DecimalField(max_digits=8, decimal_places=4, null=True, blank=True)
    roi_mensual = models.DecimalField(max_digits=8, decimal_places=4, null=True, blank=True)
    roi_acumulado = models.DecimalField(max_digits=8, decimal_places=4, null=True, blank=True)
    roi_anualizado = models.DecimalField(max_digits=8, decimal_places=4, null=True, blank=True)
    payback_real_meses = models.DecimalField(max_digits=8, decimal_places=2, null=True, blank=True)
    payback_proyectado_meses = models.DecimalField(max_digits=8, decimal_places=2, null=True, blank=True)
    payback_forecast_meses = models.DecimalField(max_digits=8, decimal_places=2, null=True, blank=True)
    mes_estimado_recuperacion = models.DateField(null=True, blank=True)
    fecha_estimada_recuperacion_forecast = models.DateField(null=True, blank=True)
    confidence_score = models.PositiveSmallIntegerField(default=40)
    data_source = models.CharField(
        max_length=20,
        choices=DATA_SOURCE_CHOICES,
        default=DATA_SOURCE_ESTIMATED,
        db_index=True,
    )
    health_score = models.PositiveSmallIntegerField(default=0)
    health_status = models.CharField(
        max_length=10,
        choices=HEALTH_STATUS_CHOICES,
        default=HEALTH_RED,
    )
    van = models.DecimalField(max_digits=18, decimal_places=2, null=True, blank=True)
    tir = models.DecimalField(max_digits=8, decimal_places=4, null=True, blank=True)
    fuentes = models.JSONField(default=dict, blank=True)
    calculado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-periodo", "proyecto__nombre_proyecto"]
        verbose_name = "Snapshot mensual del proyecto"
        verbose_name_plural = "Snapshots mensuales del proyecto"
        unique_together = [("proyecto", "periodo")]
        indexes = [
            models.Index(fields=["periodo", "proyecto"], name="rpinvsnap_period_project_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.proyecto.nombre_proyecto} · {self.periodo:%Y-%m}"


class ProyectoInversionAlerta(models.Model):
    CODIGO_PAYBACK_RISK = "PAYBACK_RISK"
    CODIGO_LOW_ROI = "LOW_ROI"
    CODIGO_NEGATIVE_FREE_CASHFLOW = "NEGATIVE_FREE_CASHFLOW"
    CODIGO_CAPEX_OVERRUN = "CAPEX_OVERRUN"
    CODIGO_CHOICES = [
        (CODIGO_PAYBACK_RISK, "Payback en riesgo"),
        (CODIGO_LOW_ROI, "ROI bajo"),
        (CODIGO_NEGATIVE_FREE_CASHFLOW, "Flujo libre negativo"),
        (CODIGO_CAPEX_OVERRUN, "Sobreinversión"),
    ]

    SEVERITY_INFO = "INFO"
    SEVERITY_WARNING = "WARNING"
    SEVERITY_CRITICAL = "CRITICAL"
    SEVERITY_CHOICES = [
        (SEVERITY_INFO, "Info"),
        (SEVERITY_WARNING, "Warning"),
        (SEVERITY_CRITICAL, "Critical"),
    ]

    proyecto = models.ForeignKey(
        ProyectoInversion,
        on_delete=models.CASCADE,
        related_name="alertas",
    )
    snapshot = models.ForeignKey(
        ProyectoInversionSnapshotMensual,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="alertas",
    )
    codigo = models.CharField(max_length=40, choices=CODIGO_CHOICES, db_index=True)
    severidad = models.CharField(max_length=10, choices=SEVERITY_CHOICES, default=SEVERITY_WARNING, db_index=True)
    titulo = models.CharField(max_length=140)
    mensaje = models.TextField()
    activa = models.BooleanField(default=True, db_index=True)
    payload = models.JSONField(default=dict, blank=True)
    first_detected_at = models.DateTimeField(default=timezone.now)
    last_detected_at = models.DateTimeField(default=timezone.now)
    resolved_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        ordering = ["-activa", "-last_detected_at", "-id"]
        verbose_name = "Alerta de proyecto de inversión"
        verbose_name_plural = "Alertas de proyectos de inversión"
        indexes = [
            models.Index(fields=["proyecto", "activa"], name="rpinvalert_proj_active_idx"),
            models.Index(fields=["codigo", "activa"], name="rpinvalert_code_active_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.proyecto.nombre_proyecto} · {self.codigo} · {self.severidad}"


class ExpansionPolicyConfig(models.Model):
    nombre = models.CharField(max_length=120, default="Política expansión activa")
    activa = models.BooleanField(default=True, db_index=True)
    min_free_cashflow_total = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    max_debt_to_income_ratio = models.DecimalField(max_digits=8, decimal_places=4, default=Decimal("0.40"))
    max_average_payback_months = models.DecimalField(max_digits=8, decimal_places=2, default=Decimal("24"))
    max_projects_in_risk = models.PositiveIntegerField(default=2)
    notes = models.TextField(blank=True, default="")
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-activa", "-actualizado_en", "-id"]
        verbose_name = "Política global de expansión"
        verbose_name_plural = "Políticas globales de expansión"

    def __str__(self) -> str:
        return self.nombre


class ExpansionZoneScore(models.Model):
    ciudad = models.CharField(max_length=120, db_index=True)
    zona = models.CharField(max_length=120, db_index=True)
    score_estimado = models.DecimalField(max_digits=8, decimal_places=2, default=0)
    ventas_promedio = models.DecimalField(max_digits=18, decimal_places=2, default=0)
    densidad = models.DecimalField(max_digits=10, decimal_places=4, default=0)
    competencia = models.CharField(max_length=180, blank=True, default="")
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-score_estimado", "ciudad", "zona"]
        verbose_name = "Score de zona de expansión"
        verbose_name_plural = "Scores de zonas de expansión"
        unique_together = [("ciudad", "zona")]

    def __str__(self) -> str:
        return f"{self.ciudad} · {self.zona}"


class GastoRecurrente(models.Model):
    """Identidad estable de un gasto fijo; sus condiciones viven en versiones."""

    area = models.ForeignKey(AreaPresupuesto, on_delete=models.PROTECT, related_name="gastos_recurrentes")
    rubro = models.ForeignKey(RubroPresupuesto, on_delete=models.PROTECT, related_name="gastos_recurrentes")
    centro_costo = models.ForeignKey(CentroCosto, on_delete=models.PROTECT, related_name="gastos_recurrentes")
    categoria_gasto = models.ForeignKey(
        CategoriaGasto, on_delete=models.PROTECT, related_name="gastos_recurrentes"
    )
    concepto = models.CharField(max_length=200)
    proveedor = models.CharField(max_length=200, blank=True, default="")
    activo = models.BooleanField(default=True, db_index=True)
    creado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        on_delete=models.SET_NULL,
        related_name="gastos_recurrentes_creados",
    )
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["area__orden", "concepto", "id"]
        verbose_name = "Gasto recurrente"
        verbose_name_plural = "Gastos recurrentes"
        indexes = [models.Index(fields=["area", "activo"], name="gasto_rec_area_activo_idx")]

    def __str__(self) -> str:
        return f"{self.area.nombre} · {self.concepto}"


class GastoRecurrenteVersion(models.Model):
    """Condiciones efectivas de un gasto fijo; una edición agrega una fila."""

    CONDICION_CONTADO = "CONTADO"
    CONDICION_CREDITO = "CREDITO"
    CONDICION_CHOICES = [(CONDICION_CONTADO, "Contado"), (CONDICION_CREDITO, "Crédito")]

    CREDITO_UNICO = "UNICO"
    CREDITO_DIFERIDO = "DIFERIDO"
    CREDITO_CHOICES = [(CREDITO_UNICO, "Un solo vencimiento"), (CREDITO_DIFERIDO, "Diferido")]

    PLAZO_DIAS = "DIAS"
    PLAZO_MESES = "MESES"
    PLAZO_CHOICES = [(PLAZO_DIAS, "Días"), (PLAZO_MESES, "Meses")]

    METODO_EFECTIVO = "EFECTIVO"
    METODO_TRANSFERENCIA = "TRANSFERENCIA"
    METODO_TARJETA = "TARJETA"
    METODO_CHEQUE = "CHEQUE"
    METODO_OTRO = "OTRO"
    METODO_CHOICES = [
        (METODO_EFECTIVO, "Efectivo"),
        (METODO_TRANSFERENCIA, "Transferencia"),
        (METODO_TARJETA, "Tarjeta"),
        (METODO_CHEQUE, "Cheque"),
        (METODO_OTRO, "Otro"),
    ]

    # Un compromiso fijo no siempre se cobra cada mes: hay licencias y pólizas que
    # se renuevan una vez al año. La periodicidad guarda el ciclo real del contrato.
    PERIODICIDAD_CHOICES = [
        (1, "Mensual"),
        (2, "Bimestral"),
        (3, "Trimestral"),
        (6, "Semestral"),
        (12, "Anual"),
    ]
    PERIODICIDADES = tuple(valor for valor, _ in PERIODICIDAD_CHOICES)

    gasto_recurrente = models.ForeignKey(
        GastoRecurrente, on_delete=models.PROTECT, related_name="versiones"
    )
    vigencia_inicio = models.DateField(db_index=True)
    vigencia_fin = models.DateField(null=True, blank=True, db_index=True)
    periodicidad_meses = models.PositiveSmallIntegerField(
        choices=PERIODICIDAD_CHOICES, default=1,
    )
    monto = models.DecimalField(max_digits=18, decimal_places=2)
    dia_vencimiento = models.PositiveSmallIntegerField(default=1)
    condicion_pago = models.CharField(max_length=10, choices=CONDICION_CHOICES, default=CONDICION_CONTADO)
    metodo_pago_previsto = models.CharField(max_length=20, choices=METODO_CHOICES, blank=True, default="")
    tipo_credito = models.CharField(max_length=10, choices=CREDITO_CHOICES, blank=True, default="")
    plazo_cantidad = models.PositiveIntegerField(null=True, blank=True)
    plazo_unidad = models.CharField(max_length=10, choices=PLAZO_CHOICES, blank=True, default="")
    numero_parcialidades = models.PositiveSmallIntegerField(default=1)
    motivo = models.CharField(max_length=300, blank=True, default="")
    archivo_soporte = models.CharField(max_length=300, blank=True, default="")
    creado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        on_delete=models.SET_NULL,
        related_name="versiones_gasto_recurrente_creadas",
    )
    creado_en = models.DateTimeField(default=timezone.now)

    class Meta:
        ordering = ["-vigencia_inicio", "-id"]
        verbose_name = "Versión de gasto recurrente"
        verbose_name_plural = "Versiones de gastos recurrentes"
        constraints = [
            models.UniqueConstraint(
                fields=["gasto_recurrente", "vigencia_inicio"], name="uniq_gasto_rec_vigencia"
            ),
            models.CheckConstraint(
                check=models.Q(monto__gt=0), name="gasto_rec_version_monto_positivo"
            ),
            models.CheckConstraint(
                check=models.Q(dia_vencimiento__gte=1, dia_vencimiento__lte=31),
                name="gasto_rec_dia_vencimiento_valido",
            ),
            models.CheckConstraint(
                check=models.Q(periodicidad_meses__in=(1, 2, 3, 6, 12)),
                name="gasto_rec_periodicidad_valida",
            ),
        ]

    def __str__(self) -> str:
        return f"{self.gasto_recurrente.concepto} · desde {self.vigencia_inicio:%Y-%m-%d}"


class ObligacionGasto(models.Model):
    """Gasto reconocido y compromiso de pago, independiente de sus pagos."""

    ORIGEN_VARIABLE = "VARIABLE"
    ORIGEN_RECURRENTE = "RECURRENTE"
    ORIGEN_CHOICES = [(ORIGEN_VARIABLE, "Variable"), (ORIGEN_RECURRENTE, "Recurrente")]

    CONDICION_CONTADO = GastoRecurrenteVersion.CONDICION_CONTADO
    CONDICION_CREDITO = GastoRecurrenteVersion.CONDICION_CREDITO
    CONDICION_CHOICES = GastoRecurrenteVersion.CONDICION_CHOICES
    CREDITO_UNICO = GastoRecurrenteVersion.CREDITO_UNICO
    CREDITO_DIFERIDO = GastoRecurrenteVersion.CREDITO_DIFERIDO
    CREDITO_CHOICES = GastoRecurrenteVersion.CREDITO_CHOICES
    PLAZO_DIAS = GastoRecurrenteVersion.PLAZO_DIAS
    PLAZO_MESES = GastoRecurrenteVersion.PLAZO_MESES
    PLAZO_CHOICES = GastoRecurrenteVersion.PLAZO_CHOICES
    METODO_EFECTIVO = GastoRecurrenteVersion.METODO_EFECTIVO
    METODO_TRANSFERENCIA = GastoRecurrenteVersion.METODO_TRANSFERENCIA
    METODO_TARJETA = GastoRecurrenteVersion.METODO_TARJETA
    METODO_CHEQUE = GastoRecurrenteVersion.METODO_CHEQUE
    METODO_OTRO = GastoRecurrenteVersion.METODO_OTRO
    METODO_CHOICES = GastoRecurrenteVersion.METODO_CHOICES

    ESTADO_PENDIENTE = "PENDIENTE"
    ESTADO_PARCIAL = "PARCIAL"
    ESTADO_PAGADO = "PAGADO"
    ESTADO_CANCELADO = "CANCELADO"
    ESTADO_CHOICES = [
        (ESTADO_PENDIENTE, "Pendiente"),
        (ESTADO_PARCIAL, "Pago parcial"),
        (ESTADO_PAGADO, "Pagado"),
        (ESTADO_CANCELADO, "Cancelado"),
    ]

    origen = models.CharField(max_length=12, choices=ORIGEN_CHOICES, db_index=True)
    gasto_recurrente = models.ForeignKey(
        GastoRecurrente, null=True, blank=True, on_delete=models.PROTECT, related_name="obligaciones"
    )
    version_recurrente = models.ForeignKey(
        GastoRecurrenteVersion,
        null=True,
        blank=True,
        on_delete=models.PROTECT,
        related_name="obligaciones",
    )
    area = models.ForeignKey(AreaPresupuesto, on_delete=models.PROTECT, related_name="obligaciones_gasto")
    rubro = models.ForeignKey(RubroPresupuesto, on_delete=models.PROTECT, related_name="obligaciones_gasto")
    centro_costo = models.ForeignKey(CentroCosto, on_delete=models.PROTECT, related_name="obligaciones_gasto")
    categoria_gasto = models.ForeignKey(
        CategoriaGasto, on_delete=models.PROTECT, related_name="obligaciones_gasto"
    )
    concepto = models.CharField(max_length=200)
    proveedor = models.CharField(max_length=200, blank=True, default="")
    periodo = models.DateField(db_index=True)
    fecha_gasto = models.DateField()
    fecha_vencimiento = models.DateField(db_index=True)
    monto_reconocido = models.DecimalField(max_digits=18, decimal_places=2)
    condicion_pago = models.CharField(max_length=10, choices=CONDICION_CHOICES, default=CONDICION_CONTADO)
    metodo_pago_previsto = models.CharField(max_length=20, choices=METODO_CHOICES, blank=True, default="")
    tipo_credito = models.CharField(max_length=10, choices=CREDITO_CHOICES, blank=True, default="")
    plazo_cantidad = models.PositiveIntegerField(null=True, blank=True)
    plazo_unidad = models.CharField(max_length=10, choices=PLAZO_CHOICES, blank=True, default="")
    numero_parcialidades = models.PositiveSmallIntegerField(default=1)
    estado = models.CharField(max_length=12, choices=ESTADO_CHOICES, default=ESTADO_PENDIENTE, db_index=True)
    gasto_operativo = models.OneToOneField(
        GastoOperativoMensual,
        null=True,
        blank=True,
        on_delete=models.PROTECT,
        related_name="obligacion_gasto",
    )
    archivo_soporte = models.CharField(max_length=300, blank=True, default="")
    notas = models.TextField(blank=True, default="")
    creado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        on_delete=models.SET_NULL,
        related_name="obligaciones_gasto_creadas",
    )
    creado_en = models.DateTimeField(default=timezone.now)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-periodo", "fecha_vencimiento", "id"]
        verbose_name = "Obligación de gasto"
        verbose_name_plural = "Obligaciones de gasto"
        constraints = [
            models.UniqueConstraint(
                fields=["gasto_recurrente", "periodo"],
                condition=models.Q(gasto_recurrente__isnull=False),
                name="uniq_obligacion_recurrente_periodo",
            ),
            models.CheckConstraint(
                check=models.Q(monto_reconocido__gt=0), name="obligacion_monto_positivo"
            ),
        ]
        indexes = [
            models.Index(fields=["area", "periodo"], name="obligacion_area_periodo_idx"),
            models.Index(fields=["estado", "fecha_vencimiento"], name="obligacion_estado_vence_idx"),
        ]

    @property
    def total_pagado(self) -> Decimal:
        total = self.pagos.aggregate(total=models.Sum("monto"))["total"]
        return total or Decimal("0.00")

    @property
    def saldo_pendiente(self) -> Decimal:
        return max(Decimal("0.00"), self.monto_reconocido - self.total_pagado)

    def __str__(self) -> str:
        return f"{self.periodo:%Y-%m} · {self.concepto} · {self.monto_reconocido}"


class ParcialidadObligacionGasto(models.Model):
    obligacion = models.ForeignKey(ObligacionGasto, on_delete=models.CASCADE, related_name="parcialidades")
    numero = models.PositiveSmallIntegerField()
    fecha_vencimiento = models.DateField(db_index=True)
    monto = models.DecimalField(max_digits=18, decimal_places=2)

    class Meta:
        ordering = ["numero"]
        verbose_name = "Parcialidad de obligación"
        verbose_name_plural = "Parcialidades de obligaciones"
        constraints = [
            models.UniqueConstraint(fields=["obligacion", "numero"], name="uniq_obligacion_parcialidad"),
            models.CheckConstraint(check=models.Q(monto__gt=0), name="parcialidad_monto_positivo"),
        ]

    def __str__(self) -> str:
        return f"{self.obligacion_id} · parcialidad {self.numero}"


class PagoObligacionGasto(models.Model):
    METODO_EFECTIVO = ObligacionGasto.METODO_EFECTIVO
    METODO_TRANSFERENCIA = ObligacionGasto.METODO_TRANSFERENCIA
    METODO_TARJETA = ObligacionGasto.METODO_TARJETA
    METODO_CHEQUE = ObligacionGasto.METODO_CHEQUE
    METODO_OTRO = ObligacionGasto.METODO_OTRO
    METODO_CHOICES = ObligacionGasto.METODO_CHOICES

    obligacion = models.ForeignKey(ObligacionGasto, on_delete=models.PROTECT, related_name="pagos")
    parcialidad = models.ForeignKey(
        ParcialidadObligacionGasto,
        null=True,
        blank=True,
        on_delete=models.PROTECT,
        related_name="pagos",
    )
    fecha_pago = models.DateField(db_index=True)
    monto = models.DecimalField(max_digits=18, decimal_places=2)
    metodo_pago = models.CharField(max_length=20, choices=METODO_CHOICES)
    referencia = models.CharField(max_length=160, blank=True, default="")
    notas = models.TextField(blank=True, default="")
    registrado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        on_delete=models.SET_NULL,
        related_name="pagos_obligacion_registrados",
    )
    registrado_en = models.DateTimeField(default=timezone.now)

    class Meta:
        ordering = ["-fecha_pago", "-id"]
        verbose_name = "Pago de obligación"
        verbose_name_plural = "Pagos de obligaciones"
        constraints = [models.CheckConstraint(check=models.Q(monto__gt=0), name="pago_obligacion_positivo")]

    def __str__(self) -> str:
        return f"{self.obligacion_id} · {self.fecha_pago:%Y-%m-%d} · {self.monto}"


class ExpedienteCedulaIMSS(models.Model):
    TIPO_MENSUAL = "MENSUAL"
    TIPO_BIMESTRAL = "BIMESTRAL"
    TIPO_CHOICES = [
        (TIPO_MENSUAL, "Mensual"),
        (TIPO_BIMESTRAL, "Bimestral"),
    ]

    ESTADO_VALIDO = "VALIDO"
    ESTADO_APLICADO = "APLICADO"
    ESTADO_REEMPLAZADO = "REEMPLAZADO"
    ESTADO_DISCREPANCIA = "DISCREPANCIA"
    ESTADO_CHOICES = [
        (ESTADO_VALIDO, "Válido"),
        (ESTADO_APLICADO, "Aplicado"),
        (ESTADO_REEMPLAZADO, "Reemplazado"),
        (ESTADO_DISCREPANCIA, "Discrepancia"),
    ]

    tipo = models.CharField(max_length=12, choices=TIPO_CHOICES)
    periodo = models.DateField(db_index=True)
    registro_patronal = models.CharField(max_length=20, db_index=True)
    razon_social = models.CharField(max_length=200, blank=True, default="")
    revision = models.PositiveSmallIntegerField(default=1)
    estado = models.CharField(max_length=16, choices=ESTADO_CHOICES)
    total_patronal = models.DecimalField(max_digits=14, decimal_places=2)
    trabajadores = models.PositiveIntegerField(default=0)
    cruzados = models.PositiveIntegerField(default=0)
    sin_cruce = models.PositiveIntegerField(default=0)
    aplicado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.PROTECT,
        related_name="expedientes_cedula_imss_aplicados",
    )
    creado_en = models.DateTimeField(default=timezone.now)
    aplicado_en = models.DateTimeField(null=True, blank=True)
    metadata = models.JSONField(default=dict, blank=True)

    class Meta:
        verbose_name = "Expediente de cédula IMSS"
        verbose_name_plural = "Expedientes de cédulas IMSS"
        constraints = [
            models.UniqueConstraint(
                fields=["tipo", "periodo", "registro_patronal", "revision"],
                name="uniq_cedula_imss_revision",
            ),
            models.UniqueConstraint(
                fields=["tipo", "periodo", "registro_patronal"],
                condition=models.Q(estado="APLICADO"),
                name="uniq_cedula_imss_aplicada",
            ),
        ]
        indexes = [
            models.Index(
                fields=["registro_patronal", "periodo"],
                name="cedula_imss_reg_period_idx",
            ),
        ]

    def __str__(self) -> str:
        return f"{self.registro_patronal} · {self.periodo:%Y-%m} · {self.tipo} · R{self.revision}"


class DocumentoCedulaIMSS(models.Model):
    CLASE_SUA_XLS = "SUA_XLS"
    CLASE_SUA_PDF = "SUA_PDF"
    CLASE_EMA_PDF = "EMA_PDF"
    CLASE_EBA_PDF = "EBA_PDF"
    CLASE_SIPARE_PDF = "SIPARE_PDF"
    CLASE_CHOICES = [
        (CLASE_SUA_XLS, "SUA XLS"),
        (CLASE_SUA_PDF, "SUA PDF"),
        (CLASE_EMA_PDF, "EMA PDF"),
        (CLASE_EBA_PDF, "EBA PDF"),
        (CLASE_SIPARE_PDF, "Comprobante de pago SIPARE PDF"),
    ]

    expediente = models.ForeignKey(
        ExpedienteCedulaIMSS,
        on_delete=models.PROTECT,
        related_name="documentos",
    )
    clase = models.CharField(max_length=12, choices=CLASE_CHOICES)
    nombre_original = models.CharField(max_length=255)
    archivo = models.FileField(upload_to="reportes/cedulas-imss/%Y/%m/")
    sha256 = models.CharField(max_length=64, unique=True)
    tamano = models.PositiveBigIntegerField()
    mime_type = models.CharField(max_length=100)
    total_visible = models.DecimalField(max_digits=14, decimal_places=2, null=True, blank=True)
    metadata = models.JSONField(default=dict, blank=True)

    class Meta:
        verbose_name = "Documento de cédula IMSS"
        verbose_name_plural = "Documentos de cédula IMSS"
        constraints = [
            models.UniqueConstraint(
                fields=["expediente"],
                condition=models.Q(clase__in=["SUA_XLS", "SUA_PDF"]),
                name="uniq_cedula_sua_expediente",
            ),
        ]

    def __str__(self) -> str:
        return self.nombre_original


class DetalleCedulaIMSS(models.Model):
    CRUCE_CRUZADO = "CRUZADO"
    CRUCE_SIN_CRUCE = "SIN_CRUCE"
    CRUCE_CHOICES = [
        (CRUCE_CRUZADO, "Cruzado"),
        (CRUCE_SIN_CRUCE, "Sin cruce"),
    ]

    documento = models.ForeignKey(
        DocumentoCedulaIMSS,
        on_delete=models.PROTECT,
        related_name="detalles",
    )
    empleado = models.ForeignKey(
        "rrhh.Empleado",
        null=True,
        blank=True,
        on_delete=models.PROTECT,
        related_name="detalles_cedula_imss",
    )
    nss = models.CharField(max_length=11, db_index=True)
    nombre_origen = models.CharField(max_length=200)
    dias = models.DecimalField(max_digits=6, decimal_places=2, default=Decimal("0"))
    sdi = models.DecimalField(max_digits=12, decimal_places=2, default=Decimal("0"))
    retiro = models.DecimalField(max_digits=14, decimal_places=2, default=Decimal("0"))
    cesantia_patronal = models.DecimalField(max_digits=14, decimal_places=2, default=Decimal("0"))
    aportacion_vivienda = models.DecimalField(max_digits=14, decimal_places=2, default=Decimal("0"))
    cuota_patronal = models.DecimalField(max_digits=14, decimal_places=2)
    area_codigo = models.CharField(max_length=50, blank=True, default="")
    sucursal = models.ForeignKey(
        "core.Sucursal",
        null=True,
        blank=True,
        on_delete=models.PROTECT,
        related_name="detalles_cedula_imss",
    )
    cruce_estado = models.CharField(max_length=16, choices=CRUCE_CHOICES)

    class Meta:
        verbose_name = "Detalle de cédula IMSS"
        verbose_name_plural = "Detalles de cédula IMSS"
        constraints = [
            models.UniqueConstraint(
                fields=["documento", "nss"],
                name="uniq_cedula_imss_nss",
            ),
            models.CheckConstraint(
                check=(
                    models.Q(cruce_estado="CRUZADO", empleado__isnull=False)
                    | models.Q(cruce_estado="SIN_CRUCE", empleado__isnull=True)
                ),
                name="cedula_imss_cruce_coherente",
            ),
        ]
        indexes = [
            models.Index(
                fields=["empleado", "documento"],
                name="cedula_imss_emp_doc_idx",
            ),
        ]

    def __str__(self) -> str:
        return f"NSS •••••••{self.nss[-4:]} · {self.nombre_origen}"


class ExpedienteISN(models.Model):
    ESTADO_VALIDO = "VALIDO"
    ESTADO_APLICADO = "APLICADO"
    ESTADO_REEMPLAZADO = "REEMPLAZADO"
    ESTADO_DISCREPANCIA = "DISCREPANCIA"
    ESTADO_CHOICES = [
        (value, value.title())
        for value in (
            ESTADO_VALIDO,
            ESTADO_APLICADO,
            ESTADO_REEMPLAZADO,
            ESTADO_DISCREPANCIA,
        )
    ]

    periodo = models.DateField(db_index=True)
    revision = models.PositiveSmallIntegerField(default=1)
    uuid = models.CharField(max_length=36, unique=True)
    cfdi = models.OneToOneField(
        "sat_client.CfdiDescargado",
        on_delete=models.PROTECT,
        related_name="expediente_isn",
    )
    importe_pagado = models.DecimalField(max_digits=14, decimal_places=2)
    base_gravada_calculada = models.DecimalField(max_digits=14, decimal_places=2)
    base_declarada = models.DecimalField(
        max_digits=14,
        decimal_places=2,
        null=True,
        blank=True,
    )
    estado = models.CharField(max_length=16, choices=ESTADO_CHOICES)
    aplicado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.PROTECT,
        related_name="expedientes_isn_aplicados",
    )
    creado_en = models.DateTimeField(default=timezone.now)
    aplicado_en = models.DateTimeField(null=True, blank=True)
    metadata = models.JSONField(default=dict, blank=True)

    class Meta:
        constraints = [
            models.CheckConstraint(
                check=models.Q(periodo__day=1),
                name="isn_periodo_primer_dia",
            ),
            models.CheckConstraint(
                check=models.Q(revision__gte=1),
                name="isn_revision_gte_1",
            ),
            models.CheckConstraint(
                check=models.Q(importe_pagado__gt=0),
                name="isn_importe_pagado_gt_0",
            ),
            models.CheckConstraint(
                check=models.Q(base_gravada_calculada__gte=0),
                name="isn_base_calculada_gte_0",
            ),
            models.CheckConstraint(
                check=(
                    models.Q(base_declarada__isnull=True)
                    | models.Q(base_declarada__gte=0)
                ),
                name="isn_base_declarada_gte_0",
            ),
            models.CheckConstraint(
                check=models.Q(
                    estado__in=(
                        "VALIDO",
                        "APLICADO",
                        "REEMPLAZADO",
                        "DISCREPANCIA",
                    )
                ),
                name="isn_estado_valido",
            ),
            models.CheckConstraint(
                check=(
                    models.Q(
                        estado__in=("APLICADO", "REEMPLAZADO"),
                        aplicado_en__isnull=False,
                    )
                    | (
                        ~models.Q(estado__in=("APLICADO", "REEMPLAZADO"))
                        & models.Q(aplicado_en__isnull=True)
                    )
                ),
                name="isn_aplicacion_fecha_coherente",
            ),
            models.UniqueConstraint(
                fields=["periodo", "revision"],
                name="uniq_isn_periodo_revision",
            ),
            models.UniqueConstraint(
                fields=["periodo"],
                condition=models.Q(estado="APLICADO"),
                name="uniq_isn_aplicado_periodo",
            ),
        ]

    def save(self, *args, **kwargs):
        update_fields = kwargs.get("update_fields")
        if update_fields is not None:
            update_fields = set(update_fields)
            if not update_fields:
                return super().save(*args, **kwargs)
            actualiza_cfdi = bool({"cfdi", "cfdi_id"} & update_fields)
            if "uuid" in update_fields and not actualiza_cfdi:
                raise ValueError("uuid solo puede actualizarse junto con cfdi")
            if actualiza_cfdi and self.cfdi_id:
                self.uuid = self.cfdi.uuid
                update_fields.add("uuid")
            kwargs["update_fields"] = update_fields
        elif self.cfdi_id:
            self.uuid = self.cfdi.uuid
        return super().save(*args, **kwargs)


class DistribucionISNEmpleado(models.Model):
    expediente = models.ForeignKey(
        ExpedienteISN,
        on_delete=models.PROTECT,
        related_name="distribuciones",
    )
    empleado = models.ForeignKey(
        "rrhh.Empleado",
        on_delete=models.PROTECT,
        related_name="distribuciones_isn",
    )
    base_gravada = models.DecimalField(max_digits=14, decimal_places=2)
    monto_isn = models.DecimalField(max_digits=14, decimal_places=2)
    area_codigo = models.CharField(max_length=50)
    sucursal = models.ForeignKey(
        "core.Sucursal",
        on_delete=models.PROTECT,
        related_name="distribuciones_isn",
    )

    class Meta:
        constraints = [
            models.CheckConstraint(
                check=models.Q(base_gravada__gte=0),
                name="isn_dist_base_gte_0",
            ),
            models.CheckConstraint(
                check=models.Q(monto_isn__gte=0),
                name="isn_dist_monto_gte_0",
            ),
            models.UniqueConstraint(
                fields=["expediente", "empleado", "sucursal"],
                name="uniq_isn_expediente_empleado_sucursal",
            )
        ]


class ProductInventoryAuditRunQuerySet(_NoBulkMutationQuerySet):
    pass


class ProductInventoryAuditRun(models.Model):
    class Status(models.TextChoices):
        READY = "READY", "Lista"
        SOURCE_INCOMPLETE = "SOURCE_INCOMPLETE", "Fuente incompleta"

    month = models.DateField(unique=True, db_index=True)
    status = models.CharField(max_length=24, choices=Status.choices, default=Status.READY)
    source_issues = models.JSONField(default=list, blank=True)
    summary = models.JSONField(
        default=default_product_inventory_audit_summary,
        blank=True,
    )
    calculation_fingerprint = models.CharField(max_length=64)
    started_at = models.DateTimeField(null=True, blank=True)
    rebuilt_at = models.DateTimeField(null=True, blank=True)
    last_successful_rebuild_at = models.DateTimeField(null=True, blank=True)
    partial_published = models.BooleanField(default=False)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)
    objects = ProductInventoryAuditRunQuerySet.as_manager()

    class Meta:
        ordering = ["-month", "-created_at"]
        constraints = [
            models.CheckConstraint(
                check=models.Q(month__day=1),
                name="inv_audit_run_month_day_1",
            ),
            models.CheckConstraint(
                check=models.Q(status__in=("READY", "SOURCE_INCOMPLETE")),
                name="inv_audit_run_status_valid",
            ),
        ]
        verbose_name = "Corrida de auditoría de inventario"
        verbose_name_plural = "Corridas de auditoría de inventario"

    def clean(self):
        super().clean()
        if self.month:
            self.month = self.month.replace(day=1)
        _validate_inventory_audit_choice(
            field="status",
            value=self.status,
            allowed_values=self.Status.values,
        )
        _validate_product_inventory_audit_source_issues(self.source_issues)
        _validate_product_inventory_audit_summary(self.summary)

    def save(self, *args, **kwargs):
        _validate_inventory_audit_choice(
            field="status",
            value=self.status,
            allowed_values=self.Status.values,
        )
        _validate_product_inventory_audit_source_issues(self.source_issues)
        _validate_product_inventory_audit_summary(self.summary)
        return super().save(*args, **kwargs)

    def __str__(self) -> str:
        return f"Auditoría de inventario {self.month:%Y-%m}"


class ProductInventoryAuditCaseQuerySet(_NoBulkMutationQuerySet):
    def sold_products(self):
        from pos_bridge.models.product import inventory_consumption_filter

        return self.exclude(inventory_consumption_filter(name_field="product__name", code_field="product__sku"))


class ProductInventoryAuditCase(models.Model):
    class PointClosingStatus(models.TextChoices):
        AVAILABLE = "AVAILABLE", "Disponible"
        PROTECTED = "PROTECTED", "Protegido"

    class MovementStatus(models.TextChoices):
        BALANCED = "BALANCED", "Conciliado"
        NEEDS_EXPLANATION = "NEEDS_EXPLANATION", "Pendiente de explicación"
        PENDING_APPROVAL = "PENDING_APPROVAL", "Explicación pendiente de aprobación"
        RESOLVED = "RESOLVED", "Resuelto y aprobado"
        SOURCE_INCOMPLETE = "SOURCE_INCOMPLETE", "Fuente incompleta"

    class PhysicalStatus(models.TextChoices):
        NOT_AVAILABLE = "NOT_AVAILABLE", "Sin conteo manual"

    class AttentionLevel(models.TextChoices):
        GROUPED = "GROUPED", "Agrupado para revisión"
        NORMAL = "NORMAL", "Revisión normal"
        HIGH = "HIGH", "Atención inmediata"

    class ResponsibleArea(models.TextChoices):
        LOGISTICS = "LOGISTICS", "Logística"
        SALES = "SALES", "Ventas"
        PRODUCTION = "PRODUCTION", "Producción / CEDIS"
        ADMINISTRATION = "ADMINISTRATION", "Administración"

    run = models.ForeignKey(
        ProductInventoryAuditRun,
        on_delete=models.PROTECT,
        related_name="cases",
    )
    month = models.DateField(db_index=True)
    branch = models.ForeignKey(
        "pos_bridge.PointBranch",
        on_delete=models.PROTECT,
        related_name="inventory_audit_cases",
    )
    product = models.ForeignKey(
        "pos_bridge.PointProduct",
        on_delete=models.PROTECT,
        related_name="inventory_audit_cases",
    )
    opening_point = models.DecimalField(max_digits=18, decimal_places=4)
    production = models.DecimalField(max_digits=18, decimal_places=4)
    sales = models.DecimalField(max_digits=18, decimal_places=4)
    waste = models.DecimalField(max_digits=18, decimal_places=4)
    transfer_in = models.DecimalField(max_digits=18, decimal_places=4)
    transfer_out = models.DecimalField(max_digits=18, decimal_places=4)
    conversion_in = models.DecimalField(max_digits=18, decimal_places=4)
    conversion_out = models.DecimalField(max_digits=18, decimal_places=4)
    identified_adjustment = models.DecimalField(max_digits=18, decimal_places=4)
    expected_closing = models.DecimalField(max_digits=18, decimal_places=4)
    point_closing = models.DecimalField(max_digits=18, decimal_places=4)
    difference = models.DecimalField(max_digits=18, decimal_places=4)
    point_closing_status = models.CharField(
        max_length=16,
        choices=PointClosingStatus.choices,
        default=PointClosingStatus.AVAILABLE,
    )
    movement_status = models.CharField(
        max_length=24,
        choices=MovementStatus.choices,
        default=MovementStatus.NEEDS_EXPLANATION,
    )
    physical_status = models.CharField(
        max_length=20,
        choices=PhysicalStatus.choices,
        default=PhysicalStatus.NOT_AVAILABLE,
    )
    attention_level = models.CharField(
        max_length=12,
        choices=AttentionLevel.choices,
        default=AttentionLevel.GROUPED,
        db_index=True,
    )
    responsible_area = models.CharField(
        max_length=20,
        choices=ResponsibleArea.choices,
        default=ResponsibleArea.ADMINISTRATION,
        db_index=True,
    )
    assigned_to = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="inventory_audit_cases_assigned",
    )
    assignment_reason = models.CharField(max_length=240, blank=True, default="")
    investigation_summary = models.JSONField(default=dict, blank=True)
    investigation_fingerprint = models.CharField(
        max_length=64,
        blank=True,
        default="",
        db_index=True,
    )
    last_notified_fingerprint = models.CharField(
        max_length=64,
        blank=True,
        default="",
    )
    investigated_at = models.DateTimeField(null=True, blank=True)
    issue_codes = models.JSONField(default=list, blank=True)
    source_trace = models.JSONField(default=dict, blank=True)
    calculation_fingerprint = models.CharField(max_length=64, db_index=True)
    rebuilt_at = models.DateTimeField()
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)
    objects = ProductInventoryAuditCaseQuerySet.as_manager()

    class Meta:
        ordering = ["month", "branch_id", "product_id"]
        constraints = [
            models.CheckConstraint(
                check=models.Q(month__day=1),
                name="inv_audit_case_month_day_1",
            ),
            models.UniqueConstraint(
                fields=["month", "branch", "product"],
                name="uniq_inv_audit_month_branch_product",
            ),
            models.CheckConstraint(
                check=models.Q(point_closing_status__in=("AVAILABLE", "PROTECTED")),
                name="inv_audit_point_status_valid",
            ),
            models.CheckConstraint(
                check=models.Q(
                    movement_status__in=(
                        "BALANCED",
                        "NEEDS_EXPLANATION",
                        "PENDING_APPROVAL",
                        "RESOLVED",
                        "SOURCE_INCOMPLETE",
                    )
                ),
                name="inv_audit_move_status_valid",
            ),
            models.CheckConstraint(
                check=models.Q(physical_status="NOT_AVAILABLE"),
                name="inv_audit_physical_status_valid",
            ),
        ]
        indexes = [
            models.Index(
                fields=["month", "movement_status"],
                name="inv_audit_month_move_idx",
            ),
            models.Index(fields=["month", "branch"], name="inv_audit_month_branch_idx"),
            models.Index(
                fields=["month", "point_closing_status"],
                name="inv_audit_month_point_idx",
            ),
        ]
        permissions = [
            ("approve_product_inventory_audit", "Puede aprobar auditorías de inventario"),
        ]
        verbose_name = "Caso de auditoría de inventario"
        verbose_name_plural = "Casos de auditoría de inventario"

    def clean(self):
        super().clean()
        if self.month:
            self.month = self.month.replace(day=1)
        if self.run_id and self.month and self.run.month != self.month:
            raise ValidationError({"month": "Debe coincidir con el mes de la corrida."})
        self._validate_statuses()
        _validate_product_inventory_audit_issue_codes(self.issue_codes)
        _validate_product_inventory_audit_source_trace(self.source_trace)

    def save(self, *args, **kwargs):
        if self.run_id and self.month and self.run.month != self.month:
            raise ValidationError({"month": "Debe coincidir con el mes de la corrida."})
        self._validate_statuses()
        _validate_product_inventory_audit_issue_codes(self.issue_codes)
        _validate_product_inventory_audit_source_trace(self.source_trace)
        return super().save(*args, **kwargs)

    def _validate_statuses(self) -> None:
        _validate_inventory_audit_choice(
            field="point_closing_status",
            value=self.point_closing_status,
            allowed_values=self.PointClosingStatus.values,
        )
        _validate_inventory_audit_choice(
            field="movement_status",
            value=self.movement_status,
            allowed_values=self.MovementStatus.values,
        )
        _validate_inventory_audit_choice(
            field="physical_status",
            value=self.physical_status,
            allowed_values=self.PhysicalStatus.values,
        )
        _validate_inventory_audit_choice(
            field="attention_level",
            value=self.attention_level,
            allowed_values=self.AttentionLevel.values,
        )
        _validate_inventory_audit_choice(
            field="responsible_area",
            value=self.responsible_area,
            allowed_values=self.ResponsibleArea.values,
        )

    def __str__(self) -> str:
        return f"{self.month:%Y-%m} · {self.branch} · {self.product}"


class ProductInventoryDocumentaryEventQuerySet(_NoBulkMutationQuerySet):
    def delete(self):
        raise ValidationError("Los eventos documentales son inmutables.")


class ProductInventoryDocumentaryEvent(models.Model):
    class Action(models.TextChoices):
        CLOSE = "CLOSE", "Cierre documental"
        REOPEN = "REOPEN", "Reabrir cierre documental"
        PENDING = "PENDING", "Revisión documental pendiente"

    month = models.DateField(db_index=True)
    branch = models.ForeignKey("pos_bridge.PointBranch", on_delete=models.PROTECT)
    product = models.ForeignKey("pos_bridge.PointProduct", on_delete=models.PROTECT)
    action = models.CharField(max_length=8, choices=Action.choices)
    source_fingerprint = models.CharField(max_length=64)
    evidence = models.JSONField(default=dict)
    reason = models.CharField(max_length=240, blank=True, default="")
    actor = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.PROTECT)
    created_at = models.DateTimeField(auto_now_add=True)
    objects = ProductInventoryDocumentaryEventQuerySet.as_manager()

    class Meta:
        ordering = ["-id"]
        indexes = [
            models.Index(fields=["month", "branch", "product", "-id"], name="inv_doc_pair_latest_idx"),
        ]
        constraints = [
            models.CheckConstraint(check=models.Q(month__day=1), name="inv_doc_month_day_1"),
            models.CheckConstraint(check=models.Q(action__in=("CLOSE", "REOPEN", "PENDING")), name="inv_doc_action_valid"),
        ]

    def save(self, *args, **kwargs):
        if self.pk is not None:
            raise ValidationError("Los eventos documentales son inmutables.")
        return super().save(*args, **kwargs)

    def delete(self, *args, **kwargs):
        raise ValidationError("Los eventos documentales son inmutables.")


class ProductInventoryAuditEventQuerySet(_NoBulkMutationQuerySet):
    _BULK_OPERATION_ERROR = (
        "Los eventos de auditoría no admiten operaciones masivas; "
        "deben registrarse individualmente."
    )

    def update(self, **kwargs):
        raise ValidationError(self._BULK_OPERATION_ERROR)

    def delete(self):
        raise ValidationError(self._BULK_OPERATION_ERROR)


class ProductInventoryAuditEvent(models.Model):
    class Action(models.TextChoices):
        EXPLAIN = "EXPLAIN", "Explicar"
        APPROVE = "APPROVE", "Aprobar"
        REJECT = "REJECT", "Rechazar"
        REOPEN = "REOPEN", "Reabrir"

    case = models.ForeignKey(
        ProductInventoryAuditCase,
        on_delete=models.PROTECT,
        related_name="events",
    )
    action = models.CharField(max_length=12, choices=Action.choices)
    reason_code = models.CharField(max_length=80)
    notes = models.TextField(blank=True, default="")
    evidence = models.FileField(
        storage=inventory_audit_evidence_storage,
        upload_to="",
        null=True,
        blank=True,
    )
    actor = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="product_inventory_audit_events",
    )
    created_at = models.DateTimeField(auto_now_add=True)
    related_event = models.ForeignKey(
        "self",
        null=True,
        blank=True,
        on_delete=models.PROTECT,
        related_name="dependent_events",
    )
    metadata = models.JSONField(default=dict, blank=True)
    objects = ProductInventoryAuditEventQuerySet.as_manager()

    class Meta:
        ordering = ["created_at", "id"]
        default_manager_name = "objects"
        indexes = [
            models.Index(fields=["case", "created_at"], name="inv_audit_event_case_idx"),
        ]
        constraints = [
            models.CheckConstraint(
                check=(
                    ~models.Q(action__in=("APPROVE", "REJECT"))
                    | models.Q(related_event__isnull=False)
                ),
                name="inv_audit_review_has_explain",
            ),
            models.CheckConstraint(
                check=models.Q(action__in=("EXPLAIN", "APPROVE", "REJECT", "REOPEN")),
                name="inv_audit_event_action_valid",
            ),
            models.CheckConstraint(
                check=~models.Q(reason_code__regex=r"^\s*$"),
                name="inv_audit_event_reason_nonempty",
            ),
        ]
        verbose_name = "Evento de auditoría de inventario"
        verbose_name_plural = "Eventos de auditoría de inventario"

    def clean(self):
        super().clean()
        _validate_inventory_audit_choice(
            field="action",
            value=self.action,
            allowed_values=self.Action.values,
        )
        if not isinstance(self.reason_code, str) or not self.reason_code.strip():
            raise ValidationError({"reason_code": "Debe indicar una causa."})
        if not isinstance(self.metadata, dict):
            raise ValidationError({"metadata": "Debe ser un objeto."})
        if self.action in {self.Action.APPROVE, self.Action.REJECT}:
            related = self.related_event
            if (
                related is None
                or related.action != self.Action.EXPLAIN
                or related.case_id != self.case_id
            ):
                raise ValidationError(
                    {"related_event": "Debe apuntar a una explicación del mismo caso."}
                )

    def save(self, *args, **kwargs):
        if not self._state.adding:
            raise ValidationError("Los eventos de auditoría son inmutables.")
        self.full_clean()
        return super().save(*args, **kwargs)

    def delete(self, *args, **kwargs):
        raise ValidationError("Los eventos de auditoría no pueden eliminarse.")

    def __str__(self) -> str:
        return f"{self.case_id} · {self.action} · {self.created_at}"
