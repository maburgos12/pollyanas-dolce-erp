from __future__ import annotations

from decimal import Decimal
import uuid

from django.conf import settings
from django.core.exceptions import NON_FIELD_ERRORS, ValidationError
from django.db import IntegrityError, models, router, transaction
from django.db.models import Q, Sum
from django.utils import timezone

from recetas.utils.normalizacion import normalizar_nombre


class BonoEsquema(models.Model):
    codigo = models.CharField(max_length=60, unique=True, db_index=True)
    nombre = models.CharField(max_length=120)
    departamento = models.CharField(max_length=40, blank=True, default="", db_index=True)
    area = models.CharField(max_length=120, blank=True, default="", db_index=True)
    descripcion = models.TextField(blank=True, default="")
    activo = models.BooleanField(default=True)
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["nombre"]
        verbose_name = "Esquema de bono"
        verbose_name_plural = "Esquemas de bono"

    def __str__(self) -> str:
        return self.nombre

    def save(self, *args, **kwargs):
        if not self.codigo:
            import re

            base = normalizar_nombre(self.nombre or "").upper()
            self.codigo = re.sub(r"[^A-Z0-9]+", "_", base).strip("_")[:60] or "BONO"
        self.codigo = self.codigo.upper().strip()
        self.nombre = (self.nombre or "").strip()
        self.departamento = (self.departamento or "").strip().upper()
        self.area = (self.area or "").strip().upper()
        super().save(*args, **kwargs)


class Empleado(models.Model):
    CONTRATO_FIJO = "FIJO"
    CONTRATO_TEMPORAL = "TEMPORAL"
    CONTRATO_HONORARIOS = "HONORARIOS"
    CONTRATO_CHOICES = [
        (CONTRATO_FIJO, "Fijo"),
        (CONTRATO_TEMPORAL, "Temporal"),
        (CONTRATO_HONORARIOS, "Honorarios"),
    ]
    DEP_ADMINISTRACION = "ADMINISTRACION"
    DEP_VENTAS = "VENTAS"
    DEP_PRODUCCION = "PRODUCCION"
    DEP_RRHH = "RRHH"
    DEP_COMPRAS = "COMPRAS"
    DEP_MANTENIMIENTO = "MANTENIMIENTO"
    DEP_LOGISTICA = "LOGISTICA"
    DEP_MARKETING = "MARKETING"
    DEP_CHOICES = [
        (DEP_ADMINISTRACION, "Administración"),
        (DEP_VENTAS, "Ventas"),
        (DEP_PRODUCCION, "Producción"),
        (DEP_RRHH, "Recursos Humanos"),
        (DEP_COMPRAS, "Compras"),
        (DEP_MANTENIMIENTO, "Mantenimiento"),
        (DEP_LOGISTICA, "Logística"),
        (DEP_MARKETING, "Marketing"),
    ]
    TIPO_POLLYANA = "POLLYANA"
    TIPO_EXTERNO = "EXTERNO"
    TIPO_PERSONAL_CHOICES = [
        (TIPO_POLLYANA, "Pollyana's Dolce"),
        (TIPO_EXTERNO, "Externo / apoyo"),
    ]
    NIVEL_COLABORADOR = "COLABORADOR"
    NIVEL_ENCARGADA = "ENCARGADA"
    NIVEL_SUPERVISION = "SUPERVISION"
    NIVEL_JEFATURA = "JEFATURA"
    NIVEL_DIRECCION = "DIRECCION"
    NIVEL_ORGANIZACIONAL_CHOICES = [
        (NIVEL_COLABORADOR, "Colaborador"),
        (NIVEL_ENCARGADA, "Encargada / encargado"),
        (NIVEL_SUPERVISION, "Supervisión"),
        (NIVEL_JEFATURA, "Jefatura"),
        (NIVEL_DIRECCION, "Dirección"),
    ]
    MARCAJE_AUTO = "AUTO"
    MARCAJE_CUATRO_MARCAS = "CUATRO_MARCAS"
    MARCAJE_DOS_MARCAS = "DOS_MARCAS"
    MARCAJE_RUTA = "RUTA"
    MODALIDAD_MARCAJE_CHOICES = [
        (MARCAJE_AUTO, "Automática según puesto y fuente"),
        (MARCAJE_CUATRO_MARCAS, "Cuatro marcas"),
        (MARCAJE_DOS_MARCAS, "Dos marcas"),
        (MARCAJE_RUTA, "Trabajo en ruta"),
    ]

    codigo = models.CharField(max_length=40, unique=True, blank=True)
    gafete_token = models.UUIDField(default=uuid.uuid4, unique=True, null=True, editable=False)
    nombre = models.CharField(max_length=180)
    nombre_normalizado = models.CharField(max_length=180, db_index=True, editable=False)
    rfc = models.CharField(max_length=20, blank=True, default="", db_index=True)
    curp = models.CharField(max_length=24, blank=True, default="", db_index=True)
    nss = models.CharField(max_length=30, blank=True, default="", db_index=True)
    area = models.CharField(max_length=120, blank=True, default="")
    puesto = models.CharField(max_length=120, blank=True, default="")
    tipo_contrato = models.CharField(max_length=20, choices=CONTRATO_CHOICES, default=CONTRATO_FIJO)
    fecha_ingreso = models.DateField(default=timezone.localdate)
    fecha_nacimiento = models.DateField(null=True, blank=True)
    salario_diario = models.DecimalField(max_digits=12, decimal_places=2, default=Decimal("0"))
    telefono = models.CharField(max_length=40, blank=True, default="")
    email = models.EmailField(blank=True, default="")
    sucursal = models.CharField(max_length=120, blank=True, default="")
    # Fuente única por id (FASE 1). `sucursal` (texto) se conserva como legacy/display
    # mientras los demás consumidores migran a este FK. No emparejar por nombre.
    sucursal_ref = models.ForeignKey(
        "core.Sucursal",
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="empleados",
    )
    departamento_origen = models.CharField(max_length=40, choices=DEP_CHOICES, blank=True, default="", db_index=True)
    departamento = models.CharField(max_length=40, choices=DEP_CHOICES, blank=True, default="", db_index=True)
    puesto_operativo = models.CharField(max_length=80, blank=True, default="", db_index=True)
    modalidad_marcaje = models.CharField(
        max_length=20,
        choices=MODALIDAD_MARCAJE_CHOICES,
        default=MARCAJE_AUTO,
        db_index=True,
        help_text="Define las marcas esperadas; Automática usa puesto y fuente de asistencia.",
    )
    nivel_organizacional = models.CharField(
        max_length=20,
        choices=NIVEL_ORGANIZACIONAL_CHOICES,
        blank=True,
        default="",
        db_index=True,
    )
    jefe_directo = models.ForeignKey(
        "self",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="colaboradores_directos",
    )
    usuario_erp = models.OneToOneField(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="empleado_rrhh",
    )
    tipo_personal = models.CharField(
        max_length=20,
        choices=TIPO_PERSONAL_CHOICES,
        default=TIPO_POLLYANA,
        db_index=True,
    )
    participa_bonos_ventas = models.BooleanField(default=False)
    participa_bonos_produccion = models.BooleanField(default=False)
    bonos_esquemas = models.ManyToManyField(BonoEsquema, blank=True, related_name="empleados")
    banco = models.CharField(max_length=80, blank=True, default="")
    cuenta_clabe = models.CharField(max_length=18, blank=True, default="")
    numero_cuenta = models.CharField(max_length=20, blank=True, default="")
    exento_checador = models.BooleanField(
        default=False,
        help_text="No genera falta automática cuando no hay checada (remoto, oficina sin checador).",
    )
    exento_checador_motivo = models.CharField(max_length=120, blank=True, default="")
    activo = models.BooleanField(default=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["nombre", "id"]
        verbose_name = "Empleado"
        verbose_name_plural = "Empleados"

    def __str__(self) -> str:
        return f"{self.codigo} · {self.nombre}" if self.codigo else self.nombre

    @property
    def sucursal_display(self) -> str:
        """Nombre canónico de la sucursal para mostrar (FK); cae al texto legacy.
        Usar en payloads/UI en vez de `sucursal` (texto) para evitar nombres viejos.
        Prefetch/select_related `sucursal_ref` cuando se itere sobre muchos."""
        if self.sucursal_ref_id:
            return self.sucursal_ref.nombre
        return self.sucursal or ""

    def _generate_codigo(self) -> str:
        yymm = timezone.localdate().strftime("%y%m")
        prefix = f"EMP-{yymm}-"
        seq = Empleado.objects.filter(codigo__startswith=prefix).count() + 1
        return f"{prefix}{seq:03d}"

    @staticmethod
    def _clave_funcion(valor) -> str:
        """Forma comparable de un área: sin acentos ni separadores distintos.

        «Cuartos Fríos», «cuartos_frios» y «CUARTOS FRIOS» dan la misma clave.
        """
        import re

        return re.sub(r"[^A-Z0-9]+", "_", normalizar_nombre(valor or "").upper()).strip("_")

    def _resolver_funcion_operativa(self, valor) -> str:
        """Adopta la escritura del catálogo cuando reconoce el área.

        El catálogo es la autoridad de cómo se escribe cada función: si alguien
        la teclea distinto pero es la misma, se guarda la forma canónica. Lo que
        no reconoce se conserva normalizado en vez de descartarse, para que un
        área nueva no se pierda y quede visible como huérfana.
        """
        clave = self._clave_funcion(valor)
        if not clave:
            return ""
        # ponytail: el catálogo son ~16 filas, se recorre en memoria. Si llegara
        # a crecer, indexar una columna con la clave normalizada.
        for funcion in CatalogoFuncionOperativa.objects.all():
            if self._clave_funcion(funcion.puesto_operativo) == clave:
                return funcion.puesto_operativo
        return normalizar_nombre(valor or "").upper()

    def _validar_reserva_historica_codigo_hik(self) -> None:
        """Impide trasladar el historial del checador al cambiar un código.

        Los expedientes que ya contienen una colisión pueden seguir guardando
        otros campos. La validación solo entra cuando se asigna un código nuevo
        o distinto al valor persistido.
        """
        codigo_anterior = None
        if self.pk:
            codigo_anterior = type(self).objects.filter(pk=self.pk).values_list(
                "codigo", flat=True
            ).first()
        if codigo_anterior == self.codigo:
            return
        if EventoHikCloud.objects.filter(
            codigo_externo__iexact=self.codigo,
            empleado_id__isnull=False,
        ).exclude(empleado_id=self.pk).exists():
            raise ValidationError({
                "codigo": (
                    "Este código Hik conserva historial de otra persona y no "
                    "puede reasignarse. Use la reconciliación auditada de RRHH."
                ),
            })

    @transaction.atomic
    def save(self, *args, **kwargs):
        self.codigo = (self.codigo or "").strip()
        self.nombre_normalizado = normalizar_nombre(self.nombre or "")
        update_fields = kwargs.get("update_fields")
        if update_fields is not None and not update_fields:
            return
        if update_fields is None or "activo" in update_fields:
            anterior = (
                type(self).objects.select_for_update().filter(pk=self.pk)
                .values("activo", "fecha_ingreso", "gafete_token").first()
            ) if self.pk else None
            if anterior:
                # Una ficha cargada antes de una revocación no debe restaurar el QR.
                self.gafete_token = anterior["gafete_token"]
                if self.activo and not anterior["activo"]:
                    ingreso = self.fecha_ingreso if update_fields is None or "fecha_ingreso" in update_fields else anterior["fecha_ingreso"]
                    if EmpleadoBaja.objects.filter(empleado_id=self.pk, fecha_baja__gte=ingreso).exists():
                        raise ValidationError({
                            "activo": "Esta persona tiene una baja; para reingresarla captura una fecha de ingreso posterior a la baja."
                        })
                    self.gafete_token = uuid.uuid4()
            if not self.activo:
                self.gafete_token = None
            if update_fields is not None:
                kwargs["update_fields"] = set(update_fields) | {"gafete_token"}
        # El área y el nivel se comparan contra catálogos cerrados (ver
        # CatalogoFuncionOperativa, que ya normaliza los suyos). Capturar
        # «Preparación» desde la pantalla dejaba un valor que no empata con
        # PREPARACION: la comparación falla en silencio y la persona cae en el
        # destino por omisión sin que nadie lo note. Se normaliza aquí para que
        # el dato entre limpio y sirva igual a todos sus consumidores.
        self.puesto_operativo = self._resolver_funcion_operativa(self.puesto_operativo)
        if update_fields is None or {"puesto", "puesto_operativo"}.intersection(update_fields):
            from .services_catalogos import etiquetas_puestos, puesto_canonico

            canonico = puesto_canonico(self, etiquetas_puestos())
            if self.puesto != canonico:
                self.puesto = canonico
                if update_fields is not None:
                    kwargs["update_fields"] = set(kwargs["update_fields"]) | {"puesto"}
        self.nivel_organizacional = normalizar_nombre(self.nivel_organizacional or "").upper()
        if not self.codigo:
            self.codigo = self._generate_codigo()
        self._validar_reserva_historica_codigo_hik()
        super().save(*args, **kwargs)


class CatalogoFuncionOperativa(models.Model):
    codigo = models.CharField(max_length=80, unique=True, db_index=True)
    etiqueta = models.CharField(max_length=120)
    departamento_origen = models.CharField(max_length=40, choices=Empleado.DEP_CHOICES, blank=True, default="", db_index=True)
    departamento_actual = models.CharField(max_length=40, choices=Empleado.DEP_CHOICES, blank=True, default="", db_index=True)
    puesto_operativo = models.CharField(max_length=80, blank=True, default="", db_index=True)
    nivel_organizacional = models.CharField(
        max_length=20,
        choices=Empleado.NIVEL_ORGANIZACIONAL_CHOICES,
        default=Empleado.NIVEL_COLABORADOR,
        db_index=True,
    )
    activo = models.BooleanField(default=True, db_index=True)
    sistema = models.BooleanField(default=False)
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["departamento_actual", "etiqueta", "codigo"]
        verbose_name = "Función operativa"
        verbose_name_plural = "Funciones operativas"

    def __str__(self) -> str:
        return f"{self.codigo} · {self.etiqueta}"

    def save(self, *args, **kwargs):
        import re

        if not self.codigo:
            base = normalizar_nombre(self.etiqueta or "").upper()
            self.codigo = base
        self.codigo = re.sub(r"[^A-Z0-9_ ]+", " ", normalizar_nombre(self.codigo or "").upper()).strip()[:80]
        self.codigo = re.sub(r"\s+", " ", self.codigo)
        self.etiqueta = (self.etiqueta or "").strip()
        self.departamento_origen = (self.departamento_origen or "").strip().upper()
        self.departamento_actual = (self.departamento_actual or "").strip().upper()
        self.puesto_operativo = (self.puesto_operativo or "").strip().upper()
        self.nivel_organizacional = (self.nivel_organizacional or Empleado.NIVEL_COLABORADOR).strip().upper()
        super().save(*args, **kwargs)


class EmpleadoIdentidadPendiente(models.Model):
    FUENTE_HIKVISION = "hikvision"
    FUENTE_NOMINA = "nomina"
    FUENTE_CHOICES = [
        (FUENTE_HIKVISION, "Hikvision / checador"),
        (FUENTE_NOMINA, "Nómina / lista de raya"),
    ]

    ESTADO_PENDIENTE = "pendiente"
    ESTADO_VINCULADO = "vinculado"
    ESTADO_DESCARTADO = "descartado"
    ESTADO_CHOICES = [
        (ESTADO_PENDIENTE, "Pendiente"),
        (ESTADO_VINCULADO, "Vinculado"),
        (ESTADO_DESCARTADO, "Descartado"),
    ]

    fuente = models.CharField(max_length=20, choices=FUENTE_CHOICES, db_index=True)
    codigo_externo = models.CharField(max_length=40, db_index=True)
    nombre_externo = models.CharField(max_length=180)
    nombre_normalizado = models.CharField(max_length=180, db_index=True, editable=False)
    empleado_sugerido = models.ForeignKey(
        Empleado,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="identidades_sugeridas",
    )
    estado = models.CharField(max_length=20, choices=ESTADO_CHOICES, default=ESTADO_PENDIENTE, db_index=True)
    notas = models.TextField(blank=True, default="")
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)
    resuelto_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="identidades_rrhh_resueltas",
    )
    resuelto_en = models.DateTimeField(null=True, blank=True)

    class Meta:
        unique_together = ("fuente", "codigo_externo")
        ordering = ["estado", "-actualizado_en"]
        verbose_name = "Identidad pendiente de empleado"
        verbose_name_plural = "Identidades pendientes de empleados"

    def save(self, *args, **kwargs):
        self.codigo_externo = (self.codigo_externo or "").strip()
        self.nombre_externo = (self.nombre_externo or "").strip()
        self.nombre_normalizado = normalizar_nombre(self.nombre_externo or "")
        super().save(*args, **kwargs)

    def __str__(self) -> str:
        return f"{self.codigo_externo} · {self.nombre_externo}"


class EventoHikCloud(models.Model):
    """Recibo durable e idempotente de un evento crudo de Hik-Connect."""

    ESTADO_RECIBIDO = "received"
    ESTADO_ACEPTADO = "accepted"
    ESTADO_DIFERIDO = "deferred"
    ESTADO_RECHAZADO = "rejected"
    ESTADO_CHOICES = [
        (ESTADO_RECIBIDO, "Recibido"),
        (ESTADO_ACEPTADO, "Aceptado"),
        (ESTADO_DIFERIDO, "Diferido"),
        (ESTADO_RECHAZADO, "Rechazado"),
    ]

    fuente = models.CharField(max_length=32, db_index=True)
    event_id = models.CharField(max_length=128)
    payload_hash = models.CharField(max_length=64)
    payload = models.JSONField()
    codigo_externo = models.CharField(max_length=80, db_index=True)
    ocurrido_en = models.DateTimeField(db_index=True)
    tipo_evento = models.CharField(max_length=20)
    device_id = models.CharField(max_length=128, blank=True, default="")
    empleado = models.ForeignKey(
        Empleado,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="eventos_hik_cloud",
    )
    estado = models.CharField(
        max_length=20,
        choices=ESTADO_CHOICES,
        default=ESTADO_RECIBIDO,
        db_index=True,
    )
    reason_code = models.CharField(max_length=64, blank=True, default="")
    retryable = models.BooleanField(default=False)
    projection_status = models.CharField(max_length=20, default="pending", db_index=True)
    effects_status = models.CharField(max_length=20, default="pending", db_index=True)
    projection_version = models.PositiveIntegerField(default=1)
    effects_version = models.PositiveIntegerField(default=0)
    intentos = models.PositiveIntegerField(default=1)
    conflict_count = models.PositiveIntegerField(default=0)
    last_conflict_hash = models.CharField(max_length=64, blank=True, default="")
    ultimo_error = models.TextField(blank=True, default="")
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)
    procesado_en = models.DateTimeField(null=True, blank=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["fuente", "event_id"],
                name="uniq_evento_hik_cloud_fuente_event_id",
            ),
        ]
        ordering = ["creado_en", "id"]
        verbose_name = "Evento crudo de Hik-Connect"
        verbose_name_plural = "Eventos crudos de Hik-Connect"

    def __str__(self) -> str:
        return f"{self.fuente}:{self.event_id}"


class EstadoIntegracionHik(models.Model):
    ESTADO_HEALTHY = "healthy"
    ESTADO_RECOVERING = "recovering"
    ESTADO_ACTION_REQUIRED = "action_required"
    ESTADO_CHOICES = [
        (ESTADO_HEALTHY, "Al día"),
        (ESTADO_RECOVERING, "Recuperándose"),
        (ESTADO_ACTION_REQUIRED, "Requiere acción"),
    ]

    nombre = models.CharField(max_length=40, unique=True, default="hikconnect_cloud")
    estado = models.CharField(
        max_length=24,
        choices=ESTADO_CHOICES,
        default=ESTADO_RECOVERING,
        db_index=True,
    )
    ultimo_ciclo_en = models.DateTimeField(null=True, blank=True)
    ultimo_exito_en = models.DateTimeField(null=True, blank=True)
    ultima_marca_cloud_en = models.DateTimeField(null=True, blank=True)
    outbox_pending = models.PositiveIntegerField(default=0)
    identity_deferred = models.PositiveIntegerField(default=0)
    failure_count = models.PositiveIntegerField(default=0)
    incident_key = models.CharField(max_length=128, blank=True, default="")
    ultimo_error = models.TextField(blank=True, default="")
    reportado_en = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = "Estado de integración Hik-Connect"
        verbose_name_plural = "Estados de integración Hik-Connect"

    def __str__(self) -> str:
        return f"{self.nombre}: {self.get_estado_display()}"


class NominaPeriodo(models.Model):
    TIPO_SEMANAL = "SEMANAL"
    TIPO_QUINCENAL = "QUINCENAL"
    TIPO_MENSUAL = "MENSUAL"
    TIPO_EXTRAORDINARIA = "EXTRAORDINARIA"
    TIPO_CHOICES = [
        (TIPO_SEMANAL, "Semanal"),
        (TIPO_QUINCENAL, "Quincenal"),
        (TIPO_MENSUAL, "Mensual"),
        (TIPO_EXTRAORDINARIA, "Extraordinaria"),
    ]

    ESTATUS_BORRADOR = "BORRADOR"
    ESTATUS_CERRADA = "CERRADA"
    ESTATUS_PAGADA = "PAGADA"
    ESTATUS_CHOICES = [
        (ESTATUS_BORRADOR, "Borrador"),
        (ESTATUS_CERRADA, "Cerrada"),
        (ESTATUS_PAGADA, "Pagada"),
    ]

    folio = models.CharField(max_length=40, unique=True, blank=True)
    tipo_periodo = models.CharField(max_length=20, choices=TIPO_CHOICES, default=TIPO_QUINCENAL)
    fecha_inicio = models.DateField()
    fecha_fin = models.DateField()
    estatus = models.CharField(max_length=20, choices=ESTATUS_CHOICES, default=ESTATUS_BORRADOR)
    total_bruto = models.DecimalField(max_digits=14, decimal_places=2, default=Decimal("0"))
    total_descuentos = models.DecimalField(max_digits=14, decimal_places=2, default=Decimal("0"))
    total_neto = models.DecimalField(max_digits=14, decimal_places=2, default=Decimal("0"))
    notas = models.TextField(blank=True, default="")
    created_by = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="nominas_creadas",
    )
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha_fin", "-id"]
        verbose_name = "Nómina periodo"
        verbose_name_plural = "Nóminas periodos"

    def __str__(self) -> str:
        return self.folio or f"Nómina {self.id}"

    def _generate_folio(self) -> str:
        period = self.fecha_inicio.strftime("%Y%m")
        prefix = f"NOM-{period}-"
        seq = NominaPeriodo.objects.filter(folio__startswith=prefix).count() + 1
        return f"{prefix}{seq:03d}"

    def recompute_totals(self) -> None:
        agg = self.lineas.aggregate(
            bruto=Sum("total_percepciones"),
            descuentos=Sum("descuentos"),
            neto=Sum("neto_calculado"),
        )
        self.total_bruto = agg.get("bruto") or Decimal("0")
        self.total_descuentos = agg.get("descuentos") or Decimal("0")
        self.total_neto = agg.get("neto") or Decimal("0")

    def save(self, *args, **kwargs):
        if not self.folio:
            self.folio = self._generate_folio()
        super().save(*args, **kwargs)


class NominaLinea(models.Model):
    SNAPSHOT_CREACION = "CREACION"
    SNAPSHOT_LISTA_RAYA = "LISTA_RAYA"
    SNAPSHOT_CAPTURA_EXPLICITA = "CAPTURA_EXPLICITA"
    SNAPSHOT_HISTORICA = "HISTORICA"
    SNAPSHOT_ORIGEN_CHOICES = [
        (SNAPSHOT_CREACION, "Creación de línea"),
        (SNAPSHOT_LISTA_RAYA, "Importación de lista de raya"),
        (SNAPSHOT_CAPTURA_EXPLICITA, "Captura explícita posterior"),
        (SNAPSHOT_HISTORICA, "Documento histórico conciliado"),
    ]

    periodo = models.ForeignKey(NominaPeriodo, on_delete=models.CASCADE, related_name="lineas")
    empleado = models.ForeignKey(Empleado, on_delete=models.PROTECT, related_name="lineas_nomina")
    sucursal_snapshot = models.ForeignKey(
        "core.Sucursal",
        on_delete=models.PROTECT,
        null=True,
        blank=True,
        related_name="lineas_nomina_snapshot",
    )
    departamento_snapshot = models.CharField(max_length=50, blank=True, default="")
    puesto_operativo_snapshot = models.CharField(max_length=80, null=True, blank=True, default=None)
    nivel_organizacional_snapshot = models.CharField(max_length=30, null=True, blank=True, default=None)
    snapshot_origen = models.CharField(
        max_length=24,
        choices=SNAPSHOT_ORIGEN_CHOICES,
        blank=True,
        default="",
    )
    snapshot_capturado_en = models.DateTimeField(null=True, blank=True)
    dias_trabajados = models.DecimalField(max_digits=6, decimal_places=2, default=Decimal("0"))
    horas_trabajadas = models.DecimalField(max_digits=8, decimal_places=2, default=Decimal("0"))
    horas_dia = models.DecimalField(max_digits=6, decimal_places=2, default=Decimal("0"))
    horas_extra = models.DecimalField(max_digits=8, decimal_places=2, default=Decimal("0"))
    ausencias = models.DecimalField(max_digits=6, decimal_places=2, default=Decimal("0"))
    incapacidades = models.DecimalField(max_digits=6, decimal_places=2, default=Decimal("0"))
    sdi = models.DecimalField("Salario diario integrado", max_digits=12, decimal_places=2, default=Decimal("0"))
    sbc = models.DecimalField("Salario base cotización", max_digits=12, decimal_places=2, default=Decimal("0"))
    salario_base = models.DecimalField(max_digits=12, decimal_places=2, default=Decimal("0"))
    bonos = models.DecimalField(max_digits=12, decimal_places=2, default=Decimal("0"))
    descuentos = models.DecimalField(max_digits=12, decimal_places=2, default=Decimal("0"))
    total_percepciones = models.DecimalField(max_digits=12, decimal_places=2, default=Decimal("0"))
    otros_pagos = models.DecimalField(max_digits=12, decimal_places=2, default=Decimal("0"))
    neto_calculado = models.DecimalField(max_digits=12, decimal_places=2, default=Decimal("0"))
    observaciones = models.TextField(blank=True, default="")
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        unique_together = ("periodo", "empleado")
        ordering = ["empleado__nombre", "id"]
        verbose_name = "Línea nómina"
        verbose_name_plural = "Líneas nómina"

    def __str__(self) -> str:
        return f"{self.periodo.folio} · {self.empleado.nombre}"

    def save(self, *args, **kwargs):
        if self._state.adding:
            historica = self.snapshot_origen == self.SNAPSHOT_HISTORICA
            if self.sucursal_snapshot_id is None and not historica:
                self.sucursal_snapshot_id = self.empleado.sucursal_ref_id
            if not self.departamento_snapshot and not historica:
                self.departamento_snapshot = self.empleado.departamento or ""
            if not historica:
                if self.puesto_operativo_snapshot is None:
                    self.puesto_operativo_snapshot = self.empleado.puesto_operativo or ""
                if self.nivel_organizacional_snapshot is None:
                    self.nivel_organizacional_snapshot = self.empleado.nivel_organizacional or ""
            if self.sucursal_snapshot_id and self.departamento_snapshot:
                self.snapshot_origen = self.snapshot_origen or self.SNAPSHOT_CREACION
                self.snapshot_capturado_en = self.snapshot_capturado_en or timezone.now()
        elif self.pk:
            snapshot_actual = type(self).objects.filter(pk=self.pk).values(
                "sucursal_snapshot_id",
                "departamento_snapshot",
                "puesto_operativo_snapshot",
                "nivel_organizacional_snapshot",
                "snapshot_origen",
                "snapshot_capturado_en",
            ).first()
            if snapshot_actual:
                self.sucursal_snapshot_id = snapshot_actual["sucursal_snapshot_id"]
                self.departamento_snapshot = snapshot_actual["departamento_snapshot"]
                self.puesto_operativo_snapshot = snapshot_actual["puesto_operativo_snapshot"]
                self.nivel_organizacional_snapshot = snapshot_actual["nivel_organizacional_snapshot"]
                self.snapshot_origen = snapshot_actual["snapshot_origen"]
                self.snapshot_capturado_en = snapshot_actual["snapshot_capturado_en"]
        if self.snapshot_origen != self.SNAPSHOT_HISTORICA and (self.salario_base or Decimal("0")) <= 0 and (self.empleado.salario_diario or Decimal("0")) > 0:
            self.salario_base = (self.empleado.salario_diario or Decimal("0")) * (self.dias_trabajados or Decimal("0"))
        self.total_percepciones = (self.salario_base or Decimal("0")) + (self.bonos or Decimal("0"))
        self.neto_calculado = self.total_percepciones + (self.otros_pagos or Decimal("0")) - (self.descuentos or Decimal("0"))
        super().save(*args, **kwargs)


class NominaConceptoLinea(models.Model):
    TIPO_PERCEPCION = "PERCEPCION"
    TIPO_DEDUCCION = "DEDUCCION"
    TIPO_OBLIGACION = "OBLIGACION"
    TIPO_OTRO_PAGO = "OTRO_PAGO"
    TIPO_CHOICES = [
        (TIPO_PERCEPCION, "Percepción"),
        (TIPO_DEDUCCION, "Deducción"),
        (TIPO_OBLIGACION, "Obligación"),
        (TIPO_OTRO_PAGO, "Otro pago sin percepción salarial"),
    ]

    linea = models.ForeignKey(NominaLinea, on_delete=models.CASCADE, related_name="conceptos")
    tipo = models.CharField(max_length=20, choices=TIPO_CHOICES)
    codigo_concepto = models.CharField(max_length=20, blank=True, default="")
    nombre = models.CharField(max_length=180)
    valor = models.DecimalField(max_digits=12, decimal_places=2, default=Decimal("0"))
    importe = models.DecimalField(max_digits=12, decimal_places=2, default=Decimal("0"))
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["linea__empleado__nombre", "tipo", "codigo_concepto", "id"]
        verbose_name = "Concepto de línea nómina"
        verbose_name_plural = "Conceptos de líneas nómina"

    def __str__(self) -> str:
        return f"{self.linea} · {self.codigo_concepto} {self.nombre}"


class NominaImportacion(models.Model):
    ESTATUS_SIMULADA = "SIMULADA"
    ESTATUS_IMPORTADA = "IMPORTADA"
    ESTATUS_ERROR = "ERROR"
    ESTATUS_SOPORTE = "SOPORTE"
    ESTATUS_CHOICES = [
        (ESTATUS_SIMULADA, "Simulada"),
        (ESTATUS_IMPORTADA, "Importada"),
        (ESTATUS_ERROR, "Error"),
        (ESTATUS_SOPORTE, "Soporte sin modificar nómina"),
    ]

    archivo_nombre = models.CharField(max_length=255)
    archivo_hash = models.CharField(max_length=64, db_index=True)
    archivo_contenido = models.BinaryField(null=True, blank=True)
    periodo = models.ForeignKey(
        NominaPeriodo,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="importaciones",
    )
    estatus = models.CharField(max_length=20, choices=ESTATUS_CHOICES, default=ESTATUS_SIMULADA)
    empleados_detectados = models.PositiveIntegerField(default=0)
    total_percepciones = models.DecimalField(max_digits=14, decimal_places=2, default=Decimal("0"))
    total_deducciones = models.DecimalField(max_digits=14, decimal_places=2, default=Decimal("0"))
    total_neto = models.DecimalField(max_digits=14, decimal_places=2, default=Decimal("0"))
    resumen = models.JSONField(default=dict, blank=True)
    created_by = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="nomina_importaciones",
    )
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-created_at", "-id"]
        verbose_name = "Importación de nómina"
        verbose_name_plural = "Importaciones de nómina"
        constraints = [
            models.UniqueConstraint(fields=["periodo", "archivo_hash"],
                condition=models.Q(estatus="SOPORTE"), name="nomina_soporte_periodo_hash_unique"),
        ]

    def __str__(self) -> str:
        return f"{self.archivo_nombre} · {self.estatus}"


class EmpleadoBaja(models.Model):
    MOTIVO_ABANDONO = "abandono"
    MOTIVO_MEJOR_OPORTUNIDAD = "mejor_oportunidad"
    MOTIVO_CAMBIO_DOMICILIO = "cambio_domicilio"
    MOTIVO_AMBIENTE = "ambiente"
    MOTIVO_REMUNERACION = "remuneracion"
    MOTIVO_NO_APTO = "no_apto"
    MOTIVO_OTRO = "otro"
    MOTIVO_CHOICES = [
        (MOTIVO_ABANDONO, "Abandono laboral"),
        (MOTIVO_MEJOR_OPORTUNIDAD, "Mejor oportunidad de empleo"),
        (MOTIVO_CAMBIO_DOMICILIO, "Cambio de domicilio"),
        (MOTIVO_AMBIENTE, "Mal ambiente laboral"),
        (MOTIVO_REMUNERACION, "Baja remuneración"),
        (MOTIVO_NO_APTO, "No apto"),
        (MOTIVO_OTRO, "Otro"),
    ]

    empleado = models.ForeignKey(
        "rrhh.Empleado",
        null=True,
        blank=True,
        on_delete=models.PROTECT,
        related_name="bajas_rrhh",
    )
    nombre = models.CharField(max_length=180)
    area = models.CharField(max_length=120, blank=True, default="")
    puesto = models.CharField(max_length=120, blank=True, default="")
    tipo_contrato = models.CharField(max_length=20, choices=Empleado.CONTRATO_CHOICES, default=Empleado.CONTRATO_FIJO)
    fecha_ingreso = models.DateField()
    fecha_baja = models.DateField()
    motivo = models.CharField(max_length=32, choices=MOTIVO_CHOICES, default=MOTIVO_OTRO)
    observacion = models.TextField(blank=True, default="")
    creado_por = models.ForeignKey(settings.AUTH_USER_MODEL, null=True, blank=True, on_delete=models.SET_NULL)
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-fecha_baja", "nombre"]
        verbose_name = "Baja de empleado"
        verbose_name_plural = "Bajas de empleados"

    @property
    def antiguedad_meses(self) -> Decimal:
        if not self.fecha_ingreso or not self.fecha_baja:
            return Decimal("0")
        dias = max((self.fecha_baja - self.fecha_ingreso).days, 0)
        return (Decimal(dias) / (Decimal("365") / Decimal("12"))).quantize(Decimal("0.01"))

    @property
    def en_periodo_prueba(self) -> bool:
        return self.antiguedad_meses <= Decimal("3")

    @transaction.atomic
    def save(self, *args, **kwargs):
        creating = self._state.adding
        if self.empleado_id:
            if creating:
                Empleado.objects.select_for_update().get(pk=self.empleado_id)
            if creating and self.nombre and normalizar_nombre(self.nombre) != normalizar_nombre(self.empleado.nombre):
                raise ValidationError({"empleado": "La ficha seleccionada no corresponde al nombre de la baja."})
            self.nombre = self.nombre or self.empleado.nombre
            self.area = self.area or self.empleado.area
            self.puesto = self.puesto or self.empleado.puesto
            self.tipo_contrato = self.tipo_contrato or self.empleado.tipo_contrato
            self.fecha_ingreso = self.fecha_ingreso or self.empleado.fecha_ingreso
            if creating and type(self).objects.filter(empleado_id=self.empleado_id, fecha_baja=self.fecha_baja).exists():
                raise ValidationError({"fecha_baja": "Esta persona ya tiene una baja registrada en esa fecha."})
        elif creating:
            nombre_normalizado = normalizar_nombre(self.nombre or "")
            if not nombre_normalizado:
                raise ValidationError({"nombre": "Escribe el nombre o selecciona una ficha de empleado."})
            if Empleado.objects.filter(nombre_normalizado=nombre_normalizado).exists():
                raise ValidationError({"empleado": "Esta persona ya existe en el catálogo; selecciona su ficha."})
            if any(
                normalizar_nombre(nombre) == nombre_normalizado
                for nombre in type(self).objects.filter(fecha_baja=self.fecha_baja).values_list("nombre", flat=True)
            ):
                raise ValidationError({"fecha_baja": "Esta baja ya está registrada en esa fecha."})
        super().save(*args, **kwargs)
        # Invariante: registrar una baja desactiva al empleado en todo el ERP,
        # sin importar la ruta de captura (vistas, admin, shell, imports).
        if creating and self.empleado_id:
            from rrhh.services_identidad import desactivar_identidad_operativa_empleado

            desactivar_identidad_operativa_empleado(self.empleado)

    def __str__(self) -> str:
        return f"{self.nombre} · {self.fecha_baja}"


class PlantillaAutorizada(models.Model):
    anio = models.PositiveSmallIntegerField()
    mes = models.PositiveSmallIntegerField(null=True, blank=True, help_text="Vacío aplica como plantilla base anual")
    area = models.CharField(max_length=120)
    puesto = models.CharField(max_length=120, blank=True, default="")
    cantidad = models.PositiveSmallIntegerField(default=0)
    notas = models.CharField(max_length=200, blank=True, default="")
    actualizado_por = models.ForeignKey(settings.AUTH_USER_MODEL, null=True, blank=True, on_delete=models.SET_NULL)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        unique_together = [("anio", "mes", "area", "puesto")]
        ordering = ["-anio", "-mes", "area", "puesto"]
        verbose_name = "Plantilla autorizada"
        verbose_name_plural = "Plantillas autorizadas"

    def __str__(self) -> str:
        periodo = f"{self.anio}-{self.mes:02d}" if self.mes else str(self.anio)
        puesto = f" · {self.puesto}" if self.puesto else ""
        return f"{periodo} · {self.area}{puesto}: {self.cantidad}"


class VacanteRRHH(models.Model):
    ESTADO_SOLICITADA = "solicitada"
    ESTADO_REVISION_RRHH = "revision_rrhh"
    ESTADO_PENDIENTE_DIRECCION = "pendiente_direccion"
    ESTADO_AUTORIZADA = "autorizada"
    ESTADO_RECLUTAMIENTO = "reclutamiento"
    ESTADO_CUBIERTA = "cubierta"
    ESTADO_PAUSADA = "pausada"
    ESTADO_DEVUELTA_CORRECCION = "devuelta_correccion"
    ESTADO_RECHAZADA = "rechazada"
    ESTADO_CANCELADA = "cancelada"
    ESTADO_CHOICES = [
        (ESTADO_SOLICITADA, "Solicitada"),
        (ESTADO_REVISION_RRHH, "En revisión RRHH"),
        (ESTADO_PENDIENTE_DIRECCION, "Pendiente autorización"),
        (ESTADO_AUTORIZADA, "Autorizada"),
        (ESTADO_RECLUTAMIENTO, "En reclutamiento"),
        (ESTADO_CUBIERTA, "Cubierta"),
        (ESTADO_PAUSADA, "Pausada"),
        (ESTADO_DEVUELTA_CORRECCION, "Devuelta a corrección"),
        (ESTADO_RECHAZADA, "Rechazada"),
        (ESTADO_CANCELADA, "Cancelada"),
    ]

    TIPO_REEMPLAZO = "reemplazo"
    TIPO_NUEVA_POSICION = "nueva_posicion"
    TIPO_TEMPORAL = "temporal"
    TIPO_CHOICES = [
        (TIPO_REEMPLAZO, "Reemplazo"),
        (TIPO_NUEVA_POSICION, "Nueva posición"),
        (TIPO_TEMPORAL, "Temporal"),
    ]

    PRIORIDAD_NORMAL = "normal"
    PRIORIDAD_ALTA = "alta"
    PRIORIDAD_URGENTE = "urgente"
    PRIORIDAD_CHOICES = [
        (PRIORIDAD_NORMAL, "Normal"),
        (PRIORIDAD_ALTA, "Alta"),
        (PRIORIDAD_URGENTE, "Urgente"),
    ]

    AUTORIZACION_JEFE_DIRECTO = "jefe_directo"
    AUTORIZACION_DIRECCION = "direccion_general"
    AUTORIZACION_CHOICES = [
        (AUTORIZACION_JEFE_DIRECTO, "Jefe directo"),
        (AUTORIZACION_DIRECCION, "Dirección General"),
    ]

    folio = models.CharField(max_length=20, unique=True, blank=True, editable=False)
    sucursal = models.ForeignKey(
        "core.Sucursal",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="vacantes_rrhh",
    )
    departamento = models.CharField(max_length=40, choices=Empleado.DEP_CHOICES, blank=True, default="")
    area = models.CharField(max_length=120)
    puesto = models.CharField(max_length=120)
    cantidad_solicitada = models.PositiveSmallIntegerField(default=1)
    tipo_solicitud = models.CharField(max_length=20, choices=TIPO_CHOICES, default=TIPO_REEMPLAZO)
    prioridad = models.CharField(max_length=12, choices=PRIORIDAD_CHOICES, default=PRIORIDAD_NORMAL)
    fecha_solicitada = models.DateField()
    fecha_necesaria = models.DateField(null=True, blank=True)
    estado = models.CharField(max_length=24, choices=ESTADO_CHOICES, default=ESTADO_SOLICITADA)
    fecha_cubierta = models.DateField(null=True, blank=True)
    empleado_cubrio = models.ForeignKey(
        "rrhh.Empleado",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="vacantes_cubiertas",
    )
    motivo_no_cubierta = models.TextField(blank=True, default="")
    motivo_solicitud = models.TextField(blank=True, default="")
    sugerencias = models.TextField(blank=True, default="")
    solicitado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="vacantes_solicitadas",
    )
    validado_rrhh_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="vacantes_validadas_rrhh",
    )
    fecha_validacion_rrhh = models.DateTimeField(null=True, blank=True)
    autorizado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="vacantes_autorizadas",
    )
    autorizador_asignado = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="vacantes_por_autorizar",
    )
    tipo_autorizacion = models.CharField(
        max_length=24,
        choices=AUTORIZACION_CHOICES,
        default=AUTORIZACION_JEFE_DIRECTO,
        db_index=True,
    )
    requiere_direccion = models.BooleanField(default=False, db_index=True)
    fecha_autorizacion = models.DateTimeField(null=True, blank=True)
    rechazado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="vacantes_rechazadas",
    )
    fecha_rechazo = models.DateTimeField(null=True, blank=True)
    motivo_rechazo = models.TextField(blank=True, default="")
    creado_por = models.ForeignKey(settings.AUTH_USER_MODEL, null=True, blank=True, on_delete=models.SET_NULL)
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha_solicitada", "area", "puesto"]
        verbose_name = "Vacante RRHH"
        verbose_name_plural = "Vacantes RRHH"

    @property
    def cubiertas_count(self) -> int:
        if not self.pk:
            return 0
        return self.coberturas.count()

    @property
    def pendientes_count(self) -> int:
        return max(int(self.cantidad_solicitada or 1) - self.cubiertas_count, 0)

    @property
    def esta_completa(self) -> bool:
        return self.pendientes_count == 0

    @property
    def dias_en_cubrir(self) -> int | None:
        if not self.fecha_cubierta:
            return None
        return max((self.fecha_cubierta - self.fecha_solicitada).days, 0)

    def save(self, *args, **kwargs):
        if not self.folio:
            import random
            import string

            today = timezone.localdate()
            while True:
                sufijo = "".join(random.choices(string.digits, k=4))
                folio = f"VAC-{today.strftime('%y%m')}-{sufijo}"
                if not VacanteRRHH.objects.filter(folio=folio).exists():
                    self.folio = folio
                    break
        self.area = (self.area or "").strip().upper()
        self.puesto = (self.puesto or "").strip().upper()
        self.departamento = (self.departamento or "").strip().upper()
        super().save(*args, **kwargs)

    def __str__(self) -> str:
        return f"{self.folio} · {self.area} · {self.puesto} · {self.get_estado_display()}"


class VacanteMovimiento(models.Model):
    vacante = models.ForeignKey("rrhh.VacanteRRHH", on_delete=models.CASCADE, related_name="movimientos")
    estado_anterior = models.CharField(max_length=24, blank=True, default="")
    estado_nuevo = models.CharField(max_length=24, choices=VacanteRRHH.ESTADO_CHOICES)
    actor = models.ForeignKey(settings.AUTH_USER_MODEL, null=True, blank=True, on_delete=models.SET_NULL)
    comentario = models.TextField(blank=True, default="")
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["creado_en", "id"]
        verbose_name = "Movimiento de vacante"
        verbose_name_plural = "Movimientos de vacante"

    def __str__(self) -> str:
        return f"{self.vacante.folio} · {self.estado_anterior or '-'} -> {self.estado_nuevo}"


class VacanteCobertura(models.Model):
    vacante = models.ForeignKey("rrhh.VacanteRRHH", on_delete=models.CASCADE, related_name="coberturas")
    empleado = models.ForeignKey("rrhh.Empleado", on_delete=models.PROTECT, related_name="vacantes_cobertura")
    fecha_cobertura = models.DateField(default=timezone.localdate)
    nota = models.TextField(blank=True, default="")
    creado_por = models.ForeignKey(settings.AUTH_USER_MODEL, null=True, blank=True, on_delete=models.SET_NULL)
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["fecha_cobertura", "id"]
        unique_together = [("vacante", "empleado")]
        verbose_name = "Cobertura de vacante"
        verbose_name_plural = "Coberturas de vacante"

    def __str__(self) -> str:
        return f"{self.vacante.folio} · {self.empleado.nombre}"


class CandidatoVacante(models.Model):
    FUENTE_REFERENCIA = "referencia"
    FUENTE_BOLSA = "bolsa"
    FUENTE_REDES = "redes"
    FUENTE_OTRO = "otro"
    FUENTE_CHOICES = [
        (FUENTE_REFERENCIA, "Referencia interna"),
        (FUENTE_BOLSA, "Bolsa de trabajo"),
        (FUENTE_REDES, "Redes sociales"),
        (FUENTE_OTRO, "Otro"),
    ]

    ETAPA_ENTREVISTA = "entrevista_pres"
    ETAPA_SELECCIONADO = "seleccionado"
    ETAPA_DOCUMENTOS = "documentos"
    ETAPA_PRUEBA = "prueba"
    ETAPA_CONTRATADO = "contratado"
    ETAPA_DESCARTADO = "descartado"
    ETAPA_CHOICES = [
        (ETAPA_ENTREVISTA, "Entrevista presencial"),
        (ETAPA_SELECCIONADO, "Candidato seleccionado"),
        (ETAPA_DOCUMENTOS, "Solicitud de documentos"),
        (ETAPA_PRUEBA, "Periodo de prueba"),
        (ETAPA_CONTRATADO, "Contratado"),
        (ETAPA_DESCARTADO, "Descartado"),
    ]
    ETAPAS_ACTIVAS = {ETAPA_ENTREVISTA, ETAPA_SELECCIONADO, ETAPA_DOCUMENTOS, ETAPA_PRUEBA}

    vacante = models.ForeignKey("rrhh.VacanteRRHH", on_delete=models.CASCADE, related_name="candidatos")
    nombre = models.CharField(max_length=180)
    telefono = models.CharField(max_length=30, blank=True, default="")
    email = models.EmailField(blank=True, default="")
    fuente = models.CharField(max_length=20, choices=FUENTE_CHOICES, default=FUENTE_REFERENCIA)
    etapa_actual = models.CharField(max_length=20, choices=ETAPA_CHOICES, default=ETAPA_ENTREVISTA)
    empleado = models.ForeignKey(
        Empleado, null=True, blank=True, on_delete=models.SET_NULL, related_name="candidatura"
    )
    notas = models.TextField(blank=True, default="")
    creado_por = models.ForeignKey(settings.AUTH_USER_MODEL, null=True, blank=True, on_delete=models.SET_NULL)
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["etapa_actual", "nombre"]
        verbose_name = "Candidato"
        verbose_name_plural = "Candidatos"

    def __str__(self) -> str:
        return f"{self.nombre} — {self.vacante.folio}"

    @property
    def activo(self) -> bool:
        return self.etapa_actual not in {self.ETAPA_CONTRATADO, self.ETAPA_DESCARTADO}


class AltaPendienteEmpleado(models.Model):
    ESTADO_PENDIENTE = "pendiente"
    ESTADO_CONVERTIDA = "convertida"
    ESTADO_CANCELADA = "cancelada"
    ESTADO_CHOICES = [
        (ESTADO_PENDIENTE, "Pendiente"),
        (ESTADO_CONVERTIDA, "Convertida a empleado"),
        (ESTADO_CANCELADA, "Cancelada"),
    ]

    vacante = models.ForeignKey("rrhh.VacanteRRHH", on_delete=models.PROTECT, related_name="altas_pendientes")
    candidato = models.ForeignKey(
        CandidatoVacante,
        on_delete=models.PROTECT,
        related_name="altas_pendientes",
    )
    empleado = models.ForeignKey(
        Empleado,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="altas_desde_vacante",
    )
    estado = models.CharField(max_length=20, choices=ESTADO_CHOICES, default=ESTADO_PENDIENTE, db_index=True)
    nombre = models.CharField(max_length=180)
    telefono = models.CharField(max_length=30, blank=True, default="")
    email = models.EmailField(blank=True, default="")
    sucursal = models.CharField(max_length=120, blank=True, default="")
    departamento = models.CharField(max_length=40, choices=Empleado.DEP_CHOICES, blank=True, default="")
    area = models.CharField(max_length=120, blank=True, default="")
    puesto = models.CharField(max_length=120, blank=True, default="")
    fecha_ingreso_sugerida = models.DateField(null=True, blank=True)
    nota = models.TextField(blank=True, default="")
    creado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="altas_pendientes_creadas",
    )
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)
    convertida_en = models.DateTimeField(null=True, blank=True)

    class Meta:
        ordering = ["-creado_en", "-id"]
        constraints = [
            models.UniqueConstraint(
                fields=["candidato"],
                condition=Q(estado="pendiente"),
                name="rrhh_alta_pendiente_unica_por_candidato",
            )
        ]
        verbose_name = "Alta pendiente de empleado"
        verbose_name_plural = "Altas pendientes de empleados"

    def __str__(self) -> str:
        return f"{self.nombre} · {self.vacante.folio} · {self.get_estado_display()}"


class VacanteSeguimiento(models.Model):
    # Etapas activas en la UI
    ETAPA_ENTREVISTA_PRES = "entrevista_pres"
    ETAPA_SELECCIONADO = "seleccionado"
    ETAPA_DOCUMENTOS = "documentos"
    ETAPA_PRUEBA = "prueba"
    ETAPA_CONTRATADO = "contratado"
    ETAPA_DESCARTADO = "descartado"
    ETAPA_COMENTARIO = "comentario"
    # Legacy (compatibilidad registros anteriores)
    ETAPA_POSTULANTE = "postulante"
    ETAPA_ENTREVISTA_TEL = "entrevista_tel"
    ETAPA_FILTRO = "filtro"
    ETAPA_BUSQUEDA = "busqueda"
    ETAPA_CONTACTO = "contacto"
    ETAPA_ENTREVISTA = "entrevista"
    ETAPA_OFERTA = "oferta"
    ETAPA_CHOICES = [
        (ETAPA_ENTREVISTA_PRES, "Entrevista presencial"),
        (ETAPA_SELECCIONADO, "Candidato seleccionado"),
        (ETAPA_DOCUMENTOS, "Solicitud de documentos"),
        (ETAPA_PRUEBA, "Periodo de prueba"),
        (ETAPA_CONTRATADO, "Contratado"),
        (ETAPA_DESCARTADO, "Descartado"),
        (ETAPA_COMENTARIO, "Nota"),
        (ETAPA_POSTULANTE, "Candidatos recibidos (legacy)"),
        (ETAPA_ENTREVISTA_TEL, "1ra entrevista tel. (legacy)"),
        (ETAPA_FILTRO, "Filtro preselección (legacy)"),
        (ETAPA_BUSQUEDA, "Búsqueda (legacy)"),
        (ETAPA_CONTACTO, "Contacto (legacy)"),
        (ETAPA_ENTREVISTA, "Entrevista (legacy)"),
        (ETAPA_OFERTA, "Oferta (legacy)"),
    ]

    vacante = models.ForeignKey("rrhh.VacanteRRHH", on_delete=models.CASCADE, related_name="seguimientos")
    candidato_obj = models.ForeignKey(
        CandidatoVacante, null=True, blank=True, on_delete=models.SET_NULL, related_name="seguimientos"
    )
    etapa = models.CharField(max_length=20, choices=ETAPA_CHOICES, default=ETAPA_COMENTARIO)
    candidato = models.CharField(max_length=180, blank=True, default="")
    comentario = models.TextField()
    fecha = models.DateField(default=timezone.localdate)
    creado_por = models.ForeignKey(settings.AUTH_USER_MODEL, null=True, blank=True, on_delete=models.SET_NULL)
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-fecha", "-creado_en", "-id"]
        verbose_name = "Seguimiento de vacante"
        verbose_name_plural = "Seguimientos de vacante"

    def __str__(self) -> str:
        return f"{self.vacante.folio} · {self.get_etapa_display()} · {self.fecha}"


class EmpleadoDocumento(models.Model):
    TIPO_NSS = "nss"
    TIPO_FISCAL = "fiscal"
    TIPO_INE = "ine"
    TIPO_CURP = "curp"
    TIPO_ACTA = "acta"
    TIPO_DOMICILIO = "domicilio"
    TIPO_ESTUDIOS = "estudios"
    TIPO_CARTA_LABORAL = "carta_laboral"
    TIPO_BANCO = "banco"
    TIPO_OTRO = "otro"
    TIPO_CHOICES = [
        (TIPO_NSS, "NSS"),
        (TIPO_FISCAL, "Constancia de situación fiscal"),
        (TIPO_INE, "INE"),
        (TIPO_CURP, "CURP"),
        (TIPO_ACTA, "Acta de nacimiento"),
        (TIPO_DOMICILIO, "Comprobante de domicilio"),
        (TIPO_ESTUDIOS, "Constancia de estudios"),
        (TIPO_CARTA_LABORAL, "Carta laboral"),
        (TIPO_BANCO, "Cuenta bancaria"),
        (TIPO_OTRO, "Otro"),
    ]
    # Tipos que se capturan como texto (sin archivo requerido)
    TIPOS_TEXTO = {TIPO_NSS, TIPO_CURP, TIPO_BANCO}
    # Tipos que sincronizan un campo en Empleado
    CAMPO_EMPLEADO_MAP = {
        TIPO_NSS: "nss",
        TIPO_CURP: "curp",
        TIPO_FISCAL: "rfc",
    }

    empleado = models.ForeignKey(
        Empleado, on_delete=models.CASCADE, related_name="documentos"
    )
    tipo = models.CharField(max_length=20, choices=TIPO_CHOICES, db_index=True)
    archivo = models.FileField(
        upload_to="rrhh/documentos/", blank=True, null=True,
        help_text="PDF o imagen del documento"
    )
    valor_texto = models.CharField(
        max_length=200, blank=True, default="",
        help_text="NSS, CURP, RFC u otro dato de texto"
    )
    notas = models.TextField(blank=True, default="")
    subido_por = models.ForeignKey(
        settings.AUTH_USER_MODEL, null=True, blank=True,
        on_delete=models.SET_NULL, related_name="documentos_subidos"
    )
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["empleado", "tipo", "-creado_en"]
        verbose_name = "Documento de empleado"
        verbose_name_plural = "Documentos de empleados"

    def __str__(self) -> str:
        return f"{self.empleado} · {self.get_tipo_display()}"

    def save(self, *args, **kwargs):
        super().save(*args, **kwargs)
        # Sincronizar campos del empleado si aplica
        campo = self.CAMPO_EMPLEADO_MAP.get(self.tipo)
        if campo and self.valor_texto:
            Empleado.objects.filter(pk=self.empleado_id).update(**{campo: self.valor_texto.strip().upper()})
        # Banco: sincronizar los tres subcampos si vienen en notas estructuradas
        # (la view los guarda directamente en Empleado; aquí solo es fallback)


class Turno(models.Model):
    nombre = models.CharField(max_length=60)
    hora_entrada = models.TimeField()
    hora_salida = models.TimeField()
    tolerancia_minutos = models.PositiveSmallIntegerField(default=10)
    activo = models.BooleanField(default=True)
    deteccion_por_checada = models.BooleanField(
        default=True,
        help_text="Permite inferir este turno por la hora de entrada cuando no hay horario asignado al empleado.",
    )

    class Meta:
        verbose_name = "Turno"
        verbose_name_plural = "Turnos"

    def __str__(self) -> str:
        return f"{self.nombre} ({self.hora_entrada}-{self.hora_salida})"


class AsignacionTurnoEmpleado(models.Model):
    """Horario confirmado de una persona, con vigencia independiente de sus checadas."""

    empleado = models.ForeignKey("rrhh.Empleado", on_delete=models.CASCADE, related_name="turnos_asignados")
    turno = models.ForeignKey(Turno, on_delete=models.PROTECT, related_name="asignaciones_empleado")
    fecha_inicio = models.DateField()
    fecha_fin = models.DateField(null=True, blank=True)
    motivo = models.CharField(max_length=200, blank=True, default="")
    proteger_reingesta_historica = models.BooleanField(default=False)
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["empleado__nombre", "-fecha_inicio"]
        constraints = [
            models.UniqueConstraint(fields=["empleado", "fecha_inicio"], name="rrhh_turno_empleado_inicio_unico"),
            models.CheckConstraint(
                check=Q(fecha_fin__isnull=True) | Q(fecha_fin__gte=models.F("fecha_inicio")),
                name="rrhh_turno_empleado_rango_valido",
            ),
        ]

    def clean(self):
        super().clean()
        if not self.empleado_id or not self.fecha_inicio:
            return
        solapadas = type(self).objects.filter(empleado_id=self.empleado_id).exclude(pk=self.pk)
        solapadas = solapadas.filter(Q(fecha_fin__isnull=True) | Q(fecha_fin__gte=self.fecha_inicio))
        if self.fecha_fin:
            solapadas = solapadas.filter(fecha_inicio__lte=self.fecha_fin)
        if solapadas.exists():
            raise ValidationError("Ya existe un turno asignado a esta persona dentro de la vigencia.")

    def __str__(self) -> str:
        return f"{self.empleado} · {self.turno} desde {self.fecha_inicio}"


class JornadaSemanal(models.Model):
    nombre = models.CharField(max_length=100, unique=True)
    descripcion = models.CharField(max_length=240, blank=True, default="")
    activo = models.BooleanField(default=True, db_index=True)
    vigencia_desde = models.DateField(null=True, blank=True)
    vigencia_hasta = models.DateField(null=True, blank=True)
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [
            models.CheckConstraint(
                check=(
                    Q(vigencia_hasta__isnull=True)
                    | Q(vigencia_desde__isnull=True)
                    | Q(vigencia_hasta__gte=models.F("vigencia_desde"))
                ),
                name="rrhh_jornada_semanal_rango_valido",
            ),
        ]

    def __str__(self) -> str:
        return self.nombre


class JornadaSemanalDia(models.Model):
    jornada = models.ForeignKey(JornadaSemanal, on_delete=models.CASCADE, related_name="dias")
    dia_semana = models.PositiveSmallIntegerField()
    turno = models.ForeignKey(
        Turno, on_delete=models.PROTECT, null=True, blank=True, related_name="jornadas_dia"
    )

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["jornada", "dia_semana"], name="rrhh_jornada_dia_unico"
            ),
            models.CheckConstraint(
                check=Q(dia_semana__gte=0) & Q(dia_semana__lte=6),
                name="rrhh_jornada_dia_valido",
            ),
        ]


class AsignacionJornadaEmpleado(models.Model):
    empleado = models.ForeignKey(
        "rrhh.Empleado", on_delete=models.CASCADE, related_name="jornadas_asignadas"
    )
    jornada = models.ForeignKey(
        JornadaSemanal, on_delete=models.PROTECT, related_name="asignaciones"
    )
    fecha_inicio = models.DateField()
    fecha_fin = models.DateField(null=True, blank=True)
    motivo = models.CharField(max_length=200)
    creado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL, on_delete=models.SET_NULL, null=True, blank=True,
        related_name="jornadas_empleado_creadas",
    )
    proteger_reingesta_historica = models.BooleanField(default=False)
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-fecha_inicio", "-pk"]
        constraints = [
            models.UniqueConstraint(
                fields=["empleado", "fecha_inicio"],
                name="rrhh_jornada_empleado_inicio_unico",
            ),
            models.CheckConstraint(
                check=Q(fecha_fin__isnull=True) | Q(fecha_fin__gte=models.F("fecha_inicio")),
                name="rrhh_jornada_empleado_rango_valido",
            ),
        ]

    def clean(self):
        super().clean()
        if not self.empleado_id or not self.fecha_inicio:
            return
        solapadas = type(self).objects.filter(empleado_id=self.empleado_id).exclude(pk=self.pk)
        solapadas = solapadas.filter(
            Q(fecha_fin__isnull=True) | Q(fecha_fin__gte=self.fecha_inicio)
        )
        if self.fecha_fin:
            solapadas = solapadas.filter(fecha_inicio__lte=self.fecha_fin)
        if solapadas.exists():
            raise ValidationError("Ya existe una jornada asignada a esta persona dentro de la vigencia.")


class AvisoCumpleanos(models.Model):
    """Bitácora persistente; aceptar un correo no prueba su entrega al buzón."""

    TIPO_CHOICES = [("hoy", "Hoy"), ("anticipado", "Tres días antes"), ("semanal", "Resumen semanal")]
    ESTADO_CHOICES = [
        ("pendiente", "Pendiente"), ("en_proceso", "En proceso"),
        ("enviado", "Aceptado por correo"), ("fallido", "Falló"),
        ("incierto", "Resultado incierto"), ("sin_contacto", "Sin correo de trabajo"),
        ("omitido", "Omitido"),
    ]
    usuario = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.CASCADE)
    tipo = models.CharField(max_length=12, choices=TIPO_CHOICES)
    fecha_referencia = models.DateField()
    notificacion = models.ForeignKey("core.Notificacion", null=True, blank=True, on_delete=models.SET_NULL)
    estado_correo = models.CharField(max_length=12, choices=ESTADO_CHOICES, default="pendiente")
    correo_destino = models.EmailField(blank=True, default="")
    error_correo = models.CharField(max_length=400, blank=True, default="")
    referencia_correo = models.CharField(max_length=200, blank=True, default="")
    # Impide dos reservas simultáneas de un mensaje idéntico para cuentas que
    # comparten buzón. NULL permite pendientes sin un destino verificable.
    clave_correo = models.CharField(max_length=64, unique=True, null=True, blank=True)
    intentos = models.PositiveSmallIntegerField(default=0)
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-creado_en", "-id"]
        constraints = [models.UniqueConstraint(
            fields=["usuario", "tipo", "fecha_referencia"], name="rrhh_cumple_aviso_unico",
        )]


class AsistenciaEmpleado(models.Model):
    FUENTE_HIKCONNECT_API = "hikconnect_api"
    FUENTE_HIKCONNECT_EXCEL = "hikconnect_excel"
    FUENTE_POINT = "point"
    FUENTE_MANUAL = "manual"
    FUENTE_CHOICES = [
        (FUENTE_HIKCONNECT_API, "Hik-Connect API"),
        (FUENTE_HIKCONNECT_EXCEL, "Hik-Connect Excel"),
        (FUENTE_POINT, "PointMeUp"),
        (FUENTE_MANUAL, "Manual"),
    ]

    empleado = models.ForeignKey("rrhh.Empleado", on_delete=models.CASCADE, related_name="asistencias")
    sucursal = models.ForeignKey("core.Sucursal", on_delete=models.SET_NULL, null=True, blank=True)
    fecha = models.DateField()
    entrada = models.DateTimeField(null=True, blank=True)
    salida_comida = models.DateTimeField(null=True, blank=True)
    regreso_comida = models.DateTimeField(null=True, blank=True)
    salida = models.DateTimeField(null=True, blank=True)
    minutos_comida = models.PositiveIntegerField(default=0)
    minutos_trabajados = models.PositiveIntegerField(default=0)
    turno = models.ForeignKey(Turno, null=True, blank=True, on_delete=models.SET_NULL)
    fuente = models.CharField(max_length=20, choices=FUENTE_CHOICES, default=FUENTE_MANUAL)
    observacion = models.TextField(blank=True)
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        unique_together = [("empleado", "fecha")]
        ordering = ["-fecha"]
        verbose_name = "Asistencia"
        verbose_name_plural = "Asistencias"

    def __str__(self) -> str:
        return f"{self.empleado} · {self.fecha}"


class HoraExtra(models.Model):
    ESTADO_PENDIENTE = "pendiente"
    ESTADO_AUTORIZADO = "autorizado"
    ESTADO_RECHAZADO = "rechazado"
    ESTADO_PAGADO = "pagado"
    ESTADO_CANCELADO = "cancelado"
    ESTADO_CHOICES = [
        (ESTADO_PENDIENTE, "Pendiente autorización"),
        (ESTADO_AUTORIZADO, "Autorizado"),
        (ESTADO_RECHAZADO, "Rechazado"),
        (ESTADO_PAGADO, "Pagado en nómina"),
        (ESTADO_CANCELADO, "Cancelado"),
    ]

    empleado = models.ForeignKey("rrhh.Empleado", on_delete=models.CASCADE, related_name="horas_extra")
    asistencia = models.OneToOneField(
        AsistenciaEmpleado,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="hora_extra",
    )
    fecha = models.DateField()
    horas = models.DecimalField(max_digits=4, decimal_places=2)
    tasa_extra = models.DecimalField(
        max_digits=5,
        decimal_places=2,
        default=Decimal("2.00"),
        help_text="Multiplicador sobre salario/hora",
    )
    monto_calculado = models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    estado = models.CharField(max_length=12, choices=ESTADO_CHOICES, default=ESTADO_PENDIENTE)
    jefe_directo = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="horas_extra_por_autorizar",
        verbose_name="Jefe directo / autorizador",
    )
    autorizado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="horas_extra_autorizadas",
    )
    fecha_autorizacion_jefe = models.DateTimeField(null=True, blank=True)
    requiere_aplicacion_prenomina = models.BooleanField(
        default=True,
        db_index=True,
        help_text="Incluye esta solicitud en el control de cortes de prenómina.",
    )
    notas = models.TextField(blank=True)
    # Evidencia de una decisión humana sobre una propuesta originada en asistencia.
    # El saldo y la huella impiden reutilizarla tras modificar la jornada.
    ajuste_autorizacion = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-fecha"]
        verbose_name = "Hora extra"
        verbose_name_plural = "Horas extra"

    def __str__(self) -> str:
        return f"{self.empleado} · {self.fecha} · {self.horas}h"

    def save(self, force_insert=False, force_update=False, using=None, update_fields=None):
        # Mantiene pre_save, SQL y conciliación dentro del mismo advisory xact lock,
        # incluso en ORM directo/autocommit. Sin savepoint: un error SQL debe
        # invalidar la autorización exterior aunque un llamador capture el error.
        using = using or router.db_for_write(type(self), instance=self)
        with transaction.atomic(using=using, savepoint=False):
            return super().save(force_insert=force_insert, force_update=force_update,
                using=using, update_fields=update_fields)


class PermisoSalida(models.Model):
    TIPO_PERMISO_HORA = "permiso_hora"
    TIPO_PERMISO_DIA = "permiso_dia"
    TIPO_SALIDA_PERSONAL = "salida_personal"
    TIPO_CITA_MEDICA = "cita_medica"
    TIPO_OTRO = "otro"
    TIPO_CHOICES = [
        (TIPO_PERMISO_HORA, "Permiso por horas"),
        (TIPO_PERMISO_DIA, "Permiso día completo"),
        (TIPO_SALIDA_PERSONAL, "Salida personal"),
        (TIPO_CITA_MEDICA, "Cita médica"),
        (TIPO_OTRO, "Otro"),
    ]
    ESTADO_SOLICITADO = "solicitado"
    ESTADO_APROBADO = "aprobado"
    ESTADO_RECHAZADO = "rechazado"
    ESTADO_CANCELADO = "cancelado"
    ESTADO_CHOICES = [
        (ESTADO_SOLICITADO, "Solicitado"),
        (ESTADO_APROBADO, "Aprobado"),
        (ESTADO_RECHAZADO, "Rechazado"),
        (ESTADO_CANCELADO, "Cancelado"),
    ]
    ESTADO_JEFE_PENDIENTE = "pendiente"
    ESTADO_JEFE_PREAUTORIZADO = "preautorizado"
    ESTADO_JEFE_RECHAZADO = "rechazado"
    ESTADO_JEFE_CHOICES = [
        (ESTADO_JEFE_PENDIENTE, "Pendiente de jefe"),
        (ESTADO_JEFE_PREAUTORIZADO, "Preautorizado por jefe"),
        (ESTADO_JEFE_RECHAZADO, "Rechazado por jefe"),
    ]
    ESTADO_DIRECCION_NO_REQUIERE = "no_requiere"
    ESTADO_DIRECCION_PENDIENTE = "pendiente"
    ESTADO_DIRECCION_AUTORIZADO = "autorizado"
    ESTADO_DIRECCION_RECHAZADO = "rechazado"
    ESTADO_DIRECCION_CHOICES = [
        (ESTADO_DIRECCION_NO_REQUIERE, "No requiere Dirección"),
        (ESTADO_DIRECCION_PENDIENTE, "Pendiente Dirección"),
        (ESTADO_DIRECCION_AUTORIZADO, "Autorizado por Dirección"),
        (ESTADO_DIRECCION_RECHAZADO, "Rechazado por Dirección"),
    ]
    ORIGEN_RRHH = "rrhh"
    ORIGEN_BONOS_VENTAS = "bonos_ventas"
    ORIGEN_BONOS_PRODUCCION = "bonos_produccion"
    ORIGEN_CHOICES = [
        (ORIGEN_RRHH, "Capital Humano"),
        (ORIGEN_BONOS_VENTAS, "Bonos ventas"),
        (ORIGEN_BONOS_PRODUCCION, "Bonos producción"),
    ]

    empleado = models.ForeignKey("rrhh.Empleado", on_delete=models.CASCADE, related_name="permisos")
    creado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="permisos_capturados",
    )
    tipo = models.CharField(max_length=20, choices=TIPO_CHOICES)
    fecha_inicio = models.DateTimeField()
    fecha_fin = models.DateTimeField(null=True, blank=True)
    fechas_laborables = models.JSONField(default=list, blank=True, editable=False)
    motivo = models.TextField()
    estado = models.CharField(max_length=12, choices=ESTADO_CHOICES, default=ESTADO_SOLICITADO)
    estado_jefe = models.CharField(max_length=16, choices=ESTADO_JEFE_CHOICES, default=ESTADO_JEFE_PENDIENTE)
    requiere_direccion = models.BooleanField(default=False, db_index=True)
    estado_direccion = models.CharField(
        max_length=16,
        choices=ESTADO_DIRECCION_CHOICES,
        default=ESTADO_DIRECCION_NO_REQUIERE,
    )
    goce_sueldo = models.BooleanField(
        default=True,
        verbose_name="Con goce de sueldo",
        help_text="Desmarca si el permiso es sin goce de sueldo",
    )
    autorizado_jefe_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="permisos_preautorizados_jefe",
    )
    fecha_autorizacion_jefe = models.DateTimeField(null=True, blank=True)
    autorizado_direccion_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="permisos_autorizados_direccion",
    )
    fecha_autorizacion_direccion = models.DateTimeField(null=True, blank=True)
    origen_solicitud = models.CharField(max_length=24, choices=ORIGEN_CHOICES, default=ORIGEN_RRHH)
    autorizado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="permisos_autorizados",
    )
    foto_evidencia = models.ImageField(upload_to="permisos/", null=True, blank=True)
    folio = models.CharField(max_length=20, unique=True, editable=False)
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-creado_en"]
        verbose_name = "Permiso / Salida"
        verbose_name_plural = "Permisos y Salidas"

    def __str__(self) -> str:
        return f"{self.folio} · {self.empleado}"

    def save(self, *args, **kwargs):
        if not self.pk and self.empleado_id:
            from .services_permisos import permiso_requiere_autorizacion_direccion

            self.requiere_direccion = permiso_requiere_autorizacion_direccion(self.empleado)
            self.estado_direccion = (
                self.ESTADO_DIRECCION_PENDIENTE
                if self.requiere_direccion
                else self.ESTADO_DIRECCION_NO_REQUIERE
            )
        if not self.folio:
            import random
            import string
            from datetime import date

            while True:
                sufijo = "".join(random.choices(string.ascii_uppercase + string.digits, k=4))
                folio = f"PS-{date.today().strftime('%y%m')}-{sufijo}"
                if not PermisoSalida.objects.filter(folio=folio).exists():
                    self.folio = folio
                    break
        super().save(*args, **kwargs)


class PermisoSalidaCambio(models.Model):
    ACCION_EDITAR = "editar"
    ACCION_ELIMINAR = "eliminar"
    ACCION_CHOICES = [
        (ACCION_EDITAR, "Correccion"),
        (ACCION_ELIMINAR, "Eliminacion"),
    ]

    permiso = models.ForeignKey(
        PermisoSalida,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="cambios",
    )
    folio = models.CharField(max_length=20, db_index=True)
    empleado_nombre = models.CharField(max_length=180, blank=True, default="")
    accion = models.CharField(max_length=12, choices=ACCION_CHOICES)
    motivo = models.TextField()
    cambios = models.JSONField(default=dict, blank=True)
    realizado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="permisos_salida_cambios",
    )
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-creado_en"]
        verbose_name = "Cambio de permiso"
        verbose_name_plural = "Cambios de permisos"

    def __str__(self) -> str:
        return f"{self.folio} · {self.get_accion_display()}"


class SuspensionEmpleado(models.Model):
    ESTADO_ACTIVA = "activa"
    ESTADO_CANCELADA = "cancelada"
    ESTADO_CHOICES = [
        (ESTADO_ACTIVA, "Activa"),
        (ESTADO_CANCELADA, "Cancelada"),
    ]

    empleado = models.ForeignKey("rrhh.Empleado", on_delete=models.CASCADE, related_name="suspensiones")
    fecha_inicio = models.DateField()
    fecha_fin = models.DateField()
    motivo = models.TextField()
    con_goce = models.BooleanField(default=False)
    estado = models.CharField(max_length=12, choices=ESTADO_CHOICES, default=ESTADO_ACTIVA)
    aplicada_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        on_delete=models.SET_NULL,
        related_name="suspensiones_aplicadas",
    )
    comentario_cancelacion = models.TextField(blank=True, default="")
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha_inicio"]
        verbose_name = "Suspensión"
        verbose_name_plural = "Suspensiones"

    @property
    def dias_naturales(self) -> int:
        return (self.fecha_fin - self.fecha_inicio).days + 1

    def clean(self):
        if self.fecha_inicio and self.fecha_fin and self.fecha_fin < self.fecha_inicio:
            raise ValidationError({"fecha_fin": "La fecha final no puede ser anterior a la fecha inicial."})

    def __str__(self) -> str:
        return f"{self.empleado} · {self.fecha_inicio} a {self.fecha_fin}"


class IncapacidadEmpleado(models.Model):
    TIPO_ENFERMEDAD_GENERAL = "enfermedad_general"
    TIPO_RIESGO_TRABAJO = "riesgo_trabajo"
    TIPO_MATERNIDAD = "maternidad"
    TIPO_OTRO = "otro"
    TIPO_CHOICES = [
        (TIPO_ENFERMEDAD_GENERAL, "Enfermedad general"),
        (TIPO_RIESGO_TRABAJO, "Riesgo de trabajo"),
        (TIPO_MATERNIDAD, "Maternidad"),
        (TIPO_OTRO, "Otro"),
    ]
    ESTADO_ACTIVA = "activa"
    ESTADO_CERRADA = "cerrada"
    ESTADO_CANCELADA = "cancelada"
    ESTADO_CHOICES = [
        (ESTADO_ACTIVA, "Activa"),
        (ESTADO_CERRADA, "Cerrada"),
        (ESTADO_CANCELADA, "Cancelada"),
    ]

    # El IMSS tope a 78 semanas (546 días); 730 deja holgura y atrapa los errores
    # de tecleo en el año, que generan rangos de cientos de miles de días.
    MAX_DIAS = 730

    empleado = models.ForeignKey("rrhh.Empleado", on_delete=models.CASCADE, related_name="incapacidades")
    fecha_inicio = models.DateField()
    fecha_fin = models.DateField()
    tipo = models.CharField(max_length=24, choices=TIPO_CHOICES, default=TIPO_ENFERMEDAD_GENERAL, db_index=True)
    folio = models.CharField(max_length=80, blank=True, default="")
    estado = models.CharField(max_length=12, choices=ESTADO_CHOICES, default=ESTADO_ACTIVA, db_index=True)
    notas = models.TextField(blank=True, default="")
    registrada_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="incapacidades_registradas",
    )
    comentario_cancelacion = models.TextField(blank=True, default="")
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha_inicio", "-id"]
        constraints = [
            models.CheckConstraint(
                check=Q(fecha_fin__gte=models.F("fecha_inicio")),
                name="rrhh_incapacidad_fecha_fin_gte_inicio",
            ),
            models.UniqueConstraint(
                fields=["empleado", "folio"],
                condition=~Q(folio=""),
                name="rrhh_incapacidad_folio_unico_empleado",
            )
        ]
        verbose_name = "Incapacidad"
        verbose_name_plural = "Incapacidades"

    @property
    def dias_naturales(self) -> int:
        return (self.fecha_fin - self.fecha_inicio).days + 1

    def clean(self):
        # Se juntan todos los errores: si clean() cortara en el primero, full_clean
        # seguiría con validate_constraints y dejaría escapar el nombre interno de la
        # restricción del folio junto al mensaje bueno.
        errores: dict[str, list[str]] = {}

        def agregar(campo: str, mensaje: str) -> None:
            errores.setdefault(campo, []).append(mensaje)

        fechas_ok = bool(self.fecha_inicio and self.fecha_fin)
        if fechas_ok and self.fecha_fin < self.fecha_inicio:
            agregar("fecha_fin", "La fecha final no puede ser anterior a la fecha inicial.")
            fechas_ok = False
        elif fechas_ok and self.dias_naturales > self.MAX_DIAS:
            agregar(
                "fecha_inicio",
                f"La incapacidad abarca {self.dias_naturales} días naturales; "
                f"el máximo son {self.MAX_DIAS}. Revisa el año de las fechas.",
            )

        if fechas_ok and self.empleado_id and self.estado != self.ESTADO_CANCELADA:
            traslape = (
                IncapacidadEmpleado.objects.filter(
                    empleado_id=self.empleado_id,
                    estado__in=[self.ESTADO_ACTIVA, self.ESTADO_CERRADA],
                    fecha_inicio__lte=self.fecha_fin,
                    fecha_fin__gte=self.fecha_inicio,
                )
                .exclude(pk=self.pk)
                .first()
            )
            if traslape is not None:
                agregar(
                    NON_FIELD_ERRORS,
                    f"Esas fechas cruzan con la incapacidad #{traslape.id} de la misma persona "
                    f"({traslape.fecha_inicio} al {traslape.fecha_fin}, "
                    f"{traslape.get_estado_display().lower()}). Corrige esa incapacidad en lugar "
                    f"de capturar otra.",
                )

        folio = (self.folio or "").strip()
        if folio and self.empleado_id:
            repetido = (
                IncapacidadEmpleado.objects.filter(empleado_id=self.empleado_id, folio=folio)
                .exclude(pk=self.pk)
                .first()
            )
            if repetido is not None:
                agregar(
                    "folio",
                    f"El folio {folio} ya está en la incapacidad #{repetido.id} de la misma "
                    f"persona ({repetido.fecha_inicio} al {repetido.fecha_fin}, "
                    f"{repetido.get_estado_display().lower()}). Corrige esa incapacidad en "
                    f"lugar de capturar otra.",
                )

        if errores:
            raise ValidationError(errores)

    def save(self, *args, **kwargs):
        self.folio = (self.folio or "").strip()
        super().save(*args, **kwargs)

    def __str__(self) -> str:
        return f"{self.empleado} · {self.fecha_inicio} a {self.fecha_fin}"


class IncapacidadCambio(models.Model):
    ACCION_EDITAR = "editar"
    ACCION_CANCELAR = "cancelar"
    ACCION_ELIMINAR = "eliminar"
    ACCION_CHOICES = [
        (ACCION_EDITAR, "Corrección"),
        (ACCION_CANCELAR, "Cancelación"),
        (ACCION_ELIMINAR, "Eliminación"),
    ]

    # SET_NULL y los datos copiados: el rastro de una eliminación tiene que
    # sobrevivir al registro eliminado (mismo patrón que PermisoSalidaCambio).
    incapacidad = models.ForeignKey(
        IncapacidadEmpleado,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="cambios",
    )
    empleado_nombre = models.CharField(max_length=180, blank=True, default="")
    resumen = models.CharField(max_length=200, blank=True, default="")
    accion = models.CharField(max_length=12, choices=ACCION_CHOICES, db_index=True)
    motivo = models.TextField()
    cambios = models.JSONField(default=list, blank=True)
    realizado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="incapacidades_cambios",
    )
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-creado_en", "-id"]
        verbose_name = "Cambio de incapacidad"
        verbose_name_plural = "Cambios de incapacidades"

    def __str__(self) -> str:
        return f"{self.empleado_nombre or self.incapacidad_id} · {self.get_accion_display()}"


class ReglamentoLaboral(models.Model):
    ESTADO_BORRADOR = "borrador"
    ESTADO_VIGENTE = "vigente"
    ESTADO_ARCHIVADO = "archivado"
    ESTADO_CHOICES = [
        (ESTADO_BORRADOR, "Borrador"),
        (ESTADO_VIGENTE, "Vigente"),
        (ESTADO_ARCHIVADO, "Archivado"),
    ]

    nombre = models.CharField(max_length=180)
    empresa = models.CharField(max_length=180, default="GRUPO EMPRESARIAL FONSMA S.A. DE C.V.")
    version = models.CharField(max_length=40, default="2026-04-09")
    fecha_documento = models.DateField(null=True, blank=True)
    estado = models.CharField(max_length=16, choices=ESTADO_CHOICES, default=ESTADO_BORRADOR, db_index=True)
    fuente_archivo = models.CharField(max_length=240, blank=True, default="")
    notas = models.TextField(blank=True, default="")
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha_documento", "nombre"]
        verbose_name = "Reglamento laboral"
        verbose_name_plural = "Reglamentos laborales"

    def __str__(self) -> str:
        return f"{self.nombre} · {self.version}"


class ReglaLaboral(models.Model):
    TIPO_VACACIONES = "vacaciones"
    TIPO_DESCANSO = "descanso"
    TIPO_PERMISOS = "permisos"
    TIPO_ASISTENCIA = "asistencia"
    TIPO_DISCIPLINA = "disciplina"
    TIPO_CHOICES = [
        (TIPO_VACACIONES, "Vacaciones"),
        (TIPO_DESCANSO, "Descanso"),
        (TIPO_PERMISOS, "Permisos"),
        (TIPO_ASISTENCIA, "Asistencia"),
        (TIPO_DISCIPLINA, "Disciplina"),
    ]

    reglamento = models.ForeignKey(ReglamentoLaboral, on_delete=models.CASCADE, related_name="reglas")
    clave = models.CharField(max_length=60)
    capitulo = models.CharField(max_length=120, blank=True, default="")
    articulo = models.CharField(max_length=40, blank=True, default="")
    tipo = models.CharField(max_length=20, choices=TIPO_CHOICES, db_index=True)
    titulo = models.CharField(max_length=160)
    texto = models.TextField()
    aplica_en_sistema = models.BooleanField(default=True)
    orden = models.PositiveSmallIntegerField(default=0)
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["orden", "id"]
        unique_together = [("reglamento", "clave")]
        verbose_name = "Regla laboral"
        verbose_name_plural = "Reglas laborales"

    def __str__(self) -> str:
        return f"{self.articulo or self.clave} · {self.titulo}"


class PoliticaVacaciones(models.Model):
    reglamento = models.ForeignKey(
        ReglamentoLaboral,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="politicas_vacaciones",
    )
    nombre = models.CharField(max_length=140, default="Vacaciones LFT vigente")
    antiguedad_desde = models.PositiveSmallIntegerField()
    antiguedad_hasta = models.PositiveSmallIntegerField(null=True, blank=True)
    dias_laborables = models.DecimalField(max_digits=5, decimal_places=2)
    prima_porcentaje = models.DecimalField(max_digits=5, decimal_places=2, default=Decimal("25.00"))
    vigente_desde = models.DateField(default=timezone.localdate)
    vigente_hasta = models.DateField(null=True, blank=True)
    activo = models.BooleanField(default=True, db_index=True)
    notas = models.TextField(blank=True, default="")

    class Meta:
        ordering = ["antiguedad_desde"]
        verbose_name = "Política de vacaciones"
        verbose_name_plural = "Políticas de vacaciones"

    def __str__(self) -> str:
        hasta = self.antiguedad_hasta if self.antiguedad_hasta is not None else "+"
        return f"{self.antiguedad_desde}-{hasta} años · {self.dias_laborables} días"


class SolicitudVacaciones(models.Model):
    ESTADO_SOLICITADA = "solicitada"
    ESTADO_PREAUTORIZADA = "preautorizada"
    ESTADO_APROBADA = "aprobada"
    ESTADO_RECHAZADA = "rechazada"
    ESTADO_CANCELADA = "cancelada"
    ESTADO_CHOICES = [
        (ESTADO_SOLICITADA, "Solicitada"),
        (ESTADO_PREAUTORIZADA, "Preautorizada por jefe"),
        (ESTADO_APROBADA, "Aprobada"),
        (ESTADO_RECHAZADA, "Rechazada"),
        (ESTADO_CANCELADA, "Cancelada"),
    ]

    empleado = models.ForeignKey("rrhh.Empleado", on_delete=models.CASCADE, related_name="solicitudes_vacaciones")
    fecha_inicio = models.DateField()
    fecha_fin = models.DateField()
    dias_laborables = models.DecimalField(max_digits=5, decimal_places=2, default=Decimal("0"))
    motivo = models.TextField(blank=True, default="")
    estado = models.CharField(max_length=20, choices=ESTADO_CHOICES, default=ESTADO_SOLICITADA, db_index=True)
    jefe_directo = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="vacaciones_por_preautorizar",
    )
    preautorizado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="vacaciones_preautorizadas",
    )
    fecha_preautorizacion = models.DateTimeField(null=True, blank=True)
    aprobado_rrhh_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="vacaciones_aprobadas_rrhh",
    )
    fecha_aprobacion_rrhh = models.DateTimeField(null=True, blank=True)
    folio = models.CharField(max_length=20, unique=True, editable=False)
    notas_rrhh = models.TextField(blank=True, default="")
    creado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="vacaciones_solicitadas",
    )
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-creado_en"]
        verbose_name = "Solicitud de vacaciones"
        verbose_name_plural = "Solicitudes de vacaciones"

    def __str__(self) -> str:
        return f"{self.folio} · {self.empleado}"

    def save(self, *args, **kwargs):
        if not self.folio:
            import random
            import string
            from datetime import date

            while True:
                sufijo = "".join(random.choices(string.ascii_uppercase + string.digits, k=4))
                folio = f"VAC-{date.today().strftime('%y%m')}-{sufijo}"
                if not SolicitudVacaciones.objects.filter(folio=folio).exists():
                    self.folio = folio
                    break
        super().save(*args, **kwargs)


class MovimientoVacaciones(models.Model):
    TIPO_GENERADO = "generado"
    TIPO_RESERVADO = "reservado"
    TIPO_CONSUMIDO = "consumido"
    TIPO_LIBERADO = "liberado"
    TIPO_AJUSTE = "ajuste"
    TIPO_CHOICES = [
        (TIPO_GENERADO, "Generado"),
        (TIPO_RESERVADO, "Reservado"),
        (TIPO_CONSUMIDO, "Consumido"),
        (TIPO_LIBERADO, "Liberado"),
        (TIPO_AJUSTE, "Ajuste manual"),
    ]

    empleado = models.ForeignKey("rrhh.Empleado", on_delete=models.CASCADE, related_name="movimientos_vacaciones")
    solicitud = models.ForeignKey(
        SolicitudVacaciones,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="movimientos",
    )
    tipo = models.CharField(max_length=16, choices=TIPO_CHOICES, db_index=True)
    dias = models.DecimalField(max_digits=6, decimal_places=2)
    periodo_anio = models.PositiveSmallIntegerField(db_index=True)
    descripcion = models.CharField(max_length=220, blank=True, default="")
    actor = models.ForeignKey(settings.AUTH_USER_MODEL, null=True, blank=True, on_delete=models.SET_NULL)
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-creado_en", "-id"]
        verbose_name = "Movimiento de vacaciones"
        verbose_name_plural = "Movimientos de vacaciones"

    def __str__(self) -> str:
        return f"{self.empleado} · {self.tipo} · {self.dias}"


class PeriodoVacacional(models.Model):
    """Bolsa de días de goce generada en cada aniversario del empleado."""

    empleado = models.ForeignKey(Empleado, on_delete=models.CASCADE, related_name="periodos_vacacionales")
    aniversario = models.DateField()
    fecha_limite = models.DateField()
    antiguedad_anios = models.PositiveSmallIntegerField()
    dias_generados = models.DecimalField(max_digits=6, decimal_places=2)
    origen = models.CharField(max_length=20, default="calculado")
    notas = models.TextField(blank=True, default="")
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["aniversario", "id"]
        verbose_name = "Periodo vacacional"
        verbose_name_plural = "Periodos vacacionales"
        constraints = [
            models.UniqueConstraint(fields=["empleado", "aniversario"], name="uq_periodo_vac_aniversario"),
            models.CheckConstraint(check=models.Q(dias_generados__gte=0), name="ck_periodo_vac_dias_no_neg"),
        ]

    def __str__(self) -> str:
        return f"{self.empleado} · {self.aniversario} · {self.dias_generados}"


class AplicacionGoceVacaciones(models.Model):
    """Desglose de días de una solicitud aplicados a un periodo vacacional."""

    ESTADO_RESERVADA = "reservada"
    ESTADO_CONSUMIDA = "consumida"
    ESTADO_LIBERADA = "liberada"
    ESTADO_REVERTIDA = "revertida"
    ESTADO_CHOICES = [
        (ESTADO_RESERVADA, "Reservada"),
        (ESTADO_CONSUMIDA, "Consumida"),
        (ESTADO_LIBERADA, "Liberada"),
        (ESTADO_REVERTIDA, "Revertida"),
    ]

    solicitud = models.ForeignKey(
        SolicitudVacaciones, on_delete=models.PROTECT, related_name="aplicaciones_goce"
    )
    periodo = models.ForeignKey(
        PeriodoVacacional, on_delete=models.PROTECT, related_name="aplicaciones_goce"
    )
    dias = models.DecimalField(max_digits=6, decimal_places=2)
    estado = models.CharField(max_length=16, choices=ESTADO_CHOICES, db_index=True)
    excepcion_fifo = models.BooleanField(default=False)
    motivo_excepcion = models.CharField(max_length=220, blank=True, default="")
    actor = models.ForeignKey(settings.AUTH_USER_MODEL, null=True, blank=True, on_delete=models.SET_NULL)
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["periodo__aniversario", "id"]
        verbose_name = "Aplicación de goce vacacional"
        verbose_name_plural = "Aplicaciones de goce vacacional"
        constraints = [
            models.UniqueConstraint(fields=["solicitud", "periodo"], name="uq_aplicacion_goce_periodo"),
            models.CheckConstraint(check=models.Q(dias__gt=0), name="ck_aplicacion_goce_dias_pos"),
        ]

    def clean(self):
        if self.solicitud_id and self.periodo_id:
            if self.solicitud.empleado_id != self.periodo.empleado_id:
                raise ValidationError(
                    "La solicitud y el periodo vacacional deben pertenecer al mismo empleado."
                )

    def save(self, *args, **kwargs):
        self.full_clean()
        super().save(*args, **kwargs)

    def __str__(self) -> str:
        return f"{self.solicitud_id} · {self.periodo_id} · {self.dias} ({self.estado})"


class IncidenciaAsistencia(models.Model):
    TIPO_USO_TOLERANCIA = "uso_tolerancia"
    TIPO_RETARDO = "retardo"
    TIPO_RETARDO_TOLERANCIA = "retardo_tolerancia"
    TIPO_FALTA = "falta"
    TIPO_FALTA_RETARDOS = "falta_retardos"
    TIPO_JORNADA_INCOMPLETA = "jornada_incompleta"
    TIPO_HORA_EXTRA_PENDIENTE = "hora_extra_pendiente"
    TIPO_HORA_EXTRA_NO_CALCULABLE = "extra_no_calculable"
    TIPO_MARCAJE_INCOMPLETO = "marcaje_incompleto"
    TIPO_COMIDA_EXCEDIDA = "comida_excedida"
    TIPO_SUSPENSION = "suspension"
    TIPO_AVISO_BAJA_FALTAS = "aviso_baja_faltas"
    TIPO_BAJA_FALTAS = "baja_faltas"
    TIPO_CHOICES = [
        (TIPO_USO_TOLERANCIA, "Uso de tolerancia"),
        (TIPO_RETARDO, "Retardo"),
        (TIPO_RETARDO_TOLERANCIA, "Retardo por tolerancia recurrente"),
        (TIPO_FALTA, "Falta"),
        (TIPO_FALTA_RETARDOS, "Falta por retardos"),
        (TIPO_JORNADA_INCOMPLETA, "Jornada incompleta"),
        (TIPO_HORA_EXTRA_PENDIENTE, "Hora extra pendiente"),
        (TIPO_HORA_EXTRA_NO_CALCULABLE, "Hora extra no calculable"),
        (TIPO_MARCAJE_INCOMPLETO, "Marcaje incompleto"),
        (TIPO_COMIDA_EXCEDIDA, "Comida excedida"),
        (TIPO_SUSPENSION, "Suspensión"),
        (TIPO_AVISO_BAJA_FALTAS, "Aviso por faltas"),
        (TIPO_BAJA_FALTAS, "Baja por faltas"),
    ]

    ESTADO_PENDIENTE = "pendiente"
    ESTADO_CONCILIADO = "conciliado"
    ESTADO_RESUELTO = "resuelto"
    ESTADO_CHOICES = [
        (ESTADO_PENDIENTE, "Pendiente"),
        (ESTADO_CONCILIADO, "Conciliado"),
        (ESTADO_RESUELTO, "Resuelto"),
    ]

    SEVERIDAD_INFO = "info"
    SEVERIDAD_MEDIA = "media"
    SEVERIDAD_ALTA = "alta"
    SEVERIDAD_CRITICA = "critica"
    SEVERIDAD_CHOICES = [
        (SEVERIDAD_INFO, "Informativa"),
        (SEVERIDAD_MEDIA, "Media"),
        (SEVERIDAD_ALTA, "Alta"),
        (SEVERIDAD_CRITICA, "Critica"),
    ]

    empleado = models.ForeignKey("rrhh.Empleado", on_delete=models.CASCADE, related_name="incidencias_asistencia")
    fecha = models.DateField(db_index=True)
    tipo = models.CharField(max_length=32, choices=TIPO_CHOICES, db_index=True)
    estado = models.CharField(max_length=16, choices=ESTADO_CHOICES, default=ESTADO_PENDIENTE, db_index=True)
    severidad = models.CharField(max_length=12, choices=SEVERIDAD_CHOICES, default=SEVERIDAD_MEDIA)
    asistencia = models.ForeignKey(
        AsistenciaEmpleado,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="incidencias",
    )
    permiso = models.ForeignKey(
        PermisoSalida,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="incidencias_asistencia",
    )
    solicitud_vacaciones = models.ForeignKey(
        SolicitudVacaciones,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="incidencias_asistencia",
    )
    hora_extra = models.ForeignKey(
        HoraExtra,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="incidencias_asistencia",
    )
    minutos = models.IntegerField(default=0)
    goce_sueldo = models.BooleanField(null=True, blank=True)
    ventana_inicio = models.DateField(null=True, blank=True)
    ventana_fin = models.DateField(null=True, blank=True)
    conteo_retardos_15d = models.PositiveSmallIntegerField(default=0)
    conteo_faltas_30d = models.PositiveSmallIntegerField(default=0)
    detalle = models.TextField(blank=True, default="")
    metadata = models.JSONField(default=dict, blank=True)
    editado_manual = models.BooleanField(default=False)
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        unique_together = [("empleado", "fecha", "tipo")]
        ordering = ["-fecha", "empleado__nombre", "tipo"]
        verbose_name = "Incidencia de asistencia"
        verbose_name_plural = "Incidencias de asistencia"

    def __str__(self) -> str:
        return f"{self.empleado} · {self.fecha} · {self.get_tipo_display()}"


class IncidenciaAsistenciaBitacora(models.Model):
    incidencia = models.ForeignKey(IncidenciaAsistencia, on_delete=models.CASCADE, related_name="bitacora")
    usuario = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.SET_NULL, null=True)
    campo = models.CharField(max_length=80)
    valor_anterior = models.TextField(blank=True)
    valor_nuevo = models.TextField(blank=True)
    comentario = models.TextField()
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-creado_en"]
        verbose_name = "Bitácora de incidencia de asistencia"
        verbose_name_plural = "Bitácora de incidencias de asistencia"

    def __str__(self) -> str:
        return f"{self.incidencia} · {self.campo}"


class ImportacionChecador(models.Model):
    METODO_API = "api"
    METODO_EXCEL = "excel"
    METODO_CHOICES = [
        (METODO_API, "API directa"),
        (METODO_EXCEL, "Carga Excel"),
    ]

    metodo = models.CharField(max_length=6, choices=METODO_CHOICES)
    archivo = models.FileField(upload_to="checador_imports/", null=True, blank=True)
    fecha_inicio = models.DateField()
    fecha_fin = models.DateField()
    registros_procesados = models.PositiveIntegerField(default=0)
    errores = models.PositiveIntegerField(default=0)
    log = models.TextField(blank=True)
    creado_por = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.SET_NULL, null=True)
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-creado_en"]
        verbose_name = "Importación checador"
        verbose_name_plural = "Importaciones checador"

    def __str__(self) -> str:
        return f"{self.get_metodo_display()} · {self.fecha_inicio} a {self.fecha_fin}"


class PrenominaCorte(models.Model):
    TIPO_SEMANAL = "SEMANAL"
    TIPO_QUINCENAL = "QUINCENAL"
    TIPO_MENSUAL = "MENSUAL"
    TIPO_RANGO = "RANGO"
    TIPO_CHOICES = [
        (TIPO_SEMANAL, "Semanal"),
        (TIPO_QUINCENAL, "Quincenal"),
        (TIPO_MENSUAL, "Mensual"),
        (TIPO_RANGO, "Rango manual"),
    ]

    ESTADO_BORRADOR = "BORRADOR"
    ESTADO_EN_REVISION = "EN_REVISION"
    ESTADO_LISTO = "LISTO"
    ESTADO_EXPORTADO = "EXPORTADO"
    ESTADO_CERRADO = "CERRADO"
    ESTADO_CHOICES = [
        (ESTADO_BORRADOR, "Borrador"),
        (ESTADO_EN_REVISION, "En revision"),
        (ESTADO_LISTO, "Listo"),
        (ESTADO_EXPORTADO, "Exportado"),
        (ESTADO_CERRADO, "Cerrado"),
    ]

    folio = models.CharField(max_length=40, unique=True, blank=True)
    fecha_inicio = models.DateField(db_index=True)
    fecha_fin = models.DateField(db_index=True)
    fecha_corte = models.DateField(db_index=True)
    tipo_periodo = models.CharField(max_length=20, choices=TIPO_CHOICES, default=TIPO_QUINCENAL)
    sucursal = models.CharField(max_length=120, blank=True, default="")
    area = models.CharField(max_length=120, blank=True, default="")
    estado = models.CharField(max_length=20, choices=ESTADO_CHOICES, default=ESTADO_BORRADOR, db_index=True)
    resumen = models.JSONField(default=dict, blank=True)
    notas = models.TextField(blank=True, default="")
    creado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="prenomina_cortes_creados",
    )
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha_fin", "-id"]
        verbose_name = "Corte de prenomina"
        verbose_name_plural = "Cortes de prenomina"

    def _generate_folio(self) -> str:
        period = self.fecha_inicio.strftime("%Y%m")
        prefix = f"PRE-{period}-"
        max_seq = 0
        for folio in PrenominaCorte.objects.filter(folio__startswith=prefix).values_list("folio", flat=True):
            try:
                max_seq = max(max_seq, int(folio.removeprefix(prefix)))
            except ValueError:
                continue
        return f"{prefix}{max_seq + 1:03d}"

    def save(self, *args, **kwargs):
        if self.folio:
            super().save(*args, **kwargs)
            return
        for attempt in range(5):
            self.folio = self._generate_folio()
            try:
                with transaction.atomic():
                    super().save(*args, **kwargs)
                return
            except IntegrityError:
                self.folio = ""
                if attempt == 4:
                    raise

    def __str__(self) -> str:
        return self.folio


class PrenominaEmpleadoResumen(models.Model):
    ESTADO_LISTO = "LISTO"
    ESTADO_REVISAR = "REVISAR"
    ESTADO_BLOQUEADO = "BLOQUEADO"
    ESTADO_CHOICES = [
        (ESTADO_LISTO, "Listo"),
        (ESTADO_REVISAR, "Revisar"),
        (ESTADO_BLOQUEADO, "Bloqueado"),
    ]

    corte = models.ForeignKey(PrenominaCorte, on_delete=models.CASCADE, related_name="resumenes")
    empleado = models.ForeignKey("rrhh.Empleado", on_delete=models.PROTECT, related_name="resumenes_prenomina")
    dias_periodo = models.PositiveSmallIntegerField(default=0)
    dias_laborables = models.PositiveSmallIntegerField(default=0)
    dias_no_laborados_pre_ingreso = models.PositiveSmallIntegerField(default=0)
    dias_asistencia = models.PositiveSmallIntegerField(default=0)
    faltas = models.PositiveSmallIntegerField(default=0)
    retardos = models.PositiveSmallIntegerField(default=0)
    suspensiones = models.PositiveSmallIntegerField(default=0)
    incapacidades = models.PositiveSmallIntegerField(default=0)
    permisos = models.PositiveSmallIntegerField(default=0)
    vacaciones = models.PositiveSmallIntegerField(default=0)
    horas_extra_autorizadas = models.DecimalField(max_digits=8, decimal_places=2, default=Decimal("0"))
    ajustes_pendientes = models.PositiveSmallIntegerField(default=0)
    alertas_bloqueantes = models.PositiveSmallIntegerField(default=0)
    estado = models.CharField(max_length=20, choices=ESTADO_CHOICES, default=ESTADO_LISTO, db_index=True)
    observaciones = models.TextField(blank=True, default="")
    snapshot = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        unique_together = [("corte", "empleado")]
        ordering = ["empleado__nombre", "id"]
        verbose_name = "Resumen de empleado en prenomina"
        verbose_name_plural = "Resumenes de empleados en prenomina"

    def __str__(self) -> str:
        return f"{self.corte.folio} · {self.empleado.nombre}"


class PrenominaEquivalenciaCONTPAQi(models.Model):
    tipo_movimiento_erp = models.CharField(max_length=32, unique=True, db_index=True)
    clave_contpaqi = models.CharField(max_length=20)
    descripcion = models.CharField(max_length=180)
    aplica_valor = models.BooleanField(default=False)
    aplica_horas = models.BooleanField(default=False)
    aplica_importe = models.BooleanField(default=False)
    activo = models.BooleanField(default=True, db_index=True)
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["tipo_movimiento_erp"]
        verbose_name = "Equivalencia CONTPAQi prenomina"
        verbose_name_plural = "Equivalencias CONTPAQi prenomina"

    def __str__(self) -> str:
        return f"{self.tipo_movimiento_erp} -> {self.clave_contpaqi}"


class PrenominaMovimiento(models.Model):
    TIPO_FALTA = "FALTA"
    TIPO_SUSPENSION = "SUSPENSION"
    TIPO_HORA_EXTRA = "HORA_EXTRA"
    TIPO_INCAPACIDAD = "INCAPACIDAD"
    TIPO_CHOICES = [
        (TIPO_FALTA, "Falta"),
        (TIPO_SUSPENSION, "Suspension"),
        (TIPO_HORA_EXTRA, "Hora extra"),
        (TIPO_INCAPACIDAD, "Incapacidad"),
    ]

    ESTADO_PENDIENTE_CONFIGURACION = "PENDIENTE_CONFIGURACION"
    ESTADO_LISTO = "LISTO"
    ESTADO_BLOQUEADO = "BLOQUEADO"
    ESTADO_EXPORTADO = "EXPORTADO"
    ESTADO_CHOICES = [
        (ESTADO_PENDIENTE_CONFIGURACION, "Pendiente configuracion"),
        (ESTADO_LISTO, "Listo"),
        (ESTADO_BLOQUEADO, "Bloqueado"),
        (ESTADO_EXPORTADO, "Exportado"),
    ]

    corte = models.ForeignKey(PrenominaCorte, on_delete=models.CASCADE, related_name="movimientos")
    empleado = models.ForeignKey("rrhh.Empleado", on_delete=models.PROTECT, related_name="movimientos_prenomina")
    fecha = models.DateField(db_index=True)
    tipo_movimiento_erp = models.CharField(max_length=32, choices=TIPO_CHOICES, db_index=True)
    clave_contpaqi = models.CharField(max_length=20, blank=True, default="")
    estado = models.CharField(
        max_length=32,
        choices=ESTADO_CHOICES,
        default=ESTADO_PENDIENTE_CONFIGURACION,
        db_index=True,
    )
    valor = models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    horas = models.DecimalField(max_digits=8, decimal_places=2, null=True, blank=True)
    importe = models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    fuente = models.CharField(max_length=80, blank=True, default="")
    fuente_modelo = models.CharField(max_length=80, blank=True, default="", db_index=True)
    fuente_id = models.CharField(max_length=80, blank=True, default="", db_index=True)
    referencia = models.CharField(max_length=120, blank=True, default="")
    notas = models.TextField(blank=True, default="")
    metadata = models.JSONField(default=dict, blank=True)
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["empleado__nombre", "fecha", "tipo_movimiento_erp", "id"]
        verbose_name = "Movimiento de prenomina"
        verbose_name_plural = "Movimientos de prenomina"
        constraints = [
            models.UniqueConstraint(
                fields=["corte", "fuente_modelo", "fuente_id", "tipo_movimiento_erp"],
                condition=Q(fuente_modelo__gt="", fuente_id__gt=""),
                name="rrhh_prenomina_movimiento_fuente_unica",
            ),
            models.UniqueConstraint(
                fields=["fuente_modelo", "fuente_id", "tipo_movimiento_erp"],
                condition=Q(
                    fuente_modelo="rrhh.HoraExtra",
                    fuente_id__gt="",
                    tipo_movimiento_erp="HORA_EXTRA",
                ),
                name="rrhh_prenomina_hora_extra_fuente_unica",
            ),
        ]

    def aplicar_equivalencia(self) -> bool:
        equivalencia = PrenominaEquivalenciaCONTPAQi.objects.filter(
            tipo_movimiento_erp=self.tipo_movimiento_erp,
            activo=True,
        ).first()
        if not equivalencia:
            self.clave_contpaqi = ""
            self.estado = self.ESTADO_PENDIENTE_CONFIGURACION
            return False
        self.clave_contpaqi = equivalencia.clave_contpaqi
        self.estado = self.ESTADO_LISTO
        return True

    def __str__(self) -> str:
        return f"{self.corte.folio} · {self.empleado.nombre} · {self.tipo_movimiento_erp}"


class AjusteAsistencia(models.Model):
    TIPO_ENTRADA = "entrada"
    TIPO_SALIDA = "salida"
    TIPO_SALIDA_COMIDA = "salida_comida"
    TIPO_REGRESO_COMIDA = "regreso_comida"
    TIPO_TURNO = "turno"
    TIPO_OBSERVACION = "observacion"
    TIPO_CHOICES = [
        (TIPO_ENTRADA, "Entrada"),
        (TIPO_SALIDA, "Salida"),
        (TIPO_SALIDA_COMIDA, "Salida comida"),
        (TIPO_REGRESO_COMIDA, "Regreso comida"),
        (TIPO_TURNO, "Turno"),
        (TIPO_OBSERVACION, "Observacion"),
    ]

    ESTADO_PENDIENTE = "PENDIENTE"
    ESTADO_APROBADO = "APROBADO"
    ESTADO_RECHAZADO = "RECHAZADO"
    ESTADO_APLICADO = "APLICADO"
    ESTADO_CHOICES = [
        (ESTADO_PENDIENTE, "Pendiente"),
        (ESTADO_APROBADO, "Aprobado"),
        (ESTADO_RECHAZADO, "Rechazado"),
        (ESTADO_APLICADO, "Aplicado"),
    ]

    empleado = models.ForeignKey("rrhh.Empleado", on_delete=models.PROTECT, related_name="ajustes_asistencia")
    fecha = models.DateField(db_index=True)
    asistencia = models.ForeignKey(
        AsistenciaEmpleado,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="ajustes",
    )
    tipo_ajuste = models.CharField(max_length=24, choices=TIPO_CHOICES, db_index=True)
    estado = models.CharField(max_length=16, choices=ESTADO_CHOICES, default=ESTADO_PENDIENTE, db_index=True)
    valores_anteriores = models.JSONField(default=dict, blank=True)
    valores_propuestos = models.JSONField(default=dict, blank=True)
    valores_aplicados = models.JSONField(default=dict, blank=True)
    motivo = models.TextField()
    comentario_autorizacion = models.TextField(blank=True, default="")
    solicitado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="ajustes_asistencia_solicitados",
    )
    autorizado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="ajustes_asistencia_autorizados",
    )
    aplicado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="ajustes_asistencia_aplicados",
    )
    solicitado_en = models.DateTimeField(auto_now_add=True)
    autorizado_en = models.DateTimeField(null=True, blank=True)
    aplicado_en = models.DateTimeField(null=True, blank=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha", "empleado__nombre", "-id"]
        verbose_name = "Ajuste de asistencia"
        verbose_name_plural = "Ajustes de asistencia"

    def __str__(self) -> str:
        return f"{self.empleado.nombre} · {self.fecha} · {self.get_tipo_ajuste_display()}"

    def clean(self):
        super().clean()
        if not self.asistencia_id:
            return
        errors = {}
        if self.empleado_id and self.asistencia.empleado_id != self.empleado_id:
            errors["asistencia"] = "La asistencia debe pertenecer al mismo empleado del ajuste."
        if self.fecha and self.asistencia.fecha != self.fecha:
            errors["fecha"] = "La fecha del ajuste debe coincidir con la fecha de la asistencia."
        if errors:
            raise ValidationError(errors)

    def save(self, *args, **kwargs):
        self.full_clean()
        super().save(*args, **kwargs)


class Prestamo(models.Model):
    METODO_TRANSFERENCIA = "transferencia"
    METODO_CHEQUE = "cheque"
    METODO_EFECTIVO = "efectivo"
    METODO_CHOICES = [
        (METODO_TRANSFERENCIA, "Transferencia electrónica"),
        (METODO_CHEQUE, "Cheque"),
        (METODO_EFECTIVO, "Efectivo"),
    ]

    ESTADO_SOLICITADO = "solicitado"
    ESTADO_AUTORIZADO = "autorizado"
    ESTADO_APROBADO = "aprobado"
    ESTADO_RECHAZADO = "rechazado"
    ESTADO_ACTIVO = "activo"
    ESTADO_LIQUIDADO = "liquidado"
    ESTADO_CANCELADO = "cancelado"
    ESTADO_CHOICES = [
        (ESTADO_SOLICITADO, "Solicitado"),
        (ESTADO_AUTORIZADO, "Autorizado por jefe"),
        (ESTADO_APROBADO, "Aprobado por dirección"),
        (ESTADO_RECHAZADO, "Rechazado"),
        (ESTADO_ACTIVO, "Activo - en descuento"),
        (ESTADO_LIQUIDADO, "Liquidado"),
        (ESTADO_CANCELADO, "Cancelado"),
    ]

    empleado = models.ForeignKey("rrhh.Empleado", on_delete=models.PROTECT, related_name="prestamos")
    folio = models.CharField(max_length=20, unique=True, editable=False)
    concepto = models.TextField(verbose_name="Concepto del préstamo")
    metodo_pago = models.CharField(max_length=15, choices=METODO_CHOICES, default=METODO_TRANSFERENCIA)
    fecha_solicitud = models.DateField()
    fecha_deposito = models.DateField(null=True, blank=True, verbose_name="Fecha pactada para depósito")
    importe = models.DecimalField(max_digits=10, decimal_places=2)
    num_quincenas = models.PositiveSmallIntegerField(verbose_name="Número de quincenas")
    descuento_quincenal = models.DecimalField(max_digits=10, decimal_places=2, verbose_name="Descuento por quincena")
    saldo_actual = models.DecimalField(
        max_digits=10,
        decimal_places=2,
        default=Decimal("0.00"),
        verbose_name="Saldo pendiente",
    )
    estado = models.CharField(max_length=12, choices=ESTADO_CHOICES, default=ESTADO_SOLICITADO)
    jefe_directo = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="prestamos_por_autorizar",
        verbose_name="Jefe directo / primer autorizador",
    )
    firma_jefe = models.BooleanField(default=False)
    autorizado_jefe = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="prestamos_autorizados_jefe",
    )
    fecha_auth_jefe = models.DateTimeField(null=True, blank=True)
    firma_direccion = models.BooleanField(default=False)
    autorizado_dg = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="prestamos_autorizados_dg",
    )
    fecha_auth_dg = models.DateTimeField(null=True, blank=True)
    nota_separacion = models.TextField(
        blank=True,
        help_text="En caso de baja, registrar cómo se liquidó el saldo",
    )
    creado_por = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="prestamos_creados",
    )
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-fecha_solicitud"]
        verbose_name = "Préstamo"
        verbose_name_plural = "Préstamos"

    def save(self, *args, **kwargs):
        if not self.folio:
            import random
            import string
            from datetime import date

            while True:
                sufijo = "".join(random.choices(string.digits, k=4))
                folio = f"PR-{date.today().strftime('%y%m')}-{sufijo}"
                if not Prestamo.objects.filter(folio=folio).exists():
                    self.folio = folio
                    break
        if not self.pk and self.saldo_actual == Decimal("0.00") and self.estado != self.ESTADO_LIQUIDADO:
            self.saldo_actual = self.importe
        super().save(*args, **kwargs)

    def __str__(self) -> str:
        return f"{self.folio} - {self.empleado} - ${self.importe}"

    def recalcular_saldo(self):
        cobrado = (
            self.cuotas.filter(estado__in=[PrestamoCuota.ESTADO_COBRADO, PrestamoCuota.ESTADO_PARCIAL]).aggregate(Sum("monto_cobrado"))[
                "monto_cobrado__sum"
            ]
            or Decimal("0.00")
        )
        self.saldo_actual = max(self.importe - cobrado, Decimal("0.00"))
        self.save(update_fields=["saldo_actual"])
        if self.saldo_actual == Decimal("0.00") and self.estado == self.ESTADO_ACTIVO:
            self.estado = self.ESTADO_LIQUIDADO
            self.save(update_fields=["estado"])


class PrestamoCuota(models.Model):
    ESTADO_PENDIENTE = "pendiente"
    ESTADO_COBRADO = "cobrado"
    ESTADO_PARCIAL = "parcial"
    ESTADO_OMITIDO = "omitido"
    ESTADO_CHOICES = [
        (ESTADO_PENDIENTE, "Pendiente"),
        (ESTADO_COBRADO, "Cobrado"),
        (ESTADO_PARCIAL, "Cobro parcial"),
        (ESTADO_OMITIDO, "Omitido / saltado"),
    ]
    FUENTE_MANUAL = "manual"
    FUENTE_CONTPAQ = "contpaq"
    FUENTE_CHOICES = [
        (FUENTE_MANUAL, "Registro manual"),
        (FUENTE_CONTPAQ, "Importación CONTPAQ XLS"),
    ]

    prestamo = models.ForeignKey(Prestamo, on_delete=models.CASCADE, related_name="cuotas")
    numero_quincena = models.PositiveSmallIntegerField(verbose_name="Quincena #")
    fecha_quincena = models.DateField(verbose_name="Fecha de la quincena")
    monto_esperado = models.DecimalField(max_digits=10, decimal_places=2)
    monto_cobrado = models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    estado = models.CharField(max_length=10, choices=ESTADO_CHOICES, default=ESTADO_PENDIENTE)
    fuente = models.CharField(max_length=10, choices=FUENTE_CHOICES, default=FUENTE_MANUAL)
    fecha_cobro = models.DateField(null=True, blank=True)
    nota = models.CharField(max_length=200, blank=True)
    registrado_por = models.ForeignKey(settings.AUTH_USER_MODEL, null=True, blank=True, on_delete=models.SET_NULL)
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["numero_quincena"]
        unique_together = [("prestamo", "numero_quincena")]
        verbose_name = "Cuota de préstamo"
        verbose_name_plural = "Cuotas de préstamo"

    def __str__(self) -> str:
        return f"{self.prestamo.folio} · Q{self.numero_quincena} · {self.estado}"


class ImportacionNominaContpaq(models.Model):
    archivo = models.FileField(upload_to="contpaq_imports/")
    periodo_inicio = models.DateField()
    periodo_fin = models.DateField()
    quincena_num = models.PositiveSmallIntegerField(verbose_name="Número de quincena del año")
    empleados_leidos = models.PositiveIntegerField(default=0)
    prestamos_aplicados = models.PositiveIntegerField(default=0)
    prestamos_sin_match = models.PositiveIntegerField(default=0)
    diferencias_detectadas = models.PositiveIntegerField(default=0)
    log = models.TextField(blank=True)
    creado_por = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.SET_NULL, null=True)
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-creado_en"]
        verbose_name = "Importación nómina CONTPAQ"
        verbose_name_plural = "Importaciones nómina CONTPAQ"

    def __str__(self) -> str:
        return f"CONTPAQ {self.periodo_inicio} - {self.periodo_fin}"


class CampanaClima(models.Model):
    titulo = models.CharField(max_length=160)
    fecha_cierre = models.DateField()
    cuestionario = models.JSONField()
    recepcion_habilitada = models.BooleanField(default=False)
    abierta_por = models.ForeignKey(settings.AUTH_USER_MODEL, null=True, blank=True, on_delete=models.PROTECT, related_name="campanas_clima_abiertas")
    abierta_en = models.DateTimeField(null=True, blank=True)
    envio_solicitado_por = models.ForeignKey(settings.AUTH_USER_MODEL, null=True, blank=True, on_delete=models.PROTECT, related_name="campanas_clima_enviadas")
    envio_solicitado_en = models.DateTimeField(null=True, blank=True)
    creada_por = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.PROTECT)
    creada_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-creada_en"]

    def __str__(self) -> str:
        return self.titulo


class ParticipanteClima(models.Model):
    campana = models.ForeignKey(CampanaClima, on_delete=models.CASCADE, related_name="participantes")
    empleado = models.ForeignKey(Empleado, on_delete=models.PROTECT)
    nombre = models.CharField(max_length=180)
    departamento = models.CharField(max_length=40, blank=True)
    sucursal = models.CharField(max_length=120, blank=True)
    es_equipo_direccion = models.BooleanField(default=False)
    respondio = models.BooleanField(default=False)
    acceso_version = models.PositiveIntegerField(default=1)
    liga_consultada_en = models.DateTimeField(null=True, blank=True)
    whatsapp_verificado_en = models.DateTimeField(null=True, blank=True)
    autoria_confirmada_en = models.DateTimeField(null=True, blank=True)
    respuesta_ref_cifrada = models.TextField(blank=True)
    envio_whatsapp_autorizado = models.BooleanField(default=False)
    telefono_autorizado_digest = models.CharField(max_length=64, blank=True)
    autorizado_por = models.ForeignKey(settings.AUTH_USER_MODEL, null=True, blank=True, on_delete=models.PROTECT, related_name="participantes_clima_autorizados")
    autorizado_en = models.DateTimeField(null=True, blank=True)

    class Meta:
        constraints = [models.UniqueConstraint(fields=["campana", "empleado"], name="clima_participante_unico")]
        ordering = ["nombre", "id"]


class AvisoClima(models.Model):
    INVITACION = "INVITACION"
    RECORDATORIO = "RECORDATORIO"
    CONFIRMACION = "CONFIRMACION"
    participante = models.ForeignKey(ParticipanteClima, on_delete=models.CASCADE, related_name="avisos")
    tipo = models.CharField(max_length=20, choices=[(INVITACION, "Invitación"), (RECORDATORIO, "Recordatorio"), (CONFIRMACION, "Confirmación")])
    acceso_version = models.PositiveIntegerField(default=1)
    intento = models.PositiveSmallIntegerField(default=1)
    estado = models.CharField(max_length=20, default="PENDIENTE")
    referencia_externa = models.CharField(max_length=180, blank=True, db_index=True)
    intentado_en = models.DateTimeField(null=True, blank=True)
    entrega_estado = models.CharField(max_length=20, blank=True)
    entrega_evento_en = models.DateTimeField(null=True, blank=True)

    class Meta:
        constraints = [models.UniqueConstraint(fields=["participante", "tipo", "acceso_version", "intento"], name="clima_aviso_version_intento_unico")]


class EstadoMetaClimaPendiente(models.Model):
    """Estado autenticado que llegó antes de persistir el identificador de Meta."""
    referencia_digest = models.CharField(max_length=64)
    estado = models.CharField(max_length=20)
    evento_en = models.DateTimeField()
    recibido_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [models.UniqueConstraint(fields=["referencia_digest", "estado", "evento_en"], name="clima_meta_pendiente_unico")]
        indexes = [models.Index(fields=["recibido_en"], name="clima_meta_pendiente_fecha")]


class EventoCampanaClima(models.Model):
    """Bitácora de decisiones de entrega; nunca almacena respuestas."""
    campana = models.ForeignKey(CampanaClima, on_delete=models.PROTECT, related_name="eventos")
    participante = models.ForeignKey(ParticipanteClima, null=True, blank=True, on_delete=models.PROTECT)
    accion = models.CharField(max_length=30)
    actor = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.PROTECT)
    creado_en = models.DateTimeField(auto_now_add=True)
    detalle = models.CharField(max_length=180, blank=True)

    class Meta:
        ordering = ["-creado_en", "-id"]


class RespuestaClima(models.Model):
    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    campana = models.ForeignKey(CampanaClima, on_delete=models.CASCADE, related_name="respuestas")
    departamento = models.CharField(max_length=40, blank=True)
    respuestas = models.JSONField()
    excluida_de_resultados = models.BooleanField(default=False)
    excluida_en = models.DateTimeField(null=True, blank=True)


class CodigoAccesoClima(models.Model):
    """Desafío de WhatsApp separado del contenido de las respuestas."""
    participante = models.OneToOneField(ParticipanteClima, on_delete=models.CASCADE, related_name="codigo_acceso")
    codigo_digest = models.CharField(max_length=64)
    telefono_digest = models.CharField(max_length=64)
    emitido_en = models.DateTimeField()
    vence_en = models.DateTimeField()
    intentos = models.PositiveSmallIntegerField(default=0)
    estado_envio = models.CharField(max_length=20, default="INCIERTO")
    acceso_version = models.PositiveIntegerField()
    dia_envios = models.DateField(null=True, blank=True)
    envios_hoy = models.PositiveSmallIntegerField(default=0)


class DisputaAccesoClima(models.Model):
    """Solicitud de reapertura; no contiene respuestas ni su identificador."""
    participante = models.OneToOneField(ParticipanteClima, on_delete=models.PROTECT, related_name="disputa_acceso")
    estado = models.CharField(max_length=20, default="PENDIENTE")
    reportada_en = models.DateTimeField(auto_now_add=True)
    resuelta_en = models.DateTimeField(null=True, blank=True)
    resuelta_por = models.ForeignKey(settings.AUTH_USER_MODEL, null=True, blank=True, on_delete=models.PROTECT)

from .models_empleado_mes import EvaluacionEmpleadoMes, PeriodoEmpleadoMes  # noqa: E402,F401


class PermisoContingencia(models.Model):
    """Autorización empresarial por días completos; no modifica salario ni horarios."""
    clave = models.CharField(max_length=80, unique=True)
    fecha_inicio = models.DateField()
    fecha_fin = models.DateField()
    motivo = models.CharField(max_length=16, choices=[('seguridad', 'Seguridad'), ('clima', 'Clima'), ('salud', 'Salud'), ('otro', 'Otro')])
    descripcion = models.TextField()
    evidencia = models.JSONField(default=list)
    alcance = models.CharField(max_length=16, choices=[('empresa', 'Empresa'), ('empleados', 'Empleados explícitos')])
    tratamiento_salarial = models.CharField(max_length=16, choices=[('conservar', 'Conservar sin ajuste automático'), ('con_goce', 'Con goce sin ajuste automático'), ('sin_goce', 'Sin goce: revisión salarial separada')])
    estado = models.CharField(max_length=16, default='borrador', choices=[('borrador', 'Borrador'), ('aprobado', 'Aprobado'), ('revocado', 'Revocado')])
    revision = models.PositiveIntegerField(default=1)
    datos = models.JSONField(default=dict)
    creado_por = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.PROTECT, related_name='+')
    creado_en = models.DateTimeField(auto_now_add=True)

    def save(self, *args, **kwargs):
        if self.pk:
            anterior = type(self).objects.get(pk=self.pk)
            inmutables = ('clave','fecha_inicio','fecha_fin','motivo','descripcion','evidencia','alcance','tratamiento_salarial','datos','creado_por_id','creado_en')
            if any(getattr(self, campo) != getattr(anterior, campo) for campo in inmutables):
                raise ValidationError("La fuente de contingencia es inmutable; cree otra autorización.")
        super().save(*args, **kwargs)

    def delete(self, *args, **kwargs):
        raise ValidationError("Las autorizaciones se revocan; no se elimina historia.")

    class Meta:
        constraints = [models.CheckConstraint(check=Q(fecha_fin__gte=models.F('fecha_inicio')), name='rrhh_contingencia_rango_valido')]


class BeneficiarioContingencia(models.Model):
    permiso = models.ForeignKey(PermisoContingencia, on_delete=models.PROTECT, related_name='beneficiarios')
    empleado = models.ForeignKey(Empleado, on_delete=models.PROTECT, related_name='contingencias')
    fecha_inicio = models.DateField()
    fecha_fin = models.DateField()
    snapshot = models.JSONField(default=dict)

    def save(self, *args, **kwargs):
        if self.pk:
            raise ValidationError("El padrón aprobado es inmutable.")
        super().save(*args, **kwargs)

    def delete(self, *args, **kwargs):
        raise ValidationError("El padrón aprobado se conserva.")

    class Meta:
        constraints = [models.UniqueConstraint(fields=['permiso', 'empleado'], name='rrhh_contingencia_beneficiario_unico')]


class EventoContingencia(models.Model):
    permiso = models.ForeignKey(PermisoContingencia, on_delete=models.PROTECT, related_name='eventos')
    revision = models.PositiveIntegerField()
    accion = models.CharField(max_length=16)
    actor = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.PROTECT, related_name='+')
    creado_en = models.DateTimeField(auto_now_add=True)
    digest = models.CharField(max_length=64)
    snapshot = models.JSONField(default=dict)

    def save(self, *args, **kwargs):
        if self.pk:
            raise ValidationError("La bitácora de contingencias es inmutable.")
        super().save(*args, **kwargs)

    def delete(self, *args, **kwargs):
        raise ValidationError("La bitácora de contingencias se conserva.")

    class Meta:
        constraints = [models.UniqueConstraint(fields=['permiso', 'revision'], name='rrhh_contingencia_evento_revision')]
