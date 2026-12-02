from django.conf import settings
from django.db import models


class ConfiguracionEfirma(models.Model):
    id = models.PositiveSmallIntegerField(primary_key=True, default=1, editable=False)
    contenido_cifrado = models.BinaryField(editable=False)
    rfc = models.CharField(max_length=13)
    huella = models.CharField(max_length=64)
    vigente_desde = models.DateTimeField()
    vigente_hasta = models.DateTimeField()
    actualizado_por = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.SET_NULL, null=True)
    actualizado_en = models.DateTimeField(auto_now=True)
    ultima_prueba_en = models.DateTimeField()
    ultima_prueba_ok = models.BooleanField(default=True)

    class Meta:
        constraints = [models.CheckConstraint(check=models.Q(id=1), name="sat_efirma_unica")]

    def __str__(self):
        return "e.firma SAT"


class SolicitudDescarga(models.Model):
    TIPO_CFDI = "CFDI"
    TIPO_METADATA = "Metadata"
    TIPO_CHOICES = [(TIPO_CFDI, "CFDI"), (TIPO_METADATA, "Metadata")]

    ESTADO_ACEPTADA = 1
    ESTADO_EN_PROCESO = 2
    ESTADO_TERMINADA = 3
    ESTADO_ERROR = 4
    ESTADO_RECHAZADA = 5
    ESTADO_VENCIDA = 6
    ESTADO_CHOICES = [
        (ESTADO_ACEPTADA, "Aceptada"),
        (ESTADO_EN_PROCESO, "En Proceso"),
        (ESTADO_TERMINADA, "Terminada"),
        (ESTADO_ERROR, "Error"),
        (ESTADO_RECHAZADA, "Rechazada"),
        (ESTADO_VENCIDA, "Vencida"),
    ]

    DIRECCION_EMITIDOS = "emitidos"
    DIRECCION_RECIBIDOS = "recibidos"
    DIRECCION_CHOICES = [
        (DIRECCION_EMITIDOS, "Emitidos"),
        (DIRECCION_RECIBIDOS, "Recibidos"),
    ]

    id_solicitud = models.CharField(max_length=100, unique=True, null=True, blank=True)
    fecha_inicial = models.DateField()
    fecha_final = models.DateField()
    rfc_solicitante = models.CharField(max_length=13)
    tipo_solicitud = models.CharField(
        max_length=10, choices=TIPO_CHOICES, default=TIPO_CFDI
    )
    direccion = models.CharField(max_length=10, choices=DIRECCION_CHOICES)
    estado = models.IntegerField(choices=ESTADO_CHOICES, default=ESTADO_ACEPTADA)
    codigo_estado = models.CharField(max_length=10, null=True, blank=True)
    numero_cfdis = models.IntegerField(null=True, blank=True)
    ids_paquetes = models.JSONField(default=list, blank=True)
    folio = models.CharField(max_length=36, blank=True, default="", db_index=True)
    paquetes_procesados = models.JSONField(default=dict, blank=True)
    paquetes_pendientes = models.JSONField(default=dict, blank=True)
    metadata = models.JSONField(null=True, blank=True)
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)
    error_detalle = models.TextField(null=True, blank=True)

    class Meta:
        ordering = ["-creado_en"]
        verbose_name = "Solicitud SAT"
        verbose_name_plural = "Solicitudes SAT"
        indexes = [
            models.Index(fields=["fecha_inicial", "fecha_final", "direccion"]),
            models.Index(fields=["rfc_solicitante", "tipo_solicitud", "estado"]),
        ]

    def __str__(self) -> str:
        return f"{self.rfc_solicitante} {self.direccion} {self.fecha_inicial:%Y-%m}"


class CfdiDescargado(models.Model):
    TIPO_EMITIDO = "emitido"
    TIPO_RECIBIDO = "recibido"
    TIPO_CFDI_CHOICES = [(TIPO_EMITIDO, "Emitido"), (TIPO_RECIBIDO, "Recibido")]

    uuid = models.CharField(max_length=36, unique=True)
    solicitud = models.ForeignKey(
        SolicitudDescarga,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="cfdis",
    )
    rfc_emisor = models.CharField(max_length=13)
    nombre_emisor = models.CharField(max_length=255, null=True, blank=True)
    rfc_receptor = models.CharField(max_length=13)
    nombre_receptor = models.CharField(max_length=255, null=True, blank=True)
    subtotal = models.DecimalField(max_digits=14, decimal_places=2)
    total = models.DecimalField(max_digits=14, decimal_places=2)
    descuento = models.DecimalField(max_digits=14, decimal_places=2, default=0)
    moneda = models.CharField(max_length=10, default="MXN")
    tipo_cambio = models.DecimalField(max_digits=10, decimal_places=6, default=1)
    tipo_comprobante = models.CharField(max_length=1)
    tipo_cfdi = models.CharField(max_length=10, choices=TIPO_CFDI_CHOICES)
    uso_cfdi = models.CharField(max_length=10, null=True, blank=True)
    metodo_pago = models.CharField(max_length=5, null=True, blank=True)
    forma_pago = models.CharField(max_length=5, null=True, blank=True)
    fecha_emision = models.DateTimeField()
    fecha_timbrado = models.DateTimeField(null=True, blank=True)
    estatus = models.CharField(max_length=20, default="vigente")
    xml_raw = models.TextField(null=True, blank=True)
    descargado_en = models.DateTimeField(auto_now_add=True)
    conciliado = models.BooleanField(default=False)

    class Meta:
        ordering = ["-fecha_emision"]
        verbose_name = "CFDI Descargado"
        verbose_name_plural = "CFDIs Descargados"
        indexes = [
            models.Index(fields=["rfc_emisor", "fecha_emision"]),
            models.Index(fields=["rfc_receptor", "fecha_emision"]),
            models.Index(fields=["total", "fecha_emision"]),
            models.Index(fields=["conciliado"]),
        ]

    def __str__(self) -> str:
        return f"{self.uuid} ${self.total}"


class CfdiPagoRelacionado(models.Model):
    cfdi_pago = models.ForeignKey(
        CfdiDescargado,
        on_delete=models.CASCADE,
        related_name="pagos_detalle",
    )
    uuid_relacionado = models.CharField(max_length=36, db_index=True)
    fecha_pago = models.DateTimeField(db_index=True)
    monto = models.DecimalField(max_digits=14, decimal_places=2)
    moneda = models.CharField(max_length=10, default="MXN")
    forma_pago = models.CharField(max_length=5, blank=True)
    num_parcialidad = models.CharField(max_length=20, blank=True)
    importe_saldo_anterior = models.DecimalField(max_digits=14, decimal_places=2, null=True, blank=True)
    importe_saldo_insoluto = models.DecimalField(max_digits=14, decimal_places=2, null=True, blank=True)
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["fecha_pago", "uuid_relacionado"]
        verbose_name = "Pago relacionado CFDI"
        verbose_name_plural = "Pagos relacionados CFDI"
        constraints = [
            models.UniqueConstraint(
                fields=["cfdi_pago", "uuid_relacionado", "num_parcialidad"],
                name="uniq_cfdi_pago_docto_parcialidad",
            )
        ]
        indexes = [
            models.Index(fields=["fecha_pago", "monto"]),
            models.Index(fields=["uuid_relacionado", "fecha_pago"]),
        ]

    def __str__(self) -> str:
        return f"{self.cfdi_pago.uuid} -> {self.uuid_relacionado} ${self.monto}"


class LogDescargaSat(models.Model):
    NIVEL_INFO = "INFO"
    NIVEL_WARN = "WARN"
    NIVEL_ERROR = "ERROR"
    NIVEL_CHOICES = [
        (NIVEL_INFO, "Info"),
        (NIVEL_WARN, "Warning"),
        (NIVEL_ERROR, "Error"),
    ]

    nivel = models.CharField(max_length=10, choices=NIVEL_CHOICES, default=NIVEL_INFO)
    mensaje = models.TextField()
    solicitud = models.ForeignKey(
        SolicitudDescarga,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="logs",
    )
    cfdis_descargados = models.IntegerField(default=0)
    cfdis_nuevos = models.IntegerField(default=0)
    duracion_segundos = models.IntegerField(null=True, blank=True)
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-creado_en"]
        verbose_name = "Log descarga SAT"
        verbose_name_plural = "Logs descarga SAT"

    def __str__(self) -> str:
        return f"{self.nivel} {self.creado_en:%Y-%m-%d %H:%M}"


class SolicitudDocumentoSat(models.Model):
    TIPO_CONSTANCIA = "constancia"
    TIPO_OPINION = "opinion"
    TIPO_BUZON = "buzon"
    TIPO_CHOICES = [
        (TIPO_CONSTANCIA, "Constancia de situación fiscal"),
        (TIPO_OPINION, "Opinión de cumplimiento"),
        (TIPO_BUZON, "Buzón Tributario"),
    ]

    ESTADO_PENDIENTE = "pendiente"
    ESTADO_PROCESANDO = "procesando"
    ESTADO_LISTO = "listo"
    ESTADO_ERROR = "error"
    ESTADO_CHOICES = [
        (ESTADO_PENDIENTE, "Pendiente"),
        (ESTADO_PROCESANDO, "Procesando"),
        (ESTADO_LISTO, "Listo"),
        (ESTADO_ERROR, "Error"),
    ]

    tipo = models.CharField(max_length=20, choices=TIPO_CHOICES)
    estado = models.CharField(max_length=20, choices=ESTADO_CHOICES, default=ESTADO_PENDIENTE)
    archivo = models.FileField(upload_to="sat/documentos/", null=True, blank=True)
    mensaje = models.TextField(blank=True)
    solicitado_por = models.ForeignKey(
        "auth.User",
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="solicitudes_documentos_sat",
    )
    creado_en = models.DateTimeField(auto_now_add=True)
    actualizado_en = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-creado_en"]
        verbose_name = "Solicitud documento SAT"
        verbose_name_plural = "Solicitudes documentos SAT"
        indexes = [
            models.Index(fields=["tipo", "estado", "-creado_en"]),
        ]

    def __str__(self) -> str:
        return f"{self.get_tipo_display()} {self.estado}"


class OperacionFiscal(models.Model):
    rfc = models.CharField(max_length=13)
    ejercicio = models.PositiveSmallIntegerField()
    periodicidad = models.CharField(max_length=10, choices=[('mensual', 'Mensual'), ('anual', 'Anual')])
    periodo = models.PositiveSmallIntegerField(help_text='0 para anual; 1 a 12 para mensual.')
    numero_operacion = models.CharField(max_length=30)
    tipo_declaracion = models.CharField(max_length=20, choices=[('Normal', 'Normal'), ('Complementaria', 'Complementaria')])
    fecha_presentacion = models.DateTimeField()
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ['-ejercicio', '-periodo', 'rfc', '-fecha_presentacion', 'id']
        constraints = [
            models.UniqueConstraint(fields=['rfc', 'ejercicio', 'periodicidad', 'periodo', 'numero_operacion'], name='sat_operacion_fiscal_unica'),
            models.CheckConstraint(check=(models.Q(periodicidad='anual', periodo=0) | models.Q(periodicidad='mensual', periodo__gte=1, periodo__lte=12)), name='sat_periodo_fiscal_valido'),
        ]


class DocumentoFiscal(models.Model):
    operacion = models.ForeignKey(OperacionFiscal, on_delete=models.PROTECT, related_name='documentos')
    clase = models.CharField(max_length=15, choices=[('acuse', 'Acuse'), ('declaracion', 'Declaración'), ('comprobante', 'Comprobante de pago')])
    acuse_pago = models.ForeignKey('self', on_delete=models.PROTECT, null=True, blank=True, related_name='comprobantes_pago')
    referencia_pago = models.CharField(max_length=40, unique=True, null=True, blank=True)
    linea_captura = models.CharField(max_length=20, blank=True)
    importe_pagado = models.DecimalField(max_digits=14, decimal_places=2, null=True, blank=True)
    fecha_pago = models.DateField(null=True, blank=True)
    nombre_original = models.CharField(max_length=255)
    sha256 = models.CharField(max_length=64, db_index=True)
    contenido = models.BinaryField(editable=False)
    fuente = models.TextField()
    conceptos = models.JSONField(default=list, blank=True)
    incorporado_por = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.PROTECT)
    creado_en = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ['clase', 'creado_en', 'id']
        constraints = [models.CheckConstraint(
            check=(models.Q(clase='comprobante', acuse_pago__isnull=False, referencia_pago__isnull=False,
                            importe_pagado__isnull=False, importe_pagado__gt=0, fecha_pago__isnull=False) & ~models.Q(linea_captura='') & ~models.Q(referencia_pago=''))
                  | (~models.Q(clase='comprobante') & models.Q(acuse_pago__isnull=True, referencia_pago__isnull=True,
                                                              linea_captura='', importe_pagado__isnull=True, fecha_pago__isnull=True)),
            name='sat_comprobante_pago_completo'),
            models.UniqueConstraint(fields=['sha256'], condition=~models.Q(referencia_pago__startswith='BANBAJIO:'),
                                    name='sat_documento_pdf_sha_unico'),
        ]
