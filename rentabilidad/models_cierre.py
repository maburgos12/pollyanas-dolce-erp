"""Cortes y dictámenes analíticos inmutables; no modifican fuentes operativas."""
from django.core.exceptions import ValidationError
from django.db import models

from .models_historial import RegistroHistorial


class RevisionCierreRentabilidad(RegistroHistorial):
    periodo = models.DateField()
    version_presupuesto = models.CharField(max_length=12, choices=[('ORIGINAL', 'Original'), ('REVISADO', 'Revisado')])
    referencia_presupuesto = models.ForeignKey('rentabilidad.ReferenciaPresupuestoRentabilidad', on_delete=models.PROTECT)
    anterior = models.ForeignKey('self', null=True, blank=True, on_delete=models.PROTECT)
    digest = models.CharField(max_length=64)
    manifiesto = models.JSONField()
    contenido = models.JSONField()

    class Meta:
        ordering = ['-creado_en', '-pk']
        constraints = [models.UniqueConstraint(
            fields=['periodo', 'version_presupuesto', 'referencia_presupuesto', 'digest'],
            name='rent_cierre_contenido_uq')]

    def clean(self):
        from .services_cierre_nativo import validar_revision
        validar_revision(self)


class ActoCierreRentabilidad(RegistroHistorial):
    revision = models.ForeignKey(RevisionCierreRentabilidad, on_delete=models.PROTECT, related_name='actos')
    tipo = models.CharField(max_length=12, choices=[('AUDITORIA', 'Auditoría'), ('PUBLICACION', 'Publicación'), ('REAPERTURA', 'Reapertura')])
    resultado = models.CharField(max_length=9, choices=[('APROBADO', 'Aprobado'), ('RECHAZADO', 'Rechazado')])
    motivo = models.TextField(max_length=2000)
    digest_revision = models.CharField(max_length=64)

    class Meta:
        ordering = ['creado_en', 'pk']
        constraints = [models.UniqueConstraint(fields=['autor', 'intento'], name='rent_cierre_acto_intento_uq')]

    def clean(self):
        if self.digest_revision != self.revision.digest or not self.motivo.strip():
            raise ValidationError('El acto requiere motivo y digest exacto del cierre.')
        if self.tipo == 'AUDITORIA' and self.autor_id == self.revision.autor_id:
            raise ValidationError('El auditor debe ser distinto del autor del corte.')
