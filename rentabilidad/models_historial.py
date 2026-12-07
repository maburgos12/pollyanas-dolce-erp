"""Evidencia de sensibilidad y actos anexos; no altera fuentes operativas."""
from django.conf import settings
from django.core.exceptions import ValidationError
from django.db import models


class HistorialQuerySet(models.QuerySet):
    def update(self, **kwargs):
        raise ValidationError('El historial es inmutable; crea otra revisión.')

    def delete(self):
        raise ValidationError('El historial no admite borrado.')

    def bulk_update(self, objs, fields, batch_size=None):
        raise ValidationError('El historial no admite sobrescritura.')

    def bulk_create(self, objs, *args, **kwargs):
        raise ValidationError('Usa el guardado validado del historial.')


class RegistroHistorial(models.Model):
    autor = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.PROTECT)
    creado_en = models.DateTimeField(auto_now_add=True)
    intento = models.UUIDField()
    digest_intento = models.CharField(max_length=64)
    objects = HistorialQuerySet.as_manager()

    class Meta:
        abstract = True

    def save(self, *args, **kwargs):
        if not self._state.adding or (self.pk and type(self).objects.filter(pk=self.pk).exists()):
            raise ValidationError('El historial es inmutable; crea otra revisión.')
        self.full_clean(validate_unique=False, validate_constraints=False)
        return super().save(*args, **kwargs)

    def delete(self, *args, **kwargs):
        raise ValidationError('El historial no admite borrado.')


class EscenarioRentabilidad(RegistroHistorial):
    nombre = models.CharField(max_length=120)
    ejercicio = models.PositiveSmallIntegerField()
    contrato = models.CharField(max_length=48)
    anterior = models.ForeignKey('self', null=True, blank=True, on_delete=models.PROTECT,
        related_name='revisiones')
    huella_base = models.CharField(max_length=64)
    filtros = models.JSONField()
    base = models.JSONField()
    hipotesis = models.JSONField()
    resultado = models.JSONField()

    class Meta:
        ordering = ['-creado_en', '-pk']
        constraints = [models.UniqueConstraint(fields=['autor', 'intento'], name='rent_escenario_intento_uq')]

    def clean(self):
        from .services_historial import validar_escenario
        try:
            validar_escenario(self)
        except (TypeError, KeyError, AttributeError, ValueError) as exc:
            raise ValidationError('Documento de historial inválido.') from exc


class DecisionEscenarioRentabilidad(RegistroHistorial):
    escenario = models.ForeignKey(EscenarioRentabilidad, on_delete=models.PROTECT, related_name='actos')
    tipo = models.CharField(max_length=8, choices=[('REVISION', 'Revisión financiera'), ('DECISION', 'Decisión de negocio')])
    nota = models.TextField(max_length=2000)
    vigente_hasta = models.DateField(null=True, blank=True)
    proxima_revision = models.DateField(null=True, blank=True)

    class Meta:
        ordering = ['creado_en', 'pk']
        constraints = [models.UniqueConstraint(fields=['autor', 'intento'], name='rent_acto_intento_uq')]

    @property
    def autor_distinto(self):
        return self.autor_id != self.escenario.autor_id

    def clean(self):
        from .services_historial import validar_acto
        validar_acto(self)
