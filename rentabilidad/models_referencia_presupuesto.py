"""Referencia de consulta; no crea partidas presupuestarias operativas."""
import re

from django.conf import settings
from django.core.exceptions import ValidationError
from django.db import models

from .models_historial import HistorialQuerySet


class ReferenciaPresupuestoRentabilidad(models.Model):
    ejercicio = models.PositiveSmallIntegerField()
    version = models.CharField(max_length=12, choices=[('ORIGINAL','Original'), ('REVISADO','Revisado')])
    contrato = models.CharField(max_length=48)
    propietario = models.CharField(max_length=120)
    sha256 = models.CharField(max_length=64)
    contenido = models.JSONField()
    autor = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.PROTECT)
    creado_en = models.DateTimeField(auto_now_add=True)
    objects = HistorialQuerySet.as_manager()

    class Meta:
        ordering = ['-creado_en', '-pk']
        constraints = [models.UniqueConstraint(fields=['ejercicio','version','sha256'],
                                              name='rent_ref_presupuesto_fuente_uq')]

    def clean(self):
        from .services_referencia_presupuesto import CONTRATO, PROPIETARIO, validar_contenido
        from . import services_presupuesto_erp as nativo
        if self.contrato == nativo.CONTRATO:
            if self.propietario != nativo.PROPIETARIO or self.sha256 != nativo.digest(self.contenido):
                raise ValidationError('La identidad o huella de la base ERP no coincide con su contenido.')
            nativo.validar_contenido(self.contenido, ejercicio=self.ejercicio, version=self.version)
            return
        if type(self.ejercicio) is not int or self.ejercicio != 2027 or self.contrato != CONTRATO:
            raise ValidationError('El ejercicio y contrato deben corresponder al diseño acreditado 2027.')
        if self.propietario != PROPIETARIO or not isinstance(self.sha256,str) or not re.fullmatch('[0-9a-f]{64}', self.sha256):
            raise ValidationError('Identidad de fuente inválida; no se admiten rutas privadas.')
        validar_contenido(self.contenido)

    def save(self, *args, **kwargs):
        if not self._state.adding or (self.pk and type(self).objects.filter(pk=self.pk).exists()):
            raise ValidationError('La referencia es inmutable; conserva otra revisión.')
        self.full_clean(validate_unique=False, validate_constraints=False)
        return super().save(*args, **kwargs)

    def delete(self, *args, **kwargs):
        raise ValidationError('La referencia no admite borrado.')
