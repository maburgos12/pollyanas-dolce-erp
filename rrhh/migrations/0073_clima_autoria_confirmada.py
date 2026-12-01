import base64
import hashlib

from cryptography.fernet import Fernet
from django.conf import settings
from django.db import migrations, models


def conservar_referencias_anteriores(apps, schema_editor):
    Participante = apps.get_model("rrhh", "ParticipanteClima")
    pendientes = list(Participante.objects.filter(respondio=True, respuesta_ref_cifrada="").values_list("pk", flat=True))
    relaciones = []
    with schema_editor.connection.cursor() as cursor:
        for participante_id in pendientes:
            cursor.execute("""SELECT r.id FROM rrhh_respuestaclima r
                JOIN rrhh_participanteclima p ON r.xmin = p.xmin
                WHERE p.id = %s AND r.campana_id = p.campana_id
                  AND r.excluida_de_resultados = FALSE""", [participante_id])
            coincidencias = [row[0] for row in cursor.fetchall()]
            if len(coincidencias) != 1:
                raise RuntimeError(f"La respuesta anterior de participante {participante_id} no tiene coincidencia única")
            relaciones.append((participante_id, coincidencias[0]))
    if len({respuesta_id for _, respuesta_id in relaciones}) != len(relaciones):
        raise RuntimeError("Dos participantes anteriores apuntan a la misma respuesta")
    llave = hashlib.sha256((settings.SECRET_KEY + ":clima-respuesta-ref:v1").encode()).digest()
    fernet = Fernet(base64.urlsafe_b64encode(llave))
    for participante_id, respuesta_id in relaciones:
        Participante.objects.filter(pk=participante_id).update(
            respuesta_ref_cifrada=fernet.encrypt(str(respuesta_id).encode()).decode())


class Migration(migrations.Migration):
    dependencies = [
        ("rrhh", "0072_merge_20261130_1737"),
    ]

    operations = [
        migrations.AddField(
            model_name="participanteclima",
            name="autoria_confirmada_en",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.RunPython(conservar_referencias_anteriores, migrations.RunPython.noop),
    ]
