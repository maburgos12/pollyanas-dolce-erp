from django.db import migrations


PARTICIPANTES_ESPERADOS = {25, 28, 52, 55}
EMPLEADOS_ESPERADOS = {3, 7, 8, 33}


def fijar_equipo_direccion(apps, schema_editor):
    CampanaClima = apps.get_model("rrhh", "CampanaClima")
    ParticipanteClima = apps.get_model("rrhh", "ParticipanteClima")
    if not CampanaClima.objects.filter(pk=4, titulo="Diciembre 2026").exists():
        return
    personas = list(ParticipanteClima.objects.filter(campana_id=4, pk__in=PARTICIPANTES_ESPERADOS)
                    .values_list("pk", "empleado_id", "empleado__jefe_directo_id"))
    if ({p[0] for p in personas} != PARTICIPANTES_ESPERADOS
            or {p[1] for p in personas} != EMPLEADOS_ESPERADOS
            or {p[2] for p in personas} != {89}):
        raise RuntimeError("El padrón del equipo de Dirección cambió; revisar antes de segmentar clima 2026")
    ParticipanteClima.objects.filter(pk__in=PARTICIPANTES_ESPERADOS, campana_id=4).update(
        es_equipo_direccion=True
    )


def deshacer_foto(apps, schema_editor):
    apps.get_model("rrhh", "ParticipanteClima").objects.filter(
        campana_id=4, pk__in=PARTICIPANTES_ESPERADOS
    ).update(es_equipo_direccion=False)


class Migration(migrations.Migration):
    dependencies = [("rrhh", "0075_participanteclima_equipo_direccion")]

    operations = [migrations.RunPython(fijar_equipo_direccion, deshacer_foto)]
