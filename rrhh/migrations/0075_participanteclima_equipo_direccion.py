from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [("rrhh", "0074_nomina_soporte_lista_raya")]

    operations = [
        migrations.AddField(
            model_name="participanteclima",
            name="es_equipo_direccion",
            field=models.BooleanField(default=False),
        ),
    ]
