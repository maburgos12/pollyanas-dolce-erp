"""Amplía la identidad de DistribucionISNEmpleado para admitir reparto histórico.

El constraint anterior ``uniq_isn_expediente_empleado`` garantizaba una fila
por (expediente, empleado).  Para empleados con reparto histórico documentado
se necesita una fila por (expediente, empleado, sucursal), lo que permite
desglosar la base e impuesto entre los destinos autorizados.

Las filas de octubre y meses anteriores ya tienen una única sucursal por
(expediente, empleado), así que siguen siendo válidas bajo el nuevo constraint.
No se reescriben datos.
"""
from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ("reportes", "0070_weekly_sales_forecast_snapshot"),
    ]

    operations = [
        migrations.RemoveConstraint(
            model_name="distribucionisnempleado",
            name="uniq_isn_expediente_empleado",
        ),
        migrations.AddConstraint(
            model_name="distribucionisnempleado",
            constraint=models.UniqueConstraint(
                fields=("expediente", "empleado", "sucursal"),
                name="uniq_isn_expediente_empleado_sucursal",
            ),
        ),
    ]
