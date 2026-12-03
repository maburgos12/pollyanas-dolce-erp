from django.db import migrations, models


def preparar_naranjo(apps, schema_editor):
    alias = schema_editor.connection.alias
    Sucursal = apps.get_model('core', 'Sucursal')
    PointBranch = apps.get_model('pos_bridge', 'PointBranch')
    AuditLog = apps.get_model('core', 'AuditLog')
    candidates = Sucursal.objects.using(alias).filter(
        codigo='NARANJO', nombre='Sucursal Naranjo', activa=True,
        fecha_apertura__isnull=True, en_preparacion=False,
    ).exclude(pk__in=PointBranch.objects.using(alias).exclude(erp_branch_id=None).values('erp_branch_id'))
    for branch in candidates:
        Sucursal.objects.using(alias).filter(pk=branch.pk).update(en_preparacion=True)
        AuditLog.objects.using(alias).create(action='UPDATE', model='core.Sucursal', object_id=str(branch.pk),
            payload={'migration': '0027_sucursal_en_preparacion', 'en_preparacion': {'before': False, 'after': True}})


class Migration(migrations.Migration):
    dependencies = [('core', '0026_empleado_mes_nombre')]
    operations = [
        migrations.AddField(model_name='sucursal', name='en_preparacion',
            field=models.BooleanField(default=False, help_text='Disponible para RRHH; excluida de operación comercial hasta activar con Point y apertura real.')),
        # Revertir datos no debe modificar aperturas ni activaciones posteriores.
        migrations.RunPython(preparar_naranjo, migrations.RunPython.noop),
    ]
