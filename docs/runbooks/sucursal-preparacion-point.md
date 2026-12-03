# Preparar una sucursal y conectar Point sin afectar las demás

## Estado de preparación

La sucursal se registra una sola vez en `core.Sucursal`. `activa=True` permite
asignar personal y usar el catálogo administrativo; `en_preparacion=True` la
mantiene fuera de las obligaciones comerciales de cierre, pronóstico y comparación.
RRHH conserva su relación `Empleado.sucursal_ref`; no se crea otra base ni otro
expediente para la futura conexión con Point.

Preparar primero en dry-run y revisar el recibo:

```bash
python manage.py preparar_sucursal_point --codigo NARANJO --nombre 'Sucursal Naranjo'
python manage.py preparar_sucursal_point --codigo NARANJO --nombre 'Sucursal Naranjo' --apply
```

Ejecutar en el ERP autorizado con PostgreSQL y siguiendo el procedimiento operativo.
El comando es idempotente. Una sucursal ya operativa no se vuelve a poner en
preparación mediante este flujo. El estado de preparación se consulta en el
administrador; su activación se hace mediante el comando validado, no desmarcando
libremente una casilla.

### Ceros y datos reales

Sin movimientos, el saldo inicial de preparación es cero. Ese punto de partida
no representa una venta cobrada, un ticket emitido, una existencia física contada
ni un cierre acreditado por Point. No insertar filas artificiales en estas fuentes
para completar indicadores. Las sucursales operativas conservan sus datos y
exigencias de evidencia.

Las personas, capacitación, gastos y nómina que se registren realmente en Naranjo
permanecen como datos reales de esa sucursal. Preparación no autoriza ponerlos en
cero, excluirlos del costo de la empresa ni trasladarlos a otra sucursal.

## Cuando Naranjo aparezca en Point

1. Registrar en Point la sucursal y comprobar su identidad, nombre, ubicación y
   licencia con la evidencia del alta. Obtener su `external_id` real. No sustituirlo
   por el ID del ERP, un identificador supuesto o la licencia de otra sucursal.
2. Usar el descubrimiento/importación existente de Point. El resolvedor acepta
   Naranjo o Sucursal Naranjo y debe enlazarse al registro NARANJO existente.
   Verificar `PointBranch.erp_branch_id` y el estado ACTIVE; detectar cualquier
   ambigüedad antes de aplicar. Descubrirla no inicia por sí solo su operación.
3. Confirmar el día real de apertura. Ejecutar primero sin `--apply`:

   ```bash
   python manage.py preparar_sucursal_point --codigo NARANJO --activar \
     --point-id "$POINT_EXTERNAL_ID_REAL" --fecha-apertura "$FECHA_APERTURA_REAL"
   ```

   Las variables deben contener exclusivamente los datos verificados de ese alta.
   Revisar que no haya otro vínculo Point incompatible en ninguno de los sentidos.
4. Aplicar el mismo comando con `--apply`. Conservar su recibo y auditoría. Debe
   mantener el ID de Sucursal y sus asignaciones de personal, registrar apertura
   y quitar preparación. Un reintento idéntico no duplica la sucursal ni modifica
   la fecha económica.
5. Desde la apertura, utilizar los mismos capturadores de ventas oficiales,
   indicadores, inventario y cierre que las demás sucursales. Validar un corte real,
   sus importes y tickets contra Point; un reporte descargado, una venta, un cero
   confirmado y un cierre completo son evidencias diferentes.

## Comprobaciones de aceptación

| Consumidor | Durante preparación | Después de apertura y activación |
| --- | --- | --- |
| RRHH / asignación | Naranjo disponible; mismo ID | Conserva personas e historial |
| Cierre de ventas | No exige ventas ni tickets de Naranjo | Exige evidencia real desde apertura |
| Comparativo histórico | Mantiene el cierre de las sucursales existentes | No exige Naranjo antes de apertura |
| Pronóstico y proyección | No aporta una sucursal sin operación a los denominadores | Usa la selección comercial y sus datos reales |
| Benchmark de inversión | No usa preparación como comparable operativo, ni por selección explícita | Puede compararse con evidencia real disponible |
| Red de inventario Point | Naranjo fuera de obligaciones de operación | Entra en la red existente desde apertura |
| Costos, nómina y presupuestos | Conservan capturas reales y asignaciones | Conservan las mismas fuentes |

Si un intervalo de pronóstico comienza antes de la apertura, iniciar el cálculo
de Naranjo desde su fecha real; no atribuirle una operación anterior para completar
el intervalo. La cohorte de sucursales maduras conserva su definición vigente.

Verificar asimismo que CEDIS conserve el tratamiento especial que ya tiene en
cierre de inventario. No convertir todas las ubicaciones vinculadas a Point en
sucursales comerciales ni cambiar exclusiones de almacenes.

## Recuperación y seguimiento

Ante un vínculo ambiguo, Point inactivo o fecha no confirmada, conservar preparación
y corregir la identificación mediante el flujo autorizado. No inventar ceros ni
fecha de apertura para liberar el cierre. Una sucursal ya activada requiere revisión
operativa antes de cambiar su apertura; no reescribir su historia silenciosamente.

Para Naranjo, la verificación inicial debe acreditar el cierre del 2 de diciembre
de 2026 y la permanencia de su registro administrativo. La conexión real con Point
queda pendiente del alta externa; las pruebas locales del resolvedor no la sustituyen.
