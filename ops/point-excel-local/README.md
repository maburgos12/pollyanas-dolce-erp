# Ejecutor local Point → Excel bajo demanda

El ERP crea un trabajo sólo por petición expresa del usuario para noviembre de
2026. El LaunchAgent consulta cada 60 segundos; consultar no crea trabajos ni
elige períodos. Qwen puede resumir evidencia; no recibe credenciales, comandos,
permisos de escritura ni capacidad de decidir equivalencias.

Perfil único: `ventas2026`, archivo local exacto
`~/Library/CloudStorage/OneDrive-Personal 2/Presupuesto 2026/PROYECCIÓN VENTAS 2026 AUTORIZADA.xlsx`.
Diez sucursales y reporte Point agregado del 1 al 30 de noviembre, crédito completo,
campo Venta. Los reportes oficiales son obtenidos por el ERP, con actor y permisos
vigentes; el Mac recibe datos verificados mediante SSH saliente con clave propia y
comando forzado `point_excel_job`. No se reutiliza una clave administrativa.

El ERP conserva los XLS bajo `raw_exports_dir/point_excel_jobs/UUID`, dentro del
almacenamiento existente de exportaciones Point. Cada hoja debe identificar la
misma sucursal y período; los encabezados repetidos entre hojas son válidos.

## Preparación e instalación

La instalación requiere aprobación operativa y permisos Automation de macOS para
Excel. El instalador no concede permisos, no crea claves y no instala paquetes.
Utilizar un checkout estable y Python existente con las dependencias del ERP.
Crear configuración privada 0600 fuera de Git con estas claves:

```json
{
  "workbook": "/ruta/absoluta/al/archivo/autorizado.xlsx",
  "state_dir": "/ruta/privada/point-excel-demand",
  "ssh_config": "/ruta/privada/ssh_config"
}
```

La configuración SSH debe definir exclusivamente el alias `erp-point-excel`, clave
propia limitada, host conocido verificado y usuario destino aprobado. El servidor
limita `claim`, `reports`, `authorize`, `finish` sin shell libre. No guardar secretos
en este documento. Revisar primero la salida sin `--apply`:

```sh
python ops/point-excel-local/install.py --config /ruta/privada/config.json --python /ruta/venv/bin/python
```

Con autorización, repetir con `--apply`. El recurso instalado es
`com.pollyanas.point-excel-demand`, bajo el usuario de gestión. El propietario es la
tarea Point→Excel bajo demanda; conservar mientras esté operativo. El retiro usa
`launchctl bootout gui/UID /ruta/al/plist` y elimina sólo su plist tras comprobar
propiedad. Conservar recibos y respaldos; nunca limpiar por antigüedad.

## Seguridad del guardado y recuperación

El worker cierra únicamente el archivo autorizado si ya está guardado; bloquea
cambios pendientes. Crea respaldo privado verificado, parchea sólo AB/AC de la
tabla noviembre, abre/recalcula/guarda/cierra una copia mediante AppleScript fijo,
compara todas las fórmulas/capturas y coteja cantidad e ingreso por sucursal y
GENERAL. Nunca actualiza vínculos ni envía código del modelo a Excel. Nombres,
códigos y rubros deben coincidir exactamente; productos desconocidos bloquean.

Tras cotejar la copia solicita `authorize` al ERP y valida vigencia antes de
publicar mediante archivo temporal y sustitución, con doble comprobación de hash
contra escritura concurrente. Un cierre ya completo deja el original byte a byte.
Los centavos se redondean al sumar el detalle, nunca sumando totales redondeados de
sucursal; una diferencia de presentación no se transforma en venta ficticia.

`pending.json` conserva trabajo/lease o recibo pendiente con modo privado. Si existe
recibo, reenvía exactamente el mismo `finish`; nunca pide un UUID nuevo. Una
interrupción previa requiere revisar `PUBLICACION-INTENTO.json`, hashes del original,
respaldo y candidato y estado ERP; no borrar pending ni restaurar automáticamente.
Un fallo posterior a sustitución puede haber publicado: comparar hashes antes de
reintentar y entregar la conciliación al responsable. No sobrescribir cambios del
usuario ni afirmar sincronización de OneDrive basándose sólo en guardado local.

## Validación

```sh
python -W ignore -m unittest scripts.test_point_excel_month scripts.test_point_excel_worker -q
```

La prueba real utiliza una copia privada explícita y reportes oficiales; el
recálculo nativo y cotejo de esa copia no certifican publicación de la fuente ni
recepción en OneDrive. Para aceptación operativa registrar tarea ERP, actor,
período, hashes Point/antes/después/respaldo, controles y recibo final del ERP.
No hay contenedores ni bases temporales de este ejecutor.

## Archivo de trabajo y permiso persistente

El único candidato operativo es `state_dir/REVISION-NOVIEMBRE-2026.xlsx`. Durante
setup, conceder acceso sólo a ese archivo por el diálogo de Excel y probar dos
ciclos sin intervención. Cada corrida conserva el candidato anterior y el nuevo
recalculado en su UUID privado. El contenido se escribe manteniendo el inode del
archivo seleccionado; se rechazan enlaces simbólicos y permisos abiertos. No
conceder acceso a carpetas ni escribir en el contenedor de Excel. Un diálogo nuevo
bloquea la operación autónoma hasta resolver su causa.
