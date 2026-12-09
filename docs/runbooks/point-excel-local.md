# Actualización de noviembre de 2026 desde Point

Esta guía describe la preparación manual de una copia. Para ejecutar desde el ERP,
usar el [ejecutor bajo demanda](../../ops/point-excel-local/README.md).

Propietario: Proyección de ventas / Mauricio. El ejecutor corre en la Mac de
gestión, donde está el archivo. Reutiliza el parser oficial de Point y el router
local. Qwen remoto revisa un resumen; no ejecuta código ni modifica archivos.

## Alcance

`scripts/point_excel_month.py` prepara el plan de sustitución del mes completo,
no suma noviembre completo al parcial existente. Admite exclusivamente la tabla
2026 de `PRODUCTOS POINT`, desde la fila 5374 hasta el final validado de la tabla
(7242 en el cierre actual), columnas AB/AC. Las fórmulas por
sucursal, otras tablas históricas y los demás meses se conservan.

Antes de ejecutarlo, un operador autorizado descarga el reporte oficial de
ventas por categoría/producto de cada sucursal, periodo 1–30 de noviembre de
2026, con el alcance de crédito confirmado. Debe comprobar los filtros visibles
en Point. Un hash acredita identidad del archivo, no que los filtros sean correctos.
No usar una exportación agregada de todas las sucursales para asignarla a cada una.

El manifiesto privado identifica la copia fuente y cada reporte:

```json
{
  "period": "2026-11",
  "amount_field": "Venta",
  "workbook_sha256": "SHA256_DEL_EXCEL",
  "reports": [{
    "branch": "MATRIZ",
    "path": "/ruta/reporte-oficial.xls",
    "sha256": "SHA256_DEL_REPORTE",
    "start_date": "2026-11-01",
    "end_date": "2026-11-30",
    "credit_scope": "all",
    "filters_verified": true
  }]
}
```

Las sucursales ausentes se conservan y se identifican como fuera del alcance;
no se certifica noviembre completo mientras falten sucursales operativas. Los
ceros o reportes vacíos requieren comprobación específica, no se infieren de ausencia.
No incluir contraseñas ni cookies. No aceptar un manifiesto escrito por un modelo
como comprobación de filtros o de identidad.
`amount_field` debe confirmar la base monetaria ya usada por el archivo: `Venta`
o `Venta_neta`. No inferirla del nombre del encabezado ni cambiarla entre meses.

Desde el worktree vigente, con las dependencias Python existentes:

```bash
python scripts/point_excel_month.py --workbook /ruta/fuente.xlsx \
  --manifest /ruta/manifiesto.json --output-dir /ruta/resultado-nuevo
```

La ejecución por defecto sólo crea el plan y su evidencia. `--write-copy` produce
una copia para revisión, nunca sobrescribe la fuente. `--local-review` envía
únicamente un resumen saneado de controles al contrato `summary` existente; su
UUID estable y el recibo conservan deduplicación. No esperar otra inferencia si el
router ya devolvió un trabajo pendiente/bloqueado, ni crear UUID nuevos.

## Controles y publicación

- Coincidencia exacta sucursal + código + nombre + categoría, la identidad ya
  documentada en el Excel; sin aproximaciones ni equivalencias nuevas. Un mismo
  código puede pertenecer a productos distintos: no se fusionan por código solo.
- Archivo fuente y reportes con SHA256 fijados; importes finitos y decimales exactos.
- Total de detalle redondeado al final igual al total de venta del reporte; identidades repetidas,
  ausentes del catálogo o sin fila de destino impiden crear la copia.
- Se sustituye el mes; productos del catálogo ausentes del reporte completo se
  llevan a cero sólo dentro de la sucursal incluida.
- La copia conserva las partes ZIP ajenas a la tabla fuente y solicita recálculo
  completo. Se comprueban los valores escritos al reabrirla y se conserva el original.

La copia queda **pendiente de recálculo y cotejo nativo en Excel**. Abrirla, recalcular,
guardar y comprobar que los totales por sucursal y el general coincidan con los
reportes Point y que no haya errores de fórmulas. El comentario Qwen no autoriza
publicación ni sustituye estos controles. Publicar sobre el original requiere el
flujo operativo de propietario único, respaldo y cotejo de consumidores; esta
herramienta no lo automatiza ni libera dinero.

## Fuente compartida y recursos

No hay nuevos modelos, migraciones, tareas periódicas, credenciales ni acceso de
shell para los modelos. El parser mantiene los métodos públicos y admite lectura
sin inicializar configuración de login. No se llama a `fetch_report`, backfill ni
`manage.py` desde este ejecutor. Conector ERP sin sesión y fuente Point sin login
siguen siendo bloqueos de acceso, no permisos para usar un actor administrativo.
