# Conciliación de noviembre en Producido vs Vendido

Consulta: 3 de diciembre de 2026, PostgreSQL 16 productivo, sólo lectura.
Unidad: producto final y sucursal, noviembre de 2026.

## Fuentes y consumidores

| Fuente | Identidad y alcance | Decisión |
| --- | --- | --- |
| PointHistoricalInventoryClosing 9 | 30/11/2026, STOCK_HISTORY, DRAFT; 1844 de 1848 líneas | Publicación parcial explícita; cada saldo exige el lector documental existente. No promover el lote ni usar stock almacenado sin prueba independiente. |
| ConteoSucursal 405–411 | Siete sucursales; 286 líneas, 281 cantidades, cinco vacíos | Conservar originales, ronda y cantidades. Vacío no equivale a cero. |
| Excel recibido de Johana el 2/12 | INVENTARIO MENSUAL VENTAS 2026 - GENERAL.xlsx; SHA256 4c89cf8e1673f345f87700896725febc9c92fe571e90d3ebe9adb47b2d07d2d6 | Conteos del 30/11; no representa ventas. Complementar sólo Bamoa, El Túnel y Sinaloa de Leyva mediante importador histórico. |
| Eventos de importación histórica aceptados | Identidad producto/insumo, catálogo, código y celda del archivo original SHA256 68ea680f119f6682617375e466f90621d682ab3def61b0488d7d680f2d7b3159 | Reutilizar identidades únicas y verificar categoría y nombre contra ambos archivos, sin asumir que las filas no cambiaron. |

El lector mensual estricto sigue exigiendo cierres verificados. Sólo
`allow_partial=True` puede seleccionar un borrador STOCK_HISTORY cuando falta
el verificado de la fecha. Un reporte oficial en borrador no es elegible: su
lector no proporciona la misma prueba independiente. Un lote borrador mantiene
`source_complete=False`, incluso si sus filas disponibles están acreditadas.

El importador conserva el tamaño predeterminado de cuatro sucursales y la opción
histórica de siete. El tamaño explícito exige exactamente el número declarado;
mantiene permisos del actor, identidad compuesta, conflictos de conteos existentes,
transacción e idempotencia. No crea ajustes, inventario ni una segunda ronda.

## Publicación y límites

Después de CI, despliegue y validación: ejecutar primero el dry-run del importador
para las tres sucursales faltantes; aplicar y repetir sin duplicados. Reconstruir
con `rebuild_product_inventory_audit --month 2026-11 --allow-partial` y verificar
el reporte autenticado y la segunda ejecución. Los conteos sin hora se comparan
como referencia mensual, sin certificar pérdida o diferencia al instante.

La búsqueda inicial por correo no localizó noviembre de Carolina. La búsqueda
posterior en su carpeta OneDrive encontró `INVENTARIO MENSUAL PRODUCCIÓN 2026.xlsx`,
hoja `INV. PRODUCCIÓN NOVIEMBRE 2026 `, con corte explícito CEDIS 30/11/2026 y SHA256
`da3c30fb201c6c38ec07c99a69c683142501ec596e6531149b43ed97160eed47`.
Se ingresaron 69 conteos de productos con código y nombre exactos, una sola ronda,
mediante el importador oficial; segunda ejecución sin creaciones. La hoja de
producción de noviembre contiene 266 cantidades literales cero: no sustituye la
producción transaccional Point. Las identidades no acreditadas
del Excel permanecen fuera de la importación y documentadas en su recibo privado.
No declarar cerrado el mes por una publicación parcial ni sumar totales incompletos
como si cubrieran todas las sucursales. No consultar Point de nuevo por rutina.

## Identidad de merma que impedía publicar

La aceptación encontró una merma ambigua: línea 2155, CEDIS, dos alfajores,
movimiento 1734542 del 20/11/2026 16:02:52.320 UTC. El historial original 2105
acredita ese mismo movimiento para PointProduct 481; el producto 373 es una
representación de reporte oficial con el mismo nombre y código. No fusionarlos.

El lector sólo resuelve una ambigüedad si una única identidad candidata tiene
historia COMPLETE sin movimientos desconocidos y membresía original íntegra ya
validada. Para capturas canónicas sin archivo de ingreso original, exige además
importación única del origen Stock, hash de identidad canónica, cobertura mensual
validada y movimiento incluido en la lista de la captura vigente. La primera
aceptación de PR1871 detectó que el historial 2105 pertenece a esta segunda vía;
no se fabricó un recibo de ingreso ni se alteró su metadata.
Exige el movimiento exacto de merma, sucursal canónica, producto, fecha
Stock UTC, unidad y ecuación anterior menos posterior iguales a la cantidad.
Cancelaciones, evidencia ausente, contradicción o dos candidatos conservan el
bloqueo. La fecha persistida heredada no reemplaza la fecha del original.
Este enlace no cambia maestros, existencias, merma ni cobertura histórica.
