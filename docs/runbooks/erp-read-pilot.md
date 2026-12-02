# Piloto privado `erp_read`

Dos consultas de solo lectura de negocio, desde el entorno administrativo de Django existente. Requiere PostgreSQL 16, `AI_AGENT_READ_ENABLED` y el participante `AI_AGENT_PILOT_USER_ID` ya configurados, usuario activo y acceso vigente a Reportes. No añade usuarios, permisos, API pública, tareas periódicas ni proveedor de IA.

El [descubrimiento entre agentes](../ai-erp/READ_PILOT_DISCOVERY.md) reutiliza este
mismo servicio por el gateway autenticado existente y `knowledge.discover` del
chat READ. Sus claves son `erp.read_sales` y `erp.read_inventory_differences`.
El manifiesto informa disponibilidad sin otorgarla; no aceptar un actor enviado
por el consumidor HTTP. La CLI administrativa conserva el contrato siguiente.

`--actor` es el username usado para aplicar los permisos y registrar la auditoría dentro de una sesión administrativa que ya tiene acceso a Django; no es un mecanismo de autenticación remoto. No entregar acceso al shell o a `manage.py` para conceder este piloto. No cambiar flags o participantes para sortear una denegación.

## Uso

Desde el entorno configurado del ERP, con el username real del participante:

```bash
python manage.py erp_read sales --actor USUARIO --from 2026-11-30 --to 2026-11-30 --branch MATRIZ --json
python manage.py erp_read inventory-differences --actor USUARIO --month 2026-10 --branch MATRIZ --limit 20 --page 1 --json
```

Sustituir `USUARIO` por el username autorizado. En producción se utiliza el comando dentro del servicio web existente, sin copiar credenciales ni ejecutar desde un checkout sin configurar:

```bash
docker compose -f /opt/pastelerias-erp/docker-compose.yml exec -T web python manage.py erp_read sales --actor USUARIO --from 2026-11-30 --to 2026-11-30 --json
```

Los ejemplos no autorizan un despliegue. La disponibilidad del comando depende de la revisión instalada.

`--branch` usa el resolutor exacto existente: se recomienda el código ERP canónico. No acepta un PK de Point como PK ERP, no hace coincidencias parciales y rechaza ambigüedades. Omitirlo conserva la sucursal impuesta al actor; un actor de alcance global puede consultar el conjunto autorizado. Un perfil de captura sin sucursal se rechaza.

Ventas exige fechas ISO inclusivas y un máximo de 366 días. Inventario exige mes `YYYY-MM`, `--limit` entre 1 y 100 y página positiva hasta 100000. JSON es el formato predeterminado; `--json` permite indicarlo explícitamente. Flags desconocidos, SQL, opciones de escritura, fechas inválidas y consultas no registradas se rechazan con salida distinta de cero. Los errores no imprimen un JSON parcial exitoso.

## Respuesta y confianza

La envoltura contiene `mode=READ`, `as_of`, zona horaria, filtros, alcance y `data_is_authority=false`. Una consulta es un consumidor de la evidencia existente, no su autoridad.

### Ventas

Reutiliza `SalesArguments`, permisos de Reportes, resolución de sucursal y selección canónica `prefer_complete`. Importes y cantidades son cadenas decimales, sin nuevas sumas float. `source`, `source_detail`, `coverage_accepted`, `coverage_reason`, días/sucursales cubiertos y contexto operativo se conservan. El desglose no publica conteos de tickets de relleno.

- `no_data`: fuente ausente; importe y cantidad desconocidos permanecen `null`.
- `source_mismatch`: resumen y desglose no certifican la misma selección/suma.
- `ok`: los lectores certifican la misma selección y la suma por sucursal coincide; esto no acredita conciliación con un reporte externo ni cierre contable.

`total_tickets` es `null`; no calcular ticket promedio con ceros de relleno. Una suma de cantidades no acredita que presentaciones distintas sean piezas equivalentes.

`coverage_accepted` conserva el criterio del lector: acepta la selección de fuente, no demuestra que cada día o sucursal solicitados tenga datos. Cotejar `coverage_days` y `coverage_branches` con el periodo y alcance; no interpretar `ok` como cierre completo.

### Inventario

Consume `read_audit_report`, no ejecuta materializadores ni contacta Point. Conserva el alcance productivo de ese reporte: no equivale a inventario integral de reventa/insumos. Incluye casos conciliados, pendientes y de fuente incompleta, para preservar su contexto. `counts` corresponde al mes/alcance del reporte, no a la página.

Cada renglón identifica caso, producto, ubicación Point y vínculo ERP. `opening`, `closing`, `calculated`, `difference`, `status` y `traceability_status` provienen del lector actual; `movement_status`, `physical_status` y `point_closing_status` conservan estados guardados. `documentary_status` identifica el último evento documental por mes/ubicación/producto; no cambia el saldo ni la aprobación del expediente. Las cantidades desconocidas se conservan como `null`.

`run` informa la corrida y fechas; `stale`, `partial` y `updated_at` distinguen lectura nueva de reconstrucción previa. `unavailable` indica que no existe corrida; `source_incomplete` indica evidencia incompleta/obsoleta/parcial; `no_data` no afirma conciliación. Una diferencia cero puede mantener trazabilidad pendiente, y un cierre documental no prueba conteo físico.

Las páginas se ordenan por ID de caso y contienen `total`, `page`, `limit`, `truncated` y `next_page`. Cada invocación tiene su propia captura consistente; si cambian las corridas entre páginas, volver a consultar y revisar sus metadatos. No se ofrece una exportación congelada entre varias invocaciones. **El límite acota salida, no trabajo de base:** el lector existente procesa el mes completo. Comenzar con un mes/sucursal y medir antes de ampliar carga.

## Protección y auditoría

La lectura de fuentes se ejecuta en una transacción PostgreSQL `REPEATABLE READ, READ ONLY`, timeout de sentencia 15 segundos y de candado 1.5 segundos. Se rechaza una invocación dentro de una transacción previa para no debilitar esa frontera. Una escritura accidental del lector hace fallar la consulta.

Antes de publicar el resultado se recargan actor/permisos y se coteja la huella fuera de la captura de datos; un cambio concurrente observado de acceso rechaza la salida. Se conserva auditoría técnica `ERP_CLI_READ`, con estado y filtros/alcance de éxito, sin copiar datos consultados, errores SQL, credenciales o texto de entrada desconocida. Los lectores existentes pueden utilizar su caché técnica; no se alteran datos operativos.

No sincroniza Point, activa tareas, reintenta trabajos, reconstruye auditorías, envía mensajes, cambia precios, cierra expedientes ni corrige ventas o inventario. No invoca el chat ni realiza inferencia pagada/local.

## Pruebas y operación

`orquestacion.tests_cli_reads` cubre fuentes sintéticas PostgreSQL, precisión, ausencia/cobertura, permisos y revocación concurrente, separación de IDs, estados de inventario, paginación, auditoría y protección de escritura. Ejecutar además consumidores existentes y los gates de [validación del ERP](../agents/validation.md). No usar producción como base de pruebas ni retirar permisos reales para probar revocación.

Una denegación requiere revisar el actor/contrato existente, no ampliar permisos. Un mes incompleto se entrega a su flujo de fuentes; este comando no lo repara ni presume que la ausencia prueba pérdida. La adopción del piloto no activa las demás oportunidades del catálogo.
