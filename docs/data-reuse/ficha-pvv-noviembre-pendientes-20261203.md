# Noviembre: pendientes e identidad comercial

Consulta productiva de sólo lectura, 3 diciembre 2026. Unidad: producto/sucursal/mes.
Continuidad: PR1870–1872; tarea nueva `pvv-noviembre-pendientes-20261203`.

| Fuente | Clave y evidencia | Decisión / consumidores |
| --- | --- | --- |
| PointDailySale oficial | SKU 11203 / 0131, endpoint PrintReportes 3, raw POINT_OFFICIAL_REPORT | Resolver sólo en lector hacia PK Point 383 / 131. Autorización DG de corregir ambas identidades en noviembre. Preservar ventas y ambos maestros. |
| PointProduct y catálogo guardado | 364/622 SKU11203; 373/481 SKU0131; pares únicos, dominio producto, recetas266/166 fabricadas | Coincidencia exacta acotada desde noviembre; colisión adicional o cambio de fuente falla cerrado. |
| Historial canónico y cierres | Cuatro cierres ausentes; diez aperturas Alfajores no incluidas en manifiesto anterior | Verificar prueba canónica original antes de suplementar; nunca copiar el saldo del extremo contrario. |
| Cuatro originales Point nuevos | Imports830/51/144/755: respuestas500, duplicados exactos archivados, ingreso oficial dos veces sin HTTP ni cambios en segunda | Cierres51/755 continuos;830/144 saltos internos −3/+3, cortes finales31/8 acreditados por vecinos originales. Conservar salto y originales; no promover continuidad. |
| Auditoría guardada | Siete casos El Túnel con COMPLETE/unknown0/remanente0, ventas comerciales distintas de Stock | Mostrar ecuaciones documentadas y diferencias; mantener incidencia documental y aprobaciones sin alterarlas. |
| Decoración Halloween | Nueve pares SKU24564 / PK1066; GET original get_producto_byID 3dic20:55UTC: Servicio=true, Produccion=false, Reducir_nventa=false | Cargo de servicio, no producto fabricado. Exclusión histórica exacta de noviembre; no inferir por nombre o categoría Bollo. Fuente SHA256 8f1c44b20d207f297220f07a5f03389c7c845968d48e3bbc57a7e44dd2aaee19. |

Evidencia privada: `.codex-task-artifacts/pvv-noviembre-pendientes-20261203` (diagnóstico36 filas, fuentes e identidades originales). No nuevas tablas, maestros, migraciones ni importadores. Consumidores: traza mensual, materializador, reporte HTML/JSON/exportaciones, detalle de evidencia, cierre documental. Probar conflictos, fecha/fuente, originales intactos, idempotencia y pantalla autenticada. PostgreSQL16 propio puerto55640; ningún recurso de la tarea anterior se reutiliza.
