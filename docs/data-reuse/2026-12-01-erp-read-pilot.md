# Ficha de fuentes — consola privada READ

Diseño aprobado por Mauricio el 01/12/2026. Revisión inicial de producción: 01/12, 11:43 America/Mazatlan, SHA bb68364314d761dbcc5dc36358dca7a6d31559e2. Implementación arranca de e934b7c95b2cb70d185c8ed0211802ab6be49de5; no modifica fuentes ni contratos web. Los conteos siguientes son del corte diagnóstico inicial, no una consulta fresca al publicar esta ficha.

| Necesidad / unidad | Fuente oficial y autoridad | Identidad / evidencia | Reutilización y consumidores |
| --- | --- | --- | --- |
| Venta por rango/sucursal | `ventas.services.sales_read_service` y selección canónica | Fechas inclusivas e IDs ERP; $106,751.01 para 30/11, suma por sucursal y agregado de fuente coincidentes | Mismo lector usado por BI, gateway y dashboard; no duplicar selección |
| Copias de ventas | VentaAutoritativaPoint, PointSalesDailyProductFact, PointDailySale, FactVentaDiaria | Noviembre: autoritativa sin filas, tres representaciones con 10,516 filas cada una; no son ventas sumables | Lector elige por cobertura y validez, no unión de copias |
| Actor y alcance | Usuario activo, participante READ, Reportes, UserProfile y ACL | Participante vigente con READ habilitado al corte; estado se vuelve a consultar en cada ejecución | `fresh_asset_user`, `can_use_read_agent`, `can_view_reportes`, huella y resolutor existentes |
| Ubicación | `Sucursal` ERP y `PointBranch.erp_branch_id` | Dominios distintos de PK; canonicalización Point existente | El comando resuelve a ERP; el lector traduce por vínculos explícitos |
| Auditoría mensual | `ProductInventoryAuditRun` / `ProductInventoryAuditCase` | Mes + ubicación Point canónica + producto Point | `read_audit_report`, proyección actual ya consumida por producido vs vendido; no reconstruir |
| Evidencia faltante | Estados y fuentes del expediente | Noviembre incompleto sin casos; octubre 1,923 guardados, incluidos incompletos | Conservar `null`, `stale`, `partial`, fecha y alcance productivo del reporte |
| Cierre y evidencia física | Último ProductInventoryDocumentaryEvent; estados guardados | Último evento del mismo mes/ubicación/producto; physical_status separado | Cierre documental, saldo y trazabilidad no son equivalencias |
| Auditoría de acceso | `core.AuditLog` | Acción ERP_CLI_READ, actor, tipo de lectura, estado y filtros seguros | Reutilizar registro técnico; no otra bandeja de operación |

Alias: nombres o códigos coincidentes son candidatos hasta resolverlos con el catálogo. Ambigüedad se rechaza. Producto Point no equivale automáticamente a receta; cantidad agregada no prueba piezas equivalentes. Stock bajo, diferencia mensual y faltante de insumo son conceptos distintos. No hay fusiones, importadores, nuevas tablas, equivalencias aplicadas o segunda captura.

Las comprobaciones iniciales usaron `inventario_fuentes_datos --all --presence --limit 600`, PostgreSQL16 READ ONLY, conteos/rangos acotados y lecturas de servicios/vistas existentes; no se extrajeron personas. `PointInventorySnapshot` se confirmó como vista PostgreSQL: su ausencia en el inventario de tablas no demuestra fuente ausente. El inventario registró 404 modelos, 336 con presencia positiva al corte.

Las pruebas de implementación usan una base exclusiva con migraciones y fixtures sintéticos, sin datos operativos copiados. La lectura se protege con transacción READ ONLY y revalidación de permisos antes de salida; solo se escribe auditoría técnica fuera de esa transacción. El [runbook](../runbooks/erp-read-pilot.md) documenta límites de carga, paginación y estados. No se crea una API pública ni se amplía el catálogo READ del chat.

La ampliación posterior de descubrimiento, autorizada el mismo día, registra
`erp.read_sales` y `erp.read_inventory_differences` en el gateway autenticado y el
catálogo READ del chat. Reutiliza exactamente `cli_reads.read`, las fuentes y el
participante vigentes; no cambia permisos, modelos, presupuesto ni datos. La
[referencia compartida](../ai-erp/READ_PILOT_DISCOVERY.md) distingue conocimiento
del contrato de acceso efectivo y documenta la coordinación sin duplicados.
