# Ficha de fuentes — preparación de Naranjo

Fecha de consulta: 3 de diciembre de 2026. Ambiente: producción PostgreSQL 16;
implementación probada por separado sobre PostgreSQL 16 local de la tarea.

## Necesidad y unidad de análisis

Preparar una sucursal para personal y capacitación antes de tener Point. Una fila
de `Sucursal` representa la misma unidad administrativa antes y después de abrir;
un vínculo Point es una identidad externa, no otra sucursal ni otra base de personal.

## Fuentes candidatas y decisión

| Concepto | Modelo / tabla | Fuente oficial y clave | Evidencia / consumidores |
| --- | --- | --- | --- |
| Sucursal | `core.Sucursal` / `core_sucursal` | Catálogo ERP; PK y código únicos | NARANJO ya existe; reutilizar sin duplicar. RRHH, reportes, inventario y logística |
| Estado comercial | `Sucursal.en_preparacion`, `activa`, `fecha_apertura` | Catálogo ERP; estado y fecha de negocio | Extensión mínima que separa preparación de obligación comercial; no inferir apertura por nombre o por mera aparición en Point |
| Personas | `rrhh.Empleado` / `rrhh_empleado` | RRHH; `sucursal_ref_id` | Selector y resolución del formulario utilizan sucursales activas; preparación debe conservar este contrato |
| Identidad Point | `pos_bridge.PointBranch` / `pos_bridge_branches` | Point; `external_id` único; FK `erp_branch_id` | No existe Naranjo en Point en la consulta. Reutilizar el resolvedor existente y validar el vínculo real al activar |
| Ventas y tickets | Fuentes Point y `reportes.FactVentaDiaria` | Capturas y evidencias de cierre existentes | No crear cero sintético para una sucursal en preparación; no alterar filas del resto |
| Cierre compartido | `reportes.closed_sales` y `_required_daily_sales_branches` | Evidencia real más alcance comercial por fecha | Causa del incidente: Naranjo activa sin apertura entraba como operativa incluso en días anteriores |

Inventario automatizado `inventario_fuentes_datos --term sucursal` ejecutado en
transacción READ ONLY sobre PostgreSQL, seguido de consultas acotadas y lectura
del código efectivo. Los candidatos léxicos se verificaron contra las relaciones
reales; no se fusionaron identidades por similitud del nombre.

## Alias y equivalencias

| Identidades | Estado | Regla |
| --- | --- | --- |
| NARANJO / Sucursal Naranjo en ERP | Confirmada | Registro canónico existente, creado por la solicitud de este chat |
| Naranjo / Sucursal Naranjo como texto de entrada | Resolvedor comprobado | Resuelve al registro ERP existente; no acredita identidad externa ni actividad |
| Futuro `external_id` Point | No disponible aún | Validar alta real, estado y ausencia de conflicto; conservar el mismo FK ERP |

## Consumidores y preservación

Cambiar el predicado comercial común alcanza los cierres y sus obligaciones por
fecha. Los consumidores que utilizaban sólo `activa` para contar sucursales
comerciales —pronósticos, proyecciones y benchmark— requieren comprobar también
preparación. RRHH, presupuestos y costos reales mantienen su selección administrativa.
La lista de red Point añade únicamente NARANJO; no incorpora almacenes ni cambia
la cohorte madura. La activación no mueve personal ni recrea saldos.

## Riesgos y evidencia

La auditoría de alta previa es 50773; el registro Naranjo es 19. Su creación
activa y sin fecha hizo que el cierre exigiera una sucursal sin fuente Point.
El diagnóstico de sólo lectura encontró Naranjo como único faltante del cierre
del 2 de diciembre; la evidencia de ventas existente permanecía guardada.

Los recibos operativos, tiempos, pruebas, revisiones y validación del despliegue se
conservan fuera del repositorio en el directorio de evidencia de la tarea. Esta
ficha describe fuentes y contrato; no acredita por sí sola un despliegue ni una
conexión externa futura.
