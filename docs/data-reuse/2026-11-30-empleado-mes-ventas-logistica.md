# Ficha de fuentes — Empleado del mes Ventas y Logística

Fecha y ambiente: 30 de noviembre de 2026, producción, lectura PostgreSQL 16.12.

## Necesidad y unidad de análisis

Un reconocimiento por categoría y mes, una evaluación por colaborador postulado,
una elección y una entrega por reconocimiento. Identificar equipos sin duplicar
empleados, sucursales o jefaturas. El periodo previo CEDIS es independiente.

## Fuentes verificadas

| Concepto | Fuente oficial | Identificador y ámbito | Evidencia | Consumidores |
| --- | --- | --- | --- | --- |
| Personas y dependencia | RRHH, `rrhh.Empleado` | PK, departamento/origen, jefe directo, activo y tipo | 30 Ventas, 5 Logística de Ventas, 22 Producción, 3 Logística de Producción, 7 Administración, excluyendo jefaturas/dirección | RRHH, empleado del mes, bonos y asistencia |
| Jefatura y acceso | RRHH y `auth.User` | FK `jefe_directo` y `usuario_erp` | Empleados 8 Ventas, 7 Producción y 3 Administración, usuarios 4, 3 y 7 activos | Servicios de autorización y evaluaciones |
| Sucursal | `core.Sucursal`, mantenida por ERP | FK `sucursal_ref`, código estable | 10 sucursales comerciales con personal; CEDIS id 10/código CEDIS separado de Matriz id 1 | Padrón y elegibilidad Ventas |
| Función operativa | `rrhh.CatalogoFuncionOperativa` | Código/puesto/origen/destino | Envío a sucursal: origen Logística, actual Producción; repartidores: origen Logística, actual Ventas | Presentación de puesto y RRHH |
| Periodo/evaluación | `PeriodoEmpleadoMes`, `EvaluacionEmpleadoMes` | PK, mes, empleado, snapshots | Octubre y noviembre 2026 sin ganador; un borrador de Producción en noviembre | Formularios, vistas, elección y entrega |
| Trazabilidad | `core.AuditLog` | Modelo, objeto, actor | Contrato existente en servicios, sin escribir eventos | Historial |

## Alias y equivalencias

| Identificación | Estado | Evidencia y límite | Decisión |
| --- | --- | --- | --- |
| Origen Logística + actual Ventas | Confirmada para los 5 registros consultados | Todos repartidores, jefe directo 8 | Categoría Logística de Ventas |
| Origen Logística + actual Producción | Confirmada para los 3 registros consultados | Dos envío a sucursal y uno cuartos fríos, jefe directo 7 | Categoría Logística de Producción |
| Área libre = dependencia | Distinta | Hay registros con área Ventas y dependencia Producción | No usar área para agrupar |
| Matriz = CEDIS | Distinta | Sucursales id 1 y 10 | Excluir CEDIS por identidad canónica, conservar Matriz comercial |
| Cuartos fríos = función catalogada de logística | No confirmada en catálogo | Registro de empleado 39 sí tiene origen Logística/actual Producción; catálogo activo de origen Logística solo tiene dos funciones | Reutilizar adscripción vigente; no modificar catálogo |

## Procedimiento reproducible y límites

Consultas directas por `psql -X -v ON_ERROR_STOP=1` dentro del servicio DB existente;
`BEGIN READ ONLY`, `SET LOCAL statement_timeout='15s'`, consultas y `ROLLBACK`.
No se ejecutó `manage.py`, código de negocio ni escrituras productivas.

Filtros del padrón: `activo`, `tipo_personal='POLLYANA'`; grupos por
`departamento`, `departamento_origen`, `puesto_operativo`, nivel, `jefe_directo` y
`sucursal_ref_id`. Elegibles excluyen `JEFATURA` y `DIRECCION`. Cotejo de sumas:
7 + 22 + 3 + 30 + 5 = 67 colaboradores; 25 Producción y 35 Ventas incluyendo sus
respectivos equipos de Logística. Suma por sucursal de Ventas no Logística = 30.
Se consultaron cuentas de jefaturas, catálogo operativo activo, periodos y conteo
de evaluaciones por mes/departamento/estado. No se extrajeron salarios, cuentas,
documentos personales, notas de evaluación ni credenciales.

Grafo consultado de otro worktree del ERP: no devolvió símbolos suficientes para
estos servicios; no acredita el SHA actual. Se verificó el código local vigente
de modelos, catálogo, organización y empleado del mes con lecturas acotadas.

Pendiente de implementación: `inventario_fuentes_datos --term empleado --term
evaluacion --term reconocimiento --term logistica` en PostgreSQL 16 propio y
registrado. El inventario local solo acredita metadatos; no sustituye esta lectura
de cobertura productiva. Revalidar adscripciones antes de la verificación final.

## Decisión

Extender los periodos/evaluaciones existentes para los tres reconocimientos nuevos.
Reutilizar todo el padrón, sucursales, credenciales, jerarquía y auditoría. No crear
maestros paralelos ni trasladar personas entre departamentos. Preservar periodos
y evaluación anteriores y aplicar exclusión de doble candidatura por persona/mes.
El diseño asociado define reglas propuestas y gates todavía no ejecutados.
