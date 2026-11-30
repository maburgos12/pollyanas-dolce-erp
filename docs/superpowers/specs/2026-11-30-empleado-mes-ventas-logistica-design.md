# Empleado del mes: Ventas y dos equipos de Logística

## Solicitud y decisiones confirmadas

Mauricio solicita incorporar Ventas con un ganador mensual entre todas las
sucursales comerciales, excluyendo CEDIS. Confirma dos reconocimientos adicionales:
Logística de Ventas y Logística de Producción. Solicita comprobar en el ERP la
distribución correcta. No se solicita cambiar el organigrama ni asignar personal.

## Distribución comprobada

Lectura de producción del 30 de noviembre de 2026, PostgreSQL 16.12, transacción
`BEGIN READ ONLY`, timeout de 15 segundos y `ROLLBACK`. Identidades por PK de
`rrhh.Empleado`; sucursales por FK a `core.Sucursal`; responsables por
`jefe_directo` y `usuario_erp`, sin inferirlos del texto de área o sucursal.

| Grupo | Registros activos de Pollyana, sin jefatura/dirección | Jefatura vinculada |
| --- | --- | --- |
| Ventas, sin Logística | 30: cajas, auxiliar de cajas y call center, en 10 sucursales comerciales | Johana, empleado 8, usuario 4 activo |
| Logística de Ventas | 5 repartidores | Johana, empleado 8, usuario 4 activo |
| Logística de Producción | 3: dos de envío a sucursales y uno de cuartos fríos | Carolina, empleado 7, usuario 3 activo |
| Producción, sin Logística | 22 | Carolina, empleado 7, usuario 3 activo |
| Administración | 7 | Yesenia, empleado 3, usuario 7 activo |

Logística se identifica por `departamento_origen=LOGISTICA`; su dependencia actual
por `departamento=VENTAS` o `PRODUCCION`. La relación de jefe directo confirma ambos
equipos. El área libre es inconsistente en algunos registros y no define categoría.
Cuartos fríos pertenece a Logística de Producción según el registro vigente aunque
no aparezca en las dos funciones logísticas del catálogo operativo consultado.
No corregir ese catálogo ni excluir al colaborador por esa diferencia.

Sucursales comerciales con personal de Ventas: Matriz 9; Payán 2; Colosio 2;
El Túnel 2; Guamúchil 3; Plaza Las Glorias 2; Leyva 3; Plaza Nío 1; Bamoa 3;
Sinaloa de Leyva 3. Total 30. CEDIS es la sucursal 10, código `CEDIS`, y tiene cero
colaboradores de este grupo. Matriz y CEDIS son registros distintos.

## Diseño aprobado para implementar

Extender el módulo existente de RRHH, sin crear otro padrón ni otra aplicación.
Cuatro reconocimientos mensuales independientes:

1. CEDIS: conservar el reconocimiento conjunto de Producción y Administración.
   En periodos nuevos, separar a las personas de origen Logística.
2. Ventas: un único ganador para todas las sucursales comerciales; sin CEDIS ni
   personas que correspondan al reconocimiento de Logística de Ventas.
3. Logística de Ventas: un ganador entre los repartidores de ese equipo.
4. Logística de Producción: un ganador entre envío a sucursales, cuartos fríos y
   los demás colaboradores que RRHH registre con ese origen y dependencia.

Reutilizar jefaturas activas y cuentas vinculadas, 14 criterios, escala 1 a 5,
máximo 70, borradores, envío, devolución, justificación, premio y entrega.
Mantener dos postulaciones por jefatura y reconocimiento: cuatro en CEDIS
(dos de Producción y dos de Administración), dos en cada reconocimiento nuevo.
RRHH elige un ganador recomendado por reconocimiento; DG conserva consulta.
Cada categoría tiene su periodo, cierre, premio y entrega independientes.

Un colaborador no podrá estar postulado en dos reconocimientos del mismo mes,
incluidos los periodos anteriores. La exclusión y validación serán del servidor
y resistentes a postulaciones concurrentes; no bastará filtrar el formulario.

## Compatibilidad y permisos

Producción tiene dos periodos existentes, octubre y noviembre de 2026, sin ganador;
noviembre contiene una evaluación de Producción en borrador. Conservar periodos,
evaluación, mes, responsables, snapshots, calificaciones y auditoría. No cambiar
retroactivamente sus reglas, ni abrir periodos o registrar candidatos reales como
parte de las pruebas. Permitir periodos nuevos de los reconocimientos solicitados
sin colisionar con el periodo CEDIS del mismo mes.

Preservar acceso de RRHH y DG y limitar cada evaluador a sus equipos y categorías.
No otorgar acceso global a Ventas. Resolver categorías con claves estables y el
padrón de RRHH; sucursal por FK y código canónico, nunca por coincidencia del nombre.
Revalidar activo, tipo de personal, dependencia y jefatura al postular; conservar
snapshot para que una reasignación posterior no reescriba una evaluación.

No generar pagos, descansos, bonos, cambios de nómina, cambios de organigrama ni
mensajes externos. Premio y entrega conservan su registro documental existente.

## Superficies y validación requerida

Modelos/migración aditiva, servicios, formularios, vistas, plantillas, navegación
si corresponde y pruebas HTTP/de servicio de empleado del mes. Revisar también
lectores del periodo y autorizaciones en `core`. Mantener Django y componentes
existentes; ninguna dependencia nueva.

Probar migración con periodos históricos y evaluación existente; unicidad por
mes/categoría; aislamiento entre equipos; exclusión de CEDIS y de doble candidatura;
inclusión de cuartos fríos; responsables por RRHH; límites de postulaciones;
concurrencia; flujo de evaluación, elección, premio y entrega por categoría.
PostgreSQL 16 propio registrado, `check`, migraciones y pruebas afectadas;
navegador real de escritorio y WebKit móvil con datos ficticios. Segunda lectura
OCR delegada por los cambios de alcance de datos y concurrencia. PR borrador,
CI `test` del SHA vigente, integración y despliegue según autorización aplicable,
lectura del consumidor real y cierre de recursos propios.

## Estado de implementación

Mauricio aprobó el diagrama de cuatro reconocimientos con «correcto».
Implementación en rama propia: categorías, evaluadores, separación y exclusión
mensual de candidaturas; migración aditiva preserva alcance de periodos previos.
Pruebas locales de servicio/HTTP/concurrencia/migración y contrato de acciones:
39 casos aprobados; PWA y presentación compartida: 15 casos aprobados.
PostgreSQL 16 propio, sin modificaciones del padrón ni datos operativos.
Revisión, navegador, CI e integración se registran en la evidencia de la tarea;
no se presenta esta especificación como recibo de despliegue.
