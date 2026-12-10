# Contrato de validación y medición

Estándar adoptado: 2026-11-27.1. Clasificar el efecto real de la tarea conforme
al AGENTS raíz y seguir el ciclo de trabajo. Una captura operativa no exige
cambiar la aplicación; documentación no requiere una base local.

Para código de aplicación, el procedimiento local mantiene PostgreSQL 16 aislado,
`python manage.py check`, migraciones consistentes y pruebas del módulo y sus
consumidores. CI es el consumidor de los cambios de herramientas de validación;
no requieren desplegar ni reiniciar la aplicación por sí solos.

## Gates reales

La fuente ejecutable es `.github/workflows/ci.yml`: Python 3.12, PostgreSQL 16 y
Redis 7 en la prueba específica de recuperación. `checks` conserva comprobaciones
Django, migraciones, contratos de respaldos/ciclo de trabajo y service worker real.
`recipe-recovery` prueba recuperación de la cola de recetas y de carga Point.
La prueba `scripts/verify_logistica_point_recovery.py` usa PostgreSQL, Redis y
Celery prefork reales: retiene el candado Point, exige que el worker termine warm
en menos de 15 segundos, coteja identidad y vencimiento de la solicitud en el
broker y verifica su reanudación y validación de contexto con otro worker.
Usa una ruta sintética sin actor; no consulta Point ni guarda capturas/entregas
operativas. Conserva logs y resultado como artefacto `point-worker-recovery`.
Su fallo bloquea `recipe-recovery`, el check obligatorio `test` y, por tanto,
la integración/publicación por Software Factory. No se permite omitirla o aceptar
un resultado de otro SHA. Esto cubre la regresión de candado durante el relevo;
no sustituye la verificación operativa con Point real después de una corrección.
Seis jobs `suite` descubren
la suite completa, sin etiquetas ni filtros. El gate obligatorio `test` exige que
todos terminen correctamente y coteja los inventarios completos: ni una prueba
omitida, duplicada ni un perfil distinto entre shards permite aprobarlo.

La suite incluye `logistica.tests_carga_point_cola.EdicionDuranteCargaPointTests`
y la contención PostgreSQL de `CargaPointContencionTests`: durante una solicitud
ERP o app no se permite eliminar CEDIS, agregar/reordenar paradas ni cambiar la
planeación. Se exige completar el primer intento y capturar carga disponible
conservando capturas y entregas previas; solicitudes terminadas o vencidas no
congelan la planeación. Estas regresiones forman parte del mismo gate `test`.

Los seis grupos usan seis runners y bases PostgreSQL independientes, sin compartir
estado mutable. El perfil y cada clase completa se conservan; el gate exige los
seis manifiestos. El mayor paralelismo se acepta sólo con ahorro total medido y
requiere vigilar la cola cuando coincidan varios PR. No cambia recursos productivos.

## Reparto medido

`scripts/ci_class_durations.json` contiene duraciones observadas de clases completas,
incluyendo fixtures y limpieza Django, junto con SHA y ejecuciones de origen.
El runner conserva el orden Django y mantiene cada clase dentro de un solo job.
Distribuye primero las clases más costosas al job de menor duración acumulada.
Las clases nuevas se descubren automáticamente y usan su número de casos como
peso provisional; nunca se excluyen por no figurar en el perfil.

El perfil no sustituye pruebas ni es una lista de descubrimiento. El manifiesto
registra su hash, los IDs descubiertos/asignados, resultados y tiempos de cada
clase y caso. Los errores de fixtures conservan el resultado original de unittest.
Un perfil corrupto falla; no activa un bypass. No se comparten bases entre jobs.

El despacho manual permite `partition=count` para repetir el reparto anterior o
`partition=duration` para el medido, sobre el mismo SHA. Ambos ejecutan todos los
gates. Registrar cola, instalación, preparación de base, pruebas y duración total;
comparar varias ejecuciones con igual inventario y condiciones. Actualizar pesos
sólo con evidencia y revisión. No atribuir ahorro a la instrumentación por sí sola.

Los artefactos de tarea guardan comandos, SHA, resultados, tiempos comparables y
recursos temporales. El cierre y respaldo local siguen el procedimiento obligatorio;
los servicios efímeros de GitHub no son los de producción.

## Pruebas de esquema histórico

Las pruebas de migraciones de Compras, Activos, Inventario, Logística y Empleado
del mes usan `scripts.migration_test_executor.MigrationTestExecutor`. Delega la
reversa real en Django y, sólo tras completarla, descarta la caché de modelos
renderizados del estado histórico. Django recompone así el estado final sin
renderizar repetidamente modelos de aplicaciones ajenas; los modelos se renderizan
de nuevo al acceder a `state.apps`. Conserva estados, SQL, transacciones,
historial, errores y restauración de las hojas actuales. No se usa en producción
ni sustituye la preparación completa de la base de pruebas.

`test_migration_test_executor.py` comprueba regeneración equivalente de modelos y
propagación del error original sin invalidar el estado fallido. Las pruebas de
migración existentes conservan sus casos, aserciones y ejecutan las operaciones
reales en PostgreSQL 16. La optimización depende de la caché interna de
`ProjectState` en Django 5.0.1; revisar y medir de nuevo al actualizar Django.

El perfil de clases se recalibró después de esta optimización con la mediana de
dos suites completas del mismo SHA, registradas en `source_runs` del JSON. Los
1,002 pesos medidos sustituyen el perfil anterior de 970 clases; se mantienen
las 9,012 pruebas descubiertas y los seis jobs, con clases completas y control
de cobertura en CI. Esos pesos estiman el reparto; el ahorro total exige medir
la ejecución del nuevo perfil y no se deduce de la suma estimada.
