# Preparación de Naranjo y activación de Point Implementation Plan

> **For agentic workers:** Use `subagent-driven-development` for implementation and independent review; keep the registered worktree and PostgreSQL environment of this task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Mantener Naranjo disponible para personal y preparación, recuperar los cierres existentes y habilitar su conexión futura con Point sobre la misma identidad.

**Architecture:** `core.Sucursal` sigue siendo la identidad única. Separar disponibilidad administrativa (`activa`) de preparación comercial (`en_preparacion`), reutilizar el predicado de sucursales operativas y exigir fecha real e identificador Point verificado para activar. Las sucursales actuales conservan sus valores y comportamiento.

**Tech Stack:** Django, PostgreSQL 16, lectores y cachés existentes, administración Django y comando de gestión auditado. Sin dependencias nuevas.

## Aceptación y fuentes

- Naranjo conserva ID 19 y código NARANJO; sigue seleccionable por RRHH y conserva cualquier asignación existente.
- Preparación no exige ventas, tickets, conciliación ni pronóstico de sucursal operativa. No altera nómina ni costos realmente capturados.
- Las sumas sin movimientos parten de cero, identificadas como preparación. No crear ventas, tickets, inventarios físicos ni cierres ficticios en cero.
- La captura Point puede resolver Naranjo al registro existente sin activar automáticamente su operación.
- Activación: identificador externo real, sin vínculo a otra sucursal, fecha real de apertura y auditoría; no reasignar empleados ni cambiar el ID.
- Cierres previos no empiezan a exigir Naranjo después de activarla: respetar fecha de apertura.
- Verificar el cierre del 2 de diciembre, disponibilidad RRHH y mapeo futuro; no ejecutar un sincronizador sobre una sucursal Point inexistente.

Fuente del incidente: `diagnostico-cierre.txt` en el directorio externo de evidencia. El único faltante del cierre es Naranjo. El alta anterior omitió validar `reportes.closed_sales`.

## Task 1: Entorno y regresión

**Files:** pruebas en `core/tests_branch_preparation.py` y `reportes/tests_closed_sales.py`.

- [x] Auditar raíz, trasladar carpeta ajena con autorización y verificación de contenido, crear worktree oficial y ejecutar preflight.
- [ ] Aplicar migraciones de main y comprobar PostgreSQL antes de editar aplicación.
- [ ] Reproducir con una sucursal activa en preparación, sin Point, y un cierre completo de las demás sucursales. Probar también que RRHH resuelve su ID.
- [ ] Registrar fallo esperado antes del cambio y éxito después, usando la base exclusiva de la tarea.

Comando: `python manage.py test core.tests_branch_preparation reportes.tests_closed_sales --settings=config.settings_test --noinput` con DATABASE_URL exclusiva del entorno registrado.

## Task 2: Separar preparación y operación

**Files:** `core/models.py`, nueva migración `core/migrations/0027_sucursal_en_preparacion.py`, `core/admin.py`, `core/branch_catalog.py`, `core/signals.py`.

- [ ] Añadir `en_preparacion = models.BooleanField(default=False)`. El predicado comercial exige `activa=True, en_preparacion=False` y fecha de apertura alcanzada.
- [ ] Migración acotada: marcar Naranjo en preparación únicamente si coincide con el registro creado, no tiene fecha ni vínculo Point. No modificar otras sucursales ni filas de ventas.
- [ ] Mostrar preparación en administración; conservar el selector de RRHH basado en `activa`.
- [ ] Invalidar cachés de ventas/dashboard tras cambios de sucursal; probar que ocurre después del commit.
- [ ] Red Point: añadir únicamente NARANJO a la lista existente; el predicado común la excluye en preparación. Conservar exclusiones, CEDIS y cohorte madura; comprobar consumidores de cierre de inventario.

## Task 3: Consumidores y transición auditada

**Files:** `ventas/views.py`, `ventas/services/pronostico_engine.py`, `ventas/services/proyecciones_engine.py`, `reportes/services_investment_projects.py`, nuevo comando `core/management/commands/preparar_sucursal_point.py`, pruebas de preparación.

- [ ] Usar el alcance comercial común en pronósticos/proyecciones y benchmark; conservar RRHH, catálogos, presupuestos y costos reales.
- [ ] Comando de preparación/activación con dry-run por defecto y `--apply`, bloqueo de fila, unicidad, validaciones y auditoría atómica. Al activar exigir `--point-id` y `--fecha-apertura`, conservar ID y personal, rechazar vínculos conflictivos.
- [ ] Probar preparación idempotente, activación válida, Point inexistente/inactivo, conflicto de identidad, fecha faltante y persistencia de empleados.
- [ ] Verificar cierre anterior y posterior a la apertura; un cero real sigue requiriendo evidencia real después de iniciar operación.

## Task 4: Revisión y entrega

**Files:** `docs/runbooks/sucursal-preparacion-point.md`, evidencia externa, PR de una sola tarea.

- [ ] Documentar preparación, ceros, identidad, activación y comprobación posterior, con comandos exactos y sin credenciales.
- [ ] Ejecutar check, migrate --check, makemigrations --check --dry-run y pruebas de consumidores. Registrar revisión y tiempos.
- [ ] Revisiones de cumplimiento y calidad; segunda lectura OCR conforme al proyecto, con SHAs fijados y cobertura explícita.
- [ ] PR, CI `test` vigente, integración y despliegue oficial autorizado; sin pull manual previo ni fake.
- [ ] Verificar estado real de Naranjo, cierre recuperado, tablas de ventas conservadas y pantalla con sesión legítima.
- [ ] Cerrar recursos exclusivos de esta tarea mediante el helper y el registro; conservar evidencia y carpeta Chrome trasladada.

## Recursos y autorización

Implementación/corrección autorizada explícitamente por Mauricio en este chat. Traslado de Chrome autorizado por separado y conservado en recibo. PostgreSQL: proyecto `erp_naranjo_preoperacion_20261203`, puerto 55519, volumen propio, datos sintéticos. No usar ni retirar entornos ajenos.
