# Point → Excel bajo demanda Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Dejar solicitado desde ERP, ejecutado y comprobado el cotejo Point/Excel de noviembre 2026.

**Architecture:** Servicio operativo acotado reutilizando modelos de Orquestación y lector Point, con comando JSON privado y ejecutor Mac independiente del router de inferencia. Evidencia server privada, permiso doble vigente y exclusión por perfil protegen publicación y recibos.

**Tech Stack:** Django, PostgreSQL 16, requests/lector Point existente, Decimal, SSH forzado, Python local y Microsoft Excel nativo.

---

## Límites y propiedad

El coordinador creó el worktree y posee PG16 temporal `codex-point-excel-demanda-20261209`, puerto 55474 y tmpfs 768 MiB. Antes de ejecutar manage.py debe confirmar migraciones/conectividad y entregar entorno. No editar aplicación hasta esa confirmación. `erp_dispatch` posee servicio, comando, vista/template/tests; `local_executor` posee worker/parser/scripts; raíz posee integración/infra/despliegue. Commits sólo por coordinación explícita. No modificar router de inferencia ni crear modelos/migraciones. El wrapper servidor fija Compose, servicio web y ejecutable Python; sólo enum exacto en SSH_ORIGINAL_COMMAND.

### Task 1: Servicio y contrato determinista

Files: crear `orquestacion/services/point_excel_jobs.py`, `orquestacion/tests_point_excel_jobs.py`; reutilizar modelos existentes.

- [ ] Escribir regresiones de doble permiso, UUID idempotente/conflicto, perfil/período cerrado, trabajo activo/estado incierto y revocación antes de claim/finish.
- [ ] Ejecutar `python manage.py test orquestacion.tests_point_excel_jobs --keepdb` sobre el PostgreSQL exclusivo; confirmar fallo del comportamiento nuevo.
- [ ] Implementar submit/claim con transaction.atomic y bloqueo de regla única, arrendamiento digest secreto y estados terminales conservadores, conforme spec.
- [ ] Escribir regresiones de reportes propios, cabecera/total obligatorio, códigos con ceros, hashes, internos cero, diferencias por redondeo final y recibos falseados.
- [ ] Implementar reports/authorize/finish usando lector vigente, evidencia privada inmutable, ticket de publicación de 30 segundos ligado a hashes y Decimal; ningún base64 en AgentTask JSON.
- [ ] Repetir pruebas afectadas hasta pasar; registrar comando, revisión y tiempo.

### Task 2: Transporte y UI mínima

Files: crear `orquestacion/management/commands/point_excel_job.py`, `templates/orquestacion/point_excel.html`; modificar `orquestacion/views.py`, `orquestacion/urls.py`, `templates/orquestacion/dashboard.html`, `docs/ux/action-context-coverage.md`; pruebas en `orquestacion/tests_point_excel_jobs.py`.

- [ ] Escribir pruebas del comando (stdin acotado, enum acciones, JSON inválido, errores saneados sin secretos) y vista (ambos permisos, POST/CSRF, UUID estable, async y fallback HTML).
- [ ] Implementar comando estable claim/reports/authorize/finish/status; no argumentos libres ni shell.
- [ ] Implementar página `/orquestacion/point-excel/`, formulario con período único permitido, UUID persistente, acción async compartida, historial/recibo saneado; enlazar desde dashboard.
- [ ] Verificar guías UI/modern-web pertinentes antes de HTML, añadir cobertura de contexto y comprobar teclado/foco, mensaje bloqueado y retry con el mismo UUID en navegador real.
- [ ] Ejecutar `python manage.py check`, `python manage.py makemigrations --check --dry-run`, `python manage.py test orquestacion.tests_point_excel_jobs --keepdb`; revisar diff completo y entregar al coordinador.

### Task 3: Integración y aceptación, coordinador

Files del worker y parser pertenecen a local_executor; `ops/point-excel/forced_command.sh` pertenece al módulo ERP y se instala desde el repositorio desplegado oficialmente, con clave restrict+command instalada por raíz. Contrato exacto en spec hermana.

- [ ] Integrar cambios revisados y ejecutar pruebas de consumidor worker con bundles reales y sintéticos. Rechazar totales alterados, producto desconocido, fuente cambiada y lease incierto.
- [ ] Completar revisión independiente y CI obligatorio test del SHA vigente. Desplegar oficialmente sin pull manual previo.
- [ ] Instalar clave dedicada restrict+forced-command y configuración local fija; comprobar rechazo de comando/ruta arbitrarios.
- [ ] Solicitar trabajo desde ERP autenticado, obtener Point real y ejecutar Excel nativo autorizado. Cotejar por diez sucursales y ALL; aceptar no-op sólo comprobado.
- [ ] Verificar recibo y estado en ERP real, guardado/publicación del Excel y ausencia de escrituras en otras hojas. Registrar hashes, SHA, tiempo y resultado; no declarar éxito por un borrador o por bool del cliente.
- [ ] Registrar cierre o handoff exacto de entorno temporal propio; conservar todos los recursos ajenos y operativos.
