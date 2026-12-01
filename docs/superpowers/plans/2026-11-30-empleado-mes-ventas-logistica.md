# Empleado del mes Ventas y Logística — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Ejecución en esta sesión, sin subagentes.

**Goal:** Cuatro ganadores mensuales independientes según el diagrama aprobado por Mauricio.

**Architecture:** Extender PeriodoEmpleadoMes con categoría, evaluador de Ventas y alcance histórico CEDIS. Reutilizar las evaluaciones, jefaturas de RRHH, auditoría y entrega. Bloquear la persona al postular para excluir doble candidatura entre periodos del mismo mes.

**Tech Stack:** Django 5, PostgreSQL 16, templates y helper progresivo existentes.

## 1. Preparación y regresiones

- [x] Worktree propio y rama codex/rrhh-empleado-mes-ventas-logistica; preflight limpio y upstream propio.
- [x] Confirmación productiva de RRHH y sucursales en ficha de fuentes.
- [x] Aplicar main a PostgreSQL propio y ejecutar check antes de editar aplicación.
- [x] Crear rrhh/tests_empleado_mes_categorias.py con casos reales de servicio/HTTP/concurrencia; ejecutar y registrar rojo antes de implementar.

Contrato de apertura que deben exigir los tests:

```python
p = s.abrir_periodo(rh, mes, categoria='VENTAS')
assert p.categoria == 'VENTAS'
assert p.evaluador_ventas_id == jefa_ventas.pk
```

Equipos ficticios: jefaturas únicas Producción/Administración/Ventas; sucursal Matriz comercial y CEDIS por código; Ventas en dos sucursales; repartidores de origen LOGISTICA y actual VENTAS; envío y cuartos fríos de origen LOGISTICA y actual PRODUCCION.

## 2. Persistencia y elegibilidad

Files: rrhh/models_empleado_mes.py, rrhh/migrations/0071_empleado_mes_categorias.py, rrhh/services_empleado_mes.py, rrhh/tests_empleado_mes_categorias.py.

- [x] Añadir categoría con claves CEDIS, VENTAS, LOGISTICA_VENTAS, LOGISTICA_PRODUCCION; unicidad mes/categoría; evaluador Ventas nullable; Producción y Administración nullable para categorías independientes.
- [x] Añadir incluye_logistica_cedis=False para nuevos periodos; migración marca True solamente los periodos previos. Conservar PK, evaluadores, snapshots, versiones, auditoría y ganador.
- [x] Periodo.departamentos: CEDIS => Producción/Administración; cada Logística => su departamento; Ventas => Ventas. Elección exige dos evaluaciones completas/enviadas por departamento del periodo.
- [x] _equipo exige jefe directo, departamento, activo, POLLYANA y exclusiones existentes. Categorías Logística filtran origen LOGISTICA; Ventas/CEDIS nuevos lo excluyen. Ventas exige sucursal_ref activa y código comercial, excluyendo CEDIS/ALMACEN/DEVOLUCIONES. No usar área libre.
- [x] Incorporar evaluador_ventas a visibilidad sin ampliar permisos RRHH. Mantener evaluadores históricos visibles y con su contrato de edición actual.
- [x] Postular: bloquear periodo y empleado (select_for_update of self), comprobar ausencia de evaluación de ese empleado en otro periodo del mismo mes y conservar límite de dos. Candidatos excluye ese mismo conjunto mensual.
- [x] Ejecutar tests afectados y consistencia de migraciones, incluyendo migración histórica y carrera entre periodo CEDIS anterior y Logística.

Comandos sobre PostgreSQL propio:

```sh
python manage.py test rrhh.tests_empleado_mes_categorias rrhh.tests_empleado_mes rrhh.tests_empleado_mes_http --keepdb --noinput
python manage.py makemigrations --check --dry-run
python manage.py check
```

## 3. Flujo web

Files: rrhh/forms_empleado_mes.py, rrhh/views_empleado_mes.py, rrhh/templates/rrhh/empleado_mes/{periodos,detalle,evaluacion}.html, docs/ux/action-context-coverage.md.

- [x] Selector de reconocimiento al abrir; mantener CEDIS como default para llamadas anteriores al servicio, y texto explícito de categoría en listado, detalle y evaluación.
- [x] Agrupar por los departamentos del periodo, no por lista fija; listo y mensaje de elección siguen el mismo contrato del backend.
- [x] Acciones modificadas usan data-async-action, JSON con toast/redirect y retorno tradicional por fragmento estable. En error conservar inputs; no duplicar lógica del servicio.
- [x] Registrar cobertura de formularios modificados; no ampliar cobertura declarada a pantallas ajenas.
- [x] Pruebas HTTP: apertura de las cuatro categorías, acceso Ventas, intento cruzado rechazado, aislamiento y ciclo con elección/premio/entrega independientes, JSON/error/conservación.

## 4. Revisión y entrega

- [x] Revisar diff completo, OCR delegado y casos de concurrencia/visibilidad; sin defectos bloqueantes demostrados.
- [x] Validar navegador real escritorio y WebKit 390 px con datos exclusivamente ficticios, revisar consola y solicitudes; emulación iPhone 13 adicional, sin dispositivo físico.
- [ ] Commit de implementación, PR borrador, CI test del SHA vigente. Aplicar gates de merge/deploy del proyecto sin bypass y verificar consumidor real.
- [ ] Actualizar especificación/ficha con resultados y estado reales; no presentar lecturas históricas como verificación posterior al deploy.

## 5. Recursos y cierre

- [ ] Respaldar y verificar PostgreSQL ficticio, registrar parada y retirar solamente proyecto empleado_mes_ventas_logistica_20261130 mediante helper de cierre cuando el registro sea terminal; si la entrega sigue pendiente registrar responsable y revisión.
- [ ] No retirar worktree/rama fuera del ciclo de vida; entregar recursos pendientes con responsable, razón y revisión. Registrar espacio real antes/después.

## Aprobación y cobertura

Mauricio aprobó el diagrama de cuatro reconocimientos con “correcto”. No se solicita otro consentimiento para elecciones rutinarias de implementación. No se crean periodos ni se nomina personal real; se habilita el flujo para RRHH. La modificación de organigrama, nómina o catálogos sigue fuera del alcance.
