# Ejecución del complemento local de Excel

Diseño aprobado por Mauricio el 10/12/2026: complemento independiente con Qwen
local, restringido a cuatro libros de Presupuesto 2027. Implementación aislada
del ERP: `scripts/local_excel_agent/`. Sin modelos Django, migraciones ni cambios
al router summary/extract/verify. Estándar de validación 2026-11-27.1.

1. Pruebas primero del contrato: identidad exacta del libro, rango A1 acotado,
   matrices, fórmulas permitidas, precondiciones, idempotencia y estados parciales.
2. Implementar política y recibos durables. Respaldo OOXML íntegro antes de emitir
   permiso de escritura; exclusión de tareas concurrentes sobre el mismo libro.
3. Implementar HTTPS loopback autenticado, límites de entrada y transporte privado
   Qwen por SSH existente, sin comandos generados ni proveedores externos.
4. Implementar panel Office.js: identificar libro, leer rango, proponer, mostrar
   cambio, respaldar estado vivo, comprobar precondiciones, escribir/recalcular,
   verificar, guardar y confirmar. Nunca reintentar una escritura incierta.
5. Preparar configuración, manifiesto, certificado propio y guía de instalación
   con propietario y reversión. No confiar certificados silenciosamente ni cerrar
   libros del usuario. Bloquear escritura hasta completar la prueba desechable.
6. Ejecutar pruebas Python/Node y prueba real de Qwen. Intentar prueba nativa del
   complemento en libro desechable; registrar exactamente pasos manuales pendientes.
7. Revisar diff, registrar evidencia por revisión, abrir PR borrador y observar CI
   obligatorio. Entregar recursos mediante ciclo de trabajo, sin declarar operativo
   si falta carga nativa, recuperación o independencia respecto al chat.

Comandos: `python3 -m unittest discover -s scripts/local_excel_agent/tests -v`,
`node --test scripts/local_excel_agent/tests/*.test.cjs`,
`python3 -m compileall -q scripts/local_excel_agent`, `git diff --check`.
Las pruebas HTTP usan puertos efímeros loopback y directorios temporales con dueño;
sin Docker, PostgreSQL ni servicios ERP. La integración conserva CI `test` vigente.

Aceptación: rechazos significativos demostrados, Qwen real y escritura/guardado/
restauración nativa desechable comprobados antes de habilitar presupuesto. Recibos
no equivalen a sincronización OneDrive. Fecha de revisión de recursos: 11/12/2026.
