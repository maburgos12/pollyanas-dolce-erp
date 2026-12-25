# IA local con escritura nativa en Excel — diseño para aprobación

Solicitante: Mauricio Burgos. Fecha: 10/dic/2026, America/Mazatlan.
Estado al aprobar: diseño. Mauricio eligió el complemento independiente. La
implementación y sus límites vigentes están en `scripts/local_excel_agent/README.md`.

## Resultado esperado

Qwen local interpreta una tarea autorizada de Excel y propone operaciones estructuradas. Un ejecutor determinista valida y aplica operaciones nativas de Excel, respalda antes de cambios, recalcula y relee el resultado. No depende de inferencia de pago ni de mantener un chat de Codex abierto para procesar la tarea aceptada. Sí requiere la Mac que tiene Excel, el libro y el panel del complemento abiertos, además del nodo Qwen disponible.

## Opciones

1. **Complemento propio de Excel y servicio local en esta Mac (recomendado).** Office.js aplica operaciones en el libro abierto. Un servicio autenticado en loopback recibe evidencia y habla con Qwen por el transporte privado existente. Permite trabajar sin Codex abierto. Requiere instalar/cargar un manifiesto de complemento y comprobar HTTPS local y permisos. No se solicita confianza de certificados ni instalaciones silenciosas.
2. **Puente al conector actual de Codex.** Qwen propone acciones y Codex las despacha con sus herramientas conectadas. Menor instalación, pero depende del runtime de Codex y no resuelve autonomía exclusiva de IA local.
3. **Editor de archivos cerrados.** Opera sobre copias .xlsx fuera de Excel. No satisface este caso de libros abiertos con matrices dinámicas, vínculos y guardado en OneDrive; se descarta como ejecución productiva.

## Alcance inicial de la opción recomendada

- Piloto exclusivo: Proyección Ventas, Producción, Compras Costo y Consolidado de la carpeta Presupuesto 2027. Validar identidad por ubicación y libro, no solo por nombre de ventana. No heredar permisos para otros documentos.
- Operaciones iniciales: lectura de rangos acotados; escritura de fórmulas o valores en rangos expresamente autorizados; recálculo nativo acotado; lectura de validación y guardado por API soportada. La actualización de vínculos se admite solo si el host soporta la API y se delimita a la fuente autorizada.
- Un plan declara libro, hoja, rango, precondición (valor/fórmula anterior), cambio y comprobación esperada. El modelo no emite JavaScript ejecutable, shell, SQL ni rutas arbitrarias.
- Un recibo estable identifica autorización, plan validado, respaldo, operaciones aplicadas, resultados y estado parcial/error. Si hay timeout después de escritura, inspeccionar antes de reintentar; no repetir a ciegas.
- Respaldo recuperable del libro antes de cambiar. Capturar también el estado vivo anterior afectado; el archivo de disco puede no reflejar cambios sin guardar. Rechazar escritura si el host no permite un respaldo suficiente.
- No activar cálculo automático global ni refrescar historia 2026 por defecto. Conservar precios, recetas y clasificaciones salvo autorización específica.
- Bloquear edición concurrente detectada mediante precondiciones; un conflicto invalida el plan.
- Token de sesión fuera del libro/modelo, acceso loopback autenticado y origen permitido. Sin puertos públicos, acceso shell para Qwen ni llaves administrativas en el modelo.
- El router actual summary/extract/verify conserva sus contratos. Cualquier contrato nuevo se valida y revisa por el ciclo del proyecto; no presentar summary como ejecutor.
- No ampliar redes, certificados de confianza o accesos sin necesidad verificada y autorización correspondiente. El endpoint local y el complemento quedan registrados con dueño y reversión.

## Aceptación antes de declarar operativo

1. Pruebas de rechazo: libro/rango no autorizado, plan mal formado, precondición cambiada, reintento duplicado y cambio parcial.
2. Prueba nativa con libro desechable: Qwen local produce una operación válida, Excel la escribe, recalcula, guarda y una lectura posterior confirma el resultado; restauración verificada.
3. Cerrar el chat de Codex durante una tarea del piloto y comprobar que el ejecutor local termina y deja recibo, sin inferencia externa.
4. Solo después, aplicar correcciones presupuestales válidas contra la sesión viva y cotejar consumidores y guardado. La coincidencia en vivo no certifica publicación OneDrive; verificar por separado si se afirma sincronización.

## Situación comprobada y pendientes de investigación

Existe Qwen8B local con transporte privado y cliente autenticado documentados. El router actual no escribe documentos. El conector de Excel actual está ligado a sesiones de Codex; no se demostró un API externo reutilizable por un servicio local. Hay archivos de certificados de desarrollo de Office en esta Mac, pero su existencia no acredita vigencia ni confianza: falta comprobarlos. El catálogo de APIs de Office.js, compatibilidad del host y mecanismo de carga del complemento deben validarse antes de editar.

## Recursos al corte de aprobación (antes de implementar)

Solo esta carpeta de diseño. Sin nuevos servicios, puertos, contenedores, volúmenes, certificados, permisos o worktrees. No se modificó ningún libro de presupuesto.
