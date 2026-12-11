# Excel con Qwen local

Servicio independiente de Codex y del ERP. Office.js ejecuta las escrituras en
Excel; Qwen8B propone JSON por el transporte SSH privado existente de Mac-IA-02.
No hay proveedor alternativo, shell generado, macros ni editor de archivos vivos.

Estado inicial: implementación para piloto; **no declarar operativo** hasta la
prueba nativa y recuperación. Office solicita `ReadWriteDocument`; el permiso del
host cubre el documento. El ejecutor restringe las acciones a la identidad exacta
del libro y un rango de hasta 25 celdas expresamente elegido y confirmado.

## Preparar

Desde la raíz del worktree, con Python 3.10+, Node para pruebas, OpenSSL y el alias
SSH `pastelerias-mac-ia-02` existente (sin copiar sus credenciales):

```sh
python3 -m scripts.local_excel_agent.install prepare \
  --root "$HOME/.local/share/pastelerias/excel-local-20261210" \
  --budget-dir "$HOME/Library/CloudStorage/OneDrive-Personal 2/Presupuesto 2027"
```

Falla si el destino existe; no reemplaza claves ni recibos. Crea copia independiente
del programa, manifiesto XML, certificado propio de localhost por 90 días, clave
de sesión privada, lanzadores y `PILOTO-IA-LOCAL.xlsx`. No instala confianza,
LaunchAgents ni modifica el contenedor de Office. `installation.json` registra
propietario, tarea, revisión y hashes. El servicio solo enlaza `127.0.0.1:18127`.
Comprueba que ese puerto esté libre antes de iniciarlo; nunca detener un proceso
ajeno. No requiere Docker, Redis, PostgreSQL ni servicios productivos.

Para actualizar el programa, detener este servicio y ejecutar `python3 -m
scripts.local_excel_agent.install update --root RUTA_DEL_SERVICIO` desde el worktree
validado. Comprueba hashes antes de sustituir archivos; rechaza modificaciones
locales o un servicio activo. Conserva claves, configuración, pruebas y respaldos.

## Cargar en Excel para Mac

1. Revisar el certificado `localhost.crt` y su huella (`openssl x509 -in ... -noout
   -fingerprint -sha256`). Importarlo al llavero de inicio de sesión y autorizar
   explícitamente su confianza SSL para localhost. No usar certificados compartidos
   vencidos, desactivar TLS ni ignorar advertencias del navegador. Esta confianza
   requiere una acción del usuario en macOS; la preparación no la concede.
2. Copiar **únicamente** `manifest.xml` mediante Finder a
   `~/Library/Containers/com.microsoft.Excel/Data/Documents/wef`. Crear esa carpeta
   si no existe. Si macOS deniega acceso, el usuario debe hacer este paso; no cambiar
   permisos globales ni borrar cachés/otros complementos. Seguir la
   [guía oficial de Microsoft](https://learn.microsoft.com/en-us/office/dev/add-ins/testing/sideload-an-office-add-in-on-mac).
3. Abrir `Iniciar IA Excel.command`; mantener su Terminal abierto. Abrir el piloto
   en Excel, Inicio → Complementos → Excel con IA local. Si hace falta reiniciar
   Excel para detectar el manifiesto, guardar y cerrar los libros manualmente;
   no forzar el cierre de sesiones con cambios pendientes.
4. Ejecutar `Copiar clave.command` y pegar la clave en el panel. No pegarla en el
   chat, el libro, una URL ni Qwen. El panel la mantiene solo en memoria. La clave
   permite operar el servicio local: conservar los archivos con permisos privados.

Office.js se descarga del CDN oficial Microsoft; **la inferencia** es exclusivamente
Qwen local. Necesita la conexión Microsoft normal de Office, la Mac de gestión,
Excel/panel y Mac-IA-02. No funciona con la Mac de gestión apagada. El router
summary/extract/verify conserva sus contratos y cola; este planificador acotado
no consume esa cola ni convierte los nodos en ejecutores. Una llamada privada por
solicitud, máximo 512 tokens y 195 segundos; sin reintentos. El servidor de inferencia
residente administra su propia capacidad; una saturación o error bloquea la tarea.

## Prueba nativa obligatoria

1. En `Prueba!A1` del piloto confirmar 0. Para verificar que el respaldo captura
   estado vivo, escribir manualmente un marcador en B1 **sin guardar** antes del
   respaldo y comprobarlo después en la copia recuperada.
2. Pedir «Escribe el valor numérico 2 en A1», revisar antes/después, confirmar
   edición exclusiva y aplicar. Verificar en Excel A1=2, recibo `succeeded` y guardado.
3. Conservar el identificador. Abrir `jobs/UUID/before.xlsx` desde Finder en Excel;
   verificar que A1 volvió a 0 y que B1 conserva el marcador sin guardar. Cargar el
   complemento en esa copia, consultar el mismo UUID y pulsar **Comprobar respaldo
   abierto en Excel**. La API coteja ubicación exacta, hash y snapshot anterior;
   nunca sustituye el presupuesto original ni ejecuta un rollback automático.
4. Repetir una tarea del piloto cerrando el chat de Codex antes de aplicarla;
   comprobar que termina por el panel y deja recibo. Registrar la observación real,
   incluida recuperación y marcador, no una promesa de independencia.
5. Solo después registrar esa observación con el comando `accept` y el UUID real:

```sh
python3 -m scripts.local_excel_agent.install accept --root RUTA_DEL_SERVICIO \
  --job UUID_REAL --independent-observation 'DESCRIPCION_DE_LO_OBSERVADO_REALMENTE'
```

El comando rechaza recibos sin éxito desechable y recuperación nativa. Reiniciar
**solo este servicio** para leer la aceptación. Antes de editar presupuesto, cotejar
que Office informa la misma ubicación configurada; los nombres de ventana no bastan.
Si Office devuelve URL OneDrive HTTPS en lugar de la ruta local, detenerse y revisar
el mapeo exacto de esos mismos cuatro libros; no habilitar comodines ni otros archivos.

## Contrato y recuperación de incidentes

Operaciones: valores o fórmulas de la misma hoja; SUM, ROUND, MIN, MAX, AVERAGE, IF,
IFERROR, COUNT, COUNTA, ABS. Referencias hasta 1000 celdas. Sin vínculos externos,
otras hojas, nombres, cadenas dentro de fórmulas, matrices dinámicas, refresco de
historia 2026 ni cambios al modo global de cálculo. Cada propuesta incluye resultados
esperados que deben coincidir antes y después de guardar. **No sirve aún para
reparar automáticamente vínculos entre libros**: requiere otro contrato autorizado.

Recibo durable: `planning → proposed → backed_up → applying → succeeded`.
Fallo posterior al intento: `uncertain` (o `applying` si se pierde toda conexión).
No hay reintento ni rollback automático en esos estados. Una tarea activa bloquea
otras tareas sobre el mismo libro. `proposed`/`backed_up` se pueden descartar; una
escritura intentada exige inspección del libro vivo, snapshot y respaldo. No borrar
recibos para desbloquearla. Si `planning` quedó interrumpido, inspeccionar antes de
registrar manualmente su resolución; no lanzar UUID distintos para forzar reintentos.

Excel no ofrece compare-and-swap transaccional entre lectura y escritura Office.js.
Se comparan precondiciones varias veces, incluida una inmediatamente antes de escribir,
pero existe una ventana residual de concurrencia. Por eso se requiere edición exclusiva;
no afirmar protección atómica frente a coautores. Un respaldo máximo de 64 MiB OOXML
se verifica por CRC y SHA-256. Antes de correcciones reales, revisar fuentes vigentes y
consumidores; un guardado nativo no demuestra sincronización de OneDrive.

## Validar y retirar

```sh
python3 -m unittest discover -s scripts/local_excel_agent/tests -v
node --test scripts/local_excel_agent/tests/executor.test.cjs
python3 -m compileall -q scripts/local_excel_agent
git diff --check
```

Las pruebas usan directorios/puertos loopback temporales propios, sin bases de datos.
Las pruebas con adaptador simulado no acreditan Excel nativo ni autonomía. Mantener
el gate remoto `test` del PR vigente y la aceptación real por separado.

Para detener: Ctrl+C en el Terminal de **este** servicio. No detener Qwen, túneles,
Excel ni otros servicios. Para retirar el complemento: retirar solo su manifiesto
identificado por ID `7ed08ba6-3d74-4e12-853e-a88ef3fc21ea`, quitar solo la confianza de
su certificado por huella y conservar recibos/respaldos antes de archivar la carpeta.
No limpiar cachés globales de Office ni datos de otras tareas. Recursos permanentes
del piloto: directorio privado, certificado/clave, manifiesto y puerto mientras se
ejecuta; propietario Mauricio, revisión 11/12/2026. Sin contenedores ni volúmenes.

## Conciliación de originales OneDrive (solo lectura)

El botón **Comparar sin modificar** lee desde Excel para Mac el original HTTPS
en dos pasadas de hasta 2,000 celdas por bloque (máximo dos millones de celdas).
Verifica identidad exacta de cuenta/carpeta/libro, Autoguardado, estado de guardado,
inventario de hojas, eventos de edición y hash del archivo canónico antes y durante
el cotejo. No llama a exportación, respaldo, cálculo, guardado ni escritura.
Las dos pasadas detectan cambios; no garantizan una instantánea atómica.
El límite nativo es de ocho millones de celdas, siempre en bloques de 2,000;
la fuente local conserva un límite separado de dos millones de celdas almacenadas.
Así se admiten rangos anchos de Excel sin descartar silenciosamente sus márgenes.
Todas las diferencias se conservan por bloques en `UUID.differences.jsonl`, privado,
referido por `difference_file`. El recibo JSON y la interfaz conservan los primeros
1,000 ejemplos por categoría; `omitted_samples` declara los ejemplos restantes en
el registro completo. El límite total es de dos millones de diferencias;
superarlo invalida el cotejo en lugar de ocultar evidencia financiera.

La fuente local se lee en memoria con `openpyxl==3.1.2`, ya declarado en
`requirements.txt`. Nunca se guarda ni se crea otra copia Excel. El recibo privado
`reconciliations/UUID.json` distingue datos, fórmulas, resultados calculados,
formatos numéricos y hojas ausentes/visibilidad. No redondea ni decide cuál versión
prevalece por fecha o tamaño. Cambios válidos de otros hilos requieren revisión.
Qwen privado recibe **solo conteos**, sin celdas, rutas, nombres, URLs ni claves.
Su texto se muestra como opinión y no tiene efectos ejecutables.

**Cobertura parcial explícita**: la API `linkedWorkbooks` es ExcelApiOnline 1.1;
no está disponible en Excel nativo para Mac. No se sustituyen destinos externos
por coincidencias de nombre. Estilos completos, objetos, nombres definidos y
publicación efectiva en OneDrive también quedan fuera de este cotejo. Por ello
el recibo nunca declara `fully_reconciled=true`, incluso con cero diferencias.
[Referencia Microsoft](https://learn.microsoft.com/en-us/javascript/api/excel/excel.linkedworkbook?view=excel-js-preview).

Para la instalación existente, detener solo su servicio propio, actualizar mediante
el instalador y habilitar el manifiesto de lectura separado:

```bash
python3 -m scripts.local_excel_agent.install update --root RUTA_INSTALACION
python3 -m scripts.local_excel_agent.install enable-reader --root RUTA_INSTALACION --budget-dir DIRECTORIO_CANONICO
```

El manifiesto fija ocho propietarios observados de la cuenta
`34D24304B8D83F35/Presupuesto 2027`; conserva los identificadores remotos del
inventario. La ubicación HTTPS se coteja exactamente, sin comodines ni elección
por basename. Los IDs remotos son la asociación del inventario; Office.js en Mac
no los devuelve independientemente. Si Excel informa otra URL, falla cerrado:
no se agrega un alias de escritura ni se acepta una copia local.
`config.json`, claves, certificados, respaldo y aceptación nativa se conservan.
Las escrituras siguen limitadas a cuatro libros locales/piloto y 25 celdas;
este lector no habilita fórmulas externas ni los nueve vínculos pendientes.

Una lectura interrumpida no se reanuda: iniciar un UUID nuevo. El botón Detener
libera el snapshot en memoria. Tras reinicio los recibos anteriores son evidencia
incompleta y nunca se usan para inferir bloques ausentes. Solo hay un cotejo en
memoria simultáneo; vence a la hora. El servidor no expone estos recibos por GET.

Pruebas adicionales:

```bash
python3 -m unittest discover -s scripts/local_excel_agent/tests -v
node --test scripts/local_excel_agent/tests/*.test.cjs
```

Si el host informa `isDirty=true`, se permite el cotejo **vivo**, marcado
`live_unsaved=true`: no acredita guardado ni publicación. Si cambia ese estado,
la identidad, hojas o contenido entre pasadas, la lectura se rechaza. No fuerza
guardado ni cálculo para quitar la marca. Los rangos nativos se delimitan por
celdas con datos; el formato fuera de ellas se informa solo si está almacenado
explícitamente en la fuente local. Las fórmulas matriciales se leen por su texto
ancla y conservan los resultados guardados como evidencia separada.
