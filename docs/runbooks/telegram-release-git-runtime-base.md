# Base Git distinta de la revisión productiva

Esta vía es explícita y requiere autorización aplicable, revisión/CI del código
que se ejecutará y botón Telegram del HEAD de aplicación exacto. No es un modo
nuevo automático del publicador ni una certificación de una revisión intermedia.

## Contrato

La fila conserva `base_sha == production_sha` como baseline productiva real.
El receptor instalado conserva su esquema, HMAC, actor, chat, mensaje, caducidad y
revocación. La base Git de GitHub se declara separadamente en un certificado
privado `supervision/resolutions/git-base-NONCE.json`, creado O_EXCL/0600/fsync antes
de enviar el botón. El texto muestra producción, base Git y SHA256 del certificado.
El ejecutor fija ese SHA en su binding; no basta localizar un archivo por nombre.

La evidencia fija PR/HEAD/runtime/base Git, una fila realmente `published` como
ancla y su binding, procedencia de autorización y hashes SHA256 anteriores y
posteriores de **los once paths exactos** de mantenimiento CI de #1885.
`GitBaseTransition` comprueba Git local limpio aún en producción, ancestría,
main remoto, ancla, archivos y certificado al preparar objetos, resolver históricos
y antes de publicar. Un cambio adicional de aplicación en ese tramo se rechaza;
no se admite por ser ancestro. No se escribe una fila `published` para la base Git.

El merge exige padres `[base Git, HEAD]` y árbol del HEAD aprobado. Supervisor y
script oficial reciben la base productiva real; se mantienen su parada natural,
prueba íntegra de preservación, verificación de runtime y liberación de transporte.
El perfil explícito del ejecutor debe fijar los paths de aplicación y la unión
con los once paths CI, además de los hashes; el perfil rutinario no se amplía.
El cambio no autoriza semilla, fuentes operativas, agenda, permisos o horarios.
Si el tramo queda `uncertain`, conserva bloqueo, certificado e incidentes para
resolución explícita revisada; no se declara compatible con resolución automática
del contrato viejo ni se repite el merge para salir del HOLD.

## Bootstrap explícito, antes de instalar este contrato

1. Doctor, único operador, revisa/valida CI del SHA de esta corrección y paquete
   de aplicación final. Prepara un bundle de fuentes **Git inmutables**, sus
   dependencias y hashes; no ejecuta ni instala archivos desde un worktree mutable.
2. Verifica por separado módulos instalados, receptor, runtime, `.env`, ancla real,
   base Git y autorización auténtica. Si faltan objetos Git, verifica repositorio
   fijo/PR/HEAD/base/CI y obtiene sólo los objetos del HEAD con el fetch acotado
   existente, antes de validar el certificado: nunca checkout/pull manual.
   Pausa sólo el timer bajo sus locks/recibos
   previos antes de emitir la solicitud: el worker antiguo no entiende esta vía.
3. El proceso externo importa las fuentes aprobadas con procedencia explícita,
   no reemplaza módulos de un proceso vivo, API ni función `production_sha`.
   Llama `request_release(..., git_transition=proof)` con producción real. El
   receptor instalado original procesa el callback sin importar el módulo nuevo.
4. Captura/binder/ejecutor enlazan fila RAW, certificado SHA, código candidato,
   lector externo honesto y fuentes instaladas separadas. Usan parámetros explícitos
   en `prepare_objects`, `resolved(..., active_row=row)` y `publish`; contador normal
   del HEAD menor que tres, sin claims/excepciones heredados.
5. La barrera revisada conserva intents, compensación de todos los ACK faltantes
   y proof siete exactos. READY/frescura/identidades no se reutilizan tras restaurar.
   Un HOLD conserva historial y recuperación; nunca se repite publicación a ciegas.
6. Después del release real: verificar fuentes de aplicación, migración autorizada,
   suscripciones antes de published, restauración y primer ciclo. Esta corrección
   sólo se instala persistentemente por su propio release/refresh oficial, con
   sus fuentes integradas. El uso externo no acredita instalación permanente.

## Horario y propiedad de continuidad

Fuera de 07:00–20:00 Mazatlán, una solicitud explícita de transición se rechaza
**antes** de crear una intención programada. No añade agenda ni extiende horario.
La cola/drainer instalado antiguo no reconstruye una prueba privada de transición.
Si una intención nativa queda diferida por otra guarda, no se presenta como
entrega automática ejecutable: Doctor conserva la propiedad durable de la tarea y
revalida/reemite en una ventana permitida mediante el flujo explícito. No dejar
el timer pausado mientras sólo se desarrolla o se espera una ventana de horario.

## Evidencia y límites

`test_release_transition.py` usa Git/API sintéticos, ledger/journal privados reales,
receptor anterior exacto y publisher/Supervisor/preservación nativos. Comprueba
rechazos por deriva, archivo adicional, caducidad, certificado alterado, identidad
y contrato anterior, además de request→callback→published y HOLD sin official.
No prueba VPS, una recuperación NAS, espacio recuperado ni QA financiera real.

La prueba del receptor anterior carga los bytes del commit fijo `dfd25c53`, no
el módulo candidato ni una reimplementación. El job `checks` obtiene solamente
ese objeto Git con fetch acotado; checkout superficial no garantiza que exista.
Esto no aumenta la profundidad general ni ejecuta código de una fuente remota
mutable. Los demás jobs, inventarios y gates se conservan.
