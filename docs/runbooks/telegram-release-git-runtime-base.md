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

## Excepción horaria única autenticada para #1886

La fuente humana privada `doctor-hours-exception1886-human.json` (SHA256
`62036da381c2e0764c425105c43190b49a2bfbd9c0b651cd1798bfab28f9c476`)
autoriza sólo #1886/b034, runtime7bd/baseGitdfd, el 7 de diciembre de2026 en
America/Mazatlan. El operador verifica bytes y procedencia reales antes de fijar
`hours_exception` en la evidencia; la aprobación horaria NO aprueba el commit.
No cambia reloj, `approval_window`, configuración global, receptor ni agendas.

Esta evidencia emite por `_request_release` canónico directamente; no crea un
intent que el drainer instalado no podría reconstruir. Se conservan elegibilidad,
contexto API/ledger, HMAC, revisión, CI y botón exacto. Telegram declara la excepción
con su fuente; la expiración real firmada es como máximo medianocheMazatlán.
La fecha se revalida antes del envío y de merge. El certificado enlaza la excepción
a la misma fila y a un claim O_EXCLdurable `hours-SOURCE_SHA.json`; una segunda
emisión con otro nonce falla incluso si la primera quedó bloqueada sin decisión.
Escritura parcial o envío ambiguo conserva claim/ledger/incidencia: no borrar ni
liberar automáticamente. No autoriza replay ni ampliación a otros días/releases.

La carga externa del candidato sigue requiriendo CI verde del nuevo SHA y revisión
del paquete. El CIverde45e previo se conserva pero no acredita este delta.


## Excepción horaria sin avance Git: #1888

`HoursOnlyRelease` comparte únicamente el ciclo de certificado privado, claim
O_EXCL y comprobación horaria con `GitBaseTransition`. Exige Git y producción
ambos `a57811c03ef98d87b73fb202d4306e7e7cdfefdc`, PR1888/HEAD
`f05916ed9ce4cc1df18bee7d2d20edf640f3d30a`, y la fuente humana exacta
`d951f5617982202f565f5d13da0b2b094c8f4acc5de9bdd9c7aeb28db48122df`.
La fuente auténtica se coteja fuera del repositorio antes de construir la prueba;
una referencia/hash autoproclamados no acreditan autorización. La respuesta
«Sí, publicar #1888 hoy al pasar los gates» autoriza sólo la excepción del
7-dic-2026 en Mazatlán. La decisión canónica de Telegram para el commit sigue
siendo obligatoria. No reutilizar el claim ni fuente de #1886.

El certificado es `hours-release-NONCE.json`, sin delta CI, ancla inventada ni
publicación intermedia. La fila y el receptor conservan el contrato normal
`base_sha == production_sha`; el texto no declara transición CI. La solicitud
se emite directamente tras CI/revisión con la prueba explícita; no se introduce
un intent que el drainer instalado no pueda reconstruir. Caduca como máximo a
medianoche de ese día y vuelve a comprobar la fecha antes de enviar/mergear.
La emisión fallida y claim parcial se conservan; no hay reenvío automático ni
contador reiniciado. El procedimiento externo revisado conserva la barrera ALL,
lector privado honesto y contador normal menor de tres. No instala este módulo
ni cambia ventana/configuración global. El receptor y resolución posteriores
normales admiten los padres reales `[a578..., HEAD]` sin certificado Git especial.


## Transición puntual Yesenia y #1895 — 8 diciembre2026

`Yesenia1895Transition` conserva el esquema de fila con producción real
`3eca4fc842b7d909b33647226c75c314d710b637`, base Git
`07e48a0a176751131cb52833c1b04badec19a065` y candidato
`dd4cbf85518f19072c748293410d89263467bf18`. La diferencia autorizada es
exactamente `YESENIA_PATHS` (CI, dos runbooks, prueba y lector CLI local).
No amplía los once archivos admitidos por la transición anterior, ni permite
scripts arbitrarios. Verifica hashes antes/después y ancla publicada443;
no certifica que #1894 haya sido desplegado en el ERP.

La autoridad humana es el evento `01a258e9-56e9-7771-af1e-847f0e0648f7`
(«Sí, autorizar ambos y publicar hoy»), ligado a pregunta de transición exact5
y horario sólo #1895. El bootstrap debe comprobar bytes privados de la fuente
`df1e818cb224760ca61ae01fda62e3ad592d878df3ccb1574db895daacbd867a`
antes de construir evidencia; su `observed_at` no es hora del mensaje.
La excepción caduca a medianoche Mazatlán del8dic (`1796799600`), revalidada
antes de enviar y publicar. Claim OEXCL y certificados se conservan tras fallo;
no conceden otro intento ni sustituyen aprobación canónica nueva del commit.
El receptor instalado, las guardas, el contador y la preservaciónALL permanecen.
No instalar este contrato permanentemente ni mergear su rama antes de #1895:
se consume como fuente externa fijada a commit y CI verdes mediante el bootstrap
revisado. Posteriormente se comprueba el siguiente ciclo nativo y solicitud normal.
Un HOLD queda explícito; no se omite ni se convierte en éxito por esta transición.


### Sucesor exact8 tras #1896

La revisión sucesora mantiene producción3eca, fija Git689d7d8b6c39e5633d749f884159eafbbce574a8 y candidato2a5ebcc3c4d14b3732cdd00b97cf81dbdf728809. YESENIA_PATHS admite exactamente ocho rutas: las cinco anteriores y cliente/servicio/prueba de búsqueda autónoma; no acredita un deployERP de #1896. Se conserva arriba la transición exact5 como antecedente.

La ampliación se liga al evento humano01a25910-4eed-7c73-b520-f4352329cbe3, «Finaliza los pendientes», cuyo contexto explica los tres archivos añadidos. Fuente auténtica ca747cde1d7fc9c2204e7711850fa91673dd7979cc5f6b939db53bfe3d75f637, sin timestamp individual inventado. El certificado distingue esta autorización contextual de la fuente horaria originaldf1e/8dic; el loader comprueba ambas fuentes literales antes de crearlo. Caducidad1796799600, nuevo botón del commit, contador/preservación/horario general intactos. No reutiliza certificado exact5 ni extiende el plazo.

El contrato se prepara en sucesor draft desde Git689 para que el PR acredite base.refmain/base.sha689 reales; no adaptar eligible a metadata antigua ni usar APIshim. Fetch de tres objetos fijos con profundidad3 prueba la cadena689→07→3eca sin historia completa. El bootstrap verifica doce fuentes (cuatro de aplicación+ocho de mantenimiento), sin instalación persistente ni merge de contrato a main antes de aplicación.

### Continuidad normal de #1895 después de la solicitud448

La solicitud448 y su excepción del8 de diciembre conservan su vencimiento e
historia. Una solicitud nueva para la misma terna runtime3eca/Git689/app2a usa
la autorización explícita01a25b12 (SHA97ff8e07…), omite realmente
`hours_exception` y exige la ventana canónica07–20 de America/Mazatlan.
No acepta un campo nulo como ausencia ni reutiliza la autoridad horaria anterior.
Mantiene el TTL nativo, un certificado/nonce nuevos y la aprobación real del
commit por Telegram. La ventana vuelve a comprobarse después del último
`eligible`, inmediatamente antes del merge; cruzar las20 impide el PUT y conserva
el incidente uncertain si la ejecución ya había comenzado.
El cargador externo debe cotejar los bytes y la pregunta/respuesta auténticos
antes de emitir el certificado. La fila448 bloqueada no se modifica ni se reutiliza.

La renovación reconoce exclusivamente el antecedente448 blocked/approved,
release nulo y vencido, mediante su RAW de cierre86cb6cea…, certificado797739d7…,
claim horario original y ausencia de intento supervisor. Ese único predicado
se usa en ambos vetos de emisión; cualquier segunda decisión u otra alteración
mantiene el bloqueo. Nunca escribe el antecedente ni su certificado/claim.
Un intent normal preexistente en phase=closed sigue siendo HOLD; no se reinicia.
La448 original fue emisión directa, sin crear ese intent de cola.
