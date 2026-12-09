# Archivos de Yesenia y NAS: consulta en segundo plano

Instrucción de Mauricio, 3 de diciembre de 2026: consultar los documentos sin
mover ventanas, tomar teclado o ratón, cerrar aplicaciones ni interrumpir el
trabajo de Mauricio o Yesenia. Este procedimiento reutiliza accesos existentes;
no autoriza cambiar cuentas, permisos, contraseñas, servicios o configuración.

## Elegir la ruta según el documento

Para búsquedas delegadas por nombre/persona/empresa, usar primero el
[lector documental automático](yesenia-busqueda-delegada.md). Devuelve evidencia
compacta, comprueba los PDF y usa el router de IA local sin leer listados completos
en el chat. Su cobertura es acotada; conservar las rutas siguientes para casos
que el lector no cubre.

| Fuente | Ruta existente | Comprobación mínima |
|---|---|---|
| Administración del NAS | En el VPS: `/opt/pastelerias-erp/storage/nas/compartidos/administracion/` | Listar el montaje configurado en modo lectura; no inferir su estado desde SSH del NAS |
| Contabilidad del NAS | En el VPS: `/opt/pastelerias-erp/storage/nas/finanzas/contabilidad/` | Lectura acotada en el recurso correspondiente |
| Archivos de Yesenia en SERVIDOR | VPS → `qnap-nasdolce-archive` → SMB `//192.168.1.79/Users`, directorio `USUARIO` | Confirmar la ruta exacta mediante `pwd` y listado antes de descargar |
| Comandos autorizados de Windows | Desde la Mac: `ssh yesenia` | Probar identidad y respuesta; un rechazo de TCP/22 no invalida SMB |
| Libros abiertos de Excel | Sesión conectada del libro identificado | Descubrir sesión, leer y escribir mediante el conector; releer y cotejar consolidado y ERP |

Primero consultar estas rutas. Si cambia una dirección o falla la autenticación,
revisar la configuración y evidencia existentes; no escanear otros equipos ni
crear conexiones alternativas para sortear una denegación.

## Administración del NAS: usar el montaje de documentos

El acceso de Administración está definido en el VPS por las unidades existentes
`opt-pastelerias\x2derp-storage-nas-compartidos-administracion.mount` y
`.automount`. Su origen es `//10.77.216.2/ADMINISTRACION`.

La unidad usa la credencial privada ya instalada en
`/root/.config/erp-finanzas-nas/reader.credentials`, protocolo SMB3.1.1 cifrado y
opciones `ro,nosuid,nodev,noexec`. No imprimir ni copiar el contenido de ese
archivo; no incluirlo en comandos, Git, informes, correos o prompts. No cambiar
el montaje ni reiniciar servicios para una consulta documental.

Desde la Mac, comprobación acotada del montaje existente:

```bash
ssh -i /Users/mauricioburgos/.ssh/agente_dg_ops \
  -o BatchMode=yes -o ConnectTimeout=12 root@68.183.165.47 \
  'timeout 15 ls -la /opt/pastelerias-erp/storage/nas/compartidos/administracion/'
```

La cuenta SSH de `qnap-nasdolce-archive` y el lector SMB del montaje cumplen
funciones distintas. Un `Permission denied` de la primera sobre
`/share/ADMINISTRACION/` no demuestra que el montaje de documentos esté bloqueado.
Usar el flujo instalado, sin cambiar de identidad arbitrariamente ni elevar
permisos. Si el montaje solo muestra `@Recycle`, registrar exactamente ese
resultado; no confundirlo con acceso denegado ni afirmar que se revisaron archivos
que no fueron visibles. Una lectura directa SMB adicional, si resulta necesaria,
debe reutilizar la configuración del lector instalado y cerrar su propia sesión;
no poner su contraseña en argumentos o salidas.

## Archivos de Yesenia: SMB antes que control de pantalla

La lectura comprobada utiliza el NAS como puente hacia el recurso ya compartido
por Windows. En el VPS, este ejemplo consulta únicamente nombres de estados del
contrato solicitado, sin escribir en el equipo de Yesenia:

```bash
ssh -o BatchMode=yes -o ConnectTimeout=10 qnap-nasdolce-archive \
  '/usr/local/samba/bin/smbclient //192.168.1.79/Users -N -t 12 -c "cd USUARIO/Downloads; pwd; ls *61665889*"'
```

`-N` corresponde a la lectura existente de ese recurso de SERVIDOR; no probarlo
contra otros recursos o usarlo como alternativa a una denegación de permisos.
Para descargar un archivo seleccionado, usar `get` hacia la salida estándar o
un temporal propio, capturar los bytes fuera del repositorio y comprobar tamaño,
tipo y SHA-256. No usar `put`, `del`, `rename`, `mkdir` ni comandos de escritura.

Directorios comprobados de `USUARIO`:

- `Downloads`: descargas actuales, incluida documentación de STM.
- `Documents`: distinto de la carpeta en español de OneDrive.
- `OneDrive/Documentos` y `OneDrive/Escritorio`.
- `OneDrive/Documentos/Escritorio`: escritorio con archivos de trabajo recientes.
- `OneDrive/Documentos/Escritorio-SERVIDOR`: otra ruta, no asumir que contiene lo mismo.

Las carpetas de OneDrive pueden aparecer vacías o no exponer documentos
disponibles solo en la nube. No asegurar cobertura completa por listar una
carpeta. No abrir o sincronizar archivos masivamente ni modificar sus atributos
para intentar recuperar contenido.

## SSH de Yesenia: configuración existente y límites

En esta Mac, `~/.ssh/config` incluye `~/.ssh/yesenia.conf`. El alias `yesenia`
encamina a `10.77.217.2:22` mediante WireProxy bajo demanda, con cuenta dedicada
`yesenia-ssh`, llave exclusiva y host fijado en `~/.ssh/yesenia_known_hosts`.
La configuración privada está en `~/.config/wireguard/yesenia-wireproxy.conf`;
no revelar su contenido ni el de las llaves. No lanzar otro cliente simultáneo
con el mismo peer ni cambiar la ruta general de la Mac.

```bash
ssh -o BatchMode=yes -o ConnectTimeout=12 yesenia hostname
```

Un rechazo de conexión, un timeout, una denegación de autenticación y una falta
de permisos sobre archivos son resultados diferentes. Registrar el error exacto.
No atribuirlo a suspensión, equipo apagado o credencial incorrecta sin evidencia.
SSH no concede automáticamente acceso a las bases ni a la interfaz de CONTPAQi.

## Evidencia y continuidad

El 3 de diciembre de 2026 se comprobó lectura de SERVIDOR por SMB y se recuperaron
dos estados STM del contrato `61665889` desde Downloads. SSH a Yesenia rechazó
TCP/22. El montaje de Administración fue legible y mostró `@Recycle`; es un estado
observado, no una promesa de contenido o disponibilidad futura.

Para cada consulta conservar fuera de Git: fuente y ruta exactas, fecha, alcance,
conteos y errores, hashes de originales recuperados y documento descartado con
motivo. Una fecha de archivo o nombre parecido no prueba identidad, vigencia ni
una reparación ejecutada. Cotejar contrato, unidad y período antes de aplicar
datos financieros. Sustituir las partidas existentes, comprobar los doce meses
y el consolidado, y verificar que no se duplicaron gastos en el ERP.

Usar timeouts y búsquedas acotadas, con salida recuperable si la consulta queda
incompleta. Cerrar solamente conexiones y temporales propios; conservar los
montajes, VPN, servicios y sesiones ajenas. No crear Docker, bases o worktrees
para leer documentos. Los cambios versionados siguen el
[ciclo de trabajo](../agents/workflow.md).

Si estas rutas no bastan, indicar el archivo o capacidad que falta y el error
comprobado. No pasar automáticamente a AnyDesk, Escritorio remoto, navegador
visible o manejo de ventanas: eso requiere una instrucción específica del usuario.
