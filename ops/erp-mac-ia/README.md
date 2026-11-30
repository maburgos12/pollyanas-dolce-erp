# Ejecutor Mac-IA-02

## Avisos de conectividad de ambos equipos

`pastelerias-mac-ia-connectivity.timer` vigila **Mac-IA Debian y Mac-IA-02**
desde el VPS, independientemente de la cola y de la revisión diaria Debian.
Usa el probe SSH restringido existente, sin inferencia ni cambios en expedientes.
`busy` significa conectado; no se interrumpe trabajo ni se ocupa su turno.
Comprueba ambos nodos 60 segundos después de terminar cada ronda, con timeout
de 20 segundos por nodo. Avisa por Telegram tras 180 segundos desde el primer
fallo observado, y una vez al recuperarse. La detección incluye el intervalo
de sondeo; no promete un aviso a los tres minutos exactos del apagado físico.

Reutiliza el destinatario/credencial del vigilante diario con `LoadCredential`
y el transporte validado de `scripts/vps_backup_alerts.py`. Conserva un estado
por nodo en `/var/lib/pastelerias-mac-ia-connectivity/state.json`, privado y
persistido atómicamente. Sin confirmación del destinatario y del ID de mensaje,
no avanza la deduplicación y reintenta; un fallo de envío no omite el otro nodo.
Una respuesta incierta de Telegram puede producir un duplicado al reintentar.
No envía recuperación al arrancar sano si no había una caída previamente avisada.
Un estado corrupto inicia observación nueva y deja un evento en journal.

Instalar sólo después de merge, CI y despliegue oficial de la revisión revisada:

```sh
bash ops/erp-mac-ia/install_connectivity.sh
systemctl status pastelerias-mac-ia-connectivity.timer --no-pager
journalctl -u pastelerias-mac-ia-connectivity.service -n 20 --no-pager
```

Los eventos registran nodo, conexión, fallo de envío y último recibo; no incluyen
claves, entradas del modelo ni stderr remoto. El servicio no depende de Docker
ni de la base ERP. El vigilante diario anterior permanece activo y conserva
su función: comprobar entrega del reporte, que no acredita salud de ambos nodos.
El monitor y Telegram necesitan que el VPS y su salida de red estén disponibles.

Pruebas: `python3 -m unittest discover -s ops/erp-mac-ia -p 'test_connectivity*.py'`.
Para verificar entrega real sin desconectar equipos, importar el módulo publicado
y ejecutar `check` con estado temporal exclusivo, reloj controlado y probe falso:
primera ronda caída, segunda a +180s y tercera recuperada. El emisor real debe
anteponer **PRUEBA CONTROLADA**, comprobar cuatro recibos (caída/recuperación
de cada nodo), y no escribir en el estado operativo ni tocar túneles/modelos.
Aceptación de Telegram no acredita lectura del mensaje por el destinatario.

Reversión: deshabilitar sólo `pastelerias-mac-ia-connectivity.timer`; conservar
su estado para diagnóstico. No detener los modelos, router o vigilante diario.

## Piloto de resúmenes

Código de producción: `/opt/pastelerias-erp/ops/erp-mac-ia/worker.py`, desplegado
únicamente mediante merge + `scripts/deploy_web_safe.sh` (no copiar código al VPS).
Lee/escribe la **cola técnica**, nunca los expedientes originales. El host ejecuta
comandos Django de nombre fijo por Docker, no instrucciones elegidas por el modelo.

Después del despliegue:

```sh
install -m 644 ops/erp-mac-ia/pastelerias-mac-ia.service /etc/systemd/system/
install -m 644 ops/erp-mac-ia/pastelerias-mac-ia.timer /etc/systemd/system/
systemd-analyze verify /etc/systemd/system/pastelerias-mac-ia.{service,timer}
systemctl daemon-reload
docker compose exec -T web python manage.py mac_ia_jobs enable
systemctl enable --now pastelerias-mac-ia.timer
```

La credencial del modelo va en `/etc/pastelerias-mac-ia/api.key`, root:root 0600,
directorio 0700, por canal SSH fijado. Nunca en argumentos, logs, Git ni `.env`.
El ejecutor usa exclusivamente HTTPConnection a 127.0.0.1:18125 (sin proxies),
llave Bearer y alias `pastelerias-qwen3-8b`. La cuenta SSH exclusiva aplica el
fragmento `81-pastelerias-mac-ia-02-llm.conf` y authorized_keys con
`restrict,port-forwarding,permitlisten="127.0.0.1:18125"`; sin sesiones.
La Mac mantiene el túnel saliente con su llave dedicada, distinta a gestión.

Horario Celery: una hora, alta idempotente por `mac_ia_jobs enable`; el setup global
de horarios no se modifica. Timer del VPS: un trabajo cada minuto después de acabar
el anterior. Flock + bloqueo PostgreSQL + lease de 12 minutos; HTTP 300 segundos,
salida 192 tokens, hasta 4 casos, máximo 8 trabajos pendientes/en ejecución.
Fallo de salud no consume turno ni inicia inferencia. Fallos de inferencia tienen
hasta 3 intentos con espera de 5/10 minutos; luego revisión técnica. No API pagada.
Un proceso interrumpido se recupera al vencer el lease; la respuesta vieja se rechaza.

Lectura: últimas 2,000 tareas, ventana móvil de 7 días, fuentes de inventario y roles
demanda/producción/compras/dirección del plan. Se conserva cada rol; duplicados del
mismo expediente se agrupan usando la evidencia más reciente, no IDs/horas nuevos.
Sólo estado/prioridad y conteos enteros de lista permitida; no notas, nombres,
montos ni documentos. Si hay más de 2,000 fuentes, no se crean resúmenes parciales.
Historial de firmas: últimos 2,000 trabajos; revisar retención antes de ampliar el
piloto. Reutilizar evidencia idéntica puede reutilizar un resumen anterior: la hora
de generación no prueba una verificación nueva del expediente operativo.

```sh
# Diagnóstico compacto / pausa / inspección de servicio
docker compose exec -T web python manage.py mac_ia_jobs status
docker compose exec -T web python manage.py mac_ia_jobs disable
systemctl stop pastelerias-mac-ia.timer
journalctl -u pastelerias-mac-ia.service -n 30 --no-pager
```

Desactivar impide nuevas tomas; una inferencia ya tomada puede terminar y guardar
sólo su resumen técnico. Para detenerla inmediatamente, parar también el servicio;
quedará su lease hasta caducar. No borrar historial ni cambiar tareas originales.
Ver el panel `/orquestacion/#mac-ia-02` con los permisos habituales. Contacto y
último éxito se muestran con hora; no interpretar un estado histórico como salud
actual. Tokens son locales, no dinero ahorrado. FileVault exige desbloqueo/inicio
de sesión después de reiniciar la Mac; mantener corriente, tapa abierta e Internet.

Pruebas: `python manage.py test orquestacion.tests_local_ai`; ejecutor:
`python -m unittest discover -s scripts/tests -p test_mac_ia_worker.py`.
