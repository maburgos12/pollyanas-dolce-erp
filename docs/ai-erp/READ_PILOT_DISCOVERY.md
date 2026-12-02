# Descubrimiento y coordinación del piloto de lectura

Esta es la referencia común para los agentes de los proyectos de Mauricio. El
ERP de Pastelerías conserva los lectores, permisos y auditoría; los consumidores
no crean otra fuente ni una copia del piloto. Véase el [contrato de lectura y sus
límites](../runbooks/erp-read-pilot.md).

## Descubrir antes de implementar o consultar

1. Con las credenciales que ya tenga el consumidor, consultar
   `GET /api/ai-gateway/manifest/`. La sección `read_pilot` informa la existencia
   del piloto y su disponibilidad para esa identidad, sin cifras ni credenciales.
2. Usar únicamente las herramientas devueltas en `tools`. El detalle y OpenAPI
   existentes describen sus argumentos. El chat READ utiliza el mismo catálogo
   mediante `knowledge.discover`; descubrir no concede acceso.
3. Las capacidades `erp.read_sales` y `erp.read_inventory_differences` invocan
   el mismo servicio que `manage.py erp_read`. No suplantar `actor`, no enviar
   SQL y no otorgar shell, tokens, Reportes ni el puesto de participante para
   superar una denegación. La identidad HTTP proviene de la autenticación.
4. Si no hay conector o el servidor deniega el acceso, registrar ese estado.
   El agente de desarrollo puede conocer el contrato sin que el agente operativo
   tenga permiso para leer datos. Un fallo no autoriza usar cifras simuladas.

| Consulta | Clave y argumentos | Fuente y límites |
| --- | --- | --- |
| Ventas por rango y sucursal | `erp.read_sales`: `start_date`, `end_date`, `branch` opcional | Selección canónica, decimales exactos, comprobación del desglose; sin conteo de tickets. `coverage_accepted` acepta una fuente, no certifica todos los días/sucursales. |
| Diferencias mensuales | `erp.read_inventory_differences`: `month=YYYY-MM`, `branch` opcional, `limit` y `page` | Reporte productivo mensual guardado; no inventario integral de insumos/reventa. Conserva fuente incompleta, obsolescencia, null y estados independientes de saldo, trazabilidad, evidencia física y cierre documental. |

Los POST a `/api/ai-gateway/tools/CLAVE/invoke/` contienen exclusivamente
`{"arguments": {...}}`. No hace falta una API nueva, otra base, un sincronizador
Point, una cuenta de servicio adicional ni otro proveedor de IA. El participante
READ activo y el acceso actual a Reportes siguen siendo requisitos para ambas
consultas; tener otro permiso de ventas o un API key público no los sustituye.

## Comunicar sin repetir trabajo

- Antes de otra lectura o implementación, revisar el contrato, la tarea existente
  y su evidencia vigente. Referenciar el recibo o resultado ya disponible.
- Compartir un contexto compacto: necesidad, proyecto/empresa, consulta y filtros,
  fecha de consulta, fuente/fecha de fuente, alcance, estado, referencia de evidencia,
  responsable y siguiente paso. No copiar prompts completos ni datos personales.
- Una evidencia sólo se reutiliza con la misma identidad autorizada, filtros y
  alcance, dentro del periodo de vigencia del consumidor y después de revalidar
  acceso. No compartir resultados por la sola coincidencia del texto de la pregunta.
- El runtime READ ya deduplica consultas equivalentes dentro del turno. Conservar
  ese mecanismo; un seguimiento vuelve a consultar y una revocación invalida la
  proyección del historial. No añadir una caché global de cifras entre proyectos.
- Solicitudes de resumen a los nodos locales conservan UUID/recibo del
  [router existente](../runbooks/local-ai-router.md). Revisarlo antes de repetir
  inferencia. Los modelos reciben sólo evidencia saneada que el emisor ya pueda
  consultar; no reciben credenciales ni autoridad de negocio.
- Separar consulta realizada, fuente completa, decisión aprobada y acción aplicada.
  Fuente incompleta o desconocida no equivale a cero ni a conciliación cerrada.
- Mantener un responsable por tarea y actualizar el registro existente. No crear
  otra agenda, cron o tarea para el mismo trabajo ni enviar avisos externos sin
  autorización de comunicación.

## Aplicación por tipo de cerebro

| Consumidor | Descubrimiento y uso con acceso actual |
| --- | --- |
| Agentes de desarrollo Codex/Claude en este equipo | La instrucción global apunta a esta referencia, evitando copiar el contrato a cada repositorio. Comprobar su carga real al iniciar o continuar; sesiones abiertas no reciben contexto retroactivamente por editar un archivo. |
| Chat nativo READ del ERP | `knowledge(actor)` y `knowledge.discover` ofrecen exclusivamente las claves autorizadas. Se reutiliza el control de evidencia e historial existente. |
| Contextos de los agentes internos del ERP | `build_agent_context` carga `AGENTS.md` raíz y recibe ambas claves, referencia común y límite de permisos. Esto no modifica `allowed_tools_json` ni ejecuta un objetivo; comprobar aparte cada invocación y actor. |
| Agentes internos y conectores de Dirección/Marketing | Consultar el manifiesto con su identidad actual. Un registro `AgentDefinition` o un webhook de entrada no equivalen a autenticación de lectura del ERP. |
| Maya, tienda y atención a clientes | Conservar sus contratos públicos y su separación de credenciales. No ofrecer ventas internas ni diferencias mensuales al cliente por conocer el piloto. |
| Mac-IA y Mac-IA-02 | Resumen/verificación de evidencia autorizada mediante el router; no lectores privilegiados ni ejecutores de comandos. |
| Mar de Cortés, Mini ERP y ERP base genérico | Reutilizar el patrón y el conocimiento del contrato. Mantener separados empresas, credenciales y datos; una plantilla no acredita acceso ni despliegue del piloto en otro ERP. |

## Evidencia de adopción

Registrar por consumidor: ruta/proyecto y revisión, punto de descubrimiento,
identidad efectiva sin secretos, contratos encontrados, consulta probada o motivo
de denegación, fecha y referencia del resultado. Distinguir referencia instalada,
configuración descubierta, ejecución del conector y respuesta visible del modelo.
Una consulta administrativa no prueba una llamada del consumidor remoto. No
declarar todos los cerebros sincronizados por publicar esta documentación.
