# Comodines de inventarios: fuentes y alcance

Fecha: 2026-12-14. Diagnóstico productivo y metadatos PostgreSQL locales de la tarea `rrhh-comodines-inventario-20261214`.

| Concepto | Fuente existente | Identidad y consumidor | Decisión |
| --- | --- | --- | --- |
| Persona | `rrhh.Empleado.usuario_erp` | Empleado102, usuario95 Guadalupe Ramos; coincidencia explícita del vínculo, Matriz1 | Reutilizar; no cambiar adscripción |
| Sucursal operativa principal | `core.UserProfile.sucursal` | Perfil95→Matriz1; app y módulos móviles | Conservar; sin convertirla en lista |
| Cobertura de inventario | `inventario.AccesoConteoSucursal` | Único usuario/sucursal; `activo`, `capturar`, `revisar` | Reutilizar; Capital Humano administra captura; conserva revisión independiente |
| Catálogo sucursal | `core.Sucursal` | Matriz1, Payán2, Glorias7, Colosio3, Nío9, códigos canónicos verificados | Sólo operativas; no crear aliases ni sucursales |
| Observación física | `ConteoSucursal` y lecturas/eventos | Conteo fija sucursal, responsable y actor | No cambiar conteos anteriores ni existencias Point |

Guadalupe no tenía coberturas al diagnóstico; nombres y códigos cotejados en producción. La configuración de sus cuatro sucursales adicionales se ejecuta sólo después de publicación y queda auditada por el mismo formulario de Capital Humano. La sucursal principal completa las cinco autorizadas. No se crea un registro paralelo ni un rol global. Desactivar comodín retira captura explícita; conserva historial y permisos de revisión preexistentes.

Metadatos: `inventario_fuentes_datos --term conteo --term usuario --term sucursal`, salida privada `sources.log`. Consultas operativas: empleado vinculado/usuario activo, perfil, accesos de usuario95 y cinco sucursales por código exacto; sin extracción de nómina ni credenciales. La app permite seleccionar entre principal y permisos de captura activos; los permisos sólo de revisión siguen en su flujo central. Cambiar la selección no afecta otras apps ni otras pestañas.
