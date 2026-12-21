# Fuente del equipo líder para el reporte de clima

- **Necesidad:** separar el equipo que evalúa a Dirección de Ventas, Producción y Administración en la campaña «Diciembre 2026».
- **Unidad:** participante de una campaña, no respuesta individual publicada.
- **Fuente maestra:** `rrhh.Empleado.jefe_directo` y `nivel_organizacional`, administrados por Capital Humano. El vínculo estable es `empleado_id`; nombre y departamento son fotos del padrón en `ParticipanteClima`.
- **Fuente transaccional:** `ParticipanteClima` contiene el estado de envío y la referencia cifrada; `RespuestaClima` guarda el formulario completo y el departamento de la campaña. El reporte resuelve la referencia sólo dentro del cálculo agregado.
- **Comprobación en producción:** el 21/12/2026, la campaña 4 tenía cuatro participantes con nivel Jefatura y jefe directo Dirección. Los cuatro figuraban con formulario recibido; tres con autoría confirmada y uno registrado antes de ese control. No se consultó el contenido para identificar al participante.
- **Decisión:** `es_equipo_direccion` se fija al crear futuras campañas. Para la campaña existente se marcarán exactamente los cuatro participantes contrastados con el organigrama antes de publicar el nuevo corte. Cambios posteriores de jefe directo no alterarán la foto de la campaña.
- **Consumidores:** servicio de resultados, vista de Dirección y PDF. El equipo líder se muestra sólo por tema a Dirección; no se publican sus preguntas individuales ni sus respuestas abiertas. El total general conserva todos los formularios válidos.
- **Comparación histórica:** el PDF «Análisis de encuesta del clima laboral Enero 2026», confirmado por Dirección como resultado 2025, documenta 56 de 64 participantes y hallazgos cualitativos por tema. No contiene conteos por pregunta para calcular variaciones porcentuales equivalentes.
- **Límite:** los textos abiertos de 2026 se publican por departamento sólo después de revisión de privacidad; la vista de Dirección excluye los cuatro textos del equipo líder. La aprobación registra una huella del conjunto de formularios válidos: una nueva respuesta o exclusión desactiva los textos hasta otra revisión.
