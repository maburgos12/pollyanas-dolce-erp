/* Present only server-projected DTOs. Text supplied by the model is never an action. */
(() => {
  const escape = (value) => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;', '<':'&lt;', '>':'&gt;', '"':'&quot;', "'":'&#039;'}[c]));
  const statuses = {
    WAITING_INFORMATION:'Falta información', WAITING_SELECTION:'Elegir equipo', READY:'Lista para consultar',
    RUNNING:'En curso', REVALIDATION_REQUIRED:'Requiere revisión', COMPLETED:'Consulta completada',
    CANCELLED:'Cancelada', EXPIRED:'Vencida', complete:'Completada', error:'No completada',
    running:'En curso', pending:'Pendiente', approval_requested:'Requiere autorización',
    out_of_scope:'Fuera del alcance', AWAITING_CONFIRMATION:'Pendiente de confirmación', EXECUTED:'Acción ejecutada', REVIEW_REQUIRED:'Revisar falla existente',
  };
  const fields = {query:'Consulta', asset:'Equipo', query_or_asset:'Nombre o código del equipo', asset_selection:'Elegir uno de los equipos encontrados'};
  function date(value) {
    if (!value) return 'Sin fecha';
    const parsed = new Date(value.length === 10 ? `${value}T12:00:00` : value);
    return Number.isNaN(parsed.getTime()) ? escape(value) : escape(parsed.toLocaleString('es-MX', {dateStyle:'medium', ...(value.length === 10 ? {} : {timeStyle:'short'})}));
  }
  function badge(status) { return `<span class="agent-state">${escape(statuses[status] || 'Estado no reconocido')}</span>`; }
  function source(result) {
    return `<p class="agent-source">Fuente: ${escape((result.sources || []).join(', ') || 'No indicada')} · Consultado: ${date(result.as_of)}</p>`;
  }
  function asset(row) {
    if (!row || typeof row !== 'object') return '';
    return `<div class="agent-asset"><strong>${escape(row.nombre || 'Equipo sin nombre')}</strong><span>${escape(row.codigo)} · ${escape(row.sucursal || 'Sin sucursal indicada')}</span>${row.estado ? `<span>${escape(row.estado)}</span>` : ''}</div>`;
  }
  function workflow(row, interactive = false) {
    if (!row || typeof row.public_id !== 'string') return '';
    const actionable = ['WAITING_INFORMATION','WAITING_SELECTION','READY'].includes(row.status);
    const options = (row.options || []).map(option => `<li>${escape(option.position)}. ${option.available ? `${escape(option.asset?.nombre)} · ${escape(option.asset?.codigo)} · ${escape(option.asset?.sucursal || 'Sin sucursal indicada')}` : 'Opción ya no disponible'}</li>`).join('');
    return `<article class="agent-workflow">
      <div class="agent-result-head"><strong>${escape(row.asset?.nombre || row.query || 'Consulta de mantenimiento')}</strong>${badge(row.status)}</div>
      ${row.asset ? asset(row.asset) : ''}
      ${row.missing_fields?.length ? `<p>Falta: ${row.missing_fields.map(key => escape(fields[key] || 'Información adicional')).join(', ')}.</p>` : ''}
      ${options && row.status === 'WAITING_SELECTION' ? `<ol class="agent-options">${options}</ol>` : ''}
      ${source(row)}
      <p class="agent-source">Proceso actualizado: ${date(row.updated_at)} · Versión ${escape(row.version)}</p>
      <details class="agent-reference"><summary>Referencia del proceso</summary><code>${escape(row.public_id)}</code></details>
      ${interactive && actionable ? `<button type="button" class="agent-continue" data-workflow-id="${escape(row.public_id)}">Continuar en la conversación</button>` : ''}
      ${row.status === 'REVALIDATION_REQUIRED' ? '<p>La consulta requiere revisión antes de continuar.</p>' : ''}
    </article>`;
  }
  function table(title, rows, columns) {
    if (!Array.isArray(rows) || !rows.length) return `<p class="agent-no-data">${escape(title)}: sin registros en esta consulta.</p>`;
    return `<div class="agent-table-scroll" tabindex="0" role="region" aria-label="${escape(title)}"><table><caption>${escape(title)}</caption><thead><tr>${columns.map(([label]) => `<th scope="col">${escape(label)}</th>`).join('')}</tr></thead><tbody>${rows.map(row => `<tr>${columns.map(([,render]) => `<td>${render(row)}</td>`).join('')}</tr>`).join('')}</tbody></table></div>`;
  }
  const available = value => escape(value ?? 'No disponible');
  const money = (value, currency = 'MXN') => value == null ? 'No disponible' : `${escape(value)} ${escape(currency || 'Moneda no indicada')}`;
  const facts = rows => `<dl class="agent-facts">${rows.map(([label,value])=>`<div><dt>${escape(label)}</dt><dd>${value}</dd></div>`).join('')}</dl>`;
  function data(key, result) {
    const p = result.payload || {};
    if (key === 'knowledge.discover') return `<p>Consultas disponibles para esta conversación:</p><ul>${(p.tools || []).map(row=>`<li>${escape(row.display_name)}</li>`).join('')}</ul>`;
    if (key === 'erp.read_sales') return data('erp.get_sales_summary', {...result, payload:{...p,total_sales:p.amount_mxn,total_quantity:p.quantity}})
      + `<p>La aceptación corresponde a la selección de fuente; no acredita todos los días ni sucursales solicitados.</p>${table('Desglose por sucursal',p.branches,[['Sucursal',r=>escape(r.branch_name)],['Venta registrada',r=>money(r.total_sales)],['Cantidad',r=>available(r.total_quantity)]])}<p>${p.branch_sum_matches === true ? 'La suma por sucursal coincide con el resumen.' : 'No se certificó la coincidencia del desglose con el resumen.'} ${(p.limitations || []).map(escape).join(' ')}</p>`;
    if (key === 'erp.read_inventory_differences') {
      const physical = value => escape({NOT_AVAILABLE:'Sin conteo manual'}[value] || 'Estado físico no disponible');
      const documentary = value => escape({CLOSED:'Cerrado documentalmente',PENDING:'Pendiente'}[value] || 'No disponible');
      return `<p>${escape({source_incomplete:'Fuente incompleta; no acredita conciliación.',unavailable:'No hay corrida de auditoría disponible.',no_data:'Sin casos en este alcance; no acredita conciliación.',ok:'Proyección mensual consultada.'}[result.status] || 'Revisar estado de la fuente')}</p>
        <p>Mes: ${date(result.filters?.month)} · Última actualización de la fuente: ${date(p.updated_at)}.${p.stale || p.partial ? ' La proyección es parcial o requiere actualización.' : ''}</p>
        ${table('Diferencias de inventario productivo',p.items,[['Producto',r=>escape(r.product_name)],['Sucursal',r=>escape(r.branch)],['Inicial',r=>available(r.opening)],['Cierre',r=>available(r.closing)],['Calculado',r=>available(r.calculated)],['Diferencia',r=>available(r.difference)],['Saldo',r=>available(r.status)],['Trazabilidad',r=>available(r.traceability_status)],['Evidencia física',r=>physical(r.physical_status)],['Documental',r=>documentary(r.documentary_status)]])}
        <p>Página ${available(p.page)} · Casos en el alcance: ${available(p.total)}.${p.truncated ? ' Hay más casos; solicita la siguiente página.' : ''}</p><p>${(p.limitations || []).map(escape).join(' ')}</p>`;
    }
    if (['erp.get_sales_summary','erp.get_inventory_low_stock','erp.get_product_sales','erp.get_product_monthly_margin'].includes(key) && result.status === 'ambiguous' && p.selection_required) return `<p>Indica la sucursal que necesitas:</p><ul>${(p.items || []).map(row=>`<li>${escape(row.name)}</li>`).join('')}</ul>`;
    if (key === 'erp.get_sales_summary') {
      const f = result.filters || {};
      return `<p>Periodo: ${date(f.start_date)} a ${date(f.end_date)}${f.branch ? ` · ${escape(f.branch)}` : ''}.</p>
        ${facts([['Venta registrada',money(p.total_sales)],['Cantidad registrada',available(p.total_quantity)],['Tickets',available(p.total_tickets)]])}
        <p class="agent-source">Días con cobertura: ${available(p.coverage_days ?? p.days_count)}. ${p.coverage_accepted === true ? 'Cobertura aceptada por la fuente.' : p.coverage_accepted === false ? 'La fuente no confirma cobertura completa.' : 'Cobertura completa no indicada.'}</p>
        <p>La consulta conserva los límites de la fuente; no informa distribución de importes por ticket.${p.total_tickets == null ? ' El conteo de tickets no está disponible.' : ''}</p>`;
    }
    if (key === 'erp.get_product_sales') return `${table('Ventas por producto',p.items,[['Producto',r=>escape(r.product_name)],['Venta registrada',r=>money(r.total_sales)],['Cantidad',r=>available(r.total_quantity)],['Precio promedio vendido',r=>money(r.average_sale_price)]])}${p.truncated ? '<p>Hay más productos; precisa la búsqueda. Esta lista no representa el total.</p>' : ''}<p class="agent-source">${p.coverage_accepted === true ? 'Cobertura aceptada por la fuente.' : 'La fuente no confirma cobertura completa.'} ${(p.limitations || []).map(escape).join(' ')}</p>`;
    if (key === 'erp.get_product_monthly_margin') {
      if (!p.recipe) return '<p>No se encontró la receta solicitada.</p>';
      const cost = p.cost;
      return `<p><strong>${escape(p.recipe.nombre)}</strong> · Periodo: ${date(p.period)}</p>
        ${cost ? facts([['Materia prima por unidad',money(cost.materials)],['Mano de obra por unidad',money(cost.labor)],['Indirectos por unidad',money(cost.overhead)],['Empaque por unidad',money(cost.packaging)],['Fabricación por unidad',money(cost.manufacturing)],['Costo calculado',date(cost.actualizado_en)]]) : '<p>No hay costo mensual disponible; no equivale a costo cero.</p>'}
        ${table('Contribución mensual registrada',p.items,[['Sucursal',r=>escape(r.branch_name)],['Venta',r=>money(r.sales)],['Contribución',r=>money(r.contribution)],['Margen de contribución',r=>r.margin_percent == null ? 'No disponible' : `${escape(r.margin_percent)} %`],['Calculado',r=>date(r.actualizado_en)],['Limitaciones',r=>(r.warnings || []).map(escape).join(' ') ]])}
        ${p.truncated ? '<p>Hay más sucursales; precisa la consulta.</p>' : ''}<p class="agent-source">${(p.limitations || []).map(escape).join(' ')}</p>`;
    }
    if (key === 'erp.get_inventory_low_stock') {
      const f = p.freshness || {};
      const rows = p.items || [];
      return `${rows.length ? table('Existencias por debajo del mínimo',rows,[['Producto',r=>escape(r.product_name)],['Sucursal',r=>escape(r.branch_name)],['Existencias',r=>available(r.current_stock)],['Mínimo',r=>available(r.min_stock)],['Capturado',r=>date(r.captured_at)]]) : `<p>${f.source_snapshots_available === true ? 'No hay alertas de stock bajo en las capturas consultadas.' : 'No hay capturas de inventario disponibles para confirmar existencias.'}</p>`}
        ${p.truncated ? '<p>Hay más alertas; precisa la consulta.</p>' : ''}
        <p class="agent-source">Última captura de la fuente: ${date(f.source_latest_capture)} · Antigüedad al consultar: ${f.source_age_seconds == null ? 'No disponible' : `${escape(Math.floor(f.source_age_seconds / 3600))} horas`}. La fecha de consulta no es la fecha de captura.</p>`;
    }
    if (key === 'erp.search_recipes') return `${table('Recetas encontradas',p.items,[['Receta',r=>escape(r.nombre)],['Código',r=>available(r.codigo_point || null)],['Rendimiento',r=>`${available(r.rendimiento_cantidad)} ${escape(r.rendimiento_unidad || '')}`]])}${p.selection_required ? '<p>Hay varias opciones; precisa la receta o presentación.</p>' : ''}${p.truncated ? '<p>Hay más coincidencias fuera de esta consulta.</p>' : ''}`;
    if (key === 'erp.get_recipe_context') {
      if (!p.recipe) return '<p>No se encontró la receta solicitada.</p>';
      const labels = {AUTO_APPROVED:'Automático',NEEDS_REVIEW:'Pendiente de revisión',REJECTED:'Sin aprobar'};
      return `<p><strong>${escape(p.recipe.nombre)}</strong> · Rendimiento: ${available(p.recipe.rendimiento_cantidad)} ${escape(p.recipe.rendimiento_unidad || '')}</p>
        ${table('Ingredientes registrados',p.items,[['Ingrediente',r=>escape(r.insumo || r.texto_original)],['Cantidad',r=>available(r.cantidad)],['Unidad',r=>available(r.unidad || r.unidad_original || null)],['Vinculación',r=>escape(labels[r.estado_vinculacion] || 'No disponible')],['Componente',r=>r.tipo_linea === 'SUBSECCION' ? 'Desglose; no sumar otra vez' : 'Principal']])}
        ${p.truncated ? '<p>La lista de ingredientes está acotada.</p>' : ''}
        ${p.saved_cost_available ? table('Versiones guardadas de costo',p.cost_versions,[['Fecha',r=>date(r.creado_en)],['Materia prima',r=>money(r.costo_mp)],['Mano de obra',r=>money(r.costo_mo)],['Indirectos',r=>money(r.costo_indirecto)],['Total de la versión',r=>money(r.costo_total)],['Por unidad de rendimiento',r=>`${money(r.costo_por_unidad_rendimiento)} / ${escape(r.rendimiento_unidad || 'unidad no indicada')}`]]) : '<p>No hay versiones de costo guardadas; no equivale a costo cero.</p>'}
        ${p.costs_truncated ? '<p>Hay más versiones de costo fuera de esta consulta.</p>' : ''}
        <p class="agent-source">${(p.limitations || []).map(escape).join(' ')}</p>`;
    }
    if (key === 'erp.get_current_input_cost') {
      if (result.status === 'ambiguous') return `<p>Hay varias opciones o la búsqueda está acotada. Indica el nombre y la unidad que necesitas.</p>${table('Insumos encontrados',p.candidates,[['Insumo',r=>escape(r.insumo)],['Unidad base',r=>escape(r.unidad_base || 'No disponible')]])}${p.truncated ? '<p>Hay más opciones fuera de esta búsqueda; precisa el nombre.</p>' : ''}`;
      if (!p.insumo) return '<p>No se encontró un insumo con esta búsqueda.</p>';
      return `<p><strong>${escape(p.insumo)}</strong> · Unidad base: ${escape(p.unidad_base || 'No disponible')}</p>
        ${facts([['Costo de compra por unidad base',p.costo_unitario == null ? 'Sin costo registrado' : money(p.costo_unitario,p.moneda)],['Fecha del costo',date(p.fecha)],['Proveedor',escape(p.proveedor || 'No disponible')]])}
        <p>El costo corresponde a su fecha registrada; no es el costo de una receta. Se excluyen costos con fecha futura.</p>`;
    }
    if (['erp.get_purchase_requests','erp.get_purchase_orders'].includes(key)) {
      const request = key === 'erp.get_purchase_requests';
      const labels = {BORRADOR:'Borrador',EN_REVISION:'En revisión',APROBADA:'Aprobada',RECHAZADA:'Rechazada',ENVIADA:'Enviada',CONFIRMADA:'Confirmada',PARCIAL:'Parcial',CERRADA:'Cerrada'};
      const columns = request ? [['Folio',r=>escape(r.folio)],['Área',r=>escape(r.area)],['Solicitante',r=>escape(r.solicitante)],['Insumo',r=>escape(r.insumo)],['Cantidad',r=>available(r.cantidad)],['Requerida',r=>date(r.fecha_requerida)],['Estado',r=>escape(labels[r.estatus] || r.estatus)]] : [['Folio',r=>escape(r.folio)],['Proveedor',r=>escape(r.proveedor)],['Solicitud',r=>escape(r.solicitud_folio || 'Sin solicitud vinculada')],['Emisión',r=>date(r.fecha_emision)],['Entrega estimada',r=>date(r.fecha_entrega_estimada)],['Monto estimado (MXN)',r=>money(r.monto_estimado)],['Estado',r=>escape(labels[r.estatus] || r.estatus)]];
      return `${table(request ? 'Solicitudes clásicas de compra' : 'Órdenes clásicas de compra',p.items,columns)}${p.truncated ? '<p>Hay más registros; precisa la consulta.</p>' : ''}<p>${(p.limitations || ['Compras clásicas únicamente; no incluye compras departamentales ni especiales.']).map(escape).join(' ')}</p>`;
    }
    if (['incident.prepare','incident.followup','purchase.prepare'].includes(key)) return incident(p.incident);
    if (['purchase.search','purchase.get'].includes(key)) return table('Solicitudes de compra', p.requests, [['Folio',r=>escape(r.folio)],['Área',r=>escape(r.area)],['Solicitante',r=>escape(r.solicitante)],['Estado',r=>escape(r.estado)],['Artículos',r=>escape((r.items || []).map(i=>`${i.cantidad} ${i.unidad} · ${i.descripcion}`).join('; '))]]) + (p.truncated ? '<p>Hay más solicitudes; precisa la búsqueda.</p>' : '');
    if (key === 'purchase.requirements') return '<p>Se requiere área, solicitante, motivo y artículos. La cotización inicial y la evidencia son opcionales.</p>';
    if (['incident.search_reports','incident.get_report'].includes(key)) return table('Reportes encontrados', p.reports, [['Folio',r=>`#${escape(r.id)}`],['Reporte',r=>escape(r.titulo)],['Sucursal',r=>escape(r.sucursal)],['Estado',r=>escape(r.estatus_label)]]) + (p.truncated ? '<p>Hay más coincidencias; precisa la búsqueda.</p>' : '');
    if (key === 'incident.requirements') return `<p>Se necesita equipo, categoría, descripción y evidencia o justificación.</p><ul>${(p.categories || []).map(row => `<li>${escape(row.nombre)}</li>`).join('')}</ul>`;
    if (key === 'read.explain_limit') return `<p>${escape(p.message)}</p>`;
    if (result.status === 'no_data' && key !== 'erp.get_pending_maintenance') return '<p>No se encontraron registros con los filtros de esta consulta.</p>';
    if (key === 'erp.search_assets') return `${result.status === 'ambiguous' ? '<p>Hay varias coincidencias. Indica cuál equipo necesitas.</p>' : ''}${(p.items || []).map(asset).join('')}${p.truncated ? '<p>Hay más coincidencias; precisa la búsqueda.</p>' : ''}`;
    if (key === 'erp.get_asset_context') {
      const i = p.identidad || {};
      return `${asset(p.activo)}<dl class="agent-facts">${[['Ubicación',i.ubicacion],['Marca',i.marca],['Modelo',i.modelo],['Serie',i.numero_serie]].filter(([,v]) => v).map(([k,v]) => `<div><dt>${k}</dt><dd>${escape(v)}</dd></div>`).join('')}</dl>
        ${p.proximo_plan ? `<p><strong>Próximo plan:</strong> ${escape(p.proximo_plan.nombre)} · ${date(p.proximo_plan.proxima_ejecucion)}</p>` : '<p>Sin próximo plan registrado. Esto no demuestra ausencia de servicio.</p>'}
        ${table('Fallas abiertas',p.fallas_abiertas,[['Falla',r=>escape(r.titulo)],['Estado',r=>escape(r.estatus_label || r.estatus)],['Prioridad',r=>escape(r.prioridad_label || r.prioridad)]])}
        ${table('Órdenes recientes',p.ordenes_recientes,[['Folio',r=>escape(r.folio)],['Estado',r=>escape(r.estatus_label || r.estatus)],['Fecha',r=>date(r.fecha)]])}
        ${p.puede_ver_costos === true && p.costos ? `<dl class="agent-facts">${[['Adquisición','adquisicion'],['Mantenimiento acumulado','mantenimiento_total'],['Reposición','valor_reposicion']].filter(([,k]) => p.costos[k] != null).map(([label,k]) => `<div><dt>${label} (MXN)</dt><dd>${escape(p.costos[k])}</dd></div>`).join('')}</dl>` : ''}
        <p class="agent-source">Historial parcial: hasta ${escape(p.history?.event_limit ?? 10)} eventos por grupo.${p.history?.orders_truncated || p.history?.failures_truncated ? ' Hay más eventos fuera de esta consulta.' : ''}</p>`;
    }
    if (key === 'erp.get_pending_maintenance') return `${[['Vencidos','overdue'],['Próximos','upcoming'],['Sin fecha','missing_schedule'],['Inactivos o pausados','inactive_paused']].map(([label,bucket]) => `${table(label,p[bucket],[['Equipo',r=>escape(r.activo?.nombre)],['Plan',r=>escape(r.nombre)],['Fecha',r=>date(r.proxima_ejecucion)]])}${p.truncated?.[bucket] ? `<p>Más planes en ${escape(label.toLowerCase())}; consulta acotada.</p>` : ''}`).join('')}<p class="agent-source">Hasta ${date(p.fecha_hasta)}. La ausencia de un plan no demuestra ausencia de servicio.</p>`;
    if (key === 'workflow.list_pending') return (p.items || []).length ? p.items.map(row => workflow(row)).join('') : '<p>No hay consultas pendientes en este resultado.</p>';
    if (['workflow.prepare_asset_maintenance','workflow.resume_asset_maintenance'].includes(key)) return `${workflow(p.workflow)}${p.consultation ? data('erp.get_asset_context',{payload:p.consultation, status:'ok'}) : ''}`;
    return '';
  }
  function incident(row) {
    if (!row || typeof row.draft_id !== 'string') return '';
    if (row.kind === 'followup') return followup(row);
    if (row.kind === 'purchase') return purchase(row);
    if (row.status === 'EXECUTED') return `${asset(row.asset)}<p>Reporte creado · Folio de falla: <strong>#${escape(row.report_id)}</strong>.</p>${row.confirmed_at ? `<p class="agent-source">Confirmado: ${date(row.confirmed_at)}</p>` : ''}`;
    const fields = {activo_id:'Equipo', categoria_id:'Categoría', titulo:'Título', descripcion:'Qué ocurrió', prioridad:'Prioridad', justificacion_sin_foto:'Motivo de no adjuntar foto'};
    const missing = (row.missing_fields || []).map(key => escape(fields[key] || key)).join(', ');
    const labels = {WAITING_INFORMATION:'Falta información', AWAITING_CONFIRMATION:'Pendiente de tu confirmación', EXPIRED:'Propuesta vencida', REVIEW_REQUIRED:'Revisar falla existente'};
    return `${asset(row.asset)}<p><strong>${escape(labels[row.status] || 'Revisar propuesta')}</strong></p>
      <dl class="agent-facts">${Object.entries(row.fields || {}).filter(([key]) => !['activo_id','categoria_id'].includes(key)).map(([key,value]) => `<div><dt>${escape(fields[key] || key)}</dt><dd>${escape(value)}</dd></div>`).join('')}${row.categoria ? `<div><dt>Categoría</dt><dd>${escape(row.categoria)}</dd></div>` : ''}</dl>
      ${row.status === 'REVIEW_REQUIRED' ? `<p>Este equipo ya tiene fallas abiertas. Revisa su seguimiento antes de crear otra.</p><ul>${(row.existing_reports || []).map(report => `<li>#${escape(report.id)} · ${escape(report.titulo)}</li>`).join('')}</ul>` : ''}
      ${missing ? `<p>Falta: ${missing}. Puedes completar el reporte en esta conversación.</p>` : ''}
      ${row.status === 'AWAITING_CONFIRMATION' ? `<p>Al confirmar se creará el reporte en Fallas y quedará disponible para seguimiento en Mantenimiento.</p><button type="button" class="agent-continue" data-incident-id="${escape(row.draft_id)}" data-version="${escape(row.version)}" data-hash="${escape(row.payload_hash)}">Confirmar y crear reporte</button>` : ''}`;
  }
  function evidence(row, allowedStates) {
    const files = row.files || [];
    if (!files.length) return '';
    // Mirror the evidence endpoints; presentation never grants access.
    if (!allowedStates.includes(row.status)) {
      const reason = row.status === 'EXPIRED'
        ? 'La propuesta venció; sus adjuntos no se pueden abrir desde esta propuesta.'
        : 'Los adjuntos no están disponibles en el estado actual de esta propuesta.';
      return `<p>${reason}</p><ul>${files.map(f=>`<li style="overflow-wrap:anywhere">${escape(f.nombre)}</li>`).join('')}</ul>`;
    }
    return `<div class="agent-evidence-list">${(row.files || []).map(f=>`<a href="${escape(f.url)}" target="_blank" rel="noopener">${f.mime === 'application/pdf' ? '<span>PDF</span>' : `<img src="${escape(f.url)}" alt="${escape(f.nombre)}" loading="lazy">`}<span>${escape(f.nombre)}</span></a>`).join('')}</div>`;
  }
  function followup(row) {
    const report = row.report || {};
    const values = row.fields || {};
    const completed = row.status === 'EXECUTED';
    return `<p><strong>#${escape(report.id || row.report_id || '')} · ${escape(report.titulo || 'Reporte pendiente de identificar')}</strong></p>
      <p>${escape(report.sucursal)} · Proveedor: ${escape(report.proveedor || 'Sin proveedor registrado')}</p>
      <dl class="agent-facts">
        <div><dt>${completed ? 'Estado registrado' : 'Estado propuesto'}</dt><dd>${escape(values.estatus === 'resuelto' ? 'Finalizado' : 'En proceso')}</dd></div>
        ${values.fecha_trabajo_finalizado ? `<div><dt>Trabajo finalizado</dt><dd>${date(values.fecha_trabajo_finalizado)}</dd></div>` : ''}
        ${report.costo_estimado != null ? `<div><dt>Cotización base conservada (MXN)</dt><dd>${escape(report.costo_estimado)}</dd></div>` : ''}
      </dl>
      <p class="agent-answer">${escape(values.comentario)}</p>
      <p>Esta acción conserva proveedor e importes. No registra ni autoriza pagos.</p>
      ${row.missing_fields?.length ? `<p>Falta: ${row.missing_fields.map(k=>escape({report_id:'Identificar el reporte',comentario:'Comentario',fecha_trabajo_finalizado:'Fecha real del trabajo','fotografías':'Evidencias'}[k] || k)).join(', ')}.</p>` : ''}
      ${row.status === 'REVIEW_REQUIRED' ? '<p>El reporte cambió. Consulta su ficha y prepara una nueva propuesta.</p>' : ''}
      ${evidence(row, ['AWAITING_CONFIRMATION', 'EXECUTED'])}
      ${completed ? `<p>Actualización registrada en el reporte #${escape(row.report_id)}.</p><p class="agent-source">Registrada: ${date(row.confirmed_at)}</p>` : row.status === 'AWAITING_CONFIRMATION' ? `<p>${row.files?.length ? `Evidencias asociadas: ${escape(row.files.length)}.` : 'Puedes asociar imágenes o PDFs antes de confirmar.'}</p><label>Evidencias de este reporte<input type="file" multiple accept="image/jpeg,image/png,image/webp,application/pdf" data-followup-files="${escape(row.draft_id)}"></label><button type="button" class="agent-continue" data-followup-upload="${escape(row.draft_id)}" data-version="${escape(row.version)}" data-hash="${escape(row.payload_hash)}">Asociar evidencias</button><button type="button" class="agent-continue" data-incident-id="${escape(row.draft_id)}" data-version="${escape(row.version)}" data-hash="${escape(row.payload_hash)}"${row.missing_fields?.length ? ' disabled' : ''}>Confirmar actualización del reporte</button>` : ''}`;
  }
  function purchase(row) {
    const values = row.fields || {};
    const completed = row.status === 'EXECUTED';
    const identityKnown = Boolean(values.area_id && values.solicitante_id);
    const missing = {area_id:'Área',solicitante_id:'Solicitante',motivo:'Motivo',justificacion_extraordinaria:'Justificación extraordinaria',items:'Artículos'};
    return `<p><strong>${completed ? `Solicitud ${escape(row.folio)} creada y enviada a Compras` : 'Solicitud extraordinaria de compra'}</strong></p>
      <p>${escape(row.area || 'Área por identificar')} · Solicitante: ${escape(row.solicitante || 'Por identificar')}</p>
      <p>${escape(values.motivo)}</p>
      ${table('Artículos solicitados',row.items,[['Artículo',i=>escape(i.descripcion)],['Cantidad',i=>`${escape(i.cantidad)} ${escape(i.unidad)}`],['Unitario (MXN)',i=>escape(i.costo_unitario_estimado ?? 'Sin cotización')],['Total productos (MXN)',i=>escape(i.precio_total ?? 'Sin cotización')],['Vendedor informado',i=>escape(i.vendedor_reportado || 'Por identificar')]])}
      ${values.compra_reportada ? '<p><strong>Compra reportada por el usuario.</strong> Pendiente de regularización; todavía no registra pago, autorización ni recepción.</p>' : ''}
      <dl class="agent-facts">
        ${values.envio_global != null ? `<div><dt>Envío global (MXN), sin repartir</dt><dd>${escape(values.envio_global)}</dd></div>` : ''}
        ${values.total_reportado != null ? `<div><dt>Total reportado (MXN)</dt><dd>${escape(values.total_reportado)}</dd></div>` : ''}
        ${values.entrega_estimada ? `<div><dt>Entrega estimada, pendiente de recibir</dt><dd>${date(values.entrega_estimada)}</dd></div>` : ''}
      </dl>
      <p>La captura de compra es opcional. No sustituye la factura; puedes incorporarla después.</p>
      ${evidence(row, ['WAITING_INFORMATION', 'AWAITING_CONFIRMATION', 'EXECUTED'])}
      ${row.missing_fields?.length ? `<p>Falta: ${row.missing_fields.map(k=>escape(missing[k] || k)).join(', ')}. Continúa esta misma propuesta en la conversación.</p>` : ''}
      ${row.status === 'REVIEW_REQUIRED' ? `<p>Ya existe una solicitud con estos artículos; revísala antes de duplicarla.</p><ul>${(row.existing_requests || []).map(r=>`<li>${escape(r.folio)}</li>`).join('')}</ul>` : ''}
      ${completed ? `<p><a href="${escape(row.url)}">Abrir solicitud ${escape(row.folio)}</a></p><p class="agent-source">Confirmada: ${date(row.confirmed_at)}</p>` : ['WAITING_INFORMATION','AWAITING_CONFIRMATION'].includes(row.status) ? `
        ${identityKnown ? '' : '<p>Identifica el área y el solicitante en la conversación antes de asociar la evidencia.</p>'}
        <label>Evidencia opcional de esta compra<input type="file" multiple accept="image/jpeg,image/png,image/webp,application/pdf" data-followup-files="${escape(row.draft_id)}"${identityKnown ? '' : ' disabled'}></label>
        <button type="button" class="agent-continue" data-followup-upload="${escape(row.draft_id)}" data-domain="purchases" data-version="${escape(row.version)}" data-hash="${escape(row.payload_hash)}"${identityKnown ? '' : ' disabled'}>Asociar captura</button>
        ${row.status === 'AWAITING_CONFIRMATION' ? `<p>Al confirmar se crea la solicitud a nombre de ${escape(row.solicitante)}. No se ejecuta ningún pago ni recepción.</p><button type="button" class="agent-continue" data-incident-id="${escape(row.draft_id)}" data-domain="purchases" data-version="${escape(row.version)}" data-hash="${escape(row.payload_hash)}">Confirmar y enviar solicitud</button>` : ''}` : ''}`;
  }
  function tool(call) {
    const wrapper = call.result || call.payload || {};
    const result = wrapper.result || {};
    const key = call.tool_key || ({erp_explain_read_limit:'read.explain_limit',erp_search_assets:'erp.search_assets',erp_get_asset_context:'erp.get_asset_context',erp_get_pending_maintenance:'erp.get_pending_maintenance',erp_list_pending_workflows:'workflow.list_pending',erp_prepare_asset_maintenance:'workflow.prepare_asset_maintenance',erp_resume_asset_maintenance:'workflow.resume_asset_maintenance'}[call.tool_name]);
    const error = call.status === 'error' || Boolean(wrapper.error);
    const approval = call.status === 'approval_requested' || call.requires_approval === true;
    const complete = call.status === 'complete' && !error && !approval;
    const html = complete ? data(key,result) : '';
    const incidentStatus = ['incident.prepare','incident.followup','purchase.prepare'].includes(key) ? result.payload?.incident?.status : null;
    return `<section class="agent-tool${error ? ' is-error' : ''}"><div class="agent-result-head"><strong>${escape(call.tool_display_name || 'Consulta del ERP')}</strong>${badge(error ? 'error' : incidentStatus || (approval ? 'approval_requested' : complete && result.status === 'out_of_scope' ? 'out_of_scope' : call.status))}</div>
      ${error ? '<p>No se pudo completar esta consulta. Revisa tu acceso o intenta consultar nuevamente.</p>' : approval ? '<p>La acción requiere autorización; no se presenta como ejecutada.</p>' : html || `<p>${escape(call.summary || (complete ? 'El servidor registró el resultado.' : 'Esperando resultado del servidor.'))}</p>`}
      ${html ? source(result) : ''}</section>`;
  }
  function response(message) {
    const content = escape(message.content || (message.status === 'streaming' ? 'Consultando el ERP…' : ''));
    const receipts = (message.receipts || []).map(row => `<section class="agent-tool"><div class="agent-result-head"><strong>Comprobante del ERP</strong>${badge(row.status)}</div>${incident(row)}</section>`).join('');
    const tools = (message.tool_calls || []).map(tool).join('');
    const prose = message.presentation === 'natural' || message.role === 'user' || (!tools && !receipts)
      ? `<p class="agent-answer">${content}</p>`
      : `<details class="agent-full-response"><summary>Detalle técnico de la consulta</summary><p>${content}</p></details>`;
    const cost = message.cost;
    const consumption = cost ? `<details class="agent-reference"><summary>Consumo estimado de esta consulta</summary>
      <p>Consumo estimado: ${cost.estimated_usd == null ? 'no disponible' : `USD ${escape(cost.estimated_usd)}`}.</p>
      <p>Reserva preventiva del piloto: ${cost.reserved_usd == null ? 'no disponible' : `USD ${escape(cost.reserved_usd)}`}.</p>
      ${cost.unmeasured_calls ? `<p>Estimación parcial: ${escape(cost.unmeasured_calls)} llamadas sin consumo informado.</p>` : ''}
      <p class="agent-source">Referencia a tarifa estándar, incluida la voz. No es un cargo confirmado de OpenAI; caché, escritura de caché y recargos pueden cambiar el importe. La reserva controla el límite del piloto y no se devuelve automáticamente.</p></details>` : '';
    return `${prose}${receipts}${tools}${consumption}`;
  }
  globalThis.ERPAgentView = {escape, date, badge, workflow, tool, incident, response};
})();
