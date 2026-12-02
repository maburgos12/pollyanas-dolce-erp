const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const context = vm.createContext({});
vm.runInContext(fs.readFileSync('static/js/orquestacion/agent-results.js', 'utf8'), context);
const view = context.ERPAgentView;
const hostile = '<img src=x onerror="alert(1)">';
const purchase = {kind:'purchase',draft_id:'purchase-test',status:'AWAITING_CONFIRMATION',version:1,payload_hash:'test-hash',area:'Producción',solicitante:'Carolina',
  fields:{area_id:1,solicitante_id:2,motivo:hostile,compra_reportada:true,envio_global:'129.00',total_reportado:'342.84'},
  items:[{descripcion:'Glicerina',cantidad:'2',unidad:'frasco',costo_unitario_estimado:'40.42',precio_total:'80.84'}],missing_fields:[],files:[]};
const purchaseHtml = view.incident(purchase);
assert(purchaseHtml.includes('40.42'));
assert(purchaseHtml.includes('sin repartir'));
assert(purchaseHtml.includes('captura de compra es opcional'));
assert(purchaseHtml.includes('data-domain="purchases"'));
assert(purchaseHtml.includes('Confirmar y enviar solicitud'));
assert(!purchaseHtml.includes('<img src=x'));
assert(!view.incident({...purchase,status:'EXECUTED',folio:'SCD-TEST',url:'/compras/departamentales/1/'}).includes('data-incident-id'));
assert(view.incident({...purchase,status:'WAITING_INFORMATION',fields:{},missing_fields:['area_id']}).includes(' disabled>Asociar captura'));
const wf = {public_id:'a" onmouseover="alert(1)',status:'WAITING_SELECTION',version:3,query:hostile,missing_fields:['asset'], options:[{position:1,available:false},{position:2,available:true,asset:{nombre:hostile,codigo:'TEST'}}]};
const html = view.workflow(wf,true);
assert(!html.includes('<img'));
assert(html.includes('&lt;img'));
assert(html.includes('Opción ya no disponible'));
assert(html.includes('2. '));
assert(html.includes('Continuar en la conversación'));
for (const status of ['RUNNING','REVALIDATION_REQUIRED','COMPLETED','CANCELLED','EXPIRED']) assert(!view.workflow({...wf,status},true).includes('data-workflow-id'));
const p = {activo:{nombre:hostile,codigo:'EQ1'},identidad:{marca:'Marca'},puede_ver_costos:false,costos:{adquisicion:'987.65'},history:{event_limit:10,orders_truncated:true},ordenes_recientes:[{folio:'OM1',estatus_label:'Pendiente',fecha:'2026-10-08'}]};
const call = {tool_key:'erp.get_asset_context',tool_display_name:'Consultar ficha',status:'complete',result:{result:{status:'ok',sources:['activos.Activo'],as_of:'2026-10-08T10:00:00Z',payload:p}}};
const result = view.tool(call);
assert(!result.includes('<img'));
assert(!result.includes('987.65'));
assert(result.includes('Historial parcial'));
assert(result.includes('OM1'));
assert(result.includes('activos.Activo'));
assert(view.tool({...call,status:'error'}).includes('No completada'));
assert(!view.tool({...call,status:'error'}).includes('OM1'));
assert(view.tool({...call,requires_approval:true}).includes('no se presenta como ejecutada'));
assert(!view.tool({...call,requires_approval:true}).includes('OM1'));
p.puede_ver_costos=true;
assert(view.tool(call).includes('987.65'));
assert(view.tool({tool_key:'workflow.resume_asset_maintenance',status:'complete',result:{result:{status:'COMPLETED',payload:{workflow:{...wf,status:'COMPLETED'},consultation:p}}}}).includes('OM1'));
assert(view.tool({status:'complete',tool_key:'read_unavailable',result:{}}).includes('El servidor registró el resultado'));
assert(!view.tool({status:'running',...call,status:'running'}).includes('OM1'));
assert(view.escape(null)==='');
const business = (key,payload,status='ok',filters={}) => view.tool({tool_key:key,status:'complete',result:{result:{status,payload,filters,sources:['Fuente verificada'],as_of:'2026-10-12T18:00:00Z'}}});
const salesHtml=business('erp.get_sales_summary',{total_sales:'1234.125000',total_quantity:7,total_tickets:null,coverage_days:2,coverage_accepted:false,coverage_reason:'partial_coverage_retained_priority_source',limitations:{ticket_count_available:false}},'ok',{start_date:'2026-10-10',end_date:'2026-10-12'});
assert(salesHtml.includes('1234.125000 MXN'));
assert(salesHtml.includes('Tickets'));
assert(salesHtml.includes('No disponible'));
assert(salesHtml.includes('La fuente no confirma cobertura completa.'));
assert(!salesHtml.includes('partial_coverage_retained_priority_source'));
assert(salesHtml.includes('10 oct 2026'));
assert(salesHtml.includes('Fuente verificada'));
assert(salesHtml.includes('Consultado:'));
assert(business('erp.get_sales_summary',{total_sales:null,total_quantity:null,total_tickets:null},'no_data').includes('No disponible'));
const inventoryHtml=business('erp.get_inventory_low_stock',{items:[{product_name:hostile,branch_name:'Centro',current_stock:0,min_stock:2,captured_at:'2026-10-09T18:00:00Z'}],truncated:true,freshness:{source_snapshots_available:true,source_latest_capture:'2026-10-09T18:00:00Z',source_age_seconds:259200}});
assert(inventoryHtml.includes('Existencias'));
assert(inventoryHtml.includes('<td>0</td>'));
assert(inventoryHtml.includes('Capturado'));
assert(inventoryHtml.includes('Antigüedad'));
assert(inventoryHtml.includes('72 horas'));
assert(inventoryHtml.includes('Hay más'));
assert(inventoryHtml.includes('&lt;img'));
assert(!inventoryHtml.includes('<img'));
assert(business('erp.get_inventory_low_stock',{items:[],freshness:{source_snapshots_available:true,source_latest_capture:'2026-10-11T18:00:00Z',source_age_seconds:86400}},'no_data').includes('No hay alertas de stock bajo'));
assert(business('erp.get_inventory_low_stock',{items:[],freshness:{source_snapshots_available:false}},'no_data').includes('No hay capturas de inventario disponibles'));
const candidateHtml=business('erp.get_current_input_cost',{candidates:[{insumo_id:897654,insumo:hostile,unidad_base:'kg'},{insumo_id:897655,insumo:'Harina blanca',unidad_base:'kg'}],truncated:true},'ambiguous');
assert(candidateHtml.includes('Hay varias opciones'));
assert(candidateHtml.includes('Harina blanca'));
assert(candidateHtml.includes('kg'));
assert(!candidateHtml.includes('897654'));
assert(!candidateHtml.includes('<img'));
const currentCost=business('erp.get_current_input_cost',{insumo:'Harina',unidad_base:'kg',costo_unitario:'42.125000',moneda:'USD',fecha:'2026-10-08',proveedor:hostile});
assert(currentCost.includes('42.125000 USD'));
assert(currentCost.includes('8 oct 2026'));
assert(!currentCost.includes('<img'));
assert(business('erp.get_current_input_cost',{insumo:'Harina',unidad_base:'kg',costo_unitario:null},'no_data').includes('Sin costo registrado'));
for (const [key,row,label] of [['erp.get_purchase_requests',{folio:'SC-TEST',insumo:hostile,cantidad:2,estatus:'PENDIENTE',area:'Producción',fecha_requerida:'2026-10-12'},'SC-TEST'],['erp.get_purchase_orders',{folio:'OC-TEST',proveedor:hostile,monto_estimado:null,estatus:'EMITIDA'},'OC-TEST']]) {
  const rendered=business(key,{items:[row],truncated:true,limitations:['Compras clásicas únicamente; no incluye compras departamentales.']});
  assert(rendered.includes(label)); assert(rendered.includes('Estado')); assert(rendered.includes('Hay más'));
  assert(rendered.includes('departamentales')); assert(!rendered.includes('<img')); assert(rendered.includes('&lt;img'));
  assert(business(key,{items:[],limitations:['Compras clásicas únicamente; no incluye compras departamentales.']},'no_data').includes('departamentales'));
}
const discoveryHtml=business('knowledge.discover',{tools:[{key:'erp.get_sales_summary',display_name:hostile,argument_schema:{properties:{sql:{type:'string'}}},name:'internal-name'}],version:'secret-hash'});
const pilotSales = business('erp.read_sales',{amount_mxn:'0.30',quantity:'2',total_tickets:null,coverage_accepted:true,coverage_days:1,branch_sum_matches:true,branches:[{branch_name:hostile,total_sales:'0.30',total_quantity:'2'}]});
assert(pilotSales.includes('0.30 MXN'));
assert(pilotSales.includes('selección de fuente'));
assert(pilotSales.includes('&lt;img'));
assert(!pilotSales.includes('<img'));
const pilotInventory = business('erp.read_inventory_differences',{items:[{product_name:hostile,branch:'Centro',opening:null,closing:'9',difference:'-1',traceability_status:'Pendiente de conciliar',physical_status:'NOT_AVAILABLE',documentary_status:'PENDING'}],page:1,total:2,truncated:true,updated_at:'2026-10-31',limitations:['Saldo y evidencia física son estados distintos.']},'source_incomplete');
assert(pilotInventory.includes('Fuente incompleta'));
assert(pilotInventory.includes('No disponible'));
assert(pilotInventory.includes('Diferencia'));
assert(pilotInventory.includes('Documental'));
assert(pilotInventory.includes('Hay más'));
assert(pilotInventory.includes('&lt;img'));
assert(!pilotInventory.includes('<img'));
assert(!pilotInventory.includes('NEEDS_EXPLANATION'));
assert(discoveryHtml.includes('&lt;img'));
for (const private of ['secret-hash','argument_schema','internal-name','erp.get_sales_summary','sql','<img']) assert(!discoveryHtml.includes(private));
assert(business('erp.get_sales_summary',{selection_required:true,items:[{code:'PRIVATE-ID',name:hostile}]},'ambiguous').includes('Indica la sucursal'));
assert(!business('erp.get_sales_summary',{selection_required:true,items:[{code:'PRIVATE-ID',name:hostile}]},'ambiguous').includes('PRIVATE-ID'));
const naturalBusiness=view.response({role:'assistant',presentation:'natural',content:'Hay ventas registradas.',tool_calls:[{tool_key:'erp.get_sales_summary',status:'complete',result:{result:{payload:{total_sales:'12',total_tickets:null},sources:['Fuente verificada'],as_of:'2026-10-12T18:00:00Z'}}}]});
assert(naturalBusiness.includes('Fuente verificada')); assert(naturalBusiness.includes('Consultado:'));
const documentEvidence = {mime:'application/pdf', nombre:hostile, url:'/private/factura/'};
const pdfEvidenceHtml = view.incident({...purchase, files:[documentEvidence]});
assert(pdfEvidenceHtml.includes('PDF'));
assert(!pdfEvidenceHtml.includes('<img'));
assert(pdfEvidenceHtml.includes('&lt;img'));
assert(pdfEvidenceHtml.includes('application/pdf'));
assert(view.date('not-a-date')==='not-a-date');

const outside = view.tool({tool_key:'read.explain_limit',status:'complete',result:{result:{status:'out_of_scope',payload:{message:`Las consultas de otros módulos aún no están habilitadas. ${hostile}`}}}});
assert(outside.includes('Las consultas de otros módulos'));
assert(outside.includes('Fuera del alcance'));
assert(!outside.includes('Completada'));
assert(outside.includes('&lt;img'));
assert(!outside.includes('<img'));

const emptyPlans = view.tool({tool_key:'erp.get_pending_maintenance',status:'complete',result:{result:{status:'no_data',payload:{fecha_hasta:'2026-10-31'}}}});
assert(emptyPlans.includes('Hasta '));
assert(emptyPlans.includes('ausencia de servicio'));
assert(emptyPlans.includes('Sin fecha'));

assert(view.workflow({...wf,missing_fields:['query_or_asset']}).includes('Nombre o código del equipo'));
assert(view.workflow({...wf,missing_fields:['asset_selection']}).includes('Elegir uno de los equipos encontrados'));


// Run the actual template controller with a minimal DOM and controlled transport.
async function controllerChecks() {
  const elements = new Map();
  const element = id => {
    if (!elements.has(id)) elements.set(id, {textContent:'',innerHTML:'',value:'',disabled:false,hidden:false,
      open:false,scrollTop:0,scrollHeight:0,clientHeight:0,children:[],listeners:{},
      appendChild(child){this.children.push(child);},setAttribute(){},focus(){},
      querySelectorAll(){return [];},addEventListener(name,fn){this.listeners[name]=fn;}});
    return elements.get(id);
  };
  element('erp-chat-conversations-data').textContent='[]';
  element('erp-chat-selected-data').textContent=JSON.stringify({conversation:{id:'conversation-1'},messages:[]});
  element('erp-chat-runtime-status').textContent='{"ready":true}';
  const requests=[];
  let mode='truncated';
  let submittedId;
  let audioFile = new File(['fixture'], 'nota.wav', {type:'audio/wav'});
  let clears = 0;
  let releaseCreate;
  const controller = vm.createContext({ERPAgentView:view,TextDecoder,Date,FormData,
    crypto:require('node:crypto').webcrypto,
    ERPVoice:{attach:()=>({get file(){return audioFile;},clear(){audioFile=null;clears++;},setBusy(){}})},
    window:{matchMedia:()=>({matches:true})},
    document:{getElementById:element,querySelector:element,querySelectorAll:()=>[],createElement:()=>element(`node-${elements.size}`)},
    fetch:async (url,options={}) => {
      requests.push({url,method:options.method||'GET'});
      if (mode==='offline') throw new TypeError('Failed to fetch');
      if (url.endsWith('/new/')) await new Promise(resolve => {releaseCreate=resolve;});
      if (url.endsWith('/stream/')) {
        submittedId = options.body instanceof FormData ? options.body.get('client_request_id') : JSON.parse(options.body).client_request_id;
        let consumed=false;
        const event = ['truncated','pending','unrelated','photo-recovery'].includes(mode) ? 'event: chunk\ndata: {"delta":"parcial"}\n\n' : 'event: done\ndata: {"content":"Lista"}\n\n';
        return {ok:true,body:{getReader:()=>({read:async()=>consumed ? {done:true} : (consumed=true,{value:Buffer.from(event),done:false})})}};
      }
      return {ok:true,json:async()=>url.endsWith('/new/') ? {conversation:{id:'conversation-2'}} : url.endsWith('/conversations/') ? {items:[]} : {conversation:{id:'conversation-1'},messages:[{id:'a',client_request_id:mode==='unrelated' ? 'other-request' : submittedId,role:'assistant',status:mode==='pending' ? 'streaming' : mode==='server-error' ? 'error' : 'complete',content:'Lista',tool_calls:mode==='photo-recovery' ? [{tool_key:'purchase.prepare',status:'complete',result:{result:{payload:{incident:purchase}}}}] : []}]}};
    },Buffer,
  });
  const template=fs.readFileSync('templates/orquestacion/chat.html','utf8');
  const script=template.match(/<script>\s*([\s\S]*?)<\/script>/)[1].replace('})();','globalThis.testController={state,sendMessage,createConversation,refreshProcesses};})();');
  vm.runInContext(script,controller);
  const {state,sendMessage}=controller.testController;
  assert.equal(element('.agent-history').open,false);
  element('erp-chat-input').value='Consulta';
  await sendMessage();
  assert(element('erp-chat-status').textContent.includes('recuperada'));
  assert.equal(state.activeConversation.messages.at(-1).status,'complete');
  assert.equal(clears,1,'Accepted audio must not remain staged after recovery');
  assert(submittedId,'Correlate recovery with the submitted turn, not another message');
  assert.equal(requests.filter(r=>r.method==='POST').length,1,'No automatic retry after incomplete SSE');
  assert.equal(element('erp-chat-send-btn').disabled,false);
  for (const uncertain of ['pending','unrelated']) {
    mode=uncertain; element('erp-chat-input').value='Consulta incierta';
    // These modes simulate an interrupted response and a GET that is not final for this exact turn.
    const previous=requests.filter(r=>r.method==='POST').length;
    await sendMessage();
    assert.equal(requests.filter(r=>r.method==='POST').length,previous+1);
    assert.equal(element('erp-chat-send-btn').disabled,true);
    assert.equal(element('erp-chat-recover-btn').hidden,false);
    assert.equal(element('erp-chat-input').value,'Consulta incierta','Keep the original text while admission or completion is uncertain');
    if (uncertain==='unrelated') element('erp-chat-input').value='Información adicional';
    mode='complete'; await element('erp-chat-recover-btn').listeners.click();
    assert.equal(element('erp-chat-input').value,uncertain==='unrelated' ? 'Información adicional' : '','Clear only the acknowledged text, never later edits');
    assert.equal(element('erp-chat-send-btn').disabled,false);
    assert.equal(element('erp-chat-new-btn').disabled,false);
  }
  for (const flag of ['loading','creating','sending','recording']) {
    state[flag]=true;
    element('erp-chat-input').value='Consulta durante bloqueo';
    const before=requests.length;
    await sendMessage();
    assert.equal(requests.length,before);
    state[flag]=false;
  }
  mode='complete';element('erp-chat-input').value='Otra consulta';
  await sendMessage();
  assert.equal(element('erp-chat-status').textContent,'Respuesta lista.');
  element('erp-chat-photos').files=[new File(['fixture'],'fixture.png',{type:'image/png'})];
  element('erp-chat-photos').value='selected fixture';element('erp-chat-input').value='Analiza la imagen';
  await sendMessage();
  assert.equal(element('erp-chat-photos').value,'','Stored images must not remain staged for the next message');
  assert.equal(element('erp-chat-photo-status').textContent,'');
  assert.equal(element('erp-chat-status').textContent,'Respuesta lista.');
  element('erp-chat-photos').files=[];
  mode='photo-recovery';
  element('erp-chat-photos').files=[new File(['fixture'],'fixture.png',{type:'image/png'})];
  element('erp-chat-input').value='Imagen con propuesta';
  const posts=requests.filter(r=>r.method==='POST').length;
  await sendMessage();
  assert.equal(requests.filter(r=>r.method==='POST').length,posts+1,'Recovery must never replay evidence writes either');
  assert(element('erp-chat-photo-status').textContent.includes('Revisa su asociación'));
  element('erp-chat-photos').files=[];mode='complete';
  const creating=element('erp-chat-new-btn').listeners.click();
  const before=requests.length;
  await element('erp-chat-new-btn').listeners.click();
  element('erp-chat-input').value='Consulta durante creación';
  await sendMessage();
  assert.equal(requests.length,before,'Do not send or create twice during creation');
  releaseCreate();await creating;
  assert.equal(state.activeConversation.conversation.id,'conversation-2');
  assert.equal(element('erp-chat-new-btn').disabled,false);
  mode='offline';await controller.testController.refreshProcesses();
  assert(element('agent-process-list').textContent.includes('usa Actualizar'));
  assert(!element('agent-process-list').textContent.includes('Failed to fetch'));
  mode='complete'; controller.crypto={randomUUID(){throw new TypeError('UUID unavailable');}};
  element('erp-chat-input').value='Consulta sin UUID';
  const beforeUuid=requests.length;
  await sendMessage();
  assert.equal(requests.length,beforeUuid);
  assert.equal(element('erp-chat-send-btn').disabled,false);
  console.log('Agent UI checks passed: safe projections, empty results, workflow fields, incomplete SSE, no retries, navigation locks and mobile history.');
}
controllerChecks().catch(error=>{console.error(error);process.exitCode=1;});

const proposal = {draft_id:'server-id', status:'AWAITING_CONFIRMATION', version:2, payload_hash:'a'.repeat(64), missing_fields:[], fields:{titulo:hostile,descripcion:'No gira',justificacion_sin_foto:'Sin cámara'}};
assert(view.incident(proposal).includes('Confirmar y crear reporte'));
assert(view.incident(proposal).includes('&lt;img'));
assert(!view.incident(proposal).includes('<img'));
for(const status of ['WAITING_INFORMATION','EXPIRED','EXECUTED']) assert(!view.incident({...proposal,status}).includes('data-incident-id'));
assert(view.incident({...proposal,status:'EXECUTED',report_id:42}).includes('#42'));
const natural = view.response({role:'assistant', presentation:'natural', content:'Primero mi respuesta\n\n<img src=x onerror=alert(1)>',
  receipts:[{...proposal,status:'EXECUTED',report_id:42}], tool_calls:[{status:'complete',tool_key:'erp.search_assets',result:{result:{payload:{items:[]}}}}]});
assert(natural.indexOf('Primero mi respuesta') < natural.indexOf('Comprobante del ERP'));
assert(!natural.includes('<img'));
assert(natural.includes('&lt;img'));
assert(natural.includes('#42'));
assert(!natural.includes('data-incident-id'));
assert(!natural.includes('agent-full-response'));
const costHtml = view.response({role:'assistant',content:'Lista',cost:{estimated_usd:'0.059134',reserved_usd:'0.516148',unmeasured_calls:1}});
assert(costHtml.includes('Consumo estimado'));
assert(costHtml.includes('Reserva preventiva'));
assert(costHtml.includes('No es un cargo confirmado'));
assert(costHtml.includes('sin consumo informado'));
assert(view.response({role:'assistant',presentation:'technical',content:'datos',tool_calls:[{status:'error'}]}).includes('Detalle técnico'));
assert(!view.response({role:'assistant',presentation:'natural',content:'Confirmar <button data-incident-id="fake">',tool_calls:[]}).includes('<button'));

const followup = {...proposal,kind:'followup',fields:{comentario:hostile,estatus:'resuelto',fecha_trabajo_finalizado:'2026-10-09'},report:{id:114,titulo:'Filtración',sucursal:'El Tunel',proveedor:'Pedro',costo_estimado:'2500.00'},files:[]};
assert(view.incident(followup).includes('Confirmar actualización'));
assert(!view.incident(followup).includes('Confirmar y crear'));
assert(view.incident(followup).includes('&lt;img'));
assert(!view.incident(followup).includes('<img'));
assert(view.incident(followup).includes('9 oct 2026'));
assert(view.incident({...followup,missing_fields:['fotografías']}).includes(' disabled'));
assert(!view.incident({...followup,status:'REVIEW_REQUIRED'}).includes('data-incident-id'));
assert(!view.incident({...followup,status:'EXECUTED'}).includes('data-followup-upload'));
assert(view.incident({...followup,status:'EXECUTED'}).includes('#114'));
const recipeView = (key, result) => view.tool({tool_key:key,status:'complete',result:{result}});
const recipeHtml = recipeView('erp.get_recipe_context',{payload:{recipe:{nombre:hostile,rendimiento_cantidad:null},items:[{texto_original:hostile,cantidad:null,tipo_linea:'SUBSECCION',estado_vinculacion:'REJECTED'}],saved_cost_available:false,limitations:[hostile],truncated:true}});
assert(!recipeHtml.includes('<img src=x'));
assert(recipeHtml.includes('No disponible'));
assert(recipeHtml.includes('no equivale a costo cero'));
assert(recipeHtml.includes('Desglose; no sumar otra vez'));
assert(recipeHtml.includes('Sin aprobar'));
assert(recipeView('erp.search_recipes',{payload:{items:[],selection_required:true,truncated:true}}).includes('precisa la receta'));
const productSalesHtml=business('erp.get_product_sales',{items:[{product_name:hostile,total_sales:'123.45',total_quantity:'3',average_sale_price:'41.15'}],truncated:true,coverage_accepted:false,limitations:['Cobertura parcial']});
assert(productSalesHtml.includes('123.45'));
assert(productSalesHtml.includes('Cobertura parcial'));
assert(!productSalesHtml.includes('<img'));
const productMarginHtml=business('erp.get_product_monthly_margin',{recipe:{nombre:hostile},period:'2026-09-01',items:[{branch_name:'Matriz',sales:'1000',contribution:null,margin_percent:null,actualizado_en:'2026-10-01',warnings:['Costo sin verificar']}],cost:null,limitations:['No es utilidad neta.']});
assert(productMarginHtml.includes('Costo sin verificar'));
assert(productMarginHtml.includes('No disponible'));
assert(productMarginHtml.includes('No es utilidad neta'));
assert(!productMarginHtml.includes('<img'));

// History must not request attachments rejected by the evidence endpoints.
for (const kind of ['purchase', 'followup']) {
  const files = [
    {nombre:'captura <privada>.png', mime:'image/png', url:'/private/evidence-image/'},
    {nombre:'factura.pdf', mime:'application/pdf', url:'/private/evidence-pdf/'},
  ];
  const draft = {...purchase, kind, files};
  for (const status of ['EXPIRED', 'REVIEW_REQUIRED', 'CANCELLED', 'UNKNOWN', undefined,
    ...(kind === 'followup' ? ['WAITING_INFORMATION'] : [])]) {
    const rendered = view.incident({...draft, status});
    assert(!rendered.includes('/private/evidence-'), `${kind} ${status} must not link or load restricted evidence`);
    assert(rendered.includes('captura &lt;privada&gt;.png'));
    assert(rendered.includes('factura.pdf'));
    assert(rendered.includes(status === 'EXPIRED' ? 'La propuesta venció' : 'Los adjuntos no están disponibles'));
    assert(!rendered.includes('data-incident-id'));
    assert(!rendered.includes('data-followup-upload'));
    assert(!rendered.includes('<privada>'));
  }
  for (const status of ['AWAITING_CONFIRMATION', 'EXECUTED', ...(kind === 'purchase' ? ['WAITING_INFORMATION'] : [])]) {
    const rendered = view.incident({...draft, status});
    assert(rendered.includes('href="/private/evidence-image/"'));
    assert(rendered.includes('src="/private/evidence-image/"'));
    assert(rendered.includes('href="/private/evidence-pdf/"'));
    assert(!rendered.includes('src="/private/evidence-pdf/"'));
    assert(!rendered.includes('Los adjuntos no están disponibles'));
  }
  assert(!view.incident({...draft, status:'EXPIRED', files:[]}).includes('La propuesta venció'));
}
console.log('Evidence history states: OK');
