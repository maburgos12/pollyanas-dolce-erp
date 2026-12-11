/* global Office, Excel, LocalExcelExecutor, LocalExcelReader, createNativeReader */
'use strict';
const byId = id => document.getElementById(id);
let token = '';
let current = null;
let ready = false;
let busy = false;
const equal = LocalExcelExecutor.equal;
const officeCall = invoke => new Promise((resolve, reject) => invoke(result => {
  if (result.status === Office.AsyncResultStatus.Succeeded) resolve(result.value);
  else reject(new Error(result.error ? result.error.message : 'Excel rechazó la operación.'));
}));

async function api(route, data = {}) {
  const binary = data instanceof Uint8Array;
  const response = await fetch('/api' + route, {
    method: 'POST', credentials: 'omit',
    headers: {'Authorization': 'Bearer ' + token,
      'Content-Type': binary ? 'application/octet-stream' : 'application/json'},
    body: binary ? data : JSON.stringify(data)
  });
  const value = await response.json();
  if (!response.ok) throw new Error(value.error || 'El servicio local rechazó la operación.');
  return value;
}

function nativeRange(context, request) {
  return context.workbook.worksheets.getItem(request.sheet).getRange(request.address);
}

const native = {
  identity: async () => {
    const properties = await officeCall(cb => Office.context.document.getFilePropertiesAsync(cb));
    if (!properties.url) throw new Error('Guarda primero el libro en una ubicación autorizada.');
    return LocalExcelExecutor.workbookUrl(properties.url);
  },
  read: async request => Excel.run(async context => {
    const range = nativeRange(context, request);
    range.load('rowCount,columnCount');
    await context.sync();
    if (range.rowCount * range.columnCount > 25) throw new Error('El rango supera 25 celdas.');
    range.load('values,formulas');
    await context.sync();
    return {values: range.values, formulas: range.formulas};
  }),
  backup: async () => {
    const file = await officeCall(cb => Office.context.document.getFileAsync(
      Office.FileType.Compressed, {sliceSize: 65536}, cb));
    try {
      if (!(file.size > 0 && file.size <= 64 * 1024 * 1024)) throw new Error('El respaldo supera 64 MiB.');
      const data = new Uint8Array(file.size);
      let offset = 0;
      for (let index = 0; index < file.sliceCount; index++) {
        const slice = await officeCall(cb => file.getSliceAsync(index, cb));
        const bytes = new Uint8Array(slice.data);
        data.set(bytes, offset);
        offset += bytes.length;
      }
      if (offset !== file.size) throw new Error('Respaldo vivo incompleto.');
      return data;
    } finally {
      await officeCall(cb => file.closeAsync(cb));
    }
  },
  write: async job => Excel.run(async context => {
    if ((await native.identity()) !== job.request.workbook) throw new Error('Cambió el libro activo.');
    const range = nativeRange(context, job.request);
    range.load('values,formulas');
    await context.sync();
    if (!equal({values: range.values, formulas: range.formulas}, job.request.before)) {
      throw new Error('El rango cambió inmediatamente antes de escribir.');
    }
    if (job.plan.kind === 'values') range.values = job.plan.data;
    else if (job.plan.kind === 'formulas') range.formulas = job.plan.data;
    else throw new Error('Operación no admitida.');
    await context.sync();
    range.calculate();
    await context.sync();
  }),
  save: async () => Excel.run(async context => {
    context.workbook.save(Excel.SaveBehavior.save);
    await context.sync();
  })
};

function showJob(job) {
  current = job;
  byId('receipt').value = job.id;
  sessionStorage.setItem('local-excel-last-job', job.id);
  const states = {planning: 'Inferencia en curso o interrumpida', proposed: 'Propuesta lista',
    backed_up: 'Respaldado, sin aplicar', applying: 'Escritura intentada; inspección necesaria',
    uncertain: 'Resultado incierto: inspección necesaria', succeeded: 'Cambio verificado y guardado',
    rejected: 'Propuesta rechazada', cancelled: 'Propuesta descartada'};
  byId('status').textContent = (states[job.state] || job.state) + '. Recibo: ' + job.id;
  byId('proposal').hidden = job.state !== 'proposed';
  byId('exclusive').checked = false;
  if (job.state !== 'proposed') return;
  byId('reason').textContent = job.request.sheet + '!' + job.request.address + ': ' + job.plan.reason;
  byId('cells').replaceChildren();
  job.plan.data.forEach((row, r) => row.forEach((cell, c) => {
    const tr = document.createElement('tr');
    const formula = job.request.before.formulas[r][c];
    const prior = typeof formula === 'string' && formula.startsWith('=') ?
      formula + ' → ' + String(job.request.before.values[r][c]) : String(job.request.before.values[r][c]);
    [String(r + 1) + ',' + String(c + 1), prior, String(cell), String(job.plan.expected[r][c])].forEach(value => {
      const td = document.createElement('td');
      td.textContent = value;
      tr.appendChild(td);
    });
    byId('cells').appendChild(tr);
  }));
  byId('apply').textContent = 'Respaldar y aplicar en ' + job.request.address;
  byId('proposal-title').focus();
}

async function action(work) {
  if (busy) return;
  busy = true;
  byId('error').hidden = true;
  document.querySelectorAll('button').forEach(button => { button.disabled = true; });
  try { await work(); }
  catch (error) {
    byId('status').textContent = 'Operación detenida. Consulta el recibo antes de continuar.';
    byId('error').textContent = error.message;
    byId('error').hidden = false;
    byId('error').focus();
  } finally {
    busy = false;
    document.querySelectorAll('button').forEach(button => { button.disabled = false; });
  }
}

byId('connection').addEventListener('submit', event => {
  event.preventDefault();
  action(async () => {
    if (!ready) throw new Error('Se necesita Excel compatible para operar.');
    token = byId('token').value;
    const config = await api('/config');
    byId('reconcile-panel').hidden = !config.reader_enabled;
    const url = await native.identity();
    byId('book').textContent = decodeURIComponent(url.split('/').at(-1));
    byId('gate').textContent = config.budget_writes ? 'Escritura habilitada en los libros autorizados.' :
      'Piloto: solo se puede aplicar en el libro desechable registrado. Presupuesto pendiente de aceptación nativa.';
    byId('workspace').hidden = false;
    byId('connection').hidden = true;
    byId('token').value = '';
    byId('sheet').value = await Excel.run(async context => {
      const sheet = context.workbook.worksheets.getActiveWorksheet();
      sheet.load('name'); await context.sync(); return sheet.name;
    });
    byId('receipt').value = sessionStorage.getItem('local-excel-last-job') || '';
    byId('status').textContent = 'Conectado al servicio local.';
  });
});
byId('task-form').addEventListener('submit', event => {
  event.preventDefault();
  action(async () => {
    const identifier = crypto.randomUUID();
    byId('receipt').value = identifier;
    sessionStorage.setItem('local-excel-last-job', identifier);
    const request = {id: identifier, workbook: await native.identity(), sheet: byId('sheet').value,
      address: byId('address').value, task: byId('task').value};
    // Bound reads before requesting Excel data, including full-row/column rejection.
    if (!/^[A-Z]{1,3}[1-9][0-9]{0,6}(:[A-Z]{1,3}[1-9][0-9]{0,6})?$/.test(request.address)) {
      throw new Error('Usa un rango A1 rectangular.');
    }
    request.before = await native.read(request);
    byId('status').textContent = 'Qwen está preparando la propuesta. Mantén el panel abierto.';
    showJob(await api('/propose', request));
  });
});
byId('apply').addEventListener('click', () => action(async () => {
  if (!byId('exclusive').checked) throw new Error('Confirma que el libro está libre de otras ediciones.');
  byId('status').textContent = 'Respaldando y aplicando el cambio…';
  // Hide the apply action immediately. A failed attempt must be inspected, never retried blindly.
  byId('proposal').hidden = true;
  showJob(await LocalExcelExecutor.execute(current, native, api));
}));
byId('cancel').addEventListener('click', () => action(async () => showJob(await api('/cancel/' + current.id))));
byId('receipt-form').addEventListener('submit', event => {
  event.preventDefault();
  action(async () => showJob(await api('/read/' + byId('receipt').value)));
});
byId('recovery').addEventListener('click', () => action(async () => {
  const identifier = byId('receipt').value;
  const receipt = await api('/read/' + identifier);
  showJob(await api('/recovery/' + identifier, {
    workbook: await native.identity(), restored: await native.read(receipt.request)
  }));
  byId('status').textContent = 'Respaldo abierto y estado anterior verificado en Excel. Recibo: ' + identifier;
}));
document.addEventListener('invalid', event => event.target.setAttribute('aria-invalid', 'true'), true);
document.addEventListener('input', event => {
  if (event.target.validity && event.target.validity.valid) event.target.setAttribute('aria-invalid', 'false');
});

Office.onReady(info => {
  ready = info.host === Office.HostType.Excel && Office.context.requirements.isSetSupported('ExcelApi', '1.11');
  byId('host').textContent = ready ? 'Excel conectado · Qwen local' : 'Requiere Excel con API 1.11 y respaldo OOXML disponible.';
});

let cancelReading=false;
byId('reconcile-cancel').addEventListener('click',()=>{cancelReading=true;byId('reconcile-cancel').disabled=true;});
byId('reconcile').addEventListener('click',()=>action(async()=>{
  cancelReading=false;
  const stop=byId('reconcile-cancel'), progress=byId('reconcile-progress');
  stop.hidden=false;stop.disabled=false;
  progress.hidden=false;progress.removeAttribute('value');
  byId('reconcile-progress-label').hidden=false;
  byId('reconcile-result').textContent='';
  const id=crypto.randomUUID();
  try{
    const result=await LocalExcelReader.scan(createNativeReader(native.identity),api,(value,max)=>{
      progress.max=max;progress.value=value;
    },()=>cancelReading,id);
    stop.hidden=true;progress.removeAttribute('value');
    const counts=result.counts;
    const saving=result.live_unsaved?' Lectura viva con guardado pendiente según Excel.':'';
    const sampling=Object.values(result.omitted_samples||{}).some(n=>n>0)?' Conteos completos; hasta 1,000 ejemplos por categoría en el recibo. Evidencia completa en el registro local de diferencias.':'';
    byId('reconcile-result').textContent=`Celdas cotejadas.${saving} Datos: ${counts.input}; fórmulas: ${counts.formula}; resultados calculados: ${counts.cached_result}; formato numérico: ${counts.number_format}; hojas: ${counts.sheet}.${sampling} Recibo: ${id}. Revisión local en curso.`;
    const reviewed=await api('/reconcile/review/'+id);
    byId('status').textContent='Cotejo de celdas terminado, con verificaciones pendientes. Recibo: '+id;
    const review=reviewed.local_review;
    byId('reconcile-result').textContent+=review.state==='reviewed'?' Opinión de Qwen local: '+review.summary:' '+review.error;
  }finally{
    stop.hidden=true;progress.hidden=true;byId('reconcile-progress-label').hidden=true;
  }
}));
