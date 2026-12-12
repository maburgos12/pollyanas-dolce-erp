const fs = require('node:fs');
const vm = require('node:vm');
const path = require('node:path');
const assert = require('node:assert/strict');
const { test } = require('node:test');
const { File } = require('node:buffer');
const source = fs.readFileSync(path.join(__dirname, 'templates/logistica/pwa.html'), 'utf8');
const helper = fs.readFileSync(path.join(__dirname, 'static/logistica/pwa/regreso_draft.js'), 'utf8');
const handler = source.slice(source.indexOf('async function guardarLlegada('), source.indexOf('function ensureInspeccionDraft('));
function setup(responses = []) {
  const draft = { km_llegada: '37674', nivel_gas_llegada: '1/2', foto_tablero_llegada: new File(['real-camera-bytes'], 'regreso.jpg', {type: 'image/jpeg'}), llegadaKey:'ivan:721' };
  const calls = [], removed = [], saved = [], rendered = [];
  const context = { File, Blob, FormData, Response, Map, Number, Boolean, Error, TypeError, crypto: require('node:crypto').webcrypto, Uint8Array,
    state: { perfil: {username:'ivan'}, bitacoraSalida: {id:721, km_salida:37605}, bitacoraSalidaDraft:draft },
    ensureBitacoraSalidaDraft: () => draft, previewBlocked: () => false,
    faltantesCierreTurno: () => [],
    apiErrorMessage: (err,fallback) => err.detail || fallback,
    formatDate: v => v,
    renderBitacoraSalida: async message => {rendered.push(message);},
    persistLlegadaDraft: async () => { saved.push(draft.km_llegada); },
    apiFetch: async (url, options) => {
      calls.push({url, options});
      const response = responses.shift();
      if (response instanceof Error) throw response;
      return typeof response === 'function' ? response() : response;
    },
  };
  vm.createContext(context); vm.runInContext(helper, context);
  context.PollyanaRegresoDraft.write = async id => removed.push(id);
  vm.runInContext(handler,context);
  const fieldset = {disabled:false};
  const form = new FormData();form.append('km_llegada','37674');
  context.FormData = class extends FormData { constructor(target) { super();if(target)this.append('km_llegada', '37674'); } };
  const event = {preventDefault(){},currentTarget:{querySelector:()=>fieldset}};
  return {context,draft,calls,removed,saved,rendered,event,fieldset};
}
const open = () => Response.json({id:721,cerrada:false});
const receipt = extra => ({id:721,cerrada:true,hora_llegada:'2026-12-12T21:00:00Z',km_llegada:37674,nivel_gas_llegada:'1/2',foto_tablero_llegada:'/media/real.jpg',...extra});

test('empty HTTP400 retains every real field and photo; explicit retry verifies state then sends complete multipart', async () => {
  const s=setup([open(),new Response(null,{status:400}),open(),Response.json(receipt())]);
  const photo=s.draft.foto_tablero_llegada;
  await s.context.guardarLlegada(s.event);
  assert.equal(s.draft.foto_tablero_llegada,photo);assert.equal(s.draft.km_llegada,'37674');assert.equal(s.draft.nivel_gas_llegada,'1/2');
  assert.equal(s.removed.length,0);assert.match(s.rendered.at(-1),/400/);assert.equal(s.draft.llegada_enviando,false);
  const body=await new Request('https://example.test/',{method:'PATCH',body:s.calls[1].options.body}).formData();
  assert.equal(body.get('km_llegada'),'37674');assert.equal(body.get('nivel_gas_llegada'),'1/2');
  assert.equal(await body.get('foto_tablero_llegada').text(),'real-camera-bytes');
  assert.equal(s.calls[1].options.skipOfflineQueue,true);
  await s.context.guardarLlegada(s.event);
  assert.deepEqual(s.calls.map(x=>x.options.method||'GET'),['GET','PATCH','GET','PATCH']);
  assert.equal(s.removed.length,1);assert.equal(s.context.state.bitacoraSalidaDraft,null);
});

test('lost successful response is reconciled by GET without duplicate PATCH', async () => {
  const s=setup([open(),new TypeError('Failed to fetch'),Response.json(receipt())]);
  await s.context.guardarLlegada(s.event);
  assert.equal(s.removed.length,0);assert.match(s.rendered.at(-1),/interrumpió/);
  await s.context.guardarLlegada(s.event);
  assert.equal(s.calls.filter(x=>x.options.method==='PATCH').length,1);assert.equal(s.removed.length,1);
});

test('invalid, mismatched or non-JSON receipts do not erase the original draft', async () => {
  for(const response of [Response.json(receipt({id:724})),Response.json(receipt({km_llegada:39000})),Response.json(receipt({foto_tablero_llegada:''})),new Response('<html>proxy</html>')]) {
    const s=setup([open(),response]);await s.context.guardarLlegada(s.event);
    assert.equal(s.removed.length,0);assert.ok(s.draft.foto_tablero_llegada);
  }
});

test('failed status lookup and double click never issue a PATCH', async () => {
  const s=setup([new Response(null,{status:503})]);await s.context.guardarLlegada(s.event);
  assert.equal(s.calls.length,1);assert.equal(s.removed.length,0);
  s.draft.llegada_enviando=true;await s.context.guardarLlegada(s.event);assert.equal(s.calls.length,1);
});

test('draft identity separates driver, shift, vehicle and date; photo is not replaced by a value', () => {
  const {context}=setup();const k=context.PollyanaRegresoDraft.key;
  const shift={id:721,unidad:4,fecha:'2026-12-11'};
  const key=k('ivan',shift);
  for(const other of [k('alex',shift),k('ivan',{...shift,id:724}),k('ivan',{...shift,unidad:5}),k('ivan',{...shift,fecha:'2026-12-12'})]) assert.notEqual(key,other);
  assert.equal(k('',shift),null);
});

test('unreadable photo blocks the request before PATCH and preserves metadata', async () => {
  const s=setup([open()]);s.draft.foto_tablero_llegada.arrayBuffer=async()=>new ArrayBuffer(0);
  await s.context.guardarLlegada(s.event);assert.equal(s.calls.length,1);assert.equal(s.removed.length,0);
  assert.match(s.rendered.at(-1),/foto/);
});


test('administrative closure without a historical arrival time is read without inventing it or re-sending', async () => {
  const s=setup([Response.json(receipt({hora_llegada:null}))]);
  await s.context.guardarLlegada(s.event);
  assert.equal(s.calls.length,1);assert.equal(s.removed.length,1);
  assert.match(s.rendered.at(-1),/sin hora de regreso acreditada/);
});


test('a new form in the same session is neither submitted nor cleared by the old operation', async () => {
  for (const phase of ['before-patch','after-patch']) {
    let s;
    const replacement = {km_llegada:'40000',nivel_gas_llegada:'lleno',llegadaKey:'ivan:724'};
    const replace = () => {
      s.context.state.bitacoraSalidaDraft = replacement;
      s.context.state.bitacoraSalida = {id:724,km_salida:39000};
      return phase==='before-patch'?open():Response.json(receipt());
    };
    s=setup(phase==='before-patch'?[replace]:[open(),replace]);
    await s.context.guardarLlegada(s.event);
    assert.equal(s.context.state.bitacoraSalidaDraft,replacement);
    assert.equal(s.removed.length,0);
    assert.equal(s.calls.length,phase==='before-patch'?1:2);
    assert.equal(s.fieldset.disabled,false);
    assert.equal(s.context.PollyanaRegresoDraft.begin('ivan:721'),true);
  }
});

test('a changed session never leaves the old form locked', async () => {
  let s;
  s=setup([open(),()=>{s.context.state.perfil={username:'alex'};return Response.json(receipt());}]);
  await s.context.guardarLlegada(s.event);
  assert.equal(s.removed.length,0);assert.equal(s.fieldset.disabled,false);
  assert.equal(s.rendered.length,0);
});


test('an unread prior draft is never overwritten by a later field edit', async () => {
  const s=setup();s.draft.llegadaReadFailed=true;
  const a=source.indexOf('async function persistLlegadaDraft('), b=source.indexOf('function setKmLlegada(',a);
  vm.runInContext(source.slice(a,b),s.context);
  await s.context.persistLlegadaDraft();
  assert.equal(s.removed.length,0);
});
