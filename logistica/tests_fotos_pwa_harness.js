const fs = require('node:fs');
const vm = require('node:vm');
const assert = require('node:assert/strict');
const { test } = require('node:test');
const { File } = require('node:buffer');
const path = require('node:path');

const source = fs.readFileSync(path.join(__dirname, 'templates/logistica/pwa.html'), 'utf8');
const capture = source.slice(source.indexOf('function isRecentCameraPhoto('), source.indexOf('function apiErrorMessage('));

function setup() {
  const context = {
    File, Date, PHOTO_MAX_AGE_MS: 60000, PHOTO_CAPTURE_SESSION_MS: 60000,
    URL: { createObjectURL: () => 'blob:synthetic-photo' },
    state: { pantallaActual: 'bitacora_salida' },
  };
  vm.createContext(context);
  vm.runInContext(capture, context);
  const draft = { photo: null, preview: '', error: '', km_llegada: '101', nivel_gas_llegada: '1/4' };
  let renders = 0;
  const select = file => context.setLivePhoto(
    { files: file ? [file] : [], dataset: { captureStartedAt: String(Date.now()) }, value: 'selected' },
    draft, 'photo', 'preview', () => { renders++; }, 'error',
  );
  return { context, draft, select, renders: () => renders };
}

function photo(name = 'camera.png') {
  return new File([new Uint8Array([0, 255, 128, 17, 42])], name, { type: 'image/png', lastModified: Date.now() });
}

test('materializes selected bytes before multipart upload and preserves metadata and fields', async () => {
  const { draft, select } = setup();
  const picked = photo();
  let reads = 0;
  const read = picked.arrayBuffer.bind(picked);
  picked.arrayBuffer = () => { reads++; return read(); };
  await select(picked);
  assert.equal(reads, 1);
  assert.notEqual(draft.photo, picked, 'The disk-backed picker reference must not reach fetch');
  assert.equal(draft.photo.name, picked.name);
  assert.equal(draft.photo.type, picked.type);
  assert.equal(draft.photo.lastModified, picked.lastModified);
  assert.deepEqual(Buffer.from(await draft.photo.arrayBuffer()), Buffer.from(await read()));
  const body = new FormData();
  body.append('km_llegada', draft.km_llegada);
  body.append('nivel_gas_llegada', draft.nivel_gas_llegada);
  body.append('foto_tablero_llegada', draft.photo);
  const received = await new Request('https://example.test/arrival', { method: 'PATCH', body }).formData();
  assert.equal(received.get('km_llegada'), '101');
  assert.equal(received.get('nivel_gas_llegada'), '1/4');
  assert.deepEqual(Buffer.from(await received.get('foto_tablero_llegada').arrayBuffer()), Buffer.from(await read()));
});

test('unreadable and incomplete photos block upload without losing mileage or fuel', async () => {
  for (const brokenRead of [() => Promise.reject(new Error('unreadable')), () => Promise.resolve(new ArrayBuffer(0))]) {
    const { draft, select, renders } = setup();
    const picked = photo();
    picked.arrayBuffer = brokenRead;
    await select(picked);
    assert.equal(draft.photo, null);
    assert.equal(draft.preview, '');
    assert.match(draft.error, /foto/i);
    assert.equal(draft.km_llegada, '101');
    assert.equal(draft.nivel_gas_llegada, '1/4');
    assert.equal(renders(), 1);
  }
});

test('a slower previous selection cannot overwrite a newer photo', async () => {
  const { draft, select } = setup();
  const older = photo('older.png');
  let finish;
  const bytes = await older.arrayBuffer();
  const delayed = new Promise(resolve => { finish = resolve; });
  older.arrayBuffer = () => delayed;
  const pending = select(older);
  assert.equal(draft.photo, null, 'Never submit a prior photo while reading the new selection');
  await select(photo('newer.png'));
  finish(bytes);
  await pending;
  assert.equal(draft.photo.name, 'newer.png');
});

test('cancelling invalidates a pending selection', async () => {
  const { draft, select } = setup();
  const picked = photo();
  const bytes = await picked.arrayBuffer();
  let finish;
  const delayed = new Promise(resolve => { finish = resolve; });
  picked.arrayBuffer = () => delayed;
  const pending = select(picked);
  await select(null);
  finish(bytes);
  await pending;
  assert.equal(draft.photo, null);
  assert.equal(draft.preview, '');
});

test('photo removal, fuel reset and damage toggle invalidate pending reads', async () => {
  const handlers = [
    ['limpiarFotoCargaCombustible', 'async function seleccionarUnidadSalida', 'carga_foto_ticket', 'cargaFotoTicketPreview'],
    ['resetCargaCombustibleForm', 'function renderCargasCombustibleRuta', 'carga_foto_ticket', 'cargaFotoTicketPreview'],
    ['toggleGolpes', 'async function enviarInspeccion', 'foto_golpes', 'fotoGolpesPreview'],
  ];
  for (const [name, end, field, preview] of handlers) {
    const { context, draft } = setup();
    draft.tiene_golpes = true;
    context.ensureBitacoraSalidaDraft = context.ensureInspeccionDraft = () => draft;
    context.renderBitacoraSalida = context.renderInspeccionVehiculo = () => {};
    context.document = { getElementById: () => null };
    vm.runInContext(source.slice(source.indexOf(`function ${name}(`), source.indexOf(end)), context);
    const picked = photo();
    const bytes = await picked.arrayBuffer();
    let finish;
    const delayed = new Promise(resolve => { finish = resolve; });
    picked.arrayBuffer = () => delayed;
    const pending = context.setLivePhoto({ files: [picked], dataset: {} }, draft, field, preview, () => {}, 'error');
    context[name]();
    finish(bytes);
    await pending;
    assert.equal(draft[field], null, `${name} must not be undone by a late read`);
    assert.equal(draft[preview], '');
  }
});

test('a completed photo read does not render a screen the user has left', async () => {
  const { context, draft, select, renders } = setup();
  const picked = photo();
  const bytes = await picked.arrayBuffer();
  let finish;
  const delayed = new Promise(resolve => { finish = resolve; });
  picked.arrayBuffer = () => delayed;
  const pending = select(picked);
  context.state.pantallaActual = 'dashboard';
  finish(bytes);
  await pending;
  assert.equal(renders(), 0);
  assert.equal(draft.photo.name, picked.name);
});

test('old gallery photos still fail the existing camera freshness rule', async () => {
  const context = { File, Date, PHOTO_MAX_AGE_MS: 60000, PHOTO_CAPTURE_SESSION_MS: 60000, URL: {}, state: {} };
  vm.createContext(context);
  vm.runInContext(capture, context);
  const draft = {};
  const input = { files: [new File(['old'], 'old.png', { lastModified: 1 })], dataset: {}, value: 'selected' };
  await context.setLivePhoto(input, draft, 'photo', 'preview', () => {}, 'error');
  assert.equal(draft.photo, null);
  assert.match(draft.error, /galería/);
  assert.equal(input.value, '');
});
