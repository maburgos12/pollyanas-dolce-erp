"use strict";
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const {test} = require("node:test");
const template = fs.readFileSync(process.env.PWA_TEMPLATE || "logistica/templates/logistica/pwa.html", "utf8");
function source(from, to) {
  const start = template.indexOf(from), end = template.indexOf(to, start);
  assert.ok(start >= 0 && end > start, `Bloque real no encontrado: ${from}`);
  return template.slice(start, end);
}
const actual = source("      function isGeoReady(", "      function newClientEventId(") +
  source("      async function boot() {", "      boot();");
async function setup(screen = "bitacora_salida", permissions = true) {
  const draft = {geoStatus: "denied", km_salida: "85816", foto: {name: "tablero.jpg"}};
  const state = {pantallaActual: screen, token: "", tutorialCarga: {abierto: false},
    bitacoraSalidaDraft: draft, reporteDraft: draft, lavadoDraft: draft, inspeccionDraft: draft};
  const output = {requests: [], renders: 0};
  const listeners = {document: {}, window: {}, permission: {}};
  const render = () => output.renders++;
  const permission = {state: "denied", addEventListener: (name, fn) => listeners.permission[name] = fn};
  const context = {
    state, Number, Date, Promise,
    navigator: {geolocation: {getCurrentPosition: (ok, fail, options) => output.requests.push({ok, fail, options})}},
    document: {hidden: false, addEventListener: (name, fn) => listeners.document[name] = fn},
    window: {addEventListener: (name, fn) => listeners.window[name] = fn},
    escapeHtml: value => String(value), lucideIcon: () => "", newClientEventId: () => "test-event",
    renderBitacoraSalida: render, renderNuevoReporte: render, renderLavadoUnidad: render, renderInspeccionVehiculo: render,
    resumeRutaTrackingAfterVisibility: () => {}, renderRutaActiva: () => {}, stopRutaAutoTracking: () => {},
    useDjangoSessionToken: async () => true, flushRutaTrackingQueue: async () => {},
    flushOfflineMutationQueue: async () => {}, abrirPantallaInicial: async () => {},
  };
  for (const [name, lat, lng] of [
    ["capturarUbicacionSalida", "latitud_salida", "longitud_salida"],
    ["capturarUbicacionReporte", "latitud", "longitud"],
    ["capturarUbicacionLavado", "latitud", "longitud"],
    ["capturarUbicacionInspeccion", "latitud", "longitud"],
  ]) context[name] = () => context.requestLocation(draft, render, lat, lng);
  if (permissions) context.navigator.permissions = {query: async () => permission};
  vm.createContext(context);
  vm.runInContext(actual, context);
  await context.boot();
  return {context, state, draft, output, listeners, permission};
}
const position = {coords: {latitude: 25.57, longitude: -108.47, accuracy: 12}, timestamp: 1};

for (const event of ["visibilitychange", "focus", "pageshow"]) {
  test(`recupera Bitácora al regresar por ${event} sin borrar captura`, async () => {
    const {context, draft, output, listeners} = await setup();
    const photo = draft.foto;
    const handler = listeners[event === "visibilitychange" ? "document" : "window"][event];
    assert.equal(typeof handler, "function", `Falta recuperación por ${event}`);
    handler({persisted: true});
    assert.equal(output.requests.length, 1, "Debe solicitar ubicación nueva");
    assert.equal(draft.geoStatus, "loading");
    assert.equal(context.isGeoReady(draft), false, "No desbloquear antes de obtener posición");
    output.requests[0].ok(position);
    assert.equal(context.isGeoReady(draft), true);
    assert.equal(draft.latitud_salida, "25.570000");
    assert.equal(draft.km_salida, "85816");
    assert.strictEqual(draft.foto, photo);
  });
}
test("cambio a permiso concedido recupera sin salir de Safari", async () => {
  const {draft, output, listeners, permission} = await setup();
  permission.state = "granted";
  assert.equal(typeof listeners.permission.change, "function");
  listeners.permission.change();
  assert.equal(output.requests.length, 1);
  output.requests[0].ok(position);
  assert.equal(draft.geoStatus, "ready");
});
test("eventos consecutivos no duplican una solicitud en curso", async () => {
  const {context, draft, output, listeners} = await setup();
  context.requestLocation(draft, () => {}, "latitud", "longitud");
  context.requestLocation(draft, () => {}, "latitud", "longitud");
  listeners.document.visibilitychange();
  assert.equal(output.requests.length, 1);
});
test("no pide GPS en segundo plano, panel o captura lista", async () => {
  for (const mode of ["hidden", "dashboard", "ready"]) {
    const {context, state, draft, output, listeners} = await setup();
    if (mode === "hidden") context.document.hidden = true;
    if (mode === "dashboard") state.pantallaActual = "dashboard";
    if (mode === "ready") draft.geoStatus = "ready";
    listeners.document.visibilitychange();
    assert.equal(output.requests.length, 0, mode);
  }
});
test("recupera reportes, lavados e inspección sin Permissions API", async () => {
  for (const screen of ["nuevo_reporte", "lavado", "inspeccion_vehiculo"]) {
    const {draft, output, listeners} = await setup(screen, false);
    listeners.document.visibilitychange();
    assert.equal(output.requests.length, 1, screen);
    output.requests[0].ok(position);
    assert.equal(draft.latitud, "25.570000");
  }
});
test("distingue espera agotada y permite reintentar sin quitar GPS", async () => {
  const {context, draft, output} = await setup();
  context.requestLocation(draft, () => {}, "latitud", "longitud");
  output.requests[0].fail({code: 3});
  const html = context.geoOverlay(draft, "capturarUbicacionSalida");
  assert.match(html, /tiempo|tardó/i);
  assert.match(html, /Reintentar/);
  assert.equal(context.isGeoReady(draft), false);
});
test("denegación no culpa al usuario ni muestra candado ajeno a Safari", async () => {
  const {context, draft} = await setup();
  const html = context.geoOverlay(draft, "capturarUbicacionSalida");
  assert.doesNotMatch(html, /Bloqueaste|🔒/);
  assert.match(html, /Safari/);
  assert.match(html, /Reintentar/);
});
