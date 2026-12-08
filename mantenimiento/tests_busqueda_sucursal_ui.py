import subprocess
from pathlib import Path

from django.conf import settings
from django.test import SimpleTestCase


class BusquedaSucursalJavaScriptTests(SimpleTestCase):
    def test_busqueda_combina_sucursal_area_y_texto_sin_inferir_asignacion(self):
        source = Path(settings.BASE_DIR, 'templates/mantenimiento/pwa.html').read_text()
        script = source[source.index('      function ubicacionesDesdeActivos'):source.index('      async function renderSeguimiento')]
        script += source[source.index('      async function startPuntoMantenible'):source.index('      async function renderPuntoMantenible')]
        result = subprocess.run(['node', '-e', '''
const assert = require('node:assert/strict');
const state = {activos:[
 {id:1,nombre:'Horno Matriz',codigo:'MAT-1',sucursal:10,sucursal_nombre:'Matriz',ubicacion:'Cocina'},
 {id:2,nombre:'Horno CEDIS',codigo:'CED-1',sucursal:20,sucursal_nombre:'CEDIS',ubicacion:'Cocina'},
 {id:3,nombre:'Batidora Matriz',codigo:'MAT-2',sucursal:10,sucursal_nombre:'Matriz',ubicacion:'Almacen'},
 {id:4,nombre:'Equipo pendiente',codigo:'SIN-1',sucursal:null,sucursal_nombre:'',ubicacion:'Matriz'}
],busquedaEquipo:'',sucursalFiltro:'10',areaFiltro:'',equipoDraft:{}};
let html = '';
const esc = x=>String(x??''); const shell = x=>x; const render = x=>{html=x;};
async function ensureActivos(){} async function ensureSucursales(){}
const emptyPuntoDraft = ()=>({sucursal:''}); const showScreen = ()=>{};
''' + script + '''
(async()=>{
 await renderBuscarEquipo(); assert.match(html,/Horno Matriz/);assert.match(html,/Batidora Matriz/);assert.doesNotMatch(html,/<p class="card-title">Horno CEDIS/);
 assert.match(html,/Todas las sucursales/);assert.match(html,/Todas las áreas/);
 state.areaFiltro='Cocina';await renderBuscarEquipo();assert.doesNotMatch(html,/<p class="card-title">Batidora Matriz/);
 state.busquedaEquipo='Batidora';await renderBuscarEquipo();assert.match(html,/Sin equipos con esos filtros/);
 state.areaFiltro='';await renderBuscarEquipo();assert.match(html,/<p class="card-title">Batidora Matriz/);
 await startPuntoMantenible();assert.equal(state.puntoDraft.sucursal,'10');
 state.busquedaEquipo='';state.sucursalFiltro='SIN_SUCURSAL';await renderBuscarEquipo();assert.match(html,/<p class="card-title">Equipo pendiente/);assert.doesNotMatch(html,/<p class="card-title">Horno Matriz/);
 await startPuntoMantenible();assert.equal(state.puntoDraft.sucursal,'');
})().catch(e=>{console.error(e);process.exit(1);});
'''], text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
