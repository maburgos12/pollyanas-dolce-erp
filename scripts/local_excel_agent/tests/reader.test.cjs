const {test} = require('node:test');
const assert = require('node:assert/strict');
const reader = require('../web/reader.js');
const meta = {isDirty:false,autoSave:true,externalTargets:null,sheets:[{id:'s',name:'GENERAL',visibility:'Visible',row:0,col:0,rows:2,cols:3}]};
test('two full passes use only read API and remove event watcher', async()=>{
  let reads=0, removed=0; const routes=[];
  const native={identity:async()=> 'https://example.test/book.xlsx', metadata:async()=>structuredClone(meta),
    watch:async()=>async()=>{removed++}, block:async()=>{reads++;return {values:[[1,2,3],[4,5,6]]}}};
  for (const key of ['write','save','backup','calculate','export']) native[key]=()=>{throw Error('FORBIDDEN '+key)};
  const api=async(route,data)=>{routes.push(route); if(route==='/reconcile/start')return {id:data.id}; return {state:'cells_compared_partial'};};
  await reader.scan(native,api,()=>{},()=>false,'a');
  assert.equal(reads,2); assert.equal(removed,1); assert.equal(routes.at(-1),'/reconcile/finish/a');
  assert.ok(routes.every(x=>x.startsWith('/reconcile/')));
});
test('identity changed or cancellation never finishes and removes watcher', async()=>{
  for(const cancel of [true,false]){
    let count=0, removed=0; const routes=[];
    const native={identity:async()=>count++===0?'one':'two',metadata:async()=>structuredClone(meta),
      watch:async()=>async()=>{removed++},block:async()=>({})};
    await assert.rejects(reader.scan(native,async(r,d)=>{routes.push(r);return {id:d.id}},()=>{},()=>cancel,'b'));
    assert.equal(removed,1); assert.ok(!routes.some(x=>x.includes('/finish/')));
  }
});
test('tiles cover each cell exactly once within 2000 cells and reject huge dimensions',()=>{
  const m=structuredClone(meta); m.sheets[0].rows=5; m.sheets[0].cols=2100;
  const blocks=reader.tiles(m); const cells=new Set();
  for(const b of blocks){assert.ok(b.rows*b.cols<=2000);for(let r=b.row;r<b.row+b.rows;r++)for(let c=b.col;c<b.col+b.cols;c++){
    const key=r+':'+c;assert.ok(!cells.has(key));cells.add(key);
  }}
  assert.equal(cells.size,10500); m.sheets[0].rows=1048576;
  assert.throws(()=>reader.tiles(m));
});
test('wide native ranges up to eight million cells remain tiled without omission',()=>{
  const m=structuredClone(meta);m.sheets[0].rows=190;m.sheets[0].cols=16384;
  const blocks=reader.tiles(m);
  assert.equal(blocks.reduce((n,b)=>n+b.rows*b.cols,0),190*16384);
  m.sheets[0].rows=489;assert.throws(()=>reader.tiles(m));
});
