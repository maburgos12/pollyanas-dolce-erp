const test = require('node:test');
const assert = require('node:assert/strict');
const {execute} = require('../web/executor.js');

function fixture() {
  const before = {values: [[0]], formulas: [[0]]};
  const after = {values: [[2]], formulas: [[2]]};
  const job = {id: 'id', state: 'proposed', request: {workbook: 'file:///pilot.xlsx', before},
    plan: {kind: 'values', data: [[2]], expected: [[2]]}};
  const calls = [];
  let current = before;
  const excel = {
    identity: async () => job.request.workbook,
    read: async () => current,
    backup: async () => new Uint8Array([1, 2]),
    write: async () => {calls.push('write'); current = after;},
    save: async () => {calls.push('save');},
  };
  const api = async (route) => {calls.push(route); return job;};
  return {job, calls, excel, api, before};
}

test('backs up and claims before writing; verifies then saves and rereads', async () => {
  const f = fixture();
  await execute(f.job, f.excel, f.api);
  assert.deepEqual(f.calls, ['/backup/id', '/claim/id', 'write', 'save', '/finish/id']);
});
test('precondition conflict prevents all writes', async () => {
  const f = fixture();
  f.excel.read = async () => ({values: [[99]], formulas: [[99]]});
  await assert.rejects(execute(f.job, f.excel, f.api), /cambió/);
  assert.deepEqual(f.calls, []);
});
test('identity switch prevents writes', async () => {
  const f = fixture();
  f.excel.identity = async () => 'file:///other.xlsx';
  await assert.rejects(execute(f.job, f.excel, f.api), /libro/);
  assert.deepEqual(f.calls, []);
});
test('write failure marks uncertain without automatic retry or rollback', async () => {
  const f = fixture();
  f.excel.write = async () => {f.calls.push('write'); throw Error('network');};
  await assert.rejects(execute(f.job, f.excel, f.api), /network/);
  assert.deepEqual(f.calls, ['/backup/id', '/claim/id', 'write', '/uncertain/id']);
});
test('bad result prevents save and becomes uncertain', async () => {
  const f = fixture();
  f.excel.write = async () => {f.calls.push('write');};
  await assert.rejects(execute(f.job, f.excel, f.api), /esperado/);
  assert.ok(!f.calls.includes('save'));
  assert.equal(f.calls.at(-1), '/uncertain/id');
});
test('failure claiming never dispatches a write', async () => {
  const f = fixture();
  f.api = async (route) => {f.calls.push(route); if (route.startsWith('/claim')) throw Error('timeout');};
  await assert.rejects(execute(f.job, f.excel, f.api), /timeout/);
  assert.ok(!f.calls.includes('write'));
});
test('HTTP canonical JSON key order does not create a false conflict', async () => {
  const f = fixture();
  f.job.request.before = {formulas: [[0]], values: [[0]]};
  await execute(f.job, f.excel, f.api);
  assert.ok(f.calls.includes('/finish/id'));
});
test('native Mac absolute paths become exact file URLs without interpreting path characters', () => {
  const {workbookUrl} = require('../web/executor.js');
  assert.equal(workbookUrl('/Users/test/PILOTO.xlsx'), 'file:///Users/test/PILOTO.xlsx');
  assert.equal(workbookUrl('/Users/test/Presupuesto #1 50%.xlsx'),
    'file:///Users/test/Presupuesto%20%231%2050%25.xlsx');
  assert.equal(workbookUrl('/Users/test/../PILOTO.xlsx'), 'file:///Users/test/../PILOTO.xlsx');
  assert.equal(workbookUrl('https://example.test/book.xlsx'), 'https://example.test/book.xlsx');
  assert.throws(() => workbookUrl('//server/book.xlsx'));
  assert.throws(() => workbookUrl(''));
});
