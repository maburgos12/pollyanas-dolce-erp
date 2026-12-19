/* Deterministic executor shared by the task pane and failure-path tests. */
(function (root) {
  'use strict';
  function workbookUrl(value) {
    if (typeof value !== 'string' || !value || value.startsWith('//')) {
      throw new Error('Excel no devolvió una ubicación absoluta del libro.');
    }
    // Excel for Mac returns a POSIX path for local documents. Encode each
    // segment without resolving dot segments; the server validates enrollment.
    return value.startsWith('/') ? 'file://' + value.split('/').map(encodeURIComponent).join('/') : value;
  }
  function equal(a, b) {
    if (a === b) return true;
    if (!a || !b || typeof a !== 'object' || typeof b !== 'object' ||
        Array.isArray(a) !== Array.isArray(b)) return false;
    const keys = Object.keys(a).sort();
    return keys.length === Object.keys(b).length && keys.every(key =>
      Object.prototype.hasOwnProperty.call(b, key) && equal(a[key], b[key]));
  }
  function verify(job, after) {
    if (!equal(after.values, job.plan.expected) ||
        !equal(after.formulas, job.plan.data)) {
      throw new Error('El resultado no coincide con el esperado. Inspecciona el libro y el recibo.');
    }
  }
  async function execute(job, excel, api) {
    if (job.state !== 'proposed') throw new Error('La tarea ya fue intentada. Consulta el recibo.');
    const identity = await excel.identity();
    if (identity !== job.request.workbook) throw new Error('Cambió el libro activo.');
    const before = await excel.read(job.request);
    if (!equal(before, job.request.before)) throw new Error('El rango cambió desde la propuesta.');
    const backup = await excel.backup();
    await api('/backup/' + job.id, backup);
    // Identity and preconditions are checked again after potentially lengthy backup.
    if ((await excel.identity()) !== identity) throw new Error('Cambió el libro activo.');
    const fresh = await excel.read(job.request);
    if (!equal(fresh, job.request.before)) throw new Error('El rango cambió durante el respaldo.');
    await api('/claim/' + job.id, fresh);
    try {
      // Native adapter checks preconditions once more immediately before the write sync.
      await excel.write(job);
      verify(job, await excel.read(job.request));
      await excel.save();
      const after = await excel.read(job.request);
      verify(job, after);
      return await api('/finish/' + job.id, {saved: true, after});
    } catch (error) {
      try { await api('/uncertain/' + job.id, {}); } catch (_) { /* durable applying also forbids replay */ }
      throw error;
    }
  }
  if (typeof module !== 'undefined' && module.exports) module.exports = {execute, verify, equal, workbookUrl};
  else root.LocalExcelExecutor = {execute, verify, equal, workbookUrl};
})(typeof globalThis !== 'undefined' ? globalThis : this);
