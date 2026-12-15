/* A return draft is evidence, not a receipt. Never replay it automatically. */
(function (root) {
  "use strict";
  const DB_NAME = "pollyanas-logistica-regresos-v1";
  const STORE = "regresos";
  const writes = new Map();
  const sending = new Set();

  function key(username, bitacora) {
    if (!username || !bitacora?.id || !bitacora?.unidad || !bitacora?.fecha) return null;
    return JSON.stringify([String(username), bitacora.id, bitacora.unidad, bitacora.fecha]);
  }

  function access(mode, operation) {
    return new Promise((resolve, reject) => {
      if (!root.indexedDB) return reject(new Error("El teléfono no permite guardar el borrador."));
      const request = root.indexedDB.open(DB_NAME, 1);
      let settled = false;
      const fail = () => {
        if (settled) return;
        settled = true;
        reject(new Error("No se pudo conservar el regreso en este teléfono."));
      };
      request.onerror = request.onblocked = fail;
      request.onupgradeneeded = () => request.result.createObjectStore(STORE);
      request.onsuccess = () => {
        const db = request.result;
        if (settled) { db.close(); return; }
        let transaction;
        let result;
        try {
          transaction = db.transaction(STORE, mode);
          const action = operation(transaction.objectStore(STORE));
          action.onsuccess = () => { result = action.result; };
          transaction.oncomplete = () => { db.close(); settled = true; resolve(result); };
          transaction.onerror = transaction.onabort = () => { db.close(); fail(); };
        } catch (_) { db.close(); fail(); }
      };
    });
  }

  function write(id, value) {
    if (!id) return Promise.reject(new Error("No se identificó el turno del borrador."));
    const previous = writes.get(id) || Promise.resolve();
    const next = previous.catch(() => {}).then(() => access("readwrite", store =>
      value === null ? store.delete(id) : store.put(value, id)));
    writes.set(id, next);
    next.finally(() => { if (writes.get(id) === next) writes.delete(id); }).catch(() => {});
    return next;
  }

  async function read(id) {
    if (!id) return null;
    await (writes.get(id) || Promise.resolve()).catch(() => {});
    const value = await access("readonly", store => store.get(id));
    if (!value) return null;
    const photo = value.foto_tablero_llegada;
    if (photo && photo.size) {
      value.foto_tablero_llegada = new File([photo], value.filename || "regreso.jpg", {
        type: photo.type, lastModified: value.lastModified
      });
    }
    return value;
  }

  function snapshot(draft) {
    const photo = draft.foto_tablero_llegada;
    return {
      km_llegada: String(draft.km_llegada || ""),
      nivel_gas_llegada: draft.nivel_gas_llegada || "",
      foto_tablero_llegada: photo || null,
      filename: photo?.name || "", lastModified: photo?.lastModified || 0
    };
  }

  function receiptMatches(receipt, id, data) {
    return Boolean(receipt && Number(receipt.id) === Number(id) && receipt.cerrada === true &&
      receipt.foto_tablero_llegada &&
      Number(receipt.km_llegada) === Number(data.km_llegada) &&
      receipt.nivel_gas_llegada === data.nivel_gas_llegada);
  }

  async function body(data) {
    const photo = data.foto_tablero_llegada;
    if (!photo?.size) throw new Error("Falta la foto original del tablero de llegada.");
    const bytes = await photo.arrayBuffer();
    if (bytes.byteLength !== photo.size) throw new Error("No se pudo leer completa la foto de llegada.");
    // Construct a complete multipart Blob instead of asking the mobile browser
    // to stream a picker-backed File through FormData again after restoration.
    const boundary = "pollyana-regreso-" + Array.from(crypto.getRandomValues(new Uint8Array(16)), n => n.toString(16).padStart(2, "0")).join("");
    const filename = String(photo.name || "regreso.jpg").replace(/[\\"\r\n]/g, "_");
    const mime = /^image\/[a-z0-9.+-]+$/i.test(photo.type) ? photo.type : "application/octet-stream";
    return new Blob([
      `--${boundary}\r\nContent-Disposition: form-data; name="km_llegada"\r\n\r\n${data.km_llegada}\r\n`,
      `--${boundary}\r\nContent-Disposition: form-data; name="nivel_gas_llegada"\r\n\r\n${data.nivel_gas_llegada}\r\n`,
      `--${boundary}\r\nContent-Disposition: form-data; name="foto_tablero_llegada"; filename="${filename}"\r\nContent-Type: ${mime}\r\n\r\n`,
      bytes, `\r\n--${boundary}--\r\n`
    ], { type: `multipart/form-data; boundary=${boundary}` });
  }

  function begin(id) {
    if (!id || sending.has(id)) return false;
    sending.add(id);
    return true;
  }

  function end(id) { sending.delete(id); }

  root.PollyanaRegresoDraft = { key, read, write, snapshot, receiptMatches, body, begin, end };
})(globalThis);
