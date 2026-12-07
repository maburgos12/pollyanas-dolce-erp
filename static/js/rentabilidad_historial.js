(function () {
  "use strict";

  function invalidateReferencePreview() {
    const result = document.getElementById("referencia-resultado");
    const confirmation = result && result.querySelector("form[data-referencia-confirmacion]");
    if (!confirmation) return;
    confirmation.hidden = true;
    confirmation.querySelector('[type="submit"]').disabled = true;
    result.querySelector("[data-referencia-obsoleta]").hidden = false;
  }

  document.addEventListener("change", function (event) {
    const form = event.target.closest("form[data-referencia-preview]");
    if (form && event.target.type === "file") {
      form._captureSnapshot = null;
      form._referenceSelection = (form._referenceSelection || 0) + 1;
      invalidateReferencePreview();
    }
  });
  document.addEventListener("erp:action-start", function (event) {
    if (event.target.matches("form[data-referencia-preview]")) {
      event.target._referenceStarted = event.target._referenceSelection || 0;
    }
  }, true);
  document.addEventListener("erp:action-success", function (event) {
    const form = event.target;
    if (form.matches("form[data-referencia-preview]")) {
      form._captureSnapshot = null;
      if (form._referenceStarted !== (form._referenceSelection || 0)) invalidateReferencePreview();
    }
  }, true);

  document.addEventListener("submit", function (event) {
    const form = event.target.closest(".gestion-precios form[data-async-action]");
    if (!form || form.dataset.actionPending === "true") return;
    const button = event.submitter || form.querySelector('[type="submit"]');
    if (!button) return;
    const original = document.activeElement === document.body ? button : document.activeElement;
    const observer = new MutationObserver(function () {
      if (button.disabled || form.dataset.actionPending === "true") return;
      observer.disconnect();
      if (original && original.isConnected && document.activeElement === document.body) {
        original.focus({ preventScroll: true });
      }
    });
    observer.observe(button, { attributes: true, attributeFilter: ["disabled"] });
  }, true);
}());
