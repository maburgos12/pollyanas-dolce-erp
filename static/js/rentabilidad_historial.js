(function () {
  "use strict";

  document.addEventListener("submit", function (event) {
    var form = event.target.closest(".gestion-precios form[data-async-action]");
    if (!form || form.dataset.actionPending === "true") return;
    var button = event.submitter || form.querySelector('[type="submit"]');
    if (!button) return;
    var original = document.activeElement === document.body ? button : document.activeElement;
    var observer = new MutationObserver(function () {
      if (button.disabled || form.dataset.actionPending === "true") return;
      observer.disconnect();
      if (original && original.isConnected && document.activeElement === document.body) {
        original.focus({ preventScroll: true });
      }
    });
    observer.observe(button, { attributes: true, attributeFilter: ["disabled"] });
  }, true);
}());
