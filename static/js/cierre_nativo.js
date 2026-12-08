(function () {
  'use strict';
  const shell = document.querySelector('.gp-cierre');
  if (!shell) return;
  function conservarCorte() {
    const corte = document.getElementById('cierre-resultado');
    if (!corte || !corte.dataset.revision) return;
    const data = corte.dataset;
    const actualizar = (url) => {
      url.searchParams.set('revision', data.revision);
      url.searchParams.set('digest', data.digest);
      url.searchParams.set('version', data.version);
      if (url.pathname.startsWith('/reportes/')) {
        url.searchParams.set('year', data.periodo.slice(0, 4));
        url.searchParams.set('month', String(Number(data.periodo.slice(5))));
      } else url.searchParams.set('periodo', data.periodo);
      return url;
    };
    document.querySelectorAll('[data-rentabilidad-secciones] a, [data-rentabilidad-resumen], [data-rentabilidad-contexto]').forEach((link) => {
      link.href = actualizar(new URL(link.href, location.origin)).href;
    });
    history.replaceState(null, '', actualizar(new URL(location.href)).href);
  }
  conservarCorte();
  new MutationObserver(conservarCorte).observe(shell, { childList: true });
}());
