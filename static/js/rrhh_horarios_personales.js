(function () {
  "use strict";

  const form = document.getElementById("jornada-personal");
  const panel = document.querySelector("[data-horarios-lote]");
  const turnosData = document.getElementById("horarios-turnos");
  if (!form || !panel || !turnosData) return;

  const turnos = JSON.parse(turnosData.textContent);
  const filas = Array.from(form.querySelectorAll("[data-dia-fila]"), (fila) => ({
    fila,
    elegir: fila.querySelector("[data-dia-elegir]"),
    turno: fila.querySelector("select"),
    entrada: fila.querySelector('input[name^="entrada_"]'),
    salida: fila.querySelector('input[name^="salida_"]')
  }));
  const entradaLote = panel.querySelector("[data-lote-entrada]");
  const salidaLote = panel.querySelector("[data-lote-salida]");
  const aplicar = panel.querySelector("[data-lote-aplicar]");
  const descanso = panel.querySelector("[data-lote-descanso]");
  const cuenta = panel.querySelector("[data-lote-cuenta]");
  const estado = panel.querySelector("[data-lote-estado]");

  function actualizarSeleccion() {
    const cantidad = filas.filter((dia) => dia.elegir.checked).length;
    cuenta.textContent = cantidad === 0 ? "Selecciona los días de esta persona"
      : cantidad === 1 ? "1 día seleccionado" : `${cantidad} días seleccionados`;
    aplicar.disabled = descanso.disabled = cantidad === 0;
  }

  function actualizarHorasDelDia(dia) {
    const esDescanso = dia.turno.value === "descanso";
    dia.entrada.disabled = esDescanso;
    dia.salida.disabled = esDescanso;
  }

  function cambiarTurno(dia, valor) {
    dia.turno.value = valor;
    // El selector con búsqueda lee el cambio para sincronizar su etiqueta antes del envío.
    dia.turno.dispatchEvent(new Event("change", { bubbles: true }));
  }

  function aplicarSeleccion(esDescanso) {
    if (form.dataset.actionPending === "true") return;
    const seleccion = filas.filter((dia) => dia.elegir.checked);
    if (!seleccion.length) return;

    if (!esDescanso && (!entradaLote.value || !salidaLote.value || entradaLote.value === salidaLote.value)) {
      estado.textContent = "Indica horas distintas de entrada y salida.";
      const campo = entradaLote.value ? salidaLote : entradaLote;
      campo.focus();
      return;
    }

    for (const dia of seleccion) {
      dia.entrada.value = esDescanso ? "" : entradaLote.value;
      dia.salida.value = esDescanso ? "" : salidaLote.value;
      cambiarTurno(dia, esDescanso ? "descanso" : "otro");
    }
    const dias = seleccion.length === 1 ? "1 día" : `${seleccion.length} días`;
    const resultado = esDescanso ? `Descanso marcado en ${dias}.` : `Horario aplicado a ${dias}.`;
    estado.textContent = `${resultado} Guarda la jornada para confirmar.`;
  }

  for (const dia of filas) {
    dia.elegir.closest("label").hidden = false;
    dia.elegir.addEventListener("change", () => {
      dia.fila.classList.toggle("horarios-fila-elegida", dia.elegir.checked);
      estado.textContent = "";
      actualizarSeleccion();
    });
    dia.fila.classList.toggle("horarios-fila-elegida", dia.elegir.checked);
    actualizarHorasDelDia(dia);
    dia.turno.addEventListener("change", () => {
      actualizarHorasDelDia(dia);
      if (dia.turno.value === "otro") return;
      const horario = turnos[dia.turno.value];
      dia.entrada.value = horario ? horario.entrada : "";
      dia.salida.value = horario ? horario.salida : "";
    });
    for (const campo of [dia.entrada, dia.salida]) {
      campo.addEventListener("input", () => {
        const valor = dia.entrada.value || dia.salida.value ? "otro" : "";
        if (dia.turno.value !== valor) cambiarTurno(dia, valor);
      });
    }
  }

  aplicar.addEventListener("click", () => aplicarSeleccion(false));
  descanso.addEventListener("click", () => aplicarSeleccion(true));
  actualizarSeleccion();
  panel.hidden = false;
}());
