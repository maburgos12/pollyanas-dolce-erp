# Lista de raya como soporte de nómina fiscal

Consulta: 3 de diciembre de 2026, PostgreSQL 16 de producción; pruebas en base local exclusiva de la tarea `rrhh-lista-raya-cotejo-sat-20261203`.

## Necesidad y unidad de análisis

Conservar un XLS de CONTPAQi por periodo y huella SHA256, con cotejo documental por persona. Subir soporte no confirma pago, entrega de despensa ni cierre de nómina.

## Fuentes y consumidores

| Fuente | Identidad y evidencia | Uso |
| --- | --- | --- |
| `NominaPeriodo`, `NominaLinea`, `NominaConceptoLinea` | Periodos 108 y 109; 71 y 72 líneas fiscales; importaciones 165 y 166, auditorías 50271 y 50272 | Nómina registrada, Reportes y planeación; se conserva íntegra |
| `NominaImportacion` | Estado `SOPORTE` y original binario privado, máximo 10 MB; único por periodo y hash en ese estado | Archivo descargable con permiso RRHH, actor y fecha; cotejo en `resumen.cotejo` |
| Listas 21 y 22 | Fechas 1–15 y 16–30 de noviembre de 2026; 68 y 71 personas | Evidencia documental separada, nunca líneas salariales adicionales |
| `EmpleadoBaja`, `IncapacidadEmpleado` | Bajas fechadas dentro de la quincena e incapacidades que se solapan; excluye canceladas | Contexto laboral del cotejo, incluidas personas sin recibo en las dos fuentes |

## Equivalencias y límites

El código localiza candidatos dentro del mismo periodo. Nombre, RFC, CURP y NSS incompatibles se marcan como identidad por revisar; no se crea, fusiona ni actualiza ningún empleado. El cotejo muestra personas presentes en una sola fuente, importes y diferencias operativas. RFC con guiones equivalentes no crea una identidad nueva.

Las bajas 79, 80 y 81 corresponden al 6, 9 y 10 de noviembre; la baja 83 al 28 de noviembre. Estas fechas y las incapacidades del periodo se consultan en RRHH antes de interpretar ausencias entre las listas y los recibos fiscales. La ficha inactiva se identifica como estado actual; no se infiere retroactivamente el estado de toda la quincena. Las bajas sin vínculo explícito se conservan en el contexto, sin asignarlas por similitud de nombre.

Una diferencia de percepciones y neto igual a la despensa, sin diferencia en deducciones, recibe la etiqueta descriptiva «Diferencia igual a despensa». No acredita cómo se pagó ni autoriza ajuste. Los soportes usan `SOPORTE`; los lectores fiscales/conciliados existentes filtran `IMPORTADA` o consultan directamente líneas, por lo que no se suman nuevamente a Reportes.

## Decisión y protección

Reutilizar importaciones y parser existentes. El original en la base queda dentro del respaldo PostgreSQL y evita exponer nómina en media público. La descarga conserva permisos RRHH, `private, no-store` y `nosniff`. El cotejo es un snapshot fechado al subir, no una comparación en vivo después de otras modificaciones.

La carga toma el bloqueo del periodo y tiene unicidad en PostgreSQL: un reintento devuelve el registro anterior. No crea periodos ni líneas, no cambia empleados, conceptos, importaciones fiscales, totales o estado. El importador de líneas comparte bloqueo y rechaza reemplazo de nómina histórica/fiscal, también desde CLI.

Validación reproducible: `manage.py test rrhh.tests_lista_raya_soporte rrhh.tests_lista_raya_identidad` en PostgreSQL exclusivo; pruebas de lectores de personal y pagos como consumidores. Cotejar también las dos entradas reales antes de entregar. Evidencia de comandos, SHA y entorno en el directorio externo de la tarea.
