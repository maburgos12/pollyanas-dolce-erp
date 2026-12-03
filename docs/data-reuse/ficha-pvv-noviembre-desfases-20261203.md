# Conciliación documental de las once diferencias de noviembre

Autoriza Mauricio cruzar ventas, transferencias e historiales Point y resolver
lo acreditado, reservando aclaraciones reales. No autoriza ajustes de inventario,
ventas, fechas, maestros, aprobación o sello mensual por aproximación.

Fuentes existentes: casos canónicos, PointDailySale, PointTransferLine, originales
PointProductHistoryImport/Row y cortes documentales. Captura mínima adicional:
notas por producto del 30/nov/2026 en El Túnel, sus detalles y cabeceras;
Stock/GetHeader y GetDetalle de movimientos exactos; detalle 41614. Una sesión
protegida sin espera por lote, máximo diez objetivos; no se recapturaron historias.
Un intento de ruta de notas devolvió 404; se abandonó y se reutilizó el contrato
frontend ya acreditado /Ventas/getVentasByProducto. Un lote encontró candado ocupado,
realizó cero HTTP y se ejecutó después de liberación natural.

Nueve diferencias de El Túnel quedan explicadas por ventas del 30/nov que Stock
registra el 1/dic y, en cinco productos, por la transferencia 40940 ya contenida
en la apertura de Stock, cuya recepción comercial está fechada el 1/nov.
Bollo Zanahoria de Bamoa combina el corte de recepción de 42059 con dos detalles
distintos de tres piezas en 41614. El historial muestra una sola fila y un salto
de tres piezas; el detalle íntegro acredita seis, sin inventar un movimiento.

En CEDIS el mismo detalle explica el salto, pero permanece una salida adicional
de cuatro piezas: movimiento 1732286. GetHeader devolvió vacío, GetDetalle cuatro
piezas de Bollo Zanahoria. La transferencia 41588 muestra cuatro enviadas y ocho
recibidas, pero no hay vínculo explícito suficiente para atribuirle esa salida
adicional. Conservar como aclaración de registro Point, sin declarar pérdida ni
culpa del remitente/receptor.

Contrato nuevo: POINT_DOCUMENTARY_CUT_RECONCILIATION_V1, eventos EXPLAIN
inmutables con recibos originales completos, hash del wire, HTTP200, consulta,
fecha, identidad y huella del cálculo. Verificar de nuevo el ledger oficial sin
HTTP; partidas ajenas, cobertura incompleta, desconocidos, cantidades distintas,
recibos editados o cambio de huella invalidan la explicación. No se modifica
ninguna cifra del caso. El reporte muestra Explicado documentalmente y conserva
la diferencia numérica; no aprueba ni cierra documentalmente el mes.

Evidencia privada de ejecución y respuestas originales:
`/Users/mauricioburgos/.codex-task-artifacts/pvv-noviembre-diferencias-20261203`.
Publicación, aceptación e idempotencia se registran allí cuando se ejecuten.
