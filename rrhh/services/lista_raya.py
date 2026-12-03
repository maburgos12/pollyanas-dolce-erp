from __future__ import annotations

import hashlib
import math
import re
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import pandas as pd


PERCEPCION = "PERCEPCION"
DEDUCCION = "DEDUCCION"


@dataclass(frozen=True)
class ConceptoListaRaya:
    tipo: str
    codigo: str
    nombre: str
    valor: Decimal
    importe: Decimal


@dataclass(frozen=True)
class EmpleadoListaRaya:
    codigo: str
    nombre: str
    area: str
    rfc: str
    nss: str
    curp: str
    fecha_ingreso: date | None
    salario_diario: Decimal
    sdi: Decimal
    sbc: Decimal
    dias_pagados: Decimal
    horas_trabajadas: Decimal
    horas_dia: Decimal
    horas_extra: Decimal
    ausencias: Decimal
    incapacidades: Decimal
    total_percepciones: Decimal
    total_deducciones: Decimal
    neto: Decimal
    conceptos: list[ConceptoListaRaya] = field(default_factory=list)


@dataclass(frozen=True)
class ListaRayaParseResult:
    source_path: str
    source_hash: str
    empresa: str
    fecha_inicio: date | None
    fecha_fin: date | None
    periodo_numero: str
    empleados: list[EmpleadoListaRaya]
    total_empleados_reportado: int
    total_percepciones_reportado: Decimal
    total_deducciones_reportado: Decimal
    total_neto_reportado: Decimal

    @property
    def total_percepciones_calculado(self) -> Decimal:
        return sum((row.total_percepciones for row in self.empleados), Decimal("0"))

    @property
    def total_deducciones_calculado(self) -> Decimal:
        return sum((row.total_deducciones for row in self.empleados), Decimal("0"))

    @property
    def total_neto_calculado(self) -> Decimal:
        return sum((row.neto for row in self.empleados), Decimal("0"))

    def validation_summary(self) -> dict[str, Any]:
        return {
            "empleados_detectados": len(self.empleados),
            "empleados_reportados": self.total_empleados_reportado,
            "total_percepciones_calculado": str(self.total_percepciones_calculado),
            "total_percepciones_reportado": str(self.total_percepciones_reportado),
            "total_deducciones_calculado": str(self.total_deducciones_calculado),
            "total_deducciones_reportado": str(self.total_deducciones_reportado),
            "total_neto_calculado": str(self.total_neto_calculado),
            "total_neto_reportado": str(self.total_neto_reportado),
            "cuadra_empleados": len(self.empleados) == self.total_empleados_reportado,
            "cuadra_percepciones": self.total_percepciones_calculado == self.total_percepciones_reportado,
            "cuadra_deducciones": self.total_deducciones_calculado == self.total_deducciones_reportado,
            "cuadra_neto": self.total_neto_calculado == self.total_neto_reportado,
        }


def parse_lista_raya_xls(path: str | Path) -> ListaRayaParseResult:
    source = Path(path)
    file_bytes = source.read_bytes()
    source_hash = hashlib.sha256(file_bytes).hexdigest()
    df = pd.read_excel(source, sheet_name="Lista de raya", header=None, engine="xlrd")

    starts = _employee_start_rows(df)
    total_general_row = _find_row_with_exact_text(df, "Total General")
    if total_general_row is None:
        raise ValueError("No se encontró la sección Total General en la lista de raya.")
    if not starts:
        raise ValueError("No se detectaron empleados en la lista de raya.")

    empleados: list[EmpleadoListaRaya] = []
    for index, start in enumerate(starts):
        end = starts[index + 1] if index + 1 < len(starts) else total_general_row
        empleados.append(_parse_employee_block(df, start, end))

    return ListaRayaParseResult(
        source_path=str(source),
        source_hash=source_hash,
        empresa=_clean(df.iat[1, 4]),
        fecha_inicio=_parse_period_dates(_clean(df.iat[4, 4]))[0],
        fecha_fin=_parse_period_dates(_clean(df.iat[4, 4]))[1],
        periodo_numero=_clean(df.iat[5, 4]),
        empleados=empleados,
        total_empleados_reportado=int(_find_value_by_label(df, "Total de empleados general") or 0),
        total_percepciones_reportado=_find_total_general_amount(df, "Total Percepciones"),
        total_deducciones_reportado=_find_total_general_amount(df, "Total Deducciones"),
        total_neto_reportado=_find_value_by_label(df, "Neto general"),
    )


def validar_lista_raya_cuadre(result: ListaRayaParseResult) -> dict[str, Any]:
    summary = result.validation_summary()
    checks = [
        summary["cuadra_empleados"],
        summary["cuadra_percepciones"],
        summary["cuadra_deducciones"],
        summary["cuadra_neto"],
    ]
    if not all(checks):
        raise ValueError("La lista de raya no cuadra contra los totales generales; no se importó.")
    if not result.fecha_inicio or not result.fecha_fin:
        raise ValueError("No se pudo detectar el rango de fechas del periodo.")
    if len({row.codigo for row in result.empleados}) != len(result.empleados):
        raise ValueError("La lista contiene códigos de empleado repetidos; revisa el archivo.")
    return summary


def importar_lista_raya_nomina(
    path: str | Path,
    *,
    created_by=None,
    replace: bool = False,
    commit: bool = True,
    archivo_nombre: str | None = None,
) -> dict[str, Any]:
    from django.db import transaction
    from django.utils import timezone

    from recetas.utils.normalizacion import normalizar_nombre
    from rrhh.models import Empleado, EmpleadoIdentidadPendiente, NominaConceptoLinea, NominaImportacion, NominaLinea, NominaPeriodo
    from rrhh.services_identidad import registrar_identidad_pendiente, sugerir_empleado_por_nombre

    source = Path(path)
    result = parse_lista_raya_xls(source)
    summary = validar_lista_raya_cuadre(result)
    if not commit:
        return {
            "result": result,
            "summary": summary,
            "periodo": None,
            "importacion": None,
            "created": False,
            "replaced": False,
        }

    with transaction.atomic():
        periodo, created = NominaPeriodo.objects.get_or_create(
            fecha_inicio=result.fecha_inicio,
            fecha_fin=result.fecha_fin,
            tipo_periodo=NominaPeriodo.TIPO_QUINCENAL,
            defaults={
                "estatus": NominaPeriodo.ESTATUS_BORRADOR,
                "notas": f"Importado desde lista de raya: {archivo_nombre or source.name}",
                "created_by": created_by,
            },
        )
        replaced = False
        periodo = NominaPeriodo.objects.select_for_update().get(pk=periodo.pk)
        if not created and periodo.lineas.exists():
            if (periodo.lineas.filter(snapshot_origen=NominaLinea.SNAPSHOT_HISTORICA).exists()
                    or periodo.importaciones.filter(resumen__fuente__in=["SAT ERP", "CFDI SAT ERP"]).exists()):
                raise ValueError("El periodo conserva nómina fiscal. Guarda la lista como soporte y cotejo, sin reemplazar líneas.")
            if not replace:
                raise ValueError(f"El periodo {periodo.folio} ya tiene líneas. Usa reemplazar para reimportar.")
            periodo.lineas.all().delete()
            replaced = True

        empleados_by_codigo = {
            empleado.codigo: empleado
            for empleado in Empleado.objects.filter(codigo__in=[row.codigo for row in result.empleados])
        }
        empleados_to_create: list[Empleado] = []
        empleados_to_update: list[Empleado] = []
        empleados_by_row_codigo: dict[str, Empleado] = {}
        for row in result.empleados:
            empleado = empleados_by_codigo.get(row.codigo)
            if not empleado:
                empleado = sugerir_empleado_por_nombre(row.nombre)
                if empleado:
                    registrar_identidad_pendiente(
                        fuente=EmpleadoIdentidadPendiente.FUENTE_NOMINA,
                        codigo_externo=row.codigo,
                        nombre_externo=row.nombre,
                        notas="Detectado automáticamente desde lista de raya.",
                    )
                    empleados_to_update.append(empleado)
                else:
                    empleado = Empleado(codigo=row.codigo)
                    empleados_to_create.append(empleado)
            else:
                empleados_to_update.append(empleado)
            if not empleado._state.adding:
                # Un código reutilizado no autoriza reemplazar la identidad de RRHH.
                for campo in ("nombre", "rfc", "curp", "nss"):
                    anterior = normalizar_nombre(getattr(empleado, campo))
                    entrante = normalizar_nombre(getattr(row, campo))
                    if campo != "nombre":
                        anterior = re.sub(r"[^a-z0-9]", "", anterior)
                        entrante = re.sub(r"[^a-z0-9]", "", entrante)
                    if anterior and entrante and anterior != entrante:
                        raise ValueError(
                            f"El código {row.codigo} tiene una discrepancia de identidad "
                            f"en {campo}. Revisa la ficha RRHH y CONTPAQi antes de importar."
                        )
            empleados_by_row_codigo[row.codigo] = empleado
            empleado.nombre = row.nombre
            empleado.nombre_normalizado = normalizar_nombre(row.nombre)
            empleado.rfc = row.rfc
            empleado.curp = row.curp
            empleado.nss = row.nss
            empleado.area = empleado.area or row.area
            if empleado._state.adding or empleado.activo:
                empleado.fecha_ingreso = row.fecha_ingreso or timezone.localdate()
            empleado.salario_diario = row.salario_diario

        if empleados_to_create:
            Empleado.objects.bulk_create(empleados_to_create)
        if empleados_to_update:
            Empleado.objects.bulk_update(
                empleados_to_update,
                [
                    "nombre",
                    "nombre_normalizado",
                    "rfc",
                    "curp",
                    "nss",
                    "area",
                    "fecha_ingreso",
                    "salario_diario",
                ],
            )

        empleados_exactos_by_codigo = {
            empleado.codigo: empleado
            for empleado in Empleado.objects.filter(codigo__in=[row.codigo for row in result.empleados])
        }
        empleados_by_codigo = {}
        for row in result.empleados:
            empleado = empleados_exactos_by_codigo.get(row.codigo) or empleados_by_row_codigo[row.codigo]
            if not empleado.pk:
                empleado = Empleado.objects.get(codigo=row.codigo)
            empleados_by_codigo[row.codigo] = empleado
        lineas_to_create: list[NominaLinea] = []
        snapshot_capturado_en = timezone.now()
        row_by_codigo = {row.codigo: row for row in result.empleados}
        for row in result.empleados:
            empleado = empleados_by_codigo[row.codigo]
            sueldo = _sum_concepts(row.conceptos, PERCEPCION, "Sueldo")
            lineas_to_create.append(
                NominaLinea(
                    periodo=periodo,
                    empleado=empleado,
                    sucursal_snapshot_id=empleado.sucursal_ref_id,
                    departamento_snapshot=empleado.departamento or "",
                    puesto_operativo_snapshot=empleado.puesto_operativo or "",
                    nivel_organizacional_snapshot=empleado.nivel_organizacional or "",
                    snapshot_origen=NominaLinea.SNAPSHOT_LISTA_RAYA,
                    snapshot_capturado_en=snapshot_capturado_en,
                    dias_trabajados=row.dias_pagados,
                    horas_trabajadas=row.horas_trabajadas,
                    horas_dia=row.horas_dia,
                    horas_extra=row.horas_extra,
                    ausencias=row.ausencias,
                    incapacidades=row.incapacidades,
                    sdi=row.sdi,
                    sbc=row.sbc,
                    salario_base=sueldo,
                    bonos=row.total_percepciones - sueldo,
                    descuentos=row.total_deducciones,
                    total_percepciones=row.total_percepciones,
                    neto_calculado=row.neto,
                )
            )

        NominaLinea.objects.bulk_create(lineas_to_create)
        lineas_by_empleado_id = {
            linea.empleado_id: linea
            for linea in periodo.lineas.select_related("empleado").filter(empleado_id__in=[e.id for e in empleados_by_codigo.values()])
        }
        conceptos_to_create: list[NominaConceptoLinea] = []
        for codigo, row in row_by_codigo.items():
            linea = lineas_by_empleado_id[empleados_by_codigo[codigo].id]
            conceptos_to_create.extend(
                [
                    NominaConceptoLinea(
                        linea=linea,
                        tipo=concept.tipo,
                        codigo_concepto=concept.codigo,
                        nombre=concept.nombre,
                        valor=concept.valor,
                        importe=concept.importe,
                    )
                    for concept in row.conceptos
                ]
            )
        NominaConceptoLinea.objects.bulk_create(conceptos_to_create)

        periodo.recompute_totals()
        periodo.save(update_fields=["total_bruto", "total_descuentos", "total_neto", "updated_at"])
        importacion = NominaImportacion.objects.create(
            archivo_nombre=archivo_nombre or source.name,
            archivo_hash=result.source_hash,
            periodo=periodo,
            estatus=NominaImportacion.ESTATUS_IMPORTADA,
            empleados_detectados=len(result.empleados),
            total_percepciones=result.total_percepciones_calculado,
            total_deducciones=result.total_deducciones_calculado,
            total_neto=result.total_neto_calculado,
            resumen=summary,
            created_by=created_by,
        )

    return {
        "result": result,
        "summary": summary,
        "periodo": periodo,
        "importacion": importacion,
        "created": created,
        "replaced": replaced,
    }


def guardar_soporte_lista_raya(path, *, created_by=None, archivo_nombre=None):
    """Conserva evidencia y un cotejo fechado; nunca aplica diferencias a nómina."""
    from django.db import transaction
    from core.audit import log_event
    from rrhh.models import NominaImportacion, NominaPeriodo

    source = Path(path)
    if source.stat().st_size > 10 * 1024 * 1024:
        raise ValueError("La lista de raya debe pesar como máximo 10 MB.")
    contenido = source.read_bytes()
    result = parse_lista_raya_xls(source)
    summary = validar_lista_raya_cuadre(result)
    if hashlib.sha256(contenido).hexdigest() != result.source_hash:
        raise ValueError("El archivo cambió durante la lectura; vuelve a seleccionarlo.")
    with transaction.atomic():
        periodos = list(NominaPeriodo.objects.select_for_update().filter(
            fecha_inicio=result.fecha_inicio, fecha_fin=result.fecha_fin,
            tipo_periodo=NominaPeriodo.TIPO_QUINCENAL).order_by("pk")[:2])
        if not periodos:
            raise ValueError("No existe una nómina para esas fechas. Revisa el periodo antes de guardar el soporte.")
        if len(periodos) != 1:
            raise ValueError("Hay más de una nómina para esas fechas; revisa el periodo antes de guardar el soporte.")
        periodo = periodos[0]
        existente = periodo.importaciones.filter(estatus=NominaImportacion.ESTATUS_SOPORTE,
            archivo_hash=result.source_hash).first()
        if existente:
            return existente, False
        lineas = list(periodo.lineas.select_related("empleado"))
        if not lineas:
            raise ValueError("El periodo no tiene líneas para cotejar. Importa la nómina primero.")
        summary["cotejo"] = cotejar_lista_raya(result, lineas)
        soporte = NominaImportacion.objects.create(periodo=periodo,
            archivo_nombre=Path(archivo_nombre or source.name).name[:255], archivo_hash=result.source_hash,
            archivo_contenido=contenido, estatus=NominaImportacion.ESTATUS_SOPORTE,
            empleados_detectados=len(result.empleados), total_percepciones=result.total_percepciones_calculado,
            total_deducciones=result.total_deducciones_calculado, total_neto=result.total_neto_calculado,
            resumen=summary, created_by=created_by)
        log_event(created_by, "DOCUMENT", "rrhh.NominaImportacion", str(soporte.pk),
            {"periodo_id": periodo.pk, "archivo_hash": result.source_hash, "modo": "SOPORTE"})
        return soporte, True


def cotejar_lista_raya(result, lineas):
    from recetas.utils.normalizacion import normalizar_nombre
    from rrhh.models import EmpleadoBaja, IncapacidadEmpleado

    def identidad(value):
        return re.sub(r"[^a-z0-9]", "", normalizar_nombre(value))

    def importe(value):
        return str(value.quantize(Decimal("0.01")))

    contexto_rrhh = []
    for baja in EmpleadoBaja.objects.filter(fecha_baja__range=(result.fecha_inicio, result.fecha_fin)).select_related("empleado"):
        contexto_rrhh.append({"tipo": "Baja registrada", "registro_id": baja.pk,
            "codigo": baja.empleado.codigo if baja.empleado_id else "", "nombre": baja.nombre,
            "inicio": baja.fecha_baja.isoformat(), "fin": baja.fecha_baja.isoformat(), "estado": "Registrada"})
    for incapacidad in IncapacidadEmpleado.objects.filter(fecha_inicio__lte=result.fecha_fin,
            fecha_fin__gte=result.fecha_inicio).exclude(estado=IncapacidadEmpleado.ESTADO_CANCELADA).select_related("empleado"):
        contexto_rrhh.append({"tipo": "Incapacidad", "registro_id": incapacidad.pk,
            "codigo": incapacidad.empleado.codigo, "nombre": incapacidad.empleado.nombre,
            "inicio": incapacidad.fecha_inicio.isoformat(), "fin": incapacidad.fecha_fin.isoformat(),
            "estado": incapacidad.get_estado_display()})
    por_codigo = {linea.empleado.codigo: linea for linea in lineas}
    filas = []
    campos = [("Días pagados", "dias_pagados", "dias_trabajados"),
        ("Horas trabajadas", "horas_trabajadas", "horas_trabajadas"),
        ("Horas por día", "horas_dia", "horas_dia"), ("Horas extra", "horas_extra", "horas_extra"),
        ("Ausencias", "ausencias", "ausencias"), ("Incapacidades", "incapacidades", "incapacidades"),
        ("SDI", "sdi", "sdi"), ("SBC", "sbc", "sbc")]
    for row in result.empleados:
        linea = por_codigo.get(row.codigo)
        fila = {"codigo": row.codigo, "nombre": row.nombre, "neto_lista": importe(row.neto),
            "neto_erp": None, "diferencia_neto": None, "despensa": importe(_sum_concepts(row.conceptos, PERCEPCION, "Despensa")),
            "diferencias": [], "estado": "Solo en lista"}
        if linea:
            fila.update(linea_id=linea.pk, neto_erp=importe(linea.neto_calculado),
                diferencia_neto=importe(linea.neto_calculado - row.neto))
            conflicto = [campo for campo in ("nombre", "rfc", "curp", "nss")
                if identidad(getattr(row, campo)) and identidad(getattr(linea.empleado, campo))
                and identidad(getattr(row, campo)) != identidad(getattr(linea.empleado, campo))]
            if conflicto:
                fila["estado"] = "Identidad por revisar"
                fila["identidad_campos"] = conflicto
            else:
                delta = (linea.total_percepciones - row.total_percepciones,
                    linea.descuentos - row.total_deducciones, linea.neto_calculado - row.neto)
                despensa = Decimal(fila["despensa"])
                fila["estado"] = ("Importes iguales" if delta == (0, 0, 0) else
                    "Diferencia igual a despensa" if delta == (despensa, 0, despensa) else "Importes por revisar")
            for label, entrada, registrado in campos + [
                    ("Percepciones", "total_percepciones", "total_percepciones"),
                    ("Deducciones", "total_deducciones", "descuentos")]:
                a, b = getattr(row, entrada), getattr(linea, registrado)
                if a != b:
                    fila["diferencias"].append({"campo": label, "lista": importe(a), "erp": importe(b)})
        filas.append(fila)
    codigos = {row.codigo for row in result.empleados}
    for linea in lineas:
        if linea.empleado.codigo not in codigos:
            filas.append({"codigo": linea.empleado.codigo, "nombre": linea.empleado.nombre,
                "neto_lista": None, "neto_erp": importe(linea.neto_calculado),
                "diferencia_neto": None, "estado": "Solo en ERP", "diferencias": []})
    for fila in filas:
        fila["contexto_rrhh"] = "; ".join(
            f"{item['tipo']}: {date.fromisoformat(item['inicio']).strftime('%d/%m/%Y')} a {date.fromisoformat(item['fin']).strftime('%d/%m/%Y')}"
            for item in contexto_rrhh if item["codigo"] and item["codigo"] == fila["codigo"])
        linea = por_codigo.get(fila["codigo"])
        fila["ficha_inactiva"] = bool(linea and not linea.empleado.activo)
    total_erp = sum((linea.neto_calculado for linea in lineas), Decimal("0"))
    return {"filas": filas, "contexto_rrhh": contexto_rrhh, "lineas_erp": len(lineas), "neto_erp": importe(total_erp),
        "neto_lista": importe(result.total_neto_calculado),
        "diferencia_neto": importe(total_erp - result.total_neto_calculado)}


def _sum_concepts(concepts: list[ConceptoListaRaya], tipo: str, nombre: str) -> Decimal:
    return sum(
        (concept.importe for concept in concepts if concept.tipo == tipo and concept.nombre.strip() == nombre),
        Decimal("0"),
    )


def _parse_employee_block(df: pd.DataFrame, start: int, end: int) -> EmpleadoListaRaya:
    row_name = df.iloc[start]
    row_identity = df.iloc[start + 1]
    row_salary = df.iloc[start + 2]
    row_time = df.iloc[start + 3]

    concepts: list[ConceptoListaRaya] = []
    total_percepciones = Decimal("0")
    total_deducciones = Decimal("0")
    neto = Decimal("0")
    ausencias = Decimal("0")
    incapacidades = Decimal("0")

    for row_index in range(start + 4, end):
        row = df.iloc[row_index]
        if any(_clean(value).startswith("Total Departamento") for value in row):
            break
        left_label = _clean(row.iloc[1])
        right_label = _clean(row.iloc[6])
        if left_label == "Total Percepciones":
            total_percepciones = _decimal(row.iloc[3])
            total_deducciones = _decimal(row.iloc[8])
            continue
        if left_label == "Neto a pagar":
            neto = _decimal(row.iloc[3])
            continue
        if left_label == "Ausencias":
            ausencias = _decimal(row.iloc[2])
            continue
        if left_label == "Incapacidades":
            incapacidades = _decimal(row.iloc[2])
            continue
        if left_label and _is_number(row.iloc[0]):
            concepts.append(
                ConceptoListaRaya(
                    tipo=PERCEPCION,
                    codigo=str(int(row.iloc[0])),
                    nombre=left_label,
                    valor=_decimal(row.iloc[2]),
                    importe=_decimal(row.iloc[3]),
                )
            )
        if right_label and _is_number(row.iloc[5]):
            concepts.append(
                ConceptoListaRaya(
                    tipo=DEDUCCION,
                    codigo=str(int(row.iloc[5])),
                    nombre=right_label,
                    valor=_decimal(row.iloc[7]),
                    importe=_decimal(row.iloc[8]),
                )
            )

    return EmpleadoListaRaya(
        codigo=str(int(row_name.iloc[0])),
        nombre=_clean(row_name.iloc[1]),
        area=_clean(row_identity.iloc[1]),
        rfc=_after_colon(row_identity.iloc[2]),
        nss=_after_colon(row_identity.iloc[3]),
        curp=_after_colon(row_time.iloc[7]),
        fecha_ingreso=_parse_date(_after_colon(row_salary.iloc[1])),
        salario_diario=_first_decimal(row_salary.iloc[2]),
        sdi=_first_decimal(row_salary.iloc[3]),
        sbc=_first_decimal(row_salary.iloc[4]),
        dias_pagados=_decimal(row_time.iloc[2]),
        horas_trabajadas=_first_decimal(row_time.iloc[3]),
        horas_dia=_first_decimal(row_time.iloc[4]),
        horas_extra=_decimal(row_time.iloc[6]),
        ausencias=ausencias,
        incapacidades=incapacidades,
        total_percepciones=total_percepciones,
        total_deducciones=total_deducciones,
        neto=neto,
        conceptos=concepts,
    )


def _employee_start_rows(df: pd.DataFrame) -> list[int]:
    starts: list[int] = []
    for index, row in df.iterrows():
        number = row.iloc[0]
        name = row.iloc[1]
        if not _is_number(number) or not isinstance(name, str):
            continue
        stripped = name.strip()
        if stripped and stripped.upper() == stripped and "TOTAL" not in stripped:
            starts.append(index)
    return starts


def _find_row_with_exact_text(df: pd.DataFrame, text: str) -> int | None:
    for index, row in df.iterrows():
        if any(_clean(value) == text for value in row):
            return int(index)
    return None


def _find_value_by_label(df: pd.DataFrame, label: str) -> Decimal:
    for _, row in df.iterrows():
        for col_index, value in enumerate(row):
            if _clean(value) != label:
                continue
            for right_index in range(col_index + 1, len(row)):
                if _decimal(row.iloc[right_index]) != Decimal("0"):
                    return _decimal(row.iloc[right_index])
    return Decimal("0")


def _find_total_general_amount(df: pd.DataFrame, label: str) -> Decimal:
    total_general_row = _find_row_with_exact_text(df, "Total General") or 0
    for _, row in df.iloc[total_general_row:].iterrows():
        for col_index, value in enumerate(row):
            if _clean(value) != label:
                continue
            for right_index in range(col_index + 1, len(row)):
                if _decimal(row.iloc[right_index]) != Decimal("0"):
                    return _decimal(row.iloc[right_index])
    return Decimal("0")


def _parse_period_dates(text: str) -> tuple[date | None, date | None]:
    matches = re.findall(r"(\d{1,2}/[A-Za-zÁÉÍÓÚáéíóú]{3}/\d{4})", text)
    if len(matches) < 2:
        return None, None
    return _parse_date(matches[0]), _parse_date(matches[1])


def _parse_date(value: str) -> date | None:
    value = value.strip()
    if not value:
        return None
    month_map = {
        "ene": 1,
        "feb": 2,
        "mar": 3,
        "abr": 4,
        "may": 5,
        "jun": 6,
        "jul": 7,
        "ago": 8,
        "sep": 9,
        "oct": 10,
        "nov": 11,
        "dic": 12,
    }
    parts = value.split("/")
    try:
        if len(parts) == 3 and parts[1].lower()[:3] in month_map:
            return date(int(parts[2]), month_map[parts[1].lower()[:3]], int(parts[0]))
        return datetime.strptime(value, "%d/%m/%Y").date()
    except ValueError:
        return None


def _after_colon(value: Any) -> str:
    text = _clean(value)
    return text.split(":", 1)[1].strip() if ":" in text else ""


def _first_decimal(value: Any) -> Decimal:
    match = re.search(r"-?\d+(?:\.\d+)?", _clean(value).replace(",", ""))
    return _decimal(match.group(0)) if match else Decimal("0")


def _decimal(value: Any) -> Decimal:
    text = _clean(value).replace(",", "")
    if not text:
        return Decimal("0")
    try:
        return Decimal(text)
    except (InvalidOperation, TypeError, ValueError):
        return Decimal("0")


def _clean(value: Any) -> str:
    if pd.isna(value):
        return ""
    return str(value).strip()


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not math.isnan(value)
