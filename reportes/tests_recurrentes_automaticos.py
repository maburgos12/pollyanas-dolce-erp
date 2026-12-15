from datetime import date
from decimal import Decimal
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import TestCase

from reportes.models import (
    AreaPresupuesto,
    AreaPresupuestoResponsable,
    CategoriaGasto,
    CentroCosto,
    GastoOperativoMensual,
    GastoRecurrente,
    GastoRecurrenteVersion,
    ObligacionGasto,
    ReglaFuenteRubro,
    RubroPresupuesto,
)
from reportes.services_gastos_compromisos import (
    crear_gasto_recurrente,
    generar_obligacion_recurrente as real_generar_obligacion_recurrente,
)
from reportes.services_recurrentes_automaticos import (
    RESULTADO_CREADO,
    RESULTADO_ERROR,
    RESULTADO_OMITIDO,
    ErroresInesperadosMaterializacion,
    _procesar_contrato,
    materializar_contratos_renta_automaticos,
)


class MaterializarContratosRentaAutomaticosTests(TestCase):
    def setUp(self):
        User = get_user_model()
        self.responsable = User.objects.create_user("jefa_renta", password="x")
        self.ajena = User.objects.create_user("jefa_ajena", password="x")
        self.area = AreaPresupuesto.objects.create(nombre="Gastos de Venta", codigo="gastos-venta")
        AreaPresupuestoResponsable.objects.create(area=self.area, usuario=self.responsable, puede_capturar=True)
        self.categoria = CategoriaGasto.objects.create(
            codigo="RENTA", nombre="Rentas", capa_objetivo=CategoriaGasto.CAPA_EMPRESA,
        )
        self.centro = CentroCosto.objects.create(
            codigo="SUC-RENTA-01", nombre="Sucursal prueba", tipo=CentroCosto.TIPO_SUCURSAL,
        )
        self.rubro = RubroPresupuesto.objects.create(
            area=self.area, concepto="Renta sucursal prueba", codigo_cuenta="RENTA",
            tipo=RubroPresupuesto.TIPO_EGRESO,
        )
        self.autorizacion = "Dirección General 2026-12-12"

    def _crear_contrato(self, *, usuario=None, vigencia_inicio=date(2026, 1, 1), monto="18000.00",
                         periodicidad_meses=1, categoria=None, centro=None, rubro=None):
        return crear_gasto_recurrente(
            usuario=usuario or self.responsable,
            area=self.area,
            rubro=rubro or self.rubro,
            centro_costo=centro or self.centro,
            categoria_gasto=categoria or self.categoria,
            concepto="Renta mensual",
            vigencia_inicio=vigencia_inicio,
            monto=Decimal(monto),
            dia_vencimiento=5,
            condicion_pago=ObligacionGasto.CONDICION_CONTADO,
            periodicidad_meses=periodicidad_meses,
        )

    def _opt_in(self, rubro, contratos, *, desde="2026-01", autorizacion=None):
        rubro.metadata = {
            "automatizacion_recurrentes": {
                "contratos": contratos, "desde": desde,
                "autorizacion": autorizacion or self.autorizacion,
            }
        }
        rubro.save(update_fields=["metadata"])

    def test_sin_opt_in_no_crea_nada(self):
        self._crear_contrato()

        resultado = materializar_contratos_renta_automaticos(date(2026, 7, 1))

        self.assertEqual(resultado["resultados"], [])
        self.assertEqual(ObligacionGasto.objects.count(), 0)

    def test_opt_in_malformado_se_omite_sin_crear(self):
        self._crear_contrato()
        self.rubro.metadata = {
            "automatizacion_recurrentes": {"contratos": "no-es-lista", "desde": "2026-01", "autorizacion": "x"}
        }
        self.rubro.save(update_fields=["metadata"])

        resultado = materializar_contratos_renta_automaticos(date(2026, 7, 1))

        self.assertEqual(len(resultado["resultados"]), 1)
        fila = resultado["resultados"][0]
        self.assertEqual(fila["resultado"], RESULTADO_OMITIDO)
        self.assertIsNone(fila["contrato_id"])
        self.assertEqual(ObligacionGasto.objects.count(), 0)

    def test_metadata_no_dict_falla_cerrado_sin_attributeerror(self):
        """metadata puede llegar como lista/otro tipo (dato corrupto); el jsonb
        `?` de Postgres la detecta como has_key aunque no sea un objeto, y el
        parser debe fallar cerrado en vez de reventar con AttributeError."""
        self._crear_contrato()
        RubroPresupuesto.objects.filter(pk=self.rubro.pk).update(
            metadata=["automatizacion_recurrentes"]
        )

        resultado = materializar_contratos_renta_automaticos(date(2026, 7, 1))

        self.assertEqual(len(resultado["resultados"]), 1)
        self.assertEqual(resultado["resultados"][0]["resultado"], RESULTADO_OMITIDO)
        self.assertEqual(ObligacionGasto.objects.count(), 0)

    def test_contrato_id_ajeno_al_rubro_se_omite(self):
        otro_rubro = RubroPresupuesto.objects.create(
            area=self.area, concepto="Otro rubro", codigo_cuenta="OTRO", tipo=RubroPresupuesto.TIPO_EGRESO,
        )
        contrato_ajeno = self._crear_contrato(rubro=otro_rubro)
        self._opt_in(self.rubro, [contrato_ajeno.pk])

        resultado = materializar_contratos_renta_automaticos(date(2026, 7, 1))

        fila = resultado["resultados"][0]
        self.assertEqual(fila["resultado"], RESULTADO_OMITIDO)
        self.assertIn("no pertenece", fila["causa"])
        self.assertEqual(ObligacionGasto.objects.count(), 0)

    def test_renta_activa_vigente_crea_obligacion(self):
        contrato = self._crear_contrato()
        self._opt_in(self.rubro, [contrato.pk])

        resultado = materializar_contratos_renta_automaticos(date(2026, 7, 1))

        fila = resultado["resultados"][0]
        self.assertEqual(fila["resultado"], RESULTADO_CREADO)
        self.assertEqual(fila["autorizacion"], self.autorizacion)
        obligacion = ObligacionGasto.objects.get(pk=fila["obligacion_id"])
        self.assertEqual(obligacion.gasto_recurrente_id, contrato.pk)
        self.assertEqual(obligacion.periodo, date(2026, 7, 1))
        self.assertEqual(obligacion.creado_por, self.responsable)

    def test_categoria_fuera_de_alcance_se_omite(self):
        otra_categoria = CategoriaGasto.objects.create(
            codigo="LUZ_SUC", nombre="Electricidad", capa_objetivo=CategoriaGasto.CAPA_EMPRESA,
        )
        contrato = self._crear_contrato(categoria=otra_categoria)
        self._opt_in(self.rubro, [contrato.pk])

        resultado = materializar_contratos_renta_automaticos(date(2026, 7, 1))

        fila = resultado["resultados"][0]
        self.assertEqual(fila["resultado"], RESULTADO_OMITIDO)
        self.assertIn("RENTA", fila["causa"])
        self.assertEqual(ObligacionGasto.objects.count(), 0)

    def test_idempotencia_segunda_corrida_no_duplica(self):
        contrato = self._crear_contrato()
        self._opt_in(self.rubro, [contrato.pk])

        primera = materializar_contratos_renta_automaticos(date(2026, 7, 1))
        segunda = materializar_contratos_renta_automaticos(date(2026, 7, 1))

        self.assertEqual(primera["resultados"][0]["resultado"], RESULTADO_CREADO)
        self.assertEqual(segunda["resultados"][0]["resultado"], RESULTADO_OMITIDO)
        self.assertEqual(
            ObligacionGasto.objects.filter(gasto_recurrente=contrato, periodo=date(2026, 7, 1)).count(), 1
        )

    def test_real_existente_incluso_con_regla_inactiva_se_omite(self):
        contrato = self._crear_contrato()
        self._opt_in(self.rubro, [contrato.pk])
        ReglaFuenteRubro.objects.create(
            rubro=self.rubro, tipo_fuente=ReglaFuenteRubro.FUENTE_GASTO_OPERATIVO,
            categoria_gasto=self.categoria, centro_costo=self.centro, activa=False,
        )
        GastoOperativoMensual.objects.create(
            periodo=date(2026, 7, 1), centro_costo=self.centro, categoria_gasto=self.categoria,
            monto=Decimal("18000.00"), tipo_dato=GastoOperativoMensual.TIPO_DATO_REAL,
        )

        resultado = materializar_contratos_renta_automaticos(date(2026, 7, 1))

        fila = resultado["resultados"][0]
        self.assertEqual(fila["resultado"], RESULTADO_OMITIDO)
        self.assertIn("existe", fila["causa"].lower())
        self.assertEqual(ObligacionGasto.objects.count(), 0)

    def test_real_de_mes_previo_con_cobertura_actual_se_omite(self):
        """La cobertura de un real capturado OTRO mes puede alcanzar el mes
        pedido; la guarda no debe mirar sólo 'previas.periodo == mes'."""
        contrato = self._crear_contrato()
        self._opt_in(self.rubro, [contrato.pk])
        GastoOperativoMensual.objects.create(
            periodo=date(2026, 6, 1), centro_costo=self.centro, categoria_gasto=self.categoria,
            monto=Decimal("18000.00"), tipo_dato=GastoOperativoMensual.TIPO_DATO_REAL,
            cobertura_mes_inicio=date(2026, 6, 1), cobertura_mes_fin=date(2026, 7, 1),
        )

        resultado = materializar_contratos_renta_automaticos(date(2026, 7, 1))

        fila = resultado["resultados"][0]
        self.assertEqual(fila["resultado"], RESULTADO_OMITIDO)
        self.assertIn("existe", fila["causa"].lower())
        self.assertEqual(ObligacionGasto.objects.count(), 0)

    def test_dos_contratos_renta_mismo_destino_ambos_se_omiten_por_ambiguedad(self):
        """Dos contratos de RUBROS distintos, ambos activos/autorizados/vigentes
        para el mismo centro+categoría+mes, son una ambigüedad real: nadie sabe
        cuál es la renta real, así que NINGUNO se materializa (no se elige el
        primero por orden de procesamiento)."""
        rubro_b = RubroPresupuesto.objects.create(
            area=self.area, concepto="Renta B mismo destino", codigo_cuenta="RENTA-B2",
            tipo=RubroPresupuesto.TIPO_EGRESO,
        )
        contrato_a = self._crear_contrato(monto="18000.00")
        contrato_b = self._crear_contrato(rubro=rubro_b, monto="21500.00")
        self._opt_in(self.rubro, [contrato_a.pk])
        self._opt_in(rubro_b, [contrato_b.pk])

        resultado = materializar_contratos_renta_automaticos(date(2026, 7, 1))

        por_contrato = {f["contrato_id"]: f for f in resultado["resultados"]}
        self.assertEqual(por_contrato[contrato_a.pk]["resultado"], RESULTADO_OMITIDO)
        self.assertEqual(por_contrato[contrato_b.pk]["resultado"], RESULTADO_OMITIDO)
        self.assertIn("ambig", por_contrato[contrato_a.pk]["causa"].lower())
        self.assertIn("ambig", por_contrato[contrato_b.pk]["causa"].lower())
        self.assertEqual(
            ObligacionGasto.objects.filter(
                periodo=date(2026, 7, 1), centro_costo=self.centro, categoria_gasto=self.categoria,
            ).count(),
            0,
        )

    def test_otro_contrato_sin_optin_no_bloquea_al_autorizado(self):
        """Un contrato del mismo destino SIN opt-in propio nunca cuenta como
        competidor: no debe impedir que el único contrato autorizado se
        materialice."""
        rubro_sin_optin = RubroPresupuesto.objects.create(
            area=self.area, concepto="Renta sin optin mismo destino", codigo_cuenta="RENTA-SINOPTIN",
            tipo=RubroPresupuesto.TIPO_EGRESO,
        )
        contrato = self._crear_contrato()
        contrato_sin_optin = self._crear_contrato(rubro=rubro_sin_optin, monto="9999.00")
        self._opt_in(self.rubro, [contrato.pk])
        # rubro_sin_optin: sin metadata, apunta al mismo centro/categoría.

        resultado = materializar_contratos_renta_automaticos(date(2026, 7, 1))

        por_contrato = {f["contrato_id"]: f for f in resultado["resultados"]}
        self.assertEqual(por_contrato[contrato.pk]["resultado"], RESULTADO_CREADO)
        self.assertNotIn(contrato_sin_optin.pk, por_contrato)
        self.assertEqual(ObligacionGasto.objects.filter(gasto_recurrente=contrato).count(), 1)

    def test_otro_contrato_fuera_de_vigencia_no_bloquea_al_autorizado(self):
        """Un contrato del mismo destino CON opt-in pero cuya vigencia ('desde')
        es posterior al periodo tampoco cuenta como competidor."""
        rubro_futuro = RubroPresupuesto.objects.create(
            area=self.area, concepto="Renta futura mismo destino", codigo_cuenta="RENTA-FUTURA",
            tipo=RubroPresupuesto.TIPO_EGRESO,
        )
        contrato = self._crear_contrato()
        contrato_futuro = self._crear_contrato(rubro=rubro_futuro, monto="12345.00")
        self._opt_in(self.rubro, [contrato.pk])
        self._opt_in(rubro_futuro, [contrato_futuro.pk], desde="2027-01")

        resultado = materializar_contratos_renta_automaticos(date(2026, 7, 1))

        por_contrato = {f["contrato_id"]: f for f in resultado["resultados"]}
        self.assertEqual(por_contrato[contrato.pk]["resultado"], RESULTADO_CREADO)
        self.assertEqual(por_contrato[contrato_futuro.pk]["resultado"], RESULTADO_OMITIDO)
        self.assertNotIn("ambig", por_contrato[contrato_futuro.pk]["causa"].lower())
        self.assertEqual(ObligacionGasto.objects.filter(gasto_recurrente=contrato).count(), 1)
        self.assertEqual(ObligacionGasto.objects.filter(gasto_recurrente=contrato_futuro).count(), 0)

    def test_varias_versiones_vigentes_ambiguas_se_omite(self):
        contrato = self._crear_contrato()
        self._opt_in(self.rubro, [contrato.pk])
        GastoRecurrenteVersion.objects.create(
            gasto_recurrente=contrato, vigencia_inicio=date(2026, 6, 1), vigencia_fin=None,
            periodicidad_meses=1, monto=Decimal("19000.00"), dia_vencimiento=5,
            condicion_pago=ObligacionGasto.CONDICION_CONTADO,
        )

        resultado = materializar_contratos_renta_automaticos(date(2026, 7, 1))

        fila = resultado["resultados"][0]
        self.assertEqual(fila["resultado"], RESULTADO_OMITIDO)
        self.assertIn("única versión", fila["causa"])
        self.assertEqual(ObligacionGasto.objects.count(), 0)

    def test_creador_inactivo_se_omite_sin_crear(self):
        contrato = self._crear_contrato()
        self._opt_in(self.rubro, [contrato.pk])
        self.responsable.is_active = False
        self.responsable.save(update_fields=["is_active"])

        resultado = materializar_contratos_renta_automaticos(date(2026, 7, 1))

        fila = resultado["resultados"][0]
        self.assertEqual(fila["resultado"], RESULTADO_OMITIDO)
        self.assertIn("inactivo", fila["causa"])
        self.assertEqual(ObligacionGasto.objects.count(), 0)

    def test_actor_explicito_autorizado_genera_con_creador_null(self):
        """Caso real: un contrato RENTA sin creado_por (p.ej. capturado antes
        de exigir autor) puede automatizarse si el opt-in declara un actor_id
        explícito y autorizado; su historia (creado_por) no se reescribe."""
        contrato = self._crear_contrato()
        GastoRecurrente.objects.filter(pk=contrato.pk).update(creado_por=None)
        contrato.refresh_from_db()
        self.assertIsNone(contrato.creado_por_id)
        self.rubro.metadata = {
            "automatizacion_recurrentes": {
                "contratos": [contrato.pk], "desde": "2026-01",
                "autorizacion": self.autorizacion, "actor_id": self.responsable.pk,
            }
        }
        self.rubro.save(update_fields=["metadata"])

        resultado = materializar_contratos_renta_automaticos(date(2026, 7, 1))

        fila = resultado["resultados"][0]
        self.assertEqual(fila["resultado"], RESULTADO_CREADO)
        obligacion = ObligacionGasto.objects.get(pk=fila["obligacion_id"])
        self.assertEqual(obligacion.creado_por, self.responsable)
        contrato.refresh_from_db()
        self.assertIsNone(contrato.creado_por_id)

    def test_actor_explicito_inexistente_no_genera_sin_fallback(self):
        contrato = self._crear_contrato()
        self._opt_in(self.rubro, [contrato.pk])
        self.rubro.metadata["automatizacion_recurrentes"]["actor_id"] = 999999
        self.rubro.save(update_fields=["metadata"])

        resultado = materializar_contratos_renta_automaticos(date(2026, 7, 1))

        fila = resultado["resultados"][0]
        self.assertEqual(fila["resultado"], RESULTADO_OMITIDO)
        self.assertIn("no existe", fila["causa"])
        self.assertEqual(ObligacionGasto.objects.count(), 0)

    def test_actor_explicito_inactivo_no_genera_sin_fallback(self):
        actor_inactivo = get_user_model().objects.create_user(
            "actor_inactivo_renta", password="x", is_active=False,
        )
        AreaPresupuestoResponsable.objects.create(
            area=self.area, usuario=actor_inactivo, puede_capturar=True,
        )
        contrato = self._crear_contrato()
        self._opt_in(self.rubro, [contrato.pk])
        self.rubro.metadata["automatizacion_recurrentes"]["actor_id"] = actor_inactivo.pk
        self.rubro.save(update_fields=["metadata"])

        resultado = materializar_contratos_renta_automaticos(date(2026, 7, 1))

        fila = resultado["resultados"][0]
        self.assertEqual(fila["resultado"], RESULTADO_OMITIDO)
        self.assertIn("inactivo", fila["causa"])
        self.assertEqual(ObligacionGasto.objects.count(), 0)

    def test_actor_explicito_sin_permiso_no_genera_sin_fallback(self):
        contrato = self._crear_contrato()
        self._opt_in(self.rubro, [contrato.pk])
        self.rubro.metadata["automatizacion_recurrentes"]["actor_id"] = self.ajena.pk
        self.rubro.save(update_fields=["metadata"])
        # self.ajena está activa pero no tiene AreaPresupuestoResponsable ni gestión de reportes.

        resultado = materializar_contratos_renta_automaticos(date(2026, 7, 1))

        fila = resultado["resultados"][0]
        self.assertEqual(fila["resultado"], RESULTADO_OMITIDO)
        self.assertIn("permiso", fila["causa"])
        self.assertEqual(ObligacionGasto.objects.count(), 0)

    def test_actor_id_bool_o_invalido_falla_cerrado(self):
        contrato = self._crear_contrato()
        for valor_invalido in (True, False, 0, -1, "5", 5.0, None):
            with self.subTest(valor=valor_invalido):
                self.rubro.metadata = {
                    "automatizacion_recurrentes": {
                        "contratos": [contrato.pk], "desde": "2026-01",
                        "autorizacion": self.autorizacion, "actor_id": valor_invalido,
                    }
                }
                self.rubro.save(update_fields=["metadata"])

                resultado = materializar_contratos_renta_automaticos(date(2026, 7, 1))

                self.assertEqual(len(resultado["resultados"]), 1)
                fila = resultado["resultados"][0]
                self.assertEqual(fila["resultado"], RESULTADO_OMITIDO)
                self.assertIsNone(fila["contrato_id"])
                self.assertEqual(ObligacionGasto.objects.count(), 0)

    def test_creador_sin_permiso_vigente_se_omite_sin_crear(self):
        contrato = self._crear_contrato()
        self._opt_in(self.rubro, [contrato.pk])
        AreaPresupuestoResponsable.objects.filter(
            area=self.area, usuario=self.responsable
        ).update(puede_capturar=False)

        resultado = materializar_contratos_renta_automaticos(date(2026, 7, 1))

        fila = resultado["resultados"][0]
        self.assertEqual(fila["resultado"], RESULTADO_OMITIDO)
        self.assertIn("permiso", fila["causa"])
        self.assertEqual(ObligacionGasto.objects.count(), 0)

    def test_cobertura_bimestral_segundo_mes_se_omite(self):
        contrato = self._crear_contrato(vigencia_inicio=date(2026, 1, 1), periodicidad_meses=2)
        self._opt_in(self.rubro, [contrato.pk], desde="2026-01")

        primero = materializar_contratos_renta_automaticos(date(2026, 1, 1))
        segundo = materializar_contratos_renta_automaticos(date(2026, 2, 1))

        self.assertEqual(primero["resultados"][0]["resultado"], RESULTADO_CREADO)
        self.assertEqual(segundo["resultados"][0]["resultado"], RESULTADO_OMITIDO)
        obligacion = ObligacionGasto.objects.get(gasto_recurrente=contrato)
        self.assertEqual(obligacion.periodo, date(2026, 1, 1))

    def test_revalida_bajo_candado_con_datos_frescos_aunque_el_objeto_en_memoria_este_desactualizado(self):
        """Simula la condición de carrera sin hilos reales: el objeto 'rubro'
        pasado a _procesar_contrato queda desactualizado a propósito; la
        revalidación bajo candado debe usar el estado FRESCO de la BD, no el
        snapshot en memoria con el que se armó la lista de candidatos."""
        contrato = self._crear_contrato()
        self._opt_in(self.rubro, [contrato.pk])
        rubro_desactualizado = RubroPresupuesto.objects.get(pk=self.rubro.pk)
        self.rubro.metadata = {}
        self.rubro.save(update_fields=["metadata"])

        fila = _procesar_contrato(rubro=rubro_desactualizado, contrato_id=contrato.pk, periodo=date(2026, 7, 1))

        self.assertEqual(fila["resultado"], RESULTADO_OMITIDO)
        self.assertIn("candado", fila["causa"])
        self.assertEqual(ObligacionGasto.objects.count(), 0)

    def test_falla_inesperada_revierte_el_escrito_y_no_bloquea_otro_contrato(self):
        """El mock EJECUTA la escritura real y luego falla (no sólo excepciona
        antes de escribir): debe revertirse íntegra por el savepoint propio,
        sin afectar al otro contrato del lote; el lote se propaga como
        excepción para que la tarea dispare su retry nativo, y un reintento
        posterior es idempotente."""
        rubro_b = RubroPresupuesto.objects.create(
            area=self.area, concepto="Renta B", codigo_cuenta="RENTA-B", tipo=RubroPresupuesto.TIPO_EGRESO,
        )
        centro_b = CentroCosto.objects.create(
            codigo="SUC-RENTA-B", nombre="Sucursal B", tipo=CentroCosto.TIPO_SUCURSAL,
        )
        contrato_a = self._crear_contrato()
        contrato_b = self._crear_contrato(rubro=rubro_b, centro=centro_b)
        self._opt_in(self.rubro, [contrato_a.pk])
        self._opt_in(rubro_b, [contrato_b.pk])

        def side_effect(*, usuario, recurrente, periodo):
            resultado = real_generar_obligacion_recurrente(usuario=usuario, recurrente=recurrente, periodo=periodo)
            if recurrente.pk == contrato_a.pk:
                raise RuntimeError("fallo simulado después de escribir")
            return resultado

        with patch(
            "reportes.services_recurrentes_automaticos.generar_obligacion_recurrente",
            side_effect=side_effect,
        ):
            with self.assertRaises(ErroresInesperadosMaterializacion) as ctx:
                materializar_contratos_renta_automaticos(date(2026, 7, 1))

        por_contrato = {f["contrato_id"]: f for f in ctx.exception.resultados}
        self.assertEqual(por_contrato[contrato_a.pk]["resultado"], RESULTADO_ERROR)
        self.assertIn("RuntimeError", por_contrato[contrato_a.pk]["causa"])
        self.assertEqual(por_contrato[contrato_b.pk]["resultado"], RESULTADO_CREADO)
        self.assertEqual(ObligacionGasto.objects.filter(gasto_recurrente=contrato_a).count(), 0)
        self.assertEqual(
            GastoOperativoMensual.objects.filter(
                centro_costo=self.centro, categoria_gasto=self.categoria, periodo=date(2026, 7, 1),
            ).count(),
            0,
        )
        self.assertEqual(ObligacionGasto.objects.filter(gasto_recurrente=contrato_b).count(), 1)

        reintento = materializar_contratos_renta_automaticos(date(2026, 7, 1))
        por_contrato_reintento = {f["contrato_id"]: f for f in reintento["resultados"]}
        self.assertEqual(por_contrato_reintento[contrato_a.pk]["resultado"], RESULTADO_CREADO)
        self.assertEqual(por_contrato_reintento[contrato_b.pk]["resultado"], RESULTADO_OMITIDO)
        self.assertEqual(ObligacionGasto.objects.filter(gasto_recurrente=contrato_a).count(), 1)
        self.assertEqual(ObligacionGasto.objects.filter(gasto_recurrente=contrato_b).count(), 1)


class TaskConsolidarPresupuestoRealInvocaRecurrentesTests(TestCase):
    """Prueba de integración: la tarea existente invoca la materialización RENTA
    antes de consolidar cada mes, sin romper su retorno previo, y propaga una
    falla inesperada hacia el retry nativo de Celery."""

    def test_task_invoca_materializacion_antes_de_consolidar_por_mes(self):
        from reportes import tasks as reportes_tasks

        orden = []

        def fake_materializar(periodo):
            orden.append(("materializar", periodo))
            return {"periodo": periodo.isoformat(), "resultados": []}

        class FakeResumen:
            def as_dict(self):
                return {"actualizadas": 0}

        class FakeService:
            def consolidar(self, periodo):
                orden.append(("consolidar", periodo))
                return FakeResumen()

        with (
            patch(
                "reportes.services_recurrentes_automaticos.materializar_contratos_renta_automaticos",
                side_effect=fake_materializar,
            ) as mock_materializar,
            patch(
                "reportes.services_presupuesto_real.PresupuestoRealConsolidacionService",
                return_value=FakeService(),
            ),
        ):
            resultado = reportes_tasks.task_consolidar_presupuesto_real(periodo="2026-07")

        self.assertEqual(mock_materializar.call_count, 1)
        self.assertEqual(orden, [("materializar", date(2026, 7, 1)), ("consolidar", date(2026, 7, 1))])
        self.assertEqual(resultado, [{"actualizadas": 0, "recurrentes_renta": []}])

    def test_task_propaga_y_dispara_retry_nativo_ante_falla_inesperada(self):
        from reportes import tasks as reportes_tasks

        falla = ErroresInesperadosMaterializacion([
            {
                "rubro_id": 1, "contrato_id": 99, "periodo": "2026-07-01",
                "resultado": RESULTADO_ERROR, "causa": "RuntimeError: fallo simulado",
                "obligacion_id": None, "autorizacion": "x",
            },
        ])

        class FakeResumen:
            def as_dict(self):
                return {"actualizadas": 0}

        class FakeService:
            def consolidar(self, periodo):
                return FakeResumen()

        def retry_reraise(exc=None, **kwargs):
            raise exc

        with (
            patch(
                "reportes.services_recurrentes_automaticos.materializar_contratos_renta_automaticos",
                side_effect=falla,
            ),
            patch(
                "reportes.services_presupuesto_real.PresupuestoRealConsolidacionService",
                return_value=FakeService(),
            ),
            patch.object(
                reportes_tasks.task_consolidar_presupuesto_real, "retry", side_effect=retry_reraise,
            ) as mock_retry,
        ):
            with self.assertRaises(ErroresInesperadosMaterializacion):
                reportes_tasks.task_consolidar_presupuesto_real(periodo="2026-07")

        mock_retry.assert_called_once()
