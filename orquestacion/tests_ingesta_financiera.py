"""Regresiones del lector incremental del NAS sobre PostgreSQL.

Cobertura exigida: repetido = 0 duplicados, fichero modificado = revisión sin
borrar la anterior, symlink/path traversal rechazados, documento mayor al
límite y documento corrupto rechazados explícitamente, identidad de cuenta
ajena rechazada, subdirectorios faltantes contados y no silenciados,
transacción con fallo parcial sin comprometer los documentos ya aplicados,
importación bancaria válida reutilizando el servicio existente, enlace de
CFDI por UUID sin duplicar gasto, candidatos IMSS/ISN sin doble
materialización y ausencia de API de pago/LLM por comandos (el router local
desactivado no produce ninguna llamada externa).
"""
import hashlib
import json
import os
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from zoneinfo import ZoneInfo

from django.contrib.auth import get_user_model
from django.core.exceptions import PermissionDenied, ValidationError
from django.core.management import CommandError, call_command
from django.test import TestCase
from django.utils import timezone

from conciliacion.models import ImportacionBancaria, CuentaBancariaPropia, CuentaContableConciliacion
from conciliacion.services.importador import MovimientoNormalizado, PreviewImportacion, confirmar_importacion
from orquestacion.models import AgentTask, OrchestrationRun
from orquestacion.services import ingesta_financiera as svc
from reportes.models import DocumentoCedulaIMSS, ExpedienteCedulaIMSS
from sat_client.models import CfdiDescargado
from syncfy_client.models import CuentaBancaria, MovimientoBancario

CSV_CONTENIDO = (
    "Fecha,Concepto,Cargo,Abono,Saldo,Referencia,Banco,RFC titular,Cuenta titular\n"
    "09/06/2026,SPEI RECIBIDO,,1500.50,2000.00,ABC123,BBVA,GEF211230KR2,0123456789\n"
    "10/06/2026,PAGO PROVEEDOR,300.00,,1700.00,DEF456,BBVA,GEF211230KR2,0123456789\n"
).encode("utf-8")

CSV_SALDO_INCONSISTENTE = (
    "Fecha,Concepto,Cargo,Abono,Saldo,Referencia,Banco,RFC titular,Cuenta titular\n"
    "09/06/2026,SPEI RECIBIDO,,1500.50,2000.00,ABC123,BBVA,GEF211230KR2,0123456789\n"
    "10/06/2026,PAGO PROVEEDOR,300.00,,5000.00,DEF456,BBVA,GEF211230KR2,0123456789\n"
).encode("utf-8")


def _cuenta_propia(cuenta):
    cuenta.numero_cuenta = '0123456789'
    cuenta.save(update_fields=['numero_cuenta'])
    contable, _ = CuentaContableConciliacion.objects.get_or_create(codigo='BANCO-PRUEBA', defaults={
        'nombre':'Banco sintético', 'tipo':'activo', 'naturaleza':'deudora'})
    return CuentaBancariaPropia.objects.create(cuenta_bancaria=cuenta, alias='Cuenta sintética',
        empresa_rfc='GEF211230KR2', cuenta_contable=contable)


def _xml_cfdi(uuid: str) -> bytes:
    return (
        '<Comprobante Fecha="2026-06-10T10:00:00" Total="100.00" SubTotal="100.00">'
        '<Emisor Rfc="GEF211230KR2"/><Receptor Rfc="XAXX010101000"/>'
        f'<TimbreFiscalDigital UUID="{uuid}"/></Comprobante>'
    ).encode("utf-8")


class IngestaEvidenciaCsvPdfTests(TestCase):
    def setUp(self):
        self.actor = get_user_model().objects.create_superuser('evidencia_csv', password='x')
        self.cuenta = CuentaBancaria.objects.create(banco='banbajio', nombre_display='Cuenta sintética',
            id_site_syncfy='sintetico-evidencia', activa=True)
        self.propia = _cuenta_propia(self.cuenta)
        self.propia.clabe = '030180000000000005'
        self.propia.save(update_fields=['clabe'])
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.raiz = Path(self.tmp.name)
        (self.raiz / 'CONCILIACIONES2026').mkdir()
        self.archivo = self.raiz / 'CONCILIACIONES2026' / 'documento.pdf'
        self.archivo.write_bytes(b'%PDF evidencia sintetica')
        zona = ZoneInfo('America/Mazatlan')
        self.movs = [MovimientoNormalizado(datetime(2026, 1, 1, 18, tzinfo=zona), 'PDF abono',
            Decimal('150.00'), MovimientoBancario.TIPO_ABONO, 'MXN', 'PDF1', Decimal('1000.00'), 1, {}),
            MovimientoNormalizado(datetime(2026, 1, 2, 18, tzinfo=zona), 'PDF cargo',
            Decimal('50.00'), MovimientoBancario.TIPO_CARGO, 'MXN', 'PDF2', Decimal('950.00'), 2, {})]
        self.preview = PreviewImportacion(self.cuenta.pk, self.archivo.name,
            hashlib.sha256(self.archivo.read_bytes()).hexdigest(), 'manual_pdf', self.movs, [],
            {'formato': 'banbajio_conecta_ocr_v1', 'cabecera': {'clabe': self.propia.clabe},
             'empresa_rfc_catalogo': self.propia.empresa_rfc,
             'document_sha256': hashlib.sha256(self.archivo.read_bytes()).hexdigest()})
        viejos = [replace(m, fecha=m.fecha.replace(hour=0), descripcion='Otra descripción CSV', referencia='CSV') for m in self.movs]
        viejos.append(replace(viejos[-1], monto=Decimal('100.00'), tipo=MovimientoBancario.TIPO_ABONO,
            saldo=Decimal('1050.00'), descripcion='Otro movimiento fuera del PDF', fila=3))
        confirmar_importacion(preview=PreviewImportacion(self.cuenta.pk, 'sintetico.csv', 'a'*64,
            'manual_csv', viejos, []), user=self.actor)
        self.config = {'empresa': 'POLLYANAS_DOLCE', 'fuentes': [{'clave': 'conecta_sintetico',
            'raiz': str(self.raiz), 'subdirectorios': ['CONCILIACIONES2026'], 'archivos': ['CONCILIACIONES2026/documento.pdf'],
            'tipo_documento': svc.TIPO_ESTADO_CUENTA, 'cuenta_banco': 'banbajio'}]}

    def test_documento_representado_en_csv_registra_evidencia_sin_importar_otra_vez(self):
        antes = list(MovimientoBancario.objects.order_by('pk').values())
        with patch.object(svc, 'generar_preview', return_value=self.preview), patch.object(svc, 'confirmar_importacion') as importar:
            plan = svc.planificar(self.config)
            self.assertEqual(plan['documentos'][0]['estado'], 'nuevo')
            self.assertEqual(len(plan['documentos'][0]['detalle']['enlace_csv_documentado']['ids']), 2)
            resultado = svc.aplicar(actor=self.actor, config=self.config, plan_digest=plan['plan_digest'])
            self.assertEqual(resultado['documentos'][0]['accion'], 'evidencia_enlazada')
            self.assertEqual(resultado['documentos'][0]['movimientos_nuevos'], 0)
            nuevo = svc.planificar(self.config)
            repetir = svc.aplicar(actor=self.actor, config=self.config, plan_digest=nuevo['plan_digest'])
            self.assertEqual(repetir['documentos'][0]['accion'], 'repetido')
            importar.assert_not_called()
        self.assertEqual(list(MovimientoBancario.objects.order_by('pk').values()), antes)
        self.assertEqual(ImportacionBancaria.objects.count(), 1)
        self.assertEqual(AgentTask.objects.count(), 1)

    def test_saldo_cero_es_valido_y_sin_solapamiento_conserva_importador_nativo(self):
        m = MovimientoBancario.objects.order_by('pk').first()
        m.extra_raw = {**m.extra_raw, 'saldo': '0.00'}
        m.save(update_fields=['extra_raw'])
        cero = replace(self.preview, movimientos=[replace(self.movs[0], saldo=Decimal('0.00'))])
        self.assertEqual(svc._enlace_csv_documentado(cero, self.cuenta)['ids'], [m.pk])
        sin_solape = replace(self.preview, movimientos=[replace(x, fecha=x.fecha.replace(month=2)) for x in self.movs])
        with patch.object(svc, 'generar_preview', return_value=sin_solape):
            plan = svc.planificar(self.config)
            self.assertNotIn('enlace_csv_documentado', plan['documentos'][0]['detalle'])
            resultado = svc.aplicar(actor=self.actor, config=self.config, plan_digest=plan['plan_digest'])
        self.assertEqual(resultado['documentos'][0]['accion'], 'importado')
        self.assertEqual(MovimientoBancario.objects.count(), 5)
        self.assertEqual(ImportacionBancaria.objects.count(), 2)

    def test_clabe_ajena_no_permite_registrar_evidencia(self):
        ajena = replace(self.preview, evidencia_documental={**self.preview.evidencia_documental,
            'cabecera': {'clabe': '030180000000000999'}})
        with patch.object(svc, 'generar_preview', return_value=ajena), patch.object(svc, 'confirmar_importacion') as importar:
            plan = svc.planificar(self.config)
            self.assertNotEqual(plan['documentos'][0]['estado'], 'nuevo')
            self.assertNotIn('enlace_csv_documentado', plan['documentos'][0].get('detalle', {}))
            importar.assert_not_called()
        self.assertFalse(AgentTask.objects.exists())

    def test_fecha_documental_mazatlan_no_depende_de_timezone_del_proceso(self):
        with timezone.override('UTC'):
            self.assertEqual(len(svc._enlace_csv_documentado(self.preview, self.cuenta)['ids']), 2)

    def test_saldo_diferente_ambiguo_y_reuso_se_bloquean(self):
        cambiados = [replace(self.movs[0], saldo=Decimal('1001.00')), self.movs[1]]
        with self.assertRaises(svc.IngestaFinancieraError):
            svc._enlace_csv_documentado(replace(self.preview, movimientos=cambiados), self.cuenta)
        with self.assertRaises(svc.IngestaFinancieraError):
            svc._enlace_csv_documentado(replace(self.preview, movimientos=[self.movs[0], self.movs[0]]), self.cuenta)
        m = MovimientoBancario.objects.order_by('pk').first()
        m.pk = None
        m.id_transaction = 'manual:copia-ambigua'
        m.save()
        with self.assertRaises(svc.IngestaFinancieraError):
            svc._enlace_csv_documentado(self.preview, self.cuenta)

    def test_identidad_financiera_incompleta_no_se_considera_correspondencia(self):
        for valor in (None, '', True, 'NaN', 'Infinity', '0.001'):
            with self.subTest(valor=valor), self.assertRaises(svc.IngestaFinancieraError):
                svc._enlace_csv_documentado(replace(self.preview, movimientos=[replace(self.movs[0], saldo=valor)]), self.cuenta)

    def test_procedencia_y_recibo_csv_son_obligatorios(self):
        m = MovimientoBancario.objects.order_by('pk').first()
        original = dict(m.extra_raw)
        for cambio in ({'source': 'manual_pdf'}, {'archivo_hash': 'invalido'}, {'archivo_hash': 'b'*64}):
            m.extra_raw = {**original, **cambio}
            m.save(update_fields=['extra_raw'])
            with self.subTest(cambio=cambio), self.assertRaises(svc.IngestaFinancieraError):
                svc._enlace_csv_documentado(self.preview, self.cuenta)
        m.extra_raw = original
        m.save(update_fields=['extra_raw'])
        ImportacionBancaria.objects.all().delete()
        with self.assertRaises(svc.IngestaFinancieraError):
            svc._enlace_csv_documentado(self.preview, self.cuenta)

    def test_cambio_despues_del_plan_no_confirma_importacion(self):
        with patch.object(svc, 'generar_preview', return_value=self.preview):
            plan = svc.planificar(self.config)
            fuente = svc._validar_config(self.config)['fuentes'][0]
            m = MovimientoBancario.objects.order_by('pk').first()
            m.extra_raw = {**m.extra_raw, 'archivo_hash': 'b'*64}
            m.save(update_fields=['extra_raw'])
            with patch.object(svc, 'confirmar_importacion') as importar, self.assertRaises(svc.IngestaFinancieraError):
                svc._aplicar_estado_cuenta(actor=self.actor, fuente=fuente, datos=self.archivo.read_bytes(), doc=plan['documentos'][0])
            importar.assert_not_called()


class IngestaFinancieraBancariaTests(TestCase):
    def setUp(self):
        self.actor = get_user_model().objects.create_superuser("ingesta_actor", password="x")
        self.cuenta = CuentaBancaria.objects.create(
            banco=CuentaBancaria.BANCO_BBVA, nombre_display="BBVA Principal", id_site_syncfy="site-nas", activa=True,
        )
        _cuenta_propia(self.cuenta)
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.raiz = Path(self.tmp.name)
        self.sub = self.raiz / "CONCILIACIONES2026"
        self.sub.mkdir()

    def _config(self, **overrides):
        fuente = {
            "clave": "contabilidad_bbva",
            "raiz": str(self.raiz),
            "subdirectorios": ["CONCILIACIONES2026"],
            "tipo_documento": "estado_cuenta_bancario",
            "cuenta_banco": "bbva",
        }
        fuente.update(overrides)
        return {"empresa": "POLLYANAS_DOLCE", "fuentes": [fuente]}

    def _escribir(self, nombre, contenido):
        destino = self.sub / nombre
        destino.write_bytes(contenido)
        return destino

    def test_seleccion_exacta_no_abre_otros_documentos_del_directorio(self):
        elegido = self._escribir('estado.csv', CSV_CONTENIDO)
        self._escribir('otro.csv', b'no debe abrirse')
        config = self._config(archivos=['CONCILIACIONES2026/estado.csv'])
        with patch.object(svc, '_leer_archivo_seguro', wraps=svc._leer_archivo_seguro) as leer:
            plan = svc.planificar(config)
        self.assertEqual([d['ruta_relativa'] for d in plan['documentos']], ['CONCILIACIONES2026/estado.csv'])
        self.assertEqual([Path(c.args[0]).resolve() for c in leer.call_args_list], [elegido.resolve()])
        self.assertFalse(plan['faltantes'])

    def test_seleccion_faltante_o_symlink_se_declara_incompleta(self):
        self._escribir('otro.csv', CSV_CONTENIDO)
        config = self._config(archivos=['CONCILIACIONES2026/estado.csv'])
        for symlink in (False, True):
            if symlink:
                (self.sub / 'estado.csv').symlink_to(self.sub / 'otro.csv')
            with self.subTest(symlink=symlink):
                plan = svc.planificar(config)
                self.assertEqual(plan['documentos'], [])
                self.assertTrue(plan['faltantes'])

    def test_seleccion_rechaza_escapes_comodines_y_coerciones(self):
        invalidos = [[], None, 'estado.csv', ['../estado.csv'], ['/estado.csv'],
            ['OTRO/estado.csv'], ['CONCILIACIONES2026/../estado.csv'],
            ['CONCILIACIONES2026/*.csv'], ['CONCILIACIONES2026//estado.csv'],
            ['CONCILIACIONES2026/sub/estado.csv'], ['CONCILIACIONES2026/estado.exe'],
            ['CONCILIACIONES2026/estado.csv'] * 2]
        for valor in invalidos:
            with self.subTest(valor=valor), patch.object(svc, '_planificar_fuente') as leer:
                with self.assertRaises(svc.IngestaFinancieraError):
                    svc.planificar(self._config(archivos=valor))
                leer.assert_not_called()

    def test_seleccion_recursiva_no_recorre_subarboles_ajenos(self):
        (self.sub / 'elegido').mkdir()
        (self.sub / 'elegido' / 'estado.csv').write_bytes(CSV_CONTENIDO)
        (self.sub / 'ajeno').mkdir()
        config = self._config(recursivo=True, archivos=['CONCILIACIONES2026/elegido/estado.csv'])
        with patch.object(svc.os, 'scandir', wraps=svc.os.scandir) as listar:
            plan = svc.planificar(config)
        self.assertEqual(len(plan['documentos']), 1)
        self.assertNotIn((self.sub / 'ajeno').resolve(), [Path(c.args[0]).resolve() for c in listar.call_args_list])

    def test_plan_no_escribe_y_aplicar_importa_una_vez(self):
        self._escribir("estado.csv", CSV_CONTENIDO)
        plan = svc.planificar(self._config())
        self.assertEqual(plan["documentos"][0]["estado"], "nuevo")
        self.assertEqual(plan["resumen"]["nuevo"], 1)
        self.assertEqual(OrchestrationRun.objects.count(), 0)
        self.assertEqual(AgentTask.objects.count(), 0)

        resultado = svc.aplicar(actor=self.actor, config=self._config(), plan_digest=plan["plan_digest"])

        doc = resultado["documentos"][0]
        self.assertEqual(doc["accion"], "importado")
        self.assertEqual(MovimientoBancario.objects.count(), 2)
        self.assertEqual(OrchestrationRun.objects.count(), 1)
        self.assertEqual(ImportacionBancaria.objects.count(), 1)

    def test_recursivo_rechaza_coerciones_antes_de_leer_archivos(self):
        for valor in ('false', '0', 0, 1, [], {}, None):
            with self.subTest(valor=valor), patch.object(svc, '_planificar_fuente') as escanear:
                with self.assertRaises(svc.IngestaFinancieraError):
                    svc.planificar(self._config(recursivo=valor))
                escanear.assert_not_called()
        for valor in (False, True):
            with self.subTest(valor=valor):
                fuente = svc._validar_config(self._config(recursivo=valor))['fuentes'][0]
                self.assertIs(fuente.recursivo, valor)

    def test_profundidad_limitada_no_se_presenta_como_escaneo_completo(self):
        (self.sub / 'nivel').mkdir()
        with patch.object(svc, 'MAX_DEPTH', 0), self.assertRaises(svc.IngestaFinancieraError):
            svc.planificar(self._config(recursivo=True))

    def test_deadline_se_comprueba_durante_las_entradas(self):
        self._escribir('estado.csv', CSV_CONTENIDO)
        fuente = svc._validar_config(self._config())['fuentes'][0]
        with patch.object(svc.time, 'monotonic', side_effect=[0, 2]):
            with self.assertRaises(svc.IngestaFinancieraError):
                svc._escanear_directorio(str(self.raiz), str(self.sub), fuente=fuente,
                    profundidad=0, candidatos=[], deadline=1)

    def test_repetido_mismo_huella_cero_duplicados(self):
        self._escribir("estado.csv", CSV_CONTENIDO)
        plan = svc.planificar(self._config())
        svc.aplicar(actor=self.actor, config=self._config(), plan_digest=plan["plan_digest"])

        plan2 = svc.planificar(self._config())
        self.assertEqual(plan2["documentos"][0]["estado"], "duplicado")

        resultado2 = svc.aplicar(actor=self.actor, config=self._config(), plan_digest=plan2["plan_digest"])
        self.assertEqual(resultado2["documentos"][0]["accion"], "repetido")
        self.assertEqual(MovimientoBancario.objects.count(), 2)
        self.assertEqual(OrchestrationRun.objects.count(), 1)
        self.assertEqual(ImportacionBancaria.objects.count(), 1)

    def test_fichero_modificado_crea_revision_sin_borrar_anterior(self):
        self._escribir("estado.csv", CSV_CONTENIDO)
        plan = svc.planificar(self._config())
        svc.aplicar(actor=self.actor, config=self._config(), plan_digest=plan["plan_digest"])
        primer_run_id = OrchestrationRun.objects.get().pk

        self._escribir("estado.csv", CSV_CONTENIDO + b"11/06/2026,OTRO PAGO,100.00,,1600.00,GHI789,BBVA,GEF211230KR2,0123456789\n")
        plan2 = svc.planificar(self._config())
        self.assertEqual(plan2["documentos"][0]["estado"], "revision")

        resultado2 = svc.aplicar(actor=self.actor, config=self._config(), plan_digest=plan2["plan_digest"])
        self.assertEqual(resultado2["documentos"][0]["accion"], "importado")
        self.assertEqual(OrchestrationRun.objects.count(), 2)
        self.assertTrue(OrchestrationRun.objects.filter(pk=primer_run_id).exists())
        self.assertEqual(ImportacionBancaria.objects.count(), 2)

    def test_symlink_no_se_sigue_y_traversal_en_config_rechazado(self):
        self._escribir("real.csv", CSV_CONTENIDO)
        enlace = self.sub / "enlace.csv"
        os.symlink(self.sub / "real.csv", enlace)

        plan = svc.planificar(self._config())
        rutas = [d["ruta_relativa"] for d in plan["documentos"]]
        self.assertIn(os.path.join("CONCILIACIONES2026", "real.csv"), rutas)
        self.assertNotIn(os.path.join("CONCILIACIONES2026", "enlace.csv"), rutas)

        with self.assertRaises(ValidationError):
            svc.planificar(self._config(subdirectorios=["../fuera"]))

    def test_documento_mayor_al_limite_rechazado_sin_abrir_contenido(self):
        self._escribir("grande.csv", CSV_CONTENIDO)
        plan = svc.planificar(self._config(max_bytes=10))
        doc = plan["documentos"][0]
        self.assertEqual(doc["estado"], "rechazado")
        self.assertIn("límite", doc["motivo"])
        self.assertNotIn("sha256_archivo", doc)

    def test_documento_corrupto_rechazado_explicitamente(self):
        self._escribir("corrupto.csv", b"A,B,C,Banco,RFC titular,Cuenta titular\nx,y,z,BBVA,GEF211230KR2,0123456789\n")
        plan = svc.planificar(self._config())
        doc = plan["documentos"][0]
        self.assertEqual(doc["estado"], "rechazado")
        self.assertIn("Parseo", doc["motivo"])

    def test_control_saldo_inconsistente_rechazado_no_importa_parcial(self):
        self._escribir("saldo_malo.csv", CSV_SALDO_INCONSISTENTE)
        plan = svc.planificar(self._config())
        doc = plan["documentos"][0]
        self.assertEqual(doc["estado"], "rechazado")
        self.assertIn("Control de saldo", doc["motivo"])
        resultado = svc.aplicar(actor=self.actor, config=self._config(), plan_digest=plan["plan_digest"])
        self.assertEqual(resultado["documentos"][0]["accion"], "rechazado")
        self.assertEqual(MovimientoBancario.objects.count(), 0)

    def test_saldo_descendente_admite_documento_completo_sin_reordenar_filas(self):
        lineas = CSV_CONTENIDO.splitlines(keepends=True)
        self._escribir('descendente.csv', lineas[0] + b''.join(reversed(lineas[1:])))
        plan = svc.planificar(self._config())
        self.assertEqual(plan['documentos'][0]['estado'], 'nuevo')
        resultado = svc.aplicar(actor=self.actor, config=self._config(), plan_digest=plan['plan_digest'])
        self.assertEqual(resultado['documentos'][0]['accion'], 'importado')
        self.assertEqual(MovimientoBancario.objects.count(), 2)

    def test_saldo_no_cambia_de_direccion_entre_pares_ni_ignora_fechas(self):
        from types import SimpleNamespace
        from datetime import datetime
        # El primer par sólo cuadra hacia adelante; el segundo, hacia atrás.
        filas = [SimpleNamespace(fila=i, fecha=datetime(2026, 1, dia),
            saldo=Decimal(saldo), monto_firmado=Decimal(monto))
            for i, (dia, saldo, monto) in enumerate([(1, '100', '5'), (2, '110', '10'), (3, '100', '5')], 1)]
        with self.assertRaises(svc.IngestaFinancieraError):
            svc._validar_control_saldo(SimpleNamespace(movimientos=filas))
        # Aunque los saldos cuadren, no se ordenan fechas arbitrariamente.
        filas[2].saldo = Decimal('115')
        filas[1].fecha, filas[2].fecha = filas[2].fecha, filas[1].fecha
        with self.assertRaises(svc.IngestaFinancieraError):
            svc._validar_control_saldo(SimpleNamespace(movimientos=filas))

    def test_identidad_cuenta_ajena_rechaza_sin_escribir(self):
        self._escribir("estado.csv", CSV_CONTENIDO)
        config = self._config(cuenta_banco="banbajio")  # no hay CuentaBancaria BanBajio activa en este fixture
        plan = svc.planificar(config)
        doc = plan["documentos"][0]
        self.assertEqual(doc["estado"], "rechazado")
        self.assertIn("ajena", doc["motivo"])

        resultado = svc.aplicar(actor=self.actor, config=config, plan_digest=plan["plan_digest"])
        self.assertEqual(resultado["documentos"][0]["accion"], "rechazado")
        self.assertEqual(MovimientoBancario.objects.count(), 0)

    def test_mismo_banco_con_cuenta_o_empresa_ajena_no_llega_al_importador(self):
        for contenido in (CSV_CONTENIDO.replace(b'0123456789', b'9999999999'),
                CSV_CONTENIDO.replace(b'GEF211230KR2', b'AAA010101AAA'),
                CSV_CONTENIDO.replace(b'RFC titular', b'RFC contraparte')):
            with self.subTest(contenido=hashlib.sha256(contenido).hexdigest()):
                self._escribir('ajeno.csv', contenido)
                with patch.object(svc, 'generar_preview') as preview:
                    plan = svc.planificar(self._config())
                self.assertEqual(plan['documentos'][0]['estado'], 'rechazado')
                preview.assert_not_called()
        self.assertFalse(MovimientoBancario.objects.exists())

    def test_identidad_documental_se_revalida_antes_de_confirmar(self):
        fuente = svc._validar_config(self._config())['fuentes'][0]
        with patch.object(svc, 'generar_preview') as preview:
            with self.assertRaises(svc.IngestaFinancieraError):
                svc._aplicar_estado_cuenta(actor=self.actor, fuente=fuente,
                    datos=CSV_CONTENIDO.replace(b'0123456789', b'9999999999'),
                    doc={'ruta_relativa':'estado.csv'})
        preview.assert_not_called()

    def test_catalogo_con_sufijo_o_mascara_no_acredita_cuenta_completa(self):
        fuente = svc._validar_config(self._config())['fuentes'][0]
        for numero in ('6789', '****6789', '12345678'):
            with self.subTest(numero=numero):
                self.cuenta.numero_cuenta = numero
                contenido = CSV_CONTENIDO.replace(b'0123456789', numero.encode())
                with self.assertRaises(svc.IngestaFinancieraError):
                    svc._validar_identidad_bancaria(self.cuenta, fuente, contenido, 'estado.csv')

    def test_pdf_comprobante_de_pago_no_es_estado_de_cuenta(self):
        from types import SimpleNamespace
        fuente = svc._validar_config(self._config())['fuentes'][0]
        texto = 'BBVA\nComprobante de pago\nRFC: GEF211230KR2\nCUENTA: 0123456789'
        with patch('pdfplumber.open') as pdf:
            pdf.return_value.__enter__.return_value.pages = [SimpleNamespace(extract_text=lambda: texto)]
            with self.assertRaises(svc.IngestaFinancieraError):
                svc._validar_identidad_bancaria(self.cuenta, fuente, b'pdf-fixture', 'pago.pdf')

    def test_pdf_identidad_exacta_sin_usar_ultimos_digitos(self):
        from types import SimpleNamespace
        fuente = svc._validar_config(self._config())['fuentes'][0]
        cabecera = 'BBVA\nESTADO DE CUENTA\nRFC: GEF211230KR2\nCUENTA: '
        for numero, valido in [('0123456789', True), ('***6789', False), ('9999996789', False)]:
            with self.subTest(numero=numero), patch('pdfplumber.open') as pdf:
                pdf.return_value.__enter__.return_value.pages = [SimpleNamespace(extract_text=lambda: cabecera + numero)]
                if valido:
                    svc._validar_identidad_bancaria(self.cuenta, fuente, b'pdf-fixture', 'estado.pdf')
                else:
                    with self.assertRaises(svc.IngestaFinancieraError):
                        svc._validar_identidad_bancaria(self.cuenta, fuente, b'pdf-fixture', 'estado.pdf')

    def test_faltantes_distinto_de_cero_no_aborta_otras_fuentes(self):
        self._escribir("estado.csv", CSV_CONTENIDO)
        config = self._config()
        config["fuentes"][0]["subdirectorios"] = ["CONCILIACIONES2026", "NO_EXISTE_2026"]

        plan = svc.planificar(config)
        self.assertEqual(plan["resumen"]["faltantes"], 1)
        self.assertEqual(len(plan["faltantes"]), 1)
        self.assertEqual(plan["faltantes"][0]["subdirectorio"], "NO_EXISTE_2026")
        self.assertEqual(len(plan["documentos"]), 1)

    def test_transaccion_rollback_no_compromete_otros_documentos(self):
        self._escribir("estado1.csv", CSV_CONTENIDO)
        contenido2 = (
            "Fecha,Concepto,Cargo,Abono,Saldo,Referencia,Banco,RFC titular,Cuenta titular\n"
            "09/06/2026,SPEI OTRO CLIENTE,,900.00,900.00,ZZZ999,BBVA,GEF211230KR2,0123456789\n"
        ).encode("utf-8")
        self._escribir("estado2.csv", contenido2)
        config = self._config()
        plan = svc.planificar(config)
        self.assertEqual(len(plan["documentos"]), 2)

        original = svc.confirmar_importacion
        llamadas = {"n": 0}

        def falla_en_la_segunda(*args, **kwargs):
            llamadas["n"] += 1
            if llamadas["n"] == 2:
                raise RuntimeError("fallo simulado de escritura")
            return original(*args, **kwargs)

        with patch("orquestacion.services.ingesta_financiera.confirmar_importacion", side_effect=falla_en_la_segunda):
            resultado = svc.aplicar(actor=self.actor, config=config, plan_digest=plan["plan_digest"])

        acciones = [d["accion"] for d in resultado["documentos"]]
        self.assertEqual(acciones.count("importado"), 1)
        self.assertEqual(acciones.count("fallido"), 1)
        self.assertEqual(ImportacionBancaria.objects.count(), 1)
        fallido = next(d for d in resultado["documentos"] if d["accion"] == "fallido")
        self.assertFalse(OrchestrationRun.objects.filter(run_key=f"{svc.TASK_TYPE}:{fallido['huella']}").exists())
        self.assertFalse(AgentTask.objects.filter(input_payload__huella=fallido["huella"]).exists())

    def test_permisos_insuficientes_no_escribe(self):
        self._escribir("estado.csv", CSV_CONTENIDO)
        plan = svc.planificar(self._config())
        sin_permiso = get_user_model().objects.create_user("sin_permiso", password="x")
        with self.assertRaises(PermissionDenied):
            svc.aplicar(actor=sin_permiso, config=self._config(), plan_digest=plan["plan_digest"])
        self.assertEqual(OrchestrationRun.objects.count(), 0)

    def test_plan_digest_distinto_bloquea_aplicar(self):
        self._escribir("estado.csv", CSV_CONTENIDO)
        with self.assertRaises(ValidationError):
            svc.aplicar(actor=self.actor, config=self._config(), plan_digest="0" * 64)
        self.assertEqual(OrchestrationRun.objects.count(), 0)


class IngestaFinancieraCfdiTests(TestCase):
    def setUp(self):
        self.actor = get_user_model().objects.create_superuser("ingesta_cfdi", password="x")
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.raiz = Path(self.tmp.name)
        self.sub = self.raiz / "GRUPO2026"
        self.sub.mkdir()

    def _config(self):
        return {"empresa": "POLLYANAS_DOLCE", "fuentes": [{
            "clave": "contabilidad_cfdi", "raiz": str(self.raiz), "subdirectorios": ["GRUPO2026"],
            "tipo_documento": "cfdi_evidencia", "rfc_empresa": "GEF211230KR2",
        }]}

    def test_uuid_existente_enlaza_evidencia_sin_duplicar_gasto(self):
        cfdi = CfdiDescargado.objects.create(
            uuid="11111111-1111-1111-1111-111111111111", rfc_emisor="GEF211230KR2", rfc_receptor="XAXX010101000",
            subtotal=Decimal("100"), total=Decimal("100"), tipo_comprobante="I",
            tipo_cfdi=CfdiDescargado.TIPO_RECIBIDO, fecha_emision=timezone.now(),
        )
        (self.sub / "factura.xml").write_bytes(_xml_cfdi(cfdi.uuid))

        plan = svc.planificar(self._config())
        resultado = svc.aplicar(actor=self.actor, config=self._config(), plan_digest=plan["plan_digest"])

        doc = resultado["documentos"][0]
        self.assertEqual(doc["accion"], "enlazado")
        self.assertEqual(doc["cfdi_id"], cfdi.pk)
        self.assertEqual(CfdiDescargado.objects.count(), 1)

    def test_cfdi_de_otra_empresa_no_se_enlaza(self):
        (self.sub / "factura.xml").write_bytes(_xml_cfdi("22222222-2222-2222-2222-222222222222"))
        config = self._config()
        config["fuentes"][0]["rfc_empresa"] = "AAA010101AAA"
        plan = svc.planificar(config)
        self.assertEqual(plan["documentos"][0]["estado"], "rechazado")
        self.assertEqual(CfdiDescargado.objects.count(), 0)

    def test_uuid_desconocido_queda_pendiente_sin_crear_cfdi(self):
        (self.sub / "factura.xml").write_bytes(_xml_cfdi("22222222-2222-2222-2222-222222222222"))

        plan = svc.planificar(self._config())
        resultado = svc.aplicar(actor=self.actor, config=self._config(), plan_digest=plan["plan_digest"])

        doc = resultado["documentos"][0]
        self.assertEqual(doc["accion"], "pendiente_sat")
        self.assertEqual(CfdiDescargado.objects.count(), 0)

    def test_sat_posterior_resuelve_el_mismo_recibo_sin_otra_tarea(self):
        uuid = "33333333-3333-3333-3333-333333333333"
        (self.sub / "factura.xml").write_bytes(_xml_cfdi(uuid))
        config = self._config()
        plan = svc.planificar(config)
        previo = svc.aplicar(actor=self.actor, config=config, plan_digest=plan["plan_digest"])["documentos"][0]
        cfdi = CfdiDescargado.objects.create(
            uuid=uuid, rfc_emisor="GEF211230KR2", rfc_receptor="XAXX010101000",
            subtotal=100, total=100, tipo_comprobante="I",
            tipo_cfdi=CfdiDescargado.TIPO_RECIBIDO, fecha_emision=timezone.now(),
        )
        plan = svc.planificar(config)
        doc = svc.aplicar(actor=self.actor, config=config, plan_digest=plan["plan_digest"])["documentos"][0]
        self.assertEqual(doc["accion"], "enlazado")
        self.assertEqual(doc["cfdi_id"], cfdi.pk)
        self.assertEqual(doc["task_id"], previo["task_id"])
        self.assertEqual(doc["run_id"], previo["run_id"])
        self.assertEqual(AgentTask.objects.count(), 1)
        self.assertEqual(OrchestrationRun.objects.count(), 1)
        self.assertEqual(AgentTask.objects.get().status, AgentTask.STATUS_RESOLVED)
        self.assertEqual(OrchestrationRun.objects.get().status, OrchestrationRun.STATUS_SUCCESS)

    def test_reclasificar_documento_no_resuelve_recibo_de_otro_tipo(self):
        (self.sub / "factura.xml").write_bytes(_xml_cfdi("44444444-4444-4444-4444-444444444444"))
        config = self._config()
        plan = svc.planificar(config)
        previo = svc.aplicar(actor=self.actor, config=config, plan_digest=plan["plan_digest"])["documentos"][0]
        config['fuentes'][0].update(tipo_documento=svc.TIPO_IMSS_ISN, rfc_empresa='')
        plan = svc.planificar(config)
        self.assertEqual(plan['documentos'][0]['estado'], 'revision')
        fuente = svc._validar_config(config)['fuentes'][0]
        with self.assertRaisesRegex(ValidationError, 'identidad'):
            svc._revalidar_evidencia(tarea_id=previo['task_id'], empresa=config['empresa'],
                fuente=fuente, doc=plan['documentos'][0])
        tarea = AgentTask.objects.get(pk=previo['task_id'])
        self.assertEqual(tarea.status, AgentTask.STATUS_BLOCKED)
        self.assertEqual(tarea.output_payload['accion'], 'pendiente_sat')
        self.assertEqual(AgentTask.objects.count(), 1)


class IngestaFinancieraImssTests(TestCase):
    def setUp(self):
        self.actor = get_user_model().objects.create_superuser("ingesta_imss", password="x")
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.raiz = Path(self.tmp.name)
        self.sub = self.raiz / "SEPTIEMBRE2026"
        self.sub.mkdir()

    def _config(self):
        return {"empresa": "POLLYANAS_DOLCE", "fuentes": [{
            "clave": "contabilidad_imss", "raiz": str(self.raiz), "subdirectorios": ["SEPTIEMBRE2026"],
            "tipo_documento": "expediente_imss_isn", "extensiones": ["csv"],
        }]}

    def test_candidato_existente_no_duplica_materializacion(self):
        contenido = b"NSS,DIAS\n12345678901,30\n"
        sha = hashlib.sha256(contenido).hexdigest()
        expediente = ExpedienteCedulaIMSS.objects.create(
            tipo="MENSUAL", periodo="2026-09-01", registro_patronal="A1234567890",
            estado="VALIDO", total_patronal=Decimal("1000"),
        )
        documento = DocumentoCedulaIMSS.objects.create(
            expediente=expediente, clase="SUA_XLS", nombre_original="sua.csv",
            archivo="reportes/cedulas-imss/x.csv", sha256=sha, tamano=len(contenido), mime_type="text/csv",
        )
        (self.sub / "sua.csv").write_bytes(contenido)

        plan = svc.planificar(self._config())
        resultado = svc.aplicar(actor=self.actor, config=self._config(), plan_digest=plan["plan_digest"])

        doc = resultado["documentos"][0]
        self.assertEqual(doc["accion"], "candidato_existente")
        self.assertEqual(doc["documento_cedula_imss_id"], documento.pk)
        self.assertEqual(DocumentoCedulaIMSS.objects.count(), 1)

    def test_candidato_pendiente_sin_fingir_parser_universal(self):
        (self.sub / "otro.csv").write_bytes(b"NSS,DIAS\n99999999999,10\n")

        plan = svc.planificar(self._config())
        resultado = svc.aplicar(actor=self.actor, config=self._config(), plan_digest=plan["plan_digest"])

        doc = resultado["documentos"][0]
        self.assertEqual(doc["accion"], "candidato_pendiente")
        self.assertEqual(DocumentoCedulaIMSS.objects.count(), 0)


class IngestaFinancieraOtroCandidatoTests(TestCase):
    def setUp(self):
        self.actor = get_user_model().objects.create_superuser("ingesta_otro", password="x")
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.raiz = Path(self.tmp.name)
        self.sub = self.raiz / "STM FINANCIAL"
        self.sub.mkdir()

    def _config(self, **overrides):
        fuente = {
            "clave": "stm_otro", "raiz": str(self.raiz), "subdirectorios": ["STM FINANCIAL"],
            "tipo_documento": "otro_candidato", "extensiones": ["txt"], "ia_extraccion": ["estado", "monto"],
        }
        fuente.update(overrides)
        return {"empresa": "POLLYANAS_DOLCE", "fuentes": [fuente]}

    def test_router_desactivado_no_usa_api_pagada_ni_llm_por_comandos(self):
        (self.sub / "nota.txt").write_text("Estado PENDIENTE. Monto no aportado.")

        plan = svc.planificar(self._config())
        resultado = svc.aplicar(actor=self.actor, config=self._config(), plan_digest=plan["plan_digest"])

        doc = resultado["documentos"][0]
        self.assertEqual(doc["accion"], "registrado")
        self.assertIn("router_disabled", doc["ia_extraccion_error"])
        self.assertEqual(AgentTask.objects.filter(task_type="local_ai_request").count(), 0)

    def test_campo_ia_prohibido_rechazado_en_configuracion(self):
        with self.assertRaises(ValidationError):
            svc.planificar(self._config(ia_extraccion=["numero_cuenta"]))


class IngestaFinancieraCommandTests(TestCase):
    def setUp(self):
        self.actor = get_user_model().objects.create_superuser("ingesta_cmd", password="x")
        _cuenta_propia(CuentaBancaria.objects.create(
            banco=CuentaBancaria.BANCO_BBVA, nombre_display="BBVA", id_site_syncfy="s", activa=True,
        ))
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.raiz = Path(self.tmp.name)
        sub = self.raiz / "CONCILIACIONES2026"
        sub.mkdir()
        (sub / "estado.csv").write_bytes(CSV_CONTENIDO)
        self.config_path = self.raiz / "config.json"
        self.config_path.write_text(json.dumps({"empresa": "POLLYANAS_DOLCE", "fuentes": [{
            "clave": "contabilidad_bbva", "raiz": str(self.raiz), "subdirectorios": ["CONCILIACIONES2026"],
            "tipo_documento": "estado_cuenta_bancario", "cuenta_banco": "bbva",
        }]}))

    def test_plan_y_aplicar_via_comando(self):
        salida_plan = StringIO()
        call_command("ingesta_financiera", "--plan", "--config", str(self.config_path), stdout=salida_plan)
        plan = json.loads(salida_plan.getvalue())
        self.assertEqual(plan["resumen"]["nuevo"], 1)

        salida_aplicar = StringIO()
        call_command(
            "ingesta_financiera", "--aplicar", "--config", str(self.config_path),
            "--actor", self.actor.username, "--plan-digest", plan["plan_digest"], stdout=salida_aplicar,
        )
        resultado = json.loads(salida_aplicar.getvalue())
        self.assertEqual(resultado["documentos"][0]["accion"], "importado")

    def test_aplicar_sin_actor_ni_digest_falla_explicito(self):
        with self.assertRaises(CommandError):
            call_command("ingesta_financiera", "--aplicar", "--config", str(self.config_path))

    def test_solo_postgresql_con_config_invalida_no_rompe_oculto(self):
        config_malo = self.raiz / "malo.json"
        config_malo.write_text("{no-es-json")
        with self.assertRaises(CommandError):
            call_command("ingesta_financiera", "--plan", "--config", str(config_malo))


class IngestaReconocimientoServicioTests(TestCase):
    def setUp(self):
        from reportes.tests_cfdi_gastos import ReconocerPasaTests
        ReconocerPasaTests.setUp(self)
        self.actor.is_superuser = True
        self.actor.save(update_fields=['is_superuser'])
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.raiz = Path(self.tmp.name)
        self.sub = self.raiz / 'SERVICIOS'
        self.sub.mkdir()
        (self.sub / 'factura.xml').write_bytes(self.xml)
        (self.sub / 'factura.pdf').write_bytes(self.pdf)
        self.cfg = {'empresa': 'POLLYANAS_DOLCE', 'fuentes': [{
            'clave': 'pasa_qa', 'raiz': str(self.raiz), 'subdirectorios': ['SERVICIOS'],
            'tipo_documento': svc.TIPO_CFDI, 'rfc_empresa': 'GEF211230KR2',
            'reconocer_servicio': self.config}]}
        self.lector = patch('reportes.services_cfdi_gastos.leer_pdf_acotado', side_effect=lambda datos: {
            'texto': self.texto, 'sha256': hashlib.sha256(datos).hexdigest()})
        self.lector.start()
        self.addCleanup(self.lector.stop)

    def aplicar(self):
        plan = svc.planificar(self.cfg)
        return svc.aplicar(actor=self.actor, config=self.cfg, plan_digest=plan['plan_digest'])

    def test_nas_a_gasto_y_repeticion_sin_doble_reconocimiento(self):
        from reportes.models import GastoOperativoMensual, ObligacionGasto, PagoObligacionGasto
        doc = self.aplicar()['documentos'][0]
        self.assertEqual(doc['accion'], 'gasto_reconocido', doc.get('motivo'))
        repetido = self.aplicar()['documentos'][0]
        self.assertEqual(repetido['task_id'], doc['task_id'])
        self.assertFalse(repetido['created'])
        self.assertEqual(GastoOperativoMensual.objects.count(), 1)
        self.assertEqual(ObligacionGasto.objects.count(), 1)
        self.assertFalse(PagoObligacionGasto.objects.exists())
        self.cfdi.estatus = 'cancelado'
        self.cfdi.save(update_fields=['estatus'])
        cancelado = self.aplicar()['documentos'][0]
        self.assertEqual(cancelado['accion'], 'reconocimiento_pendiente')
        self.assertEqual(AgentTask.objects.get(pk=doc['task_id']).status, AgentTask.STATUS_BLOCKED)

    def test_recibo_solo_sat_no_oculta_reconocimiento_nuevo(self):
        cfg = json.loads(json.dumps(self.cfg))
        del cfg['fuentes'][0]['reconocer_servicio']
        plan = svc.planificar(cfg)
        svc.aplicar(actor=self.actor, config=cfg, plan_digest=plan['plan_digest'])
        doc = self.aplicar()['documentos'][0]
        self.assertEqual(doc['accion'], 'gasto_reconocido', doc.get('motivo'))

    def test_pdf_ausente_ambiguo_y_symlink_no_crean_gasto(self):
        from reportes.models import GastoOperativoMensual
        archivo = self.sub / 'factura.pdf'
        archivo.unlink()
        self.assertEqual(svc.planificar(self.cfg)['documentos'][0]['estado'], 'rechazado')
        fuera = self.raiz / 'ajeno.pdf'
        fuera.write_bytes(self.pdf)
        archivo.symlink_to(fuera)
        self.assertEqual(svc.planificar(self.cfg)['documentos'][0]['estado'], 'rechazado')
        archivo.unlink()
        archivo.write_bytes(self.pdf)
        (self.sub / 'otro.pdf').write_bytes(self.pdf + b' otra evidencia')
        self.assertEqual(svc.planificar(self.cfg)['documentos'][0]['estado'], 'rechazado')
        self.assertFalse(GastoOperativoMensual.objects.exists())

    def test_pdf_cambiado_invalida_plan_antes_de_efectos(self):
        from reportes.models import GastoOperativoMensual
        plan = svc.planificar(self.cfg)
        (self.sub / 'factura.pdf').write_bytes(self.pdf + b' cambiado')
        with self.assertRaises(ValidationError):
            svc.aplicar(actor=self.actor, config=self.cfg, plan_digest=plan['plan_digest'])
        self.assertFalse(GastoOperativoMensual.objects.exists())

    def test_selector_publicado_delimita_xml_y_pdf_del_servicio(self):
        self.cfg['fuentes'][0]['archivos'] = ['SERVICIOS/factura.xml', 'SERVICIOS/factura.pdf']
        (self.sub / 'ajeno.pdf').write_bytes(b'Fuera del selector aprobado')
        self.assertEqual(self.aplicar()['documentos'][0]['accion'], 'gasto_reconocido')
        self.cfg['fuentes'][0]['archivos'] = ['SERVICIOS/factura.xml']
        self.assertEqual(svc.planificar(self.cfg)['documentos'][0]['estado'], 'rechazado')
