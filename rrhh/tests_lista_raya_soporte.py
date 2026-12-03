from dataclasses import replace
from datetime import date
from decimal import Decimal as D
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.core.files.uploadedfile import SimpleUploadedFile
from django.test import TestCase, override_settings
from django.urls import reverse
from django.db import IntegrityError, transaction

from rrhh.models import Empleado, EmpleadoBaja, IncapacidadEmpleado, NominaConceptoLinea, NominaImportacion, NominaLinea, NominaPeriodo
from rrhh.services import lista_raya


@override_settings(SECURE_SSL_REDIRECT=False)
class ListaRayaSoporteTests(TestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_superuser('qa-raya', 'qa@example.test', 'test')
        self.client.force_login(self.user)
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'lista.xls'
        self.path.write_bytes(b'contenido de prueba')
        self.periodo = NominaPeriodo.objects.create(fecha_inicio=date(2026, 11, 1), fecha_fin=date(2026, 11, 15))
        self.empleado = Empleado.objects.create(codigo='8', nombre='PERSONA DE PRUEBA', rfc='AAAA010101AAA')
        self.linea = NominaLinea.objects.create(periodo=self.periodo, empleado=self.empleado,
            salario_base=D('5100'), descuentos=D('100'), neto_calculado=D('5000'),
            snapshot_origen=NominaLinea.SNAPSHOT_HISTORICA, dias_trabajados=D('15'))
        NominaConceptoLinea.objects.create(linea=self.linea, tipo='PERCEPCION', codigo_concepto='32', importe=D('300'))
        self.fiscal = NominaImportacion.objects.create(periodo=self.periodo, archivo_nombre='CFDI SAT ERP',
            archivo_hash='a' * 64, estatus='IMPORTADA', resumen={'fuente': 'SAT ERP'})
        self.row = lista_raya.EmpleadoListaRaya(codigo='8', nombre=self.empleado.nombre, area='ADMINISTRACION',
            rfc='AAAA-010101-AAA', curp='', nss='', fecha_ingreso=None, salario_diario=D('300'),
            sdi=D('300'), sbc=D('300'), dias_pagados=D('15'), horas_trabajadas=D('120'), horas_dia=D('8'),
            horas_extra=D('0'), ausencias=D('0'), incapacidades=D('0'),
            total_percepciones=D('4800'), total_deducciones=D('100'), neto=D('4700'),
            conceptos=[lista_raya.ConceptoListaRaya('PERCEPCION', '32', 'Despensa', D('0'), D('300'))])
        self.result = lista_raya.ListaRayaParseResult(source_path=str(self.path),
            source_hash=sha256(self.path.read_bytes()).hexdigest(), empresa='Test',
            fecha_inicio=self.periodo.fecha_inicio, fecha_fin=self.periodo.fecha_fin, periodo_numero='21',
            empleados=[self.row], total_empleados_reportado=1, total_percepciones_reportado=D('4800'),
            total_deducciones_reportado=D('100'), total_neto_reportado=D('4700'))
        self.parser = patch.object(lista_raya, 'parse_lista_raya_xls', return_value=self.result)
        self.parser.start()
        self.addCleanup(self.parser.stop)

    def guardar(self):
        return lista_raya.guardar_soporte_lista_raya(self.path, created_by=self.user, archivo_nombre='lista.xls')

    def test_guarda_original_coteja_y_no_modifica_fuente_fiscal(self):
        antes = list(NominaLinea.objects.values())
        conceptos = list(NominaConceptoLinea.objects.values())
        soporte, created = self.guardar()
        self.assertTrue(created)
        self.assertEqual(bytes(soporte.archivo_contenido), self.path.read_bytes())
        self.assertEqual(soporte.estatus, 'SOPORTE')
        self.assertEqual(soporte.created_by, self.user)
        self.assertEqual(soporte.resumen['cotejo']['filas'][0]['diferencia_neto'], '300.00')
        self.assertEqual(soporte.resumen['cotejo']['filas'][0]['estado'], 'Diferencia igual a despensa')
        self.assertEqual(list(NominaLinea.objects.values()), antes)
        self.assertEqual(list(NominaConceptoLinea.objects.values()), conceptos)
        self.fiscal.refresh_from_db()
        self.assertEqual(self.fiscal.resumen, {'fuente': 'SAT ERP'})

    def test_reintento_mismo_hash_no_duplica_aunque_cambie_nombre(self):
        uno, _ = self.guardar()
        dos, created = self.guardar()
        self.assertFalse(created)
        self.assertEqual(uno.pk, dos.pk)
        self.assertEqual(NominaImportacion.objects.filter(estatus='SOPORTE').count(), 1)

    def test_identidad_conflictiva_no_se_declara_coincidencia(self):
        self.parser.stop()
        with patch.object(lista_raya, 'parse_lista_raya_xls', return_value=replace(self.result,
                empleados=[replace(self.row, rfc='OTRO010101AAA')])):
            soporte, _ = self.guardar()
        self.assertEqual(soporte.resumen['cotejo']['filas'][0]['estado'], 'Identidad por revisar')
        self.assertEqual(Empleado.objects.get().rfc, 'AAAA010101AAA')

    def test_base_impide_duplicar_soporte(self):
        soporte, _ = self.guardar()
        with self.assertRaises(IntegrityError), transaction.atomic():
            NominaImportacion.objects.create(periodo=self.periodo, archivo_nombre='otro.xls',
                archivo_hash=soporte.archivo_hash, estatus='SOPORTE')

    def test_personas_solo_en_una_fuente_quedan_visibles_sin_altas(self):
        self.parser.stop()
        with patch.object(lista_raya, 'parse_lista_raya_xls', return_value=replace(self.result,
                empleados=[replace(self.row, codigo='999')])):
            soporte, _ = self.guardar()
        self.assertEqual([r['estado'] for r in soporte.resumen['cotejo']['filas']], ['Solo en lista', 'Solo en ERP'])
        self.assertEqual(Empleado.objects.count(), 1)
        self.assertEqual(NominaLinea.objects.count(), 1)

    def test_no_cambia_estado_ni_totales_de_periodo_cerrado(self):
        self.periodo.estatus = 'CERRADA'
        self.periodo.recompute_totals()
        self.periodo.save()
        antes = NominaPeriodo.objects.values().get(pk=self.periodo.pk)
        self.guardar()
        self.assertEqual(NominaPeriodo.objects.values().get(pk=self.periodo.pk), antes)

    def test_contexto_usa_bajas_e_incapacidades_del_periodo_sin_modificarlas(self):
        baja = EmpleadoBaja.objects.create(empleado=self.empleado, nombre=self.empleado.nombre,
            fecha_ingreso=date(2026, 1, 1), fecha_baja=date(2026, 11, 6))
        perla = Empleado.objects.create(codigo='274', nombre='PERSONA SIN RECIBO')
        incapacidad = IncapacidadEmpleado.objects.create(empleado=perla,
            fecha_inicio=date(2026, 9, 20), fecha_fin=date(2026, 12, 12), estado='activa')
        IncapacidadEmpleado.objects.create(empleado=perla,
            fecha_inicio=date(2026, 11, 1), fecha_fin=date(2026, 11, 2), estado='cancelada')
        IncapacidadEmpleado.objects.create(empleado=perla,
            fecha_inicio=date(2026, 12, 20), fecha_fin=date(2026, 12, 22), estado='activa')
        antes = list(EmpleadoBaja.objects.values()), list(IncapacidadEmpleado.objects.values())
        soporte, _ = self.guardar()
        contexto = soporte.resumen['cotejo']['contexto_rrhh']
        self.assertEqual(len(contexto), 2)
        self.assertEqual({r['registro_id'] for r in contexto if r['tipo'] == 'Baja registrada'}, {baja.pk})
        self.assertEqual({r['registro_id'] for r in contexto if r['tipo'] == 'Incapacidad'}, {incapacidad.pk})
        self.assertIn('06/11/2026', soporte.resumen['cotejo']['filas'][0]['contexto_rrhh'])
        self.assertEqual((list(EmpleadoBaja.objects.values()), list(IncapacidadEmpleado.objects.values())), antes)
        self.assertEqual(NominaLinea.objects.count(), 1)

    def test_archivo_cambiado_no_se_guarda(self):
        self.path.write_bytes(b'contenido diferente')
        with self.assertRaisesMessage(ValueError, 'cambió'):
            self.guardar()
        self.assertFalse(NominaImportacion.objects.filter(estatus='SOPORTE').exists())

    def test_archivo_grande_se_rechaza_antes_del_parser(self):
        with self.path.open('wb') as archivo:
            archivo.truncate(10 * 1024 * 1024 + 1)
        with self.assertRaisesMessage(ValueError, '10 MB'):
            self.guardar()
        lista_raya.parse_lista_raya_xls.assert_not_called()

    def test_no_crea_periodo_si_no_existe(self):
        self.parser.stop()
        with patch.object(lista_raya, 'parse_lista_raya_xls', return_value=replace(self.result,
                fecha_inicio=date(2026, 12, 1), fecha_fin=date(2026, 12, 15))):
            with self.assertRaisesMessage(ValueError, 'No existe'):
                self.guardar()
        self.assertEqual(NominaPeriodo.objects.count(), 1)

    def test_reemplazo_de_sat_se_rechaza_incluso_por_servicio(self):
        with self.assertRaisesMessage(ValueError, 'soporte'):
            lista_raya.importar_lista_raya_nomina(self.path, replace=True)
        self.assertTrue(NominaLinea.objects.filter(pk=self.linea.pk).exists())

    def test_web_confirmacion_descarga_y_reintento(self):
        for _ in range(2):
            response = self.client.post(reverse('rrhh:nomina'), {'action': 'import_lista_raya',
                'modo': 'soporte', 'archivo': SimpleUploadedFile('lista.xls', self.path.read_bytes())},
                HTTP_ACCEPT='application/json')
            self.assertEqual(response.status_code, 200)
            self.assertTrue(response.json()['ok'])
            self.assertIn('#soportes-lista-raya', response.json()['redirect'])
        soporte = NominaImportacion.objects.get(estatus='SOPORTE')
        detail = self.client.get(reverse('rrhh:nomina_detail', args=[self.periodo.pk]))
        self.assertContains(detail, 'Diferencia igual a despensa')
        self.assertContains(detail, 'Descargar XLS')
        download = self.client.get(reverse('rrhh:nomina_soporte_descargar', args=[soporte.pk]))
        self.assertEqual(download.content, self.path.read_bytes())
        self.assertIn('private', download['Cache-Control'])
        self.client.logout()
        self.assertEqual(self.client.get(reverse('rrhh:nomina_soporte_descargar', args=[soporte.pk])).status_code, 302)

    def test_sin_permiso_no_carga_ni_descarga(self):
        soporte, _ = self.guardar()
        user = get_user_model().objects.create_user('sin-permiso')
        self.client.force_login(user)
        self.assertEqual(self.client.get(reverse('rrhh:nomina_soporte_descargar', args=[soporte.pk])).status_code, 403)
        self.assertEqual(self.client.post(reverse('rrhh:nomina'), {'action': 'import_lista_raya',
            'modo': 'soporte', 'archivo': SimpleUploadedFile('lista.xls', b'test')}).status_code, 403)

    def test_error_json_conserva_formulario_sin_redireccion(self):
        response = self.client.post(reverse('rrhh:nomina'), {'action': 'import_lista_raya', 'modo': 'soporte'},
            HTTP_ACCEPT='application/json')
        self.assertEqual(response.status_code, 400)
        self.assertFalse(response.json()['ok'])
        self.assertNotIn('redirect', response.json())
