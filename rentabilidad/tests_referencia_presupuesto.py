"""Referencias agregadas: XLSX ficticio, sin libros ni datos nominales reales."""
import importlib
import importlib.util
from io import BytesIO
from decimal import Decimal as D
from struct import pack_into, unpack_from
from unittest.mock import patch
from zipfile import ZipFile, ZIP_DEFLATED

from django.core.exceptions import ValidationError
from django.contrib.auth import get_user_model
from django.contrib.auth.models import Group
from django.core import signing
from django.core.files.uploadedfile import SimpleUploadedFile
from django.db import connection
from django.db.models.deletion import ProtectedError
from django.test import Client, SimpleTestCase, TestCase
from django.test.utils import CaptureQueriesContext
from django.urls import get_resolver, reverse
from openpyxl import Workbook


def servicio():
    return importlib.import_module('rentabilidad.services_referencia_presupuesto')


def libro_sintetico(cambios=None):
    s = servicio()
    wb = Workbook()
    wb.remove(wb.active)
    for nombre, celdas in s.CELDAS.items():
        ws = wb.create_sheet(nombre)
        for celda in celdas:
            ws[celda] = 0
    for nombre, etiquetas in s.ETIQUETAS.items():
        for celda, etiqueta in etiquetas.items():
            wb[nombre][celda] = etiqueta
    for nombre, celdas in (cambios or {}).items():
        for celda, valor in celdas.items():
            wb[nombre][celda] = valor
    salida = BytesIO()
    wb.save(salida)
    wb.close()
    return salida.getvalue()


def zip_malformado(tipo):
    datos = bytearray(libro_sintetico())
    nombre = '[Content_Types].xml'
    with ZipFile(BytesIO(datos)) as archivo:
        entrada = archivo.getinfo(nombre)
        central = datos.find(nombre.encode(), archivo.start_dir)-46
    if tipo=='metodo_desconocido':
        pack_into('<H',datos,central+10,99)
        pack_into('<H',datos,entrada.header_offset+8,99)
    else:
        largo_nombre,largo_extra = unpack_from('<HH',datos,entrada.header_offset+26)
        # BTYPE=3 es un bloque Deflate reservado; los tamaños/CRC originales se conservan.
        datos[entrada.header_offset+30+largo_nombre+largo_extra] = 0x07
    return bytes(datos)


class LectorReferenciaTests(SimpleTestCase):
    def leer(self, datos=None, **kwargs):
        self.assertIsNotNone(importlib.util.find_spec('rentabilidad.services_referencia_presupuesto'),
                             'Falta el lector puro de referencia agregada')
        return servicio().leer_referencia(datos if datos is not None else libro_sintetico(),
                                          ejercicio=kwargs.pop('ejercicio', 2027), **kwargs)

    def test_lector_existe_y_conserva_solo_celdas_agregadas(self):
        documento = self.leer()
        self.assertEqual(documento['propietario'], 'CONSOLIDADO PRESUPUESTO 2027.xlsx')
        self.assertEqual(len(documento['sha256']), 64)
        self.assertEqual(set(documento['contenido']), {'hojas'})
        self.assertEqual(documento['contenido']['hojas']['GENERAL']['F5'], '0')
        self.assertNotIn('B16', documento['contenido']['hojas']['REPARTO CENTRAL'])
        self.assertNotIn('A16', documento['contenido']['hojas']['DETALLE CENTRALES'])
        self.assertEqual(len(servicio().presentar_referencia(documento['contenido'])['meses']), 12)
        self.assertEqual(sum(len(m['centros']) for m in servicio().presentar_referencia(documento['contenido'])['meses']), 132)

    def test_encabezados_ano_meses_y_centros_exactos(self):
        for hoja, celda, valor in [('GENERAL', 'B1', 'Presupuesto general 2028 · MXN'),
                ('GENERAL', 'F3', 'Febrero'), ('REPARTO CENTRAL', 'A32', 'MATRIZ'),
                ('RESULTADOS SUCURSALES', 'B40', 'Febrero'), ('DETALLE CENTRALES', 'B6', 'Feb')]:
            with self.subTest(hoja=hoja, celda=celda), self.assertRaises(ValidationError):
                self.leer(libro_sintetico({hoja: {celda: valor}}))
        with self.assertRaises(ValidationError):
            self.leer(ejercicio=2028)

    def test_blanco_texto_booleano_error_y_formula_sin_cache_no_son_cero(self):
        for valor in [None, '0', True, '#DIV/0!', '=1+1']:
            with self.subTest(valor=valor), self.assertRaises(ValidationError):
                self.leer(libro_sintetico({'GENERAL': {'F5': valor}}))

    def test_rotulos_actuales_de_presentacion_conservan_el_contrato_financiero(self):
        rotulos = {'B128': 'RESULTADO FINAL · después de efectivo y créditos',
                   'B129': 'Referencia · antes de capital (no es cierre final)'}
        documento = self.leer(libro_sintetico({'GENERAL': rotulos}))
        self.assertEqual(documento['contenido'], self.leer()['contenido'])
        for celda in rotulos:
            with self.subTest(celda=celda), self.assertRaises(ValidationError):
                self.leer(libro_sintetico({'GENERAL': {**rotulos, celda: 'Resultado sin identificar'}}))
        with self.assertRaises(ValidationError):
            self.leer(libro_sintetico({'GENERAL': {**rotulos, 'F128': 1}}))

    def test_controles_mensual_anual_y_asignacion_bloquean_inconsistencia(self):
        for hoja, celda in [('GENERAL', 'F129'), ('GENERAL', 'C156'),
                ('REPARTO CENTRAL', 'B20'), ('REPARTO CENTRAL', 'N27'),
                ('RESULTADOS SUCURSALES', 'B50'), ('DETALLE CENTRALES', 'B48'),
                ('COTEJO GENERAL', 'B6')]:
            with self.subTest(hoja=hoja, celda=celda), self.assertRaises(ValidationError):
                self.leer(libro_sintetico({hoja: {celda: 1}}))

    def test_tolerancia_monetaria_no_porcentual(self):
        self.leer(libro_sintetico({'COTEJO GENERAL': {'B6': 0.01}}))
        with self.assertRaises(ValidationError):
            self.leer(libro_sintetico({'COTEJO GENERAL': {'B6': 0.01001}}))

    def test_anual_no_sustituye_doce_meses_y_precision_no_se_descarta(self):
        with self.assertRaises(ValidationError):
            self.leer(libro_sintetico({'GENERAL': {'C155': 100}}))
        documento = self.leer(libro_sintetico({'GENERAL': {'F155': 0.003, 'C155': 0.003}}))
        self.assertEqual(documento['contenido']['hojas']['GENERAL']['F155'], '0.003')

    def test_xml_con_entidades_se_rechaza_antes_del_parser(self):
        salida = BytesIO()
        with ZipFile(BytesIO(libro_sintetico())) as origen, ZipFile(salida, 'w', ZIP_DEFLATED) as destino:
            for info in origen.infolist():
                datos = origen.read(info.filename)
                if info.filename == 'xl/workbook.xml':
                    datos = b'<!DOCTYPE workbook [<!ENTITY ataque "no ejecutar">]>' + datos
                destino.writestr(info.filename, datos)
        with self.assertRaises(ValidationError):
            self.leer(salida.getvalue())

    def test_puente_actual_de_resultados_no_confunde_operacion_con_caja(self):
        with self.assertRaises(ValidationError):
            self.leer(libro_sintetico({'GENERAL': {'F114': 1}}))
        documento = self.leer()
        for fila in [107,108,109,110,111,113,114,116,117,119,120,122,123,125,126,127,128,131,132]:
            self.assertIn('F'+str(fila), documento['contenido']['hojas']['GENERAL'])
        for fila in [112,115,118,121,124,130]:
            self.assertNotIn('F'+str(fila), documento['contenido']['hojas']['GENERAL'])

    def test_importes_no_nulos_concilian_sin_sumar_fondos_ni_capital_dos_veces(self):
        g = {5:D('1155.11'),8:231,9:220,10:0,11:11,13:209,129:D('715.11'),
             152:10,153:D('705.11'),154:5,155:6,156:15,157:D('700.11'),
             107:D('1155.11'),108:231,109:22,110:253,111:D('902.11'),113:187,
             114:D('715.11'),117:D('715.11'),120:D('715.11'),123:D('715.11'),
             125:10,126:5,127:15,128:D('700.11')}
        p = {6:D('1155.11'),7:220,8:11,9:209,10:110,11:99,12:22,13:33,14:44,15:220,17:110,18:D('715.11')}
        s = {17:D('825.11'),32:D('715.11'),34:D('715.11')}
        for i in range(11):
            r,h = 32+5*i,40+18*i
            ingreso = D('100.01')+i
            p.update({r+1:ingreso,r+2:20,r+3:10,r+4:20})
            s.update({h+1:ingreso,h+2:20,h+3:10,h+4:ingreso-30,
                      h+6:1,h+7:2,h+8:3,h+9:4,h+10:10,h+11:ingreso-40,
                      6+i:ingreso-30,21+i:ingreso-40})
        cambios = {}
        for hoja, valores in [('GENERAL',g),('REPARTO CENTRAL',p),('RESULTADOS SUCURSALES',s),('DETALLE CENTRALES',{7:44,47:44})]:
            columnas = servicio().COL_GENERAL if hoja=='GENERAL' else servicio().COL_MES
            cambios[hoja] = {c+str(fila): float(D(monto)*(12 if i==12 else 1))
                            for i,c in enumerate(columnas) for fila,monto in valores.items()}
        doc = self.leer(libro_sintetico(cambios))
        self.assertEqual(D(doc['contenido']['hojas']['GENERAL']['F129']),D('715.11'))
        self.assertEqual(D(doc['contenido']['hojas']['GENERAL']['C157']),D('8401.32'))
        self.assertEqual(D(doc['contenido']['hojas']['RESULTADOS SUCURSALES']['B51']),D('60.01'))
        presentacion = servicio().presentar_referencia(doc['contenido'])['meses'][0]
        self.assertIn('fondos',presentacion,'Falta mostrar origen, asignación y residual explícito')
        self.assertEqual(sum(f['origen'] for f in presentacion['fondos']),D('110'))
        for fondo in presentacion['fondos']:
            self.assertEqual(fondo['origen'],fondo['asignado']+fondo['residual'])
            self.assertEqual(fondo['residual'],D('0'))

    def test_xml_roto_devuelve_error_reintentable_de_formato(self):
        salida = BytesIO()
        with ZipFile(BytesIO(libro_sintetico())) as origen, ZipFile(salida,'w',ZIP_DEFLATED) as destino:
            for entrada in origen.infolist():
                destino.writestr(entrada.filename,b'<roto' if entrada.filename=='xl/workbook.xml' else origen.read(entrada.filename))
        error = None
        try:
            self.leer(salida.getvalue())
        except Exception as exc:
            error = exc
        self.assertIsInstance(error,ValidationError,'El formato roto debe ser error útil, nunca HTTP500')

    def test_compresion_desconocida_y_deflate_corrupto_son_errores_de_validacion(self):
        for tipo in ['metodo_desconocido','deflate_corrupto']:
            with self.subTest(tipo=tipo):
                error = None
                try:
                    self.leer(zip_malformado(tipo))
                except Exception as exc:
                    error = exc
                self.assertIsInstance(error,ValidationError,'El ZIP inválido debe permitir reintento, nunca propagar una excepción de compresión')

    def test_rechaza_formato_zip_macro_y_limites_antes_de_openpyxl(self):
        with self.assertRaises(ValidationError):
            self.leer(b'no es xlsx')
        datos = libro_sintetico()
        for limite in ['MAX_ARCHIVO', 'MAX_ENTRADAS', 'MAX_DESCOMPRIMIDO']:
            with self.subTest(limite=limite), patch.object(servicio(), limite, 1), self.assertRaises(ValidationError):
                self.leer(datos)
        salida = BytesIO()
        with ZipFile(BytesIO(datos)) as origen, ZipFile(salida, 'w', ZIP_DEFLATED) as destino:
            for info in origen.infolist():
                destino.writestr(info.filename, origen.read(info.filename))
            destino.writestr('xl/vbaProject.bin', b'no ejecutar')
        with self.assertRaises(ValidationError):
            self.leer(salida.getvalue())

    def test_contenido_estricto_sin_campos_arbitrarios_no_finitos_ni_json_excesivo(self):
        for valor in ['NaN', 'Infinity', '-Infinity', True, None, 0, '1e99999']:
            contenido = self.leer()['contenido']
            contenido['hojas']['GENERAL']['F5'] = valor
            with self.subTest(valor=valor), self.assertRaises(ValidationError):
                servicio().validar_contenido(contenido)
        contenido = self.leer()['contenido']
        contenido['hojas']['GENERAL']['A14'] = 'nombre privado'
        with self.assertRaises(ValidationError):
            servicio().validar_contenido(contenido)
        with patch.object(servicio(), 'MAX_JSON', 1), self.assertRaises(ValidationError):
            servicio().validar_contenido(self.leer()['contenido'])


class ReferenciaModeloTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.autor = get_user_model().objects.create_superuser('referencia-autor', password='fixture')

    def modelo(self):
        modelos = importlib.import_module('rentabilidad.models')
        self.assertTrue(hasattr(modelos, 'ReferenciaPresupuestoRentabilidad'), 'Falta el modelo de referencia')
        return modelos.ReferenciaPresupuestoRentabilidad

    def guardar(self, documento=None, **kwargs):
        self.modelo()
        return servicio().guardar_referencia(self.autor, ejercicio=2027, version='ORIGINAL',
            documento=documento or servicio().leer_referencia(libro_sintetico(), ejercicio=2027), **kwargs)

    def test_modelo_existe_y_reintento_conserva_misma_referencia_y_autor(self):
        modelo = self.modelo()
        documento = servicio().leer_referencia(libro_sintetico(), ejercicio=2027)
        primero = self.guardar(documento)
        otro = servicio().guardar_referencia(self.autor, ejercicio=2027, version='ORIGINAL', documento=documento)
        self.assertEqual(primero.pk, otro.pk)
        self.assertEqual(modelo.objects.count(), 1)
        self.assertEqual(primero.autor, self.autor)

    def test_identidad_mismo_hash_contenido_distinto_se_rechaza(self):
        documento = servicio().leer_referencia(libro_sintetico(), ejercicio=2027)
        self.guardar(documento)
        documento['contenido']['hojas']['GENERAL']['F155'] = '0.01'
        with self.assertRaises(ValidationError):
            self.guardar(documento)
        self.assertEqual(self.modelo().objects.count(), 1)

    def test_inmutable_save_delete_y_operaciones_masivas(self):
        registro = self.guardar()
        for accion in [lambda: registro.save(), lambda: registro.delete(),
                lambda: self.modelo().objects.all().update(version='REVISADO'),
                lambda: self.modelo().objects.all().delete(),
                lambda: self.modelo().objects.bulk_update([registro], ['version']),
                lambda: self.modelo().objects.bulk_create([registro])]:
            with self.subTest(accion=accion), self.assertRaises(ValidationError):
                accion()
        with self.assertRaises(ProtectedError):
            self.autor.delete()

    def test_alta_orm_valida_contrato_propietario_hash_y_contenido(self):
        modelo = self.modelo()
        documento = servicio().leer_referencia(libro_sintetico(), ejercicio=2027)
        for cambios in [{'ejercicio':2028}, {'version':'OTRA'}, {'contrato':'arbitrario'},
                {'propietario':'/privado/libro.xlsx'}, {'sha256':'x'}, {'contenido':{'persona':'privada'}}]:
            with self.subTest(cambios=cambios), self.assertRaises(ValidationError):
                modelo.objects.create(**{**documento, 'ejercicio':2027, 'version':'ORIGINAL',
                                         'autor':self.autor, **cambios})


class ReferenciaVistaTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.autor = get_user_model().objects.create_superuser('referencia-ui', password='fixture')
        cls.lector = get_user_model().objects.create_user('referencia-lector', password='fixture')
        from core.access import ROLE_LECTURA
        cls.lector.groups.add(Group.objects.get_or_create(name=ROLE_LECTURA)[0])
        cls.sin_permiso = get_user_model().objects.create_user('referencia-sin-permiso', password='fixture')

    def setUp(self):
        self.client.force_login(self.autor)

    def url(self, **filtros):
        from urllib.parse import urlencode
        self.assertIn('rentabilidad_referencia_presupuesto', get_resolver().reverse_dict,
                      'Falta la superficie de referencia presupuestaria')
        return reverse('rentabilidad_referencia_presupuesto')+'?'+urlencode(
            {'ejercicio':2027, 'mes':2, 'version':'ORIGINAL', **filtros})

    def modelo(self):
        return importlib.import_module('rentabilidad.models').ReferenciaPresupuestoRentabilidad

    def preview(self, client=None, **kwargs):
        return (client or self.client).post(self.url(**kwargs), {'accion':'previsualizar',
            'archivo':SimpleUploadedFile('privado.xlsx', libro_sintetico(), content_type='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')})

    def test_get_sin_escrituras_y_sin_seleccion_no_elige_ultima(self):
        url = self.url()
        with CaptureQueriesContext(connection) as consultas:
            response = self.client.get(url)
        self.assertEqual(response.status_code,200)
        self.assertFalse(any(q['sql'].lstrip().upper().startswith(('INSERT','UPDATE','DELETE')) for q in consultas))
        self.assertIsNone(response.context['referencia'])
        self.assertContains(response, 'Selecciona una referencia')

    def test_preview_no_crea_y_confirmar_es_idempotente_con_recibo(self):
        with CaptureQueriesContext(connection) as consultas:
            preview = self.preview()
        self.assertEqual(preview.status_code,200)
        self.assertFalse(any(q['sql'].lstrip().upper().startswith(('INSERT','UPDATE','DELETE')) for q in consultas))
        self.assertEqual(self.modelo().objects.count(),0)
        self.assertNotIn('privado.xlsx', preview.content.decode())
        token = preview.context['confirmar_form'].initial['token']
        data = {'accion':'confirmar', 'token':token, 'confirmar':'on'}
        a = self.client.post(self.url(), data, HTTP_ACCEPT='application/json')
        b = self.client.post(self.url(), data, HTTP_ACCEPT='application/json')
        self.assertEqual(a.status_code,200)
        self.assertEqual(b.status_code,200)
        self.assertEqual(self.modelo().objects.count(),1)
        self.assertEqual(a.json()['target'],'#referencia-recibo')
        self.assertIn('toast',a.json())
        self.assertNotIn('redirect',a.json())
        self.assertIn('sha256',a.json()['html'].lower())

    def test_confirmacion_explicita_firma_ambito_autor_y_expiracion(self):
        preview = self.preview()
        token = preview.context['confirmar_form'].initial['token']
        for filtros, valor, confirmado in [({},token+'x','on'), ({'mes':3},token,'on'),
                ({'version':'REVISADO'},token,'on'), ({'ejercicio':2028},token,'on'), ({},token,'')]:
            with self.subTest(filtros=filtros, confirmado=confirmado):
                r = self.client.post(self.url(**filtros), {'accion':'confirmar','token':valor,'confirmar':confirmado}, HTTP_ACCEPT='application/json')
                self.assertEqual(r.status_code,400)
                self.assertFalse(r.json()['ok'])
        otro = get_user_model().objects.create_superuser('otro-gestor', password='fixture')
        self.client.force_login(otro)
        self.assertEqual(self.client.post(self.url(), {'accion':'confirmar','token':token,'confirmar':'on'}).status_code,400)
        self.client.force_login(self.autor)
        with patch('django.core.signing.time.time', return_value=signing.time.time()+1900):
            self.assertEqual(self.client.post(self.url(), {'accion':'confirmar','token':token,'confirmar':'on'}).status_code,400)
        self.assertFalse(self.modelo().objects.exists())

    def test_seleccion_explicita_mismo_ejercicio_version_y_ningun_fallback(self):
        doc = servicio().leer_referencia(libro_sintetico(),ejercicio=2027)
        original = servicio().guardar_referencia(self.autor,ejercicio=2027,version='ORIGINAL',documento=doc)
        revisado = servicio().guardar_referencia(self.autor,ejercicio=2027,version='REVISADO',documento=doc)
        self.assertIsNone(self.client.get(self.url()).context['referencia'])
        self.assertEqual(self.client.get(self.url(referencia=original.pk)).context['referencia'].pk, original.pk)
        self.assertEqual(self.client.get(self.url(referencia=revisado.pk)).status_code,404)
        self.assertEqual(self.client.get(self.url(ejercicio=2028,referencia=original.pk)).status_code,404)
        self.assertEqual(self.client.get(self.url(version='REVISADO',referencia=revisado.pk)).status_code,200)

    def test_permisos_existentes_y_csrf_no_crean_referencias(self):
        self.client.force_login(self.lector)
        self.assertEqual(self.client.get(self.url()).status_code,200)
        self.assertEqual(self.preview().status_code,403)
        self.assertEqual(self.client.post(self.url(),{'accion':'confirmar'}).status_code,403)
        self.client.force_login(self.sin_permiso)
        self.assertEqual(self.client.get(self.url()).status_code,403)
        csrf = Client(enforce_csrf_checks=True)
        csrf.force_login(self.autor)
        # El handler CSRF compartido rechaza la captura y redirige al login.
        rechazo = self.preview(client=csrf)
        self.assertEqual(rechazo.status_code,302)
        self.assertEqual(rechazo.url,reverse('login'))
        self.assertFalse(self.modelo().objects.exists())

    def test_async_error_reintentable_conserva_entrada_y_fallback_fragmento(self):
        error = self.client.post(self.url(), {'accion':'previsualizar',
            'archivo':SimpleUploadedFile('erroneo.xlsx', b'no xlsx')}, HTTP_ACCEPT='application/json')
        self.assertEqual(error.status_code,400)
        self.assertIn('toast',error.json())
        self.assertNotIn('html',error.json())
        response = self.preview()
        self.assertContains(response, 'data-async-action')
        self.assertContains(response, 'data-capture-snapshot="true"')
        self.assertContains(response, '#referencia-resultado')
        self.assertContains(response, 'name="token"')

    def test_preview_zip_malformado_http400_no_crea_referencias(self):
        self.client.raise_request_exception = False
        for tipo in ['metodo_desconocido','deflate_corrupto']:
            with self.subTest(tipo=tipo):
                response = self.client.post(self.url(),{'accion':'previsualizar',
                    'archivo':SimpleUploadedFile('malformado.xlsx',zip_malformado(tipo))},HTTP_ACCEPT='application/json')
                self.assertEqual(response.status_code,400)
                self.assertFalse(response.json()['ok'])
                self.assertIn('toast',response.json())
                self.assertFalse(self.modelo().objects.exists())

    def test_fuente_con_cero_sin_erp_es_importe_fuente_y_no_delta_cero(self):
        response = self.preview()
        comparacion = response.context['comparacion']
        self.assertTrue(comparacion)
        for fila in comparacion:
            self.assertEqual(fila['fuente'], 0)
            self.assertIsNone(fila['erp'])
            self.assertIsNone(fila['diferencia'])
            self.assertTrue(fila['motivo'])
        self.assertContains(response, 'Otros centrales no equivale a Administración')
        self.assertContains(response, 'Equivalencia ERP pendiente')

    def test_enlace_gestion_precios_conserva_periodo_y_version(self):
        response = self.client.get(reverse('rentabilidad_gestion_precios')+'?ejercicio=2027&mes=2&version=REVISADO')
        self.assertContains(response, reverse('rentabilidad_referencia_presupuesto'))
        self.assertContains(response, 'version=REVISADO')

    def test_anual_once_centros_consultable_en_preview_y_referencia_conservada(self):
        preview = self.preview()
        doc = servicio().leer_referencia(libro_sintetico(),ejercicio=2027)
        referencia = servicio().guardar_referencia(self.autor,ejercicio=2027,version='ORIGINAL',documento=doc)
        consulta = self.client.get(self.url(referencia=referencia.pk))
        for response in [preview,consulta]:
            self.assertEqual(response.status_code,200)
            for centro in response.context['detalle']['anual']['centros']:
                self.assertContains(response,f'<caption>{centro["nombre"]} · Anual de origen · MXN</caption>',html=True)
                for fila in centro['filas']:
                    self.assertContains(response,fila['celda'])

    def test_metodos_y_token_excesivo_rechazados_sin_escrituras(self):
        for metodo in ['put','patch','delete']:
            self.assertEqual(getattr(self.client,metodo)(self.url()).status_code,405)
        response = self.client.post(self.url(),{'accion':'confirmar','confirmar':'on','token':'x'*240001}, HTTP_ACCEPT='application/json')
        self.assertEqual(response.status_code,400)
        self.assertFalse(self.modelo().objects.exists())

    def test_erp_cero_registrado_mismo_mes_version_conserva_universo_pendiente(self):
        from datetime import date
        from reportes.models import AreaPresupuesto, RubroPresupuesto, LineaPresupuestoMensual
        area,_ = AreaPresupuesto.objects.get_or_create(codigo='resultados',defaults={'nombre':'Resultados'})
        rubro = RubroPresupuesto.objects.create(area=area,concepto='Ingresos sintéticos',tipo='INGRESO')
        for periodo,version,monto in [(date(2027,2,1),'ORIGINAL',0),
                (date(2027,2,1),'REVISADO',999),(date(2027,1,1),'ORIGINAL',888)]:
            LineaPresupuestoMensual.objects.create(rubro=rubro,periodo=periodo,version=version,monto_presupuesto=monto)
        response = self.preview()
        ingresos = response.context['comparacion'][0]
        self.assertEqual(ingresos['erp'],D('0'))
        self.assertIsNone(ingresos['diferencia'])
        self.assertEqual(ingresos['estado'],'UNIVERSO_PENDIENTE')
        revisado = self.preview(version='REVISADO')
        self.assertEqual(revisado.context['comparacion'][0]['erp'],D('999'))
