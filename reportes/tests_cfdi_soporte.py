from datetime import date, datetime
from decimal import Decimal

from django.contrib.auth import get_user_model
from django.core.exceptions import PermissionDenied, ValidationError
from django.test import Client, TestCase
from django.urls import reverse
from django.utils import timezone

from core.models import AuditLog, Sucursal
from pos_bridge.models import PointBranch, PointDailySale, PointProduct
from rentabilidad.services_resultado import registros_del_mes
from .models import ProductoReventaCostoHistoricoMensual
from sat_client.models import CfdiDescargado
from .models import CategoriaGasto, CentroCosto, GastoOperativoMensual
from .services_gastos_compromisos import validar_cfdi_soporte, vincular_cfdi_soporte
from .services_rentabilidad_gastos import leer_gastos_mensuales


class CfdiSoporteTests(TestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_superuser('soportes', password='test-only')
        branch = Sucursal.objects.create(codigo='SOP', nombre='Soportes')
        center = CentroCosto.objects.create(codigo='SOP', nombre='Soportes', tipo='SUCURSAL_VENTA', sucursal=branch)
        category = CategoriaGasto.objects.create(codigo='RENTA', nombre='Renta', capa_objetivo='SUCURSAL')
        self.gasto = GastoOperativoMensual.objects.create(periodo=date(2026, 10, 1), centro_costo=center, categoria_gasto=category, monto=100)
        self.cfdi = CfdiDescargado.objects.create(uuid='11111111-1111-1111-1111-111111111111', rfc_emisor='AAA010101AAA', rfc_receptor='BBB010101BBB', subtotal=100, total=100, moneda='MXN', tipo_comprobante='I', tipo_cfdi='recibido', fecha_emision=timezone.now(), estatus='vigente', xml_raw='''<cfdi:Comprobante xmlns:cfdi="http://www.sat.gob.mx/cfd/4" Total="100.00" Moneda="MXN" TipoDeComprobante="I"><cfdi:Emisor Rfc="AAA010101AAA"/><cfdi:Receptor Rfc="BBB010101BBB"/><cfdi:Complemento><t:TimbreFiscalDigital xmlns:t="http://www.sat.gob.mx/TimbreFiscalDigital" UUID="11111111-1111-1111-1111-111111111111"/></cfdi:Complemento></cfdi:Comprobante>''')

    def vincular(self):
        return vincular_cfdi_soporte(self.gasto, self.cfdi, usuario=self.user, motivo='Proveedor, concepto y cobertura contrastados con el documento fuente.')

    def test_vinculo_unico_auditado_y_cancelacion_invalida_lector(self):
        self.vincular(); self.vincular()
        self.assertEqual(AuditLog.objects.filter(model='reportes.GastoOperativoMensual').count(), 1)
        self.gasto.refresh_from_db()
        self.assertEqual(self.gasto.monto, Decimal('100'))
        rows = leer_gastos_mensuales(self.gasto.periodo)['filas']
        self.assertEqual(rows[0]['estado'], 'COMPLETO')
        self.assertIn(self.cfdi.uuid, rows[0]['referencia_soporte'])
        self.cfdi.estatus = 'cancelado'; self.cfdi.save(update_fields=['estatus'])
        self.assertEqual(leer_gastos_mensuales(self.gasto.periodo)['filas'][0]['estado'], 'PARCIAL')

    def test_rechaza_xml_incongruente_y_cfdi_no_aplicable(self):
        for field, value in [('estatus', 'cancelado'), ('total', Decimal('99')), ('moneda', 'USD'), ('tipo_cfdi', 'emitido'), ('tipo_comprobante', 'P'), ('xml_raw', ''), ('xml_raw', '<broken'), ('xml_raw', '<!DOCTYPE x><x/>'), ('uuid', 'otro'), ('rfc_emisor', 'OTRO')]:
            original = getattr(self.cfdi, field)
            with self.subTest(field=field, value=value):
                setattr(self.cfdi, field, value)
                with self.assertRaises(ValidationError):
                    validar_cfdi_soporte(self.gasto, self.cfdi)
                setattr(self.cfdi, field, original)

    def test_no_duplica_comprobante_ni_permite_actor_sin_gestion(self):
        user = get_user_model().objects.create_user('sin-gestion')
        with self.assertRaises(PermissionDenied):
            vincular_cfdi_soporte(self.gasto, self.cfdi, usuario=user, motivo='Revisión')
        self.vincular()
        self.gasto.pk = None; self.gasto.periodo = date(2026, 11, 1); self.gasto.cfdi_soporte = None; self.gasto.save()
        with self.assertRaises(ValidationError):
            self.vincular()

    def reemplazo(self, *, relacion="04", uuid_anterior=None, emisor=None):
        nuevo_uuid = '22222222-2222-2222-2222-222222222222'
        uuid_anterior = uuid_anterior or self.cfdi.uuid
        emisor = emisor or self.cfdi.rfc_emisor
        xml = self.cfdi.xml_raw.replace(self.cfdi.uuid, nuevo_uuid)
        xml = xml.replace(self.cfdi.rfc_emisor, emisor).replace(
            '<cfdi:Emisor',
            f'<cfdi:CfdiRelacionados TipoRelacion="{relacion}">'
            f'<cfdi:CfdiRelacionado UUID="{uuid_anterior}"/>'
            '</cfdi:CfdiRelacionados><cfdi:Emisor',
        )
        return CfdiDescargado.objects.create(
            uuid=nuevo_uuid, rfc_emisor=emisor, rfc_receptor=self.cfdi.rfc_receptor,
            subtotal=100, total=100, moneda='MXN', tipo_comprobante='I', tipo_cfdi='recibido',
            fecha_emision=timezone.make_aware(datetime(2026, 12, 5)), xml_raw=xml,
        )

    def sustituir(self, nuevo, **kwargs):
        return vincular_cfdi_soporte(
            self.gasto, nuevo, usuario=self.user, motivo='Sustitución del mismo servicio.',
            **kwargs,
        )

    def test_sustitucion_conserva_importe_mes_resultado_y_auditoria_al_reintentar(self):
        octubre, noviembre, diciembre = (date(2026, mes, 1) for mes in (10, 11, 12))
        sucursal = self.gasto.centro_costo.sucursal
        branch = PointBranch.objects.create(external_id='SOP', name='Soportes', erp_branch=sucursal)
        producto = PointProduct.objects.create(external_id='SOP', sku='SOP', name='Prueba')
        for mes in (octubre, noviembre, diciembre):
            PointDailySale.objects.create(
                branch=branch, product=producto, sale_date=mes, quantity=1,
                gross_amount=500, tax_amount=0, discount_amount=0, net_amount=500, total_amount=500,
            )
            ProductoReventaCostoHistoricoMensual.objects.create(
                periodo=mes, producto_point=producto, costo_promedio=50, source_date=mes,
            )
        self.vincular()
        anterior_id = self.cfdi.pk

        def resultado():
            return {mes: registros_del_mes(mes)[0].utilidad_operativa
                    for mes in (octubre, noviembre, diciembre)}

        antes = resultado()
        self.assertEqual(antes, {octubre: Decimal('350'), noviembre: Decimal('450'), diciembre: Decimal('450')})
        nuevo = self.reemplazo()
        self.cfdi.estatus = 'cancelado'
        self.cfdi.save(update_fields=['estatus'])
        self.assertEqual(leer_gastos_mensuales(octubre)['filas'][0]['estado'], 'PARCIAL')
        url = reverse('reportes:gastos_operativos_sustituir_cfdi', args=[self.gasto.pk])
        tabla = reverse('reportes:gastos_operativos_importar')
        destino = f'{tabla}?manual_periodo=2026-10#gasto-{self.gasto.pk}'
        self.client.force_login(self.user)
        pantalla = self.client.get(tabla, {'manual_periodo': '2026-10'})
        self.assertContains(pantalla, url)
        self.assertContains(pantalla, self.cfdi.uuid)
        datos = {'cfdi_uuid': nuevo.uuid, 'sustituye_id': anterior_id, 'motivo': 'Mismo servicio confirmado.'}
        response = self.client.post(url, datos, HTTP_ACCEPT='application/json')
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.json()['ok'])
        self.assertEqual(response.json()['redirect'], destino)
        reintento = self.client.post(url, datos)
        self.assertRedirects(reintento, destino, fetch_redirect_response=False)
        self.assertNotContains(self.client.get(tabla, {'manual_periodo': '2026-10'}), url)
        self.gasto.refresh_from_db()
        self.assertEqual((self.gasto.cfdi_soporte_id, self.gasto.monto, self.gasto.periodo),
                         (nuevo.pk, Decimal('100'), octubre))
        self.assertEqual(GastoOperativoMensual.objects.count(), 1)
        fila, = leer_gastos_mensuales(octubre)['filas']
        self.assertEqual((fila['estado'], fila['monto_mensual']), ('COMPLETO', Decimal('100')))
        self.assertIn(nuevo.uuid, fila['referencia_soporte'])
        self.assertFalse(leer_gastos_mensuales(diciembre)['filas'])
        self.assertEqual(resultado(), antes)
        cambios = AuditLog.objects.filter(model='reportes.GastoOperativoMensual').order_by('pk')
        self.assertEqual(cambios.count(), 2)
        payload = cambios.last().payload
        self.assertEqual(payload['antes'], {'cfdi_soporte_id': anterior_id, 'uuid': self.cfdi.uuid})
        self.assertEqual(payload['despues'], {'cfdi_soporte_id': nuevo.pk})

    def test_captura_rechaza_usuario_sin_gestion_csrf_y_datos_invalidos(self):
        self.vincular()
        original = self.cfdi.pk
        self.cfdi.estatus = 'cancelado'
        self.cfdi.save(update_fields=['estatus'])
        nuevo = self.reemplazo()
        url = reverse('reportes:gastos_operativos_sustituir_cfdi', args=[self.gasto.pk])
        datos = {'cfdi_uuid': nuevo.uuid, 'sustituye_id': original, 'motivo': 'Mismo servicio confirmado.'}
        lector = get_user_model().objects.create_user('lector-cfdi')
        self.client.force_login(lector)
        self.assertEqual(self.client.post(url, datos).status_code, 403)

        csrf = Client(enforce_csrf_checks=True)
        csrf.force_login(self.user)
        sin_token = csrf.post(url, datos)
        self.assertRedirects(sin_token, reverse("login"), fetch_redirect_response=False)
        self.gasto.refresh_from_db()
        self.assertEqual(self.gasto.cfdi_soporte_id, original)
        self.client.force_login(self.user)
        self.assertEqual(self.client.get(url).status_code, 405)
        for fallo in ({'cfdi_uuid': 'invalido'}, {'sustituye_id': nuevo.pk}, {'motivo': ' '}):
            with self.subTest(fallo=fallo):
                respuesta = self.client.post(url, {**datos, **fallo}, HTTP_ACCEPT='application/json')
                self.assertIn(respuesta.status_code, (400, 409))
                self.assertFalse(respuesta.json()['ok'])
        self.gasto.refresh_from_db()
        self.assertEqual(self.gasto.cfdi_soporte_id, original)
        self.assertEqual(GastoOperativoMensual.objects.count(), 1)
        self.assertEqual(AuditLog.objects.filter(model='reportes.GastoOperativoMensual').count(), 1)

    def test_sustitucion_exige_conciliacion_explicita_y_cancelacion(self):
        self.vincular()
        nuevo = self.reemplazo()
        with self.assertRaises(ValidationError):
            self.sustituir(nuevo)
        with self.assertRaisesMessage(ValidationError, 'debe estar cancelado'):
            self.sustituir(nuevo, sustituye_id=self.cfdi.pk)

    def test_sustitucion_rechaza_relacion_incorrecta_y_nuevo_cfdi_ya_usado(self):
        self.vincular()
        self.cfdi.estatus = 'cancelado'
        self.cfdi.save(update_fields=['estatus'])
        nuevo = self.reemplazo(relacion='01')
        with self.assertRaisesMessage(ValidationError, 'única relación 04'):
            self.sustituir(nuevo, sustituye_id=self.cfdi.pk)
        nuevo.xml_raw = nuevo.xml_raw.replace('TipoRelacion="01"', 'TipoRelacion="04"')
        nuevo.save(update_fields=['xml_raw'])
        otro_gasto = GastoOperativoMensual.objects.create(
            periodo=date(2026, 12, 1), centro_costo=self.gasto.centro_costo,
            categoria_gasto=self.gasto.categoria_gasto, monto=100,
        )
        vincular_cfdi_soporte(otro_gasto, nuevo, usuario=self.user, motivo='Prueba de exclusividad.')
        with self.assertRaisesMessage(ValidationError, 'ya respalda otro gasto'):
            self.sustituir(nuevo, sustituye_id=self.cfdi.pk)
        self.gasto.refresh_from_db()
        self.assertEqual(self.gasto.cfdi_soporte_id, self.cfdi.pk)

    def test_texto_en_campo_archivo_no_demuestra_soporte(self):
        self.gasto.archivo_soporte = 'Excel octubre - revisado por administración'
        self.gasto.save(update_fields=['archivo_soporte'])
        self.assertEqual(leer_gastos_mensuales(self.gasto.periodo)['filas'][0]['estado'], 'PARCIAL')
