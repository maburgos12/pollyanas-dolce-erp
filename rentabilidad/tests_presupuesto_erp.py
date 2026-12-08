from datetime import date
from decimal import Decimal

from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError
from django.test import TestCase
from django.urls import reverse

from reportes.models import AreaPresupuesto, RubroPresupuesto, LineaPresupuestoMensual
from .models import ReferenciaPresupuestoRentabilidad
from .services_presupuesto_erp import leer_base, guardar_base, digest, CONTRATO, PROPIETARIO


class PresupuestoERPTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.user = get_user_model().objects.create_superuser('base_erp', password='fixture')
        area = AreaPresupuesto.objects.create(codigo='base-erp', nombre='Base ERP')
        cls.lineas = []
        for naturaleza, monto in [('INGRESO', '100'), ('CONSUMO', '30'), ('OPERACION', '20')]:
            rubro = RubroPresupuesto.objects.create(area=area, concepto=naturaleza,
                metadata={'naturaleza_financiera': naturaleza})
            cls.lineas.append(LineaPresupuestoMensual.objects.create(rubro=rubro,
                periodo=date(2028, 2, 1), version='REVISADO', monto_presupuesto=monto))

    def base(self):
        return leer_base(ejercicio=2028, version='REVISADO')

    def guardar(self, contenido=None):
        return guardar_base(self.user, ejercicio=2028, version='REVISADO', esperado=digest(contenido or self.base()))

    def test_multiejercicio_sin_excel_idempotente_y_reales_no_alteran_base(self):
        ref = self.guardar()
        self.assertEqual(ref.contrato, CONTRATO)
        linea = self.lineas[0]
        linea.monto_real, linea.fuente_real = Decimal('95'), 'MANUAL:fixture'
        linea.save()
        self.assertEqual(self.guardar().pk, ref.pk)
        self.assertEqual(ref.contenido['ejercicio'], 2028)
        self.assertNotIn('hojas', ref.contenido)

    def test_cambio_importe_rechaza_vista_previa_y_no_sobrescribe(self):
        base = self.base()
        ref = self.guardar(base)
        linea = self.lineas[0]
        linea.monto_presupuesto = Decimal('101'); linea.save()
        with self.assertRaisesMessage(ValidationError, 'SOURCE_CHANGED'):
            self.guardar(base)
        nueva = self.guardar()
        self.assertNotEqual(nueva.pk, ref.pk)
        ref.refresh_from_db()
        self.assertEqual(ref.contenido['lineas'][0]['presupuesto'], '100.00')

    def test_no_permiso_no_conserva_base(self):
        from django.core.exceptions import PermissionDenied
        user = get_user_model().objects.create_user('solo_consulta')
        with self.assertRaises(PermissionDenied):
            guardar_base(user, ejercicio=2028, version='REVISADO', esperado=digest(self.base()))

    def test_modelo_rechaza_hash_y_formato_de_otra_fuente(self):
        with self.assertRaises(ValidationError):
            ReferenciaPresupuestoRentabilidad.objects.create(ejercicio=2028, version='REVISADO',
                contrato=CONTRATO, propietario=PROPIETARIO, sha256='0'*64, contenido=self.base(), autor=self.user)
        with self.assertRaises(ValidationError):
            ReferenciaPresupuestoRentabilidad.objects.create(ejercicio=2028, version='REVISADO',
                contrato='consolidado-2027-v1', propietario=PROPIETARIO,
                sha256=digest(self.base()), contenido=self.base(), autor=self.user)

    def test_cierre_detecta_reasignacion_aun_con_total_igual(self):
        from .services_cierre_nativo import preparar_cierre
        ref = self.guardar()
        revision = preparar_cierre(self.user, periodo=date(2028, 2, 1), referencia_id=ref.pk)
        self.assertTrue(all(c['aprobado'] for c in revision.contenido['controles']))
        # Un cambio dentro del mismo fondo no desaparece por conservar el total agregado.
        linea = self.lineas[2]
        nueva = RubroPresupuesto.objects.create(area=linea.rubro.area, concepto='Otro',
            metadata={'naturaleza_financiera': 'OPERACION'})
        linea.rubro = nueva; linea.save()
        otra = preparar_cierre(self.user, periodo=date(2028, 2, 1), referencia_id=ref.pk)
        self.assertIn('Los importes o naturalezas cambiaron respecto de la base ERP aprobada', otra.contenido['pendientes'])
        self.assertFalse(otra.contenido['completo'])

    def test_vista_prepara_cierre_nativo_con_confirmacion_explicita(self):
        self.client.force_login(self.user)
        url = reverse('rentabilidad_cierre_nativo') + '?periodo=2028-02&version=REVISADO'
        response = self.client.get(url)
        self.assertContains(response, 'Presupuesto del ERP')
        datos = dict(accion='preparar', periodo='2028-02', base_erp='on', version='REVISADO',
            base_digest=digest(self.base()))
        response = self.client.post(url, datos, HTTP_ACCEPT='application/json')
        self.assertEqual(response.status_code, 400)
        self.assertIn('confirma',response.json()['toast']['message'])
        self.assertTrue(response.json()['toast']['persistent'])
        self.assertEqual(ReferenciaPresupuestoRentabilidad.objects.count(), 0)
        response = self.client.post(url, {**datos, 'aprobar_base': 'on'}, HTTP_ACCEPT='application/json')
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.json()['ok'])
