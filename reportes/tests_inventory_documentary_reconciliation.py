import base64
from copy import deepcopy
from datetime import date
from decimal import Decimal
import hashlib
import json
from types import SimpleNamespace as NS
from django.test import SimpleTestCase


def receipt(path, params, payload):
    wire=json.dumps(payload).encode()
    return {'path':path,'params':params,'status':200,'retrieved_at':'2026-12-03T23:00:00+00:00',
            'wire_base64':base64.b64encode(wire).decode(),'wire_sha256':hashlib.sha256(wire).hexdigest(),'payload':payload}


class DocumentaryReconciliationTests(SimpleTestCase):
    def setUp(self):
        self.case=NS(month=date(2026,11,1),branch=NS(external_id='11',name='EL TUNEL'),
                     product=NS(external_id='2',sku='0002',name='Pay de Queso Mediano'))
        self.movement={'FK_Movimiento':123,'Movimiento':'VENTA','Cantidad':1.0,'Cancelado':False,
                       'Fecha':'2026-12-01T20:44:12.563'}
        self.proof={'note_id':934927,'movement_id':123,
          'listing':receipt('/Ventas/getVentasByProducto',{'idProducto':'2','idSucursal':'11','fechaInicio':1796022000000,'fechaFin':1796022000000},
                            [{'PK_Sucursal':11,'PK_Nota':934927,'Folio':'NOTA-014657','Cancelada':False,'Fecha_hora':'2026-11-30T16:24:28'}]),
          'note_header':receipt('/Clientes/get_encabezado_nota/',{'id_nota':934927},
                               [{'Folio':14657,'FK_Sucursal':11,'Fecha_Hora':'2026-11-30T16:24:08'}]),
          'note_detail':receipt('/Clientes/get_detalle_nota/',{'id_nota':934927},
                               [{'Codigo':'0002','Cantidad':1.0,'Producto':'Pay de Queso Mediano'}]),
          'stock_header':receipt('/Stock/GetHeader',{'idMov':123},
                                {'Folio':'NOTA-14657','Sucursal':'EL TUNEL','Fecha':self.movement['Fecha']}),
          'stock_detail':receipt('/Stock/GetDetalle',{'idMov':123},
                                [{'Articulo':'Pay de Queso Mediano','Cantidad':1.0}])}

    def test_sale_crosses_cut_by_explicit_folio_not_numeric_note_pk(self):
        from reportes.services_inventory_documentary_reconciliation import sale_delta
        self.assertEqual(sale_delta(self.case,self.proof,self.movement),Decimal(1))

    def test_sale_rejects_other_branch_product_quantity_folio_and_tampered_wire(self):
        from reportes.services_inventory_documentary_reconciliation import sale_delta
        for key,field,value in [('note_header','FK_Sucursal',8),('note_header','Folio',14658),
                                ('note_detail','Codigo','0001'),('note_detail','Cantidad',2)]:
            proof=deepcopy(self.proof);row=proof[key]['payload'][0];row[field]=value
            proof[key]=receipt(proof[key]['path'],proof[key]['params'],proof[key]['payload'])
            with self.subTest(key=key,field=field),self.assertRaises(ValueError):sale_delta(self.case,proof,self.movement)
        proof=deepcopy(self.proof);proof['note_header']['payload'][0]['Folio']=1
        with self.assertRaises(ValueError):sale_delta(self.case,proof,self.movement)

    def test_no_cross_cut_no_explanation_and_no_utc_shift_heuristic(self):
        from reportes.services_inventory_documentary_reconciliation import sale_delta
        movement=dict(self.movement,Fecha='2026-11-30T23:00:00')
        proof=deepcopy(self.proof);proof['stock_header']=receipt('/Stock/GetHeader',{'idMov':123},
             {'Folio':'NOTA-14657','Sucursal':'EL TUNEL','Fecha':movement['Fecha']})
        with self.assertRaises(ValueError):sale_delta(self.case,proof,movement)

    def test_transfer_cut_preserves_original_local_date_and_utc_stock_date(self):
        from reportes.services_inventory_documentary_reconciliation import transfer_delta
        row=NS(origin_branch_id=3,destination_branch_id=7,received_at=__import__('datetime').datetime.fromisoformat('2026-11-01T08:00:51.680+00:00'),
               sent_at=None,raw_payload={'detail':{'FK_articulo':2,'isInsumo':False,'Recibido':3.0},
                'transfer':{'Cancelado':False,'isRecibido':True,'Sucursal_Provee':'CEDIS','Sucursal_Solicitante':'EL TUNEL','Fecha_recepcion':'2026-11-01T01:00:51.68','Fecha_envio':'2026-10-31T22:20:16.58','Fecha_registro':'2026-10-31T04:13:42.85'}})
        self.case.branch_id=7
        movement={'FK_Movimiento':321,'Movimiento':'ENTRADA POR TRANSFERENCIA','Cantidad':3.0,'Cancelado':False,'Fecha':'2026-11-01T01:00:51.683'}
        proof={'movement_id':321,'stock_header':receipt('/Stock/GetHeader',{'idMov':321},[
           {'Sucursal_origen':'CEDIS','Sucursal_destino':'EL TUNEL','Fecha_recepcion':'2026-11-01T01:00:51.68','Fecha_envio':'2026-10-31T22:20:16.58','Fecha_registro':'2026-10-31T04:13:42.85'}]),
          'stock_detail':receipt('/Stock/GetDetalle',{'idMov':321},[{'Articulo':'Pay de Queso Mediano','Cantidad':3.0}])}
        self.assertEqual(transfer_delta(self.case,proof,movement,[row]),Decimal(-3))
        row.raw_payload['detail']['isInsumo']=True
        with self.assertRaises(ValueError):transfer_delta(self.case,proof,movement,[row])

    def test_wrong_receipt_endpoint_status_or_identity_cannot_explain_a_sale(self):
        from reportes.services_inventory_documentary_reconciliation import sale_delta
        for field,value in [('path','/Other'),('status',500),('params',{'id_nota':123})]:
            proof=deepcopy(self.proof);proof['note_header'][field]=value
            with self.subTest(field=field),self.assertRaises(ValueError):sale_delta(self.case,proof,self.movement)

    def test_cancelled_note_does_not_explain_missing_sale(self):
        from reportes.services_inventory_documentary_reconciliation import sale_delta
        proof=deepcopy(self.proof);rows=proof['listing']['payload'];rows[0]['Cancelada']=True
        proof['listing']=receipt(proof['listing']['path'],proof['listing']['params'],rows)
        with self.assertRaises(ValueError):sale_delta(self.case,proof,self.movement)

    def test_wrong_listing_date_and_nan_quantity_fail_closed(self):
        from reportes.services_inventory_documentary_reconciliation import sale_delta
        proof=deepcopy(self.proof);params=dict(proof['listing']['params'],fechaInicio=1795935600000,fechaFin=1795935600000)
        proof['listing']=receipt(proof['listing']['path'],params,proof['listing']['payload'])
        with self.assertRaises(ValueError):sale_delta(self.case,proof,self.movement)
        proof=deepcopy(self.proof);lines=proof['note_detail']['payload'];lines[0]['Cantidad']='NaN'
        proof['note_detail']=receipt(proof['note_detail']['path'],proof['note_detail']['params'],lines)
        with self.assertRaises(ValueError):sale_delta(self.case,proof,self.movement)

    def test_stale_case_fingerprint_cannot_reuse_documentary_explanation(self):
        from reportes.services_inventory_documentary_reconciliation import verify, CONTRACT
        self.case.pk=1;self.case.calculation_fingerprint='current'
        with self.assertRaises(ValueError):
            verify(self.case,{'contract':CONTRACT,'case_id':1,'calculation_fingerprint':'old'})

    def test_aggregate_coincidence_cannot_substitute_an_explicit_folio(self):
        from reportes.services_inventory_documentary_reconciliation import sale_delta
        proof=deepcopy(self.proof);header=proof['stock_header']['payload'];header['Folio']='NOTA-14658'
        proof['stock_header']=receipt('/Stock/GetHeader',{'idMov':123},header)
        with self.assertRaises(ValueError):sale_delta(self.case,proof,self.movement)

    def test_ambiguous_transfer_header_does_not_select_a_convenient_source(self):
        from reportes.services_inventory_documentary_reconciliation import transfer_rows
        from unittest.mock import MagicMock, patch
        row=NS(origin_branch_id=3,destination_branch_id=7,transfer_external_id='100',raw_payload={'transfer':{
            'Fecha_registro':'2026-11-01T01:00:00','Fecha_envio':'2026-11-01T02:00:00','Fecha_recepcion':'2026-11-01T03:00:00'}})
        matches=MagicMock();matches.values_list.return_value.distinct.return_value=['100','200']
        with patch('reportes.services_inventory_documentary_reconciliation.PointTransferLine.objects.filter',side_effect=[[row],matches]):
            with self.assertRaises(ValueError):transfer_rows([1])


from django.test import TestCase
from unittest.mock import patch
from reportes.tests_inventory_audit_agent import InventoryAuditAgentFixtures


class DocumentaryRecordTests(InventoryAuditAgentFixtures, TestCase):
    def test_second_record_creates_no_event_and_never_changes_case_or_approval(self):
        from reportes.services_inventory_documentary_reconciliation import record
        from reportes.models import ProductInventoryAuditCase, ProductInventoryAuditEvent
        case=self.make_case()
        before=ProductInventoryAuditCase.objects.values().get(pk=case.pk)
        actor=NS(has_perm=lambda permission:True)
        # A real user is required for the audit record; permission is tested separately.
        from django.contrib.auth import get_user_model
        actor=get_user_model().objects.create_superuser(username='documentary-dg',password='test')
        packet={'fixture':'validated separately'}
        with patch('reportes.services_inventory_documentary_reconciliation.verify',return_value={'note':'Desfase documentado.'}):
            first,created=record(case.pk,packet,actor=actor)
            second,repeated=record(case.pk,packet,actor=actor)
        self.assertTrue(created);self.assertFalse(repeated);self.assertEqual(first.pk,second.pk)
        self.assertEqual(ProductInventoryAuditEvent.objects.filter(case=case).count(),1)
        self.assertFalse(first.metadata['automatic_approval'])
        self.assertEqual(before,ProductInventoryAuditCase.objects.values().get(pk=case.pk))

    def test_permission_denial_and_invalid_evidence_create_no_events(self):
        from django.core.exceptions import PermissionDenied
        from reportes.services_inventory_documentary_reconciliation import record
        from reportes.models import ProductInventoryAuditEvent
        case=self.make_case()
        with self.assertRaises(PermissionDenied):record(case.pk,{},actor=NS(has_perm=lambda p:False))
        with self.assertRaises(KeyError):record(case.pk,{},actor=NS(has_perm=lambda p:True))
        self.assertEqual(ProductInventoryAuditEvent.objects.count(),0)
