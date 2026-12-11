import json
import tempfile
import unittest
import uuid
from unittest.mock import patch
from types import SimpleNamespace
from pathlib import Path
from openpyxl import Workbook
from scripts.local_excel_agent.reconcile import Reconciler, remote_books


class ReconcileTests(unittest.TestCase):
    def test_format_noise_counts_all_without_hiding_input_or_formula_evidence(self):
        job=self.start();receipt=self.reader.sessions[job['id']]
        for i in range(2500):self.reader.difference(receipt,'number_format','GENERAL',str(i),'local','native')
        self.reader.difference(receipt,'input','GENERAL','A1',2,3)
        self.assertEqual(receipt['counts']['number_format'],2500)
        self.assertEqual(receipt['omitted_samples']['number_format'],1500)
        self.assertEqual(len(receipt['differences']),1001)
        self.assertEqual(receipt['differences'][-1]['kind'],'input')
        saved=self.reader.write(receipt)
        evidence=(self.reader.root/saved['difference_file']).read_text().splitlines()
        self.assertEqual(len(evidence),2501)
        self.assertEqual(json.loads(evidence[-1])['kind'],'input')

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.books = remote_books(self.root)
        self.book = self.books[0]
        wb = Workbook(); ws = wb.active; ws.title = 'GENERAL'
        ws['A1'] = 2; ws['B1'] = '=A1+1'
        wb.save(self.book['local_path']); wb.close()
        self.reader = Reconciler(self.root / 'receipts', self.books)
        self.meta = dict(isDirty=False, autoSave=True, sheets=[dict(id='s1', name='GENERAL',
            visibility='Visible', row=0, col=0, rows=1, cols=2)], externalTargets=None)
        self.data = dict(sheet=0, row=0, col=0, values=[[2, 3]], formulas=[[2, '=A1+1']],
                         valueTypes=[['Double', 'Double']], numberFormat=[['General', 'General']])

    def start(self, **kw):
        return self.reader.start(dict(id=kw.get('id',str(uuid.uuid4())), workbook=self.book['url'], metadata=self.meta))

    def complete(self, data=None):
        job = self.start(); data = data or self.data
        for pass_ in [1, 2]:
            self.reader.block(job['id'], dict(pass_=pass_, index=0, data=data))
        return self.reader.finish(job['id'], dict(workbook=self.book['url'], metadata=self.meta, changed=False))

    def test_classifies_cache_separately_from_formula_and_input(self):
        r = self.complete()
        self.assertEqual(r['counts'], dict(input=0, formula=0, cached_result=1, number_format=0, sheet=0))
        self.assertFalse(r['fully_reconciled'])
        self.assertEqual(r['writes'], 0)
        self.assertEqual(r['differences'][0]['address'], 'B1')
        self.data['values'][0][0] = 4
        self.data['formulas'][0][0] = 4
        self.data['formulas'][0][1] = '=A1+2'
        r = self.complete()
        self.assertEqual(r['counts']['input'], 1)
        self.assertEqual(r['counts']['formula'], 1)

    def test_identity_rejects_local_copy_wrong_drive_and_same_name_elsewhere(self):
        for url in [Path(self.book['local_path']).as_uri(), self.book['url'].replace('34d24304b8d83f35','aaaaaaaaaaaaaaaa'),
                    self.book['url'].replace('Presupuesto%202027','Otro')]:
            with self.subTest(url=url), self.assertRaises(ValueError):
                self.reader.start(dict(id=str(uuid.uuid4()), workbook=url, metadata=self.meta))

    def test_gap_overlap_oversize_and_modified_second_pass_fail(self):
        job = self.start()
        for block in [dict(pass_=1,index=1,data=self.data), dict(pass_=2,index=0,data=self.data)]:
            with self.assertRaises(ValueError): self.reader.block(job['id'], block)
        self.reader.block(job['id'],dict(pass_=1,index=0,data=self.data))
        other = json.loads(json.dumps(self.data)); other['values'][0][0] = 999
        with self.assertRaises(ValueError): self.reader.block(job['id'],dict(pass_=2,index=0,data=other))
        with self.assertRaises(ValueError):
            self.reader.finish(job['id'],dict(workbook=self.book['url'],metadata=self.meta,changed=False))

    def test_local_hash_change_dirty_and_incomplete_do_not_complete(self):
        self.meta['isDirty'] = None
        with self.assertRaises(ValueError): self.start()
        self.meta['isDirty'] = False
        job = self.start()
        with self.assertRaises(ValueError):
            self.reader.finish(job['id'],dict(workbook=self.book['url'],metadata=self.meta,changed=False))
        with open(self.book['local_path'],'ab') as handle: handle.write(b'x')
        with self.assertRaises(ValueError):
            self.reader.block(job['id'],dict(pass_=1,index=0,data=self.data))

    def test_unchanged_receipt_and_restart_never_resume_memory_snapshot(self):
        job = self.start()
        with self.assertRaises(ValueError): self.start(id=job['id'])
        other = Reconciler(self.root / 'receipts', self.books)
        with self.assertRaises(ValueError): other.block(job['id'],dict(pass_=1,index=0,data=self.data))

    def test_minimal_qwen_review_has_no_cells_paths_or_urls_and_is_advisory(self):
        receipt=self.complete()
        def infer(*args,**kwargs):
            payload=json.loads(kwargs['input'])
            evidence=json.loads(payload['messages'][1]['content'])
            self.assertEqual(evidence,receipt['counts'])
            self.assertNotIn('B1',payload['messages'][1]['content'])
            return SimpleNamespace(returncode=0,stdout=json.dumps(dict(choices=[dict(message=dict(content=json.dumps(dict(summary='Hay resultados calculados diferentes; revisar sin sobrescribir.'))))])).encode())
        with patch('subprocess.run',side_effect=infer):
            reviewed=self.reader.review(receipt['id'])
        self.assertEqual(reviewed['local_review']['state'],'reviewed')
        self.assertTrue(reviewed['local_review']['advisory'])
        self.assertFalse(reviewed['fully_reconciled'])
        self.assertEqual(reviewed['writes'],0)
        with self.assertRaises(ValueError):self.reader.review(receipt['id'])

    def test_cells_outside_native_range_and_missing_sheets_are_reported(self):
        wb=Workbook(); ws=wb.active; ws.title='GENERAL'; ws['A1']=2; ws['C4']=42
        wb.create_sheet('Solo local')['A1']=99; wb.save(self.book['local_path']); wb.close()
        receipt=self.complete()
        locations={(x['sheet'],x['address']) for x in receipt['differences']}
        self.assertIn(('GENERAL','C4'),locations)
        self.assertIn(('Solo local','A1'),locations)

    def test_malformed_or_huge_matrices_and_changed_saved_state_rejected(self):
        job=self.start()
        bad=json.loads(json.dumps(self.data));bad['values']=[[2]]
        with self.assertRaises(ValueError):self.reader.block(job['id'],dict(pass_=1,index=0,data=bad))
        for pass_ in [1,2]:self.reader.block(job['id'],dict(pass_=pass_,index=0,data=self.data))
        for changed in [True,1]:
            with self.assertRaises(ValueError):self.reader.finish(job['id'],dict(workbook=self.book['url'],metadata=self.meta,changed=changed))
        self.meta['autoSave']=False
        with self.assertRaises(ValueError):self.reader.finish(job['id'],dict(workbook=self.book['url'],metadata=self.meta,changed=False))

    def test_array_anchor_and_remote_formatting_do_not_expand_local_grid(self):
        from openpyxl.worksheet.formula import ArrayFormula
        wb=Workbook();ws=wb.active;ws.title='GENERAL';ws['A1']=2
        ws['B1']=ArrayFormula(ref='B1:B2',text='=A1:A2+1')
        ws['XFD96'].number_format='0.00'
        wb.save(self.book['local_path']);wb.close()
        self.data['formulas'][0][1]='=A1:A2+1'
        r=self.complete()
        self.assertEqual(r['counts']['formula'],0)
        self.assertEqual(r['counts']['cached_result'],1)

    def test_unsaved_live_read_is_explicit_and_a_save_during_scan_invalidates_it(self):
        self.meta['isDirty']=True
        result=self.complete()
        self.assertTrue(result['live_unsaved'])
        self.assertFalse(result['fully_reconciled'])
        job=self.start()
        for pass_ in [1,2]:self.reader.block(job['id'],dict(pass_=pass_,index=0,data=self.data))
        self.meta['isDirty']=False
        with self.assertRaises(ValueError):self.reader.finish(job['id'],dict(workbook=self.book['url'],metadata=self.meta,changed=False))

if __name__ == '__main__': unittest.main()
