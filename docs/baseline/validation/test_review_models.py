"""E0 reference predicates and counterexamples, not implementation qualification."""
import copy,itertools,json,sqlite3,unittest
from pathlib import Path
import reference_codec as rc
import review_models as rm
ROOT=Path(__file__).resolve().parents[1]
class WorkerSemanticBoundaries(unittest.TestCase):
    @classmethod
    def setUpClass(cls):cls.catalog=json.loads((ROOT/'schemas/message-payload-contracts.json').read_text())['messages']
    def test_all_twelve_messages_accept_only_declared_sender(self):
        self.assertEqual(len(self.catalog),12)
        for kind,c in self.catalog.items():
            p={'tag':'map','entries':{k:rm.type_fixture(t) for k,t in c['field_types'].items()}}
            self.assertTrue(rm.validate_payload(kind,c['sender'],p,self.catalog))
            self.assertFalse(rm.validate_payload(kind,'PARENT' if c['sender']=='WORKER' else 'WORKER',p,self.catalog))
    def test_missing_extra_wrong_tag_and_unknown_message_reject(self):
        kind='ACCEPT';p={'tag':'map','entries':{k:rm.type_fixture(t) for k,t in self.catalog[kind]['field_types'].items()}}
        for mode in ['missing','extra','wrong']:
            bad=copy.deepcopy(p)
            if mode=='missing':del bad['entries']['profile_id']
            elif mode=='extra':bad['entries']['extra']={'tag':'null'}
            else:bad['entries']['selected_minor']={'tag':'text','value':'1'}
            self.assertFalse(rm.validate_payload(kind,'PARENT',bad,self.catalog))
        self.assertFalse(rm.validate_payload('UNKNOWN','PARENT',p,self.catalog))
    def test_u64_overflow_and_negative_reject(self):
        for x in [-1,2**64]:self.assertFalse(rm.matches_type({'tag':'int','decimal':str(x)},'uint'))
        self.assertTrue(rm.matches_type({'tag':'int','decimal':str(2**64-1)},'uint'))
    def test_wrong_id_domain_reject(self):
        self.assertFalse(rm.matches_type({'tag':'text','value':'plan:sha256:'+'0'*64},'id:profile'))
    def test_nullable_id_is_not_empty_string(self):
        self.assertTrue(rm.matches_type({'tag':'null'},'nullable_id'))
        self.assertFalse(rm.matches_type({'tag':'text','value':''},'nullable_id'))
class AsOfProjection(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:');self.db.executescript((ROOT/'schemas/read-model-candidate.sql').read_text())
    def tearDown(self):self.db.close()
    def write(self,key,seq,body,deleted=False):rm.write_projection(self.db,key,seq,body,deleted)
    def read(self,cut,after='',limit=100):return rm.read_projection(self.db,cut,after,limit)
    def test_overwritten_value_survives_old_cut(self):
        self.write('a',1,b'old');self.write('a',3,b'new')
        self.assertEqual(self.read(1),[('a',b'old')]);self.assertEqual(self.read(3),[('a',b'new')])
    def test_latest_row_filter_counterexample(self):
        self.write('a',1,b'old');self.write('a',3,b'new')
        naive=self.db.execute('SELECT entity_key,body FROM read_projection_versions WHERE valid_to IS NULL AND valid_from<=1').fetchall()
        self.assertEqual(naive,[]);self.assertEqual(self.read(1),[('a',b'old')])
    def test_delete_resurrection_and_keyset_cut(self):
        self.write('a',1,b'old');self.write('b',2,b'b');self.write('a',3,b'',True);self.write('a',4,b'again')
        self.assertEqual(self.read(3),[('b',b'b')]);self.assertEqual(self.read(2,'a',1),[('b',b'b')]);self.assertEqual(self.read(4)[0],('a',b'again'))
    def test_idempotent_write_and_conflicting_sequence(self):
        self.write('a',1,b'a');self.write('a',1,b'a')
        with self.assertRaises(ValueError):self.write('a',1,b'changed')
        with self.assertRaises(ValueError):self.write('a',0,b'stale')
        self.assertEqual(self.read(1),[('a',b'a')])
    def test_failed_update_rolls_back_closed_interval(self):
        self.write('a',1,b'old')
        with self.assertRaises(RuntimeError):rm.write_projection(self.db,'a',2,b'new',False,fail_after_close=True)
        self.assertEqual(self.read(5),[('a',b'old')])
    def test_overflow_and_fractional_cut_reject(self):
        for bad in [0.5,-1,2**63]:
            with self.assertRaises(ValueError):self.read(bad)
class ObservationSemantics(unittest.TestCase):
    def test_occurrence_identity_not_payload_identity(self):
        book=rm.ReceiptBook();self.assertEqual(book.ingest(('source','v1',0),'digest'), 'NEW')
        self.assertEqual(book.ingest(('source','v1',0),'digest'),'DUPLICATE')
        self.assertEqual(book.ingest(('source','v2',0),'digest'),'NEW');self.assertEqual(len(book.receipts),2)
        with self.assertRaises(ValueError):book.ingest(('source','v1',0),'other')
    def test_facet_replacement_not_deep_merge_and_order_independent(self):
        updates=[('run','facet',1,{'old':1,'keep':1}),('run','facet',2,{'keep':2})]
        for order in itertools.permutations(updates):self.assertEqual(rm.project_facets(order),{('run','facet'):{'keep':2}})
    def test_same_order_conflict_retained_as_conflict(self):
        with self.assertRaises(ValueError):rm.project_facets([('run','facet',1,{'x':1}),('run','facet',1,{'x':2})])
    def test_missing_order_is_not_inferred_from_arrival(self):
        with self.assertRaises(ValueError):rm.project_facets([('run','facet',None,{'x':1})])
class ResultAndMeasurement(unittest.TestCase):
    def test_complete_result_record_id_and_inline_size(self):
        f=json.loads((ROOT/'examples/result-record.valid.json').read_text())
        self.assertEqual(f['record_id'],rc.content_id('result',f['payload']))
        self.assertEqual(int(f['payload']['byte_count']),len(rc.canonical(f['payload']['value'])))
    def test_result_codec_and_value_change_identity_not_self_id(self):
        f=json.loads((ROOT/'examples/result-record.valid.json').read_text());original=f['record_id']
        f['record_id']='result:sha256:'+'f'*64;self.assertEqual(rc.content_id('result',f['payload']),original)
        f['payload']['codec_version']='2';self.assertNotEqual(rc.content_id('result',f['payload']),original)
    def test_exact_binomial_quantile_upper_rank(self):
        self.assertLess(rm.quantile_rank_coverage(200,0.95,195),0.95)
        self.assertGreaterEqual(rm.quantile_rank_coverage(200,0.95,196),0.95)
        self.assertEqual(rm.quantile_upper_rank(200,0.95,0.95),196)
    def test_empty_or_insufficient_confirmation_reject(self):
        with self.assertRaises(ValueError):rm.quantile_upper_rank(0,.95,.95)
        with self.assertRaises(ValueError):rm.quantile_upper_rank(1,.95,.95)
    def test_all_operational_limit_names_have_required_schema_and_fixture(self):
        limits={x['name'] for x in json.loads((ROOT/'supporting/limit_catalog.json').read_text())['parameters']}
        s=json.loads((ROOT/'schemas/operational-profile.schema.json').read_text());f=json.loads((ROOT/'examples/operational-profile.fixture.json').read_text())
        self.assertEqual(limits,set(s['properties']['limits']['required']));self.assertEqual(limits,set(f['limits']))
        self.assertTrue(all(rm.uint_text(v) for k,v in f['limits'].items() if k!='external_resource_units'))
        self.assertIsInstance(f['limits']['external_resource_units'],dict)
        self.assertTrue(all(rm.uint_text(v) for v in f['limits']['external_resource_units'].values()))
if __name__=='__main__':unittest.main()
