"""Physical PB-05 key spools and reference uniqueness, never native lifecycle."""
import importlib.util
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[2]


class MappingFixture(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec=importlib.util.spec_from_file_location('mapping_reference',ROOT/'benchmarks/mapping/reference.py')
        cls.reference=importlib.util.module_from_spec(spec);spec.loader.exec_module(cls.reference)
        cls.observations=[]

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_MAPPING_FIXTURE_OBSERVATIONS')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Keep mapping packets inside target')
            with path.open('x') as stream:json.dump({'scope':'PHYSICAL_KEY_SPOOL_NOT_NATIVE_LIFECYCLE_OR_RSS',
                'observations':cls.observations},stream,indent=2);stream.write('\n')

    def setUp(self):
        self.temporary=tempfile.TemporaryDirectory(prefix='mapping-reference-',dir=ROOT/'target')
        self.addCleanup(self.temporary.cleanup);self.parent=Path(self.temporary.name);self.sequence=0
        self.make()

    def make(self,count=100,variant='ORDERED',dimensions=None):
        self.sequence+=1;self.root=self.parent/f'case-{self.sequence}'
        self.generated=self.reference.create_case(self.root,count,variant,dimensions);self.case=self.generated['case']

    def call(self):
        result=self.reference.validate(self.root)
        self.observations.append({'test':self.id(),'input':self.case,'result':result})
        return result

    def write_case(self):
        (self.root/'case.json').write_text(json.dumps(self.case))

    def change_rows(self,raw):
        (self.root/'rows.bin').write_bytes(raw)
        self.case['rows_file'].update(sha256=hashlib.sha256(raw).hexdigest(),size_bytes=str(len(raw)))
        self.write_case()

    def test_final_row_duplicate_is_rejected_after_full_physical_validation_without_admission(self):
        self.make(10000,'LATE_DUPLICATE');result=self.call()
        self.assertEqual(result['status'],'REJECTED');self.assertEqual(result['error'],'MAPPING_DUPLICATE_KEY')
        self.assertEqual(result['duplicate_row_ordinal'],9999);self.assertEqual(result['first_row_ordinal'],0)
        self.assertEqual(result['key_rows_checked'],10000);self.assertEqual(result['unique_keys'],9999)
        self.assertEqual(result['spool_bytes_read'],80000)
        self.assertEqual(result['bytes_read'],80000+result['duplicate_lookup_bytes_read'])
        self.assertTrue(result['full_file_digest_verified']);self.assertFalse(result['dispatch_authorized'])

    def test_actual_million_rows_are_checked_with_bounded_index_not_a_declared_count(self):
        self.make(1000000);result=self.call()
        self.assertEqual((self.root/'rows.bin').stat().st_size,8000000)
        self.assertEqual(result['status'],'VALIDATED_REFERENCE_KEYS',result)
        self.assertEqual(result['key_rows_checked'],1000000);self.assertEqual(result['unique_keys'],1000000)
        self.assertEqual(result['spool_bytes_read'],8000000);self.assertEqual(result['bytes_read'],8000000)
        self.assertEqual(result['index_bytes'],125000);self.assertEqual(result['payload_buffer_bound_bytes'],65536)
        self.assertEqual(result['native_lifecycle'],'NOT_RUN');self.assertFalse(result['native_mapping_qualified'])
        self.assertFalse(result['rss_bound_proven']);self.assertFalse(result['performance_qualified'])

    def test_small_original_order_and_reverse_match_independent_set_oracle(self):
        for variant in ('ORDERED','REVERSED'):
            self.make(100,variant);raw=(self.root/'rows.bin').read_bytes();keys=[raw[index:index+8].decode() for index in range(0,len(raw),8)]
            expected=[f'k{index:07d}' for index in range(100)]
            self.assertEqual(keys,expected if variant=='ORDERED' else expected[::-1]);self.assertEqual(len(set(keys)),100)
            result=self.call();self.assertEqual(result['reference_key_count'],100);self.assertTrue(result['source_order_retained'])

    def test_empty_input_retains_a_real_empty_spool_and_zero_cardinality(self):
        for dimensions in (None,[0,1000000],[1000000,0]):
            self.make(0,'ORDERED' if dimensions is None else 'CROSS_PRODUCT',dimensions)
            self.assertTrue((self.root/'rows.bin').is_file());self.assertEqual((self.root/'rows.bin').stat().st_size,0)
            result=self.call();self.assertEqual(result['status'],'VALIDATED_REFERENCE_KEYS',result)
            self.assertEqual(result['reference_key_count'],0);self.assertEqual(result['bytes_read'],0)
            self.assertEqual(result['sha256'],hashlib.sha256(b'').hexdigest())

    def test_cross_product_bounds_are_checked_before_directory_or_row_materialization(self):
        root=self.parent/'oversized'
        for dimensions in ([1001,1000],[(1<<64)-1,2],[-1,2],[True,2],[1<<64,0]):
            with self.subTest(dimensions=dimensions),self.assertRaises(ValueError):self.reference.create_case(root,None,'CROSS_PRODUCT',dimensions)
            self.assertFalse(root.exists())
        self.make(100,'CROSS_PRODUCT',[10,10]);self.assertEqual(self.call()['reference_key_count'],100)

    def test_explicit_nonadjacent_duplicates_report_both_original_row_ordinals(self):
        self.make(4,'EXPLICIT_CONTROL');self.change_rows(b'k0000003k0000001k0000002k0000001')
        result=self.call();self.assertEqual(result['error'],'MAPPING_DUPLICATE_KEY')
        self.assertEqual(result['first_row_ordinal'],1);self.assertEqual(result['duplicate_row_ordinal'],3)
        self.assertEqual(result['duplicate_key'],'k0000001');self.assertEqual(result['key_rows_checked'],4)

    def test_rehashed_bad_keys_and_scenario_relabeling_do_not_satisfy_reference(self):
        for raw,code in ((b'x0000000','MAPPING_KEY_ENCODING'),(b'k1000000','MAPPING_KEY_DOMAIN'),(b'k0000009','MAPPING_SCENARIO_KEY_MISMATCH')):
            self.make(1);self.change_rows(raw);self.assertEqual(self.call()['error'],code)
        self.make(100,'REVERSED');self.case['variant']='ORDERED';self.write_case()
        self.assertEqual(self.call()['error'],'MAPPING_SCENARIO_KEY_MISMATCH')

    def test_wrong_sizes_digest_and_structural_count_fail_without_admission(self):
        for field,value,code in (('row_count','101','MAPPING_SIZE_BINDING'),('row_count','0100','MAPPING_COUNTER_FORMAT'),
            ('row_count','1000001','MAPPING_CARDINALITY_BOUND')):
            self.make();self.case[field]=value;self.write_case();self.assertEqual(self.call()['error'],code)
        self.make();self.case['rows_file']['sha256']='0'*64;self.write_case();self.assertEqual(self.call()['error'],'MAPPING_ROW_DIGEST_MISMATCH')
        self.make();(self.root/'rows.bin').write_bytes(b'k0000000');self.assertEqual(self.call()['error'],'MAPPING_ROW_FILE_SIZE')

    def test_case_byte_bound_duplicate_fields_and_path_substitution_reject(self):
        (self.root/'case.json').write_bytes(b' '*4097);self.assertEqual(self.call()['error'],'MAPPING_CASE_SIZE_BOUND')
        (self.root/'case.json').write_text('{"schema_version":1,"schema_version":1}')
        self.assertEqual(self.call()['error'],'MAPPING_DUPLICATE_JSON_FIELD')
        (self.root/'case.json').write_bytes(json.dumps(self.case).encode('utf-16'))
        self.assertEqual(self.call()['error'],'MAPPING_CASE_UTF8')
        self.case['rows_file']['path']='../outside';self.write_case();self.assertEqual(self.call()['error'],'MAPPING_ROW_REFERENCE')

    def test_unsafe_spool_aliases_fifo_and_fd_cleanup(self):
        before=set(os.listdir('/proc/self/fd'));path=self.root/'rows.bin';target=self.root/'retained.bin';path.rename(target)
        path.symlink_to(target.name);self.assertEqual(self.call()['status'],'REJECTED');path.unlink()
        os.link(target,path);self.assertEqual(self.call()['error'],'MAPPING_UNSAFE_FILE');path.unlink()
        os.mkfifo(path,0o600);self.assertEqual(self.call()['error'],'MAPPING_UNSAFE_FILE');path.unlink()
        path.mkdir();self.assertEqual(self.call()['error'],'MAPPING_UNSAFE_FILE');path.rmdir()
        self.assertEqual(before,set(os.listdir('/proc/self/fd')))

    def test_owned_cleanup_observes_absence_and_refuses_changed_spool(self):
        result=self.call();self.assertEqual(result['status'],'VALIDATED_REFERENCE_KEYS')
        cleanup=self.reference.cleanup_case(self.root,self.generated)
        self.assertTrue(cleanup['absence_observed']);self.assertFalse(self.root.exists())
        self.make();(self.root/'rows.bin').write_bytes(b'changed')
        with self.assertRaisesRegex(ValueError,'MAPPING_CLEANUP_IDENTITY_CHANGED'):self.reference.cleanup_case(self.root,self.generated)
        self.assertEqual((self.root/'rows.bin').read_bytes(),b'changed');self.assertTrue((self.root/'case.json').exists())

    def test_source_bound_definition_retains_scope_and_native_not_run(self):
        spec=importlib.util.spec_from_file_location('mapping_preparation',ROOT/'tools/prepare_mapping_fixture.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);value=module.manifest()
        self.assertEqual(json.loads((ROOT/'benchmarks/fixtures/mapping-v1.json').read_text()),value)
        self.assertEqual(value['definition']['maximum_rows'],'1000000');self.assertEqual(value['definition']['native_lifecycle'],'NOT_RUN')
        self.assertFalse(value['native_mapping_qualified']);self.assertFalse(value['performance_qualified'])


if __name__=='__main__':unittest.main()
