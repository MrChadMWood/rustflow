"""Synthetic real ZIP inventory is never a native product distribution receipt."""
import importlib.util
import hashlib
import io
import json
import os
from pathlib import Path
import stat
import struct
import tempfile
import unittest
import zipfile
import zlib

ROOT=Path(__file__).resolve().parents[2]


class DistributionFixture(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec=importlib.util.spec_from_file_location('distribution_reference',ROOT/'benchmarks/distribution/reference.py')
        cls.reference=importlib.util.module_from_spec(spec);spec.loader.exec_module(cls.reference)
        cls.observations=[]

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_DISTRIBUTION_FIXTURE_OBSERVATIONS')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Keep archive packets inside target')
            with path.open('x') as stream:json.dump({'scope':'SYNTHETIC_REAL_ZIP_ACCOUNTING_NOT_PRODUCT_DISTRIBUTION',
                'observations':cls.observations},stream,indent=2);stream.write('\n')

    def setUp(self):
        self.temporary=tempfile.TemporaryDirectory(prefix='distribution-reference-',dir=ROOT/'target')
        self.addCleanup(self.temporary.cleanup);self.parent=Path(self.temporary.name);self.sequence=0
        self.make()

    def make(self,variant='NATIVE_SDK',selected=None):
        self.sequence+=1;self.root=self.parent/f'case-{self.sequence}'
        self.generated=self.reference.create_case(self.root,variant,selected);self.case=self.generated['case']

    def call(self):
        result=self.reference.verify(self.root,document_fixture=True)
        self.observations.append({'test':self.id(),'input':self.case,'result':result})
        return result

    def write_case(self):
        (self.root/'case.json').write_bytes(self.reference.canonical(self.case))

    def change_archive(self,raw):
        (self.root/'package.zip').write_bytes(raw)
        self.case['archive'].update(sha256=hashlib.sha256(raw).hexdigest(),size_bytes=str(len(raw)));self.write_case()

    def test_omitting_sdk_from_both_archive_and_inventory_cannot_buy_a_smaller_result(self):
        components=[value for value in self.reference.components('NATIVE_SDK') if value['role']!='SDK']
        self.make('NATIVE_SDK',components);result=self.call()
        self.assertEqual(result['status'],'REJECTED');self.assertEqual(result['error'],'DISTRIBUTION_MISSING_REQUIRED_COMPONENT')
        self.assertFalse(result['product_distribution_qualified'])

    def test_both_real_archive_variants_account_all_compressed_decoded_and_overhead_bytes(self):
        for variant in self.reference.VARIANTS:
            self.make(variant);result=self.call();self.assertEqual(result['status'],'VERIFIED_REFERENCE_INVENTORY',result)
            with zipfile.ZipFile(self.root/'package.zip') as archive:
                decoded=sum(len(archive.read(info)) for info in archive.infolist())
                compressed=sum(info.compress_size for info in archive.infolist())
            self.assertEqual(result['encoded_archive_bytes'],(self.root/'package.zip').stat().st_size)
            self.assertEqual(result['archive_bytes_hashed'],result['encoded_archive_bytes'])
            self.assertEqual(result['member_bytes_decoded'],decoded);self.assertEqual(result['compressed_member_bytes'],compressed)
            self.assertEqual(result['zip_overhead_bytes']+compressed,result['encoded_archive_bytes'])
            self.assertEqual(len(result['members']),len(self.case['files']))
            for flag in ('product_distribution_qualified','sdk_install_qualified','browser_functionality_qualified','license_approved','performance_qualified'):
                self.assertFalse(result[flag])
            self.assertFalse((self.root/'native').exists(),'Verifier must not extract members')

    def test_missing_offline_browser_script_cannot_be_hidden_in_web_variant(self):
        components=[value for value in self.reference.components('NATIVE_SDK_WEB') if value['role']!='WEB_SCRIPT']
        self.make('NATIVE_SDK_WEB',components);self.assertEqual(self.call()['error'],'DISTRIBUTION_MISSING_REQUIRED_COMPONENT')

    def test_browser_contract_is_mandatory_strict_boolean_and_no_runtime_node(self):
        for key,value in (('browser_capability_required',False),('browser_capability_required',1),('runtime_node_required',True),('offline_assets_required',False)):
            components=self.reference.components('NATIVE_SDK')
            for component in components:
                if component['role']=='CAPABILITIES':
                    metadata=json.loads(component['data']);metadata[key]=value;component['data']=self.reference.canonical(metadata)
            self.make('NATIVE_SDK',components);self.assertEqual(self.call()['error'],'DISTRIBUTION_BROWSER_CONTRACT')

    def test_synthetic_payload_cannot_claim_a_real_product_build_or_confirmation(self):
        components=self.reference.components('NATIVE_SDK')
        for component in components:
            if component['role']=='BUILD_MANIFEST':component['data']=b'{"purpose":"DOCUMENT_REFERENCE","synthetic":true,"native_product_build":"QUALIFIED"}'
        self.make('NATIVE_SDK',components);self.assertEqual(self.call()['error'],'DISTRIBUTION_BUILD_REFERENCE_SCOPE')
        self.case['purpose']='CONFIRMATION';self.write_case();self.assertEqual(self.call()['error'],'DISTRIBUTION_REFERENCE_SCOPE')
        with self.assertRaisesRegex(ValueError,'DISTRIBUTION_REFERENCE_MODE_REQUIRED'):self.reference.verify(self.root)

    def test_wrong_member_digest_is_rejected_after_actual_decode(self):
        self.case['files'][0]['sha256']='0'*64;self.write_case();result=self.call()
        self.assertEqual(result['error'],'DISTRIBUTION_MEMBER_DIGEST_MISMATCH');self.assertGreater(result['member_bytes_decoded'],0)

    def test_outer_archive_size_or_digest_cannot_be_forged(self):
        self.case['archive']['sha256']='0'*64;self.write_case();result=self.call()
        self.assertEqual(result['error'],'DISTRIBUTION_ARCHIVE_DIGEST_MISMATCH');self.assertEqual(result['member_bytes_decoded'],0)
        self.case['archive']['size_bytes']='1';self.write_case();self.assertEqual(self.call()['error'],'DISTRIBUTION_ARCHIVE_SIZE_MISMATCH')

    def test_traversal_case_collisions_and_unselected_extra_members_reject(self):
        for path,code in (('../escape','DISTRIBUTION_MEMBER_NAME'),('sdk/../escape','DISTRIBUTION_MEMBER_NAME')):
            values=self.reference.components('NATIVE_SDK');values[0]['path']=path
            self.make('NATIVE_SDK',values);self.assertEqual(self.call()['error'],code)
        values=self.reference.components('NATIVE_SDK');values.append(dict(values[1],path='SDK/api.payload'))
        self.make('NATIVE_SDK',values);self.assertEqual(self.call()['error'],'DISTRIBUTION_DUPLICATE_MEMBER')
        self.make();raw=io.BytesIO((self.root/'package.zip').read_bytes())
        with zipfile.ZipFile(raw,'a') as archive:archive.writestr('extra/undeclared.payload',b'not selected')
        self.change_archive(raw.getvalue());self.assertEqual(self.call()['error'],'DISTRIBUTION_MEMBER_SET_MISMATCH')

    def test_central_directory_count_and_local_header_corruption_reject_before_decode(self):
        raw=bytearray((self.root/'package.zip').read_bytes());struct.pack_into('<HH',raw,len(raw)-22+8,33,33)
        self.change_archive(raw);result=self.call()
        self.assertEqual(result['error'],'DISTRIBUTION_CENTRAL_DIRECTORY_LIMIT');self.assertEqual(result['member_bytes_decoded'],0)
        self.make();raw=bytearray((self.root/'package.zip').read_bytes());raw[14]^=1;self.change_archive(raw)
        result=self.call();self.assertEqual(result['error'],'DISTRIBUTION_LOCAL_HEADER');self.assertEqual(result['member_bytes_decoded'],0)
        self.make();self.change_archive((self.root/'package.zip').read_bytes()+b'trailing')
        self.assertEqual(self.call()['error'],'DISTRIBUTION_ZIP_ENVELOPE')

    def test_absolute_decoded_member_limit_precedes_inflation(self):
        raw=io.BytesIO()
        with zipfile.ZipFile(raw,'w',compression=zipfile.ZIP_DEFLATED) as archive:
            for component in self.reference.components('NATIVE_SDK'):
                info=zipfile.ZipInfo(component['path']);info.create_system=3;info.external_attr=(stat.S_IFREG|0o644)<<16;info.compress_type=zipfile.ZIP_DEFLATED
                payload=b'x'*(self.reference.MEMBER_CAP+1) if component['role']=='NATIVE_BINARY' else component['data']
                archive.writestr(info,payload)
        self.change_archive(raw.getvalue());result=self.call()
        self.assertEqual(result['error'],'DISTRIBUTION_MEMBER_LIMIT');self.assertEqual(result['member_bytes_decoded'],0)

    def test_forged_short_decoded_length_and_prefix_crc_cannot_hide_remaining_payload(self):
        raw=bytearray((self.root/'package.zip').read_bytes());central=struct.unpack_from('<I',raw,len(raw)-22+16)[0]
        prefix=self.reference.components('NATIVE_SDK')[0]['data'][:1];crc=zlib.crc32(prefix)
        struct.pack_into('<I',raw,14,crc);struct.pack_into('<I',raw,22,1)
        struct.pack_into('<I',raw,central+16,crc);struct.pack_into('<I',raw,central+24,1)
        self.case['files'][0].update(size_bytes='1',sha256=hashlib.sha256(prefix).hexdigest());self.change_archive(raw)
        result=self.call();self.assertEqual(result['status'],'REJECTED');self.assertEqual(result['error'],'DISTRIBUTION_DECODED_LIMIT')

    def test_symlink_entries_and_unsafe_archive_handles_reject_without_fd_leaks(self):
        raw=io.BytesIO()
        with zipfile.ZipFile(raw,'w') as archive:
            for component in self.reference.components('NATIVE_SDK'):
                info=zipfile.ZipInfo(component['path']);info.create_system=3
                info.external_attr=((stat.S_IFLNK|0o777) if component['role']=='NATIVE_BINARY' else (stat.S_IFREG|0o644))<<16
                archive.writestr(info,component['data'])
        self.change_archive(raw.getvalue());self.assertEqual(self.call()['error'],'DISTRIBUTION_UNSUPPORTED_MEMBER')
        self.make();before=set(os.listdir('/proc/self/fd'));path=self.root/'package.zip';retained=self.root/'retained.zip';path.rename(retained)
        path.symlink_to(retained.name);self.assertEqual(self.call()['status'],'REJECTED');path.unlink()
        os.link(retained,path);self.assertEqual(self.call()['error'],'DISTRIBUTION_UNSAFE_FILE');path.unlink()
        os.mkfifo(path,0o600);self.assertEqual(self.call()['error'],'DISTRIBUTION_UNSAFE_FILE');path.unlink()
        self.assertEqual(before,set(os.listdir('/proc/self/fd')))

    def test_case_closed_schema_byte_bounds_and_counter_types_reject(self):
        self.case['files'][0]['role']=[];self.write_case();self.assertEqual(self.call()['error'],'DISTRIBUTION_COMPONENT_ROLE')
        (self.root/'case.json').write_bytes(b' '*65537);self.assertEqual(self.call()['error'],'DISTRIBUTION_CASE_LIMIT')
        (self.root/'case.json').write_text('{"schema_version":1,"schema_version":1}')
        self.assertEqual(self.call()['error'],'DISTRIBUTION_DUPLICATE_JSON_FIELD')
        self.make();self.case['files'][0]['size_bytes']=True;self.write_case();self.assertEqual(self.call()['error'],'DISTRIBUTION_COUNTER')

    def test_owned_cleanup_observes_absence_and_refuses_a_replaced_archive(self):
        self.assertEqual(self.call()['status'],'VERIFIED_REFERENCE_INVENTORY')
        cleanup=self.reference.cleanup_case(self.root,self.generated);self.assertTrue(cleanup['absence_observed']);self.assertFalse(self.root.exists())
        self.make();(self.root/'package.zip').write_bytes(b'changed')
        with self.assertRaisesRegex(ValueError,'DISTRIBUTION_CLEANUP_IDENTITY_CHANGED'):self.reference.cleanup_case(self.root,self.generated)
        self.assertTrue((self.root/'case.json').exists());self.assertEqual((self.root/'package.zip').read_bytes(),b'changed')

    def test_both_source_bound_definitions_preserve_reference_and_browser_scope(self):
        spec=importlib.util.spec_from_file_location('distribution_preparation',ROOT/'tools/prepare_distribution_fixture.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        for variant,path in (('NATIVE_SDK','distribution-native-v1.json'),('NATIVE_SDK_WEB','distribution-web-v1.json')):
            expected=module.manifest(variant);self.assertEqual(json.loads((ROOT/'benchmarks/fixtures'/path).read_text()),expected)
            self.assertTrue(expected['definition']['browser_capability_required']);self.assertEqual(expected['definition']['product_build'],'NOT_AVAILABLE')
            self.assertFalse(expected['product_distribution_qualified']);self.assertFalse(expected['license_approved'])


if __name__=='__main__':unittest.main()
