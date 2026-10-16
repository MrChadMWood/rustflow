"""Synthetic E0 regression tests. These are NOT LocalFlow implementation tests."""
import copy, csv, hashlib, json, tempfile, unittest, zipfile
from pathlib import Path
from jsonschema import Draft202012Validator
from validate_evidence import validate_record, VALIDATOR
ROOT=Path(__file__).resolve().parent.parent
ROWS=list(csv.DictReader((ROOT/'requirements_FINAL.csv').open()))

class EvidenceTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name);self.req=next(r for r in ROWS if r['requirement_id']=='LF-VER-011')
        self.rec={'schema_version':'1.1-final','evidence_level':'E0','synthetic':True,
                  'requirement_id':self.req['requirement_id'],'verification_case':self.req['verification_case'],
                  'build_identity':'synthetic-build','source_sha256':'a'*64,'fixture_identity':'synthetic-fixture',
                  'profile':'synthetic-profile','method':self.req['verification_method'],
                  'command':'synthetic checker self-test; not product execution','expected':self.req['pass_criterion'],
                  'observations':['Synthetic fixture for checker validation only.'], 'raw_evidence':[],
                  'verdict':'PASS','executed_at':'2026-10-14T19:00:00Z','reviewer':'E0 automated fixture'}
        self.put('observation.txt','Synthetic E0 observation.\n','observations')
        self.put('build.json',json.dumps({'build_identity':'synthetic-build','source_sha256':'a'*64,'synthetic':True}),'build_manifest')
        self.put('fixture.json',json.dumps({'fixture_identity':'synthetic-fixture','synthetic':True}),'fixture_manifest')
        self.put('profile.json',json.dumps({'profile':'synthetic-profile','synthetic':True}),'profile_manifest')
    def put(self,name,text,role):
        path=self.root/name;path.write_text(text)
        self.rec['raw_evidence'].append({'path':name,'sha256':hashlib.sha256(path.read_bytes()).hexdigest(),'size_bytes':path.stat().st_size,'role':role})
    def errors(self,qual=False):return validate_record(self.rec,ROWS,self.root,qualification=qual)
    def test_01_candidate_accepts_original_bad_witness(self):
        with zipfile.ZipFile(ROOT/'candidate/LocalFlow_TRS_v1.0_2026-10-14_ORIGINAL.zip') as z:
            n=next(n for n in z.namelist() if n.endswith('/examples/qualification-record.schema.json'))
            schema=json.loads(z.read(n))
        witness=json.loads((ROOT/'validation/candidate_empty_pass_witness.json').read_text())['record']
        self.assertEqual(list(Draft202012Validator(schema).iter_errors(witness)),[])
    def test_02_final_rejects_original_bad_witness(self):
        witness=json.loads((ROOT/'validation/candidate_empty_pass_witness.json').read_text())['record']
        self.assertTrue(list(VALIDATOR.iter_errors(witness)))
    def test_03_valid_synthetic_record_is_document_only(self):self.assertEqual(self.errors(),[])
    def test_04_synthetic_cannot_qualify_product(self):self.assertTrue(self.errors(True))
    def test_05_null_id(self):self.rec['requirement_id']=None;self.assertTrue(self.errors())
    def test_06_unknown_id(self):self.rec['requirement_id']='LF-XXX-999';self.assertTrue(self.errors())
    def test_07_wrong_case(self):self.rec['verification_case']='VT-VER-001';self.assertTrue(self.errors())
    def test_08_wrong_method(self):self.rec['method']='ANALYSIS';self.assertTrue(self.errors())
    def test_09_wrong_expected(self):self.rec['expected']='weaker criterion';self.assertTrue(self.errors())
    def test_10_empty_observations(self):self.rec['observations']=[];self.assertTrue(self.errors())
    def test_11_blank_observation(self):self.rec['observations']=['   '];self.assertTrue(self.errors())
    def test_12_empty_raw(self):self.rec['raw_evidence']=[];self.assertTrue(self.errors())
    def test_13_missing_raw(self):(self.root/'observation.txt').unlink();self.assertTrue(self.errors())
    def test_14_wrong_digest(self):self.rec['raw_evidence'][0]['sha256']='0'*64;self.assertTrue(self.errors())
    def test_15_wrong_size(self):self.rec['raw_evidence'][0]['size_bytes']=9;self.assertTrue(self.errors())
    def test_16_traversal(self):self.rec['raw_evidence'][0]['path']='../outside.txt';self.assertTrue(self.errors())
    def test_17_absolute_path(self):self.rec['raw_evidence'][0]['path']='/etc/passwd';self.assertTrue(self.errors())
    def test_18_backslash_path(self):self.rec['raw_evidence'][0]['path']='..\\outside';self.assertTrue(self.errors())
    def test_19_symlink_path(self):
        (self.root/'link').symlink_to(self.root/'observation.txt');self.rec['raw_evidence'][0]['path']='link';self.assertTrue(self.errors())
    def test_20_duplicate_raw_path(self):self.rec['raw_evidence'].append(copy.deepcopy(self.rec['raw_evidence'][0]));self.assertTrue(self.errors())
    def test_21_invalid_timestamp(self):self.rec['executed_at']='yesterday';self.assertTrue(self.errors())
    def test_22_unknown_field(self):self.rec['automatic_pass']=True;self.assertTrue(self.errors())
    def test_23_invalid_level(self):self.rec['evidence_level']='PRODUCT_PROVEN';self.assertTrue(self.errors())
    def test_24_proposed_id(self):self.rec['requirement_id']='LF-PER-002';self.assertTrue(self.errors())
    def test_25_retired_id(self):self.rec['requirement_id']='LF-PUB-005';self.assertTrue(self.errors())
    def test_26_unconditional_not_applicable(self):self.rec.update(verdict='NOT_APPLICABLE',reason='convenient');self.assertTrue(self.errors())
    def test_27_conditional_nonapplicability_is_recordable(self):
        r=next(r for r in ROWS if r['requirement_id']=='LF-BPT-008')
        self.rec.update(requirement_id=r['requirement_id'],verification_case=r['verification_case'],method=r['verification_method'],expected=r['pass_criterion'],verdict='NOT_APPLICABLE',reason='Importer not shipped in this synthetic profile')
        self.assertEqual(self.errors(),[])
    def test_28_missing_reason(self):self.rec['verdict']='NOT_RUN';self.assertTrue(self.errors())
    def test_29_profile_manifest_mismatch(self):self.rec['profile']='wrong-profile';self.assertTrue(self.errors())
    def test_30_build_manifest_mismatch(self):self.rec['build_identity']='wrong-build';self.assertTrue(self.errors())
    def test_31_fixture_manifest_mismatch(self):self.rec['fixture_identity']='wrong-fixture';self.assertTrue(self.errors())
    def test_32_disguised_synthetic_raw_rejected(self):self.rec.update(synthetic=False,evidence_level='E1');self.assertTrue(self.errors(True))
    def test_33_bad_role(self):self.rec['raw_evidence'][0]['role']='anything';self.assertTrue(self.errors())
    def test_34_source_digest_mismatch(self):self.rec['source_sha256']='b'*64;self.assertTrue(self.errors())
    def test_35_missing_observation_role(self):self.rec['raw_evidence'][0]['role']='supplement';self.assertTrue(self.errors())
    def test_36_wrong_schema_revision(self):self.rec['schema_version']='0.0';self.assertTrue(self.errors())
    def test_37_null_build_pass(self):self.rec['build_identity']=None;self.assertTrue(self.errors())
    def test_38_blank_reviewer(self):self.rec['reviewer']=' ';self.assertTrue(self.errors())
    def test_39_unknown_manifest_content(self):
        p=self.root/'profile.json';p.write_text('[]');e=self.rec['raw_evidence'][3];e['sha256']=hashlib.sha256(p.read_bytes()).hexdigest();e['size_bytes']=2;self.assertTrue(self.errors())
    def test_40_digest_detects_modified_raw(self):(self.root/'observation.txt').write_text('Changed E0 observation.');self.assertTrue(self.errors())
if __name__=='__main__':unittest.main(verbosity=2)
