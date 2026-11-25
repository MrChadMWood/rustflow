"""Promote bound published expectations through actual current public commands."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
import sys
from jsonschema import Draft202012Validator
ROOT=Path(__file__).resolve().parents[2]
PROFILE=ROOT/'profiles/candidates/builder-linux.json'
CORPUS=ROOT/'tests/fixtures/yaml/public-conformance-v1.json'
CORPUS_SHA='bd9b6d3e2e5b46460607802af19236bf156477231b4554ffd4cfa7dafc8fb69a'
sys.path.insert(0,str(ROOT/'tools'))
import frontend_corpus as adapt


class FrontendCorpus(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        assert hashlib.sha256(CORPUS.read_bytes()).hexdigest()==CORPUS_SHA
        cls.corpus=json.loads(CORPUS.read_text())
        scalar_path=CORPUS.with_name('public-scalars-v1.json')
        assert hashlib.sha256(scalar_path.read_bytes()).hexdigest()=='2d546c22a9aa9d649b659b7cb2c6c947267a9b7e3da36c5f5704bd2e0c42e4ea'
        scalar=json.loads(scalar_path.read_text());assert scalar['source_manifest_sha256']==CORPUS_SHA and scalar['scalars']==cls.corpus['scalars']
        source_root=Path(os.environ.get('FRONTEND_CORPUS_SOURCE_ROOT', str(ROOT)))
        for path,digest in cls.corpus['source_files'].items():assert hashlib.sha256((source_root/path).read_bytes()).hexdigest()==digest,path
        result=subprocess.run(['cargo','build','--locked','--offline','-p','flow-cli','--bin','flow'],cwd=ROOT,env=dict(os.environ,CARGO_HOME=str(ROOT/'.cargo-home')),capture_output=True,text=True)
        if result.returncode:raise AssertionError(result.stderr)
        cls.binary=ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'debug/flow';cls.observations=[]

    def setUp(self):
        temporary=tempfile.TemporaryDirectory(prefix='frontend-corpus-',dir=ROOT/'target');self.addCleanup(temporary.cleanup)
        self.root=Path(temporary.name);self.source=self.root/'input.yaml'

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_FRONTEND_CORPUS_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump(dict(scope='CURRENT_PUBLIC_PUBLISHED_CORPUS_PROMOTION',fixture_sha256=CORPUS_SHA,observations=cls.observations),stream,indent=2);stream.write('\n')

    def invoke(self,family,fixture,payload,operation,overrides=None):
        from test_environment_store import content_id
        profile=json.loads(PROFILE.read_text());profile.pop('profile_id')
        changes={}
        for name,value in (overrides or {}).items():
            self.assertLessEqual(int(value),int(profile['limits'][name]),'No promotion cap widening')
            changes[name]=str(value);profile['limits'][name]=str(value)
        if int(profile['limits']['inline_value_bytes'])>int(profile['limits']['metadata_document_bytes']):
            profile['limits']['inline_value_bytes']=profile['limits']['metadata_document_bytes'];changes['inline_value_bytes']=profile['limits']['inline_value_bytes']
        if 'source_depth' in changes:profile['limits']['value_depth']=profile['limits']['source_depth'];changes['value_depth']=profile['limits']['value_depth']
        profile['profile_id']=content_id('profile',profile);path=self.root/'profile.json';path.write_text(json.dumps(profile))
        self.source.write_bytes(payload)
        argv=[str(self.binary),operation,str(self.source),'--profile',str(path),'--candidate-profile','--json']
        result=subprocess.run(argv,cwd=self.root,env={'PATH':'/nonexistent','HOME':str(self.root)},capture_output=True,text=True,timeout=10)
        row=dict(family=family,fixture=fixture['name'],source_sha256=hashlib.sha256(payload).hexdigest(),source_bytes=len(payload),profile_overrides=changes,argv=argv,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr)
        self.observations.append(row);self.assertEqual(self.source.read_bytes(),payload)
        return result,json.loads(result.stdout),row

    def test_all_published_schema_cases_reach_their_current_public_gate(self):
        for fixture in self.corpus['schemas']:
            with self.subTest(fixture=fixture['name']):
                amendment=self.corpus['amendments'].get(fixture['name']);expected=fixture['error'];compare=fixture['compare']
                if amendment:expected=amendment['product_error'];compare=amendment['compare']
                request=fixture['request'];independent=None
                if compare:
                    Draft202012Validator.check_schema(request['schema']);independent=Draft202012Validator(request['schema']).is_valid(request['instance']);self.assertEqual(independent,expected is None)
                overrides={}
                for key,value in fixture['limits'].items():overrides[{'work':'schema_work','response':'query_bytes'}[key]]=value
                result,envelope,row=self.invoke('schema',fixture,json.dumps(request,ensure_ascii=False).encode(),'validate-schema',overrides)
                row.update(original_expected_error=fixture['error'],expected_error=expected,independent_valid=independent,profile_amendment=amendment)
                if expected:
                    self.assertNotEqual(result.returncode,0);self.assertEqual(envelope['error']['code'],expected,envelope);self.assertIsNone(envelope['data'])
                else:
                    self.assertEqual(result.returncode,0,envelope);data=envelope['data']
                    self.assertFalse(data['execution_authorized']);self.assertFalse(data['apply_authorized'])
                    exported=json.loads(data['editor_schema_json']);self.assertEqual(exported,request['schema'])
                    self.assertEqual(data['instance'],adapt.tagged(request['instance']))
                    if compare:Draft202012Validator(exported).validate(request['instance']);row['export_independently_valid']=True

    def outcome(self,result,envelope,error):
        if error:
            self.assertNotEqual(result.returncode,0);self.assertEqual(envelope['error']['code'],error,envelope);self.assertIsNone(envelope['data'])
        else:
            self.assertEqual(result.returncode,0,envelope);self.assertFalse(envelope['data']['execution_authorized']);self.assertFalse(envelope['data']['apply_authorized'])

    def test_all_published_scalar_values_use_the_public_native_data_path(self):
        for fixture in self.corpus['scalars']:
            with self.subTest(fixture=fixture['name']):
                payload=adapt.scalar_source(fixture)
                result,envelope,row=self.invoke('scalar',fixture,payload,'validate-yaml',adapt.overrides('scalar',fixture['limits']))
                row.update(adaptation='EXPLICIT_PARAMETERS_MAPPING',expected_error=fixture['error'],resource_scope='Whole product parser/decoded-scalar bounds; exact original leaf budgets separately exercised by current product Rust corpus')
                self.outcome(result,envelope,fixture['error'])
                if not fixture['error']:self.assertEqual(envelope['data']['value']['entries']['parameters']['entries']['v'],adapt.expected_value(fixture['tag'],fixture['payload']))

    def test_all_published_typed_documents_use_the_public_native_data_path(self):
        for fixture in self.corpus['typed_documents']:
            with self.subTest(fixture=fixture['name']):
                payload,_=adapt.parameters(fixture['source'])
                result,envelope,row=self.invoke('typed-document',fixture,payload,'validate-yaml',adapt.overrides('typed-document',fixture['limits']))
                row.update(adaptation='EXPLICIT_PARAMETERS_MAPPING',expected_error=fixture['error'])
                self.outcome(result,envelope,fixture['error'])
                if not fixture['error']:
                    expected={}
                    for index in range(0,len(fixture['values']),2):
                        key=bytes.fromhex(fixture['values'][index][2]).decode();_,tag,value=fixture['values'][index+1];expected[key]=adapt.expected_value(tag,value)
                    self.assertEqual(envelope['data']['value']['entries']['parameters'],dict(tag='map',entries=expected))

    def test_all_published_structural_and_tree_documents_reach_their_public_gate(self):
        for fixture in self.corpus['documents']:
            with self.subTest(fixture=fixture['name']):
                wrapped=fixture['mode']=='tree';payload=adapt.parameters(fixture['source'])[0] if wrapped else fixture['source'].encode()
                result,envelope,row=self.invoke('document',fixture,payload,'validate-yaml',adapt.overrides('document',fixture['limits']))
                row.update(adaptation='EXPLICIT_PARAMETERS_MAPPING' if wrapped else 'ORIGINAL_SOURCE',expected_error=fixture['error'])
                self.outcome(result,envelope,fixture['error'])
                if fixture['error'] and fixture['pointer'] is not None:self.assertEqual(envelope['error']['details']['pointer'],fixture['pointer'])
                if not fixture['error'] and fixture['value'] is not None:
                    value=envelope['data']['value']['entries']['parameters'] if wrapped else envelope['data']['value']
                    self.assertEqual(value,adapt.tagged(fixture['value']))
                if fixture['name']=='required_validator_not_run':
                    self.assertEqual(envelope['data']['structure']['required_validators'][0]['status'],'NOT_RUN');self.assertIn('REQUIRED_VALIDATORS_NOT_RUN',envelope['data']['apply_blockers'])

    def test_all_published_lexical_ranges_survive_the_explicit_public_embedding(self):
        for fixture in self.corpus['lexical']:
            with self.subTest(fixture=fixture['name']):
                payload,mapping=adapt.parameters(fixture['source'])
                result,envelope,row=self.invoke('lexical',fixture,payload,'validate-yaml')
                row.update(adaptation='EXPLICIT_PARAMETERS_MAPPING_WITH_ORIGINAL_BYTE_MAP',expected_error=None)
                self.outcome(result,envelope,None);data=envelope['data']
                rows=[item for item in data['scalar_sources'] if item['pointer'].startswith('/parameters/')]
                self.assertEqual(len(rows),len(fixture['expected']))
                for expected in fixture['expected']:
                    if expected['implicit']:
                        matching=[item for item in rows if item['source']['coverage']=='IMPLICIT_NO_TOKEN']
                    else:
                        start,end=mapping[expected['start']],mapping[expected['end']]
                        matching=[item for item in rows if (item['source']['start_byte'],item['source']['end_byte'])==(start,end)]
                    self.assertEqual(len(matching),1,(fixture['name'],expected,rows));item=matching[0];rows.remove(item)
                    if expected['implicit']:
                        self.assertIsNone(item['source']['start_byte']);self.assertIsNone(item['source']['end_byte'])
                    else:
                        self.assertEqual(item['source']['coverage'],'CANDIDATE_RANGE')
                        self.assertEqual((item['source']['line'],item['source']['column']),adapt.position(payload,start))
                    if item['role']=='KEY':value=dict(tag='text',value=item['pointer'].rsplit('/',1)[-1].replace('~1','/').replace('~0','~'))
                    else:value=adapt.at(data['value'],item['pointer'])
                    decoded=bytes.fromhex(expected['value_hex']).decode()
                    expected_value=dict(tag='null') if expected['style']=='Plain' and decoded in ('','~','null','Null','NULL') else dict(tag='text',value=decoded)
                    self.assertEqual(value,expected_value)
