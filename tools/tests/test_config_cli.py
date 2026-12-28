"""Native literal CFG-1 resolution, origins and strict override boundaries."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[2]
from wall_clock_profile import bound_profile, wall_clock_incidental
PROFILE=ROOT/'profiles/candidates/builder-linux.json'


def tagged(value):
    if value is None:return {'tag':'null'}
    if type(value) is bool:return {'tag':'bool','value':value}
    if type(value) is int:return {'tag':'int','decimal':str(value)}
    if type(value) is str:return {'tag':'text','value':value}
    if type(value) is list:return {'tag':'list','items':[tagged(item) for item in value]}
    return {'tag':'map','entries':{key:tagged(item) for key,item in value.items()}}


# Resolution and limit oracles, not elapsed time: every profile these cases
# bind starts from the candidate with only its wall-clock lifetimes raised
# (wall_clock_profile.py).
@wall_clock_incidental
class ConfigCli(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations=[]
        build=subprocess.run(['cargo','build','--locked','--offline','-p','flow-cli','--bin', 'rflow'],cwd=ROOT,
            env=dict(os.environ),capture_output=True,text=True)
        if build.returncode:raise AssertionError(build.stderr)
        cls.flow=ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'debug/rflow'

    def setUp(self):
        temp=tempfile.TemporaryDirectory(prefix='config-cli-',dir=ROOT/'target');self.addCleanup(temp.cleanup)
        self.root=Path(temp.name);self.input=self.root/'request.json'
        self.profile=self.candidate=bound_profile(self,PROFILE,self.root)
        self.request={'schema_version':1,'schema':{'type':'object','properties':{
            'count':{'type':'integer'},'names':{'type':'array','items':{'type':'string'}},
            'options':{'type':'object','properties':{'left':{'type':'string'},'right':{'type':'integer'}},'additionalProperties':False},
            'nullable':{'type':['string','null']},'missing':{'type':['string','null']},'literal':{'type':'string'}},'additionalProperties':False},
            'layers':[{'layer':layer,'source_id':'fixture:'+layer,'pointer':'/'+layer,'values':tagged({})}
                for layer in ('engine','component','project','dag','task','invocation')],
            'invocation_overrides':['/count','/names']}

    def values(self,layer,values):self.request['layers'][layer]['values']=tagged(values)

    def call(self, extra=('--json',)):
        self.input.write_text(json.dumps(self.request))
        result=subprocess.run([str(self.flow),'config',str(self.input),'--profile',str(self.profile),'--candidate-profile',*extra],
            capture_output=True,text=True,env={'PATH':'/nonexistent','HOME':str(self.root)})
        self.observations.append({'case':self.id(),'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_CONFIG_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump({'scope':'LITERAL_CFG1_NATIVE_CANDIDATE','observations':cls.observations},stream,indent=2);stream.write('\n')

    def test_cfg1_layer_precedence_lists_replace_and_maps_merge_with_leaf_origins(self):
        self.values(0,{'count':1,'names':['engine'],'options':{'left':'engine','right':1}})
        self.values(1,{'count':2,'names':['component']});self.values(2,{'count':3,'options':{'left':'project'}})
        self.values(3,{'count':4});self.values(4,{'count':5});self.values(5,{'count':6,'names':[]})
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        data=json.loads(result.stdout)['data']
        self.assertEqual(data['effective'],tagged({'count':6,'names':[],'options':{'left':'project','right':1}}))
        self.assertEqual(data['leaves']['/count']['origin'],{'layer':'invocation','source_id':'fixture:invocation','pointer':'/invocation/count'})
        self.assertEqual(data['leaves']['/options/right']['presence'],'DEFAULTED')
        self.assertEqual(data['leaves']['/options/left']['origin']['layer'],'project')

    def data(self):
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr);return json.loads(result.stdout)['data']

    def rejects(self,code):
        result=self.call();self.assertNotEqual(result.returncode,0);self.assertEqual(json.loads(result.stdout)['error']['code'],code,result.stdout)

    def test_missing_explicit_null_and_defaulted_null_have_distinct_presence(self):
        self.values(0,{'nullable':None,'count':1});data=self.data()
        self.assertEqual(data['leaves']['/nullable']['presence'],'DEFAULTED')
        self.assertEqual(data['leaves']['/missing'],{'presence':'ABSENT','origin':None})
        self.assertNotIn('missing',data['effective']['entries'])
        self.values(4,{'nullable':None});explicit=self.data()
        self.assertEqual(explicit['leaves']['/nullable']['presence'],'EXPLICIT');self.assertEqual(explicit['leaves']['/nullable']['value'],tagged(None))
        self.assertNotEqual(data['fingerprint_id'],explicit['fingerprint_id'])

    def test_explain_layers_null_absence_and_confidential_values(self):
        self.values(0,{'count':1,'nullable':None,'literal':'SECRET-value-123'})
        self.values(2,{'options':{'left':'SECRET-left-123'}})
        self.values(4,{'count':2})
        self.request['layers'][2]['source_id']='SECRET-source-123'
        self.request['layers'][2]['pointer']='/SECRET-origin-123'
        result=self.call(('--explain',));self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertIn('"/count"  EXPLICIT  present  layer=task',result.stdout)
        self.assertIn('"/nullable"  DEFAULTED  null  layer=engine',result.stdout)
        self.assertIn('"/missing"  ABSENT  absent  layer=-',result.stdout)
        self.assertIn('"/options/left"  EXPLICIT  present  layer=project',result.stdout)
        self.assertNotIn('SECRET-',result.stdout+result.stderr)
        machine=self.call(('--explain','--json'));self.assertEqual(machine.returncode,0,machine.stdout+machine.stderr)
        self.assertEqual(json.loads(machine.stdout)['data']['text'],result.stdout.strip())
        self.assertNotIn('SECRET-',machine.stdout+machine.stderr)

    def test_explain_escapes_hostile_paths_and_does_not_change_normal_json(self):
        key='bad\n\x1b[31m\u202e'
        self.request['schema']['properties'][key]={'type':'string'}
        self.values(4,{key:'SECRET-value-456'})
        before=self.data()
        result=self.call(('--explain',));self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertNotIn('\x1b',result.stdout);self.assertNotIn('\u202e',result.stdout)
        self.assertIn('bad\\n\\u{1b}[31m\\u{202e}',result.stdout)
        self.assertNotIn('SECRET-value-456',result.stdout+result.stderr)
        self.assertEqual(before,self.data())

    def test_explain_stdout_exact_limit_and_one_byte_short(self):
        from test_environment_store import content_id
        key='\u202e'*200
        self.request['schema']['properties']={key:{'type':'object','properties':{
            str(i):{'type':'string'} for i in range(10)},'additionalProperties':False}}
        self.request['invocation_overrides']=[]
        self.values(0,{key:{'0':'SECRET-value'}})
        for mode in (('--explain',),('--explain','--json')):
            with self.subTest(mode=mode):
                self.profile=self.candidate
                baseline=self.call(mode);self.assertEqual(baseline.returncode,0,baseline.stdout+baseline.stderr)
                size=len(baseline.stdout.encode());self.assertIn('\\u{202e}',baseline.stdout)
                profile=json.loads(self.candidate.read_text());profile.pop('profile_id')
                for limit in (size,size-1):
                    profile['limits']['query_bytes']=str(limit)
                    profile['profile_id']=content_id('profile',profile)
                    self.profile=self.root/'limit-profile.json';self.profile.write_text(json.dumps(profile))
                    # The same request resolves at this limit. JSON one-short reaches
                    # final envelope admission; text one-short hits the earlier text
                    # construction bound because its temporary trailing newline is
                    # replaced by the final stdout newline. It is not a finalizer oracle.
                    ordinary=self.call();self.assertEqual(ordinary.returncode,0,ordinary.stdout+ordinary.stderr)
                    result=self.call(mode)
                    if limit==size:
                        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
                        self.assertEqual(len(result.stdout.encode()),size)
                    else:
                        self.assertEqual(result.returncode,8)
                        if '--json' in mode:
                            envelope=json.loads(result.stdout)
                            self.assertEqual(envelope['error']['code'],'RESOURCE_LIMIT')
                            self.assertIsNone(envelope['data'])
                        else:
                            self.assertEqual(result.stdout,'')
                            self.assertIn('RESOURCE_LIMIT',result.stderr)
                    self.assertNotIn('SECRET-value',result.stdout+result.stderr)
                    profile.pop('profile_id')

    def test_help_advertises_explain_without_values(self):
        result=subprocess.run([str(self.flow),'help'],capture_output=True,text=True)
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertIn('--explain [--json] shows leaf presence',result.stdout)

    def test_forbidden_invocation_override_rejects_even_when_value_is_unchanged(self):
        self.values(0,{'literal':'unchanged'});self.values(5,{'literal':'unchanged'})
        self.rejects('FORBIDDEN_CONFIG_OVERRIDE')

    def test_unknown_lower_layer_field_cannot_be_hidden_by_later_precedence(self):
        self.values(0,{'unknown':'bad'});self.values(4,{'count':7});self.rejects('UNKNOWN_CONFIG_FIELD')

    def test_scalar_type_coercion_is_never_used_to_make_overrides_valid(self):
        self.values(0,{'count':1});self.values(4,{'count':True});self.rejects('CONFIG_TYPE_MISMATCH')
        self.values(4,{'count':'1'});self.rejects('CONFIG_TYPE_MISMATCH')

    def test_schema_unknown_keywords_and_defaults_are_explicitly_unsupported(self):
        for key,value in [('default',{}),('$ref','https://invalid.example/schema'),('minimum',1),('unknown',True)]:
            with self.subTest(keyword=key):
                self.request['schema'][key]=value;self.rejects('UNSUPPORTED_CONFIG_SCHEMA');del self.request['schema'][key]

    def test_origin_changes_do_not_enter_the_execution_fingerprint(self):
        self.values(2,{'literal':'${produce.result}','count':7});first=self.data()
        self.request['layers'][2]['source_id']='fixture:different-source';self.request['layers'][2]['pointer']='/changed/origin'
        second=self.data();self.assertEqual(first['fingerprint_id'],second['fingerprint_id'])
        self.assertNotEqual(first['leaves']['/literal']['origin'],second['leaves']['/literal']['origin'])

    def test_literal_reference_looking_text_remains_literal_and_unresolved(self):
        self.values(4,{'literal':'${produce.result};read.table;${secret:token}'})
        data=self.data();self.assertEqual(data['effective']['entries']['literal'],tagged('${produce.result};read.table;${secret:token}'))
        self.assertEqual(data['reference_binding'],'NOT_RESOLVED')

    def test_layer_permutation_or_omission_is_not_accepted_as_precedence(self):
        self.request['layers'][1],self.request['layers'][2]=self.request['layers'][2],self.request['layers'][1]
        self.rejects('INVALID_CONFIG_LAYER_ORDER')
        self.request['layers'].pop();self.rejects('INVALID_CONFIG_LAYER_ORDER')

    def test_required_fields_are_checked_after_valid_partial_map_layers_merge(self):
        self.request['schema']['required']=['options']
        self.request['schema']['properties']['options']['required']=['left','right']
        self.values(0,{'options':{'left':'engine'}});self.values(4,{'options':{'right':9}})
        self.assertEqual(self.data()['effective']['entries']['options'],tagged({'left':'engine','right':9}))
        self.values(4,{});self.rejects('MISSING_CONFIG_FIELD')

    def test_invocation_permissions_are_segment_scoped_and_unknown_policy_paths_reject(self):
        self.request['invocation_overrides']=['/options/right']
        self.values(0,{'options':{'left':'engine','right':1}});self.values(5,{'options':{'right':2}})
        self.assertEqual(self.data()['effective']['entries']['options'],tagged({'left':'engine','right':2}))
        self.values(5,{'options':{'left':'bad'}});self.rejects('FORBIDDEN_CONFIG_OVERRIDE')
        self.request['invocation_overrides']=['/not-declared'];self.rejects('UNKNOWN_CONFIG_FIELD')

    def test_json_pointer_escaping_preserves_exact_data_keys_and_origins(self):
        self.request['schema']['properties']['a/b~c']={'type':'string'};self.request['invocation_overrides']=['/a~1b~0c']
        self.values(5,{'a/b~c':'exact'});data=self.data()
        self.assertEqual(data['leaves']['/a~1b~0c']['origin']['pointer'],'/invocation/a~1b~0c')
        self.request['layers'][0]['pointer']='/bad~2escape';self.rejects('INVALID_CONFIG_POINTER')

    def test_nullable_map_replacement_drops_stale_child_values_and_origins(self):
        self.request['schema']['properties']['options']['type']=['object','null']
        self.values(0,{'options':{'left':'engine','right':1}});self.values(4,{'options':None})
        data=self.data();self.assertEqual(data['effective']['entries']['options'],tagged(None))
        self.assertIn('/options',data['leaves']);self.assertNotIn('/options/left',data['leaves'])

    def test_empty_map_patch_merges_rather_than_clearing_existing_children(self):
        self.values(0,{'options':{'left':'engine','right':1}});self.values(4,{'options':{}})
        data=self.data();self.assertEqual(data['effective']['entries']['options'],tagged({'left':'engine','right':1}))
        self.assertEqual(data['leaves']['/options/left']['origin']['layer'],'engine')

    def test_closed_request_and_schema_reject_unknown_control_fields(self):
        self.request['extra']=False;self.rejects('INVALID_FIELDS');del self.request['extra']
        self.request['schema']['additionalProperties']=True;self.rejects('UNSUPPORTED_CONFIG_SCHEMA')

    def test_schema_work_budget_exhaustion_is_a_structured_resource_refusal(self):
        from test_environment_store import content_id
        profile=json.loads(self.candidate.read_text());profile.pop('profile_id');profile['limits']['schema_work']='3'
        profile['profile_id']=content_id('profile',profile);self.profile=self.root/'bounded-profile.json';self.profile.write_text(json.dumps(profile))
        self.rejects('RESOURCE_LIMIT')

    def test_large_config_input_is_refused_before_output_allocation(self):
        self.values(4,{'literal':'x'*70000});self.rejects('RESOURCE_LIMIT')

    def test_delivered_candidate_schema_and_example_match_native_resolution(self):
        from jsonschema import Draft202012Validator
        schema=json.loads((ROOT/'schemas/config-request.schema.json').read_text())
        Draft202012Validator.check_schema(schema)
        self.request=json.loads((ROOT/'tests/fixtures/config/literal-layers.json').read_text())
        Draft202012Validator(schema).validate(self.request)
        data=self.data();self.assertEqual(data['effective']['entries']['names'],tagged([]))
        self.assertEqual(data['leaves']['/missing']['presence'],'ABSENT')
        self.assertEqual(data['effective']['entries']['literal'],tagged('${input.result}'))

    def test_finite_float_bits_remain_exact_and_integer_coercion_rejects(self):
        self.request['schema']['properties']['count']['type']='number'
        self.request['layers'][4]['values']=tagged({})
        self.request['layers'][4]['values']['entries']['count']={'tag':'f64','bits':'8000000000000000'}
        data=self.data();self.assertEqual(data['effective']['entries']['count'],{'tag':'f64','bits':'8000000000000000'})
        self.request['schema']['properties']['count']['type']='integer';self.rejects('CONFIG_TYPE_MISMATCH')
