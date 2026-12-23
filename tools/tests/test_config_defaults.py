"""Native annotation lowering is an explicit CFG-1 defaults-layer operation."""
import json
import os
from pathlib import Path
import unittest
import test_config_cli as fixtures
from source_journey import ROOT, build_journey_cli, call_source, setup_workspace, source_argv
from wall_clock_profile import wall_clock_incidental


class ConfigDefaults(unittest.TestCase):
    setUpClass=classmethod(fixtures.ConfigCli.setUpClass.__func__)
    call=fixtures.ConfigCli.call
    data=fixtures.ConfigCli.data
    values=fixtures.ConfigCli.values
    rejects=fixtures.ConfigCli.rejects

    def setUp(self):
        fixtures.ConfigCli.setUp(self)
        self.request['schema_defaults']={'layer':'component','source_id':'fixture:component-schema','pointer':'/schema'}

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_CONFIG_DEFAULT_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(fixtures.ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump({'scope':'EXPLICIT_CFG1_SCHEMA_DEFAULTS','observations':cls.observations},stream,indent=2);stream.write('\n')

    def test_schema_default_null_missing_and_explicit_null_have_distinct_presence(self):
        self.request['schema']['properties']['nullable']['default']=None
        data=self.data();self.assertEqual(data['effective'],fixtures.tagged({'nullable':None}))
        self.assertEqual(data['leaves']['/nullable'],{'value':fixtures.tagged(None),'presence':'DEFAULTED','origin':{'layer':'component','source_id':'fixture:component-schema','pointer':'/schema/properties/nullable/default'}})
        self.assertEqual(data['leaves']['/missing'],{'presence':'ABSENT','origin':None})
        self.values(4,{'nullable':None});explicit=self.data()
        self.assertEqual(explicit['leaves']['/nullable']['presence'],'EXPLICIT');self.assertNotEqual(data['fingerprint_id'],explicit['fingerprint_id'])

    def test_component_schema_defaults_override_engine_but_explicit_component_values_win(self):
        self.request['schema']['properties']['count']['default']=7;self.values(0,{'count':1})
        default=self.data();self.assertEqual(default['effective']['entries']['count'],fixtures.tagged(7))
        self.assertEqual(default['leaves']['/count']['origin']['pointer'],'/schema/properties/count/default')
        self.values(1,{'count':9});explicit=self.data();self.assertEqual(explicit['effective']['entries']['count'],fixtures.tagged(9))
        self.assertEqual(explicit['leaves']['/count']['origin']['pointer'],'/component/count')

    def test_engine_schema_defaults_precede_engine_values_and_later_layers(self):
        self.request['schema_defaults']['layer']='engine';self.request['schema']['properties']['count']['default']=7
        self.values(0,{'count':1});self.assertEqual(self.data()['effective']['entries']['count'],fixtures.tagged(1))
        self.values(2,{'count':3});data=self.data();self.assertEqual(data['effective']['entries']['count'],fixtures.tagged(3));self.assertEqual(data['leaves']['/count']['presence'],'EXPLICIT')

    def test_schema_default_lists_replace_and_explicit_empty_list_stays_empty(self):
        self.request['schema']['properties']['names']['default']=['component'];self.values(0,{'names':['engine']})
        self.assertEqual(self.data()['effective']['entries']['names'],fixtures.tagged(['component']))
        self.values(5,{'names':[]});data=self.data();self.assertEqual(data['effective']['entries']['names'],fixtures.tagged([]));self.assertEqual(data['leaves']['/names']['presence'],'EXPLICIT')

    def test_optional_object_without_own_default_is_not_created_by_child_defaults(self):
        self.request['schema']['properties']['options']['properties']['right']['default']=7
        data=self.data();self.assertNotIn('options',data['effective']['entries']);self.assertEqual(data['leaves']['/options'],{'presence':'ABSENT','origin':None})

    def test_explicit_object_default_activates_child_defaults_with_exact_origins(self):
        options=self.request['schema']['properties']['options'];options['default']={'left':'parent'};options['properties']['left']['default']='child';options['properties']['right']['default']=7
        data=self.data();self.assertEqual(data['effective']['entries']['options'],fixtures.tagged({'left':'parent','right':7}))
        self.assertEqual(data['leaves']['/options/left']['origin']['pointer'],'/schema/properties/options/default/left')
        self.assertEqual(data['leaves']['/options/right']['origin']['pointer'],'/schema/properties/options/properties/right/default')

    def test_later_null_replaces_default_object_and_removes_child_origins(self):
        options=self.request['schema']['properties']['options'];options['type']=['object','null'];options['default']={'left':'parent'}
        self.values(4,{'options':None});data=self.data();self.assertEqual(data['effective']['entries']['options'],fixtures.tagged(None))
        self.assertEqual(data['leaves']['/options']['presence'],'EXPLICIT');self.assertFalse(any(path.startswith('/options/') for path in data['leaves']))

    def test_invalid_default_type_cannot_be_hidden_by_explicit_valid_value(self):
        self.request['schema']['properties']['count']['default']='bad';self.values(4,{'count':7});self.rejects('CONFIG_TYPE_MISMATCH')

    def test_invalid_unused_nested_default_is_rejected_before_resolution(self):
        self.request['schema']['properties']['options']['properties']['right']['default']='bad';self.rejects('CONFIG_TYPE_MISMATCH')

    def test_required_properties_are_checked_after_default_and_explicit_layers_merge(self):
        self.request['schema']['required']=['count','literal'];self.request['schema']['properties']['count']['default']=7
        self.values(2,{'literal':'project'});self.assertEqual(self.data()['effective'],fixtures.tagged({'count':7,'literal':'project'}))
        self.values(2,{});self.rejects('MISSING_CONFIG_FIELD')

    def test_default_origin_is_explicit_and_cannot_claim_a_nondefault_layer(self):
        self.request['schema_defaults']['layer']='task';self.rejects('INVALID_SCHEMA_DEFAULT_ORIGIN')

    def test_schema_default_origin_labels_do_not_enter_semantic_fingerprint(self):
        self.request['schema']['properties']['count']['default']=7;a=self.data()
        self.request['schema_defaults'].update(source_id='another:schema',pointer='/elsewhere');b=self.data()
        self.assertEqual(a['fingerprint_id'],b['fingerprint_id']);self.assertEqual(a['identity_payload'],b['identity_payload']);self.assertNotEqual(a['leaves']['/count']['origin'],b['leaves']['/count']['origin'])

    def test_schema_default_pointer_escaping_and_reference_looking_text_are_literal(self):
        self.request['schema']['properties']['a/b~c']={'type':'string','default':'${secret.credential}'}
        data=self.data();self.assertEqual(data['effective']['entries']['a/b~c'],fixtures.tagged('${secret.credential}'))
        self.assertEqual(data['leaves']['/a~1b~0c']['origin']['pointer'],'/schema/properties/a~1b~0c/default')

    def test_array_item_default_never_creates_or_rewrites_array_elements(self):
        self.request['schema']['properties']['names']['items']['default']='item';self.request['schema']['properties']['names']['default']=[]
        self.assertEqual(self.data()['effective']['entries']['names'],fixtures.tagged([]))

    def test_tag_shaped_default_object_is_data_not_a_value_or_reference(self):
        self.request['schema']['properties']['literal']={'type':'object','properties':{'tag':{'type':'string'},'value':{'type':'string'}},'additionalProperties':False,'default':{'tag':'text','value':'${parameter.x}'}}
        self.assertEqual(self.data()['effective']['entries']['literal'],fixtures.tagged({'tag':'text','value':'${parameter.x}'}))

    def test_default_keyword_without_explicit_lowering_origin_remains_unsupported(self):
        self.request.pop('schema_defaults');self.request['schema']['properties']['count']['default']=7;self.rejects('UNSUPPORTED_CONFIG_SCHEMA')

    def test_large_default_array_exhausts_shared_work_budget_without_partial_result(self):
        self.request['schema']['properties']['names']['default']=['x']*300
        result=self.call();self.assertNotEqual(result.returncode,0);data=json.loads(result.stdout)
        self.assertEqual(data['error']['code'],'RESOURCE_LIMIT');self.assertIsNone(data['data'])

    def test_unknown_default_object_field_is_rejected_even_if_higher_layer_is_valid(self):
        self.request['schema']['properties']['options']['default']={'unknown':1};self.values(4,{'options':{'left':'valid'}});self.rejects('UNKNOWN_CONFIG_FIELD')

    def test_schema_default_does_not_bypass_invocation_override_permissions(self):
        self.request['schema']['properties']['count']['default']=7;self.request['invocation_overrides']=[];self.values(5,{'count':7});self.rejects('FORBIDDEN_CONFIG_OVERRIDE')

    def test_delivered_default_schema_example_matches_native_lowering(self):
        from jsonschema import Draft202012Validator
        schema=json.loads((fixtures.ROOT/'schemas/config-request.schema.json').read_text());Draft202012Validator.check_schema(schema)
        self.request=json.loads((fixtures.ROOT/'tests/fixtures/config/schema-defaults.json').read_text());Draft202012Validator(schema).validate(self.request)
        self.assertEqual(self.data()['effective'],fixtures.tagged({'count':7,'nullable':None}))


# These tests prove default resolution and results, not elapsed time, so each workspace binds the
# candidate with only its wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class DefaultWorker(unittest.TestCase):
    setUpClass=classmethod(build_journey_cli)
    setUp=setup_workspace
    argv=source_argv
    call=call_source

    def source_for(self,override=False):
        request={'schema_version':1,'schema':{'type':'object','properties':{'count':{'type':'integer','default':7},'nullable':{'type':['null','string'],'default':None},'missing':{'type':'string'}},'additionalProperties':False},
            'layers':[dict(layer=name,source_id='fixture:'+name,pointer='/'+name,values=fixtures.tagged({'count':1} if name=='engine' else {'count':9,'nullable':None} if override and name=='task' else {})) for name in ('engine','component','project','dag','task','invocation')],
            'invocation_overrides':[],'schema_defaults':{'layer':'component','source_id':'fixture:schema','pointer':'/schema'}}
        self.source.write_text('''from pathlib import Path
from flow_sdk import DAG,task,TaskContext,context_ref
@task(configuration='''+repr(request)+''')
def consume(value,*,context: TaskContext):
    assert value['count']==context.configuration['count']=='''+str(9 if override else 7)+'''
    assert value['nullable'] is None and context.configuration['nullable'] is None
    assert 'missing' not in value and 'missing' not in context.configuration
    Path('''+repr(str(self.marker))+''').write_text('defaults')
    return value['count']
with DAG('defaults') as workflow:
    consume(context_ref('configuration'))
''')

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_DEFAULT_WORKER_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump({'scope':'NATIVE_SCHEMA_DEFAULT_WORKER','observations':cls.observations},stream,indent=2);stream.write('\n')

    def test_schema_defaults_reach_worker_context_and_native_retained_proof(self):
        self.source_for();result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr);self.assertEqual(self.marker.read_text(),'defaults')
        data=json.loads(result.stdout)['data'];resolution=data['configuration_resolutions']['consume']['resolution']
        self.assertEqual(resolution['schema_profile'],'CFG1_STRUCTURAL_DEFAULTS_CANDIDATE');self.assertEqual(resolution['leaves']['/count']['origin']['pointer'],'/schema/properties/count/default')
        self.assertEqual(data['workflow']['tasks']['consume']['outputs']['result']['result']['payload']['value'],fixtures.tagged(7))

    def test_explicit_task_values_override_schema_defaults_in_actual_worker(self):
        self.source_for(True);result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        resolution=json.loads(result.stdout)['data']['configuration_resolutions']['consume']['resolution']
        self.assertEqual(resolution['leaves']['/count']['presence'],'EXPLICIT');self.assertEqual(resolution['leaves']['/nullable']['presence'],'EXPLICIT')

    def test_default_provenance_replay_and_native_inspection_need_no_source(self):
        self.source_for();first=self.call();self.assertEqual(first.returncode,0,first.stdout+first.stderr);self.source.unlink();self.marker.unlink()
        for result in (self.call(),self.call('inspect')):
            self.assertEqual(result.returncode,0,result.stdout+result.stderr);self.assertEqual(json.loads(first.stdout)['data'],json.loads(result.stdout)['data'])
        self.assertFalse(self.marker.exists())
