"""Native typed bindings and phase gates; inspection grants no execution."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from current_cli import build_current_cli

ROOT=Path(__file__).resolve().parents[2]
from wall_clock_profile import bound_profile, wall_clock_incidental
PROFILE=ROOT/'profiles/candidates/builder-linux.json'


def value_map(entries=None):return {'tag':'map','entries':entries or {}}
def text(value):return {'tag':'text','value':value}


# Binding resolution oracles, not elapsed time: every profile these cases bind
# starts from the candidate with only its wall-clock lifetimes raised
# (wall_clock_profile.py).
@wall_clock_incidental
class BindingCli(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations=[]
        cls.flow=build_current_cli(ROOT)

    def setUp(self):
        temp=tempfile.TemporaryDirectory(prefix='binding-cli-');self.addCleanup(temp.cleanup)
        self.root=Path(temp.name);self.input=self.root/'request.json'
        profiles=tempfile.TemporaryDirectory(prefix='binding-cli-profile-');self.addCleanup(profiles.cleanup)
        self.profile=self.candidate=bound_profile(self,PROFILE,profiles.name)
        self.request={'schema_version':1,'phase':'STATIC','bindings':{},'parameters':value_map(),'context':{}}

    def call(self):
        self.input.write_text(json.dumps(self.request))
        result=subprocess.run([str(self.flow),'bindings',str(self.input),'--profile',str(self.profile),'--candidate-profile','--json'],
            capture_output=True,text=True,env={'PATH':'/nonexistent','HOME':str(self.root)})
        self.observations.append({'case':self.id(),'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr});return result

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_BINDING_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump({'scope':'NATIVE_TYPED_BINDING_INSPECTION','observations':cls.observations},stream,indent=2);stream.write('\n')

    def test_static_bindings_preserve_literals_and_defer_runtime_references(self):
        self.request['bindings']={'literal':{'kind':'literal','value':text('${secret:token};upstream.result')},
            'output':{'kind':'output','task_path':'upstream','output_name':'result'},
            'context':{'kind':'context','field':'logical_interval'},'parameter':{'kind':'parameter','name':'threshold'},
            'secret':{'kind':'secret','reference_id':'credential-name','capability_scope':'account-scope'}}
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr);data=json.loads(result.stdout)['data']
        self.assertEqual(data['bindings']['literal']['value'],text('${secret:token};upstream.result'))
        for name in ('output','context','parameter','secret'):
            self.assertEqual(data['bindings'][name]['status'],'DEFERRED');self.assertNotIn('value',data['bindings'][name])
        self.assertFalse(data['execution_authorized'])

    def data(self):
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr);return json.loads(result.stdout)['data']

    def rejects(self,code):
        result=self.call();self.assertNotEqual(result.returncode,0);self.assertEqual(json.loads(result.stdout)['error']['code'],code,result.stdout)

    def test_parameters_bind_only_after_static_phase_and_preserve_present_null(self):
        self.request['phase']='PLAN';self.request['bindings']={'x':{'kind':'parameter','name':'threshold'}}
        self.request['parameters']=value_map({'threshold':{'tag':'null'}})
        row=self.data()['bindings']['x'];self.assertEqual(row,{'status':'READY','value':{'tag':'null'}})
        self.request['phase']='STATIC';self.rejects('BINDING_PHASE_MISMATCH')

    def test_missing_parameter_is_absent_not_a_fabricated_null(self):
        self.request['phase']='PLAN';self.request['bindings']={'x':{'kind':'parameter','name':'missing'}}
        data=self.data();self.assertFalse(data['ready']);self.assertEqual(data['bindings']['x']['status'],'ABSENT')
        self.assertNotIn('value',data['bindings']['x'])

    def test_runtime_context_is_explicit_and_unavailable_interval_remains_absent(self):
        self.request['phase']='RUNTIME';self.request['bindings']={'kind':{'kind':'context','field':'invocation_kind'},'interval':{'kind':'context','field':'logical_interval'}}
        self.request['context']={'invocation_kind':{'presence':'PRESENT','value':text('MANUAL')},'logical_interval':{'presence':'ABSENT'}}
        data=self.data();self.assertEqual(data['bindings']['kind']['value'],text('MANUAL'))
        self.assertEqual(data['bindings']['interval']['status'],'ABSENT');self.assertNotIn('value',data['bindings']['interval'])

    def test_plan_cannot_accept_runtime_context_even_if_caller_supplies_it(self):
        self.request['phase']='PLAN';self.request['context']={'invocation_kind':{'presence':'PRESENT','value':text('MANUAL')}}
        self.rejects('BINDING_PHASE_MISMATCH')

    def test_scheduled_interval_and_partition_are_supplied_not_derived_from_clock(self):
        self.request['phase']='RUNTIME';interval=value_map({'start':text('2026-10-18T00:00:00Z'),'end':text('2026-10-19T00:00:00Z')})
        self.request['bindings']={name:{'kind':'context','field':name} for name in ('logical_interval','partition_key','invocation_kind')}
        self.request['context']={'logical_interval':{'presence':'PRESENT','value':interval},'partition_key':{'presence':'PRESENT','value':text('2026-10-18')},
            'invocation_kind':{'presence':'PRESENT','value':text('SCHEDULED')}}
        data=self.data();self.assertEqual(data['bindings']['logical_interval']['value'],interval);self.assertFalse(data['execution_authorized'])

    def test_present_null_interval_and_unknown_context_field_are_rejected(self):
        self.request['phase']='RUNTIME';self.request['context']={'logical_interval':{'presence':'PRESENT','value':{'tag':'null'}}}
        self.rejects('INVALID_CONTEXT_OBSERVATION')
        self.request['context']={'ambient_environment':{'presence':'ABSENT'}};self.rejects('UNSUPPORTED_CONTEXT_FIELD')

    def test_output_reference_never_becomes_value_from_passive_runtime_inspection(self):
        self.request['phase']='RUNTIME';self.request['bindings']={'x':{'kind':'output','task_path':'producer','output_name':'result'}}
        row=self.data()['bindings']['x'];self.assertEqual(row['required_boundary'],'COMMITTED_OUTPUT_JOIN');self.assertNotIn('value',row)
        self.request['outputs']={'x':text('forged')};self.rejects('INVALID_FIELDS')

    def test_secret_reference_remains_metadata_at_every_inspection_phase(self):
        self.request['bindings']={'x':{'kind':'secret','reference_id':'credential','capability_scope':'account-scope'}}
        for phase in ('STATIC','PLAN','RUNTIME'):
            with self.subTest(phase=phase):
                self.request['phase']=phase;data=self.data();row=data['bindings']['x']
                self.assertEqual(row['required_boundary'],'AUTHORIZED_WORKER');self.assertNotIn('value',row);self.assertFalse(data['secrets_materialized'])

    def test_secret_plaintext_injection_is_rejected_without_echo_or_secret_hash(self):
        sentinel='unpersisted-secret-sentinel-cfg1'
        self.request['bindings']={'x':{'kind':'secret','reference_id':'credential','capability_scope':'account','value':text(sentinel)}}
        result=self.call();self.assertNotEqual(result.returncode,0);self.assertNotIn(sentinel,result.stdout+result.stderr)
        self.assertNotIn('value',json.loads(result.stdout)['error'])

    def test_same_reference_name_does_not_erase_distinct_capability_scope(self):
        self.request['bindings']={'a':{'kind':'secret','reference_id':'credential','capability_scope':'account-a'},'b':{'kind':'secret','reference_id':'credential','capability_scope':'account-b'}}
        rows=self.data()['bindings'];self.assertNotEqual(rows['a']['binding'],rows['b']['binding'])

    def test_invalid_binding_shapes_and_empty_references_refuse(self):
        for declaration in ({'kind':'literal','value':text('ok'),'extra':True},{'kind':'parameter','name':''},
            {'kind':'output','task_path':'../producer','output_name':'result'},{'kind':'secret','reference_id':'credential','capability_scope':''}):
            with self.subTest(declaration=declaration):
                self.request['bindings']={'x':declaration};self.assertNotEqual(self.call().returncode,0)

    def test_unknown_phase_and_untyped_reference_string_are_not_interpreted(self):
        self.request['phase']='IMPORT';self.rejects('UNSUPPORTED_BINDING_PHASE')
        self.request['phase']='STATIC';self.request['bindings']={'x':'${producer.result}'};self.rejects('INVALID_BINDING')

    def test_delivered_binding_example_preserves_deferred_authority_boundaries(self):
        from jsonschema import Draft202012Validator
        from referencing import Registry,Resource
        self.request=json.loads((ROOT/'tests/fixtures/config/binding-phases.json').read_text())
        schema=json.loads((ROOT/'schemas/binding-request.schema.json').read_text());records=json.loads((ROOT/'schemas/records.schema.json').read_text())
        registry=Registry().with_resource(records['$id'],Resource.from_contents(records))
        Draft202012Validator.check_schema(schema);Draft202012Validator(schema,registry=registry).validate(self.request)
        data=self.data();self.assertEqual(data['bindings']['threshold']['value'],{'tag':'int','decimal':'7'})
        self.assertEqual(data['bindings']['credential']['required_boundary'],'AUTHORIZED_WORKER')
        self.assertEqual(data['bindings']['input']['required_boundary'],'COMMITTED_OUTPUT_JOIN');self.assertFalse(data['execution_authorized'])

    def test_binding_work_budget_is_reserved_for_supplied_value_trees(self):
        from test_environment_store import content_id
        profile=json.loads(self.candidate.read_text());profile.pop('profile_id');profile['limits']['schema_work']='3'
        profile['profile_id']=content_id('profile',profile);self.profile=self.root/'bounded-profile.json';self.profile.write_text(json.dumps(profile))
        self.request['phase']='PLAN';self.request['parameters']=value_map({'x':{'tag':'list','items':[text('a'),text('b'),text('c')]}})
        self.rejects('RESOURCE_LIMIT')
