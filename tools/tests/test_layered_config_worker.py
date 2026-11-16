"""Actual native six-layer configuration consumption and retained provenance."""
import json
import os
from pathlib import Path
import unittest
import subprocess
import sys
import test_source_cli as fixtures
from store_fixtures import database


class LayeredConfigWorker(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixtures.SourceCli.setUpClass.__func__(cls)
        built=subprocess.run(['cargo','build','--locked','--offline','-p','flow-runtime','--example','trusted_builder','-p','flow-store','--example','execution_policy'],cwd=fixtures.ROOT,
            env=dict(os.environ,CARGO_HOME=str(fixtures.ROOT/'.cargo-home')),capture_output=True,text=True)
        if built.returncode:raise AssertionError(built.stderr)
        target=fixtures.ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'debug/examples'
        cls.builder_driver=target/'trusted_builder';cls.policy_driver=target/'execution_policy'
    setUp=fixtures.SourceCli.setUp
    argv=fixtures.SourceCli.argv
    call=fixtures.SourceCli.call

    def request(self):
        layers=[]
        for index,name in enumerate(('engine','component','project','dag','task','invocation'),1):
            entries={'count':{'tag':'int','decimal':str(index)},'names':{'tag':'list','items':[{'tag':'text','value':name}]}}
            if name=='engine':entries['nullable']={'tag':'null'}
            layers.append(dict(layer=name,source_id='fixture:'+name,pointer='/'+name,values={'tag':'map','entries':entries}))
        return dict(schema_version=1,schema={'type':'object','properties':{'count':{'type':'integer'},'names':{'type':'array','items':{'type':'string'}},'nullable':{'type':['null','string']},'missing':{'type':'string'}},'additionalProperties':False},layers=layers,invocation_overrides=['/count','/names'])

    def source_for(self,request):
        self.source.write_text('''from pathlib import Path
from flow_sdk import DAG,task,TaskContext,context_ref
REQUEST='''+repr(request)+'''
@task(configuration=REQUEST)
def consume(value,*,context: TaskContext):
    assert value['count']==context.configuration['count'] and value['names']==list(context.configuration['names'])
    assert value['nullable'] is context.configuration['nullable'] and 'missing' not in value
    assert context.configuration['count']==6
    assert context.configuration['names']==('invocation',)
    assert context.configuration['nullable'] is None and 'missing' not in context.configuration
    Path('''+repr(str(self.marker))+''').write_text('configured')
    return context.configuration['count']
with DAG('configured') as workflow:
    consume(context_ref('configuration'))
''')

    def construction(self):
        with database(self.workspace/'metadata.sqlite') as connection:
            return json.loads(connection.execute("SELECT body FROM constructions WHERE state='COMMITTED'").fetchone()[0])

    def refused(self,code):
        result=self.call();self.assertNotEqual(result.returncode,0);self.assertEqual(json.loads(result.stdout)['error']['code'],code)
        self.assertFalse(self.marker.exists())
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM constructions WHERE state='COMMITTED'").fetchone()[0],0)
        return result

    def proposal_control(self,mode):
        input_path=self.root/'input.json'
        description=subprocess.run([str(self.policy_driver),'describe-capture',str(self.workspace),str(fixtures.PROFILE),'command:r128:'+'0'*32,str(input_path)],capture_output=True,text=True,timeout=10)
        self.assertEqual(description.returncode,0,description.stderr)
        input_path.write_text(json.dumps(dict(interpreter=sys.executable,source_path=str(self.source),cwd=str(self.root),capture_policy_id=json.loads(description.stdout)['record_id'])))
        argv=[str(self.builder_driver),mode,str(self.workspace),str(fixtures.PROFILE),str(input_path),'--trust-project']
        result=subprocess.run(argv,capture_output=True,text=True,timeout=15)
        self.observations.append(dict(case=self.id(),argv=argv,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))
        return result

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_LAYERED_CONFIG_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(fixtures.ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump({'scope':'LAYERED_CONFIG_WORKER_CANDIDATE','observations':cls.observations},stream,indent=2);stream.write('\n')

    def test_six_layer_effective_configuration_reaches_real_worker_and_native_context(self):
        self.source_for(self.request());result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertEqual(self.marker.read_text(),'configured');construction=self.construction()
        resolution=construction['configuration_resolutions']['consume']['resolution']
        self.assertEqual(resolution['effective'],construction['definition']['payload']['tasks'][0]['configuration'])
        self.assertEqual(resolution['leaves']['/count']['origin'],{'layer':'invocation','source_id':'fixture:invocation','pointer':'/invocation/count'})
        self.assertEqual(resolution['leaves']['/nullable']['presence'],'DEFAULTED');self.assertEqual(resolution['leaves']['/missing'],{'presence':'ABSENT','origin':None})
        self.assertEqual(json.loads(result.stdout)['data']['workflow']['tasks']['consume']['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'6'})
        self.assertEqual(json.loads(result.stdout)['data']['configuration_resolutions'],construction['configuration_resolutions'])

    def test_forbidden_invocation_configuration_refuses_before_admission(self):
        request=self.request();request['invocation_overrides']=['/names'];self.source_for(request)
        self.refused('FORBIDDEN_CONFIG_OVERRIDE')

    def test_invalid_lower_layer_cannot_be_hidden_by_valid_later_configuration(self):
        request=self.request();request['layers'][0]['values']['entries']['unknown']={'tag':'null'};self.source_for(request)
        self.refused('UNKNOWN_CONFIG_FIELD')

    def test_configuration_integer_is_never_coerced_from_text(self):
        request=self.request();request['layers'][0]['values']['entries']['count']={'tag':'text','value':'1'};self.source_for(request)
        self.refused('CONFIG_TYPE_MISMATCH')

    def test_configuration_schema_default_annotation_is_not_silently_applied(self):
        request=self.request();request['schema']['properties']['count']['default']=42;self.source_for(request)
        self.refused('UNSUPPORTED_CONFIG_SCHEMA')

    def test_compile_and_passive_inspect_retain_origins_without_running_worker(self):
        self.source_for(self.request());compiled=self.call('compile');self.assertEqual(compiled.returncode,0,compiled.stdout+compiled.stderr)
        self.assertFalse(self.marker.exists());self.source.unlink();inspected=self.call('inspect')
        self.assertEqual(inspected.returncode,0,inspected.stdout+inspected.stderr);self.assertEqual(json.loads(compiled.stdout)['data'],json.loads(inspected.stdout)['data'])
        leaves=json.loads(inspected.stdout)['data']['configuration_resolutions']['consume']['resolution']['leaves']
        self.assertEqual(leaves['/nullable']['value'],{'tag':'null'});self.assertNotIn('value',leaves['/missing'])

    def test_origin_label_changes_preserve_semantic_configuration_fingerprint(self):
        request=self.request();self.source_for(request);first=self.call('compile');self.assertEqual(first.returncode,0,first.stdout+first.stderr)
        for layer in request['layers']:layer['source_id']='another:'+layer['layer']
        self.source_for(request);second=self.call('compile',intent='command:r128:'+'c'*32);self.assertEqual(second.returncode,0,second.stdout+second.stderr)
        a=json.loads(first.stdout)['data']['configuration_resolutions']['consume']['resolution'];b=json.loads(second.stdout)['data']['configuration_resolutions']['consume']['resolution']
        self.assertEqual(a['fingerprint_id'],b['fingerprint_id']);self.assertEqual(a['identity_payload'],b['identity_payload']);self.assertNotEqual(a['leaves']['/count']['origin'],b['leaves']['/count']['origin'])

    def test_effective_configuration_change_reaches_worker_and_changes_definition(self):
        request=self.request();self.source_for(request);first=self.call();self.assertEqual(first.returncode,0,first.stdout+first.stderr)
        request['layers'][-1]['values']['entries']['count']['decimal']='7';self.source_for(request)
        self.source.write_text(self.source.read_text().replace("context.configuration['count']==6","context.configuration['count']==7"))
        second=self.call(intent='command:r128:'+'c'*32);self.assertEqual(second.returncode,0,second.stdout+second.stderr)
        a=json.loads(first.stdout)['data'];b=json.loads(second.stdout)['data'];self.assertNotEqual(a['definition_ref']['definition_id'],b['definition_ref']['definition_id'])
        self.assertNotEqual(a['configuration_resolutions']['consume']['resolution']['fingerprint_id'],b['configuration_resolutions']['consume']['resolution']['fingerprint_id'])
        self.assertEqual(b['workflow']['tasks']['consume']['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'7'})

    def test_unknown_configuration_task_path_is_not_ignored(self):
        self.source_for(self.request());self.source.write_text(self.source.read_text()+'''\ndef build_definition(c):
    result=workflow.definition(c)
    result['configuration_requests']['ghost']=result['configuration_requests'].pop('consume')
    return result
''');self.refused('CONFIG_TASK_NOT_FOUND')

    def test_literal_configuration_and_layer_request_cannot_silently_override_each_other(self):
        self.source_for(self.request());self.source.write_text(self.source.read_text()+'''\ndef build_definition(c):
    result=workflow.definition(c)
    result['tasks'][0]['configuration']={'tag':'map','entries':{'count':{'tag':'int','decimal':'99'}}}
    return result
''');self.refused('AMBIGUOUS_TASK_CONFIGURATION')

    def test_layered_configuration_terminal_replay_needs_no_source(self):
        self.source_for(self.request());first=self.call();self.assertEqual(first.returncode,0,first.stdout+first.stderr)
        self.source.unlink();self.marker.unlink();second=self.call();self.assertEqual(second.returncode,0,second.stdout+second.stderr)
        self.assertEqual(json.loads(first.stdout)['data'],json.loads(second.stdout)['data']);self.assertFalse(self.marker.exists())

    def test_repeated_task_calls_each_get_native_resolved_configuration(self):
        self.source_for(self.request());self.source.write_text(self.source.read_text().replace(".write_text('configured')",".open('a').write(context.task_path+'\\n')")+"\nwith workflow:\n    consume(context_ref('configuration'))\n")
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertEqual(self.marker.read_text(),'consume\nconsume_2\n');data=json.loads(result.stdout)['data']
        self.assertEqual(set(data['configuration_resolutions']),{'consume','consume_2'})
        for task in data['workflow']['tasks'].values():self.assertEqual(task['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'6'})

    def test_store_recomputes_configuration_proof_before_atomic_construction_commit(self):
        self.source_for(self.request());result=self.proposal_control('invalid-configuration-proof')
        self.assertNotEqual(result.returncode,0);self.assertIn('CONFIGURATION_BINDING_MISMATCH',result.stderr);self.assertFalse(self.marker.exists())
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM constructions WHERE state='COMMITTED'").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='definition'").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM launches WHERE state='QUIESCENT'").fetchone()[0],1)

    def test_committed_construction_cannot_replay_with_omitted_configuration_proof(self):
        self.source_for(self.request());result=self.proposal_control('configuration-omission-repeat')
        self.assertEqual(result.returncode,0,result.stdout+result.stderr);data=json.loads(result.stdout)
        self.assertEqual(data['conflicting_configuration_repeat_error'],'CONSTRUCTION_OUTCOME_CONFLICT')
        self.assertEqual(self.construction()['configuration_resolutions'],data['receipt']['configuration_resolutions']);self.assertFalse(self.marker.exists())
