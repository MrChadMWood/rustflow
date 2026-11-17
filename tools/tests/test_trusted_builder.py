"""Actual approved source import and native validation; no task body execution."""
import json
import os
from pathlib import Path
import select
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from store_fixtures import database

ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT/'profiles/candidates/builder-linux.json'


class TrustedBuilder(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations = []
        build = subprocess.run(['cargo','build','--locked','--offline','-p','flow-runtime','--example','trusted_builder','--example','task_context','--example','sibling_workers','--example','python_bootstrap',
            '--example','gated_command','-p','flow-store','--example','source_capture','--example','execution_policy','-p','flow-cli','--bin','flow'],cwd=ROOT,
            env=dict(os.environ,CARGO_HOME=str(ROOT/'.cargo-home')),capture_output=True,text=True)
        if build.returncode: raise AssertionError('Trusted builder must build: '+build.stderr)
        target = ROOT/os.environ.get('CARGO_TARGET_DIR','target')
        cls.driver = target/'debug/examples/trusted_builder'; cls.gate = target/'debug/examples/gated_command'; cls.flow = target/'debug/flow'
        cls.source_inspector = target/'debug/examples/source_capture'
        cls.task_driver = target/'debug/examples/task_context'
        cls.sibling_driver=target/'debug/examples/sibling_workers'
        cls.policy_driver=target/'debug/examples/execution_policy'
        cls.bootstrap_driver=target/'debug/examples/python_bootstrap'

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get('RUSTFLOW_BUILDER_EVIDENCE')
        if destination:
            if not Path(destination).resolve().is_relative_to(ROOT/'target'): raise AssertionError('Evidence path')
            with Path(destination).open('x') as stream:
                json.dump({'scope':'TRUSTED_BUILDER_CANDIDATE','observations':cls.observations},stream,indent=2); stream.write('\n')

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='trusted-builder-',dir=os.environ.get('FLOW_NATIVE_TEST_FIXTURE_ROOT', ROOT/'target')); self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name); self.workspace = self.root/'workspace'
        self.profile=getattr(self, 'profile_path', PROFILE)
        self.source = self.root/'builder.py'; self.input = self.root/'input.json'
        self.import_marker = self.root/'imported'; self.task_marker = self.root/'task-ran'
        initialized = subprocess.run([str(self.flow),'init','--workspace',str(self.workspace),'--profile',str(self.profile),
            '--candidate-profile','--intent','command:r128:'+'a'*32,'--json'],capture_output=True,text=True,timeout=10)
        self.assertEqual(initialized.returncode,0,initialized.stdout+initialized.stderr)
        self.source.write_text(self.builder_source())
        description=subprocess.run([str(self.policy_driver),'describe-capture',str(self.workspace),str(self.profile),
            'command:r128:'+'0'*32,str(self.input)],capture_output=True,text=True,timeout=10)
        self.assertEqual(description.returncode,0,description.stderr)
        capture_policy_id=json.loads(description.stdout)['record_id']
        self.input.write_text(json.dumps({'interpreter':sys.executable,'source_path':str(self.source),'cwd':str(self.root),
            'capture_policy_id':capture_policy_id}))

    def builder_source(self, extra=''):
        return f'''from pathlib import Path
Path({str(self.import_marker)!r}).write_text("imported")
{extra}
def run(context):
    Path({str(self.task_marker)!r}).write_text("task body")
def build_definition(c):
    task = dict(path="task", implementation=dict(kind="python",module=c["module_name"],qualname="run",source_identity=c["implementation_identity"],environment_id=c["environment_id"]),
        bindings={{}},outputs=[dict(name="result",optional=False,codec="json",codec_version="1",schema_id=None,managed=True)],control_rule="all_success",
        effect_contract=dict(kind="OPAQUE",adapter_id=None,scope_id=None,dedup_contract_id=None),
        dependency_contract=dict(mode="OPAQUE_NONCACHEABLE",code_ids=[c["implementation_identity"]],environment_id=c["environment_id"],context_fields=[],scope_observation_ids=[]),
        configuration={{"tag":"map","entries":{{}}}},execution_policy_id=c["policy_id"],resources=c["resources"],mapping_id=None,partition_policy_id=None,branch_contract_id=None,continuation_contract_id=None,required_validator_ids=[])
    return dict(dag_id="built",tasks=[task],edges=[],component_lock_ids=[],construction_observation_ids=[],parameters={{"tag":"map","entries":{{}}}},schedule_id=None,partition_policy_ids=[],required_outputs=[],operational_policy_id=c["policy_id"])
'''

    def argv(self, mode, trust=True):
        args = [str(self.driver),mode,str(self.workspace),str(self.profile),str(self.input)]
        return args+(['--trust-project'] if trust else [])

    def call(self, mode='build', trust=True):
        result = subprocess.run(self.argv(mode,trust),capture_output=True,text=True,timeout=15)
        self.observations.append({'case':self.id(),'mode':mode,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result

    def paused(self, mode):
        process = subprocess.Popen(self.argv(mode),stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        def cleanup():
            if process.poll() is None: process.kill()
            process.communicate(timeout=10)
            self.observations.append({'case':self.id(),'owner_pid':process.pid,'returncode':process.returncode})
        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout],[],[],10)[0])
        line = process.stdout.readline(); self.assertTrue(line,process.stderr.read() if process.poll() is not None else 'missing readiness')
        ready = json.loads(line); self.observations.append({'case':self.id(),'ready':ready})
        return process,ready

    def test_explicit_trust_is_required_before_any_source_import(self):
        result = self.call(trust=False)
        self.assertIn('TRUST_REQUIRED',result.stderr); self.assertFalse(self.import_marker.exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='approval'").fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT count(*) FROM launches').fetchone()[0],0)

    def authoring_source(self,source=None):
        text=(ROOT/'tests/fixtures/minimal/two_tasks.py').read_text() if source is None else source
        self.source.write_text('TASK_MARKER='+repr(str(self.task_marker))+'\n'+text)

    def test_ordinary_two_task_declarations_build_natively_without_task_bodies_or_custom_manifest(self):
        self.authoring_source();result=self.call();self.assertEqual(result.returncode,0,result.stderr)
        data=json.loads(result.stdout);definition=data['definition']['payload']
        self.assertEqual(definition['dag_id'],'minimal');self.assertFalse(self.task_marker.exists())
        self.assertEqual([task['path'] for task in definition['tasks']],['consume','produce'])
        consumer=definition['tasks'][0];self.assertEqual(consumer['bindings']['value'],{'kind':'output','task_path':'produce','output_name':'result'})
        self.assertEqual(definition['edges'],[{'from_task':'produce','to_task':'consume','kind':'DATA','output_name':'result','input_name':'value'}])
        for task in definition['tasks']:
            self.assertEqual(task['dependency_contract']['mode'],'OPAQUE_NONCACHEABLE')
            self.assertEqual(task['implementation']['module'],'rustflow_captured')
            self.assertEqual(task['implementation']['qualname'],task['path']+'.__wrapped__')
        import hashlib
        environment_id=consumer['implementation']['environment_id']
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            environment=json.loads(connection.execute('SELECT canonical_body FROM records WHERE record_id=?',(environment_id,)).fetchone()[0])
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)
        sdk=[item for item in environment['dependency_files'] if item['path']=='builtin:flow_sdk/authoring.py']
        self.assertEqual(len(sdk),1);self.assertEqual(sdk[0]['digest'],'sha256:'+hashlib.sha256((ROOT/'python/flow_sdk/authoring.py').read_bytes()).hexdigest())
        self.source.unlink();inspected=subprocess.run([str(self.flow),'inspect','--workspace',str(self.workspace),
            '--profile',str(PROFILE),'--candidate-profile','--json'],env={'PATH':'/nonexistent','HOME':str(self.root)},capture_output=True,text=True,timeout=10)
        self.assertEqual(inspected.returncode,0,inspected.stderr);self.assertFalse(self.task_marker.exists())

    def test_authoring_decorated_dag_records_typed_literals_without_calling_tasks(self):
        self.authoring_source('''from flow_sdk import dag, task
@task
def echo(value):
    raise RuntimeError('must not execute')
@dag(dag_id='decorated')
def pipeline():
    echo({'none':None,'flag':True,'count':7,'text':'${produce.result}'})
workflow=pipeline()
''')
        result=self.call();self.assertEqual(result.returncode,0,result.stderr)
        value=json.loads(result.stdout)['definition']['payload']['tasks'][0]['bindings']['value']
        self.assertEqual(value,{'kind':'literal','value':{'tag':'map','entries':{'none':{'tag':'null'},'flag':{'tag':'bool','value':True},
            'count':{'tag':'int','decimal':'7'},'text':{'tag':'text','value':'${produce.result}'}}}})

    def test_authoring_closure_rejects_with_explicit_diagnostic_without_body(self):
        self.authoring_source('''from flow_sdk import DAG, task
def make_task():
    @task
    def nested():
        raise RuntimeError('must not execute')
    return nested
with DAG('bad') as workflow:
    make_task()()
''')
        result=self.call();self.assertIn('UNSUPPORTED_PYTHON_CALLABLE',result.stderr);self.assertFalse(self.task_marker.exists())

    def test_native_authoring_graph_cycle_rejects_before_definition_commit(self):
        self.authoring_source((ROOT/'tests/fixtures/minimal/two_tasks.py').read_text()+'\nsecond >> first\n')
        result=self.call();self.assertIn('GRAPH_CYCLE',result.stderr);self.assertFalse(self.task_marker.exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='definition'").fetchone()[0],0)

    def test_authoring_duplicate_explicit_task_path_is_not_automatically_renamed(self):
        self.authoring_source('''from flow_sdk import DAG, task
@task(task_id='same')
def a():pass
@task(task_id='same')
def b():pass
with DAG('bad') as workflow:
    a()
    b()
''')
        result=self.call();self.assertIn('INVALID_AUTHORING_DEFINITION',result.stderr)

    def forged_authoring_graph(self,mutation,error):
        self.authoring_source((ROOT/'tests/fixtures/minimal/two_tasks.py').read_text()+
            '\ndef build_definition(c):\n    data=workflow.definition(c)\n    '+mutation+'\n    return data\n')
        result=self.call();self.assertIn(error,result.stderr);self.assertFalse(self.task_marker.exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='definition'").fetchone()[0],0)

    def test_native_graph_rejects_forged_unknown_task_reference(self):
        self.forged_authoring_graph("data['edges'][0]['from_task']='missing'; data['tasks'][1]['bindings']['value']['task_path']='missing'",'UNKNOWN_TASK_REFERENCE')

    def test_native_graph_requires_data_edge_for_each_output_binding(self):
        self.forged_authoring_graph("data['edges']=[]",'MISSING_DATA_EDGE')

    def test_native_graph_rejects_duplicate_data_edges(self):
        self.forged_authoring_graph("data['edges']+=data['edges']",'DUPLICATE_EDGE')

    def test_native_graph_rejects_unknown_output_even_with_matching_binding(self):
        self.forged_authoring_graph("data['edges'][0]['output_name']='missing'; data['tasks'][1]['bindings']['value']['output_name']='missing'",'UNKNOWN_OUTPUT_REFERENCE')

    def test_authoring_unknown_codec_has_no_pickle_fallback(self):
        self.authoring_source('''from flow_sdk import DAG, task
@task(codec='pickle')
def a():
    raise RuntimeError('must not execute')
with DAG('bad') as workflow:
    a()
''')
        result=self.call();self.assertIn('UNSUPPORTED_AUTHORING_CODEC',result.stderr)

    def test_authoring_async_dag_is_not_silently_compiled_as_an_empty_graph(self):
        self.authoring_source('''from flow_sdk import dag
@dag
async def pipeline():
    raise RuntimeError('unawaited construction must reject')
workflow=pipeline()
''')
        result=self.call();self.assertNotEqual(result.returncode,0)
        self.assertIn('UNSUPPORTED_PYTHON_CALLABLE',result.stderr)

    def test_authoring_async_generator_task_is_explicitly_unsupported(self):
        self.authoring_source('''from flow_sdk import DAG,task
@task
async def values():
    yield 1
with DAG('bad') as workflow:
    values()
''')
        result=self.call();self.assertNotEqual(result.returncode,0)
        self.assertIn('UNSUPPORTED_PYTHON_CALLABLE',result.stderr)

    def test_native_builder_partial_frame_budget_prevents_source_import(self):
        from test_environment_store import content_id
        profile=json.loads(PROFILE.read_text());profile.pop('profile_id');profile['limits']['ipc_partial_bytes']='4'
        profile['profile_id']=content_id('profile',profile)
        selected=self.root/'small-partial-profile.json';selected.write_text(json.dumps(profile))
        workspace=self.root/'small-partial-workspace'
        initialized=subprocess.run([str(self.flow),'init','--workspace',str(workspace),'--profile',str(selected),
            '--candidate-profile','--intent','command:r128:'+'a'*32,'--json'],capture_output=True,text=True,timeout=10)
        self.assertEqual(initialized.returncode,0,initialized.stdout+initialized.stderr)
        description=subprocess.run([str(self.policy_driver),'describe-capture',str(workspace),str(selected),
            'command:r128:'+'0'*32,str(self.input)],capture_output=True,text=True,timeout=10)
        self.assertEqual(description.returncode,0,description.stderr)
        config=json.loads(self.input.read_text());config['capture_policy_id']=json.loads(description.stdout)['record_id']
        self.input.write_text(json.dumps(config))
        result=subprocess.run([str(self.driver),'build',str(workspace),str(selected),str(self.input),'--trust-project'],
            capture_output=True,text=True,timeout=15)
        self.observations.append({'case':self.id(),'profile':profile,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        self.assertNotEqual(result.returncode,0,'A finite partial-buffer cap must not be ignored')
        self.assertIn('RESOURCE_LIMIT',result.stderr)
        self.assertFalse(self.import_marker.exists());self.assertFalse(self.task_marker.exists())
        self.assert_stopped_launch(workspace)

    def assert_stopped_launch(self,workspace):
        with database(f'file:{workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            rows=connection.execute('SELECT body FROM launches').fetchall();self.assertEqual(len(rows),1)
            body=json.loads(rows[0][0])
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='definition'").fetchone()[0],0)
        observed=subprocess.run([str(self.gate),'observe-death',json.dumps(body['process'])],capture_output=True,text=True,timeout=5)
        self.assertEqual(observed.returncode,0,observed.stderr)
        self.observations.append({'case':self.id(),'event':'rejected_frame_worker_death_observed','process':body['process'],
            'stdout':observed.stdout,'stderr':observed.stderr})

    def test_native_bootstrap_rejects_unsupported_total_budget_before_launch(self):
        from test_environment_store import content_id
        profile=json.loads(PROFILE.read_text());profile.pop('profile_id');profile['limits']['ipc_total_bytes']='1500'
        profile['profile_id']=content_id('profile',profile)
        selected=self.root/'small-total-profile.json';selected.write_text(json.dumps(profile));workspace=self.root/'small-total-workspace'
        initialized=subprocess.run([str(self.flow),'init','--workspace',str(workspace),'--profile',str(selected),
            '--candidate-profile','--intent','command:r128:'+'a'*32,'--json'],capture_output=True,text=True,timeout=10)
        self.assertEqual(initialized.returncode,0,initialized.stdout+initialized.stderr)
        path=self.root/'bootstrap-bounded.json';path.write_text(json.dumps({'interpreter':sys.executable,'cwd':str(self.root)}))
        result=subprocess.run([str(self.bootstrap_driver),'run',str(workspace),str(selected),str(path)],capture_output=True,text=True,timeout=15)
        self.observations.append({'case':self.id(),'profile':profile,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        self.assertNotEqual(result.returncode,0);self.assertIn('UNSUPPORTED_PROFILE',result.stderr)
        self.assertFalse(self.import_marker.exists());self.assertFalse(self.task_marker.exists())
        with database(f'file:{workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM launches').fetchone()[0],0)

    def test_identical_interpreter_bytes_under_an_unqualified_prefix_reject(self):
        copied = self.root/'unqualified-python'; shutil.copy2(sys.executable,copied)
        config = json.loads(self.input.read_text()); config['interpreter'] = str(copied)
        self.input.write_text(json.dumps(config))
        result = self.call(); self.assertIn('INTERPRETER_LOCATION_MISMATCH',result.stderr)
        self.assertFalse(self.import_marker.exists())

    def test_comments_change_provenance_but_not_compiled_semantic_identity(self):
        first = self.call(); self.assertEqual(first.returncode,0,first.stderr)
        first = json.loads(first.stdout)
        self.source.write_text('# another comment\n\n'+self.builder_source())
        self.workspace = self.root/'comment-workspace'
        initialized = subprocess.run([str(self.flow),'init','--workspace',str(self.workspace),'--profile',str(PROFILE),
            '--candidate-profile','--intent','command:r128:'+'a'*32,'--json'],capture_output=True,text=True,timeout=10)
        self.assertEqual(initialized.returncode,0,initialized.stderr)
        second = self.call(); self.assertEqual(second.returncode,0,second.stderr)
        second = json.loads(second.stdout)
        self.assertEqual(first['definition']['record_id'],second['definition']['record_id'])
        self.assertEqual(first['implementation_identity'],second['implementation_identity'])
        self.assertNotEqual(first['source_map']['record_id'],second['source_map']['record_id'])

    def test_source_waits_for_both_native_permission_and_compile_grant(self):
        for mode in ('before-permission','before-compile'):
            # Each mode needs a fresh workspace because interrupted launches block replacement.
            if mode == 'before-compile':
                self.workspace = self.root/'second-workspace'
                result = subprocess.run([str(self.flow),'init','--workspace',str(self.workspace),'--profile',str(PROFILE),
                    '--candidate-profile','--intent','command:r128:'+'a'*32,'--json'],capture_output=True,text=True,timeout=10)
                self.assertEqual(result.returncode,0,result.stderr)
            process,ready = self.paused(mode)
            self.assertFalse(self.import_marker.exists()); self.assertFalse(self.task_marker.exists())
            process.kill(); process.wait(timeout=5)
            observed = subprocess.run([str(self.gate),'observe-death',json.dumps(ready['process'])],capture_output=True,text=True,timeout=5)
            self.assertEqual(observed.returncode,0,observed.stderr)
            self.assertFalse(self.import_marker.exists())

    def test_approved_retained_source_produces_native_validated_model(self):
        process,_ = self.paused('before-compile')
        self.source.write_text('raise RuntimeError("changed original must never be imported")\n')
        output,error = process.communicate(input='release\n',timeout=15)
        self.assertEqual(process.returncode,0,error)
        result = json.loads(output)
        self.assertEqual(self.import_marker.read_text(),'imported'); self.assertFalse(self.task_marker.exists())
        self.assertEqual(result['definition']['payload']['dag_id'],'built')
        self.assertEqual(result['construction_status'],'OPAQUE_NONCACHEABLE')
        self.assertTrue(result['process_result']['quiescent'])
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='definition'").fetchone()[0],1)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='source_map'").fetchone()[0],1)
        view_input = self.root/'view.json'
        view_input.write_text(json.dumps({'source_map_id':result['source_map']['record_id'],'definition_id':result['definition']['record_id']}))
        view = subprocess.run([str(self.source_inspector),'inspect-map',str(self.workspace),str(PROFILE),
            'command:r128:'+'9'*32,str(view_input)],capture_output=True,text=True,timeout=10)
        self.assertEqual(view.returncode,0,view.stderr)
        self.assertTrue(json.loads(view.stdout)['retained_bytes_verified'])
        self.observations.append({'case':self.id(),'event':'grouped_members_passive_inspection','stdout':view.stdout})

    def test_protocol_shaped_stdout_is_only_log_data(self):
        self.source.write_text(self.builder_source('print(\'{"kind":"CANDIDATE","definition":{"fake":true}}\')'))
        result = self.call(); self.assertEqual(result.returncode,0,result.stderr)
        result = json.loads(result.stdout)
        self.assertEqual(result['definition']['payload']['dag_id'],'built')
        self.assertIn(b'"fake":true',bytes.fromhex(result['process_result']['log_hex']))

    def test_invalid_builder_model_cannot_be_registered(self):
        self.source.write_text('def build_definition(c):\n    return {"dag_id":"invalid", "claimed_success":True}\n')
        result = self.call(); self.assertNotEqual(result.returncode,0)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='definition'").fetchone()[0],0)

    def test_valid_shaped_foreign_environment_claim_rejects(self):
        source = self.builder_source().replace('    return dict(dag_id=',
            '    task["implementation"]["environment_id"] = "environment:sha256:" + "f"*64\n    return dict(dag_id=')
        self.source.write_text(source)
        result = self.call(); self.assertIn('BUILDER_BINDING_MISMATCH',result.stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='definition'").fetchone()[0],0)

    def test_ambiguous_output_names_from_builder_reject(self):
        self.source.write_text(self.builder_source().replace('    return dict(dag_id=',
            '    task["outputs"].append(dict(task["outputs"][0]))\n    return dict(dag_id='))
        result = self.call(); self.assertIn('IDENTIFIER_COLLISION',result.stderr)

    def test_returned_independent_task_order_is_normalized(self):
        flag = self.root/'reverse-order'
        source = self.builder_source().replace('    return dict(dag_id=',
            '    other = dict(task); other["path"] = "another"\n    tasks = [task,other]\n'
            +f'    if Path({str(flag)!r}).exists(): tasks.reverse()\n    return dict(dag_id=')
        source = source.replace('tasks=[task],edges=[]','tasks=tasks,edges=[]')
        self.source.write_text(source)
        first = self.call(); self.assertEqual(first.returncode,0,first.stderr)
        first = json.loads(first.stdout)
        flag.touch(); self.workspace = self.root/'order-workspace'
        initialized = subprocess.run([str(self.flow),'init','--workspace',str(self.workspace),'--profile',str(PROFILE),
            '--candidate-profile','--intent','command:r128:'+'a'*32,'--json'],capture_output=True,text=True,timeout=10)
        self.assertEqual(initialized.returncode,0,initialized.stderr)
        second = self.call(); self.assertEqual(second.returncode,0,second.stderr)
        second = json.loads(second.stdout)
        self.assertEqual(first['definition']['record_id'],second['definition']['record_id'])
        self.assertEqual([task['path'] for task in second['definition']['payload']['tasks']],['another','task'])

    def test_deadline_and_output_limits_stop_uncooperative_builder(self):
        self.source.write_text('while True: pass\n')
        result = self.call(); self.assertNotEqual(result.returncode,0)
        self.assertIn('DEADLINE',result.stderr)
        self.assertIn('UNFINISHED_LAUNCH',self.call().stderr)

    def test_log_backpressure_is_bounded_while_waiting_for_proposal(self):
        self.source.write_text(self.builder_source('import os\nos.write(1,b"x"*1000000)'))
        result = self.call(); self.assertNotEqual(result.returncode,0)
        self.assertIn('RESOURCE_LIMIT',result.stderr)

    def test_source_cannot_claim_success_by_exiting_before_proposal(self):
        self.source.write_text('import os\nos._exit(0)\n')
        result = self.call(); self.assertNotEqual(result.returncode,0)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='definition'").fetchone()[0],0)

    def test_forged_other_attempt_on_real_control_channel_is_rejected(self):
        self.source.write_text(self.builder_source('import sys\nsys._getframe(1).f_locals["initial"]["binding"]["attempt_id"] = "attempt:r128:" + "f"*32'))
        result = self.call(); self.assertNotEqual(result.returncode,0)
        self.assertIn('BUILDER_BINDING_MISMATCH',result.stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='definition'").fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT state FROM launches').fetchone()[0],'PERMITTED')

    def test_logs_are_drained_during_private_proposal_exchange(self):
        self.source.write_text(self.builder_source('import os, fcntl\nfcntl.fcntl(1, fcntl.F_SETPIPE_SZ, 4096)\nos.write(1, b"x"*50000)'))
        result = self.call(); self.assertEqual(result.returncode,0,result.stderr)
        logs = bytes.fromhex(json.loads(result.stdout)['process_result']['log_hex'])
        self.assertEqual(len(logs),50000,repr(logs[:100]))

    def test_owner_death_during_user_import_stops_observed_builder(self):
        self.source.write_text(self.builder_source('import time\ntime.sleep(30)'))
        process = subprocess.Popen(self.argv('build'),stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        def cleanup():
            if process.poll() is None: process.kill()
            process.communicate(timeout=10)
        self.addCleanup(cleanup)
        deadline = time.monotonic()+5
        while not self.import_marker.exists() and time.monotonic()<deadline:
            self.assertIsNone(process.poll())
            time.sleep(.005)
        self.assertTrue(self.import_marker.exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            gate = json.loads(connection.execute('SELECT body FROM launches').fetchone()[0])['process']
        pid = gate['pid']
        stat = Path(f'/proc/{pid}/stat').read_text()
        fields = stat[stat.rfind(')')+2:].split()
        self.assertEqual(fields[19],gate['start_ticks'])
        children = Path(f'/proc/{pid}/task/{pid}/children').read_text().split()
        self.assertEqual(len(children),1)
        pids = [int(pid),int(fields[1]),int(children[0])]
        handles = [os.pidfd_open(p) for p in pids]
        for handle in handles:
            self.addCleanup(os.close,handle)
            self.assertFalse(select.select([handle],[],[],0)[0])
        process.kill(); process.wait(timeout=5)
        pending = set(handles); deadline = time.monotonic()+2
        while pending and time.monotonic()<deadline:
            pending.difference_update(select.select(list(pending),[],[],.02)[0])
        self.assertFalse(pending,'builder/helper residue after owner death')
        self.assertFalse(self.task_marker.exists())
        self.observations.append({'case':self.id(),'event':'live_builder_and_helpers_observed_dead','pids':pids,'owner_returncode':process.returncode})
        self.assertIn('UNFINISHED_LAUNCH',self.call().stderr)

    def test_grouped_outcome_lost_reply_replays_without_original_source(self):
        self.source.write_text(self.builder_source().replace('.write_text("imported")',
            '.open("a").write("effect\\n")'))
        process,ready = self.paused('after-construction-commit')
        self.assertEqual(ready['state'],'CONSTRUCTION_COMMITTED')
        self.assertEqual(self.import_marker.read_text(),'effect\n')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            receipt = json.loads(connection.execute('SELECT body FROM constructions').fetchone()[0])
            counts = connection.execute('SELECT record_count FROM workspace_header').fetchone()[0]
        process.kill(); process.wait(timeout=5)
        self.source.unlink()
        for _ in range(2):
            replay = self.call(); self.assertEqual(replay.returncode,0,replay.stderr)
            result = json.loads(replay.stdout)
            self.assertTrue(result['replayed'])
            self.assertEqual(result['receipt'],receipt)
            self.assertIsNone(result['process_result']['log_hex'])
            self.assertEqual(self.import_marker.read_text(),'effect\n')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='CONSTRUCTION_COMMITTED'").fetchone()[0],1)
            self.assertEqual(connection.execute('SELECT record_count FROM workspace_header').fetchone()[0],counts)
            receipt_sequence = int(receipt['committed_sequence'])
            for domain in ('definition','source_map','fingerprint'):
                self.assertEqual(connection.execute('SELECT created_sequence FROM records WHERE domain=?',(domain,)).fetchone()[0],receipt_sequence)
        self.observations.append({'case':self.id(),'event':'grouped_receipt_replayed','receipt':receipt,'source_effects':1})

    def test_before_group_commit_never_publishes_partial_definition_map_pair(self):
        process,ready = self.paused('before-construction-commit')
        self.assertEqual(ready['state'],'CONSTRUCTION_VALIDATED')
        self.assertTrue(self.import_marker.exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain IN ('definition','source_map')").fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT state FROM launches').fetchone()[0],'QUIESCENT')
        process.kill(); process.wait(timeout=5)
        result = self.call(); self.assertNotEqual(result.returncode,0)
        self.assertTrue('UNFINISHED_LAUNCH' in result.stderr or 'CONSTRUCTION_UNRESOLVED' in result.stderr)
        self.assertFalse(self.task_marker.exists())

    def test_completed_group_cannot_hide_corrupt_members(self):
        result = self.call(); self.assertEqual(result.returncode,0,result.stderr)
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute("UPDATE records SET body_digest=? WHERE domain='fingerprint'",('sha256:'+'0'*64,))
        result = self.call(); self.assertIn('CORRUPT_STORE',result.stderr)

    def test_changed_construction_command_rejects_without_reimport(self):
        result = self.call(); self.assertEqual(result.returncode,0,result.stderr)
        self.import_marker.unlink()
        config = json.loads(self.input.read_text()); config['capture_policy_id'] = 'policy:sha256:'+'9'*64
        self.input.write_text(json.dumps(config))
        result = self.call(); self.assertIn('INTENT_COLLISION',result.stderr)
        self.assertFalse(self.import_marker.exists())

    def test_mid_transaction_member_validation_failure_rolls_back_entire_group(self):
        result = self.call('invalid-group-proposal')
        self.assertIn('CORRUPT_STORE',result.stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain IN ('definition','source_map','fingerprint')").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='CONSTRUCTION_COMMITTED'").fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT state FROM constructions').fetchone()[0],'INTENDED')
        self.assertIn('CONSTRUCTION_UNRESOLVED',self.call().stderr)

    def test_repeated_group_commit_is_idempotent_and_changed_outcome_rejects(self):
        result = self.call('repeat-construction-commit'); self.assertEqual(result.returncode,0,result.stderr)
        result = json.loads(result.stdout)
        self.assertEqual(result['receipt'],result['repeat_receipt'])
        self.assertEqual(result['conflicting_repeat_error'],'CONSTRUCTION_OUTCOME_CONFLICT')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='CONSTRUCTION_COMMITTED'").fetchone()[0],1)

    def test_deleted_construction_index_cannot_allow_reimport(self):
        result = self.call(); self.assertEqual(result.returncode,0,result.stderr)
        self.import_marker.unlink()
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute('DELETE FROM constructions')
        result = self.call(); self.assertIn('CORRUPT_STORE',result.stderr)
        self.assertFalse(self.import_marker.exists())

    def task_command(self, receipt, task='task'):
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            workspace,incarnation = connection.execute('SELECT workspace_id,incarnation FROM workspace_header').fetchone()
        return {'schema_version':1,'command_id':'command:r128:'+'9'*32,'workspace':workspace,'operation':'run',
            'arguments':{'construction_id':receipt['intent_id'],'construction_request_digest':receipt['request_digest'],'task_path':task},
            'profile_id':json.loads(self.profile.read_text())['profile_id'],'trust_grants':[],'expected_incarnation':incarnation}

    def task_context(self, command, mode='review', interpreter=None):
        path = self.root/'task-command.json'
        path.write_text(json.dumps({'command':command,'interpreter':interpreter or sys.executable}))
        result = subprocess.run([str(self.task_driver),mode,str(self.workspace),str(self.profile),str(path)],capture_output=True,text=True,timeout=10)
        self.observations.append({'case':self.id(),'event':'task_context_review','exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result

    def test_construction_task_context_joins_retained_code_without_import_or_launch(self):
        self.source.write_text(self.builder_source().replace('bindings={}',
            'bindings={"x":{"kind":"literal","value":{"tag":"text","value":"a.b; $(literal)"}}}'))
        built = self.call(); self.assertEqual(built.returncode,0,built.stderr)
        built = json.loads(built.stdout)
        self.import_marker.unlink(); self.source.unlink()
        result = self.task_context(self.task_command(built['receipt']))
        self.assertEqual(result.returncode,0,result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report['task_path'],'task')
        self.assertEqual(report['implementation_identity'],built['implementation_identity'])
        self.assertEqual(report['input_bindings'],{'tag':'map','entries':{'x':{'tag':'text','value':'a.b; $(literal)'}}})
        self.assertEqual(report['callable'],{'module':'rustflow_captured','qualname':'run'})
        self.assertTrue(report['retained_bytes_verified']); self.assertTrue(report['resource_request_fits'])
        self.assertFalse(report['execution_authorized']); self.assertEqual(report['admission_status'],'BLOCKED')
        self.assertEqual(report['policy_checks'][0]['status'],'POLICY_PREREQUISITES_MATCHED')
        self.assertFalse(report['policy_checks'][0]['authorized'])
        self.assertNotIn('EXECUTION_POLICY_NOT_AUTHORIZED',report['blockers'])
        self.assertIn('RUNTIME_PLAN_AND_PERMISSION_NOT_COMMITTED',report['blockers'])
        self.assertFalse(self.import_marker.exists()); self.assertFalse(self.task_marker.exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM launches').fetchone()[0],1,'review must not start a task')
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='TASK_ADMITTED'").fetchone()[0],0)

    def test_task_context_rejects_wrong_construction_task_and_request_authority(self):
        built = self.call(); self.assertEqual(built.returncode,0,built.stderr)
        command = self.task_command(json.loads(built.stdout)['receipt'])
        self.import_marker.unlink()
        for field,value,error in [('task_path','not-declared','TASK_NOT_FOUND'),
            ('construction_request_digest','sha256:'+'0'*64,'CONSTRUCTION_BINDING_MISMATCH')]:
            altered = json.loads(json.dumps(command)); altered['arguments'][field]=value
            self.assertIn(error,self.task_context(altered).stderr)
        altered = json.loads(json.dumps(command)); altered['operation']='inspect'
        self.assertIn('UNSUPPORTED_COMMAND',self.task_context(altered).stderr)
        altered = json.loads(json.dumps(command)); altered['expected_incarnation']='incarnation:r128:'+'0'*32
        self.assertIn('TASK_CONTEXT_MISMATCH',self.task_context(altered).stderr)
        altered = json.loads(json.dumps(command)); altered['command_id']=command['arguments']['construction_id']
        self.assertIn('INTENT_COLLISION',self.task_context(altered).stderr)
        self.assertFalse(self.import_marker.exists()); self.assertFalse(self.task_marker.exists())

    def test_task_context_rejects_stale_owner_and_unreviewed_interpreter(self):
        built = self.call(); self.assertEqual(built.returncode,0,built.stderr)
        command = self.task_command(json.loads(built.stdout)['receipt'])
        self.assertIn('STALE_OWNER',self.task_context(command,'stale-owner').stderr)
        self.assertIn('UNREVIEWED_INTERPRETER',self.task_context(command,interpreter='/bin/true').stderr)
        self.assertFalse(self.task_marker.exists())

    def test_task_context_rechecks_code_bytes_even_after_successful_construction(self):
        built = self.call(); self.assertEqual(built.returncode,0,built.stderr)
        receipt = json.loads(built.stdout)['receipt']
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            snapshot = json.loads(connection.execute("SELECT canonical_body FROM records WHERE domain='source_snapshot'").fetchone()[0])
        path = self.workspace/('source-'+snapshot['original_digest'].split(':')[1]+'.utf8')
        original = path.read_bytes(); path.write_bytes(b'!'+original[1:])
        self.assertIn('CORRUPT_SOURCE_BYTES',self.task_context(self.task_command(receipt)).stderr)
        self.assertFalse(self.task_marker.exists())

    def test_runtime_admission_commits_plan_attempt_reservations_and_closed_launch(self):
        built=self.call(); self.assertEqual(built.returncode,0,built.stderr)
        command=self.task_command(json.loads(built.stdout)['receipt'])
        self.import_marker.unlink()
        result=self.task_context(command,'admit')
        self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout)
        self.assertEqual(receipt['state'],'ADMITTED')
        self.assertFalse(receipt['gate_released']); self.assertFalse(receipt['execution_authorized'])
        self.assertEqual(receipt['plan']['payload']['request_id'],command['command_id'])
        self.assertEqual(receipt['run']['record_id'],receipt['binding']['run_id'])
        self.assertEqual(receipt['attempt']['record_id'],receipt['binding']['attempt_id'])
        self.assertEqual(receipt['segment']['record_id'],receipt['binding']['segment_id'])
        self.assertEqual(receipt['segment']['payload']['process_registration_id'],None)
        self.assertFalse(self.import_marker.exists()); self.assertFalse(self.task_marker.exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'").fetchone()[0],1)
            self.assertEqual(connection.execute("SELECT state FROM launches WHERE launch_id=?",(receipt['launch_intent_id'],)).fetchone()[0],'INTENT')
            for domain in ('plan','run','attempt','segment'):
                self.assertEqual(connection.execute('SELECT count(*) FROM records WHERE domain=?',(domain,)).fetchone()[0],1)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='TASK_ADMITTED'").fetchone()[0],1)
        self.observations.append({'case':self.id(),'event':'task_admitted_with_closed_gate','receipt':receipt})

    def test_runtime_admission_owner_death_retains_unfinished_work_barrier(self):
        built=self.call(); self.assertEqual(built.returncode,0,built.stderr)
        command=self.task_command(json.loads(built.stdout)['receipt'])
        path=self.root/'held-admission.json'; path.write_text(json.dumps({'command':command,'interpreter':sys.executable}))
        process=subprocess.Popen([str(self.task_driver),'after-admission',str(self.workspace),str(PROFILE),str(path)],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        def cleanup():
            if process.poll() is None: process.kill()
            process.communicate(timeout=5)
        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout],[],[],10)[0])
        line=process.stdout.readline(); self.assertTrue(line,process.stderr.read() if process.poll() is not None else 'missing readiness')
        self.assertEqual(json.loads(line)['state'],'ADMISSION_COMMITTED')
        process.kill(); process.wait(timeout=5)
        retried=self.task_context(command,'admit')
        self.assertNotEqual(retried.returncode,0)
        self.assertIn('UNFINISHED_LAUNCH',retried.stderr)
        self.assertFalse(self.task_marker.exists())
        self.observations.append({'case':self.id(),'event':'admission_owner_reaped','pid':process.pid,'returncode':process.returncode,'retry_error':retried.stderr})

    def test_runtime_admission_replay_is_idempotent_and_capacity_is_not_released(self):
        built=self.call(); self.assertEqual(built.returncode,0,built.stderr)
        command=self.task_command(json.loads(built.stdout)['receipt'])
        result=self.task_context(command,'admit-repeat')
        self.assertEqual(result.returncode,0,result.stderr)
        body=json.loads(result.stdout)
        self.assertEqual(body['receipt'],body['repeat_receipt'])
        self.assertEqual(body['other_command_error'],'RESOURCE_BUSY')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='TASK_ADMITTED'").fetchone()[0],1)
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'").fetchone()[0],1)
        self.assertFalse(self.task_marker.exists())

    def test_missing_capture_policy_prevents_runtime_admission(self):
        built=self.call(); self.assertEqual(built.returncode,0,built.stderr)
        receipt=json.loads(built.stdout)['receipt']
        with database(self.workspace/'metadata.sqlite') as connection:
            source=json.loads(connection.execute("SELECT canonical_body FROM records WHERE domain='source_snapshot'").fetchone()[0])
            connection.execute('DELETE FROM records WHERE record_id=?',(source['capture_policy_id'],))
        result=self.task_context(self.task_command(receipt),'admit')
        self.assertIn('CAPTURE_POLICY_NOT_AUTHORIZED',result.stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)
        self.assertFalse(self.task_marker.exists())

    def test_mismatched_spawn_binding_does_not_reserve_or_record_a_plan(self):
        built=self.call(); self.assertEqual(built.returncode,0,built.stderr)
        command=self.task_command(json.loads(built.stdout)['receipt'])
        result=self.task_context(command,'admit-bad-spawn')
        self.assertIn('ADMISSION_SPAWN_MISMATCH',result.stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='plan'").fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT count(*) FROM launches').fetchone()[0],1)

    def test_admission_identity_collision_rolls_back_earlier_record_inserts(self):
        built=self.call(); self.assertEqual(built.returncode,0,built.stderr)
        command=self.task_command(json.loads(built.stdout)['receipt'])
        import hashlib
        fake=b'{"fixture":"existing unrelated run bytes"}'
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute('INSERT INTO records VALUES(?,?,1,?,?,1)',
                ('run:r128:'+'e'*32,'run',fake,'sha256:'+hashlib.sha256(fake).hexdigest()))
            count=connection.execute('SELECT record_count FROM workspace_header').fetchone()[0]
        result=self.task_context(command,'admit-record-collision')
        self.assertIn('IDENTITY_COLLISION',result.stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain IN ('plan','attempt','segment')").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='TASK_ADMITTED'").fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT record_count FROM workspace_header').fetchone()[0],count)
        self.assertFalse(self.task_marker.exists())

    def runtime_task_setup(self, source=None):
        if source is not None: self.source.write_text(source)
        built=self.call(); self.assertEqual(built.returncode,0,built.stderr)
        receipt=json.loads(built.stdout)['receipt']
        self.import_marker.unlink(missing_ok=True)
        return self.task_command(receipt)

    def decorated_runtime_setup(self,extra=''):
        self.authoring_source('''import json,os
from pathlib import Path
from flow_sdk import DAG,task
Path('''+repr(str(self.import_marker))+''').open('a').write('imported\\n')
@task
def execute(value):
    Path(TASK_MARKER).open('a').write(json.dumps({'value':value,'prior_global':globals().get('changed',False)})+'\\n')
    globals()['changed']=True
@task
def dependent(value):
    raise RuntimeError('consumer cannot execute without bound producer output')
with DAG('runtime') as workflow:
    root=execute({'literal':'${not.a.reference}','none':None,'count':7})
    dependent(root)
'''+extra)
        built=self.call();self.assertEqual(built.returncode,0,built.stderr)
        receipt=json.loads(built.stdout)['receipt'];self.import_marker.unlink();self.source.unlink()
        return self.task_command(receipt,'execute'),receipt

    def scalar_runtime_setup(self,expression='7'):
        self.authoring_source('''from pathlib import Path
from flow_sdk import DAG,task
@task
def execute():
    Path(TASK_MARKER).open('a').write('run\\n')
    return '''+expression+'''
with DAG('scalar') as workflow:
    execute()
''')
        built=self.call();self.assertEqual(built.returncode,0,built.stderr)
        receipt=json.loads(built.stdout)['receipt'];self.source.unlink()
        return self.task_command(receipt,'execute')

    def scalar_chain_setup(self,expression='7'):
        self.authoring_source('''from pathlib import Path
from flow_sdk import DAG,task
Path('''+repr(str(self.import_marker))+''').open('a').write('imported\\n')
@task
def produce():
    Path(TASK_MARKER).open('a').write('produce\\n')
    return '''+expression+'''
@task
def other():
    return 7
@task
def consume(value):
    Path(TASK_MARKER).open('a').write('consume:'+str(value)+'\\n')
    return 8 if value is None else value+1
with DAG('chain') as workflow:
    first=produce()
    consume(first)
    other()
''')
        built=self.call();self.assertEqual(built.returncode,0,built.stderr);receipt=json.loads(built.stdout)['receipt']
        self.source.unlink();self.import_marker.unlink()
        return self.task_command(receipt,'produce'),receipt

    def scalar_consumer(self,receipt,producer,result_id):
        command=self.task_command(receipt,'consume');command['command_id']='command:r128:'+'b'*32
        command['arguments']['input_results']={'value':{'producer_command_id':producer['command_id'],'output_name':'result','result_id':result_id}}
        return command

    def committed_scalar_chain(self,expression='7'):
        producer,construction=self.scalar_chain_setup(expression);result=self.task_context(producer,'run-task')
        self.assertEqual(result.returncode,0,result.stderr);receipt=json.loads(result.stdout)['receipt']
        consumer=self.scalar_consumer(construction,producer,receipt['outputs']['result']['result']['record_id'])
        return producer,consumer,receipt,construction

    def test_explicit_scalar_data_input_executes_native_consumer_with_committed_value(self):
        producer,consumer,parent,_=self.committed_scalar_chain();self.import_marker.unlink()
        result=self.task_context(consumer,'run-task');self.assertEqual(result.returncode,0,result.stderr);receipt=json.loads(result.stdout)['receipt']
        self.assertEqual(receipt['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'8'})
        self.assertEqual(self.task_marker.read_text(),'produce\nconsume:7\n')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            admission=json.loads(connection.execute('SELECT body FROM runtime_admissions WHERE command_id=?',(consumer['command_id'],)).fetchone()[0]);context=admission['context']
        self.assertEqual(context['input_bindings'],{'tag':'map','entries':{'value':{'tag':'int','decimal':'7'}}})
        provenance=context['input_provenance']['value'];self.assertEqual(provenance['producer_command_id'],producer['command_id'])
        self.assertEqual(provenance['result_id'],parent['outputs']['result']['result']['record_id'])
        self.assertEqual(provenance['producer_attempt_id'],parent['attempt_id'])
        plan_ref=admission['plan']['payload']['units'][0]['reason_arguments']['entries']['input_results']['entries']['value']['entries']
        self.assertEqual(plan_ref['result_id'],{'tag':'text','value':provenance['result_id']})
        self.assertEqual(plan_ref['producer_command_id'],{'tag':'text','value':producer['command_id']})
        self.assertEqual(json.loads(self.task_context(consumer,'inspect-task-completion',interpreter='/nonexistent').stdout),receipt)

    def test_explicit_scalar_data_present_null_is_not_missing(self):
        _,consumer,_,_=self.committed_scalar_chain('None');result=self.task_context(consumer,'run-task')
        self.assertEqual(result.returncode,0,result.stderr);self.assertEqual(self.task_marker.read_text(),'produce\nconsume:None\n')
        self.assertEqual(json.loads(result.stdout)['receipt']['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'8'})

    def rejected_scalar_input(self,mutation,error):
        _,consumer,_,_=self.committed_scalar_chain();mutation(consumer)
        result=self.task_context(consumer,'run-task');self.assertIn(error,result.stderr)
        self.assertEqual(self.task_marker.read_text(),'produce\n')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],1)

    def test_scalar_data_wrong_result_id_never_falls_back_to_available_parent(self):
        self.rejected_scalar_input(lambda command:command['arguments']['input_results']['value'].update(result_id='result:sha256:'+'a'*64),'INPUT_RESULT_MISMATCH')

    def test_scalar_data_missing_command_never_uses_latest_matching_task(self):
        self.rejected_scalar_input(lambda command:command['arguments']['input_results']['value'].update(producer_command_id='command:r128:'+'f'*32),'INPUT_RESULT_NOT_COMMITTED')

    def test_scalar_data_wrong_output_port_is_not_substituted(self):
        self.rejected_scalar_input(lambda command:command['arguments']['input_results']['value'].update(output_name='missing'),'INPUT_RESULT_SCOPE_MISMATCH')

    def test_scalar_data_equal_content_from_wrong_task_cannot_replace_declared_producer(self):
        producer,consumer,parent,construction=self.committed_scalar_chain()
        other=self.task_command(construction,'other');other['command_id']='command:r128:'+'d'*32
        result=self.task_context(other,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout)['receipt']['outputs']['result']['result']['record_id'],parent['outputs']['result']['result']['record_id'])
        consumer['arguments']['input_results']['value']['producer_command_id']=other['command_id']
        self.assertIn('INPUT_RESULT_SCOPE_MISMATCH',self.task_context(consumer,'run-task').stderr)
        self.assertEqual(self.task_marker.read_text(),'produce\n')

    def test_scalar_data_corrupt_parent_projection_blocks_consumer(self):
        _,consumer,_,_=self.committed_scalar_chain()
        with database(self.workspace/'metadata.sqlite') as connection:connection.execute("DELETE FROM task_output_slots WHERE codec='json'")
        self.assertIn('CORRUPT_STORE',self.task_context(consumer,'run-task').stderr)
        self.assertEqual(self.task_marker.read_text(),'produce\n')

    def test_scalar_data_is_rechecked_after_handshake_before_consumer_permission(self):
        _,consumer,parent,_=self.committed_scalar_chain();self.import_marker.unlink()
        process,_=self.runtime_task_pause(consumer,'before-task-execute')
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute("UPDATE records SET body_digest=? WHERE record_id=?",('sha256:'+'0'*64,parent['outputs']['result']['result']['record_id']))
        _,error=process.communicate(input='release\n',timeout=10);self.assertIn('CORRUPT_STORE',error)
        self.assertFalse(self.import_marker.exists());self.assertEqual(self.task_marker.read_text(),'produce\n')

    def test_scalar_data_uncommitted_producer_proposal_cannot_release_consumer(self):
        producer,construction=self.scalar_chain_setup();process,_=self.runtime_task_pause(producer,'before-task-completion')
        process.kill();process.communicate(timeout=5)
        consumer=self.scalar_consumer(construction,producer,'result:sha256:'+'a'*64)
        self.assertIn('UNFINISHED_ADMISSION',self.task_context(consumer,'run-task').stderr)
        self.assertEqual(self.task_marker.read_text(),'produce\n')

    def test_scalar_data_failed_producer_has_no_eligible_result(self):
        producer,construction=self.scalar_chain_setup('object()');result=self.task_context(producer,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout)['execution_observed'],'FAILED')
        consumer=self.scalar_consumer(construction,producer,'result:sha256:'+'a'*64)
        self.assertIn('INPUT_RESULT_NOT_COMMITTED',self.task_context(consumer,'run-task').stderr)
        self.assertEqual(self.task_marker.read_text(),'produce\n')

    def test_scalar_data_reference_cannot_override_undeclared_literal_input(self):
        producer,consumer,_,_=self.committed_scalar_chain();consumer['arguments']['task_path']='other'
        self.assertIn('INVALID_INPUT_RESULTS',self.task_context(consumer,'run-task').stderr)

    def test_scalar_data_changed_reference_collides_with_completed_consumer_intent(self):
        _,consumer,_,_=self.committed_scalar_chain();result=self.task_context(consumer,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        consumer['arguments']['input_results']['value']['result_id']='result:sha256:'+'c'*64
        self.assertIn('INTENT_COLLISION',self.task_context(consumer,'run-task').stderr)
        self.assertEqual(self.task_marker.read_text(),'produce\nconsume:7\n')

    def test_scalar_return_commits_native_result_with_independent_identity(self):
        from test_environment_store import content_id
        command=self.scalar_runtime_setup();result=self.task_context(command,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        data=json.loads(result.stdout);self.assertEqual(data['required_outputs'],'COMPLETE');self.assertEqual(data['output_commit'],'COMMITTED')
        slot=data['receipt']['outputs']['result'];self.assertEqual(slot['presence'],'PRESENT');record=slot['result']
        payload={'codec':'json','codec_version':'1','schema_id':None,'value':{'tag':'int','decimal':'7'},'blob_digest':None,
            'byte_count':str(len(json.dumps({'tag':'int','decimal':'7'},sort_keys=True,separators=(',',':')).encode()))}
        self.assertEqual(record['payload'],payload);self.assertEqual(record['record_id'],content_id('result',payload))
        self.assertTrue(data['process_result']['quiescent']);self.assertEqual(self.task_marker.read_text(),'run\n')
        self.assertEqual(data['receipt']['checks'],'NOT_RUN');self.assertEqual(data['receipt']['publication'],'NOT_PUBLISHED')
        inspected=self.task_context(command,'inspect-task-completion',interpreter='/nonexistent')
        self.assertEqual(inspected.returncode,0,inspected.stderr);self.assertEqual(json.loads(inspected.stdout),data['receipt'])

    def test_scalar_none_is_present_null_not_missing_output(self):
        command=self.scalar_runtime_setup('None');result=self.task_context(command,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout)['receipt'];self.assertEqual(receipt['required_outputs'],'COMPLETE')
        slot=receipt['outputs']['result'];self.assertEqual(slot['presence'],'PRESENT')
        self.assertEqual(slot['result']['payload']['value'],{'tag':'null'});self.assertIsNone(slot['result']['payload']['blob_digest'])

    def test_scalar_arbitrary_object_fails_without_pickle_or_result(self):
        command=self.scalar_runtime_setup('object()');result=self.task_context(command,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        data=json.loads(result.stdout);self.assertEqual(data['execution_observed'],'FAILED');self.assertEqual(data['required_outputs'],'MISSING')
        self.assertEqual(data['output_commit'],'NOT_COMMITTED')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)

    def test_scalar_owner_death_before_commit_creates_no_result_or_completion(self):
        command=self.scalar_runtime_setup();process,_=self.runtime_task_pause(command,'before-task-completion')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],0)
        process.kill();process.communicate(timeout=5)
        self.assertIn('UNFINISHED_ADMISSION',self.task_context(command,'run-task').stderr)
        self.assertEqual(self.task_marker.read_text(),'run\n')

    def test_scalar_lost_ack_replays_exact_output_without_source_or_interpreter(self):
        command=self.scalar_runtime_setup();process,_=self.runtime_task_pause(command,'after-task-completion')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            original=json.loads(connection.execute('SELECT body FROM task_completions').fetchone()[0])
        process.kill();process.communicate(timeout=5)
        for _ in range(2):
            replay=self.task_context(command,'run-task',interpreter='/nonexistent');self.assertEqual(replay.returncode,0,replay.stderr)
            self.assertEqual(json.loads(replay.stdout)['receipt'],original)
        self.assertEqual(original['required_outputs'],'COMPLETE');self.assertEqual(self.task_marker.read_text(),'run\n')

    def test_scalar_wal_write_denial_rolls_back_result_output_and_completion(self):
        import resource,signal
        command=self.scalar_runtime_setup();old=signal.signal(signal.SIGXFSZ,signal.SIG_IGN)
        try:process,_=self.runtime_task_pause(command,'before-task-completion',restore_signals=False)
        finally:signal.signal(signal.SIGXFSZ,old)
        limit=(self.workspace/'metadata.sqlite-wal').stat().st_size;resource.prlimit(process.pid,resource.RLIMIT_FSIZE,(limit,limit))
        _,error=process.communicate(input='release\n',timeout=10);self.assertNotEqual(process.returncode,0)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM task_output_slots WHERE codec='json' AND presence='PRESENT'").fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT state FROM runtime_admissions').fetchone()[0],'ADMITTED')
        self.observations.append({'case':self.id(),'scalar_wal_limit':limit,'rollback_error':error})

    def test_scalar_stale_owner_cannot_commit_output(self):
        command=self.scalar_runtime_setup();process,_=self.runtime_task_pause(command,'before-task-completion')
        with database(self.workspace/'metadata.sqlite') as connection:connection.execute('UPDATE workspace_header SET generation=generation+1')
        _,error=process.communicate(input='release\n',timeout=10);self.assertIn('STALE_OWNER',error)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)

    def test_scalar_store_rejects_changed_slot_contract_and_missing_required_output(self):
        command=self.scalar_runtime_setup();result=self.task_context(command,'scalar-bad-slot')
        self.assertIn('OUTPUT_SLOT_CONTRACT_MISMATCH',result.stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)

    def test_scalar_claimed_success_without_required_slot_never_commits(self):
        command=self.scalar_runtime_setup();result=self.task_context(command,'scalar-missing-output')
        self.assertIn('MISSING_REQUIRED_OUTPUT',result.stderr)

    def test_scalar_deleted_output_projection_is_corruption_not_new_execution(self):
        command=self.scalar_runtime_setup();result=self.task_context(command,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        with database(self.workspace/'metadata.sqlite') as connection:connection.execute("DELETE FROM task_output_slots WHERE codec='json'")
        inspected=self.task_context(command,'inspect-task-completion',interpreter='/nonexistent')
        self.assertIn('CORRUPT_STORE',inspected.stderr);self.assertEqual(self.task_marker.read_text(),'run\n')

    def test_scalar_equal_values_share_content_identity_not_attempt_provenance(self):
        command=self.scalar_runtime_setup();first=self.task_context(command,'run-task');self.assertEqual(first.returncode,0,first.stderr)
        a=json.loads(first.stdout)['receipt'];command=dict(command,command_id='command:r128:'+'b'*32)
        second=self.task_context(command,'run-task');self.assertEqual(second.returncode,0,second.stderr);b=json.loads(second.stdout)['receipt']
        self.assertEqual(a['outputs']['result']['result']['record_id'],b['outputs']['result']['result']['record_id'])
        self.assertNotEqual(a['attempt_id'],b['attempt_id']);self.assertEqual(self.task_marker.read_text(),'run\nrun\n')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],1)
            self.assertEqual(connection.execute("SELECT count(*) FROM task_output_slots WHERE codec='json' AND presence='PRESENT'").fetchone()[0],2)

    def test_scalar_birth_sequence_cannot_point_at_terminal_instead_of_output_fact(self):
        command=self.scalar_runtime_setup();result=self.task_context(command,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout)['receipt'];record=receipt['outputs']['result']['result']
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute('UPDATE records SET created_sequence=? WHERE record_id=?',(int(receipt['committed_sequence']),record['record_id']))
        self.assertIn('CORRUPT_STORE',self.task_context(command,'inspect-task-completion',interpreter='/nonexistent').stderr)

    def test_scalar_reused_result_cannot_move_birth_to_later_producer(self):
        command=self.scalar_runtime_setup();first=self.task_context(command,'run-task');self.assertEqual(first.returncode,0,first.stderr)
        command=dict(command,command_id='command:r128:'+'b'*32)
        second=self.task_context(command,'run-task');self.assertEqual(second.returncode,0,second.stderr)
        slot=json.loads(second.stdout)['receipt']['outputs']['result']
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute('UPDATE records SET created_sequence=? WHERE record_id=?',(int(slot['committed_sequence']),slot['result']['record_id']))
        self.assertIn('CORRUPT_STORE',self.task_context(command,'inspect-task-completion',interpreter='/nonexistent').stderr)

    def test_scalar_inline_cap_rejects_before_result_or_terminal_commit(self):
        from test_environment_store import content_id
        profile=json.loads(PROFILE.read_text());profile.pop('profile_id');profile['limits']['inline_value_bytes']='32'
        profile['profile_id']=content_id('profile',profile);self.profile=self.root/'small-inline-profile.json';self.profile.write_text(json.dumps(profile))
        self.workspace=self.root/'small-inline-workspace'
        initialized=subprocess.run([str(self.flow),'init','--workspace',str(self.workspace),'--profile',str(self.profile),
            '--candidate-profile','--intent','command:r128:'+'a'*32,'--json'],capture_output=True,text=True,timeout=10)
        self.assertEqual(initialized.returncode,0,initialized.stdout+initialized.stderr)
        description=subprocess.run([str(self.policy_driver),'describe-capture',str(self.workspace),str(self.profile),
            'command:r128:'+'0'*32,str(self.input)],capture_output=True,text=True,timeout=10)
        self.assertEqual(description.returncode,0,description.stderr);config=json.loads(self.input.read_text())
        config['capture_policy_id']=json.loads(description.stdout)['record_id'];self.input.write_text(json.dumps(config))
        command=self.scalar_runtime_setup("'x'*100");result=self.task_context(command,'run-task')
        self.assertIn('RESOURCE_LIMIT',result.stderr);self.assertEqual(self.task_marker.read_text(),'run\n')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],0)

    def test_decorated_worker_import_and_body_wait_for_typed_permission(self):
        command,_=self.decorated_runtime_setup();process,_=self.runtime_task_pause(command,'before-task-execute')
        self.assertFalse(self.import_marker.exists());self.assertFalse(self.task_marker.exists())
        output,error=process.communicate(input='release\n',timeout=10);self.assertEqual(process.returncode,0,error)
        result=json.loads(output);self.assertEqual(result['execution_observed'],'SUCCEEDED')
        self.assertTrue(result['process_result']['quiescent']);self.assertEqual(result['required_outputs'],'COMPLETE')
        self.assertEqual(result['output_commit'],'COMMITTED')
        self.assertEqual(json.loads(self.task_marker.read_text())['value'],{'literal':'${not.a.reference}','none':None,'count':7})
        self.assertEqual(self.import_marker.read_text(),'imported\n')

    def test_decorated_worker_owner_death_before_permission_never_imports_source(self):
        command,_=self.decorated_runtime_setup();process,ready=self.runtime_task_pause(command,'before-task-execute')
        pid=ready['process']['pid'];children=Path(f'/proc/{pid}/task/{pid}/children').read_text().split();self.assertEqual(len(children),1)
        handles=[os.pidfd_open(int(value)) for value in (pid,children[0])]
        for handle in handles:self.addCleanup(os.close,handle);self.assertFalse(select.select([handle],[],[],0)[0])
        process.kill();process.communicate(timeout=5)
        for handle in handles:self.assertTrue(select.select([handle],[],[],2)[0])
        self.assertFalse(self.import_marker.exists());self.assertFalse(self.task_marker.exists())
        self.assertIn('UNFINISHED_LAUNCH',self.task_context(command,'run-task').stderr)

    def test_decorated_default_workers_do_not_share_mutated_module_globals(self):
        command,_=self.decorated_runtime_setup();first=self.task_context(command,'run-task')
        self.assertEqual(first.returncode,0,first.stderr);a=json.loads(first.stdout)
        command=dict(command,command_id='command:r128:'+'b'*32);second=self.task_context(command,'run-task')
        self.assertEqual(second.returncode,0,second.stderr);b=json.loads(second.stdout)
        self.assertEqual(a['execution_observed'],'SUCCEEDED');self.assertEqual(b['execution_observed'],'SUCCEEDED')
        self.assertNotEqual(a['process_result']['receipt']['process'],b['process_result']['receipt']['process'])
        self.assertEqual([json.loads(line)['prior_global'] for line in self.task_marker.read_text().splitlines()],[False,False])
        self.assertEqual(self.import_marker.read_text(),'imported\nimported\n')

    def test_decorated_consumer_cannot_bypass_missing_data_dependency(self):
        command,_=self.decorated_runtime_setup();root=json.loads(json.dumps(command));command['arguments']['task_path']='dependent'
        result=self.task_context(command,'run-task');self.assertIn('UNRESOLVED_TASK_DEPENDENCIES',result.stderr)
        self.assertFalse(self.import_marker.exists());self.assertFalse(self.task_marker.exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)
        parent=self.task_context(root,'run-task');self.assertEqual(parent.returncode,0,parent.stderr)
        self.assertEqual(json.loads(parent.stdout)['required_outputs'],'COMPLETE')
        command['command_id']='command:r128:'+'d'*32
        self.assertIn('UNRESOLVED_TASK_DEPENDENCIES',self.task_context(command,'run-task').stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],1)

    def test_decorated_worker_rejects_forged_wrapper_object_after_import(self):
        flag=self.root/'substitute-wrapper'
        extra='\nif Path('+repr(str(flag))+').exists():\n    execute=object()\n'
        command,_=self.decorated_runtime_setup(extra);flag.write_text('replace\n')
        result=self.task_context(command,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout)['execution_observed'],'FAILED')
        self.assertTrue(self.import_marker.exists());self.assertFalse(self.task_marker.exists())

    def test_decorated_worker_rechecks_sdk_environment_before_typed_permission(self):
        import hashlib
        command,receipt=self.decorated_runtime_setup();process,_=self.runtime_task_pause(command,'before-task-execute')
        environment=receipt['bindings']['environment_id']
        with database(self.workspace/'metadata.sqlite') as connection:
            payload=json.loads(connection.execute('SELECT canonical_body FROM records WHERE record_id=?',(environment,)).fetchone()[0])
            next(item for item in payload['dependency_files'] if item['path']=='builtin:flow_sdk/authoring.py')['digest']='sha256:'+'0'*64
            raw=json.dumps(payload,sort_keys=True,separators=(',',':')).encode()
            connection.execute('UPDATE records SET canonical_body=?,body_digest=? WHERE record_id=?',(raw,'sha256:'+hashlib.sha256(raw).hexdigest(),environment))
        _,error=process.communicate(input='release\n',timeout=10);self.assertNotEqual(process.returncode,0)
        self.assertIn('CORRUPT_STORE',error);self.assertFalse(self.import_marker.exists());self.assertFalse(self.task_marker.exists())

    def runtime_task_pause(self, command, mode,restore_signals=True):
        path=self.root/'task-run.json'; path.write_text(json.dumps({'command':command,'interpreter':sys.executable}))
        process=subprocess.Popen([str(self.task_driver),mode,str(self.workspace),str(PROFILE),str(path)],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,restore_signals=restore_signals)
        def cleanup():
            if process.poll() is None: process.kill()
            process.communicate(timeout=10)
        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout],[],[],10)[0])
        line=process.stdout.readline(); self.assertTrue(line,process.stderr.read() if process.poll() is not None else 'missing readiness')
        ready=json.loads(line); self.observations.append({'case':self.id(),'event':'runtime_task_boundary','ready':ready})
        return process,ready

    def test_admitted_task_runs_only_after_typed_execution_permission(self):
        command=self.runtime_task_setup()
        process,ready=self.runtime_task_pause(command,'before-task-execute')
        self.assertEqual(ready['state'],'TASK_FRAME_WITHHELD')
        self.assertFalse(self.import_marker.exists()); self.assertFalse(self.task_marker.exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='TASK_PROCESS_REGISTERED'").fetchone()[0],1)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='TASK_EXECUTION_PERMITTED'").fetchone()[0],1)
        output,error=process.communicate(input='release\n',timeout=10)
        self.assertEqual(process.returncode,0,error)
        result=json.loads(output)
        self.assertEqual(self.import_marker.read_text(),'imported'); self.assertEqual(self.task_marker.read_text(),'task body')
        self.assertEqual(result['execution_observed'],'SUCCEEDED')
        self.assertTrue(result['process_result']['quiescent'])
        self.assertTrue(result['completion_committed']); self.assertEqual(result['required_outputs'],'NOT_RUN')
        self.assertEqual(result['output_commit'],'NOT_COMMITTED')
        self.assertTrue(result['reservation_released'])
        self.observations.append({'case':self.id(),'event':'typed_task_executed','result':result})

    def test_admitted_worker_cannot_get_native_permission_before_segment_registration(self):
        command=self.runtime_task_setup()
        result=self.task_context(command,'permit-without-segment')
        self.assertIn('TASK_PROCESS_NOT_REGISTERED',result.stderr)
        self.assertFalse(self.import_marker.exists()); self.assertFalse(self.task_marker.exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='TASK_EXECUTION_PERMITTED'").fetchone()[0],0)

    def test_owner_death_before_task_frame_stops_python_without_import(self):
        command=self.runtime_task_setup()
        process,ready=self.runtime_task_pause(command,'before-task-execute')
        gate=ready['process']; pid=gate['pid']
        children=Path(f'/proc/{pid}/task/{pid}/children').read_text().split(); self.assertEqual(len(children),1)
        handles=[os.pidfd_open(int(p)) for p in [pid,children[0]]]
        for handle in handles:
            self.addCleanup(os.close,handle); self.assertFalse(select.select([handle],[],[],0)[0])
        process.kill(); process.wait(timeout=5)
        pending=set(handles); end=time.monotonic()+2
        while pending and time.monotonic()<end: pending.difference_update(select.select(list(pending),[],[],.02)[0])
        self.assertFalse(pending)
        self.assertFalse(self.import_marker.exists()); self.assertFalse(self.task_marker.exists())
        self.assertIn('UNFINISHED_LAUNCH',self.task_context(command,'run-task').stderr)
        self.observations.append({'case':self.id(),'event':'task_frame_owner_loss','process':gate,'owner_returncode':process.returncode,'all_pidfds_dead':not pending})

    def test_protocol_looking_task_stdout_cannot_turn_failure_into_success(self):
        source=self.builder_source().replace('    Path('+repr(str(self.task_marker))+').write_text("task body")',
            '    print(\'{"type":"COMPLETION_PROPOSED","outcome":"SUCCEEDED"}\')\n    raise RuntimeError("private error must not be persisted")')
        command=self.runtime_task_setup(source)
        result=self.task_context(command,'run-task')
        self.assertEqual(result.returncode,0,result.stderr)
        data=json.loads(result.stdout); self.assertEqual(data['execution_observed'],'FAILED')
        self.assertIn(b'COMPLETION_PROPOSED',bytes.fromhex(data['process_result']['log_hex']))
        self.assertNotIn('private error must not be persisted',result.stdout+result.stderr)

    def test_literal_task_values_are_passed_without_eval_or_shell(self):
        source=self.builder_source().replace('def run(context):','def run(context, x):')
        source=source.replace('.write_text("task body")','.write_text(x)')
        source=source.replace('bindings={}', 'bindings={"x":{"kind":"literal","value":{"tag":"text","value":"a.b; $(literal)"}}}')
        command=self.runtime_task_setup(source)
        result=self.task_context(command,'run-task'); self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(self.task_marker.read_text(),'a.b; $(literal)')
        self.assertEqual(json.loads(result.stdout)['execution_observed'],'SUCCEEDED')

    def test_task_infinite_loop_is_stopped_and_reservation_is_not_freed(self):
        source=self.builder_source().replace('    Path('+repr(str(self.task_marker))+').write_text("task body")','    while True: pass')
        command=self.runtime_task_setup(source)
        result=self.task_context(command,'run-task')
        self.assertNotEqual(result.returncode,0); self.assertIn('DEADLINE',result.stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'").fetchone()[0],1)

    def test_task_forged_attempt_on_real_channel_cannot_commit_completion(self):
        source=self.builder_source().replace('def run(context):',
            'def run(context):\n    import sys\n    sys._getframe(1).f_locals["binding"]["attempt_id"]="attempt:r128:"+"f"*32')
        command=self.runtime_task_setup(source)
        result=self.task_context(command,'run-task')
        self.assertIn('CHANNEL_BINDING_MISMATCH',result.stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='TASK_COMPLETED'").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'").fetchone()[0],1)

    def select_partial_profile(self,cap):
        from test_environment_store import content_id
        profile=json.loads(PROFILE.read_text());profile.pop('profile_id');profile['limits']['ipc_partial_bytes']=str(cap)
        profile['profile_id']=content_id('profile',profile)
        self.profile=self.root/'task-partial-profile.json';self.profile.write_text(json.dumps(profile))
        self.workspace=self.root/'task-partial-workspace'
        initialized=subprocess.run([str(self.flow),'init','--workspace',str(self.workspace),'--profile',str(self.profile),
            '--candidate-profile','--intent','command:r128:'+'a'*32,'--json'],capture_output=True,text=True,timeout=10)
        self.assertEqual(initialized.returncode,0,initialized.stdout+initialized.stderr)
        description=subprocess.run([str(self.policy_driver),'describe-capture',str(self.workspace),str(self.profile),
            'command:r128:'+'0'*32,str(self.input)],capture_output=True,text=True,timeout=10)
        self.assertEqual(description.returncode,0,description.stderr)
        config=json.loads(self.input.read_text());config['capture_policy_id']=json.loads(description.stdout)['record_id']
        self.input.write_text(json.dumps(config));return profile

    def header_only_task(self,declared,error,write_eof=False):
        profile=self.select_partial_profile(12000);witness=self.root/'header-only.json'
        self.assertLess(declared,int(profile['limits']['ipc_frame_bytes']))
        if error=='RESOURCE_LIMIT':self.assertGreater(declared+4,int(profile['limits']['ipc_partial_bytes']))
        else:self.assertLessEqual(declared+4,int(profile['limits']['ipc_partial_bytes']))
        injection=f'''    import sys,struct,time
    channel=sys._getframe(1).f_locals["channel"]
    Path({str(witness)!r}).write_text('{{"declared_payload_bytes":{declared},"body_bytes_sent":0}}')
    channel.socket.sendall(struct.pack(">I",{declared}))
    time.sleep(20)'''
        if write_eof:injection=injection.replace('    time.sleep(20)','    channel.socket.shutdown(1)\n    time.sleep(20)')
        source=self.builder_source().replace('    Path('+repr(str(self.task_marker))+').write_text("task body")',injection)
        command=self.runtime_task_setup(source)
        result=self.task_context(command,'run-task')
        self.assertNotEqual(result.returncode,0);self.assertIn(error,result.stderr)
        self.assertTrue(self.import_marker.exists(),'The literal task must reach authorized source import')
        self.assertEqual(json.loads(witness.read_text()),{'declared_payload_bytes':declared,'body_bytes_sent':0})
        report=next(json.loads(line) for line in result.stderr.splitlines() if line.startswith('{'))
        self.assertEqual(report['abort_reason'],error);self.assertEqual(report['cleanup']['state'],'QUIESCENT')
        for field in ('gate_exited','launcher_reaped','log_eof'):self.assertTrue(report['cleanup'][field])
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='TASK_COMPLETED'").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'").fetchone()[0],1)
            pending=json.loads(connection.execute("SELECT body FROM launches WHERE state!='QUIESCENT'").fetchone()[0])
            generation=connection.execute('SELECT generation FROM workspace_header').fetchone()[0]
        death=subprocess.run([str(self.gate),'observe-death',json.dumps(pending['process'])],capture_output=True,text=True,timeout=5)
        self.assertEqual(death.returncode,0,death.stderr)
        retry=self.task_context(command,'run-task');self.assertIn('UNFINISHED_LAUNCH',retry.stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT generation FROM workspace_header').fetchone()[0],generation)
        self.assertFalse(self.task_marker.exists())
        self.observations.append({'case':self.id(),'event':'literal_task_header_only_peer','profile':profile,
            'witness':json.loads(witness.read_text()),'failure':report,'death_exit':death.returncode,
            'replacement_error':retry.stderr,'owner_generation_unchanged':True,'write_eof':write_eof})

    def test_literal_task_oversized_partial_header_rejects_without_waiting_for_body(self):
        self.header_only_task(12000,'RESOURCE_LIMIT')

    def test_literal_task_in_budget_header_without_body_retains_deadline_failure(self):
        self.header_only_task(11996,'TASK_DEADLINE')

    def test_literal_task_in_budget_header_then_eof_cannot_commit_completion(self):
        self.header_only_task(11996,'IPC_TRUNCATED',write_eof=True)

    def test_task_control_exchange_drains_logs_under_backpressure(self):
        source=self.builder_source().replace('    Path('+repr(str(self.task_marker))+').write_text("task body")',
            '    import os, fcntl\n    fcntl.fcntl(1,fcntl.F_SETPIPE_SZ,4096)\n    os.write(1,b"x"*50000)')
        command=self.runtime_task_setup(source)
        result=self.task_context(command,'run-task'); self.assertEqual(result.returncode,0,result.stderr)
        result=json.loads(result.stdout)
        self.assertEqual(result['execution_observed'],'SUCCEEDED')
        self.assertEqual(bytes.fromhex(result['process_result']['log_hex']),b'x'*50000)

    def test_corrupt_segment_registration_fact_blocks_held_task_permit(self):
        command=self.runtime_task_setup()
        process,_=self.runtime_task_pause(command,'before-task-execute')
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute("UPDATE facts SET canonical_body=? WHERE kind='TASK_PROCESS_REGISTERED'",(b'{}',))
        _,error=process.communicate(input='release\n',timeout=10)
        self.assertIn('CORRUPT_STORE',error)
        self.assertFalse(self.import_marker.exists()); self.assertFalse(self.task_marker.exists())

    def test_declared_noncallable_name_fails_in_worker_without_task_success(self):
        source=self.builder_source()+'\nrun=42\n'
        command=self.runtime_task_setup(source)
        result=self.task_context(command,'run-task'); self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout)['execution_observed'],'FAILED')
        self.assertFalse(self.task_marker.exists())

    def test_terminal_task_lost_ack_replays_without_interpreter_or_reexecution(self):
        source=self.builder_source().replace('.write_text("task body")','.open("a").write("effect\\n")')
        command=self.runtime_task_setup(source)
        process,ready=self.runtime_task_pause(command,'after-task-completion')
        self.assertEqual(ready['state'],'TASK_COMPLETION_COMMITTED')
        self.assertEqual(self.task_marker.read_text(),'effect\n')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            original=json.loads(connection.execute('SELECT body FROM task_completions').fetchone()[0])
            self.assertEqual(connection.execute('SELECT state FROM runtime_admissions').fetchone()[0],'TERMINAL')
        process.kill(); process.wait(timeout=5)
        self.source.unlink()
        for _ in range(2):
            replay=self.task_context(command,'run-task',interpreter='/missing-on-replay')
            self.assertEqual(replay.returncode,0,replay.stderr)
            result=json.loads(replay.stdout)
            self.assertTrue(result['replayed']); self.assertEqual(result['receipt'],original)
            self.assertTrue(result['completion_committed']); self.assertIsNone(result['process_result']['log_hex'])
            self.assertEqual(self.task_marker.read_text(),'effect\n')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='TASK_COMPLETED'").fetchone()[0],1)
        self.observations.append({'case':self.id(),'event':'terminal_task_replayed','receipt':original,'effects':1})

    def test_owner_death_after_local_quiescence_before_task_commit_keeps_reservation(self):
        command=self.runtime_task_setup()
        process,ready=self.runtime_task_pause(command,'before-task-completion')
        self.assertEqual(ready['state'],'TASK_LOCAL_EXIT_RECORDED')
        self.assertEqual(self.task_marker.read_text(),'task body')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT state FROM runtime_admissions').fetchone()[0],'ADMITTED')
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],0)
        process.kill(); process.wait(timeout=5)
        retried=self.task_context(command,'run-task')
        self.assertIn('UNFINISHED_ADMISSION',retried.stderr)
        self.observations.append({'case':self.id(),'event':'task_commit_gap_owner_loss','returncode':process.returncode,'retry_error':retried.stderr})

    def test_terminal_task_releases_slot_for_a_new_explicit_command(self):
        source=self.builder_source().replace('.write_text("task body")','.open("a").write("effect\\n")')
        command=self.runtime_task_setup(source)
        first=self.task_context(command,'run-task'); self.assertEqual(first.returncode,0,first.stderr)
        second=json.loads(json.dumps(command)); second['command_id']='command:r128:'+'d'*32
        result=self.task_context(second,'run-task'); self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(self.task_marker.read_text(),'effect\neffect\n')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions WHERE state='TERMINAL'").fetchone()[0],2)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],2)

    def test_completion_duplicate_is_idempotent_and_conflicting_digest_rejects(self):
        command=self.runtime_task_setup()
        result=self.task_context(command,'run-task-repeat-completion'); self.assertEqual(result.returncode,0,result.stderr)
        result=json.loads(result.stdout)
        self.assertEqual(result['receipt'],result['repeat_receipt'])
        self.assertEqual(result['conflict_error'],'COMPLETION_CONFLICT')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='TASK_COMPLETED'").fetchone()[0],1)

    def test_forged_terminal_reservation_label_cannot_free_uncommitted_task(self):
        command=self.runtime_task_setup()
        process,_=self.runtime_task_pause(command,'before-task-completion')
        process.kill(); process.wait(timeout=5)
        with database(self.workspace/'metadata.sqlite') as connection:
            sequence=connection.execute('SELECT committed_sequence FROM runtime_admissions').fetchone()[0]
            connection.execute("UPDATE runtime_admissions SET state='TERMINAL',terminal_sequence=?",(sequence,))
        result=self.task_context(command,'run-task')
        self.assertIn('CORRUPT_STORE',result.stderr)
        self.assertEqual(self.task_marker.read_text(),'task body')

    def test_deleted_completion_index_cannot_turn_completed_work_into_new_work(self):
        command=self.runtime_task_setup()
        completed=self.task_context(command,'run-task'); self.assertEqual(completed.returncode,0,completed.stderr)
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute('DELETE FROM task_completions')
        result=self.task_context(command,'run-task')
        self.assertIn('CORRUPT_STORE',result.stderr)

    def test_old_channel_identity_cannot_be_reused_for_another_completed_task(self):
        command=self.runtime_task_setup()
        first=self.task_context(command,'run-task-fixed-channel'); self.assertEqual(first.returncode,0,first.stderr)
        self.import_marker.unlink()
        command['command_id']='command:r128:'+'d'*32
        repeated=self.task_context(command,'run-task-fixed-channel')
        self.assertIn('CHANNEL_BINDING_COLLISION',repeated.stderr)
        self.assertFalse(self.import_marker.exists())

    def test_terminal_task_receipt_is_native_passive_and_needs_no_python(self):
        command=self.runtime_task_setup()
        result=self.task_context(command,'run-task'); self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout)['receipt']
        self.source.unlink(); self.import_marker.unlink()
        query=self.root/'outcome.json'; query.write_text(json.dumps({'command':command,'interpreter':'/missing-on-inspection'}))
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            before=connection.execute('SELECT generation,last_sequence FROM workspace_header').fetchone()
        inspected=subprocess.run([str(self.task_driver),'inspect-task-completion',str(self.workspace),str(PROFILE),str(query)],
            capture_output=True,text=True,timeout=10,env={'PATH':'/nonexistent'})
        self.assertEqual(inspected.returncode,0,inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout),receipt)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT generation,last_sequence FROM workspace_header').fetchone(),before)
        self.assertFalse(self.import_marker.exists())
        self.observations.append({'case':self.id(),'event':'passive_native_task_outcome','receipt':receipt,'metadata_before_after':list(before)})

    def test_old_snapshot_cannot_see_later_task_completion(self):
        command=self.runtime_task_setup()
        worker,_=self.runtime_task_pause(command,'before-task-completion')
        query=self.root/'held-outcome.json'; query.write_text(json.dumps({'command':command,'interpreter':'/missing'}))
        reader=subprocess.Popen([str(self.task_driver),'hold-task-completion',str(self.workspace),str(PROFILE),str(query)],
            stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        def cleanup():
            if reader.poll() is None: reader.kill()
            reader.communicate(timeout=5)
        self.addCleanup(cleanup)
        self.assertTrue(select.select([reader.stdout],[],[],10)[0])
        line=reader.stdout.readline(); self.assertTrue(line,reader.stderr.read() if reader.poll() is not None else 'missing read cut')
        ready=json.loads(line)
        output,error=worker.communicate(input='release\n',timeout=10); self.assertEqual(worker.returncode,0,error)
        old,error=reader.communicate(input='release\n',timeout=5); self.assertEqual(reader.returncode,0,error)
        self.assertIsNone(json.loads(old))
        current=self.task_context(command,'inspect-task-completion'); self.assertEqual(current.returncode,0,current.stderr)
        self.assertEqual(json.loads(current.stdout),json.loads(output)['receipt'])
        self.observations.append({'case':self.id(),'event':'task_completion_cut_isolation','old_cut':ready['read_cut'],'old_outcome':None})

    def test_digest_valid_malformed_terminal_receipts_cannot_claim_outputs_or_release(self):
        command=self.runtime_task_setup()
        result=self.task_context(command,'run-task'); self.assertEqual(result.returncode,0,result.stderr)
        original=json.loads(result.stdout)['receipt']; self.import_marker.unlink()
        import hashlib
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            generation=connection.execute('SELECT generation FROM workspace_header').fetchone()[0]
        for field,value,error in [('resources_released',False,'CORRUPT_STORE'),('required_outputs','COMPLETE','CORRUPT_STORE'),
                                   ('committed_sequence','0','CORRUPT_STORE'),('padding','x'*70000,'CORRUPT_STORE')]:
            # run-task opens Store before the public getter. Unknown fields
            # inside the historical metadata bound fail private authentication;
            # the public query-size cap cannot mask that opening corruption.
            # test_completion_boundaries separately reaches Snapshot size
            # refusal on this same shape and repair/replay without execution.
            with self.subTest(field=field):
                bad=json.loads(json.dumps(original)); bad[field]=value
                raw=json.dumps(bad,sort_keys=True,separators=(',',':')).encode(); digest='sha256:'+hashlib.sha256(raw).hexdigest()
                with database(self.workspace/'metadata.sqlite') as connection:
                    connection.execute('UPDATE task_completions SET body=?,body_digest=?',(raw,digest))
                    connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?',(raw,digest,int(original['committed_sequence'])))
                replay=self.task_context(command,'run-task'); self.assertIn(error,replay.stderr)
                self.assertFalse(self.import_marker.exists())
                with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
                    self.assertEqual(connection.execute('SELECT generation FROM workspace_header').fetchone()[0],generation)

    def test_unobserved_log_quiescence_reports_unresolved_and_retains_reservation(self):
        import array
        import socket
        address=self.root/'held-log.sock'
        server=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
        server.bind(str(address)); server.listen(1); server.settimeout(8)
        self.addCleanup(server.close)
        source=self.builder_source().replace('    Path('+repr(str(self.task_marker))+').write_text("task body")',
            '    import array, socket\n    s=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)\n'
            +f'    s.connect({str(address)!r})\n'
            +'    s.sendmsg([b"held"],[(socket.SOL_SOCKET,socket.SCM_RIGHTS,array.array("i",[2]))])\n    s.close()\n    while True: pass')
        command=self.runtime_task_setup(source)
        path=self.root/'unresolved-task.json'; path.write_text(json.dumps({'command':command,'interpreter':sys.executable}))
        process=subprocess.Popen([str(self.task_driver),'run-task',str(self.workspace),str(PROFILE),str(path)],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        def cleanup():
            if process.poll() is None: process.kill()
            process.communicate(timeout=10)
        self.addCleanup(cleanup)
        peer,_=server.accept()
        with peer:
            _,ancillary,_,_=peer.recvmsg(32,socket.CMSG_SPACE(array.array('i').itemsize))
        descriptors=array.array('i')
        for level,kind,data in ancillary:
            if level==socket.SOL_SOCKET and kind==socket.SCM_RIGHTS: descriptors.frombytes(data[:len(data)-len(data)%descriptors.itemsize])
        self.assertEqual(len(descriptors),1)
        self.addCleanup(os.close,descriptors[0])
        _,error=process.communicate(timeout=12)
        self.assertNotEqual(process.returncode,0)
        self.assertIn('SHUTDOWN_UNRESOLVED',error)
        report=next(json.loads(line) for line in error.splitlines() if line.startswith('{'))
        self.assertEqual(report['cleanup']['state'],'SHUTDOWN_UNRESOLVED')
        self.assertTrue(report['cleanup']['gate_exited']); self.assertTrue(report['cleanup']['launcher_reaped'])
        self.assertFalse(report['cleanup']['log_eof'])
        self.assertIn('UNFINISHED_LAUNCH',self.task_context(command,'run-task').stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'").fetchone()[0],1)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],0)
        self.observations.append({'case':self.id(),'event':'unresolved_cleanup_negative_control','report':report})

    def test_real_sibling_forgery_cannot_complete_the_other_workers_task(self):
        binding_file=self.root/'victim-binding.json'; forged_file=self.root/'forged-frame.json'
        injection='''    import json,sys
    parent=sys._getframe(1)
    binding=parent.f_locals["binding"]
    binding.clear()
    binding.update(json.loads(Path(BINDING_PATH).read_text()))
    payload={"tag":"map","entries":{"outcome":{"tag":"text","value":"SUCCEEDED"},"output_slots":{"tag":"list","items":[]},"effect_intent_ids":{"tag":"list","items":[]},"diagnostic_id":{"tag":"null"}}}
    frame=dict(binding,major=1,minor=0,type="COMPLETION_PROPOSED",sequence="1",payload=payload,message_id=parent.f_globals["message_id"](binding["channel_id"],"WORKER_TO_PARENT",1))
    Path(FORGED_PATH).write_text(json.dumps(frame))'''.replace('BINDING_PATH',repr(str(binding_file))).replace('FORGED_PATH',repr(str(forged_file)))
        source=self.builder_source().replace('def run(context):','def run(context):\n'+injection)
        command_a=self.runtime_task_setup(source); workspace_a=self.workspace
        self.workspace=self.root/'victim-workspace'
        self.import_marker=self.root/'victim-imported'; self.task_marker=self.root/'victim-task'
        initialized=subprocess.run([str(self.flow),'init','--workspace',str(self.workspace),'--profile',str(PROFILE),
            '--candidate-profile','--intent','command:r128:'+'a'*32,'--json'],capture_output=True,text=True,timeout=10)
        self.assertEqual(initialized.returncode,0,initialized.stderr)
        command_b=self.runtime_task_setup(self.builder_source())
        self.assertFalse(self.import_marker.exists()); self.assertFalse(self.task_marker.exists())
        config={'workspace_a':str(workspace_a),'workspace_b':str(self.workspace),'command_a':command_a,'command_b':command_b,
            'interpreter':sys.executable,'binding_file':str(binding_file),'forged_file':str(forged_file)}
        path=self.root/'sibling-input.json'; path.write_text(json.dumps(config))
        result=subprocess.run([str(self.sibling_driver),str(PROFILE),str(path)],capture_output=True,text=True,timeout=15)
        self.assertEqual(result.returncode,0,result.stderr)
        report=json.loads(result.stdout)
        self.assertEqual(report['attacker_error'],'CHANNEL_BINDING_MISMATCH')
        self.assertFalse(report['attacker_completed']); self.assertFalse(report['victim_completed_before_grant'])
        self.assertTrue(report['payload_only_negative_control_would_accept'])
        self.assertEqual(report['attacker_cleanup']['state'],'QUIESCENT')
        self.assertTrue(report['victim_result']['completion_committed'])
        self.assertEqual(self.task_marker.read_text(),'task body')
        with database(f'file:{workspace_a}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],0)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],1)
        self.observations.append({'case':self.id(),'event':'real_sibling_channel_forgery','report':report})

    def test_binary_completion_shaped_task_output_stays_byte_exact_log_data(self):
        source=self.builder_source().replace('def run(context):',
            'def run(context):\n    import os\n    os.write(1,b\'\\x00\\xff{"type":"COMPLETION_PROPOSED"}\\n\')')
        command=self.runtime_task_setup(source)
        result=self.task_context(command,'run-task'); self.assertEqual(result.returncode,0,result.stderr)
        result=json.loads(result.stdout)
        self.assertEqual(bytes.fromhex(result['process_result']['log_hex']),b'\x00\xff{"type":"COMPLETION_PROPOSED"}\n')
        self.assertTrue(result['completion_committed'])
        self.assertEqual(result['receipt']['completion_proposal']['type'],'COMPLETION_PROPOSED')
        self.assertEqual(result['execution_observed'],'SUCCEEDED')
        self.observations.append({'case':self.id(),'event':'binary_task_log_separation','log_hex':result['process_result']['log_hex']})
