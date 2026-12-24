"""Actual native graph/worker controls for finite right-shift sequences."""
import json
import os
import subprocess
import sys
from pathlib import Path
import unittest
from trusted_builder_fixture import TrustedBuilderFixture
from wall_clock_profile import wall_clock_incidental

ROOT=Path(__file__).resolve().parents[2]


# Its oracle is not elapsed time: the shared TrustedBuilderFixture setUp binds
# the candidate with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class ControlSequences(unittest.TestCase):
    builder_source=TrustedBuilderFixture.builder_source
    authoring_source=TrustedBuilderFixture.authoring_source
    argv=TrustedBuilderFixture.argv
    call=TrustedBuilderFixture.call

    @classmethod
    def setUpClass(cls):
        TrustedBuilderFixture.setUpClass.__func__(cls)
        result=subprocess.run(['cargo','build','--release','--locked','--offline','-p','flow-cli','--bin','flow'],cwd=ROOT,env=dict(os.environ),capture_output=True,text=True)
        if result.returncode:raise AssertionError(result.stderr)
        cls.release_flow=ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'release/flow'

    def setUp(self):TrustedBuilderFixture.setUp(self)

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_SEQUENCE_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump(dict(scope='NATIVE_SEQUENCE_CONTROL_CANDIDATE',observations=cls.observations),stream,indent=2);stream.write('\n')

    def source_text(self,wiring):
        return "from flow_sdk import DAG,task\n@task\ndef value():raise RuntimeError('body')\nwith DAG('sequence') as workflow:\n    first=value()\n    left=value()\n    right=value()\n    last=value()\n"+wiring+'\n'

    def construct(self,wiring):
        self.authoring_source(self.source_text(wiring));result=self.call()
        self.assertEqual(result.returncode,0,result.stdout+result.stderr);self.assertFalse(self.task_marker.exists())
        return json.loads(result.stdout)['definition']['payload']

    def test_right_shift_list_fanout_and_fanin_form_native_control_diamond(self):
        definition=self.construct('first >> [left,right] >> last')
        self.assertEqual([(edge['from_task'],edge['to_task'],edge['kind']) for edge in definition['edges']],
            [('value','value_2','CONTROL'),('value','value_3','CONTROL'),('value_2','value_4','CONTROL'),('value_3','value_4','CONTROL')])
        self.assertTrue(all(task['bindings']=={} for task in definition['tasks']))

    def test_mixed_task_group_sequences_preserve_containers_and_native_edges(self):
        text = '''from flow_sdk import DAG, TaskGroup, task
@task
def value():raise RuntimeError('body')
with DAG('mixed') as workflow:
    start=value()
    with TaskGroup('group') as group:
        left=value()
        right=value()
    other=value()
    finish=value()
targets=[group,other]
assert (start >> targets) is targets
assert (targets >> finish) is finish
'''
        self.authoring_source(text)
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout+result.stderr)
        definition = json.loads(result.stdout)['definition']['payload']
        self.assertEqual(len(definition['edges']), 6)
        self.assertTrue(all(edge['kind']=='CONTROL' for edge in definition['edges']))
        self.assertTrue(all(task['bindings']=={} for task in definition['tasks']))
        script = 'import sys;sys.path.insert(0,sys.argv[1]);\n'+text+'\nassert len(workflow._edges)==6\n'
        installed = subprocess.run([sys.executable, '-I', '-S', '-c', script, str(ROOT/'python')],
                                   capture_output=True, text=True)
        self.assertEqual(installed.returncode, 0, installed.stderr)

    def test_delivered_control_diamond_fixture_compiles_to_four_visible_tasks(self):
        self.authoring_source((ROOT/'tests/fixtures/authoring/control_diamond.py').read_text());result=self.call()
        self.assertEqual(result.returncode,0,result.stdout+result.stderr);definition=json.loads(result.stdout)['definition']['payload']
        self.assertEqual([task['path'] for task in definition['tasks']],['step','step_2','step_3','step_4']);self.assertEqual(len(definition['edges']),4)

    def test_tuple_fanout_fanin_preserves_original_container_and_target_identity(self):
        definition=self.construct('targets=(left,right)\nassert (first >> targets) is targets\nassert (targets >> last) is last')
        self.assertEqual(len(definition['edges']),4);self.assertTrue(all(edge['kind']=='CONTROL' for edge in definition['edges']))

    def test_empty_list_and_tuple_are_explicit_zero_edge_expansions(self):
        definition=self.construct('first >> []\n() >> last')
        self.assertEqual(definition['edges'],[])

    def test_mixed_invalid_target_rejects_before_any_control_edge_is_appended(self):
        definition=self.construct('try:first >> [left,object()]\nexcept ValueError:pass\nelse:raise RuntimeError("must reject")')
        self.assertEqual(definition['edges'],[])

    def test_invalid_fanin_rejects_before_any_control_edge_is_appended(self):
        definition=self.construct('try:[left,None] >> last\nexcept ValueError:pass\nelse:raise RuntimeError("must reject")')
        self.assertEqual(definition['edges'],[])

    def test_oversized_sequence_preserves_graph_after_resource_refusal(self):
        definition=self.construct('try:first >> [left]*1025\nexcept ValueError as error:assert error.code=="AUTHORING_RESOURCE_LIMIT"\nelse:raise RuntimeError("must reject")')
        self.assertEqual(definition['edges'],[])

    def test_generator_is_refused_without_iteration_or_hidden_side_effect(self):
        definition=self.construct('from pathlib import Path\ndef hidden():\n    Path(TASK_MARKER).write_text("iterated")\n    yield left\ntry:first >> hidden()\nexcept ValueError:pass\nelse:raise RuntimeError("must reject")')
        self.assertEqual(definition['edges'],[])

    def test_nested_sequences_are_not_silently_flattened_or_partially_applied(self):
        definition=self.construct('try:first >> [left,[right]]\nexcept ValueError:pass\nelse:raise RuntimeError("must reject")')
        self.assertEqual(definition['edges'],[])

    def test_foreign_dag_reference_refuses_whole_sequence(self):
        self.authoring_source(self.source_text('with DAG("foreign") as another:\n    alien=value()\ntry:first >> [left,alien]\nexcept ValueError:pass\nelse:raise RuntimeError("must reject")\ndel another'))
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertEqual(json.loads(result.stdout)['definition']['payload']['edges'],[])

    def test_native_duplicate_and_cycle_gates_still_reject_sequence_edges(self):
        for wiring,code in [('first >> [left,left]','DUPLICATE_EDGE'),('first >> [left,right]\n[left,right] >> first','GRAPH_CYCLE')]:
            with self.subTest(code=code):
                self.setUp();self.authoring_source(self.source_text(wiring));result=self.call()
                self.assertNotEqual(result.returncode,0);self.assertIn(code,result.stderr);self.assertFalse(self.task_marker.exists())

    def test_installed_sdk_uses_same_atomic_sequence_factory_as_verified_bridge(self):
        script="import sys;sys.path.insert(0,sys.argv[1]);from flow_sdk import DAG,task\n@task\ndef value():raise RuntimeError('body')\nwith DAG('package') as graph:\n a=value();b=value();c=value()\n a >> [b,c]\nassert len(graph._edges)==2\ntry:[b,None] >> c\nexcept ValueError:pass\nelse:raise RuntimeError('accepted')\nassert len(graph._edges)==2\n"
        result=subprocess.run([sys.executable,'-I','-S','-c',script,str(ROOT/'python')],capture_output=True,text=True)
        self.observations.append(dict(case=self.id(),installed_sdk=True,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))
        self.assertEqual(result.returncode,0,result.stderr)

    def test_public_release_diamond_runs_workers_then_replays_without_source_or_python(self):
        text="from pathlib import Path\nfrom flow_sdk import DAG,task,TaskContext\n@task\ndef value(*,context:TaskContext):\n    Path(TASK_MARKER).open('a').write(context.task_path+'\\n')\n    return context.task_path\nwith DAG('execute') as workflow:\n    first=value()\n    left=value()\n    right=value()\n    last=value()\nfirst >> [left,right] >> last\n"
        self.authoring_source(text)
        argv=[str(self.release_flow),'run',str(self.source),'--workspace',str(self.workspace),'--profile',str(self.profile),'--candidate-profile','--interpreter',sys.executable,'--trust-project','--intent','command:r128:'+'e'*32,'--json']
        result=subprocess.run(argv,capture_output=True,text=True)
        self.observations.append(dict(case=self.id(),argv=argv,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))
        self.assertEqual(result.returncode,0,result.stdout+result.stderr);data=json.loads(result.stdout)['data']
        lines=self.task_marker.read_text().splitlines();self.assertEqual((lines[0],lines[-1]),('value','value_4'));self.assertEqual(set(lines[1:-1]),{'value_2','value_3'})
        self.assertEqual(set(data['workflow']['tasks']),{'value','value_2','value_3','value_4'})
        for path,task in data['workflow']['tasks'].items():self.assertEqual(task['outputs']['result']['result']['payload']['value'],{'tag':'text','value':path})
        self.source.unlink()
        replay=subprocess.run([str(self.release_flow),'inspect','--workspace',str(self.workspace),'--profile',str(self.profile),'--candidate-profile','--intent','command:r128:'+'e'*32,'--json'],capture_output=True,text=True,env={'PATH':'/nonexistent','HOME':str(self.root)})
        self.observations.append(dict(case=self.id(),passive_replay=True,exit_code=replay.returncode,stdout=replay.stdout,stderr=replay.stderr))
        self.assertEqual(replay.returncode,0,replay.stderr);self.assertEqual(json.loads(replay.stdout)['data'],data)
