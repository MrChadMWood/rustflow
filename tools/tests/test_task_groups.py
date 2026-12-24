"""Actual trusted native group construction; task bodies stay in fresh workers."""
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import hashlib
import unittest
from trusted_builder_fixture import TrustedBuilderFixture
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental

ROOT=Path(__file__).resolve().parents[2]


# Its oracle is not elapsed time: the shared TrustedBuilderFixture setUp binds
# the candidate with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class TaskGroups(unittest.TestCase):
    builder_source=TrustedBuilderFixture.builder_source
    argv=TrustedBuilderFixture.argv
    call=TrustedBuilderFixture.call
    authoring_source=TrustedBuilderFixture.authoring_source

    @classmethod
    def setUpClass(cls):
        TrustedBuilderFixture.setUpClass.__func__(cls)
        result=subprocess.run(['cargo','build','--release','--locked','--offline','-p','flow-cli','--bin','flow'],cwd=ROOT,env=dict(os.environ),capture_output=True,text=True)
        if result.returncode:raise AssertionError(result.stderr)
        cls.release_flow=ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'release/flow'

    def setUp(self):TrustedBuilderFixture.setUp(self)

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_GROUP_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump(dict(scope='NATIVE_TASK_GROUP_CONSTRUCTION_CANDIDATE',observations=cls.observations),stream,indent=2);stream.write('\n')

    def source_text(self):
        return '''from pathlib import Path
from flow_sdk import DAG,task,TaskGroup
@task
def produce():
    Path(TASK_MARKER).open('a').write('produce\\n')
    return 7
@task
def consume(value):
    Path(TASK_MARKER).open('a').write('consume\\n')
    return value+1
with DAG('grouped') as workflow:
    with TaskGroup('left'):
        left=consume(produce())
    with TaskGroup('right'):
        right=consume(produce())
'''

    def test_closed_group_composition_matches_explicit_native_edges_and_identities(self):
        text = (ROOT/'tests/fixtures/authoring/group_control.py').read_text()
        grouped = self.compiled(text)
        explicit = self.compiled(text.replace('start >> extract >> transform >> finish',
                                              'start >> extracted >> transformed >> finish'))
        self.assertEqual(grouped['definition']['payload']['edges'], explicit['definition']['payload']['edges'])
        # Source capture identities differ; native task paths and ordinary contracts do not.
        for first, second in zip(grouped['definition']['payload']['tasks'], explicit['definition']['payload']['tasks']):
            self.assertEqual(first['path'], second['path'])
            self.assertEqual(first['bindings'], second['bindings'])
            self.assertEqual(first['outputs'], second['outputs'])

    def test_verified_bundle_expands_to_identical_native_normalization_input(self):
        data = self.compiled('''from flow_sdk import DAG, TaskGroup, task
@task
def value():raise RuntimeError('body')
def construct(grouped):
    with DAG('equivalent') as graph:
        start=value()
        with TaskGroup('extract') as extract:
            left=value()
            right=value()
        with TaskGroup('transform') as transform:
            first=value()
            second=value()
        finish=value()
        if grouped:
            start >> extract >> transform >> finish
        else:
            start >> [left,right]
            left >> [first,second]
            right >> [first,second]
            [first,second] >> finish
    return graph
def build_definition(context):
    grouped=construct(True).definition(context)
    explicit=construct(False).definition(context)
    assert grouped==explicit
    return grouped
''')
        self.assertEqual(len(data['definition']['payload']['edges']), 8)

    def test_verified_bundle_rejects_invalid_group_batches_without_partial_mutation(self):
        data = self.compiled('''from flow_sdk import DAG, TaskGroup, task
@task
def value():raise RuntimeError('body')
with DAG('atomic') as workflow:
    start=value()
    with TaskGroup('empty') as empty:pass
    with TaskGroup('outer') as outer:
        member=value()
        try:start >> outer
        except ValueError:pass
        else:raise AssertionError('open group')
        with TaskGroup('nested') as nested:value()
    for action in (lambda:start >> [nested,None], lambda:outer >> nested,
                   lambda:member >> outer, lambda:start >> empty, lambda:bool(outer)):
        before=(list(workflow._calls),list(workflow._edges),dict(workflow._occurrences),
                set(workflow._paths),dict(workflow._call_tokens),set(workflow._groups))
        try:action()
        except ValueError:pass
        else:raise AssertionError('invalid group accepted')
        assert before==(list(workflow._calls),list(workflow._edges),dict(workflow._occurrences),
                        set(workflow._paths),dict(workflow._call_tokens),set(workflow._groups))
''')
        self.assertEqual(data['definition']['payload']['edges'], [])

    def test_public_group_handle_chain_runs_then_inspects_without_source_or_python(self):
        self.authoring_source((ROOT/'tests/fixtures/authoring/group_control.py').read_text())
        argv = [str(self.release_flow), 'run', str(self.source), '--workspace', str(self.workspace),
                '--profile', str(self.profile), '--candidate-profile', '--interpreter', sys.executable,
                '--trust-project', '--intent', 'command:r128:'+'d'*32, '--json']
        result = subprocess.run(argv, capture_output=True, text=True)
        self.observations.append(dict(case=self.id(), argv=argv, exit_code=result.returncode,
                                      stdout=result.stdout, stderr=result.stderr))
        self.assertEqual(result.returncode, 0, result.stdout+result.stderr)
        data = json.loads(result.stdout)['data']
        self.assertEqual(set(data['workflow']['tasks']), {'step', 'extract/nested/step', 'transform/step', 'step_2'})
        for task in data['workflow']['tasks'].values():
            self.assertEqual(task['outputs']['result']['result']['payload']['value'], {'tag':'int', 'decimal':'7'})
        self.source.unlink()
        replay = subprocess.run([str(self.release_flow), 'inspect', '--workspace', str(self.workspace),
                                 '--profile', str(self.profile), '--candidate-profile',
                                 '--intent', 'command:r128:'+'d'*32, '--json'],
                                capture_output=True, text=True,
                                env={'PATH':'/nonexistent', 'HOME':str(self.root)})
        self.observations.append(dict(case=self.id(), passive_replay=True, exit_code=replay.returncode,
                                      stdout=replay.stdout, stderr=replay.stderr))
        self.assertEqual(replay.returncode, 0, replay.stderr)
        self.assertEqual(json.loads(replay.stdout)['data'], data)

    def test_groups_reuse_short_names_as_distinct_visible_native_tasks_without_bodies(self):
        self.authoring_source(self.source_text());result=self.call()
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        data=json.loads(result.stdout);payload=data['definition']['payload']
        self.assertEqual([task['path'] for task in payload['tasks']],['left/consume','left/produce','right/consume','right/produce'])
        self.assertEqual([(edge['from_task'],edge['to_task'],edge['kind']) for edge in payload['edges']],[('left/produce','left/consume','DATA'),('right/produce','right/consume','DATA')])
        self.assertFalse(self.task_marker.exists())
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)
        for task in payload['tasks']:
            self.assertEqual(task['implementation']['qualname'],task['path'].rsplit('/',1)[-1]+'.__wrapped__')

    def compiled(self,source):
        self.authoring_source(source);result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertFalse(self.task_marker.exists());return json.loads(result.stdout)

    def rejected(self,source,code):
        self.authoring_source(source);result=self.call();self.assertNotEqual(result.returncode,0)
        self.assertIn(code,result.stderr);self.assertFalse(self.task_marker.exists())
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='definition'").fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)
        return result

    def test_nested_groups_restore_root_scope_after_construction_exception(self):
        data=self.compiled('''from flow_sdk import DAG,task,TaskGroup
@task
def echo(value):
    raise RuntimeError('body must not run')
with DAG('nested') as workflow:
    try:
        with TaskGroup('outer'):
            with TaskGroup('inner'):
                echo(1)
                raise ValueError('construction exception')
    except ValueError:
        pass
    echo(2)
''')
        self.assertEqual([task['path'] for task in data['definition']['payload']['tasks']],['echo','outer/inner/echo'])

    def test_repeated_calls_are_numbered_within_each_group_not_global_order(self):
        text=self.source_text().replace('left=consume(produce())','left=consume(produce())\n        consume(produce())')
        data=self.compiled(text);paths=[task['path'] for task in data['definition']['payload']['tasks']]
        self.assertEqual(paths,['left/consume','left/consume_2','left/produce','left/produce_2','right/consume','right/produce'])

    def test_duplicate_full_group_or_task_path_is_never_silently_renamed(self):
        text=self.source_text().replace("TaskGroup('right')","TaskGroup('left')")
        self.rejected(text,'INVALID_AUTHORING_DEFINITION')

    def test_duplicate_explicit_full_task_path_within_group_rejects(self):
        self.rejected('''from flow_sdk import DAG,task,TaskGroup
@task(task_id='same')
def value():return 1
with DAG('duplicate') as workflow:
    with TaskGroup('group'):
        value()
        value()
''','INVALID_AUTHORING_DEFINITION')

    def test_group_prefix_does_not_hide_collision_with_an_explicit_root_path(self):
        self.rejected('''from flow_sdk import DAG,task,TaskGroup
@task(task_id='left/value')
def root():return 1
@task
def value():return 2
with DAG('collision') as workflow:
    root()
    with TaskGroup('left'):
        value()
''','INVALID_AUTHORING_DEFINITION')

    def test_cross_group_control_edge_does_not_create_an_input_value(self):
        data=self.compiled(self.source_text()+'\nleft >> right\n');definition=data['definition']['payload']
        control=[edge for edge in definition['edges'] if edge['kind']=='CONTROL']
        self.assertEqual(control,[dict(from_task='left/consume',to_task='right/consume',kind='CONTROL',output_name=None,input_name=None)])
        right=next(task for task in definition['tasks'] if task['path']=='right/consume')
        self.assertEqual(right['bindings'],dict(value=dict(kind='output',task_path='right/produce',output_name='result')))

    def test_native_cycle_gate_still_refuses_cross_group_cycles(self):
        self.rejected(self.source_text()+'\nleft >> right\nright >> left\n','GRAPH_CYCLE')

    def test_group_context_requires_a_dag_and_a_single_valid_segment(self):
        self.rejected('from flow_sdk import TaskGroup\nwith TaskGroup("outside"):pass\n','INVALID_AUTHORING_DEFINITION')

    def test_group_identifier_cannot_smuggle_a_path_segment(self):
        self.rejected('from flow_sdk import DAG,TaskGroup\nwith DAG("bad") as workflow:\n    with TaskGroup("outer/inner"):pass\n','INVALID_AUTHORING_DEFINITION')

    def test_group_depth_is_bounded_before_deeper_context_admission(self):
        self.rejected('''from contextlib import ExitStack
from flow_sdk import DAG,TaskGroup
with DAG('depth') as workflow:
    with ExitStack() as stack:
        for index in range(33):stack.enter_context(TaskGroup('g'+str(index)))
''','RESOURCE_LIMIT')

    def test_grouped_tasks_run_in_native_workers_then_replay_without_source_or_python(self):
        self.authoring_source(self.source_text())
        argv=[str(self.release_flow),'run',str(self.source),'--workspace',str(self.workspace),'--profile',str(self.profile),'--candidate-profile','--interpreter',sys.executable,'--trust-project','--intent','command:r128:'+'e'*32,'--json']
        started=time.monotonic();result=subprocess.run(argv,capture_output=True,text=True)
        with database(self.workspace/'metadata.sqlite') as connection:
            admissions=[dict(state=state,task_path=json.loads(body)['binding']['task_path']) for state,body in connection.execute('SELECT state,body FROM runtime_admissions')]
        self.observations.append(dict(case=self.id(),argv=argv,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr,elapsed_seconds=time.monotonic()-started,body_marker=self.task_marker.read_text() if self.task_marker.exists() else None,admissions=admissions))
        self.assertEqual(result.returncode,0,result.stdout+result.stderr);envelope=json.loads(result.stdout);tasks=envelope['data']['workflow']['tasks']
        self.assertEqual(set(tasks),{'left/produce','left/consume','right/produce','right/consume'})
        for name in ('left/consume','right/consume'):self.assertEqual(tasks[name]['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'8'})
        self.assertEqual(sorted(self.task_marker.read_text().splitlines()),['consume','consume','produce','produce'])
        self.source.unlink()
        inspected=subprocess.run([str(self.release_flow),'inspect','--workspace',str(self.workspace),'--profile',str(self.profile),'--candidate-profile','--intent','command:r128:'+'e'*32,'--json'],capture_output=True,text=True,env={'PATH':'/nonexistent','HOME':str(self.root)})
        self.observations.append(dict(case=self.id(),passive_replay=True,exit_code=inspected.returncode,stdout=inspected.stdout,stderr=inspected.stderr))
        self.assertEqual(inspected.returncode,0,inspected.stdout+inspected.stderr);self.assertEqual(json.loads(inspected.stdout)['data'],envelope['data'])

    def test_installed_sdk_and_verified_bridge_export_the_same_group_factory(self):
        script='import sys;sys.path.insert(0,sys.argv[1]);from flow_sdk import DAG,task,TaskGroup\n@task\ndef value():raise RuntimeError("body")\nwith DAG("installed") as graph:\n with TaskGroup("group"):\n  reference=value()\nassert reference.task_path=="group/value"\n'
        result=subprocess.run([sys.executable,'-I','-S','-c',script,str(ROOT/'python')],capture_output=True,text=True)
        self.assertEqual(result.returncode,0,result.stderr)
        self.observations.append(dict(case=self.id(),installed_sdk=True,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))

    def test_delivered_group_example_compiles_to_four_visible_native_nodes(self):
        data=self.compiled((ROOT/'tests/fixtures/authoring/grouped_tasks.py').read_text())
        self.assertEqual(data['definition']['payload']['dag_id'],'grouped_example')
        self.assertEqual([task['path'] for task in data['definition']['payload']['tasks']],['left/consume','left/produce','right/consume','right/produce'])

    def test_grouped_file_data_retains_native_managed_contract_and_full_paths(self):
        self.authoring_source('''from flow_sdk import DAG,task,TaskGroup,TaskContext
@task(codec='file',max_bytes=64)
def produce(*,context:TaskContext):
    output=context.output_file()
    with output.open() as stream:stream.write(b'grouped')
    return output
@task
def consume(value):
    with value.open() as stream:return len(stream.read())
with DAG('grouped_file') as workflow:
    with TaskGroup('extract'):
        first=produce()
    with TaskGroup('transform'):
        consume(first)
''')
        argv=[str(self.release_flow),'run',str(self.source),'--workspace',str(self.workspace),'--profile',str(self.profile),'--candidate-profile','--interpreter',sys.executable,'--trust-project','--intent','command:r128:'+'f'*32,'--json']
        result=subprocess.run(argv,capture_output=True,text=True)
        self.observations.append(dict(case=self.id(),argv=argv,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))
        self.assertEqual(result.returncode,0,result.stdout+result.stderr);tasks=json.loads(result.stdout)['data']['workflow']['tasks']
        parent=tasks['extract/produce']['outputs']['result']['result']
        self.assertEqual(parent['payload']['blob_digest'],'sha256:'+hashlib.sha256(b'grouped').hexdigest())
        self.assertEqual(tasks['transform/consume']['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'7'})
        with database(self.workspace/'metadata.sqlite') as connection:
            admissions=[json.loads(row[0]) for row in connection.execute('SELECT body FROM runtime_admissions')]
        consumer=next(row for row in admissions if row['binding']['task_path']=='transform/consume')
        self.assertEqual(consumer['context']['input_provenance']['value']['producer_task_path'],'extract/produce')
        self.assertEqual(consumer['context']['input_provenance']['value']['result_id'],parent['record_id'])
