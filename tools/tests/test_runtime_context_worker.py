"""Actual native context references bind fenced execution identities, not input DTOs."""
import json
import os
import signal
from pathlib import Path
import unittest
import subprocess
import test_source_cli as fixtures
import test_trusted_builder as selected
from store_fixtures import database


class RuntimeContextWorker(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixtures.SourceCli.setUpClass.__func__(cls)
        built=subprocess.run(['cargo','build','--locked','--offline','-p','flow-runtime','--example','task_context'],cwd=fixtures.ROOT,
            env=dict(os.environ,CARGO_HOME=str(fixtures.ROOT/'.cargo-home')),capture_output=True,text=True)
        if built.returncode:raise AssertionError(built.stderr)
        cls.task_driver=fixtures.ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'debug/examples/task_context'

    def setUp(self):
        fixtures.SourceCli.setUp(self);self.profile=fixtures.PROFILE
    argv=fixtures.SourceCli.argv
    call=fixtures.SourceCli.call
    task_context=selected.TrustedBuilder.task_context
    runtime_task_pause=selected.TrustedBuilder.runtime_task_pause

    def source_for(self,field='run_id',expression='value',extra=''):
        self.source.write_text('''from pathlib import Path
from flow_sdk import DAG,task,TaskContext,context_ref
@task
def consume(value,*,context: TaskContext):
    Path('''+repr(str(self.marker))+''').write_text('body')
    return '''+expression+'''
with DAG('context_ref') as workflow:
    consume(context_ref('''+repr(field)+'''))
'''+extra)

    def compiled_task(self):
        result=self.call('compile');self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        ref=json.loads(result.stdout)['data']['definition_ref']
        return {'schema_version':1,'command_id':'command:r128:'+'c'*32,'workspace':ref['workspace'],'operation':'run',
            'arguments':{'construction_id':ref['construction_id'],'construction_request_digest':ref['construction_request_digest'],'task_path':'consume'},
            'profile_id':ref['profile_id'],'trust_grants':[],'expected_incarnation':ref['incarnation']}

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_RUNTIME_CONTEXT_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(fixtures.ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump({'scope':'FENCED_NATIVE_RUNTIME_CONTEXT','observations':cls.observations},stream,indent=2);stream.write('\n')

    def test_owned_worker_wait_releases_writer_borrow_without_releasing_reservation_early(self):
        self.source_for()
        command = self.compiled_task()
        result = self.task_context(command, 'run-task-detached')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        body = json.loads(result.stdout)
        self.assertTrue(body['detached_wait'])
        self.assertTrue(body['detached_capacity_held'])
        self.assertEqual(body['receipt']['execution'], 'SUCCEEDED')
        self.assertTrue(body['receipt']['resources_released'])
        self.assertEqual(body['receipt']['shutdown'], 'QUIESCENT')
        self.assertEqual(self.marker.read_text(), 'body')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 1)

    def test_stop_request_observes_owned_worker_cleanup_without_fabricating_completion_or_release(self):
        self.source_for(expression='wait_and_return(value)', extra='''
import time
def wait_and_return(value):
    time.sleep(2)
    return value
''')
        command = self.compiled_task()
        result = self.task_context(command, 'run-task-detached-stop')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        body = json.loads(result.stdout)
        self.assertEqual(body['stop_reason'], 'LOCAL_TASK_STOP_REQUESTED')
        self.assertFalse(body['completion_committed'])
        self.assertTrue(body['reservation_held'])
        self.assertEqual(body['cleanup']['state'], 'QUIESCENT')
        for field in ('gate_exited', 'launcher_reaped', 'log_eof'):
            self.assertTrue(body['cleanup'][field])
        self.assertFalse(body['cleanup']['observation_failed'])
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'").fetchone()[0], 1)

    def test_failed_waiter_thread_start_recovers_worker_and_observes_cleanup(self):
        self.source_for(expression='wait_and_return(value)', extra='''
import time
def wait_and_return(value):
    time.sleep(2)
    return value
''')
        command = self.compiled_task()
        result = self.task_context(command, 'run-task-detached-thread-failure')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        body = json.loads(result.stdout)
        self.assertEqual(body['spawn_error'], 'TASK_WORKER_THREAD_START_FAILED')
        self.assertEqual(body['cleanup']['state'], 'QUIESCENT')
        self.assertFalse(body['completion_committed'])
        self.assertTrue(body['reservation_held'])
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'").fetchone()[0], 1)

    def test_stop_interrupts_managed_file_gate_release_ack_wait(self):
        self.source.write_text('''from pathlib import Path
from flow_sdk import DAG, task, TaskContext
@task(codec='file', max_bytes=32)
def consume(*, context: TaskContext):
    Path(''' + repr(str(self.marker)) + ''').write_text('must not execute')
    return context.output_file()
with DAG('release-stop') as workflow:
    consume()
''')
        command = self.compiled_task()
        process, ready = self.runtime_task_pause(command, 'run-task-release-stop')
        self.assertEqual(ready['state'], 'BEFORE_GATE_RELEASE')
        pidfd = os.pidfd_open(int(ready['process']['pid']))
        try:
            # The gate has sent its PID and is waiting for release. Holding it
            # prevents the file-limit ACK and all Python target creation.
            signal.pidfd_send_signal(pidfd, signal.SIGSTOP)
            output, error = process.communicate(input='release\n', timeout=10)
            self.assertEqual(process.returncode, 0, output + error)
            result = json.loads(output)
            self.assertEqual(result['release_error'], 'LOCAL_TASK_STOP_REQUESTED')
            self.assertLess(result['elapsed_ms'], 1000)
            self.assertEqual(result['cleanup']['state'], 'QUIESCENT')
            self.assertTrue(result['reservation_held'])
            self.assertFalse(result['completion_committed'])
            self.assertFalse(self.marker.exists())
        finally:
            try:
                signal.pidfd_send_signal(pidfd, signal.SIGKILL)
            except ProcessLookupError:
                pass
            os.close(pidfd)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'").fetchone()[0], 1)

    def test_context_references_match_native_admission_and_typed_worker_context(self):
        self.source.write_text('''import json
from pathlib import Path
from flow_sdk import DAG,task,TaskContext,context_ref
@task
def consume(run,attempt,segment,path,kind,cfg,*,context: TaskContext):
    assert (run,attempt,segment,path)==(context.run_id,context.attempt_id,context.segment_id,context.task_path)
    assert cfg==dict(context.configuration)
    assert context.has_field('invocation_kind') and context.field('invocation_kind')['value']=='MANUAL'
    assert not context.has_field('logical_interval') and dict(context.field('logical_interval'))=={'presence':'ABSENT'}
    assert not context.has_field('partition_key') and not context.has_field('mapped_key')
    Path('''+repr(str(self.marker))+''').write_text(json.dumps(dict(run=run,attempt=attempt,segment=segment,path=path,kind=kind,cfg=cfg)))
    return kind
with DAG('runtime_context') as workflow:
    consume(context_ref('run_id'),context_ref('attempt_id'),context_ref('segment_id'),context_ref('task_path'),context_ref('invocation_kind'),context_ref('configuration'))
''')
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        data=json.loads(result.stdout)['data'];observed=json.loads(self.marker.read_text())
        receipt=data['workflow']['tasks']['consume'];self.assertEqual(observed['kind'],'MANUAL')
        self.assertEqual(observed['run'],receipt['run_id']);self.assertEqual(observed['attempt'],receipt['attempt_id']);self.assertEqual(observed['segment'],receipt['segment_id'])
        with database(self.workspace/'metadata.sqlite') as connection:admission=json.loads(connection.execute('SELECT body FROM runtime_admissions').fetchone()[0])
        self.assertEqual(admission['context']['runtime_context']['logical_interval'],{'presence':'ABSENT'})
        self.assertEqual(admission['context']['runtime_context']['partition_key'],{'presence':'ABSENT'})

    def test_required_unavailable_interval_refuses_before_admission_or_worker_body(self):
        self.source_for('logical_interval');result=self.call();self.assertNotEqual(result.returncode,0)
        self.assertEqual(json.loads(result.stdout)['error']['code'],'UNAVAILABLE_CONTEXT_FIELD');self.assertFalse(self.marker.exists())
        with database(self.workspace/'metadata.sqlite') as connection:self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)

    def test_context_review_stays_deferred_without_fabricated_execution_ids(self):
        self.source_for();command=self.compiled_task();result=self.task_context(command,'review')
        self.assertEqual(result.returncode,0,result.stderr);report=json.loads(result.stdout)
        self.assertIsNone(report['runtime_context']);self.assertEqual(report['input_bindings'],{'tag':'map','entries':{}})
        self.assertEqual(report['pending_context_bindings'],{'value':{'kind':'context','field':'run_id'}})
        self.assertFalse(report['execution_authorized']);self.assertFalse(self.marker.exists())

    def test_context_from_retained_task_configuration_matches_typed_context(self):
        self.source_for('configuration',expression="dict(value)",extra='''\ndef build_definition(c):
    result=workflow.definition(c)
    result['tasks'][0]['configuration']={'tag':'map','entries':{'count':{'tag':'int','decimal':'7'},'optional':{'tag':'null'}}}
    return result
''')
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        value=json.loads(result.stdout)['data']['workflow']['tasks']['consume']['outputs']['result']['result']['payload']['value']
        self.assertEqual(value,{'tag':'map','entries':{'count':{'tag':'int','decimal':'7'},'optional':{'tag':'null'}}})

    def test_literal_context_looking_string_stays_literal_in_fresh_worker(self):
        self.source_for();self.source.write_text(self.source.read_text().replace("context_ref('run_id')",repr('${context.run_id}')))
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        value=json.loads(result.stdout)['data']['workflow']['tasks']['consume']['outputs']['result']['result']['payload']['value']
        self.assertEqual(value,{'tag':'text','value':'${context.run_id}'})

    def test_unknown_context_field_cannot_fall_back_to_ambient_clock(self):
        self.source_for('wall_time');result=self.call();self.assertNotEqual(result.returncode,0)
        self.assertEqual(json.loads(result.stdout)['error']['code'],'UNSUPPORTED_CONTEXT_FIELD');self.assertFalse(self.marker.exists())

    def test_runtime_context_observation_is_deeply_read_only_and_absence_not_null(self):
        self.source_for(expression='''check_context(context,value)''',extra='''\ndef check_context(context,value):
    assert context.field('logical_interval')['presence']=='ABSENT'
    assert 'value' not in context.field('logical_interval')
    try:context.field('logical_interval')['presence']='PRESENT'
    except TypeError:pass
    else:raise RuntimeError('mutable context')
    return value
''')
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        receipt=json.loads(result.stdout)['data']['workflow']['tasks']['consume']
        self.assertEqual(receipt['outputs']['result']['result']['payload']['value'],{'tag':'text','value':receipt['run_id']})

    def test_context_metadata_corruption_after_handshake_refuses_typed_permission(self):
        self.source_for();command=self.compiled_task();process,_=self.runtime_task_pause(command,'before-task-execute')
        with database(self.workspace/'metadata.sqlite') as connection:
            row=json.loads(connection.execute('SELECT body FROM runtime_admissions').fetchone()[0]);row['context']['runtime_context']['run_id']['value']['value']='run:r128:'+'f'*32
            connection.execute('UPDATE runtime_admissions SET body=?',(json.dumps(row).encode(),))
        _,error=process.communicate(input='release\n',timeout=10);self.assertNotEqual(process.returncode,0);self.assertIn('CORRUPT_STORE',error)
        self.assertFalse(self.marker.exists())

    def test_context_ref_worker_waits_for_permission_and_replays_without_source(self):
        self.source_for();command=self.compiled_task();self.source.unlink();process,_=self.runtime_task_pause(command,'before-task-execute')
        self.assertFalse(self.marker.exists());output,error=process.communicate(input='release\n',timeout=10)
        self.assertEqual(process.returncode,0,error);receipt=json.loads(output)['receipt']
        self.assertEqual(receipt['outputs']['result']['result']['payload']['value'],{'tag':'text','value':receipt['run_id']})
        inspected=self.task_context(command,'inspect-task-completion',interpreter='/nonexistent');self.assertEqual(inspected.returncode,0,inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout),receipt)

    def test_caller_context_dto_is_not_an_execution_argument(self):
        self.source_for();command=self.compiled_task();command['arguments']['runtime_context']={'run_id':{'presence':'PRESENT','value':{'tag':'text','value':'run:r128:'+'f'*32}}}
        result=self.task_context(command,'run-task');self.assertNotEqual(result.returncode,0);self.assertIn('INVALID_FIELDS',result.stderr)
        self.assertFalse(self.marker.exists())

    def test_shared_run_context_refs_keep_distinct_attempts_across_data_edge(self):
        self.source.write_text('''from flow_sdk import DAG,task,TaskContext,context_ref
@task
def produce(run,*,context: TaskContext):
    assert run==context.run_id
    return run
@task
def consume(value,run,attempt,*,context: TaskContext):
    assert value==run==context.run_id and attempt==context.attempt_id
    return run
with DAG('shared') as workflow:
    consume(produce(context_ref('run_id')),context_ref('run_id'),context_ref('attempt_id'))
''')
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr);workflow=json.loads(result.stdout)['data']['workflow']
        self.assertEqual({row['run_id'] for row in workflow['tasks'].values()},{workflow['run']['record_id']})
        self.assertNotEqual(workflow['tasks']['produce']['attempt_id'],workflow['tasks']['consume']['attempt_id'])
