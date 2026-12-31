"""Native shared-run managed-file DATA, real immutable bytes and fresh workers."""
import hashlib
import fcntl
import json
import os
import copy
import struct
import subprocess
import sys
import select
import shutil
import time
from pathlib import Path
import unittest
import python_workflow_fixture as fixtures
from python_workflow_fixture import PythonWorkflowFixture
from jsonschema import Draft202012Validator
from historical_inputs import historical_executable, provisioned_path
from store_fixtures import database
from wall_clock_profile import WALL_CLOCK_POLICY, wall_clock_incidental, wall_clock_policy

ROOT=Path(__file__).resolve().parents[2]


class FileWorkflow(PythonWorkflowFixture, unittest.TestCase):
    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_FILE_DATA_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump({'scope':'NATIVE_FILE_DATA_DAG_CANDIDATE','observations':cls.observations},stream,indent=2);stream.write('\n')

    def construct(self,size=8192,body=None,source=None,transform=None):
        body=body or '''with value.open() as stream:
        data=stream.read()
        assert not stream.writable()
    return len(data)'''
        self.chain_source='''from pathlib import Path
from rflow import DAG,task,TaskContext,ManagedInputFile
@task(codec='file',max_bytes=1048576)
def produce(*,context: TaskContext):
    output=context.output_file()
    with output.open() as stream:stream.write(b'x'*'''+str(size)+''')
    Path(TASK_MARKER).open('a').write('produce\\n')
    return output
@task
def consume(value):
    assert type(value) is ManagedInputFile
    Path(TASK_MARKER).open('a').write('consume\\n')
    '''+body+'''
with DAG('file_data') as workflow:
    consume(produce())
'''
        text=source if source is not None else self.chain_source
        super().construct(source=transform(text) if transform is not None else text)

    def blob(self):
        with database(self.workspace/'metadata.sqlite') as connection:
            receipt=json.loads(connection.execute('SELECT body FROM task_completions ORDER BY committed_sequence LIMIT 1').fetchone()[0])
        return self.workspace/('blob-'+receipt['outputs']['result']['result']['payload']['blob_digest'][7:])

    def selected_chain(self,**options):
        self.construct(**options)
        base=dict(self.command,operation='run')
        producer=dict(base,command_id='command:r128:'+'b'*32,arguments=dict(self.command['arguments'],task_path='produce'))
        result=self.task_context(producer,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout)['receipt'];record=receipt['outputs']['result']['result']
        consumer=dict(base,command_id='command:r128:'+'c'*32,arguments=dict(self.command['arguments'],task_path='consume',
            input_results={'value':{'producer_command_id':producer['command_id'],'output_name':'result','result_id':record['record_id']}}))
        return consumer,record

    # Retention, replay, identity and rollback oracles, not elapsed time: these
    # cases bind the candidate with only its wall-clock lifetimes raised
    # (wall_clock_profile.py). Cases whose subject is a profile lifetime, and
    # the compatibility cases that reopen stores born under the candidate or
    # name it to a predecessor, keep it. Expiry cases whose subject is the
    # command's own invocation policy are marked too: the policy states those
    # deadlines, and the candidate's owner lifetime would only bound their
    # setup compile (a false APPROVAL_EXPIRED on a loaded host).
    @wall_clock_incidental
    def test_file_data_dag_commits_one_run_and_exact_parent_result_without_payload_ipc(self):
        self.construct();result=self.run_workflow();self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout);self.assertEqual(receipt['execution'],'SUCCEEDED')
        self.assertEqual(receipt['tasks']['consume']['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'8192'})
        parent=receipt['tasks']['produce']['outputs']['result']['result']
        self.assertEqual(parent['payload']['blob_digest'],'sha256:'+hashlib.sha256(b'x'*8192).hexdigest())
        self.assertEqual({task['run_id'] for task in receipt['tasks'].values()},{receipt['run']['record_id']})
        with database(self.workspace/'metadata.sqlite') as connection:
            admissions=[json.loads(row[0]) for row in connection.execute('SELECT body FROM runtime_admissions')]
        consumer=next(row for row in admissions if row['context']['task_path']=='consume')
        self.assertEqual(consumer['context']['input_provenance']['value']['result_id'],parent['record_id'])
        self.assertEqual(consumer['context']['input_bindings']['entries']['value'],{'tag':'text','value':parent['record_id']})
        self.assertEqual(self.task_marker.read_text(),'produce\nconsume\n')
        inspected=self.run_workflow('inspect',interpreter='/nonexistent');self.assertEqual(inspected.returncode,0,inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout),receipt)

    @wall_clock_incidental
    def test_shared_standalone_runner_consumes_exact_prior_data_and_replays_without_worker(self):
        consumer, _ = self.selected_chain()
        self.workflow_input.write_text(json.dumps({'command': consumer, 'interpreter': sys.executable}))
        result = self.run_workflow('standalone-task')
        self.assertEqual(result.returncode, 0, result.stderr)
        observed = json.loads(result.stdout)
        self.assertFalse(observed['replayed'])
        self.assertEqual(observed['receipt']['outputs']['result']['result']['payload']['value'],
                         {'tag': 'int', 'decimal': '8192'})
        self.assertEqual(self.task_marker.read_text(), 'produce\nconsume\n')
        self.workflow_input.write_text(json.dumps({'command': consumer, 'interpreter': '/nonexistent'}))
        replay = self.run_workflow('standalone-task')
        self.assertEqual(replay.returncode, 0, replay.stderr)
        self.assertTrue(json.loads(replay.stdout)['replayed'])
        self.assertEqual(json.loads(replay.stdout)['receipt'], observed['receipt'])
        self.assertEqual(self.task_marker.read_text(), 'produce\nconsume\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 2)
            self.assertEqual(connection.execute('SELECT count(*) FROM workflows').fetchone()[0], 0)

    @wall_clock_incidental
    def test_empty_file_data_is_present_and_consumed_as_empty_file(self):
        self.construct(size=0);result=self.run_workflow();self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout);self.assertEqual(receipt['execution'],'SUCCEEDED')
        self.assertEqual(receipt['tasks']['consume']['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'0'})

    def declare_invocation_policy(self, recovery=False):
        # A marked (wall-clock incidental) case raises the policy's segment and
        # overall deadlines too: its real boottime segment otherwise passes
        # between process steps on a loaded host (INVOCATION_SEGMENT_EXPIRED).
        # A case that sets its own deadlines afterwards keeps them.
        self.command['arguments']['invocation_policy'] = wall_clock_policy(self, {
            'version': 1, 'clock_kind': 'LINUX_BOOTTIME_TIME_NAMESPACE_CS:2',
            'maximum_segments': '3', 'overall_deadline_ms': '30000', 'segment_deadline_ms': '10000',
        })
        if recovery:
            self.command['arguments']['invocation_policy'].update(version=2, recovery='QUIESCENT_NEVER_ADMITTED:1')
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))

    @wall_clock_incidental
    def test_invocation_budget_requires_native_capability_before_intent_mutation(self):
        self.construct()
        self.declare_invocation_policy()
        process, observed = self.paused('before-workflow-prepare')
        self.assertEqual(observed['state'], 'BEFORE_WORKFLOW_PREPARE')
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        stdout, stderr = process.communicate('release\n')
        self.assertNotEqual(process.returncode, 0, stdout)
        self.assertIn('UNSUPPORTED_STORE_CONTRACT', stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertFalse(self.task_marker.exists())

    def test_invocation_budget_persists_native_clock_and_fences_unjoined_execution(self):
        self.construct()
        self.declare_invocation_policy()
        self.enable_keyed_capabilities(invocation_budget=True)
        process, observed = self.paused('after-intent')
        self.assertEqual(observed['state'], 'WORKFLOW_INTENDED')
        with database(self.workspace / 'metadata.sqlite') as connection:
            initial = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()[0])
            budget = initial['invocation_budget']
            self.assertEqual(budget['policy'], self.command['arguments']['invocation_policy'])
            self.assertEqual(budget['segments_used'], '1')
            anchor = budget['anchor']
            self.assertEqual(anchor['boot_id'], Path('/proc/sys/kernel/random/boot_id').read_text().strip())
            self.assertEqual(anchor['time_namespace'], os.readlink('/proc/self/ns/time'))
            self.assertEqual(anchor['time_namespace'], os.readlink('/proc/self/ns/time_for_children'))
            offsets = dict((fields[0], fields[1:]) for line in Path('/proc/self/timens_offsets').read_text().splitlines() if (fields := line.split()))
            self.assertEqual(anchor['boottime_offset'], dict(zip(('seconds', 'nanoseconds'), offsets['boottime'])))
            self.assertEqual(int(anchor['upper_bound_ms']) - int(anchor['lower_bound_ms']), 10)
            self.assertEqual(int(budget['deadline_lower_ms']), int(anchor['lower_bound_ms']) + 30000)
            self.assertEqual(int(budget['segment_deadline_lower_ms']), int(anchor['lower_bound_ms']) + 10000)
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 0)
            before = self.catalog_image(connection)
        predecessor = self.invocation_clock_predecessor('flow')
        refused = subprocess.run([str(predecessor), 'inspect', '--workspace', str(self.workspace),
                                  '--profile', str(fixtures.PROFILE), '--candidate-profile',
                                  '--intent', self.command['command_id'], '--json'],
                                 capture_output=True, text=True)
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn('UNSUPPORTED_STORE_CONTRACT', refused.stdout + refused.stderr)
        stdout, stderr = process.communicate('release\n')
        self.assertNotEqual(process.returncode, 0, stdout)
        self.assertIn('INVOCATION_SEGMENT_AUTHORITY_REQUIRED', stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertFalse(self.task_marker.exists())

    @wall_clock_incidental
    def test_bound_invocation_clock_refuses_missing_domain_contract_before_mutation(self):
        self.construct()
        self.declare_invocation_policy()
        self.enable_keyed_capabilities(invocation_budget=True, invocation_clock_domain=False)
        process, observed = self.paused('before-workflow-prepare')
        self.assertEqual(observed['state'], 'BEFORE_WORKFLOW_PREPARE')
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        stdout, stderr = process.communicate('release\n')
        self.assertNotEqual(process.returncode, 0, stdout)
        self.assertIn('UNSUPPORTED_STORE_CONTRACT', stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertFalse(self.task_marker.exists())

    @wall_clock_incidental
    def test_initial_invocation_segment_executes_shared_workflow_and_preserves_task_counters(self):
        self.construct()
        self.declare_invocation_policy()
        self.enable_keyed_capabilities(invocation_budget=True, invocation_execution=True)
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stderr)
        receipt = json.loads(result.stdout)
        self.assertEqual(receipt['execution'], 'SUCCEEDED')
        self.assertEqual(self.task_marker.read_text(), 'produce\nconsume\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            initial = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()[0])
            admissions = [json.loads(row[0]) for row in connection.execute('SELECT body FROM runtime_admissions')]
            self.assertEqual(len(admissions), 2)
            for admission in admissions:
                reference = admission['context']['workflow_scope']['execution_segment']
                self.assertEqual(reference['segment_index'], '1')
                self.assertEqual(reference['workflow_sequence'], initial['committed_sequence'])
                self.assertEqual(reference['owner_generation'], initial['owner_generation'])
                self.assertEqual(reference['budget_digest'], 'sha256:' + hashlib.sha256(json.dumps(initial['invocation_budget'], sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()).hexdigest())
                self.assertEqual(admission['attempt']['payload']['retry_index'], '0')
                self.assertEqual(admission['segment']['payload']['segment_index'], '0')
            self.assertEqual(initial['invocation_budget']['segments_used'], '1')
        inspected = self.run_workflow('inspect', interpreter='/nonexistent')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), receipt)

    @wall_clock_incidental
    def test_initial_invocation_fixed_segment_expires_before_admission_without_mutation(self):
        self.construct()
        self.declare_invocation_policy()
        self.command['arguments']['invocation_policy']['segment_deadline_ms'] = '1000'
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        self.enable_keyed_capabilities(invocation_budget=True, invocation_execution=True)
        process, observed = self.paused('after-intent')
        self.assertEqual(observed['state'], 'WORKFLOW_INTENDED')
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        time.sleep(1.1)
        stdout, stderr = process.communicate('release\n')
        self.assertNotEqual(process.returncode, 0, stdout)
        self.assertIn('INVOCATION_SEGMENT_EXPIRED', stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertFalse(self.task_marker.exists())
        inspected = self.run_workflow('inspect', interpreter='/nonexistent')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertIsNone(json.loads(inspected.stdout))

    @wall_clock_incidental
    def test_initial_invocation_fixed_segment_expires_at_fresh_worker_permission(self):
        self.construct(source='''from pathlib import Path
from rflow import DAG, task
@task
def produce():
    Path(TASK_MARKER).write_text('must not run')
    return 1
with DAG('permission_expiry') as workflow:
    produce()
''')
        self.declare_invocation_policy()
        self.command['arguments']['invocation_policy']['segment_deadline_ms'] = '3000'
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        self.enable_keyed_capabilities(invocation_budget=True, invocation_execution=True)
        process, observed = self.paused('admission-expired-permission')
        self.assertEqual(observed['state'], 'ADMISSION_BEFORE_FRESH_TASK_PERMISSION')
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 1)
        time.sleep(3.1)
        stdout, stderr = process.communicate('release\n')
        self.assertEqual(process.returncode, 0, stderr)
        self.assertEqual(json.loads(stdout)['attempts'][0]['permission'], {'permission_error': 'INVOCATION_SEGMENT_EXPIRED'})
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertFalse(self.task_marker.exists())

    @wall_clock_incidental
    def test_initial_invocation_expiry_preserves_terminal_finalization_inspection_and_replay(self):
        self.construct(source='''from pathlib import Path
from rflow import DAG, task
@task
def produce():
    Path(TASK_MARKER).write_text('once')
    return 1
with DAG('completed_before_expiry') as workflow:
    produce()
''')
        self.declare_invocation_policy()
        self.command['arguments']['invocation_policy']['segment_deadline_ms'] = '5000'
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        self.enable_keyed_capabilities(invocation_budget=True, invocation_execution=True)
        process, observed = self.paused('after-first-task')
        self.assertEqual(observed['state'], 'WORKFLOW_FIRST_TASK_COMMITTED')
        with database(self.workspace / 'metadata.sqlite') as connection:
            task_before = connection.execute('SELECT body FROM task_completions').fetchall()
            self.assertEqual(len(task_before), 1)
        time.sleep(5.1)
        stdout, stderr = process.communicate('release\n')
        self.assertEqual(process.returncode, 0, stderr)
        receipt = json.loads(stdout)
        self.assertEqual(receipt['execution'], 'SUCCEEDED')
        inspected = self.run_workflow('inspect', interpreter='/nonexistent')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), receipt)
        replay = self.run_workflow(interpreter='/nonexistent')
        self.assertEqual(replay.returncode, 0, replay.stderr)
        self.assertEqual(json.loads(replay.stdout), receipt)
        self.assertEqual(self.task_marker.read_text(), 'once')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT body FROM task_completions').fetchall(), task_before)

    @wall_clock_incidental
    def test_initial_invocation_expiry_allows_recording_observed_exit_and_completion(self):
        self.construct(source='''from pathlib import Path
from rflow import DAG, task
@task
def produce():
    Path(TASK_MARKER).write_text('once')
    return 1
with DAG('late_evidence') as workflow:
    produce()
''')
        self.declare_invocation_policy()
        self.command['arguments']['invocation_policy']['segment_deadline_ms'] = '5000'
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        self.enable_keyed_capabilities(invocation_budget=True, invocation_execution=True)
        process, observed = self.paused('admission-late-completion')
        self.assertEqual(observed['state'], 'WORKER_EXIT_OBSERVED_BEFORE_DURABLE_EVIDENCE')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 0)
            admission = json.loads(connection.execute('SELECT body FROM runtime_admissions').fetchone()[0])
            launch_id = admission['launch_intent_id']
            self.assertEqual(connection.execute('SELECT state FROM launches WHERE launch_id=?', (launch_id,)).fetchone()[0], 'PERMITTED')
        time.sleep(5.1)
        stdout, stderr = process.communicate('release\n')
        self.assertEqual(process.returncode, 0, stderr)
        result = json.loads(stdout)
        self.assertEqual(result['permission_error'], 'INVOCATION_SEGMENT_EXPIRED')
        self.assertEqual(result['receipt']['execution_observed'], 'SUCCEEDED')
        self.assertEqual(self.task_marker.read_text(), 'once')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 1)
            self.assertEqual(connection.execute('SELECT state FROM launches WHERE launch_id=?', (launch_id,)).fetchone()[0], 'QUIESCENT')

    @wall_clock_incidental
    def test_successor_refuses_quiescent_admitted_attempt_without_durable_completion_proposal(self):
        self.check_quiescent_admitted_loss()

    def check_quiescent_admitted_loss(self, unknown=False, recovery=True, overall_ms=None):
        self.construct(source='''from pathlib import Path
from rflow import DAG, task
@task
def produce():
    Path(TASK_MARKER).open('a').write('once\\n')
    return 1
with DAG('quiescent_missing_proposal') as workflow:
    produce()
''')
        self.declare_invocation_policy(recovery=recovery)
        if overall_ms is not None:
            self.command['arguments']['invocation_policy']['overall_deadline_ms'] = str(overall_ms)
            self.command['arguments']['invocation_policy']['segment_deadline_ms'] = str(overall_ms)
            self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        self.enable_keyed_capabilities(family=True, recovery=True, invocation_budget=True,
                                       invocation_execution=True, invocation_recovery=True, closed_finalization=True, task_unknown=unknown)
        process, observed = self.paused('admission-after-durable-exit')
        self.assertEqual(observed['state'], 'PROCESS_EXIT_COMMITTED_BEFORE_TASK_COMPLETION')
        with database(self.workspace / 'metadata.sqlite') as connection:
            admission_raw = connection.execute('SELECT body FROM runtime_admissions').fetchone()[0]
            admission = json.loads(admission_raw)
            self.assertEqual(admission['attempt']['payload']['retry_index'], '0')
            self.assertEqual(admission['segment']['payload']['segment_index'], '0')
            self.assertEqual(admission['state'], 'ADMITTED')
            self.assertEqual(connection.execute('SELECT state FROM runtime_admissions WHERE command_id=?', (admission['command_id'],)).fetchone()[0], 'ADMITTED')
            self.assertEqual(connection.execute("SELECT count(*) FROM launches WHERE state!='QUIESCENT'").fetchone()[0], 0)
            self.assertEqual(connection.execute('SELECT state FROM launches WHERE launch_id=?', (admission['launch_intent_id'],)).fetchone()[0], 'QUIESCENT')
            launch_raw, fact_raw, fact_digest, launch_digest = connection.execute(
                "SELECT l.body,f.canonical_body,f.body_digest,l.body_digest FROM launches l JOIN facts f ON f.sequence=l.last_sequence WHERE l.launch_id=? AND f.kind='LAUNCH_TRANSITION' AND f.entity_id=l.launch_id",
                (admission['launch_intent_id'],)).fetchone()
            self.assertEqual(launch_raw, fact_raw)
            self.assertEqual(launch_digest, fact_digest)
            self.assertEqual('sha256:' + hashlib.sha256(launch_raw).hexdigest(), fact_digest)
            terminal = json.loads(launch_raw)
            self.assertEqual(terminal['state'], 'QUIESCENT')
            self.assertEqual(terminal['admission_command_id'], admission['command_id'])
            self.assertEqual(terminal['process']['channel_id'], admission['binding']['channel_id'])
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 0)
            before = self.catalog_image(connection)
        process.kill()
        process.wait()
        # A committed process stop is not a retained task outcome or permission
        # to create a fresh attempt. Even terminal-only recovery must refuse.
        for mode in ('run', 'recover-execution', 'recover-finalization'):
            with self.subTest(mode=mode):
                refused = self.run_workflow(mode)
                self.assertNotEqual(refused.returncode, 0, refused.stdout)
                expected = 'UNFINISHED_ADMISSION' if mode == 'run' else 'RESOURCE_BUSY'
                if mode == 'recover-execution' and not recovery:
                    expected = 'INVOCATION_RECOVERY_FORBIDDEN'
                self.assertIn(expected, refused.stderr)
                with database(self.workspace / 'metadata.sqlite') as connection:
                    self.assertEqual(self.catalog_image(connection), before)
                    self.assertEqual(connection.execute('SELECT body FROM runtime_admissions').fetchone()[0], admission_raw)
                self.assertEqual(self.task_marker.read_text(), 'once\n')
        return admission, before

    @wall_clock_incidental
    def test_quiescent_lost_proposal_records_unknown_without_task_completion_or_execution(self):
        self.check_quiescent_unknown()

    def check_quiescent_unknown(self):
        admission, before = self.check_quiescent_admitted_loss(unknown=True)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_path': 'produce'}))
        absent = self.run_workflow('inspect-task-unknown')
        self.assertEqual(absent.returncode, 0, absent.stderr)
        self.assertIsNone(json.loads(absent.stdout))
        result = self.run_workflow('reconcile-task-unknown')
        self.assertEqual(result.returncode, 0, result.stderr)
        unknown = json.loads(result.stdout)
        schema = json.loads((ROOT / 'schemas/task-unknown-reconciliation.schema.json').read_text())
        Draft202012Validator.check_schema(schema)
        Draft202012Validator(schema).validate(unknown)
        self.assertEqual(unknown['state'], 'UNKNOWN')
        self.assertEqual(unknown['reason'], 'COMPLETION_PROPOSAL_UNAVAILABLE:1')
        self.assertEqual(unknown['reservation'], 'HELD')
        self.assertEqual(unknown['external_effects'], 'UNRESOLVED')
        self.assertFalse(unknown['execution_authorized'])
        self.assertEqual(unknown['attempt_id'], admission['binding']['attempt_id'])
        self.assertEqual(unknown['segment_id'], admission['binding']['segment_id'])
        self.assertEqual(unknown['previous_owner_generation'], admission['owner_generation'])
        self.assertEqual(unknown['owner_generation'], str(int(admission['owner_generation']) + 1))
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'").fetchone()[0], 1)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'").fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_COMPLETED'").fetchone()[0], 0)
            after = self.catalog_image(connection)
            self.assertNotEqual(after, before)
            for name in ('records', 'runtime_admissions', 'runtime_workers', 'launches', 'intents', 'workflows', 'workflow_tasks'):
                self.assertEqual(dict(after)[name], dict(before)[name])
        for mode in ('reconcile-task-unknown', 'inspect-task-unknown'):
            replay = self.run_workflow(mode)
            self.assertEqual(replay.returncode, 0, replay.stderr)
            self.assertEqual(json.loads(replay.stdout), unknown)
            with database(self.workspace / 'metadata.sqlite') as connection:
                self.assertEqual(self.catalog_image(connection), after)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        for mode in ('run', 'recover-execution', 'recover-finalization'):
            refused = self.run_workflow(mode)
            self.assertNotEqual(refused.returncode, 0)
            self.assertIn('UNFINISHED_ADMISSION' if mode == 'run' else 'RESOURCE_BUSY', refused.stderr)
            with database(self.workspace / 'metadata.sqlite') as connection:
                self.assertEqual(self.catalog_image(connection), after)
        self.assertEqual(self.task_marker.read_text(), 'once\n')
        return unknown

    @wall_clock_incidental
    def test_quiescent_unknown_reconciliation_refuses_legacy_execution_policy(self):
        _, before = self.check_quiescent_admitted_loss(unknown=True, recovery=False)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_path': 'produce'}))
        refused = self.run_workflow('reconcile-task-unknown')
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn('INVOCATION_RECOVERY_FORBIDDEN', refused.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)

    @wall_clock_incidental
    def test_quiescent_unknown_reconciliation_after_overall_expiry_does_not_renew_execution(self):
        admission, _ = self.check_quiescent_admitted_loss(unknown=True, overall_ms=5000)
        time.sleep(5.1)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_path': 'produce'}))
        result = self.run_workflow('reconcile-task-unknown')
        self.assertEqual(result.returncode, 0, result.stderr)
        body = json.loads(result.stdout)
        self.assertEqual(body['state'], 'UNKNOWN')
        self.assertEqual(body['attempt_id'], admission['binding']['attempt_id'])
        self.assertEqual(body['reservation'], 'HELD')
        with database(self.workspace / 'metadata.sqlite') as connection:
            after = self.catalog_image(connection)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        refused = self.run_workflow('recover-execution')
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn('RESOURCE_BUSY', refused.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), after)
        self.assertEqual(self.task_marker.read_text(), 'once\n')

    @wall_clock_incidental
    def test_quiescent_unknown_readers_reject_coherently_rehashed_authority_changes(self):
        original = self.check_quiescent_unknown()
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_path': 'produce'}))
        with database(self.workspace / 'metadata.sqlite') as connection:
            sequence, raw, digest = connection.execute("SELECT sequence,canonical_body,body_digest FROM facts WHERE kind='WORKFLOW_TASK_UNKNOWN_RECONCILED'").fetchone()
        for mutation in ('admission', 'process_exit', 'worker_permission', 'attempt', 'execution_segment', 'released', 'succeeded', 'null-process', 'extra-field', 'cut'):
            with self.subTest(mutation=mutation):
                body = copy.deepcopy(original)
                if mutation in ('admission', 'process_exit', 'worker_permission'):
                    body[mutation]['digest'] = 'sha256:' + 'f' * 64
                elif mutation == 'attempt':
                    body['attempt_id'] = 'attempt:r128:' + 'f' * 32
                elif mutation == 'execution_segment':
                    body['previous_execution_segment']['budget_digest'] = 'sha256:' + 'f' * 64
                elif mutation == 'released':
                    body['reservation'] = 'RELEASED'
                elif mutation == 'succeeded':
                    body['state'] = 'SUCCEEDED'
                elif mutation == 'null-process':
                    body['process_exit'] = None
                elif mutation == 'extra-field':
                    body['completion_proposal'] = None
                else:
                    body['evidence_cut'] = str(int(body['evidence_cut']) - 1)
                altered = json.dumps(body, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()
                changed_digest = 'sha256:' + hashlib.sha256(altered).hexdigest()
                with database(self.workspace / 'metadata.sqlite') as connection:
                    connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?', (altered, changed_digest, sequence))
                    connection.execute("UPDATE read_projection_versions SET body=?,body_digest=? WHERE entity_key=? AND valid_from=?", (altered, changed_digest, 'task-unknown:' + original['command_id'], sequence))
                    before = self.catalog_image(connection)
                refused = self.run_workflow('inspect-task-unknown')
                self.assertNotEqual(refused.returncode, 0)
                self.assertIn('CORRUPT_STORE', refused.stderr)
                with database(self.workspace / 'metadata.sqlite') as connection:
                    self.assertEqual(self.catalog_image(connection), before)
                    connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?', (raw, digest, sequence))
                    connection.execute("UPDATE read_projection_versions SET body=?,body_digest=? WHERE entity_key=? AND valid_from=?", (raw, digest, 'task-unknown:' + original['command_id'], sequence))
                inspected = self.run_workflow('inspect-task-unknown')
                self.assertEqual(inspected.returncode, 0, inspected.stderr)
                self.assertEqual(json.loads(inspected.stdout), original)

    @wall_clock_incidental
    def test_quiescent_unknown_reconciliation_requires_separate_capability(self):
        _, before = self.check_quiescent_admitted_loss()
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_path': 'produce'}))
        refused = self.run_workflow('reconcile-task-unknown')
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn('UNSUPPORTED_STORE_CONTRACT', refused.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)

    @wall_clock_incidental
    def test_quiescent_unknown_refuses_overlapping_projection_on_read_and_replay(self):
        original = self.check_quiescent_unknown()
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_path': 'produce'}))
        sequence = int(original['committed_sequence'])
        key = 'task-unknown:' + original['command_id']
        with database(self.workspace / 'metadata.sqlite') as connection:
            connection.execute("INSERT INTO read_projection_versions(projection_name,projection_version,entity_key,valid_from,valid_to,body,body_digest,tombstone) SELECT projection_name,projection_version,entity_key,?-1,?+1,body,body_digest,tombstone FROM read_projection_versions WHERE entity_key=? AND valid_from=?", (sequence, sequence, key, sequence))
            before = self.catalog_image(connection)
        for mode in ('inspect-task-unknown', 'reconcile-task-unknown'):
            refused = self.run_workflow(mode)
            self.assertNotEqual(refused.returncode, 0)
            self.assertIn('CORRUPT_STORE', refused.stderr)
            with database(self.workspace / 'metadata.sqlite') as connection:
                self.assertEqual(self.catalog_image(connection), before)
        with database(self.workspace / 'metadata.sqlite') as connection:
            connection.execute('DELETE FROM read_projection_versions WHERE entity_key=? AND valid_from=?', (key, sequence - 1))
        inspected = self.run_workflow('inspect-task-unknown')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), original)

    @wall_clock_incidental
    def test_quiescent_unknown_refuses_unstarted_and_completed_tasks_without_owner_change(self):
        self.construct(source='''from pathlib import Path
from rflow import DAG, task
@task
def produce():
    Path(TASK_MARKER).write_text('once')
    return 1
with DAG('unknown_admission_gates') as workflow:
    produce()
''')
        self.declare_invocation_policy(recovery=True)
        self.enable_keyed_capabilities(invocation_budget=True, invocation_execution=True, invocation_recovery=True, task_unknown=True)
        process, _ = self.paused('after-intent')
        process.kill()
        process.wait()
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_path': 'produce'}))
        refused = self.run_workflow('reconcile-task-unknown')
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn('TASK_NOT_ADMITTED', refused.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertFalse(self.task_marker.exists())
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        completed = self.run_workflow('recover-execution')
        self.assertEqual(completed.returncode, 0, completed.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_path': 'produce'}))
        refused = self.run_workflow('reconcile-task-unknown')
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn('TASK_ALREADY_COMPLETED', refused.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertEqual(self.task_marker.read_text(), 'once')

    @wall_clock_incidental
    def test_quiescent_unknown_refuses_unresolved_launch_without_inventing_process_death(self):
        self.construct(source='''from pathlib import Path
from rflow import DAG, task
@task
def produce():
    Path(TASK_MARKER).write_text('must not execute')
    return 1
with DAG('unknown_live_gate') as workflow:
    produce()
''')
        self.declare_invocation_policy(recovery=True)
        self.enable_keyed_capabilities(invocation_budget=True, invocation_execution=True, invocation_recovery=True, task_unknown=True)
        process, observed = self.paused('admission-pause')
        self.assertEqual(observed['state'], 'FIRST_ADMISSION_PERMITTED')
        process.kill()
        process.wait()
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_path': 'produce'}))
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        refused = self.run_workflow('reconcile-task-unknown')
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn('UNFINISHED_LAUNCH', refused.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertFalse(self.task_marker.exists())

    @wall_clock_incidental
    def test_quiescent_unknown_refuses_changed_request_and_unselected_task(self):
        _, before = self.check_quiescent_admitted_loss(unknown=True)
        altered = copy.deepcopy(self.command)
        altered['arguments']['invocation_policy']['maximum_segments'] = '2'
        for command, path, error in ((altered, 'produce', 'INTENT_COLLISION'), (self.command, 'missing', 'WORKFLOW_TASK_NOT_SELECTED')):
            self.workflow_input.write_text(json.dumps({'command': command, 'interpreter': '/nonexistent', 'task_path': path}))
            refused = self.run_workflow('reconcile-task-unknown')
            self.assertNotEqual(refused.returncode, 0)
            self.assertIn(error, refused.stderr)
            with database(self.workspace / 'metadata.sqlite') as connection:
                self.assertEqual(self.catalog_image(connection), before)

    @wall_clock_incidental
    def test_quiescent_unknown_is_invisible_to_an_earlier_snapshot(self):
        self.check_quiescent_admitted_loss(unknown=True)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_path': 'produce'}))
        reader, observed = self.paused('inspect-task-unknown-held')
        self.assertEqual(observed['state'], 'UNKNOWN_SNAPSHOT_CAPTURED')
        reconciled = self.run_workflow('reconcile-task-unknown')
        self.assertEqual(reconciled.returncode, 0, reconciled.stderr)
        stdout, stderr = reader.communicate('release\n')
        self.assertEqual(reader.returncode, 0, stderr)
        self.assertIsNone(json.loads(stdout))
        current = self.run_workflow('inspect-task-unknown')
        self.assertEqual(current.returncode, 0, current.stderr)
        self.assertEqual(json.loads(current.stdout), json.loads(reconciled.stdout))

    def construct_retained_scalar_proposal(self, capability=True, fail=False, publication=False, equal_ports=False, overall_ms=None):
        self.construct(source='''from pathlib import Path
from rflow import DAG, task
@task
def produce():
    Path(TASK_MARKER).open('a').write('once\\n')
    RETURN_OR_FAIL
with DAG('retained_scalar_proposal') as workflow:
    produce()
'''.replace('from rflow import DAG, task', 'from rflow import DAG, task, Output')
   .replace('@task\n', "@task(outputs={'left': Output(), 'right': Output()})\n" if equal_ports else '@task\n')
   .replace('RETURN_OR_FAIL', "raise ValueError('expected definitive failure')" if fail else "return {'left': 7, 'right': 7}" if equal_ports else "return {'actual': 7}"))
        self.declare_invocation_policy(recovery=True)
        if overall_ms is not None:
            self.command['arguments']['invocation_policy'].update(overall_deadline_ms=str(overall_ms), segment_deadline_ms=str(overall_ms))
            self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        self.enable_keyed_capabilities(family=publication, recovery=publication, closed_finalization=publication,
                                       invocation_budget=True, invocation_execution=True,
                                       invocation_recovery=True, task_unknown=True, proposal_retention=capability, retained_publication=publication)

    def prepare_retained_scalar_proposal(self, fail=False, publication=False, equal_ports=False, overall_ms=None, successor=False):
        self.construct_retained_scalar_proposal(fail=fail, publication=publication, equal_ports=equal_ports, overall_ms=overall_ms)
        if successor:
            first, observed = self.paused('after-intent')
            self.assertEqual(observed['state'],'WORKFLOW_INTENDED')
            first.kill()
            first.wait()
            self.assertFalse(self.task_marker.exists())
        process, observed = self.paused('recover-admission-retained-proposal' if successor else 'admission-retained-proposal')
        self.assertEqual(observed['state'], 'PROPOSAL_AND_NATIVE_EXIT_RETAINED')
        with database(self.workspace / 'metadata.sqlite') as connection:
            admission = json.loads(connection.execute('SELECT body FROM runtime_admissions').fetchone()[0])
            sequence, raw = connection.execute("SELECT sequence,canonical_body FROM facts WHERE kind='TASK_COMPLETION_PROPOSAL_RETAINED'").fetchone()
            retained = json.loads(raw)
            schema = json.loads((ROOT / 'schemas/task-proposal-retention.schema.json').read_text())
            Draft202012Validator.check_schema(schema)
            Draft202012Validator(schema).validate(retained)
            self.assertEqual(retained['state'], 'RETAINED_NOT_COMPLETED:1')
            self.assertEqual(retained['attempt_id'], admission['binding']['attempt_id'])
            self.assertEqual(retained['segment_id'], admission['binding']['segment_id'])
            self.assertEqual(retained['admission_sequence'], admission['committed_sequence'])
            self.assertEqual(retained['owner_generation'], admission['owner_generation'])
            self.assertEqual(retained['reservation'], 'HELD')
            self.assertFalse(retained['execution_authorized'])
            self.assertEqual(int(retained['process_receipt']['committed_sequence']) + 1, sequence)
            self.assertEqual(connection.execute('SELECT state FROM launches WHERE launch_id=?', (admission['launch_intent_id'],)).fetchone()[0], 'QUIESCENT')
            self.assertEqual(connection.execute("SELECT state FROM runtime_admissions WHERE command_id=?", (admission['command_id'],)).fetchone()[0], 'ADMITTED')
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0], 0)
        self.assertEqual(self.task_marker.read_text(), 'once\n')
        return process, admission, retained

    @wall_clock_incidental
    def test_native_exit_and_genuine_scalar_proposal_survive_controller_loss_without_unknown_or_retry(self):
        process, admission, retained = self.prepare_retained_scalar_proposal()
        process.kill()
        process.wait()
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_command_id': admission['command_id']}))
        inspected = self.run_workflow('inspect-retained-proposal')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), retained)
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_path': 'produce'}))
        unknown = self.run_workflow('reconcile-task-unknown')
        self.assertNotEqual(unknown.returncode, 0)
        self.assertIn('TASK_PROPOSAL_AVAILABLE', unknown.stderr)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        execution = self.run_workflow('recover-execution')
        self.assertNotEqual(execution.returncode, 0)
        self.assertIn('RESOURCE_BUSY', execution.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertEqual(self.task_marker.read_text(), 'once\n')

    @wall_clock_incidental
    def test_retained_scalar_proposal_commits_exact_original_completion_under_original_owner(self):
        process, admission, retained = self.prepare_retained_scalar_proposal()
        stdout, stderr = process.communicate('release\n')
        self.assertEqual(process.returncode, 0, stderr)
        completion = json.loads(stdout)['receipt']
        self.assertEqual(completion['completion_proposal'], retained['completion_proposal'])
        self.assertEqual(completion['completion_digest'], retained['completion_digest'])
        self.assertEqual(completion['process_receipt'], retained['process_receipt'])
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT state FROM runtime_admissions WHERE command_id=?', (admission['command_id'],)).fetchone()[0], 'TERMINAL')
            before = self.catalog_image(connection)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_command_id': admission['command_id']}))
        inspected = self.run_workflow('inspect-retained-proposal')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), retained)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertEqual(self.task_marker.read_text(), 'once\n')

    @wall_clock_incidental
    def test_retained_scalar_completion_recovers_same_attempt_without_execution_then_finalizes(self):
        self.check_retained_task_publication(fail=False)

    @wall_clock_incidental
    def test_retained_failed_completion_recovers_definitive_failure_without_rerun(self):
        self.check_retained_task_publication(fail=True)

    def check_retained_task_publication(self, fail=False, equal_ports=False, expired=False, successor=False):
        process, admission, retained = self.prepare_retained_scalar_proposal(fail=fail, publication=True, equal_ports=equal_ports, overall_ms=5000 if expired else None, successor=successor)
        if expired:
            time.sleep(5.1)
        process.kill()
        process.wait()
        with database(self.workspace / 'metadata.sqlite') as connection:
            originals = {name: connection.execute('SELECT * FROM ' + name + ' ORDER BY rowid').fetchall()
                         for name in ('runtime_workers', 'launches', 'intents')}
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_path': 'produce'}))
        result = self.run_workflow('recover-retained-task')
        self.assertEqual(result.returncode, 0, result.stderr)
        receipt = json.loads(result.stdout)
        self.assertEqual(receipt['execution'], 'FAILED' if fail else 'SUCCEEDED')
        self.assertEqual(receipt['completion_proposal'], retained['completion_proposal'])
        self.assertEqual(receipt['completion_digest'], retained['completion_digest'])
        self.assertEqual(receipt['process_receipt'], retained['process_receipt'])
        self.assertEqual(receipt['attempt_id'], admission['binding']['attempt_id'])
        self.assertEqual(receipt['segment_id'], admission['binding']['segment_id'])
        self.assertEqual(receipt['run_id'], admission['binding']['run_id'])
        self.assertEqual(receipt['producer_owner_generation'], admission['owner_generation'])
        self.assertEqual(receipt['owner_generation'], str(int(admission['owner_generation']) + 1))
        with database(self.workspace / 'metadata.sqlite') as connection:
            authority = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='TASK_RETAINED_PROPOSAL_PUBLISHED'").fetchone()[0])
            schema = json.loads((ROOT / 'schemas/retained-task-publication.schema.json').read_text())
            Draft202012Validator.check_schema(schema)
            Draft202012Validator(schema).validate(authority)
            self.assertEqual(connection.execute('SELECT state FROM runtime_admissions WHERE command_id=?', (admission['command_id'],)).fetchone()[0], 'TERMINAL')
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'").fetchone()[0], 1 if successor else 0)
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 1)
            for name, rows in originals.items():
                self.assertEqual(connection.execute('SELECT * FROM ' + name + ' ORDER BY rowid').fetchall(), rows)
            after = self.catalog_image(connection)
        replay = self.run_workflow('recover-retained-task')
        self.assertEqual(replay.returncode, 0, replay.stderr)
        self.assertEqual(json.loads(replay.stdout), receipt)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_command_id': admission['command_id']}))
        inspected = self.run_workflow('inspect-task-completion')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), receipt)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), after)
        finalization = self.run_workflow('recover-finalization', interpreter='/nonexistent')
        self.assertEqual(finalization.returncode, 0, finalization.stderr)
        workflow = json.loads(finalization.stdout)
        self.assertEqual(workflow['execution'], receipt['execution'])
        self.assertEqual(workflow['tasks']['produce'], receipt)
        with database(self.workspace / 'metadata.sqlite') as connection:
            authority = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_FINALIZATION_RECOVERED'").fetchone()[0])
            self.assertEqual(authority['previous_task_publication'], receipt['recovery'])
            Draft202012Validator(json.loads((ROOT / 'schemas/workflow-finalization-recovery.schema.json').read_text())).validate(authority)
            self.assertEqual(authority['previous_owner_generation'], receipt['owner_generation'])
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 1)
        self.assertEqual(self.task_marker.read_text(), 'once\n')
        return receipt, workflow

    @wall_clock_incidental
    def test_retained_task_publication_after_overall_expiry_uses_no_new_execution_segment(self):
        self.check_retained_task_publication(expired=True)

    @wall_clock_incidental
    def test_retained_completion_after_execution_successor_preserves_run_and_segment_history(self):
        self.check_retained_task_publication(successor=True)

    @wall_clock_incidental
    def test_recovered_equal_scalar_ports_share_result_without_losing_publication_provenance(self):
        receipt, _ = self.check_retained_task_publication(equal_ports=True)
        self.assertEqual(receipt['outputs']['left']['result']['record_id'], receipt['outputs']['right']['result']['record_id'])
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0], 1)
            slots = [json.loads(row[0]) for row in connection.execute('SELECT body FROM task_output_slots')]
            self.assertEqual({slot['output_name'] for slot in slots}, {'left', 'right'})
            for slot in slots:
                self.assertEqual(slot['producer_owner_generation'], receipt['producer_owner_generation'])
                self.assertEqual(slot['owner_generation'], receipt['owner_generation'])
                self.assertEqual(slot['recovery'], receipt['recovery'])

    @wall_clock_incidental
    def test_retained_task_publication_missing_capability_refuses_before_owner_change(self):
        process, _, _ = self.prepare_retained_scalar_proposal()
        process.kill()
        process.wait()
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_path': 'produce'}))
        refused = self.run_workflow('recover-retained-task')
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn('UNSUPPORTED_STORE_CONTRACT', refused.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)

    @wall_clock_incidental
    def test_retained_task_publication_without_retained_proposal_does_not_reconstruct_result(self):
        self.construct_retained_scalar_proposal(publication=True)
        process, observed = self.paused('admission-after-durable-exit')
        self.assertEqual(observed['state'], 'PROCESS_EXIT_COMMITTED_BEFORE_TASK_COMPLETION')
        process.kill()
        process.wait()
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_path': 'produce'}))
        refused = self.run_workflow('recover-retained-task')
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn('TASK_PROPOSAL_NOT_RETAINED', refused.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0], 0)

    @wall_clock_incidental
    def test_recovered_scalar_result_deduplicates_against_prior_command_birth(self):
        self.construct(source='''from pathlib import Path
from rflow import DAG, task
@task(output_name='left')
def a_previous():
    Path(TASK_MARKER).open('a').write('first\\n')
    return 7
@task(output_name='right')
def produce():
    Path(TASK_MARKER).open('a').write('second\\n')
    return 7
with DAG('retained_dedup') as workflow:
    a_previous()
    produce()
''')
        self.declare_invocation_policy(recovery=True)
        self.enable_keyed_capabilities(family=True,recovery=True,closed_finalization=True,invocation_budget=True,
                                       invocation_execution=True,invocation_recovery=True,proposal_retention=True,retained_publication=True)
        process, observed = self.paused('admission-retained-after-first-task')
        self.assertEqual(observed['state'], 'PROPOSAL_AND_NATIVE_EXIT_RETAINED')
        process.kill()
        process.wait()
        with database(self.workspace / 'metadata.sqlite') as connection:
            prior_raw = connection.execute('SELECT body FROM task_completions').fetchone()[0]
            prior = json.loads(prior_raw)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0], 1)
        self.workflow_input.write_text(json.dumps({'command':self.command,'interpreter':'/nonexistent','task_path':'produce'}))
        result = self.run_workflow('recover-retained-task')
        self.assertEqual(result.returncode,0,result.stderr)
        receipt = json.loads(result.stdout)
        self.assertEqual(receipt['outputs']['right']['result']['record_id'],prior['outputs']['left']['result']['record_id'])
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],1)
            self.assertEqual(connection.execute('SELECT body FROM task_completions WHERE command_id=?',(prior['command_id'],)).fetchone()[0],prior_raw)
        finalized = self.run_workflow('recover-finalization',interpreter='/nonexistent')
        self.assertEqual(finalized.returncode,0,finalized.stderr)
        self.assertEqual(json.loads(finalized.stdout)['execution'],'SUCCEEDED')
        self.assertEqual(self.task_marker.read_text(),'first\nsecond\n')

    def test_matched_older_reader_refuses_retained_publication_contract_unchanged(self):
        process, _, _ = self.prepare_retained_scalar_proposal(publication=True)
        process.kill()
        process.wait()
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        reader = self.invocation_clock_predecessor('flow')
        refused = subprocess.run([str(reader),'inspect','--workspace',str(self.workspace),'--profile',str(self.profile),
                                  '--candidate-profile','--json'],capture_output=True,text=True)
        self.assertNotEqual(refused.returncode,0)
        self.assertIn('UNSUPPORTED_STORE_CONTRACT',refused.stderr + refused.stdout)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection),before)

    @wall_clock_incidental
    def test_recovered_task_readers_reject_rehashed_authority_and_dependent_task_copies(self):
        receipt, _ = self.check_retained_task_publication()
        self.workflow_input.write_text(json.dumps({'command':self.command,'interpreter':'/nonexistent','task_command_id':receipt['command_id']}))
        with database(self.workspace / 'metadata.sqlite') as connection:
            authority_sequence, authority_raw = connection.execute("SELECT sequence,canonical_body FROM facts WHERE kind='TASK_RETAINED_PROPOSAL_PUBLISHED'").fetchone()
            completion_sequence, completion_raw = connection.execute('SELECT committed_sequence,body FROM task_completions WHERE command_id=?',(receipt['command_id'],)).fetchone()
            slots = connection.execute('SELECT output_name,committed_sequence,body FROM task_output_slots WHERE command_id=?',(receipt['command_id'],)).fetchall()
        original = json.loads(authority_raw)
        encode = lambda value: json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()
        def install(connection, body, completion, slot_values, kind='TASK_RETAINED_PROPOSAL_PUBLISHED'):
            raw = encode(body)
            digest = 'sha256:' + hashlib.sha256(raw).hexdigest()
            connection.execute('UPDATE facts SET kind=?,canonical_body=?,body_digest=?,owner_generation=? WHERE sequence=?',
                               (kind,raw,digest,int(body['owner_generation']),authority_sequence))
            raw_completion = encode(completion)
            digest_completion = 'sha256:' + hashlib.sha256(raw_completion).hexdigest()
            connection.execute('UPDATE facts SET canonical_body=?,body_digest=?,owner_generation=? WHERE sequence=?',
                               (raw_completion,digest_completion,int(completion['owner_generation']),completion_sequence))
            connection.execute('UPDATE task_completions SET body=?,body_digest=? WHERE command_id=?',
                               (raw_completion,digest_completion,receipt['command_id']))
            connection.execute("UPDATE read_projection_versions SET body=?,body_digest=? WHERE projection_name='metadata' AND projection_version='1' AND entity_key=? AND valid_from=?",
                               (raw_completion,digest_completion,receipt['command_id'],completion_sequence))
            for name, sequence, slot in slot_values:
                raw_slot = encode(slot)
                digest_slot = 'sha256:' + hashlib.sha256(raw_slot).hexdigest()
                connection.execute('UPDATE facts SET canonical_body=?,body_digest=?,owner_generation=? WHERE sequence=?',
                                   (raw_slot,digest_slot,int(slot['owner_generation']),sequence))
                connection.execute('UPDATE task_output_slots SET body=?,body_digest=? WHERE command_id=? AND output_name=?',
                                   (raw_slot,digest_slot,receipt['command_id'],name))
        for mutation in ('retained-reference','execution-segment','producer','owner','completion-range','cut','extra-field','missing-authority'):
            with self.subTest(mutation=mutation):
                body = copy.deepcopy(original)
                if mutation == 'retained-reference':
                    body['retained_proposal']['digest'] = 'sha256:' + 'f' * 64
                elif mutation == 'execution-segment':
                    body['previous_execution_segment']['budget_digest'] = 'sha256:' + 'f' * 64
                elif mutation == 'producer':
                    body['producer_owner_generation'] = body['owner_generation']
                elif mutation == 'owner':
                    body['owner_generation'] = str(int(body['owner_generation']) + 1)
                elif mutation == 'completion-range':
                    body['completion_sequence'] = str(int(body['completion_sequence']) + 1)
                elif mutation == 'cut':
                    body['evidence_cut'] = str(int(body['evidence_cut']) - 1)
                elif mutation == 'extra-field':
                    body['execution_authorized'] = True
                reference = dict(receipt['recovery'],digest='sha256:' + hashlib.sha256(encode(body)).hexdigest())
                completion = json.loads(completion_raw)
                completion['recovery'] = reference
                completion['owner_generation'] = body['owner_generation']
                completion['producer_owner_generation'] = body['producer_owner_generation']
                changed_slots = []
                for name, sequence, raw in slots:
                    slot = json.loads(raw)
                    slot.update(recovery=reference,owner_generation=body['owner_generation'],producer_owner_generation=body['producer_owner_generation'])
                    changed_slots.append((name,sequence,slot))
                with database(self.workspace / 'metadata.sqlite') as connection:
                    install(connection,body,completion,changed_slots,kind='TEST_HIDDEN_PUBLICATION' if mutation == 'missing-authority' else 'TASK_RETAINED_PROPOSAL_PUBLISHED')
                    before = self.catalog_image(connection)
                refused = self.run_workflow('inspect-task-completion')
                self.assertNotEqual(refused.returncode,0)
                self.assertIn('CORRUPT_STORE',refused.stderr)
                with database(self.workspace / 'metadata.sqlite') as connection:
                    self.assertEqual(self.catalog_image(connection),before)
                    install(connection,original,json.loads(completion_raw),[(name,sequence,json.loads(raw)) for name,sequence,raw in slots])
                restored = self.run_workflow('inspect-task-completion')
                self.assertEqual(restored.returncode,0,restored.stderr)
                self.assertEqual(json.loads(restored.stdout),receipt)

    @wall_clock_incidental
    def test_closed_finalization_refuses_coherent_missing_or_substituted_task_publication_predecessor(self):
        _, workflow = self.check_retained_task_publication()
        with database(self.workspace / 'metadata.sqlite') as connection:
            sequence, raw = connection.execute("SELECT sequence,canonical_body FROM facts WHERE kind='WORKFLOW_FINALIZATION_RECOVERED'").fetchone()
            terminal_sequence, terminal_raw = connection.execute("SELECT sequence,canonical_body FROM facts WHERE kind='WORKFLOW_COMPLETED'").fetchone()
        original = json.loads(raw)
        encode = lambda value: json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()
        def install(connection, authority, terminal):
            authority_raw = encode(authority)
            authority_digest = 'sha256:' + hashlib.sha256(authority_raw).hexdigest()
            terminal['recovery']['digest'] = authority_digest
            body = encode(terminal)
            digest = 'sha256:' + hashlib.sha256(body).hexdigest()
            connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?',(authority_raw,authority_digest,sequence))
            connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?',(body,digest,terminal_sequence))
            connection.execute("UPDATE read_projection_versions SET body=?,body_digest=? WHERE projection_name='metadata' AND projection_version='1' AND entity_key=? AND valid_from=?",(body,digest,self.command['command_id'],terminal_sequence))
        for mutation in ('missing','null','digest','sequence','kind'):
            with self.subTest(mutation=mutation):
                authority = copy.deepcopy(original)
                if mutation == 'missing':
                    del authority['previous_task_publication']
                elif mutation == 'null':
                    authority['previous_task_publication'] = None
                elif mutation == 'digest':
                    authority['previous_task_publication']['digest'] = 'sha256:' + 'f' * 64
                elif mutation == 'sequence':
                    authority['previous_task_publication']['committed_sequence'] = '1'
                else:
                    authority['previous_task_publication']['kind'] = 'INITIAL_INVOCATION_SEGMENT:1'
                with database(self.workspace / 'metadata.sqlite') as connection:
                    install(connection,authority,json.loads(terminal_raw))
                    before = self.catalog_image(connection)
                refused = self.run_workflow('inspect',interpreter='/nonexistent')
                self.assertNotEqual(refused.returncode,0)
                self.assertIn('CORRUPT_STORE',refused.stderr)
                with database(self.workspace / 'metadata.sqlite') as connection:
                    self.assertEqual(self.catalog_image(connection),before)
                    install(connection,original,json.loads(terminal_raw))
                restored = self.run_workflow('inspect',interpreter='/nonexistent')
                self.assertEqual(restored.returncode,0,restored.stderr)
                self.assertEqual(json.loads(restored.stdout),workflow)

    @wall_clock_incidental
    def test_retained_proposal_inspection_rejects_missing_fact_and_overlapping_projection(self):
        process, admission, retained = self.prepare_retained_scalar_proposal()
        process.kill()
        process.wait()
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_command_id': admission['command_id']}))
        sequence = int(retained['committed_sequence'])
        key = 'task-proposal:' + admission['command_id']
        for mutation in ('missing-fact', 'overlap'):
            with self.subTest(mutation=mutation):
                with database(self.workspace / 'metadata.sqlite') as connection:
                    if mutation == 'missing-fact':
                        connection.execute("UPDATE facts SET kind='TEST_HIDDEN_PROPOSAL' WHERE sequence=?", (sequence,))
                    else:
                        connection.execute("INSERT INTO read_projection_versions(projection_name,projection_version,entity_key,valid_from,valid_to,body,body_digest,tombstone) SELECT projection_name,projection_version,entity_key,?-1,?+1,body,body_digest,tombstone FROM read_projection_versions WHERE entity_key=? AND valid_from=?", (sequence, sequence, key, sequence))
                    before = self.catalog_image(connection)
                refused = self.run_workflow('inspect-retained-proposal')
                self.assertNotEqual(refused.returncode, 0)
                self.assertIn('CORRUPT_STORE', refused.stderr)
                with database(self.workspace / 'metadata.sqlite') as connection:
                    self.assertEqual(self.catalog_image(connection), before)
                    if mutation == 'missing-fact':
                        connection.execute("UPDATE facts SET kind='TASK_COMPLETION_PROPOSAL_RETAINED' WHERE sequence=?", (sequence,))
                    else:
                        connection.execute('DELETE FROM read_projection_versions WHERE entity_key=? AND valid_from=?', (key, sequence - 1))
                inspected = self.run_workflow('inspect-retained-proposal')
                self.assertEqual(inspected.returncode, 0, inspected.stderr)
                self.assertEqual(json.loads(inspected.stdout), retained)

    @wall_clock_incidental
    def test_retained_proposal_readers_refuse_coherent_binding_and_meaning_substitutions(self):
        process, admission, retained = self.prepare_retained_scalar_proposal()
        process.kill()
        process.wait()
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_command_id': admission['command_id']}))
        with database(self.workspace / 'metadata.sqlite') as connection:
            sequence, raw, digest = connection.execute("SELECT sequence,canonical_body,body_digest FROM facts WHERE kind='TASK_COMPLETION_PROPOSAL_RETAINED'").fetchone()
        for mutation in ('attempt', 'process', 'extra-field', 'released', 'proposal-channel', 'completion-digest'):
            with self.subTest(mutation=mutation):
                changed = copy.deepcopy(retained)
                if mutation == 'attempt':
                    changed['attempt_id'] = 'attempt:r128:' + 'f' * 32
                elif mutation == 'process':
                    changed['process_receipt']['process']['start_ticks'] = '1'
                elif mutation == 'extra-field':
                    changed['recovery'] = None
                elif mutation == 'released':
                    changed['reservation'] = 'RELEASED'
                elif mutation == 'proposal-channel':
                    changed['completion_proposal']['channel_id'] = 'channel:r128:' + 'f' * 32
                else:
                    changed['completion_digest'] = 'sha256:' + 'f' * 64
                altered = json.dumps(changed, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()
                altered_digest = 'sha256:' + hashlib.sha256(altered).hexdigest()
                with database(self.workspace / 'metadata.sqlite') as connection:
                    connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?', (altered, altered_digest, sequence))
                    connection.execute('UPDATE read_projection_versions SET body=?,body_digest=? WHERE entity_key=? AND valid_from=?', (altered, altered_digest, 'task-proposal:' + admission['command_id'], sequence))
                    before = self.catalog_image(connection)
                refused = self.run_workflow('inspect-retained-proposal')
                self.assertNotEqual(refused.returncode, 0)
                with database(self.workspace / 'metadata.sqlite') as connection:
                    self.assertEqual(self.catalog_image(connection), before)
                    connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?', (raw, digest, sequence))
                    connection.execute('UPDATE read_projection_versions SET body=?,body_digest=? WHERE entity_key=? AND valid_from=?', (raw, digest, 'task-proposal:' + admission['command_id'], sequence))
                inspected = self.run_workflow('inspect-retained-proposal')
                self.assertEqual(inspected.returncode, 0, inspected.stderr)
                self.assertEqual(json.loads(inspected.stdout), retained)

    @wall_clock_incidental
    def test_scalar_proposal_retention_capability_refusal_does_not_record_native_exit_or_proposal(self):
        self.construct_retained_scalar_proposal(capability=False)
        refused = self.run_workflow('admission-retained-proposal')
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn('UNSUPPORTED_STORE_CONTRACT', refused.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            admission = json.loads(connection.execute('SELECT body FROM runtime_admissions').fetchone()[0])
            self.assertEqual(connection.execute('SELECT state FROM launches WHERE launch_id=?', (admission['launch_intent_id'],)).fetchone()[0], 'PERMITTED')
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='TASK_COMPLETION_PROPOSAL_RETAINED'").fetchone()[0], 0)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 0)
        self.assertEqual(self.task_marker.read_text(), 'once\n')

    @wall_clock_incidental
    def test_failed_scalar_proposal_retention_preserves_definitive_failure_without_result(self):
        process, admission, retained = self.prepare_retained_scalar_proposal(fail=True)
        stdout, stderr = process.communicate('release\n')
        self.assertEqual(process.returncode, 0, stderr)
        receipt = json.loads(stdout)['receipt']
        self.assertEqual(receipt['execution'], 'FAILED')
        self.assertEqual(receipt['completion_proposal'], retained['completion_proposal'])
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0], 0)
            self.assertEqual(connection.execute('SELECT state FROM runtime_admissions WHERE command_id=?', (admission['command_id'],)).fetchone()[0], 'TERMINAL')
        self.assertEqual(self.task_marker.read_text(), 'once\n')

    @wall_clock_incidental
    def test_retained_proposal_is_invisible_to_a_snapshot_before_atomic_retention(self):
        self.construct_retained_scalar_proposal()
        process, observed = self.paused('admission-retain-after-observation')
        self.assertEqual(observed['state'], 'NATIVE_EXIT_OBSERVED_BEFORE_RETENTION')
        def sqlite_sidecar_handles():
            handles = {}
            for descriptor in (Path('/proc') / str(process.pid) / 'fd').iterdir():
                try:
                    target = os.readlink(descriptor)
                except FileNotFoundError:
                    continue
                for name in ('metadata.sqlite-wal', 'metadata.sqlite-shm'):
                    if target.endswith(name) or target.endswith(name + ' (deleted)'):
                        self.assertFalse(target.endswith(' (deleted)'), target)
                        info = descriptor.stat()
                        named = (self.workspace / name).stat()
                        self.assertEqual((info.st_dev, info.st_ino), (named.st_dev, named.st_ino))
                        handles[name] = (info.st_dev, info.st_ino)
            self.assertEqual(set(handles), {'metadata.sqlite-wal', 'metadata.sqlite-shm'})
            return handles
        held_inodes = sqlite_sidecar_handles()
        with database(self.workspace / 'metadata.sqlite') as connection:
            admission = json.loads(connection.execute('SELECT body FROM runtime_admissions').fetchone()[0])
        self.assertEqual(sqlite_sidecar_handles(), held_inodes)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_command_id': admission['command_id']}))
        reader, observed = self.paused('inspect-retained-proposal-held')
        self.assertEqual(observed['state'], 'RETAINED_PROPOSAL_SNAPSHOT_CAPTURED')
        process.stdin.write('release\n')
        process.stdin.flush()
        observed = json.loads(process.stdout.readline())
        self.assertEqual(observed['state'], 'PROPOSAL_AND_NATIVE_EXIT_RETAINED')
        self.assertEqual(sqlite_sidecar_handles(), held_inodes)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='TASK_COMPLETION_PROPOSAL_RETAINED'").fetchone()[0], 1,
                             connection.execute('SELECT sequence,kind FROM facts ORDER BY sequence DESC LIMIT 6').fetchall())
        process.kill()
        process.wait()
        stdout, stderr = reader.communicate('release\n')
        self.assertEqual(reader.returncode, 0, stderr)
        self.assertIsNone(json.loads(stdout))
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='TASK_COMPLETION_PROPOSAL_RETAINED'").fetchone()[0], 1)
        inspected = self.run_workflow('inspect-retained-proposal')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)['state'], 'RETAINED_NOT_COMPLETED:1')

    @wall_clock_incidental
    def test_initial_invocation_runtime_stops_owned_worker_at_fixed_segment_deadline(self):
        self.construct(source='''from pathlib import Path
import time
from rflow import DAG, task
@task
def produce():
    Path(TASK_MARKER).write_text('started')
    time.sleep(20)
    Path(TASK_MARKER).write_text('must not finish')
    return 1
with DAG('runtime_segment_expiry') as workflow:
    produce()
''')
        self.declare_invocation_policy()
        self.command['arguments']['invocation_policy']['segment_deadline_ms'] = '3000'
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        self.enable_keyed_capabilities(invocation_budget=True, invocation_execution=True)
        result = self.run_workflow()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertTrue('INVOCATION_SEGMENT_EXPIRED' in result.stderr or 'TASK_DEADLINE' in result.stderr, result.stderr)
        self.assertEqual(self.task_marker.read_text(), 'started')
        diagnostics = [json.loads(line) for line in result.stderr.splitlines() if line.startswith('{')]
        cleanup = next(row['cleanup'] for row in diagnostics if 'task_error' in row)
        self.assertTrue(cleanup['gate_exited'])
        self.assertTrue(cleanup['launcher_reaped'])
        self.assertTrue(cleanup['log_eof'])
        with database(self.workspace / 'metadata.sqlite') as connection:
            admission = json.loads(connection.execute('SELECT body FROM runtime_admissions').fetchone()[0])
            # Stop testimony is diagnostic here, not a committed process receipt:
            # the durable admitted attempt remains unresolved, never unstarted.
            self.assertEqual(connection.execute('SELECT state FROM launches WHERE launch_id=?', (admission['launch_intent_id'],)).fetchone()[0], 'PERMITTED')
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 0)

    @wall_clock_incidental
    def test_successor_invocation_recovers_never_admitted_file_consumer_without_new_run(self):
        self.construct()
        self.declare_invocation_policy(recovery=True)
        self.enable_keyed_capabilities(invocation_budget=True, invocation_execution=True, invocation_recovery=True)
        process, observed = self.paused('after-first-task')
        self.assertEqual(observed['state'], 'WORKFLOW_FIRST_TASK_COMMITTED')
        with database(self.workspace / 'metadata.sqlite') as connection:
            initial = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()[0])
            producer = connection.execute('SELECT body FROM task_completions').fetchone()[0]
            generation = connection.execute('SELECT generation FROM workspace_header').fetchone()[0]
        process.kill()
        process.wait()
        result = self.run_workflow('recover-execution')
        self.assertEqual(result.returncode, 0, result.stderr)
        receipt = json.loads(result.stdout)
        self.assertEqual(receipt['execution'], 'SUCCEEDED')
        self.assertEqual(receipt['run']['record_id'], initial['records']['run']['record_id'])
        self.assertEqual(receipt['owner_generation'], str(generation + 1))
        self.assertEqual(receipt['execution_segment']['segment_index'], '2')
        self.assertEqual(self.task_marker.read_text(), 'produce\nconsume\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT body FROM task_completions ORDER BY committed_sequence LIMIT 1').fetchone()[0], producer)
            authority = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'").fetchone()[0])
            self.assertEqual(authority['segment_index'], '2')
            self.assertEqual(authority['run_id'], initial['records']['run']['record_id'])
            consumer = json.loads(connection.execute('SELECT body FROM runtime_admissions ORDER BY committed_sequence DESC LIMIT 1').fetchone()[0])
            self.assertEqual(consumer['context']['workflow_scope']['execution_segment'], receipt['execution_segment'])
            self.assertEqual(consumer['attempt']['payload']['retry_index'], '0')
            self.assertEqual(consumer['segment']['payload']['segment_index'], '0')
            self.assertEqual(connection.execute('SELECT count(*) FROM workflows').fetchone()[0], 1)
        inspected = self.run_workflow('inspect', interpreter='/nonexistent')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), receipt)

    @wall_clock_incidental
    def test_successor_policy_requires_recovery_capability_before_intent(self):
        self.construct()
        self.declare_invocation_policy(recovery=True)
        self.enable_keyed_capabilities(invocation_budget=True, invocation_execution=True)
        process, _ = self.paused('before-workflow-prepare')
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        stdout, stderr = process.communicate('release\n')
        self.assertNotEqual(process.returncode, 0, stdout)
        self.assertIn('UNSUPPORTED_STORE_CONTRACT', stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)

    @wall_clock_incidental
    def test_successor_authority_does_not_retrofit_version_one_invocation_policy(self):
        self.construct()
        self.declare_invocation_policy()
        self.enable_keyed_capabilities(invocation_budget=True, invocation_execution=True, invocation_recovery=True)
        process, _ = self.paused('after-intent')
        process.kill()
        process.wait()
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        result = self.run_workflow('recover-execution')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('INVOCATION_RECOVERY_FORBIDDEN', result.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertFalse(self.task_marker.exists())

    @wall_clock_incidental
    def test_successor_lost_responses_consume_durable_segments_without_resetting_budget(self):
        self.construct()
        self.declare_invocation_policy(recovery=True)
        self.enable_keyed_capabilities(invocation_budget=True, invocation_execution=True, invocation_recovery=True)
        process, _ = self.paused('after-intent')
        process.kill()
        process.wait()
        for index in (2, 3):
            process, observed = self.paused('recover-execution-pause')
            self.assertEqual(observed['state'], 'INVOCATION_SEGMENT_ACQUIRED')
            with database(self.workspace / 'metadata.sqlite') as connection:
                authorities = [json.loads(row[0]) for row in connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED' ORDER BY sequence")]
                self.assertEqual([row['segment_index'] for row in authorities], [str(i) for i in range(2, index + 1)])
                self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 0)
            process.kill()
            process.wait()
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        result = self.run_workflow('recover-execution')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('INVOCATION_SEGMENTS_EXHAUSTED', result.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertFalse(self.task_marker.exists())

    @wall_clock_incidental
    def test_successor_acquisition_after_overall_expiry_refuses_without_owner_change(self):
        self.construct()
        self.declare_invocation_policy(recovery=True)
        self.command['arguments']['invocation_policy'].update(overall_deadline_ms='1000', segment_deadline_ms='1000')
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        self.enable_keyed_capabilities(invocation_budget=True, invocation_execution=True, invocation_recovery=True)
        process, _ = self.paused('after-intent')
        process.kill()
        process.wait()
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        time.sleep(1.1)
        result = self.run_workflow('recover-execution')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('INVOCATION_BUDGET_EXPIRED', result.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertFalse(self.task_marker.exists())

    @wall_clock_incidental
    def test_successor_acquisition_refuses_admitted_uncertainty_without_reclassification(self):
        self.construct(source='''from pathlib import Path
from rflow import DAG, task
@task
def produce():
    Path(TASK_MARKER).write_text('must not run')
    return 1
with DAG('uncertain_successor') as workflow:
    produce()
''')
        self.declare_invocation_policy(recovery=True)
        self.enable_keyed_capabilities(invocation_budget=True, invocation_execution=True, invocation_recovery=True)
        process, observed = self.paused('admission-expired-permission')
        self.assertEqual(observed['state'], 'ADMISSION_BEFORE_FRESH_TASK_PERMISSION')
        process.kill()
        process.wait()
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 1)
        result = self.run_workflow('recover-execution')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('UNFINISHED_LAUNCH', result.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertFalse(self.task_marker.exists())

    @wall_clock_incidental
    def test_successor_resumes_ordinary_owned_production_without_masking_failure_or_rerunning_setup(self):
        self.construct_owned_cleanup()
        self.declare_invocation_policy(recovery=True)
        self.enable_keyed_capabilities(family=True, resource_scope=True, invocation_budget=True,
                                       invocation_execution=True, invocation_recovery=True)
        process, observed = self.paused('after-first-task')
        self.assertEqual(observed['state'], 'WORKFLOW_FIRST_TASK_COMMITTED')
        self.assertEqual(self.task_marker.read_text(), 'setup\n')
        owner_marker = (self.owned_resource / 'owner.json').read_bytes()
        with database(self.workspace / 'metadata.sqlite') as connection:
            setup_before = connection.execute('SELECT body FROM task_completions').fetchone()[0]
        process.kill()
        process.wait()
        result = self.run_workflow('recover-execution')
        self.assertEqual(result.returncode, 0, result.stderr)
        production = json.loads(result.stdout)
        self.assertEqual(production['execution'], 'FAILED')
        self.assertEqual(self.task_marker.read_text(), 'setup\nproduce\nchild:placeholder\n')
        self.assertEqual((self.owned_resource / 'owner.json').read_bytes(), owner_marker)
        command = self.cleanup_command({'workflow': production})
        self.workflow_input.write_text(json.dumps({'command': command, 'interpreter': sys.executable}))
        cleanup = self.run_workflow('standalone-task')
        self.assertEqual(cleanup.returncode, 0, cleanup.stderr)
        self.assertEqual(json.loads(cleanup.stdout)['cleanup_resolution']['state'], 'RESOLVED')
        self.assertFalse(self.owned_resource.exists())
        self.assertEqual(self.task_marker.read_text().count('setup\n'), 1)
        self.assertEqual(self.task_marker.read_text().count('cleanup\n'), 1)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT body FROM task_completions ORDER BY committed_sequence LIMIT 1').fetchone()[0], setup_before)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent'}))
        inspected = self.run_workflow('inspect')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), production)

    @wall_clock_incidental
    def test_successor_recovers_owned_mapped_production_and_later_cleanup_without_masking_failure(self):
        self.check_successor_owned_mapped_production()

    def check_successor_owned_mapped_production(self):
        self.construct_owned_cleanup()
        owned_input = json.loads(self.workflow_input.read_text())
        self.declare_invocation_policy(recovery=True)
        owned_input['command'] = self.command
        self.workflow_input.write_text(json.dumps(owned_input))
        self.enable_keyed_capabilities(family=True, resource_scope=True, invocation_budget=True,
                                       invocation_execution=True, invocation_recovery=True, mapped_recovery=True)
        process, observed = self.paused('after-owned-setup')
        self.assertEqual(observed['state'], 'OWNED_SETUP_COMMITTED_BEFORE_PRODUCTION')
        self.assertEqual(self.task_marker.read_text(), 'setup\n')
        owner_marker = (self.owned_resource / 'owner.json').read_bytes()
        with database(self.workspace / 'metadata.sqlite') as connection:
            setup_before = connection.execute('SELECT body FROM task_completions').fetchone()[0]
            initial = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()[0])
        process.kill()
        process.wait()
        result = self.run_workflow('recover-owned-family')
        self.assertEqual(result.returncode, 0, result.stderr)
        recovered = json.loads(result.stdout)
        production = recovered['workflow']
        self.assertEqual(production['execution'], 'FAILED')
        self.assertEqual(production, recovered['inspected_workflow'])
        self.assertEqual(production['run']['record_id'], initial['records']['run']['record_id'])
        self.assertEqual(production['execution_segment']['segment_index'], '2')
        self.check_family_schema(production['tasks']['consume'])
        self.assertEqual(self.task_marker.read_text(), 'setup\nproduce\nchild:one\nchild:two\n')
        self.assertEqual((self.owned_resource / 'owner.json').read_bytes(), owner_marker)
        blob_path = self.workspace / ('blob-' + recovered['producer']['receipt']['outputs']['result']['result']['payload']['blob_digest'][7:])
        producer_blob = blob_path.read_bytes()
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 4)
            children = [json.loads(row[0]) for row in connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'")]
            self.assertEqual(len(children), 2)
            for child in children:
                self.assertEqual(child['execution_segment'], production['execution_segment'])
                self.assertEqual(child['child']['owner_generation'], initial['owner_generation'])
                self.assertNotEqual(child['owner_generation'], initial['owner_generation'])
        command = self.cleanup_command(recovered)
        self.workflow_input.write_text(json.dumps({'command': command, 'interpreter': sys.executable}))
        cleanup = self.run_workflow('standalone-task')
        self.assertEqual(cleanup.returncode, 0, cleanup.stderr)
        self.assertEqual(json.loads(cleanup.stdout)['cleanup_resolution']['state'], 'RESOLVED')
        self.assertFalse(self.owned_resource.exists())
        self.assertEqual(blob_path.read_bytes(), producer_blob)
        self.assertEqual(self.task_marker.read_text().count('setup\n'), 1)
        self.assertEqual(self.task_marker.read_text().count('cleanup\n'), 1)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT body FROM task_completions ORDER BY committed_sequence LIMIT 1').fetchone()[0], setup_before)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent'}))
        inspected = self.run_workflow('inspect')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), production)
        return production

    @wall_clock_incidental
    def test_successor_readers_reject_coherent_mapped_authority_reference_substitution(self):
        production = self.check_successor_owned_mapped_production()
        for kind in ('WORKFLOW_EXPANSION_FAMILY_COMPLETED', 'WORKFLOW_EXPANSION_CHILD_ALLOCATED'):
            with self.subTest(kind=kind):
                originals = []
                with database(self.workspace / 'metadata.sqlite') as connection:
                    sequence = connection.execute('SELECT sequence FROM facts WHERE kind=? ORDER BY sequence LIMIT 1', (kind,)).fetchone()[0]
                    sequences = [sequence, sequence + 1] if kind == 'WORKFLOW_EXPANSION_CHILD_ALLOCATED' else [sequence]
                    for current in sequences:
                        raw, digest = connection.execute('SELECT canonical_body,body_digest FROM facts WHERE sequence=?', (current,)).fetchone()
                        body = json.loads(raw)
                        body['execution_segment']['digest'] = 'sha256:' + 'f' * 64
                        altered = json.dumps(body, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()
                        altered_digest = 'sha256:' + hashlib.sha256(altered).hexdigest()
                        originals.append((current, raw, digest, altered))
                        connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?', (altered, altered_digest, current))
                        connection.execute('UPDATE read_projection_versions SET body=?,body_digest=? WHERE valid_from=? AND body=?', (altered, altered_digest, current, raw))
                    before = self.catalog_image(connection)
                refused = self.run_workflow('inspect', interpreter='/nonexistent')
                self.assertNotEqual(refused.returncode, 0)
                self.assertIn('CORRUPT_STORE', refused.stderr)
                with database(self.workspace / 'metadata.sqlite') as connection:
                    self.assertEqual(self.catalog_image(connection), before)
                    for current, raw, digest, altered in originals:
                        connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?', (raw, digest, current))
                        connection.execute('UPDATE read_projection_versions SET body=?,body_digest=? WHERE valid_from=? AND body=?', (raw, digest, current, altered))
                inspected = self.run_workflow('inspect', interpreter='/nonexistent')
                self.assertEqual(inspected.returncode, 0, inspected.stderr)
                self.assertEqual(json.loads(inspected.stdout), production)

    @wall_clock_incidental
    def test_successor_direct_native_child_admission_requires_mapped_capability(self):
        self.check_successor_direct_child_admission(mapped_recovery=False)

    @wall_clock_incidental
    def test_successor_direct_native_child_admission_accepts_original_owner_allocation_with_capability(self):
        self.check_successor_direct_child_admission(mapped_recovery=True)

    @wall_clock_incidental
    def test_successor_retains_original_seal_and_completed_child_across_owner_change(self):
        self.construct_keyed_rows()
        original_input = json.loads(self.workflow_input.read_text())
        self.declare_invocation_policy(recovery=True)
        original_input['command'] = self.command
        self.workflow_input.write_text(json.dumps(original_input))
        self.enable_keyed_capabilities(family=True, invocation_budget=True, invocation_execution=True,
                                       invocation_recovery=True, mapped_recovery=True)
        process, observed = self.paused('pause-after-first-child')
        self.assertEqual(observed['state'], 'FIRST_MAPPED_CHILD_COMMITTED')
        self.assertEqual(self.task_marker.read_text(), 'produce\nchild:one\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            old_receipts = connection.execute('SELECT command_id,body FROM task_completions ORDER BY committed_sequence').fetchall()
            old_seal = connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_KEYED_EXPANSION_SEALED'").fetchone()[0]
            self.assertEqual(len(old_receipts), 2)
        process.kill()
        process.wait()
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        result = self.run_workflow('recover-sealed-family')
        self.assertEqual(result.returncode, 0, result.stderr)
        receipt = json.loads(result.stdout)
        self.assertEqual(receipt['execution'], 'SUCCEEDED')
        self.assertEqual(receipt['execution_segment']['segment_index'], '2')
        self.assertEqual(self.task_marker.read_text(), 'produce\nchild:one\nchild:two\n')
        self.check_family_schema(receipt['tasks']['consume'])
        with database(self.workspace / 'metadata.sqlite') as connection:
            for command, body in old_receipts:
                self.assertEqual(connection.execute('SELECT body FROM task_completions WHERE command_id=?', (command,)).fetchone()[0], body)
            self.assertEqual(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_KEYED_EXPANSION_SEALED'").fetchone()[0], old_seal)
            self.assertEqual(connection.execute('SELECT count(*) FROM workflows').fetchone()[0], 1)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 3)
        inspected = self.run_workflow('inspect', interpreter='/nonexistent')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), receipt)

    def prepare_successor_cancellation(self, capability=True, path='consume', segment_ms=None, overall_ms=None, closed_finalization=False):
        self.construct()
        self.declare_invocation_policy(recovery=True)
        if segment_ms is not None or overall_ms is not None:
            if segment_ms is not None:
                self.command['arguments']['invocation_policy']['segment_deadline_ms'] = str(segment_ms)
            if overall_ms is not None:
                self.command['arguments']['invocation_policy']['overall_deadline_ms'] = str(overall_ms)
            self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        self.enable_keyed_capabilities(family=closed_finalization, recovery=closed_finalization,
                                       invocation_budget=True, invocation_execution=True,
                                       invocation_recovery=True, cancel_recovery=capability, closed_finalization=closed_finalization)
        process, observed = self.paused('after-first-task')
        self.assertEqual(observed['state'], 'WORKFLOW_FIRST_TASK_COMMITTED')
        process.kill()
        process.wait()
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable, 'task_path': path}))

    @wall_clock_incidental
    def test_successor_unstarted_cancellation_finishes_without_admitting_task_or_changing_producer(self):
        self.prepare_successor_cancellation()
        with database(self.workspace / 'metadata.sqlite') as connection:
            producer = connection.execute('SELECT body FROM task_completions').fetchone()[0]
        process, observed = self.paused('recover-cancel-finish')
        self.assertEqual(observed['state'], 'SUCCESSOR_BEFORE_UNSTARTED_CANCELLATION')
        stdout, stderr = process.communicate('release\n')
        self.assertEqual(process.returncode, 0, stderr)
        outcome = json.loads(stdout)
        self.assertEqual(outcome['execution'], 'FAILED')
        self.assertEqual(set(outcome['tasks']), {'produce'})
        self.assertEqual(set(outcome['canceled_tasks']), {'consume'})
        with database(self.workspace / 'metadata.sqlite') as connection:
            cancellation = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_TASK_CANCELED_UNSTARTED'").fetchone()[0])
            self.assertEqual(cancellation['execution_segment'], outcome['execution_segment'])
            self.assertEqual(cancellation['reason'], 'NEVER_ADMITTED')
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 1)
            self.assertEqual(connection.execute('SELECT body FROM task_completions').fetchone()[0], producer)
        self.assertEqual(self.task_marker.read_text(), 'produce\n')
        inspected = self.run_workflow('inspect', interpreter='/nonexistent')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), outcome)

    @wall_clock_incidental
    def test_successor_unstarted_cancellation_missing_capability_refuses_without_mutation(self):
        self.prepare_successor_cancellation(capability=False)
        process, observed = self.paused('recover-cancel-finish')
        self.assertEqual(observed['state'], 'SUCCESSOR_BEFORE_UNSTARTED_CANCELLATION')
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        stdout, stderr = process.communicate('release\n')
        self.assertNotEqual(process.returncode, 0, stdout)
        self.assertIn('INVOCATION_CANCELLATION_AUTHORITY_REQUIRED', stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertEqual(self.task_marker.read_text(), 'produce\n')

    @wall_clock_incidental
    def test_successor_unstarted_cancellation_can_close_metadata_after_segment_expiry(self):
        self.prepare_successor_cancellation(segment_ms=3000)
        process, observed = self.paused('recover-cancel-finish')
        self.assertEqual(observed['state'], 'SUCCESSOR_BEFORE_UNSTARTED_CANCELLATION')
        time.sleep(3.1)
        stdout, stderr = process.communicate('release\n')
        self.assertEqual(process.returncode, 0, stderr)
        outcome = json.loads(stdout)
        self.assertEqual(outcome['execution'], 'FAILED')
        self.assertEqual(set(outcome['canceled_tasks']), {'consume'})
        self.assertEqual(self.task_marker.read_text(), 'produce\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 1)

    @wall_clock_incidental
    def test_successor_unstarted_cancellation_refuses_an_admitted_task_without_reclassification(self):
        self.prepare_successor_cancellation(path='produce')
        process, observed = self.paused('recover-cancel-finish')
        self.assertEqual(observed['state'], 'SUCCESSOR_BEFORE_UNSTARTED_CANCELLATION')
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        stdout, stderr = process.communicate('release\n')
        self.assertNotEqual(process.returncode, 0, stdout)
        self.assertIn('TASK_ALREADY_ADMITTED', stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)

    @wall_clock_incidental
    def test_successor_cancellation_lost_response_preserves_fact_across_another_owner(self):
        self.check_successor_cancellation_lost_response()

    def check_successor_cancellation_lost_response(self):
        self.prepare_successor_cancellation()
        process, observed = self.paused('recover-cancel-after-commit')
        self.assertEqual(observed['state'], 'SUCCESSOR_CANCELLATION_COMMITTED')
        with database(self.workspace / 'metadata.sqlite') as connection:
            sequence, original = connection.execute("SELECT sequence,canonical_body FROM facts WHERE kind='WORKFLOW_TASK_CANCELED_UNSTARTED'").fetchone()
            self.assertEqual(json.loads(original)['execution_segment']['segment_index'], '2')
        process.kill()
        process.wait()
        process, observed = self.paused('recover-cancel-finish')
        self.assertEqual(observed['state'], 'SUCCESSOR_BEFORE_UNSTARTED_CANCELLATION')
        stdout, stderr = process.communicate('release\n')
        self.assertEqual(process.returncode, 0, stderr)
        outcome = json.loads(stdout)
        self.assertEqual(outcome['execution'], 'FAILED')
        self.assertEqual(outcome['execution_segment']['segment_index'], '3')
        self.assertEqual(outcome['canceled_tasks']['consume']['committed_sequence'], str(sequence))
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_TASK_CANCELED_UNSTARTED'").fetchone()[0], original)
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 1)
        self.assertEqual(self.task_marker.read_text(), 'produce\n')
        inspected = self.run_workflow('inspect', interpreter='/nonexistent')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), outcome)
        return outcome

    @wall_clock_incidental
    def test_original_unstarted_cancellation_replays_under_successor_without_new_capability(self):
        self.construct()
        self.declare_invocation_policy(recovery=True)
        self.enable_keyed_capabilities(invocation_budget=True, invocation_execution=True, invocation_recovery=True)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable, 'task_path': 'consume'}))
        process, observed = self.paused('cancel-after-commit')
        self.assertEqual(observed['state'], 'ORIGINAL_CANCELLATION_COMMITTED')
        with database(self.workspace / 'metadata.sqlite') as connection:
            original = connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_TASK_CANCELED_UNSTARTED'").fetchone()[0]
            self.assertNotIn('execution_segment', json.loads(original))
        process.kill()
        process.wait()
        process, observed = self.paused('recover-cancel-finish')
        self.assertEqual(observed['state'], 'SUCCESSOR_BEFORE_UNSTARTED_CANCELLATION')
        stdout, stderr = process.communicate('release\n')
        self.assertEqual(process.returncode, 0, stderr)
        self.assertEqual(json.loads(stdout)['execution'], 'FAILED')
        self.assertEqual(self.task_marker.read_text(), 'produce\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_TASK_CANCELED_UNSTARTED'").fetchone()[0], original)

    @wall_clock_incidental
    def test_successor_cancellation_cannot_borrow_a_later_segment_in_coherent_history(self):
        outcome = self.check_successor_cancellation_lost_response()
        with database(self.workspace / 'metadata.sqlite') as connection:
            sequence, raw = connection.execute("SELECT sequence,canonical_body FROM facts WHERE kind='WORKFLOW_TASK_CANCELED_UNSTARTED'").fetchone()
            body = json.loads(raw)
            body['execution_segment'] = outcome['execution_segment']
            body['owner_generation'] = outcome['owner_generation']
            request = {key: body[key] for key in ('workflow_id', 'task_path', 'definition_id', 'run_id', 'invocation_sequence', 'profile_id', 'incarnation', 'owner_generation', 'execution_segment')}
            request.update(operation='cancel_unstarted_workflow_task', command_id=body['intent_id'])
            encode = lambda value: json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()
            body['request_digest'] = 'sha256:' + hashlib.sha256(encode(request)).hexdigest()
            altered = encode(body)
            digest = 'sha256:' + hashlib.sha256(altered).hexdigest()
            connection.execute('UPDATE facts SET canonical_body=?,body_digest=?,owner_generation=? WHERE sequence=?', (altered, digest, int(body['owner_generation']), sequence))
            connection.execute('UPDATE intents SET receipt_body=?,receipt_digest=?,request_digest=? WHERE intent_id=?', (altered, digest, body['request_digest'], body['intent_id']))
            before = self.catalog_image(connection)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_path': 'consume'}))
        refused = self.run_workflow('read-cancellation')
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn('CORRUPT_STORE', refused.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)

    @wall_clock_incidental
    def test_expired_ordinary_completed_work_needs_terminal_only_recovery_not_execution_renewal(self):
        self.check_expired_ordinary_terminal_recovery(closed_finalization=False)

    @wall_clock_incidental
    def test_expired_ordinary_completed_work_finalizes_without_execution_renewal(self):
        self.check_expired_ordinary_terminal_recovery(closed_finalization=True)

    def check_expired_ordinary_terminal_recovery(self, closed_finalization):
        self.construct(source='''from pathlib import Path
from rflow import DAG, task
@task
def produce():
    Path(TASK_MARKER).write_text('once')
    return 1
with DAG('expired_terminal_recovery') as workflow:
    produce()
''')
        self.declare_invocation_policy(recovery=True)
        self.command['arguments']['invocation_policy'].update(overall_deadline_ms='5000', segment_deadline_ms='3000')
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        self.enable_keyed_capabilities(family=True, recovery=True, invocation_budget=True,
                                       invocation_execution=True, invocation_recovery=True, closed_finalization=closed_finalization)
        process, observed = self.paused('after-first-task')
        self.assertEqual(observed['state'], 'WORKFLOW_FIRST_TASK_COMMITTED')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 1)
            self.assertEqual(connection.execute('SELECT count(*) FROM workflows WHERE terminal_sequence IS NULL').fetchone()[0], 1)
            before = self.catalog_image(connection)
        time.sleep(5.1)
        process.kill()
        process.wait()
        ordinary = self.run_workflow(interpreter='/nonexistent')
        self.assertNotEqual(ordinary.returncode, 0)
        self.assertIn('WORKFLOW_RECOVERY_REQUIRED', ordinary.stderr)
        execution = self.run_workflow('recover-execution')
        self.assertNotEqual(execution.returncode, 0)
        self.assertIn('INVOCATION_BUDGET_EXPIRED', execution.stderr)
        terminal = self.run_workflow('recover-finalization')
        if not closed_finalization:
            self.assertNotEqual(terminal.returncode, 0)
            self.assertIn('EXPANSION_SEAL_NOT_FOUND', terminal.stderr)
            with database(self.workspace / 'metadata.sqlite') as connection:
                self.assertEqual(self.catalog_image(connection), before)
        else:
            self.assertEqual(terminal.returncode, 0, terminal.stderr)
            outcome = json.loads(terminal.stdout)
            self.assertEqual(outcome['execution'], 'SUCCEEDED')
            self.assertNotIn('execution_segment', outcome)
            with database(self.workspace / 'metadata.sqlite') as connection:
                authority = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_FINALIZATION_RECOVERED'").fetchone()[0])
                self.assertEqual(authority['closure_kind'], 'ORDINARY:1')
                self.assertIsNone(authority['seal_id'])
                self.assertEqual(authority['family_publications'], [])
                self.assertNotIn('previous_execution_segment', authority)
                self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'").fetchone()[0], 0)
                self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 1)
                after = self.catalog_image(connection)
            replay = self.run_workflow('recover-finalization')
            self.assertEqual(replay.returncode, 0, replay.stderr)
            self.assertEqual(json.loads(replay.stdout), outcome)
            with database(self.workspace / 'metadata.sqlite') as connection:
                self.assertEqual(self.catalog_image(connection), after)
            inspected = self.run_workflow('inspect', interpreter='/nonexistent')
            self.assertEqual(inspected.returncode, 0, inspected.stderr)
            self.assertEqual(json.loads(inspected.stdout), outcome)
        self.assertEqual(self.task_marker.read_text(), 'once')

    @wall_clock_incidental
    # The subject is the policy's overall expiry, not the candidate's owner and
    # task lifetimes, so those are raised like the other incidental limits.
    @wall_clock_incidental
    def test_closed_finalization_preserves_successor_cancellation_after_overall_expiry(self):
        self.check_closed_finalization_after_successor_cancellation()

    def check_closed_finalization_after_successor_cancellation(self):
        # Neither budget may lapse while a loaded host prepares the run: the
        # overall expiry is this proof's own event. After the successor's
        # cancellation commits, the recovering driver's bound invocation clock
        # is moved past the persisted overall deadline (the example driver's
        # `invocation-clock-fixture` advance) instead of sleeping past a short
        # real budget.
        overall_ms = int(WALL_CLOCK_POLICY['overall_deadline_ms'])
        self.prepare_successor_cancellation(segment_ms=int(WALL_CLOCK_POLICY['segment_deadline_ms']),
                                            overall_ms=overall_ms, closed_finalization=True)
        process, observed = self.paused('recover-cancel-after-commit')
        self.assertEqual(observed['state'], 'SUCCESSOR_CANCELLATION_COMMITTED')
        with database(self.workspace / 'metadata.sqlite') as connection:
            cancellation = connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_TASK_CANCELED_UNSTARTED'").fetchone()[0]
            receipts = connection.execute('SELECT * FROM task_completions').fetchall()
            admissions = connection.execute('SELECT * FROM runtime_admissions').fetchall()
            previous = connection.execute('SELECT generation FROM workspace_header').fetchone()[0]
            intended = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()[0])
        self.assertEqual(intended['invocation_budget']['policy']['overall_deadline_ms'], str(overall_ms))
        process.kill()
        process.wait()
        # The real clock is past the anchor, so any later observation moved by
        # the whole overall budget is past the persisted overall deadline.
        self.clock_advance = self.root / 'invocation-clock-advance'
        self.clock_advance.write_text(str(overall_ms))
        result = self.run_workflow('recover-finalization', interpreter='/nonexistent')
        self.assertEqual(result.returncode, 0, result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome['execution'], 'FAILED')
        self.assertEqual(set(outcome['canceled_tasks']), {'consume'})
        self.assertNotIn('execution_segment', outcome)
        with database(self.workspace / 'metadata.sqlite') as connection:
            authority = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_FINALIZATION_RECOVERED'").fetchone()[0])
            self.assertEqual(authority['previous_owner_generation'], str(previous))
            self.assertEqual(authority['owner_generation'], str(previous + 1))
            self.assertEqual(authority['previous_execution_segment'], json.loads(cancellation)['execution_segment'])
            self.assertEqual(authority['closure_kind'], 'ORDINARY:1')
            Draft202012Validator(json.loads((ROOT / 'schemas/workflow-finalization-recovery.schema.json').read_text())).validate(authority)
            self.assertEqual(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_TASK_CANCELED_UNSTARTED'").fetchone()[0], cancellation)
            self.assertEqual(connection.execute('SELECT * FROM task_completions').fetchall(), receipts)
            self.assertEqual(connection.execute('SELECT * FROM runtime_admissions').fetchall(), admissions)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'").fetchone()[0], 1)
        self.assertEqual(self.task_marker.read_text(), 'produce\n')
        inspected = self.run_workflow('inspect', interpreter='/nonexistent')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), outcome)
        self.assertEqual(int(authority['evidence_cut']), int(json.loads(cancellation)['committed_sequence']))
        return outcome

    @wall_clock_incidental
    def test_closed_finalization_readers_reject_coherent_ordinary_authority_substitution(self):
        outcome = self.check_closed_finalization_after_successor_cancellation()
        with database(self.workspace / 'metadata.sqlite') as connection:
            authority_sequence, authority_raw, authority_digest = connection.execute("SELECT sequence,canonical_body,body_digest FROM facts WHERE kind='WORKFLOW_FINALIZATION_RECOVERED'").fetchone()
            terminal_sequence, terminal_raw, terminal_digest = connection.execute("SELECT sequence,canonical_body,body_digest FROM facts WHERE kind='WORKFLOW_COMPLETED'").fetchone()
        original = json.loads(authority_raw)
        for mutation in ('missing-seal', 'non-null-seal', 'sealed-kind', 'missing-predecessor', 'substituted-predecessor', 'one-short-cut', 'one-late-cut'):
            with self.subTest(mutation=mutation):
                body = copy.deepcopy(original)
                if mutation == 'missing-seal':
                    del body['seal_id']
                elif mutation == 'non-null-seal':
                    body['seal_id'] = 'expansion:sha256:' + 'f' * 64
                elif mutation == 'sealed-kind':
                    body['closure_kind'] = 'SEALED_EXPANSION:1'
                elif mutation == 'missing-predecessor':
                    del body['previous_execution_segment']
                elif mutation == 'substituted-predecessor':
                    body['previous_execution_segment']['digest'] = 'sha256:' + 'f' * 64
                elif mutation == 'one-short-cut':
                    body['evidence_cut'] = str(int(body['evidence_cut']) - 1)
                else:
                    body['evidence_cut'] = str(int(body['evidence_cut']) + 1)
                encode = lambda value: json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()
                altered = encode(body)
                digest = 'sha256:' + hashlib.sha256(altered).hexdigest()
                terminal = json.loads(terminal_raw)
                terminal['recovery']['digest'] = digest
                altered_terminal = encode(terminal)
                altered_terminal_digest = 'sha256:' + hashlib.sha256(altered_terminal).hexdigest()
                with database(self.workspace / 'metadata.sqlite') as connection:
                    connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?', (altered, digest, authority_sequence))
                    connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?', (altered_terminal, altered_terminal_digest, terminal_sequence))
                    connection.execute("UPDATE read_projection_versions SET body=?,body_digest=? WHERE projection_name='metadata' AND entity_key=? AND valid_from=?", (altered_terminal, altered_terminal_digest, self.command['command_id'], terminal_sequence))
                    before = self.catalog_image(connection)
                refused = self.run_workflow('inspect', interpreter='/nonexistent')
                self.assertNotEqual(refused.returncode, 0)
                self.assertIn('CORRUPT_STORE', refused.stderr)
                with database(self.workspace / 'metadata.sqlite') as connection:
                    self.assertEqual(self.catalog_image(connection), before)
                    connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?', (authority_raw, authority_digest, authority_sequence))
                    connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?', (terminal_raw, terminal_digest, terminal_sequence))
                    connection.execute("UPDATE read_projection_versions SET body=?,body_digest=? WHERE projection_name='metadata' AND entity_key=? AND valid_from=?", (terminal_raw, terminal_digest, self.command['command_id'], terminal_sequence))
                inspected = self.run_workflow('inspect', interpreter='/nonexistent')
                self.assertEqual(inspected.returncode, 0, inspected.stderr)
                self.assertEqual(json.loads(inspected.stdout), outcome)

    @wall_clock_incidental
    def test_closed_finalization_preserves_failed_producer_and_blocked_consumer_without_new_execution(self):
        self.construct(source='''from pathlib import Path
from rflow import DAG, task
@task
def produce():
    Path(TASK_MARKER).write_text('failed once')
    raise ValueError('expected definitive failure')
@task
def consume(value):
    Path(TASK_MARKER).write_text('must not run')
    return value
with DAG('failed_closed_evidence') as workflow:
    consume(produce())
''')
        self.enable_keyed_capabilities(family=True, recovery=True, closed_finalization=True)
        process, _ = self.paused('after-first-task')
        with database(self.workspace / 'metadata.sqlite') as connection:
            records = connection.execute('SELECT * FROM records ORDER BY record_id').fetchall()
            receipt = connection.execute('SELECT body FROM task_completions').fetchone()[0]
        process.kill()
        process.wait()
        result = self.run_workflow('recover-finalization', interpreter='/nonexistent')
        self.assertEqual(result.returncode, 0, result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome['execution'], 'FAILED')
        self.assertEqual(outcome['blocked_tasks'], ['consume'])
        self.assertEqual(set(outcome['tasks']), {'produce'})
        self.assertEqual(self.task_marker.read_text(), 'failed once')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT * FROM records ORDER BY record_id').fetchall(), records)
            self.assertEqual(connection.execute('SELECT body FROM task_completions').fetchone()[0], receipt)
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 1)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'").fetchone()[0], 0)

    def test_closed_finalization_refuses_ready_ordinary_work_before_owner_acquisition(self):
        self.construct()
        self.enable_keyed_capabilities(family=True, recovery=True, closed_finalization=True)
        process, _ = self.paused('after-first-task')
        process.kill()
        process.wait()
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        result = self.run_workflow('recover-finalization', interpreter='/nonexistent')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('WORKFLOW_INCOMPLETE', result.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertEqual(self.task_marker.read_text(), 'produce\n')

    # Its subject is the invocation policy overall deadline (clock advanced past);
    # the profile owner/task/reader lifetimes of the later recovery and cleanup
    # commands are incidental and are raised (wall_clock_profile.py).
    @wall_clock_incidental
    def test_closed_finalization_after_expired_mapped_successor_preserves_failure_and_owned_cleanup(self):
        self.check_closed_mapped_successor_cleanup(proposal_retention=False)

    # Its subject is the invocation policy overall deadline (clock advanced past);
    # the profile owner/task/reader lifetimes of the later recovery and cleanup
    # commands are incidental and are raised (wall_clock_profile.py).
    @wall_clock_incidental
    def test_unused_proposal_retention_capability_preserves_closed_mapped_successor_cleanup(self):
        self.check_closed_mapped_successor_cleanup(proposal_retention=True)

    # Its subject is the invocation policy overall deadline (clock advanced past);
    # the profile owner/task/reader lifetimes of the later recovery and cleanup
    # commands are incidental and are raised (wall_clock_profile.py).
    @wall_clock_incidental
    def test_unused_retained_publication_capability_preserves_closed_mapped_successor_cleanup(self):
        self.check_closed_mapped_successor_cleanup(proposal_retention=True,retained_publication=True)

    def check_closed_mapped_successor_cleanup(self, proposal_retention, retained_publication=False):
        self.construct_owned_cleanup()
        original_input = json.loads(self.workflow_input.read_text())
        # The overall expiry after the family's children commit is this
        # proof's event, so no budget may lapse while a loaded host prepares
        # it: the marked policy's raised budgets hold, and the recovering
        # driver's bound clock is moved past the persisted overall deadline
        # (the `invocation-clock-fixture` advance) instead of sleeping past a
        # short real budget.
        self.declare_invocation_policy(recovery=True)
        overall_ms = int(self.command['arguments']['invocation_policy']['overall_deadline_ms'])
        self.assertEqual(overall_ms, int(WALL_CLOCK_POLICY['overall_deadline_ms']))
        original_input['command'] = self.command
        self.workflow_input.write_text(json.dumps(original_input))
        self.enable_keyed_capabilities(family=True, recovery=True, resource_scope=True,
                                       invocation_budget=True, invocation_execution=True,
                                       invocation_recovery=True, mapped_recovery=True, closed_finalization=True, proposal_retention=proposal_retention, retained_publication=retained_publication)
        process, _ = self.paused('after-owned-setup')
        process.kill()
        process.wait()
        process, observed = self.paused('recover-before-family-completion')
        self.assertEqual(observed['state'], 'EXPANSION_CHILDREN_COMMITTED')
        with database(self.workspace / 'metadata.sqlite') as connection:
            receipts = connection.execute('SELECT command_id,body FROM task_completions ORDER BY committed_sequence').fetchall()
            self.assertEqual(len(receipts), 4)
            producer = next(json.loads(raw) for _, raw in receipts if json.loads(raw)['command']['arguments']['task_path'] == 'produce')
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_FAMILY_COMPLETED'").fetchone()[0], 0)
        blob_path = self.workspace / ('blob-' + producer['outputs']['result']['result']['payload']['blob_digest'][7:])
        blob = blob_path.read_bytes()
        process.kill()
        process.wait()
        # The real clock is past the anchor, so any later observation moved by
        # the whole overall budget is past the persisted overall deadline.
        self.clock_advance = self.root / 'invocation-clock-advance'
        self.clock_advance.write_text(str(overall_ms))
        result = self.run_workflow('recover-finalization', interpreter='/nonexistent')
        self.assertEqual(result.returncode, 0, result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome['execution'], 'FAILED')
        self.check_family_schema(outcome['tasks']['consume'])
        self.assertEqual(outcome['tasks']['consume']['owner_generation'], outcome['owner_generation'])
        with database(self.workspace / 'metadata.sqlite') as connection:
            authority = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_FINALIZATION_RECOVERED'").fetchone()[0])
            self.assertEqual(authority['closure_kind'], 'SEALED_EXPANSION:1')
            self.assertEqual(authority['previous_execution_segment']['segment_index'], '2')
            self.assertEqual(len(authority['family_publications']), 1)
            Draft202012Validator(json.loads((ROOT / 'schemas/workflow-finalization-recovery.schema.json').read_text())).validate(authority)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'").fetchone()[0], 1)
        command = self.cleanup_command({'workflow': outcome})
        self.workflow_input.write_text(json.dumps({'command': command, 'interpreter': sys.executable}))
        cleanup = self.run_workflow('standalone-task')
        self.assertEqual(cleanup.returncode, 0, cleanup.stderr)
        self.assertEqual(json.loads(cleanup.stdout)['cleanup_resolution']['state'], 'RESOLVED')
        self.assertFalse(self.owned_resource.exists())
        self.assertEqual(blob_path.read_bytes(), blob)
        self.assertEqual(self.task_marker.read_text(), 'setup\nproduce\nchild:one\nchild:two\ncleanup\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            for command, raw in receipts:
                self.assertEqual(connection.execute('SELECT body FROM task_completions WHERE command_id=?', (command,)).fetchone()[0], raw)
        inspected = self.run_workflow('inspect', interpreter='/nonexistent')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), outcome)

    def check_successor_direct_child_admission(self, mapped_recovery):
        self.construct_keyed_rows()
        original_input = json.loads(self.workflow_input.read_text())
        self.declare_invocation_policy(recovery=True)
        original_input['command'] = self.command
        self.workflow_input.write_text(json.dumps(original_input))
        self.enable_keyed_capabilities(family=True, invocation_budget=True, invocation_execution=True,
                                       invocation_recovery=True, mapped_recovery=mapped_recovery)
        process, observed = self.paused('before-child-review')
        self.assertEqual(observed['state'], 'CHILD_ALLOCATED_BEFORE_REVIEW')
        with database(self.workspace / 'metadata.sqlite') as connection:
            child = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'").fetchone()[0])
            initial = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()[0])
            producer = json.loads(connection.execute('SELECT body FROM runtime_admissions').fetchone()[0])
        process.kill()
        process.wait()
        command = dict(self.command, operation='run', command_id=child['child']['command_id'], arguments={
            'construction_id': self.command['arguments']['construction_id'],
            'construction_request_digest': self.command['arguments']['construction_request_digest'],
            'workflow_id': self.command['command_id'], 'task_path': child['child']['task']['path'], 'input_results': {}})
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable,
                                                   'child_command': command, 'run_id': initial['records']['run']['record_id'],
                                                   'cwd': producer['context']['execution_cwd']}))
        process, observed = self.paused('recover-direct-child-admission')
        self.assertEqual(observed['state'], 'SUCCESSOR_BEFORE_DIRECT_CHILD_ADMISSION')
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        stdout, stderr = process.communicate('release\n')
        if mapped_recovery:
            self.assertEqual(process.returncode, 0, stderr)
            admitted = json.loads(stdout)
            self.assertEqual(admitted['context']['workflow_scope']['execution_segment']['segment_index'], '2')
            self.assertEqual(admitted['command_id'], child['child']['command_id'])
        else:
            self.assertNotEqual(process.returncode, 0, stdout)
            self.assertIn('INVOCATION_EXPANSION_AUTHORITY_REQUIRED', stderr)
            with database(self.workspace / 'metadata.sqlite') as connection:
                self.assertEqual(self.catalog_image(connection), before)
        self.assertEqual(self.task_marker.read_text(), 'produce\n')

    def invocation_clock_predecessor(self, name):
        root = provisioned_path('RUSTFLOW_DX009_PRE_INVOCATION_CLOCK_READER', directory=True)
        receipt = json.loads((root / 'receipt.json').read_text())
        self.assertEqual(receipt['product_sha256'], '60611c599fc1b59d738d260c430b657d1eedeb2ebfcc2c660d804aca9b83ab4c')
        expected = {
            'flow': 'ebfed5db8a39e4bc8738c39f338f6227dc4aed2f63470ea27ba143799475234c',
            'python_workflow': '6d5ea15fa705c56bf3bcc052d8c3ca2fda990b533cff09d12e6e46abc8e32d10',
        }[name]
        self.assertEqual(receipt['binaries'][name], expected)
        return historical_executable(root / name, expected)

    def test_current_reader_preserves_actual_pre_offset_invocation_budget_intent(self):
        # This control needs a genuine predecessor-compatible genesis, not a
        # current store with the new required cycle-diagnostic capability removed.
        self.workspace = self.root / "pre-offset-workspace"
        initialized = subprocess.run(
            [
                str(self.invocation_clock_predecessor("flow")),
                "init",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(fixtures.PROFILE),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "d" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        original_header = (self.workspace / "format.json").read_bytes()
        self.assertNotIn(
            "builder-cycle-diagnostic",
            json.loads(original_header[5:])["record_contracts"]["required_contracts"],
        )
        self.construct()
        self.declare_invocation_policy()
        self.command["arguments"]["invocation_policy"]["clock_kind"] = (
            "LINUX_BOOTTIME_TIME_NAMESPACE_CS:1"
        )
        self.workflow_input.write_text(
            json.dumps({"command": self.command, "interpreter": sys.executable})
        )
        self.enable_keyed_capabilities(
            invocation_budget=True, invocation_clock_domain=False
        )
        process = subprocess.Popen(
            [
                str(self.invocation_clock_predecessor("python_workflow")),
                "after-intent",
                str(self.workspace),
                str(fixtures.PROFILE),
                str(self.workflow_input),
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

        def cleanup():
            if process.poll() is None:
                process.kill()
            process.communicate()

        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout], [], [])[0])
        self.assertEqual(
            json.loads(process.stdout.readline())["state"], "WORKFLOW_INTENDED"
        )
        process.kill()
        process.wait()
        with database(self.workspace / "metadata.sqlite") as connection:
            initial = json.loads(
                connection.execute(
                    "SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'"
                ).fetchone()[0]
            )
            self.assertEqual(
                initial["invocation_budget"]["anchor"]["kind"],
                "LINUX_BOOTTIME_TIME_NAMESPACE_CS:1",
            )
            self.assertNotIn("boottime_offset", initial["invocation_budget"]["anchor"])
            before = self.catalog_image(connection)
        inspected = self.run_workflow("inspect", interpreter="/nonexistent")
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertIsNone(json.loads(inspected.stdout))
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertFalse(self.task_marker.exists())

    def paused_in_time_namespace(self, mode):
        selected = shutil.which('unshare')
        self.assertIsNotNone(selected, 'The prepared Linux clock control requires unshare')
        binary = Path(selected).resolve(strict=True)
        prefix = [str(binary), '--user', '--map-root-user', '--time', '--boottime', '60', '--fork', '--kill-child=KILL']
        argv = prefix + [str(self.workflow_driver), mode, str(self.workspace), str(fixtures.PROFILE), str(self.workflow_input)]
        self.observations.append({'case': self.id(), 'argv': argv, 'unshare_sha256': hashlib.sha256(binary.read_bytes()).hexdigest()})
        process = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        def cleanup():
            if process.poll() is None:
                process.kill()
            process.communicate()
        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout], [], [])[0])
        line = process.stdout.readline()
        self.assertTrue(line, process.stderr.read() if process.poll() is not None else 'missing native boundary')
        return process, json.loads(line)

    def test_bound_clock_captures_real_nonzero_time_namespace_offset(self):
        self.construct()
        self.declare_invocation_policy()
        self.enable_keyed_capabilities(invocation_budget=True)
        def uptime_ns():
            seconds, fraction = Path('/proc/uptime').read_text().split()[0].split('.')
            self.assertEqual(len(fraction), 2)
            return int(seconds) * 1_000_000_000 + int(fraction) * 10_000_000
        parent_offsets = dict((fields[0], fields[1:]) for line in Path('/proc/self/timens_offsets').read_text().splitlines() if (fields := line.split()))
        seconds, nanoseconds = map(int, parent_offsets['boottime'])
        delta_ns = 60_000_000_000 - (seconds * 1_000_000_000 + nanoseconds)
        before_ns = uptime_ns()
        process, observed = self.paused_in_time_namespace('after-intent')
        after_ns = uptime_ns() + 10_000_000
        self.assertEqual(observed['state'], 'WORKFLOW_INTENDED')
        with database(self.workspace / 'metadata.sqlite') as connection:
            initial = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()[0])
            anchor = initial['invocation_budget']['anchor']
            self.assertEqual(anchor['kind'], 'LINUX_BOOTTIME_TIME_NAMESPACE_CS:2')
            self.assertEqual(anchor['boottime_offset'], {'seconds': '60', 'nanoseconds': '0'})
            self.assertNotEqual(anchor['time_namespace'], os.readlink('/proc/self/ns/time'))
            self.assertGreater(int(anchor['upper_bound_ms']) * 1_000_000, before_ns + delta_ns)
            self.assertLessEqual(int(anchor['lower_bound_ms']) * 1_000_000, after_ns + delta_ns)
            self.observations.append({'case': self.id(), 'host_before_lower_ns': before_ns,
                                      'host_after_upper_ns': after_ns, 'namespace_delta_ns': delta_ns,
                                      'native_interval': anchor})
            before = self.catalog_image(connection)
        stdout, stderr = process.communicate('release\n')
        self.assertNotEqual(process.returncode, 0, stdout)
        self.assertIn('INVOCATION_SEGMENT_AUTHORITY_REQUIRED', stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertFalse(self.task_marker.exists())

    def construct_cleanup_intent(self, source_run=False):
        text = '''from pathlib import Path
from rflow import DAG, task
@task
def setup():
    Path(TASK_MARKER).open('a').write('setup\\n')
    return 'test-owned-handle'
@task
def produce():
    Path(TASK_MARKER).open('a').write('produce\\n')
    return 'produced'
@task
def cleanup(resource):
    Path(TASK_MARKER).open('a').write('cleanup\\n')
    return 'not-an-authenticated-release'
with DAG('cleanup_intent') as workflow:
    creator = setup()
    production = produce()
    creator >> production
    cleanup(creator)
'''
        if source_run:
            self.authoring_source(text)
            command = [str(self.flow), 'run', str(self.source), '--interpreter', sys.executable,
                       '--workspace', str(self.workspace), '--profile', str(self.profile),
                       '--candidate-profile', '--intent', 'command:r128:' + 'bd' * 16,
                       '--trust-project', '--json']
            result = subprocess.run(command, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.source_history = json.loads(result.stdout)['data']
            self.command = copy.deepcopy(self.source_history['workflow']['command'])
            self.command['command_id'] = 'command:r128:' + '9' * 32
            self.source.unlink()
            self.workflow_input = self.root / 'workflow.json'
        else:
            self.construct(source=text)
        self.command['arguments'].update(
            targets=[{'task_path': 'produce', 'output_name': 'result'}],
            resource_scope={
                'version': 1, 'setup_task': 'setup', 'handle_output': 'result',
                'protected_tasks': ['produce'], 'cleanup_task': 'cleanup',
                'handle_input': 'resource', 'release_output': 'result',
                'cleanup_command_id': 'command:r128:' + 'ce' * 16,
                'ownership_contract': 'CREATOR_RUN_ATTEMPT:1',
            })
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))

    @wall_clock_incidental
    def test_cleanup_intent_requires_capability_before_setup_and_mutation(self):
        self.construct_cleanup_intent()
        process, observed = self.paused('before-workflow-prepare')
        self.assertEqual(observed['state'], 'BEFORE_WORKFLOW_PREPARE')
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        stdout, stderr = process.communicate('release\n')
        self.assertNotEqual(process.returncode, 0, stdout)
        self.assertIn('UNSUPPORTED_STORE_CONTRACT', stderr)
        self.assertFalse(self.task_marker.exists())
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)

    @wall_clock_incidental
    def test_cleanup_intent_is_durable_and_fences_omitted_proof_and_other_command_ids(self):
        self.construct_cleanup_intent()
        self.enable_keyed_capabilities(resource_scope=True)
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stderr)
        production = json.loads(result.stdout)
        self.assertEqual(production['execution'], 'SUCCEEDED')
        self.assertEqual(self.task_marker.read_text(), 'setup\nproduce\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            sequence, raw = connection.execute("SELECT sequence,canonical_body FROM facts WHERE kind='RESOURCE_SCOPE_INTENDED'").fetchone()
            obligation = json.loads(raw)
            self.assertEqual(int(obligation['workflow_sequence']) + 1, sequence)
            self.assertEqual(obligation['state'], 'PENDING')
            first_admission = connection.execute('SELECT min(committed_sequence) FROM runtime_admissions').fetchone()[0]
            self.assertLess(sequence, first_admission)
            receipts = connection.execute('SELECT body FROM task_completions ORDER BY committed_sequence').fetchall()
        parent = production['tasks']['setup']['outputs']['result']['result']['record_id']
        for command_id in ['ce' * 16, 'bf' * 16]:
            command = dict(self.command, operation='run', command_id='command:r128:' + command_id,
                           arguments={
                               'construction_id': self.command['arguments']['construction_id'],
                               'construction_request_digest': self.command['arguments']['construction_request_digest'],
                               'task_path': 'cleanup',
                               'input_results': {'resource': {
                                   'producer_command_id': obligation['setup_command_id'],
                                   'output_name': 'result', 'result_id': parent,
                               }},
                           })
            self.workflow_input.write_text(json.dumps({'command': command, 'interpreter': sys.executable}))
            refused = self.run_workflow('standalone-task')
            self.assertNotEqual(refused.returncode, 0)
            self.assertIn('CLEANUP_ELIGIBILITY_REQUIRED', refused.stderr)
            self.assertEqual(self.task_marker.read_text(), 'setup\nproduce\n')
            with database(self.workspace / 'metadata.sqlite') as connection:
                self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 2)
                self.assertEqual(connection.execute('SELECT body FROM task_completions ORDER BY committed_sequence').fetchall(), receipts)

    @wall_clock_incidental
    def test_cleanup_intent_missing_role_projection_refuses_without_cleanup_worker(self):
        self.construct_cleanup_intent()
        self.enable_keyed_capabilities(resource_scope=True)
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            obligation = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='RESOURCE_SCOPE_INTENDED'").fetchone()[0])
            connection.execute("DELETE FROM read_projection_versions WHERE projection_name='metadata' AND entity_key=?", (obligation['scope_id'],))
            before = self.catalog_image(connection)
        inspected = self.run_workflow('inspect')
        self.assertNotEqual(inspected.returncode, 0)
        self.assertIn('CORRUPT_STORE', inspected.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertEqual(self.task_marker.read_text(), 'setup\nproduce\n')

    @wall_clock_incidental
    def test_cleanup_intent_does_not_invalidate_an_earlier_completed_attempt(self):
        self.construct_cleanup_intent()
        base = {key: self.command[key] for key in self.command if key not in ('arguments', 'operation', 'command_id')}
        construction = {key: self.command['arguments'][key] for key in ('construction_id', 'construction_request_digest')}
        setup = dict(base, operation='run', command_id='command:r128:' + 'ab' * 16,
                     arguments=dict(construction, task_path='setup'))
        self.workflow_input.write_text(json.dumps({'command': setup, 'interpreter': sys.executable}))
        acquired = self.run_workflow('standalone-task')
        self.assertEqual(acquired.returncode, 0, acquired.stderr)
        setup_receipt = json.loads(acquired.stdout)['receipt']
        cleanup = dict(base, operation='run', command_id='command:r128:' + 'bc' * 16,
                       arguments=dict(construction, task_path='cleanup', input_results={'resource': {
                           'producer_command_id': setup['command_id'], 'output_name': 'result',
                           'result_id': setup_receipt['outputs']['result']['result']['record_id'],
                       }}))
        self.workflow_input.write_text(json.dumps({'command': cleanup, 'interpreter': sys.executable}))
        completed = self.run_workflow('standalone-task')
        self.assertEqual(completed.returncode, 0, completed.stderr)
        original = json.loads(completed.stdout)['receipt']
        self.enable_keyed_capabilities(resource_scope=True)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        production = self.run_workflow()
        self.assertEqual(production.returncode, 0, production.stderr)
        marker = self.task_marker.read_text()
        self.workflow_input.write_text(json.dumps({'command': cleanup, 'interpreter': '/nonexistent'}))
        replay = self.run_workflow('standalone-task')
        self.assertEqual(replay.returncode, 0, replay.stderr)
        self.assertTrue(json.loads(replay.stdout)['replayed'])
        self.assertEqual(json.loads(replay.stdout)['receipt'], original)
        self.assertEqual(self.task_marker.read_text(), marker)

    def test_cleanup_command_slot_cannot_be_allocated_to_another_workflow_child(self):
        self.construct_cleanup_intent()
        self.enable_keyed_capabilities(resource_scope=True)
        production = self.run_workflow()
        self.assertEqual(production.returncode, 0, production.stderr)
        other = copy.deepcopy(self.command)
        other['command_id'] = 'command:r128:' + 'de' * 16
        del other['arguments']['resource_scope']
        reserved = self.command['arguments']['resource_scope']['cleanup_command_id']
        self.workflow_input.write_text(json.dumps({
            'command': other, 'interpreter': sys.executable,
            'task_commands': {'setup': reserved, 'produce': 'command:r128:' + 'ef' * 16},
        }))
        process, observed = self.paused('before-explicit-workflow-begin')
        self.assertEqual(observed['state'], 'BEFORE_EXPLICIT_WORKFLOW_BEGIN')
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        stdout, stderr = process.communicate('release\n')
        self.assertNotEqual(process.returncode, 0, stdout)
        self.assertIn('INTENT_COLLISION', stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
            self.assertEqual(connection.execute('SELECT count(*) FROM intents WHERE intent_id=?', (reserved,)).fetchone()[0], 0)
            self.assertEqual(connection.execute('SELECT count(*) FROM workflow_tasks WHERE command_id=?', (reserved,)).fetchone()[0], 0)
        self.assertEqual(self.task_marker.read_text(), 'setup\nproduce\n')

    # Proves cleanup scope and cold history, not elapsed time: its three-task
    # source run binds the raised wall-clock lifetimes (wall_clock_profile.py).
    @wall_clock_incidental
    def test_later_cleanup_scope_preserves_cold_source_backed_history_without_proof_cycle(self):
        self.construct_cleanup_intent(source_run=True)
        self.enable_keyed_capabilities(resource_scope=True)
        production = self.run_workflow()
        self.assertEqual(production.returncode, 0, production.stderr)
        marker = self.task_marker.read_text()
        inspected = subprocess.run([
            str(self.flow), 'inspect', '--workspace', str(self.workspace),
            '--profile', str(self.profile), '--candidate-profile',
            '--intent', 'command:r128:' + 'bd' * 16, '--json',
        ], capture_output=True, text=True,
            env={'PATH': '/nonexistent', 'HOME': str(self.root)})
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)['data'], self.source_history)
        self.assertEqual(self.task_marker.read_text(), marker)

    def construct_owned_cleanup(self, lose_cleanup_receipt=False):
        self.owned_resource = self.root / 'tagged-test-owned-resource'
        rows = b'{"key":"a","inputs":{"label":{"tag":"text","value":"one"}}}\n{"key":"b","inputs":{"label":{"tag":"text","value":"two"}}}\n'
        text = '''import json
import os
import stat
from pathlib import Path
from rflow import DAG, task, TaskContext
RESOURCE = RESOURCE_PATH
@task
def setup(*, context: TaskContext):
    handle = {'state': 'ACQUIRED', 'resource_id': RESOURCE,
              'creator_run_id': context.run_id, 'creator_attempt_id': context.attempt_id,
              'creator_incarnation': context.incarnation}
    os.mkdir(RESOURCE, 0o700)
    with open(Path(RESOURCE) / 'owner.json', 'x') as stream:
        json.dump(handle, stream, sort_keys=True)
    Path(TASK_MARKER).open('a').write('setup\\n')
    return handle
@task(codec='file', max_bytes=4096)
def produce(*, context: TaskContext):
    output = context.output_file()
    with output.open() as stream:
        stream.write(DISCOVERY_ROWS)
    Path(TASK_MARKER).open('a').write('produce\\n')
    return output
@task
def consume(label):
    Path(TASK_MARKER).open('a').write('child:' + label + '\\n')
    if label in ('two', 'placeholder'):
        raise ValueError('expected protected production failure')
    return label
@task
def cleanup(resource):
    assert resource['resource_id'] == RESOURCE
    descriptor = os.open(RESOURCE, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        assert os.listdir(descriptor) == ['owner.json']
        owner = os.open('owner.json', os.O_RDONLY | os.O_NOFOLLOW, dir_fd=descriptor)
        with os.fdopen(owner) as stream:
            assert stat.S_ISREG(os.fstat(stream.fileno()).st_mode)
            assert json.load(stream) == resource
        original = os.fstat(descriptor)
        current = os.stat(RESOURCE, follow_symlinks=False)
        assert (original.st_dev, original.st_ino) == (current.st_dev, current.st_ino)
        os.unlink('owner.json', dir_fd=descriptor)
        os.rmdir(RESOURCE)
    finally:
        os.close(descriptor)
    Path(TASK_MARKER).open('a').write('cleanup\\n')
    return dict(resource, state='RELEASED')
with DAG('owned_cleanup') as workflow:
    creator = setup()
    producer = produce()
    creator >> producer
    template = consume('placeholder')
    producer >> template
    cleanup(creator)
'''.replace('RESOURCE_PATH', repr(str(self.owned_resource))).replace('DISCOVERY_ROWS', repr(rows))
        if lose_cleanup_receipt:
            text = text.replace("return dict(resource, state='RELEASED')", "os._exit(0)")
        self.construct(source=text)
        self.command['arguments'].update(
            targets=[{'task_path': 'consume', 'output_name': 'result'}],
            resource_scope={
                'version': 1, 'setup_task': 'setup', 'handle_output': 'result',
                'protected_tasks': ['consume', 'produce'], 'cleanup_task': 'cleanup',
                'handle_input': 'resource', 'release_output': 'result',
                'cleanup_command_id': 'command:r128:' + 'ce' * 16,
                'ownership_contract': 'CREATOR_RUN_ATTEMPT:1',
            })
        self.workflow_input.write_text(json.dumps({
            'command': self.command, 'interpreter': sys.executable,
            'task_path': 'consume', 'discovery_inputs': ['label'],
            'discovery_intent': 'command:r128:' + 'd' * 32,
            'seal_intent': 'command:r128:' + 'e' * 32, 'setup_task': 'setup',
        }))
        self.enable_keyed_capabilities(family=True, resource_scope=True)

    def cleanup_command(self, production):
        with database(self.workspace / 'metadata.sqlite') as connection:
            obligation = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='RESOURCE_SCOPE_INTENDED'").fetchone()[0])
        setup = production['workflow']['tasks']['setup']
        return dict(self.command, operation='run',
                    command_id=obligation['declaration']['cleanup_command_id'], arguments={
                        'construction_id': self.command['arguments']['construction_id'],
                        'construction_request_digest': self.command['arguments']['construction_request_digest'],
                        'task_path': 'cleanup', 'cleanup_scope_id': obligation['scope_id'],
                        'input_results': {'resource': {
                            'producer_command_id': obligation['setup_command_id'], 'output_name': 'result',
                            'result_id': setup['outputs']['result']['result']['record_id'],
                        }},
                    })

    @wall_clock_incidental
    def test_owned_cleanup_runs_after_failed_mapped_production_in_a_later_process(self):
        self.construct_owned_cleanup()
        result = self.run_workflow('schedule-owned-family')
        self.assertEqual(result.returncode, 0, result.stderr)
        production = json.loads(result.stdout)
        self.assertEqual(production['workflow']['execution'], 'FAILED')
        self.assertTrue(self.owned_resource.is_dir())
        producer_blob = self.workspace / ('blob-' + production['producer']['receipt']['outputs']['result']['result']['payload']['blob_digest'][7:])
        original_bytes = producer_blob.read_bytes()
        command = self.cleanup_command(production)
        self.workflow_input.write_text(json.dumps({'command': command, 'interpreter': sys.executable}))
        cleanup = self.run_workflow('standalone-task')
        self.assertEqual(cleanup.returncode, 0, cleanup.stderr)
        observed = json.loads(cleanup.stdout)
        self.assertEqual(observed['cleanup_resolution']['state'], 'RESOLVED')
        self.assertFalse(self.owned_resource.exists())
        self.assertEqual(producer_blob.read_bytes(), original_bytes)
        self.assertEqual(self.task_marker.read_text(), 'setup\nproduce\nchild:one\nchild:two\ncleanup\n')
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent'}))
        inspected = self.run_workflow('inspect')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), production['workflow'])
        self.workflow_input.write_text(json.dumps({'command': command, 'interpreter': '/nonexistent'}))
        replay = self.run_workflow('standalone-task')
        self.assertEqual(replay.returncode, 0, replay.stderr)
        self.assertTrue(json.loads(replay.stdout)['replayed'])
        self.assertEqual(json.loads(replay.stdout)['cleanup_resolution'], observed['cleanup_resolution'])
        self.assertEqual(self.task_marker.read_text().count('cleanup\n'), 1)

    @wall_clock_incidental
    def test_committed_cleanup_receipt_resolves_after_controller_loss_without_reexecution(self):
        self.construct_owned_cleanup()
        result = self.run_workflow('schedule-owned-family')
        self.assertEqual(result.returncode, 0, result.stderr)
        production = json.loads(result.stdout)
        command = self.cleanup_command(production)
        self.workflow_input.write_text(json.dumps({'command': command, 'interpreter': sys.executable}))
        process, observed = self.paused('before-cleanup-resolution')
        self.assertEqual(observed['state'], 'CLEANUP_COMPLETION_COMMITTED')
        self.assertFalse(self.owned_resource.exists())
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='RESOURCE_SCOPE_RESOLVED'").fetchone()[0], 0)
            receipt = connection.execute('SELECT body FROM task_completions WHERE command_id=?', (command['command_id'],)).fetchone()[0]
        process.kill()
        process.wait()
        self.workflow_input.write_text(json.dumps({'command': command, 'interpreter': '/nonexistent'}))
        recovered = self.run_workflow('standalone-task')
        self.assertEqual(recovered.returncode, 0, recovered.stderr)
        self.assertTrue(json.loads(recovered.stdout)['replayed'])
        self.assertEqual(json.loads(recovered.stdout)['cleanup_resolution']['state'], 'RESOLVED')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT body FROM task_completions WHERE command_id=?', (command['command_id'],)).fetchone()[0], receipt)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='RESOURCE_SCOPE_RESOLVED'").fetchone()[0], 1)
        self.assertEqual(self.task_marker.read_text().count('cleanup\n'), 1)

    @wall_clock_incidental
    def test_controller_loss_after_owned_setup_retains_incomplete_production_and_refuses_implicit_resume(self):
        self.check_controller_loss_after_owned_setup(invocation_execution=False)

    @wall_clock_incidental
    def test_explicit_invocation_controller_loss_after_owned_setup_requires_successor_authority(self):
        self.check_controller_loss_after_owned_setup(invocation_execution=True)

    def check_controller_loss_after_owned_setup(self, invocation_execution):
        self.construct_owned_cleanup()
        if invocation_execution:
            owned_input = json.loads(self.workflow_input.read_text())
            self.declare_invocation_policy()
            owned_input['command'] = self.command
            self.workflow_input.write_text(json.dumps(owned_input))
        self.enable_keyed_capabilities(family=True, recovery=True, resource_scope=True,
                                       invocation_budget=invocation_execution,
                                       invocation_execution=invocation_execution)
        process, observed = self.paused('after-owned-setup')
        self.assertEqual(observed['state'], 'OWNED_SETUP_COMMITTED_BEFORE_PRODUCTION')
        self.assertEqual(self.task_marker.read_text(), 'setup\n')
        owner_marker = (self.owned_resource / 'owner.json').read_bytes()
        with database(self.workspace / 'metadata.sqlite') as connection:
            rows = connection.execute('SELECT body FROM task_completions').fetchall()
            self.assertEqual(len(rows), 1)
            setup = json.loads(rows[0][0])
            self.assertEqual(setup['command']['arguments']['task_path'], 'setup')
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 1)
            self.assertEqual(connection.execute('SELECT count(*) FROM workflows WHERE terminal_sequence IS NULL').fetchone()[0], 1)
            if invocation_execution:
                initial = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()[0])
                self.assertEqual(initial['invocation_budget']['segments_used'], '1')
                self.assertEqual(setup['run_id'], initial['records']['run']['record_id'])
            before = self.catalog_image(connection)
        process.kill()
        process.wait()
        retry = self.run_workflow('schedule-owned-family')
        self.assertNotEqual(retry.returncode, 0)
        self.assertIn('WORKFLOW_RECOVERY_REQUIRED', retry.stderr)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent'}))
        terminal_only = self.run_workflow('recover-finalization')
        self.assertNotEqual(terminal_only.returncode, 0)
        self.assertIn('EXPANSION_SEAL_NOT_FOUND', terminal_only.stderr)
        command = self.cleanup_command({'workflow': {'tasks': {'setup': setup}}})
        self.workflow_input.write_text(json.dumps({'command': command, 'interpreter': sys.executable}))
        cleanup = self.run_workflow('standalone-task')
        self.assertNotEqual(cleanup.returncode, 0)
        self.assertIn('WORKFLOW_RECOVERY_REQUIRED', cleanup.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertEqual(self.task_marker.read_text(), 'setup\n')
        self.assertEqual((self.owned_resource / 'owner.json').read_bytes(), owner_marker)
        # This is reached refusal evidence for the next recovery boundary, not
        # an execution-resume or restart-cleanup acceptance witness.

    @wall_clock_incidental
    def test_owned_cleanup_ordinary_failure_uses_the_same_later_standalone_lifecycle(self):
        self.construct_owned_cleanup()
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stderr)
        workflow = json.loads(result.stdout)
        self.assertEqual(workflow['execution'], 'FAILED')
        command = self.cleanup_command({'workflow': workflow})
        self.workflow_input.write_text(json.dumps({'command': command, 'interpreter': sys.executable}))
        cleanup = self.run_workflow('standalone-task')
        self.assertEqual(cleanup.returncode, 0, cleanup.stderr)
        self.assertEqual(json.loads(cleanup.stdout)['cleanup_resolution']['state'], 'RESOLVED')
        self.assertFalse(self.owned_resource.exists())
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent'}))
        inspected = self.run_workflow('inspect')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), workflow)

    def test_ordinary_cleanup_commit_survives_controller_loss_before_resolution(self):
        self.construct_owned_cleanup()
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stderr)
        command = self.cleanup_command({'workflow': json.loads(result.stdout)})
        self.workflow_input.write_text(json.dumps({'command': command, 'interpreter': sys.executable}))
        process, observed = self.paused('before-cleanup-resolution')
        self.assertEqual(observed['state'], 'CLEANUP_COMPLETION_COMMITTED')
        process.kill()
        process.wait()
        self.workflow_input.write_text(json.dumps({'command': command, 'interpreter': '/nonexistent'}))
        recovered = self.run_workflow('standalone-task')
        self.assertEqual(recovered.returncode, 0, recovered.stderr)
        self.assertTrue(json.loads(recovered.stdout)['replayed'])
        self.assertEqual(json.loads(recovered.stdout)['cleanup_resolution']['state'], 'RESOLVED')
        self.assertEqual(self.task_marker.read_text().count('cleanup\n'), 1)

    # Proves cleanup scope/handle refusal before mutation, not elapsed time: its
    # mapped run and cleanup commands bind the raised wall-clock lifetimes.
    @wall_clock_incidental
    def test_explicit_cleanup_refuses_wrong_slot_scope_and_handle_before_mutation(self):
        self.construct_owned_cleanup()
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stderr)
        command = self.cleanup_command({'workflow': json.loads(result.stdout)})
        variants = []
        other_slot = copy.deepcopy(command)
        other_slot['command_id'] = 'command:r128:' + 'fb' * 16
        variants.append((other_slot, 'CLEANUP_SCOPE_MISMATCH'))
        other_scope = copy.deepcopy(command)
        other_scope['arguments']['cleanup_scope_id'] = 'contract:sha256:' + '0' * 64
        variants.append((other_scope, 'CLEANUP_SCOPE_MISMATCH'))
        other_input = copy.deepcopy(command)
        other_input['arguments']['input_results']['resource']['result_id'] = 'result:sha256:' + '0' * 64
        variants.append((other_input, 'CLEANUP_INPUT_MISMATCH'))
        marker = self.task_marker.read_text()
        for changed, reason in variants:
            self.workflow_input.write_text(json.dumps({'command': changed, 'interpreter': sys.executable}))
            process, observed = self.paused('before-standalone-task')
            self.assertEqual(observed['state'], 'BEFORE_STANDALONE_TASK')
            with database(self.workspace / 'metadata.sqlite') as connection:
                before = self.catalog_image(connection)
            stdout, stderr = process.communicate('release\n')
            self.assertNotEqual(process.returncode, 0, stdout)
            self.assertIn(reason, stderr)
            with database(self.workspace / 'metadata.sqlite') as connection:
                self.assertEqual(self.catalog_image(connection), before)
            self.assertEqual(self.task_marker.read_text(), marker)
            self.assertTrue(self.owned_resource.is_dir())

    @wall_clock_incidental
    def test_cleanup_owned_marker_mismatch_preserves_resource_and_failed_cleanup_receipt(self):
        self.construct_owned_cleanup()
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stderr)
        command = self.cleanup_command({'workflow': json.loads(result.stdout)})
        owner = self.owned_resource / 'owner.json'
        unexpected = owner.read_text().replace('ACQUIRED', 'FOREIGN')
        owner.write_text(unexpected)
        self.workflow_input.write_text(json.dumps({'command': command, 'interpreter': sys.executable}))
        refused = self.run_workflow('standalone-task')
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn('CLEANUP_RELEASE_UNPROVEN', refused.stderr)
        self.assertEqual(owner.read_text(), unexpected)
        with database(self.workspace / 'metadata.sqlite') as connection:
            receipt = connection.execute('SELECT body FROM task_completions WHERE command_id=?', (command['command_id'],)).fetchone()[0]
            self.assertEqual(json.loads(receipt)['execution'], 'FAILED')
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='RESOURCE_SCOPE_RESOLVED'").fetchone()[0], 0)
            admissions = connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0]
        replay = self.run_workflow('standalone-task')
        self.assertNotEqual(replay.returncode, 0)
        self.assertIn('CLEANUP_RELEASE_UNPROVEN', replay.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], admissions)
            self.assertEqual(connection.execute('SELECT body FROM task_completions WHERE command_id=?', (command['command_id'],)).fetchone()[0], receipt)

    @wall_clock_incidental
    def test_deleted_resource_without_cleanup_receipt_remains_uncertain_after_restart(self):
        self.construct_owned_cleanup(lose_cleanup_receipt=True)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stderr)
        command = self.cleanup_command({'workflow': json.loads(result.stdout)})
        self.workflow_input.write_text(json.dumps({'command': command, 'interpreter': sys.executable}))
        lost = self.run_workflow('standalone-task')
        self.assertNotEqual(lost.returncode, 0)
        self.assertFalse(self.owned_resource.exists())
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions WHERE command_id=?', (command['command_id'],)).fetchone()[0], 1)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions WHERE command_id=?', (command['command_id'],)).fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='RESOURCE_SCOPE_RESOLVED'").fetchone()[0], 0)
            before = self.catalog_image(connection)
        retried = self.run_workflow('standalone-task')
        self.assertNotEqual(retried.returncode, 0)
        self.assertIn('UNFINISHED_LAUNCH', retried.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertEqual(self.task_marker.read_text().count('cleanup\n'), 1)

    @wall_clock_incidental
    def test_fresh_child_review_rejects_coherent_extra_child_field_before_admission(self):
        self.construct_keyed_rows()
        self.enable_keyed_capabilities(family=True)
        process, observed = self.paused('before-child-review')
        self.assertEqual(observed['state'], 'CHILD_ALLOCATED_BEFORE_REVIEW')
        encode = lambda value: json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()
        with database(self.workspace / 'metadata.sqlite') as connection:
            sequence, raw = connection.execute("SELECT sequence,canonical_body FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'").fetchone()
            # Both immutable copies and both projections agree with the altered
            # bytes, so digest/copy checks alone cannot reject this extension.
            for current in (sequence, sequence + 1):
                body = json.loads(connection.execute('SELECT canonical_body FROM facts WHERE sequence=?', (current,)).fetchone()[0])
                body['child']['unexpected_field'] = True
                raw = encode(body)
                digest = 'sha256:' + hashlib.sha256(raw).hexdigest()
                connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?', (raw, digest, current))
                connection.execute('UPDATE read_projection_versions SET body=?,body_digest=? WHERE valid_from=?', (raw, digest, current))
            before = self.catalog_image(connection)
        stdout, stderr = process.communicate('release\n')
        self.assertNotEqual(process.returncode, 0, stdout)
        self.assertIn('CORRUPT_STORE', stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 1)
        self.assertEqual(self.task_marker.read_text(), 'produce\n')

    def construct_keyed_rows(self, rows=None, fail_second=False, followup=False, followup_data=False):
        if rows is None:
            rows = b'{"key":"a","inputs":{"label":{"tag":"text","value":"one"}}}\n{"key":"b","inputs":{"label":{"tag":"text","value":"two"}}}\n'
        failure = "if label == 'two':\n        raise ValueError('expected child failure')\n    " if fail_second else ''
        tail = '''@task
def followup(''' + ('value' if followup_data else '') + '''):
    Path(TASK_MARKER).open('a').write('followup\\n')
    return 'joined'
''' if followup else ''
        join = '    tail = followup(' + ('template' if followup_data else '') + ')\n    template >> tail\n' if followup else ''
        self.construct(source='''from pathlib import Path
from rflow import DAG, task, TaskContext
@task(codec='file', max_bytes=4096)
def produce(*, context: TaskContext):
    output = context.output_file()
    with output.open() as stream:
        stream.write(''' + repr(rows) + ''')
    Path(TASK_MARKER).open('a').write('produce\\n')
    return output
@task
def consume(label):
    Path(TASK_MARKER).open('a').write('child:' + label + '\\n')
    ''' + failure + '''return label
''' + tail + '''with DAG('finite_rows') as workflow:
    producer = produce()
    template = consume('placeholder')
    producer >> template
''' + join)
        payload = json.loads(self.workflow_input.read_text())
        payload.update(task_path='consume', discovery_inputs=['label'],
                       discovery_intent='command:r128:' + 'd' * 32,
                       seal_intent='command:r128:' + 'e' * 32)
        self.workflow_input.write_text(json.dumps(payload))

    @wall_clock_incidental
    def test_real_producer_seals_finite_rows_but_child_execution_remains_fenced(self):
        self.construct_keyed_rows()
        result = self.run_workflow('seal-after-producer')
        self.assertEqual(result.returncode, 0, result.stderr)
        observed = json.loads(result.stdout)
        # The existing scheduler still selects the authored template. Its
        # reserved command collides during review, before admission/launch;
        # generated child identity and resolution are the missing product seam.
        self.assertEqual(observed['child_execution_blocker'], 'INTENT_COLLISION')
        self.assertFalse(observed['mapped_execution_complete'])
        self.assertEqual(observed['seal']['record']['payload']['templates'][0]['candidate_count'], '2')
        self.assertEqual(self.task_marker.read_text(), 'produce\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 1)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 1)
        inspected = self.run_workflow('read-expansion-seal')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), observed['seal'])

    def enable_keyed_capabilities(self, family=False, recovery=False, control_join=False, resource_scope=False, invocation_budget=False, invocation_clock_domain=True, invocation_execution=False, invocation_recovery=False, mapped_recovery=False, cancel_recovery=False, closed_finalization=False, task_unknown=False, proposal_retention=False, retained_publication=False, collection_data=False, asset_collections=False):
        # Explicit test-owned matched successor, not a product migration or
        # activation of the shipped initialization manifest.
        path = self.workspace / 'format.json'
        format = json.loads(path.read_bytes()[5:])
        format['record_contracts']['required_contracts']['workflow-expansion-child-members'] = 1
        if family:
            format['record_contracts']['required_contracts']['workflow-expansion-family-outcome'] = 1
        if recovery:
            format['record_contracts']['required_contracts']['workflow-finalization-recovery'] = 1
        if control_join:
            format['record_contracts']['required_contracts']['workflow-expansion-control-join'] = 1
        if collection_data:
            format['record_contracts']['required_contracts']['workflow-expansion-collection-data'] = 1
        if asset_collections:
            format['record_contracts']['required_contracts']['asset-materialization-collection-consumption'] = 1
        if resource_scope:
            format['record_contracts']['required_contracts']['workflow-resource-scope'] = 1
        if invocation_budget:
            format['record_contracts']['required_contracts']['workflow-invocation-budget'] = 1
            if invocation_clock_domain:
                format['record_contracts']['required_contracts']['workflow-invocation-clock-domain'] = 1
        if invocation_execution:
            format['record_contracts']['required_contracts']['workflow-invocation-execution'] = 1
        if invocation_recovery:
            format['record_contracts']['required_contracts']['workflow-invocation-recovery'] = 1
        if mapped_recovery:
            format['record_contracts']['required_contracts']['workflow-invocation-mapped-recovery'] = 1
        if cancel_recovery:
            format['record_contracts']['required_contracts']['workflow-invocation-cancel-recovery'] = 1
        if closed_finalization:
            format['record_contracts']['required_contracts']['workflow-closed-finalization-recovery'] = 1
        if task_unknown:
            format['record_contracts']['required_contracts']['workflow-task-unknown-reconciliation'] = 1
        if proposal_retention:
            format['record_contracts']['required_contracts']['workflow-task-proposal-retention'] = 1
        if retained_publication:
            format['record_contracts']['required_contracts']['workflow-retained-task-publication'] = 1
        encode = lambda value: json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()
        format['record_contracts_digest'] = 'sha256:' + hashlib.sha256(encode(format['record_contracts'])).hexdigest()
        with database(self.workspace / 'metadata.sqlite') as connection:
            genesis = json.loads(connection.execute('SELECT canonical_body FROM facts WHERE sequence=1').fetchone()[0])
            genesis['record_contracts'] = format['record_contracts']
            genesis['record_contracts_digest'] = format['record_contracts_digest']
            body = encode(genesis)
            connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=1',
                               (body, 'sha256:' + hashlib.sha256(body).hexdigest()))
        path.write_bytes(b'lf/2\n' + encode(format))

    @staticmethod
    def catalog_image(connection):
        tables = [row[0] for row in connection.execute("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        return [(name, connection.execute('SELECT * FROM "' + name + '" ORDER BY rowid').fetchall()) for name in tables]

    def check_family_schema(self, family):
        schema = json.loads((ROOT / 'schemas/workflow-expansion-family.schema.json').read_text())
        Draft202012Validator.check_schema(schema)
        validator = Draft202012Validator(schema)
        validator.validate(family)
        malformed = [None, [], {}, dict(family, process_receipt={})]
        malformed.extend(dict(family, execution_segment=value) for value in (None, {}, [], {'kind': 'FINALIZATION_ONLY'}))
        missing = dict(family)
        del missing['children']
        malformed.append(missing)
        if family['children']:
            late = copy.deepcopy(family)
            late['children'][-1]['ordinal'] = None
            malformed.append(late)
            for presence, reference in [('PRESENT', None), ('ABSENT', 'result:sha256:' + 'a' * 64)]:
                late = copy.deepcopy(family)
                slot = next(iter(late['outputs'].values()))['collection'][-1]
                slot.update(presence=presence, result_id=reference)
                malformed.append(late)
        for value in malformed:
            self.assertFalse(validator.is_valid(value), value)

    def pre_family_driver(self):
        predecessor = provisioned_path('RUSTFLOW_DX009_PRE_FAMILY_READER', directory=True)
        receipt = json.loads((predecessor / 'receipt.json').read_text())
        digest = 'f9ec70c74d2513ce08bb833203857b5ec913fb79bd0f36b776da1d0f3ea1e40d'
        self.assertEqual(receipt['binaries']['python_workflow'], digest)
        return historical_executable(predecessor / 'python_workflow', digest)

    def pre_recovery_driver(self):
        predecessor = provisioned_path('RUSTFLOW_DX009_PRE_RECOVERY_READER', directory=True)
        receipt = json.loads((predecessor / 'receipt.json').read_text())
        digest = '4260ee6e4bfb0ef1c9dd6debae65d3430046b4594f86b7e2a3482582cdf0f8bc'
        self.assertEqual(receipt['binaries']['python_workflow'], digest)
        return historical_executable(predecessor / 'python_workflow', digest)

    @wall_clock_incidental
    def test_candidate_native_children_commit_real_results_and_passive_inspection(self):
        self.construct_keyed_rows()
        self.enable_keyed_capabilities()
        result = self.run_workflow('run-sealed-children')
        self.assertEqual(result.returncode, 0, result.stderr)
        observed = json.loads(result.stdout)
        self.assertEqual(self.task_marker.read_text(), 'produce\nchild:one\nchild:two\n')
        self.assertEqual(len(observed['children']), 2)
        self.assertEqual(observed['inspected_children'], [child['receipt'] for child in observed['children']])
        self.assertEqual([child['receipt']['outputs']['result']['result']['payload']['value']
                          for child in observed['children']],
                         [{'tag': 'text', 'value': 'one'}, {'tag': 'text', 'value': 'two'}])
        self.assertEqual(observed['workflow_finalization'], 'PENDING')
        self.assertFalse(observed['mapped_execution_complete'])

    def test_candidate_family_finalizes_without_fabricating_a_template_worker(self):
        self.construct_keyed_rows()
        self.enable_keyed_capabilities(family=True)
        result = self.run_workflow('finish-sealed-family')
        self.assertEqual(result.returncode, 0, result.stderr)
        observed = json.loads(result.stdout)
        self.check_family_schema(observed['family'])
        self.assertEqual(self.task_marker.read_text(), 'produce\nchild:one\nchild:two\n')
        self.assertEqual(observed['family']['kind'], 'WORKFLOW_EXPANSION_FAMILY_COMPLETED')
        self.assertNotIn('process_receipt', observed['family'])
        self.assertEqual(observed['premature_family_error'], 'WORKFLOW_INCOMPLETE')
        self.assertEqual(observed['workflow']['execution'], 'SUCCEEDED')
        self.assertEqual(observed['workflow'], observed['inspected_workflow'])
        self.assertEqual(observed['workflow'], observed['reopened_workflow'])
        self.assertEqual(observed['workflow']['tasks']['consume'], observed['family'])
        self.assertEqual([entry['key'] for entry in observed['family']['outputs']['result']['collection']], ['a', 'b'])
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 3)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_FAMILY_COMPLETED'").fetchone()[0], 1)
        replay = self.run_workflow('inspect', interpreter='/nonexistent')
        self.assertEqual(replay.returncode, 0, replay.stderr)
        self.assertEqual(json.loads(replay.stdout), observed['workflow'])

        # The actual matched predecessor recognizes children but not families;
        # rejection must leave the populated successor entirely unchanged.
        predecessor = self.pre_family_driver()
        before = {path.name: path.read_bytes() for path in self.workspace.iterdir() if path.is_file()}
        rejected = subprocess.run([str(predecessor), 'inspect', str(self.workspace), str(self.profile), str(self.workflow_input)],
                                  capture_output=True, text=True)
        self.assertNotEqual(rejected.returncode, 0)
        self.assertIn('UNSUPPORTED_STORE_CONTRACT', rejected.stderr)
        self.assertEqual(before, {path.name: path.read_bytes() for path in self.workspace.iterdir() if path.is_file()})

    def test_current_reader_reads_actual_pre_family_workflow_without_migration(self):
        # An old worker must not execute a current compiler's changed SDK closure.
        # Produce the history with the actual matched predecessor, including its
        # own compiler/SDK, then use the current public passive reader.
        predecessor = self.pre_family_driver().with_name('rflow')
        receipt = json.loads((predecessor.parent / 'receipt.json').read_text())
        digest = '8d852cd6e839686152e095875e15145b35473ab8c33f6e545b390eaa58dc3ac3'
        self.assertEqual(receipt['binaries']['flow'], digest)
        historical_executable(predecessor, digest)
        workspace = self.root / 'pre-family-workspace'
        source = self.root / 'pre-family-source.py'
        source.write_text('''from rflow import DAG,task,TaskContext,ManagedInputFile
@task(codec='file',max_bytes=1048576)
def produce(*,context: TaskContext):
    output=context.output_file()
    with output.open() as stream:stream.write(b'x'*8192)
    return output
@task
def consume(value):
    assert type(value) is ManagedInputFile
    with value.open() as stream:return len(stream.read())
with DAG('pre_family') as workflow:
    consume(produce())
''')
        common = ['--workspace',str(workspace),'--profile',str(self.profile),'--candidate-profile','--json']
        initialized = subprocess.run([str(predecessor),'init',*common,'--intent','command:r128:'+'a'*32],capture_output=True,text=True)
        self.assertEqual(initialized.returncode,0,initialized.stdout+initialized.stderr)
        previous_argv = [str(predecessor),'run',str(source),*common,'--intent','command:r128:'+'b'*32,'--interpreter',sys.executable,'--trust-project']
        previous = subprocess.run(previous_argv,capture_output=True,text=True)
        self.assertEqual(previous.returncode, 0, previous.stderr)
        old_data = json.loads(previous.stdout)['data']
        self.assertEqual(old_data['workflow']['execution'],'SUCCEEDED')
        self.assertEqual(old_data['workflow']['tasks']['consume']['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'8192'})
        source.unlink()
        before = {path.name: path.read_bytes() for path in workspace.iterdir()
                  if path.is_file() and path.name not in ('metadata.sqlite-wal', 'metadata.sqlite-shm')}
        wal = workspace / 'metadata.sqlite-wal'
        wal_before = wal.read_bytes() if wal.exists() else None
        inspect_argv = [str(self.flow),'inspect',*common,'--intent','command:r128:'+'b'*32]
        inspected = subprocess.run(inspect_argv,capture_output=True,text=True,env={'PATH':'/nonexistent'})
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        current_data = json.loads(inspected.stdout)['data']
        self.assertEqual(current_data['workflow'], old_data['workflow'])
        self.assertEqual(current_data['definition_ref'], old_data['definition_ref'])
        # SHM is read coordination, but an existing WAL can contain durable
        # commits. Preserve it exactly; a newly created WAL must be empty.
        self.assertEqual(before, {path.name: path.read_bytes() for path in workspace.iterdir()
                                  if path.is_file() and path.name not in ('metadata.sqlite-wal', 'metadata.sqlite-shm')})
        wal_after = wal.read_bytes() if wal.exists() else None
        if wal_before is not None:
            self.assertEqual(wal_after, wal_before)
        else:
            self.assertIn(wal_after, (None, b''))
        self.observations.append(dict(case=self.id(),producer_argv=previous_argv,producer_stdout=previous.stdout,reader_argv=inspect_argv,reader_stdout=inspected.stdout,matched_predecessor=receipt,source_removed=True))

    @wall_clock_incidental
    def test_candidate_failed_child_keeps_family_and_workflow_failed(self):
        self.construct_keyed_rows(fail_second=True)
        self.enable_keyed_capabilities(family=True)
        result = self.run_workflow('finish-sealed-family')
        self.assertEqual(result.returncode, 0, result.stderr)
        observed = json.loads(result.stdout)
        self.check_family_schema(observed['family'])
        self.assertEqual(observed['family']['execution'], 'FAILED')
        self.assertEqual(observed['family']['required_outputs'], 'MISSING')
        self.assertEqual(observed['workflow']['execution'], 'FAILED')
        self.assertEqual(observed['workflow'], observed['reopened_workflow'])
        slots = observed['family']['outputs']['result']['collection']
        self.assertEqual([slot['presence'] for slot in slots], ['PRESENT', 'NOT_PRODUCED'])
        self.assertIsNone(slots[1]['result_id'])

    @wall_clock_incidental
    def test_candidate_observed_empty_discovery_finishes_an_empty_family(self):
        self.construct_keyed_rows(rows=b'')
        self.enable_keyed_capabilities(family=True)
        result = self.run_workflow('finish-sealed-family')
        self.assertEqual(result.returncode, 0, result.stderr)
        observed = json.loads(result.stdout)
        self.check_family_schema(observed['family'])
        self.assertEqual(self.task_marker.read_text(), 'produce\n')
        self.assertEqual(observed['family']['candidate_count'], '0')
        self.assertEqual(observed['family']['children'], [])
        self.assertEqual(observed['family']['outputs']['result']['collection'], [])
        self.assertEqual(observed['workflow']['execution'], 'SUCCEEDED')

    def test_candidate_quiescent_family_recovers_after_controller_loss_without_workers(self):
        self.construct_keyed_rows()
        self.enable_keyed_capabilities(family=True, recovery=True)
        process, state = self.paused('before-family-completion')
        self.assertEqual(state['state'], 'EXPANSION_CHILDREN_COMMITTED')
        process.kill()
        process.communicate()
        with database(self.workspace / 'metadata.sqlite') as connection:
            old_generation = connection.execute('SELECT generation FROM workspace_header').fetchone()[0]
            originals = connection.execute("SELECT sequence,canonical_body,body_digest FROM facts WHERE kind IN ('TASK_COMPLETED','WORKFLOW_EXPANSION_CHILD_ALLOCATED','WORKFLOW_KEYED_EXPANSION_SEALED') ORDER BY sequence").fetchall()
            self.assertEqual(connection.execute("SELECT count(*) FROM launches WHERE state!='QUIESCENT'").fetchone()[0], 0)
        recovered = self.run_workflow('recover-finalization', interpreter='/nonexistent')
        self.assertEqual(recovered.returncode, 0, recovered.stderr)
        outcome = json.loads(recovered.stdout)
        self.assertEqual(outcome['execution'], 'SUCCEEDED')
        self.assertEqual(outcome['owner_generation'], str(old_generation + 1))
        self.assertEqual(outcome['tasks']['consume']['owner_generation'], str(old_generation + 1))
        self.assertEqual(outcome['tasks']['produce']['owner_generation'], str(old_generation))
        self.check_family_schema(outcome['tasks']['consume'])
        self.assertEqual(self.task_marker.read_text(), 'produce\nchild:one\nchild:two\n')

        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 3)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_FINALIZATION_RECOVERED'").fetchone()[0], 1)
            authority = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_FINALIZATION_RECOVERED'").fetchone()[0])
            schema = json.loads((ROOT / 'schemas/workflow-finalization-recovery.schema.json').read_text())
            Draft202012Validator.check_schema(schema)
            validator = Draft202012Validator(schema)
            validator.validate(authority)
            self.assertFalse(validator.is_valid(dict(authority, mode='RESUME_EXECUTION')))
            self.assertFalse(validator.is_valid(dict(authority, evidence_cut=None)))
            self.assertEqual(connection.execute("SELECT sequence,canonical_body,body_digest FROM facts WHERE kind IN ('TASK_COMPLETED','WORKFLOW_EXPANSION_CHILD_ALLOCATED','WORKFLOW_KEYED_EXPANSION_SEALED') ORDER BY sequence").fetchall(), originals)
            before_replay = self.catalog_image(connection)
        replay = self.run_workflow('recover-finalization', interpreter='/nonexistent')
        self.assertEqual(replay.returncode, 0, replay.stderr)
        self.assertEqual(json.loads(replay.stdout), outcome)
        inspected = self.run_workflow('inspect', interpreter='/nonexistent')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), outcome)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before_replay)
        before_files = {path.name: path.read_bytes() for path in self.workspace.iterdir() if path.is_file()}
        predecessor = subprocess.run([str(self.pre_recovery_driver()), 'inspect', str(self.workspace), str(self.profile), str(self.workflow_input)],
                                     capture_output=True, text=True)
        self.assertNotEqual(predecessor.returncode, 0)
        self.assertIn('UNSUPPORTED_STORE_CONTRACT', predecessor.stderr)
        self.assertEqual(before_files, {path.name: path.read_bytes() for path in self.workspace.iterdir() if path.is_file()})
        reopened = self.run_workflow('run', interpreter='/nonexistent')
        self.assertEqual(reopened.returncode, 0, reopened.stderr)
        self.assertEqual(json.loads(reopened.stdout), outcome)
        self.assertEqual(self.task_marker.read_text(), 'produce\nchild:one\nchild:two\n')

    @wall_clock_incidental
    def test_candidate_existing_step_scheduler_drives_sealed_children_and_family(self):
        self.construct_keyed_rows()
        self.enable_keyed_capabilities(family=True)
        result = self.run_workflow('schedule-sealed-family')
        self.assertEqual(result.returncode, 0, result.stderr)
        observed = json.loads(result.stdout)
        self.assertEqual(self.task_marker.read_text(), 'produce\nchild:one\nchild:two\n')
        self.assertEqual(len(observed['steps']), 3)
        self.assertEqual([step['receipt']['outputs']['result']['result']['payload']['value'] for step in observed['steps'][:-1]],
                         [{'tag': 'text', 'value': 'one'}, {'tag': 'text', 'value': 'two'}])
        self.assertEqual(observed['steps'][-1]['kind'], 'WORKFLOW_EXPANSION_FAMILY_COMPLETED')
        self.assertEqual(observed['workflow']['execution'], 'SUCCEEDED')
        self.assertEqual(observed['workflow'], observed['inspected_workflow'])
        self.check_family_schema(observed['workflow']['tasks']['consume'])
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 3)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_FAMILY_COMPLETED'").fetchone()[0], 1)

    def test_candidate_control_successor_runs_only_after_complete_family(self):
        self.construct_keyed_rows(followup=True)
        self.enable_keyed_capabilities(family=True, control_join=True)
        result = self.run_workflow('schedule-sealed-family')
        self.assertEqual(result.returncode, 0, result.stderr)
        observed = json.loads(result.stdout)
        self.assertEqual(self.task_marker.read_text(), 'produce\nchild:one\nchild:two\nfollowup\n')
        self.assertEqual(observed['steps'][-2]['kind'], 'WORKFLOW_EXPANSION_FAMILY_COMPLETED')
        self.assertEqual(observed['steps'][-1]['receipt']['command']['arguments']['task_path'], 'followup')
        self.assertEqual(observed['workflow']['execution'], 'SUCCEEDED')
        self.assertEqual(observed['workflow'], observed['inspected_workflow'])
        family = observed['workflow']['tasks']['consume']
        tail = observed['workflow']['tasks']['followup']
        self.assertLess(int(family['committed_sequence']), int(tail['committed_sequence']))
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 4)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_FAMILY_COMPLETED'").fetchone()[0], 1)
        predecessor = provisioned_path('RUSTFLOW_DX009_PRE_CONTROL_JOIN_READER', directory=True)
        binding = json.loads((predecessor / 'receipt.json').read_text())
        digest = '18872c8ee13d9b08ac981b91695d20a9ec55c40a50107df7f522ee17980f6592'
        self.assertEqual(binding['binaries']['python_workflow'], digest)
        driver = historical_executable(predecessor / 'python_workflow', digest)
        inspect_input = self.root / 'control-join-inspect.json'
        inspect_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent'}))
        before = {path.name: path.read_bytes() for path in self.workspace.iterdir() if path.is_file()}
        refused = subprocess.run([str(driver), 'inspect', str(self.workspace), str(self.profile), str(inspect_input)],
                                 capture_output=True, text=True)
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn('UNSUPPORTED_STORE_CONTRACT', refused.stderr)
        self.assertEqual(before, {path.name: path.read_bytes() for path in self.workspace.iterdir() if path.is_file()})

    @wall_clock_incidental
    def test_candidate_failed_family_blocks_all_success_control_successor(self):
        self.construct_keyed_rows(fail_second=True, followup=True)
        self.enable_keyed_capabilities(family=True, control_join=True)
        result = self.run_workflow('schedule-sealed-family')
        self.assertEqual(result.returncode, 0, result.stderr)
        observed = json.loads(result.stdout)
        self.assertEqual(observed['workflow']['execution'], 'FAILED')
        self.assertIn('followup', observed['workflow']['blocked_tasks'])
        self.assertNotIn('followup', observed['workflow']['tasks'])
        self.assertEqual(self.task_marker.read_text(), 'produce\nchild:one\nchild:two\n')

    @wall_clock_incidental
    def test_candidate_empty_family_enables_control_successor(self):
        self.construct_keyed_rows(rows=b'', followup=True)
        self.enable_keyed_capabilities(family=True, control_join=True)
        result = self.run_workflow('schedule-sealed-family')
        self.assertEqual(result.returncode, 0, result.stderr)
        observed = json.loads(result.stdout)
        self.assertEqual(observed['workflow']['execution'], 'SUCCEEDED')
        self.assertEqual(self.task_marker.read_text(), 'produce\nfollowup\n')

    @wall_clock_incidental
    def test_candidate_control_join_requires_explicit_capability_before_children(self):
        self.construct_keyed_rows(followup=True)
        self.enable_keyed_capabilities(family=True)
        result = self.run_workflow('schedule-sealed-family')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('UNSUPPORTED_EXPANSION_CHILD_JOIN', result.stderr)
        self.assertEqual(self.task_marker.read_text(), 'produce\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'").fetchone()[0], 0)

    @wall_clock_incidental
    def test_candidate_control_join_capability_does_not_enable_collection_data(self):
        self.construct_keyed_rows(followup=True, followup_data=True)
        self.enable_keyed_capabilities(family=True, control_join=True)
        result = self.run_workflow('schedule-sealed-family')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('UNSUPPORTED_EXPANSION_CHILD_JOIN', result.stderr)
        self.assertEqual(self.task_marker.read_text(), 'produce\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'").fetchone()[0], 0)

    @wall_clock_incidental
    def test_candidate_terminal_recovery_does_not_execute_pending_control_successor(self):
        self.construct_keyed_rows(followup=True)
        self.enable_keyed_capabilities(family=True, recovery=True, control_join=True)
        process, state = self.paused('before-family-completion')
        self.assertEqual(state['state'], 'EXPANSION_CHILDREN_COMMITTED')
        process.kill()
        process.communicate()
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        result = self.run_workflow('recover-finalization', interpreter='/nonexistent')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('WORKFLOW_INCOMPLETE', result.stderr)
        self.assertEqual(self.task_marker.read_text(), 'produce\nchild:one\nchild:two\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)

    def recover_closed_children(self, *, fail_second=False, rows=None):
        self.construct_keyed_rows(rows=rows, fail_second=fail_second)
        self.enable_keyed_capabilities(family=True, recovery=True)
        process, state = self.paused('before-family-completion')
        self.assertEqual(state['state'], 'EXPANSION_CHILDREN_COMMITTED')
        process.kill()
        process.communicate()
        marker = self.task_marker.read_text()
        result = self.run_workflow('recover-finalization', interpreter='/nonexistent')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.task_marker.read_text(), marker)
        outcome = json.loads(result.stdout)
        inspected = self.run_workflow('inspect', interpreter='/nonexistent')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), outcome)
        return outcome

    @wall_clock_incidental
    def test_candidate_step_scheduler_skips_a_previously_completed_child(self):
        self.construct_keyed_rows()
        self.enable_keyed_capabilities(family=True)
        result = self.run_workflow('schedule-after-first-child')
        self.assertEqual(result.returncode, 0, result.stderr)
        observed = json.loads(result.stdout)
        self.assertEqual(len(observed['steps']), 2)
        self.assertEqual(self.task_marker.read_text(), 'produce\nchild:one\nchild:two\n')
        self.assertEqual(observed['workflow']['execution'], 'SUCCEEDED')
        # This mode first uses the standalone child API, then the step-local
        # selected-child route. Both must retain their own native output proof.
        first = observed['first']['receipt']
        second = observed['steps'][0]['receipt']
        self.assertNotEqual(first['command_id'], second['command_id'])
        self.assertEqual(
            [receipt['outputs']['result']['result']['payload']['value']
             for receipt in (first, second)],
            [{'tag': 'text', 'value': 'one'}, {'tag': 'text', 'value': 'two'}])
        with database(self.workspace / 'metadata.sqlite') as connection:
            for receipt in (first, second):
                slot = json.loads(connection.execute(
                    "SELECT body FROM task_output_slots WHERE command_id=? AND output_name='result'",
                    (receipt['command_id'],)).fetchone()[0])
                self.assertEqual(slot['command_id'], receipt['command_id'])
                self.assertEqual(slot['result'], receipt['outputs']['result']['result'])
                self.assertEqual(slot['committed_sequence'],
                                 receipt['outputs']['result']['committed_sequence'])

    @wall_clock_incidental
    def test_candidate_step_scheduler_finishes_failed_production_as_failed(self):
        self.construct_keyed_rows(fail_second=True)
        self.enable_keyed_capabilities(family=True)
        result = self.run_workflow('schedule-sealed-family')
        self.assertEqual(result.returncode, 0, result.stderr)
        observed = json.loads(result.stdout)
        self.assertEqual(observed['workflow']['execution'], 'FAILED')
        self.assertEqual(observed['workflow'], observed['inspected_workflow'])
        self.assertEqual(observed['steps'][-1]['outputs']['result']['collection'][1]['presence'], 'NOT_PRODUCED')

    @wall_clock_incidental
    def test_candidate_step_scheduler_finishes_observed_empty_family(self):
        self.construct_keyed_rows(rows=b'')
        self.enable_keyed_capabilities(family=True)
        result = self.run_workflow('schedule-sealed-family')
        self.assertEqual(result.returncode, 0, result.stderr)
        observed = json.loads(result.stdout)
        self.assertEqual(len(observed['steps']), 1)
        self.assertEqual(observed['workflow']['execution'], 'SUCCEEDED')
        self.assertEqual(self.task_marker.read_text(), 'produce\n')

    @wall_clock_incidental
    def test_candidate_step_scheduler_never_launches_a_late_duplicate_manifest(self):
        rows = b'{"key":"a","inputs":{"label":{"tag":"text","value":"one"}}}\n{"key":"a","inputs":{"label":{"tag":"text","value":"two"}}}\n'
        self.construct_keyed_rows(rows=rows)
        self.enable_keyed_capabilities(family=True)
        result = self.run_workflow('schedule-sealed-family')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('DUPLICATE_EXPANSION_KEY', result.stderr)
        self.assertEqual(self.task_marker.read_text(), 'produce\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 1)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'").fetchone()[0], 0)

    @wall_clock_incidental
    def test_candidate_quiescent_failed_family_recovery_retains_failed_production(self):
        outcome = self.recover_closed_children(fail_second=True)
        self.assertEqual(outcome['execution'], 'FAILED')
        family = outcome['tasks']['consume']
        self.assertEqual(family['execution'], 'FAILED')
        self.assertEqual(family['outputs']['result']['collection'][1]['presence'], 'NOT_PRODUCED')

    @wall_clock_incidental
    def test_candidate_quiescent_observed_empty_family_recovery_is_not_absence(self):
        outcome = self.recover_closed_children(rows=b'')
        self.assertEqual(outcome['execution'], 'SUCCEEDED')
        self.assertEqual(outcome['tasks']['consume']['children'], [])
        self.assertEqual(outcome['tasks']['consume']['outputs']['result']['collection'], [])

    @wall_clock_incidental
    def test_candidate_finalization_recovery_refuses_missing_capability_unchanged(self):
        self.construct_keyed_rows()
        self.enable_keyed_capabilities(family=True)
        process, _ = self.paused('before-family-completion')
        process.kill()
        process.communicate()
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        result = self.run_workflow('recover-finalization', interpreter='/nonexistent')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('UNSUPPORTED_STORE_CONTRACT', result.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)

    @wall_clock_incidental
    def test_candidate_finalization_recovery_refuses_missing_children_without_new_owner(self):
        self.construct_keyed_rows()
        self.enable_keyed_capabilities(family=True, recovery=True)
        result = self.run_workflow('retain-expansion-seal')
        self.assertEqual(result.returncode, 0, result.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
        result = self.run_workflow('recover-finalization', interpreter='/nonexistent')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('WORKFLOW_INCOMPLETE', result.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertEqual(self.task_marker.read_text(), 'produce\n')

    @wall_clock_incidental
    def test_candidate_finalization_recovery_refuses_uncertain_launch_projection(self):
        self.construct_keyed_rows()
        self.enable_keyed_capabilities(family=True, recovery=True)
        process, _ = self.paused('before-family-completion')
        process.kill()
        process.communicate()
        with database(self.workspace / 'metadata.sqlite') as connection:
            # A projected non-quiescent label cannot be interpreted as a dead
            # worker just because its original controller was killed.
            connection.execute("UPDATE launches SET state='UNCERTAIN' WHERE launch_id=(SELECT launch_id FROM launches ORDER BY last_sequence DESC LIMIT 1)")
            before = self.catalog_image(connection)
        result = self.run_workflow('recover-finalization', interpreter='/nonexistent')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('UNFINISHED_LAUNCH', result.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), before)

    @wall_clock_incidental
    def test_candidate_recovery_readers_reject_coherent_authority_substitution(self):
        self.recover_closed_children()
        encode = lambda value: json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()
        with database(self.workspace / 'metadata.sqlite') as connection:
            sequence, original = connection.execute("SELECT sequence,canonical_body FROM facts WHERE kind='WORKFLOW_FINALIZATION_RECOVERED'").fetchone()
            publications = connection.execute("SELECT sequence,canonical_body FROM facts WHERE kind IN ('WORKFLOW_EXPANSION_FAMILY_COMPLETED','WORKFLOW_COMPLETED') ORDER BY sequence").fetchall()
        changes = [
            ('evidence_cut', str(int(json.loads(original)['evidence_cut']) + 1)),
            ('run_id', 'run:r128:' + '0' * 32),
            ('original_owner_generation', '999'),
            ('previous_owner_generation', str(int(json.loads(original)['previous_owner_generation']) + 1)),
        ]
        for field, value in changes:
            with self.subTest(field=field):
                body = json.loads(original)
                body[field] = value
                owner_gap = field == 'previous_owner_generation'
                if owner_gap:
                    body['owner_generation'] = str(int(value) + 1)
                raw = encode(body)
                digest = 'sha256:' + hashlib.sha256(raw).hexdigest()
                with database(self.workspace / 'metadata.sqlite') as connection:
                    connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?', (raw, digest, sequence))
                    if owner_gap:
                        generation = int(body['owner_generation'])
                        connection.execute('UPDATE workspace_header SET generation=? WHERE singleton=1', (generation,))
                        connection.execute('UPDATE facts SET owner_generation=? WHERE sequence=?', (generation, sequence))
                        anchor = encode({'generation': str(generation)})
                        connection.execute('UPDATE facts SET canonical_body=?,body_digest=?,owner_generation=? WHERE sequence=?',
                                           (anchor, 'sha256:' + hashlib.sha256(anchor).hexdigest(), generation, sequence - 1))
                    # Rehash all publication copies and their authority links,
                    # so native binding checks, not stale digests, must refuse.
                    for published_sequence, original_body in publications:
                        publication = json.loads(original_body)
                        publication['recovery']['digest'] = digest
                        if owner_gap:
                            publication['owner_generation'] = str(generation)
                        data = encode(publication)
                        published_digest = 'sha256:' + hashlib.sha256(data).hexdigest()
                        connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?', (data, published_digest, published_sequence))
                        if owner_gap:
                            connection.execute('UPDATE facts SET owner_generation=? WHERE sequence=?', (generation, published_sequence))
                        connection.execute('UPDATE read_projection_versions SET body=?,body_digest=? WHERE valid_from=? AND entity_key=?',
                                           (data, published_digest, published_sequence, publication.get('command_id', publication['workflow_id'])))
                    before = self.catalog_image(connection)
                for mode in ('inspect', 'recover-finalization'):
                    result = self.run_workflow(mode, interpreter='/nonexistent')
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn('CORRUPT_STORE', result.stderr)
                with database(self.workspace / 'metadata.sqlite') as connection:
                    self.assertEqual(self.catalog_image(connection), before)

    @wall_clock_incidental
    def test_candidate_late_duplicate_from_real_producer_never_launches_children(self):
        rows = b'{"key":"a","inputs":{"label":{"tag":"text","value":"one"}}}\n{"key":"a","inputs":{"label":{"tag":"text","value":"two"}}}\n'
        self.construct_keyed_rows(rows=rows)
        self.enable_keyed_capabilities(family=True)
        result = self.run_workflow('finish-sealed-family')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('DUPLICATE_EXPANSION_KEY', result.stderr)
        self.assertEqual(self.task_marker.read_text(), 'produce\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 1)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='expansion'").fetchone()[0], 0)

    @wall_clock_incidental
    def test_candidate_family_refuses_coherent_post_execution_ordinal_substitution(self):
        self.construct_keyed_rows()
        self.enable_keyed_capabilities(family=True)
        process, state = self.paused('before-family-completion')
        self.assertEqual(state['state'], 'EXPANSION_CHILDREN_COMMITTED')
        self.assertEqual(self.task_marker.read_text(), 'produce\nchild:one\nchild:two\n')
        encode = lambda value: json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()

        def slot_key(child):
            body = encode({name: child[name] for name in ('seal_id', 'template_path', 'ordinal')})
            domain = b'contract'
            preimage = b'localflow\0' + struct.pack('>HH', 1, len(domain)) + domain + struct.pack('>Q', len(body)) + body
            return 'contract:sha256:' + hashlib.sha256(preimage).hexdigest()

        with database(self.workspace / 'metadata.sqlite') as connection:
            rows = connection.execute("SELECT sequence,canonical_body FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED' ORDER BY sequence").fetchall()
            self.assertEqual(len(rows), 2)
            # Move both slot keys first, then atomically replace all four
            # fact/projection copies. Path/key/task stay genuine; only the
            # claimed source ordinals change after their observed executions.
            for index, (sequence, _) in enumerate(rows):
                connection.execute("UPDATE read_projection_versions SET entity_key=? WHERE projection_name='workflow-expansion-child-slot' AND valid_from=?",
                                   ('temporary-slot-' + str(index), sequence + 1))
            for sequence, raw in rows:
                body = json.loads(raw)
                body['child']['ordinal'] = str(1 - int(body['child']['ordinal']))
                data = encode(body)
                digest = 'sha256:' + hashlib.sha256(data).hexdigest()
                connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?', (data, digest, sequence))
                connection.execute("UPDATE read_projection_versions SET body=?,body_digest=? WHERE projection_name='workflow-expansion-child' AND valid_from=?", (data, digest, sequence))
                body['committed_sequence'] = str(sequence + 1)
                data = encode(body)
                digest = 'sha256:' + hashlib.sha256(data).hexdigest()
                connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?', (data, digest, sequence + 1))
                connection.execute("UPDATE read_projection_versions SET entity_key=?,body=?,body_digest=? WHERE projection_name='workflow-expansion-child-slot' AND valid_from=?",
                                   (slot_key(body['child']), data, digest, sequence + 1))
        with database(self.workspace / 'metadata.sqlite') as connection:
            corrupt = self.catalog_image(connection)
        _, error = process.communicate(input='release\n')
        self.assertNotEqual(process.returncode, 0)
        self.assertIn('CORRUPT_STORE', error)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(self.catalog_image(connection), corrupt)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_FAMILY_COMPLETED'").fetchone()[0], 0)

    @wall_clock_incidental
    def test_mebibyte_file_data_stays_outside_ipc(self):
        self.construct(size=1048576);result=self.run_workflow();self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout);self.assertEqual(receipt['tasks']['consume']['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'1048576'})
        self.assertLess(len(result.stdout),65536)

    @wall_clock_incidental
    def test_managed_file_input_rejects_writes_and_keeps_blob_unchanged(self):
        self.construct(body='''for mode in ('wb','ab','rb+'):
        try:value.open(mode)
        except ValueError:pass
        else:raise RuntimeError('writable input')
    with value.open() as stream:
        try:stream.write(b'changed')
        except OSError:pass
        else:raise RuntimeError('writable stream')
        return len(stream.read())''')
        result=self.run_workflow();self.assertEqual(result.returncode,0,result.stderr);self.assertEqual(json.loads(result.stdout)['execution'],'SUCCEEDED')
        self.assertEqual(self.blob().read_bytes(),b'x'*8192)

    @wall_clock_incidental
    def test_worker_context_and_managed_input_reject_assignment_and_deletion(self):
        self.construct(body='''for target,name in ((context,'task_path'),(value,'_binding')):
        for operation in (setattr,delattr):
            try:
                if operation is setattr:operation(target,name,None)
                else:operation(target,name)
            except AttributeError:pass
            else:raise RuntimeError('mutable worker metadata')
    with value.open() as stream:return len(stream.read())''',transform=lambda text:text.replace('def consume(value):','def consume(value,*,context: TaskContext):'))
        result=self.run_workflow();self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout)['tasks']['consume']['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'8192'})
        self.assertEqual(self.blob().read_bytes(),b'x'*8192)

    @wall_clock_incidental
    def test_corrupt_file_before_consumer_admission_blocks_without_running_consumer(self):
        self.construct();process,_=self.paused('after-first-task');self.blob().write_bytes(b'z'*8192)
        _,error=process.communicate(input='release\n');self.assertIn('CORRUPT_ARTIFACT',error)
        self.assertEqual(self.task_marker.read_text(),'produce\n')

    @wall_clock_incidental
    def test_missing_file_before_consumer_admission_is_not_an_eligible_input(self):
        self.construct();process,_=self.paused('after-first-task');self.blob().unlink()
        _,error=process.communicate(input='release\n');self.assertIn('ARTIFACT_UNAVAILABLE',error)
        self.assertEqual(self.task_marker.read_text(),'produce\n')

    @wall_clock_incidental
    def test_file_is_rehashed_after_handshake_before_typed_consumer_permission(self):
        consumer,_=self.selected_chain();process,_=self.runtime_task_pause(consumer,'before-task-execute');self.blob().write_bytes(b'z'*8192)
        _,error=process.communicate(input='release\n');self.assertIn('CORRUPT_ARTIFACT',error)
        self.assertEqual(self.task_marker.read_text(),'produce\n')

    @wall_clock_incidental
    def test_equal_content_replacement_after_handshake_cannot_silently_rebind_input(self):
        consumer,_=self.selected_chain();process,_=self.runtime_task_pause(consumer,'before-task-execute');blob=self.blob()
        blob.rename(self.root/'retained-original');blob.write_bytes(b'x'*8192);blob.chmod(0o600)
        _,error=process.communicate(input='release\n');self.assertIn('PERMIT_BINDING_MISMATCH',error)
        self.assertEqual(self.task_marker.read_text(),'produce\n')

    @wall_clock_incidental
    def test_content_guard_blocks_exclusive_retention_through_consumer_execution(self):
        consumer,_=self.selected_chain();process,_=self.runtime_task_pause(consumer,'before-task-execute')
        with (self.workspace/'retention.lock').open('rb') as guard:
            with self.assertRaises(BlockingIOError):fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB)
            _,error=process.communicate(input='release\n');self.assertEqual(process.returncode,0,error)
            fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB);fcntl.flock(guard,fcntl.LOCK_UN)
        self.observations.append({'case':self.id(),'exclusive_guard':'BLOCKED_UNTIL_CONSUMER_EXIT'})

    @wall_clock_incidental
    def test_lost_content_guard_refuses_consumer_permission(self):
        consumer,_=self.selected_chain();process,_=self.runtime_task_pause(consumer,'before-task-execute')
        guard=self.workspace/'retention.lock';guard.rename(self.root/'retained-guard');guard.write_bytes(b'');guard.chmod(0o600)
        _,error=process.communicate(input='release\n');self.assertIn('CONTENT_GUARD_LOST',error)
        self.assertEqual(self.task_marker.read_text(),'produce\n')

    @wall_clock_incidental
    def test_wrong_file_result_id_never_falls_back_to_matching_blob(self):
        consumer,_=self.selected_chain();consumer['arguments']['input_results']['value']['result_id']='result:sha256:'+'0'*64
        result=self.task_context(consumer,'run-task');self.assertIn('INPUT_RESULT_MISMATCH',result.stderr)
        self.assertEqual(self.task_marker.read_text(),'produce\n')

    @wall_clock_incidental
    def test_nonempty_malformed_result_reference_reaches_store_grammar_before_admission(self):
        consumer,record=self.selected_chain()
        for result_id in ('not-a-result','result:sha256:'+'A'*64,'result:sha256:'+'a'*63):
            consumer['arguments']['input_results']['value']['result_id']=result_id
            result=self.task_context(consumer,'run-task')
            self.assertIn('INVALID_INPUT_RESULTS',result.stderr)
            self.assertEqual(self.task_marker.read_text(),'produce\n')
            with database(self.workspace/'metadata.sqlite') as connection:
                self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],1)
        consumer['arguments']['input_results']['value']['result_id']=record['record_id']
        result=self.task_context(consumer,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(self.task_marker.read_text(),'produce\nconsume\n')

    @wall_clock_incidental
    def test_file_workflow_lost_ack_replays_without_interpreter_or_reexecution(self):
        self.construct();process,_=self.paused('after-completion');process.kill();process.communicate()
        result=self.run_workflow(interpreter='/nonexistent');self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout)['execution'],'SUCCEEDED');self.assertEqual(self.task_marker.read_text(),'produce\nconsume\n')

    @wall_clock_incidental
    def test_failed_file_producer_does_not_admit_consumer(self):
        self.construct(size=1048577);result=self.run_workflow();self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout);self.assertEqual(receipt['execution'],'FAILED');self.assertEqual(receipt['blocked_tasks'],['consume'])
        self.assertEqual(set(receipt['tasks']),{'produce'})

    @wall_clock_incidental
    def test_literal_text_equal_to_file_result_id_remains_literal_text(self):
        from test_environment_store import content_id
        reference=content_id('result',{'codec':'file','codec_version':'1','schema_id':None,'value':None,
            'blob_digest':'sha256:'+hashlib.sha256(b'x'*8192).hexdigest(),'byte_count':'8192'})
        self.construct(body='''assert type(literal) is str and literal==value.result_id
    with value.open() as stream:return len(stream.read())''',
            transform=lambda text:text.replace('def consume(value):','def consume(value,literal):').replace('consume(produce())','consume(produce(),'+repr(reference)+')'))
        result=self.run_workflow();self.assertEqual(result.returncode,0,result.stderr);self.assertEqual(json.loads(result.stdout)['execution'],'SUCCEEDED')

    @wall_clock_incidental
    def test_file_input_can_feed_a_second_native_managed_file_output(self):
        self.construct(body='''output=context.output_file()
    with value.open() as source,output.open() as destination:destination.write(source.read()+b'y')
    return output''',transform=lambda text:text.replace('@task\ndef consume(value):',"@task(codec='file',max_bytes=1048576)\ndef consume(value,*,context: TaskContext):"))
        result=self.run_workflow();self.assertEqual(result.returncode,0,result.stderr);receipt=json.loads(result.stdout)
        self.assertEqual(receipt['execution'],'SUCCEEDED');payload=receipt['tasks']['consume']['outputs']['result']['result']['payload']
        self.assertEqual(payload['blob_digest'],'sha256:'+hashlib.sha256(b'x'*8192+b'y').hexdigest())
        self.assertEqual((self.workspace/('blob-'+payload['blob_digest'][7:])).read_bytes(),b'x'*8192+b'y')

    @wall_clock_incidental
    def test_read_only_file_object_cannot_be_implicitly_serialized_as_scalar_output(self):
        self.construct(body='return value');result=self.run_workflow();self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout);self.assertEqual(receipt['execution'],'FAILED');self.assertEqual(receipt['tasks']['consume']['outputs'],{})

    @wall_clock_incidental
    def test_file_data_dag_executes_under_verified_denied_network(self):
        prefix=self.offline_source().split('@task',1)[0];self.isolate_network()
        def transform(text):
            return prefix+text.replace('    output=context.output_file()',"    probe('produce')\n    output=context.output_file()",1).replace('    assert type(value) is ManagedInputFile',"    probe('consume')\n    assert type(value) is ManagedInputFile",1)
        self.construct(transform=transform);result=self.run_workflow();self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout)['execution'],'SUCCEEDED')
        attempts=[json.loads(line) for line in self.network_log.read_text().splitlines() if 'namespace' in json.loads(line)]
        self.assertEqual([item['phase'] for item in attempts],['import','import','produce','import','consume'])
        self.assertTrue(all(item['namespace']!=self.host_network and item['loopback_errno']!=0 and item['interfaces']==['lo'] for item in attempts))
        self.observations.append({'case':self.id(),'network_observations':attempts})
        inspected=self.run_workflow('inspect',interpreter='/nonexistent');self.assertEqual(inspected.returncode,0,inspected.stderr)

    @wall_clock_incidental
    def test_equal_file_result_from_wrong_task_cannot_replace_declared_parent(self):
        other='''@task(codec='file',max_bytes=1048576)
def other(*,context: TaskContext):
    output=context.output_file()
    with output.open() as stream:stream.write(b'x'*8192)
    return output
'''
        consumer,record=self.selected_chain(transform=lambda text:text.replace('@task\ndef consume',other+'@task\ndef consume').replace('consume(produce())','consume(produce())\n    other()'))
        command=dict(consumer,command_id='command:r128:'+'d'*32,arguments=dict(self.command['arguments'],task_path='other'))
        result=self.task_context(command,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout)['receipt']['outputs']['result']['result']['record_id'],record['record_id'])
        consumer['arguments']['input_results']['value']['producer_command_id']=command['command_id']
        result=self.task_context(consumer,'run-task');self.assertIn('INPUT_RESULT_SCOPE_MISMATCH',result.stderr)
        self.assertEqual(self.task_marker.read_text(),'produce\n')
