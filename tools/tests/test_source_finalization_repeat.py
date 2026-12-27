"""Native live-owner finalization repeat, distinct from first-write fault controls."""

import json
import hashlib
import copy
import os
from pathlib import Path
import select
import signal
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from jsonschema import Draft202012Validator

from store_fixtures import database
import test_source_cli as source_cli
from source_journey import setup_workspace, source_argv
from wall_clock_profile import wall_clock_incidental

ROOT = source_cli.ROOT
PROFILE = source_cli.PROFILE


def boottime_lower_ms():
    seconds, hundredths = Path('/proc/uptime').read_text().split()[0].split('.')
    return int(seconds) * 1000 + int(hundredths) * 10


# Proves source finalization, replay and invocation-policy budgets; its expiry
# oracles are the commands' own policy deadlines, not the profile's wall-clock
# lifetimes, so each workspace binds the profile with those raised.
@wall_clock_incidental
class SourceFinalizationRepeat(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        for package, target in [
            ("flow-cli", ["--bin", "rflow"]),
            ("flow-runtime", ["--example", "source_finalization"]),
        ]:
            built = subprocess.run(
                ["cargo", "build", "--locked", "--offline", "-p", package, *target],
                cwd=ROOT, env=dict(os.environ),
                capture_output=True, text=True,
            )
            if built.returncode:
                raise AssertionError(built.stdout + built.stderr)
        target = ROOT / os.environ.get("CARGO_TARGET_DIR", "target") / "debug"
        cls.flow = target / "rflow"
        cls.driver = target / "examples/source_finalization"

    setUp = setup_workspace

    def test_closed_source_children_controller_loss_keeps_parent_recovery_required(self):
        self.check_pending_parent(kill=True)

    def test_closed_source_children_finish_under_original_owner_and_replay(self):
        self.check_pending_parent(kill=False)

    def test_failed_source_children_finish_without_converting_failure_to_success(self):
        self.source.write_text(self.source.read_text().replace('return 7', "raise ValueError('expected failure')"))
        self.check_pending_parent(kill=False, failed=True)

    def test_closed_source_parent_recovers_without_source_or_interpreter_and_replays(self):
        self.check_pending_parent(kill=True, recover=True)

    def test_failed_source_parent_recovers_exact_failed_workflow_without_rerun(self):
        self.source.write_text(self.source.read_text().replace('return 7', "raise ValueError('expected failure')"))
        self.check_pending_parent(kill=True, recover=True, failed=True)

    def test_source_recovery_readers_reject_coherent_authority_substitution(self):
        self.check_pending_parent(kill=True, recover=True, corrupt=True)

    def test_budgeted_source_controller_loss_before_first_admission_refuses_implicit_workflow_resume(self):
        self.check_pending_parent(kill=True, before_steps=True)

    def test_source_successor_executes_original_plan_without_rebuilding_and_finalizes_parent(self):
        self.check_pending_parent(kill=True,before_steps=True,source_successor=True)

    def test_source_successor_retains_failed_production_in_parent_completion(self):
        self.source.write_text(self.source.read_text().replace('return 7',"raise ValueError('expected failure')"))
        self.check_pending_parent(kill=True,before_steps=True,source_successor=True,failed=True)

    def test_source_successor_child_closed_parent_loss_finalizes_metadata_after_expiry(self):
        self.check_pending_parent(kill=True,before_steps=True,source_successor=True,successor_stop='closed')

    def test_source_successor_acquisition_loss_consumes_a_segment_without_resetting_the_run(self):
        self.check_pending_parent(kill=True,before_steps=True,source_successor=True,successor_stop='acquired')

    def test_source_successor_exhaustion_refuses_without_any_task_execution(self):
        self.check_pending_parent(kill=True,before_steps=True,source_successor=True,successor_stop='exhausted')

    def test_source_successor_scope_and_parent_provenance_reject_rehashed_substitutions(self):
        self.check_pending_parent(kill=True,before_steps=True,source_successor=True,scope_corrupt=True)

    def test_source_loss_after_construction_before_workflow_intention_refuses_implicit_recovery(self):
        self.check_source_construction_loss()

    def test_missing_source_intention_recovers_without_builder_rerun_and_publishes_parent(self):
        self.check_source_construction_loss(recover=True)

    def test_missing_source_intention_preserves_failed_production(self):
        self.source.write_text(self.source.read_text().replace('return 7',"raise ValueError('expected failure')"))
        self.check_source_construction_loss(recover=True, failed=True)

    def test_missing_source_intention_second_controller_loss_reuses_committed_identities(self):
        self.check_source_construction_loss(recover=True, lose_birth=True)

    def test_missing_source_intention_closed_child_loss_finalizes_parent_after_original_expiry(self):
        self.check_source_construction_loss(recover=True, lose_child=True)

    def test_missing_source_intention_allocates_only_selected_tasks_and_replays_exact_ids(self):
        self.check_source_construction_loss(recover=True, selected=True)

    def check_source_construction_loss(self, recover=False, failed=False, lose_birth=False, lose_child=False, selected=False):
        # Only the closed-child case has expiry as its oracle: it waits for the
        # recorded overall deadline. The others prove identities and replay, so
        # their budget sits inside the raised profile owner lifetime.
        overall, segment = ('30000', '30000') if lose_child else ('600000', '300000')
        self.enable_source_recovery(invocation=True, successor=True, birth=recover)
        db = self.workspace / 'metadata.sqlite'
        with database(db) as connection:
            workspace, incarnation, profile = connection.execute(
                'SELECT workspace_id,incarnation,profile_id FROM workspace_header').fetchone()
        command = dict(schema_version=1, command_id='command:r128:' + 'b' * 32,
                       workspace=workspace, expected_incarnation=incarnation,
                       operation='run_source', profile_id=profile, trust_grants=[],
                       arguments=dict(source=str(self.source), interpreter=sys.executable,
                                      cwd=str(self.root), trust_project=True,
                                      invocation_policy=dict(version=2,
                                          clock_kind='LINUX_BOOTTIME_TIME_NAMESPACE_CS:2',
                                          recovery='QUIESCENT_NEVER_ADMITTED:1', maximum_segments='3',
                                          overall_deadline_ms=overall, segment_deadline_ms=segment)))
        if selected:
            command['arguments']['targets'] = [dict(task_path='produce',output_name='result')]
        request = self.root / 'construction-request.json'
        request.write_text(json.dumps(command))
        argv = [str(self.driver), str(self.workspace), str(self.profile), str(request)]
        stderr_path = self.root / 'construction-driver.stderr'
        observations = []
        passed = False
        def boottime_lower_ms():
            seconds, hundredths = Path('/proc/uptime').read_text().split()[0].split('.')
            return int(seconds) * 1000 + int(hundredths) * 10
        before_start_ms = boottime_lower_ms()
        try:
            with stderr_path.open('w+') as stderr:
                process = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                           stderr=stderr, text=True)
                try:
                    def receive():
                        line = bytearray()
                        maximum = int(json.loads(PROFILE.read_text())['limits']['metadata_document_bytes']) + 4096
                        while not line.endswith(b'\n'):
                            ready, _, _ = select.select([process.stdout],[],[])
                            self.assertTrue(ready, 'construction boundary response timed out')
                            part = os.read(process.stdout.fileno(), 4096)
                            self.assertTrue(part, stderr_path.read_text())
                            line.extend(part)
                            self.assertLessEqual(len(line), maximum)
                        value = json.loads(line)
                        observations.append(value)
                        return value
                    opened = receive()
                    self.assertEqual(opened['state'], 'OPENED')
                    process.stdin.write('construction\n')
                    process.stdin.flush()
                    response = receive()
                    self.assertIn('result', response, response)
                    boundary = response['result']
                    self.assertEqual(boundary['state'], 'CONSTRUCTION_COMMITTED_WORKFLOW_ABSENT')
                    children = boundary['children']
                    with database(db) as connection:
                        parent = json.loads(connection.execute(
                            "SELECT canonical_body FROM facts WHERE kind='SOURCE_COMMAND_INTENDED'").fetchone()[0])
                        self.assertEqual(parent['command'], command)
                        self.assertEqual(parent['children'], children)
                        self.assertEqual(parent['owner_generation'], str(opened['generation']))
                        policy = command['arguments']['invocation_policy']
                        budget = parent['invocation_budget']
                        anchor = budget['anchor']
                        self.assertEqual(anchor['kind'], policy['clock_kind'])
                        self.assertEqual(anchor['boot_id'], Path('/proc/sys/kernel/random/boot_id').read_text().strip())
                        self.assertEqual(anchor['time_namespace'], os.readlink('/proc/self/ns/time'))
                        offsets = [line.split() for line in Path('/proc/self/timens_offsets').read_text().splitlines()]
                        boottime_offset = next(fields for fields in offsets if fields[0] == 'boottime')
                        self.assertEqual(anchor['boottime_offset'], dict(seconds=boottime_offset[1], nanoseconds=boottime_offset[2]))
                        self.assertEqual(set(anchor), {'kind', 'boot_id', 'time_namespace', 'boottime_offset', 'lower_bound_ms', 'upper_bound_ms'})
                        lower = int(anchor['lower_bound_ms'])
                        self.assertGreaterEqual(lower, before_start_ms)
                        self.assertLessEqual(lower, boottime_lower_ms())
                        self.assertEqual(int(anchor['upper_bound_ms']), lower + 10)
                        self.assertEqual(budget, dict(version=1, policy=policy, anchor=anchor,
                            deadline_lower_ms=str(lower + int(policy['overall_deadline_ms'])),
                            segment_deadline_lower_ms=str(lower + int(policy['segment_deadline_ms'])), segments_used='1'))
                        self.assertEqual(connection.execute(
                            'SELECT state FROM constructions WHERE intent_id=?',
                            (children['construction'],)).fetchone()[0], 'COMMITTED')
                        raw, digest, producer_incarnation, producer_generation = connection.execute(
                            "SELECT f.canonical_body,f.body_digest,f.incarnation,f.owner_generation FROM constructions c JOIN facts f ON f.sequence=c.last_sequence WHERE c.intent_id=? AND f.kind='CONSTRUCTION_COMMITTED'",
                            (children['construction'],)).fetchone()
                        self.assertEqual(digest, 'sha256:' + hashlib.sha256(raw).hexdigest())
                        constructed = json.loads(raw)
                        self.assertEqual(constructed['request_digest'], boundary['construction_request_digest'])
                        self.assertEqual(constructed['state'], 'COMMITTED')
                        self.assertEqual(constructed['intent_id'], children['construction'])
                        self.assertEqual(constructed['owner_generation'], str(opened['generation']))
                        self.assertEqual(producer_generation, opened['generation'])
                        self.assertEqual(constructed['incarnation'], incarnation)
                        self.assertEqual(producer_incarnation, incarnation)
                        self.assertEqual(constructed['bindings']['source_id'], parent['source_id'])
                        self.assertEqual(constructed['bindings']['environment_id'], parent['environment_id'])
                        self.assertEqual(constructed['bindings']['launch_id'], children['launch'])
                        self.assertEqual(constructed['command'], dict(operation='trusted_builder',
                            arguments=command['arguments'], profile_id=profile, trust_project=True))
                        self.assertEqual(connection.execute(
                            "SELECT state FROM launches WHERE launch_id=?", (children['launch'],)).fetchone()[0], 'QUIESCENT')
                        for table in ('workflows', 'workflow_tasks', 'runtime_admissions', 'task_completions'):
                            self.assertEqual(connection.execute('SELECT count(*) FROM ' + table).fetchone()[0], 0)
                        self.assertEqual(connection.execute(
                            "SELECT count(*) FROM facts WHERE kind IN ('WORKFLOW_INTENDED','WORKFLOW_INVOCATION_SEGMENT_ACQUIRED')").fetchone()[0], 0)
                        self.assertEqual(connection.execute(
                            'SELECT count(*) FROM intents WHERE intent_id=?', (children['workflow'],)).fetchone()[0], 0)
                        self.assertEqual(connection.execute(
                            "SELECT count(*) FROM records WHERE domain IN ('run','plan')").fetchone()[0], 0)
                        self.assertIsNone(connection.execute(
                            'SELECT terminal_sequence FROM source_commands').fetchone()[0])
                        before = list(connection.iterdump())
                    self.assertFalse(self.marker.exists())
                    process.kill()
                    process.wait()
                    self.assertEqual(process.returncode, -signal.SIGKILL)
                    self.source.unlink()
                    # This is only a caller request to the missing-child refusal
                    # route, never an assertion that native intention exists.
                    child = dict(schema_version=1, command_id=children['workflow'], workspace=workspace,
                                 expected_incarnation=incarnation, operation='run_workflow',
                                 profile_id=profile, trust_grants=[], arguments=dict(
                                     construction_id=children['construction'],
                                     construction_request_digest=boundary['construction_request_digest'],
                                     invocation_policy=command['arguments']['invocation_policy']))
                    child_request = self.root / 'absent-workflow-request.json'
                    if selected:
                        child['arguments']['targets'] = [dict(task_path='produce',output_name='result')]
                    child_request.write_text(json.dumps(child))
                    for recovery_argv, expected in (
                        (argv, 'SOURCE_RECOVERY_REQUIRED'),
                        ([*argv, 'recover-source'], 'WORKFLOW_NOT_FOUND'),
                        ([str(self.driver), str(self.workspace), str(self.profile), str(child_request), 'recover-workflow'], 'WORKFLOW_NOT_FOUND'),
                        ([*argv, 'recover'], 'SOURCE_COMMAND_INCOMPLETE'),
                    ):
                        refused = subprocess.run(recovery_argv, input='', capture_output=True, text=True)
                        observations.append(dict(argv=recovery_argv, exit_code=refused.returncode,
                                                 stdout=refused.stdout, stderr=refused.stderr))
                        self.assertNotEqual(refused.returncode, 0)
                        self.assertIn(expected, refused.stdout + refused.stderr)
                        with database(db) as connection:
                            self.assertEqual(list(connection.iterdump()), before)
                        self.assertFalse(self.marker.exists())
                    if recover:
                        born_argv = [*argv, 'recover-source-intention']
                        if lose_birth:
                            observed = self.lose_source_successor([*argv,'recover-source-intention-held'],'SOURCE_INTENTION_RECORDED')
                            receipt = observed['intention']
                        else:
                            born = subprocess.run(born_argv,capture_output=True,text=True)
                            self.assertEqual(born.returncode,0,born.stdout+born.stderr)
                            receipt = json.loads(born.stdout)['intention']
                        self.assertEqual(receipt['phase'],'INTENTION_RECORDED:1')
                        self.assertEqual(receipt['owner_generation'],str(opened['generation']+1))
                        self.assertEqual(receipt['producer_owner_generation'],str(opened['generation']))
                        self.assertEqual(set(receipt['task_commands']), {'produce'} if selected else {'produce','consume'})
                        with database(db) as connection:
                            born_image = list(connection.iterdump())
                            intended_raw = connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()[0]
                            intended = json.loads(intended_raw)
                            authority_raw = connection.execute("SELECT canonical_body FROM facts WHERE kind='SOURCE_WORKFLOW_INTENTION_RECOVERED'").fetchone()[0]
                            authority = json.loads(authority_raw)
                            schema = json.loads((ROOT/'schemas/source-workflow-intention-recovery.schema.json').read_text())
                            Draft202012Validator.check_schema(schema)
                            Draft202012Validator(schema).validate(authority)
                            Draft202012Validator({'$ref':'#/$defs/Reference','$defs':schema['$defs']}).validate(intended['source_intention_recovery'])
                            self.assertEqual(receipt['authority']['digest'],'sha256:'+hashlib.sha256(authority_raw).hexdigest())
                            self.assertEqual(intended['owner_generation'],receipt['owner_generation'])
                            self.assertEqual(intended['invocation_budget'],parent['invocation_budget'])
                            self.assertEqual(intended['records']['run']['record_id'],receipt['run_id'])
                            self.assertEqual(intended['task_commands'],receipt['task_commands'])
                            if selected:
                                definition = json.loads(connection.execute("SELECT canonical_body FROM records WHERE domain='definition'").fetchone()[0])
                                self.assertEqual({task['path'] for task in definition['tasks']},{'produce','consume'})
                            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)
                            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'").fetchone()[0],0)
                        replay = subprocess.run(born_argv,capture_output=True,text=True)
                        self.assertEqual(replay.returncode,0,replay.stdout+replay.stderr)
                        self.assertEqual(json.loads(replay.stdout)['intention'],receipt)
                        with database(db) as connection:
                            self.assertEqual(list(connection.iterdump()),born_image)
                        self.assertFalse(self.marker.exists())
                        if lose_child:
                            closed = self.lose_source_successor([*argv,'recover-source-closed'],'SOURCE_SUCCESSOR_CHILD_CLOSED')
                            self.assertEqual(closed['workflow']['execution'],'SUCCEEDED')
                            delay = max(0,(int(parent['invocation_budget']['deadline_lower_ms'])-boottime_lower_ms())/1000)+0.1
                            time.sleep(delay)
                            resumed = subprocess.run([*argv,'recover'],env={'PATH':'/nonexistent','HOME':str(self.root)},capture_output=True,text=True)
                        else:
                            resumed = subprocess.run([*argv,'recover-source'],capture_output=True,text=True)
                        self.assertEqual(resumed.returncode,0,resumed.stdout+resumed.stderr)
                        result = json.loads(resumed.stdout)['result']
                        self.assertEqual(result['workflow']['execution'],'FAILED' if failed else 'SUCCEEDED')
                        self.assertEqual(result['owner_generation'],str(opened['generation']+2+lose_child))
                        self.assertEqual(result['workflow']['owner_generation'],str(opened['generation']+2))
                        self.assertEqual(result['producer_owner_generation'],str(opened['generation']))
                        self.assertEqual(self.marker.read_text(),'produce\n' if failed or selected else 'produce\nconsume\n')
                        with database(db) as connection:
                            self.assertEqual(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()[0],intended_raw)
                            segment = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'").fetchone()[0])
                            self.assertEqual(segment['segment_index'],'2')
                            self.assertEqual(segment['owner_generation'],str(opened['generation']+2))
                            final_schema = json.loads((ROOT/'schemas/source-finalization-recovery.schema.json').read_text())
                            Draft202012Validator({'$ref':'#/$defs/SourceScope','$defs':final_schema['$defs']}).validate(segment['source_scope'])
                            self.assertEqual(segment['source_scope']['source_intention_recovery'],receipt['authority'])
                            if lose_child:
                                closure = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='SOURCE_FINALIZATION_ACQUIRED'").fetchone()[0])
                                Draft202012Validator(final_schema).validate(closure)
                            for row in connection.execute('SELECT body FROM runtime_admissions'):
                                admission = json.loads(row[0])
                                self.assertEqual(admission['binding']['run_id'],receipt['run_id'])
                                self.assertEqual(admission['command_id'],receipt['task_commands'][admission['binding']['task_path']])
                        inspected = subprocess.run(source_argv(self,'inspect',intent=command['command_id']),env={'PATH':'/nonexistent','HOME':str(self.root)},capture_output=True,text=True)
                        self.assertEqual(inspected.returncode,0,inspected.stdout+inspected.stderr)
                        self.assertEqual(json.loads(inspected.stdout)['data'],result)
                    passed = True
                finally:
                    if process.poll() is None:
                        process.kill()
                        process.wait()
                    process.stdin.close()
                    process.stdout.close()
        finally:
            (self.root / 'construction-observations.json').write_text(json.dumps(observations, indent=2) + '\n')
            if not passed:
                preserved = Path(tempfile.mkdtemp(prefix='source-construction-loss-failed-', dir=ROOT / 'target'))
                shutil.copytree(self.root, preserved, dirs_exist_ok=True)
                print(f'source_construction_loss_failed_evidence={preserved}', flush=True)

    def enable_source_recovery(self, invocation=False, successor=False, birth=False):
        # Test-owned matched manifest only; not a product migration/activation.
        path = self.workspace / 'format.json'
        manifest = json.loads(path.read_bytes()[5:])
        manifest['record_contracts']['required_contracts']['source-closed-finalization-recovery'] = 1
        if invocation:
            for capability in ('source-invocation-execution', 'workflow-invocation-budget', 'workflow-invocation-clock-domain',
                               'workflow-invocation-execution', 'workflow-invocation-recovery'):
                manifest['record_contracts']['required_contracts'][capability] = 1
        if successor:
            manifest['record_contracts']['required_contracts']['source-invocation-recovery']=1
        if birth:
            manifest['record_contracts']['required_contracts']['source-workflow-intention-recovery']=1
        encode = lambda value: json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()
        manifest['record_contracts_digest'] = 'sha256:' + hashlib.sha256(encode(manifest['record_contracts'])).hexdigest()
        with database(self.workspace / 'metadata.sqlite') as connection:
            genesis = json.loads(connection.execute('SELECT canonical_body FROM facts WHERE sequence=1').fetchone()[0])
            genesis['record_contracts'] = manifest['record_contracts']
            genesis['record_contracts_digest'] = manifest['record_contracts_digest']
            raw = encode(genesis)
            connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=1', (raw, 'sha256:' + hashlib.sha256(raw).hexdigest()))
        path.write_bytes(b'lf/2\n' + encode(manifest))

    def check_pending_parent(self, kill, failed=False, recover=False, corrupt=False, before_steps=False, source_successor=False, successor_stop=None, scope_corrupt=False):
        if recover or before_steps:
            self.enable_source_recovery(invocation=before_steps,successor=source_successor)
        db = self.workspace / 'metadata.sqlite'
        with database(db) as connection:
            workspace, incarnation, profile = connection.execute(
                'SELECT workspace_id,incarnation,profile_id FROM workspace_header').fetchone()
        source_id = 'command:r128:' + 'b' * 32
        command = dict(schema_version=1, command_id=source_id, workspace=workspace,
                       operation='run_source', profile_id=profile, trust_grants=[],
                       expected_incarnation=incarnation,
                       arguments=dict(source=str(self.source), interpreter=sys.executable,
                                       cwd=str(self.root), trust_project=True))
        if before_steps:
            # Only the closed-successor case has expiry as its oracle: it waits
            # for its own recorded overall deadline. Every other case proves the
            # anchor, origin and segment count, so its budget sits inside the
            # raised profile owner lifetime and no segment expires under load.
            overall, segment = ('30000', '30000') if successor_stop=='closed' else ('600000', '300000')
            command['arguments']['invocation_policy']=dict(version=2,clock_kind='LINUX_BOOTTIME_TIME_NAMESPACE_CS:2',
                recovery='QUIESCENT_NEVER_ADMITTED:1',maximum_segments='3',overall_deadline_ms=overall,segment_deadline_ms=segment)
        request = self.root / 'request.json'
        request.write_text(json.dumps(command))
        observations = []
        passed = False
        stderr_path = self.root / 'driver.stderr'
        def image():
            with database(db) as connection:
                return list(connection.iterdump())
        def assert_marker():
            if marker is None:
                self.assertFalse(self.marker.exists())
            else:
                self.assertEqual(self.marker.read_text(),marker)
        try:
            with stderr_path.open('w+') as stderr:
                process = subprocess.Popen([str(self.driver), str(self.workspace), str(self.profile), str(request)],
                                           stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stderr, text=True)
                try:
                    def receive():
                        line = bytearray()
                        maximum = int(json.loads(PROFILE.read_text())['limits']['metadata_document_bytes']) + 4096
                        while not line.endswith(b'\n'):
                            ready, _, _ = select.select([process.stdout],[],[])
                            self.assertTrue(ready, 'driver response timed out')
                            part = os.read(process.stdout.fileno(), 4096)
                            self.assertTrue(part, stderr_path.read_text())
                            line.extend(part)
                            self.assertLessEqual(len(line), maximum)
                        value = json.loads(line)
                        observations.append(value)
                        return value
                    def send(action):
                        process.stdin.write(action + '\n')
                        process.stdin.flush()
                        return receive()
                    opened = receive()
                    self.assertEqual(opened['state'], 'OPENED')
                    pending = send('workflow-intent' if before_steps else 'children')
                    self.assertIn('result', pending, pending)
                    children = pending['result']['children']
                    workflow = pending['result'].get('workflow')
                    self.assertEqual(pending['result']['state'], 'WORKFLOW_INTENDED_PARENT_PENDING' if before_steps else 'CHILDREN_COMPLETED_PARENT_PENDING')
                    if not before_steps:
                        self.assertEqual(workflow['execution'], 'FAILED' if failed else 'SUCCEEDED')
                    marker = None if before_steps else 'produce\n' if failed else 'produce\nconsume\n'
                    assert_marker()
                    with database(db) as connection:
                        self.assertEqual(connection.execute('SELECT generation FROM workspace_header').fetchone()[0], opened['generation'])
                        self.assertEqual(connection.execute('SELECT state FROM constructions WHERE intent_id=?', (children['construction'],)).fetchone()[0], 'COMMITTED')
                        terminal=connection.execute('SELECT terminal_sequence FROM workflows WHERE command_id=?', (children['workflow'],)).fetchone()[0]
                        if before_steps:
                            self.assertIsNone(terminal)
                            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)
                            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],0)
                            parent=json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='SOURCE_COMMAND_INTENDED' AND entity_id=?",(source_id,)).fetchone()[0])
                            intended=json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED' AND entity_id=?",(children['workflow'],)).fetchone()[0])
                            self.assertEqual(intended['command'],pending['result']['workflow_command'])
                            self.assertEqual(intended['invocation_budget'],parent['invocation_budget'])
                            self.assertEqual(intended['invocation_origin']['source_command_id'],source_id)
                            self.assertEqual(intended['invocation_budget']['segments_used'],'1')
                            self.assertEqual(intended['command']['arguments']['invocation_policy'],command['arguments']['invocation_policy'])
                            self.assertEqual(set(intended['task_commands']),{'produce','consume'})
                            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'").fetchone()[0],0)
                        else:
                            self.assertIsNotNone(terminal)
                        self.assertEqual(connection.execute("SELECT count(*) FROM launches WHERE state!='QUIESCENT'").fetchone()[0], 0)
                        self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions WHERE state!='TERMINAL'").fetchone()[0], 0)
                        self.assertIsNone(connection.execute('SELECT terminal_sequence FROM source_commands WHERE command_id=?', (source_id,)).fetchone()[0])
                        self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='SOURCE_COMMAND_COMPLETED'").fetchone()[0], 0)
                    before = image()
                    if kill:
                        process.kill()
                        process.wait()
                        self.assertEqual(process.returncode, -signal.SIGKILL)
                        # Store::open and exact public SOURCE repeat both reach
                        # the pending-parent guard, without any writer mutation.
                        reopen = [([str(self.driver), str(self.workspace), str(self.profile), str(request)],
                                   'WORKFLOW_RECOVERY_REQUIRED' if before_steps else 'SOURCE_RECOVERY_REQUIRED')]
                        if before_steps:
                            child_request=self.root / 'workflow-request.json'
                            child_request.write_text(json.dumps(pending['result']['workflow_command']))
                            reopen.append(([str(self.driver),str(self.workspace),str(self.profile),str(child_request),'recover-workflow'],'SOURCE_RECOVERY_REQUIRED'))
                            self.source.unlink()
                        else:
                            reopen.append((source_argv(self, 'run', intent=source_id),'SOURCE_RECOVERY_REQUIRED'))
                        for argv, expected_refusal in reopen:
                            refused = subprocess.run(argv, input='', capture_output=True, text=True)
                            observations.append(dict(argv=argv, exit_code=refused.returncode, stdout=refused.stdout, stderr=refused.stderr))
                            self.assertNotEqual(refused.returncode, 0)
                            self.assertIn(expected_refusal, refused.stdout + refused.stderr)
                            self.assertEqual(image(), before)
                            assert_marker()
                        recovery_argv = [str(self.driver), str(self.workspace), str(self.profile), str(request), 'recover']
                        if before_steps:
                            if not source_successor:
                                unavailable=subprocess.run([*recovery_argv[:-1],'recover-source'],capture_output=True,text=True)
                                self.assertNotEqual(unavailable.returncode,0)
                                self.assertIn('UNSUPPORTED_STORE_CONTRACT',unavailable.stderr)
                                self.assertEqual(image(),before)
                            refused=subprocess.run(recovery_argv,capture_output=True,text=True)
                            self.assertNotEqual(refused.returncode,0)
                            self.assertIn('WORKFLOW_RECOVERY_REQUIRED',refused.stderr)
                            self.assertEqual(image(),before)
                            assert_marker()
                            if source_successor:
                                self.check_source_successor(command,request,intended,opened,image,failed,successor_stop,scope_corrupt)
                        elif not recover:
                            refused = subprocess.run(recovery_argv, capture_output=True, text=True)
                            self.assertNotEqual(refused.returncode, 0)
                            self.assertIn('UNSUPPORTED_STORE_CONTRACT', refused.stderr)
                            self.assertEqual(image(), before)
                        else:
                            changed = copy.deepcopy(command)
                            changed['arguments']['interpreter'] = '/nonexistent'
                            request.write_text(json.dumps(changed))
                            collision = subprocess.run(recovery_argv, capture_output=True, text=True)
                            self.assertNotEqual(collision.returncode, 0)
                            self.assertIn('INTENT_COLLISION', collision.stderr)
                            self.assertEqual(image(), before)
                            request.write_text(json.dumps(command))
                            with database(db) as connection:
                                preserved = {name: connection.execute('SELECT * FROM ' + name + ' ORDER BY rowid').fetchall()
                                             for name in ('constructions', 'workflows', 'launches', 'runtime_admissions', 'task_completions', 'task_output_slots', 'records', 'intents')}
                            self.source.unlink()
                            recovered = subprocess.run(recovery_argv, env={'PATH':'/nonexistent', 'HOME':str(self.root)},
                                                       capture_output=True, text=True)
                            observations.append(dict(stdout=recovered.stdout, stderr=recovered.stderr, exit_code=recovered.returncode))
                            self.assertEqual(recovered.returncode, 0, recovered.stdout + recovered.stderr)
                            result = json.loads(recovered.stdout)['result']
                            self.assertEqual(result['command'], command)
                            self.assertEqual(result['workflow'], workflow)
                            self.assertEqual(result['producer_owner_generation'], str(opened['generation']))
                            self.assertEqual(result['owner_generation'], str(opened['generation'] + 1))
                            self.assertEqual(result['recovery']['kind'], 'SOURCE_FINALIZATION_ONLY:1')
                            with database(db) as connection:
                                authority = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='SOURCE_FINALIZATION_ACQUIRED'").fetchone()[0])
                                schema = json.loads((ROOT / 'schemas/source-finalization-recovery.schema.json').read_text())
                                Draft202012Validator.check_schema(schema)
                                Draft202012Validator(schema).validate(authority)
                                for name, rows in preserved.items():
                                    self.assertEqual(connection.execute('SELECT * FROM ' + name + ' ORDER BY rowid').fetchall(), rows)
                                self.assertEqual(connection.execute('SELECT generation FROM workspace_header').fetchone()[0], opened['generation'] + 1)
                                kinds = [row[0] for row in connection.execute('SELECT kind FROM facts ORDER BY sequence DESC LIMIT 3')]
                                self.assertEqual(kinds, ['SOURCE_COMMAND_COMPLETED', 'SOURCE_FINALIZATION_ACQUIRED', 'OWNER_ACQUIRED'])
                            after = image()
                            replay = subprocess.run(recovery_argv, capture_output=True, text=True)
                            self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
                            self.assertEqual(json.loads(replay.stdout)['result'], result)
                            inspected = subprocess.run(source_argv(self, 'inspect', intent=source_id),
                                                       env={'PATH':'/nonexistent','HOME':str(self.root)}, capture_output=True, text=True)
                            self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
                            self.assertEqual(json.loads(inspected.stdout)['data'], result)
                            self.assertEqual(image(), after)
                            self.assertEqual(self.marker.read_text(), marker)
                            if corrupt:
                                self.check_recovered_authority_corruption(db, source_id, result, image)
                    else:
                        # SOURCE's real native join validates diagnostic request
                        # wiring; this is not a synthesized aggregate outcome.
                        self.source.unlink()
                        first = send('finish')
                        self.assertIn('result', first, first)
                        self.assertEqual(first['result']['command'], command)
                        self.assertEqual(first['result']['workflow'], workflow)
                        self.assertEqual(first['result']['workflow']['execution'], 'FAILED' if failed else 'SUCCEEDED')
                        terminal = image()
                        self.assertEqual(send('finish'), first)
                        self.assertEqual(image(), terminal)
                        self.assertEqual(self.marker.read_text(), marker)
                        process.stdin.write('close\n')
                        process.stdin.flush()
                        process.wait()
                        self.assertEqual(process.returncode, 0, stderr_path.read_text())
                    passed = True
                finally:
                    if process.poll() is None:
                        process.kill()
                        process.wait()
                    process.stdin.close()
                    process.stdout.close()
        finally:
            (self.root / 'pending-observations.json').write_text(json.dumps(observations, indent=2) + '\n')
            if not passed:
                preserved = Path(tempfile.mkdtemp(prefix='source-pending-failed-', dir=ROOT / 'target'))
                shutil.copytree(self.root, preserved / 'evidence')
                print(f'source_pending_failed_evidence={preserved}', flush=True)

    def check_source_successor(self,command,request,intended,opened,image,failed,stop=None,scope_corrupt=False):
        db=self.workspace / 'metadata.sqlite'
        with database(db) as connection:
            constructions=connection.execute('SELECT * FROM constructions ORDER BY rowid').fetchall()
            original_intents=connection.execute('SELECT * FROM intents ORDER BY rowid').fetchall()
            source_raw=connection.execute("SELECT canonical_body FROM facts WHERE kind='SOURCE_COMMAND_INTENDED'").fetchone()[0]
            workflow_raw=connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()[0]
            original_members=connection.execute("SELECT * FROM facts WHERE kind='SOURCE_INVOCATION_MEMBER' ORDER BY sequence").fetchall()
            before=self.catalog_for_successor(connection)
        argv=[str(self.driver),str(self.workspace),str(self.profile),str(request),'recover-source']
        changed=copy.deepcopy(command)
        changed['arguments']['interpreter']='/nonexistent'
        request.write_text(json.dumps(changed))
        collision=subprocess.run(argv,capture_output=True,text=True)
        self.assertNotEqual(collision.returncode,0)
        self.assertIn('INTENT_COLLISION',collision.stderr)
        with database(db) as connection:
            self.assertEqual(self.catalog_for_successor(connection),before)
        request.write_text(json.dumps(command))
        acquired=0
        if stop in ('acquired','exhausted'):
            for index in range(2 if stop=='exhausted' else 1):
                observed=self.lose_source_successor([*argv[:-1],'recover-source-acquired'],'SOURCE_EXECUTION_ACQUIRED')
                acquired+=1
                self.assertEqual(observed['generation'],opened['generation']+acquired)
                self.assertFalse(self.marker.exists())
                with database(db) as connection:
                    self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)
                    self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'").fetchone()[0],acquired)
            if stop=='exhausted':
                before=image()
                refused=subprocess.run(argv,capture_output=True,text=True)
                self.assertNotEqual(refused.returncode,0)
                self.assertIn('INVOCATION_SEGMENTS_EXHAUSTED',refused.stderr)
                self.assertEqual(image(),before)
                self.assertFalse(self.marker.exists())
                return
        if stop=='closed':
            observed=self.lose_source_successor([*argv[:-1],'recover-source-closed'],'SOURCE_SUCCESSOR_CHILD_CLOSED')
            self.assertEqual(observed['workflow']['execution'],'SUCCEEDED')
            with database(db) as connection:
                self.assertIsNone(connection.execute('SELECT terminal_sequence FROM source_commands').fetchone()[0])
            # The second controller is physically gone before this wait. Metadata
            # closure must authenticate historical evidence after overall expiry:
            # wait until the recorded overall deadline has passed on BOOTTIME.
            deadline_ms=int(intended['invocation_budget']['deadline_lower_ms'])
            while boottime_lower_ms()<=deadline_ms+100:
                time.sleep(max(0.01,(deadline_ms+100-boottime_lower_ms())/1000))
            recovered=subprocess.run([*argv[:-1],'recover'],env={'PATH':'/nonexistent','HOME':str(self.root)},capture_output=True,text=True)
        else:
            recovered=subprocess.run(argv,capture_output=True,text=True)
        self.assertEqual(recovered.returncode,0,recovered.stdout+recovered.stderr)
        answer=json.loads(recovered.stdout)
        result=answer['result']
        if stop!='closed':
            self.assertEqual(answer['ordinary_finish_error'],'STALE_OWNER')
        self.assertEqual(result['command'],command)
        self.assertEqual(result['workflow']['command'],intended['command'])
        self.assertEqual(result['workflow']['execution'],'FAILED' if failed else 'SUCCEEDED')
        self.assertEqual(result['producer_owner_generation'],str(opened['generation']))
        self.assertEqual(result['owner_generation'],str(opened['generation']+acquired+1+(stop=='closed')))
        self.assertEqual(result['workflow']['owner_generation'],str(opened['generation']+acquired+1))
        if stop=='closed':
            self.assertEqual(result['recovery']['kind'],'SOURCE_FINALIZATION_ONLY:1')
        else:
            self.assertEqual(result['recovery']['kind'],'SOURCE_WORKFLOW_SUCCESSOR:1')
            self.assertEqual(result['recovery']['execution_segment'],result['workflow']['execution_segment'])
        with database(db) as connection:
            self.assertEqual(connection.execute('SELECT * FROM constructions ORDER BY rowid').fetchall(),constructions)
            for row in original_intents:
                self.assertEqual(connection.execute('SELECT * FROM intents WHERE intent_id=?',(row[0],)).fetchone(),row)
            self.assertEqual(connection.execute("SELECT canonical_body FROM facts WHERE kind='SOURCE_COMMAND_INTENDED'").fetchone()[0],source_raw)
            self.assertEqual(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()[0],workflow_raw)
            self.assertEqual(connection.execute("SELECT * FROM facts WHERE kind='SOURCE_INVOCATION_MEMBER' ORDER BY sequence").fetchall(),original_members)
            segment=json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED' ORDER BY sequence DESC LIMIT 1").fetchone()[0])
            self.assertEqual(segment['segment_index'],str(acquired+2))
            self.assertEqual(segment['source_scope']['invocation_origin'],intended['invocation_origin'])
            self.assertEqual(segment['source_scope']['source_intended_digest'],'sha256:' + hashlib.sha256(source_raw).hexdigest())
            schema=json.loads((ROOT / 'schemas/source-finalization-recovery.schema.json').read_text())
            Draft202012Validator.check_schema(schema)
            Draft202012Validator({'$ref':'#/$defs/SourceScope','$defs':schema['$defs']}).validate(segment['source_scope'])
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'").fetchone()[0],acquired+1)
            self.assertEqual(connection.execute('SELECT generation FROM workspace_header').fetchone()[0],opened['generation']+acquired+1+(stop=='closed'))
            if stop=='closed':
                authority=json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='SOURCE_FINALIZATION_ACQUIRED'").fetchone()[0])
                self.assertEqual(authority['previous_source_execution']['execution_segment'],result['workflow']['execution_segment'])
                self.assertEqual(authority['previous_owner_generation'],result['workflow']['owner_generation'])
                Draft202012Validator(schema).validate(authority)
            else:
                Draft202012Validator({'$ref':'#/$defs/SourceExecutionReference','$defs':schema['$defs']}).validate(result['recovery'])
            admissions=[json.loads(row[0]) for row in connection.execute('SELECT body FROM runtime_admissions')]
            for admission in admissions:
                self.assertEqual(admission['binding']['run_id'],intended['records']['run']['record_id'])
                self.assertEqual(admission['command_id'],intended['task_commands'][admission['binding']['task_path']])
            after=self.catalog_for_successor(connection)
        marker='produce\n' if failed else 'produce\nconsume\n'
        self.assertEqual(self.marker.read_text(),marker)
        inspected=subprocess.run(source_argv(self,'inspect',intent=command['command_id']),env={'PATH':'/nonexistent','HOME':str(self.root)},capture_output=True,text=True)
        self.assertEqual(inspected.returncode,0,inspected.stdout+inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)['data'],result)
        replay=subprocess.run([*argv[:-1],'recover'],env={'PATH':'/nonexistent','HOME':str(self.root)},capture_output=True,text=True)
        self.assertEqual(replay.returncode,0,replay.stdout+replay.stderr)
        self.assertEqual(json.loads(replay.stdout)['result'],result)
        with database(db) as connection:
            self.assertEqual(self.catalog_for_successor(connection),after)
        self.assertEqual(self.marker.read_text(),marker)
        if scope_corrupt:
            self.check_source_scope_corruption(command,request,result,image)

    def check_source_scope_corruption(self,command,request,result,image):
        db=self.workspace / 'metadata.sqlite'
        with database(db) as connection:
            rows={kind:connection.execute('SELECT sequence,canonical_body FROM facts WHERE kind=?',(kind,)).fetchone()
                  for kind in ('WORKFLOW_INVOCATION_SEGMENT_ACQUIRED','WORKFLOW_COMPLETED','SOURCE_COMMAND_COMPLETED')}
        originals={kind:json.loads(row[1]) for kind,row in rows.items()}
        encode=lambda value:json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()
        def install(values):
            segment=values['WORKFLOW_INVOCATION_SEGMENT_ACQUIRED']
            digest='sha256:' + hashlib.sha256(encode(segment)).hexdigest()
            parent=values['SOURCE_COMMAND_COMPLETED']
            workflow=values['WORKFLOW_COMPLETED']
            workflow['execution_segment']['digest']=digest
            if isinstance(parent.get('recovery'),dict):
                parent['recovery']['execution_segment']['digest']=digest
                parent['recovery']['source_scope']=segment.get('source_scope')
            with database(db) as connection:
                for kind,value in values.items():
                    raw=encode(value)
                    body_digest='sha256:' + hashlib.sha256(raw).hexdigest()
                    sequence=rows[kind][0]
                    connection.execute('UPDATE facts SET canonical_body=?,body_digest=?,owner_generation=? WHERE sequence=?',
                                       (raw,body_digest,int(value['owner_generation']),sequence))
                    if kind!='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED':
                        entity=command['command_id'] if kind=='SOURCE_COMMAND_COMPLETED' else segment['workflow_id']
                        connection.execute("UPDATE read_projection_versions SET body=?,body_digest=? WHERE projection_name='metadata' AND entity_key=? AND valid_from=?",
                                           (raw,body_digest,entity,sequence))
        for mutation in ('missing-scope','null-scope','source-digest','source-sequence','source-id','origin-digest','extra-scope','parent-legacy','parent-null'):
            with self.subTest(mutation=mutation):
                values=copy.deepcopy(originals)
                segment=values['WORKFLOW_INVOCATION_SEGMENT_ACQUIRED']
                scope=segment['source_scope']
                parent=values['SOURCE_COMMAND_COMPLETED']
                if mutation=='missing-scope':
                    del segment['source_scope']
                elif mutation=='null-scope':
                    segment['source_scope']=None
                elif mutation=='source-digest':
                    scope['source_intended_digest']='sha256:' + 'f' * 64
                elif mutation=='source-sequence':
                    scope['source_sequence']='1'
                elif mutation=='source-id':
                    scope['source_command_id']='command:r128:' + 'f' * 32
                elif mutation=='origin-digest':
                    scope['invocation_origin']['budget_digest']='sha256:' + 'f' * 64
                elif mutation=='extra-scope':
                    scope['execution_unbounded']=True
                elif mutation=='parent-legacy':
                    del parent['recovery']
                    parent['owner_generation']=parent.pop('producer_owner_generation')
                else:
                    parent['recovery']=None
                install(values)
                before=image()
                for argv in (source_argv(self,'inspect',intent=command['command_id']),
                             [str(self.driver),str(self.workspace),str(self.profile),str(request),'recover']):
                    refused=subprocess.run(argv,capture_output=True,text=True)
                    self.assertNotEqual(refused.returncode,0)
                    self.assertIn('CORRUPT_STORE',refused.stdout+refused.stderr)
                    self.assertEqual(image(),before)
                install(copy.deepcopy(originals))
                restored=subprocess.run(source_argv(self,'inspect',intent=command['command_id']),capture_output=True,text=True)
                self.assertEqual(restored.returncode,0,restored.stdout+restored.stderr)
                self.assertEqual(json.loads(restored.stdout)['data'],result)

    def lose_source_successor(self,argv,state):
        stderr_path=self.root / (argv[-1]+'.stderr')
        with stderr_path.open('w+') as stderr:
            process=subprocess.Popen(argv,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=stderr,text=True)
            try:
                line=bytearray()
                maximum=int(json.loads(PROFILE.read_text())['limits']['metadata_document_bytes'])+4096
                while not line.endswith(b'\n'):
                    ready,_,_=select.select([process.stdout],[],[])
                    self.assertTrue(ready,'successor response timed out')
                    part=os.read(process.stdout.fileno(),4096)
                    self.assertTrue(part,stderr_path.read_text())
                    line.extend(part)
                    self.assertLessEqual(len(line),maximum)
                observed=json.loads(line)
                self.assertEqual(observed['state'],state)
                process.kill()
                process.wait()
                self.assertEqual(process.returncode,-signal.SIGKILL)
                return observed
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()
                process.stdin.close()
                process.stdout.close()

    @staticmethod
    def catalog_for_successor(connection):
        names=[row[0] for row in connection.execute("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        return [(name,connection.execute('SELECT * FROM "'+name+'" ORDER BY rowid').fetchall()) for name in names]

    def check_recovered_authority_corruption(self, db, source_id, result, image):
        with database(db) as connection:
            auth_sequence, auth_raw = connection.execute("SELECT sequence,canonical_body FROM facts WHERE kind='SOURCE_FINALIZATION_ACQUIRED'").fetchone()
            terminal_sequence, terminal_raw = connection.execute("SELECT sequence,canonical_body FROM facts WHERE kind='SOURCE_COMMAND_COMPLETED' AND entity_id=?", (source_id,)).fetchone()
        original = json.loads(auth_raw)
        original_terminal = json.loads(terminal_raw)
        encode = lambda value: json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()
        def install(authority, terminal):
            raw = encode(authority)
            digest = 'sha256:' + hashlib.sha256(raw).hexdigest()
            if 'recovery' in terminal:
                terminal['recovery']['digest'] = digest
                terminal['owner_generation'] = authority['owner_generation']
                terminal['producer_owner_generation'] = authority['producer_owner_generation']
            terminal_bytes = encode(terminal)
            terminal_digest = 'sha256:' + hashlib.sha256(terminal_bytes).hexdigest()
            with database(db) as connection:
                connection.execute('UPDATE facts SET canonical_body=?,body_digest=?,owner_generation=? WHERE sequence=?',
                                   (raw, digest, int(authority['owner_generation']), auth_sequence))
                connection.execute('UPDATE facts SET canonical_body=?,body_digest=?,owner_generation=? WHERE sequence=?',
                                   (terminal_bytes, terminal_digest, int(terminal['owner_generation']), terminal_sequence))
                connection.execute("UPDATE read_projection_versions SET body=?,body_digest=? WHERE entity_key=? AND valid_from=? AND projection_name='metadata'",
                                   (terminal_bytes, terminal_digest, source_id, terminal_sequence))
        for mutation in ('intent-digest', 'cut', 'construction', 'workflow', 'producer', 'authority-position', 'terminal-position', 'extra', 'legacy-downgrade'):
            with self.subTest(mutation=mutation):
                authority = copy.deepcopy(original)
                if mutation == 'intent-digest':
                    authority['source_intended_digest'] = 'sha256:' + 'f' * 64
                elif mutation == 'cut':
                    authority['evidence_cut'] = str(int(authority['evidence_cut']) - 1)
                elif mutation == 'construction':
                    authority['construction_sequence'] = '1'
                elif mutation == 'workflow':
                    authority['workflow_sequence'] = '1'
                elif mutation == 'producer':
                    authority['producer_owner_generation'] = authority['owner_generation']
                elif mutation == 'authority-position':
                    authority['committed_sequence'] = str(auth_sequence - 1)
                elif mutation == 'terminal-position':
                    authority['terminal_sequence'] = str(terminal_sequence + 1)
                elif mutation == 'extra':
                    authority['execute'] = True
                terminal = copy.deepcopy(original_terminal)
                if mutation == 'legacy-downgrade':
                    del terminal['recovery']
                    del terminal['producer_owner_generation']
                    terminal['owner_generation'] = original['producer_owner_generation']
                install(authority, terminal)
                before = image()
                inspected = subprocess.run(source_argv(self, 'inspect', intent=source_id), capture_output=True, text=True)
                self.assertNotEqual(inspected.returncode, 0)
                self.assertIn('CORRUPT_STORE', inspected.stdout + inspected.stderr)
                self.assertEqual(image(), before)
                replay = subprocess.run([str(self.driver), str(self.workspace), str(self.profile), str(self.root / 'request.json'), 'recover'], capture_output=True, text=True)
                self.assertNotEqual(replay.returncode, 0)
                self.assertIn('CORRUPT_STORE', replay.stdout + replay.stderr)
                self.assertEqual(image(), before)
                install(original, copy.deepcopy(original_terminal))
                restored = subprocess.run(source_argv(self, 'inspect', intent=source_id), capture_output=True, text=True)
                self.assertEqual(restored.returncode, 0, restored.stdout + restored.stderr)
                self.assertEqual(json.loads(restored.stdout)['data'], result)

    def test_live_owner_repeat_and_source_free_replay_preserve_exact_terminal(self):
        self.check_live_owner_repeat()

    def test_source_budget_anchor_is_inherited_after_slow_construction_without_a_new_segment(self):
        self.enable_source_recovery(invocation=True)
        self.source.write_text('import time\ntime.sleep(0.3)\n' + self.source.read_text())
        self.check_live_owner_repeat(invocation=True)

    def test_source_budget_origin_substitutions_refuse_coherently_rehashed_workflow_intents(self):
        self.enable_source_recovery(invocation=True)
        self.check_live_owner_repeat(invocation=True, corrupt_origin=True)

    def test_source_budget_expiry_during_builder_io_stops_without_task_admission(self):
        passed = [False]
        def preserve_failure():
            if not passed[0]:
                preserved = Path(tempfile.mkdtemp(prefix='source-budget-expiry-failed-', dir=ROOT / 'target'))
                shutil.copytree(self.root,preserved / 'evidence')
                print(f'source_budget_expiry_failed_evidence={preserved}',flush=True)
        self.addCleanup(preserve_failure)
        self.enable_source_recovery(invocation=True)
        entered = self.root / 'builder-entered'
        advance = self.root / 'clock-advance'
        # The builder stays in its I/O until the segment stops it. The segment is
        # the subject, so the test expires it on the driver's invocation clock
        # once the builder is observed in that I/O, however late it starts: the
        # real segment lies beyond the test and host load cannot spend it first.
        # The marker is renamed into place, so its existence means its content.
        self.source.write_text("import os, time\nfrom pathlib import Path\nPath(" + repr(str(entered) + '.tmp') + ").write_text('entered')\n"
                               "os.replace(" + repr(str(entered) + '.tmp') + ", " + repr(str(entered)) + ")\nwhile True: time.sleep(0.05)\n" + self.source.read_text())
        with database(self.workspace / 'metadata.sqlite') as connection:
            workspace, incarnation, profile = connection.execute('SELECT workspace_id,incarnation,profile_id FROM workspace_header').fetchone()
        segment_ms = '300000'
        command = dict(schema_version=1, command_id='command:r128:' + 'b' * 32, workspace=workspace,
            operation='run_source', profile_id=profile, trust_grants=[], expected_incarnation=incarnation,
            arguments=dict(source=str(self.source),interpreter=sys.executable,cwd=str(self.root),trust_project=True,
                invocation_policy=dict(version=2,clock_kind='LINUX_BOOTTIME_TIME_NAMESPACE_CS:2',recovery='QUIESCENT_NEVER_ADMITTED:1',
                    maximum_segments='3',overall_deadline_ms='600000',segment_deadline_ms=segment_ms)))
        request = self.root / 'request.json'
        request.write_text(json.dumps(command))
        stdout_path, stderr_path = self.root / 'driver.stdout', self.root / 'driver.stderr'
        with stdout_path.open('w') as stdout, stderr_path.open('w') as stderr:
            process = subprocess.Popen([str(self.driver),str(self.workspace),str(self.profile),str(request)],
                                       stdin=subprocess.PIPE,stdout=stdout,stderr=stderr,text=True,
                                       env=dict(os.environ,SOURCE_FINALIZATION_CLOCK_ADVANCE=str(advance)))
            try:
                process.stdin.write('execute\nclose\n')
                process.stdin.close()
                # Readiness is the builder's own marker or the driver's exit, not time.
                while not entered.exists() and process.poll() is None:
                    time.sleep(0.01)
                staged = self.root / 'clock-advance.tmp'
                staged.write_text(segment_ms)
                staged.replace(advance)
                process.wait()
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()
        executed = subprocess.CompletedProcess(process.args, process.returncode, stdout_path.read_text(), stderr_path.read_text())
        (self.root / 'execution.json').write_text(json.dumps(dict(stdout=executed.stdout,stderr=executed.stderr,returncode=executed.returncode)))
        self.assertEqual(executed.returncode,0,executed.stdout + executed.stderr)
        response = [json.loads(line) for line in executed.stdout.splitlines()]
        self.assertEqual(response[-1],{'error':'INVOCATION_SEGMENT_EXPIRED'})
        self.assertEqual(entered.read_text(),'entered')
        self.assertFalse(self.marker.exists())
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT count(*) FROM workflows').fetchone()[0],0)
            launch = json.loads(connection.execute('SELECT body FROM launches').fetchone()[0])
            self.assertEqual(launch['state'],'PERMITTED')
            # Physical stop is not silently reclassified as durable QUIESCENT.
            # This earlier-loss history still requires separate reconciliation.
            self.assertIsNone(connection.execute('SELECT terminal_sequence FROM source_commands').fetchone()[0])
        process = launch['process']
        stat = Path('/proc') / process['pid'] / 'stat'
        if stat.exists():
            self.assertNotEqual(stat.read_text().rsplit(')',1)[1].split()[19],process['start_ticks'])
        passed[0] = True

    def check_live_owner_repeat(self, invocation=False, corrupt_origin=False):
        db = self.workspace / "metadata.sqlite"
        with database(db) as connection:
            workspace, incarnation, profile = connection.execute(
                "SELECT workspace_id,incarnation,profile_id FROM workspace_header"
            ).fetchone()
        source_id = "command:r128:" + "b" * 32
        command = dict(
            schema_version=1, command_id=source_id, workspace=workspace,
            operation="run_source", profile_id=profile, trust_grants=[],
            expected_incarnation=incarnation,
            arguments=dict(source=str(self.source), interpreter=sys.executable,
                           cwd=str(self.root), trust_project=True),
        )
        if invocation:
            # The oracles are the inherited anchor, origin and segment count, not
            # expiry, so the budget sits inside the raised profile owner lifetime.
            command['arguments']['invocation_policy'] = dict(version=2, clock_kind='LINUX_BOOTTIME_TIME_NAMESPACE_CS:2',
                recovery='QUIESCENT_NEVER_ADMITTED:1', maximum_segments='3', overall_deadline_ms='600000', segment_deadline_ms='300000')
        request = self.root / "request.json"
        request.write_text(json.dumps(command))
        observations = []
        stderr_path = self.root / "driver.stderr"
        passed = False
        try:
            with stderr_path.open("w+") as stderr:
                process = subprocess.Popen(
                    [str(self.driver), str(self.workspace), str(self.profile), str(request)],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stderr, text=True,
                )
                try:
                    def receive():
                        line = bytearray()
                        maximum = int(json.loads(PROFILE.read_text())["limits"]["metadata_document_bytes"]) + 64
                        while not line.endswith(b"\n"):
                            ready, _, _ = select.select([process.stdout],[],[])
                            self.assertTrue(ready, "driver response timed out")
                            part = os.read(process.stdout.fileno(), 4096)
                            self.assertTrue(part, stderr_path.read_text())
                            line.extend(part)
                            self.assertLessEqual(len(line), maximum)
                        value = json.loads(line)
                        observations.append(value)
                        return value

                    def send(action):
                        process.stdin.write(action + "\n")
                        process.stdin.flush()
                        return receive()

                    def image():
                        with database(db) as connection:
                            return list(connection.iterdump())

                    opened = receive()
                    self.assertEqual(opened["state"], "OPENED")
                    first = send("execute")
                    self.assertIn("result", first, first)
                    result = first["result"]
                    self.assertEqual(result["command"], command)
                    self.assertEqual(result["workflow"]["tasks"]["consume"]["outputs"]["result"]["result"]["payload"]["value"],
                                     {"tag": "int", "decimal": "8"})
                    self.assertEqual(self.marker.read_text(), "produce\nconsume\n")
                    with database(db) as connection:
                        generation, = connection.execute("SELECT generation FROM workspace_header").fetchone()
                        original_generation, = connection.execute(
                            "SELECT json_extract(CAST(receipt_body AS TEXT),'$.owner_generation') "
                            "FROM intents WHERE intent_id=?", (source_id,),
                        ).fetchone()
                        self.assertEqual(generation, opened["generation"])
                        self.assertEqual(int(original_generation), generation)
                        self.assertEqual(connection.execute("SELECT count(*) FROM task_completions").fetchone()[0], 2)
                        if invocation:
                            parent = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='SOURCE_COMMAND_INTENDED' AND entity_id=?", (source_id,)).fetchone()[0])
                            child = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()[0])
                            self.assertEqual(child['invocation_budget'], parent['invocation_budget'])
                            schema=json.loads((ROOT / 'schemas/source-invocation-origin.schema.json').read_text())
                            Draft202012Validator.check_schema(schema)
                            Draft202012Validator(schema).validate(child['invocation_origin'])
                            self.assertEqual(child['invocation_origin']['source_command_id'], source_id)
                            self.assertEqual(child['invocation_origin']['source_sequence'], parent['committed_sequence'])
                            self.assertEqual(child['invocation_origin']['producer_owner_generation'], parent['owner_generation'])
                            self.assertEqual(child['invocation_origin']['budget_digest'], 'sha256:' + hashlib.sha256(json.dumps(parent['invocation_budget'],sort_keys=True,separators=(',',':')).encode()).hexdigest())
                            self.assertEqual(parent['invocation_budget']['segments_used'], '1')
                            members=[json.loads(row[0]) for row in connection.execute("SELECT canonical_body FROM facts WHERE kind='SOURCE_INVOCATION_MEMBER' ORDER BY sequence")]
                            self.assertEqual({member['role'] for member in members},{'launch','approval'})
                            member_schema=json.loads((ROOT / 'schemas/source-invocation-member.schema.json').read_text())
                            Draft202012Validator.check_schema(member_schema)
                            for member in members:
                                Draft202012Validator(member_schema).validate(member)
                                self.assertEqual(member['source_command_id'],source_id)
                                self.assertEqual(member['child_command_id'],parent['children'][member['role']])
                            launches=[json.loads(row[0]) for row in connection.execute('SELECT body FROM launches')]
                            for launch in launches:
                                self.assertIn('source_invocation_origin',launch)
                                if launch['launch_id']==parent['children']['launch']:
                                    self.assertEqual(launch['source_invocation_origin']['source_command_id'],source_id)
                                    self.assertEqual(launch['source_invocation_origin']['role'],'launch')
                                else:
                                    self.assertIsNone(launch['source_invocation_origin'])
                            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'").fetchone()[0], 0)
                        self.assertEqual(connection.execute(
                            "SELECT count(*) FROM facts WHERE kind='SOURCE_COMMAND_COMPLETED' AND entity_id=?", (source_id,),
                        ).fetchone()[0], 1)
                    before = image()
                    self.source.unlink()
                    for _ in range(2):
                        self.assertEqual(send("finish"), first)
                        self.assertEqual(image(), before)
                        self.assertEqual(self.marker.read_text(), "produce\nconsume\n")
                    process.stdin.write("close\n")
                    process.stdin.flush()
                    process.wait()
                    self.assertEqual(process.returncode, 0, stderr_path.read_text())
                finally:
                    if process.poll() is None:
                        process.kill()
                        process.wait()
                    process.stdin.close()
                    process.stdout.close()
            inspected = subprocess.run(
                source_argv(self, "inspect", intent=source_id),
                env={"PATH": "/nonexistent", "HOME": str(self.root)},
                capture_output=True, text=True,
            )
            (self.root / "inspection.json").write_text(inspected.stdout)
            self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
            self.assertEqual(json.loads(inspected.stdout)["data"], result)
            self.assertEqual(image(), before)
            self.assertEqual(self.marker.read_text(), "produce\nconsume\n")
            if corrupt_origin:
                self.check_source_budget_origin_corruption(source_id,result,image)
            passed = True
        finally:
            (self.root / "observations.json").write_text(json.dumps(observations, indent=2) + "\n")
            if not passed:
                preserved = Path(tempfile.mkdtemp(prefix="source-finish-repeat-failed-", dir=ROOT / "target"))
                shutil.copytree(self.root, preserved / "evidence")
                print(f"source_finalization_failed_evidence={preserved}", flush=True)

    def check_source_budget_origin_corruption(self, source_id, result, image):
        db=self.workspace / 'metadata.sqlite'
        with database(db) as connection:
            sequence,raw=connection.execute("SELECT sequence,canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()
        original=json.loads(raw)
        encode=lambda value: json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()
        def install(value):
            raw=encode(value)
            digest='sha256:' + hashlib.sha256(raw).hexdigest()
            with database(db) as connection:
                connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?',(raw,digest,sequence))
                connection.execute('UPDATE intents SET receipt_body=?,receipt_digest=? WHERE intent_id=?',(raw,digest,value['command']['command_id']))
                connection.execute("UPDATE read_projection_versions SET body=?,body_digest=? WHERE entity_key=? AND valid_from=? AND projection_name='metadata'",
                    (raw,digest,value['command']['command_id'],sequence))
        for mutation in ('missing-origin','null-origin','origin-digest','source-sequence','source-command','producer','budget-anchor-domain','budget-deadline'):
            with self.subTest(mutation=mutation):
                value=copy.deepcopy(original)
                if mutation=='missing-origin':
                    del value['invocation_origin']
                elif mutation=='null-origin':
                    value['invocation_origin']=None
                elif mutation=='origin-digest':
                    value['invocation_origin']['budget_digest']='sha256:' + 'f' * 64
                elif mutation=='source-sequence':
                    value['invocation_origin']['source_sequence']='1'
                elif mutation=='source-command':
                    value['invocation_origin']['source_command_id']='command:r128:' + 'f' * 32
                elif mutation=='producer':
                    value['invocation_origin']['producer_owner_generation']=str(int(value['owner_generation'])+1)
                elif mutation=='budget-anchor-domain':
                    offset=value['invocation_budget']['anchor']['boottime_offset']
                    offset['seconds']=str(int(offset['seconds'])+1)
                else:
                    value['invocation_budget']['segment_deadline_lower_ms']=str(int(value['invocation_budget']['segment_deadline_lower_ms'])+1)
                install(value)
                before=image()
                inspected=subprocess.run(source_argv(self,'inspect',intent=source_id),capture_output=True,text=True)
                self.assertNotEqual(inspected.returncode,0)
                self.assertIn('CORRUPT_STORE',inspected.stdout+inspected.stderr)
                self.assertEqual(image(),before)
                install(original)
                restored=subprocess.run(source_argv(self,'inspect',intent=source_id),capture_output=True,text=True)
                self.assertEqual(restored.returncode,0,restored.stdout+restored.stderr)
                self.assertEqual(json.loads(restored.stdout)['data'],result)
