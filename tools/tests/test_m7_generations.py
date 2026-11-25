"""AUTHOR M7 public-writer/real-worker controls. No positive history SQL."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import unittest

import test_declared_expansion as declared
from historical_inputs import historical_executable, independent_pin, provisioned_path
from store_fixtures import database

ROOT = Path(__file__).resolve().parents[2]
PRE_GENERATION_READER_SHA256 = None
GEN = 'workflow-declared-expansion-generations'

SOURCE = '''from pathlib import Path
from flow_sdk import DAG, task, TaskContext

def mark(value):
    with Path(TASK_MARKER).open('a') as stream:
        stream.write(value + '\\n')

@task(codec='file', max_bytes=4096)
def rows(*, context: TaskContext):
    mark('rows')
    output = context.output_file()
    with output.open() as stream:
        stream.write(b'{"key":"a","inputs":{"chunk":{"tag":"text","value":"one"}}}\\n')
    return output

@task
def work(chunk):
    assert chunk == 'one', 'unallocated template must not execute'
    mark('work:' + chunk)
    return chunk

@task(codec='file', max_bytes=4096)
def bridge(values, *, context: TaskContext):
    assert [slot['value'] for slot in values] == ['one']
    mark('bridge')
    output = context.output_file()
    with output.open() as stream:
        stream.write(b'{"key":"c","inputs":{"chunk":{"tag":"text","value":"two"}}}\\n')
    return output

@task
def next_work(chunk):
    assert chunk == 'two', 'unallocated template must not execute'
    mark('next:' + chunk)
    return chunk

@task
def gather(values):
    mark('gather')
    result = [slot['value'] for slot in values]
    assert result == ['two']
    return result

with DAG('native_generations') as workflow:
    producer = rows()
    first = work(chunk=None)
    workflow.keyed_map(first, producer, input_names=['chunk'])
    more = bridge(first.collect())
    second = next_work(chunk=None)
    workflow.keyed_map(second, more, input_names=['chunk'])
    gather(second.collect())

def build_definition(context):
    # Existing raw proposal route, not an SDK/YAML2 opt-in or a second scheduler.
    payload = workflow.definition(context)
    payload['keyed_expansions']['format_version'] = 2
    return payload
'''


class GenerationWorkers(declared.DeclaredExpansion):
    def setUp(self):
        super().setUp()
        def preserve():
            destination = ROOT / 'evidence' / 'worker-fixtures' / (self._testMethodName + '-' + self.root.name)
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copytree(self.root, destination)
        self.addCleanup(preserve)

    def enable_generations(self, generations=True):
        # Matched optional-contract setup on the empty initialized workspace ONLY.
        self.enable_keyed_capabilities(family=True, recovery=True, closed_finalization=True,
            control_join=True, collection_data=True, invocation_budget=True,
            invocation_execution=True, invocation_recovery=True, mapped_recovery=True)
        path = self.workspace / 'format.json'
        header = json.loads(path.read_bytes()[5:])
        header['record_contracts']['required_contracts']['workflow-declared-keyed-expansions'] = 1
        if generations:
            header['record_contracts']['required_contracts'][GEN] = 1
        def encode(value):
            return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()
        header['record_contracts_digest'] = 'sha256:' + hashlib.sha256(encode(header['record_contracts'])).hexdigest()
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM workflows').fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='definition'").fetchone()[0], 0)
            genesis = json.loads(connection.execute('SELECT canonical_body FROM facts WHERE sequence=1').fetchone()[0])
            genesis['record_contracts'] = header['record_contracts']
            genesis['record_contracts_digest'] = header['record_contracts_digest']
            body = encode(genesis)
            connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=1',
                (body, 'sha256:' + hashlib.sha256(body).hexdigest()))
        path.write_bytes(b'lf/2\n' + encode(header))

    def construct_generations(self, source=SOURCE):
        self.enable_generations()
        self.construct(source=source)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM workflows').fetchone()[0], 0)
            definition = json.loads(connection.execute("SELECT canonical_body FROM records WHERE domain='definition'").fetchone()[0])
            self.assertEqual(definition['keyed_expansions']['format_version'], 2)
        self.assertFalse(self.task_marker.exists())

    def test_matched_predecessor_workspace_inspection_refuses_required_gen(self):
        setting = 'RUSTFLOW_DX009_PRE_GENERATION_READER'
        # No exact reader identity has been recovered independently.
        digest = independent_pin('pre-generation reader', PRE_GENERATION_READER_SHA256)
        predecessor = provisioned_path(setting)
        predecessor = historical_executable(predecessor, digest)
        def inspect(executable):
            return subprocess.run([str(executable), 'inspect', '--workspace', str(self.workspace),
                '--profile', str(self.profile), '--candidate-profile', '--intent',
                'command:r128:' + 'e' * 32, '--json'], capture_output=True, text=True, timeout=10)
        self.enable_generations(generations=False)
        old = inspect(predecessor)
        # The empty workspace has no SOURCE command. This named lookup refusal
        # proves workspace compatibility was crossed, not a completed history.
        self.assertEqual(json.loads(old.stdout)['error']['code'], 'SOURCE_COMMAND_NOT_FOUND')
        self.enable_generations()
        old = inspect(predecessor)
        self.assertNotEqual(old.returncode, 0)
        self.assertIn('UNSUPPORTED_STORE_CONTRACT', old.stdout + old.stderr)
        current = inspect(self.flow)
        self.assertEqual(json.loads(current.stdout)['error']['code'], 'SOURCE_COMMAND_NOT_FOUND')
        self.assertFalse(self.task_marker.exists())
        self.passed = True

    def test_metadata_without_policy_is_not_workflow_execution(self):
        self.construct_generations()
        result = self.run_workflow()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('UNSUPPORTED_INVOCATION_BUDGET', result.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM workflows').fetchone()[0], 0)
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 0)
        self.assertFalse(self.task_marker.exists())
        self.passed = True

    def test_policy_null_legacy_invalid_and_unsupported_combinations_publish_no_initial(self):
        self.construct_generations()
        self.declare_invocation_policy(recovery=True)
        valid = self.command['arguments']['invocation_policy'].copy()
        legacy = dict(valid, version=1)
        legacy.pop('recovery')
        cases = [
            (None, {}, 'INVALID_INVOCATION_BUDGET'),
            (legacy, {}, 'UNSUPPORTED_INVOCATION_BUDGET'),
            (dict(valid, recovery='not-supported'), {}, 'UNSUPPORTED_INVOCATION_BUDGET'),
            (dict(valid, maximum_segments='0'), {}, 'INVALID_INVOCATION_BUDGET'),
            # These malformed combinations reach the existing request/partition
            # validators, not the later policy-combination boundary.
            (valid, {'reuse_eligible': False}, 'INVALID_WORKFLOW_REQUEST'),
            (valid, {'partition': None}, 'INVALID_PARTITION_SELECTION'),
            (valid, {'task_partitions': None}, 'INVALID_TASK_PARTITIONS'),
        ]
        original = self.command['arguments'].copy()
        for policy, extra, code in cases:
            with self.subTest(policy=policy, extra=extra):
                self.command['arguments'] = dict(original, invocation_policy=policy, **extra)
                self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
                result = self.run_workflow()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(code, result.stderr)
                with database(self.workspace / 'metadata.sqlite') as connection:
                    self.assertEqual(connection.execute('SELECT count(*) FROM workflows').fetchone()[0], 0)
                    self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 0)
                self.assertFalse(self.task_marker.exists())
        self.passed = True

    def test_ordinary_only_definition2_selection_requires_policy_without_inventing_roles(self):
        self.construct_generations()
        self.command['arguments']['targets'] = [{'task_path': 'rows', 'output_name': None}]
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        missing = self.run_workflow()
        self.assertNotEqual(missing.returncode, 0)
        self.assertIn('UNSUPPORTED_INVOCATION_BUDGET', missing.stderr)
        self.declare_invocation_policy(recovery=True)
        data = json.loads(self.workflow_input.read_text())
        data['task_commands'] = {'rows': 'command:r128:' + format(100, '032x')}
        self.workflow_input.write_text(json.dumps(data))
        process, ready = self.paused('before-explicit-workflow-begin')
        self.assertEqual(ready['state'], 'BEFORE_EXPLICIT_WORKFLOW_BEGIN')
        stdout, stderr = process.communicate('release\n', timeout=20)
        self.assertEqual(process.returncode, 0, stdout + stderr)
        initial = json.loads(stdout)
        self.assertNotIn('declared_expansions', initial)
        self.assertEqual(list(initial['task_commands']), ['rows'])
        self.assertEqual(initial['invocation_budget']['policy'], self.command['arguments']['invocation_policy'])
        self.assertFalse(self.task_marker.exists())
        self.passed = True

    def test_real_two_cohort_workers_cold_inspection_and_replay(self):
        self.construct_generations()
        self.declare_invocation_policy(recovery=True)
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome['execution'], 'SUCCEEDED')
        self.assertEqual(self.task_marker.read_text(), 'rows\nwork:one\nbridge\nnext:two\ngather\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            seals = connection.execute("SELECT canonical_body FROM records WHERE domain='expansion'").fetchall()
            self.assertEqual(len(seals), 2)
            self.assertEqual(sorted(json.loads(raw)['generation']['index'] for raw, in seals), ['0', '1'])
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_COHORT_BOUND'").fetchone()[0], 2)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_COHORT_TEMPLATE_RESERVED'").fetchone()[0], 2)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'").fetchone()[0], 2)
        marker = self.task_marker.read_bytes()
        for mode in ('inspect', 'run'):
            replay = self.run_workflow(mode, interpreter='/nonexistent')
            self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
            self.assertEqual(json.loads(replay.stdout), outcome)
            self.assertEqual(self.task_marker.read_bytes(), marker)
        self.passed = True

    def test_public_native_initial_uses_original_policy2_budget(self):
        self.construct_generations()
        self.declare_invocation_policy(recovery=True)
        data = json.loads(self.workflow_input.read_text())
        data['task_commands'] = {name: 'command:r128:' + format(index, '032x')
            for index, name in enumerate(('bridge', 'gather', 'next_work', 'rows', 'work'), 100)}
        self.workflow_input.write_text(json.dumps(data))
        process, ready = self.paused('before-explicit-workflow-begin')
        self.assertEqual(ready['state'], 'BEFORE_EXPLICIT_WORKFLOW_BEGIN')
        stdout, stderr = process.communicate('release\n', timeout=20)
        self.assertEqual(process.returncode, 0, stdout + stderr)
        initial = json.loads(stdout)
        self.assertEqual(initial['invocation_budget']['policy'], self.command['arguments']['invocation_policy'])
        self.assertEqual(initial['declared_expansions']['format_version'], 2)
        self.assertEqual(len(initial['declared_expansions']['cohorts']), 2)
        self.assertFalse(self.task_marker.exists())
        self.passed = True


class ReconstructedRepeatUse(GenerationWorkers):
    """Lost V61 journey reconstructed from SOURCE, not original-byte equivalence.

    The retained candidate profile has the recorded 200k work / 10s / 64MiB
    limits. Its identity and the current SDK are not the lost V61 bindings.
    enable_generations injects capabilities: this is diagnostic evidence only,
    never public enabled qualification or approval of a held reader proposal.
    """

    profile_path = ROOT / 'profiles/candidates/builder-linux-dx008.json'

    def native_history(self):
        # Archive fresh producer bytes before orchestration opens SQLite. This
        # does not modify or manufacture any positive native history.
        destination = self.root / ('native-history-' + str(len(self.histories)))
        shutil.copytree(self.workspace, destination)
        self.histories.append(destination)
        tables = ('facts', 'records', 'task_completions', 'runtime_admissions',
                  'workflows', 'workflow_tasks', 'launches', 'task_output_slots')
        with database(f'file:{destination}/metadata.sqlite?mode=ro', uri=True) as connection:
            return {table: connection.execute(f'SELECT * FROM {table} ORDER BY 1').fetchall()
                    for table in tables}

    def assert_provenance(self, outcome, command):
        receipts = []
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro', uri=True) as connection:
            for path, task in outcome['tasks'].items():
                if task.get('kind') == 'WORKFLOW_EXPANSION_FAMILY_COMPLETED':
                    self.assertEqual(task['workflow_id'], command['command_id'])
                    self.assertEqual(task['task_path'], path)
                    self.assertEqual(len(task['children']), 1)
                    for child in task['children']:
                        receipt = json.loads(connection.execute(
                            'SELECT body FROM task_completions WHERE command_id=?',
                            (child['command_id'],)).fetchone()[0])
                        self.assertEqual(receipt['committed_sequence'], child['committed_sequence'])
                        self.assertEqual(receipt['request_digest'], child['request_digest'])
                        receipts.append(receipt)
                else:
                    receipts.append(task)
            self.assertEqual(len(receipts), 5)
            for receipt in receipts:
                self.assertEqual(receipt['run_id'], outcome['run']['record_id'])
                admission = json.loads(connection.execute(
                    'SELECT body FROM runtime_admissions WHERE command_id=?',
                    (receipt['command_id'],)).fetchone()[0])
                self.assertEqual(admission['command']['arguments']['workflow_id'], command['command_id'])
                task_path = receipt['command']['arguments']['task_path']
                self.assertEqual(task_path, admission['context']['task_path'])
                self.assertEqual(task_path, admission['binding']['task_path'])
                for field in ('run_id', 'attempt_id', 'segment_id'):
                    self.assertEqual(receipt[field], admission['binding'][field])
                for name, output in receipt['outputs'].items():
                    slot = json.loads(connection.execute(
                        'SELECT body FROM task_output_slots WHERE command_id=? AND output_name=?',
                        (receipt['command_id'], name)).fetchone()[0])
                    self.assertEqual(slot['command_id'], receipt['command_id'])
                    self.assertEqual(slot['output_name'], name)
                    self.assertEqual(slot['presence'], output['presence'])
                    self.assertEqual(slot['result'], output['result'])
                    self.assertEqual(slot['task_path'], task_path)
                    self.assertEqual(slot['committed_sequence'], output['committed_sequence'])
                    for field in ('run_id', 'attempt_id', 'segment_id', 'profile_id',
                                  'incarnation', 'owner_generation'):
                        self.assertEqual(slot[field], receipt[field])
                    for field in ('definition_id', 'environment_id'):
                        self.assertEqual(slot[field], admission['context'][field])
        return {receipt['command_id'] for receipt in receipts}

    def test_two_dependent_workflows_equal_json_preserve_history_and_cold_replay(self):
        self.histories = []
        self.addCleanup(lambda: (self.root / 'observations.json').write_text(
            json.dumps(self.observations, indent=2) + '\n'))
        self.addCleanup(lambda: shutil.copyfile(self.profile, self.root / 'profile.json'))
        (self.root / 'reconstructed-source.py').write_text(SOURCE)
        self.construct_generations()
        self.declare_invocation_policy(recovery=True)
        shutil.copytree(self.workspace, self.root / 'constructed-native')
        commands, outcomes, producers = [], [], []
        first_history = None
        # The retained builder uses 888... for register_task_execution_policy.
        # Neither workflow may reuse a preexisting native command namespace.
        for identity in ('9', 'b'):
            self.command = dict(self.command, command_id='command:r128:' + identity * 32)
            with database(f'file:{self.workspace}/metadata.sqlite?mode=ro', uri=True) as connection:
                occupied = connection.execute(
                    "SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1) OR EXISTS(SELECT 1 FROM facts WHERE entity_id=?1) OR EXISTS(SELECT 1 FROM workflow_tasks WHERE command_id=?1) OR EXISTS(SELECT 1 FROM read_projection_versions WHERE entity_key=?1 OR entity_key=?2)",
                    (self.command['command_id'], 'declared-keyed-role:' + self.command['command_id']),
                ).fetchone()[0]
                self.assertFalse(occupied, 'fixture workflow command already occupied')
            commands.append(self.command)
            self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
            shutil.copyfile(self.workflow_input, self.root / ('workflow-' + identity + '.json'))
            result = self.run_workflow()
            history = self.native_history()
            if first_history is not None:
                for table, rows in first_history.items():
                    self.assertTrue(set(rows).issubset(set(history[table])), table)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            outcome = json.loads(result.stdout)
            self.assertEqual(outcome['execution'], 'SUCCEEDED')
            producers.append(self.assert_provenance(outcome, self.command))
            outcomes.append(outcome)
            if first_history is None:
                first_history = history

        first, second = outcomes
        self.assertNotEqual(first['run']['record_id'], second['run']['record_id'])
        self.assertEqual(first['tasks']['gather']['outputs']['result']['result'],
                         second['tasks']['gather']['outputs']['result']['result'])
        self.assertTrue(producers[0].isdisjoint(producers[1]))
        marker = self.task_marker.read_bytes()
        self.assertEqual(marker, b'rows\nwork:one\nbridge\nnext:two\ngather\n' * 2)
        for command, outcome in zip(commands, outcomes):
            self.command = command
            for mode in ('inspect', 'run'):
                replay = self.run_workflow(mode, interpreter='/nonexistent')
                self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
                self.assertEqual(json.loads(replay.stdout), outcome)
                self.assertEqual(self.task_marker.read_bytes(), marker)
        self.passed = True


def load_tests(loader, tests, pattern):
    # Both classes reuse fixture methods, not inherited test discovery. Keep each
    # directly declared guarantee once, matching this module's existing runner.
    return unittest.TestSuite(
        case(name)
        for case in (GenerationWorkers, ReconstructedRepeatUse)
        for name in case.__dict__ if name.startswith('test_')
    )


if __name__ == '__main__':
    cases = {name: case for case in (GenerationWorkers, ReconstructedRepeatUse)
             for name in case.__dict__ if name.startswith('test_')}
    names = sys.argv[1:] or list(cases)
    suite = unittest.TestSuite(cases[name](name) for name in names)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    raise SystemExit(not result.wasSuccessful())
