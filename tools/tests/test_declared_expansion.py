"""Real workers under Definition-declared native keyed expansion; not task exit."""
import hashlib
import json
import os
from pathlib import Path
import select
import signal
import shutil
import subprocess
import sys
import tempfile
import unittest
import time

import test_collection_data as collection
import test_python_file_workflow as files
from current_cli import build_current_example
from source_journey import PROFILE, source_argv
import test_asset_authoring as asset_authoring
import test_source_finalization_repeat as source_recovery
from historical_inputs import historical_executable, provisioned_path
from store_fixtures import database
from flow_sdk.authoring import _encode_keyed_rows
from test_environment_store import content_id


class DeclaredExpansion(files.FileWorkflow):
    setUpClass = classmethod(collection.CollectionData.setUpClass.__func__)

    def setUp(self):
        if self._testMethodName in {
            'test_exact_keyed_producer_restarts_on_original_plan_after_first_durable_child',
            'test_key_only_discovery_keeps_literal_inputs_on_distinct_children',
            'test_native_stepper_discovers_seals_and_runs_ordered_children_without_controller_calls',
        }:
            # These journeys launch four or five real workers on an
            # unoptimized build. Give the fixture a finite invocation budget
            # without changing task, parser-work, artifact or concurrency limits.
            profile = json.loads(PROFILE.read_bytes())
            del profile['profile_id']
            profile['limits']['invocation_deadline_ms'] = '30000'
            profile['profile_id'] = content_id('profile', profile)
            with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False,
                    dir=os.environ.get('FLOW_NATIVE_TEST_FIXTURE_ROOT', files.ROOT / 'target')) as stream:
                self.profile_path = Path(stream.name)
                self.addCleanup(self.profile_path.unlink)
                json.dump(profile, stream)
        super().setUp()
        self.passed = False

        def preserve():
            if not self.passed:
                destination = files.ROOT / 'target' / ('declared-expansion-failed-' + self.root.name)
                shutil.copytree(self.root, destination)
                print('declared_expansion_failed_evidence=' + str(destination), file=sys.stderr)

        self.addCleanup(preserve)

    def enable_declared(self, mapped_recovery=False):
        # Explicit test-owned matched successor, never a product header migration.
        self.enable_keyed_capabilities(family=True, control_join=True, collection_data=True)
        path = self.workspace / 'format.json'
        header = json.loads(path.read_bytes()[5:])
        header['record_contracts']['required_contracts']['workflow-declared-keyed-expansions'] = 1
        if mapped_recovery:
            header['record_contracts']['required_contracts']['workflow-invocation-mapped-recovery'] = 1

        def encode(value):
            return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()

        header['record_contracts_digest'] = 'sha256:' + hashlib.sha256(encode(header['record_contracts'])).hexdigest()
        with database(self.workspace / 'metadata.sqlite') as connection:
            genesis = json.loads(connection.execute('SELECT canonical_body FROM facts WHERE sequence=1').fetchone()[0])
            genesis['record_contracts'] = header['record_contracts']
            genesis['record_contracts_digest'] = header['record_contracts_digest']
            body = encode(genesis)
            connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=1', (body, 'sha256:' + hashlib.sha256(body).hexdigest()))
        path.write_bytes(b'lf/2\n' + encode(header))

    def construct_declared(self, rows=None, fail=False, source_only=False, transform=None):
        self.enable_declared()
        if rows is None:
            rows = b'{"key":"z","inputs":{"chunk":{"tag":"text","value":"one"}}}\n{"key":"a","inputs":{"chunk":{"tag":"text","value":"two"}}}\n'
        expected = [] if not rows else ['one', 'two']
        source = '''from pathlib import Path
from flow_sdk import DAG, task, TaskContext
def mark(text):
    with Path(TASK_MARKER).open('a') as stream:
        stream.write(text+'\\n')
@task(codec='file', max_bytes=4096)
def rows(*, context: TaskContext):
    mark('rows')
    PRODUCER_FAILURE
    output = context.output_file()
    with output.open() as stream:
        stream.write(ROW_BYTES)
    return output
@task
def work(chunk):
    assert chunk in ('one', 'two'), 'original template must never execute'
    mark('work:'+chunk)
    return chunk
@task
def gather(values):
    mark('gather')
    result = [slot['value'] for slot in values]
    assert result == EXPECTED
    return result
with DAG('declared') as workflow:
    producer = rows()
    template = work(chunk=None)
    workflow.keyed_map(template, producer, input_names=['chunk'])
    gather(template.collect())
'''.replace('ROW_BYTES', repr(rows)).replace('EXPECTED', repr(expected)).replace('PRODUCER_FAILURE', "raise ValueError('definitive producer failure')" if fail else 'pass')
        if transform:
            source = transform(source)
        if source_only:
            self.authoring_source(source)
        else:
            self.construct(source=source)

    def test_native_stepper_discovers_seals_and_runs_ordered_children_without_controller_calls(self):
        self.construct_declared()
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome['execution'], 'SUCCEEDED')
        self.assertEqual(self.task_marker.read_text(), 'rows\nwork:one\nwork:two\ngather\n')
        value = outcome['tasks']['gather']['outputs']['result']['result']['payload']['value']
        self.assertEqual(value, {'tag': 'list', 'items': [{'tag': 'text', 'value': 'one'}, {'tag': 'text', 'value': 'two'}]})
        with database(self.workspace / 'metadata.sqlite') as connection:
            intended = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()[0])
            self.assertIn('declared_expansions', intended)
            roles = intended['declared_expansions']
            self.assertEqual(set(roles['templates']), {'work'})
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_KEYED_EXPANSION_SEALED'").fetchone()[0], 1)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'").fetchone()[0], 2)
        marker = self.task_marker.read_text()
        replay = self.run_workflow()
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout), outcome)
        inspected = self.run_workflow('inspect', interpreter='/nonexistent')
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), outcome)
        self.assertEqual(self.task_marker.read_text(), marker)
        self.passed = True

    def test_key_only_discovery_keeps_literal_inputs_on_distinct_children(self):
        rows = b'{"key":"z","inputs":{}}\n{"key":"a","inputs":{}}\n'
        self.construct_declared(
            rows=rows,
            transform=lambda source: (source
                .replace("input_names=['chunk']", "input_names=[]")
                .replace("work(chunk=None)", "work(chunk='one')")
                .replace("assert result == ['one', 'two']", "assert result == ['one', 'one']")
                .replace("    assert result", "    assert [slot['key'] for slot in values] == ['z', 'a']\n    assert result")),
        )
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome['execution'], 'SUCCEEDED')
        marker = 'rows\nwork:one\nwork:one\ngather\n'
        self.assertEqual(self.task_marker.read_text(), marker)
        with database(self.workspace / 'metadata.sqlite') as connection:
            allocations = [
                json.loads(body)['child'] for (body,) in connection.execute(
                    "SELECT canonical_body FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'"
                )
            ]
        self.assertCountEqual([child['row']['key'] for child in allocations], ['z', 'a'])
        self.assertEqual(len({child['command_id'] for child in allocations}), 2)
        for child in allocations:
            self.assertEqual(
                child['task']['bindings']['chunk'],
                {'kind': 'literal', 'value': {'tag': 'text', 'value': 'one'}},
            )
        replay = self.run_workflow()
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout), outcome)
        self.assertEqual(self.task_marker.read_text(), marker)
        self.passed = True

    def test_observed_empty_seals_without_workers_and_delivers_empty_collection(self):
        self.construct_declared(rows=b'')
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome['execution'], 'SUCCEEDED')
        self.assertEqual(self.task_marker.read_text(), 'rows\ngather\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'").fetchone()[0], 0)
        self.passed = True

    def test_failed_production_does_not_become_an_empty_family(self):
        self.construct_declared(fail=True)
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome['execution'], 'FAILED')
        self.assertEqual(set(outcome['tasks']), {'rows'})
        self.assertEqual(self.task_marker.read_text(), 'rows\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_KEYED_EXPANSION_SEALED'").fetchone()[0], 0)
        self.passed = True

    def test_final_duplicate_key_refuses_before_any_child_allocation(self):
        self.construct_declared(rows=b'{"key":"z","inputs":{"chunk":{"tag":"text","value":"one"}}}\n{"key":"z","inputs":{"chunk":{"tag":"text","value":"two"}}}\n')
        result = self.run_workflow()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('DUPLICATE_EXPANSION_KEY', result.stderr)
        self.assertEqual(self.task_marker.read_text(), 'rows\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'").fetchone()[0], 0)
        self.passed = True

    def test_fresh_standalone_command_cannot_execute_declared_original_before_intention(self):
        self.construct_declared()
        command = dict(self.command, operation='run', command_id='command:r128:' + 'b'*32,
            arguments=dict(self.command['arguments'], task_path='work', input_results={}))
        result = self.task_context(command)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('DECLARED_EXPANSION_TEMPLATE_RESERVED', result.stderr)
        self.assertFalse(self.task_marker.exists())
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 0)
        self.passed = True

    def test_unstarted_template_cancellation_keeps_c_and_never_seals_or_runs_children(self):
        self.construct_declared()
        request = json.loads(self.workflow_input.read_text())
        request['task_path'] = 'work'
        self.workflow_input.write_text(json.dumps(request))
        result = self.run_workflow('cancel-unstarted-continue')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome['execution'], 'FAILED')
        self.assertEqual(set(outcome['canceled_tasks']), {'work'})
        self.assertEqual(set(outcome['tasks']), {'rows'})
        self.assertEqual(outcome['tasks']['rows']['execution'], 'SUCCEEDED')
        self.assertEqual(outcome['blocked_tasks'], ['gather'])
        self.assertEqual(self.task_marker.read_text(), 'rows\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_TASK_CANCELED_UNSTARTED'").fetchone()[0], 1)
            for kind in ('WORKFLOW_KEYED_EXPANSION_SEALED', 'WORKFLOW_EXPANSION_CHILD_ALLOCATED'):
                self.assertEqual(connection.execute('SELECT count(*) FROM facts WHERE kind=?', (kind,)).fetchone()[0], 0)
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 1)
        self.assertFalse(self.source.exists())
        inspected = self.run_workflow('inspect', interpreter='/nonexistent')
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), outcome)
        self.assertEqual(self.task_marker.read_text(), 'rows\n')
        self.passed = True

    def test_matched_handler_predecessor_refuses_declared_contract_without_mutation(self):
        self.construct_declared()
        predecessor = provisioned_path('RUSTFLOW_DX009_PRE_DECLARED_READER', directory=True)
        receipt = json.loads((predecessor / 'receipt.json').read_text())
        self.assertEqual(receipt['product_sha256'], 'c601bee4de1761ded787416074df3a40ff6a759e81201a966e5cd33ea86fad0a')
        self.assertEqual(receipt['binaries']['flow'], 'ab42d2eb84c5e932e36ad3d781039808886939bf31a0d8d37504988b588d17da')
        binary = historical_executable(predecessor / 'flow', receipt['binaries']['flow'])
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = list(connection.iterdump())
        argv = source_argv(self, operation='inspect')
        argv[0] = str(binary)
        refused = subprocess.run(argv, env={'PATH':'/nonexistent','HOME':str(self.root)},
            capture_output=True, text=True, timeout=20)
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn('UNSUPPORTED_STORE_CONTRACT', refused.stdout + refused.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(list(connection.iterdump()), before)
        self.assertFalse(self.task_marker.exists())
        self.passed = True

    def test_public_source_run_activates_declared_map_and_inspects_without_source(self):
        self.construct_declared(source_only=True)
        result = subprocess.run(source_argv(self), capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        envelope = json.loads(result.stdout)
        self.assertEqual(envelope['outcomes']['execution'], 'SUCCEEDED')
        self.assertEqual(self.task_marker.read_text(), 'rows\nwork:one\nwork:two\ngather\n')
        self.source.unlink()
        inspected = subprocess.run(source_argv(self, operation='inspect'), env={'PATH':'/nonexistent','HOME':str(self.root)}, capture_output=True, text=True, timeout=20)
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)['data'], envelope['data'])
        self.assertEqual(self.task_marker.read_text(), 'rows\nwork:one\nwork:two\ngather\n')
        self.passed = True

    def check_source_gone_recovery(self, closed=False, steps=0, metadata=None, keyed_restart=False):
        if keyed_restart:
            # The worker (not the test driver) reads and encodes actual discovery
            # input. Its storage is independent of the immutable accepted output.
            discovered = [("z", {"chunk": "six"}), ("e\u0301", {"chunk": "two"}),
                          ("a", {"chunk": "one"})]
            expected_rows = _encode_keyed_rows(discovered, input_names=["chunk"], max_bytes=4096)
            discovery_path = self.root / "discovery.json"
            discovery_path.write_text(json.dumps(discovered))

            def transform(source):
                return (source.replace('from pathlib import Path', '''from pathlib import Path
import json
from flow_sdk.authoring import _encode_keyed_rows''')
                    .replace('    output = context.output_file()', f'''    rows = json.loads(Path({str(discovery_path)!r}).read_text())
    data = _encode_keyed_rows(rows, input_names=['chunk'], max_bytes=4096)
    output = context.output_file()''', 1)
                    .replace("stream.write(b'')", 'stream.write(data)')
                    .replace("('one', 'two')", "('one', 'six', 'two')")
                    .replace("assert result == []", "assert result == ['one', 'six', 'two']"))

            self.construct_declared(rows=b'', source_only=True, transform=transform)
        else:
            self.construct_declared(source_only=True)
        marker = 'rows\nwork:one\nwork:six\nwork:two\ngather\n' if keyed_restart else 'rows\nwork:one\nwork:two\ngather\n'
        child_count = 3 if keyed_restart else 2
        source_recovery.SourceFinalizationRepeat.enable_source_recovery(self, invocation=True, successor=True)
        self.enable_declared(mapped_recovery=True)
        prepared = os.environ.get('COLLECTION_PREPARED_BINARIES')
        # The explicitly provisioned collection fixture still has no build fallback.
        driver = (Path(prepared) / 'examples/source_finalization' if prepared is not None else
                  build_current_example(files.ROOT, 'flow-runtime', 'source_finalization'))
        with database(self.workspace / 'metadata.sqlite') as connection:
            workspace, incarnation, profile = connection.execute(
                'SELECT workspace_id,incarnation,profile_id FROM workspace_header').fetchone()
        command = dict(schema_version=1, command_id='command:r128:' + 'b'*32,
            workspace=workspace, operation='run_source', profile_id=profile,
            expected_incarnation=incarnation, trust_grants=[], arguments=dict(
                source=str(self.source), interpreter=sys.executable, cwd=str(self.root), trust_project=True,
                invocation_policy=dict(version=2, clock_kind='LINUX_BOOTTIME_TIME_NAMESPACE_CS:2',
                    recovery='QUIESCENT_NEVER_ADMITTED:1', maximum_segments='3',
                    overall_deadline_ms='60000' if keyed_restart else '30000',
                    segment_deadline_ms='25000' if keyed_restart else '9000')))
        request = self.root / 'recovery-request.json'
        request.write_text(json.dumps(command))
        argv = [str(driver), str(self.workspace), str(self.profile), str(request)]
        stderr_path = self.root / 'declared-recovery.stderr'
        with stderr_path.open('w+') as stderr:
            process = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stderr)
            try:
                def receive():
                    deadline = time.monotonic() + (30 if keyed_restart else 20)
                    line = bytearray()
                    maximum = int(json.loads(self.profile.read_text())['limits']['metadata_document_bytes']) + 4096
                    while not line.endswith(b'\n'):
                        remaining = deadline - time.monotonic()
                        self.assertGreater(remaining, 0, 'partial recovery frame timeout')
                        ready, _, _ = select.select([process.stdout], [], [], remaining)
                        self.assertTrue(ready, 'recovery frame timeout')
                        part = os.read(process.stdout.fileno(), 4096)
                        self.assertTrue(part, stderr_path.read_text())
                        line.extend(part)
                        self.assertLessEqual(len(line), maximum)
                    return json.loads(line)
                self.assertEqual(receive()['state'], 'OPENED')
                action = 'children' if closed else {0:'workflow-intent', 1:'step-one', 2:'step-two', 3:'step-three'}[steps]
                if metadata is not None:
                    self.assertIn(metadata, ('discovery', 'seal'))
                    action = 'declared-' + metadata
                process.stdin.write((action + '\n').encode())
                process.stdin.flush()
                pending = receive()
                self.assertIn('result', pending, pending)
                if keyed_restart:
                    self.assertEqual(pending['result']['state'], 'WORKFLOW_STEPPED_PARENT_PENDING')
                    self.assertEqual(pending['result']['steps'], 2)
                process.kill()
                process.wait(timeout=5)
                self.assertEqual(process.returncode, -signal.SIGKILL)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)
                process.stdin.close()
                process.stdout.close()
        db = self.workspace / 'metadata.sqlite'
        def image():
            with database(db) as connection:
                return list(connection.iterdump())
        with database(db) as connection:
            intended_raw = connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()[0]
            intended = json.loads(intended_raw)
            original_budget = intended['invocation_budget']
            roles = intended['declared_expansions']
            role_indexes = connection.execute("SELECT * FROM read_projection_versions WHERE entity_key LIKE 'declared-keyed-role:%' ORDER BY rowid").fetchall()
            original_dynamic = connection.execute("SELECT * FROM facts WHERE kind IN ('KEYED_DISCOVERY_PUBLISHED','WORKFLOW_KEYED_EXPANSION_SEALED','WORKFLOW_EXPANSION_CHILD_ALLOCATED') ORDER BY sequence").fetchall()
            original_members = connection.execute("SELECT * FROM facts WHERE kind='SOURCE_INVOCATION_MEMBER' ORDER BY sequence").fetchall()
            original_construction = connection.execute('SELECT * FROM constructions ORDER BY rowid').fetchall()
            preserved_completions = connection.execute('SELECT * FROM task_completions ORDER BY rowid').fetchall()
            if keyed_restart:
                self.assertEqual(len(preserved_completions), 2)
                self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 2)
                self.assertEqual(self.task_marker.read_text(), 'rows\nwork:one\n')
                self.assertEqual([fact[4] for fact in original_dynamic], [
                    'KEYED_DISCOVERY_PUBLISHED', 'WORKFLOW_KEYED_EXPANSION_SEALED',
                    'WORKFLOW_EXPANSION_CHILD_ALLOCATED'])
            if metadata is not None:
                self.assertEqual(len(preserved_completions), 1)
                for kind, count in [('KEYED_DISCOVERY_PUBLISHED',1), ('WORKFLOW_KEYED_EXPANSION_SEALED',int(metadata == 'seal')), ('WORKFLOW_EXPANSION_CHILD_ALLOCATED',0), ('WORKFLOW_INVOCATION_SEGMENT_ACQUIRED',0)]:
                    self.assertEqual(connection.execute('SELECT count(*) FROM facts WHERE kind=?', (kind,)).fetchone()[0], count, kind)
        self.source.unlink()
        before = image()
        if keyed_restart:
            seal = self.read_keyed_restart_seal(command, roles)
            self.assertEqual(seal['record']['payload']['templates'][0]['candidate_count'], '3')
            blob = self.blob()
            accepted = blob.read_bytes()
            self.assertEqual(accepted, expected_rows)
            changed = [(key, {"chunk": "new"}) if key == "z" else (key, inputs)
                       for key, inputs in reversed(discovered)]
            discovery_path.write_text(json.dumps(changed))
            changed_bytes = _encode_keyed_rows(changed, input_names=["chunk"], max_bytes=4096)
            self.assertNotEqual(changed_bytes, accepted)
            self.assertEqual(_encode_keyed_rows(reversed(discovered), input_names=["chunk"],
                                               max_bytes=4096), accepted)
            # Same key set and valid rows are not a replacement for the pinned
            # blob, whether only the transport order or a binding changes.
            reversed_bytes = b''.join(reversed(accepted.splitlines(keepends=True)))
            try:
                for alternate in (reversed_bytes, changed_bytes):
                    self.assertNotEqual(alternate, accepted)
                    self.assertEqual(len(alternate), len(accepted))
                    blob.write_bytes(alternate)
                    self.read_keyed_restart_seal(command, roles, error='CORRUPT_ARTIFACT')
                    self.assertEqual(image(), before)
            finally:
                blob.write_bytes(accepted)
            self.assertEqual(self.read_keyed_restart_seal(command, roles), seal)
        refused = subprocess.run(argv, input='', capture_output=True, text=True, timeout=20)
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn('SOURCE_RECOVERY_REQUIRED' if closed else 'WORKFLOW_RECOVERY_REQUIRED', refused.stderr)
        self.assertEqual(image(), before)
        mode = 'recover' if closed else 'recover-source'
        recovered = subprocess.run([*argv, mode], capture_output=True, text=True, timeout=30)
        self.assertEqual(recovered.returncode, 0, recovered.stdout + recovered.stderr)
        result = json.loads(recovered.stdout)['result']
        self.assertEqual(result['workflow']['execution'], 'SUCCEEDED')
        self.assertEqual(result['recovery']['kind'], 'SOURCE_FINALIZATION_ONLY:1' if closed else 'SOURCE_WORKFLOW_SUCCESSOR:1')
        self.assertEqual(self.task_marker.read_text(), marker)
        with database(db) as connection:
            self.assertEqual(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()[0], intended_raw)
            self.assertEqual(connection.execute("SELECT * FROM facts WHERE kind='SOURCE_INVOCATION_MEMBER' ORDER BY sequence").fetchall(), original_members)
            self.assertEqual(connection.execute('SELECT * FROM constructions ORDER BY rowid').fetchall(), original_construction)
            self.assertEqual(connection.execute("SELECT * FROM read_projection_versions WHERE entity_key LIKE 'declared-keyed-role:%' ORDER BY rowid").fetchall(), role_indexes)
            for fact in original_dynamic:
                self.assertIn(fact, connection.execute("SELECT * FROM facts WHERE kind IN ('KEYED_DISCOVERY_PUBLISHED','WORKFLOW_KEYED_EXPANSION_SEALED','WORKFLOW_EXPANSION_CHILD_ALLOCATED') ORDER BY sequence").fetchall())
            for completion in preserved_completions:
                self.assertIn(completion, connection.execute('SELECT * FROM task_completions ORDER BY rowid').fetchall())
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_KEYED_EXPANSION_SEALED'").fetchone()[0], 1)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'").fetchone()[0], child_count)
            segments = connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'").fetchall()
            self.assertEqual(len(segments), 0 if closed else 1)
            if segments:
                segment = json.loads(segments[0][0])
                self.assertEqual(segment['segment_index'], '2')
                self.assertEqual(segment['source_scope']['invocation_origin'], intended['invocation_origin'])
                self.assertLessEqual(int(segment['deadline_lower_ms']), int(original_budget['deadline_lower_ms']))
            self.assertEqual(connection.execute("SELECT entity_id FROM facts WHERE kind='KEYED_DISCOVERY_PUBLISHED'").fetchone()[0], roles['templates']['work']['discovery_intent'])
            self.assertEqual(connection.execute("SELECT entity_id FROM facts WHERE kind='WORKFLOW_KEYED_EXPANSION_SEALED'").fetchone()[0], roles['seal_intent'])
            if keyed_restart:
                self.check_keyed_restart_receipts(connection, seal, result['workflow'])
        if keyed_restart:
            self.assertEqual(self.read_keyed_restart_seal(command, roles), seal)
            self.assertEqual(blob.read_bytes(), accepted)
        after = image()
        inspected = subprocess.run(source_argv(self, operation='inspect'),
            env={'PATH':'/nonexistent','HOME':str(self.root)}, capture_output=True, text=True, timeout=20)
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)['data'], result)
        # A completed parent replays through metadata finalization, not by
        # requesting another execution successor (which correctly refuses it).
        replay = subprocess.run([*argv, 'recover'], env={'PATH':'/nonexistent','HOME':str(self.root)}, capture_output=True, text=True, timeout=20)
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)['result'], result)
        self.assertEqual(image(), after)
        self.assertEqual(self.task_marker.read_text(), marker)
        self.passed = True

    def read_keyed_restart_seal(self, command, roles, error=None):
        request = self.root / 'keyed-restart-read.json'
        request.write_text(json.dumps(dict(command=command, interpreter='/nonexistent',
            task_path='work', discovery_inputs=['chunk'], seal_intent=roles['seal_intent'],
            discovery_intent=roles['templates']['work']['discovery_intent'])))
        result = subprocess.run([str(self.workflow_driver), 'read-expansion-seal',
            str(self.workspace), str(self.profile), str(request)], capture_output=True, text=True, timeout=20)
        if error:
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(error, result.stderr)
            return None
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def check_keyed_restart_receipts(self, connection, seal, workflow):
        family = workflow['tasks']['work']
        self.assertEqual(family['seal_id'], seal['record']['record_id'])
        self.assertEqual(family['execution'], 'SUCCEEDED')
        children = [json.loads(body)['child'] for (body,) in connection.execute(
            "SELECT canonical_body FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED' ORDER BY sequence")]
        attempts = {
            command: (json.loads(admission), json.loads(receipt))
            for command, admission, receipt in connection.execute(
                "SELECT a.command_id,a.body,c.body FROM runtime_admissions a "
                "JOIN task_completions c USING (command_id) WHERE a.state='TERMINAL'")
        }
        for table in ('runtime_admissions', 'runtime_workers', 'task_completions'):
            self.assertEqual(connection.execute(f'SELECT count(*) FROM {table}').fetchone()[0], 5)
        self.assertEqual(len(attempts), 5)  # producer + 3 mapped children + collect
        self.assertEqual(len({a['binding']['attempt_id'] for a, _ in attempts.values()}), 5)
        self.assertEqual(len({child['task']['path'] for child in children}), len(children))
        self.assertEqual(len(family['children']), len(children))
        slots = family['outputs']['result']['collection']
        self.assertEqual(len(slots), len(children))
        template_id = seal['record']['payload']['templates'][0]['template_contract_id']
        for ordinal, (key, canonical_key, value) in enumerate([
                ('a', 'a', 'one'), ('z', 'z', 'six'), ('e\u0301', 'é', 'two')]):
            child = children[ordinal]
            reference = family['children'][ordinal]
            command = child['command_id']
            self.assertEqual(child['seal_id'], family['seal_id'])
            self.assertEqual(child['ordinal'], str(ordinal))
            self.assertEqual(reference['ordinal'], str(ordinal))
            self.assertEqual(reference['key'], key)
            self.assertEqual(reference['command_id'], command)
            admission, receipt = attempts[command]
            tagged = {'tag': 'text', 'value': value}
            fingerprint = content_id('fingerprint', dict(template_contract_id=template_id, key=canonical_key))
            self.assertEqual(child['row']['key'], key)
            self.assertEqual(child['task']['path'], 'work.__map_' + fingerprint.rsplit(':', 1)[1])
            self.assertEqual(child['task']['bindings']['chunk']['value'], tagged)
            self.assertEqual(admission['binding']['task_path'], child['task']['path'])
            self.assertEqual(admission['binding']['attempt_id'], receipt['attempt_id'])
            self.assertEqual(receipt['run_id'], workflow['run']['record_id'])
            self.assertEqual(receipt['execution'], 'SUCCEEDED')
            self.assertEqual(reference['committed_sequence'], receipt['committed_sequence'])
            result = receipt['outputs']['result']['result']
            self.assertEqual(result['payload']['value'], tagged)
            self.assertEqual(slots[ordinal], dict(ordinal=str(ordinal), key=key, command_id=command,
                                                  presence='PRESENT', result_id=result['record_id']))

    def test_exact_keyed_producer_restarts_on_original_plan_after_first_durable_child(self):
        self.check_source_gone_recovery(steps=2, keyed_restart=True)

    def test_source_gone_successor_preserves_declared_roles_and_runs_original_family(self):
        self.check_source_gone_recovery()

    def test_source_gone_closed_family_finalizes_without_new_segment_or_rerun(self):
        self.check_source_gone_recovery(closed=True)

    def test_source_gone_after_producer_recovers_without_repeating_production(self):
        self.check_source_gone_recovery(steps=1)

    def test_source_gone_after_first_child_preserves_seal_and_allocated_identity(self):
        self.check_source_gone_recovery(steps=2)

    def test_source_gone_after_both_children_preserves_immutable_child_results(self):
        self.check_source_gone_recovery(steps=3)

    def test_source_gone_after_discovery_reuses_original_unsealed_metadata(self):
        self.check_source_gone_recovery(metadata='discovery')

    def test_source_gone_after_seal_allocates_children_only_under_explicit_successor(self):
        self.check_source_gone_recovery(metadata='seal')

    def construct_two_families(self, fail_second=False, duplicate_second=False):
        rows = b'{"key":"z","inputs":{"chunk":{"tag":"text","value":"one"}}}\n{"key":"a","inputs":{"chunk":{"tag":"text","value":"two"}}}\n'
        if duplicate_second:
            rows = rows.replace(b'"key":"a"', b'"key":"z"')
        extra = '''@task(codec='file', max_bytes=4096)
def zz_rows(*, context: TaskContext):
    mark('zz_rows')
    SECOND_FAILURE
    output = context.output_file()
    with output.open() as stream:
        stream.write(SECOND_ROWS)
    return output
@task
def zz_work(chunk):
    assert chunk in ('one', 'two')
    mark('zz_work:'+chunk)
    return chunk
'''.replace('SECOND_FAILURE', "raise ValueError('late family failed')" if fail_second else 'pass').replace('SECOND_ROWS', repr(rows))

        def transform(source):
            return source.replace("with DAG('declared')", extra + "\nwith DAG('declared')").replace('    gather(template.collect())', '''    gather(template.collect())
    second_producer = zz_rows()
    second_template = zz_work(chunk=None)
    workflow.keyed_map(second_template, second_producer, input_names=['chunk'])
    gather(second_template.collect())''')

        self.construct_declared(transform=transform)

    def test_later_family_failure_blocks_the_whole_unsealed_batch_without_phantom_receipts(self):
        self.construct_two_families(fail_second=True)
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome['execution'], 'FAILED')
        self.assertEqual(set(outcome['tasks']), {'rows', 'zz_rows'})
        self.assertEqual(sorted(self.task_marker.read_text().splitlines()), ['rows', 'zz_rows'])
        with database(self.workspace / 'metadata.sqlite') as connection:
            for kind in ('KEYED_DISCOVERY_PUBLISHED', 'WORKFLOW_KEYED_EXPANSION_SEALED', 'WORKFLOW_EXPANSION_CHILD_ALLOCATED'):
                self.assertEqual(connection.execute('SELECT count(*) FROM facts WHERE kind=?', (kind,)).fetchone()[0], 0)
        self.passed = True

    def test_late_family_duplicate_cannot_leave_a_sealed_or_executable_prefix(self):
        self.construct_two_families(duplicate_second=True)
        result = self.run_workflow()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('DUPLICATE_EXPANSION_KEY', result.stderr)
        self.assertEqual(sorted(self.task_marker.read_text().splitlines()), ['rows', 'zz_rows'])
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='KEYED_DISCOVERY_PUBLISHED'").fetchone()[0], 1)
            for kind in ('WORKFLOW_KEYED_EXPANSION_SEALED', 'WORKFLOW_EXPANSION_CHILD_ALLOCATED'):
                self.assertEqual(connection.execute('SELECT count(*) FROM facts WHERE kind=?', (kind,)).fetchone()[0], 0)
        self.passed = True

    def test_public_prepared_yaml_runs_the_same_native_declared_family_after_inputs_are_removed(self):
        self.construct_declared(source_only=True)
        original = self.source
        # A small ordinary worker module fits this existing profile's 4096-byte
        # SOURCE archive budget. Do not raise it to include unrelated diagnostics.
        module = '''from flow_sdk import task, TaskContext
@task(codec='file', max_bytes=4096)
def rows(*, context: TaskContext):
    output = context.output_file()
    with output.open() as stream:
        stream.write(b'{"key":"z","inputs":{"chunk":{"tag":"text","value":"one"}}}\\n{"key":"a","inputs":{"chunk":{"tag":"text","value":"two"}}}\\n')
    return output
@task
def work(chunk):
    return chunk
@task
def gather(values):
    return [slot['value'] for slot in values]
'''
        manifest, modules = asset_authoring.AssetAuthoring.prepare_yaml(self, '''schema_version: 1
dag_id: declared_yaml
producers:
  rows:
    callable: tasks.rows
  work:
    callable: tasks.work
    inputs:
      chunk: {literal: null}
  gather:
    callable: tasks.gather
    inputs:
      values: {task: work, output: result, collection: true}
keyed_expansions:
  format_version: 1
  templates:
    - task_path: work
      producer: {task_path: rows, output_name: result}
      input_names: [chunk]
''', {'tasks': module})
        original.unlink()
        manifest.unlink()
        for path in modules:
            path.unlink()
        argv = source_argv(self) + ['--prepared-project']
        result = subprocess.run(argv, capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        envelope = json.loads(result.stdout)
        self.assertEqual(envelope['outcomes']['execution'], 'SUCCEEDED')
        tasks = envelope['data']['workflow']['tasks']
        self.assertEqual(len(tasks['work']['children']), 2)
        self.assertEqual(tasks['gather']['outputs']['result']['result']['payload']['value'], {'tag':'list','items':[{'tag':'text','value':'one'},{'tag':'text','value':'two'}]})
        self.source.unlink()
        inspected = subprocess.run(source_argv(self, operation='inspect'), env={'PATH':'/nonexistent','HOME':str(self.root)}, capture_output=True, text=True, timeout=20)
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)['data'], envelope['data'])
        self.passed = True


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(DeclaredExpansion(name) for name in sorted(DeclaredExpansion.__dict__) if name.startswith('test_'))
