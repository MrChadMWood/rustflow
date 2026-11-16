"""One native finite scalar DAG invocation, including a network-denied test host."""
import json
import hashlib
import os
from pathlib import Path
import select
import socket
import subprocess
import sys
import unittest
import test_trusted_builder as fixtures
from reader_fixtures import owned_reader
from store_fixtures import database

ROOT=Path(__file__).resolve().parents[2]
PROFILE=ROOT/'profiles/candidates/builder-linux.json'


class PythonWorkflow(unittest.TestCase):
    setUp=fixtures.TrustedBuilder.setUp
    builder_source=fixtures.TrustedBuilder.builder_source
    authoring_source=fixtures.TrustedBuilder.authoring_source
    call=fixtures.TrustedBuilder.call

    def argv(self,mode,trust=True):
        return getattr(self,'network_prefix',[])+fixtures.TrustedBuilder.argv(self,mode,trust)

    @classmethod
    def setUpClass(cls):
        fixtures.TrustedBuilder.setUpClass.__func__(cls)
        result=subprocess.run(['cargo','build','--locked','--offline','-p','flow-runtime','--example','python_workflow'],cwd=ROOT,
            env=dict(os.environ,CARGO_HOME=str(ROOT/'.cargo-home')),capture_output=True,text=True)
        if result.returncode:raise AssertionError(result.stderr)
        cls.workflow_driver=ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'debug/examples/python_workflow'

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_WORKFLOW_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump({'scope':'NATIVE_SCALAR_DAG_CANDIDATE','observations':cls.observations},stream,indent=2);stream.write('\n')

    def construct(self,failed=False,control=False,source=None):
        self.authoring_source(source if source is not None else '''from pathlib import Path
from flow_sdk import DAG,task
@task
def produce():
    Path(TASK_MARKER).open('a').write('produce\\n')
    return '''+('object()' if failed else '7')+'''
@task
def consume(value):
    Path(TASK_MARKER).open('a').write('consume:'+str(value)+'\\n')
    return value+1
with DAG('native') as workflow:
    consume(produce())
''')
        if control:
            text=self.source.read_text().replace('def consume(value):','def consume():').replace("'consume:'+str(value)+'\\n'","'consume:control\\n'").replace('return value+1','return 8').replace('consume(produce())','first=produce()\n    second=consume()\n    first >> second')
            self.source.write_text(text)
        result=self.call();self.assertEqual(result.returncode,0,result.stderr);receipt=json.loads(result.stdout)['receipt']
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            workspace,incarnation=connection.execute('SELECT workspace_id,incarnation FROM workspace_header').fetchone()
        self.command={'schema_version':1,'command_id':'command:r128:'+'9'*32,'workspace':workspace,'operation':'run_workflow',
            'arguments':{'construction_id':receipt['intent_id'],'construction_request_digest':receipt['request_digest']},
            'profile_id':json.loads(self.profile.read_text())['profile_id'],'trust_grants':[],'expected_incarnation':incarnation}
        self.source.unlink();self.workflow_input=self.root/'workflow.json'
        self.workflow_input.write_text(json.dumps({'command':self.command,'interpreter':sys.executable}))

    def run_workflow(self,mode='run',interpreter=None):
        if interpreter:self.workflow_input.write_text(json.dumps({'command':self.command,'interpreter':interpreter}))
        result=subprocess.run(getattr(self,'network_prefix',[])+[str(self.workflow_driver),mode,str(self.workspace),str(self.profile),str(self.workflow_input)],
            env={'PATH':'/nonexistent','HOME':str(self.root)} if mode=='inspect' else None,capture_output=True,text=True,timeout=20)
        self.observations.append({'case':self.id(),'mode':mode,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result

    def paused(self,mode):
        process=subprocess.Popen([str(self.workflow_driver),mode,str(self.workspace),str(PROFILE),str(self.workflow_input)],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        def cleanup():
            if process.poll() is None:process.kill()
            process.communicate(timeout=10)
        self.addCleanup(cleanup);self.assertTrue(select.select([process.stdout],[],[],15)[0])
        line=process.stdout.readline();self.assertTrue(line,process.stderr.read() if process.poll() is not None else 'missing boundary')
        return process,json.loads(line)

    def test_one_native_invocation_commits_two_tasks_in_one_run_and_plan(self):
        self.construct();result=self.run_workflow();self.assertEqual(result.returncode,0,result.stderr);receipt=json.loads(result.stdout)
        self.assertEqual(receipt['execution'],'SUCCEEDED');self.assertEqual(receipt['required_outputs'],'COMPLETE')
        self.assertEqual(receipt['tasks']['consume']['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'8'})
        self.assertEqual(self.task_marker.read_text(),'produce\nconsume:7\n')
        tasks=list(receipt['tasks'].values());self.assertEqual({task['run_id'] for task in tasks},{receipt['run']['record_id']})
        self.assertNotEqual(tasks[0]['process_receipt']['process'],tasks[1]['process_receipt']['process'])
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='run'").fetchone()[0],1)
            admissions=[json.loads(row[0]) for row in connection.execute('SELECT body FROM runtime_admissions')]
        self.assertEqual({row['plan']['record_id'] for row in admissions},{receipt['plan']['record_id']})
        inspected=self.run_workflow('inspect',interpreter='/nonexistent');self.assertEqual(inspected.returncode,0,inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout),receipt)

    def test_unstarted_cancellation_is_durable_and_fences_task_admission(self):
        self.construct(source="""from pathlib import Path
from flow_sdk import DAG, task
@task
def alpha():
    return 1
@task
def zeta():
    Path(TASK_MARKER).write_text('must not run')
    return 7
with DAG('cancel') as workflow:
    alpha()
    zeta()
""")
        payload = json.loads(self.workflow_input.read_text())
        payload['task_path'] = 'zeta'
        self.workflow_input.write_text(json.dumps(payload))
        result = self.run_workflow('cancel-unstarted')
        self.assertEqual(result.returncode, 0, result.stderr)
        data = json.loads(result.stdout)
        self.assertEqual(data['cancellation'], data['replay'])
        self.assertEqual(data['cancellation'], data['read'])
        self.assertEqual(data['cancellation']['state'], 'CANCELED')
        self.assertEqual(data['cancellation']['reason'], 'NEVER_ADMITTED')
        self.assertEqual(data['cancellation']['task_path'], 'zeta')
        self.assertEqual(data['admission']['attempts'][0]['path'], 'zeta')
        self.assertEqual(data['stale_owner_error'], 'STALE_OWNER')
        self.assertEqual(data['admission']['attempts'][0]['error'], 'WORKFLOW_TASK_CANCELED')
        self.assertFalse(self.task_marker.exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro', uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 0)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_TASK_CANCELED_UNSTARTED'").fetchone()[0], 1)
        payload['interpreter'] = '/nonexistent'
        self.workflow_input.write_text(json.dumps(payload))
        inspected = self.run_workflow('read-cancellation')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), data['cancellation'])
        self.assertFalse(self.task_marker.exists())
        self._assert_cancellation_corruption_refuses(data['cancellation'])

    def _assert_cancellation_corruption_refuses(self, cancellation):
        command_id = cancellation['intent_id']
        sequence = int(cancellation['committed_sequence'])
        tables = ('workspace_header', 'facts', 'intents', 'runtime_admissions', 'task_completions',
                  'read_projection_versions', 'records', 'launches')
        metadata_cap = int(json.loads(self.profile.read_text())['limits']['metadata_document_bytes'])
        with database(self.workspace / 'metadata.sqlite') as connection:
            fact = connection.execute(
                'SELECT kind,canonical_body,body_digest FROM facts WHERE sequence=?',
                (sequence,),
            ).fetchone()
            intent = connection.execute(
                'SELECT operation,receipt_body,receipt_digest,request_digest FROM intents WHERE intent_id=?',
                (command_id,),
            ).fetchone()
            full_intent = connection.execute('SELECT * FROM intents WHERE intent_id=?', (command_id,)).fetchone()
        damages = [
            ('missing-fact', "UPDATE facts SET kind='BROKEN_CANCEL' WHERE sequence=?", (sequence,)),
            ('missing-intent', 'DELETE FROM intents WHERE intent_id=?', (command_id,)),
            ('receipt-digest', 'UPDATE intents SET receipt_digest=? WHERE intent_id=?', ('sha256:' + '0' * 64, command_id)),
            ('unknown-operation', 'UPDATE intents SET operation=? WHERE intent_id=?', ('cancel_unstarted_workflow_task_unknown', command_id)),
            ('oversized-operation', 'UPDATE intents SET operation=? WHERE intent_id=?', ('x' * (metadata_cap + 1), command_id)),
            ('surviving-admission-fact', "INSERT INTO facts SELECT ?1,incarnation,owner_generation,entity_id,'TASK_ADMITTED',canonical_body,body_digest,causal_sequence,wall_utc FROM facts WHERE sequence=?2", (sequence + 1, sequence)),
            ('surviving-completion-fact', "INSERT INTO facts SELECT ?1,incarnation,owner_generation,entity_id,'TASK_COMPLETED',canonical_body,body_digest,causal_sequence,wall_utc FROM facts WHERE sequence=?2", (sequence + 1, sequence)),
            ('duplicate-cancellation', 'INSERT INTO facts SELECT ?1,incarnation,owner_generation,entity_id,kind,canonical_body,body_digest,causal_sequence,wall_utc FROM facts WHERE sequence=?2', (sequence + 1, sequence)),
        ]
        substitutions = {
            'run': {'run_id': 'run:r128:' + 'f' * 32},
            'workflow': {'workflow_id': 'command:r128:' + 'f' * 32},
            'task': {'task_path': 'alpha'},
            'definition': {'definition_id': 'definition:sha256:' + 'f' * 64},
            'incarnation': {'incarnation': 'incarnation:r128:' + 'f' * 32},
            'owner': {'owner_generation': str(int(cancellation['owner_generation']) + 1)},
            'invocation-sequence': {'invocation_sequence': str(int(cancellation['invocation_sequence']) - 1)},
            'committed-sequence': {'committed_sequence': str(sequence + 1)},
        }
        joint_copies = {}
        for name, changes in substitutions.items():
            changed = dict(cancellation, **changes)
            request = {key: changed[key] for key in (
                'workflow_id', 'task_path', 'definition_id', 'run_id',
                'invocation_sequence', 'profile_id', 'incarnation', 'owner_generation',
            )}
            request.update(operation='cancel_unstarted_workflow_task', command_id=command_id)
            request_bytes = json.dumps(request, sort_keys=True, separators=(',', ':')).encode()
            changed['request_digest'] = 'sha256:' + hashlib.sha256(request_bytes).hexdigest()
            encoded = json.dumps(changed, sort_keys=True, separators=(',', ':')).encode()
            digest = 'sha256:' + hashlib.sha256(encoded).hexdigest()
            case = 'bound-' + name
            joint_copies[case] = (encoded, digest, changed['request_digest'])
            damages.append((case, 'UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?', (encoded, digest, sequence)))
        for name, statement, parameters in damages:
            with self.subTest(damage=name):
                try:
                    with database(self.workspace / 'metadata.sqlite') as connection:
                        connection.execute(statement, parameters)
                        if name in joint_copies:
                            connection.execute('UPDATE intents SET receipt_body=?,receipt_digest=?,request_digest=? WHERE intent_id=?', (*joint_copies[name], command_id))
                        before = {table: connection.execute(f'SELECT * FROM {table} ORDER BY 1').fetchall() for table in tables}
                    result = self.run_workflow('read-cancellation')
                    self.assertNotEqual(result.returncode, 0)
                    # Native Snapshot opening enforces SQLite's document/row
                    # ceiling before the bounded semantic operation comparison.
                    expected = 'RESOURCE_LIMIT' if name == 'oversized-operation' else 'CORRUPT_STORE'
                    self.assertEqual(result.stderr.strip(), expected)
                    with database(self.workspace / 'metadata.sqlite') as connection:
                        after = {table: connection.execute(f'SELECT * FROM {table} ORDER BY 1').fetchall() for table in tables}
                    self.assertEqual(after, before)
                    self.assertFalse(self.task_marker.exists())
                    self.observations.append({'case':self.id(),'damage':name,'expected':expected,
                        'metadata_cap':metadata_cap,'operation_bytes':len(parameters[0].encode()) if name in ('unknown-operation','oversized-operation') else None,
                        'native_state_unchanged':True})
                finally:
                    with database(self.workspace / 'metadata.sqlite') as connection:
                        connection.execute('DELETE FROM facts WHERE sequence=?', (sequence + 1,))
                        connection.execute('UPDATE facts SET kind=?,canonical_body=?,body_digest=? WHERE sequence=?', (*fact, sequence))
                        restored = connection.execute('UPDATE intents SET operation=?,receipt_body=?,receipt_digest=?,request_digest=? WHERE intent_id=?', (*intent, command_id))
                        if restored.rowcount == 0:
                            connection.execute('INSERT INTO intents VALUES(?,?,?,?,?,?,?)', full_intent)
                restored = self.run_workflow('read-cancellation')
                self.assertEqual(restored.returncode, 0, restored.stderr)
                self.assertEqual(json.loads(restored.stdout), cancellation)
                self.assertFalse(self.task_marker.exists())
        # Same-owner writer replay/admission refusal was exercised before damage.
        # A new ordinary writer must NOT bypass unfinished-workflow recovery just
        # to reach cancellation replay; passive restoration remains exact above.
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro', uri=True) as connection:
            before = {table: connection.execute(f'SELECT * FROM {table} ORDER BY 1').fetchall() for table in tables}
        reopened = self.run_workflow('cancel-unstarted')
        self.assertNotEqual(reopened.returncode, 0)
        self.assertEqual(reopened.stderr.strip(), 'WORKFLOW_RECOVERY_REQUIRED')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro', uri=True) as connection:
            self.assertEqual({table: connection.execute(f'SELECT * FROM {table} ORDER BY 1').fetchall() for table in tables}, before)
        self.assertFalse(self.task_marker.exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro', uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 0)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_TASK_CANCELED_UNSTARTED'").fetchone()[0], 1)

    def test_cancellation_required_reader_fence_does_not_upgrade_legacy_store(self):
        previous = owned_reader(
            self,
            'qualification/progress/LF-T011/dx008-clean-partition-exit-v1/receipt.json',
            'pre-cancellation-reader',
        )
        header = (self.workspace / 'format.json').read_bytes()
        manifest = json.loads(header[5:])['record_contracts']
        self.assertEqual(manifest['required_contracts']['workflow-unstarted-cancel'], 1)
        refused = subprocess.run(
            [str(previous), 'inspect', '--workspace', str(self.workspace),
             '--profile', str(PROFILE), '--candidate-profile', '--json'],
            capture_output=True, text=True, timeout=20,
        )
        self.assertNotEqual(refused.returncode, 0)
        self.assertEqual(json.loads(refused.stdout)['error']['code'], 'UNSUPPORTED_STORE_CONTRACT')
        self.assertEqual((self.workspace / 'format.json').read_bytes(), header)
        self.workspace = self.root / 'legacy-cancellation-workspace'
        initialized = subprocess.run(
            [str(previous), 'init', '--workspace', str(self.workspace),
             '--profile', str(PROFILE), '--candidate-profile',
             '--intent', 'command:r128:' + 'e' * 32, '--json'],
            capture_output=True, text=True, timeout=20,
        )
        self.assertEqual(initialized.returncode, 0, initialized.stdout + initialized.stderr)
        legacy_header = (self.workspace / 'format.json').read_bytes()
        self.assertNotIn('workflow-unstarted-cancel', json.loads(legacy_header[5:])['record_contracts']['required_contracts'])
        self.construct(source="""from flow_sdk import DAG, task
@task
def unit():
    return 7
with DAG('legacy') as workflow:
    unit()
""")
        payload = json.loads(self.workflow_input.read_text())
        payload['task_path'] = 'unit'
        self.workflow_input.write_text(json.dumps(payload))
        result = self.run_workflow('cancel-unstarted')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('UNSUPPORTED_STORE_CONTRACT', result.stderr)
        self.assertEqual((self.workspace / 'format.json').read_bytes(), legacy_header)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro', uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_TASK_CANCELED_UNSTARTED'").fetchone()[0], 0)

    def test_unstarted_cancellation_cannot_replace_an_admitted_completed_task(self):
        self.construct()
        payload = json.loads(self.workflow_input.read_text())
        payload['task_path'] = 'produce'
        self.workflow_input.write_text(json.dumps(payload))
        result = self.run_workflow('cancel-completed-task')
        self.assertEqual(result.returncode, 0, result.stderr)
        data = json.loads(result.stdout)
        self.assertEqual(data['error'], 'TASK_ALREADY_ADMITTED')
        self.assertIsNone(data['cancellation'])
        self.assertEqual(data['completed']['receipt']['execution'], 'SUCCEEDED')
        self.assertEqual(self.task_marker.read_text(), 'produce\n')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro', uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 1)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 1)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_TASK_CANCELED_UNSTARTED'").fetchone()[0], 0)

    def test_canceled_producer_finishes_failed_without_fabricating_completion(self):
        self.construct()
        payload = json.loads(self.workflow_input.read_text())
        payload['task_path'] = 'produce'
        self.workflow_input.write_text(json.dumps(payload))
        result = self.run_workflow('cancel-finish')
        self.assertEqual(result.returncode, 0, result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome['execution'], 'FAILED')
        self.assertEqual(outcome['required_outputs'], 'MISSING')
        self.assertEqual(outcome['blocked_tasks'], ['consume'])
        self.assertEqual(set(outcome['canceled_tasks']), {'produce'})
        self.assertEqual(outcome['canceled_tasks']['produce']['kind'], 'CANCELED_UNSTARTED')
        self.assertEqual(outcome['tasks'], {})
        self.assertFalse(self.task_marker.exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro', uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 0)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 0)
        payload.pop('task_path')
        payload['interpreter'] = '/nonexistent'
        self.workflow_input.write_text(json.dumps(payload))
        for mode in ('inspect', 'run'):
            replay = self.run_workflow(mode)
            self.assertEqual(replay.returncode, 0, replay.stderr)
            self.assertEqual(json.loads(replay.stdout), outcome)
        self.assertFalse(self.task_marker.exists())
        self._assert_cancellation_terminal_corruption_refuses()

    def _assert_cancellation_terminal_corruption_refuses(self):
        with database(self.workspace / 'metadata.sqlite') as connection:
            sequence, original, original_digest = connection.execute(
                "SELECT sequence,canonical_body,body_digest FROM facts WHERE kind='WORKFLOW_COMPLETED'",
            ).fetchone()
        stored = json.loads(original)
        tables = ('facts', 'intents', 'workflows', 'task_completions', 'runtime_admissions')
        for damage in ('missing-cancellation', 'false-success', 'bad-command', 'bad-kind', 'future-sequence', 'hidden-blocked'):
            with self.subTest(terminal_damage=damage):
                changed = json.loads(original)
                reference = changed['canceled_tasks']['produce']
                if damage == 'missing-cancellation':
                    changed.pop('canceled_tasks')
                elif damage == 'false-success':
                    changed.update(execution='SUCCEEDED', required_outputs='COMPLETE')
                elif damage == 'bad-command':
                    reference['command_id'] = 'command:r128:' + 'f' * 32
                elif damage == 'bad-kind':
                    reference['kind'] = 'COMPLETED'
                elif damage == 'future-sequence':
                    reference['committed_sequence'] = str(sequence)
                else:
                    changed['blocked_tasks'] = []
                encoded = json.dumps(changed, sort_keys=True, separators=(',', ':')).encode()
                digest = 'sha256:' + hashlib.sha256(encoded).hexdigest()
                try:
                    with database(self.workspace / 'metadata.sqlite') as connection:
                        connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?', (encoded, digest, sequence))
                        before = {table: connection.execute(f'SELECT * FROM {table} ORDER BY 1').fetchall() for table in tables}
                    result = self.run_workflow('inspect')
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn('CORRUPT_STORE', result.stderr)
                    with database(self.workspace / 'metadata.sqlite') as connection:
                        after = {table: connection.execute(f'SELECT * FROM {table} ORDER BY 1').fetchall() for table in tables}
                    self.assertEqual(after, before)
                finally:
                    with database(self.workspace / 'metadata.sqlite') as connection:
                        connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?', (original, original_digest, sequence))
        self.assertEqual(stored['execution'], 'FAILED')

    def test_unaffected_success_does_not_mask_canceled_selected_production(self):
        self.construct(source="""from pathlib import Path
from flow_sdk import DAG, task
@task
def alpha():
    Path(TASK_MARKER).write_text('alpha only')
    return 7
@task
def zeta():
    raise RuntimeError('canceled body must never execute')
with DAG('partial') as workflow:
    alpha()
    zeta()
""")
        payload = json.loads(self.workflow_input.read_text())
        payload['task_path'] = 'zeta'
        self.workflow_input.write_text(json.dumps(payload))
        result = self.run_workflow('cancel-finish')
        self.assertEqual(result.returncode, 0, result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome['execution'], 'FAILED')
        self.assertEqual(outcome['required_outputs'], 'MISSING')
        self.assertEqual(outcome['blocked_tasks'], [])
        self.assertEqual(set(outcome['canceled_tasks']), {'zeta'})
        self.assertEqual(set(outcome['tasks']), {'alpha'})
        self.assertEqual(outcome['tasks']['alpha']['execution'], 'SUCCEEDED')
        self.assertEqual(self.task_marker.read_text(), 'alpha only')

    def test_cancellation_outcome_fence_preserves_v1_reader_and_store(self):
        origin = (
            "qualification/progress/LF-DX009/cancellation-v1-reader-v1/receipt.json"
        )
        previous = owned_reader(
            self, origin, "cancel-v1-flow", binary_name="flow-debug"
        )
        previous_driver = owned_reader(
            self, origin, "cancel-v1-driver", binary_name="python_workflow-debug"
        )
        new_header = json.loads((self.workspace / "format.json").read_bytes()[5:])
        refused = subprocess.run(
            [
                str(previous),
                "inspect",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(PROFILE),
                "--candidate-profile",
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertNotEqual(refused.returncode, 0)
        self.assertEqual(
            json.loads(refused.stdout)["error"]["code"], "UNSUPPORTED_STORE_CONTRACT"
        )
        self.workspace = self.root / "cancellation-v1-workspace"
        initialized = subprocess.run(
            [
                str(previous),
                "init",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(PROFILE),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "d" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        old_bytes = (self.workspace / "format.json").read_bytes()
        old_header = json.loads(old_bytes[5:])
        new_manifest = new_header["record_contracts"]
        self.assertEqual(
            new_manifest["required_contracts"].pop("workflow-cancel-outcome"), 1
        )
        self.assertEqual(new_manifest["required_contracts"].pop("keyed-discovery"), 1)
        self.assertEqual(
            new_manifest["required_contracts"].pop("workflow-keyed-expansion-seal"), 1
        )
        self.assertEqual(
            new_manifest["required_contracts"].pop("builder-cycle-diagnostic"), 1
        )
        self.assertEqual(old_header["record_contracts"], new_manifest)
        for field in ("ddl_source_digest", "schema_digest", "schema_version"):
            self.assertEqual(old_header[field], new_header[field])
        self.construct()
        payload = json.loads(self.workflow_input.read_text())
        payload["task_path"] = "produce"
        self.workflow_input.write_text(json.dumps(payload))
        result = self.run_workflow("cancel-finish")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("UNSUPPORTED_STORE_CONTRACT", result.stderr)
        self.assertEqual((self.workspace / "format.json").read_bytes(), old_bytes)
        self.assertFalse(self.task_marker.exists())
        payload["interpreter"] = "/nonexistent"
        self.workflow_input.write_text(json.dumps(payload))
        inspected = self.run_workflow("read-cancellation")
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        old_inspected = subprocess.run(
            [
                str(previous_driver),
                "read-cancellation",
                str(self.workspace),
                str(PROFILE),
                str(self.workflow_input),
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(old_inspected.returncode, 0, old_inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), json.loads(old_inspected.stdout))
        with database(
            f"file:{self.workspace}/metadata.sqlite?mode=ro", uri=True
        ) as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM facts WHERE kind='WORKFLOW_COMPLETED'"
                ).fetchone()[0],
                0,
            )

    def test_physical_completions_cannot_hide_contradictory_cancellation_fact(self):
        self.construct()
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stderr)
        outcome = json.loads(result.stdout)
        command_id = outcome['tasks']['produce']['command_id']
        tables = ('facts', 'intents', 'workflows', 'task_completions', 'runtime_admissions')
        with database(self.workspace / 'metadata.sqlite') as connection:
            sequence = connection.execute('SELECT max(sequence)+1 FROM facts').fetchone()[0]
            connection.execute(
                "INSERT INTO facts SELECT ?1,incarnation,owner_generation,entity_id,'WORKFLOW_TASK_CANCELED_UNSTARTED',canonical_body,body_digest,causal_sequence,wall_utc FROM facts WHERE kind='TASK_COMPLETED' AND entity_id=?2 LIMIT 1",
                (sequence, command_id),
            )
            before = {table: connection.execute(f'SELECT * FROM {table} ORDER BY 1').fetchall() for table in tables}
        inspected = self.run_workflow('inspect', interpreter='/nonexistent')
        self.assertNotEqual(inspected.returncode, 0)
        self.assertIn('CORRUPT_STORE', inspected.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            after = {table: connection.execute(f'SELECT * FROM {table} ORDER BY 1').fetchall() for table in tables}
        self.assertEqual(after, before)
        self.assertEqual(self.task_marker.read_text(), 'produce\nconsume:7\n')
    def test_failed_parent_never_admits_consumer_or_claims_complete_workflow(self):
        self.construct(True);result=self.run_workflow();self.assertEqual(result.returncode,0,result.stderr);receipt=json.loads(result.stdout)
        self.assertEqual(receipt['execution'],'FAILED');self.assertEqual(receipt['required_outputs'],'MISSING')
        self.assertEqual(set(receipt['tasks']),{'produce'});self.assertEqual(receipt['blocked_tasks'],['consume'])
        self.assertEqual(self.task_marker.read_text(),'produce\n')

    def test_control_edge_waits_for_committed_parent_in_shared_workflow(self):
        self.construct(control=True);result=self.run_workflow();self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout)['execution'],'SUCCEEDED')
        self.assertEqual(self.task_marker.read_text(),'produce\nconsume:control\n')

    def test_failed_control_parent_never_admits_consumer_and_replays_without_execution(self):
        self.construct(failed=True,control=True)
        result=self.run_workflow();self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout)
        self.assertEqual(receipt['execution'],'FAILED')
        self.assertEqual(receipt['required_outputs'],'MISSING')
        self.assertEqual(set(receipt['tasks']),{'produce'})
        self.assertEqual(receipt['blocked_tasks'],['consume'])
        self.assertEqual(self.task_marker.read_text(),'produce\n')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],1)
        for mode in ('inspect','run'):
            replay=self.run_workflow(mode,interpreter='/nonexistent')
            self.assertEqual(replay.returncode,0,replay.stderr)
            self.assertEqual(json.loads(replay.stdout),receipt)
        self.assertEqual(self.task_marker.read_text(),'produce\n')

    def test_owner_loss_after_workflow_intent_never_silently_resumes(self):
        self.construct();process,_=self.paused('after-intent');process.kill();process.communicate(timeout=5)
        self.assertFalse(self.task_marker.exists());self.assertIn('WORKFLOW_RECOVERY_REQUIRED',self.run_workflow().stderr)

    def test_owner_loss_after_producer_keeps_result_and_never_reexecutes(self):
        self.construct();process,_=self.paused('after-first-task');process.kill();process.communicate(timeout=5)
        self.assertEqual(self.task_marker.read_text(),'produce\n');self.assertIn('WORKFLOW_RECOVERY_REQUIRED',self.run_workflow().stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],1)

    def test_workflow_lost_ack_replays_without_interpreter_or_duplicate_tasks(self):
        self.construct();process,_=self.paused('after-completion')
        process.kill();process.communicate(timeout=5)
        replay=self.run_workflow(interpreter='/nonexistent');self.assertEqual(replay.returncode,0,replay.stderr)
        self.assertEqual(json.loads(replay.stdout)['execution'],'SUCCEEDED');self.assertEqual(self.task_marker.read_text(),'produce\nconsume:7\n')

    def test_premature_finish_cannot_accept_an_unexecuted_workflow(self):
        self.construct();result=self.run_workflow('finish-before-steps');self.assertIn('WORKFLOW_INCOMPLETE',result.stderr)
        self.assertFalse(self.task_marker.exists())

    def test_forged_terminal_projection_cannot_free_unfinished_workflow(self):
        self.construct();process,_=self.paused('after-intent');process.kill();process.communicate(timeout=5)
        with database(self.workspace/'metadata.sqlite') as connection:connection.execute('UPDATE workflows SET terminal_sequence=intended_sequence')
        self.assertIn('CORRUPT_STORE',self.run_workflow().stderr);self.assertFalse(self.task_marker.exists())

    def test_deleted_workflow_projection_cannot_rerun_completed_tasks(self):
        self.construct();result=self.run_workflow();self.assertEqual(result.returncode,0,result.stderr)
        with database(self.workspace/'metadata.sqlite') as connection:connection.execute('DELETE FROM workflow_tasks')
        self.assertIn('CORRUPT_STORE',self.run_workflow(interpreter='/nonexistent').stderr)
        self.assertEqual(self.task_marker.read_text(),'produce\nconsume:7\n')

    def test_changed_workflow_request_collides_without_reexecution(self):
        self.construct();result=self.run_workflow();self.assertEqual(result.returncode,0,result.stderr)
        self.command['arguments']['construction_request_digest']='sha256:'+'e'*64
        self.assertIn('INTENT_COLLISION',self.run_workflow(interpreter='/nonexistent').stderr)
        self.assertEqual(self.task_marker.read_text(),'produce\nconsume:7\n')

    def test_corrupt_committed_producer_cannot_release_workflow_consumer(self):
        self.construct();process,_=self.paused('after-first-task')
        with database(self.workspace/'metadata.sqlite') as connection:connection.execute("UPDATE records SET body_digest=? WHERE domain='result'",('sha256:'+'0'*64,))
        _,error=process.communicate(input='release\n',timeout=10);self.assertIn('CORRUPT_STORE',error)
        self.assertEqual(self.task_marker.read_text(),'produce\n')

    def offline_source(self):
        listener=socket.socket();self.addCleanup(listener.close)
        listener.bind(('127.0.0.1',0));listener.listen(4);listener.settimeout(1)
        port=listener.getsockname()[1]
        self.host_port=port;self.host_listener=listener
        with socket.create_connection(('127.0.0.1',port),timeout=1):pass
        connection,_=listener.accept();connection.close()
        self.network_log=self.root/'network-observations.jsonl'
        self.host_network=os.readlink('/proc/self/ns/net')
        self.observations.append({'case':self.id(),'host_loopback_positive_control':'CONNECTED','port':port,'host_namespace':self.host_network})
        return f'''import errno,json,os,socket
from pathlib import Path
from flow_sdk import DAG,task
def probe(phase):
    namespace=os.readlink('/proc/self/ns/net')
    with socket.socket() as channel:
        channel.settimeout(1)
        code=channel.connect_ex(('127.0.0.1',{port}))
    observation=dict(phase=phase,namespace=namespace,loopback_errno=code,interfaces=sorted(name for _,name in socket.if_nameindex()))
    with Path({str(self.network_log)!r}).open('a') as stream:stream.write(json.dumps(observation)+'\\n')
    if code==0 or namespace=={self.host_network!r}:raise RuntimeError('NETWORK_DENIAL_NOT_ESTABLISHED')
    if code not in (errno.ENETUNREACH,errno.ECONNREFUSED,errno.EHOSTUNREACH):raise RuntimeError('UNEXPECTED_NETWORK_FAILURE')
    with socket.socket() as channel:
        channel.settimeout(1)
        external=channel.connect_ex(('192.0.2.1',9))
    if external!=errno.ENETUNREACH:raise RuntimeError('EXTERNAL_ROUTE_NOT_DENIED')
    with Path({str(self.network_log)!r}).open('a') as stream:stream.write(json.dumps(dict(phase=phase,external_errno=external))+'\\n')
probe('import')
@task
def produce():
    probe('produce')
    return 7
@task
def consume(value):
    probe('consume')
    return value+1
with DAG('offline') as workflow:
    consume(produce())
'''

    def isolate_network(self):
        helper=json.loads((ROOT/'contracts/namespace-helper.json').read_text())
        self.assertEqual(hashlib.sha256(Path(helper['path']).read_bytes()).hexdigest(),helper['sha256'])
        self.network_prefix=[helper['path'],'--user','--map-root-user','--net','--']
        self.observations.append({'case':self.id(),'network_prefix':self.network_prefix,'helper_sha256':helper['sha256']})

    def test_network_denied_builder_and_two_task_dag_run_and_inspect(self):
        source=self.offline_source();self.isolate_network()
        self.construct(source=source)
        result=self.run_workflow();self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout);self.assertEqual(receipt['execution'],'SUCCEEDED')
        self.assertEqual(receipt['tasks']['consume']['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'8'})
        observations=[json.loads(line) for line in self.network_log.read_text().splitlines()]
        attempts=[item for item in observations if 'namespace' in item]
        self.assertEqual([item['phase'] for item in attempts],['import','import','produce','import','consume'])
        self.assertTrue(all(item['namespace']!=self.host_network and item['loopback_errno']!=0 for item in attempts))
        self.assertTrue(all(item['interfaces']==['lo'] for item in attempts))
        self.assertEqual(len({item['namespace'] for item in attempts[1:]}),1)
        self.assertEqual(len([item for item in observations if 'external_errno' in item]),5)
        self.observations.append({'case':self.id(),'network_observations':observations})
        self.assertEqual(os.readlink('/proc/self/ns/net'),self.host_network)
        inspected=self.run_workflow('inspect',interpreter='/nonexistent');self.assertEqual(inspected.returncode,0,inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout),receipt)
        self.assertFalse(select.select([self.host_listener],[],[],0)[0])
        with socket.create_connection(('127.0.0.1',self.host_port),timeout=1):pass
        connection,_=self.host_listener.accept();connection.close()
        self.observations.append({'case':self.id(),'host_loopback_after_run':'CONNECTED','unexpected_host_connections':0})

    def test_offline_network_dependent_task_fails_without_result_or_consumer(self):
        source=self.offline_source();self.isolate_network()
        source=source.replace("    probe('produce')",f"    probe('produce')\n    socket.create_connection(('127.0.0.1',{self.host_port}),timeout=1)")
        self.construct(source=source);result=self.run_workflow();self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout);self.assertEqual(receipt['execution'],'FAILED')
        self.assertEqual(receipt['blocked_tasks'],['consume']);self.assertEqual(set(receipt['tasks']),{'produce'})
        observations=[json.loads(line) for line in self.network_log.read_text().splitlines()]
        self.assertEqual([item['phase'] for item in observations if 'namespace' in item],['import','import','produce'])
        self.observations.append({'case':self.id(),'network_observations':observations})
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)

    def test_missing_network_isolation_is_detected_before_construction_commit(self):
        self.authoring_source(self.offline_source())
        result=self.call();self.assertNotEqual(result.returncode,0)
        observations=[json.loads(line) for line in self.network_log.read_text().splitlines()]
        self.assertEqual(observations[0]['namespace'],self.host_network)
        self.assertEqual(observations[0]['loopback_errno'],0)
        self.observations.append({'case':self.id(),'network_observations':observations,'negative_control':'UNISOLATED_BUILDER_REJECTED'})
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM constructions WHERE state='COMMITTED'").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='definition'").fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)
