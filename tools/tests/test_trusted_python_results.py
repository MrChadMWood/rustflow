"""Ordinary Python uses private credentials and the common native output writer."""

import hashlib
import json
from pathlib import Path
import subprocess
import sys
import unittest

import test_secret_worker as secret_fixture
import test_asset_authoring as asset_fixture
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental


# Its oracle is not elapsed time: the shared SecretWorker setUp
# binds the candidate with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class TrustedPythonResults(unittest.TestCase):
    setUpClass = classmethod(secret_fixture.SecretWorker.setUpClass.__func__)
    tearDownClass = classmethod(secret_fixture.SecretWorker.tearDownClass.__func__)
    setUp = secret_fixture.SecretWorker.setUp
    call = secret_fixture.SecretWorker.call
    source_for = secret_fixture.SecretWorker.source_for
    assert_not_persisted = secret_fixture.SecretWorker.assert_not_persisted

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        arguments = secret_fixture.SecretWorker.argv(self, operation, intent, trust, interpreter)
        if operation == "run" and getattr(self, "trusted_results", True):
            arguments.append("--trusted-python-results")
        if operation == 'run' and getattr(self,'partition_selection',None) is not None:
            space,index = self.partition_selection
            arguments += ['--partition-space',space,'--partition-index',str(index)]
        return arguments

    def test_harmless_scalar_is_native_accepted_and_passively_replayed(self):
        self.source_for("assert credential.reveal_text()\n    return 42")
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        data = json.loads(result.stdout)["data"]
        value = data["workflow"]["tasks"]["consume"]["outputs"]["result"]["result"]["payload"]["value"]
        self.assertEqual(value, {"tag": "int", "decimal": "42"})
        self.assert_not_persisted(result)
        with database(self.workspace / "metadata.sqlite") as connection:
            admission = json.loads(connection.execute("SELECT body FROM runtime_admissions").fetchone()[0])
            self.assertEqual(admission["context"]["result_reporting"], "TRUSTED_PYTHON_V1")
            self.assertEqual(connection.execute("SELECT count(*) FROM task_completions").fetchone()[0], 1)
        self.source.unlink()
        self.environment.pop("RUSTFLOW_TEST_CREDENTIAL")
        replay = self.call("inspect")
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["data"], data)

    def test_asset_only_ordinary_python_retains_explicit_private_credential_policy(self):
        self.source.write_text('''from flow_sdk import asset,AssetKey,secret_ref
@asset(key=AssetKey('demo',['credentialed']),inputs={'credential':secret_ref('credential','account-a')})
def consume(credential):
    assert credential.reveal_text()
    return 42
''')
        result = self.call()
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        task = json.loads(result.stdout)['data']['workflow']['tasks']['consume']
        self.assertEqual(task['outputs']['result']['result']['payload']['value'],dict(tag='int',decimal='42'))
        self.assertEqual(task['shutdown'],'QUIESCENT')
        self.assertTrue(task['resources_released'])
        self.assert_not_persisted(result)

    def test_partition_context_composes_with_trusted_and_restrictive_private_results(self):
        for trusted in (True,False):
            with self.subTest(trusted=trusted):
                self.setUp()
                self.trusted_results = trusted
                record = asset_fixture.AssetAuthoring.asset_record(self,'seal',dict(record_type='partition_space',
                    payload=dict(axes=['tenant'],members=[dict(tenant=dict(tag='text',value='a'))])))['data']
                asset_fixture.AssetAuthoring.asset_record(self,'register',record,number=850)
                self.partition_selection = (record['record_id'],0)
                self.source.write_text('''from flow_sdk import asset,AssetKey,secret_ref,context_ref
@asset(key=AssetKey('demo',['private-part']),inputs={'credential':secret_ref('credential','account-a'),'partition':context_ref('partition_key')})
def consume(credential,partition):
    assert credential.reveal_text()
    assert partition['values']['tenant']=='a'
    return 42
''')
                result = self.call()
                self.assertEqual(result.returncode,0 if trusted else 5,result.stdout+result.stderr)
                if trusted:
                    task = json.loads(result.stdout)['data']['workflow']['tasks']['consume']
                    self.assertEqual(task['outputs']['result']['result']['payload']['value'],dict(tag='int',decimal='42'))
                    self.assertEqual(task['shutdown'],'QUIESCENT')
                self.assert_not_persisted(result)

    def test_installed_sdk_client_selects_explicit_native_policy(self):
        self.source_for("assert credential.reveal_text()\n    return 42")
        script = """import json, sys
sys.path.insert(0, sys.argv[1])
from flow_sdk import run
source, workspace, profile, native = sys.argv[2:]
print(json.dumps(run(dict(source=source, workspace=workspace, profile=profile,
    native_executable=native, trust_project=True, candidate_profile=True,
    trusted_python_results=True, command_id='command:r128:' + 'b' * 32,
    secret_env=[('credential', 'account-a', 'RUSTFLOW_TEST_CREDENTIAL')]))))
"""
        root = secret_fixture.fixtures.ROOT
        result = subprocess.run([sys.executable, '-I', '-S', '-c', script,
                                 str(root / 'python'), str(self.source), str(self.workspace),
                                 str(self.profile), str(self.flow)],
                                capture_output=True, text=True, env=self.environment)
        self.assertEqual(result.returncode, 0, result.stderr)
        envelope = json.loads(result.stdout)
        self.assertIsNone(envelope['error'])
        self.assert_not_persisted(result)

    def test_scalar_and_managed_file_share_native_output_set(self):
        self.source.write_text("""from flow_sdk import DAG, task, Output, TaskContext, secret_ref
@task(outputs={'answer': Output(), 'data': Output(codec='file')}, max_bytes=32)
def consume(credential, *, context: TaskContext):
    assert credential.reveal_text()
    output = context.output_file('data')
    with output.open() as stream:
        stream.write(b'public data')
    return {'answer': 42, 'data': output}
with DAG('trusted') as workflow:
    consume(secret_ref('credential', 'account-a'))
""")
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        task = json.loads(result.stdout)["data"]["workflow"]["tasks"]["consume"]
        self.assertEqual(task["output_commit"], "COMMITTED")
        self.assertEqual(set(task["outputs"]), {"answer", "data"})
        self.assertEqual(task["outputs"]["data"]["result"]["payload"]["byte_count"], "11")
        self.assert_not_persisted(result)

    def test_missing_and_wrong_grants_refuse_before_use(self):
        for grants in ([], [("credential", "wrong", "RUSTFLOW_TEST_CREDENTIAL")]):
            with self.subTest(grants=bool(grants)):
                self.setUp()
                self.grants = grants
                self.source_for("raise AssertionError('must not run')")
                result = self.call()
                self.assertEqual(json.loads(result.stdout)["error"]["code"], "SECRET_NOT_AUTHORIZED")
                self.assert_not_persisted(result)
                with database(self.workspace / "metadata.sqlite") as connection:
                    self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions").fetchone()[0], 0)

    def test_restrictive_default_still_refuses_harmless_nonnull_result(self):
        self.trusted_results = False
        self.source_for("return 42")
        result = self.call()
        self.assertEqual(result.returncode, 5, result.stdout + result.stderr)
        self.assert_not_persisted(result)

    def test_trusted_raw_scalar_refuses_before_native_result_identity(self):
        self.source_for("return credential.reveal_text()")
        result = self.call()
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(json.loads(result.stdout)["error"]["code"], "SECRET_OUTPUT_REFUSED")
        self.assert_not_persisted(result)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0], 0)

    def test_raw_file_refuses_before_install_and_clears_owned_stage(self):
        self.source.write_text("""from flow_sdk import DAG, task, TaskContext, secret_ref
@task(codec='file', max_bytes=256)
def consume(credential, *, context: TaskContext):
    output = context.output_file()
    with output.open() as stream:
        stream.write(credential.reveal_text().encode())
    return output
with DAG('raw-file') as workflow:
    consume(secret_ref('credential', 'account-a'))
""")
        result = self.call()
        self.assertEqual(json.loads(result.stdout)["error"]["code"], "SECRET_OUTPUT_REFUSED")
        self.assert_not_persisted(result)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM task_completions").fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0], 0)

    def test_private_stages_clear_on_failure_absence_scalar_refusal_and_multiple_files(self):
        for mode in ('failed', 'absent', 'scalar', 'multiple'):
            with self.subTest(mode=mode):
                self.setUp()
                self.trusted_results = True
                self.source.write_text("""from flow_sdk import DAG, task, Output, TaskContext, secret_ref, ABSENT
@task(outputs={'a': Output(codec='file', optional=True), 'b': Output(codec='file', optional=True), 'value': Output()}, max_bytes=256)
def consume(credential, *, context: TaskContext):
    first = context.output_file('a')
    second = context.output_file('b')
    with first.open() as stream:
        stream.write(credential.reveal_text().encode())
    with second.open() as stream:
        stream.write(credential.reveal_text().encode())
    if MODE == 'failed':
        raise RuntimeError('failed data work')
    if MODE == 'absent':
        return {'a': ABSENT, 'b': ABSENT, 'value': 42}
    if MODE == 'scalar':
        return {'a': first, 'b': second, 'value': credential.reveal_text()}
    return {'a': first, 'b': second, 'value': 42}
with DAG('private-stages') as workflow:
    consume(secret_ref('credential', 'account-a'))
""".replace('MODE', repr(mode)))
                result = self.call()
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(json.loads(result.stdout)['error']['code'], 'SECRET_OUTPUT_REFUSED')
                self.assert_not_persisted(result)
                with database(self.workspace / 'metadata.sqlite') as connection:
                    self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 0)
                    self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0], 0)

    def test_fifo_stage_substitution_returns_bounded_error_after_quiescence(self):
        self.source.write_text("""import os
from flow_sdk import DAG, task, TaskContext, secret_ref
@task(codec='file', max_bytes=32)
def consume(credential, *, context: TaskContext):
    assert credential.reveal_text()
    output = context.output_file()
    path = output._binding['path']
    os.unlink(path)
    os.mkfifo(path)
    return output
with DAG('fifo') as workflow:
    consume(secret_ref('credential', 'account-a'))
""")
        result = self.call()
        self.assertNotEqual(result.returncode, 0)
        # Workspace/path validation now refuses before any content read. This
        # proves bounded substitution refusal, not that the matcher read a FIFO.
        self.assertEqual(json.loads(result.stdout)["error"]["code"], "UNSAFE_WORKSPACE_PATH")
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM task_completions").fetchone()[0], 0)

    def test_private_cleanup_attempts_later_stages_after_first_stage_failure(self):
        first_link = self.root / 'held-first-stage'
        second_path = self.root / 'second-stage-path'
        self.source.write_text("""import os
from pathlib import Path
from flow_sdk import DAG, task, Output, TaskContext, secret_ref
@task(outputs={'a': Output(codec='file'), 'b': Output(codec='file')}, max_bytes=256)
def consume(credential, *, context: TaskContext):
    assert credential.reveal_text()
    first = context.output_file('a')
    second = context.output_file('b')
    with first.open() as stream:
        stream.write(b'first private candidate')
    with second.open() as stream:
        stream.write(b'second private candidate')
    os.link(first._binding['path'], FIRST_LINK)
    Path(SECOND_PATH).write_text(second._binding['path'])
    os._exit(0)
with DAG('cleanup-continuation') as workflow:
    consume(secret_ref('credential', 'account-a'))
""".replace('FIRST_LINK', repr(str(first_link))).replace('SECOND_PATH', repr(str(second_path))))
        result = self.call()
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(json.loads(result.stdout)['error']['code'], 'SENSITIVE_STAGE_CLEANUP_FAILED')
        # The first stage's extra link deliberately defeats the owned-inode
        # cleanup guard. That failure must not prevent clearing the second one.
        self.assertEqual(first_link.read_bytes(), b'first private candidate')
        self.assertEqual(Path(second_path.read_text()).read_bytes(), b'')
        reports = [json.loads(line) for line in result.stderr.splitlines() if line.startswith('{')]
        self.assertTrue(any(row.get('task_error') == 'IPC_TRUNCATED'
                            and row.get('cleanup', {}).get('state') == 'QUIESCENT'
                            for row in reports), result.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'").fetchone()[0], 1)

    def test_resealed_policy_and_construction_substitutions_refuse_passive_readback(self):
        for field, value in (("result_reporting", "TRUSTED_PYTHON_V1"),
                             ("construction_id", "command:r128:" + "f" * 32)):
            with self.subTest(field=field):
                self.setUp()
                self.trusted_results = False
                self.source_for("return None")
                result = self.call()
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                with database(self.workspace / "metadata.sqlite") as connection:
                    body, sequence = connection.execute("SELECT body,committed_sequence FROM runtime_admissions").fetchone()
                    admission = json.loads(body)
                    admission["context"][field] = value
                    raw = json.dumps(admission, sort_keys=True, separators=(",", ":")).encode()
                    digest = "sha256:" + hashlib.sha256(raw).hexdigest()
                    connection.execute("UPDATE runtime_admissions SET body=?,body_digest=?", (raw, digest))
                    connection.execute("UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?", (raw, digest, sequence))
                    connection.execute("UPDATE intents SET receipt_body=?,receipt_digest=? WHERE intent_id=?", (raw, digest, admission["command_id"]))
                    connection.execute("UPDATE read_projection_versions SET body=?,body_digest=? WHERE entity_key=? AND valid_from=?",
                                       (raw, digest, admission["command_id"], sequence))
                self.source.unlink()
                self.environment.pop("RUSTFLOW_TEST_CREDENTIAL")
                refused = self.call("inspect")
                self.assertNotEqual(refused.returncode, 0)
                self.assertEqual(json.loads(refused.stdout)["error"]["code"], "CORRUPT_STORE")

    def test_result_policy_change_cannot_reuse_existing_intent(self):
        self.source_for("assert credential.reveal_text()\n    return None")
        first = self.call()
        self.assertEqual(first.returncode, 0, first.stdout + first.stderr)
        self.trusted_results = False
        changed = self.call()
        self.assertEqual(json.loads(changed.stdout)["error"]["code"], "INTENT_COLLISION")


if __name__ == "__main__":
    unittest.main()
