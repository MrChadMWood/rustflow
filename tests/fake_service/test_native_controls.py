"""Successor native effects controls. Real workers, owner locks and remote ledger."""
import copy
import hashlib
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import unittest
import uuid
import urllib.error
import urllib.request

import test_journey as fixtures
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental, wall_clock_policy
import test_python_file_workflow as file_fixtures

ROOT = fixtures.ROOT


# Proves effect keys, replay, permission and reconciliation, not elapsed time, so each workspace binds
# its profile with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class NativeControls(unittest.TestCase):
    setUpClass = classmethod(fixtures.ExternalEffects.setUpClass.__func__)
    setUp = fixtures.ExternalEffects.setUp
    builder_source = fixtures.ExternalEffects.builder_source
    authoring_source = fixtures.ExternalEffects.authoring_source
    argv = fixtures.ExternalEffects.argv
    call = fixtures.ExternalEffects.call
    enable_effects = fixtures.ExternalEffects.enable_effects

    def service(self, token=None, port=0):
        environment = dict(os.environ)
        if token is not None:
            environment["EFFECT_EXPECTED_TOKEN"] = token
        process = subprocess.Popen([sys.executable, "-u", str(ROOT / "tests/fake_service/service.py"), str(self.root / "remote.sqlite"), "--port", str(port)], env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.service_process = process
        def stop():
            if process.poll() is None:
                process.terminate()
            stdout, stderr = process.communicate()
            self.transcript.append({"service_exit": process.returncode, "stdout": stdout, "stderr": stderr})
        self.addCleanup(stop)
        self.assertTrue(select.select([process.stdout], [], [])[0])
        self.service_port = json.loads(process.stdout.readline())["port"]
        return self.service_port

    def construct(self, operations, *, private=False, retained=False, trusted=True, reconciliation_publication=True, branch=False):
        self.enable_effects()
        self.token = "fixture-private-" + uuid.uuid4().hex if private else None
        port = self.service(self.token)
        functions = []
        calls = []
        enrollments = []
        for index, (account, key, previous, mode) in enumerate(operations):
            name = "first" if index == 0 else "second"
            operation = fixtures.operation_id(account, key)
            functions.append(f'''@task{('(branch=True)' if branch else '')}
def {name}({"credential" if private else ""}):
    return execute({account!r}, {key!r}, {operation!r}, {mode!r}, {"credential" if private else "None"})
''')
            calls.append(f"    {name}(" + (f"secret_ref('credential', {account!r})" if private else "") + ")" + (" >> child()" if branch else ""))
            enrollments.append({"task_path": name, "effect": {"version": 1, "account_scope": account, "destination": "resource-a", "operation_key": key, "arguments": {"amount": {"tag": "int", "decimal": "1"}}, "contract": "local-fake-v1", "dedup_expires_unix_ms": None, "previous_operation": previous, "observation_output": "result"}})
        self.authoring_source(f'''from rflow import DAG, task, secret_ref
import json
import urllib.request
import os
def execute(account, key, operation, mode, credential):
    assert 'EFFECT_PRIVATE_TOKEN' not in os.environ
    headers = {{'Content-Type':'application/json'}}
    if credential is not None:
        headers['Authorization'] = 'Bearer ' + credential.reveal_text()
    body = {{'account':account,'key':key,'destination':'resource-a','arguments':{{'amount':{{'tag':'int','decimal':'1'}}}},'mode':mode}}
    try:
        with urllib.request.urlopen(urllib.request.Request('http://127.0.0.1:{port}/execute', json.dumps(body).encode(), headers)) as response:
            certainty = json.load(response)['state']
    except Exception:
        return 7
    return {{'operation_id':operation,'account_scope':account,'destination':'resource-a','arguments':{{'amount':1}},'effect_certainty':certainty,'evidence':{{'service':'local-fake-v1'}}}}
{''.join(functions)}
@task
def child():
    return 1
with DAG('native_effect_controls') as workflow:
{chr(10).join(calls)}
''')
        built = self.call("build-trusted-results" if private and trusted else "build")
        self.assertEqual(built.returncode, 0, built.stderr)
        receipt = json.loads(built.stdout)["receipt"]
        with database(self.workspace / "metadata.sqlite") as connection:
            workspace, incarnation = connection.execute("SELECT workspace_id,incarnation FROM workspace_header").fetchone()
        command = {"schema_version": 1, "command_id": "command:r128:" + uuid.uuid4().hex, "workspace": workspace, "operation": "run_workflow", "arguments": {"construction_id": receipt["intent_id"], "construction_request_digest": receipt["request_digest"]}, "profile_id": json.loads(self.profile.read_text())["profile_id"], "trust_grants": [], "expected_incarnation": incarnation}
        self.input_value = {"command": command, "interpreter": sys.executable, "effects": enrollments, **enrollments[0]}
        if private and trusted:
            self.input_value["result_reporting"] = "TRUSTED_PYTHON_V1"
        if private:
            self.input_value["secret_grants"] = [{"reference_id": "credential", "capability_scope": operations[0][0], "environment_name": "EFFECT_PRIVATE_TOKEN"}]
        if retained:
            # The policy's segment and overall deadlines are wall-clock lifetimes
            # too; a marked case raises them (wall_clock_profile.py).
            command["arguments"]["invocation_policy"] = wall_clock_policy(self, {"version": 2, "clock_kind": "LINUX_BOOTTIME_TIME_NAMESPACE_CS:2", "maximum_segments": "3", "overall_deadline_ms": "30000", "segment_deadline_ms": "10000", "recovery": "QUIESCENT_NEVER_ADMITTED:1"})
            file_fixtures.FileWorkflow.enable_keyed_capabilities(self, family=True, recovery=True, closed_finalization=True, invocation_budget=True, invocation_execution=True, invocation_recovery=True, task_unknown=True, proposal_retention=True, retained_publication=True)
            if reconciliation_publication:
                self.reconciliation_publication_capability(True)
        if branch:
            from test_native_branches import NativeBranches
            from test_terminal_handlers import TerminalHandlers
            self.enable_handlers = lambda: TerminalHandlers.enable_handlers(self)
            self.write_handler_header = lambda header: TerminalHandlers.write_handler_header(self, header)
            NativeBranches.enable_branches(self)
        self.source.unlink()
        return self.input_value

    def reconciliation_publication_capability(self, enabled):
        # Disposable candidate/corruption fixtures only, never a product migration.
        path = self.workspace / "format.json"
        header = json.loads(path.read_bytes()[5:])
        required = header["record_contracts"]["required_contracts"]
        if enabled:
            required["external-effect-reconciliation-publication"] = 1
        else:
            required.pop("external-effect-reconciliation-publication", None)
        header["record_contracts_digest"] = "sha256:" + hashlib.sha256(fixtures.encode(header["record_contracts"])).hexdigest()
        with database(self.workspace / "metadata.sqlite") as connection:
            genesis = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE sequence=1").fetchone()[0])
            genesis["record_contracts"] = header["record_contracts"]
            genesis["record_contracts_digest"] = header["record_contracts_digest"]
            raw = fixtures.encode(genesis)
            connection.execute("UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=1", (raw, "sha256:" + hashlib.sha256(raw).hexdigest()))
        path.write_bytes(b"lf/2\n" + fixtures.encode(header))

    def args(self, mode, value=None):
        path = self.root / ("input-" + uuid.uuid4().hex + ".json")
        path.write_text(json.dumps(self.input_value if value is None else value))
        return [str(self.effect_driver), mode, str(self.workspace), str(self.profile), str(path)]

    def invoke(self, mode, value=None):
        environment = dict(os.environ)
        if self.token is not None:
            environment["EFFECT_PRIVATE_TOKEN"] = self.token
        result = subprocess.run(self.args(mode, value), env=environment, capture_output=True, text=True)
        self.transcript.append({"mode": mode, "exit": result.returncode, "stdout": result.stdout, "stderr": result.stderr})
        return result

    def success(self, result):
        self.assertEqual(result.returncode, 0, result.stderr)
        value = json.loads(result.stdout)
        self.assertEqual(value["outcome"].get("execution"), "SUCCEEDED", value)
        return value

    def rows(self, tables):
        with database(self.workspace / "metadata.sqlite") as connection:
            return {table: connection.execute(f'SELECT * FROM "{table}" ORDER BY rowid').fetchall() for table in tables}

    def remote_commits(self):
        with database(self.root / "remote.sqlite") as connection:
            return connection.execute("SELECT account,key FROM commits ORDER BY sequence").fetchall()

    def test_same_workspace_accounts_scope_identical_keys(self):
        self.construct([("account-a", "same", None, "success"), ("account-b", "same", None, "success")])
        result = self.success(self.invoke("run"))
        self.assertEqual(set(self.remote_commits()), {("account-a", "same"), ("account-b", "same")})
        self.assertEqual(len({a["operation_id"] for a in result["approvals"]}), 2)
        self.assertEqual(len(self.rows(["task_completions"])["task_completions"]), 2)

    def test_explicit_new_intent_executes_and_links_earlier_operation(self):
        first = fixtures.operation_id("account-a", "first")
        self.construct([("account-a", "first", None, "success"), ("account-a", "new", first, "success")])
        result = self.success(self.invoke("run"))
        self.assertEqual(set(self.remote_commits()), {("account-a", "first"), ("account-a", "new")})
        self.assertEqual(result["approvals"][1]["request"]["previous_operation"], first)
        self.assertNotEqual(result["approvals"][0]["operation_id"], result["approvals"][1]["operation_id"])

    def test_simultaneous_native_owner_contender_cannot_duplicate_effect(self):
        self.construct([("account-a", "one", None, "success")])
        first = subprocess.Popen(self.args("pause-approved"), stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        def cleanup():
            if first.poll() is None:
                first.kill()
            first.communicate()
        self.addCleanup(cleanup)
        self.assertTrue(select.select([first.stdout], [], [])[0])
        ready = json.loads(first.stdout.readline())
        self.assertEqual(ready["state"], "EFFECTS_APPROVED")
        before = self.rows(["facts", "runtime_admissions", "launches", "read_projection_versions"])
        rival = copy.deepcopy(self.input_value)
        rival["command"]["command_id"] = "command:r128:" + uuid.uuid4().hex
        second = self.invoke("run", rival)
        self.assertNotEqual(second.returncode, 0)
        self.assertEqual(second.stderr.strip(), "WORKSPACE_BUSY")
        self.assertEqual(self.rows(before), before)
        self.assertEqual(self.remote_commits(), [])
        stdout, stderr = first.communicate("release\n")
        self.transcript.append({"mode": "winner", "exit": first.returncode, "stdout": stdout, "stderr": stderr})
        self.success(subprocess.CompletedProcess([], first.returncode, stdout, stderr))
        later = self.invoke("run", rival)
        self.assertNotEqual(later.returncode, 0)
        self.assertIn("EFFECT_INTENT_COLLISION", later.stderr)
        self.assertEqual(self.remote_commits(), [("account-a", "one")])

    def test_approval_cannot_be_replaced_with_changed_destination(self):
        self.construct([("account-a", "one", None, "success")])
        self.input_value["replacement_effect"] = dict(self.input_value["effect"], destination="resource-b")
        refused = self.invoke("reapprove")
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("EFFECT_INTENT_COLLISION", refused.stderr)
        self.assertEqual(self.remote_commits(), [])
        self.assertEqual(self.rows(["runtime_admissions"])["runtime_admissions"], [])
        with database(self.workspace / "metadata.sqlite") as connection:
            facts = connection.execute("SELECT canonical_body FROM facts WHERE kind='EXTERNAL_EFFECT_APPROVED_V1'").fetchall()
        self.assertEqual(len(facts), 1)
        self.assertEqual(json.loads(facts[0][0])["request"]["destination"], "resource-a")

    def test_successor_owner_cannot_dispatch_previous_approval(self):
        self.construct([("account-a", "one", None, "success")], retained=True)
        approved = self.invoke("approve-only")
        self.assertEqual(approved.returncode, 0, approved.stderr)
        old = json.loads(approved.stdout)["approvals"][0]
        result = self.invoke("recover")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["outcome"], {"error": "EFFECT_APPROVAL_MISMATCH"})
        self.assertEqual(self.remote_commits(), [])
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='EXTERNAL_EFFECT_APPROVED_V1'").fetchone()[0]), old)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='EXTERNAL_EFFECT_DISPATCH_POSSIBLE_V1'").fetchone()[0], 0)

    def test_private_credential_effect_is_useful_without_persisted_secret_identity(self):
        self.construct([("account-a", "one", None, "success")], private=True)
        result = self.success(self.invoke("run"))
        self.assertEqual(self.remote_commits(), [("account-a", "one")])
        with database(self.workspace / "metadata.sqlite") as connection:
            admission = json.loads(connection.execute("SELECT body FROM runtime_admissions").fetchone()[0])
        self.assertEqual(admission["context"]["result_reporting"], "TRUSTED_PYTHON_V1")
        self.assertEqual(admission["context"]["secret_bindings"], {"credential": {"reference_id": "credential", "capability_scope": "account-a"}})
        needles = [self.token.encode(), hashlib.sha256(self.token.encode()).hexdigest().encode()]
        for path in self.workspace.rglob('*'):
            if path.is_file():
                data = path.read_bytes()
                for needle in needles:
                    self.assertNotIn(needle, data, str(path))
        for needle in needles:
            self.assertNotIn(needle, json.dumps(self.transcript).encode())
        self.token = None
        inspected = self.invoke("inspect", {"command_id": result["approval"]["command_id"]})
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)["certainty"], "CONFIRMED_APPLIED")

    def test_private_credential_denied_grant_prevents_remote_call(self):
        self.construct([("account-a", "one", None, "success")], private=True)
        self.input_value["secret_grants"] = []
        result = self.invoke("run")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stderr.strip(), "SECRET_NOT_AUTHORIZED")
        self.assertEqual(self.remote_commits(), [])
        self.assertEqual(self.rows(["task_completions"])["task_completions"], [])

    def test_private_credential_rotation_preserves_declared_subjects(self):
        self.construct([("account-a", "one", None, "success"), ("account-a", "two", None, "success")], private=True)
        source_input = copy.deepcopy(self.input_value)
        self.input_value["command"]["arguments"]["targets"] = [{"task_path":"first","output_name":None}]
        self.input_value["effects"] = [source_input["effects"][0]]
        first = self.success(self.invoke("run"))
        original = self.token
        self.service_process.terminate()
        self.service_process.wait()
        self.token = "fixture-rotated-" + uuid.uuid4().hex
        self.service(self.token, port=self.service_port)
        self.input_value = source_input
        self.input_value["command"]["command_id"] = "command:r128:" + uuid.uuid4().hex
        self.input_value["command"]["arguments"]["targets"] = [{"task_path":"second","output_name":None}]
        self.input_value["effects"] = [source_input["effects"][1]]
        second = self.success(self.invoke("run"))
        self.assertEqual(self.remote_commits(), [("account-a","one"),("account-a","two")])
        self.assertEqual(first["approval"]["request"], source_input["effect"])
        self.assertEqual(second["approval"]["request"], source_input["effects"][0]["effect"])
        with database(self.workspace / "metadata.sqlite") as connection:
            contexts = [json.loads(row[0])["context"] for row in connection.execute("SELECT body FROM runtime_admissions ORDER BY committed_sequence")]
        for field in ("source_id", "environment_id", "secret_bindings", "result_reporting"):
            self.assertEqual(contexts[0][field], contexts[1][field], field)
        needles = [value for token in (original,self.token) for value in (token.encode(),hashlib.sha256(token.encode()).hexdigest().encode())]
        for path in self.workspace.rglob('*'):
            if path.is_file():
                for needle in needles:
                    self.assertNotIn(needle,path.read_bytes(),str(path))
        for needle in needles:
            self.assertNotIn(needle,json.dumps(self.transcript).encode())

    def test_restrictive_private_results_do_not_turn_effect_into_success(self):
        self.construct([("account-a", "one", None, "success")], private=True, trusted=False)
        result = self.invoke("run")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["outcome"], {"error":"EFFECT_UNCERTAIN"})
        self.assertEqual(self.remote_commits(), [("account-a","one")])
        with database(self.workspace / "metadata.sqlite") as connection:
            context = json.loads(connection.execute("SELECT body FROM runtime_admissions").fetchone()[0])["context"]
            self.assertEqual(context["result_reporting"], "RESTRICTIVE_V1")
            self.assertEqual(connection.execute("SELECT count(*) FROM task_completions").fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='EXTERNAL_EFFECT_OBSERVED_V1'").fetchone()[0], 0)

    def test_retained_publication_requires_effect_resolution_without_new_execution(self):
        self.construct([("account-a", "one", None, "lost")], retained=True)
        retained = self.invoke("retain")
        self.assertEqual(retained.returncode, 0, retained.stderr)
        data = json.loads(retained.stdout)
        self.assertEqual(data["completion"], {"error": "EFFECT_UNCERTAIN"})
        self.assertEqual(self.remote_commits(), [("account-a", "one")])
        tables = ["runtime_admissions", "runtime_workers", "launches", "workflows", "workflow_tasks", "records"]
        before = self.rows(tables)
        refused = self.invoke("publish-retained")
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("EFFECT_UNCERTAIN", refused.stderr)
        self.assertEqual(self.rows(tables), before)
        query = {"command_id": data["admission"]["command_id"], "operation_id": fixtures.operation_id("account-a", "one"), "certainty": "CONFIRMED_APPLIED", "evidence": {"source": "independent-durable-ledger", "state": "CONFIRMED_APPLIED"}}
        unknown = dict(query, certainty="UNKNOWN", evidence={"source":"lost-reply"})
        for _ in range(2):
            result = self.invoke("reconcile", unknown)
            self.assertEqual(result.returncode, 0, result.stderr)
        refused = self.invoke("publish-retained")
        self.assertEqual(refused.stderr.strip(), "EFFECT_UNCERTAIN")
        reconciled = self.invoke("reconcile", query)
        self.assertEqual(reconciled.returncode, 0, reconciled.stderr)
        self.assertEqual(self.rows(tables), before)
        published = self.invoke("publish-retained")
        self.assertEqual(published.returncode, 0, published.stderr)
        receipt = json.loads(published.stdout)
        self.assertEqual(receipt["completion_proposal"], data["proposal"])
        self.assertEqual(receipt["attempt_id"], data["admission"]["binding"]["attempt_id"])
        after = self.rows(tables + ["facts", "read_projection_versions", "workspace_header", "task_completions"])
        replay = self.invoke("publish-retained")
        self.assertEqual(replay.returncode, 0, replay.stderr)
        self.assertEqual(json.loads(replay.stdout), receipt)
        self.assertEqual(self.rows(after), after)
        self.assertEqual(self.rows(["runtime_workers", "launches"]), {key:before[key] for key in ("runtime_workers","launches")})
        self.assertEqual(self.remote_commits(), [("account-a", "one")])

    def test_retained_publication_after_original_owner_resolution(self):
        self.construct([("account-a", "one", None, "success")], retained=True)
        # This controlled caller receives exact service testimony through the
        # genuine task output and the native observation validator below.
        self.input_value["observe_before_close"] = True
        retained = self.invoke("retain")
        self.assertEqual(retained.returncode, 0, retained.stderr)
        data = json.loads(retained.stdout)
        self.assertEqual(data["completion"], {"error": "EFFECT_UNCERTAIN"})
        before = self.rows(["runtime_workers", "launches"])
        published = self.invoke("publish-retained")
        self.assertEqual(published.returncode, 0, published.stderr)
        receipt = json.loads(published.stdout)
        self.assertEqual(receipt["execution"], "SUCCEEDED")
        self.assertEqual(receipt["completion_proposal"], data["proposal"])
        self.assertEqual(receipt["attempt_id"], data["admission"]["binding"]["attempt_id"])
        self.assertEqual(self.remote_commits(), [("account-a", "one")])
        self.assertEqual(self.rows(["runtime_workers", "launches"]), before)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'").fetchone()[0], 0)

    def permission_fixture(self, damage=None, *, enrolled=True, armed=False, arm_after_pause=False):
        self.construct([("account-a", "one", None, "success")])
        if not enrolled:
            self.input_value["effects"] = []
        self.input_value.update(skip_arm=not armed, pause_permission=True, ordinary_completion=True, arm_after_pause=arm_after_pause)
        process = subprocess.Popen(self.args("generic"), stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        def cleanup():
            if process.poll() is None:
                process.kill()
            process.communicate()
        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout], [], [])[0])
        line = process.stdout.readline()
        self.assertTrue(line, "generic caller did not reach permission pause")
        ready = json.loads(line)["approvals"]
        command = ready["command_id"]
        if damage:
            with database(self.workspace / "metadata.sqlite") as connection:
                key = f"effect:{command}:EXTERNAL_EFFECT_APPROVED_V1"
                if damage == "missing":
                    connection.execute("DELETE FROM read_projection_versions WHERE entity_key=?", (key,))
                elif damage == "wrong-target":
                    connection.execute("UPDATE read_projection_versions SET valid_from=1 WHERE entity_key=?", (key,))
                elif damage == "stale-subject":
                    sequence, raw = connection.execute("SELECT sequence,canonical_body FROM facts WHERE kind='EXTERNAL_EFFECT_APPROVED_V1'").fetchone()
                    body = json.loads(raw); body["subject"] = "sha256:" + "e" * 64
                    raw = fixtures.encode(body); digest = "sha256:" + hashlib.sha256(raw).hexdigest()
                    connection.execute("UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?", (raw,digest,sequence))
                    connection.execute("UPDATE read_projection_versions SET body=?,body_digest=? WHERE entity_key=?", (raw,digest,key))
                elif damage == "duplicate":
                    old = connection.execute("SELECT * FROM facts WHERE kind='EXTERNAL_EFFECT_APPROVED_V1'").fetchone()
                    last = connection.execute("SELECT last_sequence FROM workspace_header").fetchone()[0]
                    sequence = last + 1
                    body = json.loads(old[5]); body["committed_sequence"] = str(sequence)
                    raw = fixtures.encode(body)
                    connection.execute("INSERT INTO facts VALUES(?,?,?,?,?,?,?,?,?)", (sequence, *old[1:5], raw, "sha256:" + hashlib.sha256(raw).hexdigest(), *old[7:]))
                    state = json.loads(connection.execute("SELECT body FROM read_projection_versions WHERE entity_key='workspace' AND valid_to IS NULL").fetchone()[0])
                    state["last_sequence"] = str(sequence)
                    raw = fixtures.encode(state)
                    connection.execute("UPDATE read_projection_versions SET body=?,body_digest=? WHERE entity_key='workspace' AND valid_to IS NULL", (raw, "sha256:" + hashlib.sha256(raw).hexdigest()))
                    connection.execute("UPDATE workspace_header SET last_sequence=?", (sequence,))
        inspected = self.invoke("inspect", {"command_id": command})
        if damage and damage != "stale-subject":
            self.assertNotEqual(inspected.returncode, 0)
            self.assertIn("CORRUPT_STORE", inspected.stderr)
        else:
            self.assertEqual(inspected.returncode, 0, inspected.stderr)
            self.assertEqual(json.loads(inspected.stdout) is None, not enrolled)
        stdout, stderr = process.communicate("release\n")
        self.transcript.append({"mode": "generic-permission", "damage": damage, "exit": process.returncode, "stdout": stdout, "stderr": stderr})
        self.assertEqual(process.returncode, 0, stderr)
        result = json.loads(stdout)
        if damage or (enrolled and not armed):
            self.assertEqual(result["gate"], "native_effect_arm" if arm_after_pause else "native_launch_permission")
            self.assertEqual(result["error"], "CORRUPT_STORE" if damage and damage != "stale-subject" else "EFFECT_PERMISSION_MISMATCH")
            self.assertEqual(self.remote_commits(), [])
            with database(self.workspace / "metadata.sqlite") as connection:
                self.assertEqual(connection.execute("SELECT state FROM launches WHERE launch_id=?", (ready["launch_id"],)).fetchone()[0], "REGISTERED")
        else:
            self.assertEqual(self.remote_commits(), [("account-a", "one")])
            if not enrolled:
                self.assertEqual(result["completion"]["receipt"]["execution"], "SUCCEEDED")

    def test_missing_approval_projection_is_not_unenrolled_permission(self):
        self.permission_fixture("missing")

    def test_missing_approval_projection_cannot_silently_arm_as_legacy(self):
        self.permission_fixture("missing", arm_after_pause=True)

    def test_wrong_approval_projection_target_refuses_permission(self):
        self.permission_fixture("wrong-target")

    def test_duplicate_approval_facts_refuse_permission(self):
        self.permission_fixture("duplicate")

    def test_generic_permission_requires_arming(self):
        self.permission_fixture()

    def test_genuine_unenrolled_generic_permission_remains_legacy(self):
        self.permission_fixture(enrolled=False)

    def test_intact_armed_generic_permission_executes(self):
        self.permission_fixture(armed=True)

    def test_stale_approval_subject_cannot_authorize_armed_admission(self):
        self.permission_fixture("stale-subject", armed=True)

    def test_expired_lost_reply_reconciliation_is_unknown_then_ledger_confirmed(self):
        self.construct([("account-a", "one", None, "lost")])
        ran = self.invoke("run")
        self.assertEqual(ran.returncode, 0, ran.stderr)
        result = json.loads(ran.stdout)
        self.assertEqual(result["outcome"], {"error":"EFFECT_UNCERTAIN"})
        body = {"account":"account-a", "key":"one", "destination":"resource-a", "arguments":self.input_value["effect"]["arguments"]}
        def query(route, value=body):
            request = urllib.request.Request(f"http://127.0.0.1:{self.service_port}/{route}", json.dumps(value).encode(), {"Content-Type":"application/json"})
            with urllib.request.urlopen(request) as response:
                return json.load(response)
        self.assertEqual(query("expire"), {"state":"EXPIRED"})
        self.assertEqual(self.remote_commits(), [("account-a", "one")])
        for changed in (dict(body, destination="other"), dict(body, arguments={"amount":{"tag":"int","decimal":"2"}})):
            with self.assertRaises(urllib.error.HTTPError) as failure:
                query("reconcile", changed)
            self.assertEqual(failure.exception.code, 409)
        before = self.rows(["runtime_admissions", "runtime_workers", "launches", "workflows", "workflow_tasks", "records"])
        for route, expected in (("reconcile", "UNKNOWN"), ("reconcile-ledger", "CONFIRMED_APPLIED")):
            observed = query(route)
            self.assertEqual(observed, {"state":expected})
            cold = self.invoke("reconcile", {"command_id":result["approval"]["command_id"], "operation_id":result["approval"]["operation_id"], "certainty":observed["state"], "evidence":{"source":route, "response":observed}})
            self.assertEqual(cold.returncode, 0, cold.stderr)
            self.assertEqual(json.loads(cold.stdout)["certainty"], expected)
            self.assertEqual(self.rows(before), before)


if __name__ == "__main__":
    unittest.main()
