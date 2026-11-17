"""Native ordinary Python external effects; fixtures and transcripts are retained."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools/tests"))
import test_trusted_builder as fixtures
from store_fixtures import database


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def operation_id(account, key):
    domain = b"effect_intent"
    body = encode({"account_scope": account, "operation_key": key})
    framed = b"localflow\0" + (1).to_bytes(2, "big") + len(domain).to_bytes(2, "big") + domain + len(body).to_bytes(8, "big") + body
    return "effect_intent:sha256:" + hashlib.sha256(framed).hexdigest()


class ExternalEffects(unittest.TestCase):
    builder_source = fixtures.TrustedBuilder.builder_source
    authoring_source = fixtures.TrustedBuilder.authoring_source
    argv = fixtures.TrustedBuilder.argv
    call = fixtures.TrustedBuilder.call

    @classmethod
    def setUpClass(cls):
        cls.observations = []
        build = subprocess.run(["cargo", "build", "--locked", "--offline", "-p", "flow-runtime", "--example", "external_effect", "--example", "trusted_builder", "-p", "flow-store", "--example", "execution_policy", "-p", "flow-cli", "--bin", "flow"], cwd=ROOT, capture_output=True, text=True)
        if build.returncode:
            raise AssertionError(build.stderr)
        target = ROOT / os.environ.get("CARGO_TARGET_DIR", "target") / "debug"
        cls.effect_driver = target / "examples/external_effect"
        cls.driver = target / "examples/trusted_builder"
        cls.policy_driver = target / "examples/execution_policy"
        cls.flow = target / "flow"

    def setUp(self):
        fixtures.TrustedBuilder.setUp(self)
        self.transcript = []
        def preserve():
            (self.root / "transcript.json").write_text(json.dumps(self.transcript, indent=2))
            destination = ROOT / "ownlogs/management-20261111/external-intents01/controls-successor-result/fixtures" / self.root.name
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copytree(self.root, destination)
            print("effect_fixture=" + str(destination), file=sys.stderr)
        self.addCleanup(preserve)

    def enable_effects(self):
        # Fresh, private candidate fixture only; never an existing-store migration.
        path = self.workspace / "format.json"
        header = json.loads(path.read_bytes()[5:])
        header["record_contracts"]["required_contracts"]["external-effect-intents"] = 1
        header["record_contracts_digest"] = "sha256:" + hashlib.sha256(encode(header["record_contracts"])).hexdigest()
        with database(self.workspace / "metadata.sqlite") as connection:
            genesis = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE sequence=1").fetchone()[0])
            genesis["record_contracts"] = header["record_contracts"]
            genesis["record_contracts_digest"] = header["record_contracts_digest"]
            body = encode(genesis)
            connection.execute("UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=1", (body, "sha256:" + hashlib.sha256(body).hexdigest()))
        path.write_bytes(b"lf/2\n" + encode(header))

    def journey(self, mode):
        if mode != "unsupported":
            self.enable_effects()
        service = subprocess.Popen([sys.executable, "-u", str(ROOT / "tests/fake_service/service.py"), str(self.root / "remote.sqlite")], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        def stop_service():
            if service.poll() is None:
                service.terminate()
            stdout, stderr = service.communicate(timeout=10)
            self.transcript.append({"service_exit": service.returncode, "stdout": stdout, "stderr": stderr})
        self.addCleanup(stop_service)
        import select
        self.assertTrue(select.select([service.stdout], [], [], 10)[0], "service readiness timeout")
        port = json.loads(service.stdout.readline())["port"]
        self.service_port = port
        operation = operation_id("account-a", "key-one")
        self.authoring_source(f'''from flow_sdk import DAG, task
import json
import urllib.request
import os
from pathlib import Path
@task(reuse={mode == 'pure'})
def mutate(amount):
    if {mode!r} == "crash-before":
        Path(TASK_MARKER).write_text("crash-before")
        os._exit(37)
    body = {{"account":"account-a","key":"key-one","destination":"resource-a","arguments":{{"amount":{{"tag":"int","decimal":str(amount)}}}},"mode":{('lost' if mode == 'unavailable' else mode)!r}}}
    try:
        request = urllib.request.Request("http://127.0.0.1:{port}/execute", json.dumps(body).encode(), {{"Content-Type":"application/json"}})
        with urllib.request.urlopen(request, timeout=2) as reply:
            state = json.load(reply)["state"]
    except Exception:
        return 7
    if {mode!r} == "crash-after":
        Path(TASK_MARKER).write_text("crash-after")
        os._exit(37)
    return {{"operation_id":{operation!r},"account_scope":("account-b" if {mode!r} == "wrong-scope" else "account-a"),"destination":"resource-a","arguments":{{"amount":amount + (1 if {mode!r} == "wrong-arguments" else 0)}},"effect_certainty":state,"evidence":{{"service":"local-fake-v1"}}}}
with DAG("effects") as workflow:
    mutate(1)
''')
        built = self.call()
        self.assertEqual(built.returncode, 0, built.stderr)
        receipt = json.loads(built.stdout)["receipt"]
        with database(self.workspace / "metadata.sqlite") as connection:
            workspace, incarnation = connection.execute("SELECT workspace_id,incarnation FROM workspace_header").fetchone()
        command = {"schema_version": 1, "command_id": "command:r128:" + "9" * 32, "workspace": workspace, "operation": "run_workflow", "arguments": {"construction_id": receipt["intent_id"], "construction_request_digest": receipt["request_digest"]}, "profile_id": json.loads(self.profile.read_text())["profile_id"], "trust_grants": [], "expected_incarnation": incarnation}
        request = {"version": 1, "account_scope": "account-a", "destination": "resource-a", "operation_key": "key-one", "arguments": {"amount": {"tag": "int", "decimal": "1"}}, "contract": "local-fake-v1", "dedup_expires_unix_ms": None, "previous_operation": None, "observation_output": "result"}
        input_path = self.root / "effect.json"
        input_path.write_text(json.dumps({"command": command, "interpreter": sys.executable, "task_path": "mutate", "effect": request}))
        self.source.unlink()
        ran = subprocess.run([str(self.effect_driver), "run", str(self.workspace), str(self.profile), str(input_path)], capture_output=True, text=True, timeout=25)
        self.transcript.append({"mode": mode, "exit": ran.returncode, "stdout": ran.stdout, "stderr": ran.stderr})
        if mode in ("unsupported", "pure"):
            self.assertNotEqual(ran.returncode,0)
            expected = "UNSUPPORTED_STORE_CONTRACT" if mode == "unsupported" else "EFFECT_TASK_MUST_BE_NONCACHEABLE"
            self.assertIn(expected,ran.stderr)
            with database(self.workspace / "metadata.sqlite") as connection:
                self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions").fetchone()[0],0)
                self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='EXTERNAL_EFFECT_APPROVED_V1'").fetchone()[0],0)
            with database(self.root / "remote.sqlite") as connection:
                self.assertEqual(connection.execute("SELECT count(*) FROM requests").fetchone()[0],0)
            return
        self.assertEqual(ran.returncode, 0, ran.stderr)
        result = json.loads(ran.stdout)
        command_id = result["approval"]["command_id"]
        input_path.write_text(json.dumps({"command_id": command_id}))
        cold = subprocess.run([str(self.effect_driver), "inspect", str(self.workspace), str(self.profile), str(input_path)], env={"PATH": "/nonexistent", "HOME": str(self.root)}, capture_output=True, text=True, timeout=15)
        self.transcript.append({"mode": "cold-inspect", "exit": cold.returncode, "stdout": cold.stdout, "stderr": cold.stderr})
        self.assertEqual(cold.returncode, 0, cold.stderr)
        inspected = json.loads(cold.stdout)
        with database(self.root / "remote.sqlite") as connection:
            remote = connection.execute("SELECT state FROM operations").fetchall()
            self.assertEqual(connection.execute("SELECT count(*) FROM requests").fetchone()[0], 0 if mode == "crash-before" else 1)
        self.assertEqual(inspected["operation_id"], operation)
        self.assertLess(int(inspected["approval"]["committed_sequence"]), int(inspected["dispatch"]["committed_sequence"]))
        if mode in ("wrong-scope","wrong-arguments"):
            self.assertEqual(remote,[("CONFIRMED_APPLIED",)])
            self.assertEqual(inspected["certainty"],"UNCERTAIN")
            self.assertEqual(result["outcome"],{"error":"EFFECT_OBSERVATION_BINDING_MISMATCH"})
            self.assertIn("error",result["finalization_after_error"])
            with database(self.workspace / "metadata.sqlite") as connection:
                self.assertEqual(connection.execute("SELECT count(*) FROM task_completions").fetchone()[0],0)
            return
        if mode.startswith("crash-"):
            self.assertEqual(self.task_marker.read_text(),mode)
            self.assertEqual(remote, [] if mode == "crash-before" else [("CONFIRMED_APPLIED",)])
            self.assertEqual(inspected["certainty"],"UNCERTAIN")
            self.assertIn("error", result["outcome"])
            cleanup = next(json.loads(line)["cleanup"] for line in ran.stderr.splitlines() if "cleanup" in json.loads(line))
            self.assertEqual(cleanup["state"],"QUIESCENT")
            self.assertTrue(cleanup["gate_exited"])
            self.assertTrue(cleanup["launcher_reaped"])
            self.assertFalse(cleanup["observation_failed"])
            with database(self.workspace / "metadata.sqlite") as connection:
                self.assertEqual(connection.execute("SELECT count(*) FROM task_completions").fetchone()[0],0)
            return
        if mode in ("lost", "unavailable"):
            self.assertEqual(remote, [("CONFIRMED_APPLIED",)])
            self.assertEqual(inspected["certainty"], "UNCERTAIN")
            self.assertEqual(result["outcome"], {"error": "EFFECT_UNCERTAIN"})
            self.assertIn("error",result["finalization_after_error"])
            with database(self.workspace / "metadata.sqlite") as connection:
                self.assertEqual(connection.execute("SELECT count(*) FROM task_completions").fetchone()[0], 0)
                unchanged = {table:connection.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall() for table in ("runtime_admissions","launches","workflows","workflow_tasks","records")}
            import urllib.request
            query = urllib.request.Request(f"http://127.0.0.1:{port}/reconcile", json.dumps({"account":"account-a","key":"key-one","destination":"resource-a","arguments":request["arguments"]}).encode(), {"Content-Type":"application/json"})
            if mode == "unavailable":
                service.terminate()
                service.wait(timeout=10)
                with self.assertRaises(urllib.error.URLError):
                    urllib.request.urlopen(query, timeout=2)
                observed = {"state":"UNKNOWN","reason":"service-unavailable"}
            else:
                with urllib.request.urlopen(query, timeout=2) as response:
                    observed = json.load(response)
            input_path.write_text(json.dumps({"command_id":command_id,"operation_id":operation,"certainty":observed["state"],"evidence":{"source":"independent-local-service-query","response":observed}}))
            reconciled = subprocess.run([str(self.effect_driver), "reconcile", str(self.workspace), str(self.profile), str(input_path)], capture_output=True, text=True, timeout=15)
            self.transcript.append({"mode":"reconcile","exit":reconciled.returncode,"stdout":reconciled.stdout,"stderr":reconciled.stderr})
            self.assertEqual(reconciled.returncode,0,reconciled.stderr)
            self.assertEqual(json.loads(reconciled.stdout)["certainty"],observed["state"])
            with database(self.workspace / "metadata.sqlite") as connection:
                self.assertEqual(connection.execute("SELECT count(*) FROM task_completions").fetchone()[0],0)
                self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'").fetchone()[0],1)
                for table, rows in unchanged.items():
                    self.assertEqual(connection.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall(),rows,table)
        else:
            expected = "CONFIRMED_NOT_APPLIED" if mode == "failure" else "CONFIRMED_APPLIED"
            self.assertEqual(remote, [(expected,)])
            self.assertEqual(inspected["certainty"], expected)
            self.assertEqual(result["outcome"]["execution"], "SUCCEEDED")

    def test_success(self):
        self.journey("success")

    def test_definite_failure(self):
        self.journey("failure")

    def test_commit_lost_reply_caught_exception_cannot_publish(self):
        self.journey("lost")

    def test_crash_before_call_remains_uncertain(self):
        self.journey("crash-before")

    def test_crash_after_call_remains_uncertain(self):
        self.journey("crash-after")

    def test_unavailable_reconciliation_is_durable_unknown(self):
        self.journey("unavailable")

    def test_wrong_account_observation_cannot_publish(self):
        self.journey("wrong-scope")

    def test_wrong_arguments_observation_cannot_publish(self):
        self.journey("wrong-arguments")

    def test_default_store_cannot_authorize_external_intent(self):
        self.journey("unsupported")

    def test_computation_reuse_contract_cannot_authorize_a_mutation(self):
        self.journey("pure")


if __name__ == "__main__":
    unittest.main()
