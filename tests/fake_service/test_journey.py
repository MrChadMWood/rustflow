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
        fixtures.TrustedBuilder.setUpClass.__func__(cls)
        build = subprocess.run(["cargo", "build", "--locked", "--offline", "-p", "flow-runtime", "--example", "external_effect"], cwd=ROOT, capture_output=True, text=True)
        if build.returncode:
            raise AssertionError(build.stderr)
        cls.effect_driver = ROOT / os.environ.get("CARGO_TARGET_DIR", "target") / "debug/examples/external_effect"

    def setUp(self):
        fixtures.TrustedBuilder.setUp(self)
        self.transcript = []
        def preserve():
            (self.root / "transcript.json").write_text(json.dumps(self.transcript, indent=2))
            destination = ROOT / "ownlogs/management-20261111/external-intents01/implementation-result/fixtures" / self.root.name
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
        operation = operation_id("account-a", "key-one")
        self.authoring_source(f'''from flow_sdk import DAG, task
import json
import urllib.request
@task
def mutate(amount):
    body = {{"account":"account-a","key":"key-one","destination":"resource-a","arguments":{{"amount":{{"tag":"int","decimal":str(amount)}}}},"mode":{mode!r}}}
    try:
        request = urllib.request.Request("http://127.0.0.1:{port}/execute", json.dumps(body).encode(), {{"Content-Type":"application/json"}})
        with urllib.request.urlopen(request, timeout=2) as reply:
            state = json.load(reply)["state"]
    except Exception:
        return 7
    return {{"operation_id":{operation!r},"effect_certainty":state,"evidence":{{"service":"local-fake-v1"}}}}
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
            self.assertEqual(connection.execute("SELECT count(*) FROM requests").fetchone()[0], 1)
        self.assertEqual(inspected["operation_id"], operation)
        self.assertLess(int(inspected["approval"]["committed_sequence"]), int(inspected["dispatch"]["committed_sequence"]))
        if mode == "lost":
            self.assertEqual(remote, [("CONFIRMED_APPLIED",)])
            self.assertEqual(inspected["certainty"], "UNCERTAIN")
            self.assertEqual(result["outcome"], {"error": "EFFECT_UNCERTAIN"})
            with database(self.workspace / "metadata.sqlite") as connection:
                self.assertEqual(connection.execute("SELECT count(*) FROM task_completions").fetchone()[0], 0)
            import urllib.request
            query = urllib.request.Request(f"http://127.0.0.1:{port}/reconcile", json.dumps({"account":"account-a","key":"key-one","destination":"resource-a","arguments":request["arguments"]}).encode(), {"Content-Type":"application/json"})
            with urllib.request.urlopen(query, timeout=2) as response:
                observed = json.load(response)
            input_path.write_text(json.dumps({"command_id":command_id,"operation_id":operation,"certainty":observed["state"],"evidence":{"source":"independent-local-service-query","response":observed}}))
            reconciled = subprocess.run([str(self.effect_driver), "reconcile", str(self.workspace), str(self.profile), str(input_path)], capture_output=True, text=True, timeout=15)
            self.transcript.append({"mode":"reconcile","exit":reconciled.returncode,"stdout":reconciled.stdout,"stderr":reconciled.stderr})
            self.assertEqual(reconciled.returncode,0,reconciled.stderr)
            self.assertEqual(json.loads(reconciled.stdout)["certainty"],"CONFIRMED_APPLIED")
            with database(self.workspace / "metadata.sqlite") as connection:
                self.assertEqual(connection.execute("SELECT count(*) FROM task_completions").fetchone()[0],0)
                self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'").fetchone()[0],1)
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


if __name__ == "__main__":
    unittest.main()
