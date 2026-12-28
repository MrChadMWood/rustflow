"""Captured blueprint validation and external intent on the same native owner."""

import hashlib
import json
import os
import subprocess
import sys
import unittest
import select
import urllib.request
import uuid

import test_journey as effects
import test_native_controls as controls
import test_blueprints as blueprints
from current_cli import build_current_lib_tests
from fake_service_diagnostics import preserve_transcript
from rflow.prepare import prepare, prepare_yaml
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental, wall_clock_policy


# These tests prove validation, effect exactly-once, permission rollback and
# reconciliation, not elapsed time, so each workspace binds the prepared
# profile with only its wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class BlueprintEffects(unittest.TestCase):
    setUpClass = classmethod(effects.ExternalEffects.setUpClass.__func__)
    enable_effects = effects.ExternalEffects.enable_effects
    service = controls.NativeControls.service
    args = controls.NativeControls.args
    invoke = controls.NativeControls.invoke
    rows = controls.NativeControls.rows
    remote_commits = controls.NativeControls.remote_commits
    reconciliation_publication_capability = (
        controls.NativeControls.reconciliation_publication_capability
    )

    def setUp(self):
        self.addCleanup(os.umask, os.umask(0o077))
        blueprints.NativeBlueprints.setUp(self)
        self.transcript = []
        self.token = None

        self.addCleanup(preserve_transcript, "fake-blueprint-effect-", self.transcript)

    def construct(
        self,
        *,
        yaml=False,
        lost=False,
        retained=False,
        private=False,
        trusted=True,
        mixed=False,
    ):
        self.enable_effects()
        self.token = "paired-private-" + uuid.uuid4().hex if private else None
        port = self.service(self.token)
        operation = effects.operation_id("account-a", "one")
        self.tasks.write_text(f"""from rflow import task
import json
import urllib.request
@task
def mutate({"credential" if private else ""}):
    body = {{"account":"account-a", "key":"one", "destination":"resource-a", "arguments":{{"amount":{{"tag":"int","decimal":"1"}}}}, "mode":{("lost" if lost else "success")!r}}}
    headers = {{"Content-Type":"application/json"}}
    {"headers['Authorization'] = 'Bearer ' + credential.reveal_text()" if private else ""}
    try:
        request = urllib.request.Request("http://127.0.0.1:{port}/execute", json.dumps(body).encode(), headers)
        with urllib.request.urlopen(request) as response:
            certainty = json.load(response)["state"]
    except Exception:
        return 7
    return {{"operation_id":{operation!r}, "account_scope":"account-a", "destination":"resource-a", "arguments":{{"amount":1}}, "effect_certainty":certainty, "evidence":{{"service":"local-fake-v1"}}}}
def valid(config, inputs):
    return config == {{}} and inputs == {{}}
@task
def leaf():
    return 7
def build(config, inputs, construction_inputs):
    from rflow import secret_ref
    return {{"result": mutate(secret_ref("credential", "account-a"))}}
""")
        digest = "sha256:" + hashlib.sha256(self.tasks.read_bytes()).hexdigest()
        manifest = blueprints.manifests(digest)[0]
        manifest.update(name="effect", config_schema=True)
        manifest["builder"] = {
            "kind": "declarative",
            "tasks": [
                {
                    "id": "mutate",
                    "implementation": {
                        "module": "tasks",
                        "callable": "mutate",
                        "source_digest": digest,
                    },
                    "bindings": {},
                }
            ],
            "outputs": {"result": {"output": ["mutate", "result"]}},
        }
        if private:
            manifest["builder"] = {
                "kind": "python",
                "implementation": {
                    "module": "tasks",
                    "callable": "build",
                    "source_digest": digest,
                },
            }
        if mixed:
            manifest["builder"]["tasks"][0]["id"] = "leaf"
            manifest["builder"]["tasks"][0]["implementation"]["callable"] = "leaf"
            manifest["builder"]["outputs"]["result"]["output"][0] = "leaf"
        self.registry.write_text(json.dumps([manifest]))
        if yaml:
            entry = self.root / "entry.yaml"
            entry.write_text(
                "schema_version: 1\ndag_id: coupled\nproducers: {}\nblueprints:\n  component:\n    component: local.effect@v1\n    config: {}\n    inputs: {}\n    construction_inputs: {}\n"
            )
            prepare_yaml(
                entry,
                [("tasks", self.tasks)],
                [],
                self.source,
                native_executable=self.flow,
                profile=self.profile,
                candidate_profile=True,
                blueprint_registry=self.registry,
                source_locations=True,
            )
        else:
            entry = self.root / "entry.py"
            entry.write_text(
                "from rflow import DAG\nfrom rflow.blueprint import Registry\ndef build_definition(context):\n    with DAG('coupled') as graph:\n        Registry.captured().instantiate('local.effect@v1', instance_id='component', config={}, inputs={}, construction_inputs={})\n    return graph.definition(context)\n"
            )
            if mixed:
                entry.write_text(
                    entry.read_text().replace(
                        "    return graph.definition(context)",
                        "        from tasks import mutate\n        mutate()\n    return graph.definition(context)",
                    )
                )
            prepare(
                entry,
                [("tasks", self.tasks)],
                [],
                self.source,
                blueprint_registry=self.registry,
            )
        with database(self.workspace / "metadata.sqlite") as connection:
            workspace, incarnation = connection.execute(
                "SELECT workspace_id,incarnation FROM workspace_header"
            ).fetchone()
        common = {
            "schema_version": 1,
            "workspace": workspace,
            "profile_id": json.loads(self.profile.read_text())["profile_id"],
            "trust_grants": [],
            "expected_incarnation": incarnation,
        }
        source = dict(
            common,
            command_id="command:r128:" + "b" * 32,
            operation="compile_source",
            arguments={
                "source": str(self.source),
                "interpreter": sys.executable,
                "cwd": str(self.root),
                "trust_project": True,
                "prepared_project": True,
            },
        )
        command = dict(
            common,
            command_id="command:r128:" + "c" * 32,
            operation="run_workflow",
            arguments={},
        )
        request = {
            "version": 1,
            "account_scope": "account-a",
            "destination": "resource-a",
            "operation_key": "one",
            "arguments": {"amount": {"tag": "int", "decimal": "1"}},
            "contract": "local-fake-v1",
            "dedup_expires_unix_ms": None,
            "previous_operation": None,
            "observation_output": "result",
        }
        self.input_value = {
            "source_command": source,
            "command": command,
            "interpreter": sys.executable,
            "task_path": "mutate" if mixed else "component/mutate",
            "effect": request,
        }
        if private:
            source["operation"] = "run_source"
            grants = [
                {
                    "reference_id": "credential",
                    "capability_scope": "account-a",
                    "environment_name": "EFFECT_PRIVATE_TOKEN",
                }
            ]
            self.input_value["secret_grants"] = grants
            source["arguments"]["secret_grants"] = grants
            if trusted:
                self.input_value["result_reporting"] = "TRUSTED_PYTHON_V1"
                source["arguments"]["result_reporting"] = "TRUSTED_PYTHON_V1"
        if retained:
            import test_python_file_workflow as file_fixtures

            # The policy's segment and overall deadlines are wall-clock
            # lifetimes too; a marked case raises them (wall_clock_profile.py).
            command["arguments"]["invocation_policy"] = wall_clock_policy(self, {
                "version": 2,
                "clock_kind": "LINUX_BOOTTIME_TIME_NAMESPACE_CS:2",
                "maximum_segments": "3",
                "overall_deadline_ms": "30000",
                "segment_deadline_ms": "10000",
                "recovery": "QUIESCENT_NEVER_ADMITTED:1",
            })
            file_fixtures.FileWorkflow.enable_keyed_capabilities(
                self,
                family=True,
                recovery=True,
                closed_finalization=True,
                invocation_budget=True,
                invocation_execution=True,
                invocation_recovery=True,
                task_unknown=True,
                proposal_retention=True,
                retained_publication=True,
            )
            self.reconciliation_publication_capability(True)
        # Runtime must consume captured module/registry bytes, not original files.
        entry.unlink()
        self.tasks.unlink()
        self.registry.unlink()

    def positive(self, yaml):
        self.construct(yaml=yaml)
        result = self.invoke("run")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        value = json.loads(result.stdout)
        self.assertEqual(value["outcome"].get("execution"), "SUCCEEDED", value)
        self.assertEqual(self.remote_commits(), [("account-a", "one")])
        command = value["approval"]["command_id"]
        self.source.unlink()
        inspected = self.invoke("inspect-completion", {"command_id": command})
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        with database(self.workspace / "metadata.sqlite") as connection:
            admission = json.loads(
                connection.execute(
                    "SELECT body FROM runtime_admissions WHERE command_id=?", (command,)
                ).fetchone()[0]
            )
            self.assertTrue(
                admission["context"]["blueprint_validation"]["required_validator_ids"]
            )
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                1,
            )

    def test_python_required_validator_and_effect_execute_once(self):
        self.positive(False)

    def test_yaml_required_validator_and_effect_execute_once(self):
        self.positive(True)

    def test_mixed_ordinary_effect_and_required_blueprint_execute_once(self):
        self.construct(mixed=True)
        result = self.invoke("run")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        value = json.loads(result.stdout)
        self.assertEqual(value["outcome"].get("execution"), "SUCCEEDED", value)
        self.assertEqual(self.remote_commits(), [("account-a", "one")])
        self.source.unlink()
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                2,
            )
        inspected = self.invoke(
            "inspect-completion", {"command_id": value["approval"]["command_id"]}
        )
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)

    def credential(self, trusted):
        self.construct(private=True, trusted=trusted)
        result = self.invoke("run")
        if trusted:
            self.assertEqual(result.returncode, 0, result.stderr)
            value = json.loads(result.stdout)
            self.assertEqual(value["workflow"]["execution"], "SUCCEEDED", value)
        else:
            self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.remote_commits(), [("account-a", "one")])
        for path in self.workspace.rglob("*"):
            if path.is_file():
                self.assertNotIn(self.token.encode(), path.read_bytes(), str(path))
        self.assertNotIn(self.token, result.stdout + result.stderr)

    def test_blueprint_effect_private_credential_trusted_result(self):
        self.credential(True)

    def test_blueprint_effect_private_credential_restrictive_result(self):
        self.credential(False)

    def permission_refusal(self, stale=False, native=False):
        self.construct()
        self.input_value.update(
            skip_arm=not (stale or native),
            pause_permission=True,
            ordinary_completion=True,
        )
        if native:
            # Build the paired native control before the run pauses: Cargo
            # time inside the paused invocation would spend its deadline.
            native_tests = build_current_lib_tests(effects.ROOT, "flow-store")
        process = subprocess.Popen(
            self.args("generic"),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

        def stop():
            if process.poll() is None:
                process.kill()
            process.communicate()

        self.addCleanup(stop)
        self.assertTrue(select.select([process.stdout], [], [])[0])
        line = process.stdout.readline()
        self.assertTrue(
            line,
            process.stderr.read()
            if process.poll() is not None
            else "permission pause missing",
        )
        ready = json.loads(line)["approvals"]
        if native:
            env = dict(
                os.environ,
                RUSTFLOW_EFFECT_FIXTURE=str(self.workspace),
                RUSTFLOW_EFFECT_PROFILE=str(self.profile),
                RUSTFLOW_EFFECT_COMMAND=ready["command_id"],
            )
            checked = subprocess.run(
                [
                    native_tests,
                    "paired_blueprint_effect_permission_transaction_controls",
                    "--ignored",
                    "--nocapture",
                ],
                cwd=effects.ROOT / "crates/flow-store",
                env=env,
                capture_output=True,
                text=True,
            )
            self.transcript.append(
                {
                    "mode": "paired-native-delegates",
                    "exit": checked.returncode,
                    "stdout": checked.stdout,
                    "stderr": checked.stderr,
                }
            )
            self.assertEqual(checked.returncode, 0, checked.stdout + checked.stderr)
            self.assertIn("1 passed", checked.stdout)
            self.assertEqual(self.remote_commits(), [])
        if stale:
            with database(self.workspace / "metadata.sqlite") as connection:
                sequence, raw = connection.execute(
                    "SELECT sequence,canonical_body FROM facts WHERE kind='EXTERNAL_EFFECT_APPROVED_V1'"
                ).fetchone()
                body = json.loads(raw)
                body["subject"] = "sha256:" + "e" * 64
                raw = effects.encode(body)
                digest = "sha256:" + hashlib.sha256(raw).hexdigest()
                connection.execute(
                    "UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?",
                    (raw, digest, sequence),
                )
                connection.execute(
                    "UPDATE read_projection_versions SET body=?,body_digest=? WHERE entity_key=?",
                    (
                        raw,
                        digest,
                        f"effect:{ready['command_id']}:EXTERNAL_EFFECT_APPROVED_V1",
                    ),
                )
        with database(self.workspace / "metadata.sqlite") as connection:
            tables = [
                row[0]
                for row in connection.execute(
                    "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                )
            ]
        before = self.rows(tables)
        stdout, stderr = process.communicate("release\n")
        self.transcript.append(
            {
                "mode": "permission-refusal",
                "stale": stale,
                "exit": process.returncode,
                "stdout": stdout,
                "stderr": stderr,
            }
        )
        self.assertEqual(process.returncode, 0, stderr)
        result = json.loads(stdout)
        if native:
            self.assertEqual(result["completion"], {"error": "EFFECT_UNCERTAIN"})
            self.assertEqual(self.remote_commits(), [("account-a", "one")])
            return
        self.assertEqual(result["gate"], "native_launch_permission")
        self.assertEqual(result["error"], "EFFECT_PERMISSION_MISMATCH")
        self.assertTrue(
            result["admission"]["context"]["blueprint_validation"][
                "required_validator_ids"
            ]
        )
        self.assertEqual(self.rows(tables), before)
        self.assertEqual(self.remote_commits(), [])

    def test_valid_blueprint_unarmed_effect_rolls_back_permission(self):
        self.permission_refusal()

    def test_valid_blueprint_stale_effect_subject_rolls_back_permission(self):
        self.permission_refusal(stale=True)

    def test_armed_effect_stale_blueprint_native_gate_and_rollback(self):
        self.permission_refusal(native=True)

    def test_lost_reply_cold_reconcile_preserves_original_validator_and_proposal(self):
        self.construct(lost=True, retained=True)
        self.input_value["check_nonexecution"] = True
        result = self.invoke("retain")
        self.assertEqual(result.returncode, 0, result.stderr)
        retained = json.loads(result.stdout)
        self.assertEqual(retained["completion"], {"error": "EFFECT_UNCERTAIN"})
        self.assertEqual(self.remote_commits(), [("account-a", "one")])
        for phase in ("live_controls", "quiescent_controls"):
            self.assertEqual(
                retained[phase]["cancellation"], {"error": "TASK_ALREADY_ADMITTED"}
            )
            self.assertIsNone(retained[phase]["branches"])
        for field in ("construction_id", "construction_request_digest"):
            self.input_value["command"]["arguments"][field] = retained["admission"][
                "command"
            ]["arguments"][field]
        self.input_value.pop("source_command")
        self.source.unlink()
        before = self.rows(["runtime_workers", "launches", "runtime_admissions"])
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.service_port}/reconcile-ledger",
            effects.encode(
                {
                    "account": "account-a",
                    "key": "one",
                    "destination": "resource-a",
                    "arguments": self.input_value["effect"]["arguments"],
                }
            ),
            {"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(request) as response:
            testimony = json.load(response)
        self.assertEqual(testimony, {"state": "CONFIRMED_APPLIED"})
        query = {
            "command_id": retained["admission"]["command_id"],
            "operation_id": effects.operation_id("account-a", "one"),
            "certainty": testimony["state"],
            "evidence": {"source": "independent-ledger", "response": testimony},
        }
        for _ in range(2):
            reconciled = self.invoke("reconcile", query)
            self.assertEqual(reconciled.returncode, 0, reconciled.stderr)
        self.assertEqual(self.rows(before), before)
        published = self.invoke("publish-retained")
        self.assertEqual(published.returncode, 0, published.stderr)
        receipt = json.loads(published.stdout)
        self.assertEqual(receipt["completion_proposal"], retained["proposal"])
        self.assertEqual(
            receipt["attempt_id"], retained["admission"]["binding"]["attempt_id"]
        )
        self.assertEqual(
            self.rows(["runtime_workers", "launches"]),
            {name: before[name] for name in ("runtime_workers", "launches")},
        )
        self.assertEqual(self.remote_commits(), [("account-a", "one")])
        inspected = self.invoke(
            "inspect-completion", {"command_id": query["command_id"]}
        )
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), receipt)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'"
                ).fetchone()[0],
                0,
            )


if __name__ == "__main__":
    unittest.main()
