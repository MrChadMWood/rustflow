"""Actual native TIME-pinned workflows, immutable replay and conservative reuse."""

import json
import os
import copy
import subprocess
import sys
import importlib
from unittest import mock
from pathlib import Path
import unittest

import test_asset_authoring as authoring
import test_time_axes as axes
import test_partition_execution as partition_fixture
from reader_fixtures import owned_reader, use_time_invocation_reader
from store_fixtures import database

ROOT = axes.ROOT


class TimeInvocation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        authoring.AssetAuthoring.setUpClass.__func__(cls)
        built = subprocess.run(
            [
                "cargo",
                "build",
                "--release",
                "--locked",
                "--offline",
                "-p",
                "flow-store",
                "--example",
                "partition_admission_api",
            ],
            cwd=ROOT,
            env=dict(os.environ, CARGO_HOME=str(ROOT / ".cargo-home")),
            capture_output=True,
            text=True,
        )
        if built.returncode:
            raise AssertionError(built.stderr)
        cls.direct = cls.flow.parent / "examples/partition_admission_api"

    def setUp(self):
        if (
            self._testMethodName
            == "test_original_multitransition_time_workflow_rejects_corrects_executes_and_replays"
        ):
            self.profile = ROOT / "profiles/candidates/prepared-python-linux-dx008.json"
        axes.TimeAxes.setUp(self)

    asset = axes.TimeAxes.asset
    seal = axes.TimeAxes.seal
    register = axes.TimeAxes.register
    space = axes.TimeAxes.space
    binding = axes.TimeAxes.binding
    application_state = axes.TimeAxes.application_state
    call = authoring.AssetAuthoring.call
    direct_input = partition_fixture.PartitionExecution.direct_input

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        argv = authoring.AssetAuthoring.argv(
            self, operation, intent, trust, interpreter
        )
        if operation == "run":
            argv += ["--partition-space", self.selected_space, "--partition-index", "0"]
            if self.selected_binding is not None:
                argv += ["--partition-time-axis", self.selected_binding]
            if getattr(self, "reuse", False):
                argv += ["--reuse-eligible"]
        return argv

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_TIME_INVOCATION_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Time invocation evidence path")
            with path.open("x") as stream:
                json.dump(dict(observations=cls.observations), stream, indent=2)
                stream.write("\n")

    def journey(self, large):
        utc = 172400 if large else 400
        self.selected_space, _ = self.space([(utc, "a")])
        raw = (
            axes.tzif(
                tuple(index * 86400 for index in range(200)),
                (0, 3600),
                tuple(index % 2 for index in range(200)),
                modern=True,
            )
            if large
            else axes.tzif()
        )
        binding = self.register(
            self.binding(
                self.selected_space,
                raw=raw,
                start="0" if large else "-10000",
                end="17193600" if large else "10000",
            )
        )
        marker = self.root / "actual-time-context.json"
        self.source.write_text(
            """from pathlib import Path
import json
from flow_sdk import DAG, task, context_ref
@task
def produce(key):
    assert key['time_axis']['axis_binding_id'].startswith('partition_time_axis:sha256:')
    Path(MARKER).write_text(json.dumps(key))
    return 42
@task
def report(value):
    return value
with DAG('time-consumer') as workflow:
    report(produce(context_ref('partition_key')))
""".replace("MARKER", repr(str(marker)))
        )
        self.selected_binding = "partition_time_axis:sha256:" + "f" * 64
        failed_intent = "command:r128:" + f"{41000:032x}"
        rejected = self.call(intent=failed_intent)
        self.assertEqual(
            json.loads(rejected.stdout)["error"]["code"], "ASSET_RECORD_NOT_FOUND"
        )
        self.assertFalse(marker.exists())
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )
        self.selected_binding = binding
        intent = "command:r128:" + f"{41001:032x}"
        response = self.call(intent=intent)
        with database(self.workspace / "metadata.sqlite") as connection:
            counts = {
                table: connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                for table in (
                    "source_commands",
                    "workflows",
                    "runtime_admissions",
                    "task_completions",
                )
            }
            pending = connection.execute(
                "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
            ).fetchone()[0]
        self.observations.append(
            dict(
                case=self.id(),
                stage="COMPOSED_CORRECTED_ATTEMPT",
                large_calendar=large,
                counts=counts,
                pending_source_commands=pending,
                marker_exists=marker.exists(),
                response=json.loads(response.stdout),
            )
        )
        self.assertEqual(response.returncode, 0, response.stdout + response.stderr)
        envelope = json.loads(response.stdout)
        data = envelope["data"]
        observed = json.loads(marker.read_text())
        pin = observed["time_axis"]
        self.assertEqual(pin["axis_binding_id"], binding)
        self.assertEqual(pin["space_revision_id"], self.selected_space)
        self.assertEqual(pin["axis"], "hour")
        self.assertEqual(data["partition_time_axis"], pin)
        self.assertEqual(
            data["workflow"]["reuse"]["reason"], "TIME_BINDING_NONREUSABLE"
        )
        self.assertEqual(set(data["workflow"]["tasks"]), {"produce", "report"})
        self.assertEqual(
            data["workflow"]["tasks"]["report"]["outputs"]["result"]["result"][
                "payload"
            ]["value"],
            dict(tag="int", decimal="42"),
        )
        for unit in data["workflow"]["plan"]["payload"]["units"]:
            self.assertIn(binding, unit["unit"]["partition_key"])
        with database(self.workspace / "metadata.sqlite") as connection:
            for row in connection.execute("SELECT body FROM runtime_admissions"):
                admission = json.loads(row[0])
                entries = admission["context"]["runtime_context"]["partition_key"][
                    "value"
                ]["entries"]["time_axis"]["entries"]
                self.assertEqual(
                    {key: value["value"] for key, value in entries.items()}, pin
                )
        self.source.unlink()
        before = marker.read_bytes()
        inspected = self.call("inspect", intent=intent, interpreter="/nonexistent")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)["data"], data)
        replay = self.call(intent=intent)
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout), envelope)
        self.assertEqual(marker.read_bytes(), before)
        self.observations.append(
            dict(
                case=self.id(),
                scope="ACTUAL_TIME_PINNED_WORKFLOW",
                large_calendar=large,
                rejected=json.loads(rejected.stdout),
                result=envelope,
                observed=observed,
            )
        )

    def test_composed_time_workflow_rejects_corrects_executes_and_replays(self):
        self.journey(False)

    def test_original_multitransition_time_workflow_rejects_corrects_executes_and_replays(
        self,
    ):
        self.journey(True)

    def test_time_pins_never_reuse_equal_results_while_label_only_reuse_is_preserved(
        self,
    ):
        self.selected_space, _ = self.space([(400, "a")])
        first = self.register(self.binding(self.selected_space))
        changed = self.register(
            self.binding(self.selected_space, start="-9000", end="9000")
        )
        self.assertNotEqual(first, changed)
        self.source.write_text("""from flow_sdk import DAG,task
@task(reuse=True)
def pure():
    return 42
with DAG('eligible') as workflow:
    pure()
""")
        self.reuse = True
        runs = []
        for index, pin in enumerate((first, first, changed, None, None)):
            self.selected_binding = pin
            intent = "command:r128:" + f"{41200 + index:032x}"
            response = self.call(intent=intent)
            self.assertEqual(response.returncode, 0, response.stdout + response.stderr)
            envelope = json.loads(response.stdout)
            workflow = envelope["data"]["workflow"]
            self.assertEqual(
                workflow["reuse"]["action"], "REUSE" if index == 4 else "EXECUTE"
            )
            if pin is not None:
                self.assertEqual(
                    workflow["reuse"]["reason"], "TIME_BINDING_NONREUSABLE"
                )
                self.assertIsNone(workflow["reuse"]["key"])
                self.assertEqual(
                    envelope["data"]["partition_time_axis"]["axis_binding_id"], pin
                )
            else:
                self.assertNotIn("partition_time_axis", envelope["data"])
            runs.append((intent, pin, envelope))
        result_ids = {
            entry[2]["data"]["workflow"]["tasks"]["pure"]["outputs"]["result"][
                "result"
            ]["record_id"]
            for entry in runs
        }
        self.assertEqual(len(result_ids), 1)
        self.assertNotEqual(
            runs[0][2]["data"]["partition_time_axis"]["calendar_contract_id"],
            runs[2][2]["data"]["partition_time_axis"]["calendar_contract_id"],
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                4,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
                ).fetchone()[0],
                0,
            )
        self.source.unlink()
        for intent, pin, envelope in runs:
            self.selected_binding = pin
            replay = self.call(intent=intent)
            self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
            self.assertEqual(json.loads(replay.stdout), envelope)
        self.observations.append(
            dict(
                case=self.id(),
                scope="TYPED_CONSERVATIVE_NONREUSE_LABEL_CONTROL",
                runs=[entry[2] for entry in runs],
                physical_completions=4,
                equal_result_ids=sorted(result_ids),
            )
        )

    def test_wrong_space_and_corrupt_time_pins_refuse_before_source_and_normal_use_continues(
        self,
    ):
        self.selected_space, _ = self.space([(400, "a")])
        other, _ = self.space([(400, "a"), (401, "a")])
        self.selected_binding = self.register(self.binding(other))
        self.source.write_text(
            "from flow_sdk import DAG,task\n@task\ndef pure(): return 7\nwith DAG('next') as workflow: pure()\n"
        )
        rejected = self.call(intent="command:r128:" + f"{41300:032x}")
        self.assertEqual(
            json.loads(rejected.stdout)["error"]["code"], "TIME_AXIS_SELECTION_MISMATCH"
        )
        proper = self.register(self.binding(self.selected_space))
        self.selected_binding = proper
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM source_commands").fetchone()[
                    0
                ],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )
            original = connection.execute(
                "SELECT body_digest FROM records WHERE record_id=?", (proper,)
            ).fetchone()[0]
            connection.execute(
                "UPDATE records SET body_digest=? WHERE record_id=?",
                ("sha256:" + "0" * 64, proper),
            )
        corrupt = self.call(intent="command:r128:" + f"{41301:032x}")
        self.assertEqual(json.loads(corrupt.stdout)["error"]["code"], "CORRUPT_STORE")
        # Unrelated corrupt metadata is not implicitly selected by normal work.
        self.selected_binding = None
        normal = self.call(intent="command:r128:" + f"{41302:032x}")
        self.assertEqual(normal.returncode, 0, normal.stdout + normal.stderr)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                1,
            )
        self.observations.append(
            dict(
                case=self.id(),
                scope="INVALID_TIME_PIN_DOES_NOT_STRAND_SOURCE",
                wrong_space=json.loads(rejected.stdout),
                corrupt=json.loads(corrupt.stdout),
                normal=json.loads(normal.stdout),
                prior_digest=original,
            )
        )

    def test_direct_child_cannot_drop_or_substitute_the_parent_time_pin(self):
        outcomes = []
        for change in ("drop", "substitute", "matching"):
            if outcomes:
                self.setUp()
            self.selected_space, _ = self.space([(400, "a")])
            first = self.register(self.binding(self.selected_space))
            second = self.register(
                self.binding(self.selected_space, start="-9000", end="9000")
            )
            self.selected_binding = first
            self.source.write_text(
                "from flow_sdk import DAG,task\n@task\ndef pure(): return 42\nwith DAG('direct') as workflow: pure()\n"
            )
            request = self.direct_input(
                dict(
                    space_revision_id=self.selected_space,
                    member_index=0,
                    time_axis_binding_id=first,
                )
            )
            request["workflow_command"]["arguments"]["partition"] = copy.deepcopy(
                request["workflow_command"]["arguments"]["partition"]
            )
            if change == "drop":
                request["workflow_command"]["arguments"]["partition"].pop(
                    "time_axis_binding_id"
                )
            elif change == "substitute":
                request["workflow_command"]["arguments"]["partition"][
                    "time_axis_binding_id"
                ] = second
            path = self.root / "direct-time.json"
            path.write_text(json.dumps(request))
            result = subprocess.run(
                [
                    str(self.direct),
                    "workflow",
                    str(self.workspace),
                    str(self.profile),
                    str(path),
                ],
                capture_output=True,
                text=True,
                timeout=20,
            )
            code = json.loads(result.stdout)["error"]["code"]
            self.assertEqual(
                code,
                "CONSTRUCTION_NOT_FOUND"
                if change == "matching"
                else "WORKFLOW_SCOPE_MISMATCH",
            )
            with database(self.workspace / "metadata.sqlite") as connection:
                self.assertEqual(
                    connection.execute("SELECT count(*) FROM workflows").fetchone()[0],
                    0,
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT count(*) FROM runtime_admissions"
                    ).fetchone()[0],
                    0,
                )
            outcomes.append(
                dict(
                    change=change, code=code, stdout=result.stdout, stderr=result.stderr
                )
            )
        self.observations.append(
            dict(
                case=self.id(),
                scope="NATIVE_PARENT_TIME_PIN_EQUALITY",
                outcomes=outcomes,
            )
        )

    def test_partition_invocation_two_has_a_matched_time_binding_predecessor(self):
        use_time_invocation_reader(self)
        previous = owned_reader(
            self,
            "qualification/progress/LF-T011/time-axes-development-v1/receipt.json",
            "invocation-one-reader",
        )
        old_workspace = self.root / "invocation-one-workspace"
        initialized = subprocess.run(
            [
                str(previous),
                "init",
                "--workspace",
                str(old_workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "e" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        old = json.loads((old_workspace / "format.json").read_bytes()[5:])
        new = json.loads((self.workspace / "format.json").read_bytes()[5:])
        first = copy.deepcopy(old["record_contracts"])
        second = copy.deepcopy(new["record_contracts"])
        self.assertEqual(first["required_contracts"].pop("partition-invocation"), 1)
        self.assertEqual(second["required_contracts"].pop("partition-invocation"), 2)
        self.assertEqual(first, second)
        for key in ("ddl_source_digest", "schema_digest", "schema_version"):
            self.assertEqual(old[key], new[key])
        space, _ = self.space([(400, "a")])
        for executable, workspace in (
            (self.flow, old_workspace),
            (previous, self.workspace),
        ):
            before = {
                path.name: path.read_bytes()
                for path in workspace.iterdir()
                if path.is_file()
            }
            refused = subprocess.run(
                [
                    str(executable),
                    "asset",
                    "inspect",
                    space,
                    "--workspace",
                    str(workspace),
                    "--profile",
                    str(self.profile),
                    "--candidate-profile",
                    "--json",
                ],
                capture_output=True,
                text=True,
                timeout=20,
            )
            self.assertEqual(
                json.loads(refused.stdout)["error"]["code"],
                "UNSUPPORTED_STORE_CONTRACT",
            )
            self.assertEqual(
                {
                    path.name: path.read_bytes()
                    for path in workspace.iterdir()
                    if path.is_file()
                },
                before,
            )
        self.observations.append(
            dict(
                case=self.id(),
                scope="EXACT_PARTITION_INVOCATION_TWO_SUCCESSOR",
                old=old,
                new=new,
            )
        )

    def test_sdk_run_consumes_exact_time_pin_and_invalid_selection_is_atomic(self):
        self.selected_space, _ = self.space([(400, "a")])
        pin = self.register(self.binding(self.selected_space))
        self.source.write_text(
            "from flow_sdk import DAG,task\n@task(reuse=True)\ndef pure(): return 42\nwith DAG('sdk-time') as workflow: pure()\n"
        )
        sys.path.insert(0, str(ROOT / "python"))
        try:
            client = importlib.import_module("flow_sdk.client")
        finally:
            sys.path.pop(0)
        request = dict(
            source=str(self.source),
            workspace=str(self.workspace),
            profile=str(self.profile),
            interpreter=sys.executable,
            trust_project=True,
            candidate_profile=True,
            native_executable=str(self.flow),
            command_id="command:r128:" + f"{41400:032x}",
            reuse_eligible=True,
            partition=dict(
                space_revision_id=self.selected_space,
                member_index=0,
                time_axis_binding_id=pin,
            ),
        )
        unchanged = copy.deepcopy(request)
        response = client.run(request)
        self.assertIsNone(response["error"], response)
        self.assertEqual(
            response["data"]["partition_time_axis"]["axis_binding_id"], pin
        )
        self.assertEqual(
            response["data"]["workflow"]["reuse"]["reason"], "TIME_BINDING_NONREUSABLE"
        )
        self.assertEqual(request, unchanged)
        for invalid in (
            None,
            True,
            7,
            [],
            "partition_time_axis:sha256:short",
            self.selected_space,
        ):
            bad = copy.deepcopy(request)
            bad["partition"]["time_axis_binding_id"] = invalid
            before = copy.deepcopy(bad)
            with mock.patch.object(
                client.subprocess,
                "run",
                side_effect=AssertionError(
                    "invalid selection reached native invocation"
                ),
            ):
                with self.assertRaises(ValueError):
                    client.run(bad)
            self.assertEqual(bad, before)
        self.observations.append(
            dict(
                case=self.id(),
                scope="SDK_TIME_SELECTION_TRANSPORT_ATOMICITY",
                result=response,
            )
        )


if __name__ == "__main__":
    unittest.main()
