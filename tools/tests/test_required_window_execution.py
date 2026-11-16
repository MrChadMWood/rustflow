"""Actual finite workers with native required-window admission and replay."""

import json
import os
from pathlib import Path
import subprocess
import sys
import unittest

import test_mapped_execution as mapped
from reader_fixtures import owned_reader
from store_fixtures import database

ROOT = mapped.ROOT


class RequiredWindowExecution(unittest.TestCase):
    setUpClass = classmethod(mapped.MappedExecution.setUpClass.__func__)

    def setUp(self):
        if (
            self._testMethodName
            == "test_actual_python_yaml_sdk_windows_and_source_free_materializations"
        ):
            self.profile = ROOT / "profiles/candidates/prepared-python-linux-dx008.json"
        mapped.MappedExecution.setUp(self)

    argv = mapped.MappedExecution.argv
    call = mapped.MappedExecution.call
    asset = mapped.MappedExecution.asset
    seal = mapped.MappedExecution.seal
    register = mapped.MappedExecution.register
    capture = mapped.MappedExecution.capture
    prepare_mapped = mapped.MappedExecution.prepare_mapped
    prepare_yaml = mapped.MappedExecution.prepare_yaml

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_REQUIRED_WINDOW_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="NATIVE_REQUIRED_WINDOW_EXECUTION",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")

    def prepare_windows(self):
        self.prepare_mapped()
        pin = self.assignments["hour_a"]["time_axis_binding_id"]
        self.windows = {
            "day": dict(
                input_names=["first", "second"],
                window=dict(
                    axis_binding_id=pin,
                    grain="DAY",
                    anchor_local_seconds="0",
                    preceding_grains="0",
                ),
            ),
            "first_hour": dict(
                input_names=["first"],
                window=dict(
                    axis_binding_id=pin,
                    grain="HOUR",
                    anchor_local_seconds="0",
                    preceding_grains="0",
                ),
            ),
        }
        declarations = ",\n".join(
            f"        {name!r}: RequiredInputWindow(input_names={tuple(group['input_names'])!r}, "
            + ", ".join(f"{key}={value!r}" for key, value in group["window"].items())
            + ")"
            for name, group in self.windows.items()
        )
        source = self.source.read_text().replace(
            "DAG,asset,AssetKey,context_ref",
            "DAG,asset,AssetKey,context_ref,RequiredInputWindow",
        )
        source = source.replace(
            "@asset(key=AssetKey('demo',['day_total']))",
            "@asset(\n    key=AssetKey('demo',['day_total']),\n    input_windows={\n"
            + declarations
            + "\n    },\n)",
        )
        self.source.write_text(source)

    def check_result(self, data):
        self.assertEqual(data["workflow"]["execution"], "SUCCEEDED")
        for task in data["workflow"]["tasks"].values():
            self.assertEqual(task["execution"], "SUCCEEDED")
            self.assertEqual(task["shutdown"], "QUIESCENT")
            self.assertTrue(task["resources_released"])
        self.assertEqual(
            data["workflow"]["tasks"]["day_total"]["outputs"]["result"]["result"][
                "payload"
            ]["value"],
            dict(tag="int", decimal="14"),
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            definitions = [
                json.loads(row[0])["definition"]
                for row in connection.execute("SELECT body FROM constructions")
            ]
        for definition in definitions:
            task = next(
                task
                for task in definition["payload"]["tasks"]
                if task["path"] == "day_total"
            )
            self.assertEqual(task["input_windows"], self.windows)
        return definitions

    def capture_coordinates(self, intent, start):
        materializations = {
            path: self.capture(path, start + index, source_intent=intent)
            for index, path in enumerate(("hour_a", "hour_b", "day_total"))
        }
        expected = {
            "hour_a": dict(
                space_revision_id=self.assignments["hour_a"]["space_revision_id"],
                values=dict(hour=dict(tag="int", decimal="0")),
            ),
            "hour_b": dict(
                space_revision_id=self.assignments["hour_b"]["space_revision_id"],
                values=dict(hour=dict(tag="int", decimal="3600")),
            ),
            "day_total": dict(
                space_revision_id=self.day_space,
                values=dict(day=dict(tag="int", decimal="0")),
            ),
        }
        for path, record in materializations.items():
            self.assertEqual(record["payload"]["partition"], expected[path])
            persisted = self.asset("inspect", record["record_id"])["data"]["record"]
            self.assertEqual(persisted, record)
            self.assertEqual(persisted["payload"]["partition"], expected[path])
        self.assertNotEqual(
            materializations["hour_a"]["payload"]["partition"],
            materializations["hour_b"]["payload"]["partition"],
        )
        return materializations

    def test_actual_python_yaml_sdk_windows_and_source_free_materializations(self):
        self.prepare_windows()
        python = self.call()
        self.assertEqual(python.returncode, 0, python.stdout + python.stderr)
        python_data = json.loads(python.stdout)["data"]
        self.check_result(python_data)
        self.capture_coordinates("command:r128:" + "b" * 32, 600)
        pin = self.assignments["hour_a"]["time_axis_binding_id"]
        yaml = f"""schema_version: 1
dag_id: mapped
producers:
  hour_a:
    callable: tasks.hour_a
    assets:
      result: {{namespace: demo, path: [hour_a]}}
  hour_b:
    callable: tasks.hour_b
    assets:
      result: {{namespace: demo, path: [hour_b]}}
  day_total:
    callable: tasks.day_total
    inputs:
      first: {{task: hour_a, output: result, mapping_relation_id: '{self.relation}'}}
      second: {{task: hour_b, output: result, mapping_relation_id: '{self.relation}'}}
    assets:
      result: {{namespace: demo, path: [day_total]}}
    input_windows:
      day:
        input_names: [first, second]
        window: {{axis_binding_id: '{pin}', grain: DAY, anchor_local_seconds: '0', preceding_grains: '0'}}
      first_hour:
        input_names: [first]
        window: {{axis_binding_id: '{pin}', grain: HOUR, anchor_local_seconds: '0', preceding_grains: '0'}}
"""
        module = """from flow_sdk import TaskContext, task
@task
def hour_a(*, context: TaskContext):
    assert context.field('partition_key')['value']['values']['hour'] == 0
    return 7
@task
def hour_b(*, context: TaskContext):
    assert context.field('partition_key')['value']['values']['hour'] == 3600
    return 7
@task
def day_total(first, second, *, context: TaskContext):
    assert context.field('partition_key')['value']['values']['day'] == 0
    return first + second
"""
        manifest, modules = self.prepare_yaml(yaml, {"tasks": module})
        intent = "command:r128:" + "c" * 32
        request = dict(
            source=str(self.source),
            workspace=str(self.workspace),
            profile=str(self.profile),
            interpreter=sys.executable,
            native_executable=str(self.flow),
            trust_project=True,
            candidate_profile=True,
            prepared_project=True,
            command_id=intent,
            task_partitions=self.assignments,
            partition=dict(
                space_revision_id=self.day_space,
                member_index=0,
                time_axis_binding_id=self.day_time,
            ),
        )
        script = f"import sys,json;sys.path.insert(0,{str(ROOT / 'python')!r});from flow_sdk import run;print(json.dumps(run({request!r})))"
        result = subprocess.run(
            [sys.executable, "-I", "-S", "-c", script],
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        envelope = json.loads(result.stdout)
        self.observations.append(
            dict(
                case=self.id(),
                sdk_request=request,
                sdk_response=envelope,
                exit_code=result.returncode,
                sdk_stdout=result.stdout,
                sdk_stderr=result.stderr,
            )
        )
        self.assertIsNone(envelope["error"])
        data = envelope["data"]
        definitions = self.check_result(data)
        materializations = self.capture_coordinates(intent, 700)
        self.source.unlink()
        manifest.unlink()
        for path in modules:
            path.unlink()
        for operation in ("inspect", "run"):
            replay = self.call(operation, intent=intent)
            self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
            self.assertEqual(json.loads(replay.stdout)["data"], data)
        for record in materializations.values():
            self.assertEqual(
                self.asset("inspect", record["record_id"])["data"]["record"], record
            )
        self.observations.append(
            dict(
                case=self.id(),
                completed=True,
                actual_workers="PYTHON_AND_PREPARED_YAML",
                complete_persisted_coordinates=True,
                source_free_replay=True,
                native_window_definitions=definitions,
            )
        )

    def test_missing_window_member_refuses_before_workers_and_fresh_correction_replays(
        self,
    ):
        self.prepare_windows()
        marker = self.root / "window-worker.marker"
        source = self.source.read_text().replace(
            "from flow_sdk import", "from pathlib import Path\nfrom flow_sdk import", 1
        )
        source = source.replace(
            "    return 7",
            f"    Path({str(marker)!r}).write_text('worker')\n    return 7",
        )
        self.source.write_text(source)
        invalid = json.loads(self.assignments_file.read_text())
        invalid["hour_b"]["member_index"] = 0
        self.assignments_file.write_text(json.dumps(invalid))
        for operation in ("run", "inspect", "run"):
            refused = self.call(operation)
            self.assertNotEqual(refused.returncode, 0)
            self.assertEqual(
                json.loads(refused.stdout)["error"]["code"],
                "INPUT_WINDOW_MEMBER_SET_MISMATCH",
            )
            self.assertFalse(marker.exists())
        with database(self.workspace / "metadata.sqlite") as connection:
            admitted = [
                json.loads(row[0])["context"].get("task_path")
                for row in connection.execute("SELECT body FROM runtime_admissions")
            ]
        self.assertFalse(set(admitted) & {"hour_a", "hour_b", "day_total"})
        self.assignments_file.write_text(json.dumps(self.assignments))
        intent = "command:r128:" + "d" * 32
        corrected = self.call(intent=intent)
        self.assertEqual(corrected.returncode, 0, corrected.stdout + corrected.stderr)
        data = json.loads(corrected.stdout)["data"]
        self.check_result(data)
        self.assertTrue(marker.exists())
        self.capture_coordinates(intent, 800)
        stamp = marker.stat().st_mtime_ns
        self.source.unlink()
        for operation in ("inspect", "run"):
            replay = self.call(operation, intent=intent)
            self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
            self.assertEqual(json.loads(replay.stdout)["data"], data)
            self.assertEqual(marker.stat().st_mtime_ns, stamp)
        self.observations.append(
            dict(
                case=self.id(),
                completed=True,
                native_refusal="INPUT_WINDOW_MEMBER_SET_MISMATCH",
                refusal_before_workers=True,
                same_workspace_correction=True,
                source_free_replay=True,
                complete_persisted_coordinates=True,
            )
        )

    def test_populated_window_and_pre_window_invocation_three_readers_refuse_crossed_stores(
        self,
    ):
        current = owned_reader(
            self,
            "qualification/progress/LF-T011/future-calendars-development-v2/receipt.json",
            "historical-time-two-window-reader",
        )
        current_workspace = self.root / "historical-window-workspace"
        initialized = subprocess.run(
            [
                str(current),
                "init",
                "--workspace",
                str(current_workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "f" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        previous = owned_reader(
            self,
            "qualification/progress/LF-T011/mapped-inputs-development-v2/receipt.json",
            "pre-window-invocation-three",
        )
        old_workspace = self.root / "pre-window-workspace"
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
        for executable, workspace in (
            (previous, old_workspace),
            (current, current_workspace),
        ):
            self.flow, self.workspace = executable, workspace
            self.prepare_mapped()  # Omitted window fields still need matched readers.
            run = self.call()
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            inspected = self.call("inspect")
            self.assertEqual(
                inspected.returncode, 0, inspected.stdout + inspected.stderr
            )
        old = json.loads((old_workspace / "format.json").read_bytes()[5:])
        new = json.loads((current_workspace / "format.json").read_bytes()[5:])
        for header in (old, new):
            self.assertEqual(
                header["record_contracts"]["required_contracts"][
                    "partition-invocation"
                ],
                3,
            )
        self.assertNotIn(
            "partition-window-inputs", old["record_contracts"]["required_contracts"]
        )
        self.assertEqual(
            new["record_contracts"]["required_contracts"]["partition-window-inputs"], 1
        )
        self.assertEqual(
            old["record_contracts"]["required_contracts"]["partition-time"], 1
        )
        self.assertEqual(
            new["record_contracts"]["required_contracts"]["partition-time"], 2
        )
        for key in ("ddl_source_digest", "schema_digest", "schema_version"):
            self.assertEqual(old[key], new[key])
        for executable, workspace in (
            (current, old_workspace),
            (previous, current_workspace),
        ):
            before = {
                p.name: p.read_bytes() for p in workspace.iterdir() if p.is_file()
            }
            self.flow, self.workspace = executable, workspace
            refused = self.call("inspect")
            self.assertNotEqual(refused.returncode, 0)
            self.assertEqual(
                json.loads(refused.stdout)["error"]["code"],
                "UNSUPPORTED_STORE_CONTRACT",
            )
            self.assertEqual(
                {p.name: p.read_bytes() for p in workspace.iterdir() if p.is_file()},
                before,
            )
        self.observations.append(
            dict(
                case=self.id(),
                completed=True,
                invocation_three_preserved=True,
                window_contract=1,
                populated_matched_readers=True,
                crossed_no_mutation=True,
            )
        )
