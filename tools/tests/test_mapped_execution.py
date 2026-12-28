"""Real mapped DATA workers through the ordinary native SOURCE workflow path."""

import json
import os
import copy
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from fixture_retention import retain

from jsonschema import Draft202012Validator
import test_asset_authoring as authoring
import test_asset_registry as registry
import test_time_axes as axes
from store_fixtures import database
from reader_fixtures import bind_reader, reader_workspace
from wall_clock_profile import is_wall_clock_incidental, wall_clock_incidental, write_wall_clock_profile


ROOT = authoring.fixture.ROOT


class MappedExecution(unittest.TestCase):
    setUpClass = classmethod(authoring.AssetAuthoring.setUpClass.__func__)
    tearDownClass = classmethod(authoring.AssetAuthoring.tearDownClass.__func__)
    asset = registry.AssetRegistry.asset
    seal = registry.AssetRegistry.seal
    register = registry.AssetRegistry.register
    capture = authoring.AssetAuthoring.capture
    call = authoring.AssetAuthoring.call
    prepare_yaml = authoring.AssetAuthoring.prepare_yaml

    def setUp(self):
        if (
            self._testMethodName
            == "test_python_and_prepared_yaml_execute_same_mapping_through_thin_sdk"
        ):
            self.profile = ROOT / "profiles/candidates/prepared-python-linux-dx008.json"
        # The composed workspace is removed at unittest cleanup, pass or fail;
        # FLOW_NATIVE_TEST_RETAIN_FIXTURES keeps a copy for debugging. Engine
        # process/stage cleanup is asserted separately.
        temporary = tempfile.TemporaryDirectory(
            prefix="mapped-execution-",
            dir=os.environ.get("FLOW_NATIVE_TEST_FIXTURE_ROOT", ROOT / "target"),
        )
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        root = self.root
        self.addCleanup(lambda: retain(root, "mapped-execution/" + root.name))
        self.workspace = self.root / "workspace"
        self.source = self.root / "mapped.py"
        self.profile = getattr(
            self, "profile", ROOT / "profiles/candidates/prepared-python-linux.json"
        )
        if is_wall_clock_incidental(self):
            # As in source_journey.setup_workspace: a marked class binds the
            # selected candidate with only its wall-clock lifetimes raised.
            self.profile = write_wall_clock_profile(
                self.profile, self.root / "wall-clock-profile.json"
            )
        self.next_intent = 100
        self.validator = Draft202012Validator(
            json.loads((ROOT / "schemas/records.schema.json").read_bytes())
        )
        initialized = subprocess.run(
            [
                str(self.flow),
                "init",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "a" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        self.observations.append(dict(case=self.id(), workspace=str(self.root)))

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        argv = authoring.AssetAuthoring.argv(
            self, operation, intent, trust, interpreter
        )
        if operation == "run" and hasattr(self, "assignments_file"):
            argv += [
                "--task-partitions",
                str(self.assignments_file),
                "--partition-space",
                self.day_space,
                "--partition-index",
                "0",
                "--partition-time-axis",
                self.day_time,
            ]
        return argv

    def prepare_mapped(self):
        hour_space = self.register(
            self.seal(
                "partition_space",
                dict(
                    axes=["hour"],
                    members=[
                        dict(hour=dict(tag="int", decimal="0")),
                        dict(hour=dict(tag="int", decimal="3600")),
                    ],
                ),
            )
        )
        self.day_space = self.register(
            self.seal(
                "partition_space",
                dict(axes=["day"], members=[dict(day=dict(tag="int", decimal="0"))]),
            )
        )
        raw = axes.tzif(times=(), offsets=(0,), kinds=()).hex()
        hour_time = self.register(
            self.seal(
                "partition_time_axis",
                dict(
                    space_revision_id=hour_space,
                    axis="hour",
                    tzif_hex=raw,
                    start_utc="0",
                    end_utc="86400",
                ),
            )
        )
        self.day_time = self.register(
            self.seal(
                "partition_time_axis",
                dict(
                    space_revision_id=self.day_space,
                    axis="day",
                    tzif_hex=raw,
                    start_utc="0",
                    end_utc="86400",
                ),
            )
        )
        relation = self.register(
            self.seal(
                "partition_mapping",
                dict(
                    source_space_revision_id=hour_space,
                    target_space_revision_id=self.day_space,
                    pairs=[[0, 0], [1, 0]],
                ),
            )
        )
        assignments = {
            path: dict(
                space_revision_id=hour_space,
                member_index=index,
                time_axis_binding_id=hour_time,
            )
            for index, path in enumerate(("hour_a", "hour_b"))
        }
        self.assignments_file = self.root / "assignments.json"
        self.assignments_file.write_text(json.dumps(assignments))
        self.assignments = assignments
        self.relation = relation
        self.source.write_text(f"""from rflow import DAG,asset,AssetKey,context_ref
@asset(key=AssetKey('demo',['hour_a']))
def hour_a(coordinate):
    assert coordinate['values']['hour'] == 0
    return 7
@asset(key=AssetKey('demo',['hour_b']))
def hour_b(coordinate):
    assert coordinate['values']['hour'] == 3600
    return 7
@asset(key=AssetKey('demo',['day_total']))
def day_total(first,second,coordinate):
    assert coordinate['values']['day'] == 0
    return first+second
with DAG('mapped') as workflow:
    first=hour_a(context_ref('partition_key'))
    second=hour_b(context_ref('partition_key'))
    day_total(first.mapped({relation!r}),second.mapped({relation!r}),context_ref('partition_key'))
""")

    # Mapping, replay and refusal oracles, not elapsed time: setUp binds the
    # candidate with only its wall-clock lifetimes raised (wall_clock_profile.py).
    # The populated-reader compatibility case keeps it.
    @wall_clock_incidental
    def test_two_hourly_workers_feed_one_day_with_actual_coordinates_and_replay(self):
        self.prepare_mapped()
        assignments = self.assignments
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        data = json.loads(result.stdout)["data"]
        workflow = data["workflow"]
        self.assertEqual(workflow["execution"], "SUCCEEDED")
        self.assertEqual(set(workflow["tasks"]), {"hour_a", "hour_b", "day_total"})
        expected = dict(
            assignments,
            day_total=dict(
                space_revision_id=self.day_space,
                member_index=0,
                time_axis_binding_id=self.day_time,
            ),
        )
        for path, receipt in workflow["tasks"].items():
            self.assertEqual(
                receipt["command"]["arguments"]["partition"], expected[path]
            )
            self.assertEqual(receipt["execution"], "SUCCEEDED")
            self.assertEqual(receipt["shutdown"], "QUIESCENT")
            self.assertTrue(receipt["resources_released"])
        units = workflow["plan"]["payload"]["units"]
        for unit in units:
            coordinate = expected[unit["unit"]["task_path"]]
            key = f"{coordinate['space_revision_id']}#{coordinate['member_index']}@{coordinate['time_axis_binding_id']}"
            self.assertEqual(unit["unit"]["partition_key"], key)
            for prerequisite in unit["dependency_units"]:
                coordinate = expected[prerequisite["task_path"]]
                self.assertEqual(
                    prerequisite["partition_key"],
                    f"{coordinate['space_revision_id']}#{coordinate['member_index']}@{coordinate['time_axis_binding_id']}",
                )
        self.assertEqual(
            workflow["tasks"]["day_total"]["outputs"]["result"]["result"]["payload"][
                "value"
            ],
            dict(tag="int", decimal="14"),
        )
        materializations = {
            path: self.capture(path, 500 + index) for index, path in enumerate(expected)
        }
        coordinates = {
            "hour_a": dict(
                space_revision_id=assignments["hour_a"]["space_revision_id"],
                values=dict(hour=dict(tag="int", decimal="0")),
            ),
            "hour_b": dict(
                space_revision_id=assignments["hour_b"]["space_revision_id"],
                values=dict(hour=dict(tag="int", decimal="3600")),
            ),
            "day_total": dict(
                space_revision_id=self.day_space,
                values=dict(day=dict(tag="int", decimal="0")),
            ),
        }
        for path, materialized in materializations.items():
            self.assertEqual(
                materialized["payload"]["partition"],
                coordinates[path],
            )
            persisted = self.asset("inspect", materialized["record_id"])["data"][
                "record"
            ]
            self.assertEqual(persisted, materialized)
            self.assertEqual(persisted["payload"]["partition"], coordinates[path])
        self.assertNotEqual(coordinates["hour_a"], coordinates["hour_b"])
        self.source.unlink()
        dependencies = self.asset(
            "dependencies", materializations["day_total"]["record_id"]
        )["data"]
        self.assertEqual(dependencies["scope"], "DIRECT_OBSERVED_DATA_INPUTS")
        for name, producer_path in (("first", "hour_a"), ("second", "hour_b")):
            proof = dependencies["inputs"][name]["proof"]
            self.assertEqual(
                proof["producer_command_id"],
                workflow["tasks"][producer_path]["command"]["command_id"],
            )
            self.assertEqual(proof["mapping_relation_id"], self.relation)
            self.assertEqual(
                proof["producer_partition_selection"], expected[producer_path]
            )
            self.assertEqual(
                proof["consumer_partition_selection"], expected["day_total"]
            )
        inspected = self.call("inspect")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)["data"], data)
        replay = self.call()
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["data"], data)
        self.observations.append(dict(case=self.id(), completed=True))

    @wall_clock_incidental
    def test_excluded_named_pair_refuses_before_workers_and_correction_runs_in_same_workspace(
        self,
    ):
        self.prepare_mapped()
        original = self.source.read_text()
        excluded = self.register(
            self.seal(
                "partition_mapping",
                dict(
                    source_space_revision_id=self.assignments["hour_a"][
                        "space_revision_id"
                    ],
                    target_space_revision_id=self.day_space,
                    pairs=[[0, 0]],
                ),
            )
        )
        self.source.write_text(original.replace(self.relation, excluded))
        rejected_intent = "command:r128:" + "c" * 32
        refused = self.call(intent=rejected_intent)
        self.assertNotEqual(refused.returncode, 0)
        self.assertEqual(
            json.loads(refused.stdout)["error"]["code"],
            "PARTITION_MAPPING_PAIR_EXCLUDED",
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute("SELECT count(*) FROM workflows").fetchone()[0], 0
            )
        self.source.write_text(original)
        corrected = self.call()
        self.assertEqual(corrected.returncode, 0, corrected.stdout + corrected.stderr)
        data = json.loads(corrected.stdout)["data"]
        self.assertEqual(data["workflow"]["execution"], "SUCCEEDED")
        self.assertEqual(
            data["workflow"]["tasks"]["day_total"]["outputs"]["result"]["result"][
                "payload"
            ]["value"],
            dict(tag="int", decimal="14"),
        )
        self.source.unlink()
        self.assertEqual(json.loads(self.call("inspect").stdout)["data"], data)
        for operation in ("run", "inspect"):
            replay = self.call(operation, intent=rejected_intent)
            self.assertNotEqual(replay.returncode, 0, replay.stdout + replay.stderr)
            self.assertEqual(
                json.loads(replay.stdout)["error"]["code"],
                "PARTITION_MAPPING_PAIR_EXCLUDED",
            )
        self.observations.append(dict(case=self.id(), completed=True))

    @wall_clock_incidental
    def test_failed_hour_is_not_replaced_by_equal_result_from_other_hour(self):
        self.prepare_mapped()
        self.source.write_text(
            self.source.read_text().replace(
                "assert coordinate['values']['hour'] == 3600",
                "raise RuntimeError('hour unavailable')",
            )
        )
        failed = self.call()
        self.assertEqual(failed.returncode, 5, failed.stdout + failed.stderr)
        envelope = json.loads(failed.stdout)
        self.assertEqual(envelope["error"]["code"], "EXECUTION_FAILED")
        data = envelope["data"]
        self.assertEqual(data["workflow"]["execution"], "FAILED")
        self.assertNotIn("day_total", data["workflow"]["tasks"])
        with database(self.workspace / "metadata.sqlite") as connection:
            admitted = [
                json.loads(row[0])["command"]["arguments"]["task_path"]
                for row in connection.execute("SELECT body FROM runtime_admissions")
            ]
        self.assertEqual(set(admitted), {"hour_a", "hour_b"})
        self.source.unlink()
        inspected = self.call("inspect")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)["data"], data)
        self.observations.append(dict(case=self.id(), completed=True))

    @wall_clock_incidental
    def test_substituted_endpoint_time_pin_refuses_before_source_intent(self):
        self.prepare_mapped()
        self.assignments["hour_b"]["time_axis_binding_id"] = self.day_time
        self.assignments_file.write_text(json.dumps(self.assignments))
        with database(self.workspace / "metadata.sqlite") as connection:
            before = list(
                connection.execute(
                    "SELECT sequence,kind,entity_id,body_digest FROM facts WHERE kind!='OWNER_ACQUIRED' ORDER BY sequence"
                )
            )
            records = list(
                connection.execute(
                    "SELECT record_id,body_digest FROM records ORDER BY record_id"
                )
            )
        refused = self.call()
        self.assertNotEqual(refused.returncode, 0)
        self.assertEqual(
            json.loads(refused.stdout)["error"]["code"], "TIME_AXIS_SELECTION_MISMATCH"
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                list(
                    connection.execute(
                        "SELECT sequence,kind,entity_id,body_digest FROM facts WHERE kind!='OWNER_ACQUIRED' ORDER BY sequence"
                    )
                ),
                before,
            )
            self.assertEqual(
                list(
                    connection.execute(
                        "SELECT record_id,body_digest FROM records ORDER BY record_id"
                    )
                ),
                records,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM facts WHERE kind='SOURCE_COMMAND_INTENDED'"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )

        self.observations.append(dict(case=self.id(), completed=True))

    def test_populated_invocation_two_and_three_match_only_their_own_readers(self):
        current = self.flow
        current_workspace = self.workspace
        predecessor = reader_workspace(
            self, "time-windows-invocation-2", "invocation-two-workspace"
        )
        previous, old_workspace = predecessor.flow, predecessor.workspace
        predecessor.source.write_text("""from rflow import DAG,asset,AssetKey
@asset(key=AssetKey('demo',['legacy']))
def legacy(): return 7
with DAG('legacy') as workflow: legacy()
""")
        old_result = predecessor.call()
        self.assertEqual(
            old_result.returncode, 0, old_result.stdout + old_result.stderr
        )
        old_data = json.loads(old_result.stdout)["data"]
        predecessor.source.unlink()
        old_inspected = predecessor.call("inspect")
        self.assertEqual(
            old_inspected.returncode, 0, old_inspected.stdout + old_inspected.stderr
        )
        self.assertEqual(json.loads(old_inspected.stdout)["data"], old_data)

        self.prepare_mapped()
        new_result = self.call()
        self.assertEqual(
            new_result.returncode, 0, new_result.stdout + new_result.stderr
        )
        new_data = json.loads(new_result.stdout)["data"]
        self.assertEqual(new_data["workflow"]["execution"], "SUCCEEDED")
        self.source.unlink()
        self.assertEqual(json.loads(self.call("inspect").stdout)["data"], new_data)
        old = json.loads((old_workspace / "format.json").read_bytes()[5:])
        new = json.loads((current_workspace / "format.json").read_bytes()[5:])
        first, second = (
            copy.deepcopy(old["record_contracts"]),
            copy.deepcopy(new["record_contracts"]),
        )
        self.assertEqual(first["required_contracts"].pop("partition-invocation"), 2)
        self.assertEqual(second["required_contracts"].pop("partition-invocation"), 3)
        # This current reader also requires the separately activated window
        # fence. The dedicated invocation3/window fixture isolates that boundary;
        # this older invocation2 control still compares every other exact field.
        self.assertNotIn("partition-window-inputs", first["required_contracts"])
        self.assertEqual(second["required_contracts"].pop("partition-window-inputs"), 1)
        self.assertEqual(first["required_contracts"].pop("partition-time"), 1)
        self.assertEqual(second["required_contracts"].pop("partition-time"), 2)
        # Explicit successor requirements, not a wildcard tolerance of unknown
        # contracts. Crossed-reader refusals and physical-header checks remain.
        for name in (
            "partition-predecessors", "workflow-members", "workflow-unstarted-cancel",
            "workflow-cancel-outcome", "keyed-discovery", "workflow-keyed-expansion-seal",
            "builder-cycle-diagnostic", "blueprint-provenance",
        ):
            self.assertNotIn(name, first["required_contracts"])
            self.assertEqual(second["required_contracts"].pop(name), 1)
        self.assertEqual(first, second)
        for key in ("ddl_source_digest", "schema_digest", "schema_version"):
            self.assertEqual(old[key], new[key])
        for executable, workspace in (
            (current, old_workspace),
            (previous, current_workspace),
        ):
            before = {
                path.name: path.read_bytes()
                for path in workspace.iterdir()
                if path.is_file()
            }
            refused = bind_reader(self, executable, workspace).call("inspect")
            self.assertNotEqual(refused.returncode, 0)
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
                scope="POPULATED_INVOCATION_TWO_THREE_READERS",
                completed=True,
                old=old,
                new=new,
                crossed_no_mutation=True,
            )
        )

    @wall_clock_incidental
    def test_python_and_prepared_yaml_execute_same_mapping_through_thin_sdk(self):
        self.prepare_mapped()
        python_run = self.call()
        self.assertEqual(
            python_run.returncode, 0, python_run.stdout + python_run.stderr
        )
        python_data = json.loads(python_run.stdout)["data"]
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
"""
        module = """from rflow import TaskContext,task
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
        script = (
            f"import sys,json;sys.path.insert(0,{str(ROOT / 'python')!r});"
            f"from rflow import run;print(json.dumps(run({request!r})))"
        )
        sdk_run = subprocess.run(
            [sys.executable, "-I", "-S", "-c", script],
            capture_output=True,
            text=True,
        )
        self.assertEqual(sdk_run.returncode, 0, sdk_run.stdout + sdk_run.stderr)
        envelope = json.loads(sdk_run.stdout)
        self.assertIsNone(envelope["error"], sdk_run.stdout + sdk_run.stderr)
        self.observations.append(
            dict(
                case=self.id(),
                sdk_request=request,
                sdk_response=envelope,
                exit_code=sdk_run.returncode,
            )
        )
        yaml_data = envelope["data"]
        for path in ("hour_a", "hour_b", "day_total"):
            first = python_data["workflow"]["tasks"][path]
            second = yaml_data["workflow"]["tasks"][path]
            self.assertEqual(second["execution"], "SUCCEEDED")
            self.assertEqual(second["shutdown"], "QUIESCENT")
            self.assertTrue(second["resources_released"])
            self.assertEqual(
                first["command"]["arguments"]["partition"],
                second["command"]["arguments"]["partition"],
            )
            self.assertEqual(
                first["outputs"]["result"]["result"],
                second["outputs"]["result"]["result"],
            )
        self.source.unlink()
        manifest.unlink()
        for module in modules:
            module.unlink()
        inspected = self.call("inspect", intent=intent)
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)["data"], yaml_data)
        self.observations.append(
            dict(
                case=self.id(),
                scope="MAPPED_PYTHON_YAML_SDK_EXECUTION_PARITY",
                completed=True,
                sdk_stdout=sdk_run.stdout,
                sdk_stderr=sdk_run.stderr,
            )
        )
