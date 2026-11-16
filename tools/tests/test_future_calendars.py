"""Native partition-time:2 future rules, actual workers and retained history."""

import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest

import test_mapped_execution as mapped
import test_time_axes as axes
from reader_fixtures import owned_reader

ROOT = mapped.ROOT


class FutureCalendars(unittest.TestCase):
    setUpClass = classmethod(mapped.MappedExecution.setUpClass.__func__)

    def setUp(self):
        if (
            self._testMethodName
            == "test_actual_future_fold_workers_persist_exact_coordinates_and_replay_without_source"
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
    binding = axes.TimeAxes.binding
    application_state = axes.TimeAxes.application_state
    space = axes.TimeAxes.space

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_FUTURE_CALENDAR_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="NATIVE_FUTURE_CALENDARS", observations=cls.observations
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")

    def calendar_case(self):
        case = json.loads(
            (ROOT / "tests/fixtures/partitions/posix-calendar-libc-v2.json").read_text()
        )["cases"][2]
        self.assertEqual(case["rule"], "EST5EDT,M3.2.0,M11.1.0")
        return case

    def calendar_identity(self, raw, start, end):
        path = self.root / "calendar-identity.json"
        path.write_text(
            json.dumps(
                dict(
                    domain="contract",
                    payload=dict(
                        kind="PINNED_TZIF_CALENDAR_V2",
                        source_digest="sha256:" + hashlib.sha256(raw).hexdigest(),
                        start_utc=str(start),
                        end_utc=str(end),
                        future_rules="POSIX_TZIF_V2_V3_FINITE",
                        leap_seconds="REFUSED",
                    ),
                )
            )
        )
        result = subprocess.run(
            [
                str(self.flow),
                "identity",
                str(path),
                "--profile",
                str(self.profile),
                "--candidate-profile",
            ],
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return json.loads(result.stdout)["record_id"]

    def future_bytes(self, case, prefix_correction=0):
        intervals = case["intervals"]
        prefix = axes.tzif(
            times=(
                intervals[0]["start_utc"],
                intervals[0]["end_utc"] + prefix_correction,
                intervals[1]["end_utc"],
            ),
            offsets=(-18000, -14400),
            kinds=(0, 1, 0),
            modern=True,
        )
        return prefix[:-2] + b"\n" + case["rule"].encode("ascii") + b"\n"

    def test_registered_future_fold_gap_sparse_members_and_native_correction(self):
        case = self.calendar_case()
        raw = self.future_bytes(case, prefix_correction=600)
        spring, fall = case["intervals"][2]["end_utc"], case["intervals"][3]["end_utc"]
        fold, gap = fall - 18000 + 1800, spring - 18000 + 1800
        space, members = self.space(
            [(fold + 14400, "a"), (fold + 14400, "b"), (fold + 18000, "a")]
        )
        start, end = case["start_utc"], case["end_utc"]
        # An invalid last offset cannot be silently replaced by a valid footer.
        invalid = axes.tzif(modern=True)[:-2] + b"\nSTD0\n"
        rejected = self.binding(space, raw=invalid, start=str(start), end=str(end))
        # This candidate's explicit table starts earlier, but its last offset
        # contradicts the footer. Valid membership/horizon reach that boundary.
        before = self.application_state()
        refusal = self.asset("register", write=rejected, expected=2)
        self.assertEqual(refusal["error"]["code"], "TZIF_FOOTER_BOUNDARY_MISMATCH")
        self.assertEqual(self.application_state(), before)
        binding = self.register(
            self.binding(space, raw=raw, start=str(start), end=str(end))
        )
        contract = self.calendar_identity(raw, start, end)
        before = self.application_state()
        replies = []
        past = case["intervals"][0]["end_utc"] + 300
        for local, expected in [
            (gap, []),
            (fold, [fold + 14400, fold + 18000]),
            (past - 18000, [past]),
        ]:
            reply = self.asset(
                "time-axis",
                write=dict(axis_binding_id=binding, local_seconds=str(local)),
            )["data"]
            self.assertEqual(
                [int(row["utc_seconds"]) for row in reply["candidates"]], expected
            )
            self.assertEqual(reply["calendar_contract_id"], contract)
            for candidate in reply["candidates"]:
                self.assertEqual(
                    candidate["matching_member_indices"],
                    [
                        i
                        for i, member in enumerate(members)
                        if member["hour"]["decimal"] == candidate["utc_seconds"]
                    ],
                )
            replies.append(reply)
        self.assertEqual(len(replies[1]["candidates"][0]["matching_member_indices"]), 2)
        window = self.asset(
            "time-window",
            write=dict(
                axis_binding_id=binding,
                grain="HOUR",
                anchor_local_seconds=str(fold),
                preceding_grains="0",
            ),
        )["data"]
        self.assertEqual(window["subset"]["member_indices"], list(range(3)))
        days = []
        for local, duration, indices in [(gap, 23, []), (fold, 25, list(range(3)))]:
            reply = self.asset(
                "time-window",
                write=dict(
                    axis_binding_id=binding,
                    grain="DAY",
                    anchor_local_seconds=str(local),
                    preceding_grains="0",
                ),
            )["data"]
            self.assertEqual(
                sum(
                    int(part["end_utc"]) - int(part["start_utc"])
                    for part in reply["utc_intervals"]
                ),
                duration * 3600,
            )
            self.assertEqual(reply["subset"]["member_indices"], indices)
            self.assertEqual(reply["calendar_contract_id"], contract)
            days.append(reply)
        self.assertEqual(self.application_state(), before)
        self.observations.append(
            dict(
                case=self.id(),
                completed=True,
                native_refusal=refusal,
                calendar_contract_id=contract,
                replies=replies,
                window=window,
                future_day_windows=days,
                source_free_queries=True,
            )
        )

    def test_actual_future_fold_workers_persist_exact_coordinates_and_replay_without_source(
        self,
    ):
        case = self.calendar_case()
        raw = self.future_bytes(case)
        fall = case["intervals"][3]["end_utc"]
        local = fall - 18000 + 1800
        hours = [local + 14400, local + 18000]
        day = (
            local // 86400
        ) * 86400 + 14400  # local midnight, before the fall transition
        start, end = day - 86400, day + 3 * 86400
        hour_space = self.register(
            self.seal(
                "partition_space",
                dict(
                    axes=["hour"],
                    members=[
                        dict(hour=dict(tag="int", decimal=str(hour))) for hour in hours
                    ],
                ),
            )
        )
        self.day_space = self.register(
            self.seal(
                "partition_space",
                dict(
                    axes=["day"], members=[dict(day=dict(tag="int", decimal=str(day)))]
                ),
            )
        )
        hour_time = self.register(
            self.binding(hour_space, raw=raw, start=str(start), end=str(end))
        )
        self.day_time = self.register(
            self.binding(
                self.day_space, raw=raw, start=str(start), end=str(end), axis="day"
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
        self.assignments = {
            path: dict(
                space_revision_id=hour_space,
                member_index=index,
                time_axis_binding_id=hour_time,
            )
            for index, path in enumerate(("hour_a", "hour_b"))
        }
        self.assignments_file = self.root / "assignments.json"
        self.assignments_file.write_text(json.dumps(self.assignments))
        contract = self.calendar_identity(raw, start, end)
        self.source.write_text(f"""from flow_sdk import DAG, asset, AssetKey, RequiredInputWindow, context_ref
@asset(key=AssetKey('demo',['hour_a']))
def hour_a(coordinate):
    assert coordinate['values']['hour'] == {hours[0]}
    assert coordinate['time_axis']['calendar_contract_id'] == {contract!r}
    return 7
@asset(key=AssetKey('demo',['hour_b']))
def hour_b(coordinate):
    assert coordinate['values']['hour'] == {hours[1]}
    assert coordinate['time_axis']['calendar_contract_id'] == {contract!r}
    return 7
@asset(key=AssetKey('demo',['day_total']), input_windows={{'fold': RequiredInputWindow(
    input_names=('first','second'), axis_binding_id={hour_time!r}, grain='HOUR', anchor_local_seconds={str(local)!r})}})
def day_total(first,second,coordinate):
    assert coordinate['values']['day'] == {day}
    assert coordinate['time_axis']['calendar_contract_id'] == {contract!r}
    return first + second
with DAG('future') as workflow:
    a=hour_a(context_ref('partition_key'))
    b=hour_b(context_ref('partition_key'))
    day_total(a.mapped({relation!r}), b.mapped({relation!r}), context_ref('partition_key'))
""")
        request = dict(
            source=str(self.source),
            workspace=str(self.workspace),
            profile=str(self.profile),
            interpreter=sys.executable,
            native_executable=str(self.flow),
            trust_project=True,
            candidate_profile=True,
            command_id="command:r128:" + "b" * 32,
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
                frontend="PYTHON",
            )
        )
        self.assertIsNone(envelope["error"])
        data = envelope["data"]
        self.assertEqual(data["workflow"]["execution"], "SUCCEEDED")
        self.assertEqual(
            data["workflow"]["tasks"]["day_total"]["outputs"]["result"]["result"][
                "payload"
            ]["value"],
            dict(tag="int", decimal="14"),
        )
        records = {}
        for index, path in enumerate(("hour_a", "hour_b", "day_total")):
            task = data["workflow"]["tasks"][path]
            self.assertEqual(task["shutdown"], "QUIESCENT")
            self.assertTrue(task["resources_released"])
            record = self.capture(path, 700 + index)
            coordinate = dict(
                space_revision_id=hour_space if index < 2 else self.day_space,
                values={
                    "hour" if index < 2 else "day": dict(
                        tag="int", decimal=str(hours[index] if index < 2 else day)
                    )
                },
            )
            self.assertEqual(record["payload"]["partition"], coordinate)
            self.assertEqual(
                self.asset("inspect", record["record_id"])["data"]["record"], record
            )
            records[path] = record
        self.assertNotEqual(
            records["hour_a"]["payload"]["partition"],
            records["hour_b"]["payload"]["partition"],
        )
        self.source.unlink()
        for operation in ("inspect", "run"):
            replay = self.call(operation)
            self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
            self.assertEqual(json.loads(replay.stdout)["data"], data)
        for record in records.values():
            self.assertEqual(
                self.asset("inspect", record["record_id"])["data"]["record"], record
            )
        # A second genuine SOURCE shares equal Results, not authority. Its
        # consumer must authenticate both the new producers and original births.
        yaml = f"""schema_version: 1
dag_id: future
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
      first: {{task: hour_a, output: result, mapping_relation_id: '{relation}'}}
      second: {{task: hour_b, output: result, mapping_relation_id: '{relation}'}}
    assets:
      result: {{namespace: demo, path: [day_total]}}
    input_windows:
      fold:
        input_names: [first, second]
        window: {{axis_binding_id: '{hour_time}', grain: HOUR, anchor_local_seconds: '{local}', preceding_grains: '0'}}
"""
        module = f"""from flow_sdk import task, TaskContext
@task
def hour_a(*, context: TaskContext):
    coordinate = context.field('partition_key')['value']
    assert coordinate['values']['hour'] == {hours[0]}
    assert coordinate['time_axis']['calendar_contract_id'] == {contract!r}
    return 7
@task
def hour_b(*, context: TaskContext):
    coordinate = context.field('partition_key')['value']
    assert coordinate['values']['hour'] == {hours[1]}
    assert coordinate['time_axis']['calendar_contract_id'] == {contract!r}
    return 7
@task
def day_total(first, second, *, context: TaskContext):
    coordinate = context.field('partition_key')['value']
    assert coordinate['values']['day'] == {day}
    assert coordinate['time_axis']['calendar_contract_id'] == {contract!r}
    return first + second
"""
        manifest, modules = self.prepare_yaml(yaml, {"tasks": module})
        intent = "command:r128:" + "c" * 32
        prepared_request = dict(
            request, source=str(self.source), command_id=intent, prepared_project=True
        )
        script = f"import sys,json;sys.path.insert(0,{str(ROOT / 'python')!r});from flow_sdk import run;print(json.dumps(run({prepared_request!r})))"
        prepared = subprocess.run(
            [sys.executable, "-I", "-S", "-c", script],
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(prepared.returncode, 0, prepared.stdout + prepared.stderr)
        prepared_envelope = json.loads(prepared.stdout)
        self.observations.append(
            dict(
                case=self.id(),
                sdk_request=prepared_request,
                sdk_response=prepared_envelope,
                exit_code=prepared.returncode,
                sdk_stdout=prepared.stdout,
                sdk_stderr=prepared.stderr,
                frontend="PREPARED_YAML",
            )
        )
        self.assertIsNone(prepared_envelope["error"])
        prepared_data = prepared_envelope["data"]
        self.assertEqual(prepared_data["workflow"]["execution"], "SUCCEEDED")
        prepared_records = {}
        for index, path in enumerate(("hour_a", "hour_b", "day_total")):
            task = prepared_data["workflow"]["tasks"][path]
            self.assertEqual(task["shutdown"], "QUIESCENT")
            self.assertTrue(task["resources_released"])
            self.assertEqual(
                task["outputs"]["result"]["result"],
                data["workflow"]["tasks"][path]["outputs"]["result"]["result"],
            )
            record = self.capture(path, 800 + index, source_intent=intent)
            self.assertEqual(
                record["payload"]["partition"], records[path]["payload"]["partition"]
            )
            self.assertEqual(
                self.asset("inspect", record["record_id"])["data"]["record"], record
            )
            prepared_records[path] = record
        self.source.unlink()
        manifest.unlink()
        for path in modules:
            path.unlink()
        for operation in ("inspect", "run"):
            replay = self.call(operation, intent=intent)
            self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
            self.assertEqual(json.loads(replay.stdout)["data"], prepared_data)
        for record in prepared_records.values():
            self.assertEqual(
                self.asset("inspect", record["record_id"])["data"]["record"], record
            )
        self.observations.append(
            dict(
                case=self.id(),
                completed=True,
                actual_workers=True,
                exact_persisted_coordinates=records,
                source_free_replay=True,
                native_response=data,
                prepared_native_response=prepared_data,
                prepared_persisted_coordinates=prepared_records,
                two_history_future_execution=True,
            )
        )

    def test_populated_time_one_and_two_readers_refuse_crossed_stores_without_mutation(
        self,
    ):
        # This historical witness must differ only in partition-time, even when
        # the live executable acquires another required semantic contract.
        current = owned_reader(
            self,
            "qualification/progress/LF-T011/future-calendars-development-v2/receipt.json",
            "partition-time-two-reader",
        )
        current_workspace = self.root / "time-two-workspace"
        previous = owned_reader(
            self,
            "qualification/progress/LF-T011/required-window-inputs-development-v1/receipt.json",
            "partition-time-one-reader",
        )
        old_workspace = self.root / "time-one-workspace"
        for executable, workspace in [
            (previous, old_workspace),
            (current, current_workspace),
        ]:
            initialized = subprocess.run(
                [
                    str(executable),
                    "init",
                    "--workspace",
                    str(workspace),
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
            self.flow, self.workspace = executable, workspace
            self.prepare_mapped()
            result = self.call()
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertEqual(self.call("inspect").returncode, 0)
        old = json.loads((old_workspace / "format.json").read_bytes()[5:])
        new = json.loads((current_workspace / "format.json").read_bytes()[5:])
        first, second = (
            copy.deepcopy(old["record_contracts"]),
            copy.deepcopy(new["record_contracts"]),
        )
        self.assertEqual(first["required_contracts"].pop("partition-time"), 1)
        self.assertEqual(second["required_contracts"].pop("partition-time"), 2)
        self.assertEqual(first, second)
        for key in ("ddl_source_digest", "schema_digest", "schema_version"):
            self.assertEqual(old[key], new[key])
        for executable, workspace in [
            (current, old_workspace),
            (previous, current_workspace),
        ]:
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
                exact_time_one_two_boundary=True,
                populated_matched_readers=True,
                crossed_no_mutation=True,
            )
        )
