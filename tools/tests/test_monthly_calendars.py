"""Monthly declarations through the ordinary prepared/native consumer.

Build the normal CLI first. RUSTFLOW_MONTHLY_FLOW selects its exact executable;
FLOW_MONTHLY_EVIDENCE_ROOT selects where observations.json is written; fixtures are
removed at cleanup unless FLOW_NATIVE_TEST_RETAIN_FIXTURES names a directory to copy them to.
"""
import hashlib
from fixture_retention import retain
import json
import os
from pathlib import Path
import shutil
import struct
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from jsonschema import Draft202012Validator
import test_asset_authoring as authoring
import test_asset_registry as registry
import test_mapped_execution as mapped
from current_cli import build_current_cli
from store_fixtures import database
from wall_clock_profile import bound_profile

ROOT = Path(__file__).resolve().parents[2]


class MonthlyCalendars(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        selected = os.environ.get("RUSTFLOW_MONTHLY_FLOW")
        cls.flow = Path(selected).resolve() if selected else build_current_cli(ROOT, release=True)
        if not cls.flow.is_file():
            raise AssertionError("RUSTFLOW_MONTHLY_FLOW names no file")
        cls.observations = []

    def setUp(self):
        temporary = tempfile.TemporaryDirectory(
            prefix="monthly-",
            dir=os.environ.get("FLOW_NATIVE_TEST_FIXTURE_ROOT", ROOT / "target"),
        )
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        self.addCleanup(lambda: retain(root, "monthly/" + root.name))
        self.profile = bound_profile(self, ROOT / "profiles/candidates/prepared-python-linux-dx008.json", root)
        self.validator = Draft202012Validator(json.loads((ROOT / "schemas/records.schema.json").read_bytes()))
        self.initialize_workspace(root)

    def initialize_workspace(self, root):
        self.root = root
        self.workspace = self.root / "workspace"
        self.source = self.root / "project.rfpy"
        self.marker = self.root / "executions.marker"
        self.next_intent = 100
        self.observations.append(dict(case=self.id(), root=str(self.root)))
        self.workspace_identity = self.native(
            "init", "--workspace", str(self.workspace), "--intent", "command:r128:" + "a" * 32,
            "--monthly-calendar-windows",
        )["data"]

    @classmethod
    def tearDownClass(cls):
        root = os.environ.get("FLOW_MONTHLY_EVIDENCE_ROOT")
        if root:
            destination = Path(root) / "observations.json"
            with destination.open("x") as stream:
                json.dump(cls.observations, stream, indent=2)

    def asset(self, *arguments, **keywords):
        with mock.patch.dict(os.environ, getattr(self, "ambient_environment", {})):
            return registry.AssetRegistry.asset(self, *arguments, **keywords)
    seal = registry.AssetRegistry.seal
    capture = authoring.AssetAuthoring.capture
    prepare = authoring.AssetAuthoring.prepare
    prepare_yaml = authoring.AssetAuthoring.prepare_yaml
    call = authoring.AssetAuthoring.call
    register = registry.AssetRegistry.register

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        argv = mapped.MappedExecution.argv(self, operation, intent, trust, interpreter)
        if operation == "run" and getattr(self, "monthly_roots_only", False):
            argv += ["--select-task", "hour_a", "--select-task", "hour_b"]
        return argv

    def native(self, *arguments, expected=0, executable=None):
        argv = [str(executable or self.flow), *arguments, "--profile", str(self.profile), "--candidate-profile", "--json"]
        result = subprocess.run(argv, capture_output=True, text=True,
            env=dict(os.environ, **getattr(self, "ambient_environment", {})))
        self.observations.append(dict(case=self.id(), argv=argv, exit=result.returncode, stdout=result.stdout, stderr=result.stderr))
        if expected is None:
            self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        else:
            self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
        return json.loads(result.stdout)

    def fixture(self, *, leap_and_spring=False):
        raw = (ROOT / "tests/fixtures/calendar/monthly/America_New_York.tzif").read_bytes()
        # A caller-selected private ambient database is not native authority.
        # Retain this exact input file for evidence, then remove its live path
        # after registration; later cold readers have only native captured bytes.
        self.ambient = self.root / "ambient-tzdata"
        self.ambient.mkdir()
        (self.ambient / "America").mkdir()
        self.ambient_file = self.ambient / "America/New_York"
        self.ambient_file.write_bytes(raw)
        self.ambient_environment = dict(TZDIR=str(self.ambient), PYTHONTZPATH=str(self.ambient), TZ="America/New_York")
        self.environment = dict(os.environ, **self.ambient_environment)
        self.month_start = 1709269200  # March 1 at New York midnight.
        # For the stopped explanation use February 29 and March 10, 2024.
        self.points = [1709182800, 1710046800] if leap_and_spring else [self.month_start, 1710475200]
        members = [dict(hour=dict(tag="int", decimal=str(at))) for at in self.points]
        hour_space = self.register(self.seal("partition_space", dict(axes=["hour"], members=members)))
        self.day_space = self.register(self.seal("partition_space", dict(axes=["day"], members=[dict(day=dict(tag="int", decimal=str(self.month_start)))])))
        def binding(space, axis):
            return self.register(self.seal("partition_time_axis", dict(space_revision_id=space, axis=axis,
                tzif_hex=raw.hex(), start_utc="1672531200", end_utc="1735689600")))
        self.hour_time = binding(hour_space, "hour")
        self.day_time = binding(self.day_space, "day")
        self.ambient_file.rename(self.root / "registered-calendar-input.tzif")
        self.relation = self.register(self.seal("partition_mapping", dict(source_space_revision_id=hour_space,
            target_space_revision_id=self.day_space, pairs=[[0, 0], [1, 0]])))
        self.assignments = {path: dict(space_revision_id=hour_space, member_index=index, time_axis_binding_id=self.hour_time)
                            for index, path in enumerate(("hour_a", "hour_b"))}
        self.assignments_file = self.root / "assignments.json"
        self.assignments_file.write_text(json.dumps(self.assignments))
        self.query = dict(axis_binding_id=self.hour_time, grain="MONTH", anchor_local_seconds="1710460800",
                          preceding_grains="1" if leap_and_spring else "0")

    def preview(self, query=None, expected=0):
        return self.asset("time-window", write=query or self.query, expected=expected)

    def test_pinned_month_transition_preview_new_binding_and_old_reader(self):
        self.fixture()
        preview = self.preview()["data"]
        self.assertEqual((preview["window_start_local"], preview["window_end_local"]), ("1709251200", "1711929600"))
        self.assertEqual(preview["utc_intervals"], [
            dict(start_utc="1709269200", end_utc="1710054000", offset_seconds="-18000"),
            dict(start_utc="1710054000", end_utc="1711944000", offset_seconds="-14400")])
        self.assertEqual(preview["subset"]["member_indices"], [0, 1])
        preceding = self.preview(dict(self.query, preceding_grains="2"))["data"]
        self.assertEqual((preceding["window_start_local"], preceding["window_end_local"]), ("1704067200", "1711929600"))
        self.assertEqual(preceding["utc_intervals"][0]["start_utc"], "1704085200")
        self.assertEqual(preceding["utc_intervals"][-1]["end_utc"], "1711944000")
        february = self.preview(dict(self.query, anchor_local_seconds="1707955200"))["data"]
        self.assertEqual(february["utc_intervals"], [dict(start_utc="1706763600", end_utc="1709269200", offset_seconds="-18000")])
        self.assertEqual(february["subset"]["member_indices"], [])
        april = self.preview(dict(self.query, anchor_local_seconds="1711929600"))["data"]
        self.assertEqual(april["utc_intervals"][0]["start_utc"], "1711944000")
        self.assertEqual(self.preview(dict(self.query, preceding_grains=str(2**63-1)), expected=2)["error"]["code"], "INVALID_TIME_WINDOW")
        self.assertEqual(self.preview(dict(self.query, preceding_grains="1000000000"), expected=2)["error"]["code"], "CALENDAR_HORIZON_UNPROVEN")
        old = os.environ.get("RUSTFLOW_MONTHLY_PREDECESSOR")
        if not old:
            self.fail("Supply the retained predecessor executable for actual required-meaning refusal")
        before = (self.workspace / "format.json").read_bytes()
        refused = self.native("inspect", "--workspace", str(self.workspace), executable=old, expected=None)
        self.assertEqual(refused["error"]["code"], "UNSUPPORTED_STORE_CONTRACT")
        self.assertEqual((self.workspace / "format.json").read_bytes(), before)
        # A distinct exact dataset is a new immutable binding, not a rewrite.
        from test_time_axes import tzif
        space = self.assignments["hour_a"]["space_revision_id"]
        self.ambient_file.write_bytes(tzif(times=(), offsets=(-18000,), kinds=()))
        new = self.register(self.seal("partition_time_axis", dict(space_revision_id=space, axis="hour",
            tzif_hex=self.ambient_file.read_bytes().hex(), start_utc="1672531200", end_utc="1735689600")))
        changed = self.preview(dict(self.query, axis_binding_id=new))["data"]
        self.assertNotEqual(new, self.hour_time)
        self.assertNotEqual(changed["calendar_contract_id"], preview["calendar_contract_id"])
        self.assertEqual(changed["utc_intervals"][-1]["end_utc"], "1711947600")
        # Ignore read cut growth when checking the original exact interpretation.
        original = self.preview()["data"]
        self.assertEqual(original["utc_intervals"], preview["utc_intervals"])
        self.assertEqual(original["source_digest"], preview["source_digest"])
        self.ambient_file.rename(self.root / "registered-calendar-update-input.tzif")
        self.assertEqual(self.preview()["data"]["utc_intervals"], preview["utc_intervals"])

    def prepare_project(
        self, yaml=False, *, fail_second=False, declare_total_asset=False, file_second=False,
        source_locations=False, fail_total=False,
    ):
        second = "raise RuntimeError('fixture lost the required output')" if fail_second else "return 7"
        entry = f'''from pathlib import Path
from rflow import DAG,asset,AssetKey,context_ref,RequiredInputWindow
@asset(key=AssetKey('monthly',['first']))
def hour_a(coordinate):
    assert coordinate['values']['hour'] == {self.points[0]}
    Path({str(self.marker)!r}).open('a').write('first\\n')
    return 7
@asset(key=AssetKey('monthly',['second']))
def hour_b(coordinate):
    assert coordinate['values']['hour'] == {self.points[1]}
    Path({str(self.marker)!r}).open('a').write('second\\n')
    {second}
@asset(key=AssetKey('monthly',['total']), input_windows={{'month': RequiredInputWindow(input_names=('first','second'), **{self.query!r})}})
def day_total(first, second, coordinate):
    assert coordinate['values']['day'] == {self.month_start}
    Path({str(self.marker)!r}).open('a').write('total\\n')
    return first+second
with DAG('monthly') as workflow:
    a=hour_a(context_ref('partition_key'))
    b=hour_b(context_ref('partition_key'))
    day_total(a.mapped({self.relation!r}),b.mapped({self.relation!r}),context_ref('partition_key'))
'''
        if not yaml:
            module, graph = entry.split("with DAG('monthly') as workflow:", 1)
            self.prepare(
                "from rflow import DAG,context_ref\nfrom tasks import hour_a,hour_b,day_total\n"
                + "with DAG('monthly') as workflow:" + graph,
                {"tasks": module},
            )
            return
        source = f'''schema_version: 1
dag_id: monthly
producers:
  hour_a:
    callable: tasks.hour_a
  hour_b:
    callable: tasks.hour_b
  day_total:
    callable: tasks.day_total
    inputs:
      first: {{task: hour_a, output: result, mapping_relation_id: '{self.relation}'}}
      second: {{task: hour_b, output: result, mapping_relation_id: '{self.relation}'}}
    input_windows:
      month:
        input_names: [first, second]
        window: {{axis_binding_id: '{self.hour_time}', grain: MONTH, anchor_local_seconds: '1710460800', preceding_grains: '0'}}
'''
        if declare_total_asset:
            source += "    assets:\n      result: {namespace: monthly, path: [total]}\n"
        module = f'''from pathlib import Path
from rflow import task,TaskContext
@task
def hour_a(*, context: TaskContext):
    assert context.field('partition_key')['value']['values']['hour'] == {self.points[0]}
    Path({str(self.marker)!r}).open('a').write('first\\n')
    return 7
@task
def hour_b(*, context: TaskContext):
    assert context.field('partition_key')['value']['values']['hour'] == {self.points[1]}
    Path({str(self.marker)!r}).open('a').write('second\\n')
    return 7
@task
def day_total(first, second, *, context: TaskContext):
    assert context.field('partition_key')['value']['values']['day'] == {self.month_start}
    Path({str(self.marker)!r}).open('a').write('total\\n')
    return first+second
'''
        if file_second:
            module = module.replace(
                "@task\ndef hour_b", "@task(codec='file', max_bytes=16)\ndef hour_b"
            ).replace(
                "    return 7\n@task\ndef day_total",
                "    output = context.output_file()\n"
                "    with output.open() as stream:\n"
                "        stream.write(b'9')\n"
                "    return output\n"
                "@task\ndef day_total",
            ).replace(
                "    return first+second",
                "    with second.open() as stream:\n"
                "        return first * 10 + int(stream.read())",
            )
        if fail_total:
            module = module.replace(
                "    with second.open() as stream:",
                "    raise RuntimeError('unconfirmed effect')\n    with second.open() as stream:",
            )
        return self.prepare_yaml(source, {"tasks": module}, source_locations=source_locations)

    def run_and_replay_monthly_sources(self):
        self.fixture()
        results = []
        for index, yaml in enumerate((False, True)):
            self.prepare_project(yaml)
            intent = "command:r128:" + f"{2000+index:032x}"
            result = self.call(intent=intent)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            data = json.loads(result.stdout)["data"]
            self.assertEqual(data["workflow"]["execution"], "SUCCEEDED")
            self.assertEqual(data["workflow"]["tasks"]["day_total"]["outputs"]["result"]["result"]["payload"]["value"], dict(tag="int", decimal="14"))
            self.assertTrue(all(task["shutdown"] == "QUIESCENT" for task in data["workflow"]["tasks"].values()))
            self.assertEqual(len(self.marker.read_text().splitlines()), 3 * (index + 1))
            marker_before = self.marker.read_bytes()
            workflow_id = data["workflow"]["command"]["command_id"]
            pins = self.asset("monthly-windows", write=dict(workflow_id=workflow_id))["data"]
            pin = pins["monthly_windows"]["day_total"]["month"]
            self.assertEqual(pin["utc_intervals"], self.preview()["data"]["utc_intervals"])
            self.assertEqual(pin["window_start_local"], "1709251200")
            self.assertFalse(pins["execution_authorized"])
            # Captured project files are not required by passive inspection or
            # original-intent replay; remove all originals, not retained capture.
            for path in self.root.glob("*.py"):
                path.unlink()
            for path in self.root.glob("*.rfpy"):
                path.unlink()
            for path in self.root.glob("*.yaml"):
                path.unlink()
            for operation in ("inspect", "run"):
                replay = self.call(operation, intent=intent)
                self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
                self.assertEqual(json.loads(replay.stdout)["data"], data)
            self.assertEqual(self.asset("monthly-windows", write=dict(workflow_id=workflow_id))["data"], pins)
            self.assertEqual(self.marker.read_bytes(), marker_before)
            results.append((intent, data, pins))
        return results

    def test_prepared_python_and_yaml_native_monthly_execution_cold_replay(self):
        self.run_and_replay_monthly_sources()
        original_marker = self.marker.read_bytes()
        refused = self.root / "bounded-backup"
        response = self.native("backup", "--workspace", str(self.workspace), "--output", str(refused), expected=8)
        self.assertEqual(response["error"]["code"], "RESOURCE_LIMIT")
        self.assertIsNone(response["data"])
        self.assertFalse(refused.exists())
        self.assertEqual(self.marker.read_bytes(), original_marker)

        # Backup authenticates both histories in one native read operation.
        # Measured inventory work is about 340,000 units for this fixture.
        # Provision a separate workspace with a finite fixture-only profile;
        # its identity is pinned from initialization through inactive restore.
        profile = json.loads(self.profile.read_bytes())
        del profile["profile_id"]
        profile["limits"]["parser_work"] = "400000"
        raw = json.dumps(profile, sort_keys=True, separators=(",", ":")).encode()
        preimage = b"localflow\0" + struct.pack(">HH", 1, 7) + b"profile" + struct.pack(">Q", len(raw)) + raw
        profile["profile_id"] = "profile:sha256:" + hashlib.sha256(preimage).hexdigest()
        root = self.root / "backup-fixture"
        root.mkdir(mode=0o700)
        self.profile = root / "profile.json"
        self.profile.write_text(json.dumps(profile), encoding="utf-8")
        self.initialize_workspace(root)

        results = self.run_and_replay_monthly_sources()
        _, data, _ = results[-1]
        workflow_id = data["workflow"]["command"]["command_id"]
        marker_before = self.marker.read_bytes()
        # SQL touches fresh private negative clones only. Even checksum-consistent
        # fact/receipt/projection substitutions cannot change native endpoints.
        original_workspace = self.workspace
        for lane in ("fact", "receipt", "projection", "matched_pin", "calendar", "capture"):
            clone = self.root / ("negative-" + lane)
            shutil.copytree(original_workspace, clone)
            with database(clone / "metadata.sqlite") as connection:
                if lane in ("fact", "matched_pin"):
                    sequence, raw = connection.execute("SELECT sequence,canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED' AND entity_id=?", (workflow_id,)).fetchone()
                    value = json.loads(raw)
                    value["monthly_windows"]["day_total"]["month"]["utc_intervals"][0]["start_utc"] = "1709269201"
                    changed = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
                    digest = "sha256:" + hashlib.sha256(changed).hexdigest()
                    connection.execute("UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?", (changed, digest, sequence))
                    if lane == "matched_pin":
                        connection.execute("UPDATE intents SET receipt_body=?,receipt_digest=? WHERE intent_id=?", (changed, digest, workflow_id))
                elif lane == "receipt":
                    connection.execute("UPDATE intents SET receipt_body=x'7b7d' WHERE intent_id=?", (workflow_id,))
                elif lane == "projection":
                    connection.execute("UPDATE read_projection_versions SET body=x'7b7d' WHERE entity_key=?", (self.hour_time,))
                elif lane == "calendar":
                    connection.execute("UPDATE records SET canonical_body=x'7b7d' WHERE record_id=?", (self.hour_time,))
                else:
                    source_id = data["definition_ref"]["source_id"]
                    source_payload = json.loads(connection.execute(
                        "SELECT canonical_body FROM records WHERE record_id=?", (source_id,)
                    ).fetchone()[0])
                    digest = source_payload["source_blob"].removeprefix("sha256:")
                    capture = clone / ("source-" + digest + ".utf8")
                    capture.write_bytes(b"tampered captured project")
            self.workspace = clone
            if lane == "projection":
                # Monthly facts are not authorized by a read projection. The
                # backup inventory is the owning consumer of every copied
                # projection and must reject its corrupted bytes before seal.
                failed = self.root / "negative-projection-backup"
                response = self.native("backup", "--workspace", str(clone), "--output", str(failed), expected=10)
                self.assertEqual(response["error"]["code"], "CORRUPT_STORE")
                self.assertFalse((failed / "format.json").exists())
                continue
            response = self.asset("monthly-windows", write=dict(workflow_id=workflow_id), expected=10)
            self.assertIn(response["error"]["code"], ("CORRUPT_STORE", "CORRUPT_SOURCE_BYTES", "SOURCE_CAPTURE_CORRUPT", "SOURCE_BINDING_MISMATCH"))
        self.workspace = original_workspace
        self.assertEqual(self.marker.read_bytes(), marker_before)
        backup = self.root / "backup"
        backed_up = self.native("backup", "--workspace", str(self.workspace), "--output", str(backup))["data"]
        restored = self.root / "restored"
        receipt = self.native("restore", "--input", str(backup), "--output", str(restored))["data"]
        self.assertEqual(receipt["status"], "RESTORED_INACTIVE")
        self.assertEqual(receipt["execution_authority"], "NONE")
        for key in ("historical_incarnation", "read_cut", "workspace_id"):
            self.assertEqual(receipt[key], backed_up[key])
        self.assertNotEqual(receipt["restoration"]["incarnation"], receipt["historical_incarnation"])
        self.assertEqual(receipt["restoration"]["manifest_digest"], backed_up["manifest_digest"])
        self.workspace = restored
        for intent, data, pins in results:
            workflow_id = data["workflow"]["command"]["command_id"]
            retained = self.asset("monthly-windows", write=dict(workflow_id=workflow_id))["data"]
            self.assertEqual(retained, pins)
            replay = self.call("inspect", intent=intent)
            self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
            self.assertEqual(json.loads(replay.stdout)["data"], data)
        expected_intervals = results[-1][2]["monthly_windows"]["day_total"]["month"]["utc_intervals"]
        self.assertEqual(self.preview()["data"]["utc_intervals"], expected_intervals)
        refused_run = self.call("run", intent=results[-1][0])
        self.assertEqual(refused_run.returncode, 2, refused_run.stdout + refused_run.stderr)
        self.assertEqual(json.loads(refused_run.stdout)["error"]["code"], "INACTIVE_WORKSPACE")
        restoration = self.native("restore", "--plan", "--workspace", str(restored))["data"]
        self.assertEqual(restoration["automatic_continuation"], "FORBIDDEN")
        self.assertEqual(restoration["restoration"], receipt["restoration"])
        self.workspace = original_workspace
        self.assertEqual(self.marker.read_bytes(), marker_before)
        self.assertEqual(self.preview()["data"]["utc_intervals"][0]["start_utc"], "1709269200")

    def test_default_init_does_not_activate_months_or_upgrade_in_place(self):
        legacy = self.root / "legacy"
        args = ("init", "--workspace", str(legacy), "--intent", "command:r128:" + "e"*32)
        self.native(*args)
        before = (legacy / "format.json").read_bytes()
        self.assertNotIn("monthly-calendar-windows", json.loads(before[5:])["record_contracts"]["required_contracts"])
        old = os.environ.get("RUSTFLOW_MONTHLY_PREDECESSOR")
        self.assertTrue(old, "Supply the retained predecessor executable")
        self.native("inspect", "--workspace", str(legacy), executable=old)
        # A different initialization request cannot amend populated meaning.
        result = subprocess.run([str(self.flow), *args, "--monthly-calendar-windows", "--profile", str(self.profile), "--candidate-profile", "--json"],capture_output=True,text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual((legacy / "format.json").read_bytes(), before)
        self.workspace = legacy
        self.fixture()
        current = self.flow
        self.flow = Path(old)
        predecessor = self.preview(expected=2)
        self.assertEqual(predecessor["error"]["code"], "INVALID_TIME_WINDOW_GRAIN")
        self.assertEqual(self.preview(dict(self.query, grain="HOUR"))["data"]["grain"], "HOUR")
        self.flow = current
        self.assertEqual(self.preview(expected=3)["error"]["code"], "UNSUPPORTED_STORE_CONTRACT")


if __name__ == "__main__":
    unittest.main()
