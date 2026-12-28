"""Monthly declarations through the ordinary prepared/native consumer.

Build the normal CLI first. RUSTFLOW_MONTHLY_FLOW selects its exact executable;
FLOW_MONTHLY_EVIDENCE_ROOT retains private fixtures instead of cleaning them up.
"""
import hashlib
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
        root = Path(tempfile.mkdtemp(prefix="monthly-", dir=os.environ.get("FLOW_MONTHLY_EVIDENCE_ROOT", ROOT / "target")))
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

    def register(self, record):
        if not getattr(self, "stock_partition_registration", False):
            return registry.AssetRegistry.register(self, record)

        profile = self.root / f"monthly-registration-{self.next_intent}.json"
        profile.touch(mode=0o600)
        scope = self.workspace_identity
        intent = "command:r128:" + f"{self.next_intent:032x}"
        self.next_intent += 1
        request = dict(
            version=1, workspace=str(self.workspace), workspace_id=scope["workspace_id"],
            incarnation=scope["incarnation"], intent=intent, record=record,
        )
        record_id = record["record_id"]
        console = Path(os.environ["RF_MONTHLY_MAPPING_FLOW"]).resolve(strict=True)

        def installed(config=request, pin=record_id, *, error=None):
            profile.write_text(json.dumps(config), encoding="utf-8")
            argv = [str(console), "mapped", "register-monthly-partition", str(profile), "--record-id", pin]
            result = subprocess.run(
                argv, capture_output=True, text=True, timeout=15,
                env={"PATH": "/nonexistent", "HOME": str(self.root), "TZ": "Pacific/Apia"},
            )
            self.observations.append(dict(
                case=self.id(), argv=argv, exit=result.returncode,
                stdout=result.stdout, stderr=result.stderr,
            ))
            if error is not None:
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stdout, "")
                self.assertIn(error, result.stderr)
            else:
                self.assertEqual(result.returncode, 0, result.stderr)
            return result.stdout

        metadata_uri = (self.workspace / "metadata.sqlite").as_uri() + "?mode=ro"
        if not hasattr(self, "first_registered_partition"):
            with database(metadata_uri, uri=True) as db:
                before = db.execute("SELECT last_sequence FROM workspace_header").fetchone()
            crossed = record_id[:-1] + ("1" if record_id.endswith("0") else "0")
            installed(pin=crossed, error="MONTHLY_PARTITION_RECORD_MISMATCH")
            changed = record | {"payload": record["payload"] | {"members": []}}
            installed(request | {"record": changed}, error="IDENTITY_MISMATCH")
            for field, error in (
                ("workspace_id", "MONTHLY_PARTITION_WORKSPACE_MISMATCH"),
                ("incarnation", "MONTHLY_PARTITION_WORKSPACE_MISMATCH"),
            ):
                identity = request[field]
                wrong = identity[:-1] + ("1" if identity.endswith("0") else "0")
                installed(request | {field: wrong}, error=error)
            with database(metadata_uri, uri=True) as db:
                self.assertEqual(db.execute("SELECT last_sequence FROM workspace_header").fetchone(), before)
            self.first_registered_partition = intent
        elif not hasattr(self, "checked_partition_intent_collision"):
            installed(request | {"intent": self.first_registered_partition}, error="INTENT_COLLISION")
            self.checked_partition_intent_collision = True

        response = installed()
        receipt = json.loads(response)
        self.assertEqual(receipt["record_id"], record_id)
        self.assertEqual(receipt["receipt"]["intent_id"], intent)
        self.assertEqual(receipt["receipt"]["incarnation"], scope["incarnation"])
        self.assertEqual(installed(), response)
        with database(metadata_uri, uri=True) as db:
            self.assertEqual(db.execute(
                "SELECT sequence FROM facts WHERE kind = 'ASSET_RECORD_REGISTERED' AND entity_id = ?",
                (record_id,),
            ).fetchall(), [(int(receipt["receipt"]["committed_sequence"]),)])
        return record_id

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        argv = mapped.MappedExecution.argv(self, operation, intent, trust, interpreter)
        if operation == "run" and getattr(self, "monthly_roots_only", False):
            argv += ["--select-task", "hour_a", "--select-task", "hour_b"]
        return argv

    def native(self, *arguments, expected=0, executable=None):
        argv = [str(executable or self.flow), *arguments, "--profile", str(self.profile), "--candidate-profile", "--json"]
        result = subprocess.run(argv, capture_output=True, text=True, timeout=30,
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

    @unittest.skipUnless(os.environ.get("RF_MONTHLY_MAPPING_FLOW"), "requires an installed flow console")
    def test_installed_stopped_explain_of_prepared_yaml_definition(self):
        self.fixture()
        manifest, (module,) = self.prepare_project(yaml=True, declare_total_asset=True)
        source, implementation = manifest.read_text(), module.read_text()
        # Distinguish both original values and their argument order.
        implementation = implementation.replace(
            "    return 7\n@task\ndef day_total", "    return 9\n@task\ndef day_total",
        ).replace("    return first+second", "    return first * 10 + second")
        console = Path(os.environ["RF_MONTHLY_MAPPING_FLOW"]).resolve(strict=True)
        metadata_uri = (self.workspace / "metadata.sqlite").as_uri() + "?mode=ro"

        def installed(*arguments):
            return subprocess.run(
                [str(console), *map(str, arguments)],
                env={"PATH": "/nonexistent", "HOME": str(self.root), "TZ": "Pacific/Apia"},
                capture_output=True, text=True, timeout=15,
            )

        passive = installed("validate-asset-yaml", manifest)
        self.assertEqual(passive.returncode, 0, passive.stderr)
        checked = json.loads(passive.stdout)
        consumer = next(task for task in checked["manifest"]["producers"] if task["path"] == "day_total")
        self.assertFalse(checked["execution_authorized"])
        self.assertEqual(consumer["input_windows"]["month"], {
            "input_names": ["first", "second"], "window": self.query,
        })
        self.assertEqual(
            {binding["mapping_relation_id"] for binding in consumer["bindings"].values()},
            {self.relation},
        )
        # Stock validates the same mapped declaration but cannot admit it
        # under the whole-asset bytes contract. Refusal precedes project I/O.
        db, cas = self.root / "stock.sqlite", self.root / "stock-cas"
        cas.mkdir(mode=0o700)
        refused = installed(
            "materialize", self.root / "absent.py", "--yaml", manifest,
            "--db", db, "--artifact-root", cas,
        )
        self.assertEqual(refused.returncode, 2, refused)
        self.assertFalse(refused.stdout)
        diagnostic = json.loads(refused.stderr)
        self.assertEqual(diagnostic["error"]["code"], "UNSUPPORTED_ASSET_YAML_MATERIALIZATION")
        self.assertFalse(diagnostic["execution_authorized"])
        self.assertFalse(diagnostic["apply_authorized"])
        # The real project still cannot be admitted as an unpartitioned bytes
        # publication. Repeat the materialization request with its existing
        # implementation, and make sure neither request opened a stock writer.
        repeated = installed(
            "materialize", module, "--yaml", manifest, "--db", db, "--artifact-root", cas,
        )
        self.assertEqual(repeated.returncode, 2, repeated)
        self.assertFalse(repeated.stdout)
        self.assertEqual(json.loads(repeated.stderr), diagnostic)
        self.assertFalse(list(self.root.glob("stock.sqlite*")))
        self.assertFalse(list(cas.iterdir()))

        def assert_refused(number, code):
            result = self.call(intent="command:r128:" + f"{number:032x}")
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertEqual(json.loads(result.stdout)["error"]["code"], code)
            self.assertFalse(self.marker.exists())
            with database(metadata_uri, uri=True) as db:
                self.assertEqual(db.execute("SELECT count(*) FROM runtime_admissions").fetchone(), (0,))

        crossed = self.register(self.seal("partition_mapping", dict(
            source_space_revision_id=self.assignments["hour_a"]["space_revision_id"],
            target_space_revision_id=self.day_space, pairs=[[0, 0]],
        )))
        self.source.unlink()
        self.prepare_yaml(source.replace(self.relation, crossed), {"tasks": implementation})
        assert_refused(2150, "PARTITION_MAPPING_PAIR_EXCLUDED")
        self.source.unlink()
        self.prepare_yaml(
            source.replace("input_names: [first, second]", "input_names: [first]"),
            {"tasks": implementation},
        )
        assert_refused(2151, "INPUT_WINDOW_MEMBER_SET_MISMATCH")
        self.source.unlink()
        manifest, (module,) = self.prepare_yaml(source, {"tasks": implementation})
        crossed_time = self.assignments | {
            "hour_b": self.assignments["hour_b"] | {"time_axis_binding_id": self.day_time},
        }
        self.assignments_file.write_text(json.dumps(crossed_time))
        assert_refused(2152, "TIME_AXIS_SELECTION_MISMATCH")

        self.assignments_file.write_text(json.dumps(self.assignments))
        intent = "command:r128:" + f"{2153:032x}"
        run = self.call(intent=intent)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        data = json.loads(run.stdout)["data"]
        workflow = data["workflow"]
        command = workflow["command"]
        self.assertEqual(workflow["execution"], "SUCCEEDED")
        effects = self.marker.read_text()
        self.assertCountEqual(effects.splitlines(), ["first", "second", "total"])
        self.assertEqual(
            workflow["tasks"]["day_total"]["outputs"]["result"]["result"]["payload"]["value"],
            {"tag": "int", "decimal": "79"},
        )
        for path in (self.source, manifest, module, self.root / "registered-calendar-input.tzif"):
            path.unlink()
        retained = self.call("inspect", intent=intent)
        self.assertEqual(retained.returncode, 0, retained.stdout + retained.stderr)
        self.assertEqual(json.loads(retained.stdout)["data"], data)

        config = self.root / "yaml-explanation.json"
        request = dict(
            version=1, workspace=str(self.workspace), workspace_id=command["workspace"],
            workflow_id=command["command_id"], task="day_total", window="month",
        )
        config.touch(mode=0o600)
        config.write_text(json.dumps(request), encoding="utf-8")
        with database(metadata_uri, uri=True) as db:
            before = db.execute("SELECT last_sequence FROM workspace_header").fetchone()
        read = installed("mapped", "explain", config)
        self.assertEqual(read.returncode, 0, read.stderr)
        report = json.loads(read.stdout)
        self.assertFalse(report["execution_authorized"])
        self.assertEqual(report["workflow_id"], request["workflow_id"])
        self.assertEqual(report["definition_id"], data["definition_ref"]["definition_id"])
        self.assertEqual(report["target_partition"], command["arguments"]["partition"])
        self.assertEqual(report["window_pin"]["axis_binding_id"], self.hour_time)
        self.assertEqual(report["window_pin"]["subset"]["member_indices"], [0, 1])
        for row, name, producer in zip(
            report["required_inputs"], ("first", "second"), ("hour_a", "hour_b"), strict=True,
        ):
            receipt = workflow["tasks"][producer]
            self.assertEqual(row["input"], name)
            self.assertEqual(row["mapping_relation_id"], self.relation)
            self.assertEqual(row["source_partition"], self.assignments[producer])
            self.assertEqual(row["producer_command_id"], receipt["command"]["command_id"])
            self.assertEqual(row["producer_output"], "result")
            self.assertEqual(row["output"], {
                "state": "present", "execution": "SUCCEEDED",
                "result_id": receipt["outputs"]["result"]["result"]["record_id"],
            })
        self.assertEqual(installed("mapped", "explain", config).stdout, read.stdout)
        config.write_text(json.dumps(request | {"definition_id": report["definition_id"]}))
        bound = installed("mapped", "bind-monthly", config)
        self.assertEqual(bound.returncode, 0, bound.stderr)
        selected = installed(
            "mapped", "run-monthly", config, "--binding-pin", json.loads(bound.stdout)["binding_pin"],
        )
        self.assertNotEqual(selected.returncode, 0)
        self.assertIn("MONTHLY_MATERIALIZATION_CONSUMER_SELECTED", selected.stderr)
        self.assertFalse((self.workspace / "monthly-native.sqlite").exists())
        with database(metadata_uri, uri=True) as db:
            self.assertEqual(db.execute("SELECT last_sequence FROM workspace_header").fetchone(), before)
        self.assertEqual(self.marker.read_text(), effects)
        self.observations.append(dict(
            case=self.id(), stock_refusal=diagnostic, stopped_report=report, completed=True,
        ))

    @unittest.skipUnless(os.environ.get("RF_MONTHLY_MAPPING_FLOW"), "requires an installed flow console")
    def test_stock_binds_original_yaml_month_receipts_and_artifact(self):
        self.stock_partition_registration = True
        self.fixture()
        self.monthly_roots_only = True
        manifest, (module,) = self.prepare_project(
            yaml=True, declare_total_asset=True, file_second=True, source_locations=True,
        )
        intent = "command:r128:" + f"{2154:032x}"
        run = self.call(intent=intent)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        data = json.loads(run.stdout)["data"]
        workflow = data["workflow"]
        command = workflow["command"]
        self.assertEqual(workflow["execution"], "SUCCEEDED")
        tasks = workflow["tasks"]
        self.assertNotIn("day_total", tasks)
        effects = self.marker.read_bytes()
        self.assertCountEqual(effects.splitlines(), [b"first", b"second"])
        yaml_digest = hashlib.sha256(manifest.read_bytes()).hexdigest()
        yaml_capture = self.workspace / ("source-" + yaml_digest + ".utf8")
        root_capture = self.workspace / ("source-" + hashlib.sha256(self.source.read_bytes()).hexdigest() + ".utf8")
        self.assertEqual(yaml_capture.read_bytes(), manifest.read_bytes())
        for path in (self.source, manifest, module, self.root / "registered-calendar-input.tzif"):
            path.unlink()

        console = Path(os.environ["RF_MONTHLY_MAPPING_FLOW"]).resolve(strict=True)
        profile = self.root / "bind-monthly.json"
        profile.touch(mode=0o600)
        request = dict(
            version=1, workspace=str(self.workspace), workspace_id=command["workspace"],
            workflow_id=command["command_id"], task="day_total", window="month",
            definition_id=data["definition_ref"]["definition_id"],
        )
        metadata_uri = (self.workspace / "metadata.sqlite").as_uri() + "?mode=ro"
        environment = {"PATH": "/nonexistent", "HOME": str(self.root), "TZ": "Pacific/Apia"}

        def bind(*flags, config=request, error=None):
            profile.write_text(json.dumps(config))
            with database(metadata_uri, uri=True) as db:
                before = db.execute("SELECT last_sequence FROM workspace_header").fetchone()
                claims = db.execute("SELECT count(*) FROM runtime_admissions").fetchone()
            response = subprocess.run(
                [str(console), "mapped", "bind-monthly", str(profile), *flags],
                env=environment,
                capture_output=True, text=True, timeout=15,
            )
            self.observations.append(dict(
                case=self.id(), flags=flags, exit=response.returncode,
                stdout=response.stdout, stderr=response.stderr,
            ))
            with database(metadata_uri, uri=True) as db:
                self.assertEqual(db.execute("SELECT last_sequence FROM workspace_header").fetchone(), before)
                self.assertEqual(db.execute("SELECT count(*) FROM runtime_admissions").fetchone(), claims)
            self.assertEqual(self.marker.read_bytes(), effects)
            if error is not None:
                self.assertNotEqual(response.returncode, 0, response.stdout)
                self.assertEqual(response.stdout, "")
                self.assertIn(error, response.stderr)
                return None
            self.assertEqual(response.returncode, 0, response.stderr)
            return json.loads(response.stdout)

        report = bind()
        self.assertFalse(report["execution_authorized"])
        self.assertEqual(report["definition_id"], request["definition_id"])
        self.assertEqual(report["source_id"], data["definition_ref"]["source_id"])
        self.assertIsNone(report["consumer_command_id"])
        with database(metadata_uri, uri=True) as db:
            (cut,) = db.execute(
                "SELECT sequence FROM facts WHERE kind='SOURCE_COMMAND_INTENDED' AND entity_id=?",
                (intent,),
            ).fetchone()
        self.assertEqual(report["owner_registry_cut"], {
            "sequence": str(cut), "incarnation": command["expected_incarnation"],
            "owner_generation": tasks["hour_a"]["owner_generation"],
        })
        self.assertEqual(report["window_pin"]["subset"]["member_indices"], [0, 1])
        bindings = report["required_inputs"]
        for row, name, producer in zip(bindings, ("first", "second"), ("hour_a", "hour_b"), strict=True):
            receipt = tasks[producer]
            selected = receipt["outputs"]["result"]
            self.assertEqual(row["input"], name)
            self.assertEqual(row["mapping_relation_id"], self.relation)
            self.assertEqual(row["source_partition"], self.assignments[producer])
            self.assertEqual(row["producer_command_id"], receipt["command"]["command_id"])
            self.assertEqual(row["output"]["result_id"], selected["result"]["record_id"])
            self.assertEqual(row["receipt"]["attempt_id"], receipt["attempt_id"])
            self.assertEqual(row["receipt"]["completion_sequence"], receipt["committed_sequence"])
            self.assertEqual(row["receipt"]["output_sequence"], selected["committed_sequence"])
        self.assertIsNone(bindings[0]["receipt"]["artifact"])
        digest = hashlib.sha256(b"9").hexdigest()
        self.assertEqual(bindings[1]["receipt"]["artifact"], {
            "format": "artifact-ref-v1", "backend": "local", "workspace_id": command["workspace"],
            "blob_digest": "sha256:" + digest, "byte_count": "1",
        })
        pin = report["binding_pin"]
        changed_pin = "sha256:" + "0" * 64
        native_db = self.workspace / "monthly-native.sqlite"

        def materialize(binding_pin=pin, *, config=request, error=None):
            profile.write_text(json.dumps(config))
            response = subprocess.run(
                [str(console), "mapped", "run-monthly", str(profile), "--binding-pin", binding_pin],
                env=environment, capture_output=True, text=True, timeout=15,
            )
            self.observations.append(dict(
                case=self.id(), operation="run-monthly", exit=response.returncode,
                stdout=response.stdout, stderr=response.stderr,
            ))
            if error is not None:
                self.assertNotEqual(response.returncode, 0, response.stdout)
                self.assertEqual(response.stdout, "")
                self.assertIn(error, response.stderr)
                return None
            self.assertEqual(response.returncode, 0, response.stderr)
            return response.stdout

        bind("--binding-pin", changed_pin, error="MONTHLY_MAPPING_INPUT_PIN_MISMATCH")
        materialize(changed_pin, error="MONTHLY_MAPPING_INPUT_PIN_MISMATCH")
        wrong_definition = request["definition_id"][:-1] + (
            "0" if request["definition_id"][-1] != "0" else "1"
        )
        bind(config=request | {"definition_id": wrong_definition},
             error="MONTHLY_MAPPING_DEFINITION_MISMATCH")
        materialize(config=request | {"definition_id": wrong_definition},
                    error="MONTHLY_MAPPING_DEFINITION_MISMATCH")
        self.register(self.seal("partition_mapping", dict(
            source_space_revision_id=self.assignments["hour_a"]["space_revision_id"],
            target_space_revision_id=self.day_space, pairs=[[0, 0]],
        )))
        self.assertEqual(bind("--binding-pin", pin), report)

        blob = self.workspace / ("blob-" + digest)
        moved = self.root / "predecessor-file"
        blob.rename(moved)
        bind("--binding-pin", pin, error="ARTIFACT_UNAVAILABLE")
        materialize(error="ARTIFACT_UNAVAILABLE")
        blob.touch(mode=0o600)
        blob.write_bytes(b"8")
        bind("--binding-pin", pin, error="ARTIFACT_DIGEST_MISMATCH")
        materialize(error="ARTIFACT_DIGEST_MISMATCH")
        moved.replace(blob)

        moved_yaml = self.root / "retained-yaml"
        yaml_capture.rename(moved_yaml)
        bind("--binding-pin", pin, error="SOURCE_BYTES_UNAVAILABLE")
        materialize(error="SOURCE_BYTES_UNAVAILABLE")
        explanation_profile = request.copy()
        del explanation_profile["definition_id"]
        profile.write_text(json.dumps(explanation_profile))
        explanation = subprocess.run(
            [str(console), "mapped", "explain", str(profile)],
            env=environment, capture_output=True, text=True, timeout=15,
        )
        self.assertEqual(explanation.returncode, 0, explanation.stderr)
        self.assertEqual(json.loads(explanation.stdout)["definition_id"], request["definition_id"])
        moved_yaml.rename(yaml_capture)
        self.assertEqual(bind("--binding-pin", pin), report)
        self.assertFalse(native_db.exists())
        self.assertEqual(self.marker.read_bytes(), effects)

        settled = materialize()
        published = json.loads(settled)
        self.assertEqual(published["codec"], {"id": "json", "version": "1"})
        self.assertEqual(published["binding_pin"], pin)
        self.assertEqual(published["receipt"]["completion"]["fence"]["epoch"], 1)
        self.assertEqual(published["coordinate"]["partition"]["space_revision_id"], self.day_space)
        (output,) = published["bundle"]["outputs"]
        artifact = output["artifact"]
        self.assertEqual(artifact["blob_digest"], "sha256:" + hashlib.sha256(b"79").hexdigest())
        published_blob = self.workspace / artifact["workspace_id"] / (
            "blob-" + artifact["blob_digest"].removeprefix("sha256:")
        )
        self.assertEqual(published_blob.read_bytes(), b"79")
        self.assertEqual(self.marker.read_bytes(), effects + b"total\n")

        # Drop the actual captured source and both input/output byte sources
        # during replay, then restore the disposable fixture for the Rust test.
        self.assertEqual(materialize(), settled)
        moved_root = self.root / "retained-root"
        root_capture.rename(moved_root)
        yaml_capture.rename(moved_yaml)
        blob.rename(moved)
        moved_output = self.root / "published-output"
        published_blob.rename(moved_output)
        try:
            self.assertEqual(materialize(), settled)
            materialize(changed_pin, error="MONTHLY_MATERIALIZATION_BINDING_MISMATCH")
            self.assertEqual(self.marker.read_bytes(), effects + b"total\n")
            with database(native_db.as_uri() + "?mode=ro", uri=True) as db:
                for table in ("invocation", "attempt", "accepted", "write_reservation", "outcome_outbox"):
                    self.assertEqual(db.execute(f"SELECT count(*) FROM {table}").fetchone(), (1,))
                self.assertEqual(db.execute("SELECT released FROM write_reservation").fetchone(), (1,))
        finally:
            moved_root.replace(root_capture)
            moved_yaml.replace(yaml_capture)
            moved.replace(blob)
            moved_output.replace(published_blob)
        original = self.call("inspect", intent=intent)
        self.assertEqual(original.returncode, 0, original.stderr)
        self.assertEqual(json.loads(original.stdout)["data"], data)

    @unittest.skipUnless(os.environ.get("RF_MONTHLY_MAPPING_FLOW"), "requires an installed flow console")
    def test_stock_monthly_unconfirmed_effect_keeps_the_original_hold(self):
        self.stock_partition_registration = True
        self.fixture()
        self.monthly_roots_only = True
        self.prepare_project(yaml=True, declare_total_asset=True, file_second=True,
                             source_locations=True, fail_total=True)
        result = self.call(intent="command:r128:" + f"{2155:032x}")
        self.assertEqual(result.returncode, 0, result.stderr)
        data = json.loads(result.stdout)["data"]
        command = data["workflow"]["command"]
        config = self.root / "bind-monthly.json"
        config.touch(mode=0o600)
        config.write_text(json.dumps(dict(
            version=1, workspace=str(self.workspace), workspace_id=command["workspace"],
            workflow_id=command["command_id"], task="day_total", window="month",
            definition_id=data["definition_ref"]["definition_id"],
        )))
        console = Path(os.environ["RF_MONTHLY_MAPPING_FLOW"]).resolve(strict=True)

        def installed(*args):
            return subprocess.run(
                [console, "mapped", *args], capture_output=True, text=True, timeout=15,
                env={"PATH": "/nonexistent", "HOME": str(self.root)},
            )

        bound = installed("bind-monthly", config)
        self.assertEqual(bound.returncode, 0, bound.stderr)
        pin = json.loads(bound.stdout)["binding_pin"]
        for _ in range(2):
            answer = installed("run-monthly", config, "--binding-pin", pin)
            self.assertNotEqual(answer.returncode, 0)
            self.assertEqual(answer.stdout, "")
            self.assertIn("MONTHLY_MATERIALIZATION_UNCONFIRMED", answer.stderr)
            self.assertNotIn("unconfirmed effect", answer.stderr)
        self.assertCountEqual(self.marker.read_text().splitlines(), ["first", "second", "total"])
        with database(self.workspace / "monthly-native.sqlite") as db:
            self.assertEqual(db.execute("SELECT state, epoch FROM attempt").fetchall(), [("held", 1)])
            self.assertEqual(db.execute("SELECT released FROM write_reservation").fetchall(), [(0,)])
            self.assertEqual(db.execute("SELECT count(*) FROM accepted").fetchone(), (0,))

    @unittest.skipUnless(os.environ.get("RF_MONTHLY_MAPPING_FLOW"), "requires an installed flow console")
    def test_installed_stopped_mapping_keeps_exact_requirements(self):
        self.fixture(leap_and_spring=True)
        self.prepare_project()
        # Both named edges still map, but the same source member cannot cover
        # the other registered day. Reject the incomplete assignment before work.
        repeated = self.assignments | {"hour_b": self.assignments["hour_a"]}
        self.assignments_file.write_text(json.dumps(repeated))
        invalid = self.call(intent="command:r128:" + "d" * 32)
        self.assertNotEqual(invalid.returncode, 0, invalid.stdout)
        self.assertIn("INPUT_WINDOW_MEMBER_SET_MISMATCH", invalid.stdout + invalid.stderr)
        self.assertFalse(self.marker.exists())
        self.assignments_file.write_text(json.dumps(self.assignments))

        console = Path(os.environ["RF_MONTHLY_MAPPING_FLOW"]).resolve(strict=True)
        config = self.root / "monthly-explanation.json"
        metadata_uri = (self.workspace / "metadata.sqlite").as_uri() + "?mode=ro"

        def workspace_sequence():
            with database(metadata_uri, uri=True) as db:
                return db.execute("SELECT last_sequence FROM workspace_header").fetchone()

        mapping = None
        for number, fail_second in ((2100, False), (2101, True)):
            if fail_second:
                self.prepare_project(fail_second=True)
            run = self.call(intent="command:r128:" + f"{number:032x}")
            workflow = json.loads(run.stdout)["data"]["workflow"]
            command = workflow["command"]
            options = dict(version=1, workspace=str(self.workspace),
                           workspace_id=command["workspace"], workflow_id=command["command_id"],
                           task="day_total", window="month")
            # The authoring sources, original timezone files, and prepared
            # input are not part of the stopped reader's environment.
            for path in self.root.iterdir():
                if path.suffix in (".py", ".rfpy", ".tzif"):
                    path.unlink()
            before = self.marker.read_bytes()

            def explain(profile, error=None):
                config.write_text(json.dumps(profile), encoding="utf-8")
                config.chmod(0o600)
                sequence = workspace_sequence()
                result = subprocess.run(
                    [str(console), "mapped", "explain", str(config)],
                    env={"PATH": "/nonexistent", "HOME": str(self.root), "TZ": "Pacific/Apia"},
                    capture_output=True, text=True, timeout=15,
                )
                self.assertEqual(workspace_sequence(), sequence)
                self.assertEqual(self.marker.read_bytes(), before)
                if error:
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                    self.assertIn(error, result.stderr)
                    return None
                self.assertEqual(result.returncode, 0, result.stderr)
                return json.loads(result.stdout)

            result = explain(options)
            self.assertEqual(result["workflow_id"], command["command_id"])
            self.assertFalse(result["execution_authorized"])
            self.assertEqual(result["target_partition"], dict(
                space_revision_id=self.day_space, member_index=0, time_axis_binding_id=self.day_time,
            ))
            pin = result["window_pin"]
            self.assertEqual(pin["axis_binding_id"], self.hour_time)
            self.assertEqual(pin["subset"]["member_indices"], [0, 1])
            self.assertEqual((pin["window_start_local"], pin["window_end_local"]),
                             ("1706745600", "1711929600"))
            self.assertEqual(pin["utc_intervals"], [
                dict(start_utc="1706763600", end_utc="1710054000", offset_seconds="-18000"),
                dict(start_utc="1710054000", end_utc="1711944000", offset_seconds="-14400"),
            ])
            inputs = result["required_inputs"]
            self.assertEqual([row["input"] for row in inputs], ["first", "second"])
            for index, (producer, row) in enumerate(zip(("hour_a", "hour_b"), inputs, strict=True)):
                self.assertEqual(row["mapping_relation_id"], self.relation)
                self.assertEqual(row["source_partition"], self.assignments[producer])
                receipt = workflow["tasks"][producer]
                self.assertEqual(row["producer_command_id"], receipt["command"]["command_id"])
                if index == 1 and fail_second:
                    self.assertEqual(row["output"]["state"], "missing")
                    self.assertEqual(row["output"]["execution"], "FAILED")
                    self.assertIsNone(row["output"]["result_id"])
                else:
                    self.assertEqual(row["output"]["state"], "present")
                    self.assertEqual(row["output"]["result_id"], receipt["outputs"]["result"]["result"]["record_id"])
            if mapping is None:
                mapping = pin
                # Discover a different space with a third date inside the
                # window. It cannot add a requirement to the original plan.
                successor = self.register(self.seal("partition_space", dict(axes=["hour"], members=[
                    dict(hour=dict(tag="int", decimal=str(at)))
                    for at in [self.points[0], self.points[1], 1710475200]
                ])))
                self.register(self.seal("partition_mapping", dict(
                    source_space_revision_id=successor, target_space_revision_id=self.day_space,
                    pairs=[[0, 0], [1, 0], [2, 0]],
                )))
            else:
                self.assertEqual(pin, mapping)
            self.assertEqual(explain(options), result)
            explain(options | {"window": "unregistered"}, "MONTHLY_WINDOW_NOT_FOUND")
            explain(options | {"workspace_id": "other"}, "MONTHLY_MAPPING_WORKSPACE_MISMATCH")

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
        result = subprocess.run([str(self.flow), *args, "--monthly-calendar-windows", "--profile", str(self.profile), "--candidate-profile", "--json"],capture_output=True,text=True,timeout=20)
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
