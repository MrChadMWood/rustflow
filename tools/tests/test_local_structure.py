"""Structural columns, phase 1: declare, check and deliver asset roles.

Cases SC01-SC06 and SC17-SC23 (docs/architecture/structural-columns.md).
Python checks run without a native build. With ``RUSTFLOW_LOCAL_ENGINE``
naming a built ``flow-local`` the YAML parser, the native plan check and
engine runs on SQLite are exercised too; runs need an interpreter that can
import ``flow_sdk`` in isolated mode (a virtual environment or the wheel).
"""

import json
import os
from pathlib import Path
import pickle
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from flow_sdk import _local_cli, _local_worker, local
from flow_sdk.local import AssetView, UndeclaredRole, Uses, asset

_DAG = '''\
from typing import Annotated
from flow_sdk.local import AssetView, Uses, asset, task

dim_customer = asset("dw:dim_customer", roles={"key": "customer_id", "valid_from": ["valid_from"]})
orders = asset("dw:orders", roles={"key": "order_id"})
Target = Annotated[AssetView, Uses(match="key")]


@task
def extract():
    return 3


@task(inputs={"rows": "extract"})
def load(rows, target: Annotated[AssetView, Uses(match="key", order="valid_from")] = dim_customer):
    return rows + len(target.columns("key")) + 10 * len(target.column("valid_from"))


@task(bind={"other": "dw:dim_customer"}, after=["load"])
def audit(other: Target):
    return len(other.roles)
'''

_TASKS_PY = '''\
from typing import Annotated
from flow_sdk.local import AssetView, Uses


def extract():
    return 3


def load(rows, target: Annotated[AssetView, Uses(match="key", order="valid_from")]):
    return rows + len(target.columns("key")) + 10 * len(target.column("valid_from"))


def audit(other: Annotated[AssetView, Uses(match="key")]):
    return len(other.roles)
'''

_ASSETS_YAML = '''\
assets:
  "dw:dim_customer":
    roles:
      key: customer_id
      valid_from: [valid_from]
  "dw:orders":
    roles: {key: order_id}
'''

_PRODUCERS_YAML = '''\
producers:
  extract:
    callable: tasks.extract
  load:
    callable: tasks.load
    inputs:
      rows: {task: extract, output: result}
    bind:
      target: "dw:dim_customer"
  audit:
    callable: tasks.audit
    after: [load]
    bind:
      other: "dw:dim_customer"
'''

_YAML = "schema_version: 1\ndag_id: structure\n" + _ASSETS_YAML + _PRODUCERS_YAML

_ROLES = {"key": ["customer_id"], "valid_from": ["valid_from"]}
_BOUND = {
    "load": {"target": {"asset": "dw:dim_customer", "uses": {"match": ["key"], "order": ["valid_from"]},
                        "uses_origin": "python"}},
    "audit": {"other": {"asset": "dw:dim_customer", "uses": {"match": ["key"]}, "uses_origin": "python"}},
}


def _native():
    path = os.environ.get("RUSTFLOW_LOCAL_ENGINE")
    return Path(path) if path else None


def _runs_bodies():
    """Whether this interpreter can run task bodies under the engine."""
    probe = subprocess.run(
        [sys.executable, "-I", "-c", "import flow_sdk.local"], capture_output=True,
    )
    return probe.returncode == 0


class Folder(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = self.directory / "dag.py"
        self.source.write_text(_DAG, encoding="utf-8")

    def write(self, name, text):
        path = self.directory / name
        path.write_text(text, encoding="utf-8")
        return path


class Views(unittest.TestCase):
    """SC04, SC20: the view a body receives."""

    def test_view_columns_column_and_undeclared_role(self):
        view = asset("dw:dim_customer", roles={"key": ["customer_id", "region"], "valid_from": "valid_from"})
        self.assertEqual(view.key, "dw:dim_customer")
        self.assertEqual(view.columns("key"), ("customer_id", "region"))
        self.assertEqual(view.column("valid_from"), "valid_from")
        self.assertEqual(list(view.roles), ["key", "valid_from"])
        with self.assertRaisesRegex(ValueError, "has 2 columns"):
            view.column("key")
        with self.assertRaises(UndeclaredRole) as raised:
            view.columns("version")
        self.assertIn("dw:dim_customer", str(raised.exception))
        self.assertIn("'version'", str(raised.exception))
        self.assertIn("key, valid_from", str(raised.exception))
        with self.assertRaises(AttributeError):
            view.key = "other"
        self.assertEqual(pickle.loads(pickle.dumps(view)), view)
        # Column names are exact strings.
        self.assertEqual(asset("a:b", roles={"k": "Customer ID"}).column("k"), "Customer ID")

    def test_invalid_structures_are_refused_by_code(self):
        for key, roles in (
            ("nokey", {"k": "a"}), ("dw:x", {"9k": "a"}), ("dw:x", {"k": []}),
            ("dw:x", {"k": ["a", "a"]}), ("dw:x", {"k": ""}), ("dw:x", {"k": "a\nb"}),
            ("dw:x", {"k": "x" * 257}), ("dw:x", {f"r{i}": "a" for i in range(33)}),
            ("dw:x", {"k": [f"c{i}" for i in range(17)]}),
        ):
            with self.subTest(key=key, roles=roles), self.assertRaisesRegex(
                ValueError, "^INVALID_ASSET_STRUCTURE",
            ):
                asset(key, roles=roles)

    def test_uses_clauses(self):
        self.assertEqual(Uses(match=["key", "key"], order="valid_from").clauses,
                         {"match": ["key"], "order": ["valid_from"]})
        with self.assertRaises(TypeError):
            Uses(merge="key")

    def test_hand_built_view_equals_the_delivered_view(self):
        # SC04: the worker builds the view from the stored roles; calling the
        # plain function with a hand-built view gives the same result.
        options = {"inputs": {}, "bind": {"target": {"asset": "dw:dim_customer"}}}
        delivered = _local_worker.bound_views(
            {"target": {"key": "dw:dim_customer", "roles": _ROLES}}, options,
        )["target"]
        by_hand = asset("dw:dim_customer", roles={"key": "customer_id", "valid_from": "valid_from"})
        self.assertEqual(delivered, by_hand)
        self.assertEqual(hash(delivered), hash(by_hand))
        namespace = {}
        exec(compile(_TASKS_PY, "tasks.py", "exec"), namespace)
        self.assertEqual(namespace["load"](3, delivered), namespace["load"](3, by_hand))
        for bound in (None, {}, {"target": {"key": "dw:other", "roles": _ROLES}},
                      {"target": {"key": "dw:dim_customer"}}):
            with self.subTest(bound=bound), self.assertRaisesRegex(ValueError, "bound assets"):
                _local_worker.bound_views(bound, options)


class PythonPlan(Folder):
    """SC01, SC02, SC19-SC21 in the static Python plan."""

    def test_declared_roles_and_bindings_in_the_plan(self):
        report = local.plan(self.source)
        self.assertEqual(report["assets"], {"dw:dim_customer": {"roles": _ROLES}})
        tasks = {task["name"]: task for task in report["tasks"]}
        self.assertEqual({name: tasks[name].get("bind") for name in _BOUND}, _BOUND)
        self.assertNotIn("bind", tasks["extract"])
        # A bound parameter is not a required data input.
        self.assertEqual(tasks["load"]["inputs"], {"rows": "extract"})

    def test_plan_without_structure_has_no_new_members(self):
        self.source.write_text(
            "from flow_sdk.local import task\n@task\ndef a(): return 1\n", encoding="utf-8",
        )
        report = local.plan(self.source)
        self.assertEqual(report, {"version": 1, "tasks": [{"name": "a", "inputs": {}}]})

    def test_missing_role_in_an_annotation_is_refused_at_the_line(self):
        self.source.write_text(_DAG.replace('order="valid_from"', 'order="version"'), encoding="utf-8")
        with self.assertRaisesRegex(
            ValueError, r"^line 15: MISSING_STRUCTURAL_ROLE: .*target.*version \(order\).*dw:dim_customer",
        ):
            local.plan(self.source)

    def test_conflicting_uses_name_both_places(self):
        self.source.write_text(_DAG.replace(
            'bind={"other": "dw:dim_customer"}',
            'bind={"other": {"asset": "dw:dim_customer", "uses": {"order": "valid_from"}}}',
        ), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, r"^line 6: CONFLICTING_USES: .*\(line 19\)"):
            local.plan(self.source)
        # The same uses stated twice agree.
        self.source.write_text(_DAG.replace(
            'bind={"other": "dw:dim_customer"}',
            'bind={"other": {"asset": "dw:dim_customer", "uses": {"match": "key"}}}',
        ), encoding="utf-8")
        tasks = {task["name"]: task for task in local.plan(self.source)["tasks"]}
        self.assertEqual(tasks["audit"]["bind"], _BOUND["audit"])

    def test_stated_uses_without_annotation_and_no_uses_at_all(self):
        self.source.write_text(_DAG.replace(
            'bind={"other": "dw:dim_customer"}',
            'bind={"other": {"asset": "dw:dim_customer", "uses": {"group": "key"}}}',
        ).replace("other: Target", "other"), encoding="utf-8")
        tasks = {task["name"]: task for task in local.plan(self.source)["tasks"]}
        self.assertEqual(tasks["audit"]["bind"]["other"],
                         {"asset": "dw:dim_customer", "uses": {"group": ["key"]}, "uses_origin": "python"})
        # SC20: no uses anywhere plans with origin none.
        self.source.write_text(_DAG.replace("other: Target", "other"), encoding="utf-8")
        tasks = {task["name"]: task for task in local.plan(self.source)["tasks"]}
        self.assertEqual(tasks["audit"]["bind"]["other"],
                         {"asset": "dw:dim_customer", "uses_origin": "none"})

    def test_one_asset_declared_twice_is_refused_with_both_lines(self):
        self.source.write_text(
            _DAG + '\nagain = asset("dw:dim_customer", roles={"key": "id"})\n', encoding="utf-8",
        )
        with self.assertRaisesRegex(
            ValueError, r"^line 23: DUPLICATE_ASSET_STRUCTURE: .*Python line 4",
        ):
            local.plan(self.source)

    def test_bound_parameter_that_is_also_an_input_is_refused(self):
        self.source.write_text(_DAG.replace(
            'bind={"other": "dw:dim_customer"}, after=["load"]',
            'bind={"other": "dw:dim_customer"}, inputs={"other": "load"}',
        ), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "INVALID_ASSET_BINDING"):
            local.plan(self.source)

    def test_bind_options_are_checked(self):
        for bind in ('{"other": "nokey"}', '{"other": 3}', '{"other": {"asset": "dw:dim_customer", "x": 1}}',
                     '{"other": {"asset": "dw:dim_customer", "uses": {"merge": "key"}}}', "{}"):
            with self.subTest(bind=bind):
                self.source.write_text(
                    _DAG.replace('bind={"other": "dw:dim_customer"}', f"bind={bind}"), encoding="utf-8",
                )
                with self.assertRaises(ValueError):
                    local.plan(self.source)


class WorkerDelivery(Folder):
    """SC04, SC20: the worker passes each bound parameter its view."""

    def run_task(self, task, inputs, bound):
        request = local._encode({"version": 1, "source": _DAG, "task": task, "inputs": inputs,
                                 "bound": bound})
        return _local_worker._execute(*_local_worker._request(request))

    def test_bodies_receive_views_and_undeclared_lookups_fail(self):
        bound = {"target": {"key": "dw:dim_customer", "roles": _ROLES}}
        self.assertEqual(self.run_task("load", {"rows": 3}, bound),
                         {"version": 1, "status": "succeeded", "value": 3 + 1 + 100})
        self.assertEqual(
            self.run_task("audit", {}, {"other": {"key": "dw:dim_customer", "roles": _ROLES}}),
            {"version": 1, "status": "succeeded", "value": 2},
        )
        with self.assertRaisesRegex(ValueError, "bound assets"):
            self.run_task("load", {"rows": 3}, None)


class EngineWorkerDelivery(Folder):
    """SC04 on the execution engine's worker: views come from the request."""

    def run_task(self, task, inputs, bound):
        from flow_sdk import _engine_worker

        bundle = self.directory / "bundle"
        bundle.mkdir(exist_ok=True)
        (bundle / "structure_bundle.py").write_text(_DAG, encoding="utf-8")
        from flow_sdk import _values

        # Values travel as files of a private attempt directory (default codec).
        values = Path(tempfile.mkdtemp(dir=self.directory))
        files = {}
        for number, (parameter, value) in enumerate(inputs.items()):
            (values / f"in-{number}").write_bytes(_values.encode(value, _values.DEFAULT))
            files[parameter] = {"file": f"in-{number}", "codec": _values.DEFAULT}
        request = {
            "version": 1, "task": task, "inputs": files, "retry": False, "trusted": False,
            "outputs": {"return": {"file": "out-0", "codec": _values.DEFAULT}},
            "dir": str(values),
            "code": {"kind": "bundle", "path": str(bundle), "module": "structure_bundle"},
        }
        if bound is not None:
            request["bound"] = bound
        self.addCleanup(sys.modules.pop, "structure_bundle", None)
        self.addCleanup(lambda: str(bundle) in sys.path and sys.path.remove(str(bundle)))
        reply = _engine_worker._decode_request(local._encode(request))()
        if reply.get("status") == "succeeded":
            reply["value"] = _values.decode((values / "out-0").read_bytes(), _values.DEFAULT)
        return reply

    def test_bodies_receive_views_from_the_request(self):
        bound = {"target": {"key": "dw:dim_customer", "roles": _ROLES}}
        self.assertEqual(self.run_task("load", {"rows": 3}, bound),
                         {"version": 1, "status": "succeeded", "value": 3 + 1 + 100})
        self.assertEqual(
            self.run_task("audit", {}, {"other": {"key": "dw:dim_customer", "roles": {"key": "id"}}}),
            {"version": 1, "status": "succeeded", "value": 1},
        )
        for bad in ({}, {"rows": {"key": "dw:x", "roles": {}}}, {"target": {"key": "x", "roles": {}}},
                    {"target": {"key": "dw:x"}}, {"target": {"key": "dw:x", "roles": {"key": 3}}}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.run_task("load", {"rows": 3}, bad)

@unittest.skipUnless(_native(), "RUSTFLOW_LOCAL_ENGINE names no built flow-local")
class Native(Folder):
    """The native YAML parser, plan check, submit, run, inspect and catalog."""

    def setUp(self):
        super().setUp()
        self.enterContext(patch.object(local, "_NATIVE", _native()))
        self.tasks = self.write("tasks.py", _TASKS_PY)
        self.yaml = self.write("dag.yaml", _YAML)
        self.db = self.directory / "run.db"

    def test_yaml_parity_and_inherited_uses(self):
        # SC17, SC18: the manifest restates no uses and lowers to the same
        # assets and bindings as the Python module; tasks.py is not imported.
        python = local.plan(self.source)
        modules = set(sys.modules)
        yaml = local.plan(self.tasks, yaml=self.yaml)
        self.assertEqual(set(sys.modules) - modules, set())
        self.assertFalse((self.directory / "__pycache__").exists())
        # Only bound assets enter the plan; dw:orders is declared and unbound.
        self.assertEqual(yaml["assets"], python["assets"])
        bound = {task["name"]: task.get("bind") for task in yaml["tasks"]}
        self.assertEqual({name: bound[name] for name in _BOUND}, _BOUND)

    def test_yaml_uses_agreement(self):
        # SC19: stated and equal is accepted; different is refused with both
        # locations; uses for an unannotated callable have origin yaml.
        self.yaml.write_text(_YAML.replace(
            '      other: "dw:dim_customer"',
            '      other: {asset: "dw:dim_customer", uses: {match: key}}',
        ), encoding="utf-8")
        tasks = {task["name"]: task for task in local.plan(self.tasks, yaml=self.yaml)["tasks"]}
        self.assertEqual(tasks["audit"]["bind"], _BOUND["audit"])
        self.yaml.write_text(_YAML.replace(
            '      other: "dw:dim_customer"',
            '      other: {asset: "dw:dim_customer", uses: {order: valid_from}}',
        ), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, r"^Python line 13: CONFLICTING_USES: .*\(YAML line 19, column 3\)"):
            local.plan(self.tasks, yaml=self.yaml)
        self.tasks.write_text(_TASKS_PY.replace(
            'other: Annotated[AssetView, Uses(match="key")]', "other",
        ), encoding="utf-8")
        tasks = {task["name"]: task for task in local.plan(self.tasks, yaml=self.yaml)["tasks"]}
        self.assertEqual(tasks["audit"]["bind"]["other"],
                         {"asset": "dw:dim_customer", "uses": {"order": ["valid_from"]}, "uses_origin": "yaml"})

    def test_declared_once_across_manifest_fragment_and_assets_file(self):
        # SC21: one key in two places is refused with both locations before
        # any store is opened.
        assets_file = self.write("assets.yaml", _ASSETS_YAML)
        fragment = _YAML.replace(
            "producers:\n", 'fragments:\n  - assets:\n      "dw:orders": {roles: {key: id}}\n'
            '    producers: {}\nproducers:\n', 1,
        )
        cases = (
            (self.tasks, {"yaml": self.write("fragment.yaml", fragment)},
             r"^YAML line \d+, column \d+: DUPLICATE_ASSET_STRUCTURE \(first at line \d+, column \d+\)"),
            (self.tasks, {"yaml": self.yaml, "assets": assets_file},
             r"DUPLICATE_ASSET_STRUCTURE: asset dw:dim_customer is declared at YAML line 4, column 3 "
             r"and at assets file .*assets.yaml line 2, column 3"),
            (self.source, {"assets": assets_file},
             r"^line 4: DUPLICATE_ASSET_STRUCTURE: asset dw:dim_customer is declared here and at assets file "),
        )
        for source, kwargs, pattern in cases:
            with self.subTest(kwargs=kwargs):
                with self.assertRaisesRegex(ValueError, pattern):
                    local.submit(source, self.db, **kwargs)
                self.assertFalse(self.db.exists())

    def test_assets_file_supplies_roles(self):
        without = _YAML.replace(_ASSETS_YAML, "")
        self.yaml.write_text(without, encoding="utf-8")
        with self.assertRaisesRegex(ValueError, r"YAML line \d+.*UNKNOWN_BOUND_ASSET.*dw:dim_customer"):
            local.submit(self.tasks, self.db, yaml=self.yaml)
        self.assertFalse(self.db.exists())
        assets_file = self.write("assets.yaml", "schema_version: 1\n" + _ASSETS_YAML)
        report = local.plan(self.tasks, yaml=self.yaml, assets=assets_file)
        self.assertEqual(report["assets"]["dw:dim_customer"], {"roles": _ROLES})
        self.write("bad.yaml", 'assets:\n  "dw:x": {roles: {key: []}}\n')
        with self.assertRaisesRegex(ValueError, "^assets file line 2, column .*INVALID_ASSET_STRUCTURE"):
            local.plan(self.tasks, yaml=self.yaml, assets=self.directory / "bad.yaml")

    def test_stated_missing_role_is_refused_by_check_and_submit(self):
        # SC02: refused at the YAML binding before anything is admitted. The
        # native plan check refuses the same plan (engine_tests.rs,
        # structure_refusals_name_the_task_role_and_asset).
        self.yaml.write_text(_YAML.replace(
            '      other: "dw:dim_customer"',
            '      other: {asset: "dw:dim_customer", uses: {order: version}}',
        ), encoding="utf-8")
        self.tasks.write_text(_TASKS_PY.replace(
            'other: Annotated[AssetView, Uses(match="key")]', "other",
        ), encoding="utf-8")
        with self.assertRaisesRegex(
            ValueError, r"YAML line \d+.*MISSING_STRUCTURAL_ROLE.*version \(order\).*dw:dim_customer",
        ):
            local.submit(self.tasks, self.db, yaml=self.yaml)
        self.assertFalse(self.db.exists())
        err = self.directory / "check.err"
        with open(err, "w") as stderr, patch.object(sys, "stderr", stderr):
            status = _local_cli.main(["run", str(self.tasks), "--yaml", str(self.yaml),
                                      "--db", str(self.db), "--slots", "1", "--check"])
        self.assertEqual(status, 2)
        self.assertIn("MISSING_STRUCTURAL_ROLE", err.read_text())
        self.assertFalse(self.db.exists())

    def test_existing_manifest_reports_no_new_members(self):
        # SC22 at the native boundary: no assets or bind, no new members.
        plain = _YAML.replace(_ASSETS_YAML, "").replace(
            '    bind:\n      target: "dw:dim_customer"\n', "",
        ).replace('    bind:\n      other: "dw:dim_customer"\n', "")
        result = subprocess.run([_native(), "authoring-yaml"], input=plain.encode(), capture_output=True)
        report = json.loads(result.stdout)
        self.assertEqual(report.keys(), {"version", "dag_id", "source_sha256", "tasks", "task_origins"})
        self.assertTrue(all("bind" not in task for task in report["tasks"]))

    @unittest.skipUnless(_runs_bodies(), "this interpreter cannot import flow_sdk in isolated mode")
    def test_runs_inspect_and_catalog(self):
        # SC01, SC04, SC23: Python and YAML plans run on the engine; inspect
        # and the catalog show the roles from the stored plan.
        for source, kwargs, db in ((self.source, {}, self.db),
                                   (self.tasks, {"yaml": self.yaml}, self.directory / "yaml.db")):
            with self.subTest(kwargs=kwargs):
                report = local.run(source, db, **kwargs)
                values = {name: task["value"] for name, task in report["tasks"].items()}
                self.assertEqual(values, {"extract": 3, "load": 104, "audit": 2})
                inspected = local.inspect_run(report["run"], db)
                self.assertEqual(inspected["assets"]["dw:dim_customer"]["roles"], _ROLES)
                bound = {(row["task"], row["parameter"]): row
                         for row in inspected["assets"]["dw:dim_customer"]["bound"]}
                self.assertEqual(bound[("load", "target")]["uses"], {"match": ["key"], "order": ["valid_from"]})
        catalog = self.directory / "catalog"
        catalog.mkdir(mode=0o700)
        with open(self.directory / "export.json", "w") as stdout, patch.object(sys, "stdout", stdout):
            self.assertEqual(_local_cli.main(["catalog", "export-engine", str(catalog), "--db", str(self.db)]), 0)
        sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "web" / "app" / "tests"))
        from read_model import Export
        assets = {row["id"]: row for row in Export(catalog).collection("assets")}
        [declared] = assets["dw:dim_customer"]["structure"]
        self.assertEqual(declared["roles"], _ROLES)
        self.assertEqual(sorted((b["task"]["id"], b["parameter"]) for b in declared["bound"]),
                         [("audit", "other"), ("load", "target")])

    @unittest.skipUnless(_runs_bodies(), "this interpreter cannot import flow_sdk in isolated mode")
    def test_undeclared_role_lookup_fails_the_attempt(self):
        # SC20: no uses anywhere plans and runs; a lookup of an undeclared
        # role fails the attempt with the role and asset named.
        self.source.write_text(_DAG.replace("other: Target", "other").replace(
            "return len(other.roles)", 'return len(other.columns("version"))',
        ), encoding="utf-8")
        with self.assertRaises(local.LocalRunIncomplete) as incomplete:
            local.run(self.source, self.db)
        audit = incomplete.exception.report["tasks"]["audit"]
        self.assertEqual(audit["state"], "failed")
        self.assertIn("UndeclaredRole", audit["failure_message"])
        self.assertIn("dw:dim_customer", audit["failure_message"])
        self.assertIn("version", audit["failure_message"])

    @unittest.skipUnless(_runs_bodies(), "this interpreter cannot import flow_sdk in isolated mode")
    def test_role_change_recomputes_bound_task_and_dependants(self):
        # SC05 with the assets file: changing any role of a bound asset
        # recomputes the task and its dependants; another asset's roles
        # reuse the parent's receipts.
        without = _YAML.replace(_ASSETS_YAML, "") + "  side:\n    callable: tasks.side\n"
        self.yaml.write_text(without, encoding="utf-8")
        self.tasks.write_text(_TASKS_PY + "\n\ndef side():\n    return 0\n", encoding="utf-8")
        assets_file = self.write("assets.yaml", _ASSETS_YAML)
        local.run(self.tasks, self.db, yaml=self.yaml, assets=assets_file, run_id="parent")
        from flow_sdk import _local_engine_rerun

        def decision(text, run):
            assets_file.write_text(text, encoding="utf-8")
            report = _local_engine_rerun.rerun(
                self.tasks, "parent", ["side"], db=self.db, dry_run=True,
                yaml=self.yaml, assets=assets_file,
            )
            return {row["task"]: row["action"] for row in report["decision"]["tasks"]}

        other = decision(_ASSETS_YAML.replace("order_id", "order_key"), "other")
        self.assertEqual(other["load"], "bind")
        self.assertEqual(other["audit"], "bind")
        changed = decision(_ASSETS_YAML.replace("valid_from: [valid_from]", "valid_from: [loaded_at]"),
                           "changed")
        self.assertEqual((changed["load"], changed["audit"]), ("run", "run"))


    @unittest.skipUnless(_runs_bodies(), "this interpreter cannot import flow_sdk in isolated mode")
    def test_python_role_change_recomputes_only_tasks_that_use_it(self):
        # SC05 with Python declarations: a role change of one asset does not
        # change every task of the module. A task that names the declaration
        # runs its new code; a task bound by key keeps its definition, and so
        # its parent's code, and runs again because its roles changed; the
        # others reuse the parent's results.
        source = _DAG + (
            "\n\n@task\ndef side():\n    return 0\n"
            '\n\n@task(bind={"probe": "dw:dim_customer"})\n'
            "def which(probe):\n    return len(open(__file__, encoding='utf-8').read())\n"
        )
        self.source.write_text(source, encoding="utf-8")
        local.run(self.source, self.db, run_id="parent")
        from flow_sdk import _local_engine_rerun

        def rerun(text, **options):
            self.source.write_text(text, encoding="utf-8")
            return _local_engine_rerun.rerun(self.source, "parent", ["side"], db=self.db, **options)

        def decision(text):
            report = rerun(text, dry_run=True)
            actions = {row["task"]: row["action"] for row in report["decision"]["tasks"]}
            return tuple(actions[name] for name in ("extract", "load", "audit", "which"))

        other = source.replace('"order_id"', '"order_key"')
        self.assertEqual(decision(other), ("bind", "bind", "bind", "bind"))
        roles = source.replace('"valid_from": ["valid_from"]', '"valid_from": ["loaded_at"]')
        self.assertEqual(decision(roles), ("bind", "run", "run", "run"))
        # Any other module byte is shared by every task.
        shared = source.replace("\n\n@task\ndef extract", "\nLIMIT = 1\n\n@task\ndef extract")
        self.assertEqual(decision(shared), ("run", "run", "run", "run"))
        report = rerun(roles, run_id="child")
        values = {name: task.get("value") for name, task in report["report"]["tasks"].items()}
        # `load` ran the new module; `which` ran the parent's module text.
        self.assertEqual((values["load"], values["audit"], values["which"]),
                         (3 + 1 + 90, 2, len(source)))

if __name__ == "__main__":
    unittest.main()
