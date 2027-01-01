"""Structural columns: declare, check and deliver asset roles, and reuse one
function for several tasks.

Cases SC01-SC08 and SC17-SC23 (docs/architecture/structural-columns.md) and
R32-G07, an asset's optional description, owners and tags, and decision D8,
its optional physical dataset (docs/runbooks/asset-roles.md).
Python checks run without a native build. On a built ``flow-local``
(``RUSTFLOW_LOCAL_ENGINE`` or the current debug build) the YAML parser, the
native plan check and engine runs on SQLite are exercised too; task bodies
run in an interpreter that imports this checkout's ``rflow`` in isolated
mode (``local_plan_check.body_python``).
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

from rflow import _local_cli, _local_worker, local
from rflow.local import AssetView, UndeclaredRole, Uses, asset
from local_plan_check import engine as local_engine, use_engine

_DAG = '''\
from typing import Annotated
from rflow.local import AssetView, Uses, asset, task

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
from rflow.local import AssetView, Uses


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


_REUSE = """\
from typing import Annotated
from rflow.local import AssetView, Uses, asset, task

customers = asset("crm:customers", roles={"key": "customer_id"})
products = asset("erp:products", roles={"key": ["sku", "region"]})


@task
def extract():
    return 3


@task(retry={"delay_ms": 10})
def count_keys(source: Annotated[AssetView, Uses(match="key")], rows):
    return rows + len(source.columns("key"))


customer_keys = count_keys.bind(source=customers, rows=extract.output)
product_keys = count_keys.bind(source=products, rows=extract.output)


@task
def total(a=customer_keys.output, b=product_keys.output):
    return 10 * a + b


@task
def side():
    return 0
"""

_REUSE_TASKS = """\
from typing import Annotated
from rflow.local import AssetView, Uses


def extract():
    return 3


def count_keys(source: Annotated[AssetView, Uses(match="key")], rows):
    return rows + len(source.columns("key"))


def total(a, b):
    return 10 * a + b


def side():
    return 0
"""

_REUSE_YAML = """\
schema_version: 1
dag_id: reuse
assets:
  "crm:customers": {roles: {key: customer_id}}
  "erp:products": {roles: {key: [sku, region]}}
producers:
  extract:
    callable: tasks.extract
  customer_keys:
    callable: tasks.count_keys
    retry: {delay_ms: 10}
    inputs:
      rows: {task: extract, output: result}
    bind: {source: "crm:customers"}
  product_keys:
    callable: tasks.count_keys
    retry: {delay_ms: 10}
    inputs:
      rows: {task: extract, output: result}
    bind: {source: "erp:products"}
  total:
    callable: tasks.total
    inputs:
      a: {task: customer_keys, output: result}
      b: {task: product_keys, output: result}
  side:
    callable: tasks.side
"""

_REUSE_PLAN = {
    "customer_keys": {"name": "customer_keys", "inputs": {"rows": "extract"}, "retry": {"delay_ms": 10},
                      "function": "count_keys",
                      "bind": {"source": {"asset": "crm:customers", "uses": {"match": ["key"]},
                                          "uses_origin": "python"}}},
    "product_keys": {"name": "product_keys", "inputs": {"rows": "extract"}, "retry": {"delay_ms": 10},
                     "function": "count_keys",
                     "bind": {"source": {"asset": "erp:products", "uses": {"match": ["key"]},
                                         "uses_origin": "python"}}},
    "total": {"name": "total", "inputs": {"a": "customer_keys", "b": "product_keys"}},
}


_MYPY_GOOD = """\
from typing import Annotated

from rflow.local import AssetView, Uses, asset, task

customers = asset("crm:customers", roles={"key": "customer_id"})
products = asset("erp:products", roles={"key": ["sku", "region"]})


@task
def extract() -> int:
    return 3


@task
def count_keys(source: Annotated[AssetView, Uses(match="key")], rows: int) -> int:
    return rows + len(source.columns("key"))


customer_keys = count_keys.bind(source=customers, rows=extract.output)
product_keys = count_keys.bind(source=products, rows=extract.output)


@task
def total(a: int = customer_keys.output, b: int = product_keys.output) -> int:
    return a + b
"""

_MYPY_BAD = """\
from rflow.local import AssetView, asset, task

customers = asset("crm:customers", roles={"key": "customer_id"})


@task
def count_keys(source: AssetView, rows: int) -> int:
    return rows + len(source.columns("key"))


wrong_name = count_keys.bind(sorce=customers, rows=1)
wrong_type = count_keys.bind(source="crm:customers", rows=1)
wrong_input = count_keys.bind(source=customers, rows="three")
"""

def _native():
    return local_engine()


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
            "from rflow.local import task\n@task\ndef a(): return 1\n", encoding="utf-8",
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


class ReusePlan(Folder):
    """SC07 in the static Python plan: one function backs several tasks."""

    def plan(self, text):
        self.source.write_text(text, encoding="utf-8")
        return {task["name"]: task for task in local.plan(self.source)["tasks"]}

    def test_each_binding_is_its_own_task_of_one_function(self):
        tasks = self.plan(_REUSE)
        # The bound function is not itself a task; each binding is, under
        # its assigned name, with the function's options and uses.
        self.assertNotIn("count_keys", tasks)
        self.assertEqual({name: tasks[name] for name in _REUSE_PLAN}, _REUSE_PLAN)
        self.assertEqual(set(local.plan(self.source)["assets"]), {"crm:customers", "erp:products"})
        # The literal form, with its own options per task.
        literal = _REUSE.replace('@task(retry={"delay_ms": 10})\n', "").replace(
            "count_keys.bind(source=customers, rows=extract.output)",
            'task(inputs={"rows": "extract"}, retry={"delay_ms": 10}, bind={"source": "crm:customers"})(count_keys)',
        ).replace(
            "count_keys.bind(source=products, rows=extract.output)",
            'task(inputs={"rows": "extract"}, retry={"delay_ms": 10}, bind={"source": "erp:products"})(count_keys)',
        )
        self.assertEqual({name: tasks[name] for name in _REUSE_PLAN},
                         {name: self.plan(literal)[name] for name in _REUSE_PLAN})

    def test_the_module_still_imports_and_bound_tasks_call_their_function(self):
        namespace = {}
        exec(compile(_REUSE, "reuse.py", "exec"), namespace)
        view = asset("erp:products", roles={"key": ["sku", "region"]})
        self.assertEqual(namespace["product_keys"](source=view, rows=1), 3)
        self.assertEqual(namespace["product_keys"].__wrapped__, namespace["count_keys"])
        self.assertEqual(set(namespace["customer_keys"].arguments), {"source", "rows"})
        with self.assertRaises(TypeError):
            namespace["count_keys"].bind(view)

    def test_reuse_refusals_point_at_the_statement(self):
        line = _REUSE.splitlines().index("customer_keys = count_keys.bind(source=customers, rows=extract.output)") + 1
        binding = "count_keys.bind(source=customers, rows=extract.output)"
        for replacement, pattern in (
            ("count_keys.bind(customers)", "keyword arguments"),
            ("count_keys.bind(sorce=customers, rows=extract.output)",
             "INVALID_ASSET_BINDING: bind names sorce, which is not a parameter of count_keys"),
            ("count_keys.bind(source=3, rows=extract.output)", "must name an asset"),
            ("count_keys.bind()", "at least one argument"),
            ("count_keys.bind(source=customers, rows=total.output)", "output of a task defined above"),
            ("nothing.bind(source=customers)", "not a function defined above"),
        ):
            with self.subTest(replacement=replacement), self.assertRaisesRegex(ValueError, f"^line {line}: .*{pattern}"):
                self.plan(_REUSE.replace(binding, replacement))
        # A bound function must be a task; a task is bound, not applied again.
        with self.assertRaisesRegex(ValueError, "decorate it with @task"):
            self.plan(_REUSE.replace('@task(retry={"delay_ms": 10})\n', ""))
        with self.assertRaisesRegex(ValueError, "bind it with count_keys.bind"):
            self.plan(_REUSE + "\nagain = task(count_keys)\n")
        with self.assertRaisesRegex(ValueError, "invalid or duplicate module binding"):
            self.plan(_REUSE.replace("product_keys = count_keys", "customer_keys = count_keys"))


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

    def run_task(self, task, inputs, bound, *, source=_DAG, **extra):
        from rflow import _engine_worker

        bundle = self.directory / "bundle"
        bundle.mkdir(exist_ok=True)
        (bundle / "structure_bundle.py").write_text(source, encoding="utf-8")
        from rflow import _values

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
            "code": {"kind": "bundle", "path": str(bundle), "module": "structure_bundle"}, **extra,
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

    def test_a_bound_task_runs_its_function_with_its_own_views(self):
        # SC07: each task of one function receives the views of its own
        # bindings; the request names the function to call.
        for task, key, roles, value in (
            ("customer_keys", "crm:customers", {"key": ["customer_id"]}, 4),
            ("product_keys", "erp:products", {"key": ["sku", "region"]}, 5),
        ):
            with self.subTest(task=task):
                self.assertEqual(
                    self.run_task(task, {"rows": 3}, {"source": {"key": key, "roles": roles}},
                                  source=_REUSE, function="count_keys"),
                    {"version": 1, "status": "succeeded", "value": value},
                )
        for function in ("customer_keys", "not.a.name", 3):
            with self.subTest(function=function), self.assertRaises(ValueError):
                self.run_task("customer_keys", {"rows": 3}, None, source=_REUSE, function=function)

class Native(Folder):
    """The native YAML parser, plan check, submit, run, inspect and catalog."""

    def setUp(self):
        super().setUp()
        use_engine(self)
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

    def test_yaml_producers_of_one_callable_lower_like_python_bindings(self):
        # SC07 in YAML: two producers name one callable; the plan equals the
        # Python module's, tasks.py is not imported, and a manifest without
        # a shared callable lowers to the same source as before.
        python = self.write("reuse.py", _REUSE)
        self.tasks.write_text(_REUSE_TASKS, encoding="utf-8")
        self.yaml.write_text(_REUSE_YAML, encoding="utf-8")
        modules = set(sys.modules)
        lowered = local._execution_plan(self.tasks, yaml=self.yaml, code=True)
        self.assertEqual(set(sys.modules) - modules, set())
        yaml = {task["name"]: task for task in lowered["tasks"]}
        expected = {name: task for name, task in _REUSE_PLAN.items()}
        self.assertEqual({name: yaml[name] for name in expected}, expected)
        self.assertEqual(local.plan(self.tasks, yaml=self.yaml)["assets"], local.plan(python)["assets"])
        self.assertTrue(lowered["source"].endswith(
            "customer_keys = task(inputs={'rows': 'extract'}, retry={'delay_ms': 10}, "
            "bind={'source': 'crm:customers'})(count_keys)\n"
            "product_keys = task(inputs={'rows': 'extract'}, retry={'delay_ms': 10}, "
            "bind={'source': 'erp:products'})(count_keys)\n"), lowered["source"])
        plain = local._execution_plan(self.write("plain.py", _TASKS_PY), yaml=self.write("plain.yaml", _YAML),
                                      code=True)["source"]
        self.assertNotIn(")(", plain)
        self.assertTrue(plain.endswith(_TASKS_PY.splitlines(keepends=True)[-1]))
        # A producer naming a missing callable, or a decorated one, is refused.
        self.yaml.write_text(_REUSE_YAML.replace("tasks.count_keys\n    retry: {delay_ms: 10}\n    inputs:\n"
                                                 "      rows: {task: extract, output: result}\n"
                                                 '    bind: {source: "erp:products"}',
                                                 "tasks.missing\n    retry: {delay_ms: 10}\n    inputs:\n"
                                                 "      rows: {task: extract, output: result}\n"
                                                 '    bind: {source: "erp:products"}'), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "matching top-level Python function"):
            local.plan(self.tasks, yaml=self.yaml)

    def test_bound_tasks_run_and_rerun_independently(self):
        # SC07, SC08: Python and YAML bindings of one function run on the
        # engine with their own views; a function edit recomputes every task
        # it backs, a role or binding edit only the task that names it.
        self.tasks.write_text(_REUSE_TASKS, encoding="utf-8")
        self.yaml.write_text(_REUSE_YAML, encoding="utf-8")
        values = {"extract": 3, "customer_keys": 4, "product_keys": 5, "total": 45, "side": 0}
        from rflow import _local_engine_rerun

        for label, source, edits, kwargs in (
            ("python", self.write("reuse.py", _REUSE), _REUSE, {}),
            # YAML roles stay in the manifest: a role edit changes only the
            # tasks that bind the asset.
            ("yaml", self.yaml, _REUSE_YAML, {"yaml": self.yaml}),
        ):
            with self.subTest(label):
                module = self.tasks if kwargs else source
                db = self.directory / f"{label}.db"
                report = local.run(module, db, run_id="parent", **kwargs)
                self.assertEqual({name: task["value"] for name, task in report["tasks"].items()}, values)
                bound = local.inspect_run("parent", db)["assets"]
                self.assertEqual([row["task"] for row in bound["erp:products"]["bound"]], ["product_keys"])

                def decision(path, text, original):
                    path.write_text(text, encoding="utf-8")
                    try:
                        report = _local_engine_rerun.rerun(module, "parent", ["side"], db=db, dry_run=True,
                                                           **kwargs)
                    finally:
                        path.write_text(original, encoding="utf-8")
                    actions = {row["task"]: row["action"] for row in report["decision"]["tasks"]}
                    return tuple(actions[name] for name in ("extract", "customer_keys", "product_keys", "total"))

                body = (self.tasks if kwargs else source)
                body_text = body.read_text(encoding="utf-8")
                self.assertEqual(decision(source, edits, edits), ("bind", "bind", "bind", "bind"))
                self.assertEqual(decision(body, body_text.replace("return rows +", "return 1 + rows +"), body_text),
                                 ("bind", "run", "run", "run"))
                roles = edits.replace('[sku, region]', "[sku]").replace('["sku", "region"]', '"sku"')
                self.assertEqual(decision(source, roles, edits), ("bind", "bind", "run", "run"))
                if not kwargs:
                    rebound = edits.replace("bind(source=products", "bind(source=customers")
                    self.assertEqual(decision(source, rebound, edits), ("bind", "bind", "run", "run"))

    def test_yaml_manifest_edits_recompute_only_the_tasks_they_change(self):
        # A manifest edit is not code every task shares: a task's own entry,
        # the roles of an asset it binds or its function in tasks.py change
        # it (and its dependants); other edits reuse the parent's receipts.
        self.tasks.write_text(_REUSE_TASKS, encoding="utf-8")
        self.yaml.write_text(_REUSE_YAML, encoding="utf-8")
        local.run(self.tasks, self.db, yaml=self.yaml, run_id="parent")
        from rflow import _local_engine_rerun

        names = ("extract", "customer_keys", "product_keys", "total", "side")

        def decision(path, text, original, selected="side"):
            path.write_text(text, encoding="utf-8")
            try:
                report = _local_engine_rerun.rerun(self.tasks, "parent", [selected], db=self.db,
                                                   dry_run=True, yaml=self.yaml)
            finally:
                path.write_text(original, encoding="utf-8")
            actions = {row["task"]: row["action"] for row in report["decision"]["tasks"]}
            return {name: actions.pop(name) for name in names if name in actions}, actions

        manifest, tasks = (self.yaml, _REUSE_YAML), (self.tasks, _REUSE_TASKS)
        bind = dict.fromkeys(names, "bind") | {"side": "run"}
        added = _REUSE_YAML + (
            "  extra_keys:\n    callable: tasks.count_keys\n    inputs:\n"
            "      rows: {task: extract, output: result}\n"
            '    bind: {source: "crm:customers"}\n'
        )
        removed = _REUSE_YAML.replace(_REUSE_YAML[_REUSE_YAML.index("  total:"):_REUSE_YAML.index("  side:")], "")
        for label, (path, original), text, expected, new in (
            ("unchanged", manifest, _REUSE_YAML, bind, {}),
            ("comment and dag_id", manifest, "# edited\n" + _REUSE_YAML.replace("dag_id: reuse", "dag_id: other"),
             bind, {}),
            ("one task's entry", manifest, _REUSE_YAML.replace("retry: {delay_ms: 10}\n    inputs:\n"
                                                               "      rows: {task: extract, output: result}\n"
                                                               '    bind: {source: "erp:products"}',
                                                               "retry: {delay_ms: 20}\n    inputs:\n"
                                                               "      rows: {task: extract, output: result}\n"
                                                               '    bind: {source: "erp:products"}'),
             bind | {"product_keys": "run", "total": "run"}, {}),
            ("one asset's role", manifest, _REUSE_YAML.replace("[sku, region]", "[sku]"),
             bind | {"product_keys": "run", "total": "run"}, {}),
            ("the shared callable", tasks, _REUSE_TASKS.replace("return rows +", "return 1 + rows +"),
             bind | {"customer_keys": "run", "product_keys": "run", "total": "run"}, {}),
            ("shared module code", tasks, _REUSE_TASKS.replace("from rflow", "import os\nfrom rflow"),
             dict.fromkeys(names, "run"), {}),
            ("an added task", manifest, added, bind, {"extra_keys": "run"}),
            ("a removed leaf", manifest, removed, {name: bind[name] for name in names if name != "total"}, {}),
        ):
            with self.subTest(label):
                self.assertEqual(decision(path, text, original), (expected, new))
        # The role edit runs: product_keys keeps its definition and the
        # parent's code, and reads the new roles; the others are bound.
        self.yaml.write_text(_REUSE_YAML.replace("[sku, region]", "[sku]"), encoding="utf-8")
        report = _local_engine_rerun.rerun(self.tasks, "parent", ["side"], db=self.db, run_id="child",
                                           yaml=self.yaml)
        values = {name: task.get("value") for name, task in report["report"]["tasks"].items()}
        self.assertEqual((values["customer_keys"], values["product_keys"], values["total"]), (4, 4, 44))
        resumed = local.resume(self.tasks, self.db, yaml=self.yaml, run_id="child")
        self.assertTrue(report["report"]["revision"])
        self.assertEqual(resumed["revision"], report["report"]["revision"])

    def test_existing_manifest_reports_no_new_members(self):
        # SC22 at the native boundary: no assets or bind, no new members.
        plain = _YAML.replace(_ASSETS_YAML, "").replace(
            '    bind:\n      target: "dw:dim_customer"\n', "",
        ).replace('    bind:\n      other: "dw:dim_customer"\n', "")
        result = subprocess.run([_native(), "authoring-yaml"], input=plain.encode(), capture_output=True)
        report = json.loads(result.stdout)
        self.assertEqual(report.keys(), {"version", "dag_id", "source_sha256", "tasks", "task_origins"})
        self.assertTrue(all("bind" not in task for task in report["tasks"]))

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
        # The native exporter writes its report to file descriptor 1.
        with open(self.directory / "export.json", "w") as stdout, patch.object(sys, "stdout", stdout):
            saved = os.dup(1)
            os.dup2(stdout.fileno(), 1)
            try:
                code = _local_cli.main(["catalog", "export-engine", str(catalog), "--db", str(self.db)])
            finally:
                os.dup2(saved, 1)
                os.close(saved)
            self.assertEqual(code, 0)
        sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "web" / "app" / "tests"))
        from read_model import Export
        assets = {row["id"]: row for row in Export(catalog).collection("assets")}
        [declared] = assets["dw:dim_customer"]["structure"]
        self.assertEqual(declared["roles"], _ROLES)
        self.assertEqual(sorted((b["task"]["id"], b["parameter"]) for b in declared["bound"]),
                         [("audit", "other"), ("load", "target")])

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

    def test_role_change_recomputes_bound_task_and_dependants(self):
        # SC05 with the assets file: changing any role of a bound asset
        # recomputes the task and its dependants; another asset's roles
        # reuse the parent's receipts.
        without = _YAML.replace(_ASSETS_YAML, "") + "  side:\n    callable: tasks.side\n"
        self.yaml.write_text(without, encoding="utf-8")
        self.tasks.write_text(_TASKS_PY + "\n\ndef side():\n    return 0\n", encoding="utf-8")
        assets_file = self.write("assets.yaml", _ASSETS_YAML)
        local.run(self.tasks, self.db, yaml=self.yaml, assets=assets_file, run_id="parent")
        from rflow import _local_engine_rerun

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
        from rflow import _local_engine_rerun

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


_DESCRIBED = """\
from rflow.local import AssetView, asset, task

orders = asset(
    "dw:orders",
    roles={"key": "order_id"},
    description="One row per order.",
    owners=["team:sales", {"name": "user:jdoe", "type": "MAINTAINER"}],
    tags=["pii", {"tier": "gold"}],
)
plain = asset("dw:plain", roles={"key": "id"})


@task(bind={"orders": "dw:orders", "plain": "dw:plain"})
def load(orders: AssetView, plain: AssetView):
    return len(orders.roles) + len(plain.roles)
"""

_DESCRIBED_TASKS = """\
def load(orders, plain):
    return len(orders.roles) + len(plain.roles)


def side():
    return 0
"""

_DESCRIBED_ASSETS = """\
assets:
  "dw:orders":
    roles: {key: order_id}
    description: One row per order.
    owners: [team:sales, {name: user:jdoe, type: MAINTAINER}]
    tags: [pii, {tier: gold}]
  "dw:plain":
    roles: {key: id}
"""

_DESCRIBED_YAML = (
    "schema_version: 1\ndag_id: described\n" + _DESCRIBED_ASSETS
    + "producers:\n  load:\n    callable: tasks.load\n    bind:\n"
    '      orders: "dw:orders"\n      plain: "dw:plain"\n'
    "  side:\n    callable: tasks.side\n"
)

_DECLARED = {
    "roles": {"key": ["order_id"]},
    "description": "One row per order.",
    "owners": [{"name": "team:sales"}, {"name": "user:jdoe", "type": "MAINTAINER"}],
    "tags": [{"key": "pii"}, {"key": "tier", "value": "gold"}],
}


class Described(Folder):
    """R32-G07: optional descriptive fields in the static Python plan."""

    def setUp(self):
        super().setUp()
        self.source.write_text(_DESCRIBED, encoding="utf-8")

    def test_declared_fields_enter_the_plan_and_omitted_fields_stay_absent(self):
        assets = local.plan(self.source)["assets"]
        self.assertEqual(assets, {"dw:orders": _DECLARED, "dw:plain": {"roles": {"key": ["id"]}}})
        # The view a body receives is the roles alone.
        view = asset("dw:orders", roles={"key": "order_id"}, description="x", owners=["a"], tags=["b"])
        self.assertEqual(view, asset("dw:orders", roles={"key": "order_id"}))
        # A described asset no task binds is not in the plan.
        self.source.write_text(_DESCRIBED.replace('"plain": "dw:plain"', "").replace(
            ", plain: AssetView", "").replace(" + len(plain.roles)", ""), encoding="utf-8")
        self.assertEqual(set(local.plan(self.source)["assets"]), {"dw:orders"})

    def test_invalid_shapes_are_refused_naming_asset_and_key(self):
        for field, value, words in (
            ("description", "", "description"), ("description", 3, "description"),
            ("description", "a\x00b", "description"), ("description", "x" * 4097, "description"),
            ("owners", [], "owners"), ("owners", "team:sales", "owners"), ("owners", [42], "owners entry 1"),
            ("owners", [{"name": "a", "role": "b"}], "owners entry 1"),
            ("owners", [{"type": "MAINTAINER"}], "owners entry 1"),
            ("owners", ["a", {"name": "a"}], 'owners names "a" twice'),
            ("owners", [f"o{i}" for i in range(17)], "owners"),
            ("tags", [], "tags"), ("tags", {"pii": "yes"}, "tags"), ("tags", [{"a": "b", "c": "d"}], "tags entry 1"),
            ("tags", ["", "x"], "tags entry 1"), ("tags", ["pii", {"pii": "yes"}], 'tags names "pii" twice'),
            ("tags", [f"t{i}" for i in range(33)], "tags"),
        ):
            with self.subTest(field=field, value=value):
                with self.assertRaisesRegex(
                    ValueError, rf"^INVALID_ASSET_METADATA: asset dw:x: {words}",
                ):
                    asset("dw:x", roles={"k": "a"}, **{field: value})
        self.source.write_text(_DESCRIBED.replace('{"tier": "gold"}', '{"tier": 1}'), encoding="utf-8")
        with self.assertRaisesRegex(
            ValueError, r"^line 3: INVALID_ASSET_METADATA: asset dw:orders: tags entry 2",
        ):
            local.plan(self.source)
        self.source.write_text(_DESCRIBED.replace("owners=", "owner="), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, r"^line 3: asset\(\.\.\.\) takes .*, not owner$"):
            local.plan(self.source)


class NativeDescribed(Folder):
    """R32-G07 through the YAML parser, the engine, the catalog and lineage."""

    def setUp(self):
        super().setUp()
        use_engine(self)
        self.source.write_text(_DESCRIBED, encoding="utf-8")
        self.tasks = self.write("tasks.py", _DESCRIBED_TASKS)
        self.yaml = self.write("dag.yaml", _DESCRIBED_YAML)

    def cli(self, *argv):
        out = self.directory / "out.json"
        with open(out, "w") as stdout, patch.object(sys, "stdout", stdout):
            saved = os.dup(1)
            os.dup2(stdout.fileno(), 1)
            try:
                code = _local_cli.main(list(argv))
            finally:
                os.dup2(saved, 1)
                os.close(saved)
        self.assertEqual(code, 0, out.read_text(encoding="utf-8"))
        return out.read_text(encoding="utf-8")

    def test_python_and_yaml_authoring_produce_identical_plans(self):
        python = local.plan(self.source)
        yaml = local.plan(self.tasks, yaml=self.yaml)
        self.assertEqual(yaml["assets"], python["assets"])
        self.assertEqual(yaml["assets"]["dw:orders"], _DECLARED)
        assets_file = self.write("assets.yaml", "schema_version: 1\n" + _DESCRIBED_ASSETS)
        self.yaml.write_text(_DESCRIBED_YAML.replace(_DESCRIBED_ASSETS, ""), encoding="utf-8")
        self.assertEqual(local.plan(self.tasks, yaml=self.yaml, assets=assets_file)["assets"],
                         python["assets"])

    def test_invalid_yaml_shapes_are_refused_at_the_asset(self):
        for old, new, words in (
            ("[team:sales, ", "[42, ", "owners entry 1"),
            ("[pii, {tier: gold}]", "[{a: b, c: d}]", "tags entry 1"),
            ("description: One row per order.", 'description: ""', "description"),
            ("tags: [pii, {tier: gold}]", "tags: []", "tags"),
        ):
            with self.subTest(new=new):
                self.yaml.write_text(_DESCRIBED_YAML.replace(old, new), encoding="utf-8")
                with self.assertRaisesRegex(
                    ValueError,
                    rf"^YAML line 4, column 3: INVALID_ASSET_METADATA: asset dw:orders: {words}",
                ):
                    local.submit(self.tasks, self.directory / "run.db", yaml=self.yaml)
                self.assertFalse((self.directory / "run.db").exists())
        self.yaml.write_text(_DESCRIBED_YAML.replace("owners:", "owner:"), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "YAML_UNKNOWN_FIELD"):
            local.plan(self.tasks, yaml=self.yaml)

    def test_yaml_descriptive_edits_run_nothing_again(self):
        db = self.directory / "run.db"
        local.run(self.tasks, db, yaml=self.yaml, run_id="parent")
        from rflow import _local_engine_rerun

        self.yaml.write_text(_DESCRIBED_YAML.replace("One row per order.", "Orders.").replace(
            "[pii, {tier: gold}]", "[pii]"), encoding="utf-8")
        report = _local_engine_rerun.rerun(self.tasks, "parent", ["side"], db=db, dry_run=True,
                                           yaml=self.yaml)
        actions = {row["task"]: row["action"] for row in report["decision"]["tasks"]}
        self.assertEqual(actions["load"], "bind")

    def test_a_declared_owner_reaches_catalog_and_lineage_as_declared(self):
        db = self.directory / "run.db"
        report = local.run(self.source, db)
        self.assertEqual(report["tasks"]["load"]["value"], 2)
        catalog = self.directory / "catalog"
        catalog.mkdir(mode=0o700)
        self.cli("catalog", "export-engine", str(catalog), "--db", str(db))
        sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "web" / "app" / "tests"))
        from read_model import Export
        export = Export(catalog)
        orders = export.get("assets", {"type": "asset", "id": "dw:orders"})
        self.assertEqual(orders["owners"], ["team:sales", "user:jdoe"])
        self.assertEqual(orders["declared"]["origin"], "declared")
        self.assertEqual(orders["declared"]["owners"], _DECLARED["owners"])
        plain = export.get("assets", {"type": "asset", "id": "dw:plain"})
        self.assertNotIn("declared", plain)
        self.assertEqual((plain["description"], plain["owners"], plain["tags"]), (None, None, None))
        lineage = json.loads(self.cli("catalog", "openlineage-engine", "--db", str(db)))
        self.assertFalse([event for event in lineage["events"] if "dataset" in event])
        datasets = [event["dataset"] for event in lineage["declared"] if "dataset" in event]
        self.assertEqual([dataset["name"] for dataset in datasets], ["dw:orders", "dw:plain"])
        self.assertEqual(list(datasets[1]["facets"]), ["rflow_asset"])
        facets = datasets[0]["facets"]
        self.assertEqual(facets["ownership"]["owners"], _DECLARED["owners"])
        self.assertEqual(facets["documentation"]["description"], "One row per order.")
        self.assertEqual(facets["rflow_asset"]["level"], "declared")
        self.assertEqual(datasets[0]["namespace"], lineage["namespace"])


_LOCATED = """\
from rflow.local import AssetView, asset, task

orders = asset("lake:orders", roles={"key": "id"},
               dataset={"namespace": "s3://lake", "name": "sales/orders.json"})
totals = asset("lake:totals", dataset={"namespace": "s3://lake", "name": "sales/totals.json"})
plain = asset("lake:plain")


@task(bind={"orders": "lake:orders"})
def audit(orders: AssetView):
    return len(orders.roles)


@task(assets=["lake:totals"], record_assets=True)
def total():
    return 6


@task(assets=["lake:plain"], record_assets=True)
def other():
    return 1
"""

_LOCATED_BOUND = """\
from rflow.local import AssetView, asset, task

orders = asset("lake:orders", roles={"key": "id"},
               dataset={"namespace": "s3://lake", "name": "sales/orders.json"})


@task(bind={"orders": "lake:orders"})
def audit(orders: AssetView):
    return len(orders.roles)
"""

_LOCATED_ASSETS = """\
assets:
  "lake:orders":
    roles: {key: id}
    dataset: {namespace: "s3://lake", name: sales/orders.json}
"""

_LOCATED_YAML = (
    "schema_version: 1\ndag_id: located\n" + _LOCATED_ASSETS
    + "producers:\n  audit:\n    callable: tasks.audit\n    bind:\n"
    '      orders: "lake:orders"\n'
)

_ORDERS_DATASET = {"namespace": "s3://lake", "name": "sales/orders.json"}
_TOTALS_DATASET = {"namespace": "s3://lake", "name": "sales/totals.json"}


class PhysicalDataset(Folder):
    """Decision D8: an asset's optional physical dataset (OpenLineage
    namespace and name) in the static Python plan."""

    def setUp(self):
        super().setUp()
        self.source.write_text(_LOCATED, encoding="utf-8")

    def test_a_declared_dataset_enters_the_plan_for_bound_and_produced_assets(self):
        assets = local.plan(self.source)["assets"]
        # A produced asset that declares nothing is not in the structure.
        self.assertEqual(assets, {
            "lake:orders": {"roles": {"key": ["id"]}, "dataset": _ORDERS_DATASET},
            "lake:totals": {"roles": {}, "dataset": _TOTALS_DATASET},
        })
        # The view a body receives is the roles alone.
        self.assertEqual(
            asset("lake:orders", roles={"key": "id"}, dataset=_ORDERS_DATASET),
            asset("lake:orders", roles={"key": "id"}),
        )

    def test_invalid_datasets_are_refused_naming_asset_and_key(self):
        for value, words in (
            ("s3://lake/orders", "dataset must be"),
            ({"namespace": "s3://lake"}, "dataset must be"),
            ({"namespace": "s3://lake", "name": "a", "type": "table"}, "dataset must be"),
            ({"namespace": "s3://lake", "name": ""}, "dataset must be"),
            ({"namespace": " ", "name": "a"}, "dataset must be"),
            ({"namespace": "s3://lake", "name": "a\nb"}, "dataset must be"),
            ({"namespace": "s3://lake", "name": 3}, "dataset must be"),
            ({"namespace": "s3://lake", "name": "k" * 1025}, "dataset must be"),
            ({"namespace": "n" * 257, "name": "a"}, "dataset must be"),
            ({"namespace": "rflow://0123", "name": "a"}, "dataset namespace \"rflow://0123\" is"),
            ({"namespace": "rflow-value://0123", "name": "a"}, "dataset namespace"),
        ):
            with self.subTest(value=value):
                with self.assertRaisesRegex(
                    ValueError, rf"^INVALID_ASSET_METADATA: asset dw:x: {words}",
                ):
                    asset("dw:x", dataset=value)
        # The bounds themselves are allowed.
        asset("dw:x", dataset={"namespace": "n" * 256, "name": "k" * 1024})
        self.source.write_text(_LOCATED.replace('"name": "sales/orders.json"', '"name": ""'),
                               encoding="utf-8")
        with self.assertRaisesRegex(
            ValueError, r"^line 3: INVALID_ASSET_METADATA: asset lake:orders: dataset must be",
        ):
            local.plan(self.source)

    def test_two_assets_naming_one_dataset_are_refused(self):
        self.source.write_text(_LOCATED.replace("sales/totals.json", "sales/orders.json"),
                               encoding="utf-8")
        with self.assertRaisesRegex(
            ValueError,
            r'^INVALID_ASSET_METADATA: assets lake:orders and lake:totals both name the dataset '
            r'"sales/orders.json" in namespace "s3://lake"',
        ):
            local.plan(self.source)
        # Another namespace is another dataset.
        self.source.write_text(_LOCATED.replace('"s3://lake", "name": "sales/totals.json"',
                                                '"s3://other", "name": "sales/orders.json"'),
                               encoding="utf-8")
        self.assertEqual(len(local.plan(self.source)["assets"]), 2)


class NativePhysicalDataset(Folder):
    """Decision D8 through the YAML parser, the engine and lineage."""

    def setUp(self):
        super().setUp()
        use_engine(self)
        self.source.write_text(_LOCATED, encoding="utf-8")

    def test_python_and_yaml_authoring_produce_identical_plans(self):
        tasks = self.write("tasks.py", "def audit(orders):\n    return len(orders.roles)\n")
        yaml = self.write("dag.yaml", _LOCATED_YAML)
        python = local.plan(self.write("flow.py", _LOCATED_BOUND))
        self.assertEqual(local.plan(tasks, yaml=yaml)["assets"], python["assets"])
        self.assertEqual(python["assets"]["lake:orders"]["dataset"], _ORDERS_DATASET)
        for old, new in (
            ("name: sales/orders.json}", "name: \"\"}"),
            ("{namespace: \"s3://lake\", name: sales/orders.json}", "s3://lake"),
        ):
            with self.subTest(new=new):
                yaml.write_text(_LOCATED_YAML.replace(old, new), encoding="utf-8")
                with self.assertRaisesRegex(
                    ValueError,
                    r"^YAML line 4, column 3: INVALID_ASSET_METADATA: asset lake:orders: dataset",
                ):
                    local.plan(tasks, yaml=yaml)

    def test_lineage_names_the_declared_dataset_and_a_change_is_a_new_revision(self):
        db = self.directory / "run.db"
        local.run(self.source, db, run_id="first")
        lineage = json.loads(self.cli("catalog", "openlineage-engine", "--db", str(db)))
        namespace = lineage["namespace"]
        complete = [e for e in lineage["events"]
                    if e["job"]["name"].endswith(".total") and e["eventType"] == "COMPLETE"]
        self.assertEqual(len(complete), 1)
        [output] = complete[0]["outputs"]
        self.assertEqual((output["namespace"], output["name"]), ("s3://lake", "sales/totals.json"))
        self.assertEqual(output["facets"]["symlinks"]["identifiers"],
                         [{"namespace": namespace, "name": "lake:totals", "type": "RFLOW_ASSET"}])
        [plain] = [e for e in lineage["events"]
                   if e["job"]["name"].endswith(".other") and e["eventType"] == "COMPLETE"]
        self.assertEqual((plain["outputs"][0]["namespace"], plain["outputs"][0]["name"]),
                         (namespace, "lake:plain"))
        datasets = sorted((e["dataset"]["namespace"], e["dataset"]["name"])
                          for e in lineage["declared"] if "dataset" in e)
        self.assertEqual(datasets, [("s3://lake", "sales/orders.json"),
                                    ("s3://lake", "sales/totals.json")])
        # Changing the dataset is a new plan revision; the old run keeps its name.
        self.source.write_text(_LOCATED.replace("sales/totals.json", "sales/totals-v2.json"),
                               encoding="utf-8")
        local.run(self.source, db, run_id="second")
        lineage = json.loads(self.cli("catalog", "openlineage-engine", "--db", str(db)))
        names = {e["run"]["facets"]["parent"]["root"]["run"]["runId"]: e["outputs"][0]["name"]
                 for e in lineage["events"]
                 if e["job"]["name"].endswith(".total") and e["eventType"] == "COMPLETE"}
        self.assertEqual(sorted(names.values()), ["sales/totals-v2.json", "sales/totals.json"])
        revisions = {e["dataset"]["facets"]["rflow_asset"]["planRevision"]
                     for e in lineage["declared"] if "dataset" in e}
        self.assertEqual(len(revisions), 2)

    def cli(self, *argv):
        out = self.directory / "out.json"
        with open(out, "w") as stdout, patch.object(sys, "stdout", stdout):
            saved = os.dup(1)
            os.dup2(stdout.fileno(), 1)
            try:
                code = _local_cli.main(list(argv))
            finally:
                os.dup2(saved, 1)
                os.close(saved)
        self.assertEqual(code, 0, out.read_text(encoding="utf-8"))
        return out.read_text(encoding="utf-8")


if __name__ == "__main__":
    unittest.main()
