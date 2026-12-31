"""Ordered tasks and evidence gates in the SDK and the project file (OR-05).

Authoring only: ``@task(order=..., gate=...)``, ``asset(..., order=...)``,
the YAML ``order:``/``gate:`` of a producer and ``order:`` of an asset are
read statically and lowered into the plan document; the project file shows
each ordered task's values with their origins, may set ``requires``,
``otherwise`` and ``start``, and warns about the hazards of an ordered flow.
A gated run is admitted on the execution engine; an ordered run needs a
named stream (or its applied flow's) and a tick. Cases that need the
bundled parser use a built ``flow-local`` (``RUSTFLOW_LOCAL_ENGINE`` or the
current debug build).
"""

from pathlib import Path
import tempfile
import textwrap
import unittest

from rflow import _order, _project, local
from local_plan_check import use_engine


def _tasks(plan):
    return {task["name"]: task for task in plan["tasks"]}


class Values(unittest.TestCase):
    def test_requirements_are_canonical_and_reserved_facts_refused(self):
        self.assertEqual(_order.requirement("checked"), "checked")
        self.assertEqual(_order.requirement({"any": ["checked", "succeeded", "checked"]}),
                         {"any": ["succeeded", "checked"]})
        # A source poll writes covered and changed (CAP-01); consumed waits for CAP-02.
        self.assertEqual(_order.requirement("covered"), "covered")
        for value, message in (("consumed", "has no writer yet"), ("done", "is not a fact"),
                               ({"any": []}, "non-empty"), ({"or": ["checked"]}, "requires is")):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, message):
                _order.requirement(value)

    def test_start_is_a_date_or_a_utc_instant(self):
        self.assertEqual(_order.start_position("2026-12-01"), "20261201T000000Z")
        self.assertEqual(_order.start_position("2026-12-01T06:00:00Z"), "20261201T060000Z")
        # The shown position reads back as itself.
        self.assertEqual(_order.start_position("20261201T060000Z"), "20261201T060000Z")
        for value in ("2026-02-30", "2026-12-01T06:00:00", 20261201):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "start"):
                _order.start_position(value)

    def test_order_fields_are_checked(self):
        self.assertEqual(_order.fields(True), {})
        for value, message in (
            ({"by": "region"}, "not available yet"),
            ({"group": ["region"]}, "not available yet"),
            ({"otherwise": "retry"}, "wait, skip or fail"),
            ({"after": "latest"}, "previous"),
            ({"unit": "batch"}, "strict or group"),
            ({"stream": "9x"}, "starting with a letter"),
            ({"colour": "red"}, "not colour"),
            (False, "True or a literal mapping"),
        ):
            with self.subTest(value=value), self.assertRaisesRegex(
                    ValueError, f"ORDER_INVALID: .*{message}"):
                _order.fields(value)

    def test_project_overrides_are_the_operating_choices_only(self):
        self.assertEqual(_order.overrides({"otherwise": "skip"}), {"otherwise": "skip"})
        with self.assertRaisesRegex(ValueError, "not stream: the rest is the code's"):
            _order.overrides({"stream": "x"})

    def test_gates_are_canonical(self):
        self.assertEqual(
            _order.gate({"any": [{"task": "a", "is": "checked"},
                                 {"not": {"asset": "x:y", "is": "materialized",
                                          "otherwise": "skip"}}]}),
            {"any": [{"task": "a", "is": "checked", "otherwise": "wait"},
                     {"not": {"asset": "x:y", "is": "materialized", "otherwise": "skip"}}]})
        self.assertEqual(_order.gate_tasks({"all": [{"task": "b", "is": "checked"},
                                                    {"task": "a", "is": "checked"}]}),
                         ["a", "b"])
        deep = {"task": "a", "is": "checked"}
        for _ in range(_order.MAX_DEPTH):
            deep = {"not": deep}
        self.assertEqual(_order.gate({"task": "a", "is": "covered"}),
                         {"task": "a", "is": "covered", "otherwise": "wait"})
        for value in ({"task": "a", "is": "consumed"}, {"task": "a"}, {"all": []}, deep,
                      {"asset": "x", "is": "checked", "partition": "2026"}):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "GATE_INVALID"):
                _order.gate(value)


class PythonAuthoring(unittest.TestCase):
    def plan(self, source):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        path = folder / "flow.py"
        path.write_text(textwrap.dedent(source), encoding="utf-8")
        return local.plan(path)

    def test_order_true_takes_every_default(self):
        tasks = _tasks(self.plan("""
            from rflow.local import task
            @task(order=True)
            def load(): return 1
        """))
        self.assertEqual(tasks["load"]["order"], {
            "after": "previous", "by": "interval", "otherwise": "wait",
            "requires": "succeeded", "unit": "strict"})
        self.assertNotIn("gate", tasks["load"])

    def test_an_unordered_flow_is_unchanged(self):
        tasks = _tasks(self.plan("""
            from rflow.local import task
            @task()
            def load(): return 1
        """))
        self.assertNotIn("order", tasks["load"])

    def test_an_asset_order_orders_its_producer_and_names_the_stream(self):
        tasks = _tasks(self.plan("""
            from rflow.local import asset, task
            sales = asset("sales:daily", order={"otherwise": "skip", "requires": "checked"})
            @task(assets=["sales:daily"], record_assets=True, order={"otherwise": "fail"})
            def load(): return {"sales:daily": 1}
        """))
        order = tasks["load"]["order"]
        self.assertEqual(order["stream"], "asset:sales:daily")
        self.assertEqual(order["otherwise"], "fail")  # The task's own value wins.
        self.assertEqual(order["requires"], "checked")

    def test_two_ordered_assets_need_a_stream(self):
        source = """
            from rflow.local import asset, task
            a = asset("a:x", order=True)
            b = asset("b:x", order=True)
            @task(assets=["a:x", "b:x"], record_assets=True{extra})
            def load(): return {{"a:x": 1, "b:x": 2}}
        """
        with self.assertRaisesRegex(ValueError, "ORDER_STREAM_REQUIRED"):
            self.plan(source.format(extra=""))
        tasks = _tasks(self.plan(source.format(extra=', order={"stream": "sales"}')))
        self.assertEqual(tasks["load"]["order"]["stream"], "sales")

    def test_a_gate_is_canonical_and_orders_after_its_tasks(self):
        tasks = _tasks(self.plan("""
            from rflow.local import task
            @task()
            def load(): return 1
            @task(gate={"task": "load", "is": "checked", "otherwise": "skip"})
            def publish(): return None
        """))
        self.assertEqual(tasks["publish"]["gate"],
                         {"task": "load", "is": "checked", "otherwise": "skip"})
        self.assertEqual(tasks["publish"]["after"], ["load"])

    def test_gate_refusals(self):
        cases = {
            "GATE_UNKNOWN_TASK": '@task(gate={"task": "nowhere", "is": "checked"})',
            "GATE_UNKNOWN_TASK: the gate of b names b": '@task(gate={"task": "b", "is": "checked"})',
            "GATE_INVALID: on_failure": ('@task(after=["a"], trigger_rule="on_failure", '
                                       'gate={"task": "a", "is": "checked"})'),
        }
        for message, decorator in cases.items():
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                self.plan(f"""
                    from rflow.local import task
                    @task()
                    def a(): return 1
                    {decorator}
                    def b(): return 2
                """)

    def test_order_is_read_literally(self):
        with self.assertRaisesRegex(ValueError, "order"):
            self.plan("""
                from rflow.local import task
                CHOICE = {"otherwise": "skip"}
                @task(order=CHOICE)
                def load(): return 1
            """)

    def test_group_units_cannot_be_once_only(self):
        with self.assertRaisesRegex(ValueError, "ORDER_WITH_ONCE_GROUP"):
            self.plan("""
                from rflow.local import task
                @task(order={"unit": "group"}, once={"asset": "x"})
                def load(): return 1
            """)

    def test_the_decorator_checks_its_values(self):
        with self.assertRaisesRegex(ValueError, "ORDER_INVALID"):
            local.task(order={"otherwise": "later"})
        with self.assertRaisesRegex(ValueError, "GATE_INVALID"):
            local.task(gate={"task": "a", "is": "done"})


_ASSET_DAG = """\
schema_version: 1
dag_id: sales
assets:
  sales:daily:
    order: {otherwise: skip}
producers:
  load:
    callable: tasks.load
    record_assets: [sales:daily]
"""


class YamlAuthoring(unittest.TestCase):
    def setUp(self):
        use_engine(self)

    def test_producer_and_asset_orders_pass_through(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (folder / "tasks.py").write_text("def load(): return 1\ndef publish(): return 2\n",
                                         encoding="utf-8")
        (folder / "dag.yml").write_text(textwrap.dedent("""\
            schema_version: 1
            dag_id: sales
            producers:
              load:
                callable: tasks.load
                order: {otherwise: skip, start: "2026-12-01"}
              publish:
                callable: tasks.publish
                gate: {task: load, is: checked}
        """), encoding="utf-8")
        tasks = _tasks(local.plan(folder / "tasks.py", yaml=folder / "dag.yml"))
        self.assertEqual(tasks["load"]["order"]["otherwise"], "skip")
        self.assertEqual(tasks["load"]["order"]["start"], "20261201T000000Z")
        self.assertEqual(tasks["publish"]["gate"],
                         {"task": "load", "is": "checked", "otherwise": "wait"})
        self.assertEqual(tasks["publish"]["after"], ["load"])

    def test_a_yaml_asset_order_orders_its_producer(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (folder / "tasks.py").write_text('def load(): return {"sales:daily": 1}\n',
                                         encoding="utf-8")
        (folder / "dag.yml").write_text(_ASSET_DAG, encoding="utf-8")
        order = _tasks(local.plan(folder / "tasks.py", yaml=folder / "dag.yml"))["load"]["order"]
        self.assertEqual((order["otherwise"], order["stream"]), ("skip", "asset:sales:daily"))

    def test_a_bad_yaml_order_names_its_line(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (folder / "tasks.py").write_text("def load(): return 1\n", encoding="utf-8")
        (folder / "dag.yml").write_text(
            "schema_version: 1\ndag_id: sales\nproducers:\n"
            "  load:\n    callable: tasks.load\n    order: {otherwise: later}\n",
            encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "YAML line .*ORDER_INVALID"):
            local.plan(folder / "tasks.py", yaml=folder / "dag.yml")


_FLOW = """\
from rflow.local import asset, task

sales = asset("sales:daily", order={"otherwise": "skip"})


@task(order=True)
def extract():
    return 1


@task(assets=["sales:daily"], record_assets=True, after=[extract])
def load():
    return {"sales:daily": 1}


@task(gate={"task": "load", "is": "checked"})
def publish():
    return None


@task()
def plain():
    return None
"""


class Project(unittest.TestCase):
    def setUp(self):
        use_engine(self)

    def load(self, body, flow=_FLOW):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (folder / "flows").mkdir()
        (folder / "flows" / "orders.py").write_text(flow, encoding="utf-8")
        (folder / "rflow_project.yml").write_text(
            "version: 1\nname: team\ntargets:\n  lite:\n    backend: {sqlite: lite.db}\n" + body,
            encoding="utf-8")
        self.root = folder
        return _project.load(folder)

    def tasks(self, document):
        return next(flow for flow in document["flows"] if flow["name"] == "orders")["tasks"]

    def test_values_show_their_origins(self):
        document = self.load("")
        tasks = self.tasks(document)
        extract, load = tasks["extract"]["order"], tasks["load"]["order"]
        self.assertEqual((extract["otherwise"]["value"], extract["otherwise"]["origin"]),
                         ("wait", "default"))
        self.assertEqual((extract["stream"]["value"], extract["stream"]["origin"]),
                         ("task:orders.extract", "derived"))
        self.assertEqual((extract["start"]["value"], extract["start"]["origin"]),
                         (None, "derived"))
        self.assertEqual((load["otherwise"]["value"], load["otherwise"]["source"]),
                         ("skip", "flows/orders.py:3"))
        self.assertEqual((load["stream"]["value"], load["stream"]["origin"]),
                         ("asset:sales:daily", "derived"))
        self.assertEqual(tasks["publish"]["gate"]["value"],
                         {"task": "load", "is": "checked", "otherwise": "wait"})
        self.assertNotIn("order", tasks["plain"])
        self.assertNotIn("gate", tasks["plain"])
        self.assertIn("order.stream = \"task:orders.extract\"", _project._human(document))

    def test_yaml_flow_values_name_their_lines(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (folder / "flows").mkdir()
        (folder / "flows" / "tasks.py").write_text('def load(): return {"sales:daily": 1}\n',
                                                   encoding="utf-8")
        (folder / "flows" / "sales.yml").write_text(_ASSET_DAG, encoding="utf-8")
        (folder / "rflow_project.yml").write_text("version: 1\nname: team\n", encoding="utf-8")
        document = _project.load(folder)
        flow = next(flow for flow in document["flows"] if flow["name"] == "sales")
        order = flow["tasks"]["load"]["order"]
        self.assertEqual((order["otherwise"]["value"], order["otherwise"]["source"]),
                         ("skip", "flows/sales.yml:5"))
        self.assertEqual((order["stream"]["value"], order["stream"]["origin"]),
                         ("asset:sales:daily", "derived"))

    def test_start_derives_from_the_earliest_schedule_start(self):
        document = self.load(
            "schedules:\n"
            "  late: {flow: orders, every: 1d, start: '2026-12-05T00:00:00Z'}\n"
            "  early: {flow: orders, every: 1d, start: '2026-11-01T00:00:00Z'}\n")
        start = self.tasks(document)["extract"]["order"]["start"]
        self.assertEqual((start["value"], start["origin"]), ("20261101T000000Z", "derived"))

    def test_the_project_file_sets_the_operating_choices(self):
        document = self.load(
            "flows:\n  settings:\n    orders:\n      tasks:\n"
            "        load:\n          order: {otherwise: fail, start: '2026-12-01'}\n")
        order = self.tasks(document)["load"]["order"]
        self.assertEqual((order["otherwise"]["value"], order["otherwise"]["origin"]),
                         ("fail", "explicit"))
        self.assertTrue(order["otherwise"]["source"].startswith("rflow_project.yml:"))
        self.assertEqual(order["start"]["value"], "20261201T000000Z")
        frame = next(flow for flow in _project._desired(document, self.root, "lite")["flows"]
                     if flow["name"] == "orders")
        values = {entry["path"]: entry["value"] for entry in frame["values"]}
        self.assertEqual(values["tasks.load.order.otherwise"], "fail")
        self.assertIn('"otherwise":"fail"', frame["sdk"].replace(" ", ""))

    def test_the_project_file_cannot_order_a_task_or_change_its_stream(self):
        for task, order, message in (
            ("plain", "{otherwise: skip}", "applies only to an ordered task"),
            ("load", "{stream: other}", "not stream"),
        ):
            with self.subTest(task=task), self.assertRaisesRegex(_project.ProjectError, message):
                self.load("flows:\n  settings:\n    orders:\n      tasks:\n"
                          f"        {task}:\n          order: {order}\n")

    def test_warnings(self):
        document = self.load("flows:\n  settings:\n    orders:\n      max-active-runs: 1\n")
        [warning] = [w for w in document["warnings"] if w["code"].startswith("ORDER_")]
        self.assertEqual((warning["code"], warning["tasks"]),
                         ("ORDER_WAIT_WITH_RUN_LIMIT", ["extract"]))
        flow = _FLOW + textwrap.dedent("""
            from rflow.local import recovery
            @recovery(flow="orders", task="load")
            def triage(hold):
                return None
        """)
        document = self.load("recovery:\n  settings:\n    orders.triage: {allow: [established_non_start, abandon]}\n", flow)
        codes = [w["code"] for w in document["warnings"] if w["code"].startswith("ORDER_")]
        self.assertEqual(codes, ["ORDER_EVALUATOR_MAY_ABANDON"])

    def test_a_grouped_unit_states_its_contract(self):
        flow = _FLOW.replace("@task(order=True)", '@task(order={"unit": "group"})')
        document = self.load("", flow)
        [warning] = [w for w in document["warnings"] if w["code"] == "ORDER_GROUPED_UNIT"]
        self.assertEqual((warning["flow"], warning["tasks"]), ("orders", ["extract"]))
        self.assertIn("only the predecessor of its first position", warning["message"])
        unit = self.tasks(document)["extract"]["order"]["unit"]
        self.assertEqual((unit["value"], unit["origin"]), ("group", "explicit"))


class Execution(unittest.TestCase):
    def setUp(self):
        use_engine(self)
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def flow(self, decorator):
        path = self.folder / "flow.py"
        path.write_text("from rflow.local import task\n@task()\ndef a(): return 1\n"
                        f"{decorator}\ndef b(): return 2\n", encoding="utf-8")
        return path

    def test_a_gated_run_is_admitted_on_the_execution_engine(self):
        path = self.flow('@task(gate={"task": "a", "is": "succeeded"})')
        submitted = local.submit(path, self.folder / "x.db", run_id="r1")
        self.assertEqual((submitted["route"], submitted["counts"]),
                         ("engine", {"ready": 1, "waiting": 1}))

    def test_an_ordered_run_needs_a_named_stream_and_a_tick(self):
        for decorator, code in (("@task(order=True)", "ORDER_STREAM_REQUIRED"),
                                ('@task(order={"stream": "daily"})', "ORDER_POSITION_MISSING")):
            with self.subTest(decorator=decorator):
                with self.assertRaisesRegex(local.LocalCommandError, code):
                    local.submit(self.flow(decorator), self.folder / "x.db", run_id="r1")
        self.assertFalse((self.folder / "x.db").exists() and
                         local.runs(self.folder / "x.db")["runs"])


if __name__ == "__main__":
    unittest.main()
