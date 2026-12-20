"""A parameter default ``producer.output`` declares a data binding.

The same declaration on both SDK surfaces: ``flow_sdk.local`` (static
planning for ``flow run``) and ``flow_sdk.task``/``DAG`` (authoring). It
lowers exactly as ``inputs={...}``. With ``RUSTFLOW_LOCAL_ENGINE`` naming a
built ``flow-local``, a marker-wired DAG runs on SQLite through ``flow run``
(the old ordinary route) and through the engine (``--slots``), including a
tolerant join whose optional marker input receives None (D6).
"""

import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import typing
import unittest
from unittest.mock import patch

from flow_sdk import _local_cli, _local_worker, local
from flow_sdk._dependency import DependencyMarker, DependencyMarkerError
from flow_sdk.authoring import DAG, AuthoringError, Output, Task, task

CONTEXT = {
    "module_name": __name__, "implementation_identity": "source",
    "environment_id": "environment", "policy_id": "policy", "resources": {},
}

# The user's example, verbatim apart from the import.
EXAMPLE = """\
from flow_sdk.local import task

@task(output_codec="json")
def captured() -> list[dict]:
    raise RuntimeError("requires linked capture input")

@task
def count_orders(rows: list[dict] = captured.output) -> int:
    return len(rows)
"""

EXPLICIT = """\
from flow_sdk.local import task

@task(output_codec="json")
def captured():
    raise RuntimeError("requires linked capture input")

@task(inputs={"rows": captured})
def count_orders(rows):
    return len(rows)
"""

NAMED = """\
from flow_sdk.local import task

@task(outputs={"left": "json", "right": "json"})
def pair(): return {"left": False, "right": None}

@task
def consume(value=pair.named_output("left")): return value
"""

JOIN = """\
from flow_sdk.local import task

@task
def a(): return 1

@task
def fail_b(x: int = a.output): raise RuntimeError("fails")

@task(trigger_rule="all_done")
def j(b: int | None = fail_b.output, c: int | None = a.output) -> int:
    assert c == 1
    return 100 + c if b is None else b
"""


def _plan(source):
    return local._plan(source)[1]


class LocalSurface(unittest.TestCase):
    def test_marker_default_plans_exactly_as_inputs(self):
        self.assertEqual(_plan(EXAMPLE), _plan(EXPLICIT))
        self.assertEqual(_plan(EXAMPLE)["count_orders"], {"inputs": {"rows": "captured"}})
        named = _plan(NAMED)
        self.assertEqual(named, _plan(NAMED.replace(
            "@task\ndef consume(value=pair.named_output(\"left\"))",
            '@task(inputs={"value": {"task": pair, "output": "left"}})\ndef consume(value)',
        )))
        self.assertEqual(named["consume"]["input_slots"], {"value": "left"})
        # Markers merge with explicit inputs and after on the same task.
        mixed = _plan(EXAMPLE.replace(
            "@task\ndef count_orders(rows: list[dict] = captured.output)",
            '@task\ndef other(): return 1\n\n@task(inputs={"n": other}, after=["other"])\n'
            "def count_orders(n, rows: list[dict] = captured.output)",
        ))
        self.assertEqual(mixed["count_orders"]["inputs"], {"n": "other", "rows": "captured"})

    def test_marker_default_refusals(self):
        for before, after, diagnostic in (
            ("@task\ndef count_orders(", '@task(inputs={"rows": captured})\ndef count_orders(',
             "both a dependency default and an inputs binding"),
            ("captured.output", "missing.output", "defined above this task; use inputs"),
            ("@task\ndef count_orders(", "def count_orders(",
             "valid only on @task parameters"),
            ("rows: list[dict]", "rows: make()", "annotations"),
            ("-> int", "-> make()", "annotations"),
            ("captured.output", 'captured.named_output("x", "y")', "annotations|passive literals"),
        ):
            with self.subTest(after=after), self.assertRaisesRegex(ValueError, diagnostic):
                _plan(EXAMPLE.replace(before, after))
        # Python evaluates a default at definition: the producer comes first.
        forward = EXAMPLE.replace("@task(output_codec", "@task\ndef late(rows=later.output): "
                                  "return rows\n\n@task\ndef later(): return 1\n\n@task(output_codec")
        with self.assertRaisesRegex(ValueError, "line 4: .*defined above"):
            _plan(forward)
        # The forward form stays available through inputs.
        _plan(forward.replace("@task\ndef late(rows=later.output)",
                              '@task(inputs={"rows": "later"})\ndef late(rows)'))

    def test_optional_marker_input_is_d6_optional(self):
        _, frame = local._run_request(_write(self, JOIN), Path(self.tmp) / "e.db", 1, slots=0)
        tasks = {task["name"]: task for task in json.loads(frame)["tasks"]}
        self.assertEqual(tasks["j"]["inputs"], {"b": "fail_b", "c": "a"})
        self.assertEqual(tasks["j"]["optional_inputs"], ["b", "c"])
        self.assertEqual(tasks["fail_b"]["inputs"], {"x": "a"})
        for annotation in ("b: typing.Optional[int]", "b: None | int"):
            source = JOIN.replace("import task", "import task\nimport typing").replace(
                "b: int | None", annotation)
            _, frame = local._run_request(_write(self, source), Path(self.tmp) / "e.db", 1, slots=0)
            tasks = {task["name"]: task for task in json.loads(frame)["tasks"]}
            self.assertEqual(tasks["j"]["optional_inputs"], ["b", "c"])
        # A marker default without the optional annotation is a required input.
        _, frame = local._run_request(_write(self, JOIN.replace("b: int | None", "b: int")),
                                      Path(self.tmp) / "e.db", 1, slots=0)
        tasks = {task["name"]: task for task in json.loads(frame)["tasks"]}
        self.assertEqual(tasks["j"]["optional_inputs"], ["c"])

    def test_worker_passes_the_value_and_the_marker_refuses_use(self):
        # The scalar worker exchange: the bound value replaces the marker.
        scalar = EXAMPLE.replace('(output_codec="json")', "").replace("len(rows)", "rows + 1")
        worker = {"version": 1, "source": scalar, "task": "count_orders", "inputs": {"rows": 41}}
        self.assertEqual(
            _local_worker._execute(*_local_worker._request(local._encode(worker))),
            {"version": 1, "status": "succeeded", "value": 42},
        )
        worker["inputs"] = {}
        with self.assertRaisesRegex(ValueError, "does not match local plan"):
            _local_worker._request(local._encode(worker))
        namespace = {}
        exec(compile(EXAMPLE, "<example>", "exec"), namespace)
        count_orders, captured = namespace["count_orders"], namespace["captured"]
        self.assertEqual(count_orders(rows=[1, 2, 3]), 3)
        with self.assertRaisesRegex(DependencyMarkerError, "captured.output is a dependency marker"):
            count_orders()
        marker = captured.output
        self.assertIs(type(marker), DependencyMarker)
        for use in (bool, list, len, lambda m: m.items, lambda m: m[0], lambda m: m + 1,
                    lambda m: m < 1, lambda m: 1 in m, int):
            with self.subTest(use=use), self.assertRaises(DependencyMarkerError):
                use(marker)
        self.assertIn("captured.output", repr(marker))
        self.assertIsInstance(DependencyMarkerError("x"), TypeError)
        with self.assertRaisesRegex(ValueError, "output name"):
            captured.named_output("not a name")

    def test_every_local_decorator_form_attaches_markers(self):
        def body():
            return 1

        for decorated in (local.task(body), local.task()(body),
                          local.task(resources={"x": "factory"})(body)):
            self.assertIs(decorated, body)
            self.assertIs(type(decorated.output), DependencyMarker)
            self.assertIs(type(decorated.named_output("left")), DependencyMarker)


class AuthoringSurface(unittest.TestCase):
    def test_marker_default_lowers_as_inputs(self):
        with DAG("markers") as graph:
            producer()
            consumer()
            pair()
            right()
        with DAG("explicit") as explicit:
            producer()
            consumer_explicit()
            right_explicit(pair().output("right"))
        definition, expected = graph.definition(CONTEXT), explicit.definition(CONTEXT)
        bindings = {entry["path"]: entry["bindings"] for entry in definition["tasks"]}
        self.assertEqual(bindings["consumer"], {
            "rows": {"kind": "output", "task_path": "producer", "output_name": "result"}})
        self.assertEqual(bindings["right"], {
            "value": {"kind": "output", "task_path": "pair", "output_name": "right"}})
        rename = {"consumer_explicit": "consumer", "right_explicit": "right"}
        self.assertEqual(
            sorted((e["from_task"], e["to_task"], e["kind"], e["output_name"], e["input_name"])
                   for e in definition["edges"]),
            sorted((e["from_task"], rename.get(e["to_task"], e["to_task"]), e["kind"],
                    e["output_name"], e["input_name"]) for e in expected["edges"]),
        )

    def test_authoring_refusals(self):
        with self.assertRaisesRegex(AuthoringError, "both a dependency default and an inputs"):
            task(inputs={"rows": producer})(_both)
        with self.assertRaisesRegex(AuthoringError, "several outputs; use named_output"):
            pair.output
        with self.assertRaisesRegex(AuthoringError, "unknown output name"):
            pair.named_output("middle")
        with DAG("explicit_argument"):
            reference = producer()
            # An explicit argument for a marker parameter is a duplicate binding.
            with self.assertRaisesRegex(AuthoringError, "duplicate explicit input"):
                consumer(reference)
            with self.assertRaisesRegex(AuthoringError, "valid only as a task parameter default"):
                plain(producer.output)
        with self.assertRaisesRegex(DependencyMarkerError, "producer.output"):
            consumer.__wrapped__()
        self.assertEqual(consumer.__wrapped__(rows=[{"a": 1}]), 1)

    def test_typing_surface(self):
        self.assertEqual(typing.get_type_hints(consumer.__wrapped__),
                         {"rows": list[dict[str, int]], "return": int})
        # Task[P, R]: ``output`` is typed as R, the wrapped function's return.
        parameters = Task.__parameters__
        self.assertEqual([type(p).__name__ for p in parameters], ["ParamSpec", "TypeVar"])
        self.assertIs(typing.get_type_hints(Task.output.fget)["return"], parameters[1])
        self.assertIs(typing.get_type_hints(local.TaskFunction.output.fget)["return"],
                      local.TaskFunction.__parameters__[1])
        package = Path(local.__file__).parent
        self.assertTrue((package / "py.typed").is_file())

    @unittest.skipUnless(importlib.util.find_spec("mypy"), "mypy is not installed")
    def test_type_checker_accepts_the_example_and_rejects_a_mismatch(self):
        examples = Path(__file__).parent / "typing_examples"
        env = dict(os.environ, MYPYPATH=str(Path(local.__file__).parents[1]))
        command = [sys.executable, "-m", "mypy", "--strict", "--no-incremental",
                   "--cache-dir", os.devnull, "--follow-imports", "silent"]
        ok = subprocess.run([*command, str(examples / "dependency_defaults_ok.py")],
                            capture_output=True, text=True, env=env, timeout=600)
        self.assertEqual(ok.returncode, 0, ok.stdout + ok.stderr)
        bad = subprocess.run([*command, str(examples / "dependency_defaults_bad.py")],
                             capture_output=True, text=True, env=env, timeout=600)
        self.assertEqual(bad.stdout.count("error:"), 3, bad.stdout)


@task
def producer() -> list[dict[str, int]]:
    return [{"a": 1}]


@task
def consumer(rows: list[dict[str, int]] = producer.output) -> int:
    return len(rows)


@task(inputs={"rows": producer})
def consumer_explicit(rows):
    return len(rows)


@task(outputs={"left": Output(), "right": Output()})
def pair() -> dict:
    return {"left": 1, "right": 2}


@task
def right(value: int = pair.named_output("right")) -> int:
    return value


@task
def right_explicit(value):
    return value


@task
def plain(value):
    return value


def _both(rows=producer.output):
    return rows


def _write(case, source):
    if not hasattr(case, "tmp"):
        case.tmp = case.enterContext(tempfile.TemporaryDirectory())
    path = Path(case.tmp) / "dag.py"
    path.write_text(source, encoding="utf-8")
    return path


@unittest.skipUnless(os.environ.get("RUSTFLOW_LOCAL_ENGINE"), "RUSTFLOW_LOCAL_ENGINE names no built flow-local")
class NativeRun(unittest.TestCase):
    """A marker-wired DAG executes on SQLite and the consumer receives the value."""

    def setUp(self):
        self.enterContext(patch.object(local, "_NATIVE", Path(os.environ["RUSTFLOW_LOCAL_ENGINE"])))
        self.tmp = self.enterContext(tempfile.TemporaryDirectory())

    def test_flow_run_passes_the_upstream_value(self):
        # The user's shape: a JSON object producer and a marker-wired consumer.
        source = _write(self, """\
from flow_sdk.local import task

@task(output_codec="json")
def captured() -> list[dict]:
    return [{"order": "A-1", "quantity": 2}, {"order": "A-2", "quantity": 3}]

@task
def count_orders(rows: list[dict] = captured.output) -> int:
    assert rows[1]["order"] == "A-2"
    return sum(row["quantity"] for row in rows)
""")
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout):
            artifacts = Path(self.tmp) / "cas"
            artifacts.mkdir(mode=0o700)
            status = _local_cli.main(["run", str(source), "--db", str(Path(self.tmp) / "run.db"),
                                      "--artifact-root", str(artifacts)])
        report = json.loads(stdout.getvalue())
        self.assertEqual(status, 0, report)
        self.assertEqual(report["tasks"]["count_orders"]["value"], 5, report)

    def test_engine_run_and_tolerant_join_receive_value_and_none(self):
        report = None
        try:
            report = local.run(_write(self, JOIN), Path(self.tmp) / "engine.db", slots=2, run_id="r")
        except local.LocalRunIncomplete as incomplete:
            report = incomplete.report
        tasks = report["tasks"]
        self.assertEqual(tasks["a"]["value"], 1, report)
        self.assertEqual(tasks["fail_b"]["state"], "failed", report)
        # D6: the failed producer's optional marker input arrives as None;
        # the succeeded producer's value arrives as the value.
        self.assertEqual(tasks["j"]["value"], 101, report)
        # Without the optional annotation the engine refuses the plan.
        with self.assertRaises(local.PlanRefused) as refused:
            local.run(_write(self, JOIN.replace("b: int | None", "b: int")),
                      Path(self.tmp) / "refused.db", slots=2, run_id="r")
        self.assertEqual(refused.exception.codes, ["REQUIRED_INPUT_FROM_TOLERATED_FAILURE"])


if __name__ == "__main__":
    unittest.main()
