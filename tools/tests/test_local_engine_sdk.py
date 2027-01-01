"""The SDK and `rflow` CLI surface of the execution engine.

Request building is checked without a native build. With
a built ``flow-local`` (``RUSTFLOW_LOCAL_ENGINE`` or the current debug build), the engine verbs run
for real on SQLite: submit (``slots=0``), many runs per deployment, list,
inspect, explain, cancel, the optional-input rule, dispatch by legacy
facet, and the refusal of execution while the worker loop is not linked.
"""

import contextlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from rflow import _local_cli, local
from local_plan_check import admit_checks
from local_plan_check import use_engine

_DAG = """\
from rflow.local import task
@task()
def a(): return 1
@task(retry={"delay_ms": 10, "max_retries": 3, "backoff": "exponential"})
def b(): return 2
@task(inputs={"x": "a", "y": "b"}, trigger_rule="none_failed", deadline_at_ms=99999999999999)
def c(x: int | None = None, y: int | None = None): return x
"""


class EngineRequests(unittest.TestCase):
    def setUp(self):
        admit_checks(self)
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = self.directory / "dag.py"
        self.source.write_text(_DAG, encoding="utf-8")
        self.db = self.directory / "run.db"

    def test_engine_flags_replace_the_old_worker_and_attempt_restrictions(self):
        args, frame = local._run_request(
            self.source, self.db, 1, slots=8, run_id="nightly", max_attempts=5,
        )
        self.assertEqual(args[args.index("--slots") + 1], "8")
        self.assertEqual(args[args.index("--run") + 1], "nightly")
        self.assertEqual(args[args.index("--max-attempts") + 1], "5")
        self.assertNotIn("--workers", args)
        tasks = {task["name"]: task for task in json.loads(frame)["tasks"]}
        self.assertEqual(tasks["c"]["trigger_rule"], "none_failed")
        self.assertEqual(tasks["c"]["optional_inputs"], ["x", "y"])
        self.assertNotIn("optional_inputs", tasks["a"])
        # `workers` is the old spelling of slots on the engine.
        args, _ = local._run_request(self.source, self.db, 6, run_id="r")
        self.assertEqual(args[args.index("--slots") + 1], "6")
        # Without slots or a run name the native route decides; Python checks
        # only the values (1 to 64 workers, a positive attempt bound).
        args, _ = local._run_request(self.source, self.db, 3, max_attempts=2)
        self.assertEqual(args[args.index("--workers") + 1], "3")
        for kwargs in ({"max_attempts": 0}, {"workers": 65}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                local._run_request(self.source, self.db, kwargs.pop("workers", 3), **kwargs)
        for bad in ({"slots": -1}, {"slots": 65}, {"slots": True}, {"run_id": "bad name"},
                    {"slots": 1, "max_attempts": 0}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                local._run_request(self.source, self.db, 1, **bad)
        # A resume without a run name continues the one unfinished run of
        # the plan; several refuse natively with ENGINE_RUNS_UNFINISHED.
        args, _ = local._run_request(self.source, self.db, 1, command="resume", slots=1)
        self.assertNotIn("--run", args)
        # A plain run does the same, or starts a run; new_run always starts one.
        args, _ = local._run_request(self.source, self.db, 1)
        self.assertNotIn("--new-run", args)
        args, _ = local._run_request(self.source, self.db, 1, new_run=True)
        self.assertIn("--new-run", args)
        for bad in ({"new_run": 1}, {"new_run": True, "run_id": "r"},
                    {"new_run": True, "command": "resume"}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                local._run_request(self.source, self.db, 1, **bad)

    def test_only_optional_annotations_are_admitted(self):
        # A task's passive return annotation is admitted; parameter
        # annotations remain the optional and dependency-default forms.
        for signature in ("def c(x: int, y=None)", "def c(x: int = None, y=None)",
                          "def c(x, y: int) -> int", "def c(x, y) -> f()"):
            with self.subTest(signature=signature):
                self.source.write_text(
                    _DAG.replace("def c(x: int | None = None, y: int | None = None)", signature),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(ValueError, "annotations"):
                    local.plan(self.source)
        for signature in ("x: None | int = None", "x: Optional[int] = None", "x: typing.Optional[int] = None"):
            with self.subTest(signature=signature):
                self.source.write_text(
                    _DAG.replace("x: int | None = None", signature), encoding="utf-8",
                )
                _, frame = local._run_request(self.source, self.db, 1, slots=0)
                tasks = {task["name"]: task for task in json.loads(frame)["tasks"]}
                self.assertEqual(tasks["c"]["optional_inputs"], ["x", "y"])

    def test_hooks_keep_their_old_shape(self):
        self.source.write_text(
            _DAG.replace('trigger_rule="none_failed"', 'trigger_rule="on_failure"'), encoding="utf-8",
        )
        with self.assertRaisesRegex(ValueError, "requires nonempty after and no inputs"):
            local.plan(self.source)

    def test_parent_reruns_carry_stores_and_the_trust_policy(self):
        cas = self.directory / "cas"
        reply = {"version": 1, "route": "engine", "dry_run": True, "decision": {}}
        with patch.object(local, "_native") as native:
            native.return_value.returncode = 0
            native.return_value.stdout = json.dumps(reply).encode()
            for trust in (False, True):
                with self.subTest(trust=trust):
                    self.assertEqual(local.rerun(
                        self.source, tasks=["c"], db=self.db, parent="nightly", dry_run=True,
                        artifact_root=cas, trust_codecs=trust,
                    ), reply)
                    ((args, _),), _ = native.call_args
                    self.assertEqual(args[:3], ["rerun", "--parent", "nightly"])
                    self.assertEqual(args[args.index("--artifact-root") + 1], str(cas))
                    self.assertEqual("--trust-codecs" in args, trust)
            # The command line passes the same request.
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(_local_cli.main([
                    "rerun", str(self.source), "--db", str(self.db), "--parent", "nightly",
                    "--from", "c", "--dry-run", "--artifact-root", str(cas), "--trust-codecs",
                ]), 0)
            ((cli_args, _),), _ = native.call_args
            self.assertEqual(cli_args, args)
            native.reset_mock()
            for bad in ({"trust_codecs": True}, {"object_store": self.directory / "s3.json"},
                        {"parent": "nightly", "dry_run": True, "trust_codecs": 1}):
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    local.rerun(self.source, tasks=["c"], db=self.db, **bad)
        native.assert_not_called()

    def test_cli_parses_engine_options(self):
        with patch.object(local, "_native") as native:
            native.return_value.returncode = 0
            native.return_value.stdout = b""
            # `cancel --run --run-id` names the run; TASK with --run is refused.
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(_local_cli.main(
                    ["cancel", "c", "--run", "--run-id", "r", "--db", str(self.db)]), 2)
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                _local_cli.main(["explain", "--run-id", "r", "--db", str(self.db)])
            for argv in (
                ["run", str(self.source), "--db", str(self.db), "--new-run", "--run-id", "r"],
                ["resume", str(self.source), "--db", str(self.db), "--new-run"],
            ):
                with (self.subTest(argv=argv), contextlib.redirect_stderr(io.StringIO()),
                      self.assertRaises(SystemExit)):
                    _local_cli.main(argv)
        native.assert_not_called()


class EngineVerbs(unittest.TestCase):
    def setUp(self):
        use_engine(self)
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = self.directory / "dag.py"
        self.source.write_text(_DAG, encoding="utf-8")
        self.db = self.directory / "engine.db"

    def test_submit_list_inspect_explain_and_cancel_many_runs(self):
        first = local.submit(self.source, self.db, run_id="r1")
        self.assertEqual((first["route"], first["run"], first["state"]), ("engine", "r1", "active"))
        self.assertEqual(first["counts"], {"ready": 2, "waiting": 1})
        self.assertEqual(first["tasks"]["c"]["trigger_rule"], "none_failed")
        self.assertEqual(local.submit(self.source, self.db, run_id="r1")["revision"], first["revision"])
        generated = local.submit(self.source, self.db, new_run=True)["run"]
        self.assertNotEqual(generated, "r1")
        page = local.runs(self.db, limit=1)
        self.assertEqual([row["run"] for row in page["runs"]], ["r1"])
        rest = local.runs(self.db, after=page["next"])
        self.assertEqual([row["run"] for row in rest["runs"]], [generated])
        self.assertEqual(local.inspect_run("r1", self.db)["tasks"].keys(), {"a", "b", "c"})
        why = local.explain_run("r1", "c", self.db)
        self.assertEqual(why["guards"][0]["verdict"], "not_evaluated")
        self.assertEqual(why["decisive"]["verdict"], "wait")
        self.assertIsNone(why["partitions"])
        self.assertEqual(
            local.cancel("c", self.db, run_id="r1")["outcome"], "cancelled_before_dispatch",
        )
        whole = local.cancel_run(self.db, run_id="r1")
        self.assertEqual(set(whole["tasks"].values()), {"cancelled_before_dispatch"})
        self.assertEqual(local.inspect_run("r1", self.db)["state"], "cancelled")
        self.assertEqual(local.inspect_run(generated, self.db)["state"], "active")
        self.assertIs(local.cancel("c", self.db, run_id="missing")["found"], False)
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout):
            self.assertEqual(_local_cli.main(["runs", "list", "--db", str(self.db)]), 0)
        self.assertEqual(len(json.loads(stdout.getvalue())["runs"]), 2)

    def test_a_plain_run_continues_its_unfinished_run_and_new_run_starts_another(self):
        stopped = local.submit(self.source, self.db)
        self.assertEqual(stopped["state"], "active")
        self.assertNotIn("action", stopped)
        self.assertRegex(stopped["run"], r"^run-[0-9a-f]{16}-1$")
        # The same call again reports the one unfinished run unchanged.
        self.assertEqual(local.submit(self.source, self.db), stopped)
        other = local.submit(self.source, self.db, new_run=True)
        self.assertNotEqual(other["run"], stopped["run"])
        for call in (lambda: local.submit(self.source, self.db),
                     lambda: local.resume(self.source, self.db, slots=0)):
            with self.assertRaisesRegex(local.LocalCommandError, "^ENGINE_RUNS_UNFINISHED") as refused:
                call()
            self.assertIn(stopped["run"], str(refused.exception))
            self.assertIn(other["run"], str(refused.exception))
        local.cancel_run(self.db, run_id=other["run"])
        self.assertEqual(local.submit(self.source, self.db)["run"], stopped["run"])
        # `rflow run --new-run` passes the same request.
        self.assertEqual(_local_cli.main(
            ["run", str(self.source), "--db", str(self.db), "--slots", "0", "--new-run"]), 0)
        self.assertEqual(len(local.runs(self.db)["runs"]), 3)

    def test_a_task_inherits_the_worker_environment(self):
        self.source.write_text(
            "import os\nfrom rflow.local import task\n"
            "@task()\ndef probe(): return int(os.environ.get('RFLOW_TRIAL_PROBE', '-1'))\n",
            encoding="utf-8",
        )
        with patch.dict(os.environ, {"RFLOW_TRIAL_PROBE": "41"}):
            report = local.run(self.source, self.db)
        self.assertEqual(report["tasks"]["probe"]["value"], 41)

    def test_cancel_run_names_a_run_by_id(self):
        local.submit(self.source, self.db, run_id="r1")
        local.submit(self.source, self.db, run_id="r2")
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout):
            code = _local_cli.main(["cancel", "--run", "--run-id", "r1", "--db", str(self.db)])
        self.assertEqual((code, json.loads(stdout.getvalue())["outcome"]), (0, "cancelled"))
        self.assertEqual(local.inspect_run("r1", self.db)["state"], "cancelled")
        self.assertEqual(local.inspect_run("r2", self.db)["state"], "active")
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            code = _local_cli.main(["cancel", "c", "--run", "--run-id", "r2", "--db", str(self.db)])
        self.assertEqual(code, 2)
        self.assertIn("omit TASK", stderr.getvalue())

    def test_required_input_after_a_tolerated_failure_is_refused(self):
        self.source.write_text(
            _DAG.replace("x: int | None = None", "x"), encoding="utf-8",
        )
        with self.assertRaises(local.PlanRefused) as refused:
            local.submit(self.source, self.db)
        self.assertEqual(refused.exception.codes, ["REQUIRED_INPUT_FROM_TOLERATED_FAILURE"])
        self.assertFalse(self.db.exists())

    def test_engine_refusals_are_coded(self):
        with self.assertRaisesRegex(local.LocalCommandError, "^ENGINE_STORE_MISSING"):
            local.runs(self.db)
        local.submit(self.source, self.db, run_id="r")
        with self.assertRaisesRegex(local.LocalCommandError, "^ENGINE_RUN_NOT_FOUND"):
            local.inspect_run("nothing", self.db)
        with self.assertRaisesRegex(local.LocalCommandError, "^ENGINE_RUN_NOT_FOUND"):
            local.resume(self.source, self.db, slots=0, run_id="absent")
        try:
            report = local.run(self.source, self.db, slots=2, run_id="executed")
        except local.LocalCommandError as error:
            # Until the engine worker loop is linked into this build.
            self.assertRegex(str(error), "^ENGINE_NOT_LINKED")
        except local.LocalRunIncomplete as incomplete:
            self.fail(f"engine run did not complete: {incomplete}")
        else:
            self.assertEqual(report["state"], "succeeded")


class EngineWorkerDeclarations(unittest.TestCase):
    """The worker imports the task module with its declarations as planned:
    a bare task name in ``inputs`` or ``after`` may name a task defined
    further down (docs: bind tasks by reference)."""

    SOURCE = """\
from rflow.local import task

@task(inputs={"value": produce, "named": {"task": produce, "output": "result"}}, after=[prepare])
def consume(value, named):
    return value + named

@task
def produce():
    return 41

@task
def prepare():
    return None
"""

    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def run_task(self, kind):
        from rflow import _engine_worker, _values

        module = f"forward_{kind}"
        bundle = self.directory / kind
        bundle.mkdir()
        (bundle / f"{module}.py").write_text(self.SOURCE, encoding="utf-8")
        values = self.directory / f"values-{kind}"
        values.mkdir()
        files = {}
        for number, parameter in enumerate(("value", "named")):
            (values / f"in-{number}").write_bytes(_values.encode(1, _values.DEFAULT))
            files[parameter] = {"file": f"in-{number}", "codec": _values.DEFAULT}
        code = {"kind": "bundle", "path": str(bundle), "module": module}
        if kind == "installed":
            import hashlib

            sys.path.insert(0, str(bundle))
            code = {"kind": "installed", "module": module,
                    "sha256": hashlib.sha256((bundle / f"{module}.py").read_bytes()).hexdigest()}
        self.addCleanup(sys.modules.pop, module, None)
        self.addCleanup(lambda: str(bundle) in sys.path and sys.path.remove(str(bundle)))
        request = {
            "version": 1, "task": "consume", "inputs": files, "retry": False, "trusted": False,
            "outputs": {"return": {"file": "out-0", "codec": _values.DEFAULT}},
            "dir": str(values), "code": code,
        }
        reply = _engine_worker._decode_request(local._encode(request))()
        self.assertEqual(reply, {"version": 1, "status": "succeeded"})
        self.assertEqual(_values.decode((values / "out-0").read_bytes(), _values.DEFAULT), 2)
        return bundle

    def test_forward_references_import(self):
        # A plain import of this module fails: the names are not yet bound.
        with self.assertRaises(NameError):
            exec(compile(self.SOURCE, "forward", "exec"), {})
        # The worker writes bytecode (it runs without -B); so does this
        # process for the check, whatever flags the suite runs with.
        writes = sys.dont_write_bytecode
        sys.dont_write_bytecode = False
        self.addCleanup(setattr, sys, "dont_write_bytecode", writes)
        bundle = self.run_task("bundle")
        self.assertTrue(list((bundle / "__pycache__").glob("*.pyc")))
        installed = self.run_task("installed")
        # An installed module's shared bytecode cache is neither read nor written.
        self.assertFalse((installed / "__pycache__").exists())


class RunContext(unittest.TestCase):
    """``rflow.local.run_context()``: the child's ``"run"``, read in a body."""

    SOURCE = """\
from rflow.local import run_context, task

@task
def report():
    context = run_context()
    return {"key": context.key, "kind": context.kind, "automation": context.automation,
            "day": None if context.params is None else context.params["day"],
            "missing": context.cursor, "whole": context.as_dict(),
            "identity": [context.run, context.flow, context.task, context.attempt]}

@task
def plain():
    return 7
"""

    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.addCleanup(setattr, local, "_RUN_CONTEXT", None)

    def attempt(self, task, **extra):
        from rflow import _engine_worker, _values

        module = f"context_{task}_{len(extra)}_{len(list(self.directory.iterdir()))}"
        bundle = self.directory / module
        bundle.mkdir()
        (bundle / f"{module}.py").write_text(self.SOURCE, encoding="utf-8")
        self.addCleanup(sys.modules.pop, module, None)
        self.addCleanup(lambda: str(bundle) in sys.path and sys.path.remove(str(bundle)))
        values = self.directory / f"values-{module}"
        values.mkdir()
        request = {
            "version": 1, "task": task, "inputs": {}, "retry": False, "trusted": False,
            "outputs": {"return": {"file": "out-0", "codec": _values.DEFAULT}},
            "dir": str(values), "code": {"kind": "bundle", "path": str(bundle), "module": module},
            **extra,
        }
        reply = _engine_worker._decode_request(local._encode(request))()
        self.assertEqual(reply, {"version": 1, "status": "succeeded"})
        return _values.decode((values / "out-0").read_bytes(), _values.DEFAULT)

    def test_every_run_reads_its_identity_beside_the_context(self):
        # A plain run: no stored context, but the run, flow, task and epoch.
        identity = {"run": "run-1", "flow": "sales", "task": "report", "attempt": 1}
        self.assertEqual(self.attempt("report", identity=identity), {
            "key": None, "kind": None, "automation": None, "day": None, "missing": None,
            "whole": {}, "identity": ["run-1", "sales", "report", 1],
        })
        # A scheduled run's tick, on a later dispatch of the task.
        tick = {"automation": "nightly", "kind": "schedule", "key": "20261225T020000Z",
                "params": {"day": "2026-12-25"}, "interval": {"start": "a", "end": "b"}}
        identity = {"run": "nightly-20261225T020000Z", "flow": "sales", "task": "report",
                    "attempt": 3}
        self.assertEqual(self.attempt("report", run=tick, identity=identity), {
            "key": "20261225T020000Z", "kind": "schedule", "automation": "nightly",
            "day": "2026-12-25", "missing": None, "whole": tick,
            "identity": ["nightly-20261225T020000Z", "sales", "report", 3],
        })
        # A backfill member, of a plan submitted directly (no flow).
        member = {"automation": "fill", "kind": "backfill", "key": "2026-12-24",
                  "params": {"day": "2026-12-24"}}
        identity = {"run": "fill-2026-12-24", "flow": None, "task": "report", "attempt": 1}
        self.assertEqual(self.attempt("report", run=member, identity=identity), {
            "key": "2026-12-24", "kind": "backfill", "automation": "fill", "day": "2026-12-24",
            "missing": None, "whole": member,
            "identity": ["fill-2026-12-24", None, "report", 1],
        })
        # Without an identity (a request not from the engine) the fields are None.
        self.assertEqual(self.attempt("report")["identity"], [None, None, None, None])
        # A task that never calls it is unaffected by a context.
        self.assertEqual(self.attempt("plain", run=tick, identity=identity), 7)
        self.assertEqual(self.attempt("plain"), 7)

    def test_only_a_complete_identity_is_one(self):
        from rflow import _engine_worker, _values

        good = {"run": "r", "flow": None, "task": "plain", "attempt": 1}
        for value in ([], None, {**good, "attempt": 0}, {**good, "attempt": True},
                      {**good, "flow": 1}, {**good, "run": None}, {"run": "r"},
                      {**good, "extra": 1}):
            request = {
                "version": 1, "task": "plain", "inputs": {}, "retry": False, "trusted": False,
                "outputs": {"return": {"file": "out-0", "codec": _values.DEFAULT}},
                "dir": str(self.directory),
                "code": {"kind": "bundle", "path": str(self.directory), "module": "m"},
                "identity": value,
            }
            with self.assertRaises(ValueError, msg=value):
                _engine_worker._decode_request(local._encode(request))

    def test_only_an_object_is_a_run_context(self):
        from rflow import _engine_worker, _values

        for value in ([], "key", None, 1):
            request = {
                "version": 1, "task": "plain", "inputs": {}, "retry": False, "trusted": False,
                "outputs": {"return": {"file": "out-0", "codec": _values.DEFAULT}},
                "dir": str(self.directory),
                "code": {"kind": "bundle", "path": str(self.directory), "module": "m"},
                "run": value,
            }
            with self.assertRaises(ValueError, msg=value):
                _engine_worker._decode_request(local._encode(request))

    def test_the_context_is_read_only_and_none_outside_an_attempt(self):
        self.assertIsNone(local.run_context())
        context = local.RunContext({"key": "k", "params": {"a": [1, {"b": 2}]}})
        self.assertEqual(context.key, "k")
        self.assertIsNone(context.upstream)
        self.assertEqual(context.params["a"][1]["b"], 2)
        with self.assertRaises(TypeError):
            context.params["a"] = 1
        with self.assertRaises(AttributeError):
            context.key = "other"
        with self.assertRaises(AttributeError):
            context.unknown_field
        whole = context.as_dict()
        whole["params"]["a"].append(3)
        self.assertEqual(context.as_dict(), {"key": "k", "params": {"a": [1, {"b": 2}]}})
        self.assertEqual(context, local.RunContext({"params": {"a": [1, {"b": 2}]}, "key": "k"}))
        self.assertIsNone(context.run)
        named = local.RunContext({}, run="r", flow="f", task="t", attempt=2)
        self.assertEqual((named.run, named.flow, named.task, named.attempt), ("r", "f", "t", 2))
        self.assertEqual(named.as_dict(), {})
        self.assertNotEqual(named, local.RunContext({}, run="r", flow="f", task="t", attempt=3))
        with self.assertRaises(AttributeError):
            named.run = "other"

    def test_partitions_is_a_field_holding_the_request(self):
        context = local.RunContext({"partitions": {"sources": "all"}})
        self.assertEqual(context.partitions["sources"], "all")
        self.assertIsNone(local.RunContext({}).partitions)

    def test_a_task_module_imports_run_context_with_no_declaration(self):
        source = self.directory / "flow.py"
        source.write_text(self.SOURCE, encoding="utf-8")
        tasks = {task["name"]: task for task in local.plan(source)["tasks"]}
        self.assertEqual(set(tasks), {"report", "plain"})
        self.assertEqual(tasks["report"].keys(), tasks["plain"].keys())


class EngineWorkerChild(unittest.TestCase):
    """The attempt child: what it loads, and its opt-in phase trace
    (``RUSTFLOW_ATTEMPT_TRACE``, benchmarks/attempt-overhead.md)."""

    SOURCE = """\
from rflow.local import task

@task
def double(value):
    return value * 2
"""

    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.env = {
            key: value for key, value in os.environ.items()
            if key not in ("RUSTFLOW_ATTEMPT_TRACE", "PYTHONPATH")
        }
        self.env["PYTHONPATH"] = str(Path(local.__file__).resolve().parents[1])

    def child(self, trace=None):
        import subprocess
        from rflow import _values

        bundle = self.directory / "bundle"
        bundle.mkdir(exist_ok=True)
        (bundle / "doubling.py").write_text(self.SOURCE, encoding="utf-8")
        values = Path(tempfile.mkdtemp(dir=self.directory))
        (values / "in-0").write_bytes(_values.encode(21, _values.DEFAULT))
        request = {
            "version": 1, "task": "double", "retry": False, "trusted": False,
            "inputs": {"value": {"file": "in-0", "codec": _values.DEFAULT}},
            "outputs": {"return": {"file": "out-0", "codec": _values.DEFAULT}},
            "dir": str(values), "code": {"kind": "bundle", "path": str(bundle), "module": "doubling"},
            "identity": {"run": "r1", "flow": None, "task": "double", "attempt": 3},
        }
        env = dict(self.env)
        if trace is not None:
            env["RUSTFLOW_ATTEMPT_TRACE"] = str(trace)
        done = subprocess.run(
            [sys.executable, "-P", "-m", "rflow._engine_worker"], input=local._encode(request),
            env=env, capture_output=True, check=True,
        )
        self.assertEqual(json.loads(done.stdout), {"version": 1, "status": "succeeded"})
        self.assertEqual(_values.decode((values / "out-0").read_bytes(), _values.DEFAULT), 42)

    def test_the_child_does_not_load_distribution_metadata(self):
        import subprocess

        probe = "import sys, rflow._engine_worker; print('importlib.metadata' in sys.modules)"
        loaded = subprocess.run(
            [sys.executable, "-P", "-c", probe], env=self.env, capture_output=True, text=True,
            check=True,
        )
        self.assertEqual(loaded.stdout.strip(), "False")
        # What reads it still does.
        self.assertIsInstance(local._distribution_version(), str)

    def test_the_child_loads_no_public_export_it_does_not_use(self):
        import subprocess

        probe = (
            "import sys, rflow._engine_worker; "
            "print(sorted(m for m in ('rflow.authoring', 'rflow.client', "
            "'rflow._protected_recovery', 'rflow._inbox_resolution') if m in sys.modules))"
        )
        loaded = subprocess.run(
            [sys.executable, "-P", "-c", probe], env=self.env, capture_output=True, text=True,
            check=True,
        )
        self.assertEqual(loaded.stdout.strip(), "[]")

    def test_every_public_name_resolves_lazily_to_its_defining_object(self):
        import subprocess

        # A fresh interpreter: the names load on first use, each to the very
        # object its module defines, and dir() lists them all beforehand.
        probe = "\n".join([
            "import importlib, sys, rflow",
            "assert 'rflow.client' not in sys.modules",
            "assert set(rflow.__all__) <= set(dir(rflow))",
            "from rflow import task, reconcile_inbox, repeat_once, run",
            "for name in rflow.__all__:",
            "    module = importlib.import_module('rflow.' + rflow._EXPORTS[name])",
            "    assert getattr(rflow, name) is getattr(module, name), name",
            "assert set(rflow._EXPORTS) == set(rflow.__all__)",
            "assert rflow.client is sys.modules['rflow.client']",
            "assert rflow.authoring is sys.modules['rflow.authoring']",
            "try:",
            "    rflow.not_a_name",
            "except AttributeError:",
            "    pass",
            "else:",
            "    raise AssertionError('an unknown name resolved')",
            "print('ok')",
        ])
        done = subprocess.run(
            [sys.executable, "-P", "-c", probe], env=self.env, capture_output=True, text=True,
        )
        self.assertEqual((done.returncode, done.stdout.strip()), (0, "ok"), done.stderr)

    def test_a_traced_child_appends_its_phases_in_order(self):
        trace = self.directory / "trace.jsonl"
        self.child()
        self.assertFalse(trace.exists())
        self.child(trace)
        lines = [json.loads(line) for line in trace.read_text().splitlines()]
        self.assertEqual(
            [line["p"] for line in lines],
            ["py_ready", "py_identity", "py_request", "py_inputs", "py_import", "py_body",
             "py_encode", "py_reply"],
        )
        self.assertEqual(len({line["pid"] for line in lines}), 1)
        self.assertEqual(
            {key: lines[1][key] for key in ("run", "flow", "task", "attempt")},
            {"run": "r1", "flow": None, "task": "double", "attempt": 3},
        )
        for before, after in zip(lines, lines[1:]):
            self.assertLessEqual(before["t"], after["t"])
            self.assertLessEqual(before["c"], after["c"])


class RunSelection(unittest.TestCase):
    """``partition_keys`` in any task of a partitioned run: the child's
    ``"selection"``, the run's keys resolved at its pins."""

    SOURCE = """\
from rflow.local import asset, dynamic, partition_keys, partition_window, task

sources = asset("arch:sources", partitions=dynamic("sources"))


@task(retry={"delay_ms": 10, "max_retries": 1}, loss_policy="retry_safe")
def scan():
    out = {"domain": list(partition_keys("sources")), "asset": list(partition_keys(sources)),
           "declared": list(partition_keys(dynamic("sources"))),
           "window": partition_window("sources", "alpha"), "refused": {}}
    for name in ("colours", "arch:paint", "days", "nosuch"):
        try:
            partition_keys(name)
        except LookupError as error:
            out["refused"][name] = str(error)
    return out
"""

    SELECTION = {
        "domains": {
            "sources": {"keys": ["alpha", "beta"], "windows": [None, None]},
            "colours": None,
            "days": {"refused": "all of days needs the asset's start"},
        },
        "assets": {
            "arch:sources": {"domain": "sources", "keys": {"keys": ["alpha", "beta"],
                                                           "windows": [None, None]}},
            "arch:paint": {"domain": "colours", "keys": None},
        },
    }

    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.addCleanup(setattr, local, "_SELECTION", None)
        self.addCleanup(setattr, local, "_RUN_CONTEXT", None)

    def request(self, **extra):
        from rflow import _values

        module = f"selection_{len(list(self.directory.iterdir()))}"
        bundle = self.directory / module
        bundle.mkdir()
        (bundle / f"{module}.py").write_text(self.SOURCE, encoding="utf-8")
        self.addCleanup(sys.modules.pop, module, None)
        self.addCleanup(lambda: str(bundle) in sys.path and sys.path.remove(str(bundle)))
        values = self.directory / f"values-{module}"
        values.mkdir()
        return values, {
            "version": 1, "task": "scan", "inputs": {}, "retry": True, "trusted": False,
            "outputs": {"return": {"file": "out-0", "codec": _values.DEFAULT}},
            "dir": str(values), "code": {"kind": "bundle", "path": str(bundle), "module": module},
            **extra,
        }

    def test_a_plain_task_reads_the_runs_keys_by_domain_or_asset(self):
        from rflow import _engine_worker, _values

        values, request = self.request(selection=self.SELECTION,
                                       run={"partitions": {"sources": "all"}})
        reply = _engine_worker._decode_request(local._encode(request))()
        self.assertEqual(reply, {"version": 1, "status": "succeeded"})
        seen = _values.decode((values / "out-0").read_bytes(), _values.DEFAULT)
        self.assertEqual(
            (seen["domain"], seen["asset"], seen["declared"], seen["window"]),
            (["alpha", "beta"], ["alpha", "beta"], ["alpha", "beta"], None),
        )
        refused = seen["refused"]
        self.assertIn("the run did not select partition domain colours", refused["colours"])
        self.assertIn("asset arch:paint is partitioned by colours, and the run did not select",
                      refused["arch:paint"])
        self.assertIn("all of days needs the asset's start", refused["days"])
        self.assertIn("neither a partition domain the run pins nor a partitioned asset",
                      refused["nosuch"])

    def test_the_task_s_own_partitions_come_first_and_windows_are_utc(self):
        local._PARTITIONS = {"arch:sources": (["alpha"], [None])}
        self.addCleanup(setattr, local, "_PARTITIONS", {})
        local._SELECTION = {
            "domains": {"daily": (["2024-01-01"], [[1704067200, 1704153600]])},
            "assets": {"arch:sources": ("sources", (["alpha", "beta"], [None, None]))},
        }
        self.assertEqual(local.partition_keys("arch:sources"), ("alpha",))
        start, end = local.partition_window("daily", "2024-01-01")
        self.assertEqual((start.isoformat(), end.isoformat()),
                         ("2024-01-01T00:00:00+00:00", "2024-01-02T00:00:00+00:00"))
        with self.assertRaisesRegex(KeyError, "not a partition of daily"):
            local.partition_window("daily", "2024-01-02")

    def test_outside_a_partitioned_run_partition_keys_says_so(self):
        with self.assertRaisesRegex(LookupError, "the run selects no partitions"):
            local.partition_keys("sources")
        with self.assertRaises(TypeError):
            local.partition_keys(3)

    def test_a_malformed_selection_is_refused(self):
        from rflow import _engine_worker

        for selection in (
            [], {"domains": {}}, {"domains": {"d": {"keys": ["a"]}}, "assets": {}},
            {"domains": {"d": {"keys": ["a", "a"], "windows": [None, None]}}, "assets": {}},
            {"domains": {}, "assets": {"x": {"domain": "d", "keys": None}}},
        ):
            _, request = self.request(selection=selection)
            with self.assertRaises(ValueError, msg=selection):
                _engine_worker._decode_request(local._encode(request))


if __name__ == "__main__":
    unittest.main()
