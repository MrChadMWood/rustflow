"""`limits:` in the project file and `rflow limits` (R32-M4-02).

Parsing (the native YAML reader, then the SDK): slots, rate and members,
refusals with their line and the desired-state frame. A SQLite target is
planned and applied, its limits listed and shown, a definition changed
and retired, a flow run under a limit, a rate spent by a run, and a limit
paused and resumed. A member that raises ``Throttled`` waits by the
limit's ``on-throttle`` and keeps its own retry, and ``rflow run --target T
FLOW`` works through those waits and exits 4 while the limit is paused
with no end. Every case uses a built
``flow-local`` (``RUSTFLOW_LOCAL_ENGINE`` or the current debug build). The
installed journey of two concurrent runs is
``tests/installed/project_limits.py``.
"""

import json
import os
import signal
import subprocess
import time
import unittest

from rflow import _project
from local_plan_check import body_python, engine, use_engine
import test_project_schedules
from test_project_schedules import _project_dir

_GROUPED = ("from rflow.local import task\n"
            "@task(groups=[\"warehouse\"])\ndef a(): return 1\n")


class Parsing(unittest.TestCase):
    def setUp(self):
        use_engine(self)

    def load(self, body):
        return _project.load(_project_dir(self, body))

    def test_limits_resolve_and_reach_the_frame(self):
        project = _project_dir(
            self, "workers:\n  groups:\n    loaders: {tasks: [orders.a]}\n"
                  "limits:\n  db: {slots: 2, groups: [loaders], tasks: [orders.a]}\n"
                  "  api:\n    slots: 1\n    tasks: [orders.a]\n")
        document = _project.load(project)
        limits = document["settings"]["limits"]
        self.assertEqual(limits["db"]["slots"]["value"], 2)
        self.assertEqual(limits["db"]["groups"]["value"], ["loaders"])
        self.assertEqual((limits["api"]["groups"]["value"], limits["api"]["groups"]["origin"]),
                         ([], "default"))
        self.assertTrue(limits["api"]["slots"]["source"].endswith("rflow_project.yml:12"))
        frame = _project._desired(document, project, "lite")
        found = {r["name"]: {v["path"]: v["value"] for v in r["values"]}
                 for r in frame["resources"] if r["kind"] == "limit"}
        on_throttle = {"on-throttle.max_retries": 20, "on-throttle.delay_ms": 30000,
                       "on-throttle.backoff": "exponential",
                       "on-throttle.max_delay_ms": 3600000, "on-throttle.jitter": 0.25}
        self.assertEqual(found, {
            "api": {"slots": 1, "rate": None, "burst": 1, "jitter": "0%", "groups": [],
                    "tasks": ["orders.a"], **on_throttle},
            "db": {"slots": 2, "rate": None, "burst": 1, "jitter": "0%",
                   "groups": ["loaders"], "tasks": ["orders.a"], **on_throttle},
        })

    def test_on_throttle_resolves_field_by_field_over_its_defaults(self):
        limits = self.load(
            "limits:\n  api:\n    slots: 1\n    tasks: [orders.a]\n"
            "    on-throttle: {max_retries: 3, delay_ms: 500, jitter: 0}\n"
            "  db: {slots: 1, tasks: [orders.a], on-throttle: {backoff: fixed, "
            "max_delay_ms: 1000, jitter: 0.125}}\n")["settings"]["limits"]
        self.assertEqual({field: (leaf["value"], leaf["origin"])
                          for field, leaf in limits["api"]["on-throttle"].items()},
                         {"max_retries": (3, "explicit"), "delay_ms": (500, "explicit"),
                          "backoff": ("exponential", "default"),
                          "max_delay_ms": (3600000, "default"), "jitter": (0.0, "explicit")})
        self.assertTrue(limits["api"]["on-throttle"]["delay_ms"]["source"]
                        .endswith("rflow_project.yml:10"))
        self.assertEqual({field: leaf["value"]
                          for field, leaf in limits["db"]["on-throttle"].items()},
                         {"max_retries": 20, "delay_ms": 30000, "backoff": "fixed",
                          "max_delay_ms": 1000, "jitter": 0.125})

    def test_a_rate_with_burst_and_jitter_resolves_with_or_without_slots(self):
        limits = self.load(
            "limits:\n  api: {rate: 1/2s, tasks: [orders.a]}\n"
            "  feed: {slots: 4, rate: 600/1h, burst: 5, jitter: 40%, tasks: [orders.a]}\n"
        )["settings"]["limits"]
        self.assertEqual({field: limits["api"][field]["value"]
                          for field in ("slots", "rate", "burst", "jitter")},
                         {"slots": None, "rate": "1/2s", "burst": 1, "jitter": "0%"})
        self.assertEqual((limits["api"]["slots"]["origin"], limits["api"]["rate"]["origin"]),
                         ("default", "explicit"))
        self.assertEqual({field: limits["feed"][field]["value"]
                          for field in ("slots", "rate", "burst", "jitter")},
                         {"slots": 4, "rate": "600/1h", "burst": 5, "jitter": "40%"})
        for rate in ("10/s", "1/500ms", "3/2m", "1/30d", "1000/1s"):
            with self.subTest(rate=rate):
                self.load(f"limits:\n  d: {{rate: {rate}, tasks: [orders.a]}}\n")

    def test_a_group_a_task_declares_in_code_is_a_member_group(self):
        project = _project_dir(self, "limits:\n  wh: {slots: 1, groups: [warehouse]}\n")
        (project / "flows" / "orders.py").write_text(_GROUPED, encoding="utf-8")
        limits = _project.load(project)["settings"]["limits"]
        self.assertEqual(limits["wh"]["groups"]["value"], ["warehouse"])

    def test_invalid_limits_are_refused_with_their_line(self):
        cases = {
            "{tasks: [orders.a]}": "limits.d needs slots .* rate .* or both",
            "{slots: 0, tasks: [orders.a]}": "whole number from 1 to 1000000",
            "{slots: 1000001, tasks: [orders.a]}": "whole number from 1 to 1000000",
            "{slots: many, tasks: [orders.a]}": "whole number from 1 to 1000000",
            "{slots: 1}": "needs members",
            "{slots: 1, tasks: []}": "needs members",
            "{slots: 1, tasks: [a]}": "names no task a; use FLOW.TASK",
            "{slots: 1, tasks: orders.a}": "must be a list",
            "{slots: 1, groups: [absent]}": "names no group absent",
            "{slots: 1, tasks: [orders.a, orders.a]}": "lists orders.a twice",
            "{rate: 5, tasks: [orders.a]}": "limits.d.rate must be COUNT/PERIOD",
            "{rate: 5 per second, tasks: [orders.a]}": "limits.d.rate must be COUNT/PERIOD",
            "{rate: 0/s, tasks: [orders.a]}": "limits.d.rate must be COUNT/PERIOD",
            "{rate: 1/0s, tasks: [orders.a]}": "limits.d.rate must be COUNT/PERIOD",
            "{rate: 2/1ms, tasks: [orders.a]}": "at most one each millisecond",
            "{rate: 1/31d, tasks: [orders.a]}": "at least one each 30 days",
            "{rate: 1/s, burst: 0, tasks: [orders.a]}": "limits.d.burst must be a whole number",
            "{rate: 1/s, jitter: 101%, tasks: [orders.a]}": "limits.d.jitter must be a percentage",
            "{rate: 1/s, jitter: 40, tasks: [orders.a]}": "limits.d.jitter must be a percentage",
            "{slots: 1, burst: 2, tasks: [orders.a]}":
                "limits.d.burst applies only with limits.d.rate",
            "{slots: 1, jitter: 10%, tasks: [orders.a]}":
                "limits.d.jitter applies only with limits.d.rate",
            "{slots: 1, tasks: [orders.a], on-throttle: wait}":
                "limits.d.on-throttle must be a mapping",
            "{slots: 1, tasks: [orders.a], on-throttle: {retries: 2}}":
                "unknown key limits.d.on-throttle.retries",
            "{slots: 1, tasks: [orders.a], on-throttle: {max_retries: 0}}":
                "limits.d.on-throttle.max_retries must be a whole number from 1 to 10000",
            "{slots: 1, tasks: [orders.a], on-throttle: {max_retries: 10001}}":
                "limits.d.on-throttle.max_retries must be a whole number from 1 to 10000",
            "{slots: 1, tasks: [orders.a], on-throttle: {delay_ms: 30s}}":
                "limits.d.on-throttle.delay_ms must be a whole number from 1 to 2592000000",
            "{slots: 1, tasks: [orders.a], on-throttle: {max_delay_ms: 2592000001}}":
                "limits.d.on-throttle.max_delay_ms must be a whole number",
            "{slots: 1, tasks: [orders.a], on-throttle: {backoff: linear}}":
                "limits.d.on-throttle.backoff must be fixed or exponential",
            "{slots: 1, tasks: [orders.a], on-throttle: {jitter: 25%}}":
                "limits.d.on-throttle.jitter must be a number from 0 to 1",
            "{slots: 1, tasks: [orders.a], on-throttle: {jitter: 1.5}}":
                "limits.d.on-throttle.jitter must be a number from 0 to 1",
            "{slots: 1, tasks: [orders.a], on-throttle: {jitter: 0.0005}}":
                "limits.d.on-throttle.jitter must be a number from 0 to 1",
        }
        for body, message in cases.items():
            with self.subTest(body=body):
                with self.assertRaisesRegex(_project.ProjectError, message) as caught:
                    self.load(f"limits:\n  d: {body}\n")
                self.assertIn("rflow_project.yml:", str(caught.exception))
        with self.assertRaisesRegex(_project.ProjectError, "not a valid name"):
            self.load("limits:\n  9th: {slots: 1, tasks: [orders.a]}\n")
        with self.assertRaisesRegex(_project.ProjectError, "limits must be a mapping"):
            self.load("limits: [db]\n")


class PacingCalls(unittest.TestCase):
    """``limit("NAME")`` in a task body, checked when the project is loaded
    (``rflow project show``, ``plan`` and ``apply``, and ``rflow run
    --target``): a call no run could make is refused before anything runs."""

    def setUp(self):
        use_engine(self)

    def load(self, limits, code, groups="", flows=("orders",)):
        project = _project_dir(self, groups + limits, flows)
        (project / "flows" / "orders.py").write_text(code, encoding="utf-8")
        return _project.load(project)

    def test_a_member_of_an_exclusive_limit_may_pace_itself(self):
        code = ("from rflow import local\nfrom rflow.local import limit, task\n"
                "def page(n):\n    limit('api')\n    return n\n"
                "@task()\ndef a():\n    for n in range(3):\n        limit('api')\n"
                "    local.limit('api')\n    return page(1)\n"
                "@task(groups=['warehouse'])\ndef b():\n    limit('db')\n    return 1\n"
                "@task()\ndef c():\n    limit('db')\n    return 1\n")
        document = self.load(
            "limits:\n  api: {slots: 1, rate: 1/1s, tasks: [orders.a]}\n"
            "  db: {slots: 1, groups: [warehouse, loaders]}\n", code,
            "workers:\n  groups:\n    loaders: {tasks: [orders.c]}\n")
        self.assertEqual(sorted(document["settings"]["limits"]), ["api", "db"])

    def test_a_task_that_is_not_a_member_is_refused(self):
        code = ("from rflow.local import limit, task\n"
                "@task()\ndef a():\n    limit('api')\n    return 1\n"
                "@task()\ndef b(): return 2\n")
        for limits in ("", "limits:\n  api: {slots: 1, tasks: [orders.b]}\n",
                       "limits:\n  other: {slots: 1, tasks: [orders.a]}\n"):
            with self.subTest(limits=limits):
                with self.assertRaisesRegex(
                    _project.ProjectError,
                    r"flows/orders\.py:4: LIMIT_NOT_HELD: limit\('api'\) is called here, but "
                    r"task orders\.a is not a member of limits\.api",
                ):
                    self.load(limits, code)

    def test_a_shared_limit_is_refused(self):
        code = ("from rflow.local import limit, task\n"
                "@task()\ndef a():\n    limit('api')\n    return 1\n")
        for limits, slots in (("{slots: 2, tasks: [orders.a]}", "2"),
                              ("{rate: 5/1s, tasks: [orders.a]}", "unset")):
            with self.subTest(limits=limits):
                with self.assertRaisesRegex(
                    _project.ProjectError,
                    rf"flows/orders\.py:4: LIMIT_SHARED: .*limits\.api admits more than one "
                    rf"task at a time \(slots: {slots}\)",
                ):
                    self.load(f"limits:\n  api: {limits}\n", code)

    def test_a_call_in_a_helper_needs_a_member_among_the_files_tasks(self):
        code = ("from rflow.local import limit, task\n"
                "def page():\n    limit('api')\n"
                "@task()\ndef a():\n    page()\n    return 1\n")
        with self.assertRaisesRegex(
            _project.ProjectError,
            r"flows/orders\.py:3: LIMIT_NOT_HELD: .*no task of flows/orders\.py is a member",
        ):
            self.load("limits:\n  api: {slots: 1, tasks: [other.a]}\n", code,
                      flows=("orders", "other"))

    def test_only_rflows_limit_with_a_literal_name_is_read(self):
        # Another function called `limit`, and a name computed at run time,
        # are left to the call itself.
        code = ("from rflow.local import task\nimport rflow.local\n"
                "def limit(n): return n\nNAME = 'api'\n"
                "@task()\ndef a():\n    limit('api')\n    rflow.local.limit(NAME)\n"
                "    return 1\n")
        self.load("", code)

    def test_a_sensor_is_the_task_of_its_own_flow(self):
        code = ("from rflow.local import Evaluation, limit, sensor\n"
                "@sensor\ndef poll(cursor):\n    limit('api')\n    return Evaluation()\n")
        self.load("limits:\n  api: {slots: 1, tasks: [orders.poll.poll]}\n", code)
        with self.assertRaisesRegex(_project.ProjectError,
                                    "LIMIT_NOT_HELD: .*task orders.poll.poll is not a member"):
            self.load("", code)


class SqliteLimits(unittest.TestCase):
    setUp = test_project_schedules.SqliteSchedules.setUp
    cli = test_project_schedules.SqliteSchedules.cli

    def test_plan_apply_list_show_change_and_retire(self):
        project = _project_dir(self, "")
        config = project / "rflow_project.yml"
        where = ("--target", "lite", "--project", str(project))
        plan = project / "plan.json"

        def planned():
            code, text, err = self.cli("project", "plan", *where, "--out", str(plan))
            self.assertEqual(code, 0, err)
            return text + err

        def limits(*args, code=0):
            got, text, err = self.cli("limits", *args, *where)
            self.assertEqual(got, code, err)
            return json.loads(text) if code == 0 else err

        self.assertEqual(self.cli("deploy", "init", *where)[0], 0)
        planned()
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0)
        self.assertEqual(limits("list")["limits"], [])

        # Attaching a limit changes the limit only: no flow is updated.
        base = config.read_text()
        config.write_text(base + "limits:\n  db: {slots: 1, tasks: [orders.a]}\n")
        code, _, err = self.cli("run", *where, "orders")
        self.assertEqual(code, 2)
        self.assertIn("PROJECT_NOT_APPLIED", err)
        self.assertIn("create limit db", err)
        text = planned()
        self.assertIn("create limit db", text)
        self.assertNotIn("flow orders", text)
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0)
        self.assertIn("0 changes", planned())
        (listed,) = limits("list")["limits"]
        self.assertEqual(
            {key: listed[key] for key in ("name", "state", "slots", "groups", "tasks",
                                          "revision", "running", "held", "free", "waiting")},
            {"name": "db", "state": "active", "slots": 1, "groups": [], "tasks": ["orders.a"],
             "revision": 1, "running": 0, "held": 0, "free": 1, "waiting": 0})

        # A member runs under the limit and leaves its slot free.
        code, _, err = self.cli("run", *where, "orders")
        self.assertEqual(code, 0, err)
        shown = limits("show", "db")
        self.assertEqual((shown["limit"]["free"], shown["holders"], shown["holds"],
                          shown["waiters"]), (1, [], [], []))
        self.assertIn("LIMIT_UNKNOWN", limits("show", "absent", code=2))

        config.write_text(base + "limits:\n  db: {slots: 3, tasks: [orders.a]}\n")
        self.assertIn("update limit db", planned())
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0)
        self.assertEqual([(row["slots"], row["revision"]) for row in limits("list")["limits"]],
                         [(3, 2)])

        # A limit the project no longer declares is retired: it bounds nothing.
        config.write_text(base)
        self.assertIn("retire limit db", planned())
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0)
        self.assertEqual([(row["state"], row["free"]) for row in limits("list")["limits"]],
                         [("retired", None)])
        self.assertIn("0 changes", planned())
        self.assertEqual(self.cli("run", *where, "orders")[0], 0)

    def test_a_rate_is_planned_spent_and_shown_and_a_pause_is_kept_until_resumed(self):
        # `10/s` is stored as written: the next plan finds nothing to change.
        project = _project_dir(self, "limits:\n  api: {rate: 1/1h, burst: 2, tasks: [orders.a]}\n"
                                     "  quick: {rate: 10/s, jitter: 5%, tasks: [orders.a]}\n")
        where = ("--target", "lite", "--project", str(project))
        plan = project / "plan.json"

        def limits(*args, code=0):
            got, text, err = self.cli("limits", *args, *where)
            self.assertEqual(got, code, err)
            return json.loads(text) if code == 0 else err

        self.assertEqual(self.cli("deploy", "init", *where)[0], 0)
        self.assertEqual(self.cli("project", "plan", *where, "--out", str(plan))[0], 0)
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0)
        code, text, err = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertIn("0 changes", text + err)
        listed, quick = limits("list")["limits"]
        self.assertEqual((quick["rate"], quick["interval_ms"], quick["jitter"]),
                         ("10/1s", 100, "5%"))
        self.assertEqual(
            {key: listed[key] for key in ("slots", "rate", "interval_ms", "burst", "jitter",
                                          "free", "paused", "pause")},
            {"slots": None, "rate": "1/1h", "interval_ms": 3_600_000, "burst": 2,
             "jitter": "0%", "free": None, "paused": False, "pause": None})
        # Unused, the limit admits now; a run spends one unit of the burst.
        self.assertLessEqual(listed["next_unit_ms"], listed["now_ms"])
        code, _, err = self.cli("run", *where, "orders")
        self.assertEqual(code, 0, err)
        spent = limits("show", "api")["limit"]
        self.assertEqual(spent["next_unit_ms"], spent["now_ms"])
        self.assertGreater(spent["now_ms"], listed["now_ms"] - 1)

        # A pause is stored with its reason; pausing changes no plan.
        paused = limits("pause", "api", "--reason", "quota spent")["limit"]
        self.assertEqual((paused["paused"], paused["paused_until_ms"],
                          paused["pause"]["reason"]), (True, None, "quota spent"))
        self.assertEqual(limits("list")["limits"][0]["paused"], True)
        code, text, err = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertIn("0 changes", text + err)
        timed = limits("pause", "api", "--for", "90s")["limit"]
        self.assertEqual(timed["paused_until_ms"] - timed["pause"]["at_ms"], 90_000)
        self.assertEqual(timed["pause"]["reason"], None)
        resumed = limits("resume", "api")["limit"]
        self.assertEqual((resumed["paused"], resumed["paused_until_ms"], resumed["pause"]),
                         (False, None, None))
        self.assertEqual(limits("resume", "api")["limit"]["paused"], False)
        self.assertIn("LIMIT_UNKNOWN", limits("pause", "absent", code=2))
        self.assertIn("LIMIT_UNKNOWN", limits("resume", "absent", code=2))
        self.assertEqual(self.cli("limits", "pause", "api", "--for", "soon", *where)[0], 2)
        self.assertEqual(self.cli("limits", "pause", *where)[0], 2)

    def _throttling(self, on_throttle, throttles, retry=True):
        """A project whose task ``orders.a`` raises ``Throttled`` on its
        first ``throttles`` calls, then ``RetryTask`` once (``retry``), then
        returns its call number; applied to a fresh SQLite target."""
        project = _project_dir(
            self, f"limits:\n  api:\n    slots: 1\n    tasks: [orders.a]\n"
                  f"    on-throttle: {on_throttle}\n")
        mark = project / "calls"
        (project / "flows" / "orders.py").write_text(
            "from pathlib import Path\n"
            "from rflow.local import RetryTask, Throttled, task\n"
            f"MARK = Path({str(mark)!r})\n"
            '@task(retry={"delay_ms": 1, "max_retries": 1})\n'
            "def a():\n"
            "    call = int(MARK.read_text()) + 1 if MARK.exists() else 1\n"
            "    MARK.write_text(str(call))\n"
            f"    if call <= {throttles}:\n"
            '        raise Throttled("429 Too Many Requests", retry_after="0")\n'
            f"    if {retry!r} and call == {throttles} + 1:\n"
            '        raise RetryTask("once more")\n'
            "    return call\n", encoding="utf-8")
        where = ("--target", "lite", "--project", str(project))
        plan = project / "plan.json"
        self.assertEqual(self.cli("deploy", "init", *where)[0], 0)
        self.assertEqual(self.cli("project", "plan", *where, "--out", str(plan))[0], 0)
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0)
        return where

    def _task(self, where, text):
        run = json.loads(text.splitlines()[0])["run"]
        code, shown, err = self.cli("deploy", "inspect", "--run-id", run, *where)
        self.assertEqual(code, 0, err)
        report = json.loads(shown)
        return report["state"], report["tasks"]["a"]

    def test_five_throttles_leave_the_task_its_one_retry(self):
        # The acceptance of `Throttled`: a task with one retry is throttled
        # five times under its limit, and its one retry is still there.
        where = self._throttling("{delay_ms: 1, backoff: fixed, jitter: 0}", 5)
        code, text, err = self.cli("run", *where, "orders")
        self.assertEqual(code, 0, err)
        state, task = self._task(where, text)
        self.assertEqual(
            (state, task["state"], task["attempts"], task["retries_used"],
             task["throttles_used"], task["value"]),
            ("succeeded", "succeeded", 7, 1, 5, 7))
        self.assertEqual(task["throttled"]["attempt"], 5)
        self.assertEqual(task["throttled"]["retry_after_ms"], 0)
        self.assertGreaterEqual(task["throttled"]["wake_at_ms"], task["throttled"]["at_ms"] + 1)
        code, text, err = self.cli("limits", "show", "api", *where)
        limit = json.loads(text)["limit"]
        self.assertEqual(limit["on_throttle"]["max_retries"], 20)
        self.assertEqual((limit["on_throttle"]["delay_ms"], limit["on_throttle"]["backoff"]),
                         (1, "fixed"))
        self.assertEqual((limit["running"], limit["waiting"]), (0, 0))

    def test_exhausting_on_throttle_fails_the_task_as_throttled(self):
        where = self._throttling("{max_retries: 2, delay_ms: 1, jitter: 0}", 9)
        code, text, err = self.cli("run", *where, "orders")
        self.assertEqual(code, 1, err)
        self.assertIn("RUN_FAILED", err)
        state, task = self._task(where, text)
        self.assertEqual(
            (state, task["state"], task["failure"], task["failure_class"], task["attempts"],
             task["retries_used"], task["throttles_used"]),
            ("failed", "failed", "throttled", "throttled", 3, 0, 2))
        self.assertIn("429 Too Many Requests", task["failure_message"])

    def test_a_run_whose_limit_is_paused_exits_blocked_and_is_finished_after_a_resume(self):
        where = self._throttling("{delay_ms: 1, jitter: 0}", 0, retry=False)
        self.assertEqual(self.cli("limits", "pause", "api", "--reason", "quota", *where)[0], 0)
        code, text, err = self.cli("run", *where, "orders")
        self.assertEqual(code, 4, err)
        self.assertIn("RUN_BLOCKED", err)
        self.assertIn("waits for limit api, which is paused", err)
        self.assertIn("rflow limits resume api --target lite", err)
        exited = json.loads(text.splitlines()[-1])
        self.assertEqual((exited["event"], exited["exit"]), ("exited", "idle"))
        run = json.loads(text.splitlines()[0])["run"]
        self.assertEqual(exited["runs"]["waiting"], {"run": run, "paused": ["api"], "held": []})
        state, task = self._task(where, text)
        self.assertEqual((state, task["state"], task["waiting_on"]["reason"]),
                         ("active", "ready", "paused"))
        # The run is left active: after the resume the next invocation
        # without FLOW finishes it.
        self.assertEqual(self.cli("limits", "resume", "api", *where)[0], 0)
        code, drained, err = self.cli("run", *where)
        self.assertEqual(code, 0, err)
        state, task = self._task(where, text)
        self.assertEqual((state, task["state"], task["value"]), ("succeeded", "succeeded", 1))

    def _pacing(self, limits, code):
        project = _project_dir(self, limits)
        (project / "flows" / "orders.py").write_text(code, encoding="utf-8")
        where = ("--target", "lite", "--project", str(project))
        plan = project / "plan.json"
        self.assertEqual(self.cli("deploy", "init", *where)[0], 0)
        code, _, err = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertEqual(code, 0, err)
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0)
        return project, where

    def _report(self, where, text):
        run = json.loads(text.splitlines()[0])["run"]
        code, shown, err = self.cli("deploy", "inspect", "--run-id", run, *where)
        self.assertEqual(code, 0, err)
        return json.loads(shown)

    def test_a_holder_paces_its_calls_and_the_report_counts_its_units(self):
        project, where = self._pacing(
            "limits:\n  api: {slots: 1, rate: 50/1s, tasks: [orders.a, orders.b, orders.c]}\n",
            "from rflow.local import limit, task\n"
            "@task()\ndef a():\n    for _ in range(4):\n        limit('api')\n    return 1\n"
            "@task()\ndef b(): return 2\n"
            # A failure reports its units too.
            "@task()\ndef c():\n    limit('api')\n    limit('api')\n"
            "    raise ValueError('after two calls')\n")
        code, text, err = self.cli("run", *where, "orders")
        self.assertEqual(code, 1, err)
        tasks = self._report(where, text)["tasks"]
        self.assertEqual((tasks["a"]["state"], tasks["a"]["attempts"], tasks["a"]["value"]),
                         ("succeeded", 1, 1))
        self.assertEqual(tasks["a"]["limits"].keys(), {"api"})
        self.assertEqual(tasks["a"]["limits"]["api"]["units"], 4)
        self.assertGreaterEqual(tasks["a"]["limits"]["api"]["waited_ms"], 0)
        # A task that never calls `limit` counts the one unit of its start
        # and reports nothing of its own.
        self.assertEqual(tasks["b"]["state"], "succeeded")
        self.assertNotIn("limits", tasks["b"])
        self.assertEqual((tasks["c"]["state"], tasks["c"]["limits"]["api"]["units"]),
                         ("failed", 2))
        code, text, err = self.cli("limits", "show", "api", *where)
        self.assertEqual(code, 0, err)
        limit = json.loads(text)["limit"]
        self.assertEqual((limit["running"], limit["waiting"]), (0, 0))

    def test_a_name_computed_at_run_time_is_refused_by_the_call(self):
        project, where = self._pacing(
            "limits:\n  pool: {slots: 2, tasks: [orders.shared]}\n"
            "  api: {slots: 1, tasks: [orders.shared]}\n",
            "from rflow.local import limit, task\n"
            "POOL, API = 'pool', 'api'\n"
            "@task()\ndef shared():\n    limit(API)\n    limit(POOL)\n"
            "@task()\ndef outsider():\n    limit(API)\n")
        code, text, err = self.cli("run", *where, "orders")
        self.assertEqual(code, 1, err)
        tasks = self._report(where, text)["tasks"]
        self.assertEqual((tasks["shared"]["state"], tasks["outsider"]["state"]),
                         ("failed", "failed"))
        self.assertIn("LIMIT_SHARED: the limit pool", tasks["shared"]["failure_message"])
        self.assertIn("LIMIT_NOT_HELD: this task does not hold the limit api",
                      tasks["outsider"]["failure_message"])
        # The unit of `api` spent before the refusal is reported.
        self.assertEqual(tasks["shared"]["limits"], {"api": {"units": 1, "waited_ms": 0}})

    def test_a_task_whose_worker_is_killed_stops_at_its_next_call(self):
        project = _project_dir(self, "limits:\n  api: {slots: 1, rate: 50/1s, tasks: [orders.a]}\n")
        calls, pids = project / "calls", project / "pids"
        (project / "flows" / "orders.py").write_text(
            "import os\nfrom pathlib import Path\nfrom rflow.local import limit, task\n"
            f"CALLS, PIDS = Path({str(calls)!r}), Path({str(pids)!r})\n"
            "@task()\ndef a():\n"
            "    PIDS.write_text(f'{os.getpid()} {os.getppid()}')\n"
            "    for call in range(1, 20001):\n"
            "        try:\n"
            "            limit('api')\n"
            "        except Exception:\n"
            "            CALLS.write_text('swallowed')\n"
            "            raise\n"
            "        CALLS.write_text(str(call))\n"
            "    return 1\n", encoding="utf-8")
        where = ("--target", "lite", "--project", str(project))
        plan = project / "plan.json"
        self.assertEqual(self.cli("deploy", "init", *where)[0], 0)
        self.assertEqual(self.cli("project", "plan", *where, "--out", str(plan))[0], 0)
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0)
        process = subprocess.Popen(
            [str(body_python()), "-c",
             "import sys\nfrom pathlib import Path\nfrom rflow import _local_cli, local\n"
             "local._NATIVE = Path(sys.argv[1])\n"
             "raise SystemExit(_local_cli.main(sys.argv[2:]))",
             str(engine()), "run", *where, "orders"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
        self.addCleanup(process.wait)
        self.addCleanup(lambda: process.poll() is None and os.killpg(process.pid, signal.SIGKILL))

        def alive(pid):
            # A killed process that is not reaped yet has ended.
            try:
                with open(f"/proc/{pid}/stat", encoding="ascii", errors="replace") as stat:
                    return stat.read().rsplit(")", 1)[1].split()[0] != "Z"
            except (FileNotFoundError, ProcessLookupError):
                return False

        # The body is in its loop: it made a few calls.
        while not (calls.exists() and calls.read_text().isdigit()
                   and int(calls.read_text()) >= 3):
            self.assertIsNone(process.poll(), "the run ended before its body looped")
            time.sleep(0.01)
        body, worker = (int(pid) for pid in pids.read_text().split())
        self.addCleanup(lambda: alive(body) and os.kill(body, signal.SIGKILL))
        # Its worker is killed; the body is not signalled.
        os.kill(worker, signal.SIGKILL)
        while alive(worker):
            time.sleep(0.01)
        at_kill = int(calls.read_text())
        # The body ends by itself, at its next call: at most the call that
        # was already waiting when the worker ended went through.
        while alive(body):
            time.sleep(0.01)
        ended = calls.read_text()
        self.assertTrue(ended.isdigit(), ended)
        self.assertLessEqual(int(ended), at_kill + 1)
        self.assertLess(int(ended), 20000)

    def test_the_size_limit_table_is_limits_native(self):
        code, text, _ = self.cli("limits", "native")
        self.assertEqual(code, 0)
        self.assertIn("max_plan_tasks", json.loads(text))
        # No alias: the bare command is a usage error.
        self.assertEqual(self.cli("limits")[0], 2)
        self.assertEqual(self.cli("limits", "native", "--json")[0], 2)


if __name__ == "__main__":
    unittest.main()
