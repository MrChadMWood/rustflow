"""`limits:` in the project file and `rflow limits` (R32-M4-02).

Parsing (the native YAML reader, then the SDK): slots, rate and members,
refusals with their line and the desired-state frame. A SQLite target is
planned and applied, its limits listed and shown, a definition changed
and retired, a flow run under a limit, a rate spent by a run, and a limit
paused and resumed. Every case uses a built
``flow-local`` (``RUSTFLOW_LOCAL_ENGINE`` or the current debug build). The
installed journey of two concurrent runs is
``tests/installed/project_limits.py``.
"""

import json
import unittest

from rflow import _project
from local_plan_check import use_engine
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
        self.assertEqual(found, {
            "api": {"slots": 1, "rate": None, "burst": 1, "jitter": "0%", "groups": [],
                    "tasks": ["orders.a"]},
            "db": {"slots": 2, "rate": None, "burst": 1, "jitter": "0%",
                   "groups": ["loaders"], "tasks": ["orders.a"]},
        })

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
            # What a throttled call does is not built yet: an unknown key.
            "{slots: 1, tasks: [orders.a], on-throttle: wait}":
                "unknown key limits.d.on-throttle",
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

    def test_the_size_limit_table_is_limits_native(self):
        code, text, _ = self.cli("limits", "native")
        self.assertEqual(code, 0)
        self.assertIn("max_plan_tasks", json.loads(text))
        # No alias: the bare command is a usage error.
        self.assertEqual(self.cli("limits")[0], 2)
        self.assertEqual(self.cli("limits", "native", "--json")[0], 2)


if __name__ == "__main__":
    unittest.main()
