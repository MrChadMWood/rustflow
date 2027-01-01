"""`@sensor`, ``RunRequest`` and ``Evaluation`` (AU-05).

The SDK values and their bounds; the static planner's discovery of
``@sensor`` functions (flow ``FILE_FLOW.FUNCTION``, its literal ``every`` and
``sensors.settings`` overrides); the evaluator plan frame; and, with a built
``flow-local`` (``RUSTFLOW_LOCAL_ENGINE`` or the current debug build), a
SQLite target planned and applied, its sensor listed, shown, paused, resumed
and reset, a dry run that writes nothing and a by-hand run refused with
``FLOW_IS_EVALUATOR``. The installed journey on both backends is
``tests/installed/engine_sensor.py``.
"""

import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from rflow import _engine_worker, _local_cli, _project
from rflow.local import Evaluation, RunRequest, sensor
from local_plan_check import use_engine

_FLOW = "from rflow.local import task\n@task()\ndef a(): return 1\n"
_SENSOR = """\
from rflow.local import Evaluation, RunRequest, sensor


@sensor(every="5m")
def watch(cursor):
    n = int(cursor or 0)
    return Evaluation([RunRequest("orders", key=f"k{n}", params={"n": n})], cursor=str(n + 1))


@sensor
def idle():
    return None
"""


def _project_dir(test, body="", sensors=_SENSOR):
    directory = Path(test.enterContext(tempfile.TemporaryDirectory()))
    (directory / "flows").mkdir()
    (directory / "flows" / "orders.py").write_text(_FLOW, encoding="utf-8")
    (directory / "flows" / "inbox.py").write_text(sensors, encoding="utf-8")
    (directory / "rflow_project.yml").write_text(
        "version: 1\nname: team\ntargets:\n  lite:\n    backend: {sqlite: lite.db}\n" + body,
        encoding="utf-8")
    return directory


class Values(unittest.TestCase):
    def test_run_request_and_evaluation_validate_their_bounds(self):
        request = RunRequest("orders", key="2026-12-01", params={"day": "2026-12-01"})
        self.assertEqual((request.flow, request.key, request.params),
                         ("orders", "2026-12-01", {"day": "2026-12-01"}))
        for bad in ({"key": "eval-1"}, {"key": ""}, {"key": "x" * 65},
                    {"key": "k", "params": [1]}, {"key": "k", "params": {"x": object()}}):
            with self.subTest(bad=bad), self.assertRaises((TypeError, ValueError)):
                RunRequest("orders", **bad)
        with self.assertRaises((TypeError, ValueError)):
            Evaluation([RunRequest("orders", key="k")] * 257)
        with self.assertRaises((TypeError, ValueError)):
            Evaluation(cursor="x" * 4000)
        with self.assertRaises((TypeError, ValueError)):
            Evaluation(["not a request"])

    def test_sensor_returns_the_function_and_checks_every(self):
        def body(cursor):
            return Evaluation(cursor=cursor)

        self.assertIs(sensor(body), body)
        self.assertIs(sensor(every="1h")(body), body)
        for every in ("30s", "5", 5, "1x"):
            with self.subTest(every=every), self.assertRaises(ValueError):
                sensor(every=every)

    def test_the_worker_replies_the_evaluation_and_keeps_an_unset_cursor(self):
        reply = _engine_worker._evaluate(lambda cursor: Evaluation(
            [RunRequest("orders", key="a")], more=True), {"cursor": "c"})
        self.assertEqual(reply["evaluation"], {
            "requests": [{"flow": "orders", "key": "a", "params": {}}],
            "cursor": "c", "more": True})
        self.assertEqual(_engine_worker._evaluate(lambda: None, {"cursor": None})["evaluation"],
                         {"requests": [], "cursor": None, "more": False})
        with self.assertRaises(TypeError):
            _engine_worker._evaluate(lambda: 1, {"cursor": None})
        # Partitions, discoveries and retirements (PT-08).
        reply = _engine_worker._evaluate(lambda: Evaluation(
            [RunRequest("bill", key="acme", partitions={"customers": ["acme", "acme"]})],
            discoveries={"customers": ["bolt", "acme"]}, retirements={"customers": ["cole"]}),
            {"cursor": None})
        self.assertEqual(reply["evaluation"], {
            "requests": [{"flow": "bill", "key": "acme", "params": {},
                          "partitions": {"customers": {"keys": ["acme"]}}}],
            "cursor": None, "more": False, "discoveries": {"customers": ["bolt", "acme"]},
            "retirements": {"customers": ["cole"]}})

    def test_partitions_discoveries_and_retirements_are_checked(self):
        selected = RunRequest("x", key="k", partitions={
            "daily": {"range": ["2024-03-01", "2024-03-02"]}, "customers": "all"})
        self.assertEqual(list(selected.partitions), ["customers", "daily"])
        self.assertNotEqual(selected, RunRequest("x", key="k"))
        for bad in ({}, {"customers": []}, {"bad name": ["a"]}, {"customers": ["a b"]},
                    {"customers": {"keys": ["a"], "range": ["a", "b"]}}, ["a"]):
            with self.subTest(partitions=bad), self.assertRaises((TypeError, ValueError)):
                RunRequest("x", key="k", partitions=bad)
        for bad in ({"discoveries": {"c": ["a"]}, "retirements": {"c": ["a"]}},
                    {"discoveries": {"c": ["k"] * 2}},
                    {"discoveries": {"c": [f"k{n}" for n in range(257)]}},
                    {"discoveries": {f"d{n}": ["a"] for n in range(17)}},
                    {"retirements": {"c": "a"}}):
            with self.subTest(bad=bad), self.assertRaises((TypeError, ValueError)):
                Evaluation(**bad)


class Discovery(unittest.TestCase):
    def setUp(self):
        use_engine(self)

    def test_each_sensor_is_a_flow_and_a_sensor_with_its_every(self):
        document = _project.load(_project_dir(
            self, "sensors:\n  settings:\n    inbox.idle:\n      every: 2h\n      paused: true\n"))
        flows = {flow["name"]: flow for flow in document["flows"]}
        self.assertEqual(flows["inbox.watch"]["kind"], "sensor")
        self.assertEqual(flows["inbox.watch"]["function"], "watch")
        sensors = document["settings"]["sensors"]
        self.assertEqual((sensors["inbox.watch"]["every"]["value"],
                          sensors["inbox.watch"]["every"]["origin"]), ("5m", "explicit"))
        self.assertTrue(sensors["inbox.watch"]["every"]["source"].endswith("flows/inbox.py:4"))
        self.assertEqual((sensors["inbox.idle"]["every"]["value"],
                          sensors["inbox.idle"]["paused"]["value"]), ("2h", True))
        self.assertEqual(sensors["inbox.watch"]["paused"]["value"], None)

    def test_the_evaluator_frame_is_one_task_marked_sensor(self):
        root = _project_dir(self)
        document = _project.load(root)
        flow = next(f for f in document["flows"] if f["name"] == "inbox.watch")
        frame = json.loads(_project._sdk_plan(root, flow))
        self.assertEqual(frame["evaluator"], "sensor")
        self.assertEqual(frame["tasks"], [{"name": "watch", "inputs": {}}])
        self.assertEqual(frame["code"]["module"], "inbox")

    def test_invalid_sensors_are_refused_with_their_line(self):
        cases = {
            '@sensor(every="30s")\ndef a(c): pass\n': "at least 1m",
            '@sensor(every=EVERY)\ndef a(c): pass\n': "literal",
            "@sensor\ndef a(c, d): pass\n": "one argument",
            "@sensor\nasync def a(c): pass\n": "synchronous",
            "@sensor('1m')\ndef a(c): pass\n": "only every=",
        }
        for source, message in cases.items():
            with self.subTest(source=source):
                root = _project_dir(self, sensors="from rflow.local import sensor\n" + source)
                with self.assertRaisesRegex(_project.ProjectError, message):
                    _project.load(root)
        root = _project_dir(self, "sensors:\n  settings:\n    inbox.absent: {every: 1h}\n")
        with self.assertRaisesRegex(_project.ProjectError, "names no @sensor"):
            _project.load(root)
        root = _project_dir(self, "sensors:\n  settings:\n    inbox.watch: {every: 10s}\n")
        with self.assertRaisesRegex(_project.ProjectError, "at least 1m"):
            _project.load(root)


class SqliteSensors(unittest.TestCase):
    def setUp(self):
        use_engine(self)
        self.out = Path(self.enterContext(tempfile.TemporaryDirectory())) / "stdout"

    def cli(self, *args):
        err = io.StringIO()
        with (self.out.open("w+") as out, patch("sys.stdout", out),
              contextlib.redirect_stderr(err)):
            saved = os.dup(1)
            os.dup2(out.fileno(), 1)
            try:
                code = _local_cli.main(list(args))
            finally:
                os.dup2(saved, 1)
                os.close(saved)
        return code, self.out.read_text(), err.getvalue()

    def test_project_show_lists_next_ticks_of_schedules_only_beside_an_interval_sensor(self):
        # An interval sensor has no ticks: it once made the human output
        # look up a schedule of its name and fail with KeyError.
        project = _project_dir(self, "schedules:\n  nightly:\n    flow: orders\n"
                                     "    cron: '30 2 * * *'\n    timezone: UTC\n")
        code, text, err = self.cli("project", "show", "--project", str(project))
        self.assertEqual(code, 0, err)
        ticks = text.split("next ticks (UTC, then the schedule's timezone):\n", 1)[1]
        self.assertEqual([line for line in ticks.splitlines() if not line.startswith("    ")],
                         ["  nightly (UTC)"])
        code, text, err = self.cli("project", "show", "--project", str(project), "--json")
        self.assertEqual(code, 0, err)
        self.assertEqual(sorted(json.loads(text)["next_ticks"]), ["nightly"])
        # Without a schedule there is no next-ticks block at all.
        code, text, err = self.cli("project", "show", "--project", str(_project_dir(self)))
        self.assertEqual(code, 0, err)
        self.assertNotIn("next ticks", text)

    def test_project_flows_counts_each_flows_tasks(self):
        project = _project_dir(self)
        (project / "flows" / "pair.py").write_text(
            _FLOW + "@task(after=['a'])\ndef b(): return 2\n", encoding="utf-8")
        code, text, err = self.cli("project", "flows", "--project", str(project))
        self.assertEqual(code, 0, err)
        self.assertEqual(text.splitlines(), [
            "inbox.idle\tsensor\tflows/inbox.py\t1 task",
            "inbox.watch\tsensor\tflows/inbox.py\t1 task",
            "orders\tpython\tflows/orders.py\t1 task",
            "pair\tpython\tflows/pair.py\t2 tasks",
        ])

    def test_apply_list_show_pause_reset_dry_run_and_refusal(self):
        project = _project_dir(self)
        where = ("--target", "lite", "--project", str(project))
        self.assertEqual(self.cli("deploy", "init", *where)[0], 0)
        plan = project / "plan.json"
        code, text, err = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertEqual(code, 0, err)
        self.assertIn("create sensor inbox.watch", text + err)
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0)
        code, text, err = self.cli("sensors", "list", *where)
        self.assertEqual(code, 0, err)
        listed = json.loads(text)["sensors"]
        self.assertEqual([(s["name"], s["state"], s["flow"], s["cursor"]) for s in listed],
                         [("inbox.idle", "active", "inbox.idle", None),
                          ("inbox.watch", "active", "inbox.watch", None)])
        code, text, err = self.cli("sensors", "evaluate", "inbox.watch", "--dry-run", *where)
        self.assertEqual(code, 0, err)
        dry = json.loads(text)
        self.assertEqual(dry["evaluation"]["requests"],
                         [{"flow": "orders", "key": "k0", "params": {"n": 0}}])
        code, text, err = self.cli("sensors", "show", "inbox.watch", *where)
        self.assertEqual(json.loads(text)["requests"], [], "a dry run wrote a request")
        # The native child reports FLOW_IS_EVALUATOR on its own stderr.
        self.assertEqual(self.cli("run", *where, "inbox.watch")[0], 2)
        code, text, err = self.cli("sensors", "pause", "inbox.watch", *where)
        self.assertEqual(json.loads(text)["sensor"]["state"], "paused")
        code, text, err = self.cli("sensors", "resume", "inbox.watch", *where)
        self.assertEqual(json.loads(text)["sensor"]["state"], "active")
        code, text, err = self.cli("sensors", "reset", "inbox.watch", "--cursor", '"7"', *where)
        self.assertEqual(code, 0, err)
        row = json.loads(text)["sensor"]
        self.assertEqual((row["cursor"], row["revision"]), ('"7"', 1))
        code, text, err = self.cli("sensors", "evaluate", "inbox.watch", "--dry-run", *where)
        self.assertEqual(json.loads(text)["evaluation"]["requests"][0]["key"], "k7")
        self.assertEqual(self.cli("sensors", "reset", "inbox.watch", *where)[0], 2)
        self.assertEqual(self.cli("sensors", "show", "absent", *where)[0], 2)

    def test_a_manual_evaluation_starts_one_and_is_refused_unapplied_paused_or_in_flight(self):
        project = _project_dir(self)
        where = ("--target", "lite", "--project", str(project))
        manual = ("sensors", "evaluate", "inbox.watch", *where, "--actor", "ops")
        # No deployment yet, then a deployment that has not applied it.
        code, _text, err = self.cli(*manual)
        self.assertEqual(code, 2)
        self.assertIn("PROJECT_NOT_APPLIED", err)
        self.assertEqual(self.cli("deploy", "init", *where)[0], 0)
        code, _text, err = self.cli(*manual)
        self.assertEqual(code, 2)
        self.assertIn("PROJECT_NOT_APPLIED", err)
        plan = project / "plan.json"
        self.assertEqual(self.cli("project", "plan", *where, "--out", str(plan))[0], 0)
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0)
        code, text, err = self.cli("sensors", "show", "inbox.watch", *where)
        due = json.loads(text)["sensor"]["due_at_ms"]
        # Started now, marked manual; the due time stays.
        code, text, err = self.cli(*manual)
        self.assertEqual(code, 0, err)
        started = json.loads(text)
        self.assertEqual((started["evaluation"], started["run"]), (1, "inbox.watch:eval-1"))
        self.assertEqual(started["manual"]["actor"], "ops")
        self.assertEqual(started["sensor"]["due_at_ms"], due)
        self.assertIn("rflow run --target lite", err)
        code, text, err = self.cli("sensors", "show", "inbox.watch", *where)
        [request] = json.loads(text)["requests"]
        self.assertEqual((request["key"], request["context"]["manual"]["actor"]),
                         ("eval-1", "ops"))
        # In flight, paused: refused.
        code, _text, err = self.cli(*manual)
        self.assertEqual(code, 2)
        self.assertIn("SENSOR_REFUSED", err)
        self.cli("sensors", "pause", "inbox.idle", *where)
        code, _text, err = self.cli("sensors", "evaluate", "inbox.idle", *where)
        self.assertEqual(code, 2)
        self.assertIn("SENSOR_REFUSED", err)
        # --cursor is only for a dry run; a dry run records no actor.
        self.assertEqual(self.cli(*manual, "--cursor", "1")[0], 2)
        self.assertEqual(self.cli("sensors", "evaluate", "inbox.watch", "--dry-run",
                                  "--actor", "ops", *where)[0], 2)
        self.assertEqual(self.cli("sensors", "evaluate", "inbox.watch",
                                  "--project", str(project))[0], 2)


if __name__ == "__main__":
    unittest.main()
