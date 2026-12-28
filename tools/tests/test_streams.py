"""`rflow streams` and `rflow run --schedule S --tick T` on a SQLite target.

An ordered flow run at one tick of its (paused) schedule waits for the
position before, which nobody requested; `rflow streams` lists and shows
the wait with its next step, a pass lets the run through, `inspect --attempts`
reads the retained decision, and refusals keep their codes. The Python
SDK reads the same. Every case uses a built ``flow-local``
(``RUSTFLOW_LOCAL_ENGINE`` or the current debug build). The engine's rules
are the conformance module ``flow-engine/src/conformance/streams.rs``.
"""

import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from rflow import _local_cli, local
from local_plan_check import use_engine
from test_project_schedules import _project_dir
from wall_clock_profile import wall_clock_incidental

_ORDERED = "from rflow.local import task\n@task(order=True)\ndef a(): return 1\n"
_SCHEDULE = ("schedules:\n  nightly:\n    flow: orders\n    cron: '0 0 * * *'\n"
             "    start: '2026-12-01T00:00:00Z'\n    paused: true\n")


def _lines(text):
    return [json.loads(line) for line in text.splitlines() if line.strip()]


@wall_clock_incidental
class Streams(unittest.TestCase):
    def setUp(self):
        use_engine(self)
        self.out = Path(self.enterContext(tempfile.TemporaryDirectory())) / "stdout"

    def cli(self, *args):
        """Exit code, stdout and stderr, the native child's own included."""
        err = io.StringIO()
        native = self.out.with_name("stderr")
        with (self.out.open("w+") as out, native.open("w+") as child, patch("sys.stdout", out),
              contextlib.redirect_stderr(err)):
            saved = os.dup(1), os.dup(2)
            os.dup2(out.fileno(), 1)
            os.dup2(child.fileno(), 2)
            try:
                code = _local_cli.main(list(args))
            finally:
                os.dup2(saved[0], 1)
                os.dup2(saved[1], 2)
                os.close(saved[0])
                os.close(saved[1])
        return code, self.out.read_text(), err.getvalue() + native.read_text()

    def project(self):
        project = _project_dir(self, _SCHEDULE)
        (project / "flows" / "orders.py").write_text(_ORDERED, encoding="utf-8")
        self.where = ("--target", "lite", "--project", str(project))
        self.project_dir = project
        code, _, err = self.cli("run", *self.where, "--apply")
        self.assertEqual(code, 0, err)
        return project

    def invocations(self, run):
        code, text, err = self.cli("inspect", "--run-id", run, "--attempts", *self.where)
        self.assertEqual(code, 0, err)
        return json.loads(text)["invocations"]

    def test_a_tick_run_waits_until_its_gap_is_passed(self):
        self.project()
        where = self.where
        code, text, err = self.cli("run", *where, "orders", "--schedule", "nightly",
                                   "--tick", "2026-12-02T00:00:00Z", "--run-id", "day2")
        self.assertEqual(code, 0, err)
        self.assertEqual(_lines(text)[0]["tasks"]["a"]["state"], "ready")
        [ordered] = self.invocations("day2")
        [unit] = ordered["order"]
        stream = unit["stream"]
        self.assertEqual(unit["position"], "20261202T000000Z")
        self.assertEqual(ordered["gate_decisions"], [])

        code, text, err = self.cli("streams", "list", "--waiting", *where)
        self.assertEqual(code, 0, err)
        [listed] = json.loads(text)["streams"]
        self.assertEqual((listed["name"], listed["start"], listed["live"], listed["ready"]),
                         (stream, "20261201T000000Z", 1, 1))
        code, text, err = self.cli("streams", "show", stream, *where)
        self.assertEqual(code, 0, err)
        [unit] = json.loads(text)["units"]
        [occupant] = unit["occupants"]
        self.assertEqual((occupant["run"], occupant["gate"]["reason"]), ("day2", "missing"))
        self.assertIn(f"rflow streams pass {stream} 20261201T000000Z", occupant["next"])

        code, text, err = self.cli("streams", "pass", stream, "2026-12-01T00:00:00Z",
                                   "--actor", "ops", "--reason", "no data that day", *where)
        self.assertEqual(code, 0, err)
        marked = json.loads(text)
        self.assertEqual((marked["replayed"], marked["unit"]["facts"]), (False, ["passed"]))
        code, _, err = self.cli("streams", "pass", stream, "20261201T000000Z",
                                "--actor", "ops", "--reason", "another", *where)
        self.assertEqual(code, 2)
        self.assertIn("ORDER_UNIT_PASSED", err)

        code, _, err = self.cli("run", *where)
        self.assertEqual(code, 0, err)
        [task] = self.invocations("day2")
        self.assertEqual(task["state"], "succeeded")
        [decided] = task["gate_decisions"]
        self.assertEqual(decided["kind"], "admitted")
        self.assertEqual(decided["gates"]["facts"], ["passed"])

        # The SDK reads the same.
        project = str(self.project_dir)
        self.assertEqual([s["name"] for s in local.streams("lite", project=project)["streams"]],
                         [stream])
        shown = local.stream(stream, "lite", project=project)
        self.assertEqual([m["action"] for m in shown["marks"]], ["pass"])
        self.assertEqual(local.decisions("day2", "lite", project=project)["a"]["gate_decisions"],
                         [decided])
        again = local.pass_unit(stream, "20261201T000000Z", actor="ops",
                                reason="no data that day", target="lite", project=project)
        self.assertTrue(again["replayed"])
        moved = local.set_stream_start(stream, "2026-12-03T00:00:00Z", actor="ops",
                                       reason="x", target="lite", project=project)
        self.assertEqual(moved["stream"]["start"], "20261203T000000Z")
        local.set_stream_start(stream, "2026-12-01T00:00:00Z", actor="ops", reason="y",
                               target="lite", project=project)
        with self.assertRaisesRegex(local.LocalCommandError, "ORDER_MARK_SUPERSEDED"):
            local.set_stream_start(stream, "2026-12-03T00:00:00Z", actor="ops", reason="x",
                                   target="lite", project=project)

    def test_refusals_keep_their_codes(self):
        self.project()
        where = self.where
        for args, code_text in (
            (("--schedule", "nightly", "--tick", "2026-12-02T00:30:00Z"), "SCHEDULE_NOT_A_TICK"),
            (("--schedule", "absent", "--tick", "2026-12-02T00:00:00Z"), "SCHEDULE_NOT_FOUND"),
            (("--schedule", "nightly", "--tick", "tomorrow"), "SCHEDULE_NOT_A_TICK"),
        ):
            with self.subTest(args=args):
                code, _, err = self.cli("run", *where, "orders", *args)
                self.assertEqual(code, 2)
                self.assertIn(code_text, err)
        with self.assertRaises(SystemExit) as usage:
            self.cli("run", *where, "orders", "--schedule", "nightly")
        self.assertEqual(usage.exception.code, 2)
        code, _, err = self.cli("streams", "show", "absent", *where)
        self.assertEqual(code, 2)
        self.assertIn("ORDER_STREAM_UNKNOWN", err)
        code, _, err = self.cli("streams", "pass", "absent", "20261201T000000Z",
                                "--actor", "ops", "--reason", "x", *where)
        self.assertEqual(code, 2)
        self.assertIn("ORDER_STREAM_UNKNOWN", err)
        code, _, err = self.cli("streams", "start", "task:orders.a", "--at", "20261201T000000Z",
                                "--actor", "evaluator:x", "--reason", "x", *where)
        self.assertEqual(code, 2)
        self.assertIn("RESOLUTION_ACTOR_RESERVED", err)
        code, _, err = self.cli("streams", "pass", "task:orders.a", *where)
        self.assertEqual(code, 2)


if __name__ == "__main__":
    unittest.main()
