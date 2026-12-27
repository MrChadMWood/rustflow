"""Automatic backfill in the project file (AU-10).

Parsing: a flow's ``backfill:`` block with its required lookback, defaults
and bounds, task opt-out with ``tasks.TASK.backfill: false`` only, and the
derived ``SCHEDULE.fill`` policies of the desired-state frame (kept out of
the flow's own values). A SQLite target is planned and applied: the policy
is shown with its schedule, not listed as a trigger, and removing the block
retires it. Every case uses a built ``flow-local`` (``RUSTFLOW_LOCAL_ENGINE``
or the current debug build). The installed journey on both backends is
``tests/installed/engine_backfill_policy.py``.
"""

import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from rflow import _local_cli, _project
from local_plan_check import use_engine

_FLOW = ("from rflow.local import task\n@task()\ndef a(): return 1\n"
         "@task(after=['a'])\ndef b(): return 2\n")
_SCHEDULE = "schedules:\n  nightly:\n    flow: load\n    every: 1d\n"


def _project_dir(test, body):
    directory = Path(test.enterContext(tempfile.TemporaryDirectory()))
    (directory / "flows").mkdir()
    (directory / "flows" / "load.py").write_text(_FLOW, encoding="utf-8")
    (directory / "rflow_project.yml").write_text(
        "version: 1\nname: team\ntargets:\n  lite:\n    backend: {sqlite: lite.db}\n" + body,
        encoding="utf-8")
    return directory


def _settings(block):
    return "flows:\n  settings:\n    load:\n" + "".join(f"      {line}\n" for line in block)


class Parsing(unittest.TestCase):
    def setUp(self):
        use_engine(self)

    def load(self, body):
        return _project.load(_project_dir(self, body))

    def test_a_block_derives_one_policy_per_schedule_with_defaults(self):
        document = self.load(_SCHEDULE + _settings([
            "backfill:", "  lookback: 30d", "tasks:", "  b: {backfill: false}"]))
        block = document["settings"]["flows"]["settings"]["load"]["backfill"]
        self.assertEqual({field: block[field]["value"] for field in block},
                         {"lookback": "30d", "max-active": 4, "max-members": 256,
                          "order": "any", "on-failure": "wait", "exclude": ["b"]})
        self.assertEqual(block["lookback"]["origin"], "explicit")
        frame = _project._automations(document["settings"])
        self.assertEqual([(entry["kind"], entry["name"], entry["flow"]) for entry in frame],
                         [("schedule", "nightly", "load"), ("condition", "nightly.fill", "load")])
        values = {entry["path"]: entry["value"] for entry in frame[1]["values"]}
        self.assertEqual(values["policy"], "backfill")
        self.assertEqual(values["schedule"], "nightly")
        self.assertEqual(values["exclude"], ["b"])

    def test_without_a_block_there_is_no_policy(self):
        document = self.load(_SCHEDULE)
        frame = _project._automations(document["settings"])
        self.assertEqual([entry["name"] for entry in frame], ["nightly"])

    def test_a_fixed_date_or_instant_is_a_lookback(self):
        for lookback in ("'2026-11-01'", "'2026-11-01T00:00:00Z'", "12h"):
            with self.subTest(lookback=lookback):
                document = self.load(_SCHEDULE + _settings(["backfill:",
                                                            f"  lookback: {lookback}"]))
                block = document["settings"]["flows"]["settings"]["load"]["backfill"]
                self.assertEqual(block["lookback"]["value"], lookback.strip("'"))

    def test_invalid_blocks_are_refused_with_their_line(self):
        cases = {
            ("backfill: {}",): "lookback is required",
            ("backfill: {lookback: forever}",): "lookback must be",
            ("backfill: {lookback: soon}",): "lookback must be",
            ("backfill: {lookback: 30d, max-active: 0}",): "positive integer",
            ("backfill: {lookback: 30d, max-active: 257}",): "at most 256",
            ("backfill: {lookback: 30d, max-members: 5000}",): "at most 4096",
            ("backfill: {lookback: 30d, order: random}",): "any, sequential",
            ("backfill: {lookback: 30d, reprocess: failed}",): "reprocess",
            ("backfill: {lookback: 30d}", "tasks: {b: {backfill: true}}"): "accepts only false",
            ("tasks: {b: {backfill: false}}",): "applies only with",
            ("backfill: {lookback: 30d}", "tasks: {z: {backfill: false}}"): "names no task",
            ("backfill: {lookback: 30d}", "tasks: {a: {backfill: false}, b: {backfill: false}}"):
                "every task opts out",
        }
        for block, message in cases.items():
            with self.subTest(block=block):
                with self.assertRaisesRegex(_project.ProjectError, message) as caught:
                    self.load(_SCHEDULE + _settings(block))
                self.assertIn("rflow_project.yml:", str(caught.exception))
        long_name = "s" * 42
        with self.assertRaisesRegex(_project.ProjectError, "at most 41"):
            self.load(f"schedules:\n  {long_name}:\n    flow: load\n    every: 1d\n"
                      + _settings(["backfill: {lookback: 30d}"]))


class SqliteBackfillPolicy(unittest.TestCase):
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

    def test_plan_apply_show_and_retire(self):
        project = _project_dir(self, _SCHEDULE + _settings([
            "backfill:", "  lookback: 7d", "tasks:", "  b: {backfill: false}"]))
        config = project / "rflow_project.yml"
        where = ("--target", "lite", "--project", str(project))
        self.assertEqual(self.cli("deploy", "init", *where)[0], 0)
        plan = project / "plan.json"
        code, text, err = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertEqual(code, 0, err)
        self.assertIn("create condition nightly.fill", text + err)
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0)
        code, text, err = self.cli("schedules", "show", "nightly", *where)
        self.assertEqual(code, 0, err)
        shown = json.loads(text)["backfill"]
        self.assertEqual((shown["policy"]["name"], shown["policy"]["kind"]),
                         ("nightly.fill", "condition"))
        self.assertEqual((shown["through"], shown["open"], shown["started"]), (None, None, 0))
        # A policy is not a trigger.
        code, text, err = self.cli("triggers", "list", *where)
        self.assertEqual(code, 0, err)
        self.assertEqual(json.loads(text)["triggers"], [])
        self.assertEqual(self.cli("triggers", "show", "nightly.fill", *where)[0], 2)
        self.assertEqual(self.cli("triggers", "pause", "nightly.fill", *where)[0], 2)
        # The flow's values do not carry the block: changing it plans only
        # the policy.
        config.write_text(config.read_text().replace("lookback: 7d", "lookback: 14d"))
        code, text, err = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertEqual(code, 0, err)
        self.assertIn("update condition nightly.fill", text + err)
        self.assertNotIn("flow load", text + err)
        # Removing the block retires the policy.
        config.write_text(config.read_text().split("flows:")[0])
        code, text, err = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertEqual(code, 0, err)
        self.assertIn("retire condition nightly.fill", text + err)
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0)
        code, text, _ = self.cli("schedules", "show", "nightly", *where)
        self.assertEqual(json.loads(text)["backfill"]["policy"]["state"], "retired")


if __name__ == "__main__":
    unittest.main()
