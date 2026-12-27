"""`schedules:` in the project file (PC-11, AU-04).

Parsing (the native YAML reader, then the SDK): fields and defaults, the cron
and catchup rules, unknown keys, and the desired-state frame (timezone data
and horizon). Every case uses a built ``flow-local`` (``RUSTFLOW_LOCAL_ENGINE`` or
the current debug build). A SQLite target is planned and applied, its schedules
listed and shown, and `rflow run --target` refuses an unapplied schedule
change. The installed journey on both backends is
``tests/installed/project_schedules.py``.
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
import local_plan_check
from local_plan_check import use_engine

_FLOW = "from rflow.local import task\n@task()\ndef a(): return 1\n"


def _project_dir(test, body, flows=("orders",)):
    directory = Path(test.enterContext(tempfile.TemporaryDirectory()))
    (directory / "flows").mkdir()
    for flow in flows:
        (directory / "flows" / f"{flow}.py").write_text(_FLOW, encoding="utf-8")
    (directory / "rflow_project.yml").write_text(
        "version: 1\nname: team\ntargets:\n  lite:\n    backend: {sqlite: lite.db}\n" + body,
        encoding="utf-8")
    return directory


class Parsing(unittest.TestCase):
    def setUp(self):
        use_engine(self)

    def load(self, body, flows=("orders",)):
        return _project.load(_project_dir(self, body, flows))

    def test_fields_resolve_with_defaults_and_sources(self):
        document = self.load("schedules:\n  nightly:\n    flow: orders\n"
                             "    cron: '0  2 * * *'\n    timezone: America/New_York\n")
        nightly = document["settings"]["schedules"]["nightly"]
        self.assertEqual(nightly["cron"]["value"], "0 2 * * *")
        self.assertEqual((nightly["timezone"]["value"], nightly["timezone"]["origin"]),
                         ("America/New_York", "explicit"))
        self.assertTrue(nightly["flow"]["source"].endswith("rflow_project.yml:8"))
        self.assertEqual(
            {k: v["value"] for k, v in nightly["catchup"].items()},
            {"mode": "latest", "order": "any", "on-failure": "wait", "batch": None})
        self.assertEqual((nightly["max-backlog"]["value"], nightly["paused"]["value"],
                          nightly["protect"]["value"]), (16, None, False))
        self.assertNotIn("every", nightly)
        self.assertEqual(document["settings"]["schedules"]["on-missing"]["value"], "retire")

    def test_catchup_is_a_mode_or_a_mapping(self):
        document = self.load("schedules:\n  on-missing: warn\n  a:\n    flow: orders\n"
                             "    every: 15m\n    catchup: none\n  b:\n    flow: orders\n"
                             "    every: 1h\n    catchup: {mode: all, order: sequential, "
                             "on-failure: skip, batch: 4}\n")
        schedules = document["settings"]["schedules"]
        self.assertEqual(schedules["on-missing"]["value"], "warn")
        self.assertEqual(schedules["a"]["catchup"]["mode"]["value"], "none")
        self.assertEqual(schedules["b"]["catchup"]["batch"]["value"], 4)
        self.assertEqual(schedules["b"]["timezone"]["value"], "UTC")

    def test_invalid_schedules_are_refused_with_their_line(self):
        cases = {
            "flow: orders\n    cron: '0 2 * *'": "AUTOMATION_CRON: a cron expression has five",
            "flow: orders\n    cron: '0 24 * * *'": "AUTOMATION_CRON: the hour field",
            "flow: orders\n    cron: '@daily'": "AUTOMATION_CRON",
            "flow: orders\n    cron: '*/0 * * * *'": "minute step",
            "flow: orders\n    cron: '0 2 * * MON'": "day-of-week field",
            "flow: orders": "exactly one of cron and every",
            "flow: orders\n    cron: '0 2 * * *'\n    every: 1h": "exactly one",
            "cron: '0 2 * * *'": "needs flow",
            "flow: load\n    every: 1h": "AUTOMATION_TARGET_MISSING",
            "flow: orders\n    every: 30s": "at least 60s",
            "flow: orders\n    every: 1h\n    timezone: Europe/Berlin": "applies only to cron",
            "flow: orders\n    cron: '0 2 * * *'\n    timezone: ../etc": "AUTOMATION_TIMEZONE",
            "flow: orders\n    every: 1h\n    catchup: some": "catchup",
            "flow: orders\n    every: 1h\n    catchup: {order: sequential}": "only with mode all",
            "flow: orders\n    every: 1h\n    catchup: {mode: all, on-failure: skip}":
                "only with order sequential",
            "flow: orders\n    every: 1h\n    start: '2027-02-30T00:00:00Z'": "not a valid date",
            "flow: orders\n    every: 1h\n    start: '2027-01-01'": "UTC instant",
            "flow: orders\n    every: 1h\n    when: {asset: x}": "when",
            "flow: orders\n    every: 1h\n    backfill: {}": "backfill",
            "flow: orders\n    every: 1h\n    max-backlog: 0": "max-backlog",
        }
        for body, message in cases.items():
            with self.subTest(body=body):
                with self.assertRaisesRegex(_project.ProjectError, message) as caught:
                    self.load(f"schedules:\n  nightly:\n    {body}\n")
                self.assertIn("rflow_project.yml:", str(caught.exception))
        with self.assertRaisesRegex(_project.ProjectError, "not a valid name"):
            self.load("schedules:\n  9am:\n    flow: orders\n    every: 1h\n")
        with self.assertRaisesRegex(_project.ProjectError, "on-missing"):
            self.load("schedules:\n  on-missing: ignore\n")
        # Conditions are triggers (`triggers:`), not schedules.
        self.assertEqual(self.load("triggers: {}\n")["settings"]["triggers"], {})

    def test_the_frame_carries_timezone_data_and_a_five_year_horizon(self):
        document = self.load("schedules:\n  nightly:\n    flow: orders\n    cron: '0 2 * * *'\n"
                             "    timezone: America/New_York\n  utc:\n    flow: orders\n"
                             "    every: 1h\n    start: '2021-06-01T00:00:00Z'\n")
        frame = _project._automations(document["settings"])
        self.assertEqual([entry["name"] for entry in frame], ["nightly", "utc"])
        nightly, utc = frame
        self.assertEqual((nightly["kind"], nightly["flow"]), ("schedule", "orders"))
        start, end = nightly["calendar"]["start_utc"], nightly["calendar"]["end_utc"]
        self.assertEqual((end - start) // 86400 // 365, 15)
        self.assertEqual(utc["calendar"]["start_utc"], 1577836800, "2020, start's period")
        self.assertIsNone(utc["calendar"]["tzif"])
        if _project._tzif("America/New_York") is not None:
            self.assertIsNotNone(nightly["calendar"]["tzif"])
        cron = next(entry for entry in nightly["values"] if entry["path"] == "cron")
        self.assertEqual((cron["value"], cron["origin"]), ("0 2 * * *", "explicit"))
        self.assertTrue(cron["source"].endswith("rflow_project.yml:9"))


class SqliteSchedules(unittest.TestCase):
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

    def test_plan_apply_list_show_and_run_refusal(self):
        body = ("schedules:\n  nightly:\n    flow: orders\n    cron: '0 2 * * *'\n"
                "  guarded:\n    flow: orders\n    every: 1h\n    protect: true\n")
        project = _project_dir(self, body)
        config = project / "rflow_project.yml"
        where = ("--target", "lite", "--project", str(project))
        self.assertEqual(self.cli("deploy", "init", *where)[0], 0)
        plan = project / "plan.json"
        code, text, err = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertEqual(code, 0, err)
        self.assertIn("create schedule nightly", text + err)
        code, _, err = self.cli("project", "apply", str(plan), *where)
        self.assertEqual(code, 0, err)
        code, text, err = self.cli("schedules", "list", *where)
        self.assertEqual(code, 0, err)
        listed = json.loads(text)["schedules"]
        self.assertEqual([(s["name"], s["state"], s["flow"]) for s in listed],
                         [("guarded", "active", "orders"), ("nightly", "active", "orders")])
        code, text, err = self.cli("schedules", "show", "nightly", *where)
        self.assertEqual(code, 0, err)
        shown = json.loads(text)
        self.assertEqual(shown["schedule"]["managed_by"], "project:team")
        self.assertEqual(shown["requests"], [])
        # The native child reports SCHEDULE_NOT_FOUND on its own stderr.
        self.assertEqual(self.cli("schedules", "show", "absent", *where)[0], 2)

        # A changed schedule is an unapplied project; --apply applies it.
        config.write_text(config.read_text().replace("'0 2 * * *'", "'0 3 * * *'"))
        code, _, err = self.cli("run", *where, "orders")
        self.assertEqual(code, 2)
        self.assertIn("PROJECT_NOT_APPLIED", err)
        self.assertIn("update schedule nightly", err)
        code, _, err = self.cli("run", *where, "orders", "--apply")
        self.assertEqual(code, 0, err)
        self.assertIn("applied update schedule nightly", err)
        # A removed schedule is retired by a plan, never by --apply; a
        # protected one fails the plan.
        config.write_text(config.read_text().split("  nightly:")[0]
                          + "  guarded:\n    flow: orders\n    every: 1h\n    protect: true\n")
        code, _, err = self.cli("run", *where, "orders", "--apply")
        self.assertEqual(code, 2)
        self.assertIn("the plan retires schedule nightly", err)
        code, text, err = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertEqual(code, 0, err)
        self.assertIn("retire schedule nightly", text + err)
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0)
        code, text, _ = self.cli("schedules", "show", "nightly", *where)
        self.assertEqual(json.loads(text)["schedule"]["state"], "retired")
        config.write_text(config.read_text().split("schedules:")[0] + "schedules: {}\n")
        code, _, err = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertEqual(code, 2)
        self.assertIn("AUTOMATION_PROTECTED", err)

    def test_a_held_run_is_named_where_the_schedule_is_read(self):
        project = _project_dir(self, "flows:\n  settings:\n    orders:\n"
                                     "      max-active-runs: 1\n      on-limit: skip\n"
                               "schedules:\n  nightly:\n    flow: orders\n"
                               "    cron: '0 2 * * *'\n")
        # The body cancels its own run while it runs: the cancel holds it.
        (project / "flows" / "orders.py").write_text("""\
import json, os
from pathlib import Path
from rflow import local
from rflow.local import task
@task()
def a():
    local._NATIVE = Path(os.environ["RFLOW_TEST_ENGINE"])
    answer = local.cancel_run(os.environ["RFLOW_TEST_DB"], run_id="r1")
    Path(os.environ["RFLOW_TEST_ANSWER"]).write_text(json.dumps(answer))
    return 1
""", encoding="utf-8")
        where = ("--target", "lite", "--project", str(project))
        answer = project / "answer.json"
        with patch.dict(os.environ, {"RFLOW_TEST_ENGINE": str(local_plan_check.engine()),
                                     "RFLOW_TEST_DB": str(project / "lite.db"),
                                     "RFLOW_TEST_ANSWER": str(answer)}):
            code, _, err = self.cli("run", *where, "orders", "--apply", "--run-id", "r1")
        self.assertEqual(code, 0, err)
        cancelled = json.loads(answer.read_text())
        self.assertEqual(cancelled["outcome"], "unresolved")
        self.assertIn("rflow recovery resolve", cancelled["next"])
        self.assertIn("max-active-runs", cancelled["next"])
        code, text, err = self.cli("schedules", "list", *where)
        self.assertEqual(code, 0, err)
        [listed] = json.loads(text)["schedules"]
        self.assertEqual(listed["flow_runs"], {"unfinished": 1, "open_holds": 1})
        self.assertIn("rflow recovery list", listed["attention"])
        code, text, err = self.cli("schedules", "show", "nightly", *where)
        self.assertEqual(code, 0, err)
        shown = json.loads(text)["schedule"]
        self.assertEqual(shown["flow_runs"], {"unfinished": 1, "open_holds": 1})
        self.assertIn("rflow recovery resolve", shown["attention"])
        code, text, err = self.cli("recovery", "list", *where)
        self.assertEqual(code, 0, err)
        self.assertIn("r1", text)


if __name__ == "__main__":
    unittest.main()
