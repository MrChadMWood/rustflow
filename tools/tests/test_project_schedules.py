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

    def test_evaluations_keep_last_accepts_zero_for_ended_automations(self):
        # keep-last 0 lets an ended automation's evaluations, and then the
        # automation, go (R32-AU08-5); a live one still keeps its latest.
        retention = "retention:\n  automation:\n    evaluations: {keep-last: %s}\n"
        document = self.load(retention % "0")
        leaf = document["settings"]["retention"]["automation"]["evaluations"]["keep-last"]
        self.assertEqual((leaf["value"], leaf["origin"]), (0, "explicit"))
        for value in ("-1", "1.5", "many"):
            with self.subTest(value=value):
                with self.assertRaisesRegex(_project.ProjectError,
                                            "rflow_project.yml:.*non-negative integer"):
                    self.load(retention % value)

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

    def test_partitions_is_a_rule_or_a_rule_per_domain(self):
        document = self.load("schedules:\n  a:\n    flow: orders\n    every: 1h\n"
                             "    partitions: previous\n  b:\n    flow: orders\n"
                             "    every: 1h\n    partitions: {last: 3}\n  c:\n"
                             "    flow: orders\n    every: 1h\n"
                             "    partitions: {hourly: {offset: -2}, regions: all}\n"
                             "  d:\n    flow: orders\n    every: 1h\n")
        schedules = document["settings"]["schedules"]
        self.assertEqual(schedules["a"]["partitions"]["value"], "previous")
        self.assertEqual(schedules["b"]["partitions"]["value"], {"last": 3})
        self.assertEqual(schedules["c"]["partitions"]["value"],
                         {"hourly": {"offset": -2}, "regions": "all"})
        self.assertNotIn("partitions", schedules["d"])

    def test_invalid_schedules_are_refused_with_their_line(self):
        cases = {
            "flow: orders\n    cron: '0 2 * *'": "AUTOMATION_CRON: a cron expression has five",
            "flow: orders\n    cron: '0 24 * * *'": "AUTOMATION_CRON: the hour field",
            "flow: orders\n    cron: '@daily'": "AUTOMATION_CRON",
            "flow: orders\n    cron: '*/0 * * * *'": "minute step",
            "flow: orders\n    cron: '0 2 * * MON'": "day-of-week field",
            # Past the SDK pre-check; the engine's parser refuses it.
            "flow: orders\n    cron: '0 0 30 2 *'": "AUTOMATION_CRON: .*never match a date",
            "flow: orders\n    cron: '5-1 * * * *'": "AUTOMATION_CRON: the minute field",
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
            "flow: orders\n    every: 1h\n    partitions: yesterday":
                "SCHEDULE_PARTITION_INVALID",
            "flow: orders\n    every: 1h\n    partitions: {last: 0}": "last is an integer",
            "flow: orders\n    every: 1h\n    partitions: {offset: 1}": "offset is an integer",
            "flow: orders\n    every: 1h\n    partitions: {daily: {hourly: previous}}":
                "SCHEDULE_PARTITION_INVALID",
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
        self.assertEqual(utc["calendar"]["end_utc"], end, "the end follows the current period")
        early = _project._automations(self.load(
            "schedules:\n  old:\n    flow: orders\n    cron: '0 0 * * *'\n"
            "    start: '2009-06-01T00:00:00Z'\n")["settings"])[0]["calendar"]
        self.assertEqual((early["start_utc"], early["end_utc"]), (_utc(2005), end))
        with self.assertRaisesRegex(_project.ProjectError,
                                    r"rflow_project.yml:\d+: schedules.old.start must not be "
                                    "before 1970"):
            _project._automations(self.load(
                "schedules:\n  old:\n    flow: orders\n    cron: '0 0 * * *'\n"
                "    start: '1960-01-01T00:00:00Z'\n")["settings"])
        cron = next(entry for entry in nightly["values"] if entry["path"] == "cron")
        self.assertEqual((cron["value"], cron["origin"]), ("0 2 * * *", "explicit"))
        self.assertTrue(cron["source"].endswith("rflow_project.yml:9"))

    def test_an_unquoted_instant_names_its_key_and_the_quoted_form(self):
        with self.assertRaises(_project.ProjectError) as caught:
            self.load("schedules:\n  nightly:\n    flow: orders\n    every: 1h\n"
                      "    start: 2009-06-01T00:00:00Z  # history\n")
        self.assertEqual(
            str(caught.exception),
            'rflow_project.yml:10: YAML_AMBIGUOUS_SCALAR: start: 2009-06-01T00:00:00Z reads '
            'as a date in YAML; quote it as start: "2009-06-01T00:00:00Z"')
        with self.assertRaises(_project.ProjectError) as caught:
            self.load("schedules:\n  nightly: {flow: orders, every: 1h, paused: yes}\n")
        self.assertEqual(
            str(caught.exception),
            'rflow_project.yml:7: YAML_AMBIGUOUS_SCALAR: paused: yes reads as a boolean in '
            'YAML; quote it as paused: "yes"')


def _utc(year):
    import calendar
    return calendar.timegm((year, 1, 1, 0, 0, 0))


class Horizon(unittest.TestCase):
    """The pinned calendar horizon at a fixed current year (W7, F10): an
    early ``start`` widens it backwards only, so the current period and ten
    years after it are always inside; a start before 1970 is refused."""

    def horizon(self, start, year=2026):
        return _project._horizon(start, "rflow_project.yml:9: AUTOMATION_START: schedule s", year)

    def test_no_start_pins_the_current_period_and_fifteen_years(self):
        self.assertEqual(self.horizon(None), (_utc(2025), _utc(2040)))
        self.assertEqual(self.horizon(None, year=2030), (_utc(2030), _utc(2045)))

    def test_an_early_start_reaches_back_and_keeps_now_inside(self):
        import time
        self.assertEqual(self.horizon("2009-06-01T00:00:00Z"), (_utc(2005), _utc(2040)))
        self.assertEqual(self.horizon("2024-01-01T00:00:00Z"), (_utc(2020), _utc(2040)))
        self.assertEqual(self.horizon("1970-01-01T00:00:00Z"), (_utc(1970), _utc(2040)))
        start, end = _project._horizon("2009-06-01T00:00:00Z", "x")
        self.assertTrue(start <= time.time() < end - 10 * 365 * 86400)

    def test_a_current_or_future_start_does_not_move_it(self):
        self.assertEqual(self.horizon("2026-12-31T00:00:00Z"), (_utc(2025), _utc(2040)))
        self.assertEqual(self.horizon("2033-01-01T00:00:00Z"), (_utc(2025), _utc(2040)))

    def test_a_start_before_1970_is_refused(self):
        with self.assertRaisesRegex(
                _project.ProjectError,
                r"^rflow_project.yml:9: AUTOMATION_START: schedule s: start "
                r"1969-12-31T00:00:00Z is before 1970"):
            self.horizon("1969-12-31T00:00:00Z")


class SqliteSchedules(unittest.TestCase):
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
        code, _, err = self.cli("schedules", "show", "absent", *where)
        self.assertEqual(code, 2)
        self.assertIn("SCHEDULE_NOT_FOUND", err)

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
        # The held run fails the job with RUN_BLOCKED (exit 4).
        self.assertEqual(code, 4, err)
        self.assertIn("RUN_BLOCKED: run r1 is blocked", err)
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

    def test_operations_drift_next_ticks_and_a_missing_deployment(self):
        body = ("schedules:\n  nightly:\n    flow: orders\n    cron: '30 2 * * *'\n"
                "    timezone: UTC\n    paused: false\n")
        project = _project_dir(self, body)
        where = ("--target", "lite", "--project", str(project))
        # Without --target, --backend or --profile: a checked error, not usage.
        for command in (("schedules", "list"), ("retention", "explain")):
            with self.subTest(command=command):
                code, _, err = self.cli(*command)
                self.assertEqual(code, 2)
                self.assertIn("DEPLOYMENT_REQUIRED", err)
        code, text, err = self.cli("project", "show", "--project", str(project), "--next", "2")
        self.assertEqual(code, 0, err)
        self.assertIn("next ticks (UTC, then the schedule's timezone):", text)
        code, text, err = self.cli("project", "show", "--project", str(project), "--json")
        ticks = json.loads(text)["next_ticks"]["nightly"]["ticks"]
        self.assertEqual(len(ticks), 3)
        self.assertTrue(all(t["at"].endswith("T02:30:00Z") and t["rule"] == "exact"
                            for t in ticks))
        self.assertEqual(self.cli("deploy", "init", *where)[0], 0)
        plan = project / "plan.json"
        self.assertEqual(self.cli("project", "plan", *where, "--out", str(plan))[0], 0)
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0)

        code, text, err = self.cli("schedules", "pause", "nightly", *where)
        self.assertEqual(code, 0, err)
        paused = json.loads(text)
        self.assertEqual((paused["changed"], paused["schedule"]["state"],
                          paused["schedule"]["due_at_ms"]), (True, "paused", None))
        self.assertFalse(json.loads(self.cli("schedules", "pause", "nightly", *where)[1])
                         ["changed"])
        # The project sets paused: false, so the pause is drift; run --target
        # still runs, and apply restores the project's state.
        code, text, err = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertEqual(code, 0, err)
        self.assertIn("drifted schedule nightly (an operator left it paused; the project "
                      "sets active)", text + err)
        code, _, err = self.cli("run", *where, "orders")
        self.assertEqual(code, 0, err)
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0)
        code, text, _ = self.cli("schedules", "show", "nightly", *where, "--next", "3")
        shown = json.loads(text)
        self.assertEqual(shown["schedule"]["state"], "active")
        first = shown["next_ticks"][0]
        self.assertEqual(len(shown["next_ticks"]), 3)

        # Skip the next tick: marked among the next ticks; again replays.
        skip = ("schedules", "skip", "nightly", *where, "--at", first["at"], "--reason", "freeze")
        code, text, err = self.cli(*skip)
        self.assertEqual(code, 0, err)
        skipped = json.loads(text)
        self.assertEqual((skipped["replayed"], skipped["request"]["state"],
                          skipped["request"]["reason"],
                          skipped["request"]["context"]["skip"]["reason"]),
                         (False, "skipped", "operator", "freeze"))
        self.assertTrue(json.loads(self.cli(*skip)[1])["replayed"])
        code, text, _ = self.cli("schedules", "show", "nightly", *where, "--next", "2")
        shown = json.loads(text)
        self.assertEqual(shown["next_ticks"][0].get("skipped"), "operator")
        self.assertEqual([r["key"] for r in shown["skipped_ahead"]], [first["key"]])
        refusals = [
            (("--at", first["at"].replace(":30:", ":31:"), "--reason", "x"),
             "SCHEDULE_NOT_A_TICK"),
            (("--at", "tomorrow", "--reason", "x"), "SCHEDULE_NOT_A_TICK"),
            (("--at", first["at"]), "SCHEDULE_SKIP"),
            (("--reason", "x"), "SCHEDULE_SKIP"),
        ]
        for extra, message in refusals:
            with self.subTest(extra=extra):
                code, _, err = self.cli("schedules", "skip", "nightly", *where, *extra)
                self.assertEqual(code, 2)
                self.assertIn(message, err)
        code, _, err = self.cli("schedules", "resume", "absent", *where)
        self.assertEqual(code, 2)
        self.assertIn("SCHEDULE_NOT_FOUND", err)


if __name__ == "__main__":
    unittest.main()
