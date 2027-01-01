"""The SDK side of native plan admission: report validation, source-line
rendering, `rflow ... --check` and native limits."""

import contextlib
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from rflow import _local_cli, local
from engine_standin import watched_through_run

_WATCHED = watched_through_run()


def setUpModule():
    _WATCHED.start()


def tearDownModule():
    _WATCHED.stop()


SOURCE = """\
from rflow.local import task

@task
def root():
    return 1

@task(
    after=["root"],
    trigger_rule="all_done",
)
def join():
    return None
"""
REFUSED = {
    "version": 1, "ok": False,
    "diagnostics": [
        {"code": "TRIGGER_RULE_REQUEST_SCOPE", "task": "join", "path": "/tasks/1/trigger_rule",
         "message": "all_done needs an unconfigured scalar run", "hint": "remove the trigger rule"},
        {"code": "PLAN_EMPTY", "path": "/tasks", "message": "no tasks", "hint": "declare a task"},
    ],
}


def _reply(report, code=None):
    stdout = json.dumps(report).encode()
    if code is None:
        code = 0 if report.get("ok") else 1
    return subprocess.CompletedProcess([], code, stdout=stdout, stderr=b"")


class PlanDiagnostics(unittest.TestCase):
    def setUp(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = folder / "dag.py"
        self.source.write_text(SOURCE, encoding="utf-8")
        self.db = folder / "run.sqlite"

    def request(self, **kwargs):
        return local._run_request(self.source, self.db, 1, **kwargs)

    def test_refusal_renders_codes_at_the_decorator_line(self):
        with patch("rflow.local.subprocess.run", return_value=_reply(REFUSED)) as native:
            with self.assertRaises(local.PlanRefused) as refused:
                local._check_plan("engine", self.request(artifact_root=self.db.parent / "cas"))
        command = native.call_args.args[0]
        self.assertEqual(command[:4], ["engine", "plan", "check", "--json"])
        self.assertEqual(command[4], "run")
        self.assertEqual(refused.exception.codes, ["TRIGGER_RULE_REQUEST_SCOPE", "PLAN_EMPTY"])
        self.assertEqual(refused.exception.diagnostics, REFUSED["diagnostics"])
        self.assertEqual(str(refused.exception).splitlines(), [
            "Python line 7: TRIGGER_RULE_REQUEST_SCOPE: all_done needs an unconfigured scalar "
            "run (task join); remove the trigger rule",
            "plan: PLAN_EMPTY: no tasks; declare a task",
        ])
        self.assertIsInstance(refused.exception, ValueError)
        self.assertIsInstance(refused.exception, local.LocalCommandError)

    def test_admitted_request_launches_once_with_its_environment(self):
        calls = []

        def engine(command, **kwargs):
            calls.append(command)
            if command[1:3] == ["plan", "check"]:
                return _reply({"version": 1, "ok": True, "diagnostics": []})
            return subprocess.CompletedProcess(command, 0, stdout=b"", stderr=b"")

        with (
            patch("rflow.local.subprocess.run", side_effect=engine),
            patch.object(local, "environment", return_value={"version": 1}) as observed,
            patch.object(local, "_valid_environment", return_value=True),
        ):
            local._native(self.request(), capture=True)
        self.assertEqual([command[1] for command in calls], ["plan", "run"])
        self.assertNotIn("--environment-json", calls[0])
        self.assertIn("--environment-json", calls[1])
        observed.assert_called_once()

    def test_refused_request_neither_observes_nor_launches(self):
        with (
            patch("rflow.local.subprocess.run", return_value=_reply(REFUSED)) as native,
            patch.object(local, "environment", side_effect=AssertionError),
            self.assertRaises(local.PlanRefused),
        ):
            local._native(self.request(), capture=True)
        native.assert_called_once()

    def test_malformed_reports_are_engine_errors(self):
        good = REFUSED["diagnostics"][0]
        for reply in (
            _reply(REFUSED, code=0),
            _reply({**REFUSED, "ok": True}),
            _reply({"version": 1, "ok": True, "diagnostics": [good]}, code=0),
            _reply({"version": 2, "ok": True, "diagnostics": []}),
            _reply({"version": 1, "ok": True, "diagnostics": [], "extra": 1}),
            _reply({"version": 1, "ok": False, "diagnostics": [{**good, "code": "lower"}]}),
            _reply({"version": 1, "ok": False, "diagnostics": [{**good, "task": "not a name"}]}),
            _reply({"version": 1, "ok": False, "diagnostics": [{**good, "secret": "x"}]}),
            _reply({"version": 1, "ok": False, "diagnostics": [{**good, "hint": 1}]}),
            subprocess.CompletedProcess([], 2, stdout=b"", stderr=b"usage"),
            subprocess.CompletedProcess([], 0, stdout=b"not json", stderr=b""),
        ):
            with self.subTest(reply=reply), patch("rflow.local.subprocess.run", return_value=reply):
                with self.assertRaisesRegex(local.LocalCommandError, "could not check the plan") as raised:
                    local._check_plan("engine", self.request())
                self.assertNotIsInstance(raised.exception, local.PlanRefused)

    def test_yaml_locations_name_the_task_key(self):
        request = local._ExecutionRequest(
            ["run"], b"{}", ["--yaml"], {"join": "YAML line 9, column 3"},
        )
        with patch("rflow.local.subprocess.run", return_value=_reply(REFUSED)) as native:
            with self.assertRaises(local.PlanRefused) as refused:
                local._check_plan("engine", request)
        self.assertEqual(native.call_args.args[0][4:], ["--yaml", "run"])
        self.assertTrue(str(refused.exception).startswith("YAML line 9, column 3: TRIGGER_RULE"))

    def test_cli_check_prints_the_report_without_running(self):
        for report, status in ((REFUSED, 1), ({"version": 1, "ok": True, "diagnostics": []}, 0)):
            stdout = io.StringIO()
            with (
                patch("rflow.local.subprocess.run", return_value=_reply(report)) as native,
                contextlib.redirect_stdout(stdout),
            ):
                self.assertEqual(
                    _local_cli.main(["run", str(self.source), "--db", str(self.db), "--check"]),
                    status,
                )
            native.assert_called_once()
            self.assertEqual(native.call_args.args[0][1:3], ["plan", "check"])
            self.assertEqual(json.loads(stdout.getvalue()), report)
            self.assertFalse(self.db.exists())

    def test_limits_come_from_the_engine(self):
        limits = {"version": 1, **local._LIMITS, "max_plan_tasks": 10000}
        with patch("rflow.local.subprocess.run", return_value=_reply(limits, code=0)) as native:
            self.assertEqual(local.limits(), limits)
        self.assertEqual(native.call_args.args[0][1:], ["limits", "native", "--json"])
        for invalid in (
            {**limits, "plan_assets": -1},
            {key: value for key, value in limits.items() if key != "wire_bytes"},
            {**limits, "version": 2},
        ):
            with self.subTest(invalid=invalid), patch(
                "rflow.local.subprocess.run", return_value=_reply(invalid, code=0),
            ), self.assertRaises(local.LocalCommandError):
                local.limits()
        stdout = io.StringIO()
        with (
            patch("rflow.local.subprocess.run", return_value=_reply(limits, code=0)),
            contextlib.redirect_stdout(stdout),
        ):
            self.assertEqual(_local_cli.main(["limits", "native"]), 0)
        self.assertEqual(json.loads(stdout.getvalue()), limits)
        # The bare noun is the named limits' command now, with no alias.
        usage = io.StringIO()
        with contextlib.redirect_stdout(usage), contextlib.redirect_stderr(usage):
            self.assertEqual(_local_cli.main(["limits"]), 2)
        self.assertIn("rflow limits native", usage.getvalue())


if __name__ == "__main__":
    unittest.main()
