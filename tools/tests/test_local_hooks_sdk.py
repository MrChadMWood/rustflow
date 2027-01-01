"""Cheap checks of the public hook declarations and report boundary."""

import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from rflow import local
from local_plan_check import admit_checks


def _watched_through_run(command, frame, *, stdout, stderr):
    """These tests stand in for the engine by patching ``subprocess.run``; a
    run or resume launch reaches it too, with its plan frame as the input."""
    return local.subprocess.run(command, input=frame, stdout=stdout, stderr=stderr, check=False)


_WATCHED = patch("rflow.local._watched", _watched_through_run)


def setUpModule():
    _WATCHED.start()


def tearDownModule():
    _WATCHED.stop()


class LocalHooksSDK(unittest.TestCase):
    def setUp(self):
        admit_checks(self)
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = self.directory / "dag.py"

    def write(self, options):
        self.source.write_text(
            "from rflow.local import task\n"
            "@task\ndef parent(): return False\n"
            "@task\ndef another(): return None\n"
            f"@task({options})\ndef notify(): return None\n",
            encoding="utf-8",
        )

    def test_opt_in_pins_both_rules_through_run_and_resume(self):
        for rule in ("on_success", "on_failure"):
            with self.subTest(rule=rule):
                self.write(f'after=[parent, another], trigger_rule="{rule}"')
                expected = {
                    "name": "notify", "inputs": {}, "after": ["another", "parent"],
                    "trigger_rule": rule,
                }
                self.assertIn(expected, local.plan(self.source)["tasks"])
                for verb in ("run", "resume"):
                    _, frame = local._run_request(self.source, self.directory / "run.db", 1, command=verb)
                    self.assertIn(expected, json.loads(frame)["tasks"])

    def test_invalid_declarations_fail_before_store_or_import(self):
        for options in (
            'trigger_rule="on_failure"',
            'after=[], trigger_rule="on_failure"',
            'after=[parent], trigger_rule="on_success", inputs={}',
            'after=[parent], trigger_rule="on_failure", retry={"delay_ms": 1}',
        ):
            with self.subTest(options=options):
                self.write(options)
                with self.assertRaisesRegex(ValueError, "requires nonempty after"):
                    local.plan(self.source)
        self.assertEqual(set(self.directory.iterdir()), {self.source})

    def test_report_separates_failure_and_nonapplicability_from_parent_success(self):
        self.write('after=[parent], trigger_rule="on_success"')
        report = {
            "version": 1,
            "tasks": {
                "another": {"status": "succeeded", "value": None},
                "parent": {"status": "succeeded", "value": False},
                "notify": {"status": "failed", "worker": "test-worker"},
            },
            "follow_ups": {"notify": "on_success"},
        }

        def run(returncode):
            frame = subprocess.CompletedProcess([], returncode, json.dumps(report).encode(), b"")
            with patch.object(local.subprocess, "run", return_value=frame):
                return local.run(self.source, self.directory / "run.db")

        self.assertEqual(run(0), report)
        with self.assertRaisesRegex(local.LocalCommandError, "invalid report"):
            run(1)
        report["follow_ups"]["notify"] = "on_failure"
        report["tasks"]["notify"] = {"status": "not_applicable"}
        self.assertEqual(run(0), report)
        del report["follow_ups"]
        with self.assertRaisesRegex(local.LocalCommandError, "invalid report"):
            run(0)
