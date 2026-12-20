"""SDK cancellation request, acknowledgement, and report boundary checks."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from flow_sdk import local


_TASK = "_Read2"
_ACK = {"version": 1, "task": _TASK, "disposition": "cancelled_before_dispatch"}
_SECRET = "sentinel-postgres-dsn-do-not-echo"


def _result(message, status=0):
    return subprocess.CompletedProcess([], status, json.dumps(message).encode())


class LocalCancelSDK(unittest.TestCase):
    def test_each_disposition_returns_ack_from_source_free_native_request(self):
        with (
            tempfile.TemporaryDirectory() as folder,
            patch.dict(os.environ, {"RUSTFLOW_POSTGRES_DSN": _SECRET}),
            patch.object(local, "_read_source", side_effect=AssertionError),
            patch.object(local.subprocess, "run") as run,
        ):
            db = Path(folder) / "preview db.sqlite"
            for disposition, args, kwargs in (
                ("cancelled_before_dispatch", ["--db", str(db)], {"db": db}),
                ("held", ["--postgres"], {"postgres": True}),
                ("already_accepted", ["--postgres"], {"postgres": True}),
            ):
                with self.subTest(disposition=disposition):
                    ack = {**_ACK, "disposition": disposition}
                    run.reset_mock()
                    run.return_value = _result(ack)
                    self.assertEqual(local.cancel(_TASK, **kwargs), ack)
                    run.assert_called_once_with(
                        [local._NATIVE, "cancel", _TASK, *args],
                        input=None,
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.PIPE,
                        # Captured so ENGINE_* refusals can be recognized.
                        stderr=subprocess.PIPE,
                        check=False,
                    )
            self.assertFalse(db.exists())  # Python does not create a store.

    def test_invalid_names_and_backend_selections_do_not_launch(self):
        with patch.object(local.subprocess, "run") as run:
            for name in (
                None,
                b"read",
                "",
                "9read",
                "-read",
                "a-b",
                "a\n",
                "K",
                "a" * 65,
            ):
                with (
                    self.subTest(name=name),
                    self.assertRaisesRegex(ValueError, "ASCII"),
                ):
                    local.cancel(name, postgres=True)
            for kwargs in (
                {},
                {"db": "db", "postgres": True},
                {"db": ""},
                {"db": "broken\0path"},
                {"postgres": 1},
                {"postgres": _SECRET},
            ):
                with (
                    self.subTest(kwargs=kwargs),
                    self.assertRaises(ValueError) as error,
                ):
                    local.cancel(_TASK, **kwargs)
                self.assertNotIn(_SECRET, str(error.exception))
            run.assert_not_called()

    def test_unusable_acknowledgements_raise_without_leaking_or_resubmitting(self):
        with (
            patch.dict(os.environ, {"RUSTFLOW_POSTGRES_DSN": _SECRET}),
            patch.object(local.subprocess, "run") as run,
        ):
            for label, result in {
                "nonzero": _result(_ACK, 1),
                "signalled": _result(_ACK, -15),
                "empty": subprocess.CompletedProcess([], 0, b""),
                "invalid UTF-8": subprocess.CompletedProcess([], 0, b"\xff"),
                "repeated frame": subprocess.CompletedProcess([], 0, b"{}{}"),
                "duplicate task": subprocess.CompletedProcess(
                    [],
                    0,
                    json.dumps(_ACK).encode()[:-1] + b', "task": "_Read2"}',
                ),
                "large frame": subprocess.CompletedProcess(
                    [], 0, b" " * (512 * 1024 + 1)
                ),
                "not object": _result([_ACK]),
                "wrong version": _result({**_ACK, "version": 2}),
                "boolean version": _result({**_ACK, "version": True}),
                "float version": _result({**_ACK, "version": 1.0}),
                "different name": _result({**_ACK, "task": _TASK.lower()}),
                "non-string name": _result({**_ACK, "task": [_TASK]}),
                "unknown disposition": _result({**_ACK, "disposition": _SECRET}),
                "non-string disposition": _result({**_ACK, "disposition": ["held"]}),
                "extra field": _result({**_ACK, "detail": _SECRET}),
                "absent disposition": _result({"version": 1, "task": _TASK}),
            }.items():
                with self.subTest(label=label):
                    run.reset_mock()
                    result.stderr = _SECRET.encode()
                    run.return_value = result
                    with self.assertRaisesRegex(
                        local.LocalCommandError, "acknowledgement"
                    ) as error:
                        local.cancel(_TASK, postgres=True)
                    self.assertNotIn(_SECRET, str(error.exception))
                    run.assert_called_once()

    def test_launch_failure_is_safe_and_not_retried(self):
        with patch.object(local.subprocess, "run", side_effect=OSError(_SECRET)) as run:
            with self.assertRaisesRegex(
                local.LocalCommandError, "cannot launch"
            ) as error:
                local.cancel(_TASK, postgres=True)
            self.assertNotIn(_SECRET, str(error.exception))
            run.assert_called_once()

    def test_cancelled_report_is_status_only_and_is_incomplete_for_run(self):
        report = {"version": 1, "tasks": {_TASK: {"status": "cancelled"}}}
        with patch.object(local.subprocess, "run", return_value=_result(report)):
            self.assertEqual(local.inspect(postgres=True), report)
        with self.assertRaises(local.LocalRunIncomplete) as incomplete:
            local._report(_result(report, 1), running=True)
        self.assertEqual(incomplete.exception.report, report)
        with self.assertRaisesRegex(local.LocalCommandError, "invalid report"):
            local._report(_result(report), running=True)
        for field, value in {
            "value": None,
            "worker": "worker-1",
            "eligible_at_ms": 1,
        }.items():
            with self.subTest(field=field):
                report["tasks"][_TASK] = {"status": "cancelled", field: value}
                with self.assertRaisesRegex(local.LocalCommandError, "invalid report"):
                    local._report(_result(report), running=False)


_RUN_TASKS = {"done": "already_accepted", "target": "held", "child": "cancelled_before_dispatch"}
_RUN_ACK = {"version": 1, "scope": "run", "outcome": "unresolved", "tasks": _RUN_TASKS}


class LocalRunCancelSDK(unittest.TestCase):
    def test_run_cancel_request_and_truthful_outcomes(self):
        with patch.object(local.subprocess, "run") as run:
            for tasks, outcome, kwargs, args in (
                (_RUN_TASKS, "unresolved", {"postgres": True}, ["--postgres"]),
                ({"a": "cancelled_before_dispatch"}, "cancelled", {"db": "x.sqlite"},
                 ["--db", os.path.abspath("x.sqlite")]),
                ({"a": "already_accepted", "b": "cancelled_before_dispatch"},
                 "partially_completed", {"postgres": True}, ["--postgres"]),
                ({"a": "already_accepted"}, "already_completed", {"postgres": True}, ["--postgres"]),
                ({"a": "exclusion_released"}, "unresolved", {"postgres": True}, ["--postgres"]),
            ):
                with self.subTest(outcome=outcome, tasks=tasks):
                    ack = {**_RUN_ACK, "outcome": outcome, "tasks": tasks}
                    run.reset_mock()
                    run.return_value = _result(ack)
                    self.assertEqual(local.cancel_run(**kwargs), ack)
                    self.assertEqual(run.call_args.args[0][1:], ["cancel-run", *args])

    def test_untruthful_or_malformed_run_acknowledgements_raise(self):
        with patch.object(local.subprocess, "run") as run:
            for label, ack in {
                # A winning completion or held dispatch is never "cancelled".
                "held reported cancelled": {**_RUN_ACK, "outcome": "cancelled"},
                "accepted reported cancelled": {
                    **_RUN_ACK, "outcome": "cancelled",
                    "tasks": {"a": "already_accepted", "b": "cancelled_before_dispatch"},
                },
                "held reported partial": {**_RUN_ACK, "outcome": "partially_completed"},
                "unknown outcome": {**_RUN_ACK, "outcome": "done"},
                "unknown disposition": {**_RUN_ACK, "tasks": {"a": "stopped"}},
                "no tasks": {**_RUN_ACK, "tasks": {}},
                "wrong scope": {**_RUN_ACK, "scope": "task"},
                "extra field": {**_RUN_ACK, "detail": 1},
                "wrong version": {**_RUN_ACK, "version": 2},
            }.items():
                with self.subTest(label=label):
                    run.return_value = _result(ack)
                    with self.assertRaisesRegex(local.LocalCommandError, "acknowledgement"):
                        local.cancel_run(postgres=True)

    def test_inspected_run_intent_must_match_tasks(self):
        tasks = {"a": {"status": "succeeded", "value": 1}, "b": {"status": "cancelled"}}
        section = {"scope": "run", "outcome": "partially_completed",
                   "tasks": {"a": "already_accepted", "b": "cancelled_before_dispatch"}}
        report = {"version": 1, "tasks": tasks, "cancellation": section}
        with patch.object(local.subprocess, "run", return_value=_result(report)):
            self.assertEqual(local.inspect(postgres=True), report)
        for bad in (
            {**section, "outcome": "cancelled"},
            {**section, "tasks": {"a": "already_accepted"}},
        ):
            with (
                self.subTest(bad=bad),
                patch.object(local.subprocess, "run",
                             return_value=_result({**report, "cancellation": bad})),
                self.assertRaisesRegex(local.LocalCommandError, "invalid report"),
            ):
                local.inspect(postgres=True)
