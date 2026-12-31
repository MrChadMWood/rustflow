"""Unit checks for the installed ordinary cancellation command's CLI boundary."""

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from subprocess import CompletedProcess
import unittest
from unittest.mock import patch

from rflow import _local_cli, local


class CancellationCLI(unittest.TestCase):
    def test_uses_shared_request_builder_and_forwards_native_acknowledgement(self):
        for selector, db, postgres in (
            (["--db", "my preview.db"], "my preview.db", False),
            (["--postgres"], None, True),
        ):
            with (
                self.subTest(selector=selector),
                patch.object(local, "_cancel_request", create=True) as build_request,
                patch.object(local, "_read_source") as read_source,
                patch.object(
                    local, "_native", return_value=CompletedProcess([], 0)
                ) as native,
            ):
                self.assertEqual(
                    _local_cli.main(["cancel", "Exact_Task", *selector]), 0
                )
            build_request.assert_called_once_with("Exact_Task", db, postgres=postgres)
            native.assert_called_once_with(build_request.return_value, capture=False)
            read_source.assert_not_called()

    def test_cancel_help_requires_task_and_one_backend_but_not_source(self):
        with (
            redirect_stdout(StringIO()) as stdout,
            self.assertRaises(SystemExit) as help_exit,
        ):
            _local_cli.main(["cancel", "--help"])
        self.assertEqual(help_exit.exception.code, 0)
        self.assertIn("TASK", stdout.getvalue())
        self.assertIn("(--db PATH | --postgres |", stdout.getvalue())
        self.assertIn("--target T", stdout.getvalue())
        self.assertNotIn("SOURCE", stdout.getvalue())

    def test_invalid_arguments_are_redacted_before_request_or_native_dispatch(self):
        secret = "postgresql://private-argument"
        for args in (
            ["--db", "db"],
            ["exact_task"],
            ["exact_task", "--db"],
            ["exact_task", "--db", secret, "--postgres"],
            ["exact_task", "--postgres", "--db", secret],
            ["exact_task", f"--postgres={secret}"],
            ["exact_task", "--postgres", "--dsn", secret],
            ["exact_task", "--postgre"],
            ["exact_task", "--postgres", secret],
            ["exact_task", "--db", "db", "--workers", secret],
        ):
            with (
                self.subTest(args=args),
                patch.object(local, "_cancel_request", create=True) as build_request,
                patch.object(local, "_native") as native,
                redirect_stdout(StringIO()) as stdout,
                redirect_stderr(StringIO()) as stderr,
                self.assertRaises(SystemExit) as failure,
            ):
                _local_cli.main(["cancel", *args])
            self.assertEqual(failure.exception.code, 2)
            self.assertEqual(stdout.getvalue(), "")
            self.assertIn("invalid command arguments; see --help", stderr.getvalue())
            self.assertNotIn(secret, stderr.getvalue())
            build_request.assert_not_called()
            native.assert_not_called()

    def test_engine_not_found_reply_keeps_status_one(self):
        # The execution engine answers an unknown task with its reply, exit 1.
        with (
            patch.object(local, "_cancel_request", create=True),
            patch.object(local, "_native", return_value=CompletedProcess([], 1)),
            redirect_stderr(StringIO()) as stderr,
        ):
            self.assertEqual(_local_cli.main(["cancel", "exact_task", "--postgres"]), 1)
        self.assertEqual(stderr.getvalue(), "")

    def test_native_refusal_or_unacknowledged_exit_is_status_two(self):
        for status in (2, -9):
            with (
                self.subTest(status=status),
                patch.object(local, "_cancel_request", create=True),
                patch.object(
                    local, "_native", return_value=CompletedProcess([], status)
                ),
                redirect_stdout(StringIO()) as stdout,
                redirect_stderr(StringIO()) as stderr,
            ):
                self.assertEqual(
                    _local_cli.main(["cancel", "exact_task", "--postgres"]), 2
                )
            self.assertEqual(stdout.getvalue(), "")
            # For the normal native error code its redacted stderr is inherited.
            self.assertEqual(
                stderr.getvalue(),
                "" if status == 2 else "rflow: no usable cancellation acknowledgement\n",
            )

    def test_database_path_resolution_failure_is_redacted_and_not_a_source_error(self):
        with (
            patch.object(
                local,
                "_cancel_request",
                create=True,
                side_effect=OSError("private path"),
            ),
            patch.object(local, "_native") as native,
            redirect_stdout(StringIO()) as stdout,
            redirect_stderr(StringIO()) as stderr,
        ):
            self.assertEqual(_local_cli.main(["cancel", "exact_task", "--db", "db"]), 2)
        self.assertEqual(stdout.getvalue(), "")
        self.assertEqual(stderr.getvalue(), "rflow: cannot resolve database path\n")
        native.assert_not_called()


class RunCancellationCLI(unittest.TestCase):
    def test_run_flag_dispatches_run_wide_request(self):
        for selector, db, postgres in (
            (["--db", "my preview.db"], "my preview.db", False),
            (["--postgres"], None, True),
        ):
            with (
                self.subTest(selector=selector),
                patch.object(local, "_cancel_run_request") as build_request,
                patch.object(local, "_cancel_request") as task_request,
                patch.object(local, "_native", return_value=CompletedProcess([], 0)) as native,
            ):
                self.assertEqual(_local_cli.main(["cancel", "--run", *selector]), 0)
            build_request.assert_called_once_with(db, postgres=postgres)
            task_request.assert_not_called()
            native.assert_called_once_with(build_request.return_value, capture=False)

    def test_task_and_run_are_mutually_exclusive(self):
        for args in (["exact_task", "--run", "--postgres"], ["--run"], ["--postgres"]):
            with (
                self.subTest(args=args),
                patch.object(local, "_native") as native,
                redirect_stdout(StringIO()),
                redirect_stderr(StringIO()) as stderr,
                self.assertRaises(SystemExit) as failure,
            ):
                _local_cli.main(["cancel", *args])
            self.assertEqual(failure.exception.code, 2)
            self.assertIn("invalid command arguments", stderr.getvalue())
            native.assert_not_called()
