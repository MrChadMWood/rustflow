"""Unit checks for the local static plan command's CLI boundary."""

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import unittest
from unittest.mock import patch

from rflow import _local_cli, local


class StaticPlanCLI(unittest.TestCase):
    def test_prints_versioned_static_plan_without_native_dispatch(self):
        expected = {
            "version": 1,
            "tasks": [
                {
                    "name": "join",
                    "inputs": {"value": "produce"},
                    "after": ["verify"],
                    "retry": {"delay_ms": 250},
                },
                {"name": "produce", "inputs": {}},
                {"name": "verify", "inputs": {}},
            ],
        }
        with (
            patch.object(local, "plan", create=True, return_value=expected) as plan,
            patch.object(local, "_native") as native,
            redirect_stdout(StringIO()) as stdout,
            redirect_stderr(StringIO()) as stderr,
        ):
            self.assertEqual(_local_cli.main(["plan", "my pipeline.py"]), 0)
        plan.assert_called_once_with("my pipeline.py", yaml=None, assets=None)
        native.assert_not_called()
        self.assertEqual(stderr.getvalue(), "")
        self.assertEqual(
            stdout.getvalue(),
            '{"version":1,"tasks":[{"name":"join","inputs":{"value":"produce"},'
            '"after":["verify"],"retry":{"delay_ms":250}},'
            '{"name":"produce","inputs":{}},{"name":"verify","inputs":{}}]}\n',
        )

    def test_refuses_missing_source_and_redacts_rejected_argument_values(self):
        sentinel = "private-argument-value"
        for args in (
            [],
            ["dag.py", sentinel],
            ["dag.py", "--db", sentinel],
            ["dag.py", f"--postgres={sentinel}"],
            ["dag.py", "--workers", sentinel],
        ):
            with (
                self.subTest(args=args),
                patch.object(local, "plan", create=True) as plan,
                redirect_stdout(StringIO()) as stdout,
                redirect_stderr(StringIO()) as stderr,
                self.assertRaises(SystemExit) as failure,
            ):
                _local_cli.main(["plan", *args])
            self.assertEqual(failure.exception.code, 2)
            plan.assert_not_called()
            self.assertEqual(stdout.getvalue(), "")
            self.assertIn("invalid command arguments; see --help", stderr.getvalue())
            self.assertNotIn(sentinel, stderr.getvalue())

    def test_failed_planning_emits_no_json_and_hides_os_error_details(self):
        for failure, diagnostic in (
            (
                ValueError("line 4: task graph contains a cycle"),
                "line 4: task graph contains a cycle",
            ),
            (FileNotFoundError("private-path"), "cannot read local source"),
        ):
            with (
                self.subTest(failure=failure),
                patch.object(local, "plan", create=True, side_effect=failure),
                redirect_stdout(StringIO()) as stdout,
                redirect_stderr(StringIO()) as stderr,
            ):
                self.assertEqual(_local_cli.main(["plan", "dag.py"]), 2)
            self.assertEqual(stdout.getvalue(), "")
            self.assertEqual(stderr.getvalue(), f"rflow: {diagnostic}\n")

    def test_a_missing_positional_is_named(self):
        for args, missing in (
            (["plan"], "SOURCE"),
            (["project", "apply"], "FILE"),
            (["inspect"], "one of --db --postgres --target --retained"),
        ):
            with (
                self.subTest(args=args),
                redirect_stdout(StringIO()),
                redirect_stderr(StringIO()) as stderr,
                self.assertRaises(SystemExit) as failure,
            ):
                _local_cli.main(args)
            self.assertEqual(failure.exception.code, 2)
            self.assertTrue(stderr.getvalue().endswith(
                f": error: invalid command arguments; see --help (missing {missing})\n",
            ), stderr.getvalue())
