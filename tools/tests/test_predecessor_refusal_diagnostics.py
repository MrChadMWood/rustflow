"""Initial-refusal diagnostic contracts; fake execution, not native qualification."""
import contextlib
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import diagnose_predecessor_refusal as diagnostic


class RefusalDiagnostics(unittest.TestCase):
    def test_build_failure_still_records_profile_preservation(self):
        with tempfile.TemporaryDirectory(dir=diagnostic.ROOT / "target") as root:
            out = Path(root) / "out"
            argv = ["diagnostic", "--out", str(out), "--work", "100000"]
            with patch.object(sys, "argv", argv), patch.object(
                diagnostic.PredecessorGroupsExecution, "setUpClass",
                side_effect=OSError("build failed"),
            ), patch.object(diagnostic, "run_case") as run:
                with self.assertRaisesRegex(OSError, "build failed"):
                    diagnostic.main()
            run.assert_not_called()
            preserved = json.loads((out / "preserved-profiles.json").read_text())
            self.assertEqual(preserved["before"], preserved["after"])

    def test_invalid_budgets_are_rejected_before_native_setup(self):
        for values in ([0], [1000001], [1, 1], list(range(1, 10))):
            with self.subTest(values=values), tempfile.TemporaryDirectory(dir=diagnostic.ROOT / "target") as root:
                out = Path(root) / "not-created"
                argv = ["diagnostic", "--out", str(out), "--work", *map(str, values)]
                with patch.object(sys, "argv", argv), patch.object(
                    diagnostic.PredecessorGroupsExecution, "setUpClass"
                ) as setup, patch.object(diagnostic, "run_case") as run, contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit) as error:
                        diagnostic.main()
                self.assertEqual(error.exception.code, 2)
                setup.assert_not_called()
                run.assert_not_called()
                self.assertFalse(out.exists())

    def test_resource_limit_and_missing_terminal_cannot_be_reported_as_pass(self):
        for code, terminals, succeeds in (
            ("RESOURCE_LIMIT", 0, False),
            ("PREDECESSOR_STATE_SET_MISMATCH", 0, False),
            ("PREDECESSOR_STATE_SET_MISMATCH", 1, True),
        ):
            with self.subTest(code=code, terminals=terminals), tempfile.TemporaryDirectory(dir="/tmp/opencode") as root:
                root = Path(root)
                out = root / "out"
                out.mkdir()
                case = unittest.TestCase()
                case.root = root / "fresh"
                case.root.mkdir()
                case.workspace = case.root / "workspace"
                case.flow = case.root / "fake-native"
                case.flow.write_bytes(b"not an executable")
                case.register_chain = lambda: None
                case.prepare_group = lambda *args, **kwargs: None
                cleaned = []
                case.addCleanup(lambda: cleaned.append(True))

                def observed(current):
                    Path(current.command_prefix[-1]).write_text("{}")
                    return subprocess.CompletedProcess([], 2, json.dumps({"error": {"code": code}}), "")

                class Connection:
                    def execute(self, sql):
                        self.count = terminals if "terminal_sequence IS NOT NULL" in sql or "SOURCE_COMMAND_REJECTED" in sql else 0
                        return self

                    def fetchone(self):
                        return (self.count,)

                def retain(current, destination, data, ready):
                    self.assertTrue(ready)
                    diagnostic.save(destination / "measurements.json", data)
                    current.doCleanups()

                with patch.object(diagnostic, "PredecessorGroupsExecution", return_value=case), patch.object(
                    diagnostic, "observed_call", side_effect=observed
                ), patch.object(diagnostic, "database", return_value=contextlib.nullcontext(Connection())), patch.object(
                    diagnostic, "retain_evidence", side_effect=retain
                ), contextlib.redirect_stdout(io.StringIO()):
                    diagnostic.run_case(out, "python", 100000, diagnostic.ROOT / "profiles/candidates/prepared-python-linux.json")
                data = json.loads((out / "python-100000/measurements.json").read_text())
                self.assertEqual(data["observed_error"], code)
                self.assertEqual(data["scope"], "FRESH_INITIAL_PARTITION_REFUSAL_ONLY_NOT_QUALIFICATION")
                self.assertEqual(data["result"].startswith("INITIAL_REFUSAL_ASSERTIONS_PASS"), succeeds)
                if not succeeds:
                    self.assertTrue(data["result"].startswith("AssertionError:"))
                self.assertEqual(cleaned, [True])

    def test_partial_setup_is_offered_to_retention_without_replacing_failure(self):
        with tempfile.TemporaryDirectory(dir="/tmp/opencode") as root:
            root = Path(root)
            case = unittest.TestCase()
            case.root = root / "partial"
            case.root.mkdir()
            def partial_setup():
                raise OSError("partial setup")

            case.setUp = partial_setup
            retained = []

            def retain(current, destination, data, ready):
                retained.append((ready, data["result"]))
                current.doCleanups()

            with patch.object(diagnostic, "PredecessorGroupsExecution", return_value=case), patch.object(
                diagnostic, "retain_evidence", side_effect=retain
            ), contextlib.redirect_stdout(io.StringIO()):
                diagnostic.run_case(root, "python", 100000, diagnostic.ROOT / "profiles/candidates/prepared-python-linux.json")
            self.assertEqual(retained, [(True, "OSError: partial setup")])
