"""Diagnostic supervision and evidence failure controls; no engine qualification."""

from pathlib import Path
import json
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import diagnose_predecessor_capacity as diagnostic


class CapacityDiagnostics(unittest.TestCase):
    def test_scope_resolution_failure_cannot_skip_other_cleanup(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            source = tempfile.TemporaryDirectory(dir=root)
            unrelated = tempfile.TemporaryDirectory(dir=root)
            case = unittest.TestCase()
            case.root = Path(source.name)
            case.workspace = case.root / "missing-workspace"
            (case.root / "input").write_text("preserve")
            case.addCleanup(source.cleanup)
            case.addCleanup(unrelated.cleanup)
            cleaned = []
            case.addCleanup(lambda: cleaned.append(True))
            destination = root / "evidence"
            destination.mkdir()
            data = {"result": "ORIGINAL_FAILURE"}
            with patch.object(diagnostic.shutil, "copytree", side_effect=OSError("copy")), patch.object(
                Path, "resolve", side_effect=OSError("scope resolution"),
            ) as resolution:
                diagnostic.retain_evidence(case, destination, data, True)
            self.assertTrue(resolution.called)
            self.assertEqual(data["result"], "ORIGINAL_FAILURE")
            self.assertEqual(cleaned, [True])
            self.assertFalse(Path(unrelated.name).exists())
            self.assertEqual((case.root / "input").read_text(), "preserve")

    def test_successful_capture_still_removes_real_temporary_source(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            source = tempfile.TemporaryDirectory(dir=root)
            case = unittest.TestCase()
            case.root = Path(source.name)
            case.workspace = case.root / "workspace"
            (case.root / "input").write_text("copied")
            case.addCleanup(source.cleanup)
            destination = root / "evidence"
            destination.mkdir()
            data = {"result": "ORIGINAL_RESULT"}
            with patch.object(diagnostic, "durable_shape", return_value={"counts": {}}):
                diagnostic.retain_evidence(case, destination, data, True)
            self.assertEqual(data["evidence_errors"], [])
            self.assertFalse(case.root.exists())
            self.assertEqual((destination / "retained-workspace-and-inputs/input").read_text(), "copied")

    def test_metadata_write_failure_preserves_real_temporary_source(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            source = tempfile.TemporaryDirectory(dir=root)
            case = unittest.TestCase()
            case.root = Path(source.name)
            case.workspace = case.root / "workspace"
            (case.root / "input").write_text("preserve")
            case.addCleanup(source.cleanup)
            destination = root / "evidence"
            destination.mkdir()
            data = {"result": "ORIGINAL_FAILURE"}
            with patch.object(diagnostic, "durable_shape", return_value={"counts": {}}), patch.object(
                diagnostic, "save", side_effect=OSError("metadata"),
            ), patch.object(diagnostic.sys, "stderr"):
                diagnostic.retain_evidence(case, destination, data, True)
            self.assertEqual(data["result"], "ORIGINAL_FAILURE")
            self.assertEqual(len(data["evidence_errors"]), 1)
            self.assertIn("measurements_json", data["evidence_errors"][0])
            self.assertEqual((case.root / "input").read_text(), "preserve")
            case.doCleanups()
            self.assertTrue(case.root.exists())

    def test_copy_failure_preserves_real_temporary_source_and_cleans_other_resources(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            source = tempfile.TemporaryDirectory(dir=root)
            unrelated = tempfile.TemporaryDirectory(dir=root)
            case = unittest.TestCase()
            case.root = Path(source.name)
            case.workspace = case.root / "missing-workspace"
            (case.root / "only-failed-input").write_text("preserve")
            case.addCleanup(source.cleanup)
            case.addCleanup(unrelated.cleanup)
            cleaned = []
            case.addCleanup(lambda: cleaned.append(True))
            destination = root / "evidence"
            destination.mkdir()
            data = {"result": "ORIGINAL_FAILURE"}
            with patch.object(diagnostic.shutil, "copytree", side_effect=OSError("copy")):
                diagnostic.retain_evidence(case, destination, data, True)
            self.assertEqual(data["result"], "ORIGINAL_FAILURE")
            self.assertEqual(len(data["evidence_errors"]), 2)
            self.assertEqual(cleaned, [True])
            self.assertFalse(Path(unrelated.name).exists())
            self.assertEqual((case.root / "only-failed-input").read_text(), "preserve")
            # An outer caller may also run cleanups; preservation must survive it.
            case.doCleanups()
            self.assertTrue(case.root.exists())

    def test_optional_memory_metadata_failure_does_not_replace_native_outcome(self):
        cases = [
            ("raise PermissionError('test unavailable')", "PermissionError", None),
            ("return 'VmRSS: 1 kB\\n'", "MISSING_FIELDS", {"VmRSS": 1}),
            ("return 'VmRSS: nope kB\\nVmHWM: 2 kB\\n'", "ValueError", None),
        ]
        for action, error, expected in cases:
            with self.subTest(error=error), tempfile.TemporaryDirectory() as root:
                metrics = Path(root) / "metrics.json"
                prefix = (
                    "from pathlib import Path\n"
                    "original_read_text = Path.read_text\n"
                    "def injected_read_text(self, *args, **kwargs):\n"
                    "    if str(self) == '/proc/self/status':\n"
                    f"        {action}\n"
                    "    return original_read_text(self, *args, **kwargs)\n"
                    "Path.read_text = injected_read_text\n"
                )
                case = unittest.TestCase()
                case.root = Path(root)
                case.observations = []
                case.argv = lambda: [
                    sys.executable, "-I", "-S", "-c", prefix + diagnostic.OBSERVER,
                    str(metrics), sys.executable, "-I", "-S", "-c", "pass",
                ]
                self.assertEqual(diagnostic.observed_call(case).returncode, 0)
                data = json.loads(metrics.read_text())
                self.assertEqual(data["native_exit_code"], 0)
                self.assertEqual(data["pre_exec_observer_memory_unavailable"], error)
                self.assertEqual(data["pre_exec_observer_memory_kib"], expected)
                self.assertIn("ru_maxrss", data)

    def test_observer_labels_peak_memory_without_claiming_native_heap(self):
        with tempfile.TemporaryDirectory() as root:
            metrics = Path(root) / "metrics.json"
            native_status = Path(root) / "native-status"
            code = (
                "from pathlib import Path; "
                f"Path({str(native_status)!r}).write_text(Path('/proc/self/status').read_text())"
            )
            case = unittest.TestCase()
            case.root = Path(root)
            case.observations = []
            case.argv = lambda: [
                sys.executable, "-I", "-S", "-c", diagnostic.OBSERVER,
                str(metrics), sys.executable, "-I", "-S", "-c", code,
            ]
            result = diagnostic.observed_call(case)
            self.assertEqual(result.returncode, 0)
            data = json.loads(metrics.read_text())
            self.assertEqual(data["native_exit_code"], 0)
            self.assertGreaterEqual(data["ru_maxrss"], 0)
            self.assertIsNone(data["pre_exec_observer_memory_unavailable"])
            self.assertEqual(set(data["pre_exec_observer_memory_kib"]), {"VmRSS", "VmHWM"})
            self.assertTrue(all(value > 0 for value in data["pre_exec_observer_memory_kib"].values()))
            self.assertIn("launcher floor", data["ru_maxrss_interpretation"])
            self.assertIn("not native heap", data["ru_maxrss_interpretation"])
            self.assertIn("VmHWM:", native_status.read_text())
            # Raw counters are retained, not subtracted into an invented bound.
            self.assertNotIn("native_heap_bytes", data)

    def test_metadata_failure_cannot_bypass_outer_cleanup(self):
        case = unittest.TestCase()
        cleaned = []
        case.addCleanup(lambda: cleaned.append(True))
        with patch.object(diagnostic, "run_case_inner", side_effect=OSError("metadata")):
            with self.assertRaises(OSError):
                diagnostic.run_case(None, "probe", lambda _: case, "runTest", None, 1)
        self.assertEqual(cleaned, [True])

    def test_interrupt_kills_native_child_before_return(self):
        with tempfile.TemporaryDirectory() as root:
            pid_file = Path(root) / "native-pid"
            code = (
                "import os,time; from pathlib import Path; "
                f"Path({str(pid_file)!r}).write_text(str(os.getpid())); time.sleep(60)"
            )
            case = unittest.TestCase()
            case.root = Path(root)
            case.observations = []
            case.argv = lambda: [
                sys.executable, "-c", diagnostic.OBSERVER,
                str(Path(root) / "metrics.json"), sys.executable, "-c", code,
            ]
            communicate = subprocess.Popen.communicate
            interrupted = []

            def interrupt_once_started(process, *args, **kwargs):
                # The call runs to exit; an interrupt is the one way it ends
                # early. Deliver it once the native child is running.
                if interrupted:
                    return communicate(process, *args, **kwargs)
                interrupted.append(True)
                while not pid_file.is_file():
                    self.assertIsNone(process.poll(), "observer exited before its child started")
                    time.sleep(0.01)
                raise KeyboardInterrupt

            with patch.object(subprocess.Popen, "communicate", interrupt_once_started):
                with self.assertRaises(KeyboardInterrupt):
                    diagnostic.observed_call(case)
            pid = int(pid_file.read_text())
            status = Path(f"/proc/{pid}/stat")
            # SIGKILL is delivered, but a loaded host may not yet have run the
            # child's exit: it can still read as running. Once it has exited it
            # is at most a zombie awaiting the host reaper and cannot retain the
            # authoritative writer. The delivered SIGKILL, not a timer, ends the wait.
            while True:
                try:
                    state = status.read_text().rsplit(") ", 1)[1][0]
                except FileNotFoundError:
                    return
                if state == "Z":
                    break
                time.sleep(0.01)

    def test_capture_failure_reports_error_and_always_cleans_up(self):
        with tempfile.TemporaryDirectory() as root:
            case = unittest.TestCase()
            case.workspace = Path(root) / "missing"
            case.root = Path(root)
            cleaned = []
            case.addCleanup(lambda: cleaned.append(True))
            data = {"result": "ORIGINAL_FAILURE"}
            with patch.object(diagnostic.shutil, "copytree", side_effect=OSError("copy")):
                diagnostic.retain_evidence(case, Path(root), data, True)
            self.assertEqual(data["result"], "ORIGINAL_FAILURE")
            self.assertEqual(len(data["evidence_errors"]), 2)
            self.assertEqual(cleaned, [True])

    def test_json_failure_does_not_skip_cleanup(self):
        case = unittest.TestCase()
        cleaned = []
        case.addCleanup(lambda: cleaned.append(True))
        data = {"result": "ORIGINAL_FAILURE"}
        with patch.object(diagnostic, "save", side_effect=OSError("disk")):
            diagnostic.retain_evidence(case, Path("unused"), data, False)
        self.assertEqual(data["result"], "ORIGINAL_FAILURE")
        self.assertIn("measurements_json", data["evidence_errors"][0])
        self.assertEqual(cleaned, [True])
