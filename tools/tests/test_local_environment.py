"""Focused SDK and CLI checks for source-free local environment diagnostics."""

from contextlib import redirect_stderr, redirect_stdout
from email import message_from_bytes
from importlib import metadata
from io import StringIO
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from flow_sdk import _local_cli, local


_NAME = "rustflow-local-preview"
_VERSION = "0.1.0.dev0+g0123456789abcdef0123456789abcdef01234567"
_PRIVATE = "postgresql://private-password@private-host/db"
_HEADERS = f"Metadata-Version: 2.4\nName: {_NAME}\n".encode()
_RETAINED = {
    "version": 1,
    "python": {"implementation": "CPython", "version": "3.12.1"},
    "platform": {"system": "Linux", "machine": "x86_64"},
    "distribution": {"name": _NAME, "version": _VERSION},
}


class LocalEnvironment(unittest.TestCase):
    def assert_report(self, version):
        expected = {
            "version": 1,
            "python": {
                "implementation": platform.python_implementation(),
                "version": platform.python_version(),
            },
            "platform": {"system": os.uname().sysname, "machine": os.uname().machine},
            "distribution": {"name": _NAME, "version": version},
        }
        with redirect_stdout(StringIO()) as stdout, redirect_stderr(StringIO()) as stderr:
            sdk = local.environment()
        self.assertEqual(sdk, expected)
        self.assertEqual(stdout.getvalue(), "")
        self.assertEqual(stderr.getvalue(), "")
        with redirect_stdout(StringIO()) as stdout, redirect_stderr(StringIO()) as stderr:
            self.assertEqual(_local_cli.main(["environment"]), 0)
        self.assertEqual(json.loads(stdout.getvalue()), sdk)
        self.assertEqual(len(stdout.getvalue().splitlines()), 1)
        self.assertEqual(stderr.getvalue(), "")

    def test_installed_metadata_and_malformed_headers(self):
        cases = {
            "valid": (f"Version: {_VERSION}\n".encode(), _VERSION),
            "missing": (b"", "unknown"),
            "empty": (b"Version:\n", "unknown"),
            "duplicated": (b"Version: 1.0.0\nVersion: 2.0.0\n", "unknown"),
            "path": (b"Version: /home/private/path\n", "unknown"),
            "dsn": (f"Version: {_PRIVATE}\n".encode(), "unknown"),
            "folded": (b"Version: 1.0.0\n private-host\n", "unknown"),
            "encoding": (b"Version: \xff\n", "unknown"),
            "oversize": (b"Version: 1+" + b"a" * 129 + b"\n", "unknown"),
        }
        with tempfile.TemporaryDirectory() as folder, patch.object(sys, "path", [folder, *sys.path]):
            info = Path(folder) / "rustflow_local_preview-0.1.0.dist-info"
            info.mkdir()
            for name, (header, expected) in cases.items():
                with self.subTest(case=name):
                    (info / "METADATA").write_bytes(_HEADERS + header + b"\n")
                    self.assert_report(expected)

    def test_no_source_database_native_or_filesystem_side_effects(self):
        headers = message_from_bytes(_HEADERS + f"Version: {_VERSION}\n\n".encode())
        with (
            patch.object(metadata, "metadata", return_value=headers) as lookup,
            patch.dict(os.environ, {"RUSTFLOW_POSTGRES_DSN": _PRIVATE}),
            patch("os.getenv", side_effect=AssertionError),
            patch("platform.node", side_effect=AssertionError),
            patch.object(local, "_read_source", side_effect=AssertionError),
            patch.object(local, "_native", side_effect=AssertionError),
            patch("subprocess.Popen", side_effect=AssertionError),
            patch("builtins.open", side_effect=AssertionError),
            patch("io.open", side_effect=AssertionError),
            patch("os.open", side_effect=AssertionError),
            patch("sqlite3.connect", side_effect=AssertionError),
        ):
            self.assert_report(_VERSION)
            self.assertEqual([entry.args for entry in lookup.call_args_list], [(_NAME,), (_NAME,)])

    def test_unavailable_metadata_hides_private_exception_details(self):
        for error in (metadata.PackageNotFoundError(_PRIVATE), PermissionError(_PRIVATE)):
            with (
                self.subTest(error=type(error).__name__),
                patch.object(metadata, "metadata", side_effect=error),
            ):
                self.assert_report("unknown")

    def test_invalid_arguments_are_refused_before_lookup_without_echo(self):
        for args in (
            [_PRIVATE], ["--db"], ["--postgres"], ["--db", _PRIVATE, "--postgres"],
            ["--environment-json", _PRIVATE], ["--json"], ["--output", _PRIVATE],
        ):
            with (
                self.subTest(args=args),
                patch.object(local, "environment", side_effect=AssertionError),
                redirect_stdout(StringIO()) as stdout,
                redirect_stderr(StringIO()) as stderr,
                self.assertRaises(SystemExit) as exit_status,
            ):
                _local_cli.main(["environment", *args])
            self.assertEqual(exit_status.exception.code, 2)
            self.assertEqual(stdout.getvalue(), "")
            self.assertIn("invalid command arguments", stderr.getvalue())
            self.assertNotIn(_PRIVATE, stderr.getvalue())

        with patch.object(metadata, "metadata", side_effect=AssertionError):
            with self.assertRaises(TypeError):
                local.environment(postgres=True)
            with self.assertRaises(TypeError):
                local.environment(_PRIVATE)
            with self.assertRaises(TypeError):
                local.environment(environment_json=_RETAINED)

    def test_retained_report_is_source_free_and_identical_through_sdk_and_cli(self):
        with (
            patch.object(metadata, "metadata", side_effect=AssertionError),
            patch.object(local, "_read_source", side_effect=AssertionError),
            patch.object(local, "_execution_plan", side_effect=AssertionError),
            patch.object(local.os, "uname", side_effect=AssertionError),
            patch("sqlite3.connect", side_effect=AssertionError),
            patch.object(local.subprocess, "run", return_value=subprocess.CompletedProcess(
                [], 0, json.dumps(_RETAINED).encode(), _PRIVATE.encode()
            )) as native,
            redirect_stdout(StringIO()) as stdout,
            redirect_stderr(StringIO()) as stderr,
        ):
            path = Path("relative db.sqlite")
            self.assertEqual(local.environment(db=path), _RETAINED)
            self.assertEqual(stdout.getvalue(), "")
            self.assertEqual(_local_cli.main(["environment", "--db", str(path)]), 0)
            self.assertEqual(json.loads(stdout.getvalue()), _RETAINED)
            self.assertEqual(len(stdout.getvalue().splitlines()), 1)
            self.assertEqual(stderr.getvalue(), "")
            self.assertEqual(native.call_count, 2)
            for call in native.call_args_list:
                self.assertEqual(call.args[0], [
                    local._NATIVE, "inspect-environment", "--db", str(Path.cwd() / path),
                ])
                self.assertEqual(call.kwargs, {
                    "input": None, "stdin": subprocess.DEVNULL, "stdout": subprocess.PIPE,
                    "stderr": subprocess.DEVNULL, "check": False,
                })

    def test_retained_report_accepts_adopted_version_tokens(self):
        for version in ("unknown", "1!2.0rc1.post2.dev3+local.1"):
            report = {
                **_RETAINED,
                "python": {"implementation": "CPython", "version": "3.15.0a1+"},
                "distribution": {"name": _NAME, "version": version},
            }
            with patch.object(local.subprocess, "run", return_value=subprocess.CompletedProcess(
                [], 0, json.dumps(report).encode()
            )):
                self.assertEqual(local.environment(db="db"), report)

    def test_invalid_retained_responses_are_rejected_without_echo(self):
        wire = json.dumps(_RETAINED).encode()
        reports = [
            [], {**_RETAINED, "version": True}, {**_RETAINED, "version": 1.0},
            {**_RETAINED, "version": 2}, {**_RETAINED, "path": _PRIVATE},
            {key: value for key, value in _RETAINED.items() if key != "platform"},
            {**_RETAINED, "platform": None},
            {**_RETAINED, "platform": {**_RETAINED["platform"], "node": _PRIVATE}},
            {**_RETAINED, "distribution": {"name": "foreign", "version": _VERSION}},
            {**_RETAINED, "distribution": {"name": _NAME, "version": "invalid"}},
            {**_RETAINED, "python": {**_RETAINED["python"], "version": "not-a-version"}},
        ]
        for section, key in (("platform", "machine"), ("python", "implementation")):
            for token in ("", False, _PRIVATE, "space here", "bad\n", "é", "a..b", "bad-", "x" * 129):
                reports.append({**_RETAINED, section: {**_RETAINED[section], key: token}})
        frames = [json.dumps(report).encode() for report in reports] + [
            None, b"", b"\xff", wire.replace(b'"version": 1', b'"version": 1, "version": 1'),
            wire.replace(b'"system": "Linux"', b'"system": "Linux", "system": "Linux"'),
            wire + b" " * 2048,
        ]
        for reply in (
            subprocess.CompletedProcess([], 2, wire, _PRIVATE.encode()),
            *(subprocess.CompletedProcess([], 0, item, _PRIVATE.encode()) for item in frames),
        ):
            with (
                self.subTest(status=reply.returncode, frame=reply.stdout),
                patch.object(local.subprocess, "run", return_value=reply),
                patch.object(metadata, "metadata", side_effect=AssertionError),
                redirect_stderr(StringIO()) as stderr,
                redirect_stdout(StringIO()) as stdout,
            ):
                with self.assertRaisesRegex(local.LocalCommandError, "launch environment report"):
                    local.environment(db=_PRIVATE)
                self.assertEqual(_local_cli.main(["environment", "--db", _PRIVATE]), 2)
                self.assertEqual(stdout.getvalue(), "")
                self.assertIn("launch environment report", stderr.getvalue())
                self.assertNotIn(_PRIVATE, stderr.getvalue())

    def test_path_resolution_and_launch_failures_are_sanitized(self):
        with patch.object(local.subprocess, "run", side_effect=FileNotFoundError(_PRIVATE)):
            with self.assertRaises(local.LocalCommandError) as failure:
                local.environment(db=_PRIVATE)
            self.assertNotIn(_PRIVATE, str(failure.exception))
        with patch.object(local.os, "getcwd", side_effect=FileNotFoundError(_PRIVATE)):
            with self.assertRaises(local.LocalCommandError) as failure:
                local.environment(db="relative")
            self.assertNotIn(_PRIVATE, str(failure.exception))
        with patch.object(local, "_native", side_effect=AssertionError):
            for db in ("", b"db", False, "invalid\0path"):
                with self.assertRaisesRegex(ValueError, "nonempty SQLite path"):
                    local.environment(db=db)

    def test_run_does_not_accept_caller_environment_metadata(self):
        with (
            patch.object(local, "_read_source", side_effect=AssertionError),
            patch.object(local, "_native", side_effect=AssertionError),
            redirect_stdout(StringIO()) as stdout,
            redirect_stderr(StringIO()) as stderr,
        ):
            with self.assertRaises(TypeError):
                local.run("unread.py", "db", environment_json=_RETAINED)
            with self.assertRaises(SystemExit) as exit_status:
                _local_cli.main(["run", "unread.py", "--db", "db", "--environment-json", _PRIVATE])
            self.assertEqual(exit_status.exception.code, 2)
            self.assertEqual(stdout.getvalue(), "")
            self.assertNotIn(_PRIVATE, stderr.getvalue())

    def test_help_does_not_collect_diagnostics(self):
        with (
            patch.object(local, "environment", side_effect=AssertionError),
            redirect_stdout(StringIO()) as stdout,
            self.assertRaises(SystemExit) as exit_status,
        ):
            _local_cli.main(["environment", "--help"])
        self.assertEqual(exit_status.exception.code, 0)
        self.assertIn("flow environment", stdout.getvalue())
        self.assertIn("--db PATH", stdout.getvalue())
