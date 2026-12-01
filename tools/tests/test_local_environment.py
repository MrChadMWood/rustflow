"""Focused SDK and CLI checks for source-free local environment diagnostics."""

from contextlib import redirect_stderr, redirect_stdout
from email import message_from_bytes
from importlib import metadata
from io import StringIO
import json
import os
from pathlib import Path
import platform
import sys
import tempfile
import unittest
from unittest.mock import patch

from flow_sdk import _local_cli, local


_NAME = "rustflow-local-preview"
_VERSION = "0.1.0.dev0+g0123456789abcdef0123456789abcdef01234567"
_PRIVATE = "postgresql://private-password@private-host/db"
_HEADERS = f"Metadata-Version: 2.4\nName: {_NAME}\n".encode()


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
            [_PRIVATE], ["--db", _PRIVATE], ["--postgres"], ["--json"], ["--output", _PRIVATE],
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
                local.environment(db=_PRIVATE)

    def test_help_does_not_collect_diagnostics(self):
        with (
            patch.object(local, "environment", side_effect=AssertionError),
            redirect_stdout(StringIO()) as stdout,
            self.assertRaises(SystemExit) as exit_status,
        ):
            _local_cli.main(["environment", "--help"])
        self.assertEqual(exit_status.exception.code, 0)
        self.assertIn("flow environment", stdout.getvalue())
