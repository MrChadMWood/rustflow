"""SDK and CLI boundary for source-free SQLite materialization restoration."""

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
import subprocess
import unittest
from unittest.mock import patch

from flow_sdk import _local_cli, local


_COMMAND = "artifact-restore-materialization"
_ASSET = "sales:Daily/Totals"
_REF = {
    "format": "artifact-ref-v1",
    "backend": "local",
    "workspace_id": "workspace:r128:" + "a" * 32,
    "blob_digest": "sha256:" + "b" * 64,
    "byte_count": "2048",
}
_REPORT = {
    "version": 1,
    "task": "_Produce2",
    "asset": _ASSET,
    "commit": "local:42",
    "artifact": _REF,
}
_FILE = "backup/../copy bytes"
_DB = "preview db"
_ROOT = "original cas"
_ARGS = [_ASSET, _FILE, "--db", _DB, "--artifact-root", _ROOT]
_PRIVATE = "operator-private-detail"


def _result(message, status=0):
    return subprocess.CompletedProcess(
        [], status, json.dumps(message).encode(), _PRIVATE.encode()
    )


class LocalMaterializationRestore(unittest.TestCase):
    def test_sdk_and_cli_send_same_source_free_request(self):
        cwd = Path.cwd()
        native = [
            local._NATIVE,
            _COMMAND,
            _ASSET,
            str(cwd / _FILE),
            "--db",
            str(cwd / _DB),
            "--artifact-root",
            str(cwd / _ROOT),
        ]
        with (
            patch.object(local, "_read_source", side_effect=AssertionError),
            patch.object(local, "_plan", side_effect=AssertionError),
            patch("builtins.open", side_effect=AssertionError),
            patch("io.open", side_effect=AssertionError),
            patch("os.open", side_effect=AssertionError),
            patch.object(local.subprocess, "run", return_value=_result(_REPORT)) as run,
        ):
            self.assertEqual(
                local.restore_materialization_artifact(
                    _ASSET, Path(_FILE), Path(_DB), artifact_root=Path(_ROOT)
                ),
                _REPORT,
            )
            run.assert_called_once_with(
                native,
                input=None,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                check=False,
            )
            sdk_call = run.call_args
            run.reset_mock()
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main([_COMMAND, *_ARGS]), 0)
            self.assertEqual(json.loads(stdout.getvalue()), _REPORT)
            self.assertEqual(run.call_args_list, [sdk_call])

    def test_sdk_requires_valid_asset_and_sqlite_paths(self):
        with patch.object(local.subprocess, "run") as run:
            for asset in (
                None,
                b"sales:key",
                "",
                "task",
                "sales:",
                "sales:/key",
                "sales:K",
                "-sales:key",
            ):
                with self.subTest(asset=asset), self.assertRaises(ValueError):
                    local.restore_materialization_artifact(
                        asset, _FILE, _DB, artifact_root=_ROOT
                    )
            for key in ("file", "db", "artifact_root"):
                for path in (None, 3, b"bytes", "", _PRIVATE + "\0"):
                    with self.subTest(key=key, path=path):
                        kwargs = {"file": _FILE, "db": _DB, "artifact_root": _ROOT}
                        kwargs[key] = path
                        with self.assertRaises(ValueError) as error:
                            local.restore_materialization_artifact(_ASSET, **kwargs)
                        self.assertNotIn(_PRIVATE, str(error.exception))
            with self.assertRaises(TypeError):
                local.restore_materialization_artifact(
                    _ASSET, _FILE, artifact_root=_ROOT
                )
            with self.assertRaises(TypeError):
                local.restore_materialization_artifact(
                    _ASSET, _FILE, _DB, postgres=True, artifact_root=_ROOT
                )
            run.assert_not_called()

    def test_cli_refuses_missing_or_unsupported_flags_before_launch(self):
        with patch.object(local.subprocess, "run") as run:
            for args in (
                _ARGS[:4],
                [*_ARGS[:2], *_ARGS[4:]],
                [*_ARGS[:2], "--postgres", *_ARGS[4:]],
                [*_ARGS, "--postgres"],
                [*_ARGS, "--source", _PRIVATE],
                [*_ARGS, "--asset", _PRIVATE],
                [*_ARGS[:4], "--artifact", _PRIVATE],
            ):
                with (
                    self.subTest(args=args),
                    redirect_stderr(StringIO()) as stderr,
                    self.assertRaises(SystemExit) as error,
                ):
                    _local_cli.main([_COMMAND, *args])
                self.assertEqual(error.exception.code, 2)
                self.assertNotIn(_PRIVATE, stderr.getvalue())
            run.assert_not_called()

    def test_rejects_unusable_native_report_without_resubmission(self):
        cases = {
            "nonzero": _result(_REPORT, 2),
            "signalled": _result(_REPORT, -15),
            "bool version": _result({**_REPORT, "version": True}),
            "wrong version": _result({**_REPORT, "version": 2}),
            "wrong task shape": _result({**_REPORT, "task": "sales:Totals"}),
            "wrong asset": _result({**_REPORT, "asset": _ASSET.lower()}),
            "wrong commit shape": _result({**_REPORT, "commit": "local:42\n"}),
            "missing commit": _result(
                {key: value for key, value in _REPORT.items() if key != "commit"}
            ),
            "extra member": _result({**_REPORT, "detail": _PRIVATE}),
            "wrong artifact shape": _result({**_REPORT, "artifact": []}),
        }
        for field, value in (
            ("format", "artifact-ref-v2"),
            ("backend", "s3"),
            ("workspace_id", _PRIVATE),
            ("blob_digest", "sha256:" + "B" * 64),
            ("byte_count", "2049"),
            ("byte_count", "00"),
            ("byte_count", 2048),
            ("extra", _PRIVATE),
        ):
            cases[f"artifact {field}={value}"] = _result(
                {**_REPORT, "artifact": {**_REF, field: value}}
            )
        for label, data in (
            ("empty", b""),
            ("not UTF-8", b"\xff"),
            ("oversize", b" " * (local._WIRE_LIMIT + 1)),
            (
                "duplicate top-level key",
                json.dumps(_REPORT).encode()[:-1] + b', "version": 1}',
            ),
            (
                "duplicate nested key",
                json.dumps(_REPORT).encode()[:-2] + b', "byte_count": "2048"}}',
            ),
        ):
            cases[label] = subprocess.CompletedProcess([], 0, data, _PRIVATE.encode())
        for label, result in cases.items():
            with (
                self.subTest(label=label),
                patch.object(local.subprocess, "run", return_value=result) as run,
                self.assertRaisesRegex(
                    local.LocalCommandError,
                    "materialization artifact restoration report",
                ) as error,
            ):
                local.restore_materialization_artifact(
                    _ASSET, _FILE, _DB, artifact_root=_ROOT
                )
            self.assertNotIn(_PRIVATE, str(error.exception))
            run.assert_called_once()

    def test_cli_does_not_print_or_retry_unusable_report(self):
        for result in (_result({**_REPORT, "asset": _PRIVATE}), _result(_REPORT, 2)):
            with (
                self.subTest(status=result.returncode),
                patch.object(local.subprocess, "run", return_value=result) as run,
                redirect_stdout(StringIO()) as stdout,
                redirect_stderr(StringIO()) as stderr,
            ):
                self.assertEqual(_local_cli.main([_COMMAND, *_ARGS]), 2)
            self.assertEqual(stdout.getvalue(), "")
            self.assertIn(
                "materialization artifact restoration report", stderr.getvalue()
            )
            self.assertNotIn(_PRIVATE, stderr.getvalue())
            run.assert_called_once()
