"""Public local materialization SDK/CLI request and report boundaries."""

from contextlib import redirect_stderr, redirect_stdout
from functools import wraps
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from flow_sdk import _local_cli, local


_TASK = "produce"
_ASSET = "warehouse:daily/march"
_SOURCE = f'''from flow_sdk.local import task

@task(assets=[{_ASSET!r}])
def {_TASK}():
    return b"data"
'''
_PRIVATE = "private-native-detail"
_DB = "state db"
_REF = {
    "format": "artifact-ref-v1",
    "backend": "local",
    "workspace_id": "workspace:r128:" + "a" * 32,
    "blob_digest": "sha256:" + "b" * 64,
    "byte_count": "2048",
}
_EVIDENCE = {
    "id": "materialization:sha256:" + "c" * 64,
    "commit": "commit:sha256:" + "d" * 64,
    "artifact": _REF,
}
_FAILED = {"version": 1, "task": _TASK, "asset": _ASSET, "status": "failed"}
_SUCCESS = {**_FAILED, "status": "succeeded", "materialization": _EVIDENCE}
_OTHER = "warehouse:monthly"
_MULTI_SOURCE = _SOURCE.replace(f"[{_ASSET!r}]", repr([_OTHER, _ASSET])).replace(
    'b"data"', f'{{{_OTHER!r}: b"", {_ASSET!r}: b"x" * 2048}}'
)
_MULTI_EVIDENCE = {
    _ASSET: _EVIDENCE,
    _OTHER: {
        **_EVIDENCE,
        "id": "materialization:sha256:" + "e" * 64,
        "artifact": {**_REF, "byte_count": "0"},
    },
}
_MULTI_SUCCESS = {**_FAILED, "status": "succeeded", "materializations": _MULTI_EVIDENCE}


def _reply(report, status=0):
    return subprocess.CompletedProcess([], status, json.dumps(report).encode(), _PRIVATE.encode())


def _both_backends(test):
    @wraps(test)
    def exercise(self):
        for postgres in (False, True):
            with self.subTest(postgres=postgres):
                self._select_backend(postgres)
                test(self)
    return exercise


class LocalMaterialization(unittest.TestCase):
    def setUp(self):
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = scratch / "trusted source.py"
        self.root = scratch / "private cas"
        self.enterContext(patch.dict(os.environ, RUSTFLOW_POSTGRES_DSN=_PRIVATE))

    def _select_backend(self, postgres):
        self.source.write_text(_SOURCE, encoding="utf-8")
        self.postgres = postgres
        self.selection = {"postgres": True} if postgres else {"db": _DB}
        backend = ["--postgres"] if postgres else ["--db", _DB]
        self.native_backend = ["--postgres"] if postgres else ["--db", os.path.abspath(_DB)]
        self.cli = ["materialize", str(self.source), *backend, "--artifact-root", str(self.root)]
        self.inspect_cli = ["inspect-materialization", _ASSET, *backend]

    @_both_backends
    def test_materialize_sdk_and_cli_send_the_existing_artifact_plan(self):
        with patch.object(local.subprocess, "run", return_value=_reply(_SUCCESS)) as run:
            self.assertEqual(
                local.materialize(self.source, artifact_root=self.root, **self.selection), _SUCCESS
            )
            run.assert_called_once()
            sdk_call = run.call_args
            self.assertEqual(sdk_call.args, ([
                local._NATIVE, "materialize", *self.native_backend,
                "--artifact-root", str(self.root), "--python", os.path.abspath(sys.executable),
                "--workers", "1",
            ],))
            self.assertEqual(json.loads(sdk_call.kwargs["input"]), {
                "version": 1, "source": _SOURCE, "artifacts": True,
                "tasks": [{"name": _TASK, "inputs": {}, "assets": [_ASSET]}],
            })
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main(self.cli), 0)
            self.assertEqual(json.loads(stdout.getvalue()), _SUCCESS)
            self.assertEqual(run.call_args_list, [sdk_call, sdk_call])

    @_both_backends
    def test_multi_uses_same_public_plan_and_inspect_names_the_requested_key(self):
        self.source.write_text(_MULTI_SOURCE, encoding="utf-8")
        report = {**_MULTI_SUCCESS, "asset": _OTHER}
        with patch.object(local.subprocess, "run", return_value=_reply(_MULTI_SUCCESS)) as run:
            self.assertEqual(
                local.materialize(self.source, artifact_root=self.root, **self.selection),
                _MULTI_SUCCESS,
            )
            self.assertEqual(json.loads(run.call_args.kwargs["input"]), {
                "version": 1, "source": _MULTI_SOURCE, "artifacts": True,
                "tasks": [{"name": _TASK, "inputs": {}, "assets": [_ASSET, _OTHER]}],
            })
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main(self.cli), 0)
            self.assertEqual(json.loads(stdout.getvalue()), _MULTI_SUCCESS)
            run.return_value = _reply(report)
            self.assertEqual(local.inspect_materialization(_OTHER, **self.selection), report)
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main(["inspect-materialization", _OTHER, *self.native_backend]), 0)
            self.assertEqual(json.loads(stdout.getvalue()), report)

    @_both_backends
    def test_asset_declaration_still_uses_ordinary_run(self):
        self.source.write_text(_MULTI_SOURCE, encoding="utf-8")
        db = None if self.postgres else _DB
        args, frame = local._run_request(
            self.source, db, 1, postgres=self.postgres, artifact_root=self.root
        )
        self.assertEqual(args[0], "run")
        self.assertEqual(json.loads(frame)["tasks"], [
            {"name": _TASK, "inputs": {}, "assets": [_ASSET, _OTHER]},
        ])
        with patch.object(local.subprocess, "run", return_value=_reply({})) as run:
            self.assertEqual(_local_cli.main(["run", str(self.source), *self.native_backend]), 0)
        self.assertEqual(run.call_args.args[0][1], "run")
        self.assertNotIn("artifacts", json.loads(run.call_args.kwargs["input"]))

    @_both_backends
    def test_unsupported_sources_and_paths_refuse_before_launch(self):
        declaration = f"assets=[{_ASSET!r}]"
        with patch.object(local.subprocess, "run") as run:
            for source, error in (
                (_SOURCE.replace(f"@task({declaration})", "@task"), "one to four declared assets"),
                (_SOURCE.replace(declaration, "assets=['a:a', 'a:b', 'a:c', 'a:d', 'a:e']"),
                 "one to four declared assets"),
                (_SOURCE.replace(declaration, f"{declaration}, retry={{'delay_ms': 1}}"), "no inputs, after, or retry"),
                (_SOURCE + "\n@task\ndef upstream():\n    return 1\n", "exactly one task"),
                (_SOURCE.replace(declaration, f"{declaration}, after=['produce']"), "contains a cycle"),
                (_SOURCE.replace(declaration, f"{declaration}, inputs={{'x': 'produce'}}")
                        .replace("produce()", "produce(x)"), "contains a cycle"),
                *(
                    (_SOURCE.replace(declaration, f"{declaration}, {option}"), "accepts only")
                    for option in ("protected=True", "partitions=[]", "checks=[]", "logical_version='v'")
                ),
            ):
                with self.subTest(source=source):
                    self.source.write_text(source, encoding="utf-8")
                    with self.assertRaisesRegex(ValueError, error):
                        local.materialize(self.source, artifact_root=self.root, **self.selection)
                    with redirect_stderr(StringIO()) as stderr, redirect_stdout(StringIO()) as stdout:
                        self.assertEqual(_local_cli.main(self.cli), 2)
                    self.assertIn(error, stderr.getvalue())
                    self.assertEqual(stdout.getvalue(), "")
            self.source.write_text(_SOURCE, encoding="utf-8")
            for root in (None, "", b"/bytes", "relative/root", "/nul\0"):
                with self.subTest(root=root), self.assertRaisesRegex(ValueError, "absolute path"):
                    local.materialize(self.source, artifact_root=root, **self.selection)
            for asset in (None, b"warehouse:daily", "warehouse:/daily", "warehouse:bad-key", "K:bad"):
                with self.subTest(asset=asset), self.assertRaises(ValueError):
                    local.inspect_materialization(asset, **self.selection)
            for command in (
                self.cli[:-2],  # Artifact root is required.
                self.cli[:2] + self.cli[-2:], self.inspect_cli[:2],  # Backend is required.
                *([*self.cli, *flags] for flags in (
                    ("--placement", "placement.json"), ("--workers", "2"),
                    ("--python", "python3"), ("--retry", "1"), ("--resume",),
                    ("--from-db", "parent.db"), ("--target-database", "target"),
                )),
                [*self.inspect_cli, "--artifact-root", str(self.root)],
                [*self.inspect_cli, "--placement", "placement.json"],
            ):
                self._assert_invalid_cli_args(command)
            for option in ({"placement": {}}, {"workers": 2}):
                with self.assertRaises(TypeError):
                    local.materialize(self.source, artifact_root=self.root, **self.selection, **option)
            run.assert_not_called()

    @_both_backends
    def test_refuses_mixed_backends_before_reading_source_or_launching(self):
        with (
            patch.object(local, "_read_source", side_effect=AssertionError),
            patch.object(local.subprocess, "run") as run,
        ):
            for selection, error in (
                ({"db": _DB, "postgres": True}, "select exactly one"),
                ({}, "select exactly one"),
                ({"postgres": 1}, "must be True or False"),
            ):
                with self.subTest(selection=selection):
                    with self.assertRaisesRegex(ValueError, error):
                        local.materialize(self.source, artifact_root=self.root, **selection)
                    with self.assertRaisesRegex(ValueError, error):
                        local.inspect_materialization(_ASSET, **selection)
            other_backend = ["--db", _DB] if self.postgres else ["--postgres"]
            self._assert_invalid_cli_args([*self.cli, *other_backend])
            self._assert_invalid_cli_args([*self.inspect_cli, *other_backend])
            run.assert_not_called()

    @_both_backends
    def test_inspect_is_passive_and_reports_all_native_states(self):
        with (
            patch.object(local, "_read_source", side_effect=AssertionError),
            patch.object(local, "_plan", side_effect=AssertionError),
            patch("builtins.open", side_effect=AssertionError),
            patch("io.open", side_effect=AssertionError),
            patch("os.open", side_effect=AssertionError),
        ):
            for report in (
                _SUCCESS,
                *({**_FAILED, "status": status} for status in ("failed", "pending", "in_flight", "held")),
            ):
                with self.subTest(report=report), patch.object(
                    local.subprocess, "run", return_value=_reply(report)
                ) as run:
                    self.assertEqual(local.inspect_materialization(_ASSET, **self.selection), report)
                    run.assert_called_once_with(
                        [local._NATIVE, "inspect-materialization", _ASSET, *self.native_backend],
                        input=None, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                        stderr=subprocess.DEVNULL, check=False,
                    )
                    sdk_call = run.call_args
                    with redirect_stdout(StringIO()) as stdout:
                        self.assertEqual(_local_cli.main(self.inspect_cli), 0)
                    self.assertEqual(json.loads(stdout.getvalue()), report)
                    self.assertEqual(run.call_args_list, [sdk_call, sdk_call])

    @_both_backends
    def test_definitive_failure_is_the_only_status_one(self):
        with patch.object(local.subprocess, "run", return_value=_reply(_FAILED, 1)) as run:
            with self.assertRaises(local.LocalRunIncomplete) as error:
                local.materialize(self.source, artifact_root=self.root, **self.selection)
            self.assertEqual(error.exception.report, _FAILED)
            run.assert_called_once()
            with redirect_stdout(StringIO()) as stdout, redirect_stderr(StringIO()) as stderr:
                self.assertEqual(_local_cli.main(self.cli), 1)
            self.assertEqual(json.loads(stdout.getvalue()), _FAILED)
            self.assertEqual(stderr.getvalue(), "")
            self.assertEqual(run.call_count, 2)

    @_both_backends
    def test_bad_report_is_not_printed_or_retried(self):
        common = [
            _reply(_SUCCESS, 2),
            _reply(_SUCCESS, -15),
            _reply({**_SUCCESS, "version": True}),
            _reply({**_SUCCESS, "task": "invalid-task"}),
            _reply({**_SUCCESS, "asset": "other:key"}),
            _reply({**_SUCCESS, "status": "held"}),
            _reply({**_FAILED, "status": "succeeded"}),
            _reply({**_FAILED, "status": []}),
            _reply({**_SUCCESS, "extra": _PRIVATE}),
            _reply({**_SUCCESS, "materialization": None}),
            _reply({**_SUCCESS, "materialization": {**_EVIDENCE, "extra": _PRIVATE}}),
            _reply({**_SUCCESS, "materialization": {**_EVIDENCE, "id": _REF["blob_digest"]}}),
            _reply({**_SUCCESS, "materialization": {**_EVIDENCE, "commit": "commit!"}}),
            subprocess.CompletedProcess([], 0, b"\xff"),
            subprocess.CompletedProcess([], 0, b" " * (local._WIRE_LIMIT + 1)),
            subprocess.CompletedProcess([], 0, b'{"version":1,' + json.dumps(_SUCCESS).encode()[1:]),
        ]
        for key, value in (
            ("backend", "s3"), ("blob_digest", "sha256:" + "B" * 64),
            ("workspace_id", _PRIVATE), ("byte_count", "2049"),
            ("byte_count", "00"), ("byte_count", 2048),
        ):
            common.append(_reply({**_SUCCESS, "materialization": {
                **_EVIDENCE, "artifact": {**_REF, key: value},
            }}))
        for result in common:
            for command in (self.cli, self.inspect_cli):
                self._assert_cli_rejected(command, result)
        for result in (
            _reply({**_SUCCESS, "task": "wrong_task"}),
            _reply(_SUCCESS, 1),
            _reply(_FAILED, 0),
            _reply({**_FAILED, "status": "held"}, 1),
        ):
            self._assert_cli_rejected(self.cli, result)
        self._assert_cli_rejected(self.inspect_cli, _reply(_FAILED, 1))

    @_both_backends
    def test_failed_multi_report_also_has_no_evidence(self):
        self.source.write_text(_MULTI_SOURCE, encoding="utf-8")
        with patch.object(local.subprocess, "run", return_value=_reply(_FAILED, 1)):
            with self.assertRaises(local.LocalRunIncomplete) as error:
                local.materialize(self.source, artifact_root=self.root, **self.selection)
            self.assertEqual(error.exception.report, _FAILED)

    @_both_backends
    def test_bad_multi_reports_reject_the_entire_response(self):
        self._assert_cli_rejected(self.cli, _reply(_MULTI_SUCCESS))  # A single-key run.
        self.source.write_text(_MULTI_SOURCE, encoding="utf-8")
        other = _MULTI_EVIDENCE[_OTHER]

        def entries(second):
            return {**_MULTI_EVIDENCE, _OTHER: second}

        for evidence in (
            None, [], {_ASSET: _EVIDENCE},
            {_OTHER: other, "valid:other": _EVIDENCE},  # Missing the top-level key.
            {_ASSET: _EVIDENCE, "invalid-key": other},
            {f"ns:k{i}": other for i in range(5)} | {_ASSET: _EVIDENCE},
            entries({**other, "id": _EVIDENCE["id"]}),
            entries({**other, "commit": "other:commit"}),
            entries({**other, "artifact": {**other["artifact"], "byte_count": "1"}}),
            entries({**other, "extra": _PRIVATE}),
        ):
            result = _reply({**_MULTI_SUCCESS, "materializations": evidence})
            for command in (self.cli, self.inspect_cli):
                self._assert_cli_rejected(command, result)

        both_shapes = _reply({**_MULTI_SUCCESS, "materialization": _EVIDENCE})
        duplicate = subprocess.CompletedProcess([], 0, json.dumps(_MULTI_SUCCESS).replace(
            f'"materializations": {{"{_ASSET}"',
            f'"materializations": {{"{_ASSET}": null, "{_ASSET}"',
        ).encode())
        for command in (self.cli, self.inspect_cli):
            self._assert_cli_rejected(command, both_shapes)
            self._assert_cli_rejected(command, duplicate)
            self._assert_cli_rejected(command, _reply({
                **_MULTI_SUCCESS, "status": "failed",
            }, 1 if command == self.cli else 0))

        for result in (
            _reply(_SUCCESS),
            _reply({**_MULTI_SUCCESS, "asset": _OTHER}),
            _reply({**_MULTI_SUCCESS, "materializations": {_ASSET: _EVIDENCE, "valid:other": other}}),
        ):
            self._assert_cli_rejected(self.cli, result)

    @_both_backends
    def test_subprocess_error_does_not_claim_non_commit(self):
        with (
            patch.object(local.subprocess, "run", side_effect=OSError(_PRIVATE)) as run,
            redirect_stdout(StringIO()) as stdout,
            redirect_stderr(StringIO()) as stderr,
        ):
            self.assertEqual(_local_cli.main(self.cli), 2)
            self.assertEqual(stdout.getvalue(), "")
            self.assertIn("outcome unknown", stderr.getvalue())
            self.assertNotIn(_PRIVATE, stderr.getvalue())
            run.assert_called_once()

    def _assert_invalid_cli_args(self, command):
        with (
            self.subTest(command=command),
            redirect_stderr(StringIO()) as stderr,
            self.assertRaises(SystemExit) as error,
        ):
            _local_cli.main(command)
        self.assertEqual(error.exception.code, 2)
        self.assertNotIn(_PRIVATE, stderr.getvalue())

    def _assert_cli_rejected(self, command, result):
        with (
            self.subTest(verb=command[0], status=result.returncode),
            patch.object(local.subprocess, "run", return_value=result) as run,
            redirect_stdout(StringIO()) as stdout,
            redirect_stderr(StringIO()) as stderr,
        ):
            self.assertEqual(_local_cli.main(command), 2)
            self.assertEqual(stdout.getvalue(), "")
            self.assertIn("materialization report", stderr.getvalue())
            self.assertNotIn(_PRIVATE, stderr.getvalue())
            self.assertEqual("outcome unknown" in stderr.getvalue(), command[0] == "materialize")
            run.assert_called_once()
