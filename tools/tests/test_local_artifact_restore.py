"""Public CLI/SDK boundary for restoring bytes under an existing ArtifactRef."""

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import unittest
from unittest.mock import patch

from flow_sdk import _local_cli, local


_TASK = "_Produce2"
_REF = {
    "format": "artifact-ref-v1",
    "backend": "local",
    "workspace_id": "workspace:r128:" + "a" * 32,
    "blob_digest": "sha256:" + "c" * 64,
    "byte_count": "2048",
}
_REPORT = {"version": 1, "task": _TASK, "artifact": _REF}
_ARGS = [_TASK, "link/../copy bytes", "--db", "preview db", "--artifact-root", "cas"]
_PG_ARGS = [*_ARGS[:2], "--postgres", *_ARGS[4:]]
_PRIVATE = "operator-private-detail"


def _result(message, status=0):
    return subprocess.CompletedProcess([], status, json.dumps(message).encode())


class LocalArtifactRestore(unittest.TestCase):
    def test_cli_and_sdk_send_same_source_free_path_only_request(self):
        for cli, selector, kwargs in (
            (_ARGS, ["--db", str(Path.cwd() / "preview db")], {"db": "preview db"}),
            (_PG_ARGS, ["--postgres"], {"postgres": True}),
        ):
            with self.subTest(selector=selector):
                self._check_requests(cli, selector, kwargs)

    def _check_requests(self, cli, selector, kwargs):
        native = [
            local._NATIVE,
            "artifact-restore",
            _TASK,
            str(Path.cwd() / _ARGS[1]),
            *selector,
            "--artifact-root",
            str(Path.cwd() / "cas"),
        ]
        with (
            patch.dict(os.environ, {"RUSTFLOW_POSTGRES_DSN": _PRIVATE}),
            patch.object(local, "_read_source", side_effect=AssertionError),
            patch.object(local, "_plan", side_effect=AssertionError),
            patch("builtins.open", side_effect=AssertionError),
            patch("io.open", side_effect=AssertionError),
            patch("os.open", side_effect=AssertionError),
            patch.object(local.subprocess, "run", return_value=_result(_REPORT)) as run,
        ):
            self.assertEqual(
                local.restore_artifact(
                    _TASK, Path(_ARGS[1]), artifact_root=Path("cas"), **kwargs
                ),
                _REPORT,
            )
            run.assert_called_once_with(
                native,
                input=None,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                check=False,
            )
            sdk_call = run.call_args
            run.reset_mock()
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main(["artifact-restore", *cli]), 0)
            self.assertEqual(json.loads(stdout.getvalue()), _REPORT)
            self.assertEqual(run.call_args_list, [sdk_call])

    def test_engine_report_is_bound_to_requested_run_and_slot(self):
        output = {"representation": "external", "digest": "sha256:" + "c" * 64}
        report = {"version": 1, "route": "engine", "run": "nightly", "task": _TASK,
                  "slot": "right", "found": "missing", "output": output}
        kwargs = {"db": "db", "slot": "right", "run_id": "nightly", "object_store": "s3.json"}
        with patch.object(local.subprocess, "run", return_value=_result(report)) as run:
            self.assertEqual(local.restore_artifact(_TASK, "copy", **kwargs), report)
        request = run.call_args.args[0]
        self.assertEqual(request[request.index("--run") + 1], "nightly")
        self.assertEqual(request[request.index("--object-store") + 1], str(Path.cwd() / "s3.json"))
        for invalid in (
            {**report, "run": "other"},
            {**report, "slot": "left"},
            {**report, "found": "replaced"},
            {**report, "output": {**output, "representation": "inline"}},
            {**report, "extra": True},
        ):
            with (
                self.subTest(invalid=invalid),
                patch.object(local.subprocess, "run", return_value=_result(invalid)),
                self.assertRaises(local.LocalCommandError),
            ):
                local.restore_artifact(_TASK, "copy", **kwargs)

    def test_engine_refusal_code_is_reported_and_other_stderr_is_not(self):
        for stderr, expected in (
            (b"flow-local: ENGINE_ARTIFACT_RESTORE_MISMATCH: the copy differs\n",
             "ENGINE_ARTIFACT_RESTORE_MISMATCH: the copy differs"),
            (_PRIVATE.encode(), "no usable artifact restoration report"),
        ):
            failed = subprocess.CompletedProcess([], 1, b"", stderr)
            with (
                self.subTest(stderr=stderr),
                patch.object(local.subprocess, "run", return_value=failed),
                self.assertRaises(local.LocalCommandError) as error,
            ):
                local.restore_artifact(_TASK, "copy", "db", artifact_root="root")
            self.assertIn(expected, str(error.exception))
            self.assertNotIn(_PRIVATE, str(error.exception))

    def test_sdk_rejects_malformed_names_paths_and_backend_before_launch(self):
        with patch.object(local.subprocess, "run") as run:
            for task in (None, b"read", "", "-name", "with-dash", "K", "a" * 65):
                with self.subTest(task=task), self.assertRaises(ValueError):
                    local.restore_artifact(task, "copy", "db", artifact_root="root")
            for key in ("file", "db", "artifact_root"):
                # Without either store the native command refuses the usage.
                for path in ((3, b"bytes", "", _PRIVATE + "\0") if key == "artifact_root"
                             else (None, 3, b"bytes", "", _PRIVATE + "\0")):
                    with self.subTest(key=key, path=path):
                        arguments = {"file": "copy", "db": "db", "artifact_root": "root"}
                        arguments[key] = path
                        with self.assertRaises(ValueError) as error:
                            local.restore_artifact(_TASK, **arguments)
                        self.assertNotIn(_PRIVATE, str(error.exception))
            for kwargs in ({}, {"db": "db", "postgres": True}, {"postgres": 1}):
                with self.subTest(backend=kwargs), self.assertRaises(ValueError):
                    local.restore_artifact(_TASK, "copy", artifact_root="root", **kwargs)
            run.assert_not_called()

    def test_json_acknowledgement_uses_the_retained_codec_limit(self):
        codec = {"id": "json", "version": 1, "max_bytes": 8192}
        artifact = {**_REF, "byte_count": "4096"}
        obj = {"artifact": artifact, "codec": codec}
        report = {"version": 1, "task": _TASK, "object": obj}
        for args, backend in ((_ARGS, {"db": "db"}), (_PG_ARGS, {"postgres": True})):
            with patch.object(local.subprocess, "run", return_value=_result(report)):
                self.assertEqual(local.restore_artifact(_TASK, "copy", artifact_root="root", **backend), report)
                with redirect_stdout(StringIO()) as stdout:
                    self.assertEqual(_local_cli.main(["artifact-restore", *args]), 0)
                self.assertEqual(json.loads(stdout.getvalue()), report)

            unsupported_codecs = [{"id": "custom", "module": "example_codec"}]
            if backend.get("postgres"):
                unsupported_codecs.append({"id": "pickle"})
            for invalid in (
                {**report, "artifact": artifact},
                {**report, "object": {**obj, "artifact": {**artifact, "backend": "s3"}}},
                {**report, "object": {**obj, "codec": {**codec, "max_bytes": 4095}}},
                *({**report, "object": {**obj, "codec": {**codec, **changed}}}
                  for changed in unsupported_codecs),
                {**report, "object": {**obj, "codec": {**codec, "version": 2}}},
                {**report, "object": {**obj, "extra": True}},
            ):
                with (
                    self.subTest(backend=backend, invalid=invalid),
                    patch.object(local.subprocess, "run", return_value=_result(invalid)) as run,
                    self.assertRaises(local.LocalCommandError),
                ):
                    local.restore_artifact(_TASK, "copy", artifact_root="root", **backend)
                run.assert_called_once()

    def test_named_acknowledgement_is_bound_to_requested_slot_and_builtin_codec(self):
        obj = {"artifact": _REF, "codec": {"id": "json", "version": 1, "max_bytes": 2048}}
        report = {"version": 1, "task": _TASK, "slot": "right", "object": obj}
        for codec, args, backend in (
            ("json", _ARGS, {"db": "db"}),
            ("pickle", _ARGS, {"db": "db"}),
            ("json", _PG_ARGS, {"postgres": True}),
        ):
            valid = {**report, "object": {**obj, "codec": {**obj["codec"], "id": codec}}}
            with (
                self.subTest(codec=codec, backend=backend),
                patch.object(local.subprocess, "run", return_value=_result(valid)) as run,
            ):
                self.assertEqual(
                    local.restore_artifact(_TASK, "copy", artifact_root="root", slot="right", **backend),
                    valid,
                )
                self.assertEqual(run.call_args.args[0][-2:], ["--slot", "right"])
                with redirect_stdout(StringIO()) as stdout:
                    self.assertEqual(_local_cli.main(["artifact-restore", *args, "--slot", "right"]), 0)
                self.assertEqual(json.loads(stdout.getvalue()), valid)
                self.assertEqual(run.call_args.args[0][-2:], ["--slot", "right"])
                with self.assertRaises(local.LocalCommandError):
                    local.restore_artifact(_TASK, "copy", artifact_root="root", **backend)
        pickle_report = {**report, "object": {**obj, "codec": {**obj["codec"], "id": "pickle"}}}
        with (
            patch.object(local.subprocess, "run", return_value=_result(pickle_report)),
            self.assertRaises(local.LocalCommandError),
        ):
            local.restore_artifact(_TASK, "copy", postgres=True, artifact_root="root", slot="right")
        for invalid in (
            _REPORT,
            {**report, "slot": "left"},
            {**report, "object": {**obj, "codec": {**obj["codec"], "id": "custom", "module": "codec"}}},
            {**report, "object": {**obj, "codec": {**obj["codec"], "id": "pickle", "version": 2}}},
            {**report, "object": {**obj, "codec": {**obj["codec"], "max_bytes": 2047}}},
        ):
            with (
                self.subTest(invalid=invalid),
                patch.object(local.subprocess, "run", return_value=_result(invalid)),
                self.assertRaises(local.LocalCommandError),
            ):
                local.restore_artifact(_TASK, "copy", "db", artifact_root="root", slot="right")

    def test_invalid_or_duplicate_slot_refuses_before_native_launch(self):
        with patch.object(local.subprocess, "run") as run:
            for invalid in ("", "result", "with-dash", False):
                with self.subTest(slot=invalid), self.assertRaises(ValueError):
                    local.restore_artifact(_TASK, "copy", "db", artifact_root="root", slot=invalid)
            for args in (
                [*_ARGS, "--slot", "right", "--slot", "right"],
                [*_PG_ARGS, "--slot", "result"],
            ):
                with redirect_stderr(StringIO()):
                    self.assertEqual(_local_cli.main(["artifact-restore", *args]), 2)
            run.assert_not_called()

    def test_cli_refuses_invalid_options_and_values_before_launch(self):
        with patch.object(local.subprocess, "run") as run:
            for args in (
                [_TASK],
                _ARGS[:4],
                [*_ARGS[:2], *_ARGS[4:]],
                _PG_ARGS[:3],
                [*_ARGS, "--postgres"],
                [*_PG_ARGS, _PRIVATE],
                [*_ARGS, "--python", _PRIVATE],
                [*_ARGS[:4], "--artifact", _PRIVATE],
            ):
                with (
                    self.subTest(args=args),
                    redirect_stderr(StringIO()) as stderr,
                    self.assertRaises(SystemExit) as error,
                ):
                    _local_cli.main(["artifact-restore", *args])
                self.assertEqual(error.exception.code, 2)
                self.assertNotIn(_PRIVATE, stderr.getvalue())
            for index in (0, 1, 3, 5):
                args = _ARGS.copy()
                args[index] = ""
                with (
                    self.subTest(index=index),
                    redirect_stdout(StringIO()) as stdout,
                    redirect_stderr(StringIO()),
                ):
                    self.assertEqual(_local_cli.main(["artifact-restore", *args]), 2)
                self.assertEqual(stdout.getvalue(), "")
            run.assert_not_called()

    def test_unusable_report_raises_without_resubmission_or_leaking_data(self):
        cases = {
            "nonzero": _result(_REPORT, 2),
            "signalled": _result(_REPORT, -15),
            "empty": subprocess.CompletedProcess([], 0, b""),
            "invalid UTF-8": subprocess.CompletedProcess([], 0, b"\xff"),
            "oversize": subprocess.CompletedProcess([], 0, b" " * (local._WIRE_LIMIT + 1)),
            "duplicate nested key": subprocess.CompletedProcess(
                [], 0, json.dumps(_REPORT).encode()[:-2] + b', "byte_count": "2048"}}'
            ),
            "bool version": _result({**_REPORT, "version": True}),
            "wrong version": _result({**_REPORT, "version": 2}),
            "wrong task": _result({**_REPORT, "task": _TASK.lower()}),
            "missing artifact": _result({"version": 1, "task": _TASK}),
            "extra field": _result({**_REPORT, "detail": _PRIVATE}),
            "bad artifact": _result({**_REPORT, "artifact": "not an object"}),
        }
        for key, value in (
            ("backend", "s3"),
            ("format", "artifact-ref-v2"),
            ("workspace_id", _PRIVATE),
            ("blob_digest", "sha256:" + "C" * 64),
            ("byte_count", "2049"),
            ("byte_count", "00"),
            ("byte_count", 2048),
            ("extra", _PRIVATE),
        ):
            cases[f"{key}={value}"] = _result({**_REPORT, "artifact": {**_REF, key: value}})
        for label, result in cases.items():
            result.stderr = _PRIVATE.encode()
            with (
                self.subTest(label=label),
                patch.object(local.subprocess, "run", return_value=result) as run,
                self.assertRaisesRegex(local.LocalCommandError, "artifact restoration report") as error,
            ):
                local.restore_artifact(_TASK, "copy", "db", artifact_root="root")
            self.assertNotIn(_PRIVATE, str(error.exception))
            run.assert_called_once()

    def test_cli_does_not_print_unvalidated_report_or_retry(self):
        result = _result({**_REPORT, "task": _PRIVATE})
        with (
            patch.object(local.subprocess, "run", return_value=result) as run,
            redirect_stdout(StringIO()) as stdout,
            redirect_stderr(StringIO()) as stderr,
        ):
            self.assertEqual(_local_cli.main(["artifact-restore", *_PG_ARGS]), 2)
        self.assertEqual(stdout.getvalue(), "")
        self.assertIn("invalid artifact restoration report", stderr.getvalue())
        self.assertNotIn(_PRIVATE, stderr.getvalue())
        run.assert_called_once()
