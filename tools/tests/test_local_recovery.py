"""Public CLI and SDK boundary for source-free local deployment recovery."""

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import unittest
from unittest.mock import patch

from flow_sdk import _local_cli, local


_OLD = "incarnation-old"
_NEW = "incarnation-new"
_INACTIVE = {"version": 1, "namespace": "preview", "incarnation": _OLD, "active": False}
_ACTIVE = {**_INACTIVE, "incarnation": _NEW, "active": True}
_DB = "source db"
_TARGET = "recovery db"
_ROOT = Path("/path with spaces/cas")
_PRIVATE = "operator-private-detail"
_STORE = Path("/path with spaces/object-store.json")


def _result(report, status=0):
    return subprocess.CompletedProcess([], status, json.dumps(report).encode(), _PRIVATE.encode())


class LocalRecovery(unittest.TestCase):
    def test_cli_and_sdk_send_identical_source_free_requests(self):
        for postgres in (False, True):
            selector = {"postgres": True} if postgres else {"db": Path(_DB)}
            cli = ["--postgres"] if postgres else ["--db", _DB]
            native = cli if postgres else ["--db", str(Path.cwd() / _DB)]
            self._check_request("status", cli, native, _INACTIVE, **selector)
            self._check_request("status", cli, native, _ACTIVE, **selector)
            cli = [*cli, "--expect-incarnation", _OLD]
            native = [*native, "--expect-incarnation", _OLD]
            self._check_request("deactivate", cli, native, _INACTIVE, _OLD, **selector)
            if postgres:
                for root in (None, _ROOT):
                    flags = [] if root is None else ["--artifact-root", str(root)]
                    self._check_request(
                        "copy", cli + flags, native + flags,
                        {**_INACTIVE, "incarnation": _NEW, "source_incarnation": _OLD},
                        expected_incarnation=_OLD, artifact_root=root, **selector,
                    )
            for verb, report in (("validate", _INACTIVE), ("activate", _ACTIVE)):
                self._check_request(verb, cli, native, report, _OLD, **selector)
                root = ["--artifact-root", str(_ROOT)]
                self._check_request(
                    verb, cli + root, native + root, report, _OLD, artifact_root=_ROOT, **selector
                )
                if postgres:
                    store = ["--object-store", str(_STORE)]
                    self._check_request(
                        verb, cli + store, native + store, report, _OLD, object_store=_STORE,
                        **selector,
                    )
        for root in (None, _ROOT):
            root_args = ["--artifact-root", str(root)] if root is not None else []
            self._check_request(
                "copy",
                ["--db", _DB, "--target-db", _TARGET, "--expect-incarnation", _OLD, *root_args],
                [
                    "--db", str(Path.cwd() / _DB), "--expect-incarnation", _OLD,
                    "--target-db", str(Path.cwd() / _TARGET), *root_args,
                ],
                _INACTIVE,
                Path(_DB), Path(_TARGET), _OLD,
                artifact_root=root,
            )

    def _check_request(self, action, cli, native, report, *args, **kwargs):
        command = "recovery-" + action
        with (
            self.subTest(command=command, cli=cli, report=report),
            patch.dict(os.environ, {"RUSTFLOW_POSTGRES_DSN": _PRIVATE}),
            patch.object(local, "_read_source", side_effect=AssertionError),
            patch.object(local, "_plan", side_effect=AssertionError),
            patch("builtins.open", side_effect=AssertionError),
            patch.object(local.subprocess, "run", return_value=_result(report)) as run,
        ):
            operation = getattr(local, "recovery_" + action)
            self.assertEqual(operation(*args, **kwargs), report)
            run.assert_called_once_with(
                [local._NATIVE, command, *native],
                input=None,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                # Captured to recognize an execution-engine refusal by name.
                stderr=subprocess.PIPE,
                check=False,
            )
            sdk_call = run.call_args
            run.reset_mock()
            with redirect_stdout(StringIO()) as stdout, redirect_stderr(StringIO()) as stderr:
                self.assertEqual(_local_cli.main([command, *cli]), 0)
            self.assertEqual(json.loads(stdout.getvalue()), report)
            self.assertEqual(stderr.getvalue(), "")
            self.assertEqual(run.call_args_list, [sdk_call])

    def test_invalid_cli_options_are_refused_without_launch_or_echo(self):
        expected = ["--expect-incarnation", _OLD]
        backend = ["--db", _DB]
        for args in (
            ["recovery-status"],
            ["recovery-status", *backend, "--postgres"],
            ["recovery-status", *backend, *expected],
            ["recovery-status", *backend, "--artifact-root", str(_ROOT)],
            ["recovery-deactivate", *backend],
            ["recovery-deactivate", *backend, *expected, "--artifact-root", str(_ROOT)],
            ["recovery-copy", *backend, *expected],
            ["recovery-copy", "--postgres", *expected, "--target-db", _TARGET],
            ["recovery-copy", *backend, *expected, "--target-db", _TARGET, "--postgres"],
            ["recovery-validate", "--postgres"],
            ["recovery-activate", *backend, "--expect-inc", _PRIVATE],
            ["recovery-activate", *backend, *expected, "--dsn", _PRIVATE],
        ):
            with (
                self.subTest(args=args),
                patch.object(local.subprocess, "run") as run,
                redirect_stdout(StringIO()) as stdout,
                redirect_stderr(StringIO()) as stderr,
                self.assertRaises(SystemExit) as error,
            ):
                _local_cli.main(args)
            self.assertEqual(error.exception.code, 2)
            self.assertNotIn(_PRIVATE, stderr.getvalue())
            self.assertEqual(stdout.getvalue(), "")
            run.assert_not_called()

    def test_object_store_requires_postgres_validate_or_activate_without_root(self):
        for operation, kwargs in (
            (local.recovery_validate, {"db": Path(_DB), "object_store": _STORE}),
            (local.recovery_activate, {"postgres": True, "object_store": _STORE,
                                       "artifact_root": _ROOT}),
            (local.recovery_validate, {"postgres": True, "object_store": "relative.json"}),
        ):
            with (
                self.subTest(kwargs=kwargs),
                patch.object(local.subprocess, "run", side_effect=AssertionError) as run,
            ):
                with self.assertRaises(ValueError):
                    operation(_OLD, **kwargs)
                run.assert_not_called()

    def test_invalid_sdk_selectors_are_refused_before_launch(self):
        for call in (
            lambda: local.recovery_status(),
            lambda: local.recovery_status(_DB, postgres=True),
            lambda: local.recovery_status(postgres=1),
            lambda: local.recovery_copy(None, _TARGET, _OLD),
            lambda: local.recovery_copy(_DB, None, _OLD),
            lambda: local.recovery_copy(_DB, "", _OLD),
            lambda: local.recovery_deactivate(None, _DB),
            lambda: local.recovery_deactivate(_PRIVATE + "\0", _DB),
            lambda: local.recovery_validate(_OLD, _DB, artifact_root=_PRIVATE),
            lambda: local.recovery_activate(_OLD, postgres=True, artifact_root=b"/bytes"),
        ):
            with (
                patch.object(local.subprocess, "run") as run,
                self.assertRaises(ValueError) as error,
            ):
                call()
            self.assertNotIn(_PRIVATE, str(error.exception))
            run.assert_not_called()

    def test_bad_mutation_acknowledgements_are_sanitized_and_never_retried(self):
        cases = {
            "copy": (lambda: local.recovery_copy(_DB, _TARGET, _OLD), _INACTIVE),
            "deactivate": (lambda: local.recovery_deactivate(_OLD, _DB), _INACTIVE),
            "activate": (lambda: local.recovery_activate(_OLD, postgres=True), _ACTIVE),
        }
        for verb, (call, report) in cases.items():
            for result in (
                _result(report, status=2),
                _result(report, status=-15),
                subprocess.CompletedProcess([], 0, b"", _PRIVATE.encode()),
                subprocess.CompletedProcess([], 0, b"\xff"),
                subprocess.CompletedProcess([], 0, b" " * (local._WIRE_LIMIT + 1)),
                subprocess.CompletedProcess([], 0, b'{"active":true,"active":false}'),
                _result({**report, "version": True}),
                _result({**report, "namespace": 1}),
                _result({**report, "incarnation": None}),
                _result({**report, "active": int(report["active"])}),
                _result({**report, "active": not report["active"]}),
                _result({**report, "incarnation": _OLD if verb == "activate" else _NEW}),
                _result({**report, "detail": _PRIVATE}),
            ):
                with (
                    self.subTest(verb=verb, status=result.returncode, stdout=result.stdout[:128]),
                    patch.object(local.subprocess, "run", return_value=result) as run,
                    self.assertRaisesRegex(local.LocalCommandError, "outcome unknown") as error,
                ):
                    call()
                self.assertNotIn(_PRIVATE, str(error.exception))
                run.assert_called_once()

    def test_engine_deployment_runs_the_matching_restore_verb(self):
        refusal = subprocess.CompletedProcess(
            [], 2, b"", b"flow-local: ENGINE_RECOVERY_FORM: the store is an execution-engine "
            b"deployment, restored with `flow restore`. Run: flow restore validate; nothing was written",
        )
        engine = {**_INACTIVE, "route": "engine", "cutoffs": [], "problems": []}
        root = ["--artifact-root", str(_ROOT)]
        with patch.object(local.subprocess, "run", side_effect=[refusal, _result(engine)]) as run:
            self.assertEqual(local.recovery_validate(_OLD, _DB, artifact_root=_ROOT), engine)
        self.assertEqual(run.call_count, 2)
        self.assertEqual(
            run.call_args.args[0],
            [local._NATIVE, "restore", "validate", "--db", str(Path.cwd() / _DB),
             "--expect-incarnation", _OLD, *root],
        )
        # Validation problems are an error that names each of them.
        damaged = _result({**engine, "problems": ["producer: missing object"]}, status=1)
        with (
            patch.object(local.subprocess, "run", side_effect=[refusal, damaged]),
            self.assertRaisesRegex(local.LocalCommandError, "1 problem.*producer: missing object"),
        ):
            local.recovery_validate(_OLD, _DB, artifact_root=_ROOT)
        # An engine refusal of the restore verb itself is reported by name.
        refused = subprocess.CompletedProcess(
            [], 2, b"", b"flow-local: ENGINE_RESTORE_INCARNATION: wrong incarnation; nothing was written",
        )
        with (
            patch.object(local.subprocess, "run", side_effect=[refusal, refused]),
            self.assertRaisesRegex(local.LocalCommandError, "ENGINE_RESTORE_INCARNATION"),
        ):
            local.recovery_validate(_OLD, _DB)

    def test_validate_rejects_active_and_mismatched_incarnations(self):
        for report in ({**_INACTIVE, "active": True}, {**_INACTIVE, "incarnation": _NEW}):
            with (
                patch.object(local.subprocess, "run", return_value=_result(report)) as run,
                self.assertRaisesRegex(local.LocalCommandError, "invalid recovery-validate report"),
            ):
                local.recovery_validate(_OLD, _DB)
            run.assert_called_once()

    def test_cli_never_prints_invalid_mutation_response(self):
        report = _result({**_ACTIVE, "detail": _PRIVATE})
        with (
            patch.object(local.subprocess, "run", return_value=report) as run,
            redirect_stdout(StringIO()) as stdout,
            redirect_stderr(StringIO()) as stderr,
        ):
            self.assertEqual(_local_cli.main([
                "recovery-activate", "--postgres", "--expect-incarnation", _OLD,
            ]), 2)
        run.assert_called_once()
        self.assertEqual(stdout.getvalue(), "")
        self.assertIn("outcome unknown", stderr.getvalue())
        self.assertNotIn(_PRIVATE, stderr.getvalue())
