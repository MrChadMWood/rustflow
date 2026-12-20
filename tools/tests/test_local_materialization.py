"""Public local materialization SDK/CLI request and report boundaries."""

from contextlib import redirect_stderr, redirect_stdout
from functools import wraps
from io import StringIO
from itertools import product
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from flow_sdk import _local_cli, local
from local_plan_check import admit_checks, assert_cli_refused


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
_EMPTY_SOURCE = _SOURCE.replace("import task", "import task, COMPLETED_EMPTY").replace(
    'b"data"', "COMPLETED_EMPTY"
)
_EMPTY_SUCCESS = {
    **_FAILED, "status": "succeeded", "completed_empty": {"commit": _EVIDENCE["commit"]},
}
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
_MIXED_SOURCE = _MULTI_SOURCE.replace("import task", "import task, COMPLETED_EMPTY").replace(
    'b""', "COMPLETED_EMPTY"
)
_MIXED_OUTPUTS = {
    "materialized": {_ASSET: _EVIDENCE},
    "completed_empty": {_OTHER: {"commit": _EVIDENCE["commit"]}},
}
_MIXED_SUCCESS = {**_FAILED, "status": "succeeded", "mixed_outputs": _MIXED_OUTPUTS}
_SUBSET_SOURCE = f'''from flow_sdk.local import task

@task(assets={[_OTHER, _ASSET]!r}, subsettable=True)
def produce(requested_asset):
    return requested_asset.encode()
'''
_SELECTION = {"declared_assets": [_ASSET, _OTHER], "requested_assets": [_OTHER]}
_SELECTED_FAILED = {**_FAILED, "asset": _OTHER, "selection": _SELECTION}
_SELECTED_SUCCESS = {**_SELECTED_FAILED, "status": "succeeded", "materialization": _EVIDENCE}
_UNREQUESTED = {**_SELECTED_FAILED, "asset": _ASSET, "status": "unrequested"}
_THIRD = "warehouse:annual"
_PAIR_DECLARED = [_THIRD, _ASSET, _OTHER]
_PAIR_KEYS = [_ASSET, _OTHER]
_PAIR_FLAGS = ["--asset", _OTHER, "--asset", _ASSET]
_PAIR_SOURCE = _SUBSET_SOURCE.replace(
    repr([_OTHER, _ASSET]), repr([_OTHER, _THIRD, _ASSET])
).replace("requested_asset", "requested_assets").replace(
    "requested_assets.encode()", "{key: key.encode() for key in requested_assets}"
)
_PAIR_SELECTION = {"declared_assets": _PAIR_DECLARED, "requested_assets": _PAIR_KEYS}
_PAIR_FAILED = {**_FAILED, "selection": _PAIR_SELECTION}
_PAIR_SUCCESS = {**_MULTI_SUCCESS, "selection": _PAIR_SELECTION}
_PAIR_UNREQUESTED = {**_PAIR_FAILED, "asset": _THIRD, "status": "unrequested"}
_FOLLOWERS = '''
@task(after=['produce'])
def left():
    return False

@task(after=['left', 'right'])
def join():
    return 7

@task(after=['produce'])
def right():
    return None
'''
_IMPORT, _PRODUCER = _MULTI_SOURCE.split("\n\n", 1)
_DAG_SOURCE = f"{_IMPORT}\n{_FOLLOWERS}\n{_PRODUCER}"
_DOWNSTREAM = {
    "join": {"status": "succeeded", "value": 7},
    "right": {"status": "succeeded", "value": None},
    "left": {"status": "succeeded", "value": False},
}
_DAG_SUCCESS = {"version": 1, "producer": _MULTI_SUCCESS, "downstream": _DOWNSTREAM}
_BLOCKED = {"status": "blocked"}
_FOLLOWER_FAILED = {"status": "failed"}
_PENDING = {**_FAILED, "status": "pending"}
_GATED_PAIR = _MULTI_SOURCE.replace("@task(assets=", "@task(after=['gate'], assets=") + '''
@task
def gate():
    return False
'''
_GATED_FOLLOWER = '''
@task(after=['gate', 'produce'])
def follow():
    return None
'''
_GATED_FOLLOWERS = _GATED_FOLLOWER + '''
@task(after=['gate', 'follow'])
def last():
    return 7
'''
_GATED_SOURCE = _GATED_PAIR + _GATED_FOLLOWERS
_GATED_ORDINARY = {
    "gate": {"status": "succeeded", "value": False},
    "follow": {"status": "succeeded", "value": None},
    "last": {"status": "succeeded", "value": 7},
}
_GATED_FAILURE = {
    "version": 1,
    "producer": _PENDING,
    "downstream": {"gate": _FOLLOWER_FAILED, "follow": _BLOCKED, "last": _BLOCKED},
}
_SCALAR_PAIR = _SOURCE.replace("@task(assets=", "@task(inputs={'seed': 'gate'}, assets=").replace(
    "produce()", "produce(*, seed)"
) + '''
@task
def gate():
    return False
'''
_SCALAR_SOURCE = _SCALAR_PAIR + _GATED_FOLLOWERS
_SCALAR_MULTI_PAIR = _GATED_PAIR.replace("after=['gate']", "inputs={'seed': 'gate'}").replace(
    "produce()", "produce(*, seed)"
)
_SCALAR_MULTI_SOURCE = _SCALAR_MULTI_PAIR + _GATED_FOLLOWERS
_SECOND_ROOT = "\n@task\ndef second():\n    return None\n"
_TWO_BINDINGS = "{'seed': 'gate', 'other': 'second'}"
_TWO_SCALAR_PAIR = _SCALAR_PAIR.replace("{'seed': 'gate'}", _TWO_BINDINGS).replace(
    "*, seed", "*, seed, other"
) + _SECOND_ROOT
_TWO_SCALAR_FOLLOWER = _GATED_FOLLOWER.replace("['gate', 'produce']", "['gate', 'second', 'produce']")
_TWO_SCALAR_SOURCE = _TWO_SCALAR_PAIR + _TWO_SCALAR_FOLLOWER
_TWO_SCALAR_ORDINARY = {
    "gate": {"status": "succeeded", "value": False},
    "second": {"status": "succeeded", "value": None},
    "follow": {"status": "succeeded", "value": None},
}
_TWO_SCALAR_REPORT = {"version": 1, "producer": _SUCCESS, "downstream": _TWO_SCALAR_ORDINARY}
_ARTIFACT_SOURCE = _SCALAR_SOURCE.replace("return False", 'return b"abc"').replace(
    'return b"data"', "return seed[::-1]"
)
_ARTIFACT_GATE = {
    "status": "succeeded",
    "artifact": {**_REF, "blob_digest": "sha256:" + "f" * 64, "byte_count": "3"},
}
_ARTIFACT_REPORT = {
    "version": 1,
    "producer": _SUCCESS,
    "downstream": {**_GATED_ORDINARY, "gate": _ARTIFACT_GATE},
}


def _artifact_batch_case(assets):
    source = (
        _ARTIFACT_SOURCE.replace("return seed[::-1]", f"return {{**dict.fromkeys({assets!r}, b''), {_ASSET!r}: seed}}")
        .replace(repr([_ASSET]), repr(assets[::-1]))
        .replace('return b"abc"', 'return b"x" * 2048')
    )
    evidence = {**_MULTI_EVIDENCE}
    for index, key in enumerate(assets[2:], 1):
        evidence[key] = {
            **_MULTI_EVIDENCE[_OTHER], "id": "materialization:sha256:" + str(index) * 64,
        }
    return source, {
        **_ARTIFACT_REPORT,
        "producer": {**_MULTI_SUCCESS, "materializations": evidence},
        "downstream": {**_GATED_ORDINARY, "gate": {
            **_ARTIFACT_GATE, "artifact": {**_ARTIFACT_GATE["artifact"], "byte_count": "2048"},
        }},
    }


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
        admit_checks(self)
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = scratch / "trusted source.py"
        self.root = scratch / "private cas"
        self.enterContext(patch.dict(os.environ, RUSTFLOW_POSTGRES_DSN=_PRIVATE))

    def _select_backend(self, postgres):
        self.source.write_text(_SOURCE, encoding="utf-8")
        self.postgres = postgres
        self.selection = {"postgres": True} if postgres else {"db": _DB}
        self.cli_backend = ["--postgres"] if postgres else ["--db", _DB]
        self.native_backend = ["--postgres"] if postgres else ["--db", os.path.abspath(_DB)]
        self.cli = ["materialize", str(self.source), *self.cli_backend, "--artifact-root", str(self.root)]
        self.inspect_cli = ["inspect-materialization", _ASSET, *self.cli_backend]

    @_both_backends
    def test_mixed_sdk_and_cli_pin_marker_and_inspect_exact_batch_by_either_key(self):
        self.source.write_text(_MIXED_SOURCE, encoding="utf-8")
        cli = ["local", *self.cli, "--empty-asset", _OTHER]
        options = {"artifact_root": self.root, "empty_asset": _OTHER, **self.selection}
        with patch.object(local.subprocess, "run", return_value=_reply(_MIXED_SUCCESS)) as run:
            self.assertEqual(local.materialize(self.source, **options), _MIXED_SUCCESS)
            sdk_call = run.call_args
            self.assertEqual(sdk_call.args, ([
                local._NATIVE, "materialize", *self.native_backend, "--artifact-root", str(self.root),
                "--python", os.path.abspath(sys.executable), "--workers", "1",
            ],))
            self.assertEqual(json.loads(sdk_call.kwargs["input"]), {
                "version": 1, "source": _MIXED_SOURCE, "artifacts": True, "empty_asset": _OTHER,
                "tasks": [{"name": _TASK, "inputs": {}, "assets": [_ASSET, _OTHER]}],
            })
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main(cli), 0)
            self.assertEqual(json.loads(stdout.getvalue()), _MIXED_SUCCESS)
            self.assertEqual(run.call_args_list, [sdk_call, sdk_call])

        with patch.object(local.subprocess, "run", return_value=_reply(_FAILED, 1)):
            with self.assertRaises(local.LocalRunIncomplete) as exc:
                local.materialize(self.source, **options)
            self.assertEqual(exc.exception.report, _FAILED)
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main(cli), 1)
            self.assertEqual(json.loads(stdout.getvalue()), _FAILED)

        self.source.unlink()
        for key, base in product((_ASSET, _OTHER), (_MIXED_SUCCESS, {**_FAILED, "status": "held"})):
            report = {**base, "asset": key}
            with patch.object(local.subprocess, "run", return_value=_reply(report)) as run:
                self.assertEqual(local.inspect_materialization(key, **self.selection), report)
                run.assert_called_once_with(
                    [local._NATIVE, "inspect-materialization", key, *self.native_backend],
                    input=None, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL, check=False,
                )
                with redirect_stdout(StringIO()) as stdout:
                    self.assertEqual(_local_cli.main(["inspect-materialization", key, *self.cli_backend]), 0)
                self.assertEqual(json.loads(stdout.getvalue()), report)

    @_both_backends
    def test_mixed_report_rejects_missing_foreign_or_inconsistent_evidence(self):
        self.source.write_text(_MIXED_SOURCE, encoding="utf-8")
        options = {"artifact_root": self.root, "empty_asset": _OTHER, **self.selection}
        marker = _MIXED_OUTPUTS["completed_empty"][_OTHER]
        for invalid in (
            {**_MIXED_SUCCESS, "materialization": _EVIDENCE},
            {**_MIXED_SUCCESS, "completed_empty": marker},
            {**_MIXED_SUCCESS, "selection": _SELECTION},
            {**_MIXED_SUCCESS, "status": "held"},
            *({**_MIXED_SUCCESS, "mixed_outputs": output} for output in (
                {**_MIXED_OUTPUTS, "other": {}},
                {**_MIXED_OUTPUTS, "completed_empty": {}},
                {**_MIXED_OUTPUTS, "completed_empty": {_ASSET: marker}},
                {**_MIXED_OUTPUTS, "completed_empty": {"invalid": marker}},
                {**_MIXED_OUTPUTS, "completed_empty": {_OTHER: {"commit": "other"}}},
                {**_MIXED_OUTPUTS, "completed_empty": {_OTHER: {**marker, "artifact": _REF}}},
                {**_MIXED_OUTPUTS, "materialized": _MULTI_EVIDENCE},
                {**_MIXED_OUTPUTS, "materialized": {_ASSET: {**_EVIDENCE, "id": None}}},
                {**_MIXED_OUTPUTS, "materialized": {_ASSET: {
                    **_EVIDENCE, "artifact": {**_REF, "byte_count": "2049"},
                }}},
            )),
        ):
            with self.subTest(invalid=invalid), patch.object(local.subprocess, "run", return_value=_reply(invalid)):
                with self.assertRaisesRegex(local.LocalCommandError, "outcome unknown"):
                    local.materialize(self.source, **options)
                with self.assertRaisesRegex(local.LocalCommandError, "invalid materialization report"):
                    local.inspect_materialization(_ASSET, **self.selection)
        for invalid, status in (
            (_MULTI_SUCCESS, 0), (_EMPTY_SUCCESS, 0), (_MIXED_SUCCESS, 1),
            ({**_MIXED_SUCCESS, "mixed_outputs": {
                "materialized": {_OTHER: _EVIDENCE}, "completed_empty": {_ASSET: marker},
            }}, 0),
            ({**_MIXED_SUCCESS, "mixed_outputs": {**_MIXED_OUTPUTS, "completed_empty": {_THIRD: marker}}}, 0),
        ):
            with self.subTest(invalid=invalid), patch.object(local.subprocess, "run", return_value=_reply(invalid, status)):
                with self.assertRaisesRegex(local.LocalCommandError, "outcome unknown"):
                    local.materialize(self.source, **options)
        with patch.object(local.subprocess, "run", return_value=_reply(_MIXED_SUCCESS)):
            with self.assertRaisesRegex(local.LocalCommandError, "outcome unknown"):
                local.materialize(self.source, artifact_root=self.root, **self.selection)
        cli = [*self.cli, "--empty-asset", _OTHER]
        self._assert_cli_rejected(cli, _reply(_MIXED_SUCCESS, 2))
        self._assert_cli_rejected(cli, _reply({**_FAILED, "status": "held"}, 1))

    @_both_backends
    def test_mixed_refuses_unsupported_options_and_sources_before_dispatch(self):
        options = {"artifact_root": self.root, "empty_asset": _OTHER, **self.selection}
        other_backend = ["--db", _DB] if self.postgres else ["--postgres"]
        with patch.object(local.subprocess, "run") as run:
            with patch.object(local, "_read_source") as read_source:
                for changes in (
                    {"db": None, "postgres": False}, {"db": _DB, "postgres": True},
                    {"postgres": 1}, {"artifact_root": None},
                    {"artifact_root": "relative"}, {"asset": _ASSET}, {"assets": _PAIR_KEYS},
                    {"completed_empty": True}, {"empty_asset": True}, {"empty_asset": "invalid"},
                ):
                    with self.subTest(changes=changes), self.assertRaises(ValueError):
                        local.materialize(self.source, **{**options, **changes})
                for flags in (
                    [], ["--artifact-root", str(self.root)], self.cli_backend,
                    [*self.cli[2:], *other_backend],
                    [*self.cli[2:], "--dry-run"], [*self.cli[2:], "--completed-empty"],
                    [*self.cli[2:], "--asset", _ASSET], [*self.cli[2:], "--empty-asset", _ASSET],
                ):
                    with self.subTest(flags=flags), redirect_stderr(StringIO()), self.assertRaises(SystemExit) as exc:
                        _local_cli.main(["local", "materialize", str(self.source), "--empty-asset", _OTHER, *flags])
                    self.assertEqual(exc.exception.code, 2)
                read_source.assert_not_called()
            for source in (
                _SOURCE, _DAG_SOURCE, _GATED_PAIR, _SCALAR_MULTI_PAIR, _SUBSET_SOURCE,
                _MIXED_SOURCE.replace(_OTHER, _THIRD),
                _MIXED_SOURCE.replace(repr([_OTHER, _ASSET]), repr(_PAIR_DECLARED)),
                _MIXED_SOURCE.replace("@task(assets", '@task(retry={"delay_ms": 10}, assets'),
                *(_MIXED_SOURCE.replace("@task(assets", f"@task({option}, assets") for option in (
                    "protected=True", "partitions=[]", "checks=[]", "logical_version='v'",
                )),
            ):
                self.source.write_text(source, encoding="utf-8")
                with self.subTest(source=source), self.assertRaises(ValueError):
                    local.materialize(self.source, **options)
            run.assert_not_called()

    @_both_backends
    def test_completed_empty_sdk_and_cli_send_only_the_empty_plan_and_inspect_passively(self):
        self.source.write_text(_EMPTY_SOURCE, encoding="utf-8")
        cli = ["materialize", str(self.source), *self.cli_backend, "--completed-empty"]
        with patch.object(local.subprocess, "run", return_value=_reply(_EMPTY_SUCCESS)) as run:
            self.assertEqual(
                local.materialize(self.source, completed_empty=True, **self.selection), _EMPTY_SUCCESS
            )
            sdk_call = run.call_args
            self.assertEqual(sdk_call.args, ([
                local._NATIVE, "materialize", *self.native_backend,
                "--python", os.path.abspath(sys.executable), "--workers", "1",
            ],))
            self.assertEqual(json.loads(sdk_call.kwargs["input"]), {
                "version": 1, "source": _EMPTY_SOURCE, "completed_empty": True,
                "tasks": [{"name": _TASK, "inputs": {}, "assets": [_ASSET]}],
            })
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main(cli), 0)
            self.assertEqual(json.loads(stdout.getvalue()), _EMPTY_SUCCESS)
            self.assertEqual(run.call_args_list, [sdk_call, sdk_call])

        with patch.object(local.subprocess, "run", return_value=_reply(_FAILED, 1)):
            with self.assertRaises(local.LocalRunIncomplete) as exc:
                local.materialize(self.source, completed_empty=True, **self.selection)
            self.assertEqual(exc.exception.report, _FAILED)
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main(cli), 1)
            self.assertEqual(json.loads(stdout.getvalue()), _FAILED)

        self.source.unlink()
        for report in (_EMPTY_SUCCESS, _FAILED, {**_FAILED, "status": "held"}):
            with patch.object(local.subprocess, "run", return_value=_reply(report)) as run:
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
    def test_completed_empty_reports_cannot_cross_contracts_or_mix_evidence(self):
        self.source.write_text(_EMPTY_SOURCE, encoding="utf-8")
        for malformed in (
            _SUCCESS,
            {**_FAILED, "status": "succeeded"},
            {**_EMPTY_SUCCESS, "completed_empty": {"commit": False}},
            {**_EMPTY_SUCCESS, "completed_empty": {**_EMPTY_SUCCESS["completed_empty"], "artifact": _REF}},
            {**_EMPTY_SUCCESS, "materialization": _EVIDENCE},
            {**_EMPTY_SUCCESS, "selection": _SELECTION},
            {**_EMPTY_SUCCESS, "asset": _OTHER},
            {**_EMPTY_SUCCESS, "task": "another"},
        ):
            with self.subTest(malformed=malformed), patch.object(
                local.subprocess, "run", return_value=_reply(malformed)
            ), self.assertRaisesRegex(local.LocalCommandError, "outcome unknown"):
                local.materialize(self.source, completed_empty=True, **self.selection)

        for bad, status in (
            ({**_EMPTY_SUCCESS, "status": "failed"}, 0),
            ({**_EMPTY_SUCCESS, "status": "held"}, 0),
            ({**_EMPTY_SUCCESS, "status": "unrequested"}, 0),
            ({**_EMPTY_SUCCESS, "version": True}, 0),
            ({**_EMPTY_SUCCESS, "asset": _OTHER}, 0),
            ({**_EMPTY_SUCCESS, "task": []}, 0),
            ({**_EMPTY_SUCCESS, "completed_empty": {}}, 0),
            ({**_EMPTY_SUCCESS, "completed_empty": {"commit": "not a native key"}}, 0),
            ({**_EMPTY_SUCCESS, "materialization": _EVIDENCE}, 0),
            ({**_EMPTY_SUCCESS, "materializations": _MULTI_EVIDENCE}, 0),
            ({**_EMPTY_SUCCESS, "selection": _SELECTION}, 0),
            (_EMPTY_SUCCESS, 1),
        ):
            with self.subTest(bad=bad), patch.object(
                local.subprocess, "run", return_value=_reply(bad, status)
            ), self.assertRaisesRegex(local.LocalCommandError, "materialization report"):
                local.inspect_materialization(_ASSET, **self.selection)

        with patch.object(local.subprocess, "run", return_value=_reply(_EMPTY_SUCCESS)):
            with self.assertRaisesRegex(local.LocalCommandError, "outcome unknown"):
                local.materialize(self.source, artifact_root=self.root, **self.selection)

    @_both_backends
    def test_completed_empty_refuses_options_and_unsupported_sources_before_dispatch(self):
        with patch.object(local.subprocess, "run") as run:
            with patch.object(local, "_read_source") as read_source:
                for kwargs in (
                    {}, {"db": _DB, "postgres": True}, {"postgres": 1},
                    {**self.selection, "artifact_root": self.root},
                    {**self.selection, "asset": _ASSET}, {**self.selection, "assets": _PAIR_KEYS},
                ):
                    with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                        local.materialize(self.source, completed_empty=True, **kwargs)
                with self.assertRaisesRegex(ValueError, "must be True or False"):
                    local.materialize(self.source, completed_empty=1, **self.selection)
                for flags in (
                    [], ["--db", _DB, "--postgres"],
                    [*self.cli_backend, "--artifact-root", str(self.root)],
                    [*self.cli_backend, "--asset", _ASSET], [*self.cli_backend, "--dry-run"],
                    [*self.cli_backend, "--placement", "placement.json"],
                ):
                    with self.subTest(flags=flags), redirect_stderr(StringIO()), self.assertRaises(SystemExit) as exc:
                        _local_cli.main(["local", "materialize", str(self.source), "--completed-empty", *flags])
                    self.assertEqual(exc.exception.code, 2)
                read_source.assert_not_called()
            for source in (
                _MULTI_SOURCE, _SUBSET_SOURCE, _SCALAR_PAIR, _GATED_PAIR,
                _EMPTY_SOURCE + _SECOND_ROOT,
                _EMPTY_SOURCE.replace("@task(assets", '@task(retry={"delay_ms": 10}, assets'),
                _EMPTY_SOURCE.replace(f"@task(assets=[{_ASSET!r}])", "@task"),
            ):
                self.source.write_text(source, encoding="utf-8")
                with self.subTest(source=source), self.assertRaisesRegex(ValueError, "completed-empty requires"):
                    local.materialize(self.source, completed_empty=True, **self.selection)
            run.assert_not_called()

    @_both_backends
    def test_subset_sdk_and_cli_send_one_key_and_read_exact_reports(self):
        self.source.write_text(_SUBSET_SOURCE, encoding="utf-8")
        cli = ["local", *self.cli, "--asset", _OTHER]
        with patch.object(local.subprocess, "run", return_value=_reply(_SELECTED_SUCCESS)) as run:
            self.assertEqual(
                local.materialize(self.source, artifact_root=self.root, asset=_OTHER, **self.selection),
                _SELECTED_SUCCESS,
            )
            sdk_call = run.call_args
            self.assertEqual(sdk_call.args, ([
                local._NATIVE, "materialize", *self.native_backend,
                "--artifact-root", str(self.root), "--python", os.path.abspath(sys.executable),
                "--workers", "1",
            ],))
            self.assertEqual(json.loads(sdk_call.kwargs["input"]), {
                "version": 1, "source": _SUBSET_SOURCE, "artifacts": True,
                "requested_asset": _OTHER,
                "tasks": [{"name": _TASK, "inputs": {}, "assets": [_ASSET, _OTHER], "subsettable": True}],
            })
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main(cli), 0)
            self.assertEqual(json.loads(stdout.getvalue()), _SELECTED_SUCCESS)
            self.assertEqual(run.call_args_list, [sdk_call, sdk_call])

        with patch.object(local.subprocess, "run", return_value=_reply(_SELECTED_FAILED, 1)):
            with self.assertRaises(local.LocalRunIncomplete) as exc:
                local.materialize(self.source, artifact_root=self.root, asset=_OTHER, **self.selection)
            self.assertEqual(exc.exception.report, _SELECTED_FAILED)
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main(cli), 1)
            self.assertEqual(json.loads(stdout.getvalue()), _SELECTED_FAILED)

        self.source.unlink()
        for report in (
            _SELECTED_SUCCESS, _UNREQUESTED, _SELECTED_FAILED,
            *({**_SELECTED_FAILED, "status": status} for status in ("pending", "in_flight", "held")),
        ):
            key = report["asset"]
            with self.subTest(report=report), patch.object(
                local.subprocess, "run", return_value=_reply(report)
            ) as run:
                self.assertEqual(local.inspect_materialization(key, **self.selection), report)
                run.assert_called_once_with(
                    [local._NATIVE, "inspect-materialization", key, *self.native_backend],
                    input=None, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL, check=False,
                )
                sdk_call = run.call_args
                with redirect_stdout(StringIO()) as stdout:
                    self.assertEqual(_local_cli.main([self.inspect_cli[0], key, *self.inspect_cli[2:]]), 0)
                self.assertEqual(json.loads(stdout.getvalue()), report)
                self.assertEqual(run.call_args_list, [sdk_call, sdk_call])

    def test_subset_preview_is_static_and_expands_ordinary_required_siblings(self):
        self._select_backend(False)
        cli = ["materialize", str(self.source), "--asset", _OTHER, "--dry-run"]
        with patch.object(local, "_native", side_effect=AssertionError):
            for source, impacted in ((_SUBSET_SOURCE, [_OTHER]), (_MULTI_SOURCE, [_ASSET, _OTHER])):
                self.source.write_text("from math import missing_name\n" + source, encoding="utf-8")
                expected = {"version": 1, "task": _TASK, **_SELECTION, "impacted_assets": impacted}
                self.assertEqual(local.preview_materialization(self.source, asset=_OTHER), expected)
                with redirect_stdout(StringIO()) as stdout:
                    self.assertEqual(_local_cli.main(cli), 0)
                self.assertEqual(json.loads(stdout.getvalue()), expected)
            with self.assertRaises(ValueError):
                local.preview_materialization(self.source, asset="warehouse:unknown")
            for flags in (("--asset", _ASSET, "--asset", _OTHER), ("--db", _DB), ("--postgres",), ("--artifact-root", str(self.root))):
                self._assert_invalid_cli_args([*cli, *flags])
            self._assert_invalid_cli_args([*cli[:2], "--dry-run"])

    @_both_backends
    def test_subset_refuses_unsupported_plans_and_routes_before_launch(self):
        with patch.object(local, "_native", side_effect=AssertionError):
            for source, asset, error in (
                (_MULTI_SOURCE, _OTHER, "exactly one subsettable"),
                (_SUBSET_SOURCE, None, "require selected"),
                (_SUBSET_SOURCE, [_OTHER], "valid declared asset key"),
                (_SUBSET_SOURCE, "warehouse:unknown", "not declared"),
                (_SUBSET_SOURCE.replace("subsettable=True", "subsettable=1"), _OTHER, "literal True"),
                (_SUBSET_SOURCE.replace("requested_asset):", "requested_asset, other):"), _OTHER, "only requested_asset"),
                (_SUBSET_SOURCE + _SECOND_ROOT, _OTHER, "exactly one subsettable"),
                *(
                    (_SUBSET_SOURCE.replace("@task(", f"@task({option}, "), _OTHER, "no inputs, after, or retry")
                    for option in ("inputs={}", "after=[]", "retry={'delay_ms': 1}")
                ),
            ):
                with self.subTest(source=source, asset=asset):
                    self.source.write_text(source, encoding="utf-8")
                    with self.assertRaisesRegex(ValueError, error):
                        local.materialize(self.source, artifact_root=self.root, asset=asset, **self.selection)
            self.source.write_text(_SUBSET_SOURCE, encoding="utf-8")
            for flags in (("--asset", _ASSET, "--asset", _OTHER), ("--workers", "2"), ("--placement", "config.json")):
                self._assert_invalid_cli_args([*self.cli, "--asset", _OTHER, *flags])
            backend = self.inspect_cli[2:]
            for args in (
                ["plan", str(self.source)],
                ["run", str(self.source), *backend],
                ["resume", str(self.source), *backend],
                ["resume-linked", str(self.source), *backend],
                ["rerun", str(self.source), *(backend if self.postgres else ["--from-db", _DB]),
                 "--asset", _OTHER, "--dry-run"],
            ):
                with self.subTest(args=args):
                    if args[0] == "plan":
                        with redirect_stderr(StringIO()) as stderr:
                            self.assertEqual(_local_cli.main(args), 2)
                        self.assertIn("require selected", stderr.getvalue())
                    else:
                        assert_cli_refused(self, ["ASSET_SELECTION_OUTSIDE_MATERIALIZATION"], args)

    @_both_backends
    def test_subset_report_validation_rejects_wrong_selection_and_sibling_evidence(self):
        self.source.write_text(_SUBSET_SOURCE, encoding="utf-8")
        for report in (
            {**_SUCCESS, "asset": _OTHER},
            {**_SELECTED_SUCCESS, "selection": None},
            {**_SELECTED_SUCCESS, "selection": {**_SELECTION, "declared_assets": [_OTHER, _ASSET]}},
            {**_SELECTED_SUCCESS, "selection": {**_SELECTION, "declared_assets": [_ASSET, _OTHER, "zz:extra"]}},
            {**_SELECTED_SUCCESS, "selection": {**_SELECTION, "requested_assets": [_ASSET]}},
            {**_SELECTED_SUCCESS, "materializations": _MULTI_EVIDENCE},
            {**_UNREQUESTED, "materialization": _EVIDENCE},
        ):
            self._assert_cli_rejected([*self.cli, "--asset", _OTHER], _reply(report))
        for report in (
            {key: value for key, value in _UNREQUESTED.items() if key != "selection"},
            {**_UNREQUESTED, "materialization": _EVIDENCE},
            {**_UNREQUESTED, "status": "failed"},
            {**_UNREQUESTED, "selection": {**_SELECTION, "requested_assets": [_ASSET]}},
            {**_UNREQUESTED, "selection": {**_SELECTION, "requested_assets": [_OTHER, _ASSET]}},
            {**_UNREQUESTED, "selection": {**_SELECTION, "declared_assets": [_OTHER, _ASSET]}},
            {**_UNREQUESTED, "selection": {**_SELECTION, "backend": "postgres"}},
        ):
            self._assert_cli_rejected(self.inspect_cli, _reply(report))
        self.source.write_text(_MULTI_SOURCE, encoding="utf-8")
        self._assert_cli_rejected(self.cli, _reply({
            **_SUCCESS, "selection": {**_SELECTION, "requested_assets": [_ASSET]},
        }))

    @_both_backends
    def test_pair_sdk_and_cli_canonicalize_request_and_inspect_exact_batch(self):
        self.source.write_text(_PAIR_SOURCE, encoding="utf-8")
        with patch.object(local.subprocess, "run", return_value=_reply(_PAIR_SUCCESS)) as run:
            self.assertEqual(local.materialize(
                self.source, artifact_root=self.root, assets=_PAIR_KEYS[::-1], **self.selection,
            ), _PAIR_SUCCESS)
            call = run.call_args
            self.assertEqual(call.args, ([
                local._NATIVE, "materialize", *self.native_backend,
                "--artifact-root", str(self.root), "--python", os.path.abspath(sys.executable),
                "--workers", "1",
            ],))
            self.assertEqual(json.loads(call.kwargs["input"]), {
                "version": 1, "source": _PAIR_SOURCE, "artifacts": True,
                "requested_assets": _PAIR_KEYS,
                "tasks": [{"name": _TASK, "inputs": {}, "assets": _PAIR_DECLARED, "subsettable": True}],
            })
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main(["local", *self.cli, *_PAIR_FLAGS]), 0)
            self.assertEqual(json.loads(stdout.getvalue()), _PAIR_SUCCESS)
            self.assertEqual(run.call_args_list, [call, call])

        with patch.object(local.subprocess, "run", return_value=_reply(_PAIR_FAILED, 1)):
            with self.assertRaises(local.LocalRunIncomplete) as exc:
                local.materialize(self.source, artifact_root=self.root, assets=_PAIR_KEYS, **self.selection)
            self.assertEqual(exc.exception.report, _PAIR_FAILED)

        self.source.unlink()
        for report in (_PAIR_SUCCESS, {**_PAIR_SUCCESS, "asset": _OTHER}, _PAIR_UNREQUESTED,
                       {**_PAIR_FAILED, "asset": _OTHER, "status": "held"}):
            with self.subTest(report=report), patch.object(
                local.subprocess, "run", return_value=_reply(report),
            ) as run, redirect_stdout(StringIO()) as stdout:
                key = report["asset"]
                self.assertEqual(local.inspect_materialization(key, **self.selection), report)
                sdk_call = run.call_args
                self.assertEqual(sdk_call.args, ([local._NATIVE, "inspect-materialization", key, *self.native_backend],))
                self.assertIsNone(sdk_call.kwargs["input"])
                self.assertEqual(_local_cli.main(["inspect-materialization", key, *self.inspect_cli[2:]]), 0)
                self.assertEqual(json.loads(stdout.getvalue()), report)
                self.assertEqual(run.call_args_list, [sdk_call, sdk_call])

    @_both_backends
    def test_pair_preview_and_refusals_do_not_launch_native(self):
        self.source.write_text("from math import missing_name\n" + _PAIR_SOURCE, encoding="utf-8")
        with patch.object(local, "_native", side_effect=AssertionError):
            preview = {"version": 1, "task": _TASK, **_PAIR_SELECTION, "impacted_assets": _PAIR_KEYS}
            self.assertEqual(local.preview_materialization(self.source, assets=_PAIR_KEYS[::-1]), preview)
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main([*self.cli[:2], "--dry-run", *_PAIR_FLAGS]), 0)
            self.assertEqual(json.loads(stdout.getvalue()), preview)

            for selection in (
                {"asset": _OTHER, "assets": _PAIR_KEYS}, {"assets": []}, {"assets": [_OTHER]},
                {"assets": [_OTHER, _OTHER]}, {"assets": _PAIR_DECLARED},
                {"assets": [_ASSET, []]}, {"assets": "ns:a"}, {"assets": [_ASSET, "ns:unknown"]},
                {"asset": _OTHER},
            ):
                with self.subTest(selection=selection):
                    with self.assertRaises(ValueError):
                        local.preview_materialization(self.source, **selection)
                    with self.assertRaises(ValueError):
                        local.materialize(self.source, artifact_root=self.root, **selection, **self.selection)
            for flags in (("--asset", _THIRD), ("--workers", "2"), ("--placement", "config.json")):
                self._assert_invalid_cli_args([*self.cli, *_PAIR_FLAGS, *flags])

            for source in (
                _SUBSET_SOURCE, _MULTI_SOURCE, _PAIR_SOURCE + _SECOND_ROOT,
                _PAIR_SOURCE.replace(repr([_OTHER, _THIRD, _ASSET]), repr(_PAIR_KEYS)),
                _PAIR_SOURCE.replace("requested_assets):", "requested_assets, other):"),
                *(_PAIR_SOURCE.replace("@task(", f"@task({option}, ") for option in (
                    "inputs={}", "after=[]", "retry={'delay_ms': 1}",
                    "partitions=[]", "checks=[]", "logical_version='v'", "protected=True",
                )),
            ):
                with self.subTest(source=source):
                    self.source.write_text(source, encoding="utf-8")
                    with self.assertRaises(ValueError):
                        local.materialize(self.source, artifact_root=self.root, assets=_PAIR_KEYS, **self.selection)
                    with self.assertRaises(ValueError):
                        local.preview_materialization(self.source, assets=_PAIR_KEYS)

    @_both_backends
    def test_pair_reports_reject_noncanonical_selection_and_inexact_evidence(self):
        self.source.write_text(_PAIR_SOURCE, encoding="utf-8")
        other = _MULTI_EVIDENCE[_OTHER]
        split_commit = {**other, "commit": "commit:sha256:" + "a" * 64}
        over_budget = {**other, "artifact": {**other["artifact"], "byte_count": "1"}}
        for report in (
            _MULTI_SUCCESS,
            {**_PAIR_SUCCESS, "asset": _OTHER},
            {**_PAIR_SUCCESS, "selection": {**_PAIR_SELECTION, "requested_assets": [_THIRD, _ASSET]}},
            {**_PAIR_SUCCESS, "selection": {**_PAIR_SELECTION, "requested_assets": _PAIR_KEYS[::-1]}},
            {**_PAIR_SUCCESS, "selection": {**_PAIR_SELECTION, "declared_assets": _PAIR_KEYS}},
            {**_PAIR_SUCCESS, "selection": {**_PAIR_SELECTION, "requested_assets": [_ASSET, _ASSET]}},
            {**_PAIR_FAILED, "status": "succeeded", "materialization": _EVIDENCE},
            {**_PAIR_SUCCESS, "materializations": {_ASSET: _EVIDENCE}},
            {**_PAIR_SUCCESS, "materializations": {_ASSET: _EVIDENCE, _THIRD: _MULTI_EVIDENCE[_OTHER]}},
            {**_PAIR_SUCCESS, "materializations": {**_MULTI_EVIDENCE, _THIRD: _EVIDENCE}},
            {**_PAIR_SUCCESS, "materializations": {**_MULTI_EVIDENCE, _OTHER: _EVIDENCE}},
            {**_PAIR_SUCCESS, "materializations": {**_MULTI_EVIDENCE, _OTHER: split_commit}},
            {**_PAIR_SUCCESS, "materializations": {**_MULTI_EVIDENCE, _OTHER: over_budget}},
        ):
            self._assert_cli_rejected([*self.cli, *_PAIR_FLAGS], _reply(report))
        for report in (
            {**_PAIR_UNREQUESTED, "materialization": _EVIDENCE},
            {**_PAIR_UNREQUESTED, "materializations": _MULTI_EVIDENCE},
            {**_PAIR_UNREQUESTED, "status": "pending"},
        ):
            self._assert_cli_rejected(["inspect-materialization", _THIRD, *self.inspect_cli[2:]], _reply(report))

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
    def test_standalone_batch_pins_only_one_fixed_staging_retry(self):
        retried = _MULTI_SOURCE.replace("@task(", "@task(retry={'delay_ms': 250}, ")
        self.source.write_text(retried, encoding="utf-8")
        waiting = {**_FAILED, "status": "retry_waiting"}
        with patch.object(local.subprocess, "run", return_value=_reply(_MULTI_SUCCESS)) as run:
            self.assertEqual(
                local.materialize(self.source, artifact_root=self.root, **self.selection),
                _MULTI_SUCCESS,
            )
            self.assertEqual(json.loads(run.call_args.kwargs["input"]), {
                "version": 1, "source": retried, "artifacts": True,
                "tasks": [{
                    "name": _TASK, "inputs": {}, "assets": [_ASSET, _OTHER],
                    "retry": {"delay_ms": 250},
                }],
            })
            run.return_value = _reply(waiting)
            self.assertEqual(local.inspect_materialization(_ASSET, **self.selection), waiting)
        with patch.object(local.subprocess, "run") as run:
            for source, error in (
                (_MULTI_SOURCE.replace("@task(", "@task(retry={'delay_ms': 1, 'max_retries': 2}, "),
                 "extended retry"),
                (_MULTI_SOURCE.replace("@task(", "@task(retry={'delay_ms': 1, 'backoff': 'exponential'}, "),
                 "extended retry"),
                (_DAG_SOURCE.replace("@task(assets=", "@task(retry={'delay_ms': 1}, assets="),
                 "multi-task materialize does not support retry"),
            ):
                with self.subTest(source=source):
                    self.source.write_text(source, encoding="utf-8")
                    with self.assertRaisesRegex(ValueError, error):
                        local.materialize(self.source, artifact_root=self.root, **self.selection)
            run.assert_not_called()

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
                (_SOURCE.replace(declaration, f"{declaration}, retry={{'delay_ms': 1}}"), "materialize retry requires"),
                (_SOURCE + "\n@task\ndef upstream():\n    return 1\n", "depend on the producer via after"),
                (_SOURCE.replace(declaration, f"{declaration}, after=['produce']"), "contains a cycle"),
                (_SOURCE.replace(declaration, f"{declaration}, inputs={{'x': 'produce'}}")
                        .replace("produce()", "produce(x)"), "contains a cycle"),
                *(
                    (_SOURCE.replace(declaration, f"{declaration}, {option}"),
                     "checks must map" if option == "checks=[]" else "accepts only")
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
                    ("--workers", "2"),
                    ("--python", "python3"), ("--retry", "1"), ("--resume",),
                    ("--from-db", "parent.db"), ("--target-database", "target"),
                )),
                [*self.inspect_cli, "--artifact-root", str(self.root)],
                [*self.inspect_cli, "--placement", "placement.json"],
            ):
                self._assert_invalid_cli_args(command)
            with self.assertRaises(TypeError):
                local.materialize(self.source, artifact_root=self.root, **self.selection, workers=2)
            with self.assertRaisesRegex(ValueError, "invalid placement profiles"):
                local.materialize(self.source, artifact_root=self.root, **self.selection, placement={})
            run.assert_not_called()

    @_both_backends
    def test_placement_binds_the_whole_producer_and_checks_its_report(self):
        self.source.write_text(_MULTI_SOURCE, encoding="utf-8")
        placement = {
            "requires": {_TASK: ["write"]},
            "profiles": {
                "archive": {"object_access": []},
                "writer": {"capabilities": ["write"]},
                "spare": {"online": False},
            },
        }
        placed = {
            "placement_revision": 1,
            "invocation": {"run": "local-materialization-v1", "revision": "sha256:" + "f" * 64,
                           "task": _TASK},
            "workers": [
                {"worker": "archive", "online": True, "compatible": False, "admitted": False,
                 "worker_incarnation": "a" * 32, "reasons": [
                     {"code": "missing_capability", "capability": "write"},
                     {"code": "missing_capability", "capability": "artifact:managed"}]},
                {"worker": "writer", "online": True, "compatible": True, "admitted": True,
                 "worker_incarnation": "b" * 32, "reasons": []},
                {"worker": "spare", "online": False, "compatible": False, "admitted": False,
                 "reasons": [{"code": "missing_capability", "capability": "write"}]},
            ],
        }
        report = {**_MULTI_SUCCESS, "placement": placed}
        with patch.object(local.subprocess, "run", return_value=_reply(report)) as run:
            self.assertEqual(
                local.materialize(
                    self.source, artifact_root=self.root, placement=placement, **self.selection
                ),
                report,
            )
            self.assertEqual(json.loads(run.call_args.kwargs["input"]), {
                "version": 1, "source": _MULTI_SOURCE, "artifacts": True,
                "tasks": [{"name": _TASK, "inputs": {}, "assets": [_ASSET, _OTHER]}],
                "placement": placement,
            })
            config = self.root.parent / "placement.json"
            config.write_text(json.dumps(placement), encoding="utf-8")
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main([*self.cli, "--placement", str(config)]), 0)
            self.assertEqual(json.loads(stdout.getvalue()), report)
            for wrong in (
                _MULTI_SUCCESS,
                {**report, "placement": {**placed, "placement_revision": 2}},
                {**report, "placement": {**placed, "workers": placed["workers"][:2]}},
                {**report, "placement": {**placed, "workers": [
                    {**row, "admitted": True} for row in placed["workers"][:2]
                ] + placed["workers"][2:]}},
                {**report, "placement": {**placed, "workers": [
                    {**placed["workers"][0], "compatible": True}, *placed["workers"][1:]
                ]}},
                {**report, "placement": {**placed, "workers": [
                    *placed["workers"][:2], {**placed["workers"][2], "worker_incarnation": "c"}
                ]}},
            ):
                run.return_value = _reply(wrong)
                with self.subTest(wrong=wrong), self.assertRaisesRegex(
                    local.LocalCommandError, "invalid materialization report"
                ):
                    local.materialize(
                        self.source, artifact_root=self.root, placement=placement, **self.selection
                    )
            for diagnostic in (
                "impossible configuration: no compatible profile for produce",
                "offline capacity: no online compatible profile for produce",
                "invalid ordinary placement configuration",
            ):
                run.return_value = subprocess.CompletedProcess(
                    [], 2, b"", f"flow-local: {diagnostic}\n".encode()
                )
                with self.subTest(diagnostic=diagnostic), self.assertRaisesRegex(
                    local.LocalCommandError, f"^{diagnostic}$"
                ):
                    local.materialize(
                        self.source, artifact_root=self.root, placement=placement, **self.selection
                    )
            run.return_value = subprocess.CompletedProcess(
                [], 2, b"", f"flow-local: impossible configuration: {_PRIVATE}\n".encode()
            )
            with self.assertRaisesRegex(local.LocalCommandError, "outcome unknown"):
                local.materialize(
                    self.source, artifact_root=self.root, placement=placement, **self.selection
                )
            run.reset_mock()
            for kwargs, error in (
                ({"asset": _ASSET}, "all-required"),
                ({"empty_asset": _ASSET}, "all-required"),
                ({"placement": {**placement, "retain_offline": True}}, "retain_offline"),
                ({"placement": {**placement, "expected_revision": 1}}, "omit expected_revision"),
            ):
                with self.subTest(kwargs=kwargs), self.assertRaisesRegex(ValueError, error):
                    local.materialize(self.source, artifact_root=self.root,
                                      **{"placement": placement, **kwargs}, **self.selection)
            self.source.write_text(_DAG_SOURCE, encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "one standalone producer"):
                local.materialize(
                    self.source, artifact_root=self.root, placement=placement, **self.selection
                )
            for flags in (["--asset", _ASSET], ["--dry-run"], ["--completed-empty"]):
                self._assert_invalid_cli_args([*self.cli, "--placement", str(config), *flags])
            run.assert_not_called()

    @_both_backends
    def test_dag_accepts_control_edges_without_changing_the_command_or_frame(self):
        self.source.write_text(_DAG_SOURCE, encoding="utf-8")
        with patch.object(local.subprocess, "run", return_value=_reply(_DAG_SUCCESS)) as run:
            result = local.materialize(self.source, artifact_root=self.root, **self.selection)
            self.assertEqual(result, _DAG_SUCCESS)
            self.assertIs(result["downstream"]["left"]["value"], False)
            self.assertIsNone(result["downstream"]["right"]["value"])
            run.assert_called_once()
            sdk_call = run.call_args
            self.assertEqual(sdk_call.args, ([
                local._NATIVE, "materialize", *self.native_backend,
                "--artifact-root", str(self.root), "--python", os.path.abspath(sys.executable),
                "--workers", "1",
            ],))
            self.assertEqual(json.loads(sdk_call.kwargs["input"]), {
                "version": 1, "source": _DAG_SOURCE, "artifacts": True,
                "tasks": [
                    {"name": "left", "inputs": {}, "after": [_TASK]},
                    {"name": "join", "inputs": {}, "after": ["left", "right"]},
                    {"name": "right", "inputs": {}, "after": [_TASK]},
                    {"name": _TASK, "inputs": {}, "assets": [_ASSET, _OTHER]},
                ],
            })
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main(self.cli), 0)
            printed = json.loads(stdout.getvalue())
            self.assertEqual(printed, _DAG_SUCCESS)
            self.assertIs(printed["downstream"]["left"]["value"], False)
            self.assertIsNone(printed["downstream"]["right"]["value"])
            self.assertEqual(run.call_args_list, [sdk_call, sdk_call])

    @_both_backends
    def test_dag_refuses_unsupported_graphs_before_launch(self):
        follower = "\n@task(after=['produce'])\ndef follow():\n    return None\n"
        one_follower = _SOURCE + follower
        declaration = f"assets=[{_ASSET!r}]"
        with patch.object(local.subprocess, "run") as run:
            for source, error in (
                (_DAG_SOURCE + follower, "at most four tasks"),
                (one_follower.replace(declaration, ""), "requires one producer"),
                (one_follower.replace("after=['produce']", "after=['produce'], assets=['another:key']"),
                 "requires one producer"),
                (one_follower.replace(declaration, "assets=['a:a', 'a:b', 'a:c', 'a:d', 'a:e']"),
                 "one to four declared assets"),
                (one_follower + "\n@task\ndef other():\n    return None\n"
                  "\n@task(after=['other'])\ndef detached():\n    return None\n", "depend on the producer"),
                (_DAG_SOURCE.replace("after=['produce']", "after=['join']", 1), "contains a cycle"),
                (one_follower.replace("@task(after=['produce'])", "@task(inputs={'x': 'produce'})")
                 .replace("follow()", "follow(x)"),
                  "only on the producer"),
                (one_follower.replace("after=['produce']", "after=['produce'], retry={'delay_ms': 1}"),
                 "does not support retry"),
                (one_follower.replace(declaration, f"{declaration}, retry={{'delay_ms': 1}}"),
                 "does not support retry"),
            ):
                with self.subTest(source=source):
                    self.source.write_text(source, encoding="utf-8")
                    with self.assertRaisesRegex(ValueError, error):
                        local.materialize(self.source, artifact_root=self.root, **self.selection)
                    with redirect_stdout(StringIO()) as stdout, redirect_stderr(StringIO()) as stderr:
                        self.assertEqual(_local_cli.main(self.cli), 2)
                    self.assertEqual(stdout.getvalue(), "")
                    self.assertIn(error, stderr.getvalue())
            run.assert_not_called()

    @_both_backends
    def test_gated_graph_uses_same_frame_and_report_shape(self):
        self.source.write_text(_GATED_SOURCE, encoding="utf-8")
        report = {"version": 1, "producer": _MULTI_SUCCESS, "downstream": _GATED_ORDINARY}
        with patch.object(local.subprocess, "run", return_value=_reply(report)) as run:
            result = local.materialize(self.source, artifact_root=self.root, **self.selection)
            self.assertEqual(result, report)
            self.assertIs(result["downstream"]["gate"]["value"], False)
            self.assertIsNone(result["downstream"]["follow"]["value"])
            run.assert_called_once()
            sdk_call = run.call_args
            self.assertEqual(sdk_call.args, ([
                local._NATIVE, "materialize", *self.native_backend,
                "--artifact-root", str(self.root), "--python", os.path.abspath(sys.executable),
                "--workers", "1",
            ],))
            self.assertEqual(json.loads(sdk_call.kwargs["input"]), {
                "version": 1, "source": _GATED_SOURCE, "artifacts": True,
                "tasks": [
                    {"name": _TASK, "inputs": {}, "after": ["gate"], "assets": [_ASSET, _OTHER]},
                    {"name": "gate", "inputs": {}},
                    {"name": "follow", "inputs": {}, "after": ["gate", _TASK]},
                    {"name": "last", "inputs": {}, "after": ["follow", "gate"]},
                ],
            })
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main(self.cli), 0)
            self.assertEqual(json.loads(stdout.getvalue()), report)
            self.assertEqual(run.call_args_list, [sdk_call, sdk_call])

    @_both_backends
    def test_gated_graph_boundary_refuses_before_launch(self):
        detached = "\n@task\ndef other():\n    return None\n"
        with patch.object(local.subprocess, "run") as run:
            for source, error in (
                (_GATED_SOURCE + detached, "at most four tasks"),
                (_GATED_PAIR + detached, "depend on the producer"),
                (_GATED_SOURCE.replace("['gate', 'follow']", "['gate']"), "depend on the producer"),
                (_GATED_PAIR.replace("after=['gate']", "after=['gate', 'other']") + detached,
                 "one root prerequisite"),
                (_GATED_PAIR.replace("@task\ndef gate", "@task(after=['other'])\ndef gate") + detached,
                 "one root prerequisite"),
                (_GATED_PAIR.replace("@task\ndef gate", "@task(retry={'delay_ms': 1})\ndef gate"),
                 "does not support retry"),
            ):
                with self.subTest(source=source):
                    self.source.write_text(source, encoding="utf-8")
                    self._assert_graph_refused(error)

            run.assert_not_called()

    @_both_backends
    def test_scalar_prerequisite_uses_existing_frame_and_report(self):
        ordinary = [
            {"name": "gate", "inputs": {}},
            {"name": "follow", "inputs": {}, "after": ["gate", _TASK]},
            {"name": "last", "inputs": {}, "after": ["follow", "gate"]},
        ]
        scalar_cases = (
            (0, "", False),
            (1, _GATED_FOLLOWER, None),
            (2, _GATED_FOLLOWERS, -(2**63)),
            (2, _GATED_FOLLOWERS, 2**63 - 1),
        )
        producer_cases = (
            (_SCALAR_PAIR, [_ASSET], _SUCCESS),
            (_SCALAR_MULTI_PAIR, [_ASSET, _OTHER], _MULTI_SUCCESS),
        )
        for (pair, assets, producer), (count, followers, value) in product(producer_cases, scalar_cases):
            entries = [
                {"name": _TASK, "inputs": {"seed": "gate"}, "assets": assets},
                *ordinary[:1 + count],
            ]
            source = pair.replace("return False", f"return {value!r}") + followers
            downstream = {entry["name"]: _GATED_ORDINARY[entry["name"]] for entry in entries[1:]}
            downstream["gate"] = {"status": "succeeded", "value": value}
            report = {"version": 1, "producer": producer, "downstream": downstream}
            self.source.write_text(source, encoding="utf-8")
            with self.subTest(assets=assets, value=value), patch.object(
                local.subprocess, "run", return_value=_reply(report)
            ) as run:
                result = local.materialize(self.source, artifact_root=self.root, **self.selection)
                self.assertEqual(result, report)
                self.assertIs(type(result["downstream"]["gate"]["value"]), type(value))
                sdk_call = run.call_args
                self.assertEqual(sdk_call.args, ([
                    local._NATIVE, "materialize", *self.native_backend,
                    "--artifact-root", str(self.root), "--python", os.path.abspath(sys.executable),
                    "--workers", "1",
                ],))
                self.assertEqual(json.loads(sdk_call.kwargs["input"]), {
                    "version": 1, "source": source, "artifacts": True, "tasks": entries,
                })
                with redirect_stdout(StringIO()) as stdout:
                    self.assertEqual(_local_cli.main(self.cli), 0)
                cli_report = json.loads(stdout.getvalue())
                self.assertEqual(cli_report, report)
                self.assertIs(type(cli_report["downstream"]["gate"]["value"]), type(value))
                self.assertEqual(run.call_args_list, [sdk_call, sdk_call])

    @_both_backends
    def test_artifact_prerequisite_uses_the_existing_plan_and_reports_metadata(self):
        keys = [_ASSET, _OTHER, "warehouse:quarterly", "warehouse:yearly"]
        for count in range(1, len(keys) + 1):
            assets = keys[:count]
            source, report = (_ARTIFACT_SOURCE, _ARTIFACT_REPORT) if count == 1 else _artifact_batch_case(assets)
            self.source.write_text(source, encoding="utf-8")
            with (
                self.subTest(assets=assets),
                patch.object(local.subprocess, "run", return_value=_reply(report)) as run,
            ):
                self.assertEqual(local.materialize(self.source, artifact_root=self.root, **self.selection), report)
                sdk_call = run.call_args
                self.assertEqual(sdk_call.args, ([
                    local._NATIVE, "materialize", *self.native_backend,
                    "--artifact-root", str(self.root), "--python", os.path.abspath(sys.executable),
                    "--workers", "1",
                ],))
                self.assertEqual(json.loads(sdk_call.kwargs["input"]), {
                    "version": 1, "source": source, "artifacts": True,
                    "tasks": [
                        {"name": _TASK, "inputs": {"seed": "gate"}, "assets": assets},
                        {"name": "gate", "inputs": {}},
                        {"name": "follow", "inputs": {}, "after": ["gate", _TASK]},
                        {"name": "last", "inputs": {}, "after": ["follow", "gate"]},
                    ],
                })
                with redirect_stdout(StringIO()) as stdout:
                    self.assertEqual(_local_cli.main(self.cli), 0)
                self.assertEqual(json.loads(stdout.getvalue()), report)
                self.assertEqual(run.call_args_list, [sdk_call, sdk_call])

    @_both_backends
    def test_artifact_report_is_rejected_outside_the_named_prerequisite_role(self):
        batch_source, batch_report = _artifact_batch_case([_ASSET, _OTHER])
        cases = (
            (_SCALAR_SOURCE.replace("inputs={'seed': 'gate'}", "after=['gate']").replace(
                "produce(*, seed)", "produce()"
            ), _ARTIFACT_REPORT),
            (_GATED_SOURCE, batch_report),
            (batch_source, {**batch_report, "downstream": {
                **batch_report["downstream"], "follow": _ARTIFACT_GATE,
            }}),
        )
        for source, report in cases:
            with self.subTest(source=source, report=report):
                self.source.write_text(source, encoding="utf-8")
                self._assert_cli_rejected(self.cli, _reply(report))

    @_both_backends
    def test_artifact_prerequisite_requires_an_exact_bounded_reference_on_success(self):
        source, report = _artifact_batch_case([_ASSET, _OTHER])
        self.source.write_text(source, encoding="utf-8")
        for gate in (
            {**_ARTIFACT_GATE, "value": None},
            {**_ARTIFACT_GATE, "worker": _PRIVATE},
            {"status": "succeeded", "value": {"bytes_hex": "616263"}},
            {**_ARTIFACT_GATE, "artifact": None},
            *({**_ARTIFACT_GATE, "artifact": {**_REF, key: value}} for key, value in (
                ("format", "other-format"), ("backend", "s3"), ("workspace_id", _PRIVATE),
                ("blob_digest", "sha256:short"), ("byte_count", "2049"),
                ("byte_count", 3), ("bytes_hex", "616263"),
            )),
        ):
            with self.subTest(gate=gate):
                self._assert_cli_rejected(self.cli, _reply({**report, "downstream": {
                    **report["downstream"], "gate": gate,
                }}))
        self._assert_cli_rejected(self.cli, _reply({**_GATED_FAILURE, "downstream": {
            **_GATED_FAILURE["downstream"], "gate": {**_ARTIFACT_GATE, "status": "failed"},
        }}, 1))

    @_both_backends
    def test_artifact_prerequisite_does_not_change_definitive_failure_status(self):
        source, success = _artifact_batch_case([_ASSET, _OTHER])
        self.source.write_text(source, encoding="utf-8")
        gate = success["downstream"]["gate"]
        producer_failed = {**success, "producer": _FAILED, "downstream": {
            "gate": gate, "follow": _BLOCKED, "last": _BLOCKED,
        }}
        follower_failed = {**success, "downstream": {
            "gate": gate, "follow": _FOLLOWER_FAILED, "last": _BLOCKED,
        }}
        for report in (_GATED_FAILURE, producer_failed, follower_failed):
            with self.subTest(report=report), patch.object(
                local.subprocess, "run", return_value=_reply(report, 1)
            ):
                with self.assertRaises(local.LocalRunIncomplete) as exc:
                    local.materialize(self.source, artifact_root=self.root, **self.selection)
                self.assertEqual(exc.exception.report, report)
                with redirect_stdout(StringIO()) as stdout:
                    self.assertEqual(_local_cli.main(self.cli), 1)
                self.assertEqual(json.loads(stdout.getvalue()), report)
            self._assert_cli_rejected(self.cli, _reply(report, 0))
        self._assert_cli_rejected(self.cli, _reply(success, 1))

    @_both_backends
    def test_artifact_input_hold_is_not_an_execution_report(self):
        self.source.write_text(_ARTIFACT_SOURCE, encoding="utf-8")
        no_report = subprocess.CompletedProcess([], 2, b"", _PRIVATE.encode())
        with patch.object(local.subprocess, "run", return_value=no_report) as run:
            with self.assertRaisesRegex(local.LocalCommandError, "no usable.*outcome unknown"):
                local.materialize(self.source, artifact_root=self.root, **self.selection)
            run.assert_called_once()
        self._assert_cli_rejected(self.cli, no_report)
        self._assert_cli_rejected(self.cli, _reply(_ARTIFACT_REPORT, 2))
        held = {**_FAILED, "status": "held"}
        self._assert_cli_rejected(self.cli, _reply({
            **_ARTIFACT_REPORT,
            "producer": held,
            "downstream": {"gate": _ARTIFACT_GATE, "follow": _BLOCKED, "last": _BLOCKED},
        }, 1))
        with patch.object(local.subprocess, "run", return_value=_reply(held)):
            self.assertEqual(local.inspect_materialization(_ASSET, **self.selection), held)
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main(self.inspect_cli), 0)
            self.assertEqual(json.loads(stdout.getvalue()), held)

    @_both_backends
    def test_scalar_prerequisite_refuses_unsupported_graphs_before_launch(self):
        detached = "\n@task\ndef other():\n    return None\n"
        with patch.object(local.subprocess, "run") as run:
            for source, error in (
                (_SCALAR_PAIR.replace("@task(inputs=", "@task(after=['gate'], inputs="), "no producer after"),
                (_SCALAR_MULTI_PAIR.replace("@task(inputs=", "@task(after=['other'], inputs=")
                 + detached, "no producer after"),
                (_SCALAR_PAIR.replace("{'seed': 'gate'}", "{'seed': 'gate', 'b': 'gate'}")
                 .replace("*, seed", "*, seed, b"), "two distinct root prerequisites"),
                (_SCALAR_MULTI_PAIR.replace("@task(inputs=", "@task(retry={'delay_ms': 1}, inputs="),
                 "does not support retry"),
                (_SCALAR_PAIR.replace("@task\ndef gate", "@task(after=['other'])\ndef gate")
                 + detached, "one root prerequisite"),
                # The two-hop scalar chain is supported for one asset only.
                (_SCALAR_MULTI_PAIR.replace("@task\ndef gate():", "@task(inputs={'x': 'other'})\ndef gate(x):")
                 + detached, "only on the producer"),
                (_SCALAR_PAIR.replace("@task\ndef gate", "@task(assets=['other:key'])\ndef gate"),
                 "requires one producer"),
                (_SCALAR_PAIR + detached, "depend on the producer"),
                (_SCALAR_SOURCE.replace("['gate', 'produce']", "['gate']"), "depend on the producer"),
                (_SCALAR_SOURCE + detached.replace("@task", "@task(after=['last'])"), "at most four tasks"),
            ):
                with self.subTest(source=source):
                    self.source.write_text(source, encoding="utf-8")
                    self._assert_graph_refused(error)
            run.assert_not_called()

    @_both_backends
    def test_two_scalar_prerequisites_use_the_existing_plan_for_every_asset_count(self):
        keys = [_ASSET, _OTHER, "warehouse:quarterly", "warehouse:yearly"]
        follower_edges = (None, [_TASK], ["gate", _TASK], [_TASK, "second"], ["gate", _TASK, "second"])
        for count, after in product(range(1, 5), follower_edges):
            assets = keys[:count]
            evidence = {
                key: {
                    **_EVIDENCE, "id": f"materialization:sha256:{index:064x}",
                    "artifact": {**_REF, "byte_count": "1"},
                }
                for index, key in enumerate(assets)
            }
            producer = _SUCCESS if count == 1 else {
                **_FAILED, "status": "succeeded", "materializations": evidence,
            }
            source = _TWO_SCALAR_PAIR.replace(repr([_ASSET]), repr(assets[::-1]))
            if count > 1:
                source = source.replace('b"data"', f"dict.fromkeys({assets!r}, b'x')")
            entries = [
                {"name": _TASK, "inputs": {"seed": "gate", "other": "second"}, "assets": assets},
                {"name": "gate", "inputs": {}}, {"name": "second", "inputs": {}},
            ]
            downstream = dict(_TWO_SCALAR_ORDINARY)
            if after is None:
                del downstream["follow"]
            else:
                source += _TWO_SCALAR_FOLLOWER.replace("['gate', 'second', 'produce']", repr(after))
                entries.append({"name": "follow", "inputs": {}, "after": after})
            report = {**_TWO_SCALAR_REPORT, "producer": producer, "downstream": downstream}
            self.source.write_text(source, encoding="utf-8")
            with self.subTest(count=count, after=after), patch.object(
                local.subprocess, "run", return_value=_reply(report)
            ) as run:
                result = local.materialize(self.source, artifact_root=self.root, **self.selection)
                self.assertEqual(result, report)
                self.assertIs(result["downstream"]["gate"]["value"], False)
                self.assertIsNone(result["downstream"]["second"]["value"])
                sdk_call = run.call_args
                self.assertEqual(sdk_call.args, ([
                    local._NATIVE, "materialize", *self.native_backend,
                    "--artifact-root", str(self.root), "--python", os.path.abspath(sys.executable),
                    "--workers", "1",
                ],))
                self.assertEqual(json.loads(sdk_call.kwargs["input"]), {
                    "version": 1, "source": source, "artifacts": True, "tasks": entries,
                })
                with redirect_stdout(StringIO()) as stdout:
                    self.assertEqual(_local_cli.main(self.cli), 0)
                self.assertEqual(json.loads(stdout.getvalue()), report)
                self.assertEqual(run.call_args_list, [sdk_call, sdk_call])

    @_both_backends
    def test_two_scalar_prerequisites_refuse_invalid_graphs_before_launch(self):
        with patch.object(local.subprocess, "run") as run:
            for source, error in (
                (_TWO_SCALAR_PAIR.replace("'other': 'second'", "'other': 'gate'"), "distinct root"),
                (_TWO_SCALAR_SOURCE.replace("@task(inputs=", "@task(after=['gate'], inputs="), "no producer after"),
                (_TWO_SCALAR_PAIR.replace("'other': 'second'", "'other': 'second', 'extra': 'gate'")
                 .replace("*, seed, other", "*, seed, other, extra"), "one or two named"),
                (_TWO_SCALAR_PAIR.replace("@task\ndef second", "@task(after=['gate'])\ndef second"), "root prerequisites"),
                (_TWO_SCALAR_PAIR.replace("@task\ndef second():", "@task(inputs={'x': 'gate'})\ndef second(x):"),
                 "only on the producer"),
                (_TWO_SCALAR_PAIR.replace("@task\ndef second", "@task(assets=['other:key'])\ndef second"),
                 "requires one producer"),
                (_TWO_SCALAR_PAIR.replace("@task\ndef second", "@task(retry={'delay_ms': 1})\ndef second"),
                 "does not support retry"),
                (_TWO_SCALAR_SOURCE.replace("['gate', 'second', 'produce']", "['gate', 'second']"),
                 "follower to name the producer"),
                (_TWO_SCALAR_SOURCE.replace("def follow():", "def follow(x):")
                 .replace("@task(after=", "@task(inputs={'x': 'gate'}, after="), "only on the producer"),
                (_TWO_SCALAR_SOURCE + "\n@task(after=['produce'])\ndef extra():\n    return None\n", "at most four tasks"),
            ):
                with self.subTest(source=source):
                    self.source.write_text(source, encoding="utf-8")
                    self._assert_graph_refused(error)
            run.assert_not_called()

    @_both_backends
    def test_two_scalar_prerequisites_report_all_definitive_failures(self):
        self.source.write_text(_TWO_SCALAR_SOURCE, encoding="utf-8")
        reports = [
            {**_TWO_SCALAR_REPORT, "producer": _PENDING, "downstream": {
                **_TWO_SCALAR_ORDINARY, **dict.fromkeys(failed, _FOLLOWER_FAILED), "follow": _BLOCKED,
            }} for failed in (("gate",), ("second",), ("gate", "second"))
        ] + [
            {**_TWO_SCALAR_REPORT, "producer": _FAILED, "downstream": {**_TWO_SCALAR_ORDINARY, "follow": _BLOCKED}},
            {**_TWO_SCALAR_REPORT, "downstream": {**_TWO_SCALAR_ORDINARY, "follow": _FOLLOWER_FAILED}},
        ]
        for report in reports:
            with self.subTest(report=report), patch.object(local.subprocess, "run", return_value=_reply(report, 1)) as run:
                with self.assertRaises(local.LocalRunIncomplete) as error:
                    local.materialize(self.source, artifact_root=self.root, **self.selection)
                self.assertEqual(error.exception.report, report)
                with redirect_stdout(StringIO()) as stdout, redirect_stderr(StringIO()) as stderr:
                    self.assertEqual(_local_cli.main(self.cli), 1)
                self.assertEqual(json.loads(stdout.getvalue()), report)
                self.assertEqual(stderr.getvalue(), "")
                self.assertEqual(run.call_count, 2)
            self._assert_cli_rejected(self.cli, _reply(report, 0))

    @_both_backends
    def test_two_scalar_prerequisites_reject_inconsistent_or_uncertain_reports(self):
        self.source.write_text(_TWO_SCALAR_SOURCE, encoding="utf-8")
        failed = {**_TWO_SCALAR_ORDINARY, "gate": _FOLLOWER_FAILED, "follow": _BLOCKED}
        pending = {**_TWO_SCALAR_REPORT, "producer": _PENDING, "downstream": failed}
        for result in (
            subprocess.CompletedProcess([], 2, b"", _PRIVATE.encode()),
            _reply(pending, 2),
            _reply(pending, -9),
            _reply({**pending, "producer": _FAILED}, 1),
            _reply({**pending, "producer": _SUCCESS}, 1),
            _reply({**pending, "producer": {**_PENDING, "materialization": _EVIDENCE}}, 1),
            _reply({**pending, "downstream": _TWO_SCALAR_ORDINARY}, 1),
            _reply({**pending, "downstream": {k: v for k, v in failed.items() if k != "second"}}, 1),
            _reply({**pending, "downstream": {**failed, "second": _BLOCKED}}, 1),
            _reply({**pending, "downstream": {**failed, "second": {"status": "held"}}}, 1),
            _reply({**pending, "downstream": {**failed, "follow": _TWO_SCALAR_ORDINARY["follow"]}}, 1),
            *(_reply({**_TWO_SCALAR_REPORT, "downstream": {**_TWO_SCALAR_ORDINARY, root: value}})
              for root, value in product(("gate", "second"), (_ARTIFACT_GATE, {"status": "succeeded", "value": []}))),
        ):
            self._assert_cli_rejected(self.cli, result)

    @_both_backends
    def test_scalar_prerequisite_failure_keeps_producer_pending(self):
        for source, producer in ((_SCALAR_SOURCE, _SUCCESS), (_SCALAR_MULTI_SOURCE, _MULTI_SUCCESS)):
            self.source.write_text(source, encoding="utf-8")
            with patch.object(local.subprocess, "run", return_value=_reply(_GATED_FAILURE, 1)) as run:
                with self.assertRaises(local.LocalRunIncomplete) as error:
                    local.materialize(self.source, artifact_root=self.root, **self.selection)
                self.assertEqual(error.exception.report, _GATED_FAILURE)
                with redirect_stdout(StringIO()) as stdout, redirect_stderr(StringIO()) as stderr:
                    self.assertEqual(_local_cli.main(self.cli), 1)
                self.assertEqual(json.loads(stdout.getvalue()), _GATED_FAILURE)
                self.assertEqual(stderr.getvalue(), "")
                self.assertEqual(run.call_count, 2)
            self._assert_cli_rejected(self.cli, _reply({**_GATED_FAILURE, "producer": producer}, 1))
            self._assert_cli_rejected(self.cli, _reply(_GATED_FAILURE, -9))

    def _assert_graph_refused(self, error):
        with self.assertRaisesRegex(ValueError, error):
            local.materialize(self.source, artifact_root=self.root, **self.selection)
        with redirect_stdout(StringIO()) as stdout, redirect_stderr(StringIO()) as stderr:
            self.assertEqual(_local_cli.main(self.cli), 2)
        self.assertEqual(stdout.getvalue(), "")
        self.assertIn(error, stderr.getvalue())

    @_both_backends
    def test_gated_graph_definitive_failures(self):
        for source, report in (
            (_GATED_PAIR, {**_GATED_FAILURE, "downstream": {"gate": _FOLLOWER_FAILED}}),
            (_GATED_SOURCE, _GATED_FAILURE),
            (_GATED_SOURCE, {
                **_GATED_FAILURE,
                "producer": _FAILED,
                "downstream": {**_GATED_FAILURE["downstream"], "gate": _GATED_ORDINARY["gate"]},
            }),
            (_GATED_SOURCE, {
                **_GATED_FAILURE,
                "producer": _MULTI_SUCCESS,
                "downstream": {**_GATED_ORDINARY, "follow": _FOLLOWER_FAILED, "last": _BLOCKED},
            }),
        ):
            self.source.write_text(source, encoding="utf-8")
            with self.subTest(report=report), patch.object(
                local.subprocess, "run", return_value=_reply(report, 1)
            ) as run:
                with self.assertRaises(local.LocalRunIncomplete) as error:
                    local.materialize(self.source, artifact_root=self.root, **self.selection)
                self.assertEqual(error.exception.report, report)
                with redirect_stdout(StringIO()) as stdout, redirect_stderr(StringIO()) as stderr:
                    self.assertEqual(_local_cli.main(self.cli), 1)
                self.assertEqual(json.loads(stdout.getvalue()), report)
                self.assertEqual(stderr.getvalue(), "")
                self.assertEqual(run.call_count, 2)

    @_both_backends
    def test_gated_graph_rejects_inconsistent_or_uncertain_reports(self):
        self.source.write_text(_GATED_SOURCE, encoding="utf-8")
        blocked = {"follow": _BLOCKED, "last": _BLOCKED}
        for result in (
            subprocess.CompletedProcess([], 2, b"", _PRIVATE.encode()),
            _reply(_GATED_FAILURE),  # pending requires exit 1
            _reply(_GATED_FAILURE, -9),  # a lost command cannot establish a definitive report
            _reply({**_GATED_FAILURE, "producer": _FAILED}, 1),
            _reply({**_GATED_FAILURE, "producer": _MULTI_SUCCESS}, 1),
            _reply({**_GATED_FAILURE, "producer": {**_PENDING, "materialization": _EVIDENCE}}, 1),
            _reply({**_GATED_FAILURE, "downstream": blocked}, 1),  # missing prerequisite
            _reply({**_GATED_FAILURE, "downstream": {**blocked, "gate": _GATED_ORDINARY["gate"]}}, 1),
            _reply({**_GATED_FAILURE, "downstream": {**blocked, "gate": _BLOCKED}}, 1),
            _reply({**_GATED_FAILURE, "downstream": {**blocked, "gate": {"status": "held"}}}, 1),
            _reply({**_GATED_FAILURE, "downstream": {**_GATED_ORDINARY, "gate": _FOLLOWER_FAILED}}, 1),
        ):
            self._assert_cli_rejected(self.cli, result)

    @_both_backends
    def test_dag_definitive_failures_keep_producer_evidence_if_accepted(self):
        self.source.write_text(_DAG_SOURCE, encoding="utf-8")
        for report in (
            {**_DAG_SUCCESS, "producer": _FAILED, "downstream": dict.fromkeys(_DOWNSTREAM, _BLOCKED)},
            {**_DAG_SUCCESS, "downstream": {**_DOWNSTREAM, "left": _FOLLOWER_FAILED, "join": _BLOCKED}},
        ):
            with self.subTest(report=report), patch.object(
                local.subprocess, "run", return_value=_reply(report, 1)
            ) as run:
                with self.assertRaises(local.LocalRunIncomplete) as error:
                    local.materialize(self.source, artifact_root=self.root, **self.selection)
                self.assertEqual(error.exception.report, report)
                with redirect_stdout(StringIO()) as stdout, redirect_stderr(StringIO()) as stderr:
                    self.assertEqual(_local_cli.main(self.cli), 1)
                self.assertEqual(json.loads(stdout.getvalue()), report)
                self.assertEqual(stderr.getvalue(), "")
                self.assertEqual(run.call_count, 2)

    @_both_backends
    def test_dag_rejects_unusable_reports_without_disclosing_or_retrying(self):
        self.source.write_text(_DAG_SOURCE, encoding="utf-8")

        def downstream(**entries):
            return {**_DAG_SUCCESS, "downstream": {**_DOWNSTREAM, **entries}}

        for result in (
            _reply(_DAG_SUCCESS, -9),
            _reply(_DAG_SUCCESS, 1),
            _reply(_MULTI_SUCCESS),
            _reply({**_DAG_SUCCESS, "version": True}),
            _reply({**_DAG_SUCCESS, "private": _PRIVATE}),
            _reply({**_DAG_SUCCESS, "producer": {**_MULTI_SUCCESS, "task": "left"}}),
            _reply({**_DAG_SUCCESS, "producer": _SUCCESS}),
             _reply({**_DAG_SUCCESS, "producer": _FAILED}, 1),
            _reply({**_DAG_SUCCESS, "producer": _PENDING,
                    "downstream": dict.fromkeys(_DOWNSTREAM, _BLOCKED)}, 1),
            _reply({**_DAG_SUCCESS, "producer": {**_FAILED, "status": "held"},
                    "downstream": dict.fromkeys(_DOWNSTREAM, _BLOCKED)}, 1),
            _reply({**_DAG_SUCCESS, "producer": _FAILED,
                    "downstream": {**dict.fromkeys(_DOWNSTREAM, _BLOCKED), "left": _DOWNSTREAM["left"]}}, 1),
            _reply({**_DAG_SUCCESS, "downstream": []}),
            _reply({**_DAG_SUCCESS, "downstream": {"left": _DOWNSTREAM["left"]}}),
            _reply(downstream(produce=_DOWNSTREAM["left"])),
            _reply(downstream(left=_FOLLOWER_FAILED, join=_BLOCKED)),
            _reply(downstream(left=_FOLLOWER_FAILED), 1),
            _reply(downstream(left=_FOLLOWER_FAILED, join=_FOLLOWER_FAILED), 1),
            _reply(downstream(left=_FOLLOWER_FAILED, join=_BLOCKED, right=_BLOCKED), 1),
            _reply(downstream(join=_BLOCKED), 1),
            _reply(downstream(left={"status": "failed", "value": None}, join=_BLOCKED), 1),
            _reply(downstream(left=_FOLLOWER_FAILED, join={"status": "blocked", "value": False}), 1),
            _reply(downstream(left={"status": "succeeded"})),
            _reply(downstream(left={**_DOWNSTREAM["left"], "worker": _PRIVATE})),
            _reply(downstream(left={"status": []})),
            *(_reply(downstream(left={"status": "succeeded", "value": value}))
              for value in (2**63, -(2**63) - 1, 1.0, _PRIVATE, [], {})),
            subprocess.CompletedProcess([], 1, b"", _PRIVATE.encode()),
            subprocess.CompletedProcess([], 0, json.dumps(_DAG_SUCCESS).replace(
                '"downstream": {"join"', '"downstream": {"join": null, "join"'
            ).encode()),
        ):
            self._assert_cli_rejected(self.cli, result)

    def test_materialize_help_describes_the_shared_graph_limits(self):
        with redirect_stdout(StringIO()) as stdout, self.assertRaises(SystemExit) as exc:
            _local_cli.main(["materialize", "--help"])
        self.assertEqual(exc.exception.code, 0)
        help_text = " ".join(stdout.getvalue().split())
        for text in (
            "one worker", "SQLite and PostgreSQL support a root producer with up to three",
            "Both also support one ordinary root prerequisite", "up to two ordinary followers",
            "directly or transitively on the producer via after",
            "On either backend, the producer may bind that prerequisite's committed scalar",
            "None, bool, or signed 64-bit integer",
            "one to four assets", "one named input instead of after", "No retries",
            "all non-producer tasks in downstream", "producer pending without evidence",
            "exactly the declared assets, up to 2 KiB total, independent of the input limit",
            "or up to 2 KiB of committed bytes verified against the same-host artifact store reference",
            "reports a local artifact reference, not the bytes",
            "there is no execution report (exit 2)", "inspect-materialization to read the held producer state",
            "Both backends also support two named producer inputs from two distinct ordinary roots",
            "On either backend, repeat --asset to select two distinct keys",
            "Both roots must commit scalar results, not bytes, before the producer can run",
            "at most one control-only follower", "independent roots still run",
            "On either backend, --asset KEY selects one output from a sole producer",
            "on either backend, pin COMPLETED_EMPTY for one key of a standalone two-asset producer",
            "trusted local PostgreSQL Unix socket via RUSTFLOW_POSTGRES_DSN",
        ):
            self.assertIn(text, help_text)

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
