"""`rflow materialize` and materialize(): a run of the plan on the execution
engine, selected by asset keys, and the passive inspect-materialization read."""

from contextlib import redirect_stderr, redirect_stdout
from functools import wraps
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from rflow import _local_cli, local
from engine_standin import watched_through_run
from local_plan_check import admit_checks


_WATCHED = watched_through_run()


def setUpModule():
    _WATCHED.start()


def tearDownModule():
    _WATCHED.stop()


_TASK = "produce"
_ASSET = "warehouse:daily/march"
_OTHER = "warehouse:monthly"
_SOURCE = f'''from rflow.local import task

@task(assets=[{_ASSET!r}])
def {_TASK}():
    return b"data"
'''
_SUBSET_SOURCE = f'''from rflow.local import task

@task(assets={[_OTHER, _ASSET]!r}, subsettable=True)
def produce(requested_asset):
    return requested_asset.encode()

@task(after=["produce"])
def notify():
    return None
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
_RUN = {
    "version": 1, "route": "engine", "run": "run-1", "revision": "sha256:" + "e" * 64,
    "task_count": 1, "sealed": True, "cancel_requested": False, "created_at_ms": 1,
    "context": None, "state": "succeeded", "counts": {"succeeded": 1},
    "tasks": {_TASK: {"state": "succeeded", "attempts": 1, "retries_used": 0,
                      "trigger_rule": "all_success", "outputs": {}}},
}
_DRY_RUN = {
    "version": 1, "route": "engine", "dry_run": True, "tasks": {},
    "assets": {_TASK: [_OTHER]}, "not_selected": ["notify"],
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


def _flags(args, flag):
    return [args[i + 1] for i, item in enumerate(args) if item == flag]


class LocalMaterialization(unittest.TestCase):
    def setUp(self):
        admit_checks(self)
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = scratch / "trusted source.py"
        self.root = scratch / "private cas"
        self.root.mkdir(mode=0o700)
        self.enterContext(patch.dict(os.environ, RUSTFLOW_POSTGRES_DSN=_PRIVATE))

    def _select_backend(self, postgres):
        self.source.write_text(_SOURCE, encoding="utf-8")
        self.postgres = postgres
        self.selection = {"postgres": True} if postgres else {"db": _DB}
        self.cli_backend = ["--postgres"] if postgres else ["--db", _DB]
        self.native_backend = ["--postgres"] if postgres else ["--db", os.path.abspath(_DB)]
        self.inspect_cli = ["inspect-materialization", _ASSET, *self.cli_backend]

    def _materialize(self, cli, **sdk):
        """The native request of the SDK call and of the command line, which
        are the same, and the SDK's reply."""
        with patch.object(local.subprocess, "run", return_value=_reply(_RUN)) as run:
            report = local.materialize(self.source, **self.selection, **sdk)
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main(
                    ["materialize", str(self.source), *self.cli_backend, *cli]), 0)
        self.assertEqual(json.loads(stdout.getvalue()), _RUN)
        self.assertEqual(run.call_count, 2)
        first, second = run.call_args_list
        self.assertEqual(first.args[0], second.args[0])
        self.assertEqual(first.kwargs["input"], second.kwargs["input"])
        return first.args[0], json.loads(first.kwargs["input"]), report

    @_both_backends
    def test_materialize_is_an_engine_run_of_the_plan(self):
        args, plan, report = self._materialize([])
        self.assertEqual(report, _RUN)
        self.assertEqual(args[1], "run")
        self.assertEqual(args[2:2 + len(self.native_backend)], self.native_backend)
        self.assertEqual(_flags(args, "--asset"), [])
        # The declaration records the asset; the plan has no selection field.
        self.assertEqual(plan["tasks"], [
            {"name": _TASK, "inputs": {}, "assets": [_ASSET], "record_assets": True},
        ])
        self.assertIn("code", plan)
        self.assertNotIn("selected_assets", plan)

    @_both_backends
    def test_asset_selection_is_the_run_select(self):
        self.source.write_text(_SUBSET_SOURCE, encoding="utf-8")
        args, plan, _ = self._materialize(["--asset", _OTHER], asset=_OTHER)
        self.assertEqual(_flags(args, "--asset"), [_OTHER])
        self.assertNotIn("selected_assets", plan)
        # The same frame as `rflow run --asset KEY`.
        run = local._run_request(self.source, self.selection.get("db"), 1,
                                 postgres=self.postgres, select_assets=[_OTHER])
        self.assertEqual(run[0], args[1:1 + len(run[0])])
        args, _, _ = self._materialize(
            ["--asset", _OTHER, "--asset", _ASSET], assets=[_OTHER, _ASSET])
        self.assertEqual(_flags(args, "--asset"), [_OTHER, _ASSET])

    @_both_backends
    def test_stores_partitions_and_codecs_pass_through(self):
        store = self.root.parent / "store.json"
        store.write_text("{}", encoding="utf-8")
        store.chmod(0o600)
        args, _, _ = self._materialize(
            ["--artifact-root", str(self.root), "--object-store", str(store), "--trust-codecs",
             "--partition", "2026-12-01", "--partitions", "2026-12-02..2026-12-03"],
            artifact_root=self.root, object_store=store, trust_codecs=True,
            partitions=["2026-12-01", "2026-12-02..2026-12-03"],
        )
        self.assertEqual(_flags(args, "--partition"), ["2026-12-01"])
        self.assertEqual(_flags(args, "--partitions"), ["2026-12-02..2026-12-03"])
        self.assertIn("--trust-codecs", args)
        self.assertIn("--artifact-root", args)
        self.assertIn("--object-store", args)

    @_both_backends
    def test_dry_run_is_the_run_dry_run(self):
        self.source.write_text(_SUBSET_SOURCE, encoding="utf-8")
        with patch.object(local.subprocess, "run", return_value=_reply(_DRY_RUN)) as run:
            self.assertEqual(local.materialize(
                self.source, **self.selection, asset=_OTHER, dry_run=True), _DRY_RUN)
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main(
                    ["materialize", str(self.source), *self.cli_backend, "--asset", _OTHER,
                     "--dry-run"]), 0)
        self.assertEqual(json.loads(stdout.getvalue()), _DRY_RUN)
        args = run.call_args.args[0]
        self.assertEqual(args[1], "run")
        self.assertIn("--dry-run", args)
        self.assertEqual(_flags(args, "--asset"), [_OTHER])
        for bad in ({**_DRY_RUN, "dry_run": False}, {"version": 1, "dry_run": True}):
            with self.subTest(bad=bad), patch.object(
                local.subprocess, "run", return_value=_reply(bad)
            ), self.assertRaisesRegex(local.LocalCommandError, "invalid dry run"):
                local.materialize(self.source, **self.selection, dry_run=True)

    def test_asset_yaml_lowers_its_producer_onto_the_engine(self):
        self._select_backend(False)
        manifest = self.source.parent / "assets.yaml"
        manifest.write_text("schema_version: 1\n", encoding="utf-8")
        lowered = {"version": 1, "source": "lowered", "tasks": [
            {"name": _TASK, "inputs": {}, "assets": [_ASSET], "record_assets": True}]}
        with patch.object(local, "_asset_yaml_plan", return_value=(b"", dict(lowered))) as plan, \
                patch.object(local.subprocess, "run", return_value=_reply(_RUN)) as run:
            self.assertEqual(local.materialize(self.source, _DB, yaml=manifest), _RUN)
        plan.assert_called_once_with(self.source, manifest)
        args, frame = run.call_args.args[0], json.loads(run.call_args.kwargs["input"])
        self.assertEqual(args[1], "run")
        self.assertEqual(frame["tasks"], lowered["tasks"])
        self.assertEqual(frame["code"], {"module": local._code_module(self.source)})

    def test_retired_forms_and_bad_selections_refuse_before_launch(self):
        self._select_backend(False)
        with patch.object(local.subprocess, "run", side_effect=AssertionError):
            for flags in (["--completed-empty"], ["--empty-asset", _ASSET]):
                with self.subTest(flags=flags), redirect_stderr(StringIO()), \
                        self.assertRaises(SystemExit) as exited:
                    _local_cli.main(["materialize", str(self.source), "--db", _DB, *flags])
                self.assertEqual(exited.exception.code, 2)
            with redirect_stderr(StringIO()) as stderr, self.assertRaises(SystemExit):
                _local_cli.main(["materialize", str(self.source), "--asset", _ASSET])
            self.assertIn("invalid command arguments", stderr.getvalue())
            for selection in ({"asset": _ASSET, "assets": [_ASSET]}, {"assets": [_ASSET, _ASSET]},
                              {"asset": "not a key"}):
                with self.subTest(selection=selection), self.assertRaises(ValueError):
                    local.materialize(self.source, _DB, **selection)
            self.assertFalse(hasattr(local, "preview_materialization"))

    def test_incomplete_run_reports_with_status_one(self):
        self._select_backend(False)
        failed = {**_RUN, "state": "failed", "counts": {"failed": 1}, "tasks": {_TASK: {
            "state": "failed", "attempts": 1, "retries_used": 0, "trigger_rule": "all_success"}}}
        with patch.object(local.subprocess, "run", return_value=_reply(failed, 1)):
            with self.assertRaises(local.LocalRunIncomplete) as raised:
                local.materialize(self.source, _DB)
            self.assertEqual(raised.exception.report, failed)
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(_local_cli.main(["materialize", str(self.source), "--db", _DB]), 1)
        self.assertEqual(json.loads(stdout.getvalue()), failed)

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
                        stderr=subprocess.PIPE, check=False,
                    )
                    sdk_call = run.call_args
                    with redirect_stdout(StringIO()) as stdout:
                        self.assertEqual(_local_cli.main(self.inspect_cli), 0)
                    self.assertEqual(json.loads(stdout.getvalue()), report)
                    self.assertEqual(run.call_args_list, [sdk_call, sdk_call])


if __name__ == "__main__":
    unittest.main()
