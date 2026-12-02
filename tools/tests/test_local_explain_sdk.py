"""Prospective placement explain at the Python CLI / native wire boundary."""

from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
import io
import json
import os
from pathlib import Path
from subprocess import CompletedProcess
import sys
import tempfile
import unittest
from unittest.mock import patch

from flow_sdk import _local_cli, local


_SOURCE = (
    "from math import nonexistent_flow_preview_member\n"
    "from flow_sdk.local import task\n"
    '@task(inputs={"x": "root"})\ndef join(x): return x\n'
    '@task(retry={"delay_ms":25, "max_retries":1, "backoff":"fixed"})\n'
    'def root(): raise AssertionError("must not dispatch")\n'
)
_REVISION = "sha256:" + "a" * 64
_PROFILE_MISS = {
    "task": "root", "worker": "fallback", "online": True, "compatible": False,
    "reasons": [{"code": "slot_mismatch"}, {"code": "missing_capability", "capability": "cpu:v1"}],
}
_PROFILE_OFFLINE = {
    "task": "root", "worker": "specialized", "online": False, "compatible": True, "reasons": [],
}
_PROFILE_JOIN = {
    "task": "join", "worker": "specialized", "online": False, "compatible": True, "reasons": [],
}


def _reply(*matches):
    return {"version": 1, "plan_revision": _REVISION, "matches": list(matches)}


def _result(report, code=0):
    return CompletedProcess([], code, json.dumps(report).encode("utf-8"))


class LocalExplainSDK(unittest.TestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = self.folder / "dag.py"
        self.source.write_bytes(_SOURCE.replace("\n", "\r\n").encode("utf-8"))
        self.file = self.folder / "placement.json"
        self.placement = {
            "profiles": {"specialized": {"online": False, "capabilities": ["cpu:v1"]}, "fallback": {}},
            "groups": {"top": {"children": ["leaf"]}, "leaf": {"tasks": ["root"]}},
            "group_routes": {"top": ["specialized"]},
            "requires": {"root": ["cpu:v1"]},
        }
        self.file.write_text(json.dumps(self.placement), encoding="utf-8")

    def test_each_selector_sends_ordinary_run_frame_and_returns_the_native_report(self):
        _, run_frame = local._run_request(self.source, self.folder / "db", 1, placement=self.placement)
        self.assertEqual(json.loads(run_frame)["tasks"][1]["retry"], {"delay_ms": 25})
        for flag, value, reply in (
            ("task", "root", _reply(_PROFILE_MISS, _PROFILE_OFFLINE)),
            ("worker", "specialized", _reply(_PROFILE_JOIN, _PROFILE_OFFLINE)),
        ):
            with (
                self.subTest(flag=flag),
                patch.object(local, "environment", side_effect=AssertionError),
                patch.object(local, "_backend_args", side_effect=AssertionError),
                patch.object(local.subprocess, "run", return_value=_result(reply)) as native,
            ):
                self.assertEqual(local.explain(self.source, placement=self.placement, **{flag: value}), reply)
                native.assert_called_once_with(
                    [local._NATIVE, "explain", "--python", os.path.abspath(sys.executable), f"--{flag}", value],
                    input=run_frame, stdin=None, stdout=local.subprocess.PIPE,
                    stderr=local.subprocess.DEVNULL, check=False,
                )
        self.assertEqual(set(self.folder.iterdir()), {self.source, self.file})

    def test_unknown_and_invalid_selection_or_placement_does_not_launch_native(self):
        with patch.object(local, "_native") as native:
            for selection in (
                {}, {"task": "root", "worker": "fallback"}, {"task": "absent"}, {"task": "not-a-task"},
                {"task": False}, {"worker": "absent"}, {"worker": "invalid slot"}, {"worker": []},
            ):
                with self.subTest(selection=selection), self.assertRaises(ValueError):
                    local.explain(self.source, placement=self.placement, **selection)
            for placement in (
                None, self.file, [], {"profiles": {"fallback": {"online": 1}}},
                {**self.placement, "expected_revision": 1}, {**self.placement, "expected_revision": None},
                {**self.placement, "artifacts": True}, {**self.placement, "requires": {"root": [False]}},
            ):
                with self.subTest(placement=placement), self.assertRaisesRegex(ValueError, "placement"):
                    local.explain(self.source, placement=placement, task="root")
            native.assert_not_called()

    def test_excluded_declarations_are_rejected_even_on_an_unselected_task(self):
        for declaration, diagnostic in (
            ('assets=["ns:out"]', "does not support assets"),
            ("assets=[]", "does not support assets"),
            ('after=["root"], trigger_rule="all_done"', "all_done"),
            ("deadline_at_ms=1234", "deadline_at_ms"),
            ('retry={"delay_ms":25, "backoff":"exponential"}', "extended retry"),
            ('retry={"delay_ms":25, "max_retries":2}', "extended retry"),
        ):
            self.source.write_text(f"{_SOURCE}\n@task({declaration})\ndef other(): pass\n", encoding="utf-8")
            with (
                self.subTest(declaration=declaration),
                patch.object(local, "_native") as native,
                self.assertRaisesRegex(ValueError, diagnostic),
            ):
                local.explain(self.source, placement=self.placement, task="root")
            native.assert_not_called()

    def test_strict_explanation_reports(self):
        valid = _reply(_PROFILE_MISS, _PROFILE_OFFLINE)
        bad = [
            [], {**valid, "version": True}, {**valid, "version": 1.0}, {**valid, "version": 2},
            {**valid, "source": _SOURCE}, {**valid, "plan_revision": "sha256:" + "F" * 64},
            {**valid, "plan_revision": "a" * 64}, {**valid, "matches": {}}, _reply(),
            _reply(_PROFILE_MISS), _reply(_PROFILE_MISS, _PROFILE_MISS),
        ]
        for changes in (
            {"task": "join"}, {"task": []}, {"worker": "absent"}, {"worker": {}},
            {"online": 1}, {"online": False}, {"compatible": 0}, {"compatible": True},
            {"reasons": []}, {"reasons": {}}, {"extra": True},
        ):
            bad.append(_reply({**_PROFILE_MISS, **changes}, _PROFILE_OFFLINE))
        for reason in (
            None, {}, {"code": ["slot_mismatch"]}, {"code": "fictional"}, {"code": "missing_capability"},
            {"code": "missing_capability", "capability": False},
            {"code": "missing_capability", "capability": "invalid token"},
            {"code": "slot_mismatch", "capability": "cpu:v1"},
            {"code": "missing_capability", "capability": "cpu:v1", "unknown": 1},
        ):
            bad.append(_reply({**_PROFILE_MISS, "reasons": [reason]}, _PROFILE_OFFLINE))
        missing_field = deepcopy(valid)
        del missing_field["matches"][0]["worker"]
        bad.append(missing_field)
        bad.append(_reply({**_PROFILE_MISS, "reasons": _PROFILE_MISS["reasons"] * 2}, _PROFILE_OFFLINE))
        for reply in (
            *map(_result, bad),
            CompletedProcess([], 0, b'\xff'),
            CompletedProcess([], 0, b'{"version":1,' + json.dumps(valid).encode()[1:]),
            CompletedProcess([], 0, b"[" * 100_000),
            CompletedProcess([], 0, b" " * (local._WIRE_LIMIT + 1)),
        ):
            with (
                patch.object(local, "_native", return_value=reply),
                self.assertRaisesRegex(local.LocalCommandError, "invalid explanation report"),
            ):
                local.explain(self.source, placement=self.placement, task="root")
        with (
            patch.object(local, "_native", return_value=_result(valid, code=1)),
            self.assertRaisesRegex(local.LocalCommandError, "no usable explanation"),
        ):
            local.explain(self.source, placement=self.placement, task="root")

    def test_cli_prints_exact_json_and_rejects_unsupported_options(self):
        stdout, stderr = io.StringIO(), io.StringIO()
        cmd = ["explain", str(self.source), "--placement", str(self.file)]
        reply = _reply(_PROFILE_JOIN, _PROFILE_OFFLINE)
        with (
            redirect_stdout(stdout), redirect_stderr(stderr),
            patch.object(local, "_native", return_value=_result(reply)) as native,
        ):
            self.assertEqual(_local_cli.main([*cmd, "--worker", "specialized"]), 0)
            self.assertEqual(stderr.getvalue(), "")
            self.assertEqual(stdout.getvalue(), json.dumps(reply, separators=(",", ":")) + "\n")
            native.reset_mock()
            for args in (
                cmd, [*cmd, "--task", "root", "--worker", "specialized"],
                ["explain", str(self.source), "--task", "root"],
                *([*cmd, "--task", "root", *flags] for flags in (
                    ["--yaml", "tasks.yml"], ["--artifact-root", "cas"], ["--db", "db"],
                    ["--postgres"], ["--workers", "1"], ["--expected-revision", "1"],
                )),
            ):
                with self.subTest(args=args), self.assertRaises(SystemExit) as exc:
                    _local_cli.main(args)
                self.assertEqual(exc.exception.code, 2)
            self.assertEqual(_local_cli.main([*cmd, "--task", "root", "--task", "root"]), 2)
            self.file.write_text('{"profiles":{},"profiles":{}}', encoding="utf-8")
            self.assertEqual(_local_cli.main([*cmd, "--task", "root"]), 2)
            self.assertEqual(stdout.getvalue(), json.dumps(reply, separators=(",", ":")) + "\n")
            native.assert_not_called()
