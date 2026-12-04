"""Static authoring and fail-closed candidate phase controls (no native writes)."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest

from flow_sdk import _local_deferral, local

_SDK = Path(__file__).resolve().parents[2] / "python"
_CANDIDATE = "flow_sdk._local_deferral_worker"
_SOURCE = """\
from flow_sdk.local import task
from flow_sdk._local_deferral import defer

@task(deferral="checkpoint_v1")
def poll(*, checkpoint):
    if checkpoint is None:
        return defer(delay_ms=1, checkpoint=b'{"cursor":7}')
    return checkpoint == b'{"cursor":7}'
"""


def _worker(message, module=_CANDIDATE, *args):
    run = subprocess.run(
        [sys.executable, "-B", "-m", module, *args],
        cwd=_SDK, input=json.dumps(message).encode(), capture_output=True, timeout=10,
    )
    return run.returncode, json.loads(run.stdout) if run.stdout else None


class AuthoredDeferral(unittest.TestCase):
    def test_deferred_report_is_exact_and_opt_in(self):
        status = {"status": "deferred", "eligible_at_ms": 7}

        def report(tasks, *, opt_in):
            result = SimpleNamespace(
                returncode=0, stdout=local._encode({"version": 1, "tasks": tasks}),
            )
            return local._report(result, running=False, _allow_deferral=opt_in)["tasks"]

        self.assertEqual(report({"poll": status}, opt_in=True), {"poll": status})
        with self.assertRaises(local.LocalCommandError):
            report({"poll": status}, opt_in=False)
        for tasks in (
            {"poll": {"status": "deferred"}},
            {"poll": status | {"eligible_at_ms": True}},
            {"poll": status | {"checkpoint_hex": "7b7d"}},
            {"poll": status, "other": status},
        ):
            with self.subTest(tasks=tasks), self.assertRaises(local.LocalCommandError):
                report(tasks, opt_in=True)

    def test_opt_in_is_literal_and_private(self):
        with tempfile.TemporaryDirectory() as scratch:
            path = Path(scratch) / "tasks.py"
            path.write_text(_SOURCE, encoding="utf-8")
            self.assertEqual(_local_deferral._execution_plan(path)["tasks"], [
                {"name": "poll", "deferral": "checkpoint_v1", "inputs": {}},
            ])
            with self.assertRaises(ValueError):
                local.plan(path)
        for source in (
            _SOURCE.replace('deferral="checkpoint_v1"', "deferral=True"),
            _SOURCE.replace("*, checkpoint", "checkpoint"),
            _SOURCE.replace("*, checkpoint", "*, checkpoint=None"),
            _SOURCE.replace("*, checkpoint", ""),
            _SOURCE.replace("@task(", '@task(assets=["ns:asset"], '),
            _SOURCE.replace("@task(", '@task(output_codec="json", '),
            _SOURCE + '\n@task(deferral="checkpoint_v1")\ndef other(*, checkpoint): return 0\n',
        ):
            with self.subTest(source=source), self.assertRaises(ValueError):
                _local_deferral._declarations(source)

    def test_declaration_frame_does_not_execute_and_requires_exact_binding(self):
        message = {
            "version": 1, "phase": "validate",
            "source": "from pathlib import nonexistent_candidate_dependency\n" + _SOURCE,
            "tasks": [{"name": "poll", "inputs": {}, "deferral": "checkpoint_v1"}],
        }
        self.assertEqual(_worker(message), (0, {"version": 1, "status": "validated"}))
        message["tasks"][0].pop("deferral")
        self.assertEqual(_worker(message), (2, None))

    def test_no_default_launch_or_cold_continuation(self):
        request = {"version": 1, "source": _SOURCE, "task": "poll", "inputs": {}}
        self.assertEqual(_worker(request, "flow_sdk._local_worker"), (2, None))
        self.assertEqual(_worker(request | {"phase": "first"}), (0, {
            "version": 1, "status": "deferred", "delay_ms": 1,
            "checkpoint_hex": "7b22637572736f72223a377d",
        }))
        continuation = request | {"phase": "continuation"}
        for fields in ({}, {"checkpoint_hex": None}, {"checkpoint_hex": "7B7D"},
                       {"checkpoint_hex": "7"}, {"checkpoint_hex": "00" * 2049}):
            self.assertEqual(_worker(continuation | fields), (2, None))
        self.assertEqual(_worker(continuation | {"checkpoint_hex": "7b22637572736f72223a377d"}), (
            0, {"version": 1, "status": "succeeded", "value": True},
        ))
        self.assertEqual(_worker(request | {"phase": "ordinary"}), (2, None))
        self.assertEqual(_worker(request | {"phase": "classified_retry"}), (2, None))
        self.assertEqual(_worker(request | {"phase": "first"}, _CANDIDATE,
                                 "--ordinary-deferral-fixture"), (2, None))

    def test_another_defer_or_invalid_cooperative_end_is_not_classified(self):
        request = {
            "version": 1, "source": _SOURCE.replace("if checkpoint is None:", "if True:"),
            "task": "poll", "inputs": {},
        }
        self.assertEqual(_worker(request | {
            "phase": "continuation", "checkpoint_hex": "7b7d",
        }), (2, None))
        for invalid in ("delay_ms=True", "delay_ms=60001", "delay_ms=0"):
            bad = request | {"source": request["source"].replace("delay_ms=1", invalid)}
            self.assertEqual(_worker(bad | {"phase": "first"}), (2, None))
