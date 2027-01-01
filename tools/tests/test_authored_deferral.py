"""Static authoring and fail-closed checkpoint phase controls (no native writes)."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest

from rflow import _local_deferral_worker, local

_SDK = Path(__file__).resolve().parents[2] / "python"
_CANDIDATE = "rflow._local_deferral_worker"
_SOURCE = """\
from rflow.local import defer, task

@task(deferral="checkpoint_v1")
def poll(*, checkpoint):
    if checkpoint is None:
        return defer(delay_ms=1, checkpoint=b'{"cursor":7}')
    return checkpoint == b'{"cursor":7}'
"""


def _worker(message, module=_CANDIDATE, *args):
    run = subprocess.run(
        [sys.executable, "-B", "-m", module, *args],
        cwd=_SDK, input=json.dumps(message).encode(), capture_output=True,
    )
    return run.returncode, json.loads(run.stdout) if run.stdout else None


class AuthoredDeferral(unittest.TestCase):
    def test_deferred_report_is_exact_and_omits_checkpoint(self):
        status = {"status": "deferred", "eligible_at_ms": 7}

        def report(tasks):
            result = SimpleNamespace(
                returncode=0, stdout=local._encode({"version": 1, "tasks": tasks}),
            )
            return local._report(result, running=False)["tasks"]

        self.assertEqual(report({"poll": status}), {"poll": status})
        for tasks in (
            {"poll": {"status": "deferred"}},
            {"poll": status | {"eligible_at_ms": True}},
            {"poll": status | {"checkpoint_hex": "7b7d"}},
            {"poll": status, "other": status},
        ):
            with self.subTest(tasks=tasks), self.assertRaises(local.LocalCommandError):
                report(tasks)

    def test_opt_in_is_literal_and_lowers_into_ordinary_execution(self):
        with tempfile.TemporaryDirectory() as scratch:
            path = Path(scratch) / "tasks.py"
            path.write_text(_SOURCE, encoding="utf-8")
            _, frame = local._run_request(path, path.with_suffix(".sqlite"), 1)
            declarations = [
                {"name": "poll", "deferral": "checkpoint_v1", "inputs": {}},
            ]
            self.assertEqual(local._decode(frame)["tasks"], declarations)
            self.assertEqual(local.plan(path)["tasks"], declarations)
        for source in (
            _SOURCE.replace('deferral="checkpoint_v1"', "deferral=True"),
            _SOURCE.replace("*, checkpoint", "checkpoint"),
            _SOURCE.replace("*, checkpoint", ""),
            _SOURCE.replace("@task(", '@task(assets=["ns:asset"], '),
        ):
            with self.subTest(source=source), self.assertRaises(ValueError):
                _local_deferral_worker._declarations(source)
        # Any task may defer: a checkpoint default, a codec and a second
        # deferring task are declarations like any other (the wire rules
        # still bound the PreviewStore routes).
        for source in (
            _SOURCE.replace("*, checkpoint", "*, checkpoint=None"),
            _SOURCE.replace("@task(", '@task(output_codec="json", '),
            _SOURCE + '\n@task(deferral="checkpoint_v1")\ndef other(*, checkpoint): return 0\n',
        ):
            with self.subTest(source=source):
                _local_deferral_worker._declarations(source)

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
        self.assertEqual(_worker(request, "rflow._local_worker"), (2, None))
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
