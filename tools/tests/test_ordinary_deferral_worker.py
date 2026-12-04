"""Private worker framing controls; native acceptance is tested by flow-local."""

import json
from pathlib import Path
import subprocess
import sys
import unittest

_SDK = Path(__file__).resolve().parents[2] / "python"
_ARG = "--ordinary-deferral-fixture"


def _worker(message, *args):
    return subprocess.run(
        [sys.executable, "-B", "-m", "flow_sdk._local_worker", *args],
        cwd=_SDK, input=json.dumps(message).encode(), capture_output=True, timeout=10,
    )


def _request(body):
    return {
        "version": 1,
        "task": "source",
        "inputs": {},
        "source": f"from flow_sdk.local import task\n@task\ndef source():\n    {body}\n",
    }


class DeferralWorkerFraming(unittest.TestCase):
    def test_standard_worker_never_enables_private_envelope(self):
        request = _request("return False")
        private = {"version": 1, "segment": "first", "request": request}
        ordinary = _worker(request)
        self.assertEqual(ordinary.returncode, 0)
        self.assertEqual(json.loads(ordinary.stdout), {
            "version": 1, "status": "succeeded", "value": False,
        })
        refused = _worker(private)
        self.assertEqual((refused.returncode, refused.stdout), (2, b""))

    def test_continuation_never_defaults_to_first_segment(self):
        continuation = {
            "version": 1, "segment": "continuation", "request": _request("return 42"),
        }
        for checkpoint in ({}, {"checkpoint_hex": None}, {"checkpoint_hex": "7b7"}, {
            "checkpoint_hex": "00" * 2049,
        }):
            with self.subTest(checkpoint_length=len(str(checkpoint))):
                refused = _worker(continuation | checkpoint, _ARG)
                self.assertEqual((refused.returncode, refused.stdout), (2, b""))

    def test_first_segment_caps_reply_checkpoint_before_hex_expansion(self):
        for size in (2048, 2049):
            private = {
                "version": 1, "segment": "first",
                "request": _request(f"return _fixture_defer(1, b'x' * {size})"),
            }
            result = _worker(private, _ARG)
            if size == 2048:
                self.assertEqual(result.returncode, 0)
                self.assertLessEqual(len(result.stdout), 5120)
                self.assertEqual(json.loads(result.stdout)["checkpoint_hex"], "78" * size)
            else:
                self.assertEqual((result.returncode, result.stdout), (2, b""))
