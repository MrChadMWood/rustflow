"""Boundary checks for opt-in inline bytes on the local worker pipe."""

import json
import unittest

from flow_sdk import _local_worker


_SOURCE = """\
from flow_sdk.local import task

@task
def root():
    return None

@task(inputs={"value": "root"})
def echo(value):
    return value
"""

_FAILED = {"version": 1, "status": "failed"}


def _frame(**changes):
    message = {"version": 1, "source": _SOURCE, "task": "echo", "inputs": {"value": None}}
    message.update(changes)
    return json.dumps(message).encode()


def _run(raw):
    return _local_worker._execute(*_local_worker._request(raw))


class ArtifactWorkerTests(unittest.TestCase):
    def test_exact_bytes_in_and_out_including_empty_and_limit(self):
        for text in ("", "000aff", "00ff" * 1024):
            wire = {"bytes_hex": text}
            request = _local_worker._request(_frame(inputs={"value": wire}, artifacts=True))
            self.assertIs(type(request[2]["value"]), bytes)
            self.assertEqual(request[2]["value"].hex(), text)
            self.assertEqual(
                _local_worker._execute(*request),
                {"version": 1, "status": "succeeded", "value": wire},
            )

    def test_opt_in_is_exact_boolean_and_required_for_input(self):
        inputs = {"value": {"bytes_hex": "abcd"}}
        for flags in ({}, {"artifacts": False}, {"artifacts": None}, {"artifacts": 1}):
            with self.subTest(flags=flags), self.assertRaises(ValueError):
                _local_worker._request(_frame(inputs=inputs, **flags))
        for value in (False, 0, None):
            for flags in ({}, {"artifacts": False}, {"artifacts": True}):
                with self.subTest(value=value, flags=flags):
                    reply = _run(_frame(inputs={"value": value}, **flags))
                    self.assertEqual(reply["status"], "succeeded")
                    self.assertIs(type(reply["value"]), type(value))
                    self.assertEqual(reply["value"], value)

    def test_invalid_wire_values_are_rejected_before_executing(self):
        for value in (
            ["abcd"],
            {"bytes_hex": "a"},
            {"bytes_hex": "AB"},
            {"bytes_hex": "ab\n "},
            {"bytes_hex": "ａｂ"},
            {"bytes_hex": 123},
            {"bytes_hex": "00", "path": "/dev/null"},
            {"url": "file:///dev/null"},
            {"bytes_hex": "00" * 2049},
        ):
            with self.subTest(value=repr(value)[:80]), self.assertRaises(ValueError):
                _local_worker._request(_frame(inputs={"value": value}, artifacts=True))
        duplicate = _frame(inputs={"value": {"bytes_hex": "ff"}}, artifacts=True).replace(
            b'"bytes_hex": "ff"', b'"bytes_hex": "ff", "bytes_hex": "ff"'
        )
        with self.assertRaises(ValueError):
            _local_worker._request(duplicate)

    def test_return_requires_opt_in_and_exact_bounded_bytes(self):
        def run_return(expression, **flags):
            return _run(_frame(source=_SOURCE.replace("return value", expression), **flags))

        self.assertEqual(run_return("return b'bytes'"), _FAILED)
        self.assertEqual(run_return("return b'bytes'", artifacts=False), _FAILED)
        for expression in (
            "return b'x' * 2049",
            "return bytearray(b'x')",
            "return memoryview(b'x')",
            "return type('Subclass', (bytes,), {})(b'x')",
            "return {'bytes_hex': '78'}",
        ):
            with self.subTest(expression=expression):
                self.assertEqual(run_return(expression, artifacts=True), _FAILED)


if __name__ == "__main__":
    unittest.main()
