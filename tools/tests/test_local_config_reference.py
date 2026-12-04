"""Fixed local worker probe; no native launch or receipt authority."""

import base64
import hashlib
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import textwrap
import unittest
from unittest.mock import patch

from flow_sdk import _local_config, local


_SOURCE = textwrap.dedent('''\
    from flow_sdk.local import task

    @task
    def work(
        *,
        batch_size: ("i64", "RUSTFLOW_CONFIG_BATCH_SIZE"),
        token: ("secret_utf8", "RUSTFLOW_SECRET_CONFIG_TOKEN"),
    ):
        from pathlib import Path
        import sys

        Path("entered").touch()
        assert type(batch_size) is int
        assert type(token) is str and token.startswith("test-") and token.endswith("é")
        if batch_size < 0:
            assert token.endswith("e\\u0301-é")
        # Model a task/library logging the value by accident.
        print(token)
        print(token, file=sys.stderr)
        return batch_size > 0
''')
_COUNT = b"RUSTFLOW_CONFIG_BATCH_SIZE"
_TOKEN = b"RUSTFLOW_SECRET_CONFIG_TOKEN"
_PYTHON = Path(__file__).resolve().parents[2] / "python"
_WORKER = "flow_sdk._local_config_worker"
_BOOTSTRAP = (
    "import runpy, sys;"
    "sys.path.insert(0, sys.argv.pop(1));"
    "runpy.run_module(sys.argv.pop(1), run_name='__main__')"
)


class LocalConfigReference(unittest.TestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.entered = self.folder / "entered"
        self.secret = ("test-" + secrets.token_hex(20) + "é").encode()
        self.provision = {_COUNT: b"58293173", _TOKEN: self.secret}
        self.frame = _local_config._encode_plan(_SOURCE)

    def run_worker(self, frame, env, *, module=_WORKER):
        self.entered.unlink(missing_ok=True)
        result = subprocess.run(
            [sys.executable, "-I", "-B", "-c", _BOOTSTRAP, str(_PYTHON), module],
            input=frame,
            cwd=self.folder,
            env=env,
            capture_output=True,
            check=False,
            timeout=10,
        )
        self.assert_secret_free(frame, result.stdout, result.stderr)
        self.assertEqual(result.stderr, b"")
        return result

    def assert_secret_free(self, *records):
        for record in records:
            for spelling in (
                self.secret, self.secret.hex().encode(), base64.b64encode(self.secret),
                hashlib.sha256(self.secret).hexdigest().encode(),
            ):
                # Assertion diagnostics also must not print the value.
                self.assertFalse(spelling in record, "credential found in framework bytes")

    def test_authoring_without_provisioning_and_real_typed_task(self):
        with patch.dict(os.environb, self.provision, clear=True):
            self.assertEqual(_local_config._encode_plan(_SOURCE), self.frame)
        self.assertFalse(self.entered.exists())
        self.assertFalse(self.provision[_COUNT] in self.frame)
        self.assertEqual(
            local._decode(self.frame),
            {
                "version": 1, "source": _SOURCE, "task": "work",
                "config": {
                    "batch_size": {"type": "i64", "env": _COUNT.decode()},
                    "token": {"type": "secret_utf8", "env": _TOKEN.decode()},
                },
            },
        )
        first = self.run_worker(self.frame, self.provision)
        self.assertEqual(first.returncode, 0)
        self.assertTrue(self.entered.is_file())
        self.assertEqual(
            local._decode(first.stdout), {"version": 1, "status": "succeeded", "value": True},
        )

        # Reprovision without rewriting the authoring plan, including the
        # signed integer lower bound and exact decomposed UTF-8 handling.
        replacement = b"test-e\xcc\x81-\xc3\xa9"
        second = self.run_worker(
            self.frame, {_COUNT: b"-9223372036854775808", _TOKEN: replacement},
        )
        self.assertEqual(second.returncode, 0)
        self.assertTrue(self.entered.is_file())
        self.assertEqual(
            local._decode(second.stdout),
            {"version": 1, "status": "succeeded", "value": False},
        )
        self.assertFalse(replacement in second.stdout)

    def test_invalid_or_missing_provisioning_refuses_before_body(self):
        cases = [
            {}, {_COUNT: b"1"}, {_TOKEN: self.secret},
            {**self.provision, b"OTHER_TOKEN": self.secret, _TOKEN: b""},
            {**self.provision, _TOKEN: b"\xff"},
            {**self.provision, _TOKEN: b"x" * 4097},
            *({**self.provision, _COUNT: bad} for bad in (
                b"true", b"", b" 1", b"01", b"+1", b"-0", b"1.0",
                b"9223372036854775808", b"-9223372036854775809", b"1" * 21,
            )),
        ]
        for index, env in enumerate(cases):
            with self.subTest(case=index):
                result = self.run_worker(self.frame, env)
                self.assertEqual(result.returncode, 0)
                self.assertEqual(local._decode(result.stdout), {"version": 1, "status": "failed"})
                self.assertFalse(self.entered.exists())

    def test_non_identical_or_malformed_requests_refuse(self):
        request = local._decode(self.frame)
        for frame in [
            local._encode({**request, "task": "other"}),
            local._encode({**request, "config": {}}),
            local._encode({**request, "config": {
                **request["config"], "token": {"type": "secret_utf8", "env": "OTHER_TOKEN"},
            }}),
            local._encode({**request, "inputs": {}}),
            local._encode({**request, "version": True}),
            b'{"version":1,' + self.frame[1:],  # duplicate member
        ]:
            result = self.run_worker(frame, self.provision)
            self.assertEqual(result.returncode, 2)
            self.assertEqual(result.stdout, b"")
            self.assertFalse(self.entered.exists())

    def test_invalid_authoring_refuses_without_echoing_literal(self):
        for source in (
            _SOURCE.replace('"secret_utf8"', '"str"'),
            _SOURCE.replace(_TOKEN.decode(), "HOME"),
            _SOURCE.replace('token: ("secret_utf8", "RUSTFLOW_SECRET_CONFIG_TOKEN")', "token"),
            _SOURCE.replace("batch_size:", "other:"),
            _SOURCE.replace("@task", "@task(retry={})"),
            _SOURCE + "\n@task\ndef other(): pass\n",
            _SOURCE.replace("return batch_size", "yield batch_size"),
            _SOURCE.replace("import task", f"import task; {self.secret.decode()!r}"),
        ):
            with self.assertRaisesRegex(ValueError, "^invalid typed config declaration$") as caught:
                _local_config._encode_plan(source)
            self.assert_secret_free(str(caught.exception).encode())

    def test_body_exception_uses_ordinary_failed_reply_without_message(self):
        frame = _local_config._encode_plan(
            _SOURCE.replace("return batch_size > 0", "raise ValueError(token)"),
        )
        result = self.run_worker(frame, self.provision)
        self.assertTrue(self.entered.is_file())
        self.assertEqual(result.returncode, 0)
        self.assertEqual(local._decode(result.stdout), {"version": 1, "status": "failed"})

    def test_stock_planner_and_worker_have_no_binding(self):
        with self.assertRaisesRegex(ValueError, "annotations"):
            local._plan(_SOURCE)
        for frame in (
            self.frame,
            local._encode({"version": 1, "source": _SOURCE, "task": "work", "inputs": {}}),
        ):
            result = self.run_worker(frame, self.provision, module="flow_sdk._local_worker")
            self.assertEqual(result.returncode, 2)
            self.assertEqual(result.stdout, b"")
            self.assertFalse(self.entered.exists())


if __name__ == "__main__":
    unittest.main()
