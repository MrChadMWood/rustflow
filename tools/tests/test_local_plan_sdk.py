"""Static plan, native declaration frame, and worker argument boundary checks."""

import json
import os
from pathlib import Path
import tempfile
import textwrap
import unittest
from unittest.mock import patch

from flow_sdk import _local_worker, local


_IMPORT = "from flow_sdk.local import task, RetryTask\n"
_ROOT = _IMPORT + "@task\ndef root(): return False\n"
_MIXED = _IMPORT + textwrap.dedent("""\
    @task(after=["z_control", "data"], inputs={"value": "data"}, retry={"delay_ms": 25})
    def join(*, value):
        if value is not False:
            raise RetryTask
        return 42

    @task(after=["root"])
    def z_control():
        return 7

    @task(inputs={"flag": "root"})
    def data(flag):
        return flag

    @task(after=[])
    def root():
        return False
""")
_TASKS = [
    {
        "name": "join",
        "inputs": {"value": "data"},
        "after": ["data", "z_control"],
        "retry": {"delay_ms": 25},
    },
    {"name": "z_control", "inputs": {}, "after": ["root"]},
    {"name": "data", "inputs": {"flag": "root"}},
    {"name": "root", "inputs": {}},
]


class LocalPlanSDK(unittest.TestCase):
    def test_plan_is_source_free_and_needs_no_imports_engine_or_backend(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "dag.py"
            # Valid static declaration; actually importing it would fail.
            path.write_text(
                "from math import nonexistent_flow_preview_member\n" + _MIXED,
                encoding="utf-8",
            )
            with (
                patch.dict(os.environ, clear=True),
                patch.object(local, "_backend_args", side_effect=AssertionError),
                patch.object(local, "_native", side_effect=AssertionError),
            ):
                result = local.plan(path)
        self.assertEqual(
            result,
            {"version": 1, "tasks": [_TASKS[i] for i in (2, 0, 3, 1)]},
        )
        self.assertEqual(json.loads(json.dumps(result)), result)

    def test_run_and_resume_frames_share_edge_shape_and_exact_source(self):
        source = _MIXED.replace("\n", "\r\n")
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "dag.py"
            path.write_bytes(source.encode())
            for command in ("run", "resume"):
                with self.subTest(command=command):
                    _, frame = local._run_request(
                        path, None, 2, postgres=True, command=command
                    )
                    self.assertEqual(
                        json.loads(frame),
                        {"version": 1, "source": source, "tasks": _TASKS},
                    )

    def test_data_only_retry_frame_stays_byte_identical(self):
        suffix = (
            '@task(retry={"delay_ms":250}, inputs={"x":"root"})\ndef a(x): return x\n'
        )
        for root in (_ROOT, _ROOT.replace("@task", "@task(after=[])")):
            source = root + suffix
            with self.subTest(source=source), tempfile.TemporaryDirectory() as folder:
                path = Path(folder) / "dag.py"
                path.write_text(source, encoding="utf-8")
                _, frame = local._run_request(path, "db", 1)
                self.assertEqual(
                    frame,
                    b'{"version":1,"source":'
                    + json.dumps(source).encode()
                    + b',"tasks":[{"name":"root","inputs":{}},'
                    b'{"name":"a","inputs":{"x":"root"},"retry":{"delay_ms":250}}]}',
                )

    def test_refuses_invalid_control_declarations_and_graphs_before_launch(self):
        invalid = {
            "tuple": ('after=("root",)', "literal list"),
            "none": ("after=None", "literal list"),
            "unpacking": ('after=[*["root"]]', "literal task names"),
            "comprehension": ('after=[n for n in ["root"]]', "literal list"),
            "name expression": ("after=[root]", "literal task names"),
            "nonstring": ("after=[1]", "literal task names"),
            "unicode": ('after=["røot"]', "literal task names"),
            "duplicate": ('after=["root", "root"]', "duplicate upstream"),
            "missing": ('after=["unknown"]', "unknown upstream"),
            "self": ('after=["a"]', "contains a cycle"),
            "trigger": (
                'after=["root"], trigger="all_done"',
            "only inputs, retry, after, assets and subsettable",
            ),
        }
        cases = {
            reason: (f"@task({options})\ndef a(): pass\n", diagnostic)
            for reason, (options, diagnostic) in invalid.items()
        }
        cases["mixed cycle"] = (
            '@task(after=["b"])\ndef a(): pass\n'
            '@task(inputs={"x":"a"})\ndef b(x): pass\n',
            "contains a cycle",
        )
        with (
            tempfile.TemporaryDirectory() as folder,
            patch.object(local, "_native") as native,
        ):
            path = Path(folder) / "dag.py"
            db = Path(folder) / "db"
            for reason, (suffix, diagnostic) in cases.items():
                with self.subTest(reason=reason):
                    path.write_text(_ROOT + suffix, encoding="utf-8")
                    for command in (local.plan, local.run, local.resume):
                        args = (path,) if command is local.plan else (path, db)
                        with self.assertRaisesRegex(ValueError, diagnostic):
                            command(*args)
            native.assert_not_called()
            self.assertFalse(db.exists())

    def test_worker_validates_graph_but_receives_only_data_kwargs(self):
        def request(**changes):
            message = {
                "version": 1,
                "source": _MIXED,
                "task": "join",
                "inputs": {"value": False},
                **changes,
            }
            return _local_worker._request(json.dumps(message).encode())

        self.assertEqual(
            _local_worker._execute(*request()),
            {"version": 1, "status": "succeeded", "value": 42},
        )
        self.assertEqual(
            _local_worker._execute(*request(inputs={"value": True})),
            {"version": 1, "status": "retryable"},
        )
        with self.assertRaisesRegex(ValueError, "does not match local plan"):
            request(inputs={"value": False, "z_control": 7})
        with self.assertRaisesRegex(ValueError, "invalid worker request"):
            request(after=["z_control"])
        with self.assertRaisesRegex(ValueError, "unknown upstream"):
            request(source=_MIXED.replace('after=["root"]', 'after=["missing"]'))
