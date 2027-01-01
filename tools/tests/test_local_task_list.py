"""Source CLI and SDK checks for ordinary task discovery."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import textwrap
import unittest
from unittest.mock import patch

from rflow import local


_SOURCE = textwrap.dedent("""\
    from fractions import local_task_list_import_probe
    from pathlib import Path
    from rflow.local import task

    @task(after=["source_b", "source_a"], trigger_rule="all_done")
    def finish():
        raise AssertionError("must not run")

    @task(inputs={"z": "source_b", "a": "source_a"}, after=["source_a"])
    def consume(a, z):
        raise AssertionError("must not run")

    @task(retry={"delay_ms": 25})
    def source_b():
        raise AssertionError("must not run")

    @task
    def source_a():
        Path(BODY_MARKER).touch()
        raise AssertionError("must not run")
""")
_LISTING = {
    "version": 1,
    "tasks": [
        {
            "name": "consume", "inputs": {"a": "source_a", "z": "source_b"},
            "after": ["source_a"], "trigger_rule": "all_success",
        },
        {
            "name": "finish", "inputs": {}, "after": ["source_a", "source_b"],
            "trigger_rule": "all_done",
        },
        {"name": "source_a", "inputs": {}, "after": [], "trigger_rule": "all_success"},
        {"name": "source_b", "inputs": {}, "after": [], "trigger_rule": "all_success"},
    ],
}


class LocalTaskList(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = self.root / "dag.py"
        self.definition = _SOURCE.replace("BODY_MARKER", repr(str(self.root / "body-called")))
        self.source.write_text(self.definition, encoding="utf-8")
        self.probe = self.root / "fractions.py"
        self.probe.write_text(
            "from pathlib import Path\n"
            f"Path({str(self.root / 'imported')!r}).touch()\n",
            encoding="utf-8",
        )

    def cli(self, command, *args):
        return subprocess.run(
            [sys.executable, "-B", "-s", "-m", "rflow._local_cli", command, self.source, *args],
            cwd=self.root,
            env={
                **os.environ,
                "PYTHONPATH": str(Path(__file__).resolve().parents[2] / "python"),
                "RUSTFLOW_POSTGRES_DSN": "not-a-backend-config-for-this-command",
            },
            capture_output=True, text=True, check=False,
        )

    def assert_untouched(self):
        self.assertEqual(set(self.root.iterdir()), {self.source, self.probe})

    def test_cli_and_sdk_list_only_direct_edges_and_control_in_lexical_order(self):
        with patch.object(local, "_native", side_effect=AssertionError("native called")):
            report = local.list_tasks(self.source)
        self.assertEqual(report, _LISTING)
        encoded = json.dumps(_LISTING, separators=(",", ":")) + "\n"
        result = self.cli("list", "--json")
        self.assertEqual((result.returncode, result.stdout, result.stderr), (0, encoded, ""))

        # Reordering equivalent declarations must not change the listing bytes.
        self.source.write_text(
            self.definition.replace('"z": "source_b", "a": "source_a"', '"a": "source_a", "z": "source_b"')
            .replace('["source_b", "source_a"]', '["source_a", "source_b"]'),
            encoding="utf-8",
        )
        result = self.cli("list", "--json")
        self.assertEqual((result.returncode, result.stdout, result.stderr), (0, encoded, ""))
        result = self.cli("list")
        self.assertEqual((result.returncode, result.stderr), (0, ""))
        self.assertEqual(result.stdout.splitlines(), [
            "DAG: 4 tasks",
            "  consume: a <- source_a.result; z <- source_b.result; after source_a",
            "  finish: after source_a, source_b; trigger all_done",
            "  source_a",
            "  source_b",
        ])
        self.assert_untouched()

    def test_summary_counts_one_task_in_the_singular(self):
        self.source.write_text("from rflow.local import task\n@task\ndef only(): return 1\n",
                               encoding="utf-8")
        result = self.cli("list")
        self.assertEqual((result.returncode, result.stdout, result.stderr), (0, "DAG: 1 task\n  only\n", ""))

    def test_invalid_and_unsupported_source_keeps_plan_refusal_without_partial_output(self):
        cases = (
            (self.definition.replace('after=["source_a"]', 'after=["unknown"]'), "unknown upstream"),
            (self.definition.replace("@task\ndef source_a", '@task(after=["consume"])\ndef source_a'),
             "contains a cycle"),
            ('from rflow.local import task\n'
             '@task(assets=["ns:a"], subsettable=True)\n'
             'def source_a(requested_asset): return b"bytes"\n',
             "two or more when subsettable"),
        )
        for source, message in cases:
            with self.subTest(message=message):
                self.source.write_text(source, encoding="utf-8")
                with self.assertRaisesRegex(ValueError, message) as original:
                    local.plan(self.source)
                with self.assertRaisesRegex(ValueError, message) as listed:
                    local.list_tasks(self.source)
                self.assertEqual(str(listed.exception), str(original.exception))
                plan, result = self.cli("plan"), self.cli("list", "--json")
                self.assertEqual((result.returncode, result.stdout), (2, ""))
                self.assertEqual(result.stderr, plan.stderr)
                self.assertIn(message, result.stderr)
                self.assert_untouched()

    def test_list_refuses_backend_and_store_arguments(self):
        for args in (("--db", "new.sqlite"), ("--postgres",), ("--artifact-root", "cas")):
            with self.subTest(args=args):
                result = self.cli("list", *args)
                self.assertEqual((result.returncode, result.stdout), (2, ""))
                self.assertIn("invalid command arguments", result.stderr)
        self.assert_untouched()
