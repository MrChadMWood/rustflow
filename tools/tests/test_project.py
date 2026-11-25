"""Tests for the developer handoff helper, not native Rustflow qualification."""
from __future__ import annotations

import contextlib
import io
import importlib.util
import json
from pathlib import Path
import tempfile
import subprocess
import sys
import unittest

TOOL = Path(__file__).resolve().parents[1] / 'project.py'


def load_tool():
    if not TOOL.is_file():
        raise AssertionError('The delivered developer helper tools/project.py does not exist yet.')
    spec = importlib.util.spec_from_file_location('rustflow_project_helper', TOOL)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class CommandChecks(unittest.TestCase):
    def test_task_lookup_returns_every_joined_acceptance_row(self):
        result = subprocess.run([sys.executable, '-B', str(TOOL), 'task', 'LF-T001', '--tests'],
                                capture_output=True, text=True, check=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual({row['acceptance_id'] for row in report['acceptance_rows']},
                         set(report['contract']['acceptance_ids']))

    def test_unknown_task_lookup_rejects(self):
        result = subprocess.run([sys.executable, '-B', str(TOOL), 'task', 'LF-T999'],
                                capture_output=True, text=True, check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Unknown', result.stderr)

    def test_runner_rejects_a_skipped_reference_suite(self):
        tool = load_tool()
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / 'test_synthetic_skip_case.py').write_text(
                "import unittest\nclass Sample(unittest.TestCase):\n"
                " @unittest.skip('synthetic negative control')\n"
                " def test_case(self): pass\n", encoding='utf-8')
            output = io.StringIO()
            with contextlib.redirect_stdout(output), contextlib.redirect_stderr(io.StringIO()):
                self.assertNotEqual(tool.run_tests(root), 0)
            report = json.loads(output.getvalue())
            self.assertEqual(report['tests_run'], 1)
            self.assertEqual(report['skips'], 1)
            self.assertEqual(report['errors'], 0)

    def test_runner_rejects_an_empty_reference_suite(self):
        tool = load_tool()
        with tempfile.TemporaryDirectory() as folder:
            output = io.StringIO()
            with contextlib.redirect_stdout(output), contextlib.redirect_stderr(io.StringIO()):
                self.assertNotEqual(tool.run_tests(Path(folder)), 0)
            report = json.loads(output.getvalue())
            self.assertEqual(report['tests_run'], 0)
            self.assertEqual(report['errors'], 0)


if __name__ == '__main__':
    unittest.main()
