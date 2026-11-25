"""Tests for the developer handoff helper, not native Rustflow qualification."""
from __future__ import annotations

import contextlib
import hashlib
import io
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import subprocess
import sys
import unittest
from unittest.mock import patch

from current_cli import build_current_cli

TOOL = Path(__file__).resolve().parents[1] / 'project.py'


def load_tool():
    if not TOOL.is_file():
        raise AssertionError('The delivered developer helper tools/project.py does not exist yet.')
    spec = importlib.util.spec_from_file_location('rustflow_project_helper', TOOL)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class CommandChecks(unittest.TestCase):
    def test_runner_discovers_only_owned_methods_and_keeps_exact_selection(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            tools = root / 'tools/tests'
            tools.mkdir(parents=True)
            (root / 'tests/fake_service').mkdir(parents=True)
            manifest = root / 'tests/fixtures/compatibility/cases.txt'
            manifest.parent.mkdir(parents=True)
            historical = 'test_rs10_parent.Parent.test_old_reader'
            manifest.write_text(historical + '\n')
            (tools / 'test_rs10_parent.py').write_text(
                'import unittest\nclass Parent(unittest.TestCase):\n'
                ' def test_current(self): pass\n def test_old_reader(self): pass\n')
            (tools / 'test_rs10_child.py').write_text(
                'from test_rs10_parent import Parent\nclass Child(Parent):\n'
                ' def test_own(self): pass\n')

            def run(*args):
                return subprocess.run([sys.executable, '-B', str(TOOL), '--root', str(root),
                                       'test-tools', *args], capture_output=True, text=True)

            listed = run('--list')
            self.assertEqual(listed.returncode, 0, listed.stderr)
            report = json.loads(listed.stdout)
            self.assertCountEqual(report['cases'], ['test_rs10_parent.Parent.test_current',
                                                   'test_rs10_child.Child.test_own'])
            self.assertEqual(report['separate_compatibility_cases'], [historical])
            discovered = run()
            self.assertEqual(discovered.returncode, 0, discovered.stderr)
            self.assertIn('Ran 2 tests', discovered.stderr)
            explicit = run('--case', 'test_rs10_child.Child.test_current')
            self.assertEqual(explicit.returncode, 0, explicit.stderr)
            self.assertIn('Ran 1 test', explicit.stderr)
            alias = run('--case', 'test_rs10_child.Child.test_old_reader', '--list')
            self.assertNotEqual(alias.returncode, 0)
            self.assertIn('Historical reader cases require --compatibility', alias.stderr)
            reexport = run('--case', 'test_rs10_child.Parent.test_current', '--list')
            self.assertNotEqual(reexport.returncode, 0)
            self.assertIn('Selected test lookup failed', reexport.stderr)
            old = run('--compatibility')
            self.assertEqual(old.returncode, 0, old.stderr)
            self.assertIn('Ran 1 test', old.stderr)

    def test_explicit_current_cli_checks_digest_and_excludes_pinned_readers(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            manifest = root / 'tests/fixtures/compatibility/readers.json'
            manifest.parent.mkdir(parents=True)
            executable = root / 'flow'
            executable.write_bytes(b'synthetic current executable')
            executable.chmod(0o700)
            selected = hashlib.sha256(executable.read_bytes()).hexdigest()
            manifest.write_text('{}')
            setting = 'RUSTFLOW_CURRENT_DEBUG_CLI'
            with patch.dict(os.environ, {setting: str(executable), setting + '_SHA256': selected}):
                self.assertEqual(build_current_cli(root), executable)
                executable.write_bytes(b'synthetic predecessor executable')
                with self.assertRaisesRegex(AssertionError, 'SHA-256 mismatch'):
                    build_current_cli(root)
            predecessor = hashlib.sha256(executable.read_bytes()).hexdigest()
            manifest.write_text(json.dumps({'predecessor': {'sha256': predecessor}}))
            with patch.dict(os.environ, {setting: str(executable), setting + '_SHA256': predecessor}):
                with self.assertRaisesRegex(AssertionError, 'pinned compatibility executable'):
                    build_current_cli(root)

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
