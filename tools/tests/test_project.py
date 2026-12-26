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
            replay = 'test_rs10_parent.Parent.test_replay'
            recorded = 'test_rs10_parent.Parent.test_retired'
            (root / 'tools/historical-test-cases.txt').write_text(
                replay + '\n# recorded-cut-only: ' + recorded + '\n')
            (tools / 'test_rs10_parent.py').write_text(
                'import unittest\nclass Parent(unittest.TestCase):\n'
                ' def test_current(self): print("test diagnostic")\n def test_old_reader(self): pass\n'
                ' def test_replay(self): self.fail("missing old packet")\n'
                ' def test_retired(self): self.fail("retired command executed")\n')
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
            self.assertEqual(report['separate_historical_cases'], [replay])
            self.assertEqual(report['recorded_cut_only_cases'], [recorded])
            discovered = run()
            self.assertEqual(discovered.returncode, 0, discovered.stderr)
            self.assertIn('Ran 2 tests', discovered.stderr)
            self.assertIn('test diagnostic', discovered.stderr)
            self.assertEqual(json.loads(discovered.stdout)['tests_run'], 2)
            explicit = run('--case', 'test_rs10_child.Child.test_current')
            self.assertEqual(explicit.returncode, 0, explicit.stderr)
            self.assertIn('Ran 1 test', explicit.stderr)
            duplicate = run('--case', 'test_rs10_child.Child.test_current',
                            '--case', 'test_rs10_parent.Parent.test_current')
            self.assertEqual(duplicate.returncode, 2)
            self.assertIn('duplicate the same defining case', duplicate.stderr)
            module = run('--module', 'test_rs10_parent.py')
            self.assertEqual(module.returncode, 0, module.stderr)
            module_report = json.loads(module.stdout)
            self.assertEqual(module_report['cases'], ['test_rs10_parent.Parent.test_current'])
            self.assertEqual(module_report['separate_historical_cases'], [replay])
            self.assertEqual(module_report['recorded_cut_only_cases'], [recorded])
            self.assertEqual(module_report['separate_compatibility_cases'], [historical])
            # --durations records each selected module's wall seconds.
            timed = root / 'durations.tsv'
            modules = run('--module', 'test_rs10_parent.py', '--module', 'test_rs10_child.py',
                          '--durations', str(timed))
            self.assertEqual(modules.returncode, 0, modules.stderr)
            rows = [line.split('\t') for line in timed.read_text().splitlines()]
            self.assertEqual(rows[0], ['module', 'elapsed_s'])
            self.assertCountEqual([name for name, _ in rows[1:]],
                                  ['test_rs10_parent.py', 'test_rs10_child.py'])
            self.assertTrue(all(float(seconds) >= 0 for _, seconds in rows[1:]))
            self.assertEqual(run('--durations', str(timed)).returncode, 2)
            omitted = run('--module', 'test_rs10_parent.py', '--match', 'old_reader')
            self.assertEqual(omitted.returncode, 2)
            self.assertEqual(json.loads(omitted.stdout)['separate_compatibility_cases'], [historical])
            alias = run('--case', 'test_rs10_child.Child.test_old_reader', '--list')
            self.assertNotEqual(alias.returncode, 0)
            self.assertIn('Historical reader cases require --compatibility', alias.stderr)
            replay_alias = run('--case', 'test_rs10_child.Child.test_replay', '--list')
            self.assertEqual(replay_alias.returncode, 2)
            self.assertIn('require --historical', replay_alias.stderr)
            self.assertEqual(json.loads(run('--historical', '--list').stdout)['cases'], [replay])
            for name in (recorded, 'test_rs10_child.Child.test_retired'):
                for flags in ((), ('--historical',)):
                    refusal = run(*flags, '--case', name, '--list')
                    self.assertEqual(refusal.returncode, 2, refusal.stderr)
                    self.assertIn('Recorded source cut only: ' + recorded, refusal.stderr)
            absent = run('--historical', '--case', replay)
            self.assertEqual(absent.returncode, 2)
            self.assertEqual(json.loads(absent.stdout)['failures'], 1)
            reexport = run('--case', 'test_rs10_child.Parent.test_current', '--list')
            self.assertNotEqual(reexport.returncode, 0)
            self.assertIn('Selected test lookup failed', reexport.stderr)
            foreign = root / 'foreign'
            foreign.mkdir()
            (foreign / 'test_rs16_foreign.py').write_text(
                'import unittest\nclass Foreign(unittest.TestCase):\n def test_current(self): pass\n')
            with patch.dict(os.environ, {'PYTHONPATH': str(foreign)}):
                injected = run('--case', 'test_rs16_foreign.Foreign.test_current')
            self.assertEqual(injected.returncode, 2)
            self.assertIn('is not from the developer checkout', injected.stderr)
            old = run('--compatibility')
            self.assertEqual(old.returncode, 0, old.stderr)
            self.assertIn('Ran 1 test', old.stderr)

    def test_explicit_current_cli_checks_digest_and_excludes_pinned_readers(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            manifest = root / 'tests/fixtures/compatibility/readers.json'
            manifest.parent.mkdir(parents=True)
            executable = root / 'rflow'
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
        result = subprocess.run([sys.executable, '-B', str(TOOL), 'task', 'R32-M1-01', '--tests'],
                                capture_output=True, text=True, check=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report['product_qualification'], 'NOT_RUN')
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

    def test_actual_outcomes_and_fixture_omissions_are_not_selection_counts(self):
        tool = load_tool()
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / 'test_rs16_actual.py').write_text('''import unittest
class AClassFixture(unittest.TestCase):
 @classmethod
 def setUpClass(cls): raise unittest.SkipTest('class input unavailable')
 def test_unstarted(self): pass
class BCase(unittest.TestCase):
 def test_pass(self): pass
 def test_subtest(self):
  with self.subTest(index=1): self.fail('subcase')
 @unittest.expectedFailure
 def test_expected(self): self.fail('expected')
 @unittest.expectedFailure
 def test_unexpected(self): pass
''')
            (root / 'test_rs16_fixture_error.py').write_text('''import unittest
def setUpModule(): raise RuntimeError('module input unavailable')
class Sample(unittest.TestCase):
 def test_unstarted(self): pass
''')
            output = io.StringIO()
            with contextlib.redirect_stdout(output), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(tool.run_tests(root), 2)
            report = json.loads(output.getvalue())
            outcomes = {case['case'].split('.', 1)[1]: case for case in report['case_outcomes']}
            self.assertEqual(report['tests_run'], 4)
            self.assertEqual(report['cases_not_run'], 2)
            self.assertEqual(outcomes['AClassFixture.test_unstarted']['details'][0]['status'], 'SKIP')
            self.assertEqual(outcomes['Sample.test_unstarted']['details'][0]['status'], 'ERROR')
            self.assertEqual(outcomes['BCase.test_pass']['status'], 'PASS')
            self.assertEqual(outcomes['BCase.test_subtest']['status'], 'FAIL')
            self.assertEqual(outcomes['BCase.test_expected']['status'], 'EXPECTED_FAILURE')
            self.assertEqual(outcomes['BCase.test_unexpected']['status'], 'UNEXPECTED_SUCCESS')

    def test_source_binding_tracks_dirty_source_and_index(self):
        tool = load_tool()
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)

            def git(*args):
                return subprocess.check_output(['git', '-C', folder, *args])

            git('init', '-q')
            git('-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
                '-c', 'commit.gpgsign=false', 'commit', '-qm', 'fixture', '--allow-empty')
            binding = tool.committed_source_binding(root, ['python', 'check'])
            self.assertTrue(binding()['source_stable'])
            self.assertEqual(binding()['source']['revision'], git('rev-parse', 'HEAD').decode().strip())
            (root / 'file').write_text('new source')
            self.assertFalse(binding()['source_stable'])
            with self.assertRaisesRegex(ValueError, 'clean committed checkout'):
                tool.committed_source_binding(root, [])
            git('add', 'file')
            from record_support import git_identity
            self.assertNotEqual(git_identity(root)['index_sha256'], binding()['source']['index_sha256'])
            git('-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
                '-c', 'commit.gpgsign=false', 'commit', '-qm', 'tracked file')
            self.assertTrue(tool.committed_source_binding(root, [])()['source_stable'])
            git('update-index', '--assume-unchanged', 'file')
            with self.assertRaisesRegex(ValueError, 'clean committed checkout'):
                tool.committed_source_binding(root, [])

    def test_command_capture_distinguishes_timeout_and_child_failure(self):
        from record_support import run_command

        root = TOOL.parents[1]
        failed = run_command([sys.executable, '-c', 'print("result"); raise SystemExit(7)'],
                             cwd=root, timeout=5, retain_timeout=True)
        self.assertEqual(failed['exit_code'], 7)
        self.assertEqual(failed['stdout'], 'result\n')
        self.assertNotIn('timeout', failed)
        command = [sys.executable, '-c', 'import time; time.sleep(10)']
        timed_out = run_command(command, cwd=root, timeout=0.1, retain_timeout=True)
        self.assertTrue(timed_out['timeout'])
        self.assertIsNone(timed_out['exit_code'])
        with self.assertRaises(subprocess.TimeoutExpired):
            run_command(command, cwd=root, timeout=0.1)


if __name__ == '__main__':
    unittest.main()
