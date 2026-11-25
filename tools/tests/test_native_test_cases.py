"""Runner checks; synthetic files here are not native test fixtures."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from tools import native_test_cases as native


PROJECT = Path(__file__).resolve().parents[1] / 'project.py'
SELECTOR = 'workspace::independent_native2_controls::held_same_size_mutation'


class NativeTestRouting(unittest.TestCase):
    def test_lists_exact_selector_and_inputs_without_building(self):
        result = subprocess.run([sys.executable, '-B', str(PROJECT), 'test-native', '--list',
                                 '--case', SELECTOR], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)['cases'], {SELECTOR: list(native.NATIVE2)})

    def test_missing_explicit_inputs_do_not_use_environment(self):
        cases = {
            SELECTOR: native.NATIVE2,
            'workspace::archive_inventory::tests::existing_200k_profile_preserves_running_cut_and_guard_lifetime':
                native.ARCHIVE,
            'workspace::runtime_admissions::independent_launch_controls::historical_pristine_reload_exact_body':
                native.LAUNCH,
            'workspace::task_logs::tests::native_v1_compatibility_v2_binding_duplicates_stale_inventory_and_shared_quota':
                native.TASK_LOG_V1,
        }
        for case, required in cases.items():
            with self.subTest(case=case):
                result = subprocess.run([sys.executable, '-B', str(PROJECT), 'test-native', '--case', case],
                                        env=dict(os.environ, **{name: '/ambient' for name in required}),
                                        capture_output=True, text=True)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn('Missing native inputs', result.stderr)
                for name in required:
                    self.assertIn(f'--input {name}=PATH', result.stderr)

    def test_partial_unknown_and_duplicate_selectors_refuse(self):
        for selectors in ([SELECTOR.split('::')[-1]], [SELECTOR, SELECTOR]):
            with self.subTest(selectors=selectors):
                args = [arg for case in selectors for arg in ('--case', case)]
                result = subprocess.run([sys.executable, '-B', str(PROJECT), 'test-native', '--list', *args],
                                        capture_output=True, text=True)
                self.assertEqual(result.returncode, 2, result.stderr)

    def test_each_case_copies_original_files_with_no_ambient_fixture(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / 'fixture'
            source.mkdir(mode=0o700)
            store = source / 'metadata.sqlite'
            store.write_bytes(b'fixture bytes')
            store.chmod(0o600)
            (source / 'format.json').touch()
            (source / 'metadata.sqlite-wal').write_bytes(b'sidecar bytes')
            profile = root / 'profile.json'
            profile.write_bytes(b'profile bytes')
            artifacts = native.resolve_inputs(set(native.NATIVE2), [
                f'INDEPENDENT_NATIVE2_FIXTURE={source}', f'INDEPENDENT_NATIVE2_PROFILE={profile}',
            ])
            with patch.dict(os.environ, {'LAUNCH_CONTROL_FIXTURE': '/ambient'}):
                for _ in range(2):
                    with tempfile.TemporaryDirectory(dir=root) as scratch:
                        env = native.case_environment(SELECTOR, artifacts, Path(scratch), None)
                        self.assertNotIn('LAUNCH_CONTROL_FIXTURE', env)
                        case = Path(env['INDEPENDENT_NATIVE2_FIXTURE'])
                        self.assertEqual(case.stat().st_mode & 0o777, 0o700)
                        self.assertEqual((case / 'metadata.sqlite').stat().st_mode & 0o777, 0o600)
                        self.assertEqual((case / store.name).read_bytes(), b'fixture bytes')
                        self.assertEqual((case / 'metadata.sqlite-wal').read_bytes(), b'sidecar bytes')
                        self.assertEqual(Path(env['INDEPENDENT_NATIVE2_PROFILE']).read_bytes(), b'profile bytes')
                        (case / store.name).write_bytes(b'changed fixture')
                    self.assertFalse(case.exists())
            self.assertEqual(store.read_bytes(), b'fixture bytes')
            (source / 'foreign-link').symlink_to(profile)
            with tempfile.TemporaryDirectory(dir=root) as scratch:
                with self.assertRaisesRegex(ValueError, 'symlink'):
                    native.case_environment(SELECTOR, artifacts, Path(scratch), None)

    def test_empty_ignored_wrong_case_and_failed_harness_are_not_success(self):
        passed = f'running 1 test\ntest {SELECTOR} ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored;'
        self.assertTrue(native.exact_pass(SELECTOR, subprocess.CompletedProcess([], 0, passed)))
        for output, code in [(passed, 101), (passed.replace(SELECTOR, 'wrong'), 0),
                             (passed.replace('... ok', '... ignored'), 0), ('running 0 tests', 0)]:
            with self.subTest(output=output, code=code):
                self.assertFalse(native.exact_pass(SELECTOR, subprocess.CompletedProcess([], code, output)))
