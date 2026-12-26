"""Runner checks; synthetic files here are not native test fixtures."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from tools import native_test_cases as native


PROJECT = Path(__file__).resolve().parents[1] / 'project.py'
SELECTOR = 'workspace::independent_native2_controls::held_same_size_mutation'
REPAIR_SELECTOR = 'workspace::publication::repair_tests::accepted_member_observed_edge_cut_proof_and_joint_budget'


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
            'archive::retained_native_fixture_roundtrips_and_regenerates_escaped_report':
                native.ARCHIVE_100K,
            'workspace::publication::completeness_tests::diagnose_complete_accepted_coverage_operation_cost':
                native.COMPLETENESS_100K,
            REPAIR_SELECTOR: native.REPAIR,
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

    def test_repair_runner_requires_current_cli_and_private_fixture_copy(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fixture = root / 'fixture'
            (fixture / 'workspace').mkdir(parents=True)
            (fixture / 'workspace' / 'format.json').touch()
            (fixture / 'workspace' / 'metadata.sqlite').touch()
            (fixture / 'fixture.json').write_text(json.dumps({'cli_sha256': 'wrong'}))
            artifacts = native.resolve_inputs(set(native.REPAIR), [f'FLOW_REPAIR_FIXTURE={fixture}'])
            args = SimpleNamespace(case=[REPAIR_SELECTOR], list=False,
                                   input=[f'FLOW_REPAIR_FIXTURE={fixture}'], offline=True, release=True)
            with (patch.object(native, 'cargo_executable', side_effect=lambda root, harness, flags: root / harness),
                  patch.object(native, 'executable_identity', return_value={'sha256': 'current'})):
                with self.assertRaisesRegex(ValueError, 'does not match current Cargo CLI'):
                    native.run_native_cases(root, args)
            scratch = root / 'scratch'
            scratch.mkdir()
            with patch.dict(os.environ, {'FLOW_REPAIR_CLI': '/ambient'}):
                env = native.case_environment(REPAIR_SELECTOR, artifacts, scratch, root / 'rflow')
            self.assertEqual(env['FLOW_REPAIR_CLI'], str(root / 'rflow'))
            self.assertNotEqual(Path(env['FLOW_REPAIR_FIXTURE']), fixture)
            self.assertEqual(Path(env['FLOW_NATIVE_TEST_FIXTURE_ROOT']), scratch)

    def test_mixed_target_dispatch_uses_bare_integration_selector_and_keeps_failure(self):
        inspect_cases = [case for case, route in native.SPECIALIZED_TARGETS.items() if route[0] == 'inspect'][:2]
        model_case = next(case for case, route in native.SPECIALIZED_TARGETS.items() if route[0] == 'model')
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fixture = root / 'fixture.lfar'
            fixture.touch()
            args = SimpleNamespace(case=[*inspect_cases, model_case], list=False,
                                   input=[f'FLOW_ARCHIVE_100K_FIXTURE={fixture}'], offline=True, release=False)

            def run(command, **kwargs):
                selector = command[2]
                self.assertIn('--show-output', command)
                self.assertEqual(kwargs['env']['FLOW_ARCHIVE_100K_FIXTURE'], str(fixture))
                if Path(command[0]).name == 'inspect':
                    self.assertIn(f'archive::{selector}', inspect_cases)
                    return subprocess.CompletedProcess(command, 101, 'running 1 test\n', '')
                self.assertEqual(selector, model_case)
                output = f'running 1 test\ntest {selector} ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored;'
                return subprocess.CompletedProcess(command, 0, output, '')

            with (patch.object(native, 'cargo_executable', side_effect=lambda root, harness, flags: root / harness) as build,
                  patch.object(native, 'executable_identity', return_value={}),
                  patch.object(native.subprocess, 'run', side_effect=run) as invoked,
                  patch('sys.stdout'), patch('sys.stderr')):
                self.assertEqual(native.run_native_cases(root, args), 2)
            self.assertEqual([call.kwargs['harness'] for call in build.call_args_list], ['inspect', 'model'])
            self.assertEqual(invoked.call_count, 3)
