"""Deterministic block controls and real process correctness, never speed acceptance."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from benchmarks.startup import blocks, measure, warm_cache
from current_cli import build_current_cli


ROOT = Path(__file__).resolve().parents[2]
SEED = '1234567890abcdef' * 4


class BlockLogic(unittest.TestCase):
    def report(self):
        fixed = blocks.plan(SEED, warmup_blocks=1, measured_blocks=2)
        samples = []
        for index, slot in enumerate(fixed['slots']):
            for command in slot['commands']:
                raw = (b'RustFlow 0.0.1-alpha.1 (identity lf/1)\n'
                       if command == '--version' else
                       b'Rustflow development build\nrflow init --workspace DIR\nrflow run|compile SOURCE\n'
                       b'rflow help|version --json --startup-observation\ncurrent health NOT_EVALUATED.\n')
                samples.append({'sequence': len(samples), 'iteration': index, 'operation': command,
                                'mode': 'plain', 'argv': ['/synthetic/flow', command],
                                'status': 'OBSERVED', 'exit_code': 0, 'stdout_hex': raw.hex(),
                                'stderr_hex': '', 'stdout_discarded_bytes': 0, 'stderr_discarded_bytes': 0,
                                'cleanup': {'reaped': True, 'pidfd_dead': True, 'output_eof': True},
                                'launch_through_reap_ns': 100 + len(samples)})
        return {'schema_version': 1, 'purpose': fixed['purpose'], 'performance_qualified': False,
                'block_plan': fixed, 'samples': samples, 'binary': {'path': '/synthetic/flow'},
                'binary_binding_unchanged': True, 'runner_sources_unchanged': True}

    def test_fixed_seed_order_and_phases_have_no_diagnostic_population(self):
        fixed = blocks.plan(SEED, warmup_blocks=2, measured_blocks=30)
        self.assertEqual(fixed, blocks.plan(SEED, warmup_blocks=2, measured_blocks=30))
        self.assertEqual([row['phase'] for row in fixed['slots']], ['WARMUP'] * 2 + ['MEASUREMENT'] * 30)
        self.assertEqual({tuple(row['commands']) for row in fixed['slots']},
                         {('--help', '--version'), ('--version', '--help')})
        self.assertNotEqual(fixed['slots'], blocks.plan('0' * 64, warmup_blocks=2, measured_blocks=30)['slots'])

    def test_invalid_seed_counts_late_cache_entry_and_budgets_never_launch(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(measure, '_sample') as launch:
            root = Path(directory)
            for kwargs in ({'seed': 'x'}, {'seed': SEED, 'measured_blocks': 33},
                           {'seed': SEED, 'warmup_blocks': True}, {'seed': SEED, 'measured_blocks': 0},
                           {'seed': SEED, 'warmup_blocks': 1, 'measured_blocks': 32},
                           {'seed': SEED, 'total_output_cap': 262145},
                           {'seed': SEED, 'run_timeout_ms': 120001}):
                with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                    blocks.run('/missing/flow', root, **kwargs)
            entry = {'path': '/absolute/file', 'sha256': '0' * 64, 'size_bytes': 1}
            with patch.object(warm_cache, '_api') as api:
                with self.assertRaises(ValueError):
                    blocks.run('/missing/flow', root, seed=SEED,
                               cache_entries=[entry, dict(entry, path='/second', size_bytes=True)])
                api.assert_not_called()
            launch.assert_not_called()
            self.assertEqual(list(root.iterdir()), [])

    def test_complete_block_maxima_and_raw_bound_analysis(self):
        report = self.report()
        derived = blocks.derive(report)
        self.assertEqual([row['measurement'] for row in derived],
                         [{'value': '101'}, {'value': '103'}, {'value': '105'}])
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'raw.json'
            # A separately supplied success aggregate is deliberately ignored.
            report['blocks'] = [{'measurement': {'value': '1'}}]
            path.write_text(json.dumps(report))
            result = blocks.analysis_input(path, directory)
            self.assertEqual(result['samples'], derived)
            self.assertEqual(result['raw_sources'][0]['sha256'], hashlib.sha256(path.read_bytes()).hexdigest())
            self.assertFalse(result['assumptions']['iid_stationary'])
            self.assertFalse(result['assumptions']['process_tree_accounted'])

    def test_late_invalid_and_duplicate_rows_cannot_create_success(self):
        for mutate in (
                lambda r: r['samples'][-1].update(sequence=0),
                lambda r: r['samples'][1].update(sequence=True),
                lambda r: r['samples'][-1].update(operation='version'),
                lambda r: r['samples'][-1].update(launch_through_reap_ns=True),
                lambda r: r['samples'][-1]['cleanup'].update(output_eof=False),
                lambda r: r['samples'][-1].update(stdout_hex=b'Rustflow development'.hex()),
                lambda r: r['block_plan']['slots'][-1].update(phase='WARMUP'),
                lambda r: r['block_plan']['slots'][-1].update(ordinal=True),
                lambda r: r['samples'].pop()):
            report = self.report()
            mutate(report)
            with self.assertRaises(ValueError):
                blocks.derive(report)

    def test_duplicate_json_fields_and_nonfinite_quantities_are_rejected(self):
        with self.assertRaisesRegex(ValueError, 'DUPLICATE_JSON_KEY'):
            blocks._json('{"seed":"first","seed":"replacement"}')
        with self.assertRaisesRegex(ValueError, 'INVALID_JSON_NUMBER'):
            blocks._json('{"value":NaN}')

    def test_failures_uncertainty_incomplete_and_source_change_remain_distinct(self):
        report = self.report()
        report['samples'][1].update(status='OPERATION_FAILED', exit_code=7)
        report['samples'][1]['cache_after'] = {'status': 'FAILED'}
        self.assertEqual(blocks.derive(report)[0]['outcome'], 'FAILED')
        self.assertIsNone(blocks.derive(report)[0]['measurement'])
        report = self.report()
        report['samples'][1]['cache_after'] = {'status': 'UNVERIFIABLE_OR_INCOMPLETE_RESIDENCY'}
        self.assertEqual(blocks.derive(report)[0]['outcome'], 'SUCCEEDED')
        report['binary_binding_unchanged'] = False
        self.assertTrue(all(row['outcome'] == 'HARNESS_INVALID' for row in blocks.derive(report)))
        report = self.report()
        report['samples'][-1].update(status='NOT_RUN', reason='TOTAL_OUTPUT_CAP')
        self.assertEqual(blocks.derive(report)[-1]['outcome'], 'NOT_RUN')
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'raw.json'
            path.write_text(json.dumps(report))
            with self.assertRaisesRegex(ValueError, 'INCOMPLETE_BLOCKS_NO_ANALYSIS'):
                blocks.analysis_input(path, directory)

    def test_cache_prepare_once_and_absolute_deadline_never_renewed(self):
        entry = {'path': '/absolute/file', 'sha256': '0' * 64, 'size_bytes': 1}
        observer = blocks.CacheObserver([entry])
        deadline = blocks.time.perf_counter_ns() + 1_000_000_000
        with (patch.object(warm_cache, 'prepare', return_value={'status': 'OBSERVED_SELECTED_FILE_PAGES'}) as prepare,
              patch.object(warm_cache, 'observe', return_value={'status': 'OBSERVED_SELECTED_FILE_PAGES'}) as observe):
            for _ in range(3):
                observer.before(deadline)
                observer.after(deadline)
            prepare.assert_called_once()
            self.assertTrue(all(call.kwargs['deadline_ns'] == deadline for call in observe.call_args_list))


class StepClock:
    """The time module, except that perf_counter_ns advances 1 ns per read.

    Real processes still run and are reaped; only the harness deadlines
    stop depending on how long a loaded host takes to start them.
    """

    def __init__(self):
        self.now = time.perf_counter_ns()

    def perf_counter_ns(self):
        self.now += 1
        return self.now

    def __getattr__(self, name):
        return getattr(time, name)


class BlockPhysical(unittest.TestCase):
    """Uses a separately built selected binary. No build, timing assertion or skip."""

    @classmethod
    def setUpClass(cls):
        selected = os.environ.get('RUSTFLOW_STARTUP_BLOCK_BINARY')
        cls.binary = Path(selected).resolve(strict=True) if selected else build_current_cli(ROOT, release=True)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='startup-block-tests-', dir=ROOT / 'target')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def program(self, body):
        path = self.root / 'negative-program'
        path.write_text(f'#!{sys.executable} -B\n{body}\n')
        path.chmod(0o700)
        return path

    def test_real_primary_processes_owned_cache_and_exact_maxima(self):
        entry = {'path': str(self.binary), **measure._hash(self.binary)}
        report = blocks.run(self.binary, self.root, seed=SEED, warmup_blocks=1, measured_blocks=1,
                            cache_entries=[entry])
        self.assertTrue(report['behavior_checks_passed'], report)
        self.assertFalse(report['performance_qualified'])
        self.assertEqual(report['cache_preparation']['preparation_bytes_read'], entry['size_bytes'])
        for row in report['samples']:
            self.assertEqual(row['argv'], [str(self.binary), row['operation']])
            self.assertEqual(row['cleanup'], {'reaped': True, 'pidfd_dead': True, 'output_eof': True})
            for field in ('minor_faults', 'major_faults', 'block_inputs', 'block_outputs'):
                self.assertIsInstance(row['wait4'][field], int)
            self.assertEqual(row['cache_before']['file_content_bytes_read'], 0)
            self.assertEqual(row['cache_after']['file_content_bytes_read'], 0)
        self.assertEqual(report['blocks'], blocks.derive(report))
        self.assertTrue(report['fixture_cleanup']['removed'])

    def test_physical_nonzero_timeout_and_prefix_only_response_preserve_blocks(self):
        # Each outcome is decided by one event, never by which of two comes
        # first on a loaded host. The program that never ends by itself can
        # only reach the real 50 ms sample deadline. The programs that exit
        # (status 7, a prefix-only response) run on a clock that advances
        # one nanosecond per read, so the deadline is never what ends them:
        # their own exit and output EOF are, however slowly they start.
        for body, expected, clock in (('raise SystemExit(7)', 'FAILED', StepClock),
                                      ('import signal; signal.pause()', 'TIMED_OUT', None),
                                      ('print("Rustflow development")', 'FAILED', StepClock)):
            with self.subTest(expected=expected), patch.object(measure, 'time', clock() if clock else time):
                report = blocks.run(self.program(body), self.root, seed=SEED, measured_blocks=2,
                                    sample_timeout_ms=50)
                self.assertFalse(report['behavior_checks_passed'])
                self.assertEqual([row['outcome'] for row in report['blocks']], [expected, expected])
                self.assertTrue(report['fixture_cleanup']['removed'])

    def test_global_output_exhaustion_never_renews_between_blocks(self):
        report = blocks.run(self.binary, self.root, seed=SEED, measured_blocks=3, total_output_cap=32)
        self.assertLessEqual(report['retained_output_bytes'], 32)
        self.assertEqual(report['samples'][0]['status'], 'OUTPUT_LIMIT')
        self.assertTrue(all(row['status'] == 'NOT_RUN' for row in report['samples'][1:]))
        self.assertFalse(report['analysis_available'])
        self.assertTrue(report['fixture_cleanup']['removed'])

    def test_cache_identity_loss_keeps_failure_and_stops_the_unattempted_suffix(self):
        selected = self.root / 'selected-pages'
        selected.write_bytes(b'x' * 4096)
        entry = {'path': str(selected), **measure._hash(selected)}
        program = self.program(f'from pathlib import Path\nPath({str(selected)!r}).write_bytes(b"y"*4096)\n'
                               'print("Rustflow development")')
        report = blocks.run(program, self.root, seed=SEED, measured_blocks=2, cache_entries=[entry])
        self.assertEqual(report['samples'][0]['cache_after']['files'][0]['error'], 'CACHE_FILE_IDENTITY_MISMATCH')
        self.assertEqual(report['blocks'][0]['outcome'], 'FAILED')
        self.assertTrue(all(row['status'] == 'NOT_RUN' for row in report['samples'][1:]))
        self.assertFalse(report['analysis_available'])
        self.assertTrue(report['fixture_cleanup']['removed'])

    def test_cli_create_only_plan_journal_raw_and_analysis(self):
        out = self.root / 'campaign'
        command = [sys.executable, '-B', str(ROOT / 'benchmarks/startup/blocks.py'),
                   '--binary', str(self.binary), '--scratch-parent', str(self.root),
                   '--seed', SEED, '--measured-blocks', '1', '--out', str(out)]
        result = subprocess.run(command, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        report = json.loads((out / 'raw.json').read_bytes())
        self.assertEqual(json.loads((out / 'plan.json').read_bytes()), report['block_plan'])
        for row in report['samples']:
            self.assertEqual(json.loads((out / f'invocation-{row["sequence"]:03d}.json').read_bytes()), row)
        self.assertEqual(json.loads((out / 'analysis.json').read_bytes()), blocks.analysis_input(out / 'raw.json', out))
        before = {path.name: path.read_bytes() for path in out.iterdir()}
        repeated = subprocess.run(command, capture_output=True, text=True)
        self.assertNotEqual(repeated.returncode, 0)
        self.assertEqual(before, {path.name: path.read_bytes() for path in out.iterdir()})

    def test_failed_invocation_journal_stops_launches_and_retains_owned_fixture(self):
        retained = []
        def failed_write(path, row):
            retained.append(dict(row))
            raise OSError('injected journal disk failure')
        with patch.object(blocks, '_write', side_effect=failed_write):
            with self.assertRaisesRegex(OSError, 'journal disk failure'):
                blocks.run(self.binary, self.root, seed=SEED, measured_blocks=2, journal_dir=self.root)
        self.assertEqual(len(retained), 1)
        self.assertEqual(retained[0]['cleanup'], {'reaped': True, 'pidfd_dead': True, 'output_eof': True})
        fixtures = list(self.root.glob('startup-pilot-*'))
        self.assertEqual(len(fixtures), 1)
        self.assertTrue((fixtures[0] / 'fixture-owner').is_file())


if __name__ == '__main__':
    unittest.main()
