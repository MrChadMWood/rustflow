import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from tools import combined_store_fixture as fixture

with patch.object(sys, 'path', [str(Path(__file__).resolve().parents[2] / 'tests/installed'), *sys.path]):
    from postgres_preview import Journey


CONTAINER = 'b' * 64
CURL = Path('/stock/bin/curl')


class CombinedStoreFixture(unittest.TestCase):
    def test_selects_only_the_exact_executable_under_private_target(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            target = root / 'target'
            target.mkdir()
            binary = target / 'test-binary'
            binary.touch(mode=0o700)
            record = {'reason': 'compiler-artifact', 'executable': str(binary),
                      'target': {'name': 'ordinary_object_postgres', 'kind': ['test']}}
            self.assertEqual(fixture.compiled_test([json.dumps(record)], 'ordinary_object_postgres', target), binary)
            with self.assertRaisesRegex(ValueError, 'expected one'):
                fixture.compiled_test([json.dumps(record)] * 2, 'ordinary_object_postgres', target)
            record['executable'] = '/bin/sh'
            with self.assertRaisesRegex(ValueError, 'private target'):
                fixture.compiled_test([json.dumps(record)], 'ordinary_object_postgres', target)

    def test_ordered_preserves_startup_failure_and_attempts_both_removals(self):
        with tempfile.TemporaryDirectory() as folder:
            journey = Mock(docker=['docker'], root=Path(folder))
            journey.name = 'rf-combined-test'
            network = 'a' * 64

            def command(label, args, **kwargs):
                if label == 'create private MinIO network':
                    return network
                if label == 'start private MinIO':
                    self.assertIn('127.0.0.1::9000', args)
                    self.assertIn(network, args)
                    (journey.root / 'minio-id').write_text(CONTAINER + '\n')
                    raise ValueError('startup interrupted')
                if label == 'remove private MinIO':
                    self.assertEqual(args, ['docker', 'rm', '-fv', CONTAINER])
                    raise ValueError('container cleanup unconfirmed')
                if label == 'remove private MinIO network':
                    raise ValueError('network cleanup unconfirmed')

            journey.command.side_effect = command
            with self.assertRaisesRegex(ValueError, 'startup interrupted') as failure:
                with fixture.minio(journey, 'pinned-image', CURL):
                    self.fail('startup failure must not reach test')
            notes = '\n'.join(failure.exception.__notes__)
            self.assertIn('container cleanup unconfirmed', notes)
            self.assertIn('network cleanup unconfirmed', notes)
            self.assertEqual(journey.command.call_args.args[1], ['docker', 'network', 'rm', network])

    def test_ordered_ready_and_cleanup_use_captured_ids(self):
        with tempfile.TemporaryDirectory() as folder:
            journey = Mock(docker=['docker'], root=Path(folder), env={})
            journey.name = 'rf-combined-test'
            network = 'a' * 64

            def command(label, args, **kwargs):
                if label == 'start private MinIO':
                    (journey.root / 'minio-id').write_text(CONTAINER + '\n')
                return {'create private MinIO network': network,
                        'read published port': '127.0.0.1:43123'}.get(label, '')

            journey.command.side_effect = command
            with patch.object(fixture.subprocess, 'run', return_value=Mock(returncode=0)) as health:
                with fixture.minio(journey, 'pinned-image', CURL) as endpoint:
                    self.assertEqual(endpoint, 'http://127.0.0.1:43123')
            self.assertEqual(health.call_args.args[0][:2], [CURL, '-q'])
            self.assertEqual(health.call_args.args[0][-1], endpoint + '/minio/health/ready')
            self.assertEqual([call.args[1] for call in journey.command.call_args_list[-2:]],
                             [['docker', 'rm', '-fv', CONTAINER], ['docker', 'network', 'rm', network]])
            self.assertEqual((journey.root / 'minio-network-id').read_text().strip(), network)

    def test_minio_readiness_waits_on_a_live_container_only(self):
        with tempfile.TemporaryDirectory() as folder:
            journey = Mock(docker=['docker'], root=Path(folder), env={})
            journey.name = 'rf-combined-test'
            network = 'a' * 64

            def command(label, args, **kwargs):
                if label == 'start private MinIO':
                    (journey.root / 'minio-id').write_text(CONTAINER + '\n')
                return {'create private MinIO network': network,
                        'read published port': '127.0.0.1:43123',
                        'check private MinIO': 'false\n'}.get(label, '')

            journey.command.side_effect = command
            with patch.object(fixture.subprocess, 'run', return_value=Mock(returncode=7)), \
                    patch.object(fixture, 'sleep') as sleep:
                with self.assertRaisesRegex(ValueError, 'stopped before it became ready'):
                    with fixture.minio(journey, 'pinned-image', CURL):
                        self.fail('test must not run before MinIO is ready')
            sleep.assert_not_called()
            self.assertNotIn('--max-time', str(journey.command.call_args_list))
            self.assertEqual([call.args[1] for call in journey.command.call_args_list[-2:]],
                             [['docker', 'rm', '-fv', CONTAINER], ['docker', 'network', 'rm', network]])

    def test_unknown_network_identity_never_triggers_removal_or_container_start(self):
        with tempfile.TemporaryDirectory() as folder:
            journey = Mock(docker=['docker'], root=Path(folder))
            journey.name = 'rf-combined-test'
            journey.command.return_value = 'unconfirmed'
            with self.assertRaisesRegex(ValueError, 'reconcile rf-combined-test-objects'):
                with fixture.minio(journey, 'pinned-image', CURL):
                    self.fail('test must not run without a known network')
            self.assertEqual(journey.command.call_count, 1)

    def test_socket_helper_preserves_startup_failure_when_logs_and_cleanup_fail(self):
        # Journey commands have no budget; a startup failure is a failed command.
        original = AssertionError('wait for socket server: exit 1')
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            attempted = []

            def command(journey, label, args, **kwargs):
                attempted.append((label, args))
                if label == 'start disposable PostgreSQL 16':
                    self.assertIn('--network=none', args)
                    self.assertIn('--tmpfs', args)
                    (root / 'container-id').write_text(CONTAINER + '\n')
                elif label == 'wait for socket server':
                    raise original
                else:
                    raise ValueError(f'{label} failed')

            with patch.object(Journey, 'command', command):
                journey = fixture.socket_journey(Journey, root, Path('/stock/bin/docker'))
                with self.assertRaises(AssertionError) as failure:
                    with journey.server('pinned-image', expected_major=16):
                        self.fail('startup failure must not reach test')
            self.assertIs(failure.exception, original)
            self.assertIn('disposable PostgreSQL logs failed', original.__notes__[0])
            self.assertIn('remove disposable cluster failed', original.__notes__[1])
            self.assertEqual(attempted[-1][1][-3:], ['rm', '-fv', CONTAINER])

    def test_socket_only_checks_use_fresh_default_db_or_named_socket(self):
        for case in ('format', 'cutoff', 'named'):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as folder:
                root = Path(folder)
                events = []

                def command(journey, label, args, **kwargs):
                    events.append(label)
                    if label == 'start disposable PostgreSQL 16':
                        self.assertIn('--network=none', args)
                        self.assertNotIn('-p', args)
                        (root / 'container-id').write_text(CONTAINER + '\n')
                    if args[-1] == 'SHOW server_version_num':
                        return '160004\n'
                    return ''

                def to_exit(args, repo, env, **kwargs):
                    if args[0] == 'cargo':
                        self.assertIn('--no-run', args)
                        events.append('prebuild')
                        return
                    events.append('test')
                    expected = str(root / 'sock')
                    if case != 'named':
                        expected = f'host={expected} user=postgres dbname=postgres'
                    self.assertEqual(env[fixture.CASES[case][2]], expected)
                    self.assertNotIn('RUSTFLOW_TEST_MINIO', env)
                    self.assertNotIn('RUSTFLOW_TEST_POSTGRES_COMPLETION_ADDR', env)

                with patch.object(Journey, 'command', command), \
                        patch.object(fixture.shutil, 'which', side_effect=lambda name: f'/stock/bin/{name}'), \
                        patch.object(fixture, 'check_output', return_value='sha256:' + 'c' * 64), \
                        patch.object(fixture.tempfile, 'mkdtemp', return_value=str(root)), \
                        patch.object(fixture, 'compiled_test', return_value=root / 'binary'), \
                        patch.object(fixture, 'verify_source'), patch.object(Path, 'is_socket', return_value=True), \
                        patch.object(fixture, 'run_to_exit', side_effect=to_exit), patch('builtins.print'):
                    fixture.run(Path.cwd(), case, fixture.SOURCE)
                self.assertEqual(events[:2], ['prebuild', 'start disposable PostgreSQL 16'])
                self.assertEqual(events[-2:], ['test', 'remove disposable cluster'])

    def test_exact_checkout_and_cleanliness_required(self):
        repo = Path('/private/source')
        with patch.object(fixture, 'check_output', side_effect=[str(repo), 'wrong']):
            with self.assertRaisesRegex(ValueError, 'separate execution checkout'):
                fixture.verify_source(repo)
        with patch.object(fixture, 'check_output', side_effect=[str(repo), fixture.SOURCE, '?? local']):
            with self.assertRaisesRegex(ValueError, 'must be clean'):
                fixture.verify_source(repo)

    def test_plan_does_not_run(self):
        with patch('sys.argv', ['driver', 'ordered', '.']), patch.object(fixture, 'verify_source'), \
                patch.object(fixture, 'run') as run, patch('builtins.print') as output:
            fixture.main()
            run.assert_not_called()
            plan = output.call_args.args[0]
            self.assertIn('ordered_capture::strict_order_checks', plan)
            self.assertIn('--no-run --message-format=json-render-diagnostics', plan)

    def test_qualified_replay_plan_keeps_exact_source_and_input(self):
        with patch('sys.argv', ['driver', 'completion-replay', '.', '--source', fixture.QUALIFIED_SOURCE]), \
                patch.object(fixture, 'verify_source') as verify, patch.object(fixture, 'run') as run, \
                patch('builtins.print') as output:
            fixture.main()
            run.assert_not_called()
            verify.assert_called_once_with(Path.cwd(), fixture.QUALIFIED_SOURCE)
            plan = output.call_args.args[0]
            self.assertIn(f'source {fixture.QUALIFIED_SOURCE}', plan)
            self.assertIn('ordinary_exact_completion_replays_after_lost_commit_ack --ignored --exact', plan)
            self.assertIn('fixture input: RUSTFLOW_TEST_POSTGRES_COMPLETION_ADDR', plan)
        with patch.object(fixture, 'check_output', side_effect=[str(Path.cwd()), fixture.SOURCE]):
            with self.assertRaisesRegex(ValueError, fixture.QUALIFIED_SOURCE):
                fixture.verify_source(Path.cwd(), fixture.QUALIFIED_SOURCE)

    def test_qualified_source_refuses_other_cases(self):
        with patch('sys.argv', ['driver', 'format', '.', '--source', fixture.QUALIFIED_SOURCE]), \
                patch.object(fixture, 'verify_source') as verify, patch.object(fixture, 'run') as run, \
                patch('sys.stderr'):
            with self.assertRaises(SystemExit) as failure:
                fixture.main()
            self.assertEqual(failure.exception.code, 2)
            verify.assert_not_called()
            run.assert_not_called()

    def test_cargo_environment_drops_ambient_resources(self):
        with patch.dict(os.environ, {'PATH': '/usr/bin', 'CARGO_TARGET_DIR': '/old',
                                   'RUSTFLOW_TEST_MINIO': 'old', 'DOCKER_HOST': 'old',
                                   'PGHOST': 'old', 'CARGO_BUILD_TARGET': 'old',
                                   'HTTPS_PROXY': 'old'}, clear=True):
            env = fixture.run_env(Path('/private'))
        self.assertEqual(env['CARGO_TARGET_DIR'], '/private/target')
        self.assertEqual(env['TMPDIR'], '/private')
        for key in ('RUSTFLOW_TEST_MINIO', 'DOCKER_HOST', 'PGHOST', 'CARGO_BUILD_TARGET', 'HTTPS_PROXY'):
            self.assertNotIn(key, env)

    def test_frozen_test_arguments(self):
        for case in ('format', 'cutoff', 'ordered', 'completion-replay'):
            build, runner = fixture.test_args(case)
            self.assertIn('--locked', build)
            self.assertIn('--offline', build)
            self.assertEqual(runner[-3:], ['--', '--ignored', '--exact'])
        build, runner = fixture.test_args('named')
        self.assertEqual(build[-1], 'native_named_acceptance_postgres')
        self.assertEqual(runner, ['--', '--ignored', '--test-threads=1'])

    def test_completion_uses_exact_address_input(self):
        self.assertEqual(fixture.CASES['completion-replay'], (
            'ordinary_object_postgres', 'ordinary_exact_completion_replays_after_lost_commit_ack',
            'RUSTFLOW_TEST_POSTGRES_COMPLETION_ADDR',
        ))

    def test_published_port_must_be_one_ipv4_loopback_address(self):
        journey = Mock(docker=['docker'])
        journey.command.return_value = '127.0.0.1:43123\n'
        self.assertEqual(fixture.loopback_address(journey, 'container', '5432/tcp'), '127.0.0.1:43123')
        for output in ('0.0.0.0:43123', '127.0.0.1:65536', '127.0.0.1:0',
                       '127.0.0.1:43123\n[::]:43123', ''):
            with self.subTest(output=output), self.assertRaisesRegex(ValueError, 'IPv4 loopback'):
                journey.command.return_value = output
                fixture.loopback_address(journey, 'container', '5432/tcp')

    def test_completion_removes_captured_container_on_test_failure(self):
        with tempfile.TemporaryDirectory() as folder:
            journey = Mock(docker=['docker'], root=Path(folder), name='rf-combined-test')

            def command(label, args, **kwargs):
                if label == 'start private completion PostgreSQL':
                    self.assertIn('--pull=never', args)
                    self.assertIn('127.0.0.1::5432', args)
                    (journey.root / 'completion-pg-id').write_text(CONTAINER + '\n')
                if label == 'wait for completion PostgreSQL':
                    self.assertIn('PGPASSWORD=fixture-only', args[-1])
                    self.assertIn('-h 127.0.0.1 -U postgres -d postgres', args[-1])
                return {'wait for completion PostgreSQL': '160004',
                        'read published port': '127.0.0.1:43123'}.get(label, '')

            journey.command.side_effect = command
            with self.assertRaisesRegex(RuntimeError, 'test failed'):
                with fixture.completion_postgres(journey, 'pinned-image') as address:
                    self.assertEqual(address, '127.0.0.1:43123')
                    raise RuntimeError('test failed')
            self.assertEqual(journey.command.call_args.args[1], ['docker', 'rm', '-fv', CONTAINER])

    def test_completion_uncaptured_or_invalid_id_never_removes_by_name(self):
        for captured in (None, 'unrelated-container', 'b' * 12):
            with self.subTest(captured=captured), tempfile.TemporaryDirectory() as folder:
                journey = Mock(docker=['docker'], root=Path(folder))
                journey.name = 'rf-combined-test'
                if captured is not None:
                    (journey.root / 'completion-pg-id').write_text(captured + '\n')
                original = subprocess.CalledProcessError(125, 'docker run')
                journey.command.side_effect = original
                with self.assertRaises(subprocess.CalledProcessError) as failure:
                    with fixture.completion_postgres(journey, 'pinned-image'):
                        self.fail('test must not run without an owned container')
                self.assertIs(failure.exception, original)
                self.assertIn('reconcile rf-combined-test', original.__notes__[0])
                self.assertEqual(journey.command.call_count, 1)

    def test_cleanup_failure_after_success_is_fatal(self):
        cleanup = Mock(side_effect=ValueError('cannot remove private container'))
        with self.assertRaisesRegex(ValueError, 'cannot remove private container'):
            with fixture.cleanup_after(cleanup):
                pass
        cleanup.assert_called_once_with()

    def test_command_runs_to_exit_and_interrupt_kills_its_process_group(self):
        original = KeyboardInterrupt()
        with patch.object(fixture.subprocess, 'Popen') as popen, patch.object(fixture.os, 'killpg') as kill:
            child = popen.return_value.__enter__.return_value
            child.pid = 1234
            child.wait.side_effect = original
            with self.assertRaises(KeyboardInterrupt) as failure:
                fixture.run_to_exit(['test-binary'], Path.cwd(), {})
            self.assertIs(failure.exception, original)
            self.assertEqual(child.wait.call_args.kwargs, {})
            self.assertTrue(popen.call_args.kwargs['start_new_session'])
            kill.assert_called_once_with(child.pid, fixture.signal.SIGKILL)
