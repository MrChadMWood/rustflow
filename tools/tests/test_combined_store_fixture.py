import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from tools import combined_store_fixture as fixture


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

    def test_ordered_removes_network_even_if_container_cleanup_fails(self):
        with tempfile.TemporaryDirectory() as folder:
            journey = Mock(docker=['docker'], root=Path(folder))
            journey.name = 'rf-combined-test'
            network = 'a' * 64

            def command(label, args, **kwargs):
                if label == 'create private MinIO network':
                    return network
                if label == 'start private MinIO':
                    (journey.root / 'minio-id').write_text('captured-id\n')
                    raise ValueError('startup interrupted')
                if label == 'remove private MinIO':
                    raise ValueError('container cleanup unconfirmed')

            journey.command.side_effect = command
            with self.assertRaisesRegex(ValueError, 'container cleanup unconfirmed'):
                with fixture.minio(journey, 'pinned-image'):
                    self.fail('startup failure must not reach test')
            self.assertEqual(journey.command.call_args.args[1], ['docker', 'network', 'rm', network])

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
                    (journey.root / 'completion-pg-id').write_text('captured-id\n')
                return {'wait for completion PostgreSQL': '160004',
                        'read published port': '127.0.0.1:43123'}.get(label, '')

            journey.command.side_effect = command
            with self.assertRaisesRegex(RuntimeError, 'test failed'):
                with fixture.completion_postgres(journey, 'pinned-image') as address:
                    self.assertEqual(address, '127.0.0.1:43123')
                    raise RuntimeError('test failed')
            self.assertEqual(journey.command.call_args.args[1], ['docker', 'rm', '-fv', 'captured-id'])
