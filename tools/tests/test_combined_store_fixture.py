import os
import unittest
from pathlib import Path
from unittest.mock import patch

from tools import combined_store_fixture as fixture


class CombinedStoreFixture(unittest.TestCase):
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
            self.assertIn('ordered_capture::strict_order_checks', output.call_args.args[0])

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
        for case in ('format', 'cutoff', 'ordered'):
            build, runner = fixture.test_args(case)
            self.assertIn('--locked', build)
            self.assertIn('--offline', build)
            self.assertEqual(runner[-3:], ['--', '--ignored', '--exact'])
        build, runner = fixture.test_args('named')
        self.assertEqual(build[-1], 'native_named_acceptance_postgres')
        self.assertEqual(runner, ['--', '--ignored', '--test-threads=1'])
