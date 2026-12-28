"""LF-T004 actual native-process read outcomes, pagination and negative controls."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from wall_clock_profile import bound_profile, wall_clock_incidental

ROOT = Path(__file__).resolve().parents[2]


# History paging oracles, not elapsed time: the native-read candidate bounds a
# reader, a task and the owner at 1024 ms each; bind it with only those
# wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class NativeHistory(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        result = subprocess.run(['cargo', 'build', '--locked', '--offline', '-p', 'flow-cli'],
                                cwd=ROOT, env=dict(os.environ),
                                capture_output=True, text=True)
        if result.returncode:
            raise AssertionError(result.stderr)
        cls.binary = ROOT / os.environ.get('CARGO_TARGET_DIR', 'target') / 'debug/rflow'

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='rustflow-history-')
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'failed-history'
        self.fixture = {'schema_version': 1, 'run_id': 'run:r128:' + '1' * 32,
            'outcomes': {'execution': 'FAILED', 'required_outputs': 'MISSING', 'checks': 'NOT_RUN',
                         'publication': 'NOT_PUBLISHED', 'shutdown': 'QUIESCENT'},
            'events': [{'sequence': str(i), 'kind': 'ATTEMPT_FAILED', 'entity_id': 'attempt:r128:' + '2' * 32,
                        'message': 'retained failure ' + str(i)} for i in range(1, 4)]}
        self.profile = bound_profile(self, ROOT / 'profiles/candidates/native-read.json', self.temp.name)
        self.write()

    def write(self):
        self.path.write_bytes(b'lf/1\n' + json.dumps(self.fixture).encode())

    def call(self, *extra):
        before = self.path.read_bytes()
        result = subprocess.run([str(self.binary), 'history', str(self.path), '--profile',
                                 str(self.profile), '--candidate-profile',
                                 '--limit', '2', '--json', *extra],
                                cwd=self.temp.name, env={'PATH': '/nonexistent'}, capture_output=True, text=True)
        self.assertEqual(self.path.read_bytes(), before)
        return result, json.loads(result.stdout)

    def test_failed_run_inspection_is_successful_operation(self):
        result, output = self.call()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(output['schema_version'], 1)
        self.assertEqual(output['operation_status'], 'OK')
        self.assertEqual(output['outcomes']['execution'], 'FAILED')
        self.assertEqual(output['outcomes']['checks'], 'NOT_RUN')
        self.assertEqual(len(output['data']['events']), 2)
        self.assertTrue(output['data']['has_more'])
        self.assertRegex(output['command_id'], '^command:r128:[0-9a-f]{32}$')

    def test_pagination_is_bound_to_source_cut(self):
        _, first = self.call()
        cursor = first['data']['next_cursor']
        result, second = self.call('--after', cursor['after'], '--cut', cursor['cut'])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([e['sequence'] for e in second['data']['events']], ['3'])
        self.assertFalse(second['data']['has_more'])
        self.fixture['events'][0]['message'] = 'changed immutable source'
        self.write()
        result, changed = self.call('--after', cursor['after'], '--cut', cursor['cut'])
        self.assertEqual(result.returncode, 7)
        self.assertEqual(changed['error']['code'], 'STALE_CURSOR')
        self.assertEqual(changed['operation_status'], 'CONFLICT')

    def test_future_header_and_unknown_field_are_structured_errors(self):
        self.path.write_bytes(b'lf/2\ninvalid body')
        result, future = self.call()
        self.assertEqual(result.returncode, 3)
        self.assertEqual(future['error']['code'], 'UNSUPPORTED_FORMAT')
        self.fixture['events'][0]['execute_callback'] = 'not allowed'
        self.write()
        result, invalid = self.call()
        self.assertEqual(result.returncode, 2)
        self.assertEqual(invalid['operation_status'], 'INVALID')

    def test_duplicate_sequence_and_unbound_continuation_reject(self):
        result, _ = self.call('--after', '2')
        self.assertEqual(result.returncode, 2)
        self.fixture['events'][1]['sequence'] = '1'
        self.write()
        result, _ = self.call()
        self.assertEqual(result.returncode, 2)

    def test_capabilities_limit_execution_claim_to_unapproved_builtin_candidate(self):
        result = subprocess.run([str(self.binary), 'capabilities', '--json'],
                                cwd=self.temp.name, env={'PATH': '/nonexistent'}, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        data = json.loads(result.stdout)['data']
        self.assertEqual(data['workflow_execution'], 'BUILTIN_ALL_SUCCESS_CANDIDATE')
        self.assertEqual(data['approved_profiles'], [])
        self.assertEqual(data['passive_inspection'], 'IMPLEMENTED_CANDIDATE')

    def test_machine_results_validate_against_published_schema(self):
        # Missing the authorized development dependency fails rather than skips.
        from jsonschema import Draft202012Validator
        schema = json.loads((ROOT / 'schemas/command-result.schema.json').read_text())
        Draft202012Validator.check_schema(schema)
        validator = Draft202012Validator(schema)
        _, success = self.call()
        validator.validate(success)
        self.path.write_bytes(b'lf/9\nnot JSON')
        _, failure = self.call()
        validator.validate(failure)
        failure['operation_status'] = 'OK'
        self.assertTrue(list(validator.iter_errors(failure)))

    def test_unknown_outcome_and_page_byte_overflow_fail_closed(self):
        self.fixture['outcomes']['execution'] = 'MAYBE_SUCCESS'
        self.write()
        result, _ = self.call()
        self.assertEqual(result.returncode, 2)
        self.fixture['outcomes']['execution'] = 'FAILED'
        self.fixture['events'][0]['message'] = 'x' * 2048
        self.write()
        result, body = self.call()
        self.assertEqual(result.returncode, 8)
        self.assertEqual(body['error']['code'], 'RESOURCE_LIMIT')
