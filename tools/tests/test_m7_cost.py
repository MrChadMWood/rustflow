"""AUTHOR cold native2 physical checks over a genuine public-writer history.

These do not establish allocation, held in-operation freshness or continuation.
The original history's invocation has expired: only passive Snapshot reads run.
"""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from fixture_retention import retain
import test_m7_generations as generations
from current_cli import build_current_example
from store_fixtures import database

ROOT = Path(__file__).resolve().parents[2]
BUILD = ROOT / os.environ.get('CARGO_TARGET_DIR', 'target')


class ColdNativePrefix(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix=self._testMethodName + '-',
            dir=os.environ.get('FLOW_NATIVE_TEST_FIXTURE_ROOT', ROOT / 'target'))
        self.addCleanup(temporary.cleanup)
        self.fixture = Path(temporary.name)
        shutil.copytree(ROOT / 'evidence/cold-baseline-fixture', self.fixture, dirs_exist_ok=True)
        self.workspace = self.fixture / 'workspace'
        self.blob = next(self.workspace.glob('blob-*'))
        self.calls = []
        def record():
            (self.fixture / 'calls.json').write_text(json.dumps(self.calls, indent=2) + '\n')
            retain(self.fixture, 'cost-controls/' + self.fixture.name)
        self.addCleanup(record)

    def read(self):
        command = [str(BUILD / 'debug/examples/python_workflow'), 'read-expansion-seal',
            str(self.workspace), str(ROOT / 'profiles/candidates/builder-linux-dx008.json'),
            str(self.fixture / 'cold-input.json')]
        result = subprocess.run(command, capture_output=True, text=True)
        self.calls.append({'command': command, 'returncode': result.returncode,
            'stdout': result.stdout, 'stderr': result.stderr})
        return result

    def sql_hashes(self):
        return {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
            for p in self.workspace.glob('metadata.sqlite*') if not p.name.endswith('-shm')}

    def require_good(self):
        result = self.read()
        self.assertEqual(result.returncode, 0, result.stderr)
        value = json.loads(result.stdout)
        self.assertEqual(value['record']['payload']['format_version'], 2)
        self.assertEqual(value['record']['payload']['generation']['index'], '0')
        return value

    def test_cold_public_snapshot_authenticates_persisted_prefix(self):
        self.require_good()

    def corrupt(self, mutation):
        self.require_good()
        before = self.sql_hashes()
        mutation()
        self.assertEqual(self.sql_hashes(), before)
        result = self.read()
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn('RESOURCE_LIMIT', result.stderr)
        self.assertIn('ARTIFACT', result.stderr)
        self.assertEqual(result.stdout, '')
        self.assertEqual(self.sql_hashes(), before)

    def test_same_size_physical_file_mutation_refuses_under_unchanged_sql(self):
        def mutate():
            data = self.blob.read_bytes()
            changed = data.replace(b'one', b'two')
            self.assertNotEqual(data, changed)
            self.assertEqual(len(data), len(changed))
            self.blob.write_bytes(changed)
        self.corrupt(mutate)

    def test_physical_file_replacement_refuses_under_unchanged_sql(self):
        def replace():
            replacement = self.blob.with_suffix('.replacement')
            replacement.write_bytes(self.blob.read_bytes().replace(b'one', b'two'))
            replacement.chmod(self.blob.stat().st_mode & 0o777)
            replacement.replace(self.blob)
        self.corrupt(replace)

    def test_physical_file_truncation_refuses_under_unchanged_sql(self):
        self.corrupt(lambda: self.blob.write_bytes(b''))


class FirstAllocation(generations.GenerationWorkers):
    def test_fresh_explicit_continuation_allocates_and_cold_reads(self):
        self.construct_generations()
        self.declare_invocation_policy(recovery=True)
        result = self.run_workflow()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('RESOURCE_LIMIT', result.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            rows = connection.execute("SELECT entity_id FROM facts WHERE kind='WORKFLOW_KEYED_EXPANSION_SEALED'").fetchall()
            self.assertEqual(len(rows), 1)
        request = self.root / 'cost-allocation.json'
        request.write_text(json.dumps({'command': self.command, 'seal_intent': rows[0][0]}))
        allocated = subprocess.run([str(build_current_example(ROOT, 'flow-store', 'm7_cost_allocate')),
            str(self.workspace), str(self.profile), str(request)], capture_output=True, text=True)
        (self.root / 'cost-allocation-output.json').write_text(json.dumps({
            'returncode': allocated.returncode, 'stdout': allocated.stdout, 'stderr': allocated.stderr}, indent=2))
        self.assertEqual(allocated.returncode, 0, allocated.stdout + allocated.stderr)
        observed = json.loads(allocated.stdout)
        self.assertEqual(observed['cold_seal']['record']['payload']['format_version'], 2)
        self.assertEqual(self.task_marker.read_text(), 'rows\n')
        self.passed = True


if __name__ == '__main__':
    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(ColdNativePrefix))
    raise SystemExit(not result.wasSuccessful())
