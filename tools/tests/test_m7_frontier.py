"""AUTHOR frontier milestone; inherited journey and profiles remain unchanged."""
import json
import os
from pathlib import Path
import subprocess

import test_m7_generations as generations
from store_fixtures import database


class FrontierAllocation(generations.GenerationWorkers):
    def test_fresh_allocation_and_cold_exact_identity(self):
        self.construct_generations()
        self.declare_invocation_policy(recovery=True)
        writer = self.run_workflow()
        (self.root / 'frontier-writer.json').write_text(json.dumps({
            'returncode': writer.returncode, 'stdout': writer.stdout,
            'stderr': writer.stderr}, indent=2) + '\n')
        # This milestone does not require the later unchanged journey to pass.
        # It does require a genuinely committed native allocation, not SQL setup.
        with database(self.workspace / 'metadata.sqlite') as connection:
            allocations = connection.execute(
                "SELECT canonical_body FROM facts WHERE kind="
                "'WORKFLOW_EXPANSION_CHILD_ALLOCATED' ORDER BY sequence").fetchall()
            self.assertGreaterEqual(len(allocations), 1, writer.stdout + writer.stderr)
            allocation = json.loads(allocations[0][0])
            slot_count = connection.execute(
                "SELECT count(*) FROM facts WHERE kind="
                "'WORKFLOW_EXPANSION_CHILD_SLOT_ALLOCATED'").fetchone()[0]
            self.assertGreaterEqual(slot_count, 1)
        fields = ('workflow_id', 'seal_id', 'template_path', 'ordinal', 'command_id')
        expected = {field: allocation['child'][field] for field in fields}
        self.assertEqual(expected['workflow_id'], self.command['command_id'])
        self.assertEqual(expected['template_path'], 'work')
        self.assertEqual(expected['ordinal'], '0')
        executable = Path(os.environ['COLLECTION_PREPARED_BINARIES']) / 'examples/m7_frontier_read'
        command = [str(executable), str(self.workspace), str(self.profile),
                   expected['workflow_id'], expected['command_id']]
        cold = subprocess.run(command, capture_output=True, text=True, timeout=30)
        (self.root / 'frontier-cold.json').write_text(json.dumps({
            'command': command, 'returncode': cold.returncode,
            'stdout': cold.stdout, 'stderr': cold.stderr, 'expected': expected}, indent=2) + '\n')
        self.assertEqual(cold.returncode, 0, cold.stdout + cold.stderr)
        actual = json.loads(cold.stdout)
        self.assertEqual({field: actual['child'][field] for field in fields}, expected)
        self.assertEqual(actual, allocation)
        self.passed = True
