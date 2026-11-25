"""Navigation and migration invariants, not acceptance case execution."""
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
TOOL = ROOT / 'tools/project.py'
WORK_ITEMS = 'contracts/work-items.json'
ACCEPTANCE = 'contracts/acceptance.json'


def read(root, path):
    return json.loads((root / path).read_text(encoding='utf-8'))


def lookup(root, task_id, *flags):
    return subprocess.run(
        [sys.executable, '-B', str(TOOL), '--root', str(root), 'task', task_id, *flags],
        capture_output=True, text=True, check=False,
    )


class MaintainedContractData(unittest.TestCase):
    def test_migration_inventory_and_joins(self):
        items = read(ROOT, WORK_ITEMS)
        acceptance = read(ROOT, ACCEPTANCE)
        tasks = {row['task_id']: row for row in items['tasks']}
        cases = {row['acceptance_id']: row for row in acceptance['acceptance_cases']}
        baseline = {f'LF-T{i:03}' for i in range(1, 61)}
        adopted = {f'LF-DX{i:03}' for i in range(1, 29)}
        self.assertEqual(len(items['tasks']), 88)
        self.assertEqual(set(tasks), baseline | adopted)
        self.assertEqual(set(items['required_change_tasks']), adopted)
        self.assertEqual(set(items['required_selected_baseline_tasks']), {f'LF-T{i:03}' for i in range(55, 61)})
        self.assertEqual(len(acceptance['acceptance_cases']), 366)
        self.assertEqual(sum(not key.startswith('DX-') for key in cases), 314)
        self.assertEqual({key for key in cases if key.startswith('DX-')},
                         {f'DX-AT-{i:03}' for i in range(1, 29)} | {f'DX-W{i:02}' for i in range(1, 25)})
        self.assertEqual(set(cases), {case for row in tasks.values() for case in row['acceptance_ids']})
        reqs = {row['requirement_id'] for row in acceptance['requirement_clauses']}
        changes = {row['change_id'] for row in acceptance['dataops_requirements']}
        workloads = {row['workload_id'] for row in acceptance['workloads']}
        self.assertEqual(len(reqs), 280)
        self.assertEqual(len(changes), 24)
        self.assertEqual(len(workloads), 24)
        self.assertEqual(len({row['rule_id'] for row in acceptance['profile_clauses']}), 78)
        self.assertEqual(len({row['requirement_id'] for row in acceptance['performance_clauses']}), 44)
        self.assertEqual(len({row['benchmark_id'] for row in acceptance['benchmark_catalog']}), 26)
        for row in tasks.values():
            with self.subTest(task=row['task_id']):
                self.assertTrue(set(row['requirement_ids']) <= reqs | changes)
                self.assertTrue(set(row.get('workload_ids', [])) <= workloads)
                self.assertTrue(set(row.get('contributes_to_baseline_tasks', [])) <= baseline)
                add = row.get('effective_change_additions', {})
                self.assertTrue(set(add.get('change_task_ids', [])) <= adopted)
                self.assertTrue(set(add.get('additional_requirement_ids', [])) <= changes)
                self.assertTrue(set(add.get('workload_ids', [])) <= workloads)
        for table in ('requirement_clauses', 'profile_clauses', 'performance_clauses'):
            for row in acceptance[table]:
                self.assertTrue(set(filter(None, row['task_ids'].split(';'))) <= baseline)
                self.assertTrue(set(filter(None, row['acceptance_ids'].split(';'))) <= cases.keys())


class TaskLookup(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        (self.root / 'contracts').mkdir()
        for path in (WORK_ITEMS, ACCEPTANCE):
            shutil.copyfile(ROOT / path, self.root / path)

    def test_effective_lookup_without_baseline_or_decision_archive(self):
        for task_id in ('LF-T011', 'LF-T045', 'LF-DX005', 'LF-T059'):
            with self.subTest(task=task_id):
                expected = lookup(ROOT, task_id, '--tests')
                actual = lookup(self.root, task_id, '--tests')
                self.assertEqual(actual.returncode, 0, actual.stderr)
                self.assertEqual(expected.returncode, 0, expected.stderr)
                self.assertEqual(actual.stdout, expected.stdout)
                report = json.loads(actual.stdout)
                self.assertEqual(report['contract_source'], WORK_ITEMS)
                self.assertEqual(report['acceptance_source'], ACCEPTANCE)
                self.assertEqual(report['scope'], 'STATIC_CONTRACT_LOOKUP_ONLY')
                self.assertEqual({row['acceptance_id'] for row in report['acceptance_rows']},
                                 set(report['contract']['acceptance_ids']))
                for case in report['acceptance_rows']:
                    self.assertNotIn('command_to_implement', case)
                    self.assertNotIn('command', case)
                    dx = case['acceptance_id'].startswith('DX-')
                    self.assertEqual(case['execution_mapping'],
                                     'CASE_ROUTE_UNVERIFIED' if dx else 'PROPOSED_ROUTE_NOT_DISPATCHED')
                    self.assertEqual('proposed_command' in case['historical_locators'], not dx)
                if task_id == 'LF-T011':
                    self.assertIn('LF-DX003', report['contract']['effective_change_additions']['change_task_ids'])
                if task_id == 'LF-T045':
                    self.assertIn('AGPL2', report['contract']['deliverable'])
                if task_id == 'LF-DX005':
                    self.assertIn('RF-SDK-FIRST-002', report['applicable_authority'])
                if task_id == 'LF-T059':
                    self.assertEqual(report['contract']['full_release_selection'], 'REQUIRED_SELECTED')
                    self.assertIn('SELECTED-POSTGRESQL', report['applicable_authority'])

    def corrupt(self, path, edit):
        data = read(self.root, path)
        edit(data)
        (self.root / path).write_text(json.dumps(data), encoding='utf-8')

    def assert_refuses(self, error):
        result = lookup(self.root, 'LF-T001', '--tests')
        self.assertEqual(result.returncode, 2)
        self.assertFalse(result.stdout)
        self.assertIn(error, json.loads(result.stderr)['error'])

    def test_duplicate_task_id_rejected(self):
        self.corrupt(WORK_ITEMS, lambda data: data['tasks'].append(data['tasks'][0]))
        self.assert_refuses('duplicate maintained task_id')

    def test_unresolved_task_dependency_rejected(self):
        self.corrupt(WORK_ITEMS, lambda data: data['tasks'][0]['depends_on'].append('LF-T999'))
        self.assert_refuses('LF-T001 prerequisites')

    def test_cycle_rejected(self):
        self.corrupt(WORK_ITEMS, lambda data: data['tasks'][0]['depends_on'].append('LF-T001'))
        self.assert_refuses('dependency cycle')

    def test_duplicate_case_id_rejected(self):
        self.corrupt(ACCEPTANCE, lambda data: data['acceptance_cases'].append(data['acceptance_cases'][0]))
        self.assert_refuses('duplicate maintained acceptance_id')

    def test_unresolved_join_rejected(self):
        self.corrupt(WORK_ITEMS, lambda data: data['tasks'][0]['acceptance_ids'].append('DX-AT-999'))
        self.assert_refuses('LF-T001 acceptance joins')

    def test_missing_maintained_data_does_not_fall_back(self):
        baseline = self.root / 'docs/baseline/supporting'
        baseline.mkdir(parents=True)
        (baseline / 'work_item_contracts.json').write_text('not JSON', encoding='utf-8')
        (self.root / WORK_ITEMS).unlink()
        self.assert_refuses(WORK_ITEMS)
