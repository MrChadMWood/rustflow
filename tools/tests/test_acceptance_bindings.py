"""Static binding checks: never import product test modules or award acceptance."""
import ast
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
COMPATIBILITY = 'tests/fixtures/compatibility/cases.txt'
COMPATIBILITY_INPUTS = 'tests/fixtures/compatibility/README.md'
COMMAND = 'python3 -B tools/project.py test-tools'
METHOD = r'test_\w+\.\w+\.test_\w+'
CURRENT_SCOPES = {'CURRENT_JOURNEY', 'CURRENT_COMPONENT_CHECK', 'EXPECTED_REFUSAL', 'STRUCTURAL_ONLY'}


def unique_object(pairs):
    result = {}
    for name, value in pairs:
        if name in result:
            raise ValueError(f'duplicate key: {name}')
        result[name] = value
    return result


def read_json(path):
    return json.loads((ROOT / path).read_text(encoding='utf-8'), object_pairs_hook=unique_object)


class AcceptanceBindings(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = read_json('contracts/acceptance.json')['acceptance_cases']
        cls.compatibility = (ROOT / COMPATIBILITY).read_text(encoding='utf-8').splitlines()

    def test_one_binding_per_case_and_original_task_join(self):
        ids = [row['acceptance_id'] for row in self.rows]
        self.assertEqual(len(ids), 366)
        self.assertEqual(len(set(ids)), len(ids))
        tasks = read_json('contracts/work-items.json')['tasks']
        self.assertEqual(set(ids), {case for task in tasks for case in task['acceptance_ids']})
        for row in self.rows:
            with self.subTest(case=row['acceptance_id']):
                self.assertIsInstance(row['current_binding'], dict)
                self.assertNotIn('command', row)

    def test_binding_status_scope_inputs_and_exact_selectors(self):
        self.assertTrue(self.compatibility)
        self.assertEqual(len(self.compatibility), len(set(self.compatibility)))
        methods = set(self.compatibility)
        scopes_seen = set()
        for row in self.rows:
            with self.subTest(case=row['acceptance_id']):
                binding = row['current_binding']
                status = binding['status']
                conditional = row['contract_disposition'] == 'CONDITIONAL'
                if status != 'FOCUSED_CHECK_ONLY':
                    self.assertLessEqual(set(binding), {'status', 'reason'})
                    allowed = ({'CONDITIONAL_NO_BINDING', 'UNSUPPORTED_IN_CURRENT_CANDIDATE'}
                               if conditional else {'NO_CURRENT_BINDING'})
                    self.assertIn(status, allowed)
                    if status == 'UNSUPPORTED_IN_CURRENT_CANDIDATE':
                        self.assertTrue(binding['reason'].strip())
                    continue
                scope = binding['scope']
                scopes_seen.add(scope)
                self.assertTrue(binding['covers'].strip())
                self.assertLessEqual(set(binding), {'status', 'scope', 'command', 'covers', 'inputs', 'selection'})
                command = binding['command']
                if scope == 'EXACT_COMPATIBILITY':
                    self.assertEqual(command, f'{COMMAND} --compatibility')
                    self.assertEqual(binding['selection'], COMPATIBILITY)
                    self.assertEqual(binding['inputs'], COMPATIBILITY_INPUTS)
                    self.assertTrue((ROOT / COMPATIBILITY_INPUTS).is_file())
                else:
                    self.assertIn(scope, CURRENT_SCOPES)
                    self.assertNotIn('selection', binding)
                    self.assertRegex(command, rf'^{re.escape(COMMAND)}(?: --case {METHOD})+\Z')
                    selected = command.split(' --case ')[1:]
                    self.assertTrue(selected)
                    self.assertEqual(len(set(selected)), len(selected))
                    self.assertTrue(set(selected).isdisjoint(self.compatibility))
                    methods.update(selected)
        self.assertEqual(scopes_seen, CURRENT_SCOPES | {'EXACT_COMPATIBILITY'})

        modules = {}
        for method in sorted(methods):
            with self.subTest(method=method):
                self.assertRegex(method, rf'^{METHOD}\Z')
                module, class_name, method_name = method.split('.')
                if module not in modules:
                    path = ROOT / 'tools/tests' / f'{module}.py'
                    modules[module] = ast.parse(path.read_text(encoding='utf-8'), filename=str(path))
                names = [node for node in modules[module].body
                         if isinstance(node, ast.ClassDef) and node.name == class_name]
                self.assertEqual(len(names), 1)
                definitions = [node for node in names[0].body
                               if isinstance(node, ast.FunctionDef) and node.name == method_name]
                self.assertEqual(len(definitions), 1)

    def test_reviewed_bindings_distinguish_passivity_and_evidence_aids(self):
        bindings = {row['acceptance_id']: row['current_binding'] for row in self.rows}
        plan = bindings['VT-PLN-013']
        self.assertEqual(plan['scope'], 'CURRENT_COMPONENT_CHECK')
        self.assertIn('test_public_yaml_validation_is_native_passive_and_creates_no_workspace',
                      plan['command'])

        restore = bindings['VT-OPS-011']
        self.assertEqual(restore['scope'], 'CURRENT_JOURNEY')
        self.assertIn('test_native_backup.NativeBackup.test_live_running_cut_is_passive_after_restore',
                      restore['command'])
        self.assertIn('portable backup harness', restore['inputs'])

        for case, method in (
            ('VT-VER-001', 'test_complete_selected_fixture_requires_every_active_case_and_refuses_excluded_receipts'),
            ('VT-VER-011', 'test_missing_tampered_traversal_and_symlink_raw_artifacts_reject'),
        ):
            with self.subTest(case=case):
                self.assertEqual(bindings[case]['scope'], 'STRUCTURAL_ONLY')
                self.assertIn(f'--case test_evidence_cli.EvidenceChecker.{method}',
                              bindings[case]['command'])

        reuse = bindings['DX-AT-010']['covers']
        self.assertIn('fixed expected scalars, execution counts', reuse)
        self.assertIn('does not provide an independent recomputation oracle', reuse)

    def test_catalog_gate_refuses_a_recorded_cut_or_retired_command_as_current(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for relative in ('contracts/work-items.json', COMPATIBILITY, COMPATIBILITY_INPUTS,
                             'tools/historical-test-cases.txt'):
                target = root / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes((ROOT / relative).read_bytes())
            acceptance = read_json('contracts/acceptance.json')
            path = root / 'contracts/acceptance.json'
            binding = acceptance['acceptance_cases'][2]['current_binding']

            def check():
                path.write_text(json.dumps(acceptance), encoding='utf-8')
                return subprocess.run([sys.executable, '-B', str(ROOT / 'tools/project.py'),
                                       '--root', str(root), 'check-contracts'],
                                      capture_output=True, text=True)

            positive = check()
            self.assertEqual(positive.returncode, 0, positive.stderr)
            report = json.loads(positive.stdout)
            self.assertEqual(sum(report['route_counts'].values()), 366)
            self.assertEqual(report['product_qualification'], 'NOT_RUN')
            for command, error in (
                (COMMAND + ' --case test_slice_exit.SliceExit.test_gate_exit_plan_binds_current_inputs_without_touching_staging_or_recording_exit',
                 'Non-current or duplicate focused selector'),
                (COMMAND + ' --case test_frontend_exit.FrontendExit.test_old_progress_cannot_be_relabelled_as_a_clean_exit',
                 'Non-current or duplicate focused selector'),
                ('python3 -B tools/record_slice.py --plan', 'Invalid exact current route'),
                ('cargo run --locked -p xtask -- qualify --case VT-GOV-003', 'Invalid exact current route'),
            ):
                with self.subTest(command=command):
                    binding['command'] = command
                    negative = check()
                    self.assertEqual(negative.returncode, 2, negative.stdout)
                    self.assertIn(error + ': VT-GOV-003', negative.stderr)
