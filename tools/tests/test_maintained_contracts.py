"""Current initial-release catalog integrity; no product acceptance is executed."""
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
TOOL = ROOT / 'tools/project.py'
WORK_ITEMS = 'contracts/work-items.json'
ACCEPTANCE = 'contracts/acceptance.json'
ACCEPTANCE_IDS = 'contracts/acceptance-ids.txt'


def command(root, *args):
    return subprocess.run([sys.executable, '-B', str(TOOL), '--root', str(root), *args],
                          capture_output=True, text=True, check=False)


def write_catalog_fixture(root):
    """Two tasks/cases with literal independent joins; no archives or reader inputs."""
    source = {'path': 'docs/plan.md', 'heading': 'Behavior'}
    authority = {'id': 'INITIAL-RELEASE', 'scope_path': 'docs/scope.md',
                 'approved_review_path': 'docs/plan.md',
                 'user_adjustments': ['Initial release; no predecessor compatibility.']}
    items = {
        'schema_version': 2, 'record_type': 'STATIC_WORK_ITEM_CONTRACTS',
        'authority': authority, 'release_task_id': 'SHIP',
        'milestones': [{'id': 'FIRST', 'title': 'First release', 'source': source}],
        'tasks': [
            {'task_id': 'BUILD', 'milestone': 'FIRST', 'title': 'Build behavior',
             'depends_on': [], 'deliverable': 'A usable behavior',
             'exit_criteria': ['Its observable result is correct.'],
             'acceptance_ids': ['CASE-A'], 'source_refs': [source],
             'implementation_status': 'NOT_STARTED'},
            {'task_id': 'SHIP', 'milestone': 'FIRST', 'title': 'Verify release',
             'depends_on': ['BUILD'], 'deliverable': 'A verified release',
             'exit_criteria': ['The complete journey is verified.'],
             'acceptance_ids': ['CASE-B'], 'source_refs': [source],
             'implementation_status': 'NOT_STARTED'},
        ],
    }
    cases = {
        'schema_version': 2, 'record_type': 'STATIC_ACCEPTANCE_CONTRACTS',
        'authority': copy.deepcopy(authority),
        'acceptance_cases': [
            {'acceptance_id': 'CASE-A', 'family': 'PROJECT', 'source_case_id': 'A',
             'title': 'Local behavior', 'expected_result': 'One local task succeeds.',
             'source': {**source, 'label': 'Local behavior'}, 'task_ids': ['BUILD'],
             'verification_status': 'NOT_RUN', 'current_binding': None},
            {'acceptance_id': 'CASE-B', 'family': 'PROJECT', 'source_case_id': 'B',
             'title': 'Complete journey', 'expected_result': 'The journey succeeds.',
             'source': {**source, 'label': 'Complete journey'}, 'task_ids': ['SHIP'],
             'verification_status': 'NOT_RUN', 'current_binding': None},
        ],
    }
    (root / 'contracts').mkdir(parents=True)
    (root / 'docs').mkdir()
    (root / 'docs/scope.md').write_text('# Scope\nInitial release.\n')
    (root / 'docs/plan.md').write_text('# Plan\n\n## Behavior\nLocal behavior\nComplete journey\n')
    for path, value in ((WORK_ITEMS, items), (ACCEPTANCE, cases)):
        (root / path).write_text(json.dumps(value))
    (root / ACCEPTANCE_IDS).write_text('CASE-A\nCASE-B\n')


class CatalogFixture(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        write_catalog_fixture(self.root)

    def mutate(self, path, edit):
        data = json.loads((self.root / path).read_text())
        edit(data)
        (self.root / path).write_text(json.dumps(data))

    def assert_refuses(self, expected):
        result = command(self.root, 'check-contracts')
        self.assertEqual(result.returncode, 2, result.stdout)
        self.assertFalse(result.stdout)
        self.assertIn(expected, json.loads(result.stderr)['error'])


class TaskLookup(CatalogFixture):
    def test_current_lookup_works_without_old_catalogs_or_reader_manifests(self):
        result = command(self.root, 'task', 'BUILD', '--tests')
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report['scope'], 'STATIC_CONTRACT_LOOKUP_ONLY')
        self.assertEqual(report['product_qualification'], 'NOT_RUN')
        self.assertEqual(report['contract']['task_id'], 'BUILD')
        self.assertEqual([row['acceptance_id'] for row in report['acceptance_rows']], ['CASE-A'])
        self.assertEqual(report['authority']['id'], 'INITIAL-RELEASE')
        self.assertFalse((self.root / 'tests').exists())

    def test_non_lf_release_task_and_small_catalog_are_valid(self):
        result = command(self.root, 'check-contracts')
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual((report['tasks'], report['cases']), (2, 2))
        self.assertEqual(report['binding_counts'], {'NO_CURRENT_BINDING': 2})
        self.assertEqual(report['status_counts'], {'NOT_RUN': 2})
        self.assertEqual(report['product_qualification'], 'NOT_RUN')

    def test_task_only_lookup_does_not_advertise_tests(self):
        result = command(self.root, 'task', 'BUILD')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn('acceptance_rows', json.loads(result.stdout))

    def test_missing_current_catalog_does_not_fall_back_to_history(self):
        archive = self.root / 'contracts/history/pre-r3.2'
        archive.mkdir(parents=True)
        (archive / 'work-items.json').write_bytes((self.root / WORK_ITEMS).read_bytes())
        (self.root / WORK_ITEMS).unlink()
        self.assert_refuses(WORK_ITEMS)

    def test_unknown_task_is_not_resolved_from_archived_ids(self):
        result = command(self.root, 'task', 'LF-T001', '--tests')
        self.assertEqual(result.returncode, 2)
        self.assertIn('Unknown maintained task', result.stderr)


class ContractIntegrity(CatalogFixture):
    def test_duplicate_rows_and_unresolved_references_are_rejected(self):
        cases = [
            (WORK_ITEMS, lambda d: d['tasks'].append(d['tasks'][0]), 'duplicate maintained task_id'),
            (ACCEPTANCE, lambda d: d['acceptance_cases'].append(d['acceptance_cases'][0]), 'duplicate maintained acceptance_id'),
            (WORK_ITEMS, lambda d: d['tasks'][0]['depends_on'].append('MISSING'), 'BUILD prerequisites'),
            (WORK_ITEMS, lambda d: d['tasks'][0]['acceptance_ids'].append('MISSING'), 'BUILD acceptance joins'),
            (ACCEPTANCE, lambda d: d['acceptance_cases'][0]['task_ids'].append('MISSING'), 'CASE-A task joins'),
            (WORK_ITEMS, lambda d: d.update(release_task_id='MISSING'), 'release task'),
            (WORK_ITEMS, lambda d: d['tasks'][0].update(milestone='MISSING'), 'BUILD milestone'),
        ]
        for path, edit, error in cases:
            with self.subTest(error=error):
                before = (self.root / path).read_bytes()
                self.mutate(path, edit)
                self.assert_refuses(error)
                (self.root / path).write_bytes(before)

    def test_dependency_cycle_is_rejected(self):
        self.mutate(WORK_ITEMS, lambda d: d['tasks'][0]['depends_on'].append('SHIP'))
        self.assert_refuses('dependency cycle')

    def test_reverse_join_disagreement_and_unowned_case_are_rejected(self):
        self.mutate(ACCEPTANCE, lambda d: d['acceptance_cases'][0].update(task_ids=['SHIP']))
        self.assert_refuses('Reciprocal acceptance join')
        self.mutate(ACCEPTANCE, lambda d: d['acceptance_cases'][0].update(task_ids=[]))
        self.assert_refuses('Missing acceptance owners')

    def test_different_catalog_authorities_are_rejected(self):
        self.mutate(ACCEPTANCE, lambda d: d['authority'].update(id='OTHER'))
        self.assert_refuses('authorities differ')

    def test_missing_or_unsafe_source_and_wrong_heading_are_rejected(self):
        for source, error in [
            ({'path': 'docs/missing.md', 'heading': 'Behavior'}, 'Missing contract source'),
            ({'path': '../outside.md', 'heading': 'Behavior'}, 'Unsafe or noncanonical'),
            ({'path': 'docs/plan.md', 'heading': 'Not a heading'}, 'Missing source heading'),
        ]:
            with self.subTest(source=source):
                self.mutate(WORK_ITEMS, lambda d: d['tasks'][0].update(source_refs=[source]))
                self.assert_refuses(error)

    def test_unknown_source_label_is_rejected(self):
        self.mutate(ACCEPTANCE, lambda d: d['acceptance_cases'][0]['source'].update(label='Invented case'))
        self.assert_refuses('Missing source label')

    def test_v1_and_boolean_schema_versions_do_not_gain_current_authority(self):
        for value in (1, True):
            with self.subTest(value=value):
                self.mutate(WORK_ITEMS, lambda d: d.update(schema_version=value))
                self.assert_refuses('Invalid maintained contract')

    def test_duplicate_json_keys_and_old_gate_fields_are_rejected(self):
        path = self.root / WORK_ITEMS
        original = path.read_text()
        path.write_text(original[:-1] + ', "release_task_id": "BUILD"}')
        self.assert_refuses('Duplicate contract field')
        path.write_text(original)
        self.mutate(WORK_ITEMS, lambda d: d.update(full_release_gate='LF-T048'))
        self.assert_refuses('Unsupported current catalog fields')


class AcceptanceStatus(CatalogFixture):
    BINDING = {'command': 'python3 -B tests/installed/journey.py "$wheel"',
               'covers': 'The installed journey.', 'limitations': 'One local host.',
               'route': 'engine'}
    SUBSET = {'status': 'PASS', 'cut': '0123abcd', 'evidence': 'evidence/development/journey/',
              'unmet': ['(a) Independent hosts are not exercised.']}

    def set_case(self, **fields):
        self.mutate(ACCEPTANCE, lambda d: d['acceptance_cases'][0].update(fields))

    def counts(self):
        result = command(self.root, 'check-contracts')
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)['status_counts']

    def test_whole_case_pass_and_subset_result_are_counted_separately(self):
        self.set_case(verification_status='PASS', current_binding=self.BINDING)
        self.assertEqual(self.counts(), {'PASS_ENGINE': 1, 'NOT_RUN': 1})
        self.set_case(verification_status='NOT_RUN', subset_result=self.SUBSET)
        self.assertEqual(self.counts(), {'NOT_RUN_WITH_SUBSET_PASS': 1, 'NOT_RUN': 1})

    def test_pass_cannot_carry_a_subset_or_lack_a_binding(self):
        self.set_case(verification_status='PASS')
        self.assert_refuses('PASS requires a current installed binding')
        self.set_case(current_binding=self.BINDING, subset_result=self.SUBSET)
        self.assert_refuses('no separate subset result')

    def test_pass_binding_with_a_native_only_step_is_refused(self):
        for command_text in ('cargo test --offline --locked -p flow-store',
                             'python3 -B -m tools.tests.orders_merge_split_roles x',
                             'tools/test-once-only-cases.sh'):
            with self.subTest(command=command_text):
                self.set_case(verification_status='PASS',
                              current_binding={**self.BINDING, 'command': command_text})
                self.assert_refuses('native-only step')

    def test_subset_result_needs_not_run_binding_cut_and_unmet_clauses(self):
        for fields, error in [
            ({'verification_status': 'FAIL', 'current_binding': self.BINDING,
              'subset_result': self.SUBSET}, 'needs NOT_RUN'),
            ({'current_binding': None, 'subset_result': self.SUBSET}, 'needs NOT_RUN'),
            ({'current_binding': self.BINDING, 'subset_result': {**self.SUBSET, 'unmet': []}},
             'subset result unmet'),
            ({'current_binding': self.BINDING, 'subset_result': {**self.SUBSET, 'cut': 'HEAD'}},
             'subset result cut'),
            ({'current_binding': self.BINDING, 'subset_result': {**self.SUBSET, 'status': 'FAIL'}},
             'subset result status'),
            ({'current_binding': self.BINDING, 'subset_result': {**self.SUBSET, 'full_case': 'PASS'}},
             'Unsupported current catalog fields'),
        ]:
            with self.subTest(error=error):
                before = (self.root / ACCEPTANCE).read_bytes()
                self.set_case(**fields)
                self.assert_refuses(error)
                (self.root / ACCEPTANCE).write_bytes(before)


class MaintainedContractData(unittest.TestCase):
    def test_delivered_catalog_validates_without_awarding_implementation(self):
        result = command(ROOT, 'check-contracts')
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report['scope'], 'STATIC_CONTRACT_STRUCTURE_ONLY')
        self.assertEqual(report['product_qualification'], 'NOT_RUN')
