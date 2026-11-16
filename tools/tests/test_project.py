"""Tests for the developer handoff helper, not native Rustflow qualification."""
from __future__ import annotations

import contextlib
import io
import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import subprocess
import sys
import unittest

TOOL = Path(__file__).resolve().parents[1] / 'project.py'


def load_tool():
    if not TOOL.is_file():
        raise AssertionError('The delivered developer helper tools/project.py does not exist yet.')
    spec = importlib.util.spec_from_file_location('rustflow_project_helper', TOOL)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def ledger(rows=None, active='LF-T001', milestone='M00'):
    rows = rows if rows is not None else [
        ['LF-T001', 'Bind repository', 'M00', 'NOT_STARTED', 'core', 'none', 'none', '—'],
        ['LF-T002', 'Qualify dependencies', 'M00', 'NOT_STARTED', 'core', 'LF-T001', 'none', '—'],
        ['LF-T003', 'Optional feature', 'M01', 'BLOCKED', 'conditional', 'LF-T002', 'B01', '—'],
    ]
    return '\n'.join([
        '# Live progress',
        '**Active milestone:** ' + milestone,
        '**Active task:** ' + active,
        '**Next action:** Inspect the selected repository without modifying it.',
        '',
        '| Task | Title | Milestone | State | Scope | Dependencies | Decision gates | Exit receipt |',
        '|---|---|---|---|---|---|---|---|',
        *['| ' + ' | '.join(row) + ' |' for row in rows],
        '',
        '| Gate | State | Decision evidence |',
        '|---|---|---|',
        '| B01 | OPEN | — |',
        '',
    ])


def tasks():
    return [
        {'task_id': 'LF-T001', 'title': 'Bind repository', 'milestone': 'M00', 'depends_on': [], 'blocked_by': [], 'optional': False},
        {'task_id': 'LF-T002', 'title': 'Qualify dependencies', 'milestone': 'M00', 'depends_on': ['LF-T001'], 'blocked_by': [], 'optional': False},
        {'task_id': 'LF-T003', 'title': 'Optional feature', 'milestone': 'M01', 'depends_on': ['LF-T002'], 'blocked_by': ['B01'], 'optional': True},
    ]


class EntryPoint(unittest.TestCase):
    def test_developer_helper_is_delivered(self):
        self.assertTrue(TOOL.is_file(), 'tools/project.py must be delivered; there is no implementation yet')


class ManifestChecks(unittest.TestCase):
    def setUp(self):
        self.tool = load_tool()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        (self.root / 'AGENTS.md').write_text('Instructions\n', encoding='utf-8')
        self.seal()

    def seal(self):
        digest = hashlib.sha256((self.root / 'AGENTS.md').read_bytes()).hexdigest()
        (self.root / 'PROJECT_MANIFEST.sha256').write_text(digest + '  AGENTS.md\n', encoding='utf-8')

    def test_complete_manifest_passes(self):
        self.assertEqual(self.tool.check_manifest(self.root), [])

    def test_changed_file_is_rejected(self):
        (self.root / 'AGENTS.md').write_text('changed', encoding='utf-8')
        self.assertTrue(self.tool.check_manifest(self.root))

    def test_missing_file_is_rejected(self):
        (self.root / 'AGENTS.md').unlink()
        self.assertTrue(self.tool.check_manifest(self.root))

    def test_unlisted_file_is_rejected(self):
        (self.root / 'unlisted.txt').write_text('surprise', encoding='utf-8')
        self.assertTrue(self.tool.check_manifest(self.root))

    def test_missing_seal_is_rejected(self):
        (self.root / 'PROJECT_MANIFEST.sha256').unlink()
        self.assertTrue(self.tool.check_manifest(self.root))

    def test_empty_seal_is_rejected(self):
        (self.root / 'PROJECT_MANIFEST.sha256').write_text('', encoding='utf-8')
        self.assertTrue(self.tool.check_manifest(self.root))

    def test_duplicate_entry_is_rejected(self):
        p = self.root / 'PROJECT_MANIFEST.sha256'
        p.write_text(p.read_text() * 2, encoding='utf-8')
        self.assertTrue(self.tool.check_manifest(self.root))

    def test_malformed_digest_is_rejected(self):
        (self.root / 'PROJECT_MANIFEST.sha256').write_text('bad  AGENTS.md\n', encoding='utf-8')
        self.assertTrue(self.tool.check_manifest(self.root))

    def test_unsafe_paths_are_rejected(self):
        for path in ['../secret', '/etc/passwd', 'C:/temp/secret', 'dir\\secret']:
            with self.subTest(path=path):
                (self.root / 'PROJECT_MANIFEST.sha256').write_text('0' * 64 + '  ' + path + '\n', encoding='utf-8')
                self.assertTrue(self.tool.check_manifest(self.root))

    def test_symlink_is_rejected_even_when_bytes_match(self):
        (self.root / 'copy.txt').write_text('Instructions\n', encoding='utf-8')
        (self.root / 'AGENTS.md').unlink()
        (self.root / 'AGENTS.md').symlink_to('copy.txt')
        # List both paths so the only intended defect is the symlink, not an unlisted file.
        digest = hashlib.sha256((self.root / 'copy.txt').read_bytes()).hexdigest()
        (self.root / 'PROJECT_MANIFEST.sha256').write_text(
            digest + '  AGENTS.md\n' + digest + '  copy.txt\n', encoding='utf-8')
        errors = self.tool.check_manifest(self.root)
        self.assertTrue(any('Symlink' in error or 'SYMLINK' in error for error in errors))
        self.assertFalse(any('MANIFEST_SET' in error for error in errors))


class ProgressChecks(unittest.TestCase):
    def setUp(self):
        self.tool = load_tool()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.write(ledger())

    def write(self, text):
        (self.root / 'todo.md').write_text(text, encoding='utf-8')

    def check(self):
        return self.tool.check_progress(self.root, tasks())

    def receipt(self, task='LF-T001'):
        rel = 'qualification/tasks/' + task + '/build-a/profile-a/receipt.json'
        p = self.root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps({'task_id': task, 'note': 'structural fixture, not real qualification'}), encoding='utf-8')
        return rel

    def test_initial_ledger_passes(self):
        self.assertEqual(self.check(), [])

    def test_progress_edit_does_not_require_resealing_baseline(self):
        self.write(ledger().replace('| M00 | NOT_STARTED |', '| M00 | IN_PROGRESS |', 1))
        self.assertEqual(self.check(), [])

    def test_progress_check_is_read_only(self):
        before = (self.root / 'todo.md').read_bytes()
        self.check()
        self.assertEqual(before, (self.root / 'todo.md').read_bytes())

    def test_missing_task_is_rejected(self):
        self.write('\n'.join(line for line in ledger().splitlines() if not line.startswith('| LF-T003 |')))
        self.assertTrue(self.check())

    def test_duplicate_task_is_rejected(self):
        row = next(line for line in ledger().splitlines() if line.startswith('| LF-T001 |'))
        self.write(ledger() + row + '\n')
        self.assertTrue(self.check())

    def test_unknown_task_is_rejected(self):
        self.write(ledger().replace('LF-T003', 'LF-T999'))
        self.assertTrue(self.check())

    def test_unknown_state_is_rejected(self):
        self.write(ledger().replace('NOT_STARTED', 'SORT_OF_DONE', 1))
        self.assertTrue(self.check())

    def test_missing_active_task_is_rejected(self):
        self.write(ledger().replace('**Active task:** LF-T001', ''))
        self.assertTrue(self.check())

    def test_wrong_active_milestone_is_rejected(self):
        self.write(ledger(milestone='M09'))
        self.assertTrue(self.check())

    def test_multiple_in_progress_with_unmet_dependency_is_rejected(self):
        self.write(ledger().replace('NOT_STARTED', 'IN_PROGRESS'))
        self.assertTrue(self.check())

    def test_dependency_rewrite_is_rejected(self):
        self.write(ledger().replace('| core | LF-T001 |', '| core | none |'))
        self.assertTrue(self.check())

    def test_gate_rewrite_is_rejected(self):
        self.write(ledger().replace('| LF-T002 | B01 |', '| LF-T002 | none |'))
        self.assertTrue(self.check())

    def test_core_task_cannot_be_not_selected(self):
        self.write(ledger().replace('NOT_STARTED', 'NOT_SELECTED', 1))
        self.assertTrue(self.check())

    def test_done_without_receipt_is_rejected(self):
        text = ledger().replace('NOT_STARTED', 'DONE', 1)
        self.write(text.replace('**Active task:** LF-T001', '**Active task:** LF-T002'))
        self.assertTrue(self.check())

    def test_completed_task_with_file_allows_next_task(self):
        receipt = self.receipt()
        text = ledger().replace('NOT_STARTED', 'DONE', 1)
        text = text.replace('| none | none | — |', '| none | none | ' + receipt + ' |', 1)
        self.write(text.replace('**Active task:** LF-T001', '**Active task:** LF-T002'))
        self.assertEqual(self.check(), [])

    def test_started_task_requires_completed_dependency(self):
        text = ledger(active='LF-T002').replace('| LF-T002 | Qualify dependencies | M00 | NOT_STARTED |', '| LF-T002 | Qualify dependencies | M00 | IN_PROGRESS |')
        self.write(text)
        self.assertTrue(self.check())

    def test_bounded_contribution_reports_work_without_waiving_full_prerequisites(self):
        source_tasks = tasks()
        source_tasks[1]['bounded_contribution'] = {'coordinator': 'LF-T001', 'scope': 'local checks only'}
        self.write(ledger().replace('NOT_STARTED', 'IN_PROGRESS', 1)
                   + '| LOCAL:LF-T002 | LF-T001 | local checks only | input.json | evidence.json | IN_PROGRESS |\n')
        for name in ('input.json', 'evidence.json'):
            (self.root / name).write_text('{"scope":"fixture"}')
        self.assertEqual(self.tool.check_progress(self.root, source_tasks), [])
        for state in ('IN_PROGRESS', 'DONE'):
            text = (self.root / 'todo.md').read_text()
            self.write(text.replace('| LF-T002 | Qualify dependencies | M00 | NOT_STARTED |',
                                    '| LF-T002 | Qualify dependencies | M00 | ' + state + ' |'))
            errors = self.tool.check_progress(self.root, source_tasks)
            self.assertIn('PROGRESS_PREREQUISITE: LF-T002/LF-T001', errors)
            self.write(text)
        for old, new in (('local checks only', 'unbounded'), ('input.json', 'absent.json'),
                         ('LOCAL:LF-T002', 'LOCAL:LF-T999'), ('| IN_PROGRESS |\n', '| DONE |\n')):
            text = (self.root / 'todo.md').read_text()
            self.write(text.replace(old, new))
            self.assertTrue(self.tool.check_progress(self.root, source_tasks))
            self.write(text)

    def test_closed_gate_without_decision_evidence_is_rejected(self):
        self.write(ledger().replace('| B01 | OPEN | — |', '| B01 | CLOSED | — |'))
        self.assertTrue(self.check())

    def test_nonempty_next_action_is_required(self):
        self.write(ledger().replace('Inspect the selected repository without modifying it.', ''))
        self.assertTrue(self.check())

    def test_receipt_cannot_escape_project(self):
        text = ledger(active='LF-T002').replace('NOT_STARTED', 'DONE', 1)
        self.write(text.replace('| none | none | — |', '| none | none | ../secret |', 1))
        self.assertTrue(self.check())

    def test_none_active_is_rejected_with_pending_work(self):
        self.write(ledger(active='NONE', milestone='NONE'))
        self.assertTrue(self.check())


    def test_independent_tasks_can_progress_with_one_coordination_task(self):
        source_tasks = tasks()
        source_tasks[1]['depends_on'] = []
        text = ledger().replace('NOT_STARTED', 'IN_PROGRESS')
        text = text.replace('| core | LF-T001 |', '| core | none |')
        self.write(text)
        self.assertEqual(self.tool.check_progress(self.root, source_tasks), [])

    def test_global_gate_summary_does_not_create_a_closure_deadlock(self):
        source_tasks = tasks()
        source_tasks[2]['depends_on'] = []
        text = ledger(active='LF-T003', milestone='M01')
        text = text.replace('| M01 | BLOCKED | conditional | LF-T002 |',
                            '| M01 | IN_PROGRESS | conditional | none |')
        self.write(text)
        # OPEN is an aggregate summary. Specific closure/qualification work is
        # governed by the original scoped contract, not this structural helper.
        self.assertEqual(self.tool.check_progress(self.root, source_tasks), [])


class CommandChecks(unittest.TestCase):
    def test_task_lookup_returns_every_joined_acceptance_row(self):
        result = subprocess.run([sys.executable, '-B', str(TOOL), 'task', 'LF-T001', '--tests'],
                                capture_output=True, text=True, check=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual({row['acceptance_id'] for row in report['acceptance_rows']},
                         set(report['contract']['acceptance_ids']))

    def test_unknown_task_lookup_rejects(self):
        result = subprocess.run([sys.executable, '-B', str(TOOL), 'task', 'LF-T999'],
                                capture_output=True, text=True, check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Unknown', result.stderr)

    def test_runner_rejects_a_skipped_reference_suite(self):
        tool = load_tool()
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / 'test_synthetic_skip_case.py').write_text(
                "import unittest\nclass Sample(unittest.TestCase):\n"
                " @unittest.skip('synthetic negative control')\n"
                " def test_case(self): pass\n", encoding='utf-8')
            output = io.StringIO()
            with contextlib.redirect_stdout(output), contextlib.redirect_stderr(io.StringIO()):
                self.assertNotEqual(tool.run_tests(root), 0)
            report = json.loads(output.getvalue())
            self.assertEqual(report['tests_run'], 1)
            self.assertEqual(report['skips'], 1)
            self.assertEqual(report['errors'], 0)

    def test_runner_rejects_an_empty_reference_suite(self):
        tool = load_tool()
        with tempfile.TemporaryDirectory() as folder:
            output = io.StringIO()
            with contextlib.redirect_stdout(output), contextlib.redirect_stderr(io.StringIO()):
                self.assertNotEqual(tool.run_tests(Path(folder)), 0)
            report = json.loads(output.getvalue())
            self.assertEqual(report['tests_run'], 0)
            self.assertEqual(report['errors'], 0)


if __name__ == '__main__':
    unittest.main()
