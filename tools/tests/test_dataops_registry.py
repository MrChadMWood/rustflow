"""Adopted contract/navigation controls, not Rustflow runtime qualification."""
from __future__ import annotations

import contextlib
import copy
import csv
import importlib.util
import io
import json
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
CHANGE = Path('docs/decisions/RF-DATAOPS-001')


def load_tool():
    spec = importlib.util.spec_from_file_location('dataops_project_helper', ROOT/'tools/project.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class DataOpsRegister(unittest.TestCase):
    def setUp(self):
        self.tool = load_tool()
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.original = [
            dict(task_id='LF-T010', title='Existing work', milestone='M01', depends_on=[], blocked_by=[], optional=False, acceptance_ids=['OLD-01']),
            dict(task_id='LF-T048', title='Release', milestone='M08', depends_on=['LF-T010'], blocked_by=[], optional=False, acceptance_ids=['OLD-01']),
            dict(task_id='LF-T057', title='Selected capability', milestone='M09', depends_on=['LF-T010'], blocked_by=[], optional=True, acceptance_ids=['OLD-01']),
        ]
        self.change = dict(schema_version=1, change_id='RF-DATAOPS-001', status_authority='todo.md',
            tasks=[dict(task_id='LF-DX001', title='Data semantics', milestone='DX00', depends_on=['LF-T010'], blocked_by=[], optional=False,
                acceptance_ids=['DX-AT-001'], deliverable='Typed semantics', oracle='Exact identity', implementation_surface=['crates/flow-model/src/'], exit_evidence='qualification/tasks/LF-DX001/<build>/<profile>/receipt.json')],
            acceptance_cases=[dict(acceptance_id='DX-AT-001', oracle='Exact identity')],
            baseline_additions={'LF-T010': {'change_task_ids':['LF-DX001']}},
            required_selected_baseline_tasks=['LF-T057'], required_change_tasks=['LF-DX001'], full_release_gate='LF-T048')
        self.adoption = dict(schema_version=1, change_id='RF-DATAOPS-001', status='ADOPTED_FOR_IMPLEMENTATION')
        self.write('docs/baseline/supporting/work_item_contracts.json', {'tasks':self.original})
        cases = self.root/'docs/baseline/acceptance_tests_FINAL.csv'
        cases.write_text('acceptance_id,oracle\nOLD-01,Retained original\n', encoding='utf-8')
        self.install()

    def write(self, relative, value):
        path=self.root/relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value), encoding='utf-8')

    def install(self):
        self.write(CHANGE/'CHANGE_ADOPTION.json', self.adoption)
        self.write(CHANGE/'registry.json', self.change)

    def rejected(self):
        self.install()
        with self.assertRaises((ValueError, KeyError, TypeError)):
            self.tool.read_tasks(self.root)

    def test_original_contracts_work_without_adoption(self):
        import shutil
        shutil.rmtree(self.root/CHANGE)
        self.assertEqual(self.tool.read_tasks(self.root), self.original)

    def test_additive_merge_keeps_original_dependencies_and_status_authority(self):
        tasks=self.tool.read_tasks(self.root)
        self.assertEqual(len(tasks),4)
        self.assertEqual(tasks[0]['depends_on'],self.original[0]['depends_on'])
        self.assertEqual(tasks[0]['effective_change_additions'],self.change['baseline_additions']['LF-T010'])
        self.assertNotIn('state',tasks[-1])

    def test_inactive_adoption_fails_closed(self):
        self.adoption['status']='PROPOSED'
        self.rejected()

    def test_partial_adoption_is_not_silently_ignored(self):
        (self.root/CHANGE/'CHANGE_ADOPTION.json').unlink()
        with self.assertRaises(OSError): self.tool.read_tasks(self.root)

    def test_duplicate_task_rejected(self):
        self.change['tasks'].append(copy.deepcopy(self.change['tasks'][0]))
        self.rejected()

    def test_unknown_prerequisite_rejected(self):
        self.change['tasks'][0]['depends_on']=['LF-T999']
        self.rejected()

    def test_dependency_cycle_rejected(self):
        self.change['tasks'][0]['depends_on']=['LF-DX001']
        self.rejected()

    def test_missing_acceptance_join_rejected(self):
        self.change['tasks'][0]['acceptance_ids']=['DX-AT-002']
        self.rejected()

    def test_duplicate_acceptance_identity_rejected(self):
        self.change['acceptance_cases']*=2
        self.rejected()

    def test_optional_extension_cannot_silently_reduce_full_release_scope(self):
        self.change['tasks'][0]['optional']=True
        self.rejected()

    def test_missing_required_task_rejected(self):
        self.change['required_change_tasks']=[]
        self.rejected()

    def test_unknown_baseline_addition_rejected(self):
        self.change['baseline_additions']['LF-T999']={}
        self.rejected()

    def test_unknown_selected_baseline_capability_rejected(self):
        self.change['required_selected_baseline_tasks'].append('LF-T999')
        self.rejected()

    def test_release_gate_cannot_be_replaced(self):
        self.change['full_release_gate']='LF-DX001'
        self.rejected()

    def test_selected_baseline_cannot_be_not_selected(self):
        rows={'LF-T057':['LF-T057','','','NOT_SELECTED'], 'LF-DX001':['LF-DX001','','','NOT_STARTED']}
        self.assertIn('DATAOPS_REQUIRED_SCOPE: LF-T057',self.tool.change_progress_errors(self.root,rows))

    def test_release_completion_requires_all_adopted_tasks(self):
        rows={'LF-T048':['LF-T048','','','DONE'], 'LF-T057':['LF-T057','','','DONE'], 'LF-DX001':['LF-DX001','','','IN_PROGRESS']}
        self.assertIn('DATAOPS_RELEASE_INCOMPLETE: LF-DX001',self.tool.change_progress_errors(self.root,rows))
        rows['LF-DX001'][3]='DONE'
        self.assertEqual(self.tool.change_progress_errors(self.root,rows),[])

    def test_extension_task_command_joins_its_acceptance_case(self):
        stdout=io.StringIO()
        with contextlib.redirect_stdout(stdout):
            code=self.tool.main(['--root',str(self.root),'task','LF-DX001','--tests'])
        report=json.loads(stdout.getvalue())
        self.assertEqual(code,0)
        self.assertEqual(report['acceptance_rows'][0]['acceptance_id'],'DX-AT-001')
        self.assertEqual(report['live_status_source'],'todo.md')
        self.assertIn('RF-DATAOPS-001',report['contract_source'])

    def test_original_task_command_exposes_additions_without_replacing_original_case(self):
        stdout=io.StringIO()
        with contextlib.redirect_stdout(stdout):
            code=self.tool.main(['--root',str(self.root),'task','LF-T010','--tests'])
        report=json.loads(stdout.getvalue())
        self.assertEqual(code,0)
        self.assertEqual(report['acceptance_rows'][0]['acceptance_id'],'OLD-01')
        self.assertIn('additional_contract_source',report)
        self.assertIn('docs/baseline/',report['contract_source'])


if __name__=='__main__':
    unittest.main()
