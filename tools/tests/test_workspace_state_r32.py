"""The current handoff must not inherit a retired work catalog or invented HEAD."""
import json
from pathlib import Path
import tempfile
import unittest

from workspace_state import render, validate


class R32WorkspaceState(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.path = self.root / '.todo/state.json'
        self.path.parent.mkdir()
        self.catalog = {
            'schema_version': 2, 'record_type': 'STATIC_WORK_ITEM_CONTRACTS',
            'authority': {'id': 'R32-INITIAL-RELEASE'},
            'tasks': [{'task_id': 'R32-M1-01'}],
        }
        (self.root / 'plan.json').write_text(json.dumps(self.catalog))
        (self.root / 'old.json').write_text(json.dumps({'tasks': [{'task_id': 'LF-T030'}]}))
        self.state = {
            'schema_version': 1, 'plan': 'plan.json',
            'authority': 'R32-INITIAL-RELEASE',
            'updated': '2026-11-29T01:00:00-08:00',
            'selected': {'task_id': 'R32-M1-01', 'increment': 'Implement scoped local admission.'},
            'next_action': 'Observe the live source and start the current task.',
            'integrated_source': {'repository': 'rustflow', 'commit': 'a' * 40,
                                  'verification': 'REPORTED_NOT_VERIFIED'},
            'tasks': {'R32-M1-01': {'status': 'NOT_STARTED',
                                  'contract_ref': 'plan.json#R32-M1-01'}},
            'blockers': [], 'holds': [], 'jobs': [],
        }

    def validate(self):
        self.path.write_text(json.dumps(self.state))
        return validate(self.path)

    def test_retired_catalog_cannot_reenter_current_ledger(self):
        self.state['inherited_contracts'] = ['old.json']
        self.state['tasks']['LF-T030'] = {'status': 'IN_PROGRESS',
                                        'contract_ref': 'old.json#LF-T030'}
        with self.assertRaisesRegex(ValueError, 'retired|inherited'):
            self.validate()

    def test_extra_task_cannot_join_through_another_contract(self):
        self.state['tasks']['LF-T030'] = {'status': 'IN_PROGRESS',
                                        'contract_ref': 'old.json#LF-T030'}
        with self.assertRaisesRegex(ValueError, 'outside the current catalog'):
            self.validate()

    def test_authority_and_contract_reference_are_required(self):
        self.state['authority'] = 'OLD-PLAN'
        with self.assertRaisesRegex(ValueError, 'authority'):
            self.validate()
        self.state['authority'] = 'R32-INITIAL-RELEASE'
        del self.state['tasks']['R32-M1-01']['contract_ref']
        with self.assertRaisesRegex(ValueError, 'contract_ref'):
            self.validate()

    def test_render_labels_reported_source_without_claiming_live_verification(self):
        output = render(self.validate())
        self.assertIn('R32-INITIAL-RELEASE', output)
        self.assertIn('Last reported integrated source', output)
        self.assertIn('not verified against the live checkout', output)
        self.assertNotIn('**Integrated source:**', output)

    def test_current_handoff_keeps_history_in_ledger_and_shows_open_exit(self):
        self.state["tasks"]["R32-M1-01"]["remaining"] = "Prove independent local claims."
        job = dict(task_id="R32-M1-01", base="a" * 40, checkout="worktrees/claims",
                   result="evidence/claims.log", owner="coordinator")
        self.state["jobs"] = [
            dict(job, id="old", observed="Historical long report"),
            dict(job, id="live", observed="Live claim verification", active=True),
        ]
        state = self.validate()
        output = render(state)
        self.assertIn("Prove independent local claims.", output)
        self.assertIn("Live claim verification", output)
        self.assertNotIn("Historical long report", output)
        self.assertEqual(len(state["jobs"]), 2)


if __name__ == '__main__':
    unittest.main()
