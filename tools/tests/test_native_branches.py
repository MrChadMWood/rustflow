"""Native selector/skip authority; injected candidate capability, never activation."""
import json
import unittest

from test_terminal_handlers import TerminalHandlers
from store_fixtures import database


class NativeBranches(TerminalHandlers):
    def construct_branch(self, selection="'left'", capability=True, data=False):
        self.construct(source="""from pathlib import Path
from flow_sdk import DAG, task
def mark(name):
    with Path(TASK_MARKER).open('a') as stream:
        stream.write(name+'\\n')
@task(branch=True)
def select():
    mark('select')
    return SELECTION
@task
def left():
    mark('left')
    return 1
@task
def right():
    mark('right')
    return 2
@task(trigger_rule='none_failed_min_one_success')
def join(ARGUMENT):
    mark('join')
    return 3
with DAG('branches') as workflow:
    selector = select()
    a, b = left(), right()
    selector >> [a, b]
    j = join(BINDING)
    [a, b] >> j
""".replace("SELECTION", selection).replace("ARGUMENT", "value" if data else "").replace("BINDING", "b" if data else ""))
        if capability:
            self.enable_handlers()
            header = json.loads((self.workspace / "format.json").read_bytes()[5:])
            header["record_contracts"]["required_contracts"]["workflow-direct-path-branches"] = 1
            self.write_handler_header(header)

    def assert_cold(self, outcome):
        before = self.task_marker.read_text()
        inspected = self.run_workflow("inspect", interpreter="/nonexistent")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), outcome)
        replay = self.run_workflow(interpreter="/nonexistent")
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout), outcome)
        self.assertEqual(self.task_marker.read_text(), before)
        self.passed = True

    def test_one_selection_shared_join_and_cold_inspection(self):
        self.construct_branch()
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome["execution"], "SUCCEEDED")
        self.assertEqual(set(outcome["tasks"]), {"select", "left", "join"})
        self.assertEqual(outcome["branch_decisions"]["select"]["skipped"], ["right"])
        self.assert_cold(outcome)

    def test_multiple_selections_run_both_and_join(self):
        self.construct_branch("['left', 'right']")
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome["execution"], "SUCCEEDED")
        self.assertEqual(set(outcome["tasks"]), {"select", "left", "right", "join"})
        self.assertEqual(outcome["branch_decisions"]["select"]["skipped"], [])
        self.assert_cold(outcome)

    def test_explicit_zero_skips_exclusive_descendants(self):
        self.construct_branch("[]")
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome["execution"], "SUCCEEDED")
        self.assertEqual(set(outcome["tasks"]), {"select"})
        self.assertEqual(outcome["branch_decisions"]["select"]["skipped"], ["join", "left", "right"])
        self.assert_cold(outcome)

    def test_required_data_from_skipped_path_blocks_join(self):
        self.construct_branch(data=True)
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome["execution"], "FAILED")
        self.assertEqual(outcome["blocked_tasks"], ["join"])
        self.assertEqual(set(outcome["tasks"]), {"select", "left"})
        self.assert_cold(outcome)

    def assert_invalid(self, selection):
        self.construct_branch(selection)
        result = self.run_workflow()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("INVALID_BRANCH_SELECTION", result.stdout + result.stderr)
        self.assertEqual(self.task_marker.read_text(), "select\n")
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind LIKE 'WORKFLOW_BRANCH%'").fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions").fetchone()[0], 1)
        self.passed = True

    def test_null_is_not_zero_selection(self):
        self.assert_invalid("None")

    def test_late_duplicate_rejects_without_partial_skip(self):
        self.assert_invalid("['left', 'right', 'left']")

    def test_foreign_path_rejects_without_partial_skip(self):
        self.assert_invalid("['left', 'foreign']")

    def test_non_direct_join_rejects_without_partial_skip(self):
        self.assert_invalid("['left', 'join']")

    def test_late_invalid_member_rejects_without_partial_skip(self):
        self.assert_invalid("['left', 3]")

    def test_ordinary_initialization_refuses_branch_capability(self):
        self.construct_branch(capability=False)
        result = self.run_workflow()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("UNSUPPORTED_STORE_CONTRACT", result.stdout + result.stderr)
        self.assertFalse(self.task_marker.exists())
        self.passed = True

    def test_deleted_decision_fact_is_refused_by_cold_inspection(self):
        self.construct_branch()
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        with database(self.workspace / "metadata.sqlite") as connection:
            connection.execute("DELETE FROM facts WHERE kind='WORKFLOW_BRANCH_DECIDED'")
        inspected = self.run_workflow("inspect", interpreter="/nonexistent")
        self.assertNotEqual(inspected.returncode, 0)
        self.assertIn("CORRUPT_STORE", inspected.stdout + inspected.stderr)
        self.passed = True


if __name__ == "__main__":
    # Deliberately explicit selection: inherited handler cases have their own suite.
    suite = unittest.TestSuite(NativeBranches(name) for name in NativeBranches.__dict__ if name.startswith("test_"))
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    raise SystemExit(not result.wasSuccessful())
