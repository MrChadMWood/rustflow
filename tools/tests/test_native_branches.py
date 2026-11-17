"""Native selector/skip authority; injected candidate capability, never activation."""
import json
import hashlib
import os
import subprocess
import sys
import unittest

from test_terminal_handlers import TerminalHandlers
from store_fixtures import database
from test_asset_authoring import AssetAuthoring
from test_source_cli import SourceCli


class NativeBranches(TerminalHandlers):
    def construct_branch(self, selection="'left'", capability=True, data=False, transform=lambda source: source):
        self.construct(source=transform("""from pathlib import Path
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
""".replace("SELECTION", selection).replace("ARGUMENT", "value" if data else "").replace("BINDING", "b" if data else "")))
        if capability:
            self.enable_branches()

    def enable_branches(self):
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

    def recovery_window(self, mode):
        self.construct_branch()
        self.declare_invocation_policy(recovery=True)
        self.enable_keyed_capabilities(invocation_budget=True, invocation_execution=True, invocation_recovery=True)
        process, observed = self.paused(mode)
        expected = "WORKFLOW_FIRST_TASK_COMMITTED" if mode == "after-first-task" else "WORKFLOW_BRANCH_DECISION_COMMITTED"
        self.assertEqual(observed["state"], expected)
        with database(self.workspace / "metadata.sqlite") as connection:
            completion = connection.execute("SELECT body FROM task_completions").fetchone()[0]
            initial = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()[0])
            decisions = connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_BRANCH_DECIDED'").fetchone()[0]
            self.assertEqual(decisions, int(mode == "after-branch-decision"))
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions").fetchone()[0], 1)
        process.kill()
        process.communicate(timeout=5)
        result = self.run_workflow("recover-execution")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome["execution"], "SUCCEEDED")
        self.assertEqual(outcome["run"]["record_id"], initial["records"]["run"]["record_id"])
        self.assertEqual(outcome["execution_segment"]["segment_index"], "2")
        self.assertEqual(self.task_marker.read_text(), "select\nleft\njoin\n")
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT body FROM task_completions ORDER BY committed_sequence LIMIT 1").fetchone()[0], completion)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_BRANCH_DECIDED'").fetchone()[0], 1)
        self.assert_cold(outcome)

    def test_restart_between_selector_completion_and_decision(self):
        self.recovery_window("after-first-task")

    def test_restart_between_decision_and_dispatch(self):
        self.recovery_window("after-branch-decision")

    @unittest.skipUnless(os.environ.get("RUSTFLOW_BRANCH_STORE_TEST_BINARY"), "explicit source-bound native control binary required")
    def test_native_late_resource_and_sql_failure_rollback(self):
        self.construct_branch()
        self.declare_invocation_policy(recovery=True)
        self.enable_keyed_capabilities(invocation_budget=True, invocation_execution=True, invocation_recovery=True)
        process, observed = self.paused("after-first-task")
        self.assertEqual(observed["state"], "WORKFLOW_FIRST_TASK_COMMITTED")
        process.kill()
        process.communicate(timeout=5)
        fixture = self.root / "branch-native-control.json"
        fixture.write_text(json.dumps({"workspace": str(self.workspace), "profile": str(self.profile), "command": self.command}))
        result = subprocess.run([
            os.environ["RUSTFLOW_BRANCH_STORE_TEST_BINARY"], "--exact",
            "workspace::workflow_branches::controls::native_preparation_short_budget_and_late_sql_failure_roll_back_every_table",
            "--ignored", "--nocapture",
        ], env=dict(os.environ, RUSTFLOW_BRANCH_TEST_FIXTURE=str(fixture)), capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("SHORT_RESOURCE_AND_LATE_SQL_ROLLBACK=PASS", result.stdout)
        self.assertEqual(self.task_marker.read_text(), "select\n")
        self.observations.append(dict(case=self.id(), scope="NATIVE_BRANCH_TRANSACTION_CONTROL", stdout=result.stdout, stderr=result.stderr))
        self.passed = True

    def yaml_journey(self, selection, expected):
        self.enable_handlers()
        header = json.loads((self.workspace / "format.json").read_bytes()[5:])
        header["record_contracts"]["required_contracts"]["workflow-direct-path-branches"] = 1
        self.write_handler_header(header)
        manifest, modules = AssetAuthoring.prepare_yaml(self, """schema_version: 1
dag_id: branches
producers:
  select:
    callable: tasks.select
    branch: true
  left:
    callable: tasks.left
    after: [select]
  right:
    callable: tasks.right
    after: [select]
  join:
    callable: tasks.join
    trigger_rule: none_failed_min_one_success
    after: [left, right]
""", {"tasks": """from flow_sdk import task
@task
def select(): return SELECTION
@task
def left(): return 1
@task
def right(): return 2
@task
def join(): return 3
""".replace("SELECTION", selection)})
        manifest.unlink()
        for path in modules:
            path.unlink()
        result = subprocess.run(SourceCli.argv(self) + ["--prepared-project"], capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        envelope = json.loads(result.stdout)
        outcome = envelope["data"]["workflow"]
        self.assertEqual(outcome["execution"], "SUCCEEDED")
        self.assertEqual(set(outcome["tasks"]), expected)
        self.source.unlink()
        cold = subprocess.run(SourceCli.argv(self, operation="inspect"), env={"PATH": "/nonexistent", "HOME": str(self.root)}, capture_output=True, text=True, timeout=20)
        self.assertEqual(cold.returncode, 0, cold.stdout + cold.stderr)
        self.assertEqual(json.loads(cold.stdout)["data"], envelope["data"])
        self.passed = True

    @unittest.skipUnless(os.environ.get("RUSTFLOW_BRANCH_STORE_TEST_BINARY"), "explicit source-bound native control binary required")
    def test_composed_raw_owned_inventory_readiness_and_generic_admission(self):
        self.construct_branch()
        self.declare_invocation_policy(recovery=True)
        self.enable_keyed_capabilities(invocation_budget=True, invocation_execution=True, invocation_recovery=True)
        process, observed = self.paused("after-first-task")
        self.assertEqual(observed["state"], "WORKFLOW_FIRST_TASK_COMMITTED")
        process.kill()
        process.communicate(timeout=5)
        fixture = self.root / "branch-integration-control.json"
        fixture.write_text(json.dumps({"workspace": str(self.workspace), "profile": str(self.profile), "command": self.command}))
        result = subprocess.run([
            os.environ["RUSTFLOW_BRANCH_STORE_TEST_BINARY"], "--exact",
            "workspace::workflow_branches::integration_tests::native_raw_owned_inventory_and_skip_admission_contradictions",
            "--ignored", "--nocapture",
        ], env=dict(os.environ, RUSTFLOW_BRANCH_TEST_FIXTURE=str(fixture)), capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("RAW_OWNED_INVENTORY_HISTORY_READY_FINAL_GENERIC_ADMISSION=PASS", result.stdout)
        self.assertEqual(self.task_marker.read_text(), "select\n")
        self.observations.append(dict(case=self.id(), stdout=result.stdout, stderr=result.stderr))
        self.passed = True

    def test_independent_branch_fact_projection_and_orphan_controls(self):
        for damage in (
            "DELETE FROM intents WHERE operation='decide_workflow_branch'",
            "DELETE FROM facts WHERE kind='WORKFLOW_BRANCH_TASK_SKIPPED'",
            "DELETE FROM facts WHERE kind='WORKFLOW_BRANCH_DECIDED'; DELETE FROM intents WHERE operation='decide_workflow_branch'",
            "INSERT INTO facts SELECT (SELECT max(sequence)+1 FROM facts),incarnation,owner_generation,entity_id,kind,canonical_body,body_digest,causal_sequence,wall_utc FROM facts WHERE kind='WORKFLOW_BRANCH_DECIDED'",
            "INSERT INTO facts SELECT (SELECT max(sequence)+1 FROM facts),incarnation,owner_generation,entity_id,kind,canonical_body,body_digest,causal_sequence,wall_utc FROM facts WHERE kind='WORKFLOW_BRANCH_TASK_SKIPPED'",
            "DELETE FROM task_completions WHERE command_id=(SELECT entity_id FROM facts WHERE kind='TASK_COMPLETED' ORDER BY sequence LIMIT 1)",
            "INSERT INTO facts SELECT (SELECT max(sequence)+1 FROM facts),incarnation,owner_generation,(SELECT entity_id FROM facts WHERE kind='WORKFLOW_BRANCH_TASK_SKIPPED'),kind,canonical_body,body_digest,causal_sequence,wall_utc FROM facts WHERE kind='TASK_ADMITTED' LIMIT 1",
            "INSERT INTO facts SELECT (SELECT max(sequence)+1 FROM facts),incarnation,owner_generation,(SELECT entity_id FROM facts WHERE kind='WORKFLOW_BRANCH_TASK_SKIPPED'),kind,canonical_body,body_digest,causal_sequence,wall_utc FROM facts WHERE kind='TASK_COMPLETED' LIMIT 1",
        ):
            with self.subTest(damage=damage):
                self.setUp()
                self.construct_branch()
                result = self.run_workflow()
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                with database(self.workspace / "metadata.sqlite") as connection:
                    connection.executescript(damage)
                inspected = self.run_workflow("inspect", interpreter="/nonexistent")
                self.assertNotEqual(inspected.returncode, 0)
                self.assertIn("CORRUPT_STORE", inspected.stdout + inspected.stderr)
                self.passed = True

    def test_partial_target_cannot_reinterpret_selector_scope(self):
        self.construct_branch()
        self.command["arguments"]["targets"] = [{"task_path": "left", "output_name": None}]
        self.workflow_input.write_text(json.dumps({"command": self.command, "interpreter": sys.executable}))
        result = self.run_workflow()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("UNSUPPORTED_BRANCH_SELECTION_SCOPE", result.stdout + result.stderr)
        self.assertEqual(self.task_marker.read_text(), "select\n")
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind LIKE 'WORKFLOW_BRANCH%'").fetchone()[0], 0)
        self.passed = True

    def test_independent_selectors_cannot_claim_same_skip(self):
        self.construct(source="""from flow_sdk import DAG, task
@task(branch=True)
def first(): return []
@task(branch=True)
def second(): return []
@task
def child(): raise AssertionError('excluded')
with DAG('collision') as workflow:
    [first(), second()] >> child()
""")
        self.enable_branches()
        result = self.run_workflow()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("INTENT_COLLISION", result.stdout + result.stderr)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions").fetchone()[0], 2)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_BRANCH_TASK_SKIPPED'").fetchone()[0], 1)
        self.passed = True

    def test_keyed_expansion_composition_is_explicitly_unsupported(self):
        from test_declared_expansion import DeclaredExpansion

        DeclaredExpansion.enable_declared(self)
        self.construct(source="""from flow_sdk import DAG, task, TaskContext
@task(branch=True)
def select(): return 'rows'
@task(codec='file', max_bytes=4096)
def rows(*, context: TaskContext): raise AssertionError('unsupported graph')
@task
def child(item): raise AssertionError('unsupported graph')
with DAG('mapped_branch') as workflow:
    selector, producer, template = select(), rows(), child(None)
    selector >> producer
    workflow.keyed_map(template, producer, input_names=['item'])
""")
        self.enable_branches()
        result = self.run_workflow()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("UNSUPPORTED_BRANCH_CONTRACT", result.stdout + result.stderr)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions").fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM workflows").fetchone()[0], 0)
        self.passed = True

    def test_quiescent_unknown_selector_is_not_an_empty_decision(self):
        self.construct(source="""from pathlib import Path
from flow_sdk import DAG, task
@task(branch=True)
def a_select():
    Path(TASK_MARKER).write_text('once')
    return 'z_child'
@task(trigger_rule='all_done')
def z_child(): raise AssertionError('uncertain selector')
with DAG('unknown_branch') as workflow:
    a_select() >> z_child()
""")
        self.enable_branches()
        self.declare_invocation_policy(recovery=True)
        self.enable_keyed_capabilities(family=True, recovery=True, invocation_budget=True,
                                      invocation_execution=True, invocation_recovery=True,
                                      closed_finalization=True, task_unknown=True)
        process, observed = self.paused('admission-after-durable-exit')
        self.assertEqual(observed['state'], 'PROCESS_EXIT_COMMITTED_BEFORE_TASK_COMPLETION')
        process.kill()
        process.communicate(timeout=5)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': '/nonexistent', 'task_path': 'a_select'}))
        reconciled = self.run_workflow('reconcile-task-unknown')
        self.assertEqual(reconciled.returncode, 0, reconciled.stderr)
        unknown = json.loads(reconciled.stdout)
        self.assertEqual(unknown['state'], 'UNKNOWN')
        self.assertEqual(unknown['reservation'], 'HELD')
        inspected = self.run_workflow('inspect-task-unknown')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), unknown)
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = self.catalog_image(connection)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind LIKE 'WORKFLOW_BRANCH%'").fetchone()[0], 0)
        self.workflow_input.write_text(json.dumps({'command': self.command, 'interpreter': sys.executable}))
        for mode in ('recover-execution', 'recover-finalization'):
            refused = self.run_workflow(mode)
            self.assertNotEqual(refused.returncode, 0)
            self.assertIn('RESOURCE_BUSY', refused.stderr)
            with database(self.workspace / 'metadata.sqlite') as connection:
                self.assertEqual(self.catalog_image(connection), before)
        self.assertEqual(self.task_marker.read_text(), 'once')
        self.passed = True

    def test_yaml_one_selection_native_and_cold(self):
        self.yaml_journey("'left'", {"select", "left", "join"})

    def test_yaml_multiple_selection_native_and_cold(self):
        self.yaml_journey("['left', 'right']", {"select", "left", "right", "join"})

    def test_yaml_empty_selection_native_and_cold(self):
        self.yaml_journey("[]", {"select"})

    def test_optional_absence_is_not_null_or_empty(self):
        self.construct_branch("ABSENT", transform=lambda source: source.replace("DAG, task", "DAG, task, ABSENT").replace("branch=True", "branch=True, optional=True"))
        result = self.run_workflow()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("BRANCH_OUTPUT_ABSENT", result.stdout + result.stderr)
        self.assertEqual(self.task_marker.read_text(), "select\n")
        self.passed = True

    def test_selected_failure_is_not_hidden_by_successful_handler(self):
        self.construct_branch(transform=lambda source: source.replace("return 1", "raise ValueError('production')").replace("none_failed_min_one_success", "all_done"))
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome["execution"], "FAILED")
        self.assertEqual(outcome["tasks"]["join"]["execution"], "SUCCEEDED")
        self.assert_cold(outcome)

    def test_failed_other_parent_cannot_bypass_invalid_undecided_selector_at_finish(self):
        self.construct(source="""from flow_sdk import DAG, task
@task
def a_failed(): raise ValueError('production')
@task(branch=True)
def z_selector(): return None
@task
def child(): raise AssertionError('must not launch')
with DAG('invalid_decision') as workflow:
    [a_failed(), z_selector()] >> child()
""")
        self.enable_branches()
        result = self.run_workflow("finish-after-two-tasks")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("INVALID_BRANCH_SELECTION", result.stdout + result.stderr)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM task_completions").fetchone()[0], 2)
            self.assertIsNone(connection.execute("SELECT terminal_sequence FROM workflows").fetchone()[0])
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind LIKE 'WORKFLOW_BRANCH%'").fetchone()[0], 0)
        self.passed = True

    def test_canceled_selected_path_remains_canceled_and_join_is_not_success(self):
        self.construct_branch()
        self.workflow_input.write_text(json.dumps({"command": self.command, "interpreter": sys.executable, "task_path": "left"}))
        result = self.run_workflow("cancel-finish")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome["execution"], "FAILED")
        self.assertEqual(set(outcome["canceled_tasks"]), {"left"})
        self.assertEqual(outcome["branch_decisions"]["select"]["skipped"], ["right"])
        self.assertEqual(outcome["blocked_tasks"], ["join"])
        self.assert_cold(outcome)

    def test_canceled_selector_does_not_become_a_successful_empty_decision(self):
        self.construct_branch()
        self.workflow_input.write_text(json.dumps({"command": self.command, "interpreter": sys.executable, "task_path": "select"}))
        result = self.run_workflow("cancel-finish")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome["execution"], "FAILED")
        self.assertEqual(outcome["branch_decisions"], {})
        self.assertEqual(set(outcome["canceled_tasks"]), {"select"})
        self.assertEqual(outcome["tasks"], {})
        self.assertFalse(self.task_marker.exists())
        inspected = self.run_workflow("inspect", interpreter="/nonexistent")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), outcome)
        self.passed = True

    def test_nested_selector_preserves_shared_outer_join(self):
        self.construct(source="""from flow_sdk import DAG, task
@task(branch=True)
def outer(): return ['inner', 'other']
@task(branch=True)
def inner(): return 'yes'
@task
def yes(): return 1
@task
def no(): raise AssertionError('excluded')
@task
def other(): return 2
@task(trigger_rule='none_failed_min_one_success')
def joined(): return 3
with DAG('nested') as workflow:
    a, b, c, d, e, f = outer(), inner(), yes(), no(), other(), joined()
    a >> [b, e]
    b >> [c, d]
    [c, d, e] >> f
""")
        self.enable_branches()
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome["execution"], "SUCCEEDED")
        self.assertEqual(set(outcome["tasks"]), {"outer", "inner", "yes", "other", "joined"})
        self.assertEqual(outcome["branch_decisions"]["inner"]["skipped"], ["no"])
        inspected = self.run_workflow("inspect", interpreter="/nonexistent")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), outcome)
        self.passed = True

    def test_forged_matching_decision_copies_fail_native_provenance(self):
        self.construct_branch()
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        with database(self.workspace / "metadata.sqlite") as connection:
            sequence, original = connection.execute("SELECT sequence,canonical_body FROM facts WHERE kind='WORKFLOW_BRANCH_DECIDED'").fetchone()
        body = json.loads(original)
        for field, value in {"selected": ["right"], "completion_sequence": "1", "result_id": "result:sha256:" + "0" * 64, "run_id": "run:r128:" + "0" * 32}.items():
            with self.subTest(field=field):
                forged = dict(body, **{field: value})
                raw = json.dumps(forged, sort_keys=True, separators=(",", ":")).encode()
                digest = "sha256:" + hashlib.sha256(raw).hexdigest()
                with database(self.workspace / "metadata.sqlite") as connection:
                    connection.execute("UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?", (raw, digest, sequence))
                    connection.execute("UPDATE intents SET receipt_body=?,receipt_digest=? WHERE intent_id=?", (raw, digest, body["intent_id"]))
                inspected = self.run_workflow("inspect", interpreter="/nonexistent")
                self.assertNotEqual(inspected.returncode, 0)
                self.assertIn("CORRUPT_STORE", inspected.stdout + inspected.stderr)
        self.passed = True

    def test_deleted_skip_projection_refuses_cold_inspection(self):
        self.construct_branch()
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        with database(self.workspace / "metadata.sqlite") as connection:
            connection.execute("DELETE FROM intents WHERE operation='skip_workflow_branch_task'")
        inspected = self.run_workflow("inspect", interpreter="/nonexistent")
        self.assertNotEqual(inspected.returncode, 0)
        self.assertIn("CORRUPT_STORE", inspected.stdout + inspected.stderr)
        self.passed = True

    @unittest.skipUnless(os.environ.get("RUSTFLOW_BRANCH_PREDECESSOR"), "explicit pre-branch reader required")
    def test_predecessor_accepts_base_store_then_refuses_branch_semantics(self):
        # Isolate the branch fence on this fresh empty legacy fixture; the later
        # blueprint default has a separate actual-reader compatibility control.
        header = json.loads((self.workspace / "format.json").read_bytes()[5:])
        header["record_contracts"]["required_contracts"].pop("blueprint-provenance", None)
        self.write_handler_header(header)
        reader = os.environ["RUSTFLOW_BRANCH_PREDECESSOR"]
        argv = [reader, "inspect", "--workspace", str(self.workspace), "--profile", str(self.profile), "--candidate-profile", "--json"]
        before = subprocess.run(argv, capture_output=True, text=True, timeout=20)
        self.assertEqual(before.returncode, 0, before.stdout + before.stderr)
        self.enable_branches()
        refused = subprocess.run(argv, capture_output=True, text=True, timeout=20)
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("UNSUPPORTED_STORE_CONTRACT", refused.stdout + refused.stderr)
        with open(reader, "rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        self.observations.append(dict(case=self.id(), reader=reader, sha256=digest, before=before.stdout, refused=refused.stdout))
        self.passed = True


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(NativeBranches(name) for name in sorted(NativeBranches.__dict__) if name.startswith("test_"))


if __name__ == "__main__":
    # Deliberately explicit selection: inherited handler cases have their own suite.
    suite = load_tests(None, None, None)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    raise SystemExit(not result.wasSuccessful())
