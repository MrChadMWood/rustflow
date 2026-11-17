"""Atomic declaration controls; execution authority is tested natively elsewhere."""
import copy
import unittest

from flow_sdk import DAG, Output, task
from flow_sdk.authoring import AuthoringError, Task, definition_from_manifest
from test_handler_authoring import bare, context, manifest_producer, state


class BranchAuthoring(unittest.TestCase):
    def test_explicit_closed_contract_and_join(self):
        selector = Task(bare, branch=True)
        join = Task(bare, trigger_rule="none_failed_min_one_success")
        with DAG("branch") as graph:
            selector() >> join()
        definition = graph.definition(context())
        self.assertEqual(definition["tasks"][0]["branch_contract_id"], "contract:sha256:aa5321909f6d1e9aa8d1bfe43c28dadf4583f97d0ffb30ebc839d083618e1af3")
        self.assertEqual(definition["tasks"][1]["control_rule"], "none_failed_min_one_success")

    def test_invalid_decorator_options_do_not_change_graph(self):
        with DAG("branch") as graph:
            before = state(graph)
            for flag in (None, 0, 1, "true", [], {}):
                with self.assertRaises(AuthoringError):
                    task(branch=flag)(bare)
                self.assertEqual(state(graph), before)
            for options in ({"outputs": {}}, {"output_name": "other"}, {"codec": "file", "max_bytes": 10}):
                with self.assertRaises(AuthoringError):
                    Task(bare, branch=True, **options)
                self.assertEqual(state(graph), before)

    def test_mutated_declaration_refuses_before_occurrence_or_edges(self):
        declaration = Task(bare, branch=True)
        with DAG("branch") as graph:
            for flag in (None, 1, "true"):
                before = state(graph)
                declaration.branch = flag
                with self.assertRaises(AuthoringError):
                    declaration()
                self.assertEqual(state(graph), before)
            declaration.branch = True
            self.assertEqual(declaration().task_path, "bare")

    def test_late_yaml_manifest_flag_validation_precedes_graph_calls(self):
        import test_handler_authoring as fixture
        manifest = dict(schema_version=1, dag_id="branch", parameters={}, producers=[
            manifest_producer("first", "producer", branch=True),
            manifest_producer("late", "producer", branch="true"),
        ])
        original = copy.deepcopy(manifest)
        with self.assertRaises(AuthoringError):
            definition_from_manifest(manifest, fixture.context())
        self.assertEqual(manifest, original)


if __name__ == "__main__":
    unittest.main()
