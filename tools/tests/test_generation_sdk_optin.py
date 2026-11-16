"""Author controls for portable opt-in only, not native generation execution."""

import copy
import unittest
from unittest.mock import patch

from flow_sdk import DAG, TaskContext, definition_from_manifest, task
from flow_sdk.authoring import AuthoringError, _active, _keyed_expansion_specs

import test_keyed_map_authoring as predecessor


@task(codec="file", max_bytes=1024)
def bridge(values, *, context: TaskContext):
    raise AssertionError("portable declaration must not execute the bridge")


class GenerationSdkOptIn(unittest.TestCase):
    def graph(self, version=1, **kwargs):
        graph = DAG("keyed", keyed_expansions_version=version, **kwargs)
        source = copy.copy(predecessor.rows)
        template = copy.copy(predecessor.mapped)
        source.task_id, template.task_id = "z_rows", "a_template"
        with graph:
            mapped, produced = template(), source()
        graph.keyed_map(mapped, produced, input_names=["item"])
        return graph

    def manifest(self, version):
        return dict(
            dag_id="keyed",
            producers=[
                predecessor.producer("z_rows", "rows"),
                predecessor.producer("a_template", "mapped"),
            ],
            keyed_expansions=dict(
                format_version=version, templates=[predecessor.specification()]
            ),
        )

    def test_default_and_explicit_one_are_equal(self):
        self.assertEqual(DAG("plain").__dict__, DAG("plain", keyed_expansions_version=1).__dict__)
        default = self.graph().definition(predecessor.context())
        explicit = self.graph(1).definition(predecessor.context())
        self.assertEqual(default, explicit)
        self.assertEqual(default["keyed_expansions"]["format_version"], 1)

    def test_explicit_two_changes_only_declaration_version(self):
        first = self.graph(1).definition(predecessor.context())
        second = self.graph(2).definition(predecessor.context())
        expected = copy.deepcopy(first)
        expected["keyed_expansions"]["format_version"] = 2
        self.assertEqual(second, expected)

    def test_no_declaration_is_invented_for_opted_in_empty_graph(self):
        graph = DAG("plain", keyed_expansions_version=2)
        with graph:
            predecessor.mapped()
        self.assertNotIn("keyed_expansions", graph.definition(predecessor.context()))

    def test_constructor_rejects_non_integer_versions_before_mutation(self):
        for value in [True, False, None, 0, 3, -1, 1.0, 2.0, "2", [], {}]:
            with self.subTest(value=value):
                graph = DAG.__new__(DAG)
                with self.assertRaises(AuthoringError):
                    DAG.__init__(graph, "bad", keyed_expansions_version=value)
                self.assertEqual(vars(graph), {})
                self.assertIsNone(_active.get())

    def test_version_argument_is_keyword_only(self):
        with self.assertRaises(TypeError):
            DAG("bad", 2)

    def test_manifest_two_matches_python_and_preserves_input(self):
        manifest = self.manifest(2)
        before = copy.deepcopy(manifest)
        lowered = definition_from_manifest(manifest, predecessor.context())
        self.assertEqual(lowered, self.graph(2).definition(predecessor.context()))
        self.assertEqual(manifest, before)

    def test_manifest_invalid_versions_refuse_before_calls(self):
        for value in [True, False, None, 0, 3, "2", 2.0]:
            manifest = self.manifest(value)
            before = copy.deepcopy(manifest)
            with self.subTest(value=value), patch.object(
                DAG, "_call", side_effect=AssertionError("early graph mutation")
            ), self.assertRaises(AuthoringError):
                definition_from_manifest(manifest, predecessor.context())
            self.assertEqual(manifest, before)

    def test_late_bad_version_two_specification_does_not_mutate_input(self):
        value = dict(format_version=2, templates=[predecessor.specification(), None])
        before = copy.deepcopy(value)
        with self.assertRaises(AuthoringError):
            _keyed_expansion_specs(value)
        self.assertEqual(value, before)

    def test_version_two_map_failure_leaves_entire_graph_state_unchanged(self):
        graph = DAG("transaction", keyed_expansions_version=2)
        with graph:
            source, mapped = predecessor.rows(), predecessor.mapped()
        graph.keyed_map(mapped, source, input_names=["item"])
        before = predecessor.state(graph)
        # A repeated role is rejected only after the earlier valid declaration.
        with self.assertRaises(AuthoringError):
            graph.keyed_map(mapped, source, input_names=["item"])
        self.assertEqual(predecessor.state(graph), before)

    def test_dependent_bridge_is_only_a_portable_proposal(self):
        graph = DAG("dependent", keyed_expansions_version=2)
        with graph:
            source = predecessor.rows()
            first = predecessor.mapped()
            graph.keyed_map(first, source, input_names=["item"])
            next_source = bridge(first.collect())
            second = predecessor.mapped()
            graph.keyed_map(second, next_source, input_names=["item"])
        context = dict(predecessor.context(), prepared_modules=[predecessor.__name__, __name__])
        definition = graph.definition(context)
        declared = definition["keyed_expansions"]
        self.assertEqual(declared["format_version"], 2)
        self.assertEqual(len(declared["templates"]), 2)
        self.assertEqual(
            {item["producer"]["task_path"] for item in declared["templates"]},
            {source.task_path, next_source.task_path},
        )
        bridge_task = next(item for item in definition["tasks"] if item["path"] == next_source.task_path)
        self.assertEqual(bridge_task["bindings"]["values"]["kind"], "collection")


if __name__ == "__main__":
    unittest.main()
