"""SDK role declarations only; these tests do not qualify native activation."""

import copy
import unittest
from pathlib import Path
from unittest.mock import patch

import flow_sdk
from flow_sdk import (
    AssetKey,
    DAG,
    Output,
    TaskContext,
    definition_from_manifest,
    graph_asset,
    task,
)
from flow_sdk.authoring import (
    AuthoringError,
    OutputRef,
    Task,
    TaskRef,
    _active,
    _keyed_expansion_specs,
)


def write_rows(*, context: TaskContext):
    raise AssertionError("declaration must not execute producer")


def process(item=0, other=1):
    raise AssertionError("declaration must not execute template")


rows = task(codec="file", max_bytes=1024)(write_rows)
mapped = task(process)
escaped = []


@graph_asset(key=AssetKey("test", ["bad"]))
def failing_graph():
    graph = _active.get()
    source, template = rows(), mapped()
    graph.keyed_map(template, source, input_names=["item"])
    escaped.extend([source, template])
    return object()


@graph_asset(key=AssetKey("test", ["good"]))
def composed_graph():
    source, template = rows(), mapped()
    return _active.get().keyed_map(template, source, input_names=["item"])


def context():
    return dict(
        module_name=__name__,
        prepared_modules=[__name__],
        environment_id="environment:test",
        implementation_identity="source:test",
        policy_id="policy:test",
        resources={},
    )


def state(graph):
    """Capture every graph field, preserving opaque call/token identity."""
    result = {}
    for name, value in vars(graph).items():
        if name == "_calls":
            result[name] = [(p, t, copy.deepcopy(b)) for p, t, b in value]
        elif name in ("_call_tokens", "_asset_exports", "_declarations"):
            result[name] = dict(value)
        elif name in ("_token", "_budget", "_partition_predecessors"):
            result[name] = value
        else:
            result[name] = copy.deepcopy(value)
    return result


def producer(path, callable_name, bindings=None, **extra):
    return dict(
        path=path,
        module=__name__,
        callable=callable_name,
        bindings=bindings or {},
        assets={},
        scope=dict(name=["local"], account_scope="local", resource_scope="local"),
        **extra,
    )


def specification(template="a_template", source="z_rows", names=None):
    return dict(
        task_path=template,
        producer=dict(task_path=source, output_name="result"),
        input_names=["item"] if names is None else names,
    )


class KeyedMapAuthoringTests(unittest.TestCase):
    def setUp(self):
        self.assertEqual(
            Path(flow_sdk.__file__).resolve().parent,
            Path(__file__).resolve().parents[2] / "python/flow_sdk",
        )
        self.graph = DAG("keyed")
        self.source_task = Task(write_rows, codec="file", max_bytes=1024)
        self.template_task = Task(process)
        with self.graph:
            self.source = self.source_task()
            self.template = self.template_task()

    def rejects(self, template=None, source=None, names=None):
        before = state(self.graph)
        with self.assertRaises(AuthoringError):
            self.graph.keyed_map(
                self.template if template is None else template,
                self.source if source is None else source,
                input_names=["item"] if names is None else names,
            )
        self.assertEqual(state(self.graph), before)

    def test_exact_declaration_and_same_handle_collection(self):
        ordinary = self.graph.definition(context())
        self.assertNotIn("keyed_expansions", ordinary)
        returned = self.graph.keyed_map(
            self.template, self.source, input_names=["other", "item"]
        )
        self.assertIs(returned, self.template)
        self.assertEqual(returned.collect().task_path, self.template.task_path)
        proposal = self.graph.definition(context())
        self.assertEqual(
            proposal.pop("keyed_expansions"),
            dict(
                format_version=1,
                templates=[specification("process", "write_rows", ["item", "other"])],
            ),
        )
        self.assertEqual(proposal["tasks"], ordinary["tasks"])
        self.assertTrue(all(t["mapping_id"] is None for t in proposal["tasks"]))
        self.assertTrue(
            all(t["control_rule"] == "all_success" for t in proposal["tasks"])
        )
        self.assertEqual(
            proposal["edges"],
            [
                dict(
                    from_task="write_rows",
                    to_task="process",
                    kind="CONTROL",
                    output_name=None,
                    input_name=None,
                )
            ],
        )

    def test_single_output_taskref_and_idempotent_existing_control(self):
        self.source >> self.template
        self.graph.keyed_map(
            TaskRef(self.graph, self.template.task_path),
            TaskRef(self.graph, self.source.task_path),
            input_names=["item"],
        )
        self.assertEqual(len(self.graph._edges), 1)
        self.rejects()

    def test_multiple_output_producer_needs_explicit_selection(self):
        declaration = Task(
            write_rows,
            outputs={"rows": Output(codec="file"), "stats": Output()},
            max_bytes=1024,
        )
        with self.graph:
            source = declaration()
        self.rejects(source=source)
        self.graph.keyed_map(self.template, source["rows"], input_names=["item"])
        self.assertEqual(
            self.graph._keyed_expansions[0]["producer"]["output_name"], "rows"
        )

    def test_null_and_wrong_output_handles_are_transactional(self):
        for template, source in ((None, self.source), (self.template, None)):
            before = state(self.graph)
            with self.assertRaises(AuthoringError):
                self.graph.keyed_map(template, source, input_names=["item"])
            self.assertEqual(state(self.graph), before)
        source = OutputRef(self.graph, self.source.task_path, "missing")
        self.rejects(source=source)
        source.output_name = "a/b"
        self.rejects(source=source)

    def test_declarations_sorted_regardless_of_authoring_order(self):
        with self.graph:
            later = self.template_task()
        self.graph.keyed_map(later, self.source, input_names=["other", "item"])
        self.graph.keyed_map(self.template, self.source, input_names=["item"])
        declarations = self.graph.definition(context())["keyed_expansions"]["templates"]
        self.assertEqual(
            [item["task_path"] for item in declarations], ["process", "process_2"]
        )
        self.assertEqual(declarations[1]["input_names"], ["item", "other"])

    def test_key_only_role_does_not_replace_static_bindings(self):
        original_tasks = self.graph.definition(context())["tasks"]
        self.graph.keyed_map(self.template, self.source, input_names=[])
        proposal = self.graph.definition(context())
        self.assertEqual(proposal["tasks"], original_tasks)
        self.assertEqual(
            proposal["keyed_expansions"]["templates"],
            [specification("process", "write_rows", [])],
        )

    def test_invalid_names_and_handle_shapes_are_transactional(self):
        for names in (
            ["item", "missing"],
            ["item", None],
            ["item", "item"],
            ["item", "a/b"],
            "item",
            ["item", object()],
        ):
            with self.subTest(names=names):
                self.rejects(names=names)
        for reference in (
            False,
            1,
            {},
            [],
            "process",
            self.template.collect(),
            self.template.mapped("partition_mapping:sha256:" + "a" * 64),
        ):
            self.rejects(template=reference)
        for reference in (
            False,
            {},
            self.source.collect(),
            self.source.mapped("partition_mapping:sha256:" + "a" * 64),
        ):
            self.rejects(source=reference)
        with self.assertRaises(AuthoringError):
            self.graph.keyed_map(self.template, self.source, input_names=None)
        self.rejects(source=self.template)

    def test_foreign_stale_and_symbolic_handles(self):
        with DAG("foreign"):
            foreign = mapped()
        self.rejects(template=foreign)
        self.rejects(source=foreign)
        self.graph._symbolic_paths.add("forward")
        self.rejects(source=OutputRef._forward(self.graph, "forward", "result"))
        stale = OutputRef(self.graph, "missing")
        self.rejects(template=stale)
        before = state(self.graph)
        with self.assertRaises(AuthoringError), self.graph:
            failing_graph()
        self.assertEqual(state(self.graph), before)
        self.rejects(source=escaped[-2])
        self.rejects(template=escaped[-1])

    def test_invalid_output_contracts_and_bounds(self):
        spec = self.source_task.outputs["result"]
        for attribute, value in (
            ("codec", "unknown"),
            ("codec", "json"),
            ("optional", True),
            ("optional", None),
        ):
            original = getattr(spec, attribute)
            setattr(spec, attribute, value)
            self.rejects()
            setattr(spec, attribute, original)
        for value in (None, 0, True, 2**63):
            self.source_task.max_bytes = value
            self.rejects()
        self.source_task.max_bytes = 1024
        self.template_task.outputs["result"].codec = "bad"
        self.rejects()

    def test_template_trigger_and_binding_restrictions(self):
        self.template_task.trigger_rule = "all_done"
        self.rejects()
        self.template_task.trigger_rule = "all_success"
        with self.graph:
            collected = self.template_task(self.template.collect())
        self.rejects(template=collected)
        binding = self.graph._calls[1][2]["item"]
        binding["value"] = {"tag": "int", "decimal": "bad"}
        self.rejects()

    def test_definition_revalidates_without_mutating_candidates(self):
        self.graph.keyed_map(self.template, self.source, input_names=["item"])
        result = self.graph.definition(context())
        result["keyed_expansions"]["templates"][0]["input_names"].append("bad")
        self.assertEqual(self.graph._keyed_expansions[0]["input_names"], ["item"])
        self.source_task.outputs["result"].optional = True
        before = state(self.graph)
        with self.assertRaises(AuthoringError):
            self.graph.definition(context())
        self.assertEqual(state(self.graph), before)

    def test_edge_budget_failure_and_existing_edge_at_limit(self):
        budget = self.graph._budget
        with patch.object(type(budget), "edges", 0):
            self.rejects()
        self.source >> self.template
        with patch.object(type(budget), "edges", 1):
            self.graph.keyed_map(self.template, self.source, input_names=["item"])
        self.assertEqual(len(self.graph._edges), 1)

    def test_composition_preserves_and_rolls_back_declarations(self):
        with self.graph:
            output = composed_graph()
        declaration = self.graph.definition(context())["keyed_expansions"]
        self.assertEqual(
            declaration["templates"][0]["task_path"], "composed_graph/process"
        )
        self.assertEqual(output.task_path, "composed_graph/process")
        before = state(self.graph)
        with self.assertRaises(AuthoringError), self.graph:
            failing_graph()
        self.assertEqual(state(self.graph), before)

    def test_closed_grammar_and_normalization(self):
        good = dict(format_version=1, templates=[specification()])
        bad = [
            None,
            [],
            True,
            {},
            dict(good, extra=1),
            dict(good, format_version=True),
            dict(good, templates=[]),
            dict(good, templates=[specification(), specification()]),
        ]
        for field in ("task_path", "producer", "input_names"):
            item = specification()
            item[field] = None
            bad.append(dict(format_version=1, templates=[item]))
        bad.append(dict(format_version=1, templates=[dict(specification(), unknown=1)]))
        bad.append(
            dict(
                format_version=1,
                templates=[
                    dict(
                        specification(),
                        producer=dict(
                            task_path="z_rows", output_name="result", unknown=1
                        ),
                    )
                ],
            )
        )
        for value in bad:
            with self.subTest(value=value), self.assertRaises(AuthoringError):
                _keyed_expansion_specs(value)
        value = dict(
            format_version=1,
            templates=[
                specification("z_template", names=["other", "item"]),
                specification(),
            ],
        )
        before = copy.deepcopy(value)
        normalized = _keyed_expansion_specs(value)
        self.assertEqual(value, before)
        self.assertEqual(normalized["templates"][0]["task_path"], "a_template")
        self.assertEqual(normalized["templates"][1]["input_names"], ["item", "other"])

    def test_manifest_parity_with_forward_source(self):
        manifest = dict(
            dag_id="keyed",
            producers=[
                producer("z_rows", "rows"),
                producer("a_template", "mapped"),
            ],
            keyed_expansions=dict(format_version=1, templates=[specification()]),
        )
        lowered = definition_from_manifest(manifest, context())
        graph = DAG("keyed")
        a, z = copy.copy(mapped), copy.copy(rows)
        a.task_id, z.task_id = "a_template", "z_rows"
        with graph:
            template, source = a(), z()
        graph.keyed_map(template, source, input_names=["item"])
        self.assertEqual(lowered, graph.definition(context()))

    def test_manifest_late_bad_batch_installs_nothing(self):
        manifest = dict(
            dag_id="keyed",
            producers=[
                producer("z_rows", "rows"),
                producer("a_template", "mapped"),
                producer("b_template", "mapped"),
            ],
            keyed_expansions=dict(
                format_version=1,
                templates=[
                    specification(),
                    specification("b_template", names=["item", "missing"]),
                ],
            ),
        )
        graphs = []
        original = DAG._prepare_keyed_expansions

        def capture(graph, templates):
            graphs.append((graph, state(graph)))
            return original(graph, templates)

        with patch.object(DAG, "_prepare_keyed_expansions", capture):
            with self.assertRaises(AuthoringError):
                definition_from_manifest(manifest, context())
        self.assertEqual(len(graphs), 1)
        graph, before = graphs[0]
        self.assertEqual(state(graph), before)
        self.assertEqual(graph._keyed_expansions, [])
        self.assertEqual(graph._edges, [])

    def test_manifest_closed_root_and_late_structural_error_before_calls(self):
        manifest = dict(
            dag_id="keyed",
            producers=[
                producer("z_rows", "rows"),
                producer("a_template", "mapped"),
            ],
        )
        cases = [dict(manifest, unknown=True), dict(manifest, keyed_expansions=None)]
        cases.append(
            dict(
                manifest,
                keyed_expansions=dict(
                    format_version=1,
                    templates=[
                        specification(),
                        specification("other", names=["item", None]),
                    ],
                ),
            )
        )
        with patch.object(DAG, "_call", side_effect=AssertionError("early mutation")):
            for candidate in cases:
                with (
                    self.subTest(candidate=candidate),
                    self.assertRaises(AuthoringError),
                ):
                    definition_from_manifest(candidate, context())


if __name__ == "__main__":
    unittest.main()
