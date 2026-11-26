"""Isolated declaration tests; no native execution or materialization claims."""

import copy
import unittest
from pathlib import Path

import flow_sdk
from flow_sdk import (
    AssetKey,
    CollectionRef,
    DAG,
    Output,
    TaskGroup,
    definition_from_manifest,
    graph_asset,
    graph_multi_asset,
    task,
)
from flow_sdk.authoring import AuthoringError, OutputRef, TaskRef


@task
def scalar():
    return None


@task(outputs={"left": Output(), "right": Output(optional=True)})
def named():
    return {"left": None}


@task(outputs={"output_names": Output(), "alpha": Output()})
def colliding_port():
    return {"output_names": None, "alpha": None}


@task
def consume(rows, late=0):
    return rows


@graph_multi_asset(
    assets={
        "first": AssetKey("test", ["first"]),
        "second": AssetKey("test", ["second"]),
    }
)
def exported():
    ports = named()
    return {"second": ports["right"], "first": ports["left"]}


@graph_asset(key=AssetKey("test", ["single_export"]))
def single_export():
    return named()["left"]


@graph_asset(key=AssetKey("test", ["collector"]))
def collector_graph(rows):
    return consume(rows)


escaped = []


@graph_asset(key=AssetKey("test", ["invalid"]))
def invalid_export():
    output = scalar()
    escaped.append(output.collect())
    return escaped[-1]


@graph_asset(key=AssetKey("test", ["invalid_late"]))
def invalid_late(rows):
    consume(rows)
    return consume(rows, object())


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
    return (
        [
            (path, declaration, copy.deepcopy(bindings))
            for path, declaration, bindings in graph._calls
        ],
        copy.deepcopy(graph._edges),
        set(graph._paths),
        dict(graph._occurrences),
        dict(graph._output_names),
        dict(graph._call_tokens),
        graph._group,
        set(graph._groups),
        dict(graph._asset_exports),
    )


def producer(path, callable_name, bindings=None):
    return dict(
        path=path,
        module=__name__,
        callable=callable_name,
        bindings=bindings or {},
        assets={},
        scope=dict(name=["local"], account_scope="local", resource_scope="local"),
    )


class CollectionAuthoringTests(unittest.TestCase):
    def test_single_graph_asset_exposes_terminal_task_ports(self):
        with DAG("single_export") as graph:
            ref = single_export()
            before = state(graph)
            self.assertIsInstance(ref, OutputRef)
            self.assertEqual(ref.output_name, "left")
            self.assertEqual(ref.output_names, ("left", "right"))
            right = ref["right"]
            self.assertEqual(state(graph), before)
            consume(right)
        binding = graph.definition(context())["tasks"][-1]["bindings"]["rows"]
        self.assertEqual(binding["task_path"], ref.task_path)
        self.assertEqual(binding["output_name"], "right")

    def test_output_names_are_selectable_and_do_not_mutate_graph(self):
        with DAG("ports") as graph:
            single = scalar()
            ports = named()
            exports = exported()
            before = state(graph)
            self.assertEqual(single.output_names, ("result",))
            self.assertEqual(ports.output_names, ("left", "right"))
            self.assertEqual(ports["right"].collect().output_names, ("right",))
            self.assertEqual(exports.output_names, ("second", "first"))
            for name in exports.output_names:
                exports[name]
            self.assertEqual(state(graph), before)
            consume(ports["right"])
        self.assertEqual(graph.definition(context())["tasks"][-1]["bindings"]["rows"]["output_name"], "right")

    def test_output_names_attribute_does_not_hide_matching_port(self):
        with DAG("colliding_port"):
            ports = colliding_port()
            self.assertEqual(ports.output_names, ("alpha", "output_names"))
            self.assertEqual(ports["output_names"].output_name, "output_names")

    def test_output_names_reject_escaped_rolled_back_reference(self):
        escaped.clear()
        with DAG("rollback") as graph:
            with self.assertRaises(AuthoringError):
                invalid_export()
            before = state(graph)
            with self.assertRaises(AuthoringError):
                _ = escaped[-1].output_names
            self.assertEqual(state(graph), before)
            self.assertEqual(scalar().task_path, "scalar")

    def test_import_is_isolated_and_public(self):
        self.assertEqual(
            Path(flow_sdk.__file__).resolve().parent,
            Path(__file__).resolve().parents[2] / "python/flow_sdk",
        )
        self.assertIn("CollectionRef", flow_sdk.__all__)

    def test_binding_edge_and_scalar_selection_remain_distinct(self):
        with DAG("collection") as graph:
            source = scalar()
            selection = source.collect()
            self.assertIsInstance(selection, CollectionRef)
            self.assertNotIsInstance(selection, OutputRef)
            consume(selection)
            consume(source)
        definition = graph.definition(context())
        self.assertEqual(
            definition["tasks"][1]["bindings"]["rows"],
            dict(kind="collection", task_path="scalar", output_name="result"),
        )
        self.assertEqual(
            definition["tasks"][2]["bindings"]["rows"],
            dict(kind="output", task_path="scalar", output_name="result"),
        )
        self.assertEqual(
            definition["edges"][0],
            dict(
                from_task="scalar",
                to_task="consume",
                kind="DATA",
                output_name="result",
                input_name="rows",
            ),
        )
        self.assertEqual(definition["edges"][1]["to_task"], "consume_2")

    def test_named_ports_and_static_groups(self):
        with DAG("groups") as graph:
            with TaskGroup("batch"):
                source = named()
                self.assertIs(type(source), TaskRef)
                self.assertFalse(hasattr(source, "collect"))
                selection = source["right"].collect()
                self.assertIs(selection["right"], selection)
                with self.assertRaises(AuthoringError):
                    selection["left"]
                consume(selection)
        self.assertEqual(
            graph.definition(context())["tasks"][1]["bindings"]["rows"],
            dict(kind="collection", task_path="batch/named", output_name="right"),
        )

    def test_composition_export_and_collection_input(self):
        with DAG("composition") as graph:
            ports = exported()
            collector_graph(ports["second"].collect())
        definition = graph.definition(context())
        self.assertEqual(
            definition["tasks"][1]["bindings"]["rows"],
            dict(kind="collection", task_path="exported/named", output_name="right"),
        )
        self.assertEqual(
            definition["edges"][0],
            dict(
                from_task="exported/named",
                to_task="collector_graph/consume",
                kind="DATA",
                output_name="right",
                input_name="rows",
            ),
        )

    def test_forward_export_binding_and_edge_resolve_together(self):
        manifest = dict(
            dag_id="forward",
            producers=[
                producer(
                    "a_consumer",
                    "consume",
                    {
                        "rows": dict(
                            kind="collection",
                            task_path="z_export",
                            output_name="second",
                        )
                    },
                ),
                producer("z_export", "exported"),
            ],
        )
        manifest["producers"][1]["assets"] = {
            "first": AssetKey("test", ["first"]).as_dict(),
            "second": AssetKey("test", ["second"]).as_dict(),
        }
        definition = definition_from_manifest(manifest, context())
        self.assertEqual(
            definition["tasks"][0]["bindings"]["rows"],
            dict(kind="collection", task_path="z_export/named", output_name="right"),
        )
        self.assertEqual(definition["edges"][0]["from_task"], "z_export/named")
        self.assertEqual(definition["edges"][0]["output_name"], "right")

    def test_manifest_roundtrip_preserves_collection_and_scalar(self):
        with DAG("roundtrip") as graph:
            source = scalar()
            consume(source.collect(), source)
        definition = graph.definition(context())
        manifest = dict(
            dag_id="roundtrip",
            producers=[
                producer("consume", "consume", definition["tasks"][1]["bindings"]),
                producer("scalar", "scalar"),
            ],
        )
        loaded = definition_from_manifest(manifest, context())
        self.assertEqual(
            loaded["tasks"][0]["bindings"], definition["tasks"][1]["bindings"]
        )
        self.assertEqual(loaded["edges"], definition["edges"])

    def test_late_invalid_arguments_leave_all_graph_state_unchanged(self):
        with DAG("transaction") as graph:
            selection = scalar().collect()
            for invalid in (
                object(),
                [selection],
                {"nested": selection},
                TaskRef(graph, "scalar"),
            ):
                before = state(graph)
                with self.assertRaises(AuthoringError):
                    consume(selection, invalid)
                self.assertEqual(state(graph), before)
            result = consume(selection)
            self.assertEqual(result.task_path, "consume")

    def test_foreign_selection_rejected_before_commit(self):
        with DAG("foreign"):
            foreign = scalar().collect()
        with DAG("local") as graph:
            local = scalar().collect()
            before = state(graph)
            with self.assertRaises(AuthoringError):
                consume(local, foreign)
            self.assertEqual(state(graph), before)

    def test_composition_late_rejection_rolls_back_internal_collection_calls(self):
        with DAG("late_composition") as graph:
            selection = scalar().collect()
            before = state(graph)
            with self.assertRaises(AuthoringError):
                invalid_late(selection)
            self.assertEqual(state(graph), before)
            self.assertEqual(consume(selection).task_path, "consume")

    def test_rolled_back_export_does_not_create_live_collection_handle(self):
        with DAG("stale") as graph:
            before = state(graph)
            with self.assertRaises(AuthoringError):
                invalid_export()
            self.assertEqual(state(graph), before)
            stale = escaped[-1]
            with TaskGroup("invalid_export"):
                replacement = scalar().collect()
            self.assertEqual(stale.task_path, replacement.task_path)
            before = state(graph)
            with self.assertRaises(AuthoringError):
                consume(replacement, stale)
            self.assertEqual(state(graph), before)
            with self.assertRaises(AuthoringError):
                stale.output("result")

    def test_mapping_nested_and_primitive_selection_refusals(self):
        mapping = "partition_mapping:sha256:" + "a" * 64
        with DAG("refusals") as graph:
            output = scalar()
            selection = output.collect()
            before = state(graph)
            for operation in (
                lambda: output.mapped(mapping).collect(),
                lambda: selection.mapped(mapping),
                lambda: selection.collect(),
                lambda: CollectionRef(selection),
                lambda: CollectionRef(None),
                lambda: CollectionRef({"kind": "collection"}),
            ):
                with self.assertRaises(AuthoringError):
                    operation()
                self.assertEqual(state(graph), before)
            self.assertIsNone(output.mapping_relation_id)
            mapped = output.mapped(mapping)
            consume(mapped["result"])
        self.assertEqual(
            graph.definition(context())["tasks"][1]["bindings"]["rows"],
            dict(
                kind="output",
                task_path="scalar",
                output_name="result",
                mapping_relation_id=mapping,
            ),
        )

    def test_manifest_collection_fields_are_closed(self):
        binding = dict(kind="collection", task_path="z_source", output_name="result")
        for field, value in (
            ("mapping_relation_id", "partition_mapping:sha256:" + "a" * 64),
            ("extra", None),
        ):
            manifest = dict(
                dag_id="closed",
                producers=[
                    producer(
                        "a_consumer",
                        "consume",
                        {"rows": dict(binding, **{field: value})},
                    ),
                    producer("z_source", "scalar"),
                ],
            )
            with self.assertRaises(AuthoringError):
                definition_from_manifest(manifest, context())

    def test_manifest_primitive_and_nested_collection_selections_refuse(self):
        for binding in (
            None,
            4,
            [],
            [dict(kind="collection")],
            dict(kind="collection", task_path="z_source", output_name=None),
            dict(kind="collection", task_path=["z_source"], output_name="result"),
            dict(
                kind="collection",
                task_path="z_source",
                output_name={"nested": "result"},
            ),
        ):
            manifest = dict(
                dag_id="malformed",
                producers=[
                    producer("a_consumer", "consume", {"rows": binding}),
                    producer("z_source", "scalar"),
                ],
            )
            with self.assertRaises(AuthoringError):
                definition_from_manifest(manifest, context())


if __name__ == "__main__":
    unittest.main(verbosity=2)
