"""Candidate SDK predecessor declarations; native admission remains closed."""

import copy
from pathlib import Path
import sys
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "python"))
from flow_sdk import DAG, PredecessorGroup, task  # noqa: E402
from flow_sdk import authoring as sdk  # noqa: E402
from test_authoring_budget import context  # noqa: E402
import test_declaration_atomicity as atomicity  # noqa: E402

AXIS = "partition_time_axis:sha256:" + "1" * 64
RELATION = "partition_mapping:sha256:" + "2" * 64


@task
def seed():
    raise AssertionError("Authoring must not execute task bodies")


@task
def next_day(previous):
    raise AssertionError("Authoring must not execute task bodies")


@task
def later():
    raise AssertionError("Authoring must not execute task bodies")


def request():
    return dict(
        axis_binding_id=AXIS,
        mapping_relation_id=RELATION,
        grain="DAY",
        start_local_seconds="0",
        end_local_seconds="172800",
        state_tasks=("seed", "next_day"),
        state_output_name="result",
        predecessor_input_name="previous",
    )


class PredecessorAuthoring(unittest.TestCase):
    def context(self):
        return dict(context(), module_name=__name__, prepared_modules=[__name__])

    def state(self, graph):
        return (
            atomicity.DeclarationAtomicity.state(self, graph),
            dict(graph._declarations),
            copy.deepcopy(graph._declared_reads),
            copy.deepcopy(graph.parameters),
            dict(graph._partition_predecessors or {}),
            {path: copy.deepcopy(bindings) for path, _, bindings in graph._calls},
        )

    def manifest(self):
        scope = dict(name=["local"], account_scope="local", resource_scope="local")
        specification = PredecessorGroup(**request()).as_dict()
        specification["state_tasks"].reverse()
        return dict(
            dag_id="states",
            producers=[
                dict(
                    path="seed",
                    module=__name__,
                    callable="seed",
                    bindings={},
                    assets={},
                    scope=scope,
                ),
                dict(
                    path="next_day",
                    module=__name__,
                    callable="next_day",
                    bindings={
                        "previous": dict(
                            kind="output",
                            task_path="seed",
                            output_name="result",
                            mapping_relation_id=RELATION,
                        )
                    },
                    assets={},
                    scope=scope,
                ),
            ],
            partition_predecessors={"balance": specification},
        )

    def test_manifest_and_python_emit_the_same_candidate_without_mutating_inputs(self):
        manifest = self.manifest()
        before = copy.deepcopy(manifest)
        original_tasks = (dict(seed.__dict__), dict(next_day.__dict__))
        lowered = sdk.definition_from_manifest(manifest, self.context())
        graph = DAG(
            "states", partition_predecessors={"balance": PredecessorGroup(**request())}
        )
        with graph:
            next_day(seed().mapped(RELATION))
        expected = graph.definition(self.context())
        for value in (expected, lowered):
            value["tasks"].sort(key=lambda task: task["path"])
        self.assertEqual(lowered, expected)
        self.assertEqual(manifest, before)
        self.assertEqual((seed.__dict__, next_day.__dict__), original_tasks)
        plain = self.manifest()
        del plain["partition_predecessors"]
        self.assertNotIn(
            "partition_predecessors",
            sdk.definition_from_manifest(plain, self.context()),
        )

    def test_manifest_malformed_late_groups_and_unknown_paths_refuse_before_import(
        self,
    ):
        base = self.manifest()
        bad = [None, {}, [], {"balance": None}]
        for field, value in (
            ("lag_grains", "0"),
            ("lag_grains", "01"),
            ("state_tasks", ["seed", "seed"]),
            ("state_tasks", ["seed", "missing"]),
            ("state_tasks", ["seed", None]),
            ("state_tasks", None),
            ("extra", None),
        ):
            groups = copy.deepcopy(base["partition_predecessors"])
            groups["zz_late"] = dict(groups["balance"], **{field: value})
            bad.append(groups)
        for groups in bad:
            with self.subTest(groups=groups):
                candidate = dict(base, partition_predecessors=groups)
                before = copy.deepcopy(candidate)
                with mock.patch.object(
                    sdk.importlib,
                    "import_module",
                    side_effect=AssertionError("must reject before importing"),
                ) as importer:
                    with self.assertRaises(sdk.AuthoringError):
                        sdk.definition_from_manifest(candidate, self.context())
                    importer.assert_not_called()
                self.assertEqual(candidate, before)

    def test_manifest_real_output_association_is_deferred_until_modules_are_loaded(
        self,
    ):
        candidate = self.manifest()
        candidate["partition_predecessors"]["balance"]["state_output_name"] = "missing"
        before = copy.deepcopy(candidate)
        original_tasks = (dict(seed.__dict__), dict(next_day.__dict__))
        with mock.patch.object(
            sdk.importlib, "import_module", wraps=sdk.importlib.import_module
        ) as importer:
            with self.assertRaises(sdk.AuthoringError):
                sdk.definition_from_manifest(candidate, self.context())
            self.assertGreater(importer.call_count, 0)
        self.assertEqual(candidate, before)
        self.assertEqual((seed.__dict__, next_day.__dict__), original_tasks)
        self.assertIn(
            "partition_predecessors",
            sdk.definition_from_manifest(self.manifest(), self.context()),
        )

    def test_immutable_specification_sorts_without_mutating_and_returns_fresh_wire(
        self,
    ):
        candidate = request()
        before = copy.deepcopy(candidate)
        group = PredecessorGroup(**candidate)
        self.assertEqual(candidate, before)
        self.assertEqual(group.state_tasks, ("next_day", "seed"))
        self.assertEqual(group.lag_grains, "1")
        for field in group.__slots__:
            with self.subTest(field=field):
                with self.assertRaises(AttributeError):
                    setattr(group, field, None)
                with self.assertRaises(AttributeError):
                    delattr(group, field)
        changed = group.as_dict()
        changed["state_tasks"].append("other")
        changed["grain"] = "HOUR"
        self.assertEqual(group.as_dict()["state_tasks"], ["next_day", "seed"])
        self.assertEqual(group.grain, "DAY")

    def test_constructor_refuses_malformed_fields_without_mutating_candidates(self):
        for field, value in (
            ("axis_binding_id", None),
            ("axis_binding_id", {}),
            ("axis_binding_id", RELATION),
            ("axis_binding_id", AXIS[:-1] + "A"),
            ("mapping_relation_id", AXIS),
            ("mapping_relation_id", 7),
            ("mapping_relation_id", RELATION + "0"),
            ("grain", None),
            ("grain", "WEEK"),
            ("start_local_seconds", 0),
            ("start_local_seconds", "00"),
            ("start_local_seconds", "-0"),
            ("start_local_seconds", "+0"),
            ("start_local_seconds", "٠"),
            ("start_local_seconds", "1"),
            ("start_local_seconds", "172800"),
            ("end_local_seconds", "0"),
            ("end_local_seconds", "172801"),
            ("end_local_seconds", "9223372036854775808"),
            ("lag_grains", "0"),
            ("lag_grains", "-1"),
            ("lag_grains", "01"),
            ("lag_grains", "9223372036854775808"),
            ("lag_grains", []),
            ("state_tasks", None),
            ("state_tasks", []),
            ("state_tasks", ()),
            ("state_tasks", ("seed", "seed")),
            ("state_tasks", ("seed", None)),
            ("state_tasks", ("seed", "bad//path")),
            ("state_tasks", ("seed", "../bad")),
            ("state_output_name", ""),
            ("state_output_name", []),
            ("predecessor_input_name", "bad/path"),
            ("predecessor_input_name", None),
        ):
            with self.subTest(field=field, value=value):
                candidate = dict(request(), **{field: value})
                before = copy.deepcopy(candidate)
                with self.assertRaises(sdk.AuthoringError):
                    PredecessorGroup(**candidate)
                self.assertEqual(candidate, before)
        candidate = dict(request(), start_local_seconds="-86400", lag_grains="2")
        self.assertEqual(PredecessorGroup(**candidate).start_local_seconds, "-86400")

    def test_dag_snapshots_batch_and_emits_only_after_real_associations(self):
        specification = PredecessorGroup(**request())
        groups = {"balance": specification}
        graph = DAG("states", partition_predecessors=groups)
        groups.clear()
        with graph:
            first = seed()
            next_day(first.mapped(RELATION))
        before = self.state(graph)
        definition = graph.definition(self.context())
        self.assertEqual(self.state(graph), before)
        self.assertEqual(
            definition["partition_predecessors"], {"balance": specification.as_dict()}
        )
        definition["partition_predecessors"]["balance"]["state_tasks"].clear()
        self.assertEqual(
            graph.definition(self.context())["partition_predecessors"],
            {"balance": specification.as_dict()},
        )
        self.assertEqual(self.state(graph), before)
        omitted = DAG("plain")
        self.assertNotIn("partition_predecessors", omitted.definition(self.context()))

    def test_emitted_bindings_edges_and_parameters_do_not_alias_retained_state(self):
        # This value-boundary guarantee also holds for ordinary unannotated DAGs.
        for groups in (sdk.ABSENT, {"balance": PredecessorGroup(**request())}):
            with self.subTest(groups=groups):
                graph = DAG(
                    "states",
                    parameters={"nested": {"items": [1, 2]}},
                    partition_predecessors=groups,
                )
                with graph:
                    first = seed()
                    next_day(first.mapped(RELATION))
                ctx = self.context()
                ctx["resources"]["external"]["service"] = "1"
                before = self.state(graph)
                context_before = copy.deepcopy(ctx)
                expected = copy.deepcopy(graph.definition(ctx))
                emitted = graph.definition(ctx)
                emitted["tasks"][1]["bindings"]["previous"]["mapping_relation_id"] = (
                    "bad"
                )
                emitted["edges"][0]["from_task"] = "bad"
                emitted["edges"].clear()
                emitted["parameters"]["entries"]["nested"]["entries"]["items"][
                    "items"
                ].append({"tag": "null"})
                emitted["tasks"][0]["resources"]["external"]["service"] = "bad"
                self.assertEqual(self.state(graph), before)
                self.assertEqual(ctx, context_before)
                self.assertEqual(graph.definition(ctx), expected)

    def test_invalid_late_group_leaves_active_graph_and_subsequent_naming_unchanged(
        self,
    ):
        specification = PredecessorGroup(**request())
        graph = DAG("active")
        with graph:
            seed()
            for groups in (
                None,
                {},
                [],
                {"balance": specification.as_dict()},
                {"balance": specification, "late": None},
                {"balance": specification, "bad/path": specification},
            ):
                before = self.state(graph)
                with self.assertRaises(sdk.AuthoringError):
                    DAG("invalid", partition_predecessors=groups)
                self.assertEqual(self.state(graph), before)
            self.assertEqual(seed().task_path, "seed_2")

    def test_late_association_refusal_is_read_only_and_correctable_by_ordinary_calls(
        self,
    ):
        valid = PredecessorGroup(**request())
        later_group = PredecessorGroup(**dict(request(), state_tasks=("later",)))
        graph = DAG(
            "states", partition_predecessors={"first": valid, "zz_late": later_group}
        )
        with graph:
            first = seed()
            next_day(first.mapped(RELATION))
        before = self.state(graph)
        with self.assertRaises(sdk.AuthoringError):
            graph.definition(self.context())
        self.assertEqual(self.state(graph), before)
        with graph:
            later()
            self.assertEqual(seed().task_path, "seed_2")
        before = self.state(graph)
        self.assertEqual(
            len(graph.definition(self.context())["partition_predecessors"]), 2
        )
        self.assertEqual(self.state(graph), before)

    def test_wrong_output_input_kind_producer_port_and_relation_refuse_at_emission(
        self,
    ):
        for case in ("output", "literal", "unmapped", "producer", "port", "relation"):
            with self.subTest(case=case):
                candidate = request()
                if case == "output":
                    candidate["state_output_name"] = "missing"
                graph = DAG(
                    "states",
                    partition_predecessors={"balance": PredecessorGroup(**candidate)},
                )
                with graph:
                    first = (
                        task(
                            seed.__wrapped__,
                            task_id="seed",
                            outputs={"result": sdk.Output(), "other": sdk.Output()},
                        )()
                        if case == "port"
                        else seed()
                    )
                    if case == "literal":
                        previous = 7
                    elif case == "unmapped":
                        previous = first
                    elif case == "producer":
                        previous = seed().mapped(RELATION)
                    elif case == "port":
                        previous = first.output("other").mapped(RELATION)
                    else:
                        relation = RELATION if case == "output" else RELATION[:-1] + "3"
                        previous = first.mapped(relation)
                    next_day(previous)
                before = self.state(graph)
                with self.assertRaises(sdk.AuthoringError):
                    graph.definition(self.context())
                self.assertEqual(self.state(graph), before)

    def test_native_selected_construction_limits_bound_groups_and_state_lists(self):
        specification = PredecessorGroup(**request())
        exact = dict(schema_version=1, graph_nodes="2", graph_edges="1")
        with sdk._construction_budget(exact):
            group = PredecessorGroup(**request())
            graph = DAG("states", partition_predecessors={"a": group, "b": group})
            with graph:
                next_day(seed().mapped(RELATION))
            self.assertEqual(
                len(graph.definition(self.context())["partition_predecessors"]), 2
            )
        budget = dict(schema_version=1, graph_nodes="1", graph_edges="1")
        with sdk._construction_budget(budget):
            with self.assertRaises(sdk.AuthoringError):
                PredecessorGroup(**request())
            with self.assertRaises(sdk.AuthoringError):
                DAG(
                    "states",
                    partition_predecessors={"a": specification, "b": specification},
                )
            with self.assertRaises(sdk.AuthoringError):
                DAG("states", partition_predecessors={"a": specification})
        with sdk._construction_budget(dict(budget, graph_nodes="0")):
            with self.assertRaises(sdk.AuthoringError):
                DAG("states", partition_predecessors={"a": specification})

    def test_hour_negative_range_nested_paths_and_overlapping_groups(self):
        candidate = dict(
            request(),
            grain="HOUR",
            start_local_seconds="-3600",
            end_local_seconds="3600",
            state_tasks=("tenant/seed", "tenant/next_day"),
            lag_grains="9223372036854775807",
        )
        specification = PredecessorGroup(**candidate)
        graph = DAG(
            "states", partition_predecessors={"a": specification, "b": specification}
        )
        with graph:
            with sdk.TaskGroup("tenant"):
                next_day(seed().mapped(RELATION))
        definition = graph.definition(self.context())
        self.assertEqual(
            definition["partition_predecessors"]["a"], specification.as_dict()
        )
        self.assertEqual(
            definition["partition_predecessors"]["b"], specification.as_dict()
        )
        # Constructor/association success is not proof that this relation or its
        # lagged states exist. Exact range/seed/lag authority remains native.


if __name__ == "__main__":
    unittest.main()
