"""Rejected public declarations must leave every graph/naming collection intact."""

import copy
import ast
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "python"))
from flow_sdk import (
    DAG,
    task,
    definition_from_manifest,
    graph_asset,
    graph_multi_asset,
    AssetKey,
    Output,
    RequiredInputWindow,
    TaskGroup,
)
from flow_sdk.authoring import AuthoringError, OutputRef


@task
def produce():
    return 7


@task
def consume(first, second):
    return first + second


@task(outputs={"left": Output(), "right": Output()})
def pair_outputs(value):
    return {"left": value, "right": value}


class DeclarationAtomicity(unittest.TestCase):
    def test_group_expansion_has_identical_definition_to_explicit_edges(self):
        def construct(grouped):
            with DAG("equivalent") as graph:
                start = produce()
                with TaskGroup("extract") as extract:
                    left = produce()
                    right = produce()
                with TaskGroup("transform") as transform:
                    first = consume(left, 1)
                    second = consume(right, 2)
                finish = produce()
                if grouped:
                    start >> extract >> transform >> finish
                else:
                    start >> [left, right]
                    left >> [first, second]
                    right >> [first, second]
                    [first, second] >> finish
            return graph

        context = dict(module_name=__name__, environment_id="environment",
                       implementation_identity="implementation", policy_id="policy",
                       resources=dict(workers="1", cpu_units="1", memory_bytes="67108864",
                                      staging_bytes="0", log_bytes="0", external={}))
        self.assertEqual(construct(True).definition(context), construct(False).definition(context))

    def test_group_boundaries_include_nested_data_control_and_preserve_task_identity(self):
        graph = DAG("groups")
        with graph:
            start = produce()
            with TaskGroup("extract") as extract:
                first = produce()
                with TaskGroup("nested") as nested:
                    second = produce()
                    joined = consume(first, second)
                tail = task(produce.__wrapped__, outputs={})()
                joined >> tail
            with TaskGroup("transform") as transform:
                named = pair_outputs(1)
                independent = produce()
            finish = produce()
        calls = list(graph._calls)
        self.assertEqual(extract.member_paths, (first.task_path, second.task_path, joined.task_path, tail.task_path))
        self.assertEqual(nested.member_paths, (second.task_path, joined.task_path))
        start >> extract >> transform >> finish
        self.assertEqual(graph._calls, calls)
        self.assertEqual([(edge["from_task"], edge["to_task"]) for edge in graph._edges if edge["kind"] == "CONTROL"], [
            (joined.task_path, tail.task_path),
            (start.task_path, first.task_path), (start.task_path, second.task_path),
            (tail.task_path, named.task_path), (tail.task_path, independent.task_path),
            (named.task_path, finish.task_path), (independent.task_path, finish.task_path),
        ])

    def test_group_invalid_batches_leave_complete_declaration_state_unchanged(self):
        with DAG("foreign"):
            with TaskGroup("foreign") as foreign:
                produce()
        graph = DAG("atomic-groups")
        with graph:
            start = produce()
            with TaskGroup("empty") as empty:
                pass
            with TaskGroup("outer") as outer:
                first = produce()
                with TaskGroup("inner") as inner:
                    produce()
                before = self.state(graph)
                with self.assertRaises(AuthoringError):
                    start >> outer
                self.assertEqual(self.state(graph), before)
            for action in (
                lambda: start >> [inner, None], lambda: [inner, None] >> start,
                lambda: start >> [inner, foreign], lambda: start >> empty,
                lambda: empty >> start, lambda: outer >> inner,
                lambda: inner >> outer, lambda: outer >> outer,
                lambda: first >> outer, lambda: outer >> first,
                lambda: bool(outer),
            ):
                before = self.state(graph)
                with self.assertRaises(AuthoringError):
                    action()
                self.assertEqual(self.state(graph), before)
            # Full product is admitted before any edge, including a late overflow.
            graph._edges = [dict(from_task="x", to_task="y", kind="CONTROL") for _ in range(1021)]
            before = self.state(graph)
            with self.assertRaises(AuthoringError) as refused:
                start >> [inner, outer, inner]
            self.assertEqual(refused.exception.code, "AUTHORING_RESOURCE_LIMIT")
            self.assertEqual(self.state(graph), before)

    def test_escaped_group_and_members_remain_stale_after_graph_asset_path_reuse(self):
        escaped = []

        @graph_asset(key=AssetKey("demo", ["groups"]), graph_id="product")
        def product(fail):
            with TaskGroup("nested") as group:
                member = produce()
            if fail:
                escaped.append((group, member))
                raise RuntimeError("rollback")
            return member

        graph = DAG("stale-group")
        with graph:
            before = self.state(graph)
            with self.assertRaises(RuntimeError):
                product(True)
            self.assertEqual(self.state(graph), before)
            fresh = product(False)
            stale, member = escaped[0]
            for action in (lambda: stale.member_paths, lambda: stale >> fresh,
                           lambda: fresh >> stale, lambda: fresh >> [fresh, stale],
                           lambda: member >> fresh):
                before = self.state(graph)
                with self.assertRaises(AuthoringError):
                    action()
                self.assertEqual(self.state(graph), before)

    def test_group_cartesian_capacity_rejects_before_edge_construction(self):
        graph = DAG("cartesian-cap")
        with graph:
            with TaskGroup("source") as source:
                for _ in range(33):
                    produce()
            with TaskGroup("target") as target:
                for _ in range(33):
                    produce()
        before = self.state(graph)
        def forbidden(*args):
            self.fail("over-cap product reached edge construction")
        graph._edge = forbidden
        with self.assertRaises(AuthoringError) as refused:
            source >> target
        self.assertEqual(refused.exception.code, "AUTHORING_RESOURCE_LIMIT")
        self.assertEqual(self.state(graph), before)

    def test_group_boundaries_are_current_and_context_exception_keeps_declarations(self):
        graph = DAG("unwind")
        with graph:
            start = produce()
            try:
                with TaskGroup("group") as group:
                    first = produce()
                    second = produce()
                    raise RuntimeError("ordinary unwind")
            except RuntimeError:
                pass
            finish = produce()
            first >> second
            start >> group >> finish
        self.assertEqual(group.member_paths, (first.task_path, second.task_path))
        self.assertEqual([(e["from_task"], e["to_task"]) for e in graph._edges], [
            (first.task_path, second.task_path), (start.task_path, first.task_path),
            (second.task_path, finish.task_path),
        ])

    def test_required_input_windows_validate_before_graph_commit_and_preserve_omission(
        self,
    ):
        binding_id = "partition_time_axis:sha256:" + "1" * 64
        relation_id = "partition_mapping:sha256:" + "2" * 64
        specification = RequiredInputWindow(
            input_names=("first", "second"),
            axis_binding_id=binding_id,
            grain="HOUR",
            anchor_local_seconds="0",
        )
        with self.assertRaises(AttributeError):
            specification.input_names = ("other",)
        changed = specification.as_dict()
        changed["window"]["grain"] = "DAY"
        self.assertEqual(specification.as_dict()["window"]["grain"], "HOUR")
        declared = task(consume.__wrapped__, input_windows={"hours": specification})
        graph = DAG("windows")
        with graph:
            reference = produce()
            for first, second in [
                (reference, reference.mapped(relation_id)),
                (reference.mapped(relation_id), 7),
            ]:
                before = self.state(graph)
                with self.assertRaises(AuthoringError):
                    declared(first, second)
                self.assertEqual(self.state(graph), before)
            result = declared(
                reference.mapped(relation_id), reference.mapped(relation_id)
            )
            self.assertEqual(result.task_path, "consume")
        context = dict(
            module_name=produce.__wrapped__.__module__,
            environment_id="environment",
            implementation_identity="implementation",
            policy_id="policy",
            resources=dict(
                workers="1",
                cpu_units="1",
                memory_bytes="67108864",
                staging_bytes="0",
                log_bytes="0",
                external={},
            ),
        )
        definition = graph.definition(context)
        self.assertNotIn("input_windows", definition["tasks"][0])
        self.assertEqual(
            definition["tasks"][1]["input_windows"], {"hours": specification.as_dict()}
        )
        for invalid in (
            None,
            {},
            {"hours": None},
            {"hours": specification, "zz_late": 7},
        ):
            with self.assertRaises(AuthoringError):
                task(consume.__wrapped__, input_windows=invalid)

    def test_required_input_window_constructor_refuses_primitive_and_late_malformed_fields(
        self,
    ):
        request = dict(
            input_names=("first", "second"),
            axis_binding_id="partition_time_axis:sha256:" + "1" * 64,
            grain="DAY",
            anchor_local_seconds="0",
            preceding_grains="0",
        )
        for field, invalid in [
            ("input_names", None),
            ("input_names", []),
            ("input_names", ("first", "first")),
            ("input_names", ("first", None)),
            ("axis_binding_id", None),
            ("axis_binding_id", {}),
            ("grain", "WEEK"),
            ("anchor_local_seconds", 0),
            ("anchor_local_seconds", "00"),
            ("preceding_grains", "-1"),
            ("preceding_grains", "9223372036854775808"),
            ("anchor_local_seconds", "-9223372036854775808"),
        ]:
            candidate = dict(request, **{field: invalid})
            before = copy.deepcopy(candidate)
            with self.assertRaises(AuthoringError):
                RequiredInputWindow(**candidate)
            self.assertEqual(candidate, before)
        RequiredInputWindow(**request)

    def test_multi_graph_invalid_returns_rollback_then_preserve_alias_and_control_views(
        self,
    ):
        foreign = DAG("foreign")
        with foreign:
            other = produce()

        @graph_multi_asset(
            assets={
                "data": AssetKey("demo", ["data"]),
                "audit": AssetKey("demo", ["audit"]),
            },
            graph_id="product",
        )
        def product(mode):
            result = pair_outputs(produce())
            if mode == "missing":
                return {"data": result["left"]}
            if mode == "foreign":
                return {"data": result["left"], "audit": other}
            if mode == "duplicate":
                return {"data": result["left"], "audit": result["left"]}
            if mode == "different":
                return {"data": result["left"], "audit": pair_outputs(8)["right"]}
            if mode == "wrongtype":
                return {"data": result["left"], "audit": 7}
            return {"data": result["left"], "audit": result["right"]}

        for mode in ("missing", "foreign", "duplicate", "different", "wrongtype"):
            graph = DAG("multi")
            with graph:
                before = self.state(graph)
                original = dict(pair_outputs.__dict__)
                with self.assertRaises(AuthoringError):
                    product(mode)
                self.assertEqual(self.state(graph), before)
                self.assertEqual(pair_outputs.__dict__, original)
                outputs = product("valid")
                self.assertEqual(outputs["data"].output_name, "left")
                self.assertEqual(outputs["audit"].output_name, "right")
                next_call = consume(outputs["data"], 1)
                outputs >> next_call
                self.assertEqual(graph._edges[-1]["from_task"], "product/pair_outputs")
                committed = self.state(graph)
                with self.assertRaises(AuthoringError):
                    consume(outputs, 1)
                with self.assertRaises(AuthoringError):
                    outputs["unknown"]
                self.assertEqual(self.state(graph), committed)

    def test_rolled_back_multi_graph_export_view_cannot_resurrect(self):
        leaked = []

        @graph_multi_asset(
            assets={
                "data": AssetKey("demo", ["data"]),
                "audit": AssetKey("demo", ["audit"]),
            },
            graph_id="child",
        )
        def child():
            result = pair_outputs(produce())
            return {"data": result["left"], "audit": result["right"]}

        @graph_asset(key=AssetKey("demo", ["parent"]), graph_id="parent")
        def parent(fail):
            outputs = child()
            if fail:
                leaked.append(outputs)
                raise AuthoringError("INVALID_AUTHORING_DEFINITION")
            return consume(outputs["data"], 1)

        graph = DAG("stale-multi")
        with graph:
            with self.assertRaises(AuthoringError):
                parent(True)
            fresh = parent(False)
            before = self.state(graph)
            for action in (
                lambda: leaked[0]["data"],
                lambda: leaked[0] >> fresh,
                lambda: fresh >> leaked[0],
            ):
                with self.assertRaises(AuthoringError):
                    action()
                self.assertEqual(self.state(graph), before)

    def test_multi_graph_metadata_is_checked_and_copied_before_declaration(self):
        def factory():
            return {}

        key = AssetKey("demo", ["data"])
        for invalid in (
            None,
            [],
            {},
            {"bad/name": key},
            {"data": None},
            {"data": key, "audit": key},
        ):
            with self.assertRaises(AuthoringError):
                graph_multi_asset(assets=invalid)(factory)
        keys = {"data": key}
        declaration = graph_multi_asset(assets=keys)(factory)
        keys["data"] = AssetKey("demo", ["changed"])
        self.assertEqual(declaration.asset_keys["data"], key)

    def test_multi_graph_alias_collision_and_hidden_work_are_transactional(self):
        @graph_multi_asset(
            assets={
                "data": AssetKey("demo", ["data"]),
                "audit": AssetKey("demo", ["audit"]),
            },
            graph_id="product",
        )
        def product(hidden=False):
            result = pair_outputs(produce())
            if hidden:
                consume(result["left"], 1)
            return {"data": result["left"], "audit": result["right"]}

        ordinary = task(produce.__wrapped__, task_id="product")
        for first, second in ((product, ordinary), (ordinary, product)):
            graph = DAG("collision")
            with graph:
                first()
                before = self.state(graph)
                with self.assertRaises(AuthoringError):
                    second()
                self.assertEqual(self.state(graph), before)
        graph = DAG("hidden")
        with graph:
            before = self.state(graph)
            with self.assertRaises(AuthoringError):
                product(True)
            self.assertEqual(self.state(graph), before)
            self.assertEqual(product()["data"].task_path, "product/pair_outputs")

    def test_reuse_eligibility_requires_a_boolean_without_changing_declarations(self):
        for invalid in (None, 0, 1, "true", [], {}):
            graph = DAG("reuse-assertion")
            with graph:
                before = self.state(graph)
                before_task = dict(produce.__dict__)
                with self.assertRaises(AuthoringError):
                    task(produce.__wrapped__, reuse=invalid)
                self.assertEqual(self.state(graph), before)
                self.assertEqual(produce.__dict__, before_task)
                self.assertEqual(produce().task_path, "produce")

    def state(self, graph):
        # Preserve declaration identities; copy mutable state, not Task objects.
        return (
            list(graph._calls),
            copy.deepcopy(graph._edges),
            set(graph._paths),
            dict(graph._occurrences),
            dict(graph._output_names),
            set(graph._groups),
            graph._group,
            dict(graph._asset_exports),
            dict(graph._call_tokens),
            set(graph._symbolic_paths),
            dict(graph._symbolic_assets),
            dict(graph._declarations),
            copy.deepcopy(graph._declared_reads),
            copy.deepcopy(graph._keyed_expansions),
        )

    def test_graph_asset_late_refusals_restore_all_state_and_allow_normal_next_call(
        self,
    ):
        @graph_asset(key=AssetKey("demo", ["graph"]), graph_id="product")
        def product(mode):
            result = produce()
            if mode == "literal":
                return 7
            if mode == "foreign":
                return other
            if mode == "exception":
                raise RuntimeError("factory stopped")
            if mode == "dangling":
                consume(result, 1)
                return result
            return consume(result, 1)

        foreign = DAG("foreign")
        with foreign:
            other = produce()
        for mode in ("literal", "foreign", "dangling", "exception"):
            graph = DAG("transaction")
            with graph:
                before = self.state(graph)
                original = dict(consume.__dict__)
                with self.assertRaises(
                    RuntimeError if mode == "exception" else AuthoringError
                ):
                    product(mode)
                self.assertEqual(self.state(graph), before)
                self.assertEqual(consume.__dict__, original)
                reference = product("valid")
                self.assertEqual(reference.task_path, "product/consume")
                self.assertEqual(produce().task_path, "produce")
                committed = self.state(graph)
                with self.assertRaises(AuthoringError):
                    product("valid")
                self.assertEqual(self.state(graph), committed)

    def test_graph_export_and_executable_task_paths_cannot_alias_either_way(self):
        @graph_asset(key=AssetKey("demo", ["graph"]), graph_id="product")
        def product():
            return produce()

        ordinary = task(produce.__wrapped__, task_id="product")
        for first, second in ((product, ordinary), (ordinary, product)):
            graph = DAG("alias")
            with graph:
                first()
                before = self.state(graph)
                with self.assertRaises(AuthoringError):
                    second()
                self.assertEqual(self.state(graph), before)
                self.assertEqual(
                    produce().task_path, "produce_2" if first is ordinary else "produce"
                )

    def test_graph_asset_constructor_rejects_malformed_metadata_before_mutation(self):
        def factory(value=7):
            return produce()

        valid = dict(key=AssetKey("demo", ["graph"]))
        cases = [
            dict(key=None),
            dict(key={"namespace": "demo", "path": ["graph"]}),
            dict(graph_id=[]),
            dict(inputs=[]),
            dict(inputs={"unknown": 7}),
            dict(scope={}),
            dict(
                scope={"name": [], "account_scope": "local", "resource_scope": "local"}
            ),
        ]
        for changed in cases:
            graph = DAG("constructor")
            with graph:
                before = self.state(graph)
                with self.assertRaises(AuthoringError):
                    graph_asset(factory, **dict(valid, **changed))
                self.assertEqual(self.state(graph), before)
                self.assertEqual(produce().task_path, "produce")

    def test_rolled_back_graph_references_cannot_resurrect_after_path_reuse(self):
        leaked = []

        @graph_asset(key=AssetKey("demo", ["graph"]), graph_id="product")
        def product(fail):
            reference = produce()
            if fail:
                leaked.append(reference)
                raise AuthoringError("INVALID_AUTHORING_DEFINITION")
            return reference

        graph = DAG("stale")
        with graph:
            with self.assertRaises(AuthoringError):
                product(True)
            stale = leaked[0]
            before = self.state(graph)
            with self.assertRaises(AuthoringError):
                stale.output("result")
            with self.assertRaises(AuthoringError):
                consume(stale, 1)
            self.assertEqual(self.state(graph), before)
            fresh = product(False)
            self.assertEqual(stale.task_path, fresh.task_path)
            before = self.state(graph)
            for action in (
                lambda: stale.output("result"),
                lambda: consume(stale, 1),
                lambda: stale >> fresh,
                lambda: fresh >> stale,
                lambda: [stale] >> fresh,
            ):
                with self.assertRaises(AuthoringError):
                    action()
                self.assertEqual(self.state(graph), before)
            self.assertEqual(consume(fresh, 1).task_path, "consume")

    def test_each_invalid_late_argument_and_reference_is_transactional(self):
        foreign = DAG("foreign")
        with foreign:
            other = produce()
        for invalid in (object(), other, OutputRef(foreign, "produce")):
            with self.subTest(invalid=type(invalid).__name__):
                graph = DAG("atomic")
                with graph:
                    reference = produce()
                    before = self.state(graph)
                    with self.assertRaises(AuthoringError):
                        consume(reference, invalid)
                    self.assertEqual(self.state(graph), before)
                    self.assertEqual(consume(reference, 1).task_path, "consume")

    def test_resource_requests_are_validated_before_names_edges_or_calls_change(self):
        for invalid in (
            False,
            [],
            {"workers": 2},
            {"external": {}},
            {"memory_bytes": True},
            {"memory_bytes": -1},
            {"memory_bytes": 2**64},
            {"cpu_units": 1.0},
        ):
            graph = DAG("resources")
            with graph:
                before = self.state(graph)
                with self.assertRaises(AuthoringError):
                    task(produce.__wrapped__, resources=invalid)()
                self.assertEqual(self.state(graph), before)
                self.assertEqual(produce().task_path, "produce")

    def test_manifest_tagged_literals_reject_late_without_mutating_tasks_or_requests(
        self,
    ):
        context = dict(
            module_name=__name__,
            prepared_modules=[__name__],
            environment_id="environment",
            implementation_identity="implementation",
            policy_id="policy",
            resources=dict(
                workers="1",
                cpu_units="1",
                memory_bytes="67108864",
                staging_bytes="0",
                log_bytes="65536",
                external={},
            ),
        )
        scope = dict(name=["local"], account_scope="local", resource_scope="local")
        manifest = dict(
            dag_id="manifest",
            producers=[
                dict(
                    path="producer",
                    module=__name__,
                    callable="produce",
                    bindings={},
                    assets={},
                    scope=scope,
                ),
                dict(
                    path="consumer",
                    module=__name__,
                    callable="consume",
                    bindings={
                        "first": dict(
                            kind="output", task_path="producer", output_name="result"
                        ),
                        "second": dict(
                            kind="literal", value={"tag": "int", "decimal": "7"}
                        ),
                    },
                    assets={},
                    scope=scope,
                ),
            ],
        )
        before_tasks = (dict(produce.__dict__), dict(consume.__dict__))
        deep = {"tag": "null"}
        for _ in range(33):
            deep = {"tag": "list", "items": [deep]}
        for invalid in (
            {"tag": "int", "decimal": "not-an-integer"},
            {"tag": "int", "decimal": "01"},
            {"tag": "f64", "bits": "7ff0000000000000"},
            {"tag": "f64", "bits": "wrong"},
            {"tag": "unknown"},
            {"tag": "null", "extra": False},
            {"tag": "map", "entries": {"key": {"tag": "null", "extra": False}}},
            {"tag": "list", "items": {}},
            {"tag": "int", "decimal": "1" * 4097},
            {"tag": "text", "value": "x" * 16385},
            {"tag": "list", "items": [{"tag": "null"}] * 4096},
            deep,
        ):
            with self.subTest(invalid=str(invalid)[:80]):
                changed = copy.deepcopy(manifest)
                changed["producers"][1]["bindings"]["second"]["value"] = invalid
                before = copy.deepcopy(changed)
                with self.assertRaises(AuthoringError):
                    definition_from_manifest(changed, context)
                self.assertEqual(changed, before)
                self.assertEqual((produce.__dict__, consume.__dict__), before_tasks)
                recovered = definition_from_manifest(manifest, context)
                consumer = next(
                    item for item in recovered["tasks"] if item["path"] == "consumer"
                )
                self.assertEqual(
                    consumer["bindings"]["second"]["value"],
                    {"tag": "int", "decimal": "7"},
                )

    def test_resource_overrides_do_not_mutate_defaults_or_retain_author_dict_aliases(
        self,
    ):
        requested = {"memory_bytes": 33554432, "log_bytes": 32768}
        narrowed = task(produce.__wrapped__, task_id="narrow", resources=requested)
        requested["memory_bytes"] = 1
        graph = DAG("resources")
        with graph:
            produce()
            narrowed()
        defaults = dict(
            workers="1",
            cpu_units="1",
            memory_bytes="67108864",
            staging_bytes="0",
            log_bytes="65536",
            external={},
        )
        context = dict(
            module_name=produce.__wrapped__.__module__,
            environment_id="environment",
            implementation_identity="implementation",
            policy_id="policy",
            resources=defaults,
        )
        definition = graph.definition(context)
        tasks = {item["path"]: item for item in definition["tasks"]}
        self.assertEqual(tasks["narrow"]["resources"]["memory_bytes"], "33554432")
        self.assertEqual(tasks["narrow"]["resources"]["log_bytes"], "32768")
        self.assertEqual(tasks["produce"]["resources"], defaults)
        self.assertEqual(defaults["memory_bytes"], "67108864")

    def test_late_edge_budget_failure_does_not_append_or_consume_name(self):
        graph = DAG("budget")
        with graph:
            reference = produce()
            graph._edges = [
                dict(from_task="produce", to_task="unused") for _ in range(1023)
            ]
            before = self.state(graph)
            with self.assertRaises(AuthoringError):
                consume(reference, reference)
            self.assertEqual(self.state(graph), before)
            graph._edges.clear()
            self.assertEqual(consume(reference, 1).task_path, "consume")

    def test_duplicate_path_leaves_state_intact(self):
        graph = DAG("paths")
        with graph:
            produce()
            explicit = task(produce.__wrapped__, task_id="produce")
            before = self.state(graph)
            with self.assertRaises(AuthoringError):
                explicit()
            self.assertEqual(self.state(graph), before)

    def test_construction_observer_budget_refuses_before_graph_mutation(self):
        import flow_sdk.authoring as sdk
        from flow_sdk._locations import CallLocations

        original_call, original_definition = sdk.Task.__call__, sdk.DAG.definition
        self.addCleanup(setattr, sdk.Task, "__call__", original_call)
        self.addCleanup(setattr, sdk.DAG, "definition", original_definition)
        # CallLocations also wraps Registry.instantiate and sets the blueprint
        # observer for the rest of the process; undo both for later modules.
        from flow_sdk import blueprint
        self.addCleanup(setattr, blueprint.Registry, "instantiate", blueprint.Registry.instantiate)
        self.addCleanup(blueprint._locations.reset, blueprint._locations.set(blueprint._locations.get()))
        observer = CallLocations(sdk, {"source_id": "fixture", "source_work": "1024", "source_bytes": "1"}, ast.parse(""), b"")
        graph = DAG("observer")
        with graph:
            produce()
            before = self.state(graph)
            observer.count = 1024
            with self.assertRaises(AuthoringError) as refused:
                produce()
            self.assertEqual(refused.exception.code, "AUTHORING_RESOURCE_LIMIT")
            self.assertEqual(self.state(graph), before)
            observer.count = 0
            self.assertEqual(produce().task_path, "produce_2")


if __name__ == "__main__":
    unittest.main()
