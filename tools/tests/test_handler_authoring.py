"""Declaration-only handler tests: no task execution or native authority claims."""

import copy
from pathlib import Path
import unittest
from unittest.mock import patch

import flow_sdk
from flow_sdk import AssetKey, DAG, graph_asset, task
from flow_sdk.authoring import (
    AuthoringError,
    Task,
    TaskContext,
    definition_from_manifest,
)


@task
def producer():
    raise AssertionError("task bodies must not execute during declaration")


@task(trigger_rule="all_failed")
def failed_handler():
    raise AssertionError("task bodies must not execute during declaration")


@task(trigger_rule="all_done", resources={"cpu_units": 2}, reuse=True)
def completion(*, context: TaskContext):
    raise AssertionError("task bodies must not execute during declaration")


@task
def consume(value):
    raise AssertionError("task bodies must not execute during declaration")


@task(trigger_rule="all_done_min_one_success")
def success_report():
    raise AssertionError("task bodies must not execute during declaration")


@graph_asset(key=AssetKey("test", ["handler"]))
def handler_graph():
    source = producer()
    handler = failed_handler()
    source >> handler
    return handler


def bare():
    raise AssertionError("task bodies must not execute during declaration")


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
    # Preserve object identity while copying every graph-owned mutable container.
    return {
        name: (
            [
                (path, declaration, copy.deepcopy(bindings))
                for path, declaration, bindings in value
            ]
            if name == "_calls"
            else copy.deepcopy(value)
            if name in ("_edges", "_declared_reads")
            else value.copy()
            if isinstance(value, (dict, set, list))
            else value
        )
        for name, value in vars(graph).items()
    }


def manifest_producer(path, callable_name, **options):
    return dict(
        path=path,
        module=__name__,
        callable=callable_name,
        bindings={},
        assets={},
        scope=dict(name=["local"], account_scope="local", resource_scope="local"),
        **options,
    )


INVALID = (
    None,
    False,
    True,
    0,
    1,
    1.0,
    [],
    {},
    ["all_done"],
    b"all_done",
    "",
    "ALL_DONE",
    "all_done ",
    "always",
    "ONE_FAILED",
    "one_failed ",
    " one_failed",
    "one-failed",
    "none_failed",
    "none_skipped",
    "all_skipped",
    "none_failed_min_one_success",
    "all_success_or_skipped",
    "all_done_min_one_success ",
    "ALL_DONE_MIN_ONE_SUCCESS",
)


class HandlerAuthoringTests(unittest.TestCase):
    def test_sdk_is_the_isolated_copy(self):
        self.assertEqual(
            Path(flow_sdk.__file__).resolve().parent,
            Path(__file__).resolve().parents[2] / "python/flow_sdk",
        )

    def test_decorator_rules_control_edges_and_normal_results(self):
        with DAG("handlers") as graph:
            source = producer()
            failed = failed_handler()
            done = completion()
            source >> [failed, done]
            consume(failed)
        definition = graph.definition(context())
        self.assertEqual(
            [item["control_rule"] for item in definition["tasks"]],
            ["all_success", "all_failed", "all_done", "all_success"],
        )
        self.assertEqual(
            [edge["kind"] for edge in definition["edges"]],
            ["CONTROL", "CONTROL", "DATA"],
        )
        self.assertEqual(
            definition["tasks"][-1]["bindings"]["value"]["task_path"], "failed_handler"
        )

    def test_constructor_and_decorator_accept_exact_subset(self):
        for rule in ("all_success", "all_failed", "all_done", "all_done_min_one_success"):
            for declaration in (
                Task(bare, trigger_rule=rule),
                task(trigger_rule=rule)(bare),
            ):
                with self.subTest(rule=rule), DAG("constructor") as graph:
                    declaration()
                self.assertEqual(
                    graph.definition(context())["tasks"][0]["control_rule"], rule
                )

    def test_default_direct_decorator_is_unchanged(self):
        self.assertEqual(task(bare).trigger_rule, "all_success")
        self.assertEqual(Task(bare).trigger_rule, "all_success")

    def test_all_failed_root_is_left_for_native_whole_graph_validation(self):
        with DAG("root") as graph:
            failed_handler()
        self.assertEqual(
            graph.definition(context())["tasks"][0]["control_rule"], "all_failed"
        )

    def test_min_one_success_declaration_is_not_native_root_authority(self):
        with DAG("root") as graph:
            success_report()
        self.assertEqual(
            graph.definition(context())["tasks"][0]["control_rule"],
            "all_done_min_one_success",
        )

    def test_min_one_success_invalid_calls_and_late_mutations_are_transactional(self):
        declaration = Task(bare, trigger_rule="all_done_min_one_success")
        with DAG("join_transaction") as graph:
            left = producer()
            right = producer()
            for value in INVALID:
                declaration.trigger_rule = value
                before = state(graph)
                before_task = dict(vars(declaration))
                with self.subTest(value=value), self.assertRaises(AuthoringError):
                    declaration()
                self.assertEqual(state(graph), before)
                self.assertEqual(vars(declaration), before_task)
            declaration.trigger_rule = "all_done_min_one_success"
            joined = declaration()
            left >> joined
            right >> joined
        self.assertEqual([path for path, _, _ in graph._calls], ["producer", "producer_2", "bare"])
        for value in INVALID:
            declaration.trigger_rule = value
            before = state(graph)
            with self.subTest(value=value), self.assertRaises(AuthoringError):
                graph.definition(context())
            self.assertEqual(state(graph), before)
        declaration.trigger_rule = "all_done_min_one_success"
        definition = graph.definition(context())
        self.assertEqual(definition["tasks"][-1]["control_rule"], "all_done_min_one_success")
        self.assertEqual([edge["kind"] for edge in definition["edges"]], ["CONTROL", "CONTROL"])

    def test_invalid_constructor_and_decorator_primitives(self):
        for value in INVALID:
            with self.subTest(value=value):
                with self.assertRaises(AuthoringError):
                    Task(bare, trigger_rule=value)
                with self.assertRaises(AuthoringError):
                    task(trigger_rule=value)(bare)

    def test_mutated_rule_call_is_transactional_and_names_stable(self):
        declaration = Task(bare)
        with DAG("transaction") as graph:
            producer()
            for value in INVALID:
                declaration.trigger_rule = value
                before = state(graph)
                with self.subTest(value=value), self.assertRaises(AuthoringError):
                    declaration()
                self.assertEqual(state(graph), before)
            declaration.trigger_rule = "all_done"
            declaration()
        self.assertEqual(graph._calls[-1][0], "bare")

    def test_late_mutation_definition_preserves_retained_graph(self):
        declaration = Task(bare)
        with DAG("retained") as graph:
            source = producer()
            target = declaration()
            source >> target
        for value in INVALID:
            declaration.trigger_rule = value
            before = state(graph)
            with self.subTest(value=value), self.assertRaises(AuthoringError):
                graph.definition(context())
            self.assertEqual(state(graph), before)
        declaration.trigger_rule = "all_failed"
        self.assertEqual(
            graph.definition(context())["tasks"][-1]["control_rule"], "all_failed"
        )

    def test_invalid_rule_with_collection_binding_commits_no_edges_or_tokens(self):
        declaration = copy.copy(consume)
        with DAG("collection") as graph:
            source = producer()
            rows = source.collect()
            declaration.trigger_rule = None
            before = state(graph)
            with self.assertRaises(AuthoringError):
                declaration(rows)
            self.assertEqual(state(graph), before)
            declaration.trigger_rule = "all_done"
            declaration(rows)
        item = graph.definition(context())["tasks"][-1]
        self.assertEqual(item["control_rule"], "all_done")
        self.assertEqual(item["bindings"]["value"]["kind"], "collection")

    def test_manifest_missing_preserves_decorated_rule_and_default(self):
        manifest = dict(
            dag_id="imported",
            producers=[
                manifest_producer("a_handler", "failed_handler", after=["z_source"]),
                manifest_producer("z_source", "producer"),
            ],
        )
        definition = definition_from_manifest(manifest, context())
        self.assertEqual(
            [item["control_rule"] for item in definition["tasks"]],
            ["all_failed", "all_success"],
        )
        self.assertEqual(definition["edges"][0]["from_task"], "z_source")

    def test_manifest_override_preserves_callable_context_resources_and_original(self):
        original = dict(vars(completion))
        manifest = dict(
            dag_id="override",
            producers=[
                manifest_producer("done", "completion", trigger_rule="all_failed"),
            ],
        )
        definition = definition_from_manifest(manifest, context())
        item = definition["tasks"][0]
        self.assertEqual(item["control_rule"], "all_failed")
        self.assertEqual(item["resources"]["cpu_units"], "2")
        self.assertEqual(
            item["dependency_contract"]["context_fields"], ["runtime_context"]
        )
        self.assertEqual(item["implementation"]["qualname"], "completion.__wrapped__")
        self.assertEqual(vars(completion), original)

    def test_manifest_each_override_round_trips(self):
        for rule in ("all_success", "all_failed", "all_done", "all_done_min_one_success"):
            manifest = dict(
                dag_id="rules",
                producers=[
                    manifest_producer("handler", "failed_handler", trigger_rule=rule),
                ],
            )
            self.assertEqual(
                definition_from_manifest(manifest, context())["tasks"][0][
                    "control_rule"
                ],
                rule,
            )

    def test_manifest_late_invalid_override_precedes_any_graph_construction(self):
        for value in INVALID:
            manifest = dict(
                dag_id="invalid",
                producers=[
                    manifest_producer("first", "producer"),
                    manifest_producer("late", "failed_handler", trigger_rule=value),
                ],
            )
            before = copy.deepcopy(manifest)
            with patch("flow_sdk.authoring.DAG") as constructor:
                with self.subTest(value=value), self.assertRaises(AuthoringError):
                    definition_from_manifest(manifest, context())
                constructor.assert_not_called()
            self.assertEqual(manifest, before)

    def test_manifest_late_invalid_override_does_not_mutate_new_join_declaration(self):
        original = dict(vars(success_report))
        for value in INVALID:
            manifest = dict(
                dag_id="late_join_override",
                producers=[
                    manifest_producer("source", "producer"),
                    manifest_producer("report", "success_report", after=["source"]),
                    manifest_producer("late", "success_report", trigger_rule=value),
                ],
            )
            before = copy.deepcopy(manifest)
            with patch("flow_sdk.authoring.DAG") as constructor:
                with self.subTest(value=value), self.assertRaises(AuthoringError):
                    definition_from_manifest(manifest, context())
                constructor.assert_not_called()
            self.assertEqual(manifest, before)
            self.assertEqual(vars(success_report), original)

    def test_manifest_preserves_decorated_min_one_success_and_valid_override(self):
        original = dict(vars(success_report))
        for options in ({}, {"trigger_rule": "all_done_min_one_success"}):
            manifest = dict(
                dag_id="join_manifest",
                producers=[
                    manifest_producer("report", "success_report", after=["source"], **options),
                    manifest_producer("source", "producer"),
                ],
            )
            before = copy.deepcopy(manifest)
            definition = definition_from_manifest(manifest, context())
            self.assertEqual(definition["tasks"][0]["control_rule"], "all_done_min_one_success")
            self.assertEqual(definition["edges"][0]["kind"], "CONTROL")
            self.assertEqual(vars(success_report), original)
            self.assertEqual(manifest, before)

    def test_composed_graph_retains_inner_handler_rule(self):
        with DAG("composition") as graph:
            handler_graph()
        definition = graph.definition(context())
        self.assertEqual(
            [item["control_rule"] for item in definition["tasks"]],
            ["all_success", "all_failed"],
        )
        self.assertEqual(definition["edges"][0]["kind"], "CONTROL")

    def test_one_failed_constructor_and_decorator_admit_only_selected_name(self):
        for declaration in (Task(bare, trigger_rule="one_failed"), task(trigger_rule="one_failed")(bare)):
            with self.subTest(declaration=type(declaration).__name__), DAG("early_report") as graph:
                producer() >> declaration()
            definition = graph.definition(context())
            self.assertEqual(definition["tasks"][-1]["control_rule"], "one_failed")
            self.assertEqual(definition["edges"][0]["kind"], "CONTROL")
        # Authoring accepts the name, not native root execution authority.
        with DAG("root") as graph:
            Task(bare, trigger_rule="one_failed")()
        self.assertEqual(graph.definition(context())["tasks"][0]["control_rule"], "one_failed")
        self.assertEqual(Task(bare).trigger_rule, "all_success")

    def test_one_failed_invalid_primitives_and_late_declaration_rollback(self):
        declaration = Task(bare, trigger_rule="one_failed")
        with DAG("one_failed_transaction") as graph:
            parent = producer()
            for value in INVALID:
                declaration.trigger_rule = value
                before = state(graph)
                original = dict(vars(declaration))
                with self.subTest(value=value), self.assertRaises(AuthoringError):
                    declaration()
                self.assertEqual(state(graph), before)
                self.assertEqual(vars(declaration), original)
            declaration.trigger_rule = "one_failed"
            parent >> declaration()
        self.assertEqual([path for path, _, _ in graph._calls], ["producer", "bare"])
        for value in INVALID:
            declaration.trigger_rule = value
            before = state(graph)
            with self.subTest(late=value), self.assertRaises(AuthoringError):
                graph.definition(context())
            self.assertEqual(state(graph), before)
        declaration.trigger_rule = "one_failed"
        self.assertEqual(graph.definition(context())["tasks"][-1]["control_rule"], "one_failed")

    def test_one_failed_manifest_override_preserves_input_and_original_declaration(self):
        original = dict(vars(completion))
        manifest = dict(
            dag_id="one_failed_manifest",
            producers=[
                manifest_producer("source", "producer"),
                manifest_producer("report", "completion", after=["source"], trigger_rule="one_failed"),
            ],
        )
        before = copy.deepcopy(manifest)
        definition = definition_from_manifest(manifest, context())
        report = next(item for item in definition["tasks"] if item["path"] == "report")
        self.assertEqual(report["control_rule"], "one_failed")
        self.assertEqual(report["resources"]["cpu_units"], "2")
        self.assertEqual(report["dependency_contract"]["context_fields"], ["runtime_context"])
        self.assertEqual(report["implementation"]["qualname"], "completion.__wrapped__")
        self.assertEqual(definition["edges"][0]["kind"], "CONTROL")
        self.assertEqual(vars(completion), original)
        self.assertEqual(manifest, before)

    def test_one_failed_valid_override_before_late_invalid_override_has_no_partial_state(self):
        original = dict(vars(completion))
        for value in INVALID:
            manifest = dict(
                dag_id="one_failed_late_override",
                producers=[
                    manifest_producer("source", "producer"),
                    manifest_producer("report", "completion", after=["source"], trigger_rule="one_failed"),
                    manifest_producer("late", "completion", trigger_rule=value),
                ],
            )
            before = copy.deepcopy(manifest)
            with patch("flow_sdk.authoring.DAG") as constructor:
                with self.subTest(value=value), self.assertRaises(AuthoringError):
                    definition_from_manifest(manifest, context())
                constructor.assert_not_called()
            self.assertEqual(manifest, before)
            self.assertEqual(vars(completion), original)


    def test_early_completion_constructor_decorator_and_root_are_declaration_only(self):
        for rule in ("one_success", "one_done"):
            for declaration in (Task(bare, trigger_rule=rule), task(trigger_rule=rule)(bare)):
                with self.subTest(rule=rule), DAG("early_completion") as graph:
                    producer() >> declaration()
                definition = graph.definition(context())
                self.assertEqual(definition["tasks"][-1]["control_rule"], rule)
                self.assertEqual(definition["edges"][0]["kind"], "CONTROL")
            with DAG("root_is_not_execution_authority") as graph:
                Task(bare, trigger_rule=rule)()
            self.assertEqual(graph.definition(context())["tasks"][0]["control_rule"], rule)
        self.assertEqual(Task(bare).trigger_rule, "all_success")
        self.assertEqual(task(bare).trigger_rule, "all_success")

    def test_early_completion_primitives_and_late_mutations_preserve_graph(self):
        for rule in ("one_success", "one_done"):
            declaration = Task(bare, trigger_rule=rule)
            with DAG("early_completion_transaction") as graph:
                parent = producer()
                for value in INVALID:
                    with self.subTest(rule=rule, value=value):
                        with self.assertRaises(AuthoringError):
                            Task(bare, trigger_rule=value)
                        with self.assertRaises(AuthoringError):
                            task(trigger_rule=value)(bare)
                        declaration.trigger_rule = value
                        before = state(graph)
                        before_task = dict(vars(declaration))
                        with self.assertRaises(AuthoringError):
                            declaration()
                        self.assertEqual(state(graph), before)
                        self.assertEqual(vars(declaration), before_task)
                declaration.trigger_rule = rule
                parent >> declaration()
            self.assertEqual([path for path, _, _ in graph._calls], ["producer", "bare"])
            for value in INVALID:
                declaration.trigger_rule = value
                before = state(graph)
                before_task = dict(vars(declaration))
                with self.subTest(rule=rule, late=value), self.assertRaises(AuthoringError):
                    graph.definition(context())
                self.assertEqual(state(graph), before)
                self.assertEqual(vars(declaration), before_task)
            declaration.trigger_rule = rule
            self.assertEqual(graph.definition(context())["tasks"][-1]["control_rule"], rule)

    def test_early_completion_manifest_override_preserves_callable_and_input(self):
        original = dict(vars(completion))
        for rule in ("one_success", "one_done"):
            manifest = dict(
                dag_id="early_completion_manifest",
                producers=[
                    manifest_producer("source", "producer"),
                    manifest_producer("report", "completion", after=["source"], trigger_rule=rule),
                ],
            )
            before = copy.deepcopy(manifest)
            definition = definition_from_manifest(manifest, context())
            report = next(item for item in definition["tasks"] if item["path"] == "report")
            self.assertEqual(report["control_rule"], rule)
            self.assertEqual(report["resources"]["cpu_units"], "2")
            self.assertEqual(report["dependency_contract"]["context_fields"], ["runtime_context"])
            self.assertEqual(report["implementation"]["qualname"], "completion.__wrapped__")
            self.assertEqual(definition["edges"][0]["kind"], "CONTROL")
            self.assertEqual(vars(completion), original)
            self.assertEqual(manifest, before)

    def test_early_completion_valid_override_then_invalid_late_override_is_transactional(self):
        original = dict(vars(completion))
        for rule in ("one_success", "one_done"):
            for value in INVALID:
                manifest = dict(
                    dag_id="early_completion_late_override",
                    producers=[
                        manifest_producer("source", "producer"),
                        manifest_producer("report", "completion", after=["source"], trigger_rule=rule),
                        manifest_producer("late", "completion", trigger_rule=value),
                    ],
                )
                before = copy.deepcopy(manifest)
                with patch("flow_sdk.authoring.DAG") as constructor:
                    with self.subTest(rule=rule, value=value), self.assertRaises(AuthoringError):
                        definition_from_manifest(manifest, context())
                    constructor.assert_not_called()
                self.assertEqual(manifest, before)
                self.assertEqual(vars(completion), original)


if __name__ == "__main__":
    unittest.main()
