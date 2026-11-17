"""Public graph mutation and pre-growth admission across private expansion."""

import copy
import unittest
from unittest.mock import patch

from flow_sdk import DAG
from flow_sdk import blueprint as b
from flow_sdk.authoring import AuthoringError, _active
from test_blueprint_boundaries import value_task
from test_blueprints import manifests
from test_keyed_map_authoring import rows, mapped, state


class BlueprintTransactions(unittest.TestCase):
    def registry(self):
        inner = manifests("sha256:" + "1" * 64)[1]
        outer = copy.deepcopy(inner)
        outer["name"] = "outer"
        outer["builder"]["implementation"]["callable"] = "outer"
        return b.Registry([inner, outer])

    def expand(self, registry, name="python_four"):
        return registry.instantiate(
            "local." + name + "@v1",
            instance_id="one",
            config={},
            inputs={},
            construction_inputs={},
        )

    def test_caller_keyed_map_nested_success_and_late_failure(self):
        registry = self.registry()
        for nested in (False, True):
            for succeeds in (False, True):
                with (
                    self.subTest(nested=nested, succeeds=succeeds),
                    DAG("keyed") as graph,
                    b.prepared_permission({}),
                ):
                    source, template = rows(), mapped()
                    before = state(graph)
                    edges, keyed = graph._edges, graph._keyed_expansions

                    def inner(*args):
                        self.assertIs(
                            graph.keyed_map(template, source, input_names=["item"]),
                            template,
                        )
                        self.assertEqual(state(graph), before)
                        self.assertIs(graph._edges, edges)
                        self.assertIs(graph._keyed_expansions, keyed)
                        value = value_task(1)
                        return {"result" if succeeds else "wrong": value}

                    def outer(*args):
                        return self.expand(registry)

                    with patch.object(
                        b.Registry,
                        "_function",
                        side_effect=lambda d: outer
                        if d["callable"] == "outer"
                        else inner,
                    ):
                        if succeeds:
                            self.expand(registry, "outer" if nested else "python_four")
                            self.assertEqual(len(graph._keyed_expansions), 1)
                            self.assertEqual(
                                graph._keyed_expansions[0]["task_path"],
                                template.task_path,
                            )
                            self.assertEqual(len(graph._edges), 1)
                            template._validate()
                        else:
                            with self.assertRaisesRegex(
                                AuthoringError, "BLUEPRINT_OUTPUT_MISMATCH"
                            ):
                                self.expand(
                                    registry, "outer" if nested else "python_four"
                                )
                            self.assertEqual(state(graph), before)
                        self.assertEqual(edges, before["_edges"])
                        self.assertEqual(keyed, before["_keyed_expansions"])

    def test_foreign_receiver_and_context_exit_refuse_without_parent_mutation(self):
        registry = self.registry()
        with DAG("foreign") as foreign:
            source, template = rows(), mapped()
        before_foreign = state(foreign)
        with DAG("local") as graph, b.prepared_permission({}):
            before = state(graph)

            def inner(*args):
                for operation in (
                    lambda: foreign.keyed_map(template, source, input_names=[]),
                    lambda: graph.__exit__(),
                    lambda: graph.__enter__(),
                ):
                    with self.assertRaisesRegex(
                        AuthoringError, "INVALID_AUTHORING_DEFINITION"
                    ):
                        operation()
                return {"result": value_task(1)}

            with patch.object(b.Registry, "_function", return_value=inner):
                self.expand(registry)
            self.assertEqual(state(foreign), before_foreign)
            self.assertEqual(graph._token, before["_token"])

    def test_caller_receiver_accepts_new_candidate_and_existing_parent_handles(self):
        registry = self.registry()
        with DAG("new_handles") as graph, b.prepared_permission({}):
            source = rows()

            def inner(*args):
                template = mapped()
                self.assertIs(
                    graph.keyed_map(template, source, input_names=["item"]), template
                )
                return {"result": value_task(1)}

            with patch.object(b.Registry, "_function", return_value=inner):
                self.expand(registry)
            self.assertEqual(graph._keyed_expansions[0]["task_path"], "one/process")

    def test_exhausted_populated_and_nested_preparation_never_copies(self):
        registry = self.registry()
        with DAG("populated") as graph, b.prepared_permission({}):
            for i in range(30):
                value_task(i)
            before = state(graph)
            for remaining in (0, 1):
                b._budget.get()["work"] = remaining
                with patch.object(
                    b._ExpansionGraph, "__init__", side_effect=AssertionError("copied")
                ) as constructor:
                    for _ in range(3):
                        with self.assertRaisesRegex(
                            AuthoringError, "AUTHORING_RESOURCE_LIMIT"
                        ):
                            self.expand(registry)
                    constructor.assert_not_called()
                self.assertEqual(state(graph), before)
        with DAG("nested"), b.prepared_permission({}):

            def outer(*args):
                b._budget.get()["work"] = 1
                with patch.object(
                    b._ExpansionGraph, "__init__", side_effect=AssertionError("copied")
                ) as constructor:
                    for _ in range(2):
                        with self.assertRaisesRegex(
                            AuthoringError, "AUTHORING_RESOURCE_LIMIT"
                        ):
                            self.expand(registry)
                    constructor.assert_not_called()
                return {"result": value_task(1)}

            with patch.object(b.Registry, "_function", return_value=outer):
                with self.assertRaisesRegex(AuthoringError, "AUTHORING_RESOURCE_LIMIT"):
                    self.expand(registry, "outer")
            self.assertEqual(_active.get()._calls, [])

    def test_recursion_and_argument_errors_precede_preparation_admission(self):
        registry = self.registry()
        with DAG("precedence"), b.prepared_permission({}):
            b._budget.get()["work"] = 0
            token = b._expanding.set(("local.python_four@v1",))
            try:
                with patch.object(
                    b._ExpansionGraph, "__init__", side_effect=AssertionError("copied")
                ):
                    with self.assertRaisesRegex(AuthoringError, "BLUEPRINT_RECURSION"):
                        self.expand(registry)
                    with self.assertRaisesRegex(
                        AuthoringError, "INVALID_AUTHORING_DEFINITION"
                    ):
                        registry.instantiate(
                            "local.python_four@v1",
                            instance_id=None,
                            config={},
                            inputs={},
                            construction_inputs={},
                        )
            finally:
                b._expanding.reset(token)

    def test_observer_install_preparation_failure_keeps_parent_and_discards_draft(self):
        from flow_sdk._locations import CallLocations

        observer = CallLocations.__new__(CallLocations)
        observer.calls, observer.count = {}, 0
        registry = self.registry()
        with DAG("observer") as graph, b.prepared_permission({}):
            before = state(graph)
            token = b._locations.set(observer)

            def build(*args):
                value = value_task(1)
                observer.calls[value._dag] = {value.task_path: {"observed": True}}
                observer.count += 1
                return {"result": value}

            try:
                with (
                    patch.object(b.Registry, "_function", return_value=build),
                    patch.object(
                        observer,
                        "prepare_install",
                        side_effect=AuthoringError("AUTHORING_RESOURCE_LIMIT"),
                    ),
                ):
                    with self.assertRaisesRegex(
                        AuthoringError, "AUTHORING_RESOURCE_LIMIT"
                    ):
                        self.expand(registry)
                self.assertEqual(state(graph), before)
                self.assertEqual(observer.calls, {})
                self.assertEqual(observer.count, 1)
                self.assertLess(b._budget.get()["work"], 1024)
            finally:
                b._locations.reset(token)
