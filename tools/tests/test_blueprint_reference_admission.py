"""Pre-growth reference retention/adaptation under one expansion allowance."""

import unittest
from unittest.mock import patch

from flow_sdk import DAG, TaskGroup
from flow_sdk import blueprint as b
from flow_sdk.authoring import AuthoringError, _active
from test_blueprint_boundaries import value_task
import test_blueprint_transactions as transactions
from test_keyed_map_authoring import state, rows, mapped


class ReferenceAdmission(unittest.TestCase):
    registry = transactions.BlueprintTransactions.registry
    expand = transactions.BlueprintTransactions.expand

    def test_one_task_selector_exact_tracker_bound_and_caught_one_over(self):
        registry = self.registry()
        for overflow in (False, True):
            with (
                self.subTest(overflow=overflow),
                DAG("tracking") as graph,
                b.prepared_permission({}, budget={"depth": "2", "work": "60"}),
            ):
                before = state(graph)

                def build(*args):
                    value = value_task(1)
                    candidate = _active.get()
                    # 39 preparation (including the generated-predecessor
                    # field and list copy) + 9 admission/literal + 1 group handle
                    # + 2 argument-map + 1 task handle = 52 of 60 units.
                    self.assertEqual(b._budget.get()["work"], 8)
                    initial = len(candidate._blueprint_references)
                    selector_count = 8 if overflow else 7
                    for _ in range(selector_count):
                        value.output("result")  # caller does not retain handles
                    self.assertEqual(
                        len(candidate._blueprint_references), initial + selector_count
                    )
                    self.assertEqual(b._budget.get()["work"], 8 - selector_count)
                    if overflow:
                        for _ in range(3):
                            with self.assertRaisesRegex(
                                AuthoringError, "AUTHORING_RESOURCE_LIMIT"
                            ):
                                value.output("result")
                            self.assertEqual(
                                len(candidate._blueprint_references), initial + selector_count
                            )
                            self.assertEqual(b._budget.get()["work"], 0)
                    return {"wrong": value}

                with patch.object(b.Registry, "_function", return_value=build):
                    with self.assertRaisesRegex(
                        AuthoringError,
                        "AUTHORING_RESOURCE_LIMIT"
                        if overflow
                        else "BLUEPRINT_OUTPUT_MISMATCH",
                    ):
                        self.expand(registry)
                self.assertEqual(state(graph), before)
                self.assertEqual(b._budget.get()["work"], 0)
                with patch.object(
                    b._ExpansionGraph, "__init__", side_effect=AssertionError("copy")
                ):
                    with self.assertRaisesRegex(
                        AuthoringError, "AUTHORING_RESOURCE_LIMIT"
                    ):
                        self.expand(registry)

    def test_selectors_and_group_members_use_the_same_tracker(self):
        registry = self.registry()
        escaped = []
        with DAG("selectors") as graph, b.prepared_permission({}):

            def build(*args):
                value = value_task(1)
                candidate = _active.get()
                mapped_value = value.mapped("partition_mapping:sha256:" + "1" * 64)
                collection = value.collect()
                for select, entries in [
                    (lambda: value.output("result"), 1),
                    (lambda: value.mapped("partition_mapping:sha256:" + "1" * 64), 1),
                    (lambda: value.collect(), 1),
                    (lambda: mapped_value.output("result"), 2),
                    (lambda: collection.output("result"), 0),
                ]:
                    count = len(candidate._blueprint_references)
                    work = b._budget.get()["work"]
                    escaped.append(select())
                    self.assertEqual(
                        len(candidate._blueprint_references), count + entries
                    )
                    self.assertEqual(b._budget.get()["work"], work - entries)
                count = len(candidate._blueprint_references)
                with TaskGroup("group") as group:
                    value_task(2)
                # Group handle, task handle, and group-owned member handle.
                self.assertEqual(len(candidate._blueprint_references), count + 3)
                escaped.append(group)
                return {"result": value}

            with patch.object(b.Registry, "_function", return_value=build):
                self.expand(registry)
            for handle in escaped:
                self.assertIs(handle._dag, graph)
                handle._validate()

    def test_oversized_control_refuses_before_adaptation_and_fitting_batch_charges(
        self,
    ):
        registry = self.registry()
        with DAG("control") as graph, b.prepared_permission({}):
            left, right = value_task(1), value_task(2)
            before = state(graph)
            edges = graph._edges

            def build(*args):
                candidate = _active.get()
                oversized = [right] * (candidate._budget.edges + 1)
                remaining = b._budget.get()["work"]
                with (
                    patch.object(
                        candidate,
                        "_blueprint_reference",
                        wraps=candidate._blueprint_reference,
                    ) as adapt,
                    patch.object(
                        candidate,
                        "_blueprint_reference_batch",
                        wraps=candidate._blueprint_reference_batch,
                    ) as batch,
                    patch.object(b.copy, "copy", wraps=b.copy.copy) as copied,
                ):
                    for _ in range(3):
                        with self.assertRaisesRegex(
                            AuthoringError, "AUTHORING_RESOURCE_LIMIT"
                        ):
                            left >> oversized
                    adapt.assert_not_called()
                    batch.assert_not_called()
                    copied.assert_not_called()
                    # Rejected length checks are O(1), with no SDK adaptation work.
                    self.assertEqual(b._budget.get()["work"], remaining)
                    left >> [right]
                    self.assertEqual(copied.call_count, 2)
                    self.assertEqual(batch.call_count, 1)
                    self.assertEqual(b._budget.get()["work"], remaining - 4)
                self.assertEqual(state(graph), before)
                self.assertIs(graph._edges, edges)
                return {"result": value_task(3)}

            with patch.object(b.Registry, "_function", return_value=build):
                self.expand(registry)
            self.assertEqual(len(graph._edges), 1)
            self.assertEqual(edges, [])

    def test_nested_caught_selector_exhaustion_does_not_refund(self):
        registry = self.registry()
        with (
            DAG("nested") as graph,
            b.prepared_permission({}, budget={"depth": "2", "work": "180"}),
        ):
            before = state(graph)

            def inner(*args):
                value = value_task(1)
                candidate = _active.get()
                count = len(candidate._blueprint_references)
                remaining = b._budget.get()["work"]
                for _ in range(remaining):
                    value.output("result")
                for _ in range(2):
                    with self.assertRaisesRegex(
                        AuthoringError, "AUTHORING_RESOURCE_LIMIT"
                    ):
                        value.collect()
                self.assertEqual(
                    len(candidate._blueprint_references), count + remaining
                )
                return {"wrong": value}

            def outer(*args):
                value = value_task(0)
                with self.assertRaisesRegex(AuthoringError, "AUTHORING_RESOURCE_LIMIT"):
                    self.expand(registry)
                self.assertEqual(b._budget.get()["work"], 0)
                count = len(_active.get()._blueprint_references)
                with self.assertRaisesRegex(AuthoringError, "AUTHORING_RESOURCE_LIMIT"):
                    value.mapped("partition_mapping:sha256:" + "1" * 64)
                self.assertEqual(len(_active.get()._blueprint_references), count)
                return {"wrong": value}

            with patch.object(
                b.Registry,
                "_function",
                side_effect=lambda d: outer if d["callable"] == "outer" else inner,
            ):
                with self.assertRaisesRegex(AuthoringError, "AUTHORING_RESOURCE_LIMIT"):
                    self.expand(registry, "outer")
            self.assertEqual(state(graph), before)

    def test_task_keyed_and_input_callers_share_central_copy_admission(self):
        registry = self.registry()
        with DAG("callers") as graph, b.prepared_permission({}):
            local, source = value_task(0), rows()

            def build(*args):
                candidate = _active.get()
                with patch.object(b.copy, "copy", wraps=b.copy.copy) as copied:
                    work = b._budget.get()["work"]
                    b.Registry._input(local, candidate, [4096, 16384])
                    copied.assert_not_called()
                    self.assertEqual(b._budget.get()["work"], work - 1)
                    value = value_task(local)
                    self.assertEqual(copied.call_count, 1)
                    template = mapped()
                    work = b._budget.get()["work"]
                    graph.keyed_map(template, source, input_names=["item"])
                    self.assertEqual(copied.call_count, 2)
                    self.assertEqual(b._budget.get()["work"], work - 1)
                    # Exhaust only through admitted public output selection.
                    for _ in range(b._budget.get()["work"]):
                        value.output("result")
                    for _ in range(2):
                        with self.assertRaisesRegex(
                            AuthoringError, "AUTHORING_RESOURCE_LIMIT"
                        ):
                            graph.keyed_map(template, source, input_names=["item"])
                    self.assertEqual(copied.call_count, 2)
                return {"wrong": value}

            with patch.object(b.Registry, "_function", return_value=build):
                with self.assertRaisesRegex(AuthoringError, "AUTHORING_RESOURCE_LIMIT"):
                    self.expand(registry)
            self.assertEqual(graph._keyed_expansions, [])
