#!/usr/bin/env python3
"""Bounded semantic probes for the Rustflow DataOps architecture report.

These are independent reference models, NOT Rustflow implementation tests,
filesystem crash tests, provider qualification, or performance evidence.
Requires Python 3.10+ and IANA timezone data for America/Los_Angeles.
Run: python reference_models.py --output reference_results.json
"""
from __future__ import annotations
import argparse
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
from itertools import permutations, product
import json
from pathlib import Path
import unittest
from zoneinfo import ZoneInfo

class Truth(Enum):
    FALSE = 0
    UNKNOWN = 1
    TRUE = 2

def and3(values: tuple[Truth, ...]) -> Truth:
    return min(values, key=lambda x: x.value) if values else Truth.TRUE

def or3(values: tuple[Truth, ...]) -> Truth:
    return max(values, key=lambda x: x.value) if values else Truth.FALSE

def not3(value: Truth) -> Truth:
    return Truth(2 - value.value)

def ready(values: tuple[Truth, ...], *, discovery_complete: bool,
          allow_empty: bool = False) -> bool:
    return discovery_complete and (bool(values) or allow_empty) and and3(values) is Truth.TRUE

@dataclass
class Publication:
    head: str = "event-0"
    values: dict[str, int] = field(default_factory=lambda: {"A": 0, "B": 0})
    receipts: dict[str, tuple[str, str]] = field(default_factory=dict)
    sequence: int = 0

    def commit(self, intent: str, parent: str, updates: dict[str, int]) -> str:
        # Intent digest is a model serialization, not a proposed product identity.
        digest = json.dumps([parent, updates], sort_keys=True)
        if intent in self.receipts:
            old_digest, receipt = self.receipts[intent]
            if old_digest != digest:
                raise ValueError("INTENT_COLLISION")
            return receipt
        if parent != self.head:
            raise ValueError("STALE_PLAN")
        self.sequence += 1
        self.values.update(updates)
        self.head = f"event-{self.sequence}"
        self.receipts[intent] = (digest, self.head)
        return self.head

class SemanticProbes(unittest.TestCase):
    def test_truth_algebra_exhaustive(self) -> None:
        for a, b, c in product(Truth, repeat=3):
            self.assertEqual(and3((a, and3((b, c)))), and3((and3((a, b)), c)))
            self.assertEqual(or3((a, or3((b, c)))), or3((or3((a, b)), c)))
            self.assertEqual(not3(and3((a, b))), or3((not3(a), not3(b))))
        self.assertIs(not3(Truth.UNKNOWN), Truth.UNKNOWN)

    def test_partition_quantifier_counterexamples(self) -> None:
        differences = []
        for a1, a2, b1, b2 in product(Truth, repeat=4):
            each_asset_has_one = and3((or3((a1, a2)), or3((b1, b2))))
            every_required_partition = and3((a1, a2, b1, b2))
            if each_asset_has_one is Truth.TRUE and every_required_partition is not Truth.TRUE:
                differences.append((a1.name, a2.name, b1.name, b2.name))
        self.assertTrue(differences)
        self.assertIn(("TRUE", "FALSE", "TRUE", "FALSE"), differences)

    def test_empty_and_partial_discovery(self) -> None:
        self.assertFalse(ready((), discovery_complete=True))
        self.assertFalse(ready((), discovery_complete=False, allow_empty=True))
        self.assertTrue(ready((), discovery_complete=True, allow_empty=True))
        self.assertFalse(ready((Truth.TRUE,), discovery_complete=False))
        self.assertFalse(ready((Truth.TRUE, Truth.UNKNOWN), discovery_complete=True))

    def test_conflicting_candidates_all_orders(self) -> None:
        for order in permutations(("A", "B")):
            state = Publication()
            state.commit(order[0], "event-0", {order[0]: 1})
            with self.assertRaisesRegex(ValueError, "STALE_PLAN"):
                state.commit(order[1], "event-0", {order[1]: 1})
            self.assertEqual(sum(state.values.values()), 1)

    def test_lost_ack_does_not_rewind(self) -> None:
        state = Publication()
        first = state.commit("first", "event-0", {"A": 1})
        second = state.commit("second", first, {"B": 1})
        self.assertEqual(state.commit("first", "event-0", {"A": 1}), first)
        self.assertEqual(state.head, second)
        with self.assertRaisesRegex(ValueError, "INTENT_COLLISION"):
            state.commit("first", "event-0", {"A": 2})

    def test_rollback_aba_rejected(self) -> None:
        state = Publication()
        first = state.commit("first", "event-0", {"A": 1})
        state.commit("rollback", first, {"A": 0})
        self.assertEqual(state.values, {"A": 0, "B": 0})
        with self.assertRaisesRegex(ValueError, "STALE_PLAN"):
            state.commit("old-plan", "event-0", {"B": 1})

    def test_disjoint_write_skew_counterexample(self) -> None:
        # Contract: A + B <= 1. Two writers validate against the same old state.
        old = {"A": 0, "B": 0}
        candidate_a = {**old, "A": 1}
        candidate_b = {**old, "B": 1}
        self.assertLessEqual(sum(candidate_a.values()), 1)
        self.assertLessEqual(sum(candidate_b.values()), 1)
        write_only_merge = {**candidate_a, "B": candidate_b["B"]}
        self.assertGreater(sum(write_only_merge.values()), 1)
        # Replanning after A commits must re-evaluate B's cross-asset contract.
        self.assertFalse(sum({**candidate_a, "B": 1}.values()) <= 1)

    def test_membership_phantom_counterexample(self) -> None:
        checked = {"tenant-a": Truth.TRUE}
        expected_at_plan = {"tenant-a"}
        expected_at_commit = {"tenant-a", "tenant-b"}
        self.assertTrue(all(checked.get(k) is Truth.TRUE for k in expected_at_plan))
        self.assertFalse(all(checked.get(k) is Truth.TRUE for k in expected_at_commit))

    def test_cursor_outbox_atomicity_model(self) -> None:
        # Five conceptual crash cuts: before work, prepared, before commit,
        # committed, acknowledged. Only durable transaction boundary matters.
        for cut in range(5):
            committed = cut >= 3
            cursor, requests = ((1, {"event-1"}) if committed else (0, set()))
            if cursor == 0:  # replay uncommitted event
                requests.add("event-1")
                cursor = 1
            self.assertEqual((cursor, requests), (1, {"event-1"}))
        # Naive separate cursor commit loses work at this cut.
        naive_cursor, naive_requests = 1, set()
        self.assertNotIn("event-1", naive_requests)
        self.assertEqual(naive_cursor, 1)

    def test_persistent_condition_demand_dedup(self) -> None:
        requests: set[tuple[str, str, str]] = set()
        attempts: dict[tuple[str, str, str], int] = {}
        key = ("policy-v1", "asset/day-1", "source-version-7")
        for _ in range(1000):
            requests.add(key)
            attempts[key] = min(attempts.get(key, 0) + 1, 3)
        self.assertEqual(len(requests), 1)
        self.assertEqual(attempts[key], 3)
        requests.add(("policy-v1", "asset/day-1", "source-version-8"))
        self.assertEqual(len(requests), 2)

    def test_indistinguishable_remote_worlds(self) -> None:
        worlds = [("applied", "response-lost"), ("not-applied", "response-lost")]
        observations = {observation for _, observation in worlds}
        self.assertEqual(len(observations), 1)
        self.assertEqual({effect for effect, _ in worlds}, {"applied", "not-applied"})
        # No deterministic response-only classifier can certify either outcome.

    def test_reverse_window_mapping_against_enumeration(self) -> None:
        cases = 0
        for horizon in range(1, 31):
            for width in range(1, 11):
                consumers = range(horizon)
                for changed_day in range(horizon):
                    brute = {d for d in consumers if changed_day in range(max(0, d-width+1), d+1)}
                    inverse = set(range(changed_day, min(horizon, changed_day+width)))
                    self.assertEqual(brute, inverse)
                    cases += 1
        self.assertEqual(cases, 4650)

    def test_same_cohort_join(self) -> None:
        events = {("A", "day-1"), ("B", "day-2")}
        self.assertEqual({asset for asset, _ in events}, {"A", "B"})
        self.assertFalse(any({("A", day), ("B", day)} <= events for day in ("day-1", "day-2")))

    def test_dst_calendar_boundaries(self) -> None:
        zone = ZoneInfo("America/Los_Angeles")
        for day, hours in ((datetime(2026, 3, 8), 23), (datetime(2026, 11, 1), 25)):
            start = day.replace(tzinfo=zone).astimezone(timezone.utc)
            stop = (day + timedelta(days=1)).replace(tzinfo=zone).astimezone(timezone.utc)
            self.assertEqual((stop-start).total_seconds()/3600, hours)

    def test_lagged_asset_self_dependency(self) -> None:
        # The logical asset has a self edge; instantiated dates form a DAG.
        indegree = {d: 0 if d == 0 else 1 for d in range(10)}
        ready_nodes = [0]
        seen = []
        while ready_nodes:
            node = ready_nodes.pop()
            seen.append(node)
            if node+1 in indegree:
                indegree[node+1] -= 1
                if indegree[node+1] == 0:
                    ready_nodes.append(node+1)
        self.assertEqual(seen, list(range(10)))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("reference_results.json"))
    args = parser.parse_args()
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(SemanticProbes)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    quantifier_differences = sum(
        and3((or3((a, b)), or3((c, d)))) is Truth.TRUE
        and and3((a, b, c, d)) is not Truth.TRUE
        for a, b, c, d in product(Truth, repeat=4)
    )
    record = {
        "evidence_class": "INDEPENDENT_BOUNDED_REFERENCE_MODELS_ONLY",
        "product_runtime_tested": False,
        "provider_contracts_tested": False,
        "durable_crash_atomicity_tested": False,
        "performance_measured": False,
        "tests_run": result.testsRun,
        "failures": len(result.failures), "errors": len(result.errors),
        "successful": result.wasSuccessful(),
        "enumerated_truth_triples": 27,
        "enumerated_partition_truth_vectors": 81,
        "vectors_where_any_per_asset_wrongly_satisfies_all_partitions": quantifier_differences,
        "reverse_window_cases": 4650,
        "persistent_condition_evaluations": 1000,
        "counterexamples": [
            "Disjoint asset writes can violate a shared acceptance invariant.",
            "Validating recorded members does not validate newly required members.",
            "A separately advanced event cursor can lose a dispatch request.",
            "A lost submit response cannot distinguish applied from not-applied.",
            "One event per asset does not imply matching partition cohorts.",
            "A logical asset self-edge need not be a cycle in partition instances."
        ]
    }
    args.output.write_text(json.dumps(record, indent=2)+"\n", encoding="utf-8")
    return 0 if result.wasSuccessful() else 1

if __name__ == "__main__":
    raise SystemExit(main())
