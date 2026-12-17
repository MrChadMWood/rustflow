"""Focused checks of the placement measurement driver; no installation or database."""

import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from tools import ordinary_placement_measurement as measure

MS = 1_000_000


def synthetic_spans(order, launch=0, gap=10 * MS):
    """Run the DAG serially in `order`, with a fixed dispatch gap after readiness."""
    spans = {}
    clock = launch
    for name in order:
        _, ms, parents = measure.TASKS[name]
        ready = max((spans[parent]["end_ns"] for parent in parents), default=launch)
        start = max(clock, ready) + gap
        spans[name] = {"start_ns": start, "end_ns": start + ms * MS, "pid": 1}
        clock = spans[name]["end_ns"]
    return spans


def assignments(slot_of, incarnation_of=None, generation_of=None):
    rows = {}
    for name in measure.TASKS:
        slot = slot_of(name)
        rows[name] = {"attempt": f"attempt-{name}", "worker_slot": slot,
                      "worker_incarnation": (incarnation_of or (lambda _: f"inc-{slot}"))(name),
                      "admitted_placement_revision": 1}
        if generation_of is not None:
            rows[name]["domain_generation"] = generation_of(name)
    return rows


class PlacementMeasurementTests(unittest.TestCase):
    def test_generated_dag_checks_exact_predecessor_values_and_records_one_span(self):
        stub = SimpleNamespace(task=lambda fn=None, **_: fn if fn is not None else (lambda inner: inner))
        namespace = {}
        previous = Path.cwd()
        with tempfile.TemporaryDirectory() as tmp, patch.dict(measure.TASKS, {
            name: (group, 0, parents) for name, (group, _, parents) in measure.TASKS.items()
        }):
            source, values = measure.make_dag()
            self.assertEqual(values, measure.expected_values())
            with patch.dict(sys.modules, {"flow_sdk.local": stub}):
                exec(compile(source, "dag.py", "exec"), namespace)
            os.chdir(tmp)
            try:
                Path(measure.TRACE_DIR).mkdir()
                results = {}
                for name, (_, _, parents) in measure.TASKS.items():
                    results[name] = namespace[name](*(results[parent] for parent in parents))
                self.assertEqual(results, values)
                spans = measure.parse_trace(Path(measure.TRACE_DIR))
                self.assertEqual(spans.keys(), measure.TASKS.keys())
                with self.assertRaisesRegex(ValueError, "unexpected predecessor"):
                    namespace["c_m"](0, None)
                with self.assertRaisesRegex(ValueError, "unexpected predecessor"):
                    namespace["h_j0"](values["h_m0"], values["h_m1"], True)
                # The failed calls wrote no span; a second body is a duplicate execution.
                namespace["c_t"](values["c_m"])
                with self.assertRaisesRegex(AssertionError, "c_t: task body ran 2 times"):
                    measure.parse_trace(Path(measure.TRACE_DIR))
            finally:
                os.chdir(previous)

    def test_object_workloads_decode_each_predecessor_and_vary_codec_and_size(self):
        stub = SimpleNamespace(task=lambda fn=None, **_: fn if fn is not None else (lambda inner: inner))
        self.assertEqual({spec[0] for spec in measure.WORKLOADS.values() if spec},
                         {"json", "pickle", "custom"})
        self.assertGreater(len({spec[1] for spec in measure.WORKLOADS.values() if spec}), 1)
        previous = Path.cwd()
        for workload in ("json-1k", "custom-1m"):
            namespace = {}
            with tempfile.TemporaryDirectory() as tmp, patch.dict(measure.TASKS, {
                name: (group, 0, parents) for name, (group, _, parents) in measure.TASKS.items()
            }):
                source, values = measure.make_dag(workload)
                codec, size = measure.WORKLOADS[workload]
                self.assertIn(repr(measure.CODECS[codec]), source.decode())
                self.assertTrue(all(len(value["blob"]) == size for value in values.values()))
                self.assertTrue(all(value["task"] == name for name, value in values.items()))
                with patch.dict(sys.modules, {"flow_sdk.local": stub}):
                    exec(compile(source, "dag.py", "exec"), namespace)
                os.chdir(tmp)
                try:
                    Path(measure.TRACE_DIR).mkdir()
                    results = {}
                    for name, (_, _, parents) in measure.TASKS.items():
                        results[name] = namespace[name](*(results[parent] for parent in parents))
                    self.assertEqual(results, values)
                    self.assertEqual(measure.parse_trace(Path(measure.TRACE_DIR)).keys(), measure.TASKS.keys())
                    wrong = {**values["c_m"], "blob": values["c_m"]["blob"][:-1] + "!"}
                    with self.assertRaisesRegex(ValueError, "unexpected predecessor"):
                        namespace["c_t"](wrong)
                finally:
                    os.chdir(previous)

    def test_object_report_decodes_retained_bytes_and_counts_traffic(self):
        import hashlib
        import marshal
        import pickle
        _, values = measure.make_dag("pickle-1m")
        values = {name: {**value, "blob": value["blob"][:64]} for name, value in values.items()}
        with tempfile.TemporaryDirectory() as tmp:
            cas = Path(tmp)
            workspace = "workspace:r128:" + "0" * 32
            (cas / workspace).mkdir()

            def report(encode, codec):
                tasks = {}
                for name, value in values.items():
                    data = encode(value)
                    digest = hashlib.sha256(data).hexdigest()
                    (cas / workspace / f"blob-{digest}").write_bytes(data)
                    tasks[name] = {"status": "succeeded", "worker": "w", "object": {
                        "artifact": {"format": "artifact-ref-v1", "backend": "local", "workspace_id": workspace,
                                     "blob_digest": f"sha256:{digest}", "byte_count": str(len(data))},
                        "codec": measure.CODECS[codec]}}
                return {"version": 1, "tasks": tasks, "placement_revision": 1}

            sizes = measure.check_report(report(pickle.dumps, "pickle"), values, 1, "pickle-1m", cas)
            self.assertEqual(sizes.keys(), values.keys())
            flow = measure.traffic(sizes)
            self.assertEqual(flow["bytes_written"], sum(sizes.values()))
            edges = sum(len(parents) for _, _, parents in measure.TASKS.values())
            self.assertEqual(flow["bytes_read_by_inputs"] > flow["bytes_written"], edges > len(values))
            self.assertIsNone(measure.traffic({}))
            measure.check_report(report(lambda v: marshal.dumps(v, 4), "custom"), values, 1, "custom-1m", cas)
            with self.assertRaisesRegex(AssertionError, "wrong retained codec"):
                measure.check_report(report(pickle.dumps, "pickle"), values, 1, "custom-1m", cas)
            altered = report(pickle.dumps, "pickle")
            other = pickle.dumps({**values["c_t"], "n": -1})
            digest = hashlib.sha256(other).hexdigest()
            (cas / workspace / f"blob-{digest}").write_bytes(other)
            altered["tasks"]["c_t"]["object"]["artifact"].update(
                blob_digest=f"sha256:{digest}", byte_count=str(len(other)))
            with self.assertRaisesRegex(AssertionError, "decodes to a different value"):
                measure.check_report(altered, values, 1, "pickle-1m", cas)
            with self.assertRaisesRegex(AssertionError, "expected one managed object"):
                measure.check_report({**altered, "tasks": {**altered["tasks"], "c_t": {
                    "status": "succeeded", "worker": "w", "value": 1}}}, values, 1, "pickle-1m", cas)

    def test_workload_is_skewed_and_values_keep_false_none_and_integers(self):
        _, values = measure.make_dag()
        self.assertIs(values["c_r0"], False)
        self.assertIsNone(values["c_r1"])
        self.assertTrue(all(type(values[name]) is int for name in measure.TASKS if name.startswith("h_")))
        hot = sum(ms for group, ms, _ in measure.TASKS.values() if group == "hot")
        cold = sum(ms for group, ms, _ in measure.TASKS.values() if group == "cold")
        self.assertGreater(hot, 4 * cold)
        self.assertTrue(all(parent in measure.TASKS and measure.TASKS[parent][0] == group
                            for group, _, parents in measure.TASKS.values() for parent in parents))

    def test_policies_share_groups_and_profiles_and_cover_each_task_once(self):
        configs = {mode: measure.placement(mode) for mode in ("single", "shared", "affinity", "owned")}
        self.assertEqual(configs["single"]["profiles"], {"a": {}})
        for mode in ("shared", "affinity", "owned"):
            self.assertEqual(configs[mode]["groups"], configs["single"]["groups"])
            self.assertEqual(configs[mode]["profiles"], {"a": {}, "b": {}})
        self.assertNotIn("prefer", configs["owned"])
        self.assertNotIn("domains", configs["affinity"])
        self.assertEqual(configs["affinity"]["prefer"], {
            name: "a" if group == "hot" else "b" for name, (group, _, _) in measure.TASKS.items()})
        members = [task for domain in configs["owned"]["domains"].values()
                   for selector in domain["members"]["groups"]
                   for task in configs["owned"]["groups"][selector["name"]]["tasks"]]
        self.assertCountEqual(members, measure.TASKS)
        with self.assertRaises(AssertionError):
            measure.placement("exclusive")

    def test_nearest_rank_percentiles(self):
        values = list(range(1, 101))
        self.assertEqual([measure.percentile(values, q) for q in (50, 95, 99, 100)], [50, 95, 99, 100])
        self.assertEqual(measure.percentile([7, 1, 3], 50), 3)
        self.assertEqual(measure.percentile([7, 1, 3], 99), 7)
        self.assertEqual(measure.distribution([]), {"n": 0})
        with self.assertRaises(AssertionError):
            measure.percentile([], 50)

    def test_timeline_measures_readiness_from_the_later_predecessor_and_slot_skew(self):
        order = list(measure.TASKS)
        spans = synthetic_spans(order, launch=100 * MS)
        rows = assignments(lambda name: "a" if name.startswith("h_") else "b")
        metrics = measure.timeline(spans, rows, 100 * MS, spans["c_t"]["end_ns"] + 5 * MS)
        self.assertEqual(metrics["tasks"]["h_r0"]["ready_to_body_ns"], 10 * MS)
        self.assertEqual(metrics["tasks"]["c_t"]["ready_to_body_ns"], 10 * MS)
        # h_j0 is ready when h_m2, its later predecessor, ends; serial queueing
        # behind h_m3..h_m5 (430 ms of bodies and three 10 ms gaps) counts too.
        self.assertEqual(metrics["tasks"]["h_j0"]["ready_to_body_ns"], 470 * MS)
        self.assertEqual(metrics["after_last_body_ns"], 5 * MS)
        self.assertEqual(metrics["slots"]["a"]["busy_ns"], 1370 * MS)
        self.assertEqual(metrics["slots"]["b"]["busy_ns"], 220 * MS)
        self.assertEqual(metrics["groups"]["hot"]["busy_ns"], 1370 * MS)
        self.assertEqual(len(metrics["dependent_ready_to_body_ns"]), 10)
        self.assertEqual(len(metrics["root_launch_to_body_ns"]), 6)
        # A root that starts after earlier serial work reports its whole wait since launch.
        self.assertEqual(metrics["tasks"]["c_r0"]["ready_to_body_ns"],
                         spans["c_r0"]["start_ns"] - 100 * MS)

    def test_owned_placement_and_takeover_generations_are_checked(self):
        hot = [name for name in measure.TASKS if name.startswith("h_")]
        before = set(hot[:4])
        rows = assignments(lambda name: "a" if name in hot else "b",
                           lambda name: "old-a" if name in before else ("new-a" if name in hot else "old-b"),
                           lambda name: 1 if name in before or name.startswith("c_") else 2)
        tasks = {name: {**row, "group": measure.TASKS[name][0]} for name, row in rows.items()}
        measure.check_placement("owned", True, tasks, {"old-a", "old-b"})
        wrong = {**tasks, "h_j1": {**tasks["h_j1"], "worker_incarnation": "old-a"}}
        with self.assertRaisesRegex(AssertionError, "wrong owner incarnation"):
            measure.check_placement("owned", True, wrong, {"old-a", "old-b"})
        stray = {**tasks, "c_t": {**tasks["c_t"], "worker_slot": "a"}}
        with self.assertRaisesRegex(AssertionError, "outside its owner"):
            measure.check_placement("owned", False, stray, set())
        with self.assertRaisesRegex(AssertionError, "single-worker"):
            measure.check_placement("single", False, tasks, set())
        with self.assertRaisesRegex(AssertionError, "unowned treatment"):
            measure.check_placement("shared", False, tasks, set())

    def test_takeover_boundary_uses_recorded_incarnations(self):
        order = list(measure.TASKS)
        spans = synthetic_spans(order)
        rows = assignments(lambda _: "a", lambda name: "old" if order.index(name) < 5 else "new")
        trigger = spans[order[3]]["end_ns"]
        result = measure.takeover_metrics(rows, spans, {"old"}, trigger, spans[order[-1]]["end_ns"])
        self.assertEqual(result["tasks_by_original_incarnations"], 5)
        self.assertEqual(result["tasks_by_replacement_incarnations"], 11)
        self.assertEqual(result["original_bodies_started_after_trigger"], 1)
        self.assertEqual(result["last_original_body_end_to_first_replacement_body_ns"], 10 * MS)
        with self.assertRaisesRegex(AssertionError, "both sides"):
            measure.takeover_metrics(rows, spans, {"old", "new"}, trigger, spans[order[-1]]["end_ns"])


if __name__ == "__main__":
    unittest.main()
