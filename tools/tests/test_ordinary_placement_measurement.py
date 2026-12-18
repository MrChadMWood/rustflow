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
        self.assertEqual(len(metrics["groups"]["hot"]["queue_age_ns"]) + len(metrics["groups"]["cold"]["queue_age_ns"]), 10)
        # Shared: the other slot was idle throughout, so none of the wait is contention.
        self.assertEqual(metrics["tasks"]["h_j0"]["queue_contended_ns"], 0)
        # Owned by slot a: only the four 10 ms gaps left the owner idle.
        owned = measure.timeline(spans, rows, 100 * MS, spans["c_t"]["end_ns"] + 5 * MS, measure.TASKS, "owned")
        self.assertEqual(owned["tasks"]["h_j0"]["queue_idle_eligible_ns"], 40 * MS)
        self.assertEqual(owned["tasks"]["h_j0"]["queue_contended_ns"], 430 * MS)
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
        self.assertTrue(result["effective"])
        with self.assertRaisesRegex(AssertionError, "both sides"):
            measure.takeover_metrics(rows, spans, {"old", "new"}, trigger, spans[order[-1]]["end_ns"])
        # A live shared replacement that found no work left is recorded, not measured.
        late = measure.takeover_metrics(rows, spans, {"old", "new"}, trigger, spans[order[-1]]["end_ns"],
                                        require_replacement_work=False)
        self.assertEqual((late["effective"], late["tasks_by_replacement_incarnations"]), (False, 0))
        self.assertNotIn("trigger_to_first_replacement_body_ns", late)
        with self.assertRaisesRegex(AssertionError, "original cohort"):
            measure.takeover_metrics(rows, spans, set(), trigger, spans[order[-1]]["end_ns"],
                                     require_replacement_work=False)

    def test_triggers_leave_hot_work_after_the_boundary_in_every_shape(self):
        self.assertEqual(measure.TAKEOVER_AFTER_HOT_BODIES.keys(), measure.SHAPES.keys())
        for shape, tasks in measure.SHAPES.items():
            hot = sum(group == "hot" for group, _, _ in tasks.values())
            self.assertGreaterEqual(hot - measure.TAKEOVER_AFTER_HOT_BODIES[shape], 4, shape)


    def test_every_shape_is_skewed_closed_and_runs_with_exact_values(self):
        stub = SimpleNamespace(task=lambda fn=None, **_: fn if fn is not None else (lambda inner: inner))
        self.assertEqual(set(measure.SHAPES), {"diamond", "fanout", "chain"})
        self.assertEqual(max(len(p) for _, _, p in measure.SHAPES["fanout"].values()), 8)
        self.assertTrue(all(len(p) <= 1 for _, _, p in measure.SHAPES["chain"].values()))
        previous = Path.cwd()
        for shape, tasks in measure.SHAPES.items():
            hot = [ms for group, ms, _ in tasks.values() if group == "hot"]
            cold = [ms for group, ms, _ in tasks.values() if group == "cold"]
            self.assertGreaterEqual(len(hot), 2 * len(cold), shape)
            self.assertGreater(sum(hot), 4 * sum(cold), shape)
            self.assertTrue(all(name.startswith("h_" if group == "hot" else "c_")
                                for name, (group, _, _) in tasks.items()))
            self.assertTrue(all(parent in tasks and tasks[parent][0] == group and list(tasks).index(parent)
                                < list(tasks).index(name) for name, (group, _, parents) in tasks.items()
                                for parent in parents), shape)
            fast = {name: (group, 0, parents) for name, (group, _, parents) in tasks.items()}
            for workload, retry_safe in (("scalar", False), ("scalar", True), ("json-1k", False)):
                source, values = measure.make_dag(workload, fast, retry_safe=retry_safe)
                self.assertEqual(source.decode().count("loss_policy='retry_safe'"),
                                 len(tasks) if retry_safe else 0)
                if workload == "scalar":
                    self.assertIn(False, values.values())
                    self.assertIn(None, values.values())
                namespace = {}
                with patch.dict(sys.modules, {"flow_sdk.local": stub}):
                    exec(compile(source, "dag.py", "exec"), namespace)
                with tempfile.TemporaryDirectory() as tmp:
                    os.chdir(tmp)
                    try:
                        Path(measure.TRACE_DIR).mkdir()
                        results = {}
                        for name, (_, _, parents) in tasks.items():
                            results[name] = namespace[name](*(results[parent] for parent in parents))
                        self.assertEqual(results, values)
                        self.assertEqual(measure.parse_trace(Path(measure.TRACE_DIR), tasks).keys(), tasks.keys())
                    finally:
                        os.chdir(previous)
        with self.assertRaisesRegex(AssertionError, "scalar DAGs only"):
            measure.make_dag("json-1m", retry_safe=True)

    def test_only_a_fenced_lost_task_may_run_twice_and_its_last_body_is_accepted(self):
        with tempfile.TemporaryDirectory() as tmp:
            trace = Path(tmp)
            for name in measure.TASKS:
                (trace / name).write_text("10 20 1\n", encoding="ascii")
            (trace / "h_m3").write_text("500 600 3\n100 200 2\n", encoding="ascii")
            with self.assertRaisesRegex(AssertionError, "h_m3: task body ran 2 times"):
                measure.parse_trace(trace)
            spans = measure.parse_trace(trace, measure.TASKS, {"h_m3"})
            self.assertEqual(spans["h_m3"]["start_ns"], 500)
            self.assertEqual(spans["h_m3"]["earlier_bodies"], [{"start_ns": 100, "end_ns": 200, "pid": 2}])
            self.assertNotIn("earlier_bodies", spans["h_m0"])
            (trace / "h_m3").write_text("100 200 2\n300 400 3\n500 600 4\n", encoding="ascii")
            with self.assertRaisesRegex(AssertionError, "ran 3 times"):
                measure.parse_trace(trace, measure.TASKS, {"h_m3"})

    def test_queue_age_separates_idle_eligible_overhead_from_contention(self):
        shape = {"h_a": ("hot", 100, ()), "h_b": ("hot", 100, ()), "h_c": ("hot", 100, ()),
                 "c_a": ("cold", 10, ())}
        spans = {"h_a": (10, 110), "h_b": (120, 220), "h_c": (230, 330), "c_a": (340, 350)}
        spans = {name: {"start_ns": a * MS, "end_ns": b * MS, "pid": 1} for name, (a, b) in spans.items()}
        rows = {name: {"attempt": name, "worker_slot": "a", "worker_incarnation": "inc-a",
                       "admitted_placement_revision": 1, "accepted_epoch": 1} for name in shape}
        single = measure.timeline(spans, rows, 0, 360 * MS, shape, "single")
        tasks = single["tasks"]
        self.assertEqual([tasks[n]["queue_age_ns"] for n in ("h_a", "h_b", "h_c")], [10 * MS, 120 * MS, 230 * MS])
        # Only the gaps between bodies left the one eligible slot idle.
        self.assertEqual([tasks[n]["queue_idle_eligible_ns"] for n in ("h_a", "h_b", "h_c")],
                         [10 * MS, 20 * MS, 30 * MS])
        self.assertEqual(tasks["h_c"]["queue_contended_ns"], 200 * MS)
        # Depth counts from the first body: three roots wait at 10 ms, then two, one, zero.
        self.assertEqual(single["queue"]["queue_depth_max"], 3)
        self.assertAlmostEqual(single["queue"]["queue_depth_time_mean"], (3 * 110 + 2 * 110 + 1 * 110) / 330)
        self.assertEqual(single["queue"]["slot_busy_jain"], 1.0)
        # Group queue lists hold dependent tasks only; these are all roots.
        self.assertEqual(single["groups"]["hot"]["queue_contended_ns"], [])
        # With an idle second eligible slot the same wait is overhead, not contention.
        shared = measure.timeline(spans, rows, 0, 360 * MS, shape, "shared")
        self.assertEqual(shared["tasks"]["h_c"]["queue_contended_ns"], 0)
        self.assertAlmostEqual(shared["queue"]["slot_busy_jain"], 0.5)
        # An owned cold task is eligible only for slot b, which never ran a body.
        owned = measure.timeline(spans, rows, 0, 360 * MS, shape, "owned")
        self.assertEqual(owned["tasks"]["c_a"]["queue_contended_ns"], 0)
        self.assertEqual(owned["tasks"]["h_c"]["queue_contended_ns"], 200 * MS)

    def test_cold_and_warm_dispatch_split_by_worker_incarnation(self):
        order = list(measure.TASKS)
        spans = synthetic_spans(order, launch=100 * MS)
        rows = assignments(lambda name: "a" if name.startswith("h_") else "b",
                           lambda name: "new-a" if name in ("h_j0", "h_j1") else None)
        for name, row in rows.items():
            if row["worker_incarnation"] is None:
                row["worker_incarnation"] = "inc-" + row["worker_slot"]
        metrics = measure.timeline(spans, rows, 100 * MS, spans[order[-1]]["end_ns"])
        self.assertEqual(len(metrics["cold_ready_to_body_ns"]), 3)
        self.assertEqual(len(metrics["cold_ready_to_body_ns"]) + len(metrics["warm_ready_to_body_ns"]), 16)
        self.assertTrue(metrics["tasks"]["h_r0"]["first_on_incarnation"])
        self.assertTrue(metrics["tasks"]["h_j0"]["first_on_incarnation"])
        self.assertFalse(metrics["tasks"]["h_j1"]["first_on_incarnation"])
        # Serial gaps are 10 ms; a turnaround counts only when the next task was
        # ready before the previous body ended.
        self.assertTrue(metrics["warm_turnaround_ns"])
        self.assertTrue(all(gap == 10 * MS for gap in metrics["warm_turnaround_ns"]))

    def test_jain_index_bounds(self):
        self.assertEqual(measure.jain([5, 5]), 1.0)
        self.assertEqual(measure.jain([10, 0]), 0.5)
        self.assertEqual(measure.jain([0, 0]), 1.0)

    def test_crash_recovery_counts_retried_and_orphaned_bodies(self):
        order = list(measure.TASKS)
        spans = synthetic_spans(order)
        spans["h_m3"]["earlier_bodies"] = [{"start_ns": 1, "end_ns": 1 + 50 * MS, "pid": 9}]
        rows = assignments(lambda _: "a", lambda name: "old" if order.index(name) < 6 else "new")
        for name, row in rows.items():
            row["accepted_epoch"] = 2 if name == "h_m3" else 1
            row["group"] = measure.TASKS[name][0]
        crash = spans[order[5]]["end_ns"]
        result = measure.crash_metrics(rows, spans, {"old"}, crash, spans[order[-1]]["end_ns"])
        self.assertEqual(result["lost_attempts_retried"], 1)
        self.assertEqual(result["orphan_bodies_completed"], 1)
        self.assertEqual(result["orphan_body_ns"], 50 * MS)
        self.assertEqual(result["tasks_by_recovery_incarnations"], 10)
        self.assertEqual(result["crash_to_first_retried_body_ns"], spans["h_m3"]["start_ns"] - crash)
        with self.assertRaisesRegex(AssertionError, "leave work"):
            measure.crash_metrics(rows, spans, {"old", "new"}, crash, spans[order[-1]]["end_ns"])

    def test_attempt_history_allows_only_a_fenced_epoch_one_before_an_accepted_retry(self):
        store = object.__new__(measure.Store)
        store.backend, store.schema, store.tasks = "postgres", "flow_native_v1.", measure.TASKS
        history = {name: [(f"a-{name}", "w1", "a", "1", "1", "complete")] for name in measure.TASKS}
        history["h_m3"] = [("a-old", "w1", "a", "1", "1", "expired"), ("a-new", "w2", "a", "2", "2", "complete")]

        def rows(statement, history=history):
            if "acceptance" in statement:
                return [(task, attempts[-1][0], "t") for task, attempts in sorted(history.items())]
            return [(task, *attempt) for task, attempts in history.items() for attempt in attempts]

        store.rows = rows
        with self.assertRaisesRegex(AssertionError, "h_m3: expected one accepted attempt"):
            store.assignments(False)
        result = store.assignments(False, retry_lost=True)
        self.assertEqual(result["h_m3"]["accepted_epoch"], 2)
        self.assertEqual(result["h_m3"]["lost_attempt_worker_incarnation"], "w1")
        held = {**history, "h_m3": [("a-old", "w1", "a", "1", "1", "held")]}
        store.rows = lambda statement: rows(statement, held)
        with self.assertRaisesRegex(AssertionError, "h_m3: expected one accepted attempt"):
            store.assignments(False, retry_lost=True)
        store.rows = lambda statement: ([("h_m3", "a-old", "t")] if "acceptance" in statement
                                        else rows(statement))
        with self.assertRaisesRegex(AssertionError, "receipts"):
            store.assignments(False, retry_lost=True)

    def test_durability_is_required_synchronous_and_equal_per_backend(self):
        store = object.__new__(measure.Store)
        store.backend = "postgres"
        settings = {"fsync": "on", "synchronous_commit": "on", "full_page_writes": "on",
                    "wal_sync_method": "fdatasync", "wal_level": "replica"}

        def rows(statement, settings=settings, overrides="0"):
            if "pg_db_role_setting" in statement:
                return [(overrides,)]
            return sorted(settings.items())

        store.rows = rows
        record, _ = store.durability()
        self.assertEqual(record["synchronous_commit"], "on")
        store.rows = lambda statement: rows(statement, {**settings, "synchronous_commit": "off"})
        with self.assertRaisesRegex(AssertionError, "not synchronous"):
            store.durability()
        store.rows = lambda statement: rows(statement, {**settings, "fsync": "off"})
        with self.assertRaisesRegex(AssertionError, "not synchronous"):
            store.durability()
        store.rows = lambda statement: rows(statement, overrides="1")
        with self.assertRaisesRegex(AssertionError, "override"):
            store.durability()
        same = [{"backend": "postgres", "durability": record}, {"backend": "postgres", "durability": dict(record)},
                {"backend": "sqlite", "durability": {"journal_mode": "wal"}}]
        self.assertEqual(measure.require_equal_durability(same)["postgres"], record)
        with self.assertRaisesRegex(AssertionError, "durability differs"):
            measure.require_equal_durability(same + [
                {"backend": "postgres", "durability": {**record, "wal_sync_method": "open_datasync"}}])

    def test_installed_engine_must_carry_the_synchronous_writer_pragma(self):
        with tempfile.TemporaryDirectory() as tmp:
            venv = Path(tmp)
            engine = venv / "lib" / measure.ENGINE
            engine.parent.mkdir()
            engine.write_bytes(b"\x7fELF..." + measure.SQLITE_WRITER_PRAGMA + b"...")
            self.assertEqual(measure.installed_engine(venv)["path"], f"lib/{measure.ENGINE}")
            engine.write_bytes(b"\x7fELF... PRAGMA synchronous = NORMAL;")
            with self.assertRaisesRegex(AssertionError, "synchronous SQLite writer pragma"):
                measure.installed_engine(venv)

    def test_crash_signals_only_the_installed_engine(self):
        import subprocess
        proc = subprocess.Popen(["sh", "-c", "sleep 5; :"])
        try:
            for _ in range(200):
                children = Path(f"/proc/{proc.pid}/task/{proc.pid}/children").read_text().split()
                if children:
                    break
                import time
                time.sleep(0.01)
            with self.assertRaisesRegex(AssertionError, "outside the installed engine"):
                measure.kill_engine(proc, Path("/nonexistent/venv/bin/flow"))
            self.assertIsNone(proc.poll())
        finally:
            proc.kill()
            proc.wait()

    def test_schedule_keeps_compared_treatments_together_and_rotates(self):
        treatments = list(measure.TREATMENTS)
        plan = measure.schedule(("diamond", "chain"), ("scalar", "json-1m"), treatments, 3)
        crash = [name for name in treatments if measure.TREATMENTS[name][2] == "crash"]
        self.assertTrue(crash)
        self.assertFalse([row for row in plan if row[2] == "json-1m" and row[3] in crash])
        for round_ in (1, 2, 3):
            rows = [row for row in plan if row[0] == round_]
            self.assertEqual(len(rows), len(set(rows)))
            self.assertEqual(len(rows), 2 * len(treatments) + 2 * (len(treatments) - len(crash)))
            blocks = [(row[1], row[2]) for row in rows]
            # Each (shape, workload) block is contiguous within a round.
            self.assertEqual(len([b for i, b in enumerate(blocks) if i == 0 or blocks[i - 1] != b]), 4)
        firsts = {[row for row in plan if row[0] == r][0][3] for r in (1, 2, 3)}
        self.assertEqual(len(firsts), 3)
        self.assertEqual(measure.schedule(("diamond",), ("json-1m",), crash, 1), [])

    def test_sample_names_carry_workload_and_shape(self):
        self.assertEqual(measure.sample_name("postgres/owned", "scalar"), "postgres/owned")
        self.assertEqual(measure.sample_name("postgres/owned", "json-1m", "chain"), "postgres/owned@json-1m#chain")
        self.assertEqual(measure.sample_name("sqlite/shared", "scalar", "fanout"), "sqlite/shared#fanout")

    def test_held_crash_recovery_is_checked_and_recorded(self):
        shape = measure.SHAPES["chain"]
        values = measure.expected_values(shape)
        held, blocked = "h_c4", ["h_c5", "h_c6", "h_c7"]
        report = {"version": 1, "placement_revision": 2, "tasks": {
            name: ({"status": "held"} if name == held else {"status": "blocked"} if name in blocked
                   else {"status": "succeeded", "value": values[name], "worker": "w"}) for name in shape}}
        attempts = [(name, "1", "held" if name == held else "complete", "t" if name == held else "f")
                    for name in shape if name not in blocked]
        store = object.__new__(measure.Store)
        store.backend, store.schema = "postgres", "flow_native_v1."

        def rows(statement, attempts=attempts):
            if "acceptance" in statement:
                return [(name,) for name, _, state, _ in attempts if state == "complete"]
            return attempts

        store.rows = rows
        with tempfile.TemporaryDirectory() as tmp:
            trace = Path(tmp)
            for name in shape:
                if name not in blocked:
                    (trace / name).write_text("1 2 3\n", encoding="ascii")
            result = measure.check_held_recovery(store, report, values, 2, trace, shape)
            self.assertEqual((result["held_tasks"], result["blocked_tasks"]), ([held], blocked))
            self.assertEqual(result["held_with_prepared_completion"], 1)
            # A blocked task that ran, a wrong value, or a held task with a retry all fail.
            (trace / "h_c5").write_text("1 2 3\n", encoding="ascii")
            with self.assertRaisesRegex(AssertionError, "body spans"):
                measure.check_held_recovery(store, report, values, 2, trace, shape)
            (trace / "h_c5").unlink()
            wrong = {**report, "tasks": {**report["tasks"], "h_c1": {"status": "succeeded", "value": 0, "worker": "w"}}}
            with self.assertRaisesRegex(AssertionError, "h_c1: wrong result"):
                measure.check_held_recovery(store, wrong, values, 2, trace, shape)
            store.rows = lambda statement: rows(statement, attempts + [(held, "2", "complete", "f")])
            with self.assertRaisesRegex(AssertionError, "held attempt"):
                measure.check_held_recovery(store, report, values, 2, trace, shape)
            # Another lost attempt may be fenced and retried beside the held one.
            retried = [row for row in attempts if row[0] != "h_c1"] + [("h_c1", "1", "expired", "f"),
                                                                        ("h_c1", "2", "complete", "t")]
            store.rows = lambda statement: rows(statement, retried)
            (trace / "h_c1").write_text("1 2 3\n4 5 6\n", encoding="ascii")
            self.assertEqual(measure.check_held_recovery(store, report, values, 2, trace, shape)
                             ["lost_attempts_retried"], 1)
            (trace / "h_c2").write_text("1 2 3\n4 5 6\n", encoding="ascii")
            with self.assertRaisesRegex(AssertionError, "body spans"):
                measure.check_held_recovery(store, report, values, 2, trace, shape)
            (trace / "h_c2").write_text("1 2 3\n", encoding="ascii")
            store.rows = rows
            with self.assertRaisesRegex(AssertionError, "body spans"):
                measure.check_held_recovery(store, report, values, 2, trace, shape)
            (trace / "h_c1").write_text("1 2 3\n", encoding="ascii")
            unrelated = {**report, "tasks": {**report["tasks"], "c_c3": {"status": "blocked"}}}
            with self.assertRaisesRegex(AssertionError, "no held ancestor"):
                measure.check_held_recovery(store, unrelated, values, 2, trace, shape)
            done = {**report, "tasks": {**report["tasks"], held: {"status": "succeeded", "value": values[held]}}}
            done["tasks"].update({name: {"status": "succeeded", "value": values[name]} for name in blocked})
            with self.assertRaisesRegex(AssertionError, "without a held task"):
                measure.check_held_recovery(store, {**done, "tasks": {**done["tasks"], "h_c7": {"status": "failed"}}},
                                            values, 2, trace, shape)

    def test_held_recoveries_are_summarized_apart_from_completed_samples(self):
        row = {"treatment": "postgres/single+crash#chain", "placement_treatment": "postgres/single+crash",
               "workload": "scalar", "shape": "chain", "backend": "postgres", "outcome": "held",
               "crash": {"held_tasks": ["h_c4"], "held_with_prepared_completion": 1, "crash_to_end_ns": 35 * 10**9}}
        summary = measure.summarize([row, {**row, "crash": {**row["crash"], "crash_to_end_ns": 36 * 10**9}}])
        entry = summary["postgres/single+crash#chain"]
        self.assertEqual(entry["samples"], 0)
        self.assertEqual(entry["held_recovery"]["samples"], 2)
        self.assertEqual(entry["held_recovery"]["held_with_prepared_completion"], 2)
        self.assertEqual(entry["held_recovery"]["crash_to_end_ns"]["median"], 35.5 * 10**9)

if __name__ == "__main__":
    unittest.main()
