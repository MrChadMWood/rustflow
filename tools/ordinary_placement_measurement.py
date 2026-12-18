"""Compare installed shared, affinity and owned task placement under equal durability.

The driver runs skewed DAG shapes through the installed `flow` command on a
fresh local SQLite store and a fresh database in a disposable socket-only
PostgreSQL 16.4 cluster. Three graph shapes (layered diamond, fan-out/fan-in
and chain) each have a hot task group with several times the tasks and body
time of a cold group. Workloads vary the result representation over each
shape: inline scalars, or managed objects of two payload sizes encoded with
built-in JSON, trusted pickle or a packaged custom codec. Every treatment of a
(shape, workload) pair uses the same source, task bodies, codec and commit
durability; the driver checks the durability settings of every sample and
requires them to be identical within each backend. Treatments include a
mid-run operator takeover and a coordinator crash with lease-expiry recovery.
Measurements are wall-clock observations on the host that ran them; the
report records the host, its load and every raw span.
"""

import argparse
import hashlib
import json
import marshal
import os
import pickle
import platform
import secrets
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing, contextmanager, redirect_stdout
from pathlib import Path
from statistics import mean, median, pstdev
from time import monotonic, perf_counter_ns, sleep, time_ns

ROOT = Path(__file__).resolve().parents[1]
IMAGE = "postgres:16.4"
IMAGE_ID = "sha256:e62fbf9d3e2b49816a32c400ed2dba83e3b361e6833e624024309c35d334b412"
TRACE_DIR = "trace"
TIMEOUT = 90
# Takeover and crash trigger after this many hot bodies end, per shape; the
# fan-out source and one consumer leave seven of its ten hot tasks.
TAKEOVER_AFTER_HOT_BODIES = {"diamond": 4, "fanout": 2, "chain": 4}
# The crash treatment waits this long after the trigger so the next claims
# land and attempts are in flight when the engine dies.
CRASH_DELAY_S = 0.1
SAMPLER_INTERVAL_S = 0.01
SLOTS = ("a", "b")
# Object replacement refuses, without changing policy or work, when the task
# cut changes during its byte preflight; the operator then retries.
CUT_REFUSAL = "could not confirm placement activation"
REPLACEMENT_ATTEMPTS = 5
KIB = 1024
MIB = 1024 * KIB
OBJECT_MAX_BYTES = 4 * MIB
# The installed native SQLite writer sets this pragma on every writer
# connection and refuses to write unless it took effect.
SQLITE_WRITER_PRAGMA = b"PRAGMA synchronous = FULL;"
POSTGRES_DURABILITY = ("fsync", "synchronous_commit", "full_page_writes", "wal_sync_method", "wal_level")
# The installed PostgreSQL writer sets `synchronous_commit` on in each audited
# write transaction; the server-wide settings must also be durable.
POSTGRES_REQUIRED_ON = ("fsync", "synchronous_commit", "full_page_writes")
# The installed CLI's private engine; the crash treatment kills only it.
ENGINE = "flow-local"
# The installed preview lease (crates/flow-cli/src/bin/local_preview/child.rs).
PREVIEW_LEASE_MS = 35_000
# The installed fixture project from tests/installed/ordinary_objects.py,
# with a marshal-based codec in place of its point codec.
CUSTOM_MODULE = "rf_object_fixture.codec"
CUSTOM_CODEC_SOURCE = """\
import marshal


def encode(value, stream, version):
    assert version == 1
    stream.write(marshal.dumps(value, 4))


def decode(stream, version):
    assert version == 1
    return marshal.loads(stream.read())
"""
CODECS = {
    "json": {"id": "json", "version": 1, "max_bytes": OBJECT_MAX_BYTES},
    "pickle": {"id": "pickle", "version": 1, "max_bytes": OBJECT_MAX_BYTES},
    "custom": {"id": "custom", "version": 1, "module": CUSTOM_MODULE, "max_bytes": OBJECT_MAX_BYTES},
}
# name: None for inline scalars, else (codec, payload characters per task).
WORKLOADS = {
    "scalar": None,
    "json-1k": ("json", KIB),
    "json-1m": ("json", MIB),
    "pickle-1m": ("pickle", MIB),
    "custom-1m": ("custom", MIB),
}

# Each shape maps task name to (group, body milliseconds, parents). Hot task
# names start with `h_`, cold with `c_`. Values are derived below.
SHAPES = {
    # Four hot roots, six two-input consumers and two three-input joins.
    "diamond": {
        "h_r0": ("hot", 40, ()), "h_r1": ("hot", 160, ()),
        "h_r2": ("hot", 80, ()), "h_r3": ("hot", 220, ()),
        "h_m0": ("hot", 60, ("h_r0", "h_r1")), "h_m1": ("hot", 120, ("h_r1", "h_r2")),
        "h_m2": ("hot", 30, ("h_r2", "h_r3")), "h_m3": ("hot", 200, ("h_r3", "h_r0")),
        "h_m4": ("hot", 90, ("h_r0", "h_r2")), "h_m5": ("hot", 140, ("h_r1", "h_r3")),
        "h_j0": ("hot", 50, ("h_m0", "h_m1", "h_m2")), "h_j1": ("hot", 180, ("h_m3", "h_m4", "h_m5")),
        "c_r0": ("cold", 30, ()), "c_r1": ("cold", 90, ()),
        "c_m": ("cold", 60, ("c_r0", "c_r1")), "c_t": ("cold", 40, ("c_m",)),
    },
    # One hot source fans out to eight independent bodies that one sink joins.
    "fanout": {
        "h_src": ("hot", 40, ()),
        **{f"h_f{i}": ("hot", ms, ("h_src",))
           for i, ms in enumerate((200, 30, 160, 60, 120, 90, 220, 80))},
        "h_sink": ("hot", 50, tuple(f"h_f{i}" for i in range(8))),
        "c_r0": ("cold", 30, ()), "c_r1": ("cold", 90, ()),
        "c_m": ("cold", 60, ("c_r0", "c_r1")), "c_t": ("cold", 40, ("c_m",)),
    },
    # A hot chain of eight and an independent cold chain of four.
    "chain": {
        **{f"h_c{i}": ("hot", ms, (f"h_c{i - 1}",) if i else ())
           for i, ms in enumerate((40, 160, 80, 220, 60, 120, 30, 200))},
        **{f"c_c{i}": ("cold", ms, (f"c_c{i - 1}",) if i else ())
           for i, ms in enumerate((30, 90, 60, 40))},
    },
}
TASKS = SHAPES["diamond"]
# Exact non-integer results that consumers must receive unchanged.
SPECIAL_VALUES = {"c_r0": False, "c_r1": None, "c_c0": False, "c_c1": None}
GROUPS = ("hot", "cold")
TREATMENTS = {
    # (backend, mode, event): event is None, "takeover" or "crash".
    "sqlite/single": ("sqlite", "single", None),
    "sqlite/shared": ("sqlite", "shared", None),
    "sqlite/affinity": ("sqlite", "affinity", None),
    "sqlite/shared+takeover": ("sqlite", "shared", "takeover"),
    "postgres/single": ("postgres", "single", None),
    "postgres/shared": ("postgres", "shared", None),
    "postgres/affinity": ("postgres", "affinity", None),
    "postgres/owned": ("postgres", "owned", None),
    "postgres/shared+takeover": ("postgres", "shared", "takeover"),
    "postgres/owned+takeover": ("postgres", "owned", "takeover"),
    # Scalar only: retry-safe loss recovery admits scalar DAGs on PostgreSQL
    # with placement (docs/runbooks/ordinary-recovery.md).
    "postgres/single+crash": ("postgres", "single", "crash"),
    "postgres/shared+crash": ("postgres", "shared", "crash"),
}


def require(ok, message):
    if not ok:
        raise AssertionError(message)


def expected_values(tasks=TASKS):
    """Exact scalar results: `False`/`None` where listed, otherwise distinct integers."""
    values = {}
    for index, (name, (_, _, parents)) in enumerate(tasks.items()):
        if name in SPECIAL_VALUES:
            values[name] = SPECIAL_VALUES[name]
        else:
            values[name] = sum(values[p] for p in parents if type(values[p]) is int) + 10 * index + 1
    return values


def object_numbers(tasks=TASKS):
    """The integer each object result carries; every task's differs."""
    numbers = {}
    for index, (name, (_, _, parents)) in enumerate(tasks.items()):
        numbers[name] = sum(numbers[parent] for parent in parents) + 10 * index + 1
    return numbers


def object_value(name, n, size):
    unit = name + "|"
    return {"task": name, "n": n, "blob": (unit * (size // len(unit) + 1))[:size]}


BODY = [
    "def _body(name, ms):",
    "    start = time.time_ns()",
    "    time.sleep(ms / 1000)",
    "    end = time.time_ns()",
    f"    with open(os.path.join({TRACE_DIR!r}, name), 'a', encoding='ascii') as trace:",
    "        trace.write(f'{start} {end} {os.getpid()}\\n')",
    "",
]


def decorator(parents, arguments, extra):
    options = []
    if parents:
        mapping = ", ".join(f"{arg!r}: {parent!r}" for arg, parent in zip(arguments, parents, strict=True))
        options.append(f"inputs={{{mapping}}}")
    options.extend(extra)
    return f"@task({', '.join(options)})" if options else "@task"


def make_dag(workload="scalar", tasks=TASKS, *, retry_safe=False):
    """Generate the DAG source; `retry_safe` opts every task into loss recovery."""
    if WORKLOADS[workload] is not None:
        require(not retry_safe, "retry-safe loss recovery admits scalar DAGs only")
        return make_object_dag(workload, tasks)
    values = expected_values(tasks)
    lines = [
        '"""Generated placement measurement DAG; bodies record one wall-clock span."""',
        "import os",
        "import time",
        "from flow_sdk.local import task",
        "",
        *BODY,
        "def _check(value, expected):",
        "    if type(value) is not type(expected) or value != expected:",
        "        raise ValueError('unexpected predecessor value')",
        "",
    ]
    extra = ["loss_policy='retry_safe'"] if retry_safe else []
    for name, (_, ms, parents) in tasks.items():
        arguments = [f"p{i}" for i in range(len(parents))]
        lines.append(decorator(parents, arguments, extra))
        lines.append(f"def {name}({', '.join(arguments)}):")
        for arg, parent in zip(arguments, parents, strict=True):
            lines.append(f"    _check({arg}, {values[parent]!r})")
        lines.append(f"    _body({name!r}, {ms})")
        lines.append(f"    return {values[name]!r}")
        lines.append("")
    return "\n".join(lines).encode(), values


def make_object_dag(workload, tasks=TASKS):
    """Every task returns a managed object and checks each decoded predecessor."""
    codec, size = WORKLOADS[workload]
    descriptor = CODECS[codec]
    numbers = object_numbers(tasks)
    lines = [
        '"""Generated placement measurement DAG; bodies record one wall-clock span."""',
        "import os",
        "import time",
        "from flow_sdk.local import task",
        "",
        *BODY,
        "def _value(name, n):",
        "    unit = name + '|'",
        f"    return {{'task': name, 'n': n, 'blob': (unit * ({size} // len(unit) + 1))[:{size}]}}",
        "",
        "def _check(value, name, n):",
        "    if type(value) is not dict or value != _value(name, n):",
        "        raise ValueError('unexpected predecessor value')",
        "",
    ]
    for name, (_, ms, parents) in tasks.items():
        arguments = [f"p{i}" for i in range(len(parents))]
        lines.append(decorator(parents, arguments, [f"output_codec={descriptor!r}"]))
        lines.append(f"def {name}({', '.join(arguments)}):")
        for arg, parent in zip(arguments, parents, strict=True):
            lines.append(f"    _check({arg}, {parent!r}, {numbers[parent]!r})")
        lines.append(f"    _body({name!r}, {ms})")
        lines.append(f"    return _value({name!r}, {numbers[name]!r})")
        lines.append("")
    values = {name: object_value(name, numbers[name], size) for name in tasks}
    return "\n".join(lines).encode(), values


def decode_object(codec, data):
    """Decode retained bytes in the driver; the fixture produced them (trusted)."""
    if codec == "json":
        return json.loads(data)
    if codec == "pickle":
        return pickle.loads(data)
    return marshal.loads(data)


def placement(mode, tasks=TASKS):
    groups = {group: {"tasks": [name for name, row in tasks.items() if row[0] == group]} for group in GROUPS}
    config = {"groups": groups, "profiles": {"a": {}} if mode == "single" else {slot: {} for slot in SLOTS}}
    if mode == "affinity":
        config["prefer"] = {name: ("a" if row[0] == "hot" else "b") for name, row in tasks.items()}
    elif mode == "owned":
        config["domains"] = {
            group: {"members": {"groups": [{"name": group, "scope": "direct"}]}, "owner_slot": slot}
            for group, slot in zip(GROUPS, SLOTS, strict=True)
        }
    else:
        require(mode in ("single", "shared"), f"unknown mode {mode}")
    return config


def eligible_slots(mode, group):
    """Slots that may run a task of `group` under `mode` (preference is soft)."""
    if mode == "single":
        return ("a",)
    if mode == "owned":
        return ("a",) if group == "hot" else ("b",)
    return SLOTS


def configured_slots(mode):
    return ("a",) if mode == "single" else SLOTS


def percentile(values, q):
    """Nearest-rank percentile; with n < 100 the p99 is the sample maximum."""
    require(values and 0 < q <= 100, "percentile needs samples and 0 < q <= 100")
    ordered = sorted(values)
    rank = -(-q * len(ordered) // 100)
    return ordered[max(1, int(rank)) - 1]


def distribution(values):
    if not values:
        return {"n": 0}
    return {"n": len(values), "min": min(values), "p50": percentile(values, 50),
            "p95": percentile(values, 95), "p99": percentile(values, 99), "max": max(values)}


def spread(values):
    """Median, range and coefficient of variation of per-sample values."""
    values = list(values)
    return {"n": len(values), "median": median(values), "min": min(values), "max": max(values),
            "cv": pstdev(values) / mean(values) if len(values) > 1 and mean(values) else 0.0}


def parse_trace(directory, tasks=TASKS, repeatable=()):
    """Read one body span per task; the last span is the accepted body.

    Only a task in `repeatable` (one whose first attempt was lost and fenced)
    may have run twice; its earlier span is kept as `earlier_bodies`.
    """
    spans = {}
    for path in sorted(directory.iterdir()):
        lines = path.read_text(encoding="ascii").splitlines()
        allowed = 2 if path.name in repeatable else 1
        require(path.name in tasks and 1 <= len(lines) <= allowed, f"{path.name}: task body ran {len(lines)} times")
        bodies = []
        for line in lines:
            start, end, pid = (int(part) for part in line.split())
            require(start < end, f"{path.name}: inverted body span")
            bodies.append({"start_ns": start, "end_ns": end, "pid": pid})
        bodies.sort(key=lambda span: span["start_ns"])
        spans[path.name] = dict(bodies[-1])
        if len(bodies) > 1:
            spans[path.name]["earlier_bodies"] = bodies[:-1]
    require(spans.keys() == tasks.keys(), f"missing task bodies: {sorted(tasks.keys() - spans.keys())}")
    return spans


def measure_where(start, end, intervals_by_slot, slots, predicate):
    """Length of [start, end) during which `predicate(busy_slots)` holds."""
    cuts = {start, end}
    for slot in slots:
        for a, b in intervals_by_slot.get(slot, ()):
            cuts.update(t for t in (a, b) if start < t < end)
    cuts = sorted(cuts)
    total = 0
    for a, b in zip(cuts, cuts[1:]):
        mid = (a + b) / 2
        busy = {slot for slot in slots if any(x <= mid < y for x, y in intervals_by_slot.get(slot, ()))}
        if predicate(busy):
            total += b - a
    return total


def jain(values):
    """Jain's fairness index: 1 when shares are equal, 1/n when one takes all."""
    values = list(values)
    square = sum(v * v for v in values)
    return (sum(values) ** 2) / (len(values) * square) if square else 1.0


def queue_metrics(tasks, spans, launch_ns, mode, ready_of):
    """Queue age, its idle-eligible and contended parts, depth and worker fairness.

    A task's queue age runs from readiness (launch for a root, else its later
    predecessor body end) to its body start. The part during which at least
    one eligible slot ran no body is dispatch/coordination overhead; the rest
    is contention behind busy eligible slots.
    """
    intervals = {}
    for name, row in tasks.items():
        intervals.setdefault(row["worker_slot"], []).append((spans[name]["start_ns"], spans[name]["end_ns"]))
    for name, row in tasks.items():
        ready, start = ready_of[name], spans[name]["start_ns"]
        slots = eligible_slots(mode, row["group"])
        idle = measure_where(ready, start, intervals, slots, lambda busy, slots=slots: len(busy) < len(slots))
        row["queue_age_ns"] = start - ready
        row["queue_idle_eligible_ns"] = idle
        row["queue_contended_ns"] = start - ready - idle
    # Ready-but-not-started tasks over time, from the first body start (so
    # startup is not counted as queueing) to the last body start.
    first = min(spans[name]["start_ns"] for name in tasks)
    events = sorted([(ready_of[name], 1) for name in tasks] + [(spans[name]["start_ns"], -1) for name in tasks])
    depth = peak = area = 0
    previous = first
    for at, delta in events:
        if at > first:
            area += depth * (at - previous)
            previous = at
        depth += delta
        if at >= first:
            peak = max(peak, depth)
    window = max(spans[name]["start_ns"] for name in tasks) - first
    busy = {slot: sum(b - a for a, b in intervals.get(slot, ())) for slot in configured_slots(mode)}
    counts = {slot: sum(row["worker_slot"] == slot for row in tasks.values()) for slot in configured_slots(mode)}
    return {
        "queue_depth_max": peak,
        "queue_depth_time_mean": area / window if window > 0 else 0.0,
        "slot_busy_jain": jain(busy.values()),
        "slot_task_count_jain": jain(counts.values()),
        # Dependent tasks only: a root's wait since launch is startup.
        "groups": {group: {
            key: [row[key] for row in tasks.values() if row["group"] == group and not row["root"]]
            for key in ("queue_age_ns", "queue_idle_eligible_ns", "queue_contended_ns")
        } for group in GROUPS},
    }


def cold_warm(tasks, spans):
    """Split dispatch into each worker incarnation's first body and its later ones.

    Every body runs in a fresh Python process, so "cold" is the first body
    after an incarnation (its cohort, connections and placement) starts, and
    "warm" is every later body of the same incarnation. The warm turnaround
    is the gap from one body end to the same incarnation's next body start
    when that next task was already ready: acceptance of the previous result,
    readiness, the next claim and process start, without queueing.
    """
    by_incarnation = {}
    for name, row in tasks.items():
        by_incarnation.setdefault(row["worker_incarnation"], []).append(name)
    cold, warm, turnaround = [], [], []
    for names in by_incarnation.values():
        names.sort(key=lambda name: spans[name]["start_ns"])
        for position, name in enumerate(names):
            tasks[name]["first_on_incarnation"] = position == 0
            (cold if position == 0 else warm).append(tasks[name]["ready_to_body_ns"])
            if position:
                previous_end = spans[names[position - 1]]["end_ns"]
                if tasks[name]["ready_ns"] <= previous_end <= spans[name]["start_ns"]:
                    turnaround.append(spans[name]["start_ns"] - previous_end)
    return {"cold_ready_to_body_ns": cold, "warm_ready_to_body_ns": warm, "warm_turnaround_ns": turnaround}


def timeline(spans, assignments, launch_ns, end_ns, tasks_shape=TASKS, mode="shared"):
    """Derive dispatch, queue, slot and group metrics from accepted body spans.

    `ready_to_body_ns` is the time from the later predecessor body end (or the
    command launch for a root) to the task body start. It includes predecessor
    completion, its durable acceptance, readiness, claim, dispatch and input
    decoding; it is not an isolated claim latency.
    """
    tasks = {}
    ready_of = {}
    for name, (group, ms, parents) in tasks_shape.items():
        span = spans[name]
        ready = max((spans[parent]["end_ns"] for parent in parents), default=launch_ns)
        ready_of[name] = ready
        tasks[name] = {
            "group": group, "requested_body_ms": ms, "root": not parents, "ready_ns": ready,
            "ready_to_body_ns": span["start_ns"] - ready,
            "body_ns": span["end_ns"] - span["start_ns"], **assignments[name],
        }
    first = min(span["start_ns"] for span in spans.values())
    last = max(span["end_ns"] for span in spans.values())
    slots = {}
    for row in tasks.values():
        slot = slots.setdefault(row["worker_slot"], {"tasks": 0, "busy_ns": 0, "incarnations": set()})
        slot["tasks"] += 1
        slot["busy_ns"] += row["body_ns"]
        slot["incarnations"].add(row["worker_incarnation"])
    for slot in slots.values():
        slot["utilization_of_body_window"] = slot["busy_ns"] / (last - first)
        slot["incarnations"] = len(slot["incarnations"])
    groups = {}
    for group in GROUPS:
        members = [name for name in tasks_shape if tasks_shape[name][0] == group]
        groups[group] = {
            "completed_after_launch_ns": max(spans[name]["end_ns"] for name in members) - launch_ns,
            "busy_ns": sum(tasks[name]["body_ns"] for name in members),
            "ready_to_body_ns": [tasks[name]["ready_to_body_ns"] for name in members if tasks_shape[name][2]],
        }
    queue = queue_metrics(tasks, spans, launch_ns, mode, ready_of)
    queue_groups = queue.pop("groups")
    for group in GROUPS:
        groups[group].update(queue_groups[group])
    busy = sum(row["body_ns"] for row in tasks.values())
    return {
        "makespan_ns": end_ns - launch_ns,
        "before_first_body_ns": first - launch_ns,
        "after_last_body_ns": end_ns - last,
        "body_ns_total": busy,
        "useful_body_fraction": busy / (end_ns - launch_ns),
        "completions_per_second": len(tasks_shape) * 1e9 / (end_ns - launch_ns),
        "dependent_ready_to_body_ns": [row["ready_to_body_ns"] for row in tasks.values() if not row["root"]],
        "root_launch_to_body_ns": [row["ready_to_body_ns"] for row in tasks.values() if row["root"]],
        "queue": queue, **cold_warm(tasks, spans),
        "slots": slots, "groups": groups, "tasks": tasks,
    }


def takeover_metrics(tasks, spans, original, trigger_ns, end_ns, *, require_replacement_work=True):
    """Summarize the replacement boundary from recorded incarnations and spans.

    A live shared replacement races the original cohort, which keeps claiming
    until the replacement activates. If the original finished every task
    first, the sample is recorded as not effective (no boundary to measure)
    unless `require_replacement_work` is set.
    """
    before = [name for name, row in tasks.items() if row["worker_incarnation"] in original]
    after = [name for name in tasks if name not in before]
    require(before, "takeover must follow work by the original cohort")
    if not after:
        require(not require_replacement_work, "takeover must leave work on both sides of the boundary")
        return {"effective": False, "tasks_by_original_incarnations": len(before),
                "tasks_by_replacement_incarnations": 0, "trigger_to_end_ns": end_ns - trigger_ns}
    last_original = max(spans[name]["end_ns"] for name in before)
    first_replacement = min(spans[name]["start_ns"] for name in after)
    return {
        "effective": True,
        "tasks_by_original_incarnations": len(before),
        "tasks_by_replacement_incarnations": len(after),
        "trigger_to_first_replacement_body_ns": first_replacement - trigger_ns,
        "last_original_body_end_to_first_replacement_body_ns": first_replacement - last_original,
        "trigger_to_end_ns": end_ns - trigger_ns,
        "original_bodies_started_after_trigger": sum(spans[name]["start_ns"] > trigger_ns for name in before),
    }


def crash_metrics(tasks, spans, original, crash_ns, end_ns):
    """Summarize recovery after the coordinator was killed with bodies in flight."""
    after = [name for name, row in tasks.items() if row["worker_incarnation"] not in original]
    require(after, "the crash must leave work for the recovery run")
    retried = [name for name, row in tasks.items() if row["accepted_epoch"] == 2]
    orphans = [body for name in retried for body in spans[name].get("earlier_bodies", ())]
    return {
        "tasks_by_original_incarnations": len(tasks) - len(after),
        "tasks_by_recovery_incarnations": len(after),
        "lost_attempts_retried": len(retried),
        "orphan_bodies_completed": len(orphans),
        "orphan_body_ns": sum(body["end_ns"] - body["start_ns"] for body in orphans),
        "crash_to_first_recovery_body_ns": min(spans[name]["start_ns"] for name in after) - crash_ns,
        "crash_to_first_retried_body_ns": (min(spans[name]["start_ns"] for name in retried) - crash_ns
                                           if retried else None),
        "crash_to_end_ns": end_ns - crash_ns,
    }


def check_held_recovery(store, report, values, revision, trace, tasks):
    """Check a crash recovery that ended with lost attempts held, not retried.

    Under `retry_safe` a lost attempt whose completion was already prepared
    stays held, and its consumers stay blocked. Other lost attempts may still
    be fenced and retried. Every succeeded task must have its exact value and
    one accepted attempt and receipt (epoch 1, or an expired epoch 1 and an
    accepted epoch 2 with at most two bodies); every held
    task one held epoch-1 attempt, no receipt and at most one body; every
    blocked task a held ancestor, no attempt and no body.
    """
    require(report.get("placement_revision") == revision and report["tasks"].keys() == values.keys(),
            "held recovery report has the wrong revision or coverage")
    status = {name: row["status"] for name, row in report["tasks"].items()}
    require(set(status.values()) <= {"succeeded", "held", "blocked"} and "held" in status.values(),
            f"recovery exited 1 without a held task: {status}")
    for name, row in report["tasks"].items():
        if row["status"] == "succeeded":
            require(type(row["value"]) is type(values[name]) and row["value"] == values[name],
                    f"{name}: wrong result {row}")
    held = sorted(name for name, value in status.items() if value == "held")
    blocked = sorted(name for name, value in status.items() if value == "blocked")

    def ancestors(name):
        found = set()
        for parent in tasks[name][2]:
            found |= {parent} | ancestors(parent)
        return found

    require(all(ancestors(name) & set(held) for name in blocked), "a blocked task has no held ancestor")
    prepared = "a.preview_completion IS NOT NULL" if store.backend == "postgres" else "0"
    attempts = {}
    for task, epoch, state, has_prepared in store.rows(
        f"SELECT a.task, a.epoch, a.state, {prepared} FROM {store.schema}attempt a ORDER BY a.task, a.epoch"
    ):
        attempts.setdefault(task, []).append((epoch, state, has_prepared))
    accepted = "complete" if store.backend == "postgres" else "accepted"
    for name, value in status.items():
        rows = attempts.get(name, [])
        if value == "succeeded":
            require([row[:2] for row in rows] in ([("1", accepted)], [("1", "expired"), ("2", accepted)]),
                    f"{name}: expected one accepted attempt, got {rows}")
        elif value == "held":
            require([row[:2] for row in rows] == [("1", "held")], f"{name}: expected one held attempt, got {rows}")
        else:
            require(not rows, f"{name}: blocked task has an attempt {rows}")
    if store.backend == "postgres":
        receipts = {row[0] for row in store.rows("SELECT task FROM flow_native_v1.acceptance")}
    else:
        receipts = {row[0] for row in store.rows("SELECT task FROM accepted")}
    require(receipts == {name for name, value in status.items() if value == "succeeded"},
            "receipts differ from the succeeded tasks")
    bodies = {path.name: len(path.read_text(encoding="ascii").splitlines()) for path in trace.iterdir()}
    retried = {name for name, rows in attempts.items() if len(rows) == 2}
    require(all(1 <= bodies.get(name, 0) <= (2 if name in retried else 1)
                for name, value in status.items() if value == "succeeded")
            and all(bodies.get(name, 0) <= 1 for name in held) and not any(name in bodies for name in blocked),
            f"body spans do not match the held outcome: {bodies}")
    return {"held_tasks": held, "blocked_tasks": blocked,
            "held_with_prepared_completion": sum(attempts[name][0][2] in ("t", "1") for name in held),
            "held_bodies_finished": sum(bodies.get(name, 0) for name in held),
            "lost_attempts_retried": len(retried)}


def check_placement(mode, takeover, tasks, original):
    slots = {name: row["worker_slot"] for name, row in tasks.items()}
    if mode == "single":
        require(set(slots.values()) == {"a"}, "single-worker treatment used another slot")
    if mode == "owned":
        require(all(slots[name] == ("a" if row["group"] == "hot" else "b") for name, row in tasks.items()),
                f"owned domain admitted a task outside its owner: {slots}")
        if takeover:
            hot = [row for row in tasks.values() if row["group"] == "hot"]
            require(len({row["worker_incarnation"] for row in hot}) == 2
                    and {row["domain_generation"] for row in hot} == {1, 2},
                    "hot domain was not split between its original and handed-off generation")
            require(all((row["worker_incarnation"] in original) == (row["domain_generation"] == 1) for row in hot),
                    "a domain generation was admitted by the wrong owner incarnation")
    elif any("domain_generation" in row for row in tasks.values()):
        raise AssertionError("unowned treatment recorded domain admissions")


def check_report(report, values, revision, workload="scalar", cas=None):
    """Check every result; for objects decode the exact retained bytes.

    Returns the managed bytes per object task, or ``{}`` for scalars.
    """
    require(report.get("placement_revision") == revision, f"wrong placement revision {report.get('placement_revision')}")
    require(report["tasks"].keys() == values.keys(), "wrong report coverage")
    if WORKLOADS[workload] is None:
        for name, expected in values.items():
            row = report["tasks"][name]
            require(row["status"] == "succeeded" and type(row["value"]) is type(expected) and row["value"] == expected,
                    f"{name}: wrong result {row}")
        return {}
    codec, _ = WORKLOADS[workload]
    sizes = {}
    for name, expected in values.items():
        row = report["tasks"][name]
        require(row.get("status") == "succeeded" and row.keys() == {"status", "worker", "object"},
                f"{name}: expected one managed object result, got {row}")
        reference, recorded = row["object"]["artifact"], row["object"]["codec"]
        require(recorded == CODECS[codec], f"{name}: wrong retained codec {recorded}")
        require(reference["backend"] == "local" and reference["format"] == "artifact-ref-v1",
                f"{name}: not a local managed artifact")
        digest = reference["blob_digest"].removeprefix("sha256:")
        data = (cas / reference["workspace_id"] / f"blob-{digest}").read_bytes()
        require(hashlib.sha256(data).hexdigest() == digest and len(data) == int(reference["byte_count"]),
                f"{name}: retained bytes do not match the accepted reference")
        require(decode_object(codec, data) == expected, f"{name}: retained object decodes to a different value")
        sizes[name] = len(data)
    return sizes


def traffic(sizes, tasks=TASKS):
    """Managed bytes written once per object and read once per input edge."""
    if not sizes:
        return None
    return {
        "objects": len(sizes),
        "bytes_written": sum(sizes.values()),
        "bytes_read_by_inputs": sum(sizes[parent] for _, _, parents in tasks.values() for parent in parents),
        "object_bytes": distribution(list(sizes.values())),
    }


ATTEMPTS = ("SELECT a.task, a.id, a.worker, w.logical_id, a.epoch, a.placement_revision, a.state "
            "FROM {schema}attempt a JOIN {schema}worker w ON w.incarnation = a.worker{deployment} "
            "ORDER BY a.task, a.epoch")


class Store:
    """One fresh SQLite file or PostgreSQL database for a single treatment sample."""

    def __init__(self, journey, cwd, backend, tasks=TASKS):
        self.journey, self.backend, self.tasks = journey, backend, tasks
        if backend == "postgres":
            self.db = f"pm_{secrets.token_hex(6)}"
            journey.sql("postgres", f"CREATE DATABASE {self.db} TEMPLATE template0")
            self.env, self.storage, self.schema = journey.flow_env(self.db), ("--postgres",), "flow_native_v1."
        else:
            self.db = cwd / "run.sqlite"
            self.env, self.storage, self.schema = journey.env, ("--db", str(self.db)), ""

    def rows(self, statement):
        if self.backend == "postgres":
            return [tuple(line.split("|")) for line in self.journey.sql(self.db, statement).splitlines()]
        with closing(sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True, timeout=5)) as conn:
            return [tuple(str(v) for v in row) for row in conn.execute(statement)]

    def assignments(self, owned, *, retry_lost=False):
        """One accepted attempt per task, with its receipt.

        Without `retry_lost` each task has exactly one accepted epoch-1
        attempt. With it (crash recovery under `retry_safe`), a task may
        instead have an expired epoch-1 attempt fenced by lease expiry and an
        accepted epoch-2 attempt.
        """
        rows = self.rows(ATTEMPTS.format(
            schema=self.schema, deployment="" if self.backend == "postgres" else " AND w.deployment = a.deployment"))
        accepted = "complete" if self.backend == "postgres" else "accepted"
        history = {}
        for task, attempt, worker, slot, epoch, revision, state in rows:
            history.setdefault(task, []).append((attempt, worker, slot, int(epoch), revision, state))
        require(history.keys() == self.tasks.keys(), "attempt coverage differs from the DAG")
        result = {}
        for task, attempts in history.items():
            states = [(epoch, state) for _, _, _, epoch, _, state in attempts]
            allowed = [[(1, accepted)]] + ([[(1, "expired"), (2, accepted)]] if retry_lost else [])
            require(states in allowed, f"{task}: expected one accepted attempt, got {attempts}")
            attempt, worker, slot, epoch, revision, _ = attempts[-1]
            result[task] = {"attempt": attempt, "worker_incarnation": worker, "worker_slot": slot,
                            "admitted_placement_revision": int(revision), "accepted_epoch": epoch}
            if len(attempts) > 1:
                result[task]["lost_attempt_worker_incarnation"] = attempts[0][1]
        if self.backend == "postgres":
            receipts = self.rows("SELECT task, attempt, succeeded FROM flow_native_v1.acceptance ORDER BY task")
            require(receipts == [(task, result[task]["attempt"], "t") for task in sorted(result)],
                    "acceptance receipts do not match the single accepted attempts")
        else:
            receipts = self.rows("SELECT task, epoch, succeeded FROM accepted ORDER BY task")
            require(receipts == [(task, str(result[task]["accepted_epoch"]), "1") for task in sorted(result)],
                    "expected one success receipt per task for its accepted attempt")
        if owned:
            for attempt, domain, generation in self.rows(
                "SELECT attempt, domain, generation FROM flow_native_v1.scheduling_domain_admission"
            ):
                task = next(name for name, row in result.items() if row["attempt"] == attempt)
                require(domain == self.tasks[task][0], f"{task}: admitted by domain {domain}")
                result[task]["domain_generation"] = int(generation)
            require(all("domain_generation" in row for row in result.values()), "owned attempt lacks admission")
        return result

    def durability(self):
        """The commit durability in force for this sample; fails unless synchronous.

        Returns `(settings, details)`: `settings` must be identical for every
        sample of one backend; `details` holds per-sample sizes.
        """
        if self.backend == "postgres":
            settings = dict(self.rows(
                "SELECT name, setting FROM pg_settings WHERE name IN ("
                + ", ".join(f"'{name}'" for name in POSTGRES_DURABILITY) + ") ORDER BY name"))
            require(settings.keys() == set(POSTGRES_DURABILITY), "missing PostgreSQL durability settings")
            require(all(settings[name] == "on" for name in POSTGRES_REQUIRED_ON),
                    f"PostgreSQL commit durability is not synchronous: {settings}")
            overrides, = self.rows("SELECT count(*) FROM pg_db_role_setting")
            require(overrides == ("0",), "a role or database setting could override commit durability")
            return {**settings, "role_or_database_overrides": 0}, None
        with closing(sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True, timeout=5)) as conn:
            mode, = conn.execute("PRAGMA journal_mode").fetchone()
        require(mode == "wal", "native SQLite store is not in WAL mode")
        files = {path.name: path.stat().st_size for path in self.db.parent.glob(self.db.name + "*")}
        return ({"journal_mode": mode, "writer_synchronous": "FULL (installed writer pragma, checked once)"},
                {"journal_mode": mode, "file_bytes": files})


def require_equal_durability(samples):
    """Every sample of one backend ran under identical commit durability."""
    seen = {}
    for row in samples:
        seen.setdefault(row["backend"], set()).add(json.dumps(row["durability"], sort_keys=True))
    require(all(len(values) == 1 for values in seen.values()),
            f"durability differs between samples of one backend: {seen}")
    return {backend: json.loads(next(iter(values))) for backend, values in seen.items()}


def installed_engine(venv):
    """The installed native engine, checked for the synchronous SQLite writer pragma."""
    engines = [path for path in venv.rglob(ENGINE) if path.is_file()]
    require(len(engines) == 1, f"expected one installed {ENGINE}, found {engines}")
    data = engines[0].read_bytes()
    require(SQLITE_WRITER_PRAGMA in data, "installed engine lacks the synchronous SQLite writer pragma")
    return {"path": str(engines[0].relative_to(venv)), "sha256": hashlib.sha256(data).hexdigest(),
            "sqlite_writer_pragma": SQLITE_WRITER_PRAGMA.decode()}


class PostgresProbe:
    """Cluster-level counters around one PostgreSQL sample.

    CPU is the private container cgroup's usage, so it includes the lock
    sampler and any background PostgreSQL work. WAL is the cluster insert
    position. Lock waits are sampled; short waits between samples are missed.
    """

    def __init__(self, journey, db):
        self.journey, self.db = journey, db
        self.stop = f"stop_{secrets.token_hex(6)}"

    def cpu_usec(self):
        stat = self.journey.command("container cgroup CPU", [*self.journey.docker, "exec", self.journey.name,
                                                             "cat", "/sys/fs/cgroup/cpu.stat"])
        return int(next(line.split()[1] for line in stat.splitlines() if line.startswith("usage_usec ")))

    def counters(self):
        row = json.loads(self.journey.sql(self.db, """
            SELECT json_build_object(
                'wal_insert_lsn', pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::bigint,
                'xact_commit', xact_commit, 'xact_rollback', xact_rollback,
                'blks_read', blks_read, 'blks_hit', blks_hit,
                'tup_inserted', tup_inserted, 'tup_updated', tup_updated, 'tup_deleted', tup_deleted,
                'deadlocks', deadlocks)
            FROM pg_stat_database WHERE datname = current_database()
        """))
        return {**row, "cluster_cpu_usec": self.cpu_usec()}

    @contextmanager
    def lock_sampler(self):
        self.journey.sql("postgres", "CREATE TABLE IF NOT EXISTS rf_sampler_stop (token text PRIMARY KEY)")
        script = f"""
            SET application_name = 'rf-lock-sampler';
            DO $$
            DECLARE waiting int; active int; limit_at timestamptz := clock_timestamp() + interval '300 seconds';
            BEGIN
              LOOP
                PERFORM pg_stat_clear_snapshot();
                SELECT count(*) FILTER (WHERE wait_event_type = 'Lock'),
                       count(*) FILTER (WHERE state = 'active')
                  INTO waiting, active FROM pg_stat_activity WHERE datname = '{self.db}';
                RAISE NOTICE 'S % %', waiting, active;
                EXIT WHEN clock_timestamp() > limit_at
                  OR EXISTS (SELECT 1 FROM rf_sampler_stop WHERE token = '{self.stop}');
                PERFORM pg_sleep({SAMPLER_INTERVAL_S});
              END LOOP;
            END $$;
        """
        proc = subprocess.Popen(
            [*self.journey.docker, "exec", "-i", self.journey.name, "psql", "-h", "/run/rustflow", "-U", "postgres",
             "-d", "postgres", "-XAtq", "-v", "ON_ERROR_STOP=1"],
            stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
            env=self.journey.env,
        )
        proc.stdin.write(script)
        proc.stdin.close()
        result = {}
        try:
            yield result
        finally:
            self.journey.sql("postgres", f"INSERT INTO rf_sampler_stop VALUES ('{self.stop}')")
            _, stderr = proc.communicate(timeout=30)
            require(proc.returncode == 0, f"lock sampler failed: {stderr}")
            samples = [tuple(int(v) for v in line.split("S ", 1)[1].split())
                       for line in stderr.splitlines() if "NOTICE:" in line and "S " in line]
            require(samples, "lock sampler produced no observations")
            result.update({
                "samples": len(samples),
                "samples_with_lock_waiters": sum(waiting > 0 for waiting, _ in samples),
                "max_lock_waiters": max(waiting for waiting, _ in samples),
                "mean_active_sessions": sum(active for _, active in samples) / len(samples),
            })


def popen(args, cwd, env):
    return subprocess.Popen([str(arg) for arg in args], cwd=cwd, env=env, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True, start_new_session=True)


def finish(proc, label, codes=(0,)):
    try:
        out, err = proc.communicate(timeout=TIMEOUT)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, 9)
        proc.communicate()
        raise AssertionError(f"{label}: timed out; no usable sample") from None
    require(proc.returncode in codes, f"{label}: exit {proc.returncode} (expected {codes})\n{out}\n{err}")
    return out


def wait_hot_bodies(trace, proc, count):
    deadline = monotonic() + TIMEOUT
    while sum(1 for path in trace.iterdir() if path.name.startswith("h_") and path.stat().st_size) < count:
        require(proc.poll() is None, "run exited before the takeover point")
        require(monotonic() < deadline, "takeover point was not reached")
        sleep(0.005)


def kill_engine(run, flow):
    """SIGKILL only the installed CLI's native engine; task bodies keep running."""
    children = Path(f"/proc/{run.pid}/task/{run.pid}/children")
    pids = children.read_text().split()
    require(len(pids) == 1, "expected one native engine child of flow")
    pid = int(pids[0])
    fd = os.pidfd_open(pid)
    try:
        exe = Path(f"/proc/{pid}/exe").resolve(strict=True)
        require(exe.name == ENGINE and exe.is_relative_to(flow.parents[1]),
                "refusing to signal a process outside the installed engine")
        require(children.read_text().split() == pids, "engine changed")
        signal.pidfd_send_signal(fd, signal.SIGKILL)
    finally:
        os.close(fd)


def sample_name(treatment, workload, shape="diamond"):
    name = treatment if workload == "scalar" else f"{treatment}@{workload}"
    return name if shape == "diamond" else f"{name}#{shape}"


def compatible(treatment, workload):
    """Crash recovery uses `retry_safe`, which admits scalar DAGs only."""
    return TREATMENTS[treatment][2] != "crash" or WORKLOADS[workload] is None


def schedule(shapes, workloads, treatments, rounds):
    """Blocks of one (shape, workload) pair, with every compatible treatment.

    Treatments compared with each other run back to back in one block, so they
    see similar host load. Each round rotates both the block order and the
    treatment order inside every block, so no treatment always runs first or
    last.
    """
    blocks = [(shape, workload) for shape in shapes for workload in workloads]
    plan = []
    for round_ in range(rounds):
        for shape, workload in blocks[round_ % len(blocks):] + blocks[:round_ % len(blocks)]:
            names = [name for name in treatments if compatible(name, workload)]
            if not names:
                continue
            shift = round_ % len(names)
            plan.extend((round_ + 1, shape, workload, name) for name in names[shift:] + names[:shift])
    return plan


def sample(journey, index, round_, name, workload, source, values, shape="diamond"):
    backend, mode, event = TREATMENTS[name]
    takeover = event == "takeover"
    tasks_shape = SHAPES[shape]
    cwd = journey.root / f"sample-{index:03d}"
    cwd.mkdir()
    dag = cwd / "dag.py"
    dag.write_bytes(source)
    config = cwd / "placement.json"
    policy = placement(mode, tasks_shape)
    config.write_text(json.dumps(policy), encoding="utf-8")
    trace = cwd / TRACE_DIR
    trace.mkdir()
    cas = None
    artifacts = ()
    if WORKLOADS[workload] is not None:
        cas = cwd / "cas"
        cas.mkdir(mode=0o700)
        artifacts = ("--artifact-root", cas)
    store = Store(journey, cwd, backend, tasks_shape)
    flow = journey.flow
    probe = PostgresProbe(journey, store.db) if backend == "postgres" else None
    before = probe.counters() if probe else None
    load_before = os.getloadavg()
    recovery_code = 0
    operations = {}
    cut_refusals = 0
    original = set()
    crash = None
    sampler = probe.lock_sampler() if probe else contextmanager(lambda: (yield {}))()
    with sampler as locks:
        launch = time_ns()
        started = perf_counter_ns()
        run = popen((flow, "run", dag, *store.storage, *artifacts, "--placement", config), cwd, store.env)
        revision = 1
        trigger = None
        if event is None:
            output = finish(run, f"{name} run")
        elif event == "crash":
            wait_hot_bodies(trace, run, TAKEOVER_AFTER_HOT_BODIES[shape])
            # Let the next claims land so attempts are in flight at the crash.
            sleep(CRASH_DELAY_S)
            original = {row[0] for row in store.rows(f"SELECT incarnation FROM {store.schema}worker")}
            kill_engine(run, flow)
            crash = trigger = time_ns()
            finish(run, f"{name} crashed engine", codes=(137,))
            # The same placement, at the next revision, resumes the run; lost
            # attempts retry only after their leases expire.
            config.write_text(json.dumps(policy | {"expected_revision": 1}), encoding="utf-8")
            t0 = perf_counter_ns()
            recovery = popen((flow, "resume", dag, *store.storage, "--placement", config), cwd, store.env)
            # Exit 1 is the documented hold: a lost attempt whose completion was
            # already prepared stays held even under retry_safe. It is checked below.
            output = finish(recovery, f"{name} resume after crash", codes=(0, 1))
            recovery_code = recovery.returncode
            operations["recovery_resume"] = perf_counter_ns() - t0
            revision = json.loads(output)["placement_revision"]
        else:
            wait_hot_bodies(trace, run, TAKEOVER_AFTER_HOT_BODIES[shape])
            trigger = time_ns()
            original = {row[0] for row in store.rows(
                f"SELECT incarnation FROM {store.schema}worker")}
            if mode == "owned":
                def operator(*args):
                    t0 = perf_counter_ns()
                    out = finish(popen((flow, "placement-domain", *args, "--postgres"), cwd, store.env),
                                 f"placement-domain {args[0]}")
                    operations[args[0]] = perf_counter_ns() - t0
                    return json.loads(out)
                grant = operator("inspect", "hot")
                require(grant["generation"] == 1 and not grant["draining"], "unexpected initial hot grant")
                drained = operator("drain", "hot", "--token", grant["token"])
                require(drained["draining"], "drain did not stop new hot admission")
                t0 = perf_counter_ns()
                partial = json.loads(finish(run, f"{name} drained original", codes=(1,)))
                operations["drain_to_original_exit"] = perf_counter_ns() - t0
                require(any(row == {"status": "pending"} for row in partial["tasks"].values()),
                        "drained original did not leave pending hot work")
                applied = operator("handoff", "hot", "--token", drained["token"], "--worker-slot", "a")
                require(applied["generation"] == 2 and not applied["draining"]
                        and applied["owner"] not in original, "handoff did not install a fresh owner")
                revision = applied["placement_revision"]
                config.write_text(json.dumps(policy | {"expected_revision": revision}), encoding="utf-8")
                output = finish(popen((flow, "resume", dag, *store.storage, *artifacts, "--placement", config),
                                      cwd, store.env), f"{name} resume after handoff")
            else:
                revision = 2
                config.write_text(json.dumps(policy | {"expected_revision": 1}), encoding="utf-8")
                while True:
                    replacement = popen((flow, "resume", dag, *store.storage, *artifacts, "--placement", config),
                                        cwd, store.env)
                    try:
                        output = finish(replacement, f"{name} live replacement")
                        break
                    except AssertionError as error:
                        if not (cas is not None and replacement.returncode == 2 and CUT_REFUSAL in str(error)
                                and cut_refusals + 1 < REPLACEMENT_ATTEMPTS):
                            raise
                        cut_refusals += 1
                partial = finish(run, f"{name} superseded original", codes=(0, 1))
                operations["superseded_original_exit_code"] = run.returncode
                require(json.loads(partial)["placement_revision"] in (1, 2), "superseded report lost its revision")
        elapsed = perf_counter_ns() - started
        end = time_ns()
    load_after = os.getloadavg()
    after = probe.counters() if probe else None
    durability, details = store.durability()
    report = json.loads(output)
    if recovery_code:
        held = check_held_recovery(store, report, values, revision, trace, tasks_shape)
        dag.unlink()
        config.unlink()
        inspected = finish(popen((flow, "inspect", *store.storage), cwd, store.env), f"{name} source-free inspect")
        require(json.loads(inspected) == report, "source-free inspection differs from the held report")
        return {
            "index": index, "round": round_, "treatment": sample_name(name, workload, shape),
            "placement_treatment": name, "workload": workload, "shape": shape, "backend": backend, "mode": mode,
            "takeover": False, "event": event, "durability": durability, "outcome": "held",
            "command_elapsed_ns": elapsed, "loadavg_before": load_before, "loadavg_after": load_after,
            "crash": {**held, "crash_to_end_ns": end - crash, "operations_ns": operations,
                      "lease_ms": PREVIEW_LEASE_MS},
        }
    sizes = check_report(report, values, revision, workload, cas)
    assignments = store.assignments(mode == "owned", retry_lost=event == "crash")
    retried = {task for task, row in assignments.items() if row["accepted_epoch"] == 2}
    spans = parse_trace(trace, tasks_shape, retried)
    metrics = timeline(spans, assignments, launch, end, tasks_shape, mode)
    check_placement(mode, takeover, metrics["tasks"], original)
    if takeover:
        metrics["takeover"] = {**takeover_metrics(metrics["tasks"], spans, original, trigger, end,
                                                  require_replacement_work=mode == "owned"),
                               "operations_ns": operations, "replacement_cut_refusals": cut_refusals}
    if crash is not None:
        metrics["crash"] = {**crash_metrics(metrics["tasks"], spans, original, crash, end),
                            "operations_ns": operations, "lease_ms": PREVIEW_LEASE_MS}
    # The retained result is reproducible without the source or placement file.
    dag.unlink()
    config.unlink()
    inspected = finish(popen((flow, "inspect", *store.storage), cwd, store.env), f"{name} source-free inspect")
    require(json.loads(inspected) == report, "source-free inspection differs from the final report")
    require(store.assignments(mode == "owned", retry_lost=event == "crash") == assignments,
            "inspection changed attempts or receipts")
    native = {}
    if probe:
        native = {key: after[key] - before[key] for key in before}
        native["wal_insert_lsn_span_bytes"] = native.pop("wal_insert_lsn")
        native["lock_sampling"] = locks
    else:
        native = details
    return {
        "index": index, "round": round_, "treatment": sample_name(name, workload, shape),
        "placement_treatment": name, "workload": workload, "shape": shape, "backend": backend, "mode": mode,
        "takeover": takeover, "event": event, "durability": durability,
        "command_elapsed_ns": elapsed, "loadavg_before": load_before,
        "loadavg_after": load_after, "spans": spans, "native": native, "artifact_traffic": traffic(sizes, tasks_shape),
        **metrics,
    }


def summarize(samples):
    groups = {}
    held = {}
    for row in samples:
        if row.get("outcome") == "held":
            held.setdefault(row["treatment"], []).append(row)
        else:
            groups.setdefault(row["treatment"], []).append(row)

    def med(rows, key):
        return median(key(row) for row in rows)

    def pooled(rows, key):
        return distribution([v for r in rows for v in key(r)])

    summary = {}
    for name, rows in groups.items():
        first_round = min(r["round"] for r in rows)
        later = [r for r in rows if r["round"] != first_round]
        entry = {
            "workload": rows[0]["workload"], "shape": rows[0]["shape"], "backend": rows[0]["backend"],
            "placement_treatment": rows[0]["placement_treatment"],
            "samples": len(rows),
            "makespan_ns": spread(r["makespan_ns"] for r in rows),
            "makespan_ns_median": med(rows, lambda r: r["makespan_ns"]),
            "makespan_ns_range": [min(r["makespan_ns"] for r in rows), max(r["makespan_ns"] for r in rows)],
            "first_round_makespan_ns": med([r for r in rows if r["round"] == first_round],
                                           lambda r: r["makespan_ns"]),
            "later_rounds_makespan_ns_median": med(later, lambda r: r["makespan_ns"]) if later else None,
            "completions_per_second_median": med(rows, lambda r: r["completions_per_second"]),
            "useful_body_fraction_median": med(rows, lambda r: r["useful_body_fraction"]),
            "before_first_body_ns_median": med(rows, lambda r: r["before_first_body_ns"]),
            "after_last_body_ns_median": med(rows, lambda r: r["after_last_body_ns"]),
            "dependent_ready_to_body_ns": pooled(rows, lambda r: r["dependent_ready_to_body_ns"]),
            "root_launch_to_body_ns": pooled(rows, lambda r: r["root_launch_to_body_ns"]),
            "cold_ready_to_body_ns": pooled(rows, lambda r: r["cold_ready_to_body_ns"]),
            "warm_ready_to_body_ns": pooled(rows, lambda r: r["warm_ready_to_body_ns"]),
            "warm_turnaround_ns": pooled(rows, lambda r: r["warm_turnaround_ns"]),
            # Dependent tasks; root waits since launch are startup (root_launch_to_body_ns).
            **{key: pooled(rows, lambda r, key=key: [t[key] for t in r["tasks"].values() if not t["root"]])
               for key in ("queue_age_ns", "queue_idle_eligible_ns", "queue_contended_ns")},
            "queue_depth_max_median": med(rows, lambda r: r["queue"]["queue_depth_max"]),
            "queue_depth_time_mean_median": med(rows, lambda r: r["queue"]["queue_depth_time_mean"]),
            "slot_busy_jain_median": med(rows, lambda r: r["queue"]["slot_busy_jain"]),
            "slot_task_count_jain_median": med(rows, lambda r: r["queue"]["slot_task_count_jain"]),
            "groups": {group: {
                "completed_after_launch_ns_median": med(rows, lambda r: r["groups"][group]["completed_after_launch_ns"]),
                "ready_to_body_ns": pooled(rows, lambda r: r["groups"][group]["ready_to_body_ns"]),
                "queue_age_ns": pooled(rows, lambda r: r["groups"][group]["queue_age_ns"]),
                "queue_idle_eligible_ns": pooled(rows, lambda r: r["groups"][group]["queue_idle_eligible_ns"]),
                "queue_contended_ns": pooled(rows, lambda r: r["groups"][group]["queue_contended_ns"]),
            } for group in GROUPS},
            "slot_busy_share_median": {
                slot: med(rows, lambda r: r["slots"].get(slot, {}).get("busy_ns", 0) / r["body_ns_total"])
                for slot in sorted({slot for r in rows for slot in r["slots"]})
            },
            "loadavg_1m_before": spread(r["loadavg_before"][0] for r in rows),
        }
        if rows[0]["artifact_traffic"]:
            entry["artifact_traffic"] = {
                key: med(rows, lambda r: r["artifact_traffic"][key])
                for key in ("bytes_written", "bytes_read_by_inputs")
            }
        if rows[0]["takeover"]:
            effective = [r for r in rows if r["takeover"]["effective"]]
            entry["takeover_effective_samples"] = len(effective)
            entry["takeover_medians_ns"] = {
                key: med(effective, lambda r: r["takeover"][key])
                for key in ("trigger_to_first_replacement_body_ns",
                            "last_original_body_end_to_first_replacement_body_ns", "trigger_to_end_ns")
            } if effective else None
        if rows[0]["event"] == "crash":
            retried = [r for r in rows if r["crash"]["crash_to_first_retried_body_ns"] is not None]
            entry["crash"] = {
                "samples_with_retried_attempts": len(retried),
                "lost_attempts_retried": spread(r["crash"]["lost_attempts_retried"] for r in rows),
                "orphan_bodies_completed_total": sum(r["crash"]["orphan_bodies_completed"] for r in rows),
                "crash_to_first_recovery_body_ns": spread(r["crash"]["crash_to_first_recovery_body_ns"] for r in rows),
                "crash_to_first_retried_body_ns": (
                    spread(r["crash"]["crash_to_first_retried_body_ns"] for r in retried) if retried else None),
                "crash_to_end_ns": spread(r["crash"]["crash_to_end_ns"] for r in rows),
            }
        if rows[0]["backend"] == "postgres":
            entry["postgres_medians"] = {
                key: med(rows, lambda r: r["native"][key])
                for key in ("wal_insert_lsn_span_bytes", "xact_commit", "cluster_cpu_usec", "tup_inserted",
                            "tup_updated")
            }
            entry["lock_sampled_waiting_fraction_median"] = med(
                rows, lambda r: r["native"]["lock_sampling"]["samples_with_lock_waiters"]
                / r["native"]["lock_sampling"]["samples"])
        summary[name] = entry
    for name, rows in held.items():
        entry = summary.setdefault(name, {"workload": rows[0]["workload"], "shape": rows[0]["shape"],
                                          "backend": rows[0]["backend"],
                                          "placement_treatment": rows[0]["placement_treatment"], "samples": 0})
        entry["held_recovery"] = {
            "samples": len(rows),
            "held_tasks": [r["crash"]["held_tasks"] for r in rows],
            "held_with_prepared_completion": sum(r["crash"]["held_with_prepared_completion"] for r in rows),
            "crash_to_end_ns": spread(r["crash"]["crash_to_end_ns"] for r in rows),
        }
    return summary


def collect(wheel, parent, *, wheel_sha256, source_commit, rounds, treatments, workloads=("scalar",),
            shapes=("diamond",)):
    sys.path.insert(0, str(ROOT / "tools"))
    sys.path.insert(0, str(ROOT / "tests/installed"))
    from ordinary_object_workload import PROBE, file_sha, verify_install
    from ordinary_objects import PIP, fixture_wheel
    from ordinary_postgres_microbatch import fixture_settings
    from ordinary_scalar_measurement import host_storage, postgres_storage, startup
    from postgres_preview import Journey

    require(sys.platform == "linux" and platform.machine() == "x86_64" and sys.implementation.name == "cpython",
            "use Linux x86-64 and stock CPython matching the wheel")
    require(parent.is_dir() and parent.stat().st_uid == os.getuid() and parent.stat().st_mode & 0o077 == 0
            and not parent.is_relative_to(ROOT), "use an owner-private scratch parent outside the checkout")
    digest = file_sha(wheel)
    require(digest == wheel_sha256, "wheel does not match the expected SHA-256")
    docker = shutil.which("docker")
    require(docker is not None, "local Docker with the cached postgres:16.4 image is required")
    dags = {(shape, workload): make_dag(workload, SHAPES[shape]) for shape in shapes for workload in workloads}
    crash_dags = {shape: make_dag("scalar", SHAPES[shape], retry_safe=True) for shape in shapes}
    plan = schedule(shapes, workloads, treatments, rounds)
    require(plan, "no compatible (workload, treatment) pair selected")
    loads = {"before_setup": os.getloadavg()}
    samples = []
    with tempfile.TemporaryDirectory(prefix="pm-", dir=parent) as tmp:
        journey = Journey(Path(tmp), Path(docker).resolve())
        require(len(os.fsencode(journey.socket / ".s.PGSQL.5432")) < 108, "Unix socket path too long")
        journey.install(wheel)
        custom = any(WORKLOADS[workload] and WORKLOADS[workload][0] == "custom" for workload in workloads)
        if custom:
            # The packaged custom codec is an ordinary installed project.
            fixture = fixture_wheel(journey.root, CUSTOM_CODEC_SOURCE, model_source="")
            journey.command("install custom codec project",
                            [journey.flow.with_name("python"), *PIP, "install", "--no-index", fixture])
            fixture.unlink()
        runtime = json.loads(journey.command("installed runtime", [journey.flow.with_name("python"), "-IB", "-c", PROBE]))
        identity = verify_install(wheel, journey.root / "venv", runtime)
        require(identity["source_commit"] == source_commit, "wrong installed source revision")
        engine = installed_engine(journey.root / "venv")
        del runtime["prefix"], runtime["site"]
        image = journey.command("cached image", [*journey.docker, "image", "inspect", "--format={{.Id}}", IMAGE]).strip()
        require(image == IMAGE_ID, "the retained PostgreSQL 16.4 image is required")
        sqlite_mount = host_storage(journey.root, journey.env)
        with redirect_stdout(sys.stderr), journey.server(image, persistent=True, expected_major=16) as version:
            fixture = fixture_settings(journey, image, version)
            pg_mount = postgres_storage(journey, fixture, sqlite_mount)
            resources = json.loads(journey.command(
                "container limits", [*journey.docker, "inspect", "--format={{json .HostConfig}}", journey.name]))
            loads["before_samples"] = os.getloadavg()
            probes = startup(journey, runtime["distribution"], 3)
            for round_, shape, workload, name in plan:
                source, values = (crash_dags[shape] if TREATMENTS[name][2] == "crash"
                                  else dags[(shape, workload)])
                samples.append(sample(journey, len(samples) + 1, round_, name, workload, source, values, shape))
                print(f"sample {len(samples)}/{len(plan)} {samples[-1]['treatment']}: "
                      f"{samples[-1]['command_elapsed_ns'] / 1e6:.0f} ms {samples[-1].get('outcome', 'completed')} load {samples[-1]['loadavg_before'][0]:.1f}",
                      file=sys.stderr, flush=True)
            loads["after_samples"] = os.getloadavg()
    require(file_sha(wheel) == digest, "wheel changed during collection")
    equal = require_equal_durability(samples)
    return {
        "scope": ("one-host installed placement comparison on a shared, concurrently loaded machine; "
                  "unflushed caches; nearest-rank percentiles over the pooled samples; no capacity, "
                  "scaling or single-node-equivalence claim"),
        "artifact": identity, "runtime": runtime, "installed_engine": engine,
        "driver_sha256": file_sha(Path(__file__)),
        "journey_source_git": subprocess.check_output(["git", "-C", ROOT, "rev-parse", "HEAD"], text=True).strip(),
        "platform": {
            "machine": platform.machine(), "kernel": platform.release(), "libc": platform.libc_ver(),
            "affinity_cpu_count": len(os.sched_getaffinity(0)), "loadavg": loads,
            "cpu_model": next(line.partition(":")[2].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
                              if line.startswith("model name")),
            "memory": Path("/proc/meminfo").read_text().splitlines()[:2],
        },
        "durability": {
            "per_backend_identical_across_samples": equal,
            "sqlite_installed_writer": {"journal_mode": "WAL", "synchronous": "FULL",
                                        "evidence": "installed engine carries the writer pragma; WAL checked per sample"},
            "postgres_installed_writer": "SET LOCAL synchronous_commit TO on",
            "sqlite_mount": sqlite_mount, "postgres_data_mount": pg_mount, "postgres": fixture,
            "postgres_container_limits": {key: resources[key] for key in ("CpuQuota", "NanoCpus", "CpusetCpus", "Memory")},
        },
        "workload": {
            "shapes": {shape: {name: {"group": g, "body_ms": ms, "parents": list(p)}
                               for name, (g, ms, p) in SHAPES[shape].items()} for shape in shapes},
            "expected_scalars": {shape: expected_values(SHAPES[shape]) for shape in shapes},
            "results": {
                workload: {
                    "representation": "inline scalar" if WORKLOADS[workload] is None else "managed local object",
                    "codec": None if WORKLOADS[workload] is None else CODECS[WORKLOADS[workload][0]],
                    "payload_chars_per_task": None if WORKLOADS[workload] is None else WORKLOADS[workload][1],
                    "dag_sha256": {shape: hashlib.sha256(dags[(shape, workload)][0]).hexdigest() for shape in shapes},
                }
                for workload in workloads
            },
            "crash_dag_sha256": {shape: hashlib.sha256(crash_dags[shape][0]).hexdigest() for shape in shapes},
            "custom_codec_source_sha256": hashlib.sha256(CUSTOM_CODEC_SOURCE.encode()).hexdigest(),
            "placements": {shape: {mode: placement(mode, SHAPES[shape])
                                   for mode in ("single", "shared", "affinity", "owned")} for shape in shapes},
            "takeover_after_hot_bodies": TAKEOVER_AFTER_HOT_BODIES, "crash_delay_s": CRASH_DELAY_S,
            "rounds": rounds, "treatments": treatments, "plan": plan,
        },
        "startup_samples": probes, "samples": samples, "summary": summarize(samples),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--wheel", required=True, type=Path)
    parser.add_argument("--wheel-sha256", required=True)
    parser.add_argument("--source-commit", required=True)
    parser.add_argument("--temp-parent", required=True, type=Path)
    parser.add_argument("--rounds", type=int, default=3, help="samples per treatment (default 3)")
    parser.add_argument("--treatment", action="append", choices=sorted(TREATMENTS),
                        help="select a treatment (repeatable; default all)")
    parser.add_argument("--workload", action="append", choices=list(WORKLOADS),
                        help="select a result workload (repeatable; default all)")
    parser.add_argument("--shape", action="append", choices=list(SHAPES),
                        help="select a DAG shape (repeatable; default all)")
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("--rounds must be positive")
    try:
        data = collect(args.wheel.resolve(), args.temp_parent.resolve(), wheel_sha256=args.wheel_sha256,
                       source_commit=args.source_commit, rounds=args.rounds,
                       treatments=args.treatment or list(TREATMENTS),
                       workloads=args.workload or list(WORKLOADS),
                       shapes=args.shape or list(SHAPES))
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"placement measurement: {error}\n")
    print(json.dumps(data, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
