"""Compare installed shared, affinity and owned task placement under equal durability.

The driver runs one skewed DAG shape through the installed `flow` command on a
fresh local SQLite store and a fresh database in a disposable socket-only
PostgreSQL 16.4 cluster. Workloads vary the result representation over that
shape: inline scalars, or managed objects of two payload sizes encoded with
built-in JSON, trusted pickle or a packaged custom codec. Every treatment of a
workload uses the same source, task bodies, codec and commit durability.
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
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing, contextmanager, redirect_stdout
from pathlib import Path
from statistics import median
from time import monotonic, perf_counter_ns, sleep, time_ns

ROOT = Path(__file__).resolve().parents[1]
IMAGE = "postgres:16.4"
IMAGE_ID = "sha256:e62fbf9d3e2b49816a32c400ed2dba83e3b361e6833e624024309c35d334b412"
TRACE_DIR = "trace"
TIMEOUT = 90
TAKEOVER_AFTER_HOT_BODIES = 4
SAMPLER_INTERVAL_S = 0.01
SLOTS = ("a", "b")
# Object replacement refuses, without changing policy or work, when the task
# cut changes during its byte preflight; the operator then retries.
CUT_REFUSAL = "could not confirm placement activation"
REPLACEMENT_ATTEMPTS = 5
KIB = 1024
MIB = 1024 * KIB
OBJECT_MAX_BYTES = 4 * MIB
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

# name: (group, body milliseconds, parents). Values are derived below.
TASKS = {
    "h_r0": ("hot", 40, ()), "h_r1": ("hot", 160, ()),
    "h_r2": ("hot", 80, ()), "h_r3": ("hot", 220, ()),
    "h_m0": ("hot", 60, ("h_r0", "h_r1")), "h_m1": ("hot", 120, ("h_r1", "h_r2")),
    "h_m2": ("hot", 30, ("h_r2", "h_r3")), "h_m3": ("hot", 200, ("h_r3", "h_r0")),
    "h_m4": ("hot", 90, ("h_r0", "h_r2")), "h_m5": ("hot", 140, ("h_r1", "h_r3")),
    "h_j0": ("hot", 50, ("h_m0", "h_m1", "h_m2")), "h_j1": ("hot", 180, ("h_m3", "h_m4", "h_m5")),
    "c_r0": ("cold", 30, ()), "c_r1": ("cold", 90, ()),
    "c_m": ("cold", 60, ("c_r0", "c_r1")), "c_t": ("cold", 40, ("c_m",)),
}
GROUPS = ("hot", "cold")
TREATMENTS = {
    # (backend, mode, takeover)
    "sqlite/single": ("sqlite", "single", False),
    "sqlite/shared": ("sqlite", "shared", False),
    "sqlite/affinity": ("sqlite", "affinity", False),
    "sqlite/shared+takeover": ("sqlite", "shared", True),
    "postgres/single": ("postgres", "single", False),
    "postgres/shared": ("postgres", "shared", False),
    "postgres/affinity": ("postgres", "affinity", False),
    "postgres/owned": ("postgres", "owned", False),
    "postgres/shared+takeover": ("postgres", "shared", True),
    "postgres/owned+takeover": ("postgres", "owned", True),
}


def require(ok, message):
    if not ok:
        raise AssertionError(message)


def expected_values():
    values = {}
    for index, (name, (group, _, parents)) in enumerate(TASKS.items()):
        if name == "c_r0":
            values[name] = False
        elif name == "c_r1":
            values[name] = None
        elif name == "c_m":
            values[name] = 7
        elif group == "cold":
            values[name] = values["c_m"] * 6
        else:
            values[name] = sum(values[parent] for parent in parents) + 10 * index + 1
    return values


def object_numbers():
    """The integer each object result carries; every task's differs."""
    numbers = {}
    for index, (name, (_, _, parents)) in enumerate(TASKS.items()):
        numbers[name] = sum(numbers[parent] for parent in parents) + 10 * index + 1
    return numbers


def object_value(name, n, size):
    unit = name + "|"
    return {"task": name, "n": n, "blob": (unit * (size // len(unit) + 1))[:size]}


def make_dag(workload="scalar"):
    if WORKLOADS[workload] is not None:
        return make_object_dag(workload)
    values = expected_values()
    lines = [
        '"""Generated placement measurement DAG; bodies record one wall-clock span."""',
        "import os",
        "import time",
        "from flow_sdk.local import task",
        "",
        "def _body(name, ms):",
        "    start = time.time_ns()",
        "    time.sleep(ms / 1000)",
        "    end = time.time_ns()",
        f"    with open(os.path.join({TRACE_DIR!r}, name), 'a', encoding='ascii') as trace:",
        "        trace.write(f'{start} {end} {os.getpid()}\\n')",
        "",
        "def _check(value, expected):",
        "    if type(value) is not type(expected) or value != expected:",
        "        raise ValueError('unexpected predecessor value')",
        "",
    ]
    for name, (_, ms, parents) in TASKS.items():
        arguments = [f"p{i}" for i in range(len(parents))]
        if parents:
            mapping = ", ".join(f"{arg!r}: {parent!r}" for arg, parent in zip(arguments, parents, strict=True))
            lines.append(f"@task(inputs={{{mapping}}})")
        else:
            lines.append("@task")
        lines.append(f"def {name}({', '.join(arguments)}):")
        for arg, parent in zip(arguments, parents, strict=True):
            lines.append(f"    _check({arg}, {values[parent]!r})")
        lines.append(f"    _body({name!r}, {ms})")
        lines.append(f"    return {values[name]!r}")
        lines.append("")
    return "\n".join(lines).encode(), values


def make_object_dag(workload):
    """Every task returns a managed object and checks each decoded predecessor."""
    codec, size = WORKLOADS[workload]
    descriptor = CODECS[codec]
    numbers = object_numbers()
    lines = [
        '"""Generated placement measurement DAG; bodies record one wall-clock span."""',
        "import os",
        "import time",
        "from flow_sdk.local import task",
        "",
        "def _body(name, ms):",
        "    start = time.time_ns()",
        "    time.sleep(ms / 1000)",
        "    end = time.time_ns()",
        f"    with open(os.path.join({TRACE_DIR!r}, name), 'a', encoding='ascii') as trace:",
        "        trace.write(f'{start} {end} {os.getpid()}\\n')",
        "",
        "def _value(name, n):",
        "    unit = name + '|'",
        f"    return {{'task': name, 'n': n, 'blob': (unit * ({size} // len(unit) + 1))[:{size}]}}",
        "",
        "def _check(value, name, n):",
        "    if type(value) is not dict or value != _value(name, n):",
        "        raise ValueError('unexpected predecessor value')",
        "",
    ]
    for name, (_, ms, parents) in TASKS.items():
        arguments = [f"p{i}" for i in range(len(parents))]
        mapping = ", ".join(f"{arg!r}: {parent!r}" for arg, parent in zip(arguments, parents, strict=True))
        inputs = f"inputs={{{mapping}}}, " if parents else ""
        lines.append(f"@task({inputs}output_codec={descriptor!r})")
        lines.append(f"def {name}({', '.join(arguments)}):")
        for arg, parent in zip(arguments, parents, strict=True):
            lines.append(f"    _check({arg}, {parent!r}, {numbers[parent]!r})")
        lines.append(f"    _body({name!r}, {ms})")
        lines.append(f"    return _value({name!r}, {numbers[name]!r})")
        lines.append("")
    values = {name: object_value(name, numbers[name], size) for name in TASKS}
    return "\n".join(lines).encode(), values


def decode_object(codec, data):
    """Decode retained bytes in the driver; the fixture produced them (trusted)."""
    if codec == "json":
        return json.loads(data)
    if codec == "pickle":
        return pickle.loads(data)
    return marshal.loads(data)


def placement(mode):
    groups = {group: {"tasks": [name for name, row in TASKS.items() if row[0] == group]} for group in GROUPS}
    config = {"groups": groups, "profiles": {"a": {}} if mode == "single" else {slot: {} for slot in SLOTS}}
    if mode == "affinity":
        config["prefer"] = {name: ("a" if row[0] == "hot" else "b") for name, row in TASKS.items()}
    elif mode == "owned":
        config["domains"] = {
            group: {"members": {"groups": [{"name": group, "scope": "direct"}]}, "owner_slot": slot}
            for group, slot in zip(GROUPS, SLOTS, strict=True)
        }
    else:
        require(mode in ("single", "shared"), f"unknown mode {mode}")
    return config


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


def parse_trace(directory):
    spans = {}
    for path in sorted(directory.iterdir()):
        lines = path.read_text(encoding="ascii").splitlines()
        require(path.name in TASKS and len(lines) == 1, f"{path.name}: task body ran {len(lines)} times")
        start, end, pid = (int(part) for part in lines[0].split())
        require(start < end, f"{path.name}: inverted body span")
        spans[path.name] = {"start_ns": start, "end_ns": end, "pid": pid}
    require(spans.keys() == TASKS.keys(), f"missing task bodies: {sorted(TASKS.keys() - spans.keys())}")
    return spans


def timeline(spans, assignments, launch_ns, end_ns):
    """Derive dispatch, slot and group metrics from accepted body spans.

    `ready_to_body_ns` is the time from the later predecessor body end (or the
    command launch for a root) to the task body start. It includes predecessor
    completion, its durable acceptance, readiness, claim, dispatch and input
    decoding; it is not an isolated claim latency.
    """
    tasks = {}
    for name, (group, ms, parents) in TASKS.items():
        span = spans[name]
        ready = max((spans[parent]["end_ns"] for parent in parents), default=launch_ns)
        tasks[name] = {
            "group": group, "requested_body_ms": ms, "root": not parents,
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
        members = [name for name in TASKS if TASKS[name][0] == group]
        groups[group] = {
            "completed_after_launch_ns": max(spans[name]["end_ns"] for name in members) - launch_ns,
            "busy_ns": sum(tasks[name]["body_ns"] for name in members),
            "ready_to_body_ns": [tasks[name]["ready_to_body_ns"] for name in members if TASKS[name][2]],
        }
    busy = sum(row["body_ns"] for row in tasks.values())
    return {
        "makespan_ns": end_ns - launch_ns,
        "before_first_body_ns": first - launch_ns,
        "after_last_body_ns": end_ns - last,
        "body_ns_total": busy,
        "useful_body_fraction": busy / (end_ns - launch_ns),
        "completions_per_second": len(TASKS) * 1e9 / (end_ns - launch_ns),
        "dependent_ready_to_body_ns": [row["ready_to_body_ns"] for row in tasks.values() if not row["root"]],
        "root_launch_to_body_ns": [row["ready_to_body_ns"] for row in tasks.values() if row["root"]],
        "slots": slots, "groups": groups, "tasks": tasks,
    }


def takeover_metrics(tasks, spans, original, trigger_ns, end_ns):
    """Summarize the replacement boundary from recorded incarnations and spans."""
    before = [name for name, row in tasks.items() if row["worker_incarnation"] in original]
    after = [name for name in tasks if name not in before]
    require(before and after, "takeover must leave work on both sides of the boundary")
    last_original = max(spans[name]["end_ns"] for name in before)
    first_replacement = min(spans[name]["start_ns"] for name in after)
    return {
        "tasks_by_original_incarnations": len(before),
        "tasks_by_replacement_incarnations": len(after),
        "trigger_to_first_replacement_body_ns": first_replacement - trigger_ns,
        "last_original_body_end_to_first_replacement_body_ns": first_replacement - last_original,
        "trigger_to_end_ns": end_ns - trigger_ns,
        "original_bodies_started_after_trigger": sum(spans[name]["start_ns"] > trigger_ns for name in before),
    }


def check_placement(mode, takeover, tasks, original):
    slots = {name: row["worker_slot"] for name, row in tasks.items()}
    if mode == "single":
        require(set(slots.values()) == {"a"}, "single-worker treatment used another slot")
    if mode == "owned":
        require(all(slots[name] == ("a" if TASKS[name][0] == "hot" else "b") for name in TASKS),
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


def traffic(sizes):
    """Managed bytes written once per object and read once per input edge."""
    if not sizes:
        return None
    return {
        "objects": len(sizes),
        "bytes_written": sum(sizes.values()),
        "bytes_read_by_inputs": sum(sizes[parent] for _, _, parents in TASKS.values() for parent in parents),
        "object_bytes": distribution(list(sizes.values())),
    }


ATTEMPTS = ("SELECT a.task, a.id, a.worker, w.logical_id, a.epoch, a.placement_revision, a.state "
            "FROM {schema}attempt a JOIN {schema}worker w ON w.incarnation = a.worker{deployment} "
            "ORDER BY a.task, a.epoch")


class Store:
    """One fresh SQLite file or PostgreSQL database for a single treatment sample."""

    def __init__(self, journey, cwd, backend):
        self.journey, self.backend = journey, backend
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

    def assignments(self, owned):
        rows = self.rows(ATTEMPTS.format(
            schema=self.schema, deployment="" if self.backend == "postgres" else " AND w.deployment = a.deployment"))
        accepted = "complete" if self.backend == "postgres" else "accepted"
        result = {}
        for task, attempt, worker, slot, epoch, revision, state in rows:
            require(task not in result and epoch == "1" and state == accepted,
                    f"{task}: expected one accepted first attempt, got {rows}")
            result[task] = {"attempt": attempt, "worker_incarnation": worker, "worker_slot": slot,
                            "admitted_placement_revision": int(revision)}
        require(result.keys() == TASKS.keys(), "attempt coverage differs from the DAG")
        if self.backend == "postgres":
            receipts = self.rows("SELECT task, attempt, succeeded FROM flow_native_v1.acceptance ORDER BY task")
            require(receipts == [(task, result[task]["attempt"], "t") for task in sorted(result)],
                    "acceptance receipts do not match the single accepted attempts")
        else:
            receipts = self.rows("SELECT task, epoch, succeeded FROM accepted ORDER BY task")
            require(receipts == [(task, "1", "1") for task in sorted(result)],
                    "expected one first-attempt success receipt per task")
        if owned:
            for attempt, domain, generation in self.rows(
                "SELECT attempt, domain, generation FROM flow_native_v1.scheduling_domain_admission"
            ):
                task = next(name for name, row in result.items() if row["attempt"] == attempt)
                require(domain == TASKS[task][0], f"{task}: admitted by domain {domain}")
                result[task]["domain_generation"] = int(generation)
            require(all("domain_generation" in row for row in result.values()), "owned attempt lacks admission")
        return result

    def durability(self):
        if self.backend == "postgres":
            return None
        with closing(sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True, timeout=5)) as conn:
            mode, = conn.execute("PRAGMA journal_mode").fetchone()
        require(mode == "wal", "native SQLite store is not in WAL mode")
        files = {path.name: path.stat().st_size for path in self.db.parent.glob(self.db.name + "*")}
        return {"journal_mode": mode, "file_bytes": files}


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


def sample_name(treatment, workload):
    return treatment if workload == "scalar" else f"{treatment}@{workload}"


def sample(journey, index, round_, name, workload, source, values):
    backend, mode, takeover = TREATMENTS[name]
    cwd = journey.root / f"sample-{index:03d}"
    cwd.mkdir()
    dag = cwd / "dag.py"
    dag.write_bytes(source)
    config = cwd / "placement.json"
    policy = placement(mode)
    config.write_text(json.dumps(policy), encoding="utf-8")
    trace = cwd / TRACE_DIR
    trace.mkdir()
    cas = None
    artifacts = ()
    if WORKLOADS[workload] is not None:
        cas = cwd / "cas"
        cas.mkdir(mode=0o700)
        artifacts = ("--artifact-root", cas)
    store = Store(journey, cwd, backend)
    flow = journey.flow
    probe = PostgresProbe(journey, store.db) if backend == "postgres" else None
    before = probe.counters() if probe else None
    load_before = os.getloadavg()
    operations = {}
    cut_refusals = 0
    original = set()
    sampler = probe.lock_sampler() if probe else contextmanager(lambda: (yield {}))()
    with sampler as locks:
        launch = time_ns()
        started = perf_counter_ns()
        run = popen((flow, "run", dag, *store.storage, *artifacts, "--placement", config), cwd, store.env)
        revision = 1
        trigger = None
        if not takeover:
            output = finish(run, f"{name} run")
        else:
            wait_hot_bodies(trace, run, TAKEOVER_AFTER_HOT_BODIES)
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
    report = json.loads(output)
    sizes = check_report(report, values, revision, workload, cas)
    spans = parse_trace(trace)
    assignments = store.assignments(mode == "owned")
    metrics = timeline(spans, assignments, launch, end)
    check_placement(mode, takeover, metrics["tasks"], original)
    if takeover:
        metrics["takeover"] = {**takeover_metrics(metrics["tasks"], spans, original, trigger, end),
                               "operations_ns": operations, "replacement_cut_refusals": cut_refusals}
    # The retained result is reproducible without the source or placement file.
    dag.unlink()
    config.unlink()
    inspected = finish(popen((flow, "inspect", *store.storage), cwd, store.env), f"{name} source-free inspect")
    require(json.loads(inspected) == report, "source-free inspection differs from the final report")
    require(store.assignments(mode == "owned") == assignments, "inspection changed attempts or receipts")
    native = {}
    if probe:
        native = {key: after[key] - before[key] for key in before}
        native["wal_insert_lsn_span_bytes"] = native.pop("wal_insert_lsn")
        native["lock_sampling"] = locks
    else:
        native = store.durability()
    return {
        "index": index, "round": round_, "treatment": sample_name(name, workload), "placement_treatment": name,
        "workload": workload, "backend": backend, "mode": mode,
        "takeover": takeover, "command_elapsed_ns": elapsed, "loadavg_before": load_before,
        "loadavg_after": load_after, "spans": spans, "native": native, "artifact_traffic": traffic(sizes),
        **metrics,
    }


def summarize(samples):
    groups = {}
    for row in samples:
        groups.setdefault(row["treatment"], []).append(row)

    def med(rows, key):
        return median(key(row) for row in rows)

    summary = {}
    for name, rows in groups.items():
        entry = {
            "workload": rows[0]["workload"],
            "samples": len(rows),
            "makespan_ns_median": med(rows, lambda r: r["makespan_ns"]),
            "makespan_ns_range": [min(r["makespan_ns"] for r in rows), max(r["makespan_ns"] for r in rows)],
            "completions_per_second_median": med(rows, lambda r: r["completions_per_second"]),
            "useful_body_fraction_median": med(rows, lambda r: r["useful_body_fraction"]),
            "before_first_body_ns_median": med(rows, lambda r: r["before_first_body_ns"]),
            "after_last_body_ns_median": med(rows, lambda r: r["after_last_body_ns"]),
            "dependent_ready_to_body_ns": distribution(
                [v for r in rows for v in r["dependent_ready_to_body_ns"]]),
            "root_launch_to_body_ns": distribution([v for r in rows for v in r["root_launch_to_body_ns"]]),
            "groups": {group: {
                "completed_after_launch_ns_median": med(rows, lambda r: r["groups"][group]["completed_after_launch_ns"]),
                "ready_to_body_ns": distribution([v for r in rows for v in r["groups"][group]["ready_to_body_ns"]]),
            } for group in GROUPS},
            "slot_busy_share_median": {
                slot: med(rows, lambda r: r["slots"].get(slot, {}).get("busy_ns", 0) / r["body_ns_total"])
                for slot in sorted({slot for r in rows for slot in r["slots"]})
            },
        }
        if rows[0]["artifact_traffic"]:
            entry["artifact_traffic"] = {
                key: med(rows, lambda r: r["artifact_traffic"][key])
                for key in ("bytes_written", "bytes_read_by_inputs")
            }
        if rows[0]["takeover"]:
            entry["takeover_medians_ns"] = {
                key: med(rows, lambda r: r["takeover"][key])
                for key in ("trigger_to_first_replacement_body_ns",
                            "last_original_body_end_to_first_replacement_body_ns", "trigger_to_end_ns")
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
    return summary


def collect(wheel, parent, *, wheel_sha256, source_commit, rounds, treatments, workloads=("scalar",)):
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
    dags = {workload: make_dag(workload) for workload in workloads}
    plan = [(workload, name) for workload in workloads for name in treatments]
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
            for round_ in range(rounds):
                # Rotate the treatment order so no treatment always runs first or last.
                shift = round_ % len(plan)
                for workload, name in plan[shift:] + plan[:shift]:
                    source, values = dags[workload]
                    samples.append(sample(journey, len(samples) + 1, round_ + 1, name, workload, source, values))
                    print(f"sample {len(samples)} {samples[-1]['treatment']}: "
                          f"{samples[-1]['makespan_ns'] / 1e6:.0f} ms", file=sys.stderr, flush=True)
            loads["after_samples"] = os.getloadavg()
    require(file_sha(wheel) == digest, "wheel changed during collection")
    return {
        "scope": ("one-host installed placement comparison on a shared, concurrently loaded machine; "
                  "unflushed caches; nearest-rank percentiles over the pooled samples; no capacity, "
                  "scaling or single-node-equivalence claim"),
        "artifact": identity, "runtime": runtime,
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
            "sqlite_installed_writer": {"journal_mode": "WAL", "synchronous": "FULL",
                                        "evidence": "native connect sets synchronous=FULL; WAL checked per sample"},
            "postgres_installed_writer": "SET LOCAL synchronous_commit TO on",
            "sqlite_mount": sqlite_mount, "postgres_data_mount": pg_mount, "postgres": fixture,
            "postgres_container_limits": {key: resources[key] for key in ("CpuQuota", "NanoCpus", "CpusetCpus", "Memory")},
        },
        "workload": {
            "tasks": {name: {"group": g, "body_ms": ms, "parents": list(p)} for name, (g, ms, p) in TASKS.items()},
            "expected": dags["scalar"][1] if "scalar" in dags else None,
            "results": {
                workload: {
                    "representation": "inline scalar" if WORKLOADS[workload] is None else "managed local object",
                    "codec": None if WORKLOADS[workload] is None else CODECS[WORKLOADS[workload][0]],
                    "payload_chars_per_task": None if WORKLOADS[workload] is None else WORKLOADS[workload][1],
                    "dag_sha256": hashlib.sha256(dags[workload][0]).hexdigest(),
                }
                for workload in workloads
            },
            "custom_codec_source_sha256": hashlib.sha256(CUSTOM_CODEC_SOURCE.encode()).hexdigest(),
            "placements": {mode: placement(mode) for mode in ("single", "shared", "affinity", "owned")},
            "takeover_after_hot_bodies": TAKEOVER_AFTER_HOT_BODIES, "rounds": rounds, "treatments": treatments,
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
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("--rounds must be positive")
    try:
        data = collect(args.wheel.resolve(), args.temp_parent.resolve(), wheel_sha256=args.wheel_sha256,
                       source_commit=args.source_commit, rounds=args.rounds,
                       treatments=args.treatment or list(TREATMENTS),
                       workloads=args.workload or list(WORKLOADS))
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"placement measurement: {error}\n")
    print(json.dumps(data, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
