"""Measure installed scalar or JSON object handoff on SQLite and socket-only PostgreSQL."""

import argparse
import json
import os
import platform
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing, redirect_stdout
from pathlib import Path
from statistics import median
from time import monotonic_ns, perf_counter_ns
from types import SimpleNamespace

from ordinary_object_workload import (
    ENGINE_PENDING, PROBE, ROOT, TRACE_DIR, command, file_sha, make_dag, receipt_oracle, require,
    schedule, sha, trace_assignments, verify_body_trace, verify_install, verify_report,
)
from ordinary_postgres_microbatch import RETAINED, db_json, fixture_settings, new_database, verify_retained

IMAGE = "postgres:16.4"
IMAGE_ID = "sha256:e62fbf9d3e2b49816a32c400ed2dba83e3b361e6833e624024309c35d334b412"
PAIRS = 5
BODY_MS = (5, 150)
TIMEOUT = 30
EXPECTED = {"source": False, "compute": 42, "sink": None}
SDK_RESUME_ONE = """\
import json
import sys
from rflow.local import LocalRunIncomplete, resume

source, cas, db = sys.argv[1:]
try:
    resume(source, db or None, postgres=not db, artifact_root=cas, max_attempts=1)
except LocalRunIncomplete as exc:
    print(json.dumps(exc.report))
    raise SystemExit(exc.returncode)
raise AssertionError("bounded resume should leave pending tasks")
"""
DAG = """\
import time
from rflow.local import task

@task
def source():
    time.sleep({seconds!r})
    return False

@task(inputs={{"value": "source"}})
def compute(value):
    if value is not False:
        raise ValueError("expected original False")
    time.sleep({seconds!r})
    return 42

@task(inputs={{"value": "compute"}})
def sink(value):
    if type(value) is not int or value != 42:
        raise ValueError("expected original integer 42")
    time.sleep({seconds!r})
    return None
"""


def check_report(report):
    if report.get("route") == "engine":
        require(report["version"] == 1 and report["state"] == "succeeded"
                and report["tasks"].keys() == EXPECTED.keys(), "wrong report coverage")
        for task, expected in EXPECTED.items():
            result = report["tasks"][task]
            require(result["state"] == "succeeded" and result["attempts"] == 1
                    and type(result.get("value")) is type(expected) and result["value"] == expected,
                    f"{task}: wrong scalar result")
        return
    require(report.keys() == {"version", "tasks"} and report["version"] == 1
            and report["tasks"].keys() == EXPECTED.keys(), "wrong report coverage")
    for task, expected in EXPECTED.items():
        result = report["tasks"][task]
        value = result["value"]
        require(result.keys() == {"status", "worker", "value"}
                and result["status"] == "succeeded" and result["worker"]
                and type(value) is type(expected) and value == expected,
                f"{task}: wrong scalar result")


def sqlite_evidence(db, report, sqlite_format, expected, workers, *, across_resumes=False):
    summary, receipts = receipt_oracle(db, expected)
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as connection:
        marker, = connection.execute("PRAGMA user_version").fetchone()
        page_size, = connection.execute("PRAGMA page_size").fetchone()
        deployment, = connection.execute("SELECT incarnation FROM deployment").fetchone()
    require(marker == sqlite_format, "unexpected native SQLite format")
    return {
        **summary, "user_version": marker, "page_size": page_size, "deployment": deployment,
        "assignments": trace_assignments(db, report, receipts, workers=workers,
                                         across_resumes=across_resumes),
    }


def postgres_evidence(journey, db, report, expected, workers, *, across_resumes=False):
    evidence = db_json(journey, db, f"""
        SELECT json_build_object(
            'logged_relations', (
                SELECT count(*)=3 AND bool_and(c.relpersistence='p')
                FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname='flow_native_v1'
                  AND c.relname IN ('invocation','attempt','acceptance')
            ),
            'retained', ({RETAINED})
        )
    """)
    require(evidence["logged_relations"], "native PostgreSQL relations must be persistent and WAL-logged")
    retained = evidence["retained"]
    pending = [row for row in retained["invocations"] if row["task"] not in expected]
    require({row["task"] for row in pending} == report["tasks"].keys() - expected.keys()
            and all(row["epoch"] == 0 and row["state"] == "ready" for row in pending),
            "pending PostgreSQL tasks must still be at epoch zero")
    verify_retained({
        **retained, "invocations": [r for r in retained["invocations"] if r["task"] in expected],
    }, report, expected, across_resumes=across_resumes)
    slots = {f"local-worker-{number}" for number in range(1, workers + 1)}
    require({row["logical_id"] for row in retained["attempts"]} <= slots,
            "accepted PostgreSQL attempts used an unconfigured worker slot")
    return evidence


def engine_rows(journey, backend, db, columns, table):
    """Rows of one execution-engine table, read without writing."""
    if backend == "postgres":
        query = f"SELECT json_build_array({columns}) FROM flow_native_v2.{table}"
        return sorted(tuple(json.loads(line)) for line in journey.sql(db, query).splitlines())
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True, timeout=1)) as connection:
        return sorted(connection.execute(f"SELECT {columns} FROM {table}").fetchall())


def engine_evidence(journey, backend, db, report, expected, workers, sqlite_format, *,
                    across_resumes=False):
    """The engine's own record of an execution-engine run: one first-epoch
    success attempt and acceptance per accepted task, untouched pending
    tasks, and one worker incarnation per command (unless resumed)."""
    rows = lambda columns, table: engine_rows(journey, backend, db, columns, table)  # noqa: E731
    [(deployment,)] = rows("incarnation", "deployment")
    attempts = rows("task, id, epoch, state, worker_incarnation, commit_id", "attempt")
    acceptances = rows("task, commit_id, outcome, status", "acceptance")
    receipts = {task: {"commit": commit, "outcome": outcome} for task, commit, outcome, _ in acceptances}
    logical = dict(rows("incarnation, logical_id", "worker"))
    require([row[0] for row in attempts] == sorted(expected) and receipts.keys() == expected.keys()
            and all(state == "succeeded" and epoch == 1 and commit == receipts[task]["commit"]
                    for task, _, epoch, state, _, commit in attempts)
            and all(status == "succeeded" for *_, status in acceptances),
            "expected exactly one first-attempt success receipt per accepted task")
    pending = [row for row in rows("task, state, epoch", "invocation") if row[0] not in expected]
    require({row[0] for row in pending} == report["tasks"].keys() - expected.keys()
            and all(state in ENGINE_PENDING and epoch == 0 for _, state, epoch in pending),
            "pending tasks must still be at epoch zero")
    incarnations = {row[4] for row in attempts}
    require((across_resumes or len(incarnations) <= 1) and incarnations <= logical.keys(),
            "one command's attempts used several or unregistered worker incarnations")
    evidence = {
        "deployment": deployment,
        "attempts": [list(row) for row in attempts],
        "acceptances": [list(row) for row in acceptances],
        "assignments": {
            task: {"attempt_id": attempt, "worker_slot": worker, "slot_capacity": workers,
                   "worker_incarnation": worker, "receipt": receipts[task]}
            for task, attempt, _, _, worker, _ in attempts
        },
    }
    if backend == "postgres":
        logged = journey.sql(db, """
            SELECT count(*)=3 AND bool_and(c.relpersistence='p')
            FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname='flow_native_v2' AND c.relname IN ('invocation','attempt','acceptance')
        """).strip()
        require(logged == "t", "native PostgreSQL relations must be persistent and WAL-logged")
        return evidence
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as connection:
        marker, = connection.execute("PRAGMA user_version").fetchone()
        page_size, = connection.execute("PRAGMA page_size").fetchone()
        journal, = connection.execute("PRAGMA journal_mode").fetchone()
    require(marker == sqlite_format and journal == "wal", "unexpected engine SQLite format or journal")
    return {**evidence, "user_version": marker, "page_size": page_size, "journal_mode": journal}


def accepting_incarnations(report, evidence):
    if report.get("route") == "engine":
        return len({row[4] for row in evidence["attempts"]})
    return len({row["worker"] for row in report["tasks"].values()})


def postgres_wal_position(journey, db):
    return int(journey.sql(
        db, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')",
    ).strip())


def phase_breakdown(trace):
    spans = sorted((span["start_ns"], span["end_ns"]) for span in trace["spans"].values())
    first_start = spans[0][0]
    last_end = first_start
    active_ns = 0
    for start, end in spans:
        if end > last_end:
            active_ns += end - max(start, last_end)
            last_end = end
    return {
        "before_first_body_ns": first_start - trace["run_call_start_ns"],
        "with_body_active_ns": active_ns,
        "between_bodies_idle_ns": last_end - first_start - active_ns,
        "after_last_body_ns": trace["run_call_end_ns"] - last_end,
    }


def verify_frontier(report, cas, graph, expected, count):
    if report.get("route") == "engine":
        successes = {name: row for name, row in report["tasks"].items() if row["state"] == "succeeded"}
        require(report["tasks"].keys() == expected.keys() and len(successes) == count
                and all(not graph[name]["parents"] for name in successes)
                and all(row["state"] in ENGINE_PENDING and row["attempts"] == 0
                        for name, row in report["tasks"].items() if name not in successes),
                "bounded command did not accept exactly one more root")
        selected = {name: expected[name] for name in successes}
        artifacts = verify_report({**report, "tasks": successes}, cas, graph, selected)
        return selected, artifacts
    successes = {name: row for name, row in report["tasks"].items() if row["status"] == "succeeded"}
    require(report["tasks"].keys() == expected.keys() and len(successes) == count
            and all(not graph[name]["parents"] for name in successes)
            and all(row == {"status": "pending"} for name, row in report["tasks"].items()
                    if name not in successes), "bounded command did not accept exactly one more root")
    selected = {name: expected[name] for name in successes}
    artifacts = verify_report({**report, "tasks": successes}, cas, graph, selected)
    return selected, artifacts


def preserve_frontier(backend, before, after):
    if "acceptances" in before:  # An execution-engine record.
        require(before["deployment"] == after["deployment"]
                and all(row in after[key] for key in ("attempts", "acceptances") for row in before[key]),
                "resume changed the retained deployment, attempts or receipts")
    elif backend == "sqlite":
        require(after["deployment"] == before["deployment"]
                and all(after["assignments"].get(task) == assignment
                        for task, assignment in before["assignments"].items()),
                "resume changed the retained SQLite deployment, attempts or receipts")
    else:
        before, after = before["retained"], after["retained"]
        require(before["deployment"] == after["deployment"]
                and all(row in after[key] for key in ("attempts", "acceptances") for row in before[key]),
                "resume changed the retained PostgreSQL deployment, attempts or receipts")


def sample(journey, index, pair, backend, body_ms, workload, sqlite_format, workers, *,
           trace_task_bodies=False, measure_postgres_wal=False, exact_resume=False):
    source, graph, expected = workload
    setup_started = perf_counter_ns()
    cwd = journey.root / f"sample-{index:02d}"
    cwd.mkdir()
    dag = cwd / "dag.py"
    dag.write_bytes(source)
    if backend == "postgres":
        db = new_database(journey, str(index))
        env = journey.flow_env(db)
        storage = ("--postgres",)
    else:
        db = cwd / "run.sqlite"  # `rflow run` requires a missing database on SQLite.
        env = journey.env
        storage = ("--db", db)
    cas = None
    if graph is not None:
        cas = cwd / "cas"
        cas.mkdir(mode=0o700)
    if trace_task_bodies or exact_resume:
        trace_dir = cwd / TRACE_DIR
        trace_dir.mkdir(mode=0o700)
    setup_ns = perf_counter_ns() - setup_started
    args = (dag, *storage, "--workers", str(workers))
    if cas is not None:
        args += ("--artifact-root", cas)

    def retained(report, outcomes):
        if report.get("route") == "engine":
            return engine_evidence(journey, backend, db, report, outcomes, workers, sqlite_format,
                                   across_resumes=exact_resume)
        if backend == "postgres":
            return postgres_evidence(journey, db, report, outcomes, workers, across_resumes=exact_resume)
        return sqlite_evidence(db, report, sqlite_format, outcomes, workers, across_resumes=exact_resume)

    if exact_resume:
        raw, initial_ns = command(journey.flow, ("run", *args, "--max-attempts", "1"),
                                  cwd, env, TIMEOUT, f"{backend} bounded run", code=1)
        stopped = json.loads(raw)
        selected, initial_objects = verify_frontier(stopped, cas, graph, expected, 1)
        require({p.name for p in trace_dir.iterdir()} == selected.keys(),
                "unexpected task body at the first cut")
        original = retained(stopped, selected)
        require(json.loads(journey.command(
            "inspect pending frontier", [journey.flow, "inspect", *storage], cwd=cwd, env=env,
        )) == stopped, "inspection did not reopen the exact pending frontier")
        producer, = selected
        edited = cwd / "changed.py"
        edited.write_bytes(source + b"\n# different exact source\n")

        def refuse(candidate, error):
            require(not journey.command(
                "refuse mismatched resume", [journey.flow, "resume", candidate, *args[1:]],
                cwd=cwd, env=env, code=2, error=error,
            ) and retained(stopped, selected) == original,
                "resume refusal changed native receipt evidence")

        engine = stopped.get("route") == "engine"
        refuse(edited, "ENGINE_RESUME_MISMATCH" if engine else "resume plan does not match")
        refused = ["changed exact source"]
        if not engine:
            # An engine resume opens the named root as a store: a missing
            # one is a new, empty store that this run's inputs are not in.
            backup = cas.rename(cwd / "offline-input-cas")
            try:
                refuse(dag, "verified bytes")
            finally:
                backup.rename(cas)
            refused.append("missing CAS root")
        edited.unlink()
        sdk_args = ("-I", "-B", "-c", SDK_RESUME_ONE, dag, cas, db if backend == "sqlite" else "")
        raw, sdk_resume_ns = command(journey.flow.with_name("python"), sdk_args,
                                     cwd, env, TIMEOUT, f"{backend} bounded SDK resume", code=1)
        second = json.loads(raw)
        selected, second_objects = verify_frontier(second, cas, graph, expected, 2)
        require({p.name for p in trace_dir.iterdir()} == selected.keys(),
                "unexpected task body at the second cut")
        second_cut = retained(second, selected)
        preserve_frontier(backend, original, second_cut)
        require(second["tasks"][producer] == stopped["tasks"][producer],
                "bounded resume changed the accepted producer report")
        frontier = {
            "initial_ns": initial_ns, "sdk_resume_ns": sdk_resume_ns,
            "initial": {"report": stopped, "native": original, "objects": initial_objects},
            "second": {"report": second, "native": second_cut, "objects": second_objects},
            "refused": refused,
        }
    measure_wal = measure_postgres_wal and backend == "postgres"
    if measure_wal:
        before_run_wal = postgres_wal_position(journey, db)
    if trace_task_bodies:
        before_run = monotonic_ns()
    verb = "resume" if exact_resume else "run"
    raw, run_ns = command(journey.flow, (verb, *args), cwd, env, TIMEOUT, f"{backend} {verb}")
    if trace_task_bodies:
        after_run = monotonic_ns()
    if measure_wal:
        after_run_wal = postgres_wal_position(journey, db)
    report = json.loads(raw)
    if cas is None:
        check_report(report)
    else:
        artifacts = verify_report(report, cas, graph, expected)

    before_resume = retained(report, expected)
    if exact_resume:
        preserve_frontier(backend, second_cut, before_resume)
        require(all(report["tasks"][name] == second["tasks"][name] for name in selected),
                "finishing resume changed an accepted root report")
        require({p.name for p in trace_dir.iterdir()} == expected.keys(),
                "missing or extra task body after resume")
    trace = {}
    if trace_task_bodies:
        if "assignments" in before_resume:
            assignments = before_resume["assignments"]
        else:
            pg_retained = before_resume["retained"]
            assignments = {
                attempt["task"]: {
                    "worker_slot": attempt["logical_id"],
                    "worker_incarnation": attempt["worker"],
                    "attempt_id": attempt["id"],
                    "receipt": receipt,
                }
                # postgres_evidence verified both lists in the same task order.
                for attempt, receipt in zip(
                    pg_retained["attempts"], pg_retained["acceptances"], strict=True
                )
            }
        body_trace = verify_body_trace(trace_dir, graph, assignments, workers, before_run, after_run)
        trace = {"task_body_trace": body_trace, **phase_breakdown(body_trace)}
    if measure_wal:
        before_resume_wal = postgres_wal_position(journey, db)
    raw, resume_ns = command(journey.flow, ("resume", *args), cwd, env, TIMEOUT, f"{backend} resume")
    if measure_wal:
        after_resume_wal = postgres_wal_position(journey, db)
    require(json.loads(raw) == report, "exact completed resume changed the report")
    require(retained(report, expected) == before_resume, "completed resume changed an attempt or receipt")
    dag.unlink()
    if cas is not None:
        hidden_cas = cas.rename(cwd / "offline-cas")
    if measure_wal:
        before_inspect_wal = postgres_wal_position(journey, db)
    raw, inspect_ns = command(journey.flow, ("inspect", *storage), cwd, env, TIMEOUT, f"{backend} inspect")
    if measure_wal:
        after_inspect_wal = postgres_wal_position(journey, db)
    require(json.loads(raw) == report and retained(report, expected) == before_resume,
            "source-free inspection changed the report, attempts or receipts")
    if cas is not None:
        require(not cas.exists() and verify_report(report, hidden_cas, graph, expected) == artifacts,
                "completed resume or inspection changed retained objects")
        before_resume["verified_objects"] = artifacts
    wal_intervals = {}
    if measure_wal:
        wal_intervals = {
            "fresh_run_pg_wal_bytes": after_run_wal - before_run_wal,
            "completed_resume_pg_wal_bytes": after_resume_wal - before_resume_wal,
            "source_free_inspect_pg_wal_bytes": after_inspect_wal - before_inspect_wal,
        }
        require(all(value >= 0 for value in wal_intervals.values()), "PostgreSQL WAL position regressed")
    return {
        "index": index, "pair": pair, "backend": backend, "body_ms_per_task": body_ms,
        "configured_workers": workers,
        "setup_ns": setup_ns, "completed_resume_ns": resume_ns, "source_free_inspect_ns": inspect_ns,
        **({
            "finishing_resume_ns": run_ns, "frontier": frontier,
            "accepting_incarnations_across_commands": accepting_incarnations(report, before_resume),
        } if exact_resume else {
            "fresh_run_ns": run_ns, "fresh_completions": len(expected),
            "fresh_completions_per_second": len(expected) * 1e9 / run_ns,
            "workers_with_acceptances": accepting_incarnations(report, before_resume),
        }),
        "report": report, "retained": before_resume, **trace, **wal_intervals,
    }


def host_storage(root, env):
    data = subprocess.check_output(
        ["findmnt", "--json", "--target", root, "--output", "SOURCE,FSTYPE,MAJ:MIN,FS-OPTIONS"],
        env=env, timeout=5,
    )
    mount, = json.loads(data)["filesystems"]
    return mount


def postgres_storage(journey, fixture, sqlite_mount):
    info = journey.command("observe PostgreSQL data mount",
                           [*journey.docker, "exec", journey.name, "cat", "/proc/self/mountinfo"])
    data = fixture["settings"]["data_directory"]
    for line in info.splitlines():
        mount, fs = (part.split() for part in line.split(" - ", 1))
        if mount[4] == str(Path(data).parent):
            pg_mount = dict(zip(("fstype", "source", "fs-options"), fs, strict=True), **{"maj:min": mount[2]})
            break
    else:
        raise ValueError("missing PostgreSQL data volume in mountinfo")
    require(pg_mount["maj:min"] == sqlite_mount["maj:min"]
            and pg_mount["fstype"] == sqlite_mount["fstype"]
            and pg_mount["fstype"] not in {"tmpfs", "ramfs", "overlay"},
            "SQL data must use the same non-memory backing filesystem")
    return pg_mount


def startup(journey, version, pairs):
    python = journey.flow.with_name("python")
    samples = []
    for pair in range(pairs):
        raw, import_ns = command(
            python, ("-I", "-B", "-c", "from rflow.local import task; print('ready')"),
            journey.root, journey.env, TIMEOUT, "Python SDK import",
        )
        require(raw.strip() == b"ready", "Python import probe did not finish")
        raw, version_ns = command(journey.flow, ("--version",), journey.root, journey.env, TIMEOUT, "CLI version")
        require(raw.decode().strip() == f"RustFlow {version}", "unexpected CLI version")
        samples.append({"pair": pair + 1, "python_sdk_import_ns": import_ns, "cli_version_ns": version_ns})
    return samples


def describe(values):
    return {"n": len(values), "min": min(values), "median": median(values), "max": max(values)}


def summaries(samples, worker_counts):
    groups = {}
    for sample in samples:
        prefix = sample["backend"]
        if len(worker_counts) > 1:
            prefix += f"/{sample['configured_workers']}-worker"
        groups.setdefault(f"{prefix}/{sample['body_ms_per_task']}ms", []).append(sample)
    metrics = (
        "setup_ns", "fresh_run_ns", "completed_resume_ns", "source_free_inspect_ns",
        "fresh_completions_per_second", "workers_with_acceptances",
    )
    if "task_body_trace" in samples[0]:
        metrics += (
            "before_first_body_ns", "with_body_active_ns",
            "between_bodies_idle_ns", "after_last_body_ns",
        )
    postgres_metrics = (
        "fresh_run_pg_wal_bytes", "completed_resume_pg_wal_bytes", "source_free_inspect_pg_wal_bytes",
    )
    return {
        name: {
            key: describe([sample[key] for sample in group])
            for key in (*metrics, *postgres_metrics)
            if key in group[0]
        }
        for name, group in groups.items()
    }


def fixed_workload(body_ms, json_objects, width=1, *, trace_task_bodies=False):
    if not json_objects:
        return DAG.format(seconds=body_ms / 1000).encode(), None, EXPECTED
    graph = schedule(SimpleNamespace(
        seed=32, depth=2, width=width, fan_in=min(width, 8),
        sleep_min_ms=body_ms, sleep_max_ms=body_ms,
        payload_min=4096, payload_max=16384,
    ))
    source, expected = make_dag(graph, trace=trace_task_bodies)
    return source, graph, expected


def collect(wheel, parent, *, wheel_sha256, source_commit, sqlite_format, json_objects=False,
            compare_worker_counts=False, trace_task_bodies=False, json_width=None,
            measure_postgres_wal=False, smoke=False, exact_resume=False):
    require(sys.platform == "linux" and platform.machine() == "x86_64"
            and sys.implementation.name == "cpython" and sys.version_info[:2] == (3, 14),
            "use Linux x86-64 and stock CPython 3.14 with venv")
    require(parent.is_dir() and parent.stat().st_uid == os.getuid() and parent.stat().st_mode & 0o077 == 0
            and not parent.is_relative_to(ROOT), "use a short owner-private scratch parent outside the checkout")
    wheel_digest = file_sha(wheel)
    require(wheel_digest == wheel_sha256, "wheel does not match the expected SHA-256")
    require(sqlite_format > 0, "expected a positive SQLite format")
    docker = shutil.which("docker")
    require(docker is not None, "local Docker with cached postgres:16.4 is required")
    sys.path.insert(0, str(ROOT / "tests/installed"))
    from postgres_preview import Journey

    loads = {"before_setup": os.getloadavg()}
    require(not compare_worker_counts or json_objects, "worker comparison requires the JSON fan-out DAG")
    require(not trace_task_bodies or json_objects, "task body tracing requires --json-objects")
    require(not smoke or json_objects and not compare_worker_counts,
            "--smoke requires --json-objects with one worker per store")
    require(json_width is None or json_objects and 1 <= json_width <= 16,
            "JSON width requires --json-objects and 1–16 tasks per layer")
    worker_counts = (1, 2) if compare_worker_counts else (1,)
    width = json_width if json_width is not None else (2 if compare_worker_counts else 1)
    require(not exact_resume or smoke and width >= 2 and not trace_task_bodies and not measure_postgres_wal,
            "--exact-resume requires --smoke with JSON width at least 2 and no timing instrumentation")
    pairs = 1 if smoke else PAIRS
    body_durations = BODY_MS[:1] if smoke else BODY_MS
    workloads = {
        ms: fixed_workload(ms, json_objects, width, trace_task_bodies=trace_task_bodies or exact_resume)
        for ms in body_durations
    }
    samples = []
    with tempfile.TemporaryDirectory(prefix="scalar-", dir=parent) as tmp:
        root = Path(tmp)
        journey = Journey(root, Path(docker).resolve())
        require(len(os.fsencode(journey.socket / ".s.PGSQL.5432")) < 108, "Unix socket path too long")
        start = perf_counter_ns()
        journey.install(wheel)
        install_ns = perf_counter_ns() - start
        runtime = json.loads(journey.command("installed runtime", [journey.flow.with_name("python"), "-IB", "-c", PROBE]))
        identity = verify_install(wheel, root / "venv", runtime)
        require(identity["source_commit"] == source_commit, "wrong installed source revision")
        del runtime["prefix"], runtime["site"]
        image = journey.command("cached image", [*journey.docker, "image", "inspect", "--format={{.Id}}", IMAGE]).strip()
        require(image == IMAGE_ID, "the retained PostgreSQL 16.4 image is required")
        sqlite_mount = host_storage(root, journey.env)
        start = perf_counter_ns()
        with redirect_stdout(sys.stderr), journey.server(image, persistent=True, on_disk=True, expected_major=16) as version:
            server_ns = perf_counter_ns() - start
            fixture = fixture_settings(journey, image, version)
            pg_mount = postgres_storage(journey, fixture, sqlite_mount)
            resources = json.loads(journey.command(
                "container limits", [*journey.docker, "inspect", "--format={{json .HostConfig}}", journey.name],
            ))
            require(journey.sql("postgres", "SHOW default_transaction_read_only").strip() == "off",
                    "PostgreSQL cluster default is read-only")
            loads["before_samples"] = os.getloadavg()
            probes = startup(journey, runtime["distribution"], pairs)
            for pair in range(pairs):
                durations = body_durations if pair % 2 == 0 else body_durations[::-1]
                for duration in durations:
                    backends = ("sqlite", "postgres") if (pair + BODY_MS.index(duration)) % 2 == 0 else ("postgres", "sqlite")
                    for backend in backends:
                        counts = worker_counts if pair % 2 == 0 else worker_counts[::-1]
                        for workers in counts:
                            samples.append(sample(
                                journey, len(samples) + 1, pair + 1, backend, duration,
                                workloads[duration], sqlite_format, workers,
                                trace_task_bodies=trace_task_bodies,
                                 measure_postgres_wal=measure_postgres_wal, exact_resume=exact_resume,
                            ))
            loads["after_samples"] = os.getloadavg()
    require(file_sha(wheel) == wheel_digest, "wheel changed during collection")
    return {
        "scope": ("local installed correctness smoke; clocks are diagnostic only" if smoke else
                  "local installed comparison; unflushed caches; no tail qualification"),
        "artifact": identity, "runtime": runtime,
        "inputs_sha256": {name: file_sha(ROOT / name) for name in (
            "tools/ordinary_scalar_measurement.py", "tools/ordinary_object_workload.py",
            "tools/ordinary_postgres_microbatch.py", "tests/installed/postgres_preview.py",
            "tests/installed/preview_matrix.py",
        )},
        "journey_source_git": subprocess.check_output(
            ["git", "-C", ROOT, "rev-parse", "HEAD"], text=True, timeout=5,
        ).strip(),
        "platform": {
            "machine": platform.machine(), "kernel": platform.release(), "libc": platform.libc_ver(),
            "affinity_cpu_count": len(os.sched_getaffinity(0)), "loadavg": loads,
            "cpu_model": next(line.partition(":")[2].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
                              if line.startswith("model name")),
            "memory": Path("/proc/meminfo").read_text().splitlines()[0],
        },
        "durability": {
            "sqlite_installed_writer": {"journal_mode": "WAL", "synchronous": "FULL",
                                        "evidence": "exact wheel source native connect; WAL checked after each run"},
            "postgres_installed_writer": "SET LOCAL synchronous_commit TO on",
            "sqlite_mount": sqlite_mount, "postgres_data_mount": pg_mount,
            "postgres": fixture,
            "postgres_container_limits": {key: resources[key] for key in ("CpuQuota", "NanoCpus", "CpusetCpus", "Memory")},
        },
        "setup_ns": {"offline_install_and_help_checks": install_ns, "postgres_start_to_ready": server_ns},
        "workload": {
            "kind": "json_objects" if json_objects else "scalar",
            "trace_task_bodies": trace_task_bodies,
            "measure_postgres_wal": measure_postgres_wal,
            "exact_resume": exact_resume,
            **({"worker_counts": worker_counts} if compare_worker_counts else {"workers": 1}),
            "pairs_per_duration": pairs, "body_ms_per_task": body_durations,
            "sqlite_format": sqlite_format,
            "dag_sha256": {ms: sha(plan[0]) for ms, plan in workloads.items()},
            "expected": workloads[BODY_MS[0]][2],
            **({"json_width": width, "graph_by_body_ms": {ms: plan[1] for ms, plan in workloads.items()}}
               if json_objects else {}),
        },
        "startup_samples": probes, "samples": samples,
        **({} if smoke else {"summary": summaries(samples, worker_counts)}),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--wheel", required=True, type=Path)
    parser.add_argument("--wheel-sha256", required=True, help="expected digest from the artifact manifest")
    parser.add_argument("--source-commit", required=True, help="expected full Git source commit")
    parser.add_argument("--sqlite-format", required=True, type=int, help="expected native SQLite user_version")
    parser.add_argument("--temp-parent", required=True, type=Path)
    parser.add_argument("--json-objects", action="store_true",
                        help="measure the same built-in JSON handoff on both local backends")
    parser.add_argument("--compare-worker-counts", action="store_true",
                        help="with --json-objects, pair one and two workers on the same fan-out DAG")
    parser.add_argument("--json-width", type=int, metavar="TASKS_PER_LAYER",
                        help="override the default width of the three-layer JSON DAG (1–16)")
    parser.add_argument("--smoke", action="store_true",
                        help="with --json-objects, check one paired 5 ms sample without timing summaries")
    parser.add_argument("--exact-resume", action="store_true",
                        help="with --smoke and JSON width at least 2, check two one-attempt cuts")
    parser.add_argument("--trace-task-bodies", action="store_true",
                        help="with --json-objects, measure wall time around validated task body spans")
    parser.add_argument("--measure-postgres-wal", action="store_true",
                        help="sample cluster WAL position around run, completed resume and inspect")
    args = parser.parse_args()
    try:
        data = collect(
            args.wheel.resolve(), args.temp_parent.resolve(),
            wheel_sha256=args.wheel_sha256, source_commit=args.source_commit,
            sqlite_format=args.sqlite_format, json_objects=args.json_objects, smoke=args.smoke,
            compare_worker_counts=args.compare_worker_counts,
            trace_task_bodies=args.trace_task_bodies, json_width=args.json_width,
            measure_postgres_wal=args.measure_postgres_wal, exact_resume=args.exact_resume,
        )
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"scalar measurement: {error}\n")
    print(json.dumps(data, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
