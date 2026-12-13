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
    PROBE, ROOT, TRACE_DIR, command, file_sha, make_dag, receipt_oracle, require, schedule, sha,
    trace_assignments, verify_body_trace, verify_install, verify_report,
)
from ordinary_postgres_microbatch import RETAINED, db_json, fixture_settings, new_database, verify_retained

IMAGE = "postgres:16.4"
IMAGE_ID = "sha256:e62fbf9d3e2b49816a32c400ed2dba83e3b361e6833e624024309c35d334b412"
PAIRS = 5
BODY_MS = (5, 150)
TIMEOUT = 30
EXPECTED = {"source": False, "compute": 42, "sink": None}
DAG = """\
import time
from flow_sdk.local import task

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
    require(report.keys() == {"version", "tasks"} and report["version"] == 1
            and report["tasks"].keys() == EXPECTED.keys(), "wrong report coverage")
    for task, expected in EXPECTED.items():
        result = report["tasks"][task]
        value = result["value"]
        require(result.keys() == {"status", "worker", "value"}
                and result["status"] == "succeeded" and result["worker"]
                and type(value) is type(expected) and value == expected,
                f"{task}: wrong scalar result")


def sqlite_evidence(db, report, sqlite_format, expected, workers):
    summary, receipts = receipt_oracle(db, expected)
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as connection:
        marker, = connection.execute("PRAGMA user_version").fetchone()
        page_size, = connection.execute("PRAGMA page_size").fetchone()
    require(marker == sqlite_format, "unexpected native SQLite format")
    return {
        **summary, "user_version": marker, "page_size": page_size,
        "assignments": trace_assignments(db, report, receipts, workers=workers),
    }


def postgres_evidence(journey, db, report, expected, workers):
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
    verify_retained(retained, report, expected)
    slots = {f"local-worker-{number}" for number in range(1, workers + 1)}
    require({row["logical_id"] for row in retained["attempts"]} <= slots,
            "accepted PostgreSQL attempts used an unconfigured worker slot")
    return evidence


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


def sample(journey, index, pair, backend, body_ms, workload, sqlite_format, workers, *,
           trace_task_bodies=False, measure_postgres_wal=False):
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
        db = cwd / "run.sqlite"  # `flow run` requires a missing database on SQLite.
        env = journey.env
        storage = ("--db", db)
    cas = None
    if graph is not None:
        cas = cwd / "cas"
        cas.mkdir(mode=0o700)
    if trace_task_bodies:
        trace_dir = cwd / TRACE_DIR
        trace_dir.mkdir(mode=0o700)
    setup_ns = perf_counter_ns() - setup_started
    args = (dag, *storage, "--workers", str(workers))
    if cas is not None:
        args += ("--artifact-root", cas)
    measure_wal = measure_postgres_wal and backend == "postgres"
    if measure_wal:
        before_run_wal = postgres_wal_position(journey, db)
    if trace_task_bodies:
        before_run = monotonic_ns()
    raw, run_ns = command(journey.flow, ("run", *args), cwd, env, TIMEOUT, f"{backend} run")
    if trace_task_bodies:
        after_run = monotonic_ns()
    if measure_wal:
        after_run_wal = postgres_wal_position(journey, db)
    report = json.loads(raw)
    if cas is None:
        check_report(report)
    else:
        artifacts = verify_report(report, cas, graph, expected)

    def retained():
        if backend == "postgres":
            return postgres_evidence(journey, db, report, expected, workers)
        return sqlite_evidence(db, report, sqlite_format, expected, workers)

    before_resume = retained()
    trace = {}
    if trace_task_bodies:
        if backend == "sqlite":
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
    require(retained() == before_resume, "completed resume changed an attempt or receipt")
    dag.unlink()
    if cas is not None:
        hidden_cas = cas.rename(cwd / "offline-cas")
    if measure_wal:
        before_inspect_wal = postgres_wal_position(journey, db)
    raw, inspect_ns = command(journey.flow, ("inspect", *storage), cwd, env, TIMEOUT, f"{backend} inspect")
    if measure_wal:
        after_inspect_wal = postgres_wal_position(journey, db)
    require(json.loads(raw) == report and retained() == before_resume,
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
        "workers_with_acceptances": len({task["worker"] for task in report["tasks"].values()}),
        "setup_ns": setup_ns, "fresh_run_ns": run_ns, "completed_resume_ns": resume_ns,
        "source_free_inspect_ns": inspect_ns, "fresh_completions": len(expected),
        "fresh_completions_per_second": len(expected) * 1e9 / run_ns,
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
            python, ("-I", "-B", "-c", "from flow_sdk.local import task; print('ready')"),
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
            measure_postgres_wal=False, smoke=False):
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
    pairs = 1 if smoke else PAIRS
    body_durations = BODY_MS[:1] if smoke else BODY_MS
    workloads = {
        ms: fixed_workload(ms, json_objects, width, trace_task_bodies=trace_task_bodies)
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
        with redirect_stdout(sys.stderr), journey.server(image, persistent=True, expected_major=16) as version:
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
                                measure_postgres_wal=measure_postgres_wal,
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
            measure_postgres_wal=args.measure_postgres_wal,
        )
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"scalar measurement: {error}\n")
    print(json.dumps(data, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
