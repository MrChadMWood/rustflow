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
from time import perf_counter_ns
from types import SimpleNamespace

from ordinary_object_workload import (
    PROBE, ROOT, command, file_sha, make_dag, receipt_oracle, require, schedule, sha,
    trace_assignments, verify_install, verify_report,
)
from ordinary_postgres_microbatch import RETAINED, db_json, fixture_settings, new_database, verify_retained

# Wheel digest -> (source revision, SQLite format).
PINNED_WHEELS = {
    "c6f6489f3f6b541e91cd60e0c915fceb4dd685813f749fd64270f494174df28a":
        ("154b16d905e938f90b962b1f96fd825e2a52bdf8", 79),
    "adf7326540012b9d42f5235caf385ba9743c44b5f80a740732529038ec96f6f5":
        ("3017174bae2ed60150a878da76c4caa816029fdc", 80),
    "545b94a227790a688b85844a7b72ede6b1fb6e7cda96965e219fcbe93df32c81":
        ("2310fe32c22862d2a5d69653657d88bfe41df67b", 81),
}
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


def sqlite_evidence(db, report, sqlite_format, expected):
    summary, receipts = receipt_oracle(db, expected)
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as connection:
        marker, = connection.execute("PRAGMA user_version").fetchone()
        page_size, = connection.execute("PRAGMA page_size").fetchone()
    require(marker == sqlite_format, "unexpected native SQLite format")
    return {
        **summary, "user_version": marker, "page_size": page_size,
        "assignments": trace_assignments(db, report, receipts, workers=1),
    }


def postgres_evidence(journey, db, report, expected):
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
    require({row["logical_id"] for row in retained["attempts"]} == {"local-worker-1"},
            "unexpected PostgreSQL worker slot")
    return evidence


def sample(journey, index, pair, backend, body_ms, workload, sqlite_format):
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
    setup_ns = perf_counter_ns() - setup_started
    args = (dag, *storage, "--workers", "1")
    if cas is not None:
        args += ("--artifact-root", cas)
    raw, run_ns = command(journey.flow, ("run", *args), cwd, env, TIMEOUT, f"{backend} run")
    report = json.loads(raw)
    if cas is None:
        check_report(report)
    else:
        artifacts = verify_report(report, cas, graph, expected)

    def retained():
        if backend == "postgres":
            return postgres_evidence(journey, db, report, expected)
        return sqlite_evidence(db, report, sqlite_format, expected)

    before_resume = retained()
    raw, resume_ns = command(journey.flow, ("resume", *args), cwd, env, TIMEOUT, f"{backend} resume")
    require(json.loads(raw) == report, "exact completed resume changed the report")
    require(retained() == before_resume, "completed resume changed an attempt or receipt")
    dag.unlink()
    if cas is not None:
        hidden_cas = cas.rename(cwd / "offline-cas")
    raw, inspect_ns = command(journey.flow, ("inspect", *storage), cwd, env, TIMEOUT, f"{backend} inspect")
    require(json.loads(raw) == report and retained() == before_resume,
            "source-free inspection changed the report, attempts or receipts")
    if cas is not None:
        require(not cas.exists() and verify_report(report, hidden_cas, graph, expected) == artifacts,
                "completed resume or inspection changed retained objects")
        before_resume["verified_objects"] = artifacts
    return {
        "index": index, "pair": pair, "backend": backend, "body_ms_per_task": body_ms,
        "setup_ns": setup_ns, "fresh_run_ns": run_ns, "completed_resume_ns": resume_ns,
        "source_free_inspect_ns": inspect_ns, "fresh_completions": len(expected),
        "fresh_completions_per_second": len(expected) * 1e9 / run_ns,
        "report": report, "retained": before_resume,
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


def startup(journey, version):
    python = journey.flow.with_name("python")
    samples = []
    for pair in range(PAIRS):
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


def summaries(samples):
    return {
        f"{backend}/{duration}ms": {
            key: describe([s[key] for s in samples if s["backend"] == backend and s["body_ms_per_task"] == duration])
            for key in ("setup_ns", "fresh_run_ns", "completed_resume_ns", "source_free_inspect_ns",
                        "fresh_completions_per_second")
        }
        for backend in ("sqlite", "postgres") for duration in BODY_MS
    }


def fixed_workload(body_ms, json_objects):
    if not json_objects:
        return DAG.format(seconds=body_ms / 1000).encode(), None, EXPECTED
    graph = schedule(SimpleNamespace(
        seed=32, depth=2, width=1, fan_in=1,
        sleep_min_ms=body_ms, sleep_max_ms=body_ms,
        payload_min=4096, payload_max=16384,
    ))
    source, expected = make_dag(graph)
    return source, graph, expected


def collect(wheel, parent, *, json_objects=False):
    require(sys.platform == "linux" and platform.machine() == "x86_64"
            and sys.implementation.name == "cpython" and sys.version_info[:2] == (3, 14),
            "use Linux x86-64 and stock CPython 3.14 with venv")
    require(parent.is_dir() and parent.stat().st_uid == os.getuid() and parent.stat().st_mode & 0o077 == 0
            and not parent.is_relative_to(ROOT), "use a short owner-private scratch parent outside the checkout")
    wheel_digest = file_sha(wheel)
    require(wheel_digest in PINNED_WHEELS, "wrong retained wheel bytes")
    cut, sqlite_format = PINNED_WHEELS[wheel_digest]
    require(not json_objects or sqlite_format == 81,
            "JSON mode needs the pinned format-81 wheel with local PostgreSQL JSON support")
    docker = shutil.which("docker")
    require(docker is not None, "local Docker with cached postgres:16.4 is required")
    sys.path.insert(0, str(ROOT / "tests/installed"))
    from postgres_preview import Journey

    loads = {"before_setup": os.getloadavg()}
    workloads = {ms: fixed_workload(ms, json_objects) for ms in BODY_MS}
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
        require(identity["source_commit"] == cut, "wrong installed source revision")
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
            probes = startup(journey, runtime["distribution"])
            for pair in range(PAIRS):
                durations = BODY_MS if pair % 2 == 0 else BODY_MS[::-1]
                for duration in durations:
                    backends = ("sqlite", "postgres") if (pair + BODY_MS.index(duration)) % 2 == 0 else ("postgres", "sqlite")
                    for backend in backends:
                        samples.append(sample(
                            journey, len(samples) + 1, pair + 1, backend, duration,
                            workloads[duration], sqlite_format,
                        ))
            loads["after_samples"] = os.getloadavg()
    require(file_sha(wheel) == wheel_digest, "wheel changed during collection")
    return {
        "scope": "local installed comparison; unflushed caches; no tail qualification",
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
            "workers": 1, "pairs_per_duration": PAIRS, "body_ms_per_task": BODY_MS,
            "dag_sha256": {ms: sha(plan[0]) for ms, plan in workloads.items()},
            "expected": workloads[BODY_MS[0]][2],
            **({"graph_by_body_ms": {ms: plan[1] for ms, plan in workloads.items()}}
               if json_objects else {}),
        },
        "startup_samples": probes, "samples": samples, "summary": summaries(samples),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--wheel", required=True, type=Path)
    parser.add_argument("--temp-parent", required=True, type=Path)
    parser.add_argument("--json-objects", action="store_true",
                        help="measure the same built-in JSON handoff on both local backends")
    args = parser.parse_args()
    try:
        data = collect(args.wheel.resolve(), args.temp_parent.resolve(), json_objects=args.json_objects)
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"scalar measurement: {error}\n")
    print(json.dumps(data, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
