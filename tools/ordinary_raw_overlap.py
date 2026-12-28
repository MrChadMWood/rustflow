"""Calibrate an identical installed raw-artifact DAG on SQLite and opt-in PostgreSQL."""

import argparse
import json
import os
import platform
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
from collections import Counter
from contextlib import closing, redirect_stdout
from pathlib import Path

from ordinary_object_workload import (
    PROBE, ROOT, canonical, command, file_sha, require, sha, verify_install,
)
from ordinary_postgres_microbatch import (
    CUT, IMAGE, MANIFEST_SHA256, WHEEL_SHA256, fixture_settings, raw_control,
    sample as postgres_sample, verify_artifact, verify_results,
)
from ordinary_sqlite_microbatch import (
    COMMAND_TIMEOUT_S, REPETITIONS, SQLITE_FORMAT, WORKERS, storage_snapshot, workload,
)

SQLITE_RETAINED = {
    "acceptances": """
        SELECT run, revision, task, epoch, commit_id, succeeded, digest,
               blob_sha256(bundle) AS bundle_sha256
        FROM accepted ORDER BY task
    """,
    "attempts": """
        SELECT a.run, a.revision, a.task, a.epoch, a.id, a.state, a.worker, w.logical_id
        FROM attempt a JOIN worker w ON w.incarnation=a.worker AND w.deployment=a.deployment
        ORDER BY a.task
    """,
    "invocations": """
        SELECT run, revision, task, epoch, state, retry_safe, retry_delay_ms, deadline_at_ms
        FROM invocation ORDER BY task
    """,
}


def sqlite_retained(db):
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True, timeout=1)) as con:
        version, = con.execute("PRAGMA user_version").fetchone()
        journal, = con.execute("PRAGMA journal_mode").fetchone()
        require(version == SQLITE_FORMAT and journal == "wal", "expected native format 70 in WAL mode")
        con.create_function("blob_sha256", 1, lambda blob: sha(blob) if blob else None, deterministic=True)
        con.row_factory = sqlite3.Row
        rows = {key: [dict(row) for row in con.execute(query)]
                for key, query in SQLITE_RETAINED.items()}
        require(con.execute("SELECT count(*) FROM attempt").fetchone()[0] == len(rows["attempts"]),
                "attempt without a joined worker")
    return {"format": version, "journal_mode": journal, **rows}


def verify_sqlite_retained(rows, report, expected):
    count = len(expected)
    tables = [rows[name] for name in ("acceptances", "attempts", "invocations")]
    require(all(len(table) == count and {r["task"] for r in table} == expected.keys()
                for table in tables), "need exactly one invocation, attempt and acceptance per task")
    require(len({(r["run"], r["revision"]) for table in tables for r in table}) == 1,
            "native rows do not belong to one run/revision")
    require(len({r["commit_id"] for r in tables[0] if r["commit_id"]}) == count
            and len({r["id"] for r in tables[1] if r["id"]}) == count,
            "missing or duplicate durable identities")
    for accepted, attempt, invocation in zip(*tables, strict=True):
        task = accepted["task"]
        # SQLite's accepted row keys the attempt by (run, revision, task, epoch).
        require(task == attempt["task"] == invocation["task"]
                and accepted["succeeded"] == 1 and accepted["digest"]
                and accepted["bundle_sha256"]
                and accepted["epoch"] == attempt["epoch"] == invocation["epoch"] == 1
                and attempt["state"] == invocation["state"] == "accepted"
                and attempt["worker"] == report["tasks"][task]["worker"]
                and invocation["retry_safe"] == 0 and invocation["retry_delay_ms"] is None
                and invocation["deadline_at_ms"] is None,
                f"{task}: wrong first-attempt durable acceptance")
    workers = {(a["logical_id"], a["worker"]) for a in tables[1]}
    require({slot for slot, _ in workers} <= {f"local-worker-{i}" for i in range(1, WORKERS + 1)}
            and len({slot for slot, _ in workers}) == len(workers) == len({w for _, w in workers}),
            "accepted workers must match the configured slots")


def sqlite_sample(case, flow, env, index, graph, source, expected):
    dag, db, cas = (case / name for name in ("dag.py", "run.sqlite", "cas"))
    dag.write_bytes(source)
    cas.mkdir(mode=0o700)
    output, run_ns = command(
        flow, ("run", dag, "--db", db, "--artifact-root", cas, "--workers", str(WORKERS)),
        case, env, COMMAND_TIMEOUT_S, "installed SQLite run",
    )
    storage = storage_snapshot(db, cas)
    rows = sqlite_retained(db)
    dag.unlink()
    hidden_cas = cas.rename(case / "unavailable-cas")
    reopened, inspect_ns = command(
        flow, ("inspect", "--db", db), case, env, COMMAND_TIMEOUT_S, "installed SQLite inspect",
    )
    report = json.loads(reopened)
    require(canonical(json.loads(output)) == canonical(report) and not cas.exists() and not dag.exists(),
            "reopen changed report or recreated DAG/CAS")
    require(sqlite_retained(db) == rows, "reopen changed native retained rows")
    blobs = verify_results(report, hidden_cas, expected)
    verify_sqlite_retained(rows, report, expected)
    sizes = {task: data["file_bytes"] for task, data in blobs.items()}
    require(storage["cas_blob_file_bytes"] == sorted(sizes.values()), "post-run CAS sizes changed")
    return {
        "repetition": index + 1,
        "cache_label": "first_in_sqlite_batch" if index == 0 else "later_in_sqlite_batch",
        "run_ns": run_ns, "inspect_ns": inspect_ns, "read_only_reopen_matches": True,
        "retained": rows, "report": report, "artifacts": blobs,
        "acceptances_per_worker": dict(Counter(a["logical_id"] for a in rows["attempts"])),
        "cas_blob_bytes": sum(sizes.values()),
        "artifact_input_bytes_by_graph_edge": sum(
            sizes[parent] for node in graph.values() for parent in node["parents"]
        ),
        "post_run_pre_inspect_storage": storage,
    }


def semantics(sample):
    # Database- and execution-specific IDs, slots, timings and sizes are not semantic parity.
    return {
        "tasks": {task: row["status"] for task, row in sample["report"]["tasks"].items()},
        "inline": {task: row["value"] for task, row in sample["report"]["tasks"].items()
                   if "value" in row},
        "artifacts": sample["artifacts"],
        "cas_blob_bytes": sample["cas_blob_bytes"],
        "artifact_input_bytes_by_graph_edge": sample["artifact_input_bytes_by_graph_edge"],
        "first_attempt_acceptance_count": len(sample["retained"]["acceptances"]),
        "read_only_reopen_matches": sample["read_only_reopen_matches"],
    }


def installed_identity(wheel, root, flow, env):
    probe, _ = command(flow.with_name("python"), ("-I", "-B", "-c", PROBE),
                       root, env, COMMAND_TIMEOUT_S, "installed runtime probe")
    runtime = json.loads(probe)
    identity = verify_install(wheel, root / "venv", runtime)
    require(identity["source_commit"] == CUT and identity["wheel_sha256"] == WHEEL_SHA256,
            "installed artifact identity mismatch")
    del runtime["prefix"], runtime["site"]
    return identity, runtime


def collect_postgres(root, wheel, work, expected_install):
    # Reuse the existing raw control and its read-only/native oracles, not its JSON probe
    # or historical observations. The directory basename is also the owned container name.
    from postgres_preview import Journey

    docker = shutil.which("docker", path=os.defpath)
    require(docker is not None, "local Docker with the cached image is required for --postgres")
    journey = Journey(root, Path(docker).resolve())
    require(len(os.fsencode(journey.socket / ".s.PGSQL.5432")) < 108, "scratch path too long for Unix socket")
    journey.install(wheel)
    require(installed_identity(wheel, root, journey.flow, journey.env) == expected_install,
            "PostgreSQL install/runtime differs from SQLite")
    image_id = journey.command(
        "resolve cached image", [*journey.docker, "image", "inspect", "--format={{.Id}}", IMAGE],
    ).strip()
    require(re.fullmatch(r"sha256:[0-9a-f]{64}", image_id), "invalid local image ID")
    with redirect_stdout(sys.stderr), journey.server(image_id, persistent=True, on_disk=True, expected_major=16) as version:
        settings = fixture_settings(journey, image_id, version)
        settings["writer_synchronous_commit_from_pinned_source"] = "SET LOCAL synchronous_commit TO on"
        settings["data_filesystem"] = journey.command(
            "stat owned cluster data filesystem", [*journey.docker, "exec", journey.name, "stat",
                                                   "-f", "-c", "%T", settings["settings"]["data_directory"]],
        ).strip()
        samples = [postgres_sample(journey, i, *work) for i in range(REPETITIONS)]
    return {"durability": settings, "samples": samples}


def collect(wheel, manifest, parent, postgres):
    require(sys.platform == "linux" and platform.machine() == "x86_64"
            and sys.implementation.name == "cpython" and sys.version_info[:2] == (3, 14),
            "use Linux x86-64 and stock CPython 3.14 with venv")
    require(parent.is_relative_to("/tmp/opencode") and parent != Path("/tmp/opencode")
            and not parent.is_relative_to(ROOT) and not wheel.is_relative_to(ROOT),
            "use a private scratch directory under /tmp/opencode and a wheel outside the checkout")
    info = parent.stat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid() and (info.st_mode & 0o077) == 0,
            "scratch parent must be a private directory owned by the current user")
    verify_artifact(wheel, manifest)
    sys.path.insert(0, str(ROOT / "tests/installed"))
    from ordinary_retry import install_sqlite_venv

    work = raw_control(workload())
    graph, source, _ = work
    with tempfile.TemporaryDirectory(prefix="rf-raw-sq-", dir=parent) as tmp:
        root = Path(tmp)
        flow, env = install_sqlite_venv(root, wheel)
        install = installed_identity(wheel, root, flow, env)
        mount, = json.loads(subprocess.check_output(
            ["findmnt", "--json", "--target", tmp, "--output", "FSTYPE,FS-OPTIONS"],
            env=env, timeout=5,
        ))["filesystems"]
        sqlite_samples = []
        for i in range(REPETITIONS):
            with tempfile.TemporaryDirectory(prefix="rep-", dir=root) as case:
                sqlite_samples.append(sqlite_sample(Path(case), flow, env, i, *work))
    verify_artifact(wheel, manifest)
    pg = None
    samples = sqlite_samples.copy()
    if postgres:
        with tempfile.TemporaryDirectory(prefix="rf-raw-pg-", dir=parent) as tmp:
            pg = collect_postgres(Path(tmp), wheel, work, install)
        samples.extend(pg["samples"])
        verify_artifact(wheel, manifest)
    common = semantics(samples[0])
    require(all(canonical(semantics(s)) == canonical(common) for s in samples),
            "logical result/byte evidence differs between repetitions or backends")

    identity, runtime = install
    return {
        "purpose": "installed_same_payload_raw_artifact_overlap",
        "scope": "sqlite_then_socket_only_postgres" if postgres else "sqlite_calibration_only",
        "postgres_status": "observed" if postgres else "not_run (requires --postgres)",
        "artifact": {**identity, "manifest_sha256": MANIFEST_SHA256},
        "inputs_sha256": {name: file_sha(ROOT / name) for name in (
            "tools/ordinary_raw_overlap.py", "tools/ordinary_postgres_microbatch.py",
            "tools/ordinary_sqlite_microbatch.py", "tools/ordinary_object_workload.py",
            "tests/installed/ordinary_retry.py", "tests/installed/postgres_preview.py",
        )},
        "runtime": runtime,
        "platform": {
            "machine": platform.machine(), "kernel": platform.release(),
            "libc": platform.libc_ver(), "cpu_affinity_count": len(os.sched_getaffinity(0)),
            "cas_and_sqlite_filesystem": mount["fstype"],
            "cas_and_sqlite_compression_options": [
                o for o in mount["fs-options"].split(",") if o.startswith("compress")
            ],
        },
        "workload": {
            "graph": graph, "dag_sha256": sha(source), "workers": WORKERS,
            "repetitions_per_backend": REPETITIONS, "command_timeout_seconds": COMMAND_TIMEOUT_S,
            "task_retry": "none", "task_deadline_override": None, "cache_flush": False,
            "prior_json_or_raw_timings_used": False,
            "match_check": "all executed samples matched these logical outcomes",
            "common_outcomes": common,
        },
        "durability_boundary": {
            "sqlite_and_postgres_cas_from_pinned_source": "verify_durable syncs blob and directories before acceptance",
            "reopen": "fresh application CLI with source removed and configured CAS path absent",
            "not_measured": "crash, power loss, physical device flushes, or independent host recovery",
        },
        "comparison_limits": {
            "order": "serial SQLite batch first; PostgreSQL batch uses one already started server",
            "database_storage": "SQLite post-exit file lengths vs PostgreSQL catalog sizes and cluster LSN span",
            "timing": "elapsed CLI calls through exit, not isolated engine, DB or artifact I/O latency",
            "cache": "first/later within each batch; no claim of cold caches or matched cache state",
            "deployment": "embedded SQLite vs same-host Unix-socket PostgreSQL; not shared-worker or HA",
        },
        "sqlite": {
            "durability": {
                "journal_mode_observed": "wal", "format_observed": SQLITE_FORMAT,
                "writer_synchronous_from_pinned_source": "FULL (connection-local)",
                "writer_busy_timeout_seconds_from_pinned_source": 5,
            },
            "samples": sqlite_samples,
        },
        "postgres": pg,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--wheel", required=True, type=Path)
    parser.add_argument("--manifest", required=True, type=Path, help="qualified SHA256SUMS")
    parser.add_argument("--temp-parent", required=True, type=Path, help="private scratch under /tmp/opencode")
    parser.add_argument("--postgres", action="store_true", help="also start a private cached PostgreSQL fixture")
    args = parser.parse_args()
    try:
        result = collect(args.wheel.resolve(), args.manifest.resolve(),
                         args.temp_parent.resolve(), args.postgres)
    except (AssertionError, KeyError, OSError, sqlite3.Error, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"ordinary raw overlap: {error}\n")
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
