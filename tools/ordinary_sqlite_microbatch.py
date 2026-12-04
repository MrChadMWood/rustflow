"""Measure one finite ordinary CLI microbatch on an exact qualified Linux wheel."""

import argparse
import json
import os
import platform
import sqlite3
import subprocess
import sys
import tempfile
from collections import Counter
from contextlib import closing
from pathlib import Path

from ordinary_object_workload import (
    CODEC,
    PROBE,
    ROOT,
    canonical,
    command,
    file_sha,
    make_dag,
    receipt_oracle,
    require,
    sha,
    verify_install,
    verify_report,
)

CUT = "41d6baa843cc3c7eeea44d9bfb38057193f5149a"
WHEEL = f"rustflow_local_preview-0.1.0.dev0+g{CUT}-cp314-none-linux_x86_64.whl"
WHEEL_SHA256 = "f022b74086be19d064ec2a5184d6ba1d6d61bbcbacba907885912f341390c5fe"
WORKERS = 2
REPETITIONS = 3
COMMAND_TIMEOUT_S = 90
SQLITE_FORMAT = 70
WIDTH = 6
PAYLOAD_BYTES = (4096, 65536, 655360, 2097152, 16384, 1048576)
SLEEP_MS = (7, 25, 55, 130, 12, 85)


def verify_artifact(wheel, manifest):
    require(wheel.name == WHEEL, "the baseline needs the pinned CPython 3.14 wheel")
    contents = manifest.read_bytes()
    entries = (line.split() for line in contents.decode("ascii").splitlines())
    checksums = [digest for digest, name in (e for e in entries if len(e) == 2)
                 if name.lstrip("*") == wheel.name]
    require(checksums == [WHEEL_SHA256] and file_sha(wheel) == WHEEL_SHA256,
            "wheel bytes, artifact manifest, and qualified wheel pin must agree")
    return sha(contents)


def workload():
    graph = {}
    for layer in range(3):
        for lane in range(WIDTH):
            name = f"batch_{layer}_{lane}"
            entry = {
                "parents": [f"batch_{layer - 1}_{(lane + offset) % WIDTH}" for offset in (0, 1)]
                if layer else [],
                "sleep_ms": SLEEP_MS[(lane + 2 * layer) % WIDTH],
            }
            if layer < 2:
                entry.update(payload_bytes=PAYLOAD_BYTES[(lane + layer) % WIDTH],
                             token=sha(name.encode("ascii")))
            else:
                entry["value"] = None if lane % 2 else False
            graph[name] = entry
    return graph


def storage_snapshot(db, cas):
    sizes = {}
    for suffix in ("", "-wal", "-shm"):
        path = db.with_name(db.name + suffix)
        sizes[path.name] = path.stat().st_size if path.exists() else None
    return {
        "sqlite_file_bytes": sizes,
        "cas_blob_file_bytes": sorted(path.stat().st_size for path in cas.rglob("blob-*")),
    }


def sample(case, flow, env, index, graph, source, expected):
    dag, db, cas = (case / name for name in ("dag.py", "run.sqlite", "cas"))
    dag.write_bytes(source)
    cas.mkdir(mode=0o700)
    run, run_ns = command(
        flow, ("run", dag, "--db", db, "--artifact-root", cas, "--workers", str(WORKERS)),
        case, env, COMMAND_TIMEOUT_S, "installed flow run",
    )
    storage = storage_snapshot(db, cas)
    # Fresh CLI, with no DAG or CAS path in the request and no coordinator left running.
    inspection, inspect_ns = command(flow, ("inspect", "--db", db), case, env,
                                    COMMAND_TIMEOUT_S, "installed flow inspect")
    report = json.loads(inspection)
    require(canonical(json.loads(run)) == canonical(report), "reopen changed report")
    artifacts = verify_report(report, cas, graph, expected)
    receipts, _ = receipt_oracle(db, expected)
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True, timeout=1)) as con:
        version, = con.execute("PRAGMA user_version").fetchone()
    require(version == SQLITE_FORMAT, "unexpected native SQLite format")
    encoded = {row["task"]: row["encoded_bytes"] for row in artifacts}
    require(storage["cas_blob_file_bytes"] == sorted(encoded.values()),
            "post-run CAS files do not match the retained managed results")
    return {
        "repetition": index + 1,
        "cache_label": "first_in_batch" if index == 0 else "later_in_batch",
        "run_ns": run_ns,
        "inspect_ns": inspect_ns,
        "receipts": receipts,
        "accepted_per_worker_incarnation": dict(Counter(
            row["worker"] for row in report["tasks"].values()
        )),
        "managed_results": artifacts,
        "accepted_managed_result_bytes": sum(encoded.values()),
        "managed_input_bytes_by_graph_edge": sum(
            encoded[parent] for entry in graph.values() for parent in entry["parents"]
        ),
        "post_run_pre_inspect_storage": storage,
    }


def collect(wheel, manifest, parent):
    require(sys.platform == "linux" and platform.machine() == "x86_64"
            and sys.implementation.name == "cpython" and sys.version_info[:2] == (3, 14),
            "use Linux x86-64 and stock CPython 3.14")
    require(not parent.is_relative_to(ROOT), "scratch parent must be outside the checkout")
    manifest_sha = verify_artifact(wheel, manifest)

    # Use the maintained offline installed SQLite recipe, not a source import of flow_sdk.
    sys.path.insert(0, str(ROOT / "tests/installed"))
    from ordinary_retry import install_sqlite_venv

    graph = workload()
    source, expected = make_dag(graph)
    samples = []
    with tempfile.TemporaryDirectory(prefix="rf-sqlite-microbatch-", dir=parent) as tmp:
        root = Path(tmp)
        flow, env = install_sqlite_venv(root, wheel)
        python = flow.with_name("python")
        probe, _ = command(python, ("-I", "-B", "-c", PROBE), root, env,
                           COMMAND_TIMEOUT_S, "installed runtime probe")
        runtime = json.loads(probe)
        identity = verify_install(wheel, root / "venv", runtime)
        require(identity["source_commit"] == CUT and identity["wheel_sha256"] == WHEEL_SHA256,
                "installed artifact identity changed")
        del runtime["site"], runtime["prefix"]
        filesystem = subprocess.check_output(
            ["findmnt", "--json", "--target", tmp, "--output", "FSTYPE,FS-OPTIONS"],
            env=env, timeout=5,
        )
        mount, = json.loads(filesystem)["filesystems"]
        options = [o for o in mount["fs-options"].split(",") if o.startswith("compress")]
        for index in range(REPETITIONS):
            with tempfile.TemporaryDirectory(prefix="repetition-", dir=root) as case:
                samples.append(sample(Path(case), flow, env, index, graph, source, expected))

    return {
        "purpose": "installed_sqlite_baseline_observations_only",
        "artifact": {**identity, "manifest_sha256": manifest_sha},
        "driver_sha256": file_sha(Path(__file__)),
        "platform": {
            "kernel": platform.release(),
            "machine": platform.machine(),
            "libc": platform.libc_ver(),
            "cpu_affinity_count": len(os.sched_getaffinity(0)),
            "cpu_model": next((line.partition(":")[2].strip()
                               for line in Path("/proc/cpuinfo").read_text().splitlines()
                               if line.startswith("model name")), None),
            "filesystem": mount["fstype"],
            "filesystem_compression_options": options,
        },
        "runtime": runtime,
        "policy": {
            "workers": WORKERS, "repetitions": REPETITIONS,
            "command_timeout_seconds": COMMAND_TIMEOUT_S,
            "task_retry_policy": "none", "task_deadline_override": None,
            "initial_claim_lease_ms_from_pinned_source": 35000,
            "claim_renewal_interval_seconds_from_pinned_source": 10,
            "staging_limit_seconds_from_pinned_source": 30,
        },
        "durability": {
            "sqlite_format": SQLITE_FORMAT, "journal_mode_observed": "wal",
            "writer_synchronous_from_pinned_source": "FULL",
            "writer_busy_timeout_seconds_from_pinned_source": 5,
            "managed_cas_from_pinned_source": (
                "verified and synced stage, no-replace link, durable verification "
                "and sync_all object/namespace/root before SQLite acceptance"
            ),
            "object_codec": CODEC,
            "checks": "engine-stopped CLI reopen, read-only receipts, exact retained blob bytes",
        },
        "graph": graph, "width": WIDTH,
        "dag_sha256": sha(source), "expected_outcomes_sha256": sha(canonical(expected)),
        "samples": samples,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--wheel", required=True, type=Path)
    parser.add_argument("--manifest", required=True, type=Path, help="qualified SHA256SUMS")
    parser.add_argument("--temp-parent", required=True, type=Path, help="private local scratch parent")
    args = parser.parse_args()
    print(json.dumps(collect(args.wheel.resolve(), args.manifest.resolve(),
                             args.temp_parent.resolve()), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
