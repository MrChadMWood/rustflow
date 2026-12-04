"""Measure one finite ordinary CLI microbatch on an exact qualified Linux wheel."""

import argparse
import json
import os
import platform
import sqlite3
import subprocess
import sys
import sysconfig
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
    trace_assignments,
    verify_install,
    verify_report,
)

CUT = "41d6baa843cc3c7eeea44d9bfb38057193f5149a"
WHEEL = f"rustflow_local_preview-0.1.0.dev0+g{CUT}-cp314-none-linux_x86_64.whl"
WHEEL_SHA256 = "f022b74086be19d064ec2a5184d6ba1d6d61bbcbacba907885912f341390c5fe"
CONTROL_CUT = "4cf3c53b62e56c694b6947f674584b3860bc2b05"
CONTROL_WHEEL = f"rustflow_local_preview-0.1.0.dev0+g{CONTROL_CUT}-cp314-none-linux_x86_64.whl"
CONTROL_WHEEL_SHA256 = "7bb1a6159a0227079d28ef14dc1535df73b5d4d1aade43fab73d2479e19797d5"
CONTROL_MANIFEST_SHA256 = "c91b0acc94acb65b973a87cb1e0fa2fa7f08f22498bf7f4e7a93bf0faf90773e"
CONTROL_ORDER = ((1, 2), (2, 1), (1, 2), (2, 1))
WORKERS = 2
REPETITIONS = 3
COMMAND_TIMEOUT_S = 90
SQLITE_FORMAT = 70
WIDTH = 6
PAYLOAD_BYTES = (4096, 65536, 655360, 2097152, 16384, 1048576)
SLEEP_MS = (7, 25, 55, 130, 12, 85)


def verify_artifact(wheel, manifest, *, worker_control=False):
    name, digest = (CONTROL_WHEEL, CONTROL_WHEEL_SHA256) if worker_control else (WHEEL, WHEEL_SHA256)
    require(wheel.name == name, f"this mode needs the pinned wheel: {name}")
    contents = manifest.read_bytes()
    entries = (line.split() for line in contents.decode("ascii").splitlines())
    checksums = [digest for digest, name in (e for e in entries if len(e) == 2)
                 if name.lstrip("*") == wheel.name]
    require(checksums == [digest] and file_sha(wheel) == digest,
            "wheel bytes, artifact manifest, and qualified wheel pin must agree")
    manifest_sha = sha(contents)
    require(not worker_control or manifest_sha == CONTROL_MANIFEST_SHA256,
            "worker control needs the exact qualification manifest")
    return manifest_sha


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


def sample(case, flow, env, index, graph, source, expected, *, workers=WORKERS, worker_control=False):
    dag, db, cas = (case / name for name in ("dag.py", "run.sqlite", "cas"))
    dag.write_bytes(source)
    cas.mkdir(mode=0o700)
    if worker_control:
        # The same standalone startup/import probe used by ordinary_object_workload.
        _, startup_import_ns = command(
            flow.with_name("python"), ("-I", "-B", "-c", "from flow_sdk.local import task"),
            case, env, COMMAND_TIMEOUT_S, "installed Python startup/import probe",
        )
    run, run_ns = command(
        flow, ("run", dag, "--db", db, "--artifact-root", cas, "--workers", str(workers)),
        case, env, COMMAND_TIMEOUT_S, "installed flow run",
    )
    storage = storage_snapshot(db, cas)
    # Fresh CLI, with no DAG or CAS path in the request and no coordinator left running.
    inspection, inspect_ns = command(flow, ("inspect", "--db", db), case, env,
                                    COMMAND_TIMEOUT_S, "installed flow inspect")
    report = json.loads(inspection)
    require(canonical(json.loads(run)) == canonical(report), "reopen changed report")
    artifacts = verify_report(report, cas, graph, expected)
    receipts, receipt_rows = receipt_oracle(db, expected)
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True, timeout=1)) as con:
        version, = con.execute("PRAGMA user_version").fetchone()
    require(version == SQLITE_FORMAT, "unexpected native SQLite format")
    encoded = {row["task"]: row["encoded_bytes"] for row in artifacts}
    require(storage["cas_blob_file_bytes"] == sorted(encoded.values()),
            "post-run CAS files do not match the retained managed results")
    result = {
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
    if worker_control:
        # No task-body instrumentation: one read-only assignment query after both timed CLI exits.
        assignments = trace_assignments(db, report, receipt_rows, workers)
        slots = dict.fromkeys((f"local-worker-{n}" for n in range(1, workers + 1)), 0)
        for assignment in assignments.values():
            slots[assignment["worker_slot"]] += 1
        result.update(
            workers=workers,
            startup_import_ns=startup_import_ns,
            accepted_dispatches_per_worker_slot=slots,
            assignments=assignments,
            inline_results={name: row["value"] for name, row in report["tasks"].items()
                            if "value" in row},
        )
    return result


def paired_samples(root, flow, env, graph, source, expected):
    samples = []
    for pair, order in enumerate(CONTROL_ORDER, start=1):
        for position, workers in enumerate(order, start=1):
            with tempfile.TemporaryDirectory(prefix="repetition-", dir=root) as case:
                row = sample(Path(case), flow, env, len(samples), graph, source, expected,
                             workers=workers, worker_control=True)
            if samples:
                # IDs, receipt digests (which are run-scoped), and worker assignment may differ;
                # semantic first-attempt success is checked in each sample by receipt_oracle.
                require(all(row[key] == samples[0][key] for key in (
                    "managed_results", "inline_results", "accepted_managed_result_bytes",
                    "managed_input_bytes_by_graph_edge",
                )), "retained outcomes differ between worker-control samples")
            samples.append({**row, "pair": pair, "position_in_pair": position})
    return samples


def collect(wheel, manifest, parent, *, worker_control=False):
    require(sys.platform == "linux" and platform.machine() == "x86_64"
            and sys.implementation.name == "cpython" and sys.version_info[:2] == (3, 14),
            "use Linux x86-64 and stock CPython 3.14")
    require(not parent.is_relative_to(ROOT), "scratch parent must be outside the checkout")
    if worker_control:
        require(sys.version_info[:3] == (3, 14, 7)
                and not sysconfig.get_config_var("Py_GIL_DISABLED")
                and not sysconfig.get_config_var("Py_DEBUG"),
                "worker control requires stock CPython 3.14.7")
        require(parent.is_dir() and parent.stat().st_uid == os.getuid()
                and parent.stat().st_mode & 0o077 == 0,
                "worker control requires an owned, private local scratch parent")
    manifest_sha = verify_artifact(wheel, manifest, worker_control=worker_control)
    cut = CONTROL_CUT if worker_control else CUT
    wheel_sha = CONTROL_WHEEL_SHA256 if worker_control else WHEEL_SHA256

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
        require(identity["source_commit"] == cut and identity["wheel_sha256"] == wheel_sha,
                 "installed artifact identity changed")
        del runtime["site"], runtime["prefix"]
        filesystem = subprocess.check_output(
            ["findmnt", "--json", "--target", tmp, "--output", "FSTYPE,FS-OPTIONS"],
            env=env, timeout=5,
        )
        mount, = json.loads(filesystem)["filesystems"]
        options = [o for o in mount["fs-options"].split(",") if o.startswith("compress")]
        if worker_control:
            runtime["python_executable_sha256"] = file_sha(python)
            load_before = os.getloadavg()
            samples = paired_samples(root, flow, env, graph, source, expected)
            load_after = os.getloadavg()
        else:
            for index in range(REPETITIONS):
                with tempfile.TemporaryDirectory(prefix="repetition-", dir=root) as case:
                    samples.append(sample(Path(case), flow, env, index, graph, source, expected))

    result = {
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
    if worker_control:
        require(verify_artifact(wheel, manifest, worker_control=True) == manifest_sha,
                "qualification inputs changed during the worker control")
        result["purpose"] = "installed_sqlite_equal_durability_worker_count_control"
        del result["policy"]["repetitions"]
        result["policy"].update(workers=[1, 2], serial_worker_order_by_pair=CONTROL_ORDER)
        result["platform"].update(load_average_before=load_before, load_average_after=load_after)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--wheel", required=True, type=Path)
    parser.add_argument("--manifest", required=True, type=Path, help="qualified SHA256SUMS")
    parser.add_argument("--temp-parent", required=True, type=Path, help="private local scratch parent")
    parser.add_argument("--worker-control", action="store_true",
                        help="pair one and two workers on the qualified 4cf3c53b CPython 3.14.7 wheel")
    args = parser.parse_args()
    print(json.dumps(collect(args.wheel.resolve(), args.manifest.resolve(),
                              args.temp_parent.resolve(), worker_control=args.worker_control),
                     indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
