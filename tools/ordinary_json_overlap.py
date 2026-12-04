"""Measure identical installed managed-JSON DAGs on SQLite and private PostgreSQL."""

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
from contextlib import redirect_stdout
from pathlib import Path
from time import perf_counter_ns

from ordinary_object_workload import (
    CODEC, PROBE, ROOT, canonical, file_sha, make_dag, receipt_oracle, require,
    sha, verify_install, verify_report,
)
from ordinary_postgres_microbatch import (
    IMAGE, RETAINED, STORAGE, db_json, fixture_settings, new_database, verify_retained,
)
from ordinary_raw_overlap import sqlite_retained, verify_sqlite_retained
from ordinary_sqlite_microbatch import (
    COMMAND_TIMEOUT_S, REPETITIONS, SQLITE_FORMAT, WIDTH, WORKERS, storage_snapshot, workload,
)

CUT = "e996b11f106188fd75e52e1137a1c0a8303e5269"
WHEEL = f"rustflow_local_preview-0.1.0.dev0+g{CUT}-cp314-none-linux_x86_64.whl"
WHEEL_SHA256 = "45052180aec81cf6cc123ed728eb961027972f8be23246f629d8e81ebf83b699"
MANIFEST_SHA256 = "145b35682caac516910372e11ae2e50dee673560e54a09217ea1d9221aef0eea"


def verify_artifact(wheel, manifest):
    contents = manifest.read_bytes()
    require(wheel.name == WHEEL and sha(contents) == MANIFEST_SHA256
            and f"{WHEEL_SHA256}  {WHEEL}" in contents.decode("ascii").splitlines()
            and file_sha(wheel) == WHEEL_SHA256, "provide the exact e996b11f wheel and SHA256SUMS")


def artifact_oracle(report, cas, graph, expected):
    artifacts = verify_report(report, cas, graph, expected)
    paths = set()
    for it in artifacts:
        task = it["task"]
        size, token = (graph[task][key] for key in ("payload_bytes", "token"))
        payload = (token * ((size + len(token) - 1) // len(token)))[:size]
        # Independent byte expectation for this generated ASCII object, not
        # re-encoding the observed value or trusting the reported digest.
        exact = json.dumps({"name": task, "markers": [False, None], "payload": payload},
                           separators=(",", ":")).encode("ascii")
        obj = report["tasks"][task]["object"]
        require(obj.keys() == {"codec", "artifact"} and it["encoded_bytes"] == len(exact)
                and it["blob_digest"] == "sha256:" + sha(exact), f"{task}: wrong JSON framing")
        ref = obj["artifact"]
        paths.add(cas / ref["workspace_id"] / f"blob-{ref['blob_digest'][7:]}")
    require(len(paths) == len(artifacts) and len({p.parent for p in paths}) == 1
            and paths == set(cas.rglob("blob-*")), "missing, duplicated or extra CAS blobs")
    sizes = {it["task"]: it["encoded_bytes"] for it in artifacts}
    return {
        "managed_results": sorted(artifacts, key=lambda it: it["task"]),
        "accepted_managed_result_bytes": sum(sizes.values()),
        "managed_input_bytes_by_graph_edge": sum(
            sizes[p] for node in graph.values() for p in node["parents"]
        ),
        "inline": {task: row["value"] for task, row in report["tasks"].items()
                   if "value" in row},
    }


def lsn_bytes(value):
    high, low = (int(part, 16) for part in value.split("/"))
    return (high << 32) + low


def pg_retained(journey, db, expected):
    rows = db_json(journey, db, RETAINED)
    require(journey.sql(db, "SELECT count(*) FROM flow_native_v1.attempt").strip()
            == str(len(expected)), "unexpected PostgreSQL base attempt count")
    descriptor = {"outputs": {task: CODEC for task in sorted(expected)
                              if "payload_sha256" in expected[task]}}
    plan = b"rustflow/pg-local-json/v1\0" + json.dumps(
        descriptor, separators=(",", ":")
    ).encode("ascii")
    pin = "sha256:" + sha(plan)
    pins = db_json(journey, db, """
        SELECT json_build_object(
          'plan', (SELECT json_build_object(
            'revision', revision, 'digest', digest, 'plan_hex', encode(plan, 'hex')
          ) FROM flow_native_v1.preview_object_plan),
          'invocations', (SELECT json_object_agg(task, output_contract)
                          FROM flow_native_v1.invocation)
        )
    """)
    require(pins["plan"] == {"revision": rows["invocations"][0]["revision"],
                            "digest": pin, "plan_hex": plan.hex()}
            and pins["invocations"] == dict.fromkeys(expected, pin),
            "wrong retained PostgreSQL provider or invocation pin")
    return {**rows, "object_pins": pins}


def sample(journey, case, postgres, index, graph, source, expected):
    setup_start = perf_counter_ns()
    dag, db, cas = (case / name for name in ("dag.py", "run.sqlite", "cas"))
    dag.write_bytes(source)
    cas.mkdir(mode=0o700)
    if postgres:
        db = new_database(journey, str(index + 1))
        env, backend = journey.flow_env(db), ["--postgres"]
    else:
        require(not db.exists(), "SQLite database must start absent")
        env, backend = journey.env, ["--db", db]
    setup_ns = perf_counter_ns() - setup_start
    before = db_json(journey, db, STORAGE) if postgres else None

    def cli(label, args):
        start = perf_counter_ns()
        out = journey.command(label, [journey.flow, *args], cwd=case, env=env,
                              timeout=COMMAND_TIMEOUT_S)
        return out, perf_counter_ns() - start

    output, run_ns = cli("installed flow run",
                         ["run", dag, *backend, "--artifact-root", cas, "--workers", str(WORKERS)])
    after = db_json(journey, db, STORAGE) if postgres else storage_snapshot(db, cas)
    if postgres:
        require(journey.sql(db, "SELECT count(*) FROM pg_stat_activity "
                            "WHERE datname=current_database() AND pid<>pg_backend_pid()").strip()
                == "0", "runner left PostgreSQL sessions behind")
        journey.sql("postgres", f"ALTER DATABASE {db} SET default_transaction_read_only = on")
        require(journey.sql(db, "SHOW transaction_read_only").strip() == "on",
                "read-only reopen not enforced")

    def retain():
        return pg_retained(journey, db, expected) if postgres else sqlite_retained(db)

    rows = retain()
    dag.unlink()
    hidden_cas = cas.rename(case / "unavailable-cas")
    reopened, inspect_ns = cli("source-free, CAS-free flow inspect", ["inspect", *backend])
    report = json.loads(reopened)
    require(canonical(json.loads(output)) == canonical(report) and not cas.exists()
            and not dag.exists() and retain() == rows,
            "stopped-runner inspect changed the report, receipts or fixture")
    logical = artifact_oracle(report, hidden_cas, graph, expected)
    digest_field = "outcome" if postgres else "digest"
    require(all(row[digest_field] == "sha256:" + row["bundle_sha256"]
                for row in rows["acceptances"]), "receipt outcome does not hash retained bundle")
    if postgres:
        verify_retained(rows, report, expected)
        storage = {
            "pre_run_storage": before, "post_run_pre_inspect_storage": after,
            "wal_insert_lsn_span_bytes": (
                lsn_bytes(after["wal_insert_lsn"]) - lsn_bytes(before["wal_insert_lsn"])
            ),
        }
        receipts = {}
    else:
        verify_sqlite_retained(rows, report, expected)
        summary, _ = receipt_oracle(db, expected)
        require(after["cas_blob_file_bytes"]
                == sorted(it["encoded_bytes"] for it in logical["managed_results"]),
                "wrong post-run CAS file sizes")
        storage = {"post_run_pre_inspect_storage": after}
        receipts = {"sqlite_receipt_summary": summary}
    workers = Counter(a["logical_id"] for a in rows["attempts"])
    require(len(workers) == WORKERS, "both slots must accept work in this observation")
    return {
        "repetition": index + 1, "database": db if postgres else db.name,
        "cache_label": "first_in_backend_batch" if index == 0 else "later_in_backend_batch",
        "sample_setup_ns": setup_ns, "run_ns": run_ns, "inspect_ns": inspect_ns,
        "read_only_reopen_matches": True, "retained": rows, "report": report,
        "acceptances_per_worker": dict(workers), "logical": logical, **storage, **receipts,
    }


def collect(wheel, manifest, parent):
    require(sys.platform == "linux" and platform.machine() == "x86_64"
            and sys.implementation.name == "cpython" and sys.version_info[:2] == (3, 14),
            "use Linux x86-64 and stock CPython 3.14 with venv")
    require(parent.is_relative_to("/tmp/opencode") and parent != Path("/tmp/opencode")
            and not parent.is_relative_to(ROOT) and not wheel.is_relative_to(ROOT),
            "use private scratch under /tmp/opencode and a wheel outside the checkout")
    info = parent.stat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid() and info.st_mode & 0o077 == 0,
            "scratch parent must be owned and private")
    verify_artifact(wheel, manifest)
    docker = shutil.which("docker", path=os.defpath)
    require(docker is not None, "local Docker with cached PostgreSQL 16.4 is required")
    sys.path.insert(0, str(ROOT / "tests/installed"))
    from postgres_preview import Journey

    graph = workload()
    source, expected = make_dag(graph)
    with tempfile.TemporaryDirectory(prefix="rf-json-", dir=parent) as tmp:
        root = Path(tmp)
        journey = Journey(root, Path(docker).resolve())
        require(len(os.fsencode(journey.socket / ".s.PGSQL.5432")) < 108,
                "scratch path too long for Unix socket")
        image = journey.command("resolve cached image", [
            *journey.docker, "image", "inspect", "--format={{.Id}}", IMAGE,
        ]).strip()
        require(re.fullmatch(r"sha256:[0-9a-f]{64}", image), "invalid image ID")
        start = perf_counter_ns()
        journey.install(wheel)
        install_ns = perf_counter_ns() - start
        start = perf_counter_ns()
        runtime = json.loads(journey.command("installed runtime", [
            journey.flow.with_name("python"), "-I", "-B", "-c", PROBE,
        ]))
        probe_ns = perf_counter_ns() - start
        identity = verify_install(wheel, root / "venv", runtime)
        require(identity["source_commit"] == CUT and identity["wheel_sha256"] == WHEEL_SHA256,
                "installed artifact provenance mismatch")
        del runtime["prefix"], runtime["site"]
        mount, = json.loads(journey.command("scratch mount", [
            "findmnt", "--json", "--target", root, "--output", "FSTYPE,FS-OPTIONS",
        ]))["filesystems"]

        def batch(postgres):
            result = []
            for i in range(REPETITIONS):
                with tempfile.TemporaryDirectory(prefix="rep-", dir=root) as case:
                    result.append(sample(journey, Path(case), postgres, i, graph, source, expected))
            return result

        sqlite_samples = batch(False)
        verify_artifact(wheel, manifest)
        start = perf_counter_ns()
        with redirect_stdout(sys.stderr), journey.server(image, persistent=True, expected_major=16) as version:
            server_start_ns = perf_counter_ns() - start
            settings = fixture_settings(journey, image, version)
            settings["writer_synchronous_commit_from_pinned_source"] = "SET LOCAL synchronous_commit TO on"
            settings["data_filesystem"] = journey.command("stat owned volume", [
                *journey.docker, "exec", journey.name, "stat", "-f", "-c", "%T",
                settings["settings"]["data_directory"],
            ]).strip()
            pg_samples = batch(True)
    verify_artifact(wheel, manifest)
    common = sqlite_samples[0]["logical"]
    require(all(s["logical"] == common for s in sqlite_samples + pg_samples),
            "logical results or exact JSON byte evidence differ across executions")
    return {
        "purpose": "installed_same_dag_managed_json_overlap_observations_only",
        "artifact": {**identity, "manifest_sha256": MANIFEST_SHA256},
        "inputs_sha256": {name: file_sha(ROOT / name) for name in (
            "tools/ordinary_json_overlap.py", "tools/ordinary_postgres_microbatch.py",
            "tools/ordinary_sqlite_microbatch.py", "tools/ordinary_raw_overlap.py",
            "tools/ordinary_object_workload.py", "tests/installed/postgres_preview.py",
        )},
        "runtime": runtime,
        "host": {
            "machine": platform.machine(), "kernel": platform.release(), "libc": platform.libc_ver(),
            "cpu_affinity_count": len(os.sched_getaffinity(0)),
            "cpu_model": next((line.partition(":")[2].strip()
                               for line in Path("/proc/cpuinfo").read_text().splitlines()
                               if line.startswith("model name")), None),
            "scratch_mount": mount,
        },
        "workload": {
            "graph": graph, "width": WIDTH, "workers": WORKERS, "repetitions_per_backend": REPETITIONS,
            "dag_sha256": sha(source), "expected_outcomes_sha256": sha(canonical(expected)),
            "command_timeout_seconds": COMMAND_TIMEOUT_S, "object_codec": CODEC,
            "task_retry": "none", "task_deadline_override": None, "cache_flush": False,
            "common_outcomes": common,
        },
        "setup": {
            "single_offline_venv_install_and_cli_help_ns": install_ns,
            "installed_interpreter_metadata_probe_ns": probe_ns,
            "private_postgres_container_start_init_and_ready_ns": server_start_ns,
        },
        "sqlite": {
            "durability": {
                "format_observed": SQLITE_FORMAT, "journal_mode_observed": "wal",
                "writer_synchronous_from_pinned_source": "FULL",
                "writer_busy_timeout_seconds_from_pinned_source": 5,
            },
            "samples": sqlite_samples,
        },
        "postgres": {"durability": settings, "samples": pg_samples},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--wheel", required=True, type=Path)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--temp-parent", required=True, type=Path, help="private scratch under /tmp/opencode")
    args = parser.parse_args()
    try:
        result = collect(args.wheel.resolve(), args.manifest.resolve(), args.temp_parent.resolve())
    except (AssertionError, KeyError, OSError, sqlite3.Error, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"ordinary JSON overlap: {error}\n")
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
