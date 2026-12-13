"""Probe installed PostgreSQL JSON microbatch parity and measure a bounded raw-byte control."""

import argparse
import json
import os
import platform
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
from collections import Counter
from contextlib import redirect_stdout
from pathlib import Path
from time import perf_counter_ns

from ordinary_object_workload import (
    PROBE,
    ROOT,
    canonical,
    file_sha,
    make_dag,
    require,
    sha,
    verify_install,
)
from ordinary_sqlite_microbatch import (
    COMMAND_TIMEOUT_S,
    PAYLOAD_BYTES,
    REPETITIONS,
    WORKERS,
    workload,
)

CUT = "83816b9b2b087b5fc011152c9dfd87dc3ae5da06"
WHEEL = f"rustflow_local_preview-0.1.0.dev0+g{CUT}-cp314-none-linux_x86_64.whl"
WHEEL_SHA256 = "a6690449a4e2d73db628ac9854ffbfedaafd341a371910bfcde277f9f5399bdd"
MANIFEST_SHA256 = "b9898df0814ee6584164fa3ae00a6eedee51a3d47d8c826f56919e422008fe3c"
IMAGE = "postgres:16.4"
SERVER_VERSION = "160004"
REFUSAL = "output_codec requires unconfigured SQLite run or resume with --artifact-root"
CONTROL_BYTES = dict(zip(PAYLOAD_BYTES, (64, 256, 640, 2048, 128, 1024), strict=True))

RETAINED = """
SELECT json_build_object(
  'deployment', (SELECT to_jsonb(d) FROM flow_native_v1.deployment d),
  'acceptances', (SELECT json_agg(r ORDER BY r.task) FROM (
    SELECT run, revision, task, attempt, commit_id, succeeded, outcome,
           encode(sha256(bundle), 'hex') AS bundle_sha256
    FROM flow_native_v1.acceptance
  ) r),
  'attempts', (SELECT json_agg(r ORDER BY r.task) FROM (
    SELECT a.run, a.revision, a.task, a.epoch, a.id, a.state, a.worker, w.logical_id
    FROM flow_native_v1.attempt a JOIN flow_native_v1.worker w ON w.incarnation=a.worker
  ) r),
  'invocations', (SELECT json_agg(r ORDER BY r.task) FROM (
    SELECT run, revision, task, state, epoch, retry_safe, ordinary_retry_delay_ms,
           deadline_at_ms
    FROM flow_native_v1.invocation
  ) r)
)
"""

STORAGE = """
SELECT json_build_object(
  'database_bytes', pg_database_size(current_database()),
  'native_relation_total_bytes', (
    SELECT sum(pg_total_relation_size(c.oid)) FROM pg_class c
    JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname='flow_native_v1' AND c.relkind='r'
  ),
  'wal_insert_lsn', pg_current_wal_insert_lsn()
)
"""


def verify_artifact(wheel, manifest):
    contents = manifest.read_bytes()
    require(wheel.name == WHEEL and sha(contents) == MANIFEST_SHA256
            and f"{WHEEL_SHA256}  {WHEEL}" in contents.decode("ascii").splitlines()
            and file_sha(wheel) == WHEEL_SHA256,
            "provide the exact qualified CPython 3.14 wheel and its SHA256SUMS")


def raw_control(graph):
    """Same topology/sleeps, but deliberately NOT the codec-managed workload."""
    graph = {
        task: {**node, "payload_bytes": CONTROL_BYTES[node["payload_bytes"]]}
        if "token" in node else node
        for task, node in graph.items()
    }
    source = [
        "import hashlib", "import time", "from flow_sdk.local import task",
        "", "", "def check_input(value, digest):",
        "    if type(value) is not bytes or hashlib.sha256(value).hexdigest() != digest:",
        '        raise ValueError("wrong retained predecessor bytes")',
    ]
    expected = {}
    for task, node in graph.items():
        inputs = {f"v{i}": parent for i, parent in enumerate(node["parents"])}
        source += ["", "", f"@task(inputs={inputs!r})", f"def {task}({', '.join(inputs)}):"]
        for param, parent in inputs.items():
            source.append(f"    check_input({param}, {sha(expected[parent])!r})")
        source.append(f"    time.sleep({node['sleep_ms']} / 1000)")
        if "token" in node:
            token, size = node["token"].encode("ascii"), node["payload_bytes"]
            copies = (size + len(token) - 1) // len(token)
            expected[task] = (token * copies)[:size]
            source.append(f"    return ({token!r} * {copies})[:{size}]")
        else:
            expected[task] = node["value"]
            source.append(f"    return {node['value']!r}")
    return graph, ("\n".join(source) + "\n").encode("ascii"), expected


def db_json(journey, db, select):
    return json.loads(journey.admin(
        db, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-c",
        f"BEGIN READ ONLY; {select}; COMMIT",
    ))


def new_database(journey, label):
    db = f"mb_{label}_{secrets.token_hex(6)}"
    journey.sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0")
    require(journey.sql(db, "SELECT to_regnamespace('flow_native_v1') IS NULL").strip()
            == "t", "database is not fresh")
    return db


def check_refusal(journey, graph):
    db = new_database(journey, "json")
    cwd = journey.root / "json"
    cwd.mkdir()
    dag, cas = cwd / "dag.py", cwd / "cas"
    source, expected = make_dag(graph)
    dag.write_bytes(source)
    cas.mkdir(mode=0o700)
    before = journey.snapshot(db)
    output = journey.command(
        "codec-managed JSON PostgreSQL preflight",
        [*journey.run_args(dag), "--artifact-root", cas],
        cwd=cwd, env=journey.flow_env(db), code=2, error=REFUSAL,
        timeout=COMMAND_TIMEOUT_S,
    )
    require(not output.strip() and journey.snapshot(db) == before
            and not list(cas.iterdir()) and set(cwd.iterdir()) == {dag, cas},
            "refused JSON run emitted a report or changed the fresh fixture")
    return {
        "database": db, "exit_code": 2, "stderr_contains": REFUSAL,
        "stdout_empty": True, "logical_database_unchanged": True, "cas_empty": True,
        "dag_sha256": sha(source), "expected_outcomes_sha256": sha(canonical(expected)),
        "graph": graph,
    }


def verify_retained(rows, report, expected, *, across_resumes=False):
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
        require(attempt["task"] == invocation["task"] == task
                and accepted["attempt"] == attempt["id"]
                and accepted["succeeded"] is True and accepted["outcome"]
                and accepted["bundle_sha256"] is not None
                and attempt["epoch"] == invocation["epoch"] == 1
                and attempt["state"] == invocation["state"] == "complete"
                and attempt["worker"] == report["tasks"][task]["worker"]
                and invocation["retry_safe"] is False
                and invocation["ordinary_retry_delay_ms"] is None
                and invocation["deadline_at_ms"] is None,
                f"{task}: wrong first-attempt durable acceptance")
    workers = {(a["logical_id"], a["worker"]) for a in tables[1]}
    require({slot for slot, _ in workers} <= {f"local-worker-{i}" for i in range(1, WORKERS + 1)}
            and len(workers) == len({w for _, w in workers})
            and (across_resumes or len({slot for slot, _ in workers}) == len(workers)),
            "accepted workers must match the configured slots")


def verify_results(report, cas, expected):
    require(report.keys() == {"version", "tasks"} and type(report["version"]) is int
            and report["version"] == 1 and report["tasks"].keys() == expected.keys(),
            "unexpected report envelope or task coverage")
    blobs, paths, workspaces = {}, set(), set()
    for task, value in expected.items():
        row = report["tasks"][task]
        require(row["status"] == "succeeded" and type(row["worker"]) is str and row["worker"],
                f"{task}: missing success or worker")
        if not isinstance(value, bytes):
            require(row.keys() == {"status", "worker", "value"} and row["value"] is value,
                    f"{task}: wrong inline False/None value")
            continue
        require(row.keys() == {"status", "worker", "artifact"}, f"{task}: not a raw artifact")
        ref = row["artifact"]
        workspace, digest = ref["workspace_id"], sha(value)
        require(re.fullmatch(r"workspace:r128:[0-9a-f]{32}", workspace) and ref == {
            "format": "artifact-ref-v1", "backend": "local", "workspace_id": workspace,
            "blob_digest": "sha256:" + digest, "byte_count": str(len(value)),
        }, f"{task}: wrong locator for expected bytes")
        path = cas / workspace / f"blob-{digest}"
        require(path.resolve().is_relative_to(cas), f"{task}: blob escaped private CAS")
        with path.open("rb") as stream:
            require(stream.read(len(value) + 1) == value, f"{task}: wrong retained bytes")
        paths.add(path)
        workspaces.add(workspace)
        blobs[task] = {"blob_digest": ref["blob_digest"], "file_bytes": path.stat().st_size}
    require(len(workspaces) == 1 and len(paths) == len(blobs)
            and set(cas.rglob("blob-*")) == paths, "unexpected or repeated CAS files")
    return blobs


def sample(journey, index, graph, source, expected):
    db = new_database(journey, str(index + 1))
    cwd = journey.root / db
    cwd.mkdir()
    dag, cas = cwd / "dag.py", cwd / "cas"
    dag.write_bytes(source)
    cas.mkdir(mode=0o700)
    env = journey.flow_env(db)

    before = db_json(journey, db, STORAGE)
    start = perf_counter_ns()
    output = journey.command(
        "installed flow run", [*journey.run_args(dag), "--artifact-root", cas],
        cwd=cwd, env=env, timeout=COMMAND_TIMEOUT_S,
    )
    run_ns = perf_counter_ns() - start
    after = db_json(journey, db, STORAGE)
    require(journey.sql(db, "SELECT count(*) FROM pg_stat_activity "
                        "WHERE datname=current_database() AND pid<>pg_backend_pid()").strip()
            == "0", "runner left database sessions behind")
    rows = db_json(journey, db, RETAINED)
    journey.sql("postgres", f"ALTER DATABASE {db} SET default_transaction_read_only = on")
    require(journey.sql(db, "SHOW transaction_read_only").strip() == "on",
            "read-only reopen not enforced")
    dag.unlink()
    hidden_cas = cas.rename(cwd / "unavailable-cas")
    start = perf_counter_ns()
    reopened = journey.command(
        "source-free, CAS-free flow inspect", [journey.flow, "inspect", "--postgres"],
        cwd=cwd, env=env, timeout=COMMAND_TIMEOUT_S,
    )
    inspect_ns = perf_counter_ns() - start
    report = json.loads(reopened)
    require(canonical(json.loads(output)) == canonical(report) and not cas.exists(),
            "read-only reopen changed report or recreated CAS")
    require(db_json(journey, db, RETAINED) == rows, "reopen changed native retained rows")
    blobs = verify_results(report, hidden_cas, expected)
    verify_retained(rows, report, expected)
    sizes = {task: data["file_bytes"] for task, data in blobs.items()}

    def lsn_integer(value):
        high, low = (int(part, 16) for part in value.split("/"))
        return (high << 32) + low

    return {
        "repetition": index + 1, "database": db,
        "cache_label": "first_in_control_batch" if index == 0 else "later_in_control_batch",
        "run_ns": run_ns, "inspect_ns": inspect_ns,
        "read_only_reopen_matches": True,
        "retained": rows, "report": report,
        "acceptances_per_worker": dict(Counter(a["logical_id"] for a in rows["attempts"])),
        "artifacts": blobs, "cas_blob_bytes": sum(sizes.values()),
        "artifact_input_bytes_by_graph_edge": sum(
            sizes[parent] for node in graph.values() for parent in node["parents"]
        ),
        "pre_run_storage": before, "post_run_pre_inspect_storage": after,
        "wal_insert_lsn_span_bytes": lsn_integer(after["wal_insert_lsn"])
        - lsn_integer(before["wal_insert_lsn"]),
    }


def fixture_settings(journey, image_id, version):
    require(version == SERVER_VERSION, "the fixture requires exactly PostgreSQL 16.4")
    container, = json.loads(journey.command(
        "inspect owned container", [*journey.docker, "container", "inspect", journey.name]
    ))
    mounts = {mount["Destination"]: mount for mount in container["Mounts"]}
    socket, data = (mounts[name] for name in ("/run/rustflow", "/var/lib/postgresql/data"))
    require(container["Image"] == image_id and container["HostConfig"]["NetworkMode"] == "none"
            and not container["HostConfig"].get("Tmpfs")
            and socket["Type"] == "bind" and socket["Source"] == str(journey.socket)
            and data["Type"] == "volume" and data["Driver"] == "local",
            "expected isolated socket bind and dedicated data volume")
    observed = db_json(journey, "postgres", """
        SELECT json_build_object(
            'settings', (SELECT json_object_agg(name, current_setting(name)) FROM pg_settings
                WHERE name IN
                ('fsync', 'synchronous_commit', 'full_page_writes', 'wal_level',
                 'wal_sync_method', 'wal_compression', 'synchronous_standby_names',
                 'data_directory', 'listen_addresses', 'unix_socket_directories',
                 'shared_buffers', 'block_size', 'wal_segment_size',
                 'checkpoint_timeout', 'max_wal_size', 'max_connections')),
            'unix_socket_client', inet_server_addr() IS NULL,
            'in_recovery', pg_is_in_recovery(),
            'server_version', version()
        )
    """)
    require(observed["unix_socket_client"] and not observed["in_recovery"]
            and all(observed["settings"][name] == "on"
                    for name in ("fsync", "synchronous_commit", "full_page_writes"))
            and observed["settings"]["data_directory"] == "/var/lib/postgresql/data/rustflow"
            and observed["settings"]["synchronous_standby_names"] == "",
            "unexpected PostgreSQL writer configuration")
    return {
        **observed, "server_version_num": version, "image": IMAGE, "image_id": image_id,
        "network_mode": "none", "data_mount": "disposable Docker local volume (not tmpfs)",
        "socket_mount": "private bind mount", "container_id": container["Id"],
    }


def collect(wheel, manifest, parent):
    require(sys.platform == "linux" and platform.machine() == "x86_64"
            and sys.implementation.name == "cpython" and sys.version_info[:2] == (3, 14),
            "use Linux x86-64 and stock CPython 3.14 with venv")
    require(not parent.is_relative_to(ROOT) and not wheel.is_relative_to(ROOT),
            "use a private scratch parent and qualified artifact outside the checkout")
    verify_artifact(wheel, manifest)
    docker = shutil.which("docker")
    require(docker is not None, "Docker with the cached postgres:16.4 image is required")
    sys.path.insert(0, str(ROOT / "tests/installed"))
    from postgres_preview import Journey

    graph = workload()
    control, source, expected = raw_control(graph)
    with tempfile.TemporaryDirectory(prefix="rf-pg-mb-", dir=parent) as tmp:
        root = Path(tmp)
        journey = Journey(root, Path(docker).resolve())
        require(len(os.fsencode(journey.socket / ".s.PGSQL.5432")) < 108,
                "provide a shorter scratch path for Unix sockets")
        journey.install(wheel)
        runtime = json.loads(journey.command(
            "installed runtime", [journey.flow.with_name("python"), "-I", "-B", "-c", PROBE]
        ))
        identity = verify_install(wheel, root / "venv", runtime)
        require(identity["source_commit"] == CUT and identity["wheel_sha256"] == WHEEL_SHA256,
                "installed artifact identity mismatch")
        del runtime["prefix"], runtime["site"]
        image_id = journey.command(
            "resolve cached PostgreSQL image",
            [*journey.docker, "image", "inspect", "--format={{.Id}}", IMAGE],
        ).strip()
        require(re.fullmatch(r"sha256:[0-9a-f]{64}", image_id), "invalid local image ID")
        with redirect_stdout(sys.stderr), journey.server(
            image_id, persistent=True, expected_major=16
        ) as version:
            fixture = fixture_settings(journey, image_id, version)
            refusal = check_refusal(journey, graph)
            samples = [
                sample(journey, index, control, source, expected)
                for index in range(REPETITIONS)
            ]
        mount, = json.loads(subprocess.check_output(
            ["findmnt", "--json", "--target", tmp, "--output", "FSTYPE,FS-OPTIONS"],
            env=journey.env, timeout=5,
        ))["filesystems"]
    verify_artifact(wheel, manifest)
    return {
        "purpose": "installed_postgres_json_parity_refusal_and_non_equivalent_raw_control",
        "artifact": {**identity, "manifest_sha256": MANIFEST_SHA256},
        "inputs_sha256": {
            name: file_sha(ROOT / name) for name in (
                "tools/ordinary_postgres_microbatch.py", "tools/ordinary_sqlite_microbatch.py",
                "tools/ordinary_object_workload.py", "tests/installed/postgres_preview.py",
            )
        },
        "platform": {
            "machine": platform.machine(), "kernel": platform.release(),
            "libc": platform.libc_ver(), "cpu_affinity_count": len(os.sched_getaffinity(0)),
            "cpu_model": next((line.partition(":")[2].strip()
                               for line in Path("/proc/cpuinfo").read_text().splitlines()
                               if line.startswith("model name")), None),
            "cas_filesystem": mount["fstype"],
            "cas_compression_options": [
                option for option in mount["fs-options"].split(",") if option.startswith("compress")
            ],
        },
        "runtime": runtime, "postgres": fixture, "codec_managed_json_refusal": refusal,
        "raw_bytes_control": {
            "workers": WORKERS, "repetitions": REPETITIONS,
            "command_timeout_seconds": COMMAND_TIMEOUT_S,
            "graph": control, "dag_sha256": sha(source), "max_artifact_payload_bytes": 2048,
            "samples": samples,
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--wheel", required=True, type=Path)
    parser.add_argument("--manifest", required=True, type=Path, help="qualified SHA256SUMS")
    parser.add_argument("--temp-parent", required=True, type=Path, help="private local scratch")
    args = parser.parse_args()
    try:
        result = collect(args.wheel.resolve(), args.manifest.resolve(), args.temp_parent.resolve())
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"ordinary PostgreSQL microbatch: {error}\n")
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
