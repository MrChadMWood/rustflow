"""Verify exact stock ordinary ancestry with source and CAS offline."""

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import tempfile
from contextlib import closing
from pathlib import Path

from ordinary_recovery import copy_postgres
from postgres_preview import DSN, Journey
from preview_matrix import POSTGRES_IMAGE


SOURCE = """\
from flow_sdk.local import task

@task
def raw():
    return b"1"

@task
def decoy():
    return b"1"

@task(after=["decoy"])
def gate():
    return b"1"

@task(inputs={"value": "raw"})
def clean(value):
    return value + b"2"

@task(inputs={"value": "clean"})
def prepare(value):
    return value + b"3"

@task(inputs={"value": "raw"})
def peer(value):
    return value + b"2"

@task(inputs={"main": "prepare", "side": "peer", "again": "peer"}, after=["gate", "prepare"])
def totals(main, side, again):
    assert side == again
    return main + side
"""


def journey(flow, work, *, managed_json):
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)

    def call(*args, error=None):
        result = subprocess.run([flow, *args], cwd=work, env=env, capture_output=True, timeout=30)
        if error is not None:
            assert result.returncode and not result.stdout and error in result.stderr, result
            return
        assert result.returncode == 0 and not result.stderr, result
        return json.loads(result.stdout)

    source = work / "tasks.py"
    code = SOURCE
    if managed_json:
        code = code.replace("@task(", '@task(output_codec="json", ')
        code = code.replace("@task\n", '@task(output_codec="json")\n').replace('b"', '"')
    source.write_text(code, encoding="utf-8")
    db = work / "native.sqlite"
    cas = work / "cas"
    cas.mkdir(mode=0o700)
    run = call("run", source, "--db", db, "--artifact-root", cas)
    return_field = "object" if managed_json else "artifact"
    assert run["tasks"]["raw"][return_field] == run["tasks"]["decoy"][return_field]
    assert call("resume", source, "--db", db, "--artifact-root", cas)["tasks"] == run["tasks"]
    for path in (source, cas):
        path.rename(path.with_name(path.name + "-offline"))

    # Discover the exact accepted attempt through the stock catalog.
    destination = work / "catalog"
    destination.mkdir(mode=0o700)
    call("catalog", "export-sqlite", db, destination, "local-preview-v1")
    root = json.loads((destination / "catalog-v1.json").read_bytes())
    [index] = root["indexes"]["run"]
    [run_row] = json.loads((destination / index["ref"]["path"]).read_bytes())["data"]
    detail = json.loads((destination / run_row["detail"]["path"]).read_bytes())["data"]
    [attempt] = [row["id"] for row in detail["attempts"] if row["status"] == "accepted success (task totals)"]

    def database_bytes():
        return {p.name: hashlib.sha256(p.read_bytes()).digest()
                for p in (db, db.with_name(db.name + "-wal")) if p.exists()}

    before = database_bytes()
    read = ("catalog", "ordinary-upstream")
    graph = call(*read, db, "totals", attempt)
    ancestry, nodes = check_graph(graph, attempt)
    # Independently compare the reported pins to genuine accepted attempts.
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as native:
        rows = native.execute(
            "SELECT task, id, commit_id, digest, revision, deployment FROM accepted "
            "JOIN attempt USING (run, revision, task, epoch)",
        )
        check_receipts(ancestry, nodes, rows)

    unavailable = b"ORDINARY_ANCESTRY_UNAVAILABLE"
    call(*read, db, "peer", attempt, error=unavailable)
    call(*read, db, "totals", "missing-attempt", error=unavailable)
    assert call(*read, db, "totals", attempt) == graph
    assert database_bytes() == before

    def damaged_copy(name, change):
        damaged = work / f"{name}.sqlite"
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as source_db:
            with closing(sqlite3.connect(damaged)) as copy:
                source_db.backup(copy)
                change(copy)
                copy.commit()
        damaged.chmod(0o600)
        return damaged

    missing = damaged_copy("missing-acceptance", lambda copy: copy.execute(
        "DELETE FROM accepted WHERE task = 'raw'",
    ))
    call(*read, missing, "totals", attempt, error=unavailable)

    def corrupt_bindings(copy, corruption):
        # Bypass normal immutability on a disposable copy and restore the
        # unchanged DDL, so the check exercises retained data validation.
        name = "ordinary_input_bindings_immutable"
        [trigger] = copy.execute("SELECT sql FROM sqlite_schema WHERE name = ?", (name,)).fetchone()
        [raw] = copy.execute("SELECT ordinary_input_bindings FROM deployment").fetchone()
        copy.execute(f"DROP TRIGGER {name}")
        copy.execute("PRAGMA ignore_check_constraints = ON")
        raw = None if corruption == "missing-payload" else corrupt_payload(raw, corruption)
        copy.execute("UPDATE deployment SET ordinary_input_bindings = ?", (raw,))
        copy.execute(trigger)

    def worker_count(path):
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as conn:
            return conn.execute("SELECT count(*) FROM worker").fetchone()[0]

    for corruption in ("missing-payload", "missing-task", "crossed-bindings"):
        damaged = damaged_copy(corruption, lambda copy: corrupt_bindings(copy, corruption))
        call(*read, damaged, "totals", attempt, error=unavailable)
        call("inspect", "--db", damaged, error=b"native task")
        # Restore the originals only for this resume probe. No worker should
        # register when exact input verification fails.
        source.with_name(source.name + "-offline").rename(source)
        cas.with_name(cas.name + "-offline").rename(cas)
        try:
            workers = worker_count(damaged)
            call("resume", source, "--db", damaged, "--artifact-root", cas, error=b"resume")
            assert worker_count(damaged) == workers
        finally:
            source.rename(source.with_name(source.name + "-offline"))
            cas.rename(cas.with_name(cas.name + "-offline"))
    assert call(*read, db, "totals", attempt) == graph


def check_graph(graph, attempt):
    assert graph["scope"] == "ORDINARY_ACCEPTED_TASK_DATA"
    ancestry = graph["ancestry"]
    assert ancestry["root"]["run"] == "local-preview-v1" and ancestry["root"]["task"] == "totals"
    assert [node["task"] for node in ancestry["nodes"]] == ["totals", "peer", "prepare", "raw", "clean"]
    nodes = {node["task"]: node for node in ancestry["nodes"]}
    assert nodes["totals"]["attempt"] == attempt and nodes["totals"]["control_only"] == ["gate"]
    assert all(not node["control_only"] for key, node in nodes.items() if key != "totals")
    assert [(edge["consumer"], edge["input"], edge["upstream"]) for edge in ancestry["edges"]] == [
        ("totals", "again", "peer"), ("totals", "main", "prepare"), ("totals", "side", "peer"),
        ("peer", "value", "raw"), ("prepare", "value", "clean"), ("clean", "value", "raw"),
    ]
    return ancestry, nodes


def check_receipts(ancestry, nodes, rows):
    checked = set()
    for name, attempt, commit, outcome, revision, deployment in rows:
        if name in nodes:
            assert name not in checked
            checked.add(name)
            assert nodes[name] == dict(task=name, attempt=attempt, commit=commit,
                                       outcome=outcome, control_only=["gate"] if name == "totals" else [])
            assert ancestry["root"]["revision"] == revision
            assert ancestry["deployment"]["incarnation"] == deployment
    assert checked == nodes.keys()


def corrupt_payload(raw, corruption):
    retained = json.loads(raw)
    if corruption == "missing-task":
        del retained["bindings"]["prepare"]
    else:
        # Same predecessor set and DATA producer set, different argument map.
        retained["bindings"]["totals"] = dict(again="prepare", main="peer", side="peer")
    return json.dumps(retained, separators=(",", ":")).encode()


def postgres_journey(pg, work, lane):
    db = "ancestry_" + lane
    pg.sql("postgres", f"CREATE DATABASE {db}")
    source = work / "tasks.py"
    cas = work / "cas"
    code = SOURCE
    artifacts = []
    if lane == "json":
        code = code.replace("@task(", '@task(output_codec="json", ')
        code = code.replace("@task\n", '@task(output_codec="json")\n')
        code = code.replace('b"', '"')
    elif lane == "scalar":
        for value in ("1", "2", "3"):
            code = code.replace(f'b"{value}"', value)
    if lane != "scalar":
        cas.mkdir(mode=0o700)
        artifacts = ["--artifact-root", cas]
    source.write_text(code, encoding="utf-8")

    def call(*args, target=db, reader=False, error=None):
        env = pg.flow_env(target)
        if reader:
            env[DSN] = env[DSN].replace("user=postgres", "user=ancestry_reader")
        out = pg.command(str(args[:2]), [pg.flow, *args], cwd=work, env=env,
                         code=0 if error is None else 2, error=error, timeout=30)
        if error is not None:
            assert not out
            return None
        return json.loads(out)

    run_args = (source, "--postgres", *artifacts)
    tasks = call("run", *run_args, "--workers", "2")["tasks"]
    return_field = {"scalar": "value", "bytes": "artifact", "json": "object"}[lane]
    assert tasks["raw"][return_field] == tasks["decoy"][return_field]
    assert call("resume", *run_args)["tasks"] == tasks
    pg.sql(db, """
        GRANT USAGE ON SCHEMA flow_native_v1 TO ancestry_reader;
        GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO ancestry_reader
    """)
    rows = json.loads(pg.sql(db, """
        SELECT json_agg(json_build_array(c.task,c.attempt,c.commit_id,c.outcome,c.revision,w.deployment))
        FROM flow_native_v1.acceptance c
        JOIN flow_native_v1.attempt a ON a.id = c.attempt
        JOIN flow_native_v1.worker w ON w.incarnation = a.worker
    """))
    [attempt] = [row[1] for row in rows if row[0] == "totals"]
    source.unlink()
    if artifacts:
        cas.rename(work / "cas-offline")

    read = ("catalog", "ordinary-upstream", "--postgres")
    before = pg.snapshot(db)
    graph = call(*read, "totals", attempt, reader=True)
    check_receipts(*check_graph(graph, attempt), rows)
    unavailable = "ORDINARY_ANCESTRY_UNAVAILABLE"
    call(*read, "peer", attempt, reader=True, error=unavailable)
    call(*read, "totals", "missing-attempt", reader=True, error=unavailable)
    assert call(*read, "totals", attempt, reader=True) == graph
    assert pg.snapshot(db) == before
    if lane != "scalar":
        return

    marker = "flow_native_v1.local_preview_v1"
    raw = bytes.fromhex(pg.sql(db, f"SELECT encode(ordinary_input_bindings,'hex') FROM {marker}"))
    copies = {
        "missing_receipt": """
            DELETE FROM flow_native_v1.outcome_outbox WHERE commit_id IN
                (SELECT commit_id FROM flow_native_v1.acceptance WHERE task = 'raw');
            DELETE FROM flow_native_v1.acceptance WHERE task = 'raw'
        """,
        "missing_payload": f"UPDATE {marker} SET ordinary_input_bindings=NULL, ordinary_inputs_sealed=false",
        "crossed_bindings": f"UPDATE {marker} SET ordinary_input_bindings="
                           f"decode('{corrupt_payload(raw, 'crossed-bindings').hex()}', 'hex')",
        "old_marker": f"""
            ALTER TABLE {marker} DROP COLUMN ordinary_input_bindings CASCADE,
                                 DROP COLUMN ordinary_inputs_sealed CASCADE
        """,
    }
    for target, change in copies.items():
        pg.sql("postgres", f"CREATE DATABASE {target}")
        copy_postgres(pg, db, target)
        if target in ("missing_payload", "crossed_bindings"):
            change = (f"ALTER TABLE {marker} DISABLE TRIGGER ordinary_inputs_immutable; {change}; "
                      f"ALTER TABLE {marker} ENABLE TRIGGER ordinary_inputs_immutable")
        pg.sql(target, change)
        call(*read, "totals", attempt, target=target, error=unavailable)
        source.write_text(code, encoding="utf-8")
        try:
            workers = pg.sql(target, "SELECT count(*) FROM flow_native_v1.worker")
            call("resume", *run_args, target=target, error="")
            assert pg.sql(target, "SELECT count(*) FROM flow_native_v1.worker") == workers
        finally:
            source.unlink()
    assert call(*read, "totals", attempt, reader=True) == graph


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact", type=Path, help="installed flow executable or wheel with --postgres")
    parser.add_argument("--postgres", action="store_true")
    parser.add_argument("--image", default=POSTGRES_IMAGE)
    args = parser.parse_args()
    artifact = args.artifact.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="ordinary-upstream-") as scratch:
        root = Path(scratch)
        if args.postgres:
            pg = Journey(root, Path(shutil.which("docker") or "docker").resolve(strict=True))
            pg.install(artifact)
            with pg.server(args.image) as version:
                pg.sql("postgres", "CREATE ROLE ancestry_reader LOGIN")
                for lane in ("scalar", "bytes", "json"):
                    directory = root / lane
                    directory.mkdir(mode=0o700)
                    postgres_journey(pg, directory, lane)
                    print(f"PostgreSQL {version} {lane}: exact offline DATA ancestry and refusals passed")
        else:
            for lane, managed in (("legacy-bytes", False), ("managed-json", True)):
                directory = root / lane
                directory.mkdir(mode=0o700)
                journey(artifact, directory, managed_json=managed)
                print(f"{lane}: exact three-hop DATA receipts, control-only branch, offline repeat and refusals passed")
