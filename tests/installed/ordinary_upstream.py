"""Verify exact stock ordinary ancestry with source and CAS offline.

`flow catalog upstream` reads the DATA ancestry of one accepted engine
attempt from the deployment alone. A copy whose retained acceptances or
edges no longer are the admitted run reports no ancestry.
"""

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from ordinary_recovery import copy_postgres
from ordinary_retry import install_sqlite_venv
from postgres_preview import DSN, Journey
from preview_matrix import POSTGRES_IMAGE

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "web" / "app" / "tests"))
from read_model import Export  # noqa: E402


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
    # Equal values have equal output digests, whatever their codec.
    assert run["route"] == "engine" and run["tasks"]["raw"]["outputs"] == run["tasks"]["decoy"]["outputs"]
    assert call("resume", source, "--db", db, "--artifact-root", cas)["tasks"] == run["tasks"]
    for path in (source, cas):
        path.rename(path.with_name(path.name + "-offline"))

    # Discover the exact accepted attempt through the stock workspace catalog.
    destination = work / "catalog"
    destination.mkdir(mode=0o700)
    call("catalog", "export-workspace", destination, db)
    export = Export(destination)
    [run_row] = export.collection("runs")
    assert run_row["id"] == run["run"]
    invocations = {row["task"]: row for row in export.related(run_row, "invocations")}
    attempt = invocations["totals"]["accepted_attempt"]["id"]

    def database_bytes():
        return {p.name: hashlib.sha256(p.read_bytes()).digest()
                for p in (db, db.with_name(db.name + "-wal")) if p.exists()}

    before = database_bytes()
    read = ("catalog", "upstream")
    graph = call(*read, db, "totals", attempt)
    ancestry, nodes = check_graph(graph, attempt, run["run"])
    # Independently compare the reported pins to genuine accepted attempts.
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as native:
        check_receipts(ancestry, nodes, native.execute(RECEIPTS.format(schema="")))

    unavailable = b"ORDINARY_ANCESTRY_UNAVAILABLE"
    call(*read, db, "peer", attempt, error=unavailable)
    call(*read, db, "totals", "missing-attempt", error=unavailable)
    assert call(*read, db, "totals", attempt) == graph
    assert database_bytes() == before

    # Accepted outcomes and edges are immutable rows of the deployment.
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as source_db:
        damaged = work / "write-probe.sqlite"
        with closing(sqlite3.connect(damaged)) as copy:
            source_db.backup(copy)
            for change, refusal in TAMPER:
                try:
                    copy.execute(change)
                except sqlite3.DatabaseError as error:
                    assert refusal in str(error), error
                else:
                    raise AssertionError(f"store accepted {change}")

    def damaged_copy(name, table, trigger, change):
        # Bypass one immutability trigger on a disposable copy and restore
        # it, so the read must reach its own check of the retained rows.
        damaged = work / f"{name}.sqlite"
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as source_db:
            with closing(sqlite3.connect(damaged)) as copy:
                source_db.backup(copy)
                trigger = f"{table}_{trigger}"
                [ddl] = copy.execute("SELECT sql FROM sqlite_schema WHERE name = ?", (trigger,)).fetchone()
                copy.execute(f'DROP TRIGGER "{trigger}"')
                copy.execute(change)
                copy.execute(ddl)
                copy.commit()
        damaged.chmod(0o600)
        return damaged

    for name, (table, trigger, change) in DAMAGE.items():
        call(*read, damaged_copy(name, table, trigger, change), "totals", attempt, error=unavailable)
    assert call(*read, db, "totals", attempt) == graph


# Accepted receipts with their attempt, revision and deployment incarnation.
RECEIPTS = """
    SELECT a.task, a.id, c.commit_id, c.outcome, r.revision, a.deployment_incarnation
    FROM {schema}acceptance c
    JOIN {schema}attempt a ON a.id = c.attempt
    JOIN {schema}run r ON r.run = c.run
"""
# Direct changes the engine's triggers refuse.
TAMPER = (
    ("DELETE FROM acceptance WHERE task = 'raw'", "acceptance: delete rejected"),
    ("UPDATE edge SET parameter = 'side' WHERE task = 'totals' AND parameter = 'main'",
     "edge: immutable column update rejected"),
    ("DELETE FROM edge WHERE task = 'prepare'", "edge: delete rejected"),
)
# Disposable copies whose retained rows no longer are the accepted run.
DAMAGE = {
    "missing-acceptance": ("acceptance", "no_delete", "DELETE FROM acceptance WHERE task = 'raw'"),
    "missing-inputs": ("edge", "no_delete", "DELETE FROM edge WHERE task = 'totals' AND kind = 'data'"),
    "missing-task": ("edge", "no_delete", "DELETE FROM edge WHERE task = 'prepare'"),
    # Same predecessor set and DATA producer set, different argument map.
    "crossed-bindings": ("edge", "immutable", """
        UPDATE edge SET parameter = CASE parameter WHEN 'main' THEN 'side'
                                                   WHEN 'side' THEN 'main' END
        WHERE task = 'totals' AND parameter IN ('main', 'side')"""),
}


def check_graph(graph, attempt, run):
    assert graph["scope"] == "ORDINARY_ACCEPTED_TASK_DATA" and graph["route"] == "engine"
    ancestry = graph["ancestry"]
    assert ancestry["root"]["run"] == run and ancestry["root"]["task"] == "totals"
    # Nodes in task order; edges in (consumer, input) order, each naming the
    # producer slot it read.
    assert [node["task"] for node in ancestry["nodes"]] == ["clean", "peer", "prepare", "raw", "totals"]
    nodes = {node["task"]: node for node in ancestry["nodes"]}
    assert nodes["totals"]["attempt"] == attempt and nodes["totals"]["control_only"] == ["gate"]
    assert all(not node["control_only"] for key, node in nodes.items() if key != "totals")
    assert [(edge["consumer"], edge["input"], edge["upstream"], edge["upstream_slot"])
            for edge in ancestry["edges"]] == [
        ("clean", "value", "raw", "return"), ("peer", "value", "raw", "return"),
        ("prepare", "value", "clean", "return"), ("totals", "again", "peer", "return"),
        ("totals", "main", "prepare", "return"), ("totals", "side", "peer", "return"),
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
    run = call("run", *run_args, "--slots", "2")
    assert run["route"] == "engine" and run["tasks"]["raw"]["outputs"] == run["tasks"]["decoy"]["outputs"]
    assert call("resume", *run_args)["tasks"] == run["tasks"]
    pg.sql(db, """
        GRANT USAGE ON SCHEMA flow_native_v2 TO ancestry_reader;
        GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v2 TO ancestry_reader
    """)
    query = RECEIPTS.format(schema="flow_native_v2.")
    rows = json.loads(pg.sql(db, f"""
        SELECT json_agg(json_build_array(task, id, commit_id, outcome, revision, deployment_incarnation))
        FROM ({query}) receipts
    """))
    [attempt] = [row[1] for row in rows if row[0] == "totals"]
    source.unlink()
    if artifacts:
        cas.rename(work / "cas-offline")

    read = ("catalog", "upstream", "--postgres")
    before = pg.snapshot(db)
    graph = call(*read, "totals", attempt, reader=True)
    check_receipts(*check_graph(graph, attempt, run["run"]), rows)
    unavailable = "ORDINARY_ANCESTRY_UNAVAILABLE"
    call(*read, "peer", attempt, reader=True, error=unavailable)
    call(*read, "totals", "missing-attempt", reader=True, error=unavailable)
    assert call(*read, "totals", attempt, reader=True) == graph
    assert pg.snapshot(db) == before
    if lane != "scalar":
        return

    for name, (_, _, change) in DAMAGE.items():
        target = name.replace("-", "_")
        pg.sql("postgres", f"CREATE DATABASE {target}")
        copy_postgres(pg, db, target)
        # Only on the disposable copy: bypass the immutability triggers.
        change = change.replace("FROM ", "FROM flow_native_v2.").replace("UPDATE edge", "UPDATE flow_native_v2.edge")
        pg.sql(target, f"SET session_replication_role = replica; {change}")
        call(*read, "totals", attempt, target=target, error=unavailable)
    assert call(*read, "totals", attempt, reader=True) == graph


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact", type=Path, help="installed flow executable or preview wheel")
    parser.add_argument("--postgres", action="store_true")
    parser.add_argument("--image", default=POSTGRES_IMAGE)
    args = parser.parse_args()
    artifact = args.artifact.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="upstream-") as scratch:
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
            flow = artifact
            if artifact.suffix == ".whl":
                install = root / "install"
                install.mkdir(mode=0o700)
                flow, _ = install_sqlite_venv(install, artifact)
            for lane, managed in (("legacy-bytes", False), ("managed-json", True)):
                directory = root / lane
                directory.mkdir(mode=0o700)
                journey(flow, directory, managed_json=managed)
                print(f"{lane}: exact three-hop DATA receipts, control-only branch, offline repeat and refusals passed")
