"""Verify exact stock SQLite ordinary ancestry with source and CAS offline."""

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path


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
    plan = call("plan", source)
    witness = work / "plan.json"
    witness.write_text(json.dumps(plan), encoding="utf-8")
    db = work / "native.sqlite"
    cas = work / "cas"
    cas.mkdir(mode=0o700)
    run = call("run", source, "--db", db, "--artifact-root", cas)
    return_field = "object" if managed_json else "artifact"
    assert run["tasks"]["raw"][return_field] == run["tasks"]["decoy"][return_field]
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
    graph = call(*read, db, "totals", attempt, witness)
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
    # Independently compare the reported pins to genuine accepted attempts.
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as native:
        rows = native.execute(
            "SELECT task, id, commit_id, digest, revision, deployment FROM accepted "
            "JOIN attempt USING (run, revision, task, epoch)",
        )
        for name, attempt_id, commit, outcome, revision, deployment in rows:
            if name in nodes:
                assert nodes[name] == dict(task=name, attempt=attempt_id, commit=commit,
                                           outcome=outcome, control_only=["gate"] if name == "totals" else [])
                assert ancestry["root"]["revision"] == revision
                assert ancestry["deployment"]["incarnation"] == deployment

    unavailable = b"ORDINARY_ANCESTRY_UNAVAILABLE"
    call(*read, db, "peer", attempt, witness, error=unavailable)
    call(*read, db, "totals", "missing-attempt", witness, error=unavailable)
    bad = work / "bad-plan.json"
    for mutation in (
        [row for row in plan["tasks"] if row["name"] != "prepare"],
        [dict(row, inputs={"value": "decoy"}) if row["name"] == "clean" else row for row in plan["tasks"]],
        # Same producer set, different named argument mapping: the digest must refuse it.
        [dict(row, inputs={"again": "prepare", "main": "peer", "side": "peer"})
         if row["name"] == "totals" else row for row in plan["tasks"]],
    ):
        bad.write_text(json.dumps(dict(plan, tasks=mutation)), encoding="utf-8")
        call(*read, db, "totals", attempt, bad, error=unavailable)
    assert call(*read, db, "totals", attempt, witness) == graph
    assert database_bytes() == before

    damaged = work / "damaged.sqlite"
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as source_db:
        with closing(sqlite3.connect(damaged)) as copy:
            source_db.backup(copy)
            copy.execute("DELETE FROM accepted WHERE task = 'raw'")
            copy.commit()
    damaged.chmod(0o600)
    call(*read, damaged, "totals", attempt, witness, error=unavailable)


if __name__ == "__main__":
    flow = Path(sys.argv[1]).resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="ordinary-upstream-") as scratch:
        for lane, managed in (("legacy-bytes", False), ("managed-json", True)):
            directory = Path(scratch) / lane
            directory.mkdir(mode=0o700)
            journey(flow, directory, managed_json=managed)
            print(f"{lane}: exact three-hop DATA receipts, control-only branch, offline repeat and refusals passed")
