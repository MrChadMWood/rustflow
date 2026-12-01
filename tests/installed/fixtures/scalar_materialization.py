"""Installed selected-rerun fixture: import probe 86d71120."""

import json
import os
import signal
import sqlite3
import subprocess
from contextlib import closing
from pathlib import Path

from flow_sdk.local import task


def mark(name):
    with Path(f"{name}.effect").open("a", encoding="ascii") as effect:
        effect.write(name + "\n")
        effect.flush()
        os.fsync(effect.fileno())


def rows(sqlite, postgres):
    # An independent read-only connection can see only committed receipts.
    reader = Path("postgres-reader.json")
    if reader.exists():
        assert "RUSTFLOW_POSTGRES_DSN" not in os.environ
        result = subprocess.run(
            [*json.loads(reader.read_text(encoding="utf-8")), "-c", postgres],
            check=True,
            capture_output=True,
            text=True,
            timeout=5,
        )
        return [json.loads(row) for row in result.stdout.splitlines()]
    with closing(
        sqlite3.connect(Path("run.sqlite").resolve().as_uri() + "?mode=ro", uri=True)
    ) as con:
        return [list(row) for row in con.execute(sqlite)]


def accepted(name):
    # name is always a literal task name from this fixture.
    [(commit, bundle)] = rows(
        "SELECT a.commit_id, a.bundle FROM accepted a "
        "JOIN outcome_outbox o USING (commit_id) "
        f"WHERE a.task = '{name}' AND a.succeeded = 1 AND o.pending = 1",
        "SELECT json_build_array(a.commit_id, convert_from(a.bundle, 'UTF8')) "
        "FROM flow_native_v1.acceptance a "
        "JOIN flow_native_v1.outcome_outbox o USING (commit_id) "
        f"WHERE a.task = '{name}' AND a.succeeded AND o.pending",
    )
    return commit, json.loads(bundle)


@task
def z_prepare():
    mark("z_prepare")
    assert rows(
        "SELECT task, epoch FROM attempt",
        "SELECT json_build_array(task, epoch) FROM flow_native_v1.attempt",
    ) == [["z_prepare", 1]]
    assert not rows(
        "SELECT generation FROM write_reservation",
        "SELECT json_build_array(generation) FROM flow_native_v1.write_reservation",
    )
    assert not rows(
        "SELECT commit_id FROM accepted",
        "SELECT json_build_array(commit_id) FROM flow_native_v1.acceptance",
    )
    assert rows(
        "SELECT highwater FROM write_generation",
        "SELECT json_build_array(is_called::int) "
        "FROM flow_native_v1.write_reservation_generation_seq",
    ) == [[0]]
    assert not list(Path("cas").glob("*/blob-*"))
    seed = Path("seed.json")
    value = json.loads(seed.read_bytes())
    seed.unlink()  # No source for the producer to reread instead of its binding.
    mark("root_checked")
    if value == "raise":
        raise RuntimeError("G1_SENTINEL_EXCEPTION_81C2E9")
    if value == "lose":
        os.kill(os.getpid(), signal.SIGKILL)
    return value


@task(assets=["ns:a"], inputs={"sample": "z_prepare"})
def producer(sample):
    commit, bundle = accepted("z_prepare")
    assert bundle["format"] == "result-bundle-v1" and bundle["status"] == "SUCCEEDED"
    assert bundle["outputs"] == [] and bundle["checks"] == []
    if sample is None:
        returned = {"kind": "null"}
    else:
        kind = {bool: "bool", int: "integer"}[type(sample)]
        returned = {"kind": kind, "value": sample}
        assert type(bundle["returned"]["value"]) is type(sample)
    assert bundle["returned"] == returned
    assert not Path("seed.json").exists()
    assert rows(
        "SELECT task, epoch, released FROM write_reservation",
        "SELECT json_build_array(task, epoch, released::int) "
        "FROM flow_native_v1.write_reservation",
    ) == [["producer", 1, 0]]
    mark("producer")
    return json.dumps([commit, type(sample).__name__, sample]).encode("ascii")


@task(after=["producer"])
def middle():
    _, bundle = accepted("producer")
    assert len(bundle["outputs"]) == 1
    mark("middle")
    return False


@task(after=["middle"])
def leaf():
    _, bundle = accepted("middle")
    assert bundle["returned"] == {"kind": "bool", "value": False}
    mark("leaf")
    return None
