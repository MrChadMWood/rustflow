"""Installed selected-rerun fixture: import probe 86d71120."""

import json
import os
import signal
import sqlite3
from contextlib import closing
from pathlib import Path

from flow_sdk.local import task


def mark(name):
    with Path(f"{name}.effect").open("a", encoding="ascii") as effect:
        effect.write(name + "\n")
        effect.flush()
        os.fsync(effect.fileno())


def store():
    # An independent read-only connection can see only committed receipts.
    return closing(
        sqlite3.connect(Path("run.sqlite").resolve().as_uri() + "?mode=ro", uri=True)
    )


def accepted(name):
    with store() as con:
        [(commit, raw)] = con.execute(
            "SELECT a.commit_id, a.bundle FROM accepted a "
            "JOIN outcome_outbox o USING (commit_id) "
            "WHERE a.task = ? AND a.succeeded = 1 AND o.pending = 1",
            (name,),
        ).fetchall()
    return commit, json.loads(raw)


@task
def z_prepare():
    mark("z_prepare")
    with store() as con:
        assert con.execute("SELECT task, epoch FROM attempt").fetchall() == [
            ("z_prepare", 1)
        ]
        assert not con.execute("SELECT 1 FROM write_reservation").fetchall()
        assert not con.execute("SELECT 1 FROM accepted").fetchall()
        assert con.execute("SELECT highwater FROM write_generation").fetchall() == [
            (0,)
        ]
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
    with store() as con:
        assert con.execute(
            "SELECT task, epoch, released FROM write_reservation"
        ).fetchall() == [("producer", 1, 0)]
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
