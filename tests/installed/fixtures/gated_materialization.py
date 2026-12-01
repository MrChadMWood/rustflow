"""Installed selected-rerun fixture: import probe 86d71120."""

import json
import os
import signal
import sqlite3
from contextlib import closing
from pathlib import Path

from flow_sdk.local import task


def mark(task_name):
    with Path(f"{task_name}.effect").open("ab") as effect:
        effect.write(f"{task_name}\n".encode("ascii"))
        effect.flush()
        os.fsync(effect.fileno())


def mode():
    return Path("mode").read_text(encoding="ascii")


def store():
    # Independent read-only connection: a task can only see committed receipts.
    return closing(
        sqlite3.connect(Path("run.sqlite").resolve().as_uri() + "?mode=ro", uri=True)
    )


def accepted(con, task_name):
    [(bundle,)] = con.execute(
        "SELECT a.bundle FROM accepted a JOIN outcome_outbox o USING (commit_id) "
        "WHERE a.task = ? AND a.succeeded = 1 AND o.pending = 1",
        (task_name,),
    ).fetchall()
    return json.loads(bundle) if bundle else {}


@task
def z_prepare():
    mark("z_prepare")
    with store() as con:
        # While the prerequisite body is running, no producer may have been
        # claimed, reserved, or accepted, even though the graph is submitted.
        assert con.execute("SELECT task, epoch FROM attempt").fetchall() == [
            ("z_prepare", 1)
        ]
        assert not con.execute("SELECT generation FROM write_reservation").fetchall()
        assert not con.execute("SELECT commit_id FROM accepted").fetchall()
        assert not list(Path("cas").glob("*/blob-*"))
        if mode() != "ordinary":
            [(parents, epoch, state)] = con.execute(
                "SELECT predecessors, epoch, state FROM invocation WHERE task = ?",
                ("producer",),
            ).fetchall()
            assert json.loads(parents) == ["z_prepare"] and (epoch, state) == (
                0,
                "ready",
            )
    # This marker distinguishes the injected failure/loss from a broken oracle.
    mark("gate_checked")
    if mode() == "failure":
        raise RuntimeError("G1_SENTINEL_EXCEPTION_81C2E9")
    if mode() == "loss":
        os.kill(os.getpid(), signal.SIGKILL)
    return False


@task(assets=["ns:d", "ns:b", "ns:c", "ns:a"], after=["z_prepare"])
def producer():
    mark("producer")
    with store() as con:
        assert not accepted(con, "z_prepare").get("outputs")
        if mode() != "ordinary":
            assert con.execute(
                "SELECT task, epoch, released FROM write_reservation"
            ).fetchall() == [("producer", 1, 0)]
    if mode() == "ordinary":
        return 7
    payload = bytes(range(256)) * 2
    if mode() == "single":
        return payload
    return {"ns:d": b"d" * 512, "ns:b": b"b" * 512, "ns:c": b"c" * 512, "ns:a": payload}


@task(after=["producer"])
def middle():
    mark("middle")
    with store() as con:
        outputs = accepted(con, "producer").get("outputs", [])
        assert len(outputs) == (0 if mode() == "ordinary" else 4)
    return None


@task(after=["middle"])
def leaf():
    mark("leaf")
    with store() as con:
        assert not accepted(con, "middle").get("outputs")
    return 42
