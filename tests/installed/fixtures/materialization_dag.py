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
    # This connection never participates in the engine's transactions. Reads
    # from the body can only see receipts committed before its own execution.
    return closing(
        sqlite3.connect(Path("run.sqlite").resolve().as_uri() + "?mode=ro", uri=True)
    )


def accepted(task_name, output_count):
    if mode() == "ordinary":
        return
    with store() as con:
        [(raw,)] = con.execute(
            "SELECT a.bundle FROM accepted a JOIN outcome_outbox o USING (commit_id) "
            "WHERE a.task = ? AND a.succeeded = 1",
            (task_name,),
        ).fetchall()
    if output_count:
        assert len(json.loads(raw)["outputs"]) == output_count


@task(assets=["ns:d", "ns:b", "ns:c", "ns:a"])
def producer():
    mark("producer")
    current = mode()
    if current == "ordinary":
        return False
    with store() as con:
        expected = {"producer", "a_branch"}
        if not current.startswith("single"):
            expected |= {"z_sibling", "join"}
        submitted = {name for (name,) in con.execute("SELECT task FROM invocation")}
        assert submitted == expected

    if current == "producer-raises":
        mark("raised")
        raise RuntimeError("G1_SENTINEL_EXCEPTION_81C2E9")
    if current == "producer-loss":
        mark("lost")
        os.kill(os.getpid(), signal.SIGKILL)
    payload = bytes(range(256)) * 2
    if current.startswith("single"):
        return payload
    if current == "invalid-batch":
        mark("invalid")
        return {"ns:a": payload}
    return {"ns:d": b"d" * 512, "ns:b": b"b" * 512, "ns:c": b"c" * 512, "ns:a": payload}


@task(after=["producer"])
def a_branch():
    mark("a_branch")
    accepted("producer", 1 if mode().startswith("single") else 4)
    if mode() == "branch-raises":
        mark("raised")
        raise RuntimeError("G1_SENTINEL_EXCEPTION_81C2E9")
    if mode() == "branch-bytes":
        mark("nonscalar")
        return b"not a scalar or a declared asset"
    if mode() == "single-branch-loss":
        mark("lost")
        os.kill(os.getpid(), signal.SIGKILL)
    return False


@task(after=["producer"])
def z_sibling():
    mark("z_sibling")
    accepted("producer", 4)
    return None


@task(after=["a_branch", "z_sibling"])
def join():
    mark("join")
    accepted("a_branch", 0)
    accepted("z_sibling", 0)
    return 42
