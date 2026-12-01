"""Installed selected-rerun fixture: import probe 86d71120."""

import json
import os
import signal
import sqlite3
import subprocess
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


def postgres_rows(statement):
    reader = Path("postgres-reader.json")
    if not reader.exists():
        return None
    # Separate read-only session; the harness supplies argv for the disposable
    # test cluster, never the engine DSN or any user credentials.
    assert "RUSTFLOW_POSTGRES_DSN" not in os.environ
    result = subprocess.run(
        [*json.loads(reader.read_text(encoding="utf-8")), "-c", statement],
        check=True,
        capture_output=True,
        text=True,
        timeout=5,
    )
    return [json.loads(row) for row in result.stdout.splitlines()]


def rows(sqlite, postgres):
    pg_rows = postgres_rows(postgres)
    if pg_rows is not None:
        return pg_rows
    with store() as con:
        return [list(row) for row in con.execute(sqlite)]


def accepted(task_name):
    # task_name is always a literal predecessor of this fixture.
    [(bundle,)] = rows(
        "SELECT a.bundle FROM accepted a JOIN outcome_outbox o USING (commit_id) "
        f"WHERE a.task = '{task_name}' AND a.succeeded = 1 AND o.pending = 1",
        "SELECT json_build_array(convert_from(a.bundle, 'UTF8')) "
        "FROM flow_native_v1.acceptance a "
        "JOIN flow_native_v1.outcome_outbox o USING (commit_id) "
        f"WHERE a.task = '{task_name}' AND a.succeeded AND o.pending",
    )
    return json.loads(bundle) if bundle else {}


@task
def z_prepare():
    mark("z_prepare")
    # While the prerequisite body is running, no producer may have been
    # claimed, reserved, or accepted, even though the graph is submitted.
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
    assert not list(Path("cas").glob("*/blob-*"))
    if mode() != "ordinary":
        [(parents, epoch, state)] = rows(
            "SELECT predecessors, epoch, state FROM invocation WHERE task = 'producer'",
            "SELECT json_build_array(predecessors, epoch, state) "
            "FROM flow_native_v1.invocation WHERE task = 'producer'",
        )
        if isinstance(parents, str):
            parents = json.loads(parents)
        assert parents == ["z_prepare"] and (epoch, state) == (0, "ready")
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
    assert not accepted("z_prepare").get("outputs")
    if mode() != "ordinary":
        assert rows(
            "SELECT task, epoch, released FROM write_reservation",
            "SELECT json_build_array(task, epoch, released::int) "
            "FROM flow_native_v1.write_reservation",
        ) == [["producer", 1, 0]]
    if mode() == "ordinary":
        return 7
    payload = bytes(range(256)) * 2
    if mode() == "single":
        return payload
    return {"ns:d": b"d" * 512, "ns:b": b"b" * 512, "ns:c": b"c" * 512, "ns:a": payload}


@task(after=["producer"])
def middle():
    mark("middle")
    outputs = accepted("producer").get("outputs", [])
    assert len(outputs) == (0 if mode() == "ordinary" else 4)
    return None


@task(after=["middle"])
def leaf():
    mark("leaf")
    assert not accepted("middle").get("outputs")
    return 42
