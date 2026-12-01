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
    reader = Path("postgres-reader.json")
    if reader.exists():
        assert "RUSTFLOW_POSTGRES_DSN" not in os.environ
        result = subprocess.run(
            [*json.loads(reader.read_bytes()), "-c", postgres],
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


def accepted(task_name):
    # The fixture passes only its literal task names, never an external value.
    [(commit, bundle)] = rows(
        "SELECT a.commit_id, a.bundle FROM accepted a JOIN outcome_outbox o USING (commit_id) "
        f"WHERE a.task = '{task_name}' AND a.succeeded = 1 AND o.pending = 1",
        "SELECT json_build_array(a.commit_id, convert_from(a.bundle, 'UTF8')) "
        "FROM flow_native_v1.acceptance a JOIN flow_native_v1.outcome_outbox o USING (commit_id) "
        f"WHERE a.task = '{task_name}' AND a.succeeded AND o.pending",
    )
    bundle = json.loads(bundle)
    assert bundle["format"] == "result-bundle-v1" and bundle["status"] == "SUCCEEDED"
    assert bundle["checks"] == []
    return commit, bundle


def reservations():
    return rows(
        "SELECT task, generation, epoch, released FROM write_reservation",
        "SELECT json_build_array(task, generation, epoch, released::int) "
        "FROM flow_native_v1.write_reservation",
    )


@task
def z_prepare():
    mark("z_prepare")
    assert rows(
        "SELECT task, epoch FROM attempt",
        "SELECT json_build_array(task, epoch) FROM flow_native_v1.attempt",
    ) == [["z_prepare", 1]]
    assert reservations() == []
    assert not list(Path("cas").glob("*/blob-*"))
    seed = Path("seed.json")
    value = json.loads(seed.read_bytes())
    seed.unlink()  # The producer cannot reread the authoring input.
    mark("root_checked")
    if value == "raise":
        raise RuntimeError("G1_SENTINEL_EXCEPTION_81C2E9")
    if value == "lose":
        os.kill(os.getpid(), signal.SIGKILL)
    return value


@task(assets=["ns:d", "ns:c", "ns:b", "ns:a"], inputs={"sample": "z_prepare"})
def producer(sample):
    commit, bundle = accepted("z_prepare")
    kind = {type(None): "null", bool: "bool", int: "integer"}[type(sample)]
    returned = bundle["returned"]
    expected = {"kind": kind} if sample is None else {"kind": kind, "value": sample}
    assert returned == expected
    assert sample is None or type(returned["value"]) is type(sample)
    assert bundle["outputs"] == [] and not Path("seed.json").exists()
    assert reservations() == [["producer", 1, 1, 0]]
    assert not list(Path("cas").glob("*/blob-*"))
    mark("producer_checked")

    mode, keys = json.loads(Path("case.json").read_bytes())
    batch = {}
    for index, key in enumerate(keys):
        header = json.dumps([key, commit, type(sample).__name__, sample]).encode(
            "ascii"
        )
        length = 2048 - (len(keys) - 1) * 512 if index == 0 else 512
        batch[key] = header.ljust(length, bytes([index]))
    # Place a valid sibling first. A streaming/partial implementation must
    # not write it before checking the entire return map.
    last = keys[-1]
    if mode == "missing":
        del batch[last]
    elif mode == "extra":
        batch["ns:extra"] = b""
    elif mode == "wrong-value":
        batch[last] = bytearray(batch[last])
    elif mode == "oversize":
        batch[last] += b"\xff"
    elif mode == "producer-failed":
        raise RuntimeError("G1_SENTINEL_EXCEPTION_81C2E9")
    return batch


@task(after=["producer"])
def middle():
    _, bundle = accepted("producer")
    _, keys = json.loads(Path("case.json").read_bytes())
    assert len(bundle["outputs"]) == len(keys)
    assert all(output["kind"] == "materialized" for output in bundle["outputs"])
    assert reservations() == [["producer", 1, 1, 1]]
    mark("middle")
    return False


@task(after=["middle"])
def leaf():
    _, bundle = accepted("middle")
    assert bundle["returned"] == {"kind": "bool", "value": False}
    mark("leaf")
    return None
