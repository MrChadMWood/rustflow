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


def connect():
    return sqlite3.connect(Path("run.sqlite").resolve().as_uri() + "?mode=ro", uri=True)


def accepted(con, task_name):
    [(commit, raw)] = con.execute(
        "SELECT a.commit_id, a.bundle FROM accepted a JOIN outcome_outbox o USING (commit_id) "
        "WHERE a.task = ? AND a.succeeded = 1 AND o.pending = 1",
        (task_name,),
    )
    bundle = json.loads(raw)
    assert bundle["format"] == "result-bundle-v1" and bundle["status"] == "SUCCEEDED"
    assert bundle["checks"] == []
    return commit, bundle


def root(name):
    mark(name)
    # Even with one root already accepted, the producer has no write authority.
    with closing(connect()) as con:
        assert con.execute(
            "SELECT epoch FROM invocation WHERE task = 'producer'"
        ).fetchall() == [(0,)]
        assert con.execute("SELECT * FROM write_reservation").fetchall() == []
        assert con.execute("SELECT highwater FROM write_generation").fetchall() == [
            (0,)
        ]
        mode, _ = json.loads(Path("case.json").read_bytes())
        if name == "z_right" and mode in {"failed-root", "bytes-root"}:
            # Observe the known failure before running the other root's work.
            assert con.execute(
                "SELECT succeeded FROM accepted WHERE task = 'a_left'"
            ).fetchall() == [(0,)]
    seed = Path(f"{name}.json")
    value = json.loads(seed.read_bytes())
    seed.unlink()
    mark(name + "_checked")
    if value == "raise":
        raise RuntimeError("G1_SENTINEL_EXCEPTION_81C2E9")
    if value == "lose":
        os.kill(os.getpid(), signal.SIGKILL)
    if value == "bytes":
        return b"valid bytes on the single-input route, forbidden here"
    return value


@task
def a_left():
    return root("a_left")


@task
def z_right():
    return root("z_right")


@task(
    assets=["ns:d", "ns:c", "ns:b", "ns:a"],
    inputs={"z_input": "a_left", "a_input": "z_right"},
)
def producer(z_input, a_input):
    mark("producer")
    bound = []
    with closing(connect()) as con:
        con.execute("BEGIN")  # Read both accepted receipts in one committed snapshot.
        for name, value in (("a_left", z_input), ("z_right", a_input)):
            commit, bundle = accepted(con, name)
            kind = {type(None): "null", bool: "bool", int: "integer"}[type(value)]
            expected = {"kind": kind}
            if value is not None:
                expected["value"] = value
                assert type(bundle["returned"]["value"]) is type(value)
            assert bundle["returned"] == expected and bundle["outputs"] == []
            assert not Path(f"{name}.json").exists()
            bound.append([commit, type(value).__name__, value])
        assert bound[0][0] != bound[1][0]
        assert con.execute(
            "SELECT task, generation, epoch, released FROM write_reservation"
        ).fetchall() == [("producer", 1, 1, 0)]
    assert not list(Path("cas").glob("*/blob-*"))
    mark("bindings_checked")

    mode, keys = json.loads(Path("case.json").read_bytes())
    batch = {}
    for index, key in enumerate(keys):
        header = json.dumps([key, *bound]).encode("ascii")
        size = 2048 - 512 * (len(keys) - 1) if index == 0 else 512
        batch[key] = header.ljust(size, bytes([index]))
    if len(keys) == 1:
        return batch[keys[0]]
    # Leave earlier siblings valid to detect streaming/partial publication.
    if mode == "missing-output":
        del batch[keys[-1]]
    if mode == "oversize-output":
        batch[keys[-1]] += b"!"
    return batch


@task(after=["producer", "a_left"])
def follower():
    mark("follower")
    _, keys = json.loads(Path("case.json").read_bytes())
    with closing(connect()) as con:
        _, bundle = accepted(con, "producer")
        assert len(bundle["outputs"]) == len(keys)
        assert all(output["kind"] == "materialized" for output in bundle["outputs"])
        assert con.execute(
            "SELECT task, generation, epoch, released FROM write_reservation"
        ).fetchall() == [("producer", 1, 1, 1)]
    return False
