"""Installed selected-rerun fixture: import probe 86d71120."""

import json
import os
import signal
import sqlite3
import subprocess
from contextlib import closing, contextmanager
from pathlib import Path

from flow_sdk.local import task


def mark(name):
    with Path(f"{name}.effect").open("a", encoding="ascii") as effect:
        effect.write(name + "\n")
        effect.flush()
        os.fsync(effect.fileno())


def observe():
    reader = Path("postgres-reader.json")
    if reader.exists():
        assert "RUSTFLOW_POSTGRES_DSN" not in os.environ
        argv = json.loads(reader.read_bytes())

        def rows(_sqlite, postgres):
            result = subprocess.run(
                [*argv, "-c", postgres],
                check=True,
                capture_output=True,
                text=True,
                timeout=10,
            )
            return [json.loads(row) for row in result.stdout.splitlines()]

        yield rows
    else:
        uri = Path("run.sqlite").resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as con:
            con.execute("BEGIN")
            yield lambda sqlite, _postgres: [list(row) for row in con.execute(sqlite)]


def accepted(rows):
    found = {}
    for task_name, commit, raw in rows(
        "SELECT a.task, a.commit_id, a.bundle FROM accepted a "
        "JOIN outcome_outbox o USING (commit_id) WHERE a.succeeded = 1 AND o.pending = 1",
        "SELECT json_build_array(a.task, a.commit_id, convert_from(a.bundle, 'UTF8')) "
        "FROM flow_native_v1.acceptance a JOIN flow_native_v1.outcome_outbox o "
        "USING (commit_id) WHERE a.succeeded AND o.pending",
    ):
        bundle = json.loads(raw)
        assert (
            bundle["format"] == "result-bundle-v1" and bundle["status"] == "SUCCEEDED"
        )
        assert bundle["checks"] == [] and task_name not in found
        found[task_name] = commit, bundle
    return found


def reservations(rows):
    return rows(
        "SELECT task, generation, epoch, released FROM write_reservation",
        "SELECT json_build_array(task, generation, epoch, released::int) "
        "FROM flow_native_v1.write_reservation",
    )


def root(name):
    mark(name)
    # Even with one root already accepted, the producer has no write authority.
    with contextmanager(observe)() as rows:
        assert rows(
            "SELECT epoch FROM invocation WHERE task = 'producer'",
            "SELECT json_build_array(epoch) FROM flow_native_v1.invocation "
            "WHERE task = 'producer'",
        ) == [[0]]
        assert reservations(rows) == []
        assert rows(
            "SELECT highwater = 0 FROM write_generation",
            "SELECT json_build_array(last_value = 1 AND NOT is_called) "
            "FROM flow_native_v1.write_reservation_generation_seq",
        ) == [[True]]
        mode, _ = json.loads(Path("case.json").read_bytes())
        # The single worker executes the roots in task-name order. Verify the
        # second probe really sees the first committed receipt, even on failure.
        assert rows(
            "SELECT task, succeeded FROM accepted",
            "SELECT json_build_array(task, succeeded::int) FROM flow_native_v1.acceptance",
        ) == (
            [["a_left", int(mode not in {"failed-root", "bytes-root"})]]
            if name == "z_right"
            else []
        )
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
    with contextmanager(observe)() as rows:
        receipts = accepted(rows)  # Read both exact receipts in one SQL snapshot.
        assert set(receipts) == {"a_left", "z_right"}
        for name, value in (("a_left", z_input), ("z_right", a_input)):
            commit, bundle = receipts[name]
            kind = {type(None): "null", bool: "bool", int: "integer"}[type(value)]
            expected = {"kind": kind}
            if value is not None:
                expected["value"] = value
                assert type(bundle["returned"]["value"]) is type(value)
            assert bundle["returned"] == expected and bundle["outputs"] == []
            assert not Path(f"{name}.json").exists()
            bound.append([commit, type(value).__name__, value])
        assert bound[0][0] != bound[1][0]
        assert reservations(rows) == [["producer", 1, 1, 0]]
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
    with contextmanager(observe)() as rows:
        _, bundle = accepted(rows)["producer"]
        assert len(bundle["outputs"]) == len(keys)
        assert all(output["kind"] == "materialized" for output in bundle["outputs"])
        assert reservations(rows) == [["producer", 1, 1, 1]]
    return False
