"""Installed selected-rerun fixture: import probe 86d71120."""

import hashlib
import json
import os
import signal
import sqlite3
import subprocess
from contextlib import closing
from pathlib import Path
from time import monotonic, sleep

from flow_sdk.local import task


def mark(name):
    with Path(f"{name}.effect").open("a", encoding="ascii") as effect:
        effect.write(name + "\n")


@task
def z_prepare():
    mark("z_prepare")
    seed = Path("seed")
    data = seed.read_bytes()
    seed.unlink()
    if Path("prerequisite-failure").exists():
        raise RuntimeError("G1_SENTINEL_EXCEPTION_81C2E9")
    if Path("prerequisite-loss").exists():
        os.kill(os.getpid(), signal.SIGKILL)
    return data


def accepted_receipt(task_name):
    # The worker can only see committed receipts through this independent connection.
    # Only literal fixture task names are passed here.
    reader = Path("postgres-reader.json")
    if reader.exists():
        assert "RUSTFLOW_POSTGRES_DSN" not in os.environ
        result = subprocess.run(
            [
                *json.loads(reader.read_bytes()),
                "-c",
                "SELECT json_build_array(a.commit_id, convert_from(a.bundle, 'UTF8')) "
                "FROM flow_native_v1.acceptance a "
                "JOIN flow_native_v1.outcome_outbox o USING (commit_id) "
                f"WHERE a.task = '{task_name}' AND a.succeeded AND o.pending",
            ],
            check=True,
            capture_output=True,
            timeout=5,
        )
        [row] = result.stdout.splitlines()
        return json.loads(row)
    with closing(sqlite3.connect("file:run.sqlite?mode=ro", uri=True)) as con:
        [row] = con.execute(
            "SELECT a.commit_id, a.bundle FROM accepted a "
            "JOIN outcome_outbox o USING (commit_id) "
            "WHERE a.task = ? AND a.succeeded = 1 AND o.pending = 1",
            (task_name,),
        ).fetchall()
    return row


@task(assets=["ns:a"], inputs={"sample": "z_prepare"})
def producer(sample):
    mark("producer")  # First statement: even a failed precondition counts as dispatch.
    assert type(sample) is bytes and not Path("seed").exists()
    digest = hashlib.sha256(sample).hexdigest()
    commit, encoded = accepted_receipt("z_prepare")
    bundle = json.loads(encoded)
    assert bundle["outputs"] == [] and bundle["checks"] == []
    assert bundle["returned"] == {
        "kind": "artifact",
        "artifact": {
            "format": "artifact-ref-v1",
            "backend": "local",
            "workspace_id": bundle["workspace"],
            "blob_digest": f"sha256:{digest}",
            "byte_count": str(len(sample)),
        },
    }
    Path("consumed").write_bytes(sample)
    case = Path("batch-case.json")
    if not case.exists():
        return json.dumps([commit, digest]).encode("ascii")

    mode, keys = json.loads(case.read_bytes())
    outputs = {}
    for index, key in enumerate(keys):
        length = 2048 - 512 * (len(keys) - 1) if index == 0 else 512
        header = json.dumps([commit, digest, key]).encode("ascii")
        outputs[key] = (header + sample)[:length]
    assert len(sample) == sum(map(len, outputs.values())) == 2048
    # Keep a valid sibling before the malformed one (also in canonical key order).
    last = max(keys)
    if mode == "output-missing":
        del outputs[last]
    elif mode == "output-extra":
        outputs["ns:extra"] = b""
    elif mode == "output-type":
        outputs[last] = bytearray(outputs[last])
    elif mode == "output-oversize":
        outputs[last] += b"!"
    mark("batch-ready")
    if mode == "renewal":
        deadline = monotonic() + 65
        while not Path("release").exists():
            if monotonic() >= deadline:
                raise RuntimeError("materialization test barrier not released")
            sleep(0.02)
    if mode == "producer-loss":
        os.kill(os.getpid(), signal.SIGKILL)
    return outputs


@task(after=["producer"])
def middle():
    mark("middle")
    case = Path("batch-case.json")
    if case.exists():
        _, keys = json.loads(case.read_bytes())
        _, encoded = accepted_receipt("producer")
        bundle = json.loads(encoded)
        assert bundle["status"] == "SUCCEEDED" and len(bundle["outputs"]) == len(keys)
        assert all(row["kind"] == "materialized" for row in bundle["outputs"])
    return False


@task(after=["middle"])
def leaf():
    mark("leaf")
    return None
