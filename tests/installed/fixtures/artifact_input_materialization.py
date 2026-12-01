"""Installed selected-rerun fixture: import probe 86d71120."""

import hashlib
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


def prerequisite_receipt():
    # The worker can only see committed receipts through this independent connection.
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
                "WHERE a.task = 'z_prepare' AND a.succeeded AND o.pending",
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
            "WHERE a.task = 'z_prepare' AND a.succeeded = 1 AND o.pending = 1"
        ).fetchall()
    return row


@task(assets=["ns:a"], inputs={"sample": "z_prepare"})
def producer(sample):
    mark("producer")  # First statement: even a failed precondition counts as dispatch.
    assert type(sample) is bytes and not Path("seed").exists()
    digest = hashlib.sha256(sample).hexdigest()
    commit, encoded = prerequisite_receipt()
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
    return json.dumps([commit, digest]).encode("ascii")


@task(after=["producer"])
def middle():
    mark("middle")
    return False


@task(after=["middle"])
def leaf():
    mark("leaf")
    return None
