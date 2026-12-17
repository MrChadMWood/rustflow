"""Installed materialization fixture with one pinned staging retry."""

import hashlib
import os
import time
from pathlib import Path

from flow_sdk.local import task

A = bytes(range(256)) * 4
B = bytes(reversed(range(256))) * 4
# Longer than the 35-second native lease: only renewal keeps the fence live.
BEYOND_LEASE_S = 38


@task(assets=["ns:a", "ns:b"], retry={"delay_ms": 300})
def producer():
    effect = Path("producer.effect")
    with effect.open("ab") as record:
        record.write(b"producer\n")
        record.flush()
        os.fsync(record.fileno())
    attempt = effect.read_text(encoding="ascii").count("producer\n")
    mode = Path("mode").read_text(encoding="ascii").strip()
    [workspace] = Path("cas").iterdir()
    # A directory at the second destination makes its CAS install fail after
    # the first output is durable, without permissions, timing or a second writer.
    obstruction = workspace / f"blob-{hashlib.sha256(B).hexdigest()}"
    if mode == "invalid":
        return {"ns:a": A}
    if mode == "lease-loss":
        Path("runner.pid").write_text(str(os.getppid()), encoding="ascii")
        while not Path("go").exists():
            time.sleep(0.05)
        # The original fence now tries to publish a valid batch after its lease.
        return {"ns:b": B, "ns:a": A}
    if mode == "persistent" or attempt == 1:
        obstruction.mkdir(exist_ok=True)
        return {"ns:b": B, "ns:a": A}
    assert mode in ("transient", "placed-transient") and attempt == 2
    obstruction.rmdir()
    if mode == "transient":
        time.sleep(BEYOND_LEASE_S)
    return {"ns:b": B, "ns:a": A}
