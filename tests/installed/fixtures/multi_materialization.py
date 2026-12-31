"""Installed selected-rerun fixture: import probe 86d71120."""

import hashlib
import os
import signal
import sys
from pathlib import Path

from rflow.local import task


@task(assets=["ns:a", "ns:b"])
def producer():
    with Path("producer.effect").open("ab") as effect:
        effect.write(b"producer\n")
        effect.flush()
        os.fsync(effect.fileno())
    print("G1_SENTINEL_STDOUT_4B5B14", flush=True)
    print("G1_SENTINEL_STDERR_08CDC7", file=sys.stderr, flush=True)

    mode = Path("mode").read_text(encoding="ascii").strip()
    if mode == "ordinary":
        # `rflow run` records the declared assets on the execution engine.
        return {"ns:a": b"a", "ns:b": b"b"}
    if mode == "exception":
        raise RuntimeError("G1_SENTINEL_EXCEPTION_81C2E9")
    a = bytes(range(256)) * 4
    b = bytes(reversed(range(256))) * 4
    if mode in ("external-exception", "loss"):
        # A physical write for only A is not a native materialization.
        with Path("external-a").open("ab") as external:
            external.write(a)
            external.flush()
            os.fsync(external.fileno())
        if mode == "loss":
            os.kill(os.getpid(), signal.SIGKILL)
        raise RuntimeError("G1_SENTINEL_EXCEPTION_81C2E9")
    if mode == "missing":
        return {}
    if mode == "partial":
        return {"ns:a": a}
    if mode == "extra":
        return {"ns:a": a, "ns:b": b, "ns:extra": b""}
    if mode == "wrong-container":
        return [("ns:a", a), ("ns:b", b)]
    if mode == "wrong-key":
        return {"ns:a": a, 2: b}
    if mode == "wrong-value":
        return {"ns:a": a, "ns:b": bytearray(b)}
    if mode == "oversize":
        return {"ns:a": a, "ns:b": b + b"x"}
    if mode == "second-install-refused":
        [workspace] = Path("cas").iterdir()
        # A directory at the second destination makes installation fail
        # without relying on permissions, timing, or a second writer.
        (workspace / f"blob-{hashlib.sha256(b).hexdigest()}").mkdir()
        return {"ns:b": b, "ns:a": a}
    assert mode == "exact"
    return {"ns:b": b, "ns:a": a}
