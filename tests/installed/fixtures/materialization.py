"""Installed selected-rerun fixture: import probe 86d71120."""

import os
import sys
from pathlib import Path

from flow_sdk.local import task


@task(assets=["namespace:key"])
def producer():
    with Path("producer.effect").open("ab") as effect:
        effect.write(b"producer\n")
        effect.flush()
        os.fsync(effect.fileno())
    # Use the installed harness's sentinels for both reports and durable files.
    print("G1_SENTINEL_STDOUT_4B5B14", flush=True)
    print("G1_SENTINEL_STDERR_08CDC7", file=sys.stderr, flush=True)
    if Path("wrong-type").exists():
        return False
    if Path("oversize").exists():
        return bytes(range(256)) * 8 + b"x"
    if Path("exception").exists():
        raise RuntimeError("G1_SENTINEL_EXCEPTION_81C2E9")
    if Path("loss").exists():
        # No Python unwinding and no result exchange, after an observable effect.
        os._exit(23)
    return bytes(range(256)) * 8
