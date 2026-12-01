"""Installed selected-rerun fixture: import probe 86d71120."""

import json
from pathlib import Path

from flow_sdk.local import task


@task(assets=["ns:c", "ns:b", "ns:a"], subsettable=True)
def producer(requested_assets):
    with Path("requested-assets").open("a", encoding="ascii") as calls:
        calls.write(json.dumps(requested_assets) + "\n")
    mode = Path("mode").read_text(encoding="ascii")
    assert type(requested_assets) is list and len(requested_assets) == 2
    first, second = requested_assets
    # Return in reverse key order; each value fits on its own, but oversize
    # exceeds the aggregate budget by one byte.
    outputs = {
        key: (key.encode("ascii") + bytes(range(256)) * 4)[:1024]
        for key in (second, first)
    }
    if mode == "partial":
        del outputs[second]
    elif mode == "extra":
        outputs["ns:b"] = b""
    elif mode == "wrong-key":
        outputs["ns:b"] = outputs.pop(second)
    elif mode == "wrong-value":
        outputs[first] = bytearray(outputs[first])
    elif mode == "oversize":
        outputs[first] += b"x"
    elif mode == "wrong-container":
        return list(outputs.items())
    elif mode == "exception":
        raise RuntimeError("G1_SENTINEL_EXCEPTION_81C2E9")
    else:
        assert mode == "exact"
    return outputs
