"""Trusted source for the test-only native deferral worker fixture."""

import json

from flow_sdk.local import task


@task
def source():
    checkpoint = globals()["_fixture_checkpoint"]
    if checkpoint is None:
        progress = {"cursor": sum((2, 5)), "poll": "pending"}
        raw = json.dumps(progress, sort_keys=True, separators=(",", ":")).encode()
        return globals()["_fixture_defer"](1000, raw)
    # Inspect the actual byte sequence, not only an equivalent JSON value.
    if checkpoint != b'{"cursor":7,"poll":"pending"}':
        raise ValueError("not the pinned checkpoint")
    return json.loads(checkpoint)["cursor"] * 2


@task(inputs={"value": "source"})
def dependent(value):
    return value + 1
