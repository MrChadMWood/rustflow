"""Installed selected-rerun fixture: import probe 86d71120."""

from pathlib import Path

from flow_sdk.local import task


@task(assets=["ns:b", "ns:a"], subsettable=True)
def producer(requested_asset):
    with Path("requested-assets").open("a", encoding="ascii") as calls:
        calls.write(requested_asset + "\n")
    mode = Path("mode").read_text(encoding="ascii")
    key = requested_asset.encode("ascii")
    payload = key + (bytes(range(256)) * 8)[: 2048 - len(key)]
    if mode == "bytearray":
        return bytearray(payload)
    if mode == "mapping":
        return {requested_asset: payload}
    if mode == "oversize":
        return payload + b"x"
    if mode == "exception":
        raise RuntimeError("G1_SENTINEL_EXCEPTION_81C2E9")
    assert mode == "exact"
    return payload
