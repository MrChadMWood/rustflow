"""Installed selected-rerun fixture: import probe 86d71120."""

import os
from pathlib import Path

from flow_sdk.local import task


def record(name):
    with Path(f"{name}.effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\n")


@task
def producer():
    record("producer")
    return Path("producer-input").read_bytes()


@task
def gate():
    record("gate")
    return False


@task(inputs={"data": "producer", "flag": "gate"})
def consumer(data, flag):
    record("consumer")
    if type(data) is not bytes or len(data) > 6 or flag is not False:
        raise AssertionError("consumer did not receive the declared inputs")
    if Path("lose-consumer").exists():
        os._exit(23)
    # A leading byte preserves length and leading zeroes in this scalar result.
    return int.from_bytes(b"\x01" + data, "big")
