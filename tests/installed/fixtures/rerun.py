"""Installed selected-rerun fixture: import probe 86d71120."""

import json
import os
from pathlib import Path

from flow_sdk.local import task


def record(name):
    with Path(f"{name}.effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\n")


@task
def A():
    record("A")
    if Path("ready").exists():
        return -11  # Recomputing A would not reproduce its retained value.
    return json.loads(Path("value.json").read_text())


@task(inputs={"a": "A"}, after=["Gate"])
def B(a):
    record("B")
    expected = json.loads(Path("value.json").read_text())
    if type(a) is not type(expected) or a != expected:
        raise AssertionError("incorrect A input")
    if Path("lose-b").exists():
        os._exit(23)
    if not Path("ready").exists():
        raise ValueError("ordinary fixture failure before external marker")
    return 41


@task(inputs={"b": "B"})
def C(b):
    record("C")
    if type(b) is not int or b != 41:
        raise AssertionError("C did not receive fresh B")
    return b + 1


@task
def D():
    record("D")
    return -9


@task
def Gate():
    record("Gate")
    return 17
