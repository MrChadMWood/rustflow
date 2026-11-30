"""Installed selected-rerun fixture: import probe 86d71120."""

import os
from pathlib import Path

from flow_sdk.local import task


def record(name):
    with Path(f"{name}.effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\n")


@task
def A():
    record("A")
    return Path("recompute-A").exists()


@task(inputs={"a": "A"})
def B(a):
    record("B")
    if Path("lose-b").exists():
        os._exit(23)
    raise ValueError("original B deliberately fails")


@task(inputs={"b": "B"})
def C(b):
    record("C")
    # C's own body is identical in both files. Its view of B distinguishes
    # original module execution from dispatching all tasks with the edit.
    if "original B deliberately fails" not in B.__code__.co_consts:
        raise AssertionError("C did not execute the original module")
    if type(b) is not int or b != 41:
        raise AssertionError("C did not consume the repaired B result")
    return b + 1


@task
def D():
    record("D")
    return -9
