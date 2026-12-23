"""Installed selected-rerun fixture: import probe 86d71120."""

from os import getcwd
from pathlib import Path
from time import sleep

from flow_sdk.local import task


def record(name):
    with Path(f"{name}.effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\n")


@task
def A():
    record("A")
    return -11 if Path("different-value").exists() else None


@task(after=["A"])
def AA_held():
    if not Path("gate").exists():
        return 17
    with Path("AA_held.effect").open("ab") as effect:
        effect.write(b"once\n")
    # No wall-clock bound: the test always creates the release, and
    # getcwd() fails once the test has removed this work directory.
    while not Path("release").is_file():
        getcwd()
        sleep(0.01)
    with Path("late_return.effect").open("ab") as effect:
        effect.write(b"once\n")
    return 99


@task(after=["AA_held"])
def AA_held_child():
    record("AA_held_child")


@task(inputs={"empty": "A", "flag": "P"})
def B(empty, flag):
    record("B")
    if empty is not None or flag is not False:
        raise AssertionError("continuation did not receive exact accepted inputs")
    raise ValueError("original B deliberately fails")


@task(inputs={"value": "B"}, after=["Upstream"])
def C(value):
    record("C")
    return value + 1


@task
def D():
    record("D")
    return -9


@task
def P():
    record("P")
    return Path("different-value").exists()


@task
def Upstream():
    record("Upstream")
    if not Path("ready").exists():
        raise ValueError("original control prerequisite deliberately fails")


@task(after=["Upstream"])
def Z_sibling():
    record("Z_sibling")
