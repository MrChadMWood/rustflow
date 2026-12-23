"""Installed selected-rerun fixture: import probe 86d71120."""

from os import getcwd
from pathlib import Path
from time import sleep

from flow_sdk.local import task


def record(name):
    with Path(f"{name}.effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\n")


@task
def a_accepted():
    record("a_accepted")
    if Path("different-value").exists():
        return -11
    return None


@task
def b_held():
    if not Path("gate").exists():
        return 17
    with Path("b_held.effect").open("ab") as effect:
        effect.write(b"once\n")
    # No wall-clock bound: the test always creates the release, and
    # getcwd() fails once the test has removed this work directory.
    while not Path("release").is_file():
        getcwd()
        sleep(0.01)
    with Path("late_return.effect").open("ab") as effect:
        effect.write(b"once\n")
    return 99


@task(after=["b_held"])
def c_held_child():
    record("c_held_child")


@task
def d_cancelled():
    record("d_cancelled")
    return 18


@task(after=["d_cancelled"])
def e_cancelled_child():
    record("e_cancelled_child")


@task
def p_retained():
    record("p_retained")
    return Path("different-value").exists()


@task(inputs={"empty": "a_accepted", "flag": "p_retained"})
def z_consumer(empty, flag):
    record("z_consumer")
    if empty is not None or flag is not False:
        raise AssertionError("continuation did not receive exact retained inputs")
    if Path("fail-original").exists():
        raise ValueError("original consumer deliberately fails")
    return 41


@task(inputs={"value": "z_consumer"})
def zz_child(value):
    record("zz_child")
    return value + 1
