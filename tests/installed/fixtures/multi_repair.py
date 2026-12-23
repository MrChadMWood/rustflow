"""Installed selected-rerun fixture: import probe 86d71120."""

from os import getcwd
from pathlib import Path
from time import sleep

from flow_sdk.local import task


def record(name):
    with Path(f"{name}.effect").open("ab") as effect:
        effect.write(b"once\n")


@task
def A():
    record("A")
    return Path("different-scalar").exists()


@task
def producer():
    record("producer")
    return Path("producer-input").read_bytes()


@task
def D():
    record("D")
    return False


@task(inputs={"a": "A"})
def B(a):
    record("B")
    raise ValueError("original B deliberately fails")


@task(after=["B"])
def B_hold():
    record("B_hold")
    # No wall-clock bound: the test always creates the release, and
    # getcwd() fails once the test has removed this work directory.
    while not Path("release").is_file():
        getcwd()
        sleep(0.01)
    record("late_return")


@task(inputs={"b": "B", "data": "producer"})
def C(b, data):
    record("C")
    return -1
