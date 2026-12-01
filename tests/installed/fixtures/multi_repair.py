"""Installed selected-rerun fixture: import probe 86d71120."""

from pathlib import Path
from time import monotonic, sleep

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
    deadline = monotonic() + 20
    while not Path("release").is_file():
        if monotonic() >= deadline:
            raise RuntimeError("fixture barrier timed out")
        sleep(0.01)
    record("late_return")


@task(inputs={"b": "B", "data": "producer"})
def C(b, data):
    record("C")
    return -1
