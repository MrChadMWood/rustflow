"""Installed selected-rerun fixture: import probe 86d71120."""

from os import getcwd
from pathlib import Path
from time import sleep

from flow_sdk.local import task


def record(name):
    with Path(f"{name}.effect").open("ab") as marker:
        marker.write(b"once\n")


@task
def a_accepted():
    record("a_accepted")
    return False


@task
def producer():
    record("producer")
    if Path("artifact-mode").exists():
        return Path("producer-input").read_bytes()
    return 9


@task(after=["a_accepted"])
def x_hold():
    if Path("hold-mode").exists():
        record("x_hold")
        # No wall-clock bound: the test always creates the release, and
        # getcwd() fails once the test has removed this work directory.
        while not Path("release").is_file():
            getcwd()
            sleep(0.01)
        record("late_return")
    return None


@task(inputs={"accepted": "a_accepted", "data": "producer"})
def z_consumer(accepted, data):
    record("z_consumer")
    if accepted is not False:
        raise ValueError("accepted boolean changed")
    if Path("artifact-mode").exists():
        if type(data) is not bytes or data != bytes(range(256)) * 8:
            raise ValueError("retained artifact bytes changed")
    elif type(data) is not int or data != 9:
        raise ValueError("accepted integer changed")
    return 42
