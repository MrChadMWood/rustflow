"""Installed selected-rerun fixture: import probe 86d71120."""

from os import getcwd
from pathlib import Path
from time import sleep

from flow_sdk.local import task


def record(name):
    with Path(f"{name}.effect").open("ab") as effect:
        effect.write(b"once\n")


@task(assets=["namespace:upstream"])
def retained():
    record("retained")
    return Path("different-retained").exists()


@task(inputs={"flag": "retained"}, assets=["namespace:key", "namespace:sibling"])
def a_producer(flag):
    record("a_producer")
    if flag is not False:
        raise AssertionError("multi-output task did not receive the retained False")
    return 41


@task(after=["a_producer"], assets=["namespace:barrier"])
def b_held():
    if Path("arm").is_file():
        record("b_held")
        # No wall-clock bound: the test always creates the release, and
        # getcwd() fails once the test has removed this work directory.
        while not Path("release").is_file():
            getcwd()
            sleep(0.01)
        record("late_return")
    else:
        record("b_held_complete")
    return None


@task(assets=["namespace:side"])
def side():
    record("side")
    return None


@task(assets=["namespace:auxiliary"])
def auxiliary():
    record("auxiliary")
    return 7


@task(inputs={"number": "a_producer", "flag": "retained"}, assets=["namespace:report"])
def z_consumer(number, flag):
    record("z_consumer")
    if type(number) is not int or number != 41 or flag is not False:
        raise AssertionError("downstream task did not receive both exact inputs")
    return number + 1
