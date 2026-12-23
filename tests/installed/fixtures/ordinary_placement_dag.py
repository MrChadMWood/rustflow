"""Installed selected-rerun fixture: import probe 86d71120."""

from pathlib import Path
from os import _exit, getcwd
from time import sleep

from flow_sdk.local import task


def record(name):
    with Path(name + ".effect").open("ab") as effect:
        effect.write(b"once\n")


@task
def a_held():
    record("a_held")
    # No wall-clock bound: the test always creates the release, and
    # getcwd() fails once the test has removed this work directory.
    while not Path("release").is_file():
        getcwd()
        sleep(0.01)
    if Path("lose-child").is_file():
        _exit(9)
    return 17


@task
def b_routed():
    record("b_routed")
    return None


@task
def c_capped():
    record("c_capped")
    return False


@task
def d_peer():
    record("d_peer")
    return 25


@task(
    inputs={"old": "a_held", "routed": "b_routed", "flag": "c_capped", "peer": "d_peer"}
)
def e_joined(old, routed, flag, peer):
    record("e_joined")
    if routed is not None or flag is not False:
        raise AssertionError("ordinary inputs changed during handoff")
    return old + peer
