"""Both roots must be alive at once for either to finish successfully."""

from pathlib import Path
from time import monotonic, sleep

from flow_sdk.local import task


def rendezvous(own, peer):
    Path(own).touch(exist_ok=False)
    deadline = monotonic() + 20
    while not Path(peer).exists():
        if monotonic() >= deadline:
            raise TimeoutError("independent task did not enter")
        sleep(0.02)


@task
def flag():
    rendezvous("flag.entered", "empty.entered")
    return False


@task
def empty():
    rendezvous("empty.entered", "flag.entered")
    return None


@task(inputs={"flag_value": "flag", "empty_value": "empty"})
def combine(flag_value, empty_value):
    if flag_value is not False or empty_value is not None:
        raise ValueError("upstream values were not preserved")
    return 42
