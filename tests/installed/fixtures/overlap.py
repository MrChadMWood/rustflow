"""Both roots must be alive at once for either to finish successfully."""

from pathlib import Path
from time import monotonic, sleep

from rflow.local import task


def rendezvous(own, peer):
    # Rendezvous expiry, not a time budget: if the two roots were serialized,
    # the peer could enter only after this body ended, so an unbounded wait
    # would hang the run. The expiry turns that serialization (the behaviour
    # under test) into a task failure; overlapping roots meet at once.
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
