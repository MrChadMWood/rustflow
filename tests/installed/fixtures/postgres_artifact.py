"""Installed selected-rerun fixture: import probe 86d71120."""

from pathlib import Path
from time import monotonic, sleep

from flow_sdk.local import task


def record(name):
    with Path(f"{name}.effect").open("ab") as marker:
        marker.write(b"once\n")


def pause_until_fenced(name):
    record(name)
    deadline = monotonic() + 20
    while not Path("release").is_file():
        if monotonic() >= deadline:
            raise RuntimeError("fixture barrier timed out")
        sleep(0.01)
    record("late_return")


@task
def gate():
    if Path("block-linked").is_file():
        pause_until_fenced("gate")
    else:
        record("gate_ok")
    return False


@task
def producer():
    record("producer")
    return Path("producer-input").read_bytes()


@task(after=["producer"])
def pause():
    # With one worker this holds the queue after acceptance, before z_consumer.
    pause_until_fenced("pause")


@task(inputs={"data": "producer"})
def z_consumer(data):
    record("z_consumer")
    exact = bytes(range(256)) * 8
    if Path("expect-new").is_file():
        exact = exact[::-1]
    if type(data) is not bytes or data != exact:
        raise ValueError("consumer did not receive the exact accepted bytes")
    return data[0]
