"""Installed selected-rerun fixture: import probe 86d71120."""

from pathlib import Path

from flow_sdk.local import task


def record(name):
    with Path(f"{name}.effect").open("ab") as marker:
        marker.write(b"once\n")


@task
def gate():
    record("gate_ok")
    return False


@task
def producer():
    # Above the engine's inline limit: the value is a store object.
    record("producer")
    return Path("producer-input").read_bytes()


@task(inputs={"data": "producer"})
def z_consumer(data):
    record("z_consumer")
    exact = bytes(range(256)) * 80
    if Path("expect-new").is_file():
        exact = exact[::-1]
    if type(data) is not bytes or data != exact:
        raise ValueError("consumer did not receive the exact accepted bytes")
    return data[0]
