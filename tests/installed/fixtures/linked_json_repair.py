"""Installed selected-rerun fixture: import probe 86d71120."""

from pathlib import Path
from time import monotonic, sleep

from flow_sdk.local import task


def record(name):
    with Path(f"{name}.effect").open("a") as effect:
        effect.write(name + "\n")


@task(output_codec={"id": "json", "max_bytes": 400000})
def A():
    record("A")
    return {"key": Path("live").read_text(), "padding": "q" * 300000}


@task(inputs={"a": "A"}, output_codec="json")
def B(a):
    assert a == {"key": "original", "padding": "q" * 300000}
    record("B")
    raise ValueError("original B fails")


@task(inputs={"b": "B"})
def C(b):
    record("C")
    assert b == {"key": "original", "size": 300000}
    return b["size"]


@task
def D():
    record("D")
    return -9
