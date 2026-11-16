"""Explicit graph-entry ordering using ordinary CONTROL edges, no wrapper task."""

from pathlib import Path

from flow_sdk import AssetKey, DAG, graph_asset, task


@task(outputs={})
def zz_gate():
    return None


@task
def left(marker="graph-entry.log"):
    with Path(marker).open("a") as stream:
        stream.write("left\n")
    return 20


@task
def right(marker="graph-entry.log"):
    with Path(marker).open("a") as stream:
        stream.write("right\n")
    return 22


@task
def finish(left, right):
    return left + right


@graph_asset(key=AssetKey("demo", ["entry-controlled"]))
def product(gate, marker):
    first = left(marker)
    second = right(marker)
    gate >> [first, second]
    return finish(first, second)


with DAG("entry_control") as workflow:
    product(zz_gate(), "graph-entry.log")
