"""One scheduler: entry CONTROL, shared outputs, local VIEW and exact metadata."""

from pathlib import Path
from flow_sdk import (
    AssetKey,
    DAG,
    Output,
    asset,
    graph_multi_asset,
    registered_asset,
    task,
    view_asset,
)


@task(outputs={})
def gate():
    return None


@task
def seed():
    return 21


@task(outputs={"score": Output(), "audit": Output()})
def finish(value):
    with Path("joined-effects.log").open("a") as stream:
        stream.write("finish\n")
    return {"score": value * 2, "audit": value + 100}


@graph_multi_asset(
    assets={
        "value": AssetKey("demo", ["value"]),
        "audit": AssetKey("demo", ["audit"]),
    }
)
def product(ready):
    first = seed()
    ready >> first
    outputs = finish(first)
    return {"value": outputs["score"], "audit": outputs["audit"]}


pin = registered_asset(
    key=AssetKey("demo", ["pin"]),
    target_binding_id="__EXTERNAL_BINDING__",
    target_key=AssetKey("demo", ["outside"]),
)
catalog = view_asset(
    key=AssetKey("demo", ["catalog"]),
    inputs=[AssetKey("demo", ["value"]), pin],
    expression="opaque joined declaration",
)


@asset(key=AssetKey("demo", ["report"]), inputs={"catalog": catalog})
def report(catalog):
    assert catalog["reference_strength"] == "OPAQUE_VIEW_NOT_EVALUATED"
    return len(catalog["input_keys"])


with DAG("joined") as workflow:
    product(gate())
    report(catalog)
