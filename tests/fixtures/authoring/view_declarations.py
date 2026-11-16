"""Terminal-only discovery through aliases and a nonmaterialized VIEW."""

from pathlib import Path
from flow_sdk import (
    AssetKey,
    AssetRef,
    asset,
    graph_asset,
    task,
    virtual_asset,
    view_asset,
)


@task(outputs={})
def gate():
    with Path("view-effects.log").open("a") as stream:
        stream.write("gate\n")


@task
def raw():
    with Path("view-effects.log").open("a") as stream:
        stream.write("raw\n")
    return 42


@graph_asset(key=AssetKey("demo", ["upstream"]))
def upstream():
    ready = gate()
    value = raw()
    ready >> value
    return value


first = virtual_asset(
    key=AssetKey("demo", ["first"]), target=AssetRef(upstream, "result")
)
second = virtual_asset(
    key=AssetKey("demo", ["second"]), target=AssetRef(upstream, "result")
)
catalog = view_asset(
    key=AssetKey("demo", ["catalog"]),
    inputs=[second, first],
    expression="__import__('pathlib').Path('view-canary').write_text('evaluated')  λ\n",
)
friendly = virtual_asset(key=AssetKey("demo", ["friendly"]), target=catalog)


@asset(key=AssetKey("demo", ["report"]), inputs={"catalog": friendly})
def report(catalog):
    assert catalog["reference_strength"] == "OPAQUE_VIEW_NOT_EVALUATED"
    assert catalog["resolution_authority"] == "DECLARATION_ONLY"
    with Path("view-effects.log").open("a") as stream:
        stream.write("report\n")
    return len(catalog["input_keys"])
