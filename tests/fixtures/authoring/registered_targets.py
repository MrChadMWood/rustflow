"""Exact metadata pins do not execute historical or same-key current producers."""

from pathlib import Path
from flow_sdk import AssetKey, asset, registered_asset, virtual_asset, view_asset

outside = registered_asset(
    key=AssetKey("demo", ["outside-pin"]),
    target_binding_id="__EXTERNAL_BINDING__",
    target_key=AssetKey("demo", ["outside"]),
)
historic = registered_asset(
    key=AssetKey("demo", ["historic-pin"]),
    target_binding_id="__MANAGED_BINDING__",
    target_key=AssetKey("demo", ["historic"]),
)
catalog = view_asset(
    key=AssetKey("demo", ["catalog"]),
    inputs=[outside, historic],
    expression="opaque, not a fetch or evaluator",
)
friendly = virtual_asset(key=AssetKey("demo", ["friendly"]), target=catalog)


@asset(key=AssetKey("demo", ["historic"]))
def current_producer():
    Path("forbidden-current").write_text("executed")
    return 99


@asset(
    key=AssetKey("demo", ["report"]), inputs={"catalog": friendly, "metadata": historic}
)
def report(catalog, metadata):
    assert catalog["reference_strength"] == "OPAQUE_VIEW_NOT_EVALUATED"
    assert metadata["reference_strength"] == "EXACT_BINDING_METADATA_REFERENCE"
    assert metadata["physical_availability"] == "NOT_EVALUATED"
    return len(catalog["input_keys"])
