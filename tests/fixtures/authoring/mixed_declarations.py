"""Mixed authored meanings; only ordinary tasks physically execute."""

from pathlib import Path

from flow_sdk import AssetKey, AssetRef, DAG, asset, external_asset, task, virtual_asset

outside = external_asset(
    key=AssetKey("demo", ["outside"]),
    reference={
        "namespace": "python-sdk",
        "account_scope": "local",
        "resource_scope": "local",
        "locator": "external.txt",
        "read_binding": "LOCATION_ONLY",
        "version_id": None,
        "native_result_id": None,
        "schema_id": None,
        "observed_at_ms": "100",
        "expires_at_ms": None,
        "integrity_digest": None,
        "observation_ids": [],
        "read_contract_id": None,
    },
)
source = virtual_asset(key=AssetKey("demo", ["source"]), target=outside)


@task(outputs={})
def begin():
    with Path("mixed.log").open("a") as stream:
        stream.write("begin\n")


@asset(key=AssetKey("demo", ["managed"]))
def produce(source):
    assert source["resolution_authority"] == "DECLARATION_ONLY"
    assert source["reference_strength"] == "MUTABLE_LOCATION_ONLY"
    with Path("mixed.log").open("a") as stream:
        stream.write("read\n")
    return int(Path(source["reference"]["locator"]).read_text()) * 2


public = virtual_asset(
    key=AssetKey("demo", ["public"]), target=AssetRef(produce, "result")
)


@task(outputs={})
def notify(value):
    with Path("mixed.log").open("a") as stream:
        stream.write(f"notify:{value}\n")


with DAG("mixed", declarations=[outside, source, public]) as workflow:
    gate = begin()
    output = produce(source)
    gate >> output
    output >> notify(public)
