"""A construction-only graph exposes an explicit, existing optional operation."""

from flow_sdk import AssetKey, graph_asset, provider_operation


@graph_asset(
    key=AssetKey("demo", ["provider-metrics"]),
    graph_id="observe",
    scope={
        "name": ["local"],
        "account_scope": "account-a",
        "resource_scope": "objects.orders",
    },
)
def observe():
    return provider_operation(
        "rustflow.http-version.v1",
        "read_version",
        resource="orders_connection",
        task_id="driver",
    )["metrics"]
