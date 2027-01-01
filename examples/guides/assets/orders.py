from rflow.local import AssetResult, asset, task

asset("shop:orders", description="Every order, one row each.", owners=["sales-data"])
totals = asset("shop:totals", description="Paid amount per region, in cents.")


@task
def read_orders():
    return [{"id": 1, "region": "eu", "cents": 1250}, {"id": 2, "region": "us", "cents": 400}]


@task(inputs={"orders": "read_orders"}, assets=["shop:orders", "shop:totals"])
def load(orders):
    by_region = {}
    for order in orders:
        by_region[order["region"]] = by_region.get(order["region"], 0) + order["cents"]
    return AssetResult({"shop:orders": orders, "shop:totals": by_region})


@task(assets=["shop:eu", "shop:us"], subsettable=True)
def regions(requested_assets, totals=totals.data()):
    return {key: totals[key.removeprefix("shop:")] for key in requested_assets}
