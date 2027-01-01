from pathlib import Path

from rflow.local import AssetResult, task


@task(assets=["shop:orders"], checks={
    "has_rows": "shop:orders",
    "positive": {"asset": "shop:orders", "severity": "error"},
    "ids_unique": {"asset": "shop:orders", "severity": "warn"},
})
def load():
    orders = [{"id": 1, "cents": 1250}, {"id": 2, "cents": 400}]
    if Path("refund.txt").exists():
        orders.append({"id": 3, "cents": -400})
    ids = [order["id"] for order in orders]
    return AssetResult({"shop:orders": orders}, checks={
        "has_rows": bool(orders),
        "positive": all(order["cents"] > 0 for order in orders),
        "ids_unique": len(ids) == len(set(ids)),
    })


@task(after=["load"], gate={"asset": "shop:orders", "is": "checked", "otherwise": "skip"})
def publish():
    return "published"
