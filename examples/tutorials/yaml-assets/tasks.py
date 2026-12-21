import csv

from flow_sdk.local import AssetResult


def read_sales():
    with open("sales.csv", newline="", encoding="utf-8") as source:
        return [
            {"region": row["region"], "amount_cents": int(row["amount_cents"])}
            for row in csv.DictReader(source)
        ]


def publish_totals(sales):
    totals = {}
    for sale in sales:
        totals[sale["region"]] = totals.get(sale["region"], 0) + sale["amount_cents"]
    lines = "".join(f"{region},{cents}\n" for region, cents in sorted(totals.items()))
    outputs = {
        "sales:totals/by_region": ("region,amount_cents\n" + lines).encode(),
        "sales:totals/all": f"{sum(totals.values())}\n".encode(),
    }
    return AssetResult(outputs, checks={"has_regions": len(totals) > 0})


def snapshot():
    with open("sales.csv", "rb") as source:
        return source.read()
