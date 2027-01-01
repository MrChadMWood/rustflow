import dataclasses
import datetime
from csv import DictReader

from rflow.local import AssetResult, asset, task

total_asset = asset(
    "orders:paid_total",
    description="Amount of all paid orders, in cents.",
    owners=["sales-data"],
)


@dataclasses.dataclass(frozen=True)
class Order:
    order_id: int
    day: datetime.date
    paid: bool
    amount_cents: int


@task
def read_orders():
    with open("orders.csv", newline="", encoding="utf-8") as source:
        return [
            Order(int(row["order_id"]), datetime.date.fromisoformat(row["day"]),
                  row["status"] == "paid", int(row["amount_cents"]))
            for row in DictReader(source)
        ]


@task(
    inputs={"orders": "read_orders"},
    assets=["orders:paid_total"],
    checks={"not_negative": "orders:paid_total"},
)
def paid_total(orders):
    total = sum(o.amount_cents for o in orders if o.paid)
    return AssetResult({"orders:paid_total": total}, checks={"not_negative": total >= 0})


@task
def report(total=total_asset.data()):
    with open("out/report.txt", "w", encoding="utf-8") as out:
        out.write(f"Paid orders: {total / 100:.2f}\n")
    return "out/report.txt"
