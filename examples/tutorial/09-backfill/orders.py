import dataclasses
import datetime
from csv import DictReader

from rflow.local import asset, daily, partition_keys, task

daily_total = asset(
    "orders:daily_total",
    partitions=daily(),
    start="2026-12-01",
    description="Amount of the paid orders of one day, in cents.",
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


@task(inputs={"orders": "read_orders"}, assets=["orders:daily_total"])
def paid_total(orders):
    return {
        day: sum(o.amount_cents for o in orders if o.paid and o.day.isoformat() == day)
        for day in partition_keys(daily_total)
    }


@task
def report(totals=daily_total.data()):
    for day, total in totals.items():
        with open(f"out/report-{day}.txt", "w", encoding="utf-8") as out:
            out.write(f"Paid orders on {day}: {total / 100:.2f}\n")
