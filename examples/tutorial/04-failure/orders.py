import dataclasses
import datetime
from csv import DictReader

from rflow.local import task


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


@task(inputs={"orders": "read_orders"})
def paid_total(orders):
    return sum(o.amount_cents for o in orders if o.paid)


@task(inputs={"orders": "read_orders"})
def busiest_day(orders):
    days = [o.day for o in orders]
    return max(set(days), key=days.count)


@task(inputs={"total": "paid_total", "day": "busiest_day"})
def report(total, day):
    with open("out/report.txt", "w", encoding="utf-8") as out:
        out.write(f"Paid orders: {total / 100:.2f}\n")
        out.write(f"Busiest day: {day:%A %d %B %Y}\n")
    return "out/report.txt"
