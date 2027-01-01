from csv import DictReader

from rflow.local import task


@task
def read_orders():
    with open("orders.csv", newline="", encoding="utf-8") as source:
        return list(DictReader(source))


@task(inputs={"orders": "read_orders"})
def paid_total(orders):
    return sum(int(o["amount_cents"]) for o in orders if o["status"] == "paid")


@task(inputs={"total": "paid_total"})
def report(total):
    with open("report.txt", "w", encoding="utf-8") as out:
        out.write(f"Paid orders: {total / 100:.2f}\n")
    return "report.txt"
