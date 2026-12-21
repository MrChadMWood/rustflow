from csv import DictReader

from flow_sdk.local import task


@task(output_codec="json")
def read_orders():
    with open("orders.csv", newline="", encoding="utf-8") as source:
        return list(DictReader(source))


@task(inputs={"orders": "read_orders"})
def paid_total(orders):
    return sum(int(order["amount_cents"]) for order in orders if order["status"] == "paid")
