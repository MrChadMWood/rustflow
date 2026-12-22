from csv import DictReader

from flow_sdk.local import run, task


@task
def read_orders():
    with open("orders.csv", newline="", encoding="utf-8") as source:
        return list(DictReader(source))


@task(inputs={"orders": "read_orders"})
def paid_total(orders):
    return sum(int(o["amount_cents"]) for o in orders if o["status"] == "paid")


if __name__ == "__main__":
    print(run(__file__, db="orders.sqlite")["tasks"]["paid_total"]["value"])
