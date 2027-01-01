from rflow.local import run, task

infer_inputs = True


@task
def read_orders():
    return [{"id": 1, "cents": 1250}, {"id": 2, "cents": 400}]


@task
def fee():
    return 50


@task(inputs={"orders": read_orders})
def total(orders, fee, currency="EUR"):
    cents = sum(order["cents"] for order in orders) - fee
    return f"{cents / 100:.2f} {currency}"


if __name__ == "__main__":
    report = run(__file__, db="orders.sqlite")
    print(report["tasks"]["total"]["value"])
