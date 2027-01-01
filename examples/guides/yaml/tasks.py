from pathlib import Path


def read_orders():
    return [{"id": 1, "cents": 1250}, {"id": 2, "cents": 400}]


def total(orders):
    return sum(order["cents"] for order in orders)


def publish():
    Path("published.txt").write_text("orders published\n", encoding="utf-8")
