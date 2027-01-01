import dataclasses
import datetime
from decimal import Decimal

from rflow.local import task


@dataclasses.dataclass(frozen=True)
class Order:
    order_id: int
    placed: datetime.date
    amount: Decimal


@task
def read_orders():
    return [Order(1, datetime.date(2026, 12, 1), Decimal("12.50")),
            Order(2, datetime.date(2026, 12, 2), Decimal("4.00"))]


@task(inputs={"orders": "read_orders"}, outputs={"summary": "json", "ids": "json"})
def summarize(orders):
    assert type(orders[0]) is Order and isinstance(orders[0].amount, Decimal)
    return {"summary": {"count": len(orders), "total": str(sum(o.amount for o in orders))},
            "ids": [o.order_id for o in orders]}


@task(inputs={"summary": {"task": "summarize", "output": "summary"}})
def report(summary):
    return f"{summary['count']} orders, {summary['total']} EUR"
