import sqlite3
from contextlib import closing

from rflow.local import resource, task


@resource
def warehouse(*, path: str = "warehouse.sqlite"):
    return closing(sqlite3.connect(path))


@task
def read_orders():
    return [(1, 1250), (2, 400)]


@task(inputs={"orders": "read_orders"}, resources={"db": "warehouse"})
def load(orders, db):
    db.execute("CREATE TABLE IF NOT EXISTS orders (id INTEGER PRIMARY KEY, cents INTEGER)")
    db.executemany("INSERT OR REPLACE INTO orders VALUES (?, ?)", orders)
    db.commit()
    return db.execute("SELECT count(*) FROM orders").fetchone()[0]
