import time

from rflow.local import task


@task
def extract():
    return 42


@task(inputs={"rows": "extract"},
      once={"asset": "warehouse:orders", "partition": "2026-12-20"})
def load(rows):
    # Stands in for a write to another system that must not happen twice.
    with open("warehouse.log", "a", encoding="utf-8") as log:
        log.write(f"loaded {rows} rows for 2026-12-20\n")
    time.sleep(12)  # the warehouse takes a while to answer
    return rows
