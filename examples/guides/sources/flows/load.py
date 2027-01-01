import json
from pathlib import Path

from rflow.local import asset, task

WAREHOUSE = Path("warehouse.jsonl")
landed = asset("raw:orders")


@task
def apply(batches=landed.unconsumed(versions="all")):
    if Path("warehouse-offline").exists():
        raise ConnectionError("the warehouse is offline")
    with WAREHOUSE.open("a") as warehouse:
        for batch in batches:
            for row in batch.value:
                warehouse.write(json.dumps({**row, "operation": batches.operation_id}) + "\n")
    return sum(len(batch.value) for batch in batches)
