import time
from pathlib import Path

from rflow.local import task


@task
def load():
    # Stands in for a long write to the shared warehouse.
    Path("orders-loading").touch()
    while not Path("done").exists():
        time.sleep(0.1)
    return "orders loaded"
