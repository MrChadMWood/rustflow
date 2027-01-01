from pathlib import Path

from rflow.local import run_context, task


@task
def extract():
    # A backfill member's key: here, the region whose orders to load.
    region = run_context().key
    return Path(f"orders-{region}.csv").read_text(encoding="utf-8").split()


@task(inputs={"amounts": "extract"})
def load(amounts):
    return sum(int(amount) for amount in amounts)
