from pathlib import Path

from rflow.local import run_context, task


@task
def total():
    name = run_context().params["file"]
    amounts = Path("inbox", name).read_text(encoding="utf-8").split()
    return sum(int(amount) for amount in amounts)
