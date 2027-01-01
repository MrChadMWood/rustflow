from pathlib import Path

from rflow.local import run_context, task


@task
def extract():
    day = run_context().scheduled_at[:10]
    if Path(f"broken-{day}").exists():
        raise ConnectionError(f"the export for {day} is incomplete")
    return {"day": day, "cents": 1250}


@task(inputs={"orders": "extract"}, order=True)
def post(orders):
    with open("ledger.txt", "a") as ledger:
        ledger.write(f"{orders['day']} {orders['cents']}\n")
    return orders["day"]
