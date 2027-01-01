from rflow.local import run_context, task


@task
def extract():
    params = run_context().params or {}
    if params.get("day") == "2026-12-25":
        raise ValueError("no export for 2026-12-25")
    return [{"id": 1, "amount": 12.5}, {"id": 2, "amount": 7.5}]


@task(inputs={"rows": "extract"})
def load(rows):
    return sum(row["amount"] for row in rows)
