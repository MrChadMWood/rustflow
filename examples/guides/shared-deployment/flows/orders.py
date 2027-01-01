from rflow.local import run_context, task


@task
def extract():
    params = run_context().params or {}
    day = params.get("day", "today")
    return [{"id": 1, "amount": 12.5, "day": day}, {"id": 2, "amount": 7.5, "day": day}]


@task(inputs={"rows": "extract"})
def load(rows):
    return {"day": rows[0]["day"], "total": sum(row["amount"] for row in rows)}
