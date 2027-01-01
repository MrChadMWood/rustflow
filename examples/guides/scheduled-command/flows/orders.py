from rflow.local import task


@task
def extract():
    return [{"id": 1, "amount": 12.5}, {"id": 2, "amount": 7.5}]


@task(inputs={"rows": "extract"})
def load(rows):
    return sum(row["amount"] for row in rows)
