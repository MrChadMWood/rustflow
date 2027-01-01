from rflow.local import task


@task
def extract():
    return [{"id": 1, "amount": 12.5}, {"id": 2, "amount": 7.5}]


@task(inputs={"rows": "extract"}, requires=["gpu"])
def score(rows):
    return [row["amount"] * 2 for row in rows]


@task(inputs={"scores": "score"})
def report(scores):
    return sum(scores)
