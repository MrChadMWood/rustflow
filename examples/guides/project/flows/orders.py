from rflow.local import task


@task
def extract():
    return [1250, 830, 4100]


@task(inputs={"amounts": "extract"}, retry={"delay_ms": 1000, "max_retries": 2})
def load(amounts):
    return sum(amounts)
