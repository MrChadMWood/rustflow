from rflow.local import task


@task
def extract():
    return [1250, 830, 4100]


@task(inputs={"amounts": "extract"})
def load(amounts):
    return sum(amounts)
