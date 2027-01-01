from rflow.local import task


@task
def summary():
    return "3 orders"
