from rflow.local import task


@task
def load():
    return "invoices loaded"
