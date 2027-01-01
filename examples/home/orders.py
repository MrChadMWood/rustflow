from rflow.local import task


@task
def extract():
    return [1250, 2750, 4000]


@task(inputs={"amounts": "extract"})
def total(amounts):
    return sum(amounts)


@task(inputs={"cents": "total"})
def report(cents):
    print(f"Paid orders: {cents / 100:.2f}")
