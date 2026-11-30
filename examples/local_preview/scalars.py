"""The local preview: ordinary False and None feed another task."""

from flow_sdk.local import task


@task
def disabled():
    return False


@task
def empty():
    return None


@task(inputs={"flag": "disabled", "item": "empty"})
def total(flag, item):
    if flag is not False or item is not None:
        raise ValueError("expected exact upstream scalar types")
    return 42
