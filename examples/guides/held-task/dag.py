import time

from flow_sdk.local import task


@task
def extract():
    return 21


@task(inputs={"value": "extract"})
def load(value):
    time.sleep(10)  # stands in for a write to another system
    return value * 2


@task(inputs={"value": "load"})
def report(value):
    return value + 1


@task
def independent():
    return 7
