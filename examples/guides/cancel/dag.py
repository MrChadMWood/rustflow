import time

from flow_sdk.local import task


@task
def extract():
    time.sleep(5)
    return 1


@task(inputs={"value": "extract"})
def transform(value):
    return value + 1


@task(inputs={"value": "transform"})
def load(value):
    return value
