from flow_sdk.local import task


@task
def extract():
    return 21


@task(inputs={"value": "extract"})
def double(value):
    return value * 2


@task
def unrelated():
    return 3
