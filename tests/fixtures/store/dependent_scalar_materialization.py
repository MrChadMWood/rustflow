import os

from flow_sdk.local import task


@task
def raw():
    return False


@task(inputs={"record": "raw"})
def prepare(record):
    assert record is False
    return 31


@task(inputs={"amount": "prepare"}, assets=["sales:totals"])
def totals(amount):
    assert type(amount) is int and amount == 31
    return b"total=31"
