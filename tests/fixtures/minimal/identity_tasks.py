"""Deliberately supplied LF-T013 tasks; construction must not execute bodies."""
from flow_sdk import task


@task
def a_seed(value=1):
    return value


@task
def b_extra():
    return 2


@task
def c_finish(x, y):
    return x + y
