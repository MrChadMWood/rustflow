"""Visible independent task groups, not opaque executable group nodes."""
from flow_sdk import DAG, TaskGroup, task


@task
def produce():
    return 7


@task
def consume(value):
    return value + 1


with DAG('grouped_example') as workflow:
    with TaskGroup('left'):
        consume(produce())
    with TaskGroup('right'):
        consume(produce())
