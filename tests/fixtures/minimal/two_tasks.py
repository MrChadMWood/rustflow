from pathlib import Path
from flow_sdk import DAG, task


@task
def produce():
    Path(TASK_MARKER).write_text('producer ran')
    return 7


@task
def consume(value):
    Path(TASK_MARKER).write_text('consumer ran')
    return value + 1


with DAG('minimal') as workflow:
    first = produce()
    second = consume(first)
