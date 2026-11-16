"""Inspectable native tasks composed through closed group handles."""
from flow_sdk import DAG, TaskGroup, task


@task
def step():
    return 7


with DAG("group_control") as workflow:
    start = step()
    with TaskGroup("extract") as extract:
        with TaskGroup("nested"):
            extracted = step()
    with TaskGroup("transform") as transform:
        transformed = step()
    finish = step()
    start >> extract >> transform >> finish
