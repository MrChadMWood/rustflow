"""Four individually visible tasks; right-shift sequences add only control edges."""
from flow_sdk import DAG, task


@task
def step():
    return None


with DAG('control_diamond') as workflow:
    first = step()
    left = step()
    right = step()
    last = step()

first >> [left, right] >> last
