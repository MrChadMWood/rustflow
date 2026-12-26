from pathlib import Path

from rflow.local import task


@task
def A():
    return 1


@task(inputs={"v": "A"})
def B(v):
    if not Path("fixed").exists():
        raise ValueError("broken")
    return v + 1


@task(inputs={"v": "B"})
def C(v):
    return v + 1


@task
def D():
    return 4
