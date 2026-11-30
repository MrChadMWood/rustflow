from pathlib import Path

from flow_sdk.local import task


@task
def ordinary():
    Path("ordinary.effect").touch()


@task(protected=True)
def protected():
    Path("protected.effect").touch()
