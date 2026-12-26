from pathlib import Path

from rflow.local import task


@task
def ordinary():
    Path("ordinary.effect").touch()


@task(protected=True)
def protected():
    Path("protected.effect").touch()
