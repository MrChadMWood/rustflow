from pathlib import Path

from rflow.local import task


@task
def load():
    if Path("broken").exists():
        raise ValueError("the warehouse refused the load")
    return 2


@task(after=["load"], trigger_rule="on_success")
def announce():
    Path("notice.txt").write_text("orders loaded\n")


@task(after=["load"], trigger_rule="on_failure")
def alert():
    Path("alert.txt").write_text("orders load failed\n")
