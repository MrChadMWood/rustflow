from pathlib import Path

from flow_sdk.local import RetryTask, task


@task
def flag():
    return False


@task(inputs={"flag": "flag"}, retry={"delay_ms": 5000})
def finish(flag):
    if not Path("ready").exists():
        raise RetryTask()
    if flag is not False:
        raise AssertionError("wrong input")
    return 42
