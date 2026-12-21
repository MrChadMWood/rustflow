from flow_sdk.local import task


@task
def load():
    return False


@task(after=["load"], trigger_rule="on_success")
def notify_loaded():
    print("Load succeeded")


@task(after=["load"], trigger_rule="on_failure")
def notify_failed():
    print("Load failed")
