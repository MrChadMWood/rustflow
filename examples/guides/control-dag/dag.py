from flow_sdk.local import task


@task
def seed():
    return 41


@task(after=["seed"])
def check_ready():
    return False


@task(inputs={"value": "seed"})
def add_one(value):
    return value + 1


@task(after=["check_ready"], inputs={"param": "add_one"})
def finish(param):
    return param


@task
def independent():
    return None
