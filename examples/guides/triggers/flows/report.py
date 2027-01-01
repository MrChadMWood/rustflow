from rflow.local import run_context, task


@task
def summary():
    # Why this run exists: the trigger and the upstream run it answers.
    context = run_context()
    return f"{context.kind} run {context.run}"
