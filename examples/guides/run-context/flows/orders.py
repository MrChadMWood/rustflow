from rflow.local import run_context, task


@task
def export():
    context = run_context()
    day = context.params["day"] if context.params else "today"
    with open(f"orders-{day}.csv", "w", encoding="utf-8") as out:
        out.write("order,amount\n1,12.50\n")
    return {"run": context.run, "flow": context.flow, "attempt": context.attempt, "day": day}
