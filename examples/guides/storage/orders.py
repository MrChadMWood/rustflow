from rflow.local import task


@task
def export():
    return "order,amount\n" + "".join(f"{n},{n % 97}.00\n" for n in range(2000))


@task(inputs={"csv": "export"})
def count(csv):
    return len(csv.splitlines()) - 1
