from rflow.local import task


@task(output_codec={"id": "json", "max_bytes": 65536})
def customers():
    return [{"key": "acme", "inputs": {"name": "Acme", "orders": 3}},
            {"key": "globex", "inputs": {"name": "Globex", "orders": 5}}]


def invoice(name, *, orders):
    with open(f"invoice-{name}.txt", "w", encoding="utf-8") as out:
        out.write(f"{name}: {orders} orders\n")
    return orders
