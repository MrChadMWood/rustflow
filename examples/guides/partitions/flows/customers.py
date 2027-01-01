from rflow.local import asset, dynamic, partition_keys, task

ORDERS = {"acme": [1250, 990], "globex": [400]}

customer_total = asset("shop:customer_total", partitions=dynamic("customers"))


@task(assets=["shop:customer_total"])
def total():
    return {customer: sum(ORDERS.get(customer, [])) for customer in partition_keys(customer_total)}
