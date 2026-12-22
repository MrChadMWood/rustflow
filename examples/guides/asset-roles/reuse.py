from typing import Annotated

from flow_sdk.local import AssetView, Uses, asset, task

customers = asset("crm:customers", roles={"key": "customer_id"})
products = asset("erp:products", roles={"key": ["sku", "region"]})


@task(retry={"delay_ms": 1000})
def count_keys(source: Annotated[AssetView, Uses(match="key")]) -> int:
    return len(source.columns("key"))


customer_keys = count_keys.bind(source=customers)
product_keys = count_keys.bind(source=products)


@task
def report(customer_count: int = customer_keys.output, product_count: int = product_keys.output) -> int:
    return customer_count + product_count
