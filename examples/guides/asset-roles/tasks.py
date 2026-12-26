from typing import Annotated

from rflow.local import AssetView, Uses


def count_keys(source: Annotated[AssetView, Uses(match="key")]) -> int:
    return len(source.columns("key"))


def report(customer_count, product_count):
    return customer_count + product_count
