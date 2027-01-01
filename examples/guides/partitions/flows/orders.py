from rflow.local import EMPTY, asset, daily, partition_keys, partition_window, task

ORDERS = {"2026-12-01": [1250, 400], "2026-12-02": [990]}

daily_total = asset("shop:daily_total", partitions=daily(), start="2026-12-01")


@task(assets=["shop:daily_total"])
def total():
    result = {}
    for day in partition_keys(daily_total):
        start, end = partition_window(daily_total, day)
        amounts = ORDERS.get(start.date().isoformat())
        result[day] = sum(amounts) if amounts else EMPTY
    return result
