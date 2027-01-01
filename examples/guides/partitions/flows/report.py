from rflow.local import asset, daily, monthly, partition_keys, task

daily_total = asset("shop:daily_total", partitions=daily(), start="2026-12-01")
monthly_total = asset("shop:monthly_total", partitions=monthly(), start="2026-12")


@task(assets=["shop:monthly_total"])
def month(days=daily_total.data(missing="allow")):
    result = {}
    for key in partition_keys(monthly_total):
        inside = days.within(key)
        result[key] = {"total": sum(inside.values()), "days": len(inside),
                       "empty": len(days.empty), "missing": len(days.missing)}
    return result
