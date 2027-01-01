import time

from rflow.local import task

# Every attempt of every task may run for at most five seconds.
budgets = {"task_ms": 5_000, "exchange_ms": 10_000, "staging_ms": 1_000}


@task
def extract():
    return [1250, 830, 4100]


@task(inputs={"amounts": "extract"})
def total(amounts):
    return sum(amounts)


@task(inputs={"amounts": "extract"})
def slow_export(amounts):
    time.sleep(60)  # stands in for a call that hangs
    return len(amounts)


# 1 January 2026, 00:00 UTC: the report for 2025 was due by then.
@task(inputs={"value": "total"}, deadline_at_ms=1_767_225_600_000)
def yearly_report(value):
    return f"2025 total: {value}"
