---
hide:
  - navigation
---

# RustFlow

**Bring your own schedule and compute. RustFlow orchestrates the work inside
it.**

RustFlow is a workflow orchestrator for Python data pipelines. You write
plain functions, and RustFlow runs them in order, stores every result,
finishes what was interrupted and never repeats work that is already done.
It is a Python package with a native engine inside. There is no scheduler
daemon, web server or cluster to operate.

!!! note "Alpha Preview"

    RustFlow is an Alpha Preview for evaluation, on Linux. Interfaces and
    stored formats can still change. [Feature status](reference/feature-status.md)
    lists what is available today.

## A flow in one file

```python title="orders.py"
--8<-- "examples/home/orders.py"
```

```sh
rflow run orders.py --db run.sqlite
```

```json title="Output"
{
  "state": "succeeded",
  "tasks": {
    "extract": {"state": "succeeded", "value": [1250, 2750, 4000]},
    "total": {"state": "succeeded", "value": 8000},
    "report": {"state": "succeeded"}
  }
}
```

Three functions, one command, one SQLite file. The [Tutorial](learn/tutorial/index.md)
grows this into a scheduled project on PostgreSQL in eleven short steps.

## What RustFlow is good at

<div class="grid cards" markdown>

-   **Nothing to keep running**

    ---

    Cron, CI or a cloud scheduler runs one command. It starts what is due,
    finishes what is unfinished, and exits. State lives in a SQLite file or
    one PostgreSQL schema.

-   **Finished work stays finished**

    ---

    Every result is stored when its task ends. A stopped run continues from
    there, and a rerun takes the results it does not need to recompute.

-   **It does not guess about side effects**

    ---

    When a machine dies mid-task, RustFlow holds the task and asks you,
    instead of running it twice. You record the decision, with your name.

-   **Changes are reviewed, then applied**

    ---

    Flows, schedules and limits live in one project file. `rflow project
    plan` shows what would change on a target, and nothing else reaches it.

-   **Data is first-class**

    ---

    Name the assets your tasks produce, split them by day or key, check
    them, and backfill any range. RustFlow records which run made which
    partition.

-   **One engine from laptop to fleet**

    ---

    The same project and commands run on a local file and on PostgreSQL with
    many workers. Nothing is rewritten on the way.

</div>

[What RustFlow guarantees](concepts/guarantees.md) states each of these
precisely. [Performance](concepts/performance.md) has measured numbers.

## What it does not do

RustFlow is deliberately small, and it is young. It has no hosted service
and no always-on scheduler, no library of ready-made connectors, and no
Windows or macOS build, and you currently build the package from source.
[Trade-offs and when not to use RustFlow](concepts/trade-offs.md) is the
full list.

## Where to start

| If you want to | Read |
| --- | --- |
| Decide whether it fits | [Why RustFlow](learn/why.md) |
| Get it running | [Install](learn/install.md) |
| Learn it step by step | [Tutorial](learn/tutorial/index.md) |
| See a complete pipeline | [Download World Bank data and write a CSV](learn/examples/world-bank-etl.md) |
| Do one specific thing | [Write Python tasks](guides/author/tasks.md) and the other guides |
| Understand how it works | [Concepts](concepts/index.md) |
| Look something up | [Command-line reference](reference/cli/index.md), [Python SDK](reference/python-sdk.md), [Glossary](reference/glossary.md) |
| See it next to other tools | [Compare with other tools](about/compare.md) |
