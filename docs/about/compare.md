# Compare with other tools

This page shows the same small pipeline in four tools, so you can compare how
each is written and what each needs around it. It compares no speeds:
[Performance](../concepts/performance.md) has RustFlow's own measurements and
how to repeat them.

The pipeline reads `orders.csv`, then totals the paid orders; the
[Tutorial](../learn/tutorial/index.md) starts from the same idea. RustFlow's tests run the
RustFlow code on this page exactly as shown, including a continuation from the
database it leaves. The other three are display snippets; RustFlow's tests do
not run them, and this page does not say how to install or run those tools;
their own documentation does.

Checked on 20 December 2026 against Dagster 1.13.35, Prefect 3.9.8 and Apache
Airflow 3.4.1, using these public pages:
[Dagster CLI](https://dagster.io/docs/api/dagster/cli),
[Dagster execution API](https://dagster.io/docs/api/dagster/execution),
[Prefect caching](https://www.prefect.io/docs/v3/concepts/caching),
[Airflow DAGs](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html)
and [Airflow debugging](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/debug.html).

## The same pipeline

=== "RustFlow"

    ```python title="orders.py"
    from csv import DictReader

    from rflow.local import run, task


    @task
    def read_orders():
        with open("orders.csv", newline="", encoding="utf-8") as source:
            return list(DictReader(source))


    @task(inputs={"orders": "read_orders"})
    def paid_total(orders):
        return sum(int(o["amount_cents"]) for o in orders if o["status"] == "paid")


    if __name__ == "__main__":
        print(run(__file__, db="orders.sqlite")["tasks"]["paid_total"]["value"])
    ```

    ```sh
    python orders.py
    ```

    The script runs both tasks and prints the total. RustFlow plans the file
    without running its `__main__` block, and workers import it as `orders`,
    so the block runs only in your process. The rows `read_orders` returns
    are saved with the run in `orders.sqlite`. From the shell, `rflow run
    orders.py --db orders.sqlite` runs the same file, and if a run stops
    after `read_orders`, the same command continues it and finishes
    `paid_total` from the saved rows.

=== "Dagster"

    ```python title="orders.py"
    import csv

    import dagster as dg


    @dg.asset
    def orders() -> list[dict]:
        with open("orders.csv", newline="", encoding="utf-8") as source:
            return list(csv.DictReader(source))


    @dg.asset
    def paid_total(orders: list[dict]) -> int:
        return sum(int(o["amount_cents"]) for o in orders if o["status"] == "paid")


    defs = dg.Definitions(assets=[orders, paid_total])
    ```

    Dagster can materialize both assets in one process, without its web
    server. An I/O manager stores each asset's value. Re-executing a failed
    run from the failed step needs a persistent Dagster instance.

=== "Prefect"

    ```python title="orders.py"
    import csv

    from prefect import flow, task
    from prefect.cache_policies import INPUTS, TASK_SOURCE


    @task(cache_policy=TASK_SOURCE + INPUTS, persist_result=True)
    def read_orders():
        with open("orders.csv", newline="", encoding="utf-8") as source:
            return list(csv.DictReader(source))


    @task
    def paid_total(orders):
        return sum(int(o["amount_cents"]) for o in orders if o["status"] == "paid")


    @flow
    def orders_report():
        return paid_total(read_orders())


    if __name__ == "__main__":
        orders_report()
    ```

    The flow runs as a plain Python script. Result persistence and caching
    are off by default; this snippet turns them on for `read_orders`, with a
    cache key made from the task's source and arguments. A later run with the
    same key reuses the cached result. That is a cache, not a resume of the
    earlier run: a crashed run is not retried by default.

=== "Airflow"

    ```python title="dags/orders.py"
    import csv

    from airflow.sdk import dag, task


    @dag(schedule=None)
    def orders_report():
        @task
        def read_orders():
            with open("/data/orders.csv", newline="", encoding="utf-8") as source:
                return list(csv.DictReader(source))

        @task
        def paid_total(orders):
            return sum(int(o["amount_cents"]) for o in orders if o["status"] == "paid")

        paid_total(read_orders())


    orders_report()
    ```

    Airflow can test one DAG run without a scheduler, given an initialized
    metadata database. In production, a scheduler and workers run the DAG, and results pass
    between tasks through XCom in the metadata database. Clearing a failed task
    runs it again with the upstream results kept.

## How they differ

| | RustFlow | Dagster | Prefect | Airflow |
| --- | --- | --- | --- | --- |
| Unit you write | Task (function) | Asset or op | Task inside a flow | Task inside a DAG |
| What runs it locally | The Python script, or the `rflow` command, until the work stops | Its CLI in one process, or its development server with the web UI | The Python script, with a temporary local API if no server is configured | Its CLI with a metadata database, or a scheduler |
| Where state lives | SQLite file or PostgreSQL | Dagster instance storage | Prefect API database | Airflow metadata database |
| Continue after a crash | Repeat `rflow run` (or `rflow resume`); finished tasks are not run again unless you ask for a rerun | Re-execute from failure, with a persistent instance | Start a new run; tasks with a cached result reuse it | Clear and rerun failed tasks |
| Uncertain attempt | Held for an operator by default | Retried or failed by policy | Retried or failed by policy | Retried or failed by policy |
| Look at past runs | `rflow inspect` and a static catalog, no service | Web UI, CLI and Python API | Web UI, CLI and Python API | Web UI, CLI and REST API |

## Where the other tools are stronger

Today the other tools offer more in these areas:

- **Maturity.** Dagster, Prefect and Airflow have years of production use,
  stable releases and upgrade paths. RustFlow is an Alpha Preview.
- **Integrations.** Airflow's provider packages and Dagster's integration
  libraries connect to many warehouses, clouds and tools out of the box.
  RustFlow has none; you call your own libraries inside tasks.
- **A live web UI.** All three have an interactive UI for launching,
  watching and retrying runs, alongside their CLIs and APIs. RustFlow's
  catalog is a read-only static export.
- **Scheduling.** Airflow, Dagster and Prefect each run their own scheduler
  continuously. RustFlow's schedules need an outside timer, such as cron.
- **Dynamic workflows.** Prefect builds the graph as your Python code runs, so
  loops and branches can create tasks at run time. RustFlow plans the graph
  before anything runs; only declared fan-out adds tasks during a run, one
  per key that a task returns.
- **Platforms and hosting.** The others run on more operating systems and
  offer managed services. RustFlow runs on x86-64 and ARM64 Linux with glibc only.

## Where RustFlow differs

- **No service.** One command and a SQLite file are enough to run, stop and
  resume a pipeline.
- **Exact accepted results.** Each finished task's result is stored once and
  reused as is; resume and rerun do not recompute it.
- **Uncertain work is held.** When a runner disappears mid-task, RustFlow does
  not assume the task can safely run again.
- **Source-free inspection.** Run state can be read without importing your
  code, even after it changes.
