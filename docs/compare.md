# Compare RustFlow with Dagster, Prefect and Airflow

This page shows the same small pipeline in four tools, so you can compare how
each is written and run. It makes no performance claims; measured comparisons
come after the first beta (see the [roadmap](roadmap.md)).

The pipeline is the one from the [first tutorial](tutorials/first-workflow.md):
read `orders.csv`, then total the paid orders. The RustFlow version is the
tested tutorial file. The other three are display snippets written for current
Dagster, Prefect 3 and Airflow 3 APIs; they are not run by RustFlow's tests, so
check each tool's documentation before relying on them.

## The same pipeline

=== "RustFlow"

    ```python title="orders.py"
    --8<-- "examples/tutorials/first-workflow/orders.py"
    ```

    ```sh
    mkdir -m 700 artifacts
    flow run orders.py --db orders.sqlite --artifact-root "$PWD/artifacts"
    ```

    The runner exits when the work is done or stops. If it stops after
    `read_orders`, `flow resume` finishes `paid_total` from the saved rows.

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

    ```sh
    dagster dev -f orders.py
    ```

    Materialize the assets from the web UI, or with
    `dagster asset materialize`. An I/O manager stores each asset's value;
    after a failure you can re-execute from the failed step.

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

    ```sh
    python orders.py
    ```

    The flow runs as a plain Python script. Running it again reuses the
    cached `read_orders` result when its source and inputs are unchanged.

=== "Airflow"

    ```python title="dags/orders.py"
    import csv

    import pendulum
    from airflow.sdk import dag, task


    @dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="UTC"), catchup=False)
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

    ```sh
    airflow dags test orders_report
    ```

    In production, a scheduler and workers run the DAG, and results pass
    between tasks through XCom in the metadata database. Clearing a failed task
    runs it again with the upstream results kept.

## How they differ

| | RustFlow | Dagster | Prefect | Airflow |
| --- | --- | --- | --- | --- |
| Unit you write | Task (function) | Asset or op | Task inside a flow | Task inside a DAG |
| What runs it locally | The `flow` command, until the work stops | `dagster dev` (web server and daemon) | The Python script, with a temporary local API if no server is configured | `airflow dags test`, or a scheduler |
| Where state lives | SQLite file or PostgreSQL | Dagster instance storage | Prefect API database | Airflow metadata database |
| Continue after a crash | `flow resume`; finished tasks never rerun | Re-execute from failure | Run again; cached tasks are skipped | Clear and rerun failed tasks |
| Uncertain attempt | Held for an operator by default | Retried or failed by policy | Retried or failed by policy | Retried or failed by policy |
| Look at past runs | `flow inspect` and a static catalog, no service | Web UI | Web UI | Web UI |

## Where the other tools are stronger

Today the other tools offer more in these areas:

- **Maturity.** Dagster, Prefect and Airflow have years of production use,
  stable releases and upgrade paths. RustFlow is an Alpha Preview.
- **Integrations.** Airflow's provider packages and Dagster's integration
  libraries connect to many warehouses, clouds and tools out of the box.
  RustFlow has none; you call your own libraries inside tasks.
- **A live web UI.** All three have an interactive UI for launching,
  watching and retrying runs. RustFlow's catalog is a read-only static export.
- **Scheduling.** Airflow and Dagster run their own scheduler and sensors
  continuously. RustFlow's schedules need an outside timer, such as cron.
- **Dynamic workflows.** Prefect builds the graph as your Python code runs, so
  loops and branches can create tasks at run time. RustFlow plans a static DAG
  before anything runs.
- **Platforms and hosting.** The others run on more operating systems and
  offer managed services. RustFlow runs on x86-64 Linux only.

## Where RustFlow differs

- **No service.** One command and a SQLite file are enough to run, stop and
  resume a pipeline.
- **Exact accepted results.** Each finished task's result is stored once and
  reused as is; resume and rerun do not recompute it.
- **Uncertain work is held.** When a runner disappears mid-task, RustFlow does
  not assume the task can safely run again.
- **Source-free inspection.** Run state can be read without importing your
  code, even after it changes.
