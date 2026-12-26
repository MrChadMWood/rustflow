# Why RustFlow

## The problem

A data job often starts as one script: download something, clean it, write a
report. Then it grows steps. When step four fails, you rerun the whole script,
and steps one to three repeat work that already finished: another API call,
another slow query, another download that might return different data.

Orchestrators solve this, but most of them bundle three things: a scheduler
that decides when work starts, long-running servers where it executes, and the
orchestration that decides what runs next. You operate all three before the
first task runs, even when something else already starts the work and provides
the machine, such as cron, a CI schedule, or a cloud scheduler that starts a
serverless or batch job.

## What RustFlow does

RustFlow is only the orchestration. It starts inside the compute your scheduler
provides, runs your Python functions as tasks, keeps each accepted result in a
database, and exits. Your scheduler repeats one command: when a run stopped,
for any reason, the next `rflow run` continues it from where it stopped, and
otherwise it starts a new run. Finished tasks are not run again; their saved
results are passed to the tasks that still need them.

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

The script runs both tasks and prints the total. If a run stops after
`read_orders`, running the script again (or `rflow run orders.py --db
orders.sqlite`) finishes the report from the rows already saved, even if
`orders.csv` is gone by then. The
[first tutorial](../tutorials/first-workflow.md) walks through it.

What sets RustFlow apart:

- **Scheduling and compute stay yours.** Any scheduler can start a run, on
  any machine that can run the `rflow` command or a Python script. The run reads
  the stored state, does the work that is due or unfinished, and exits; nothing
  keeps running between runs.
- **Finished results are kept exactly.** Each task's accepted result is stored
  once, with its identity. Resume, rerun and downstream tasks read that result;
  they do not recompute it.
- **An uncertain attempt is held, not repeated.** If a runner disappears while a
  task was running, RustFlow cannot know whether the task's side effects
  happened. By default it holds that task for you to decide, instead of running
  it again. Independent tasks keep going. You can mark a task as safe to repeat.
- **You can inspect state without your code.** `rflow inspect` reads the database
  without importing your workflow or decoding saved values, so you can look at a
  run after the source has changed or moved.
- **The same engine runs on SQLite and PostgreSQL.** Start with a local file;
  move to a PostgreSQL deployment when several machines should share the work.

## Who it suits

- Data jobs that have outgrown a single script, run on one machine or inside
  short-lived serverless or batch compute that a scheduler you already use
  starts.
- Pipelines that call slow or rate-limited services, where repeating a finished
  step costs time or money.
- Teams that want to review run state and history from plain files and a
  static catalog, without operating a web service.

## When not to use it yet

RustFlow is an Alpha Preview. Choose an established orchestrator instead if you
need any of these today:

- **A supported release.** Interfaces and stored formats can still change
  between Alpha Preview builds, and there is no upgrade path between them.
- **Platforms other than glibc Linux.** The Alpha Preview runs on x86-64 and
  ARM64 Linux with glibc 2.28 or newer and CPython 3.11, 3.12, 3.13 or 3.14.
  The ARM64 build has been checked under emulation, not yet on ARM64 hardware.
- **A one-line install.** You build the wheel from source; a prebuilt download
  is coming.
- **A hosted UI or always-on scheduler.** RustFlow does not run one by
  design: schedules exist, and something outside RustFlow, such as cron, a
  systemd timer or a scheduled job, wakes them.
- **A large integration library.** Use your own Python code and packages inside
  tasks; there are no ready-made connectors.
- **Every feature at once.** Some feature combinations are refused today. The
  [diagnostics reference](../reference/diagnostics.md) lists them, and the
  [roadmap](../roadmap.md) says which ones the first beta brings together.

To see the same small pipeline in RustFlow, Dagster, Prefect and Airflow, read
the [comparison](../compare.md).
