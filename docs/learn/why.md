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
`orders.csv` is gone by then. The [Tutorial](tutorial/index.md) builds this
up step by step.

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

## Where it is stronger than the alternatives

If you are simply looking for an orchestrator, these are the places where
RustFlow does more than most:

| You care about | What RustFlow does |
| --- | --- |
| Operating cost | Nothing runs between runs. There is no scheduler process, web server, message broker or agent to deploy, upgrade and watch. A SQLite file, or one PostgreSQL schema, holds all state. |
| Serverless and batch compute | A run can start on a different machine every time, stop at the job's time limit and continue on the next one. Exit statuses tell the scheduler what happened. |
| Side effects | A task whose attempt was lost is never silently run again. It is held until a person, or a rule you wrote, decides. A task can also be declared to happen at most once. |
| Exact recovery | Resume and rerun read stored results. They do not recompute them, so a flaky source is read once. |
| Controlled change | A target runs only what was applied to it. `rflow project plan` lists every change first, as an infrastructure tool would. |
| Looking without touching | `rflow inspect` and the static catalog read state without importing your code or starting a service. |
| Small overhead | The engine is native code. It adds a few milliseconds per task on top of starting Python; see [Performance](../concepts/performance.md). |

## When not to use it

RustFlow is an Alpha Preview, and some of its choices are permanent. Choose
another orchestrator if you need a hosted service, sub-second event
triggers, a library of connectors, Windows or macOS, or a supported release
today. [Trade-offs and when not to use RustFlow](../concepts/trade-offs.md)
explains each of these, and [Feature status](../reference/feature-status.md)
lists what is available now.

To see the same small pipeline in RustFlow, Dagster, Prefect and Airflow, read
[Compare with other tools](../about/compare.md).
