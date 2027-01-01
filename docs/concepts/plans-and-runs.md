# Plans, revisions and runs

RustFlow never runs your source directly. It first reads the source into
a **plan**: the tasks, their inputs and their settings. The plan's content
has a digest, its **revision**. A **run** is one execution of one revision
against a store. Because every run names its revision, RustFlow can tell
whether the code you hand it is the code a run started with.

```mermaid
flowchart LR
    src["orders.py"] -->|read, not run| plan["plan"]
    plan -->|digest| rev["revision<br>sha256:1df8…"]
    rev --> r1["run-1df854b63025d16f-1"]
    rev --> r2["run-1df854b63025d16f-2"]
    edit["orders.py, edited"] -->|read| rev2["revision<br>sha256:9bf9…"]
    rev2 --> r3["run-9bf984b13ec9d7e4-1"]
```

## Why the plan is read, not run

`rflow plan orders.py` prints the plan without importing your module or
starting a task. The planner reads the `@task`, `asset(...)` and partition
declarations as literal values. That is why the graph is known before the
first task starts, why a refused feature combination is reported with
nothing written, and why the arguments of those declarations must be
literals.

## What a revision pins

The revision changes when the source changes, even if the task
declarations look the same: editing a constant inside a function body
gives a new revision. A run keeps the revision it started with:

- `rflow resume` continues a run only with the exact source it started
  with, and refuses a changed file before any task starts;
- `rflow run` of the same source continues its unfinished run, or starts a
  new one of the same revision when none is unfinished;
- `rflow run` of an edited source starts a run of the new revision; the
  store keeps the earlier runs beside it.

A file run's id is `run-` followed by the first 16 hexadecimal digits of
its revision and a counter: `rflow runs list` shows
`run-1df854b63025d16f-1`, then `-2` for the next run of the same source.
Runs of a project target get a generated id, or the one you pass with
`--run-id`.

## Why a run never changes its mind

Within a run, each task moves through the
[task states](../reference/states.md) until it ends. An accepted result is
never replaced, and a result arriving from an attempt that lost its lease
is refused. To run some tasks again, `rflow rerun` creates a new, linked
run that runs the selected tasks and reuses the accepted results of the
others. The parent run stays as it was, so what was accepted once stays
the record of what happened.

## Projects: a plan of the deployment

A project adds one more plan, one level up. `rflow project plan --target
T` compares the project's flows and settings with what target `T` has
applied, and `rflow project apply` records the new generation. A run of a
project flow (`rflow run --target T FLOW`) is refused with
`PROJECT_NOT_APPLIED` while the project has a change that the target has
not applied. A run therefore always runs the flow that was reviewed and
applied, not whatever file is on the disk of the host that started it.

| | File run | Project run |
| --- | --- | --- |
| Command | `rflow run orders.py --db run.sqlite` | `rflow run --target dev orders` |
| Plan read from | the file, at each command | what the target applied |
| Changed source | a new revision, a new run | refused until applied (`--apply` applies it) |
| Run id | from the revision | generated, or `--run-id` |

## Related

- [How a run executes](execution.md) follows one run through its tasks.
- [Resume a run](../guides/run/resume.md), [Rerun selected tasks](../guides/run/rerun.md)
  and [Lay out a project](../guides/automate/projects.md) are the matching guides.
- [Task and run states](../reference/states.md) lists every state.
