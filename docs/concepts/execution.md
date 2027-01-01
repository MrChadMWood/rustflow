# How a run executes

This page follows one run from the command line to its stored results. It
explains why a stopped run can continue, why a task never runs twice at
once, and what "held" means.

## The parts

```mermaid
flowchart TB
    source["Your flow<br>(Python or YAML)"] -->|read, not run| plan["Plan"]
    plan --> store[("Store<br>SQLite or PostgreSQL")]
    store <-->|claim, complete| worker["Worker<br>(native engine)"]
    worker -->|one process per attempt| child["Your task<br>(Python)"]
    child -->|result| worker
```

- The **plan** is the static description of a flow: its tasks, their inputs
  and settings. RustFlow builds it by reading your source, without running
  it. A plan has a *revision*, a digest of its content.
- The **store** is the database that holds plans, runs, task states and
  results: one SQLite file, or one schema of a PostgreSQL database.
- A **worker** is a native process that takes tasks from the store and runs
  them. `rflow run` is a worker that exits when the work is done;
  `rflow worker` is one that stays.
- Each **attempt** of a task is a fresh Python process that imports your
  module, calls one function and returns its value.

There is no other component. Workers do not talk to each other; everything
they know about each other goes through the store.

## The life of a task

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> running: claimed by a worker
    running --> succeeded: result accepted
    running --> failed: exception
    running --> pending: retry allowed
    running --> held: worker lost
    held --> pending: repeat authorised
    held --> succeeded: completion recorded
    held --> cancelled: abandoned
    pending --> upstream_failed: an input failed
    succeeded --> [*]
    failed --> [*]
```

1. **Submit.** The run is created with every task `pending`. A task can be
   claimed when the tasks it takes inputs from have succeeded.
2. **Claim.** A worker asks the store for a task that can run. The claim is
   one transaction: it marks the task `running`, gives the attempt a number
   (its *epoch*) and a *lease*, a time until which the worker owns it. Two
   workers cannot claim the same task.
3. **Run.** The worker starts a Python process, passes it the stored
   inputs and waits. While the task runs, the worker keeps renewing the
   lease.
4. **Complete.** When the function returns, the worker stores the encoded
   value and marks the task `succeeded`. The tasks that were waiting for it
   can now be claimed.
5. **Repeat** until nothing can be claimed. Then the run is `succeeded`,
   `failed`, or `blocked` on a hold.

## Why a stopped run can continue

Every step above ends in a committed transaction. If the worker stops
between two tasks, by Ctrl+C, a deploy or a job time limit, the store holds
finished tasks with their results and unfinished tasks that are `pending`.
The next worker claims what can run. Nothing needs to be
replayed or recomputed, and there is no in-memory state to lose.

## What happens when a worker is lost

If a worker dies while a task is `running`, nobody renews the lease. When
the lease ends, about 15 seconds later, the attempt is *lost*: it started,
and it never reported back. RustFlow cannot tell whether your function's
side effects happened, so by default the task becomes `held` and waits for
a decision. See [What RustFlow guarantees](guarantees.md).

The epoch protects against the opposite case. If the "lost" worker was
only slow and answers later, its answer carries an old epoch, and the store
refuses it.

## Many workers

On PostgreSQL, any number of workers on any number of machines run the
same loop against the same schema. The database serializes the claims.
Workers can be restricted to queues, pools, groups or single tasks, so
that a task runs only where its data or its credentials are.

On SQLite the loop is the same, on one host.

## Schedules, triggers and backfills

A worker also does the *automation* work. On each pass it asks the store
which schedules have a due tick, which triggers have a new event and which
backfills have members to admit, and it creates the runs for them, each in
a transaction keyed by the tick, event or member. That is why there is no
separate scheduler: any worker can do it, and the key makes sure it is
done once.

## Related

- [Concepts](index.md) defines the words used here.
- [Resume a run](../guides/run/resume.md) and
  [Resolve a held task](../guides/run/held-task.md) are the matching
  guides.
