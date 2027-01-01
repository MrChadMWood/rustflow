# SQLite and PostgreSQL

RustFlow keeps everything it knows in a *store*: the plans, the runs, each
task's state and result, schedules, and the record of what happened. A
store is either one SQLite file or one schema of a PostgreSQL database. The
engine, the commands and the guarantees are the same on both. This page
helps you choose, and explains where large values go.

## Choosing

| | SQLite | PostgreSQL |
| --- | --- | --- |
| Set-up | None. The file is created on first use. | A database you run, and a schema RustFlow may use. |
| Where workers run | On the host that has the file. | On any machine that can reach the database. |
| Survives the machine | Only if the file's disk does. | Yes. |
| Typical use | Your laptop, one server, one CI job. | Serverless or batch jobs, several machines, a team. |
| In a project file | `backend: {sqlite: PATH}` | `backend: {postgres: {url: URL, schema: NAME}}` |

Start on SQLite. A project declares its stores as *targets*, so moving to
PostgreSQL is a new target in `rflow_project.yml` and the same commands
with `--target`; the tutorial does this in
[step 10](../learn/tutorial/shared.md). Each target has its own runs.

SQLite's file locking is not reliable on network file systems, so do not
share one file between hosts. Use PostgreSQL when more than one machine is
involved.

## What the store holds

```mermaid
flowchart TB
    subgraph store["Store (SQLite file or PostgreSQL schema)"]
        plans["Plans and what the project applied"]
        runs["Runs, tasks, attempts, holds"]
        small["Values up to 16 KiB"]
        auto["Schedules, triggers, backfills, limits"]
    end
    subgraph artifacts["Artifact store (directory or S3-compatible bucket)"]
        large["Values over 16 KiB"]
    end
    runs --> small
    runs -->|digest and location| large
```

A task's return value is encoded by its codec and stored with a digest. A
value of up to 16 KiB goes into the store itself. A larger value needs an
*artifact store*: a local directory, or a bucket of an S3-compatible
service. The store then keeps the value's digest and location, and a
consumer's worker fetches the bytes and checks the digest.

With workers on several machines, every worker must be able to reach the
artifact store, so use a bucket or a shared directory.
[Store large values on disk or in S3](../guides/deploy/storage.md) shows the options.

## What it asks of you

- **Back it up.** The store is the only copy of your runs' state. Back up
  the SQLite file or the PostgreSQL database as you would any other.
- **Keep it private.** Stored values are your data. Anyone who can read the
  store can read them.
- **Clean it up.** Runs and values stay until a retention rule or a
  command removes them; see
  [Keep and remove old runs, values and artifacts](../guides/deploy/retention.md).

## Related

- [How a run executes](execution.md) shows how workers use the store.
- [Run workers on a shared deployment](../guides/deploy/shared-deployment.md)
  is the guide for PostgreSQL.
