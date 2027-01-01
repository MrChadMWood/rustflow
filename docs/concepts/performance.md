# Performance

This page gives RustFlow's own measurements of what the engine adds to
your tasks, how they were taken, and how to repeat them on your machine.
It compares RustFlow with nothing else.

## What one task costs

A task attempt is a fresh Python process, so the cost of a task that does
nothing is mostly Python starting.

| Part of one attempt | Time |
| --- | --- |
| Start Python and load `rflow` in the task's process | about 35 ms |
| Claim the task (one transaction) | under 3 ms |
| Record the result (one transaction) | under 3 ms |
| One durable commit on SQLite, on the measured disk | about 6 ms |
| From one task's completion to the next task's claim | about 0.02 ms |

Your own imports come on top: a task module that imports a large library
pays for that import on every attempt.

## Whole runs

Each figure is the run's wall time divided by its number of tasks, for
tasks whose bodies do nothing.

| Workload | SQLite | PostgreSQL 16.4 |
| --- | --- | --- |
| 40 tasks in a chain, one at a time | 77 to 83 ms per task | 70 to 73 ms per task |
| 160 independent tasks, 8 at a time | about 16 ms per task | about 15 ms per task |

So a worker with eight slots finishes about 60 empty tasks a second on
this host, and a chain about 13. Real tasks are slower by their own work.

## What this means for your design

- **Make a task a unit of work worth recording**, such as one file, one
  table or one partition. A task that takes a second or more makes the
  overhead irrelevant.
- **Do not make a task per row.** Loop inside a task instead.
- **Slots give throughput.** Attempts are processes, so eight slots use
  eight cores.
- **Keep task modules light.** Import heavy libraries inside the function
  that needs them if only some tasks do.

## How it was measured

- A release build of the wheel, installed into a fresh virtual
  environment, on CPython 3.14.
- `rflow run --target bench bench --apply`, on a new SQLite file on disk
  or a new PostgreSQL 16.4 database on the same host, for each repetition.
- The worker's phase trace, which records the start, wall time and CPU
  time of each phase of each attempt. It is off unless the environment
  variable `RUSTFLOW_ATTEMPT_TRACE` names a file.
- Two passes, with the median reported as a range over the passes. The
  host was shared with other work, at a load average of 5 to 8 on a
  x86-64 Linux machine with a btrfs file system on an encrypted disk.

These are measurements of one machine, not promises. Disk speed decides
the SQLite commit time, and the network decides PostgreSQL's.

## Repeat it

From a source checkout, with a built wheel (see [Install](../learn/install.md)):

<!-- lane: skip a measurement, not an example; it takes minutes and needs a quiet host -->
```sh
python3.14 -B tools/attempt_overhead.py "$WHEEL" \
  --scratch "${TMPDIR:-/tmp}/overhead" \
  --postgres --table overhead.md > overhead.json
```

`overhead.md` is a table of every phase for every workload, and
`overhead.json` has the raw figures and the host's load during each
repetition. `--postgres` needs Docker, and starts and removes its own
`postgres:16.4` container. The repository's `benchmarks/attempt-overhead.md`
describes each workload and phase.
