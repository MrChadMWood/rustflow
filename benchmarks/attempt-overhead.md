# Per-attempt overhead

`tools/attempt_overhead.py` breaks the cost of one task attempt into phases
on an installed wheel, on SQLite and on PostgreSQL 16.4. It belongs to the
asynchronous performance tier: it is not a gate lane, and no phase has a
budget.

```sh
python3.14 -B tools/attempt_overhead.py "$WHEEL" --scratch "${TMPDIR:-/tmp}/overhead" \
  --postgres --table overhead.md --raw overhead.raw.json > overhead.json
```

The driver installs the wheel offline into a fresh venv under `--scratch`
and removes everything it created on exit, including the disposable
`postgres:16.4` container (tmpfs data, socket only, removed by container
id). `--sqlite-dir DIR` puts the SQLite files elsewhere, for example on
tmpfs, to separate the cost of a durable commit from the rest;
`--untraced` leaves the trace off and reports whole-run wall and CPU only,
which measures the trace's own cost.

## Workloads

Each repetition is one `rflow run --target bench bench --apply --slots N`
on a fresh SQLite file or PostgreSQL database; backend order alternates
between repetitions.

| Workload | Tasks | Slots | What it isolates |
| --- | --- | --- | --- |
| `single` | 1 | 1 | the fixed cost of one `rflow run --apply` |
| `chain` | 40 in a chain, integer values | 1 | serial attempt latency, and the loop's latency from a completion to its dependant's start |
| `chain_limit` | as `chain`, all in one named limit of 1 slot | 1 | named-limit bookkeeping on claim and completion |
| `fan` | 160 independent | 8 | throughput with eight bodies at once |
| `fan_limit` | as `fan`, all in one named limit of 8 slots | 8 | named-limit bookkeeping under concurrency |
| `payload_chain` | 20 in a chain passing a 3,000-item list (about 14 KiB, inline) | 1 | input decode and output encode |
| `renew` | 4 bodies sleeping 5 s | 4 | lease renewal transactions |

The interpreter section also times `python -P -c pass`, `import rflow` and
`import rflow._engine_worker` in fresh interpreters, and lists the largest
imports from `-X importtime`.

## The phase trace

With `RUSTFLOW_ATTEMPT_TRACE=FILE` in its environment, a worker appends one
JSON line per traced phase to `FILE`, and so does each attempt's Python
child, which inherits the variable:

- the worker (`crates/flow-runtime/src/exec/trace.rs`): `{"p", "th", "t",
  "d", "c", "a"}`, the phase, thread name, start on the monotonic clock,
  wall and thread CPU in nanoseconds, and the attempt id when the phase is
  one attempt's. Phases: `claim` (the claim transaction, `claim_none` when
  nothing was claimable), `prepare` (program, selection and input reads),
  `dispatch`, `slot` (on the slot thread, input fetch to placed outputs),
  `exchange`, `child` (spawn to reaped, with `run`, `task` and `epoch`),
  `finish`, `complete` (the completion transaction), `renew`, `control`,
  `status`, `heartbeat` and `group` (the durable commit of a commit group).
  On a store that groups commits (SQLite), `claim` and `complete` are
  savepoints of the group and the commit is the `group` phase's; the table's
  `commit group per attempt` row gives its commits and wall time per
  attempt.
- the child (`rflow._local_worker._trace`): `{"p", "pid", "t", "c"}`, the
  phase's instant on the same clock and the process's CPU time so far:
  `py_ready` (interpreter started and `rflow` loaded), `py_identity` (run,
  flow, task and attempt epoch), `py_request`, `py_inputs`, `py_import` (task
  module imported), `py_body`, `py_encode` and `py_reply`.

Without the variable nothing is measured or written, and with it nothing
else changes; a line that cannot be written is dropped. The driver joins a
child to its attempt by run, task and epoch.

## Host load

The host may be shared. Every repetition records the 1-minute load average
at its start and end and the busy share of all CPUs over it
(`/proc/stat`). A repetition that would start above `--quiet-load` waits up
to `--load-wait` seconds for the load to fall, and is flagged `loaded` if
it never does; summaries use the quiet repetitions when there are any.

## Results

On the first measurement, on a release wheel: the Python child's
start (interpreter and `rflow` import) is about 35 ms, roughly 70% of a
serial attempt and 80% of its CPU; a claim and a completion are each under
3 ms of work, plus a durable commit on SQLite; the loop takes about 0.02 ms
from a completion to the dependant's claim. `rflow run --target` then
exited after a one-second idle wait; it now exits as soon as the store shows
nothing it may run.

## Commit groups on SQLite

On SQLite every claim and every completion used to be its own durable commit
(about 6 ms each on the measured disk, btrfs on dm-crypt), and the worker's
single coordinator thread made them one after another. A worker now settles
the bodies that finished in one loop pass and makes the claims after them in
one commit group: one `BEGIN IMMEDIATE`, each command a savepoint of it, one
COMMIT (`crates/flow-runtime/ARCHITECTURE.md`, "Commit groups"). PostgreSQL
does not group; its numbers show the lazy `rflow` exports and the noise.

Two passes of `chain`, `chain_limit`, `fan` and `fan_limit` on each backend,
alternating the wheel before the change (`807b1d733`) and after it, Python
3.14, SQLite files on disk, `--quiet-load 8`. The 1-minute load was 4.8 to
7.6 at the start of every repetition (other builds shared the host); every
repetition was under the threshold, so none was discarded. Both wheels
predate the exit on stored state, so each run's wall time includes the
one-second idle tail for both. Median / p90 in ms, the range over the two
passes:

| SQLite on disk | before | after |
| --- | --- | --- |
| chain: durable commits per attempt | 2 (claim, completion) | 1 (completion with the dependant's claim), plus 0.69 empty groups that wrote nothing |
| chain: commit wall per attempt | 11.6 to 11.9 (claim 5.6 to 6.0, completion 5.9 to 6.0) | 5.9 to 6.2 |
| chain: claim to completed | 50.2 to 51.8 / 59 to 62 | 41.9 to 47.0 / 48 to 65 |
| chain: run wall per attempt | 84.5 to 85.8 | 77.3 to 83.4 |
| fan 8: commit groups per attempt | - | 0.83 to 0.88 (3.9 to 4.5 ms per attempt) |
| fan 8: wait for the coordinator | 12.6 to 13.8 / 29 to 32 | 2.0 to 3.5 / 7.4 to 8.5 |
| fan 8: claim to completed | 71.4 to 78.3 / 95 to 97 | 55.7 to 57.6 / 75 |
| fan 8: run wall per attempt | 21.5 to 21.6 | 16.2 to 16.4 |
| fan_limit 8: run wall per attempt | 22.2 to 24.9 | 16.4 |
| PostgreSQL, fan 8: run wall per attempt | 15.1 to 15.4 | 14.5 to 15.1 |
| PostgreSQL, chain: run wall per attempt | 74.3 to 75.5 | 70.1 to 72.7 |

A chain keeps one durable commit per attempt: a completion must be durable
before its dependant runs, and that commit now carries the dependant's
claim. The chain's child start varied by several ms between passes, so its
whole-run gain is less certain than the commit count; the fan's is not.

### Lazy `rflow` exports

`rflow/__init__` loads each public name from its module on first use
(`__getattr__`), so a process importing `rflow` for one part of it no
longer loads `rflow._inbox_resolution` and `rflow._protected_recovery`.
Fresh interpreters, 60 alternating starts each, the wheel's package:

| Start | before | after |
| --- | --- | --- |
| `import rflow` | 28.8 / 37.1 | 12.3 / 18.1 |
| `import rflow._engine_worker` (a task's child) | 44.3 / 60.5 | 46.4 / 52.4 |

The task's child gains little: it now skips only the two modules' own
import time, about 1.4 ms by `-X importtime` (0.69 and 0.69 ms self),
because `rflow.local`, which the child needs, imports the same standard
library modules (`dataclasses`, `subprocess`, `typing`) that made up most
of their cumulative 15 ms. The start-to-start spread on the shared host is
larger than that saving.
