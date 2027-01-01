# Per-attempt overhead

`tools/attempt_overhead.py` breaks the cost of one task attempt into phases
on an installed wheel, on SQLite and on PostgreSQL 16.4. It belongs to the
asynchronous performance tier: it is not a gate lane, and no phase has a
budget.

```sh
python3.14 -B tools/attempt_overhead.py "$WHEEL" --scratch /tmp/opencode/overhead \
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
  `status` and `heartbeat`.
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

The first measurement, its breakdown and the recommendation on a warm
interpreter per slot are recorded with the workspace evidence of W12
(`r32-attempt-overhead`). In short, on a release wheel: the Python child's
start (interpreter and `rflow` import) is about 35 ms, roughly 70% of a
serial attempt and 80% of its CPU; a claim and a completion are each under
3 ms of work, plus a durable commit on SQLite; the loop takes about 0.02 ms
from a completion to the dependant's claim. `rflow run --target` then
exited after a one-second idle wait; it now exits as soon as the store shows
nothing it may run.
