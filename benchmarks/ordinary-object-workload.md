# Installed ordinary-object workload (local SQLite)

`tools/ordinary_object_workload.py` records raw observations for a bounded slice
of R32-M6-02. It uses `flow_sdk.local.task`, `run`, and `inspect` from the installed
preview wheel. It does not replace the maintained gate or the installed object,
retry, recovery, and scientific-package verification journeys.

## Run

Supply the exact existing Linux composed `rustflow_local_preview` wheel and a
trusted, disposable CPython 3.13+ venv into which it is already installed. The
tool neither builds nor installs anything. If the exact wheel and a compatible
interpreter are already local, an operator can provision a throwaway venv with
`python -m venv` and install the wheel using the venv Python with
`-I -m pip --isolated --disable-pip-version-check install --no-index --no-deps`.
Do not point at a checkout, an editable install, or a production environment.
Workers may use or populate Python bytecode caches in the venv. Use a local
filesystem with enough space for the configured payloads and native storage;
no external service is needed.

```sh
python3 -B tools/ordinary_object_workload.py \
  --wheel "$wheel" --venv "$venv" --temp-parent "$scratch" \
  --seed 32 --depth 2 --width 2 --fan-in 2 --workers 1 \
  --payload-min 530000 --payload-max 620000 \
  --sleep-min-ms 0 --sleep-max-ms 5 --warm-runs 1 > "$scratch/raw.json"

python3 -B tools/project.py test-tools --module test_ordinary_object_workload.py
```

Use an existing private scratch parent outside the checkout and venv. The driver
creates and removes its own subdirectories, keeping only one run's DAG, SQLite,
and CAS at a time. It prints JSON only after every sample passes. Failure is not a
timing sample, does not trigger a retry, and returns nonzero. The tool uses a
minimal process environment, but is not a sandbox for untrusted wheels or venvs.

The graph has `depth` layers of `width` JSON-producing tasks plus a last layer
of inline `False`/`None` sinks (width one has only `False`). Each non-root takes
`fan-in` consecutive parents from the prior layer with wraparound. Seeded
payload bytes and requested real sleeps vary independently by task. Payloads
are deterministic synthetic ASCII, not a compression or scientific data model.
The driver bounds the graph to 64 tasks, inputs to four per task, payloads to
4 MiB per object and at most 64 MiB of logical output payload per run (before
framing/storage overhead), sleeps to 1 s per task, and repeats to eight after
the first sample. `--timeout-seconds` caps each child command, not the whole
batch. Defaults and argument ranges are under `--help`.

### Exact resume (opt in)

Add `--exact-resume --workers 1` to use the same generated DAG with a deliberate
stop after one attempt. For a single wiring smoke, also set `--warm-runs 0`.
The first SDK process calls `run(max_attempts=1)` and must exit normally with
a `LocalRunIncomplete` report showing one accepted root object and all other
tasks pending. No process is killed to create this boundary, and no fault is
injected. After checking the committed receipt and object bytes, a new SDK
process calls `resume` with the unchanged source, SQLite database and CAS.

Resume samples report `initial_ns`, `boundary_verification_ns`, and `resume_ns`
instead of `work_ns`. The untimed-for-work boundary check reads the database
and producer bytes and can warm filesystem caches before resume. Completion
must pass the same full logical-output oracle as an uninterrupted run. The
native receipt oracle checks that the producer has one attempt at both cuts
and that its run/revision, epoch, commit ID and outcome digest are unchanged;
the retained object reference and codec must also match exactly. The verified
original receipt, object metadata and attempt counts appear in
`retained_producer`. This is a clean stop/resume observation, not crash or
retry recovery evidence.

### Managed-input process loss (opt in)

```sh
python3 -B tools/ordinary_object_workload.py \
  --wheel "$wheel" --venv "$venv" --temp-parent "$scratch" \
  --process-loss --depth 2 --width 1 --fan-in 1 --workers 1 --warm-runs 0 \
  --payload-min 530000 --payload-max 620000 --sleep-max-ms 0 > "$scratch/fault.json"
```

This case runs once on local SQLite, with one worker and a three-task dependency
chain. It cannot be combined with exact resume or body tracing. The generated
root returns a managed JSON object. The middle task receives the decoded
object, checks its type, markers, name and payload digest, records that it
passed those checks, then calls `os._exit(23)` before returning. The final task
requires the middle task's successful output. Dependencies, not sleeps, order
the fault. Each body also records entry as its first action. These private
per-task marker files detect unexpected body entry or repetition; they are not
durable effect receipts, output objects or scheduler inputs.

The first SDK `run` must raise `LocalCommandError` with native status 2 and no
usable report. A fresh SDK `inspect` and read-only SQLite/CAS checks must find
exactly one accepted root receipt and its verified object bytes, one unresolved
middle attempt without any receipt, and no attempt or body entry for the final
task. The initial inspect may show pending work while the claim lease is live.
One fresh SDK `resume` uses the exact unchanged source, DB and CAS. Allow up to
the normal lease expiry (35 seconds on the qualified cut; the default
per-command timeout is 60 seconds). No driver waits or polls the store to
induce expiry. Resume must raise `LocalRunIncomplete` with the middle task
held and final task blocked, and a fresh inspect must agree. At both cuts the
producer receipt, codec/reference, verified bytes and single attempt are
unchanged; the same middle attempt remains unaccepted and the marker files
show neither body repeated and no descendant executed.

The JSON records source and wheel identities, the generated graph and fault
step, SDK outcomes and evidence from both cuts. It contains no performance
samples. This shows task-process loss before a return and no accepted receipt
at the observed cuts; it does not show SQL commit/rollback behavior, prove
external effect finality, or qualify other loss, retry or recovery scenarios.

### Task body trace (opt in)

Add `--trace-task-bodies --workers 2` to observe overlap and completion of the
same real workload with both local worker slots available. For one small wiring
sample use `--depth 2 --width 2 --fan-in 2 --sleep-min-ms 50 --sleep-max-ms 250
--warm-runs 0`. The trace also works with one configured worker; two workers
permit overlap but don't require it. The flag cannot be combined with
`--exact-resume`.

Each successful generated body takes two `time.monotonic_ns()` readings: just
before its work (decoded-input checks, actual sleep, and value construction) and
just before recording the span and returning. The readings share the local
Linux monotonic clock across processes. The task writes its name, two clock
readings and Python process ID to one exclusively created file under the
private sample directory, separate from its return value, CAS and SQLite. No
shared append log or fsync is used. At most 64 files, each at most 128 bytes of
record data, are needed per sample. No attempt is retried if tracing or
verification fails; an incomplete or invalid trace yields no sample.

After successful engine exit and the ordinary outcome checks, the driver
joins each span by task name to its unique accepted first attempt in the fresh
run. A read-only native query checks the attempt's run/revision/task/epoch and
worker against the verified receipt and the SDK report. `task_body_trace`
contains the raw spans, Python PIDs, worker slots and incarnations, attempt IDs,
and associated receipts (including commit IDs). The PIDs identify task-side
processes, not native worker incarnations; the join is diagnostic, not evidence
of authority supplied by task code. The oracle requires one span per task, all
within the driver-observed SDK run-call window, and each parent body to end
before or at its child's start. It reports the peak number of simultaneous
bodies using half-open spans and rejects overlap on a single slot or beyond the
configured worker count.

The clocks, trace imports, PID lookup, JSON encoding, exclusive file creation,
write and close add overhead; the trace write happens after the recorded end but
before the SDK can encode and accept the return. `work_ns` includes that
instrumentation and can be perturbed by it; directory setup and trace checking
are outside work timing. No uninstrumented comparison or overhead estimate is
provided. The trace excludes worker launch, argument decoding, result encoding,
commit and teardown. The run-call window and last body end let readers see
completion of this finite backlog and the remaining time until the driver saw
SDK exit, not separate measurements of these phases or of policy-driven drain,
failure recovery, claim/completion latency, fairness or useful throughput.

## Interpret the output

- Each sample begins with fresh SQLite and CAS paths. By default one SDK
  process executes the complete run. Work includes process/import, source
  loading, submission, claims, actual task sleeps, object encoding/decoding,
  managed bytes and acceptance.
  It does **not** include provisioning, graph generation, per-run scratch
  setup, post-exit inspection, or artifact/receipt verification. Those phases
  have separate observations where applicable. Do not subtract import from
  work to infer any internal phase duration.
- `first_in_batch` is the first (cold-workload) invocation after preflight and an
  isolated SDK import probe. `warm_in_batch` follows prior completed work with
  fresh processes and a fresh store again; runtime/filesystem caches may be
  warmer. No OS cache is flushed or controlled. These labels do not certify a
  cold machine, persistent workers, cache-hit rates, or cold database pages.
  First/repeated inspection of each completed run is also timed separately, as
  are first/after-work SDK imports. All durations are raw monotonic nanoseconds.
- Each task checks the type, markers, name, and payload digest of its decoded
  inputs. After the engine has stopped, both SDK reopens must agree with the run
  report. The oracle checks exact inline types and values, codec and CAS
  metadata, actual encoded byte length and digest, and decoded logical content.
  A read-only, cut-specific native SQLite query checks WAL and exactly one
  successful first-attempt receipt for each task in one run/revision. That query
  is outside work timing; a schema change can require updating the oracle.
- Wheel/source/native digests, installed distributions and actual interpreter
  version, host basics, runtime parameters, driver/DAG digests, graph manifest,
  outcome digest, and raw observations are emitted together. The sampled
  receipt-set digest includes generated IDs and is an audit observation, not
  an equivalence key. The preflight checks installed SDK/native bytes against
  the provided wheel; it does not certify the build supply chain or host.

## Comparison boundary

There is no comparison mode or speed claim. Matching graph, generated DAG and
logical outcomes (including input work, payload sizes and successful durable
receipts) is necessary but insufficient. Before comparing independent samples,
also establish equal writer commit and object persistence guarantees on the
actual implementations and filesystems, matching runtime/dependencies, worker
policy, hardware and cache protocol, and an appropriate repeated sampling
plan. A persisted WAL setting and engine-stopped reopen do not prove writer
`synchronous` policy, object flush semantics, or power-loss durability. Refuse
unequal or unverified comparisons, including against previews that cannot
perform the same work. Keep first and warm measurements separate.

A small smoke verifies wiring only. This driver does not measure isolated
claim/commit or codec latency, queue fairness, failure recovery, worker drain
and reassignment, historical scans, retention or shared storage/workers. It
qualifies neither a performance target nor the entire R32-M6-02 exit.

## Observed 64-task run on `607ef6c0`

The exact CPython 3.14.7 development wheel ran on Linux x86_64
(`6.18.48-gentoo-dist-bin`, glibc 2.43) with installed SQLite/CAS defaults.
The seed-32 graph used `--depth 7 --width 8 --fan-in 4 --payload-min 700000
--payload-max 1100000 --sleep-min-ms 0 --sleep-max-ms 5`. Each repetition
verified 64 successful first-attempt receipts and the same 56 managed JSON
objects: 50,379,349 encoded bytes in total, with objects ranging from 702,935
to 1,098,218 bytes. In the exact-resume runs, the original accepted producer
receipt and object were unchanged after a clean stop and restart.

| Route and timed phase | First in batch | Later samples, median | Repetitions |
| --- | ---: | ---: | ---: |
| One worker, full SDK run | 8.10 s | 8.50 s | 4 |
| Two workers, full SDK run | 3.71 s | 4.37 s | 4 |
| One worker, stop after one accepted attempt | 0.43 s | 0.40 s | 3 |
| One worker, resume after boundary verification | 7.84 s | 8.19 s | 3 |

These were serial batches with fresh stores, one host and no cache flushing.
The timing records show what happened on this workload; they do not establish
a scaling factor, latency percentiles, a general support limit, or equal
durability across backends.
