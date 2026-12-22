# Installed placement modes: shared, affinity and owned domains

> **Removed.** The driver `tools/ordinary_placement_measurement.py` and the
> ordinary placement route it measured were deleted. WP16 has no measurement on
> the shared deployment surface yet. This page records the removed driver's design.

This R32-M6-02 driver compares the worker placement modes of
[worker policy §7](../docs/architecture/r3.2/WORKER-PLACEMENT.md#7-performance-contract)
(acceptance case WP16) on one installed wheel. Every treatment runs the same
skewed DAG under the same commit durability, which the driver checks on every
sample. Three graph shapes and five result workloads (inline scalars, or
managed objects of two payload sizes and three codecs) cover skew between two
task groups, result representation, a mid-run operator takeover and recovery
from a coordinator crash. It reports what one host observed. It does not
establish capacity, linear scaling, single-node equivalence or a latency
bound.

## Workload

`tools/ordinary_placement_measurement.py` generates one Python DAG per
(shape, workload) pair. Each shape has two independent task groups, `hot` and
`cold`; consumers read only predecessors of their own group:

| Shape | Hot group | Cold group | Hot / cold body time |
| --- | --- | --- | ---: |
| `diamond` | 12 tasks: 4 roots, 6 two-input consumers, 2 three-input joins | 4 tasks: 2 roots, 1 two-input consumer, 1 tail | 1,370 / 220 ms |
| `fanout` | 10 tasks: 1 source, 8 independent consumers, 1 eight-input sink (fan-out/fan-in) | as `diamond` | 1,050 / 220 ms |
| `chain` | 8-task chain | 4-task chain | 910 / 220 ms |

Requested body times are 30–220 ms per task. The hot group has at least twice
the tasks and more than four times the body time of the cold group. Bodies
sleep for the requested time and return a result. Scalar values include
`False`, `None` and integers. Every consumer checks the exact type and value of
each predecessor. Each body appends one wall-clock span (`time.time_ns()` start
and end, and its PID) to a private trace file. A second span for any task
fails the sample, except for a task whose first attempt the crash treatment
lost (see the oracle).

### Result workloads

Each workload keeps the same tasks, groups, edges and body times, and changes
only how results travel:

| Workload | Result | Codec | Payload per task |
| --- | --- | --- | ---: |
| `scalar` | inline scalar | none | – |
| `json-1k` | managed local object | built-in JSON v1 | 1 KiB string |
| `json-1m` | managed local object | built-in JSON v1 | 1 MiB string |
| `pickle-1m` | managed local object | trusted pickle v1 | 1 MiB string |
| `custom-1m` | managed local object | packaged custom codec (`marshal`) | 1 MiB string |

An object task returns `{"task", "n", "blob"}`. `n` derives from the
predecessors, and `blob` repeats the task name to the requested size. Every
consumer decodes each predecessor object and compares it with the exact
expected value. Each codec has a 4 MiB limit. Every object sample uses a
fresh private (0700) artifact root in the sample directory, passed
to both run and resume. Each object is written once and read once per
consuming edge (21, 19 and 10 input edges for `diamond`, `fanout` and `chain`).

The custom codec is the installed fixture project from
`tests/installed/ordinary_objects.py`, packaged with a `marshal`-based
`rf_object_fixture.codec` module. It is installed into the journey
environment with `pip --no-index`. The runtime pins its installed origin and
derives the `project:…` requirement. The pickle and custom codecs run
trusted code; the fixture produces and decodes only its own bytes.

The [scalar and JSON baselines](ordinary-scalar-durability.md) and the
[object workload](ordinary-object-workload.md) measure codec and object costs
without placement.

## Treatments

Each treatment uses the same group declarations and a fresh store. "Two
workers" means two configured profiles, `a` and `b`, both online in one local
cohort. The installed preview allows at most two online profiles.

| Treatment | Placement |
| --- | --- |
| `single` | One profile, `a`; the one-worker baseline. |
| `shared` | Profiles `a` and `b`, no routes. Either worker claims any ready task. |
| `affinity` | As `shared`, plus `prefer` hot tasks to `a` and cold tasks to `b`. Preference is soft. |
| `owned` | PostgreSQL only. Domain `hot` is owned by `a`, and domain `cold` by `b`. |
| `shared+takeover` | `shared`. At the trigger, a live `flow resume --placement` with `expected_revision: 1` installs fresh incarnations for both slots. The original cohort drains its admitted attempts and exits. |
| `owned+takeover` | `owned`. At the trigger, the operator inspects and drains `hot`. The original cohort exits with the remaining hot work pending. Then `placement-domain handoff hot --worker-slot a` registers a fresh owner at generation 2, and `flow resume` continues with the new placement revision. |
| `single+crash`, `shared+crash` | PostgreSQL, scalar only. Every task declares `loss_policy="retry_safe"`. 100 ms after the trigger, the driver sends `SIGKILL` to the installed native engine (`flow-local`, after checking its executable) and leaves task bodies running. `flow resume --placement` with `expected_revision: 1` then runs independent work at once; each attempt that was in flight is fenced at lease expiry (35 s) and runs again at epoch 2, unless its completion was already prepared (then it stays held; see the oracle). |

The trigger is the end of the fourth hot body (`diamond`, `chain`) or the
second (`fanout`: the source and one consumer), which leaves at least four
hot tasks. The original shared cohort keeps claiming until the live
replacement activates. If it finishes every task first, the sample is
recorded with `takeover.effective: false` and excluded from the takeover
timing medians; owned takeover always leaves pending work.

SQLite runs `single`, `shared`, `affinity` and `shared+takeover`. PostgreSQL
runs all eight. Owned domains require dedicated PostgreSQL. Retry-safe loss
recovery admits scalar DAGs only, and on SQLite only without placement, so the
crash treatments run on PostgreSQL scalar samples. Every other treatment runs
every workload and shape, with the same placement file.

### Schedule

Samples run in blocks of one (shape, workload) pair. A block runs every
compatible treatment back to back, so treatments that are compared with each
other see similar host load. Each round rotates the block order and the
treatment order inside each block, so no treatment always runs first or last.
A round runs every compatible (shape, workload, treatment) once; `--rounds 5`
gives five samples per treatment.

## Equal durability

Both stores use the installed writer's synchronous commit, and the driver
checks it for every sample:

- SQLite: the native writer opens WAL with `synchronous=FULL` and refuses to
  write if the pragma did not take effect. The driver checks that the
  installed `flow-local` engine carries the writer pragma once, and that each
  sample's database is in WAL mode.
- PostgreSQL: the audited write transaction sets `synchronous_commit` to
  `on`. After each sample the driver reads `fsync`, `synchronous_commit`,
  `full_page_writes`, `wal_sync_method` and `wal_level` from the server,
  requires the first three to be `on`, and requires no role or database
  setting overrides (`pg_db_role_setting` is empty).

The report fails unless every sample of one backend recorded identical
settings. PostgreSQL 16.4 runs from the cached image by ID with no network and
a private Unix socket. Its data lives on a persistent Docker volume, not
tmpfs. The driver requires that volume and the SQLite scratch directory to
share the same non-memory backing filesystem.

## Correctness oracle

A sample counts only if all of the following hold:

- The final report has the exact expected value for every task. For objects,
  the report holds one local artifact reference and the declared codec. The
  driver reads the retained bytes from the artifact root, checks their
  SHA-256 and length against the reference, and decodes them to the exact
  expected value.
- Each task has exactly one epoch-1 attempt in the accepted state, with a
  matching success receipt (`acceptance` on PostgreSQL, `accepted` on SQLite).
  In a crash treatment a task may instead have an `expired` epoch-1 attempt
  and an accepted epoch-2 attempt; its receipt must name the epoch-2 attempt.
- Each task has exactly one body span. In a crash treatment only a task with
  a fenced epoch-1 attempt may have a second, earlier span (its orphaned
  first body); the later span is the accepted body.
- A crash recovery may instead end with exit 1 and a **held** lost task: the
  engine died after the body returned and its completion was prepared, but
  before acceptance. `retry_safe` never repeats such an attempt (see
  [ordinary recovery](../docs/runbooks/recovery.md)). The driver then
  requires exact values for every succeeded task with one accepted epoch-1
  attempt and receipt, one held epoch-1 attempt with no receipt and at most
  one body for each held task, no attempt or body for each blocked task (each
  has a held ancestor), and an identical source-free inspection. It records
  whether each held attempt carries a prepared completion, and summarizes
  these samples separately from completed ones.
- `single` used only slot `a`. `owned` ran hot tasks only on `a` and cold tasks
  only on `b`. `owned+takeover` admitted every hot task through generation 1
  of the original owner incarnation or generation 2 of the fresh one.
- `flow inspect` reproduces the final report after the source and placement
  file are removed, and leaves the attempts and receipts unchanged.

The driver retries one command only: for an object workload, a live shared
replacement that is refused with `could not confirm placement activation`.
Object replacement refuses that way, without changing policy or accepted
work, when another task is accepted while it verifies the retained input
bytes. The driver retries such a refusal at most four times and records the
count as `replacement_cut_refusals`. It retries nothing else, and a failed
check produces no report.

## Measurements

All times come from wall clocks on the measuring host.

- `makespan_ns`: from the first command launch to the end of the final
  command. For takeover and crash, this includes the operator commands and
  the replacement or recovery run. Summaries report the median, range and
  coefficient of variation (CV, population standard deviation over mean) of
  the per-sample values, and the first round separately from later rounds.
- `before_first_body_ns` and `after_last_body_ns`: from launch to the first
  body, and from the last body to the end. These include CLI and Python
  startup, store setup (PostgreSQL schema creation included), registration and
  teardown.
- `dependent_ready_to_body_ns`: for each non-root task, the time from the later
  predecessor body end to its own body start. This includes the predecessor's
  return and durable acceptance, readiness, claim, dispatch and input decoding,
  plus any wait for a busy or ineligible worker. It is **not** an isolated claim
  or commit latency. `root_launch_to_body_ns` measures roots from launch.
  Summaries pool these values across samples and report nearest-rank
  p50/p95/p99 with `n`. With fewer than 100 values, p99 is the maximum.
- Queue age: the same ready-to-body interval for dependent tasks, split into
  an **idle-eligible** part (at least one slot that may run the task had no
  body running: coordination and dispatch overhead) and a **contended** part
  (every eligible slot was running another body). `single` has one eligible
  slot; `shared` and `affinity` two; under `owned` a task's only eligible slot
  is its owner. Queue depth is the number of ready tasks without a started
  body, from the first body start to the last; summaries report its time mean
  and maximum.
- Fairness: Jain's index over the configured slots' body busy time and task
  counts (1 for equal shares, 0.5 when one of two slots does all the work),
  and queue age and contention per group, so the cold group's wait behind the
  hot group is visible.
- Cold and warm dispatch: every task body runs in a fresh Python process. The
  first body of each worker incarnation is **cold** (its ready-to-body time
  includes the cohort's startup, connection and placement registration, or
  the replacement's); every later body of the same incarnation is **warm**.
  The **warm turnaround** is the gap from one body end to the same
  incarnation's next body start when that task was already ready: acceptance
  of the previous result, readiness, the next claim and process start, with no
  queueing. Host page caches are not flushed; the first round is reported
  separately.
- Per slot: tasks, body busy time, distinct incarnations, and utilization
  within the body window. Per group: completion after launch and
  ready-to-body distribution.
- Takeover: tasks run by the original and replacement incarnations, time from
  the trigger to the first replacement body, the gap from the last original
  body to the first replacement body, operator command durations, and the
  superseded cohort's exit code.
- Crash recovery: attempts lost and retried at epoch 2, orphaned first bodies
  that still finished (and their body time), time from the kill to the first
  body of the recovery run and to the first retried body, and from the kill to
  the end.
- Objects: per-sample managed bytes written (sum of the accepted object sizes)
  and read by inputs (each predecessor's size per consuming edge), and the
  object-size distribution.
- PostgreSQL: the target database's `pg_stat_database` deltas (commits,
  tuples, blocks), the cluster WAL insert position span, and the private
  container's cgroup CPU. A PL/pgSQL sampler records `pg_stat_activity` lock
  waits for the target database about every 10 ms. CPU and WAL are
  cluster-wide and include the sampler and background activity. The sampler
  misses waits shorter than its interval. SQLite samples record the database
  and sidecar sizes.
- Startup: three samples each of `flow --version` and a Python SDK import, taken
  before the treatments.

Every sample records the host load averages before and after it. The JSON
retains every raw span, assignment and counter.

### Conservative and optimized settings

The installed preview has no performance-only setting to compare. Commit
durability is fixed to synchronous commit on both stores by design (worker
policy §7), and the runner has no claim prefetch or result batching to turn on
or off. The comparison therefore uses the policy choices that the same
lifecycle offers: `shared` is the conservative placement, and `affinity`
(soft preference) and `owned` (stable assignment) are the optimizations §7
describes. For recovery, the default `Hold` loss policy requires an operator
decision and never reruns a lost task; `retry_safe` is the opted-in automatic
recovery measured here.

## Reproduce

Use Linux x86-64, the stock CPython that matches the wheel (with `venv` and
`pip`), and the cached `postgres:16.4` image on the local Docker socket. The
driver builds and downloads nothing.

```sh
scratch=$(mktemp -d /tmp/opencode/rf-placement.XXXXXX)
python3.14 -B tools/ordinary_placement_measurement.py \
  --wheel "$WHEEL" --wheel-sha256 "$WHEEL_SHA256" --source-commit "$SOURCE_COMMIT" \
  --temp-parent "$scratch" --rounds 5 \
  >"$scratch/observations.json" 2>"$scratch/fixture.log"
```

Use `--treatment NAME`, `--workload NAME` and `--shape NAME` (each repeatable)
to select a subset, such as `--treatment postgres/owned+takeover --workload
pickle-1m --shape fanout`. Sample names combine them, for example
`postgres/owned@pickle-1m#fanout`; scalar samples omit `@scalar` and
`diamond` samples omit `#diamond`. `--rounds 1` is a correctness smoke run. Its
timings are single observations. The full matrix with `--rounds 5` is 780
samples and took 73 minutes on the host below.

## Interpreting results

Compare treatments within one report, one backend and one (shape, workload)
pair. The workload is skewed on purpose. One owner must run all hot bodies in
series, so `owned` is expected to approach `single` on the hot group while the
cold owner idles. `shared` and `affinity` can spread hot work across both
slots. A chain cannot use a second worker within a group. Owned takeover is
drain-first: no new hot work is admitted between the drain and the
replacement's start. The live shared replacement can claim as soon as it
publishes, while the original cohort drains. Crash recovery of a lost attempt
waits for its lease to expire. These are relationships to check in the data,
not thresholds the driver enforces. Timing depends on host load, and the
driver does not flush caches.

## Recorded run: driver and wheel `f8dfe0a1`

Driver commit `f8dfe0a1` ran the exact CPython 3.14.7 wheel built from the
same commit with `--rounds 5` (wheel SHA-256 `2d554c72…c417`, native engine
`61690e7f…387f`). The host was Linux 6.18.48 x86-64/glibc 2.43 on an Intel
i9-13900K (32 CPUs, 64 GiB). Both stores used the same Btrfs filesystem
(`compress=zstd:3`), and the PostgreSQL 16.4 container had no CPU or memory
limit. Every sample recorded identical durability within its backend:
SQLite WAL with the installed `synchronous = FULL` writer pragma, and
PostgreSQL `fsync`, `synchronous_commit` and `full_page_writes` on,
`wal_sync_method=fdatasync`, `wal_level=replica`, no role or database
overrides.

All 780 samples passed the oracle. The run took 73 minutes. The host was
shared with other workers: the one-minute load before samples was 2.0–15.0
in rounds 1–3 and 0.8–1.9 in rounds 4–5 (median 5.9). Because each block runs
the compared treatments back to back, they saw similar load within a round;
medians pool all five rounds. First-round and later-round medians were close
(for example SQLite single 3,061 vs 3,192 ms and PostgreSQL shared 3,621 vs
3,572 ms on scalar `diamond`). Most makespan CVs are 0.02–0.20; the few
larger ones come from single slow samples (SQLite shared, scalar `diamond`:
one 4,341 ms sample, CV 0.39) or from mixing crash outcomes.

Times are in milliseconds. Percentiles pool all samples of a treatment
(50 or 55 dependent tasks for five samples). The cold first body is each
worker incarnation's first body, measured from readiness (so for roots it
includes launch and store setup). The warm turnaround is the gap between
consecutive bodies of one incarnation when the next task was already ready.
Queue columns are dependent-task p95s. The per-sample `warm_ready_to_body_ns`
list also includes roots that ran later on an incarnation, measured from
launch; use the warm turnaround for warm dispatch.

### Scalar results

#### `diamond`, scalar

| Treatment | Makespan median (min–max), CV | Before first body | Dependent ready-to-body p50 / p95 / p99 | Cold first body p50 / p95 | Warm turnaround p50 / p95 | Queue contended / idle-eligible p95 | Hot / cold done | Busy-time Jain |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| sqlite/single | 3,171 (3,061–3,472), 0.04 | 337 | 85 / 605 / 639 | 337 / 416 | 80 / 98 | 280 / 325 | 3,100 / 774 | 1.00 |
| sqlite/shared | 1,943 (1,904–4,341), 0.39 | 378 | 83 / 300 / 2,632 | 379 / 480 | 78 / 130 | 120 / 247 | 1,875 / 719 | 0.98 |
| sqlite/affinity | 1,947 (1,924–2,041), 0.02 | 369 | 83 / 475 / 495 | 377 / 531 | 76 / 98 | 135 / 318 | 1,865 / 836 | 0.98 |
| sqlite/shared+takeover | 2,118 (2,068–2,268), 0.04 | 382 | 84 / 312 / 331 | 109 / 485 | 73 / 97 | 71 / 242 | 2,039 / 695 | 0.94 |
| postgres/single | 4,831 (4,723–6,266), 0.11 | 1,458 | 114 / 716 / 763 | 1,458 / 3,188 | 107 / 133 | 280 / 435 | 4,772 / 2,033 | 1.00 |
| postgres/shared | 3,598 (3,162–5,464), 0.21 | 1,580 | 108 / 381 / 419 | 1,580 / 2,163 | 103 / 118 | 74 / 326 | 3,526 / 1,923 | 0.94 |
| postgres/affinity | 3,584 (3,254–5,401), 0.21 | 1,602 | 111 / 400 / 628 | 1,602 / 2,925 | 101 / 243 | 77 / 332 | 3,508 / 2,106 | 0.97 |
| postgres/owned | 4,050 (4,019–4,796), 0.07 | 1,555 | 103 / 680 / 715 | 1,558 / 1,995 | 97 / 119 | 280 / 400 | 3,954 / 2,096 | 0.66 |
| postgres/shared+takeover | 3,406 (2,949–3,755), 0.08 | 1,549 | 100 / 404 / 453 | 294 / 1,880 | 90 / 112 | 71 / 333 | 3,335 / 1,890 | 0.98 |
| postgres/owned+takeover | 4,553 (4,512–5,498), 0.08 | 1,475 | 108 / 836 / 950 | 1,476 / 4,106 | 99 / 120 | 280 / 716 | 4,487 / 2,021 | 0.66 |

#### `fanout`, scalar

| Treatment | Makespan median (min–max), CV | Before first body | Dependent ready-to-body p50 / p95 / p99 | Cold first body p50 / p95 | Warm turnaround p50 / p95 | Queue contended / idle-eligible p95 | Hot / cold done | Busy-time Jain |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| sqlite/single | 2,724 (2,636–2,766), 0.02 | 353 | 460 / 1,467 / 1,556 | 353 / 421 | 77 / 92 | 881 / 588 | 2,660 / 830 | 1.00 |
| sqlite/shared | 1,632 (1,622–1,718), 0.02 | 383 | 333 / 760 / 784 | 384 / 406 | 70 / 106 | 232 / 543 | 1,571 / 728 | 1.00 |
| sqlite/affinity | 1,685 (1,602–1,782), 0.03 | 381 | 464 / 852 / 935 | 381 / 464 | 79 / 96 | 244 / 613 | 1,613 / 842 | 1.00 |
| sqlite/shared+takeover | 1,546 (1,502–1,637), 0.03 | 408 | 327 / 663 / 693 | 441 / 663 | 69 / 94 | 191 / 465 | 1,490 / 748 | 1.00 |
| postgres/single | 4,419 (4,205–4,846), 0.05 | 1,928 | 545 / 1,678 / 1,805 | 1,928 / 2,243 | 99 / 128 | 881 / 798 | 4,359 / 2,465 | 1.00 |
| postgres/shared | 3,319 (2,916–4,851), 0.20 | 1,889 | 388 / 2,201 / 2,383 | 1,889 / 2,649 | 93 / 129 | 192 / 2,096 | 3,257 / 2,273 | 1.00 |
| postgres/affinity | 3,239 (3,003–4,615), 0.17 | 1,860 | 399 / 951 / 992 | 1,860 / 3,134 | 97 / 138 | 248 / 703 | 3,177 / 2,235 | 1.00 |
| postgres/owned | 4,128 (3,514–4,644), 0.11 | 2,136 | 533 / 1,659 / 1,701 | 2,136 / 2,628 | 98 / 136 | 881 / 778 | 4,057 / 2,643 | 0.70 |
| postgres/shared+takeover | 3,452 (2,902–4,473), 0.17 | 2,056 | 394 / 939 / 978 | 978 / 2,884 | 97 / 141 | 218 / 719 | 3,375 / 2,455 | 0.94 |
| postgres/owned+takeover | 5,004 (4,186–5,773), 0.13 | 2,498 | 530 / 2,293 / 2,448 | 1,596 / 2,969 | 104 / 146 | 881 / 1,469 | 4,934 / 3,109 | 0.70 |

#### `chain`, scalar

| Treatment | Makespan median (min–max), CV | Before first body | Dependent ready-to-body p50 / p95 / p99 | Cold first body p50 / p95 | Warm turnaround p50 / p95 | Queue contended / idle-eligible p95 | Hot / cold done | Busy-time Jain |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| sqlite/single | 2,344 (2,107–2,389), 0.05 | 310 | 70 / 87 / 88 | 310 / 360 | 70 / 87 | 0 / 87 | 2,299 / 769 | 1.00 |
| sqlite/shared | 1,921 (1,798–1,989), 0.04 | 357 | 76 / 94 / 103 | 370 / 466 | 76 / 94 | 0 / 94 | 1,822 / 824 | 0.73 |
| sqlite/affinity | 1,916 (1,863–2,084), 0.04 | 415 | 76 / 99 / 105 | 415 / 477 | 76 / 99 | 0 / 99 | 1,874 / 856 | 0.73 |
| sqlite/shared+takeover | 1,878 (1,804–2,055), 0.05 | 395 | 71 / 102 / 119 | 370 / 479 | 71 / 102 | 0 / 102 | 1,833 / 827 | 0.73 |
| postgres/single | 3,873 (3,763–4,799), 0.10 | 1,715 | 102 / 121 / 126 | 1,715 / 2,588 | 102 / 121 | 0 / 121 | 3,796 / 2,161 | 1.00 |
| postgres/shared | 3,297 (3,206–4,394), 0.13 | 1,680 | 94 / 120 / 133 | 1,680 / 2,749 | 94 / 120 | 0 / 120 | 3,238 / 2,201 | 0.96 |
| postgres/affinity | 3,230 (2,755–4,436), 0.17 | 1,540 | 93 / 119 / 138 | 1,540 / 2,778 | 93 / 119 | 0 / 119 | 3,125 / 2,049 | 0.73 |
| postgres/owned | 3,236 (2,884–4,531), 0.18 | 1,561 | 99 / 123 / 144 | 1,561 / 2,835 | 99 / 123 | 0 / 123 | 3,175 / 2,118 | 0.73 |
| postgres/shared+takeover | 3,335 (3,167–4,356), 0.12 | 1,714 | 100 / 188 / 252 | 1,517 / 2,582 | 98 / 121 | 0 / 188 | 3,287 / 2,184 | 0.94 |
| postgres/owned+takeover | 3,787 (3,574–4,611), 0.11 | 1,566 | 95 / 697 / 719 | 1,565 / 2,426 | 94 / 125 | 0 / 697 | 3,718 / 2,132 | 0.73 |


### Managed objects, takeover, crash recovery and PostgreSQL counters

#### Managed objects: makespan median (CV) in ms

| Treatment | json-1k diamond | json-1m diamond | pickle-1m diamond | custom-1m diamond | json-1k fanout | json-1m fanout | pickle-1m fanout | custom-1m fanout | json-1k chain | json-1m chain | pickle-1m chain | custom-1m chain |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| sqlite/single | 3,637 (0.07) | 4,003 (0.03) | 3,880 (0.10) | 3,963 (0.06) | 3,461 (0.12) | 3,406 (0.10) | 3,512 (0.03) | 3,460 (0.04) | 2,754 (0.10) | 2,922 (0.10) | 2,849 (0.09) | 3,024 (0.02) |
| sqlite/shared | 2,213 (0.05) | 2,591 (0.08) | 2,657 (0.08) | 2,640 (0.10) | 2,124 (0.07) | 2,242 (0.06) | 2,164 (0.07) | 2,285 (0.09) | 2,179 (0.05) | 2,251 (0.07) | 2,232 (0.09) | 2,299 (0.06) |
| sqlite/affinity | 2,214 (0.05) | 2,388 (0.10) | 2,412 (0.09) | 2,420 (0.12) | 2,048 (0.06) | 2,130 (0.09) | 2,210 (0.05) | 2,262 (0.06) | 2,155 (0.07) | 2,264 (0.07) | 2,238 (0.20) | 2,360 (0.18) |
| sqlite/shared+takeover | 2,420 (0.05) | 2,538 (0.12) | 2,519 (0.07) | 2,442 (0.14) | 2,044 (0.08) | 2,092 (0.15) | 2,142 (0.08) | 2,215 (0.24) | 2,140 (0.09) | 2,341 (0.06) | 2,148 (0.09) | 2,311 (0.15) |
| postgres/single | 5,329 (0.11) | 5,797 (0.09) | 5,611 (0.12) | 5,742 (0.09) | 5,200 (0.10) | 5,738 (0.11) | 5,587 (0.11) | 5,622 (0.07) | 4,308 (0.22) | 4,676 (0.10) | 4,513 (0.12) | 4,880 (0.10) |
| postgres/shared | 3,832 (0.10) | 3,988 (0.11) | 4,001 (0.09) | 4,572 (0.11) | 4,380 (0.19) | 3,972 (0.11) | 4,179 (0.10) | 4,333 (0.18) | 3,663 (0.16) | 3,759 (0.05) | 3,563 (0.18) | 3,655 (0.08) |
| postgres/affinity | 3,648 (0.10) | 4,066 (0.06) | 4,087 (0.10) | 4,739 (0.14) | 3,898 (0.13) | 4,032 (0.12) | 3,944 (0.15) | 4,246 (0.13) | 3,533 (0.17) | 3,796 (0.07) | 3,621 (0.26) | 3,759 (0.09) |
| postgres/owned | 4,527 (0.08) | 4,697 (0.08) | 5,746 (0.17) | 5,489 (0.15) | 4,373 (0.13) | 4,916 (0.15) | 4,680 (0.09) | 5,070 (0.13) | 3,710 (0.17) | 4,076 (0.10) | 3,527 (0.13) | 3,637 (0.12) |
| postgres/shared+takeover | 3,906 (0.07) | 4,019 (0.06) | 4,749 (0.14) | 4,374 (0.11) | 3,878 (0.15) | 4,049 (0.13) | 4,319 (0.13) | 4,386 (0.14) | 3,528 (0.16) | 3,820 (0.12) | 3,539 (0.22) | 3,745 (0.15) |
| postgres/owned+takeover | 5,077 (0.08) | 5,247 (0.12) | 5,365 (0.11) | 6,498 (0.11) | 5,000 (0.12) | 5,955 (0.18) | 5,438 (0.12) | 5,682 (0.11) | 4,118 (0.14) | 4,235 (0.15) | 4,192 (0.16) | 4,397 (0.08) |

#### Takeover medians (ms), scalar and json-1m

| Treatment | Effective samples | Trigger to first replacement body | Last original body to first replacement body | Trigger to end |
| --- | ---: | ---: | ---: | ---: |
| `sqlite/shared+takeover` | 5/5 | 536 | 82 | 1,236 |
| `sqlite/shared+takeover#fanout` | 5/5 | 341 | -48 | 744 |
| `sqlite/shared+takeover#chain` | 5/5 | 385 | 72 | 763 |
| `sqlite/shared+takeover@json-1m` | 4/5 | 497 | 97 | 1,466 |
| `sqlite/shared+takeover@json-1m#fanout` | 5/5 | 366 | 78 | 1,160 |
| `sqlite/shared+takeover@json-1m#chain` | 5/5 | 530 | 153 | 1,018 |
| `postgres/shared+takeover` | 5/5 | 585 | 114 | 1,323 |
| `postgres/shared+takeover#fanout` | 5/5 | 554 | 75 | 979 |
| `postgres/shared+takeover#chain` | 5/5 | 531 | 188 | 914 |
| `postgres/shared+takeover@json-1m` | 5/5 | 741 | 144 | 1,608 |
| `postgres/shared+takeover@json-1m#fanout` | 4/5 | 663 | 175 | 1,309 |
| `postgres/shared+takeover@json-1m#chain` | 4/5 | 619 | 168 | 1,128 |
| `postgres/owned+takeover` | 5/5 | 945 | 682 | 2,464 |
| `postgres/owned+takeover#fanout` | 5/5 | 1,080 | 742 | 2,316 |
| `postgres/owned+takeover#chain` | 5/5 | 1,063 | 697 | 1,465 |
| `postgres/owned+takeover@json-1m` | 5/5 | 982 | 729 | 2,931 |
| `postgres/owned+takeover@json-1m#fanout` | 5/5 | 1,196 | 797 | 3,032 |
| `postgres/owned+takeover@json-1m#chain` | 5/5 | 978 | 751 | 1,694 |

#### Crash recovery (PostgreSQL, scalar)

| Treatment | Completed / held samples | Completed samples with a retried attempt | Kill to first recovery body (median) | Kill to first retried body (median) | Kill to end, completed (median, range) | Held tasks (prepared completion) |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `postgres/single+crash` | 5 / 0 | 5 | 399 | 35,001 | 35,364 (35,231–36,207) | – |
| `postgres/single+crash#fanout` | 4 / 1 | 1 | 371 | 35,062 | 1,930 (1,819–35,435) | `h_f1` (1/1) |
| `postgres/single+crash#chain` | 2 / 3 | 1 | 17,714 | 35,001 | 18,483 (1,096–35,870) | `h_c4`, `h_c4`, `h_c4` (3/3) |
| `postgres/shared+crash` | 5 / 0 | 5 | 474 | 34,949 | 35,957 (35,454–36,146) | – |
| `postgres/shared+crash#fanout` | 5 / 0 | 5 | 505 | 34,946 | 35,365 (35,309–36,359) | – |
| `postgres/shared+crash#chain` | 4 / 1 | 4 | 35,009 | 35,009 | 35,760 (35,731–35,859) | `h_c4` (1/1) |

#### PostgreSQL per-sample medians, scalar `diamond` (target-database deltas; WAL and CPU are cluster-wide)

| Treatment | Commits | Tuples inserted | WAL insert span (bytes) | Cluster CPU (ms) | Lock-wait samples |
| --- | ---: | ---: | ---: | ---: | ---: |
| single | 140 | 4,335 | 1,897,472 | 1,588 | 0.00% |
| shared | 254 | 4,336 | 1,807,832 | 1,466 | 0.56% |
| affinity | 252 | 4,336 | 1,806,136 | 1,631 | 0.00% |
| owned | 385 | 4,372 | 1,913,848 | 2,145 | 0.00% |
| shared+takeover | 260 | 4,339 | 1,899,608 | 1,294 | 0.89% |
| owned+takeover | 442 | 4,375 | 1,913,288 | 2,471 | 0.00% |
| single+crash | 4,172 | 4,338 | 2,263,936 | 15,649 | 0.00% |
| shared+crash | 8,369 | 4,341 | 2,274,936 | 30,097 | 0.14% |


Startup probes (three each): Python SDK import 43–75 ms, `flow --version`
54–91 ms; the first of each was the slowest.

### Observations from this run

- **Skew and placement.** On scalar `diamond`, PostgreSQL owned took about
  13% longer than shared (4,050 vs 3,598 ms) and 16% less than single
  (4,831 ms). Slot `a` ran every hot body (busy-time Jain 0.66, against
  0.94–0.98 for shared and affinity). The fan-out showed the same order
  (shared 3,319, owned 4,128, single 4,419). A chain cannot use a second
  worker within a group, so shared, affinity and owned were within 2% of each
  other (3,230–3,297 ms), and single was about 20% slower because the cold
  chain waited behind the hot one.
- **Queue age and fairness.** Contention appears where one slot must serve a
  group: the contended p95 was 280 ms (`diamond`) and 881 ms (`fanout`) for
  single and owned, against 0–248 ms for shared and affinity. In two-worker
  treatments the idle-eligible part usually exceeded the contended part: most
  queue age was coordination and dispatch, not waiting for a busy worker. The
  eight-way fan-out showed the largest idle-eligible p95 (543–703 ms on
  SQLite and PostgreSQL affinity; 2,096 ms for PostgreSQL shared, from a few
  slow samples). Under every scalar treatment the cold group's dependent tasks had no
  contended wait, and their queue age p95 was 73–145 ms (one outlier: 476 ms
  for PostgreSQL affinity on `diamond`, all idle-eligible), and it finished at a similar time in
  every two-worker treatment: skew delayed the hot group, not the cold one.
- **Cold and warm.** A cold first body took about 1.5 s on PostgreSQL (CLI and
  Python startup, fresh native schema, registration) and 0.3–0.4 s on SQLite.
  Warm turnaround p50 was 90–107 ms on PostgreSQL and 69–85 ms on SQLite,
  with p95 at most about 245 ms outside the crash treatments. That loop
  includes accepting the previous result, readiness, the next claim and a
  fresh Python process.
- **Takeover.** Across all shapes and workloads the live shared replacement
  ran its first body 0.34–0.61 s (SQLite) and 0.53–1.05 s (PostgreSQL) after
  the trigger, −48 to 275 ms after the last original body (negative: it
  started while the draining original still ran a body). Owned takeover is
  drain-first and took 0.94–1.21 s to the first replacement body, with a
  682–865 ms gap. Its makespan was 0.5–0.9 s longer than owned
  without takeover. Six of 225 live shared takeovers (all object workloads)
  found no work left, because the original cohort finished every task while
  the replacement verified its retained inputs; 42 replacement cut refusals
  were retried. No task body ran twice, and every owned hot task's admission
  generation matched its owner incarnation.
- **Crash recovery.** Every lost attempt that was retried ran again about
  35.0 s after the kill: recovery is bounded by the 35 s preview lease.
  Independent work resumed 0.37–0.5 s after the kill (`diamond`, `fanout`);
  in a chain the hot group waited for the lease. Waiting for expiry cost
  PostgreSQL up to about 8,400 commits and 30 s of cluster CPU per sample
  (median 4,172 and 8,369 commits for single and shared on `diamond`),
  against 140–254 commits for a run without a crash. Five of 30 crash samples
  ended with exit 1 and one held task whose completion was already prepared,
  the documented conservative outcome; its blocked descendants never ran. In
  four single-worker samples the kill landed between bodies, nothing was
  lost, and the run completed about 1–2 s after the kill.
- **Objects.** 1 MiB objects (about 16 MiB written and 21 MiB read per
  `diamond` sample) added 0.27–0.83 s on SQLite and 0.2–1.9 s on
  PostgreSQL to the scalar makespan medians. The three codecs were within sample variation
  of each other. Shared and affinity stayed 1.3–1.7 times faster than single.
- **Coordination cost.** On scalar `diamond`, owned placement recorded 385
  commits against 254 for shared and 140 for single, and the most cluster
  CPU apart from the crash treatments. Sampled lock waits were rare (≤ 0.9%
  of samples).

Raw evidence, including every span, assignment, counter and load sample, is
in the R32-M6-02/WP16 development evidence directory
`r32-wp16-measurement` as `measure-f8dfe0a1-r5.json`, with the exact
command, fixture log, host-load log and `SHA256SUMS`. That directory also
keeps the logs of three earlier attempts of this run that stopped on driver
checks that were too strict (a live replacement that found no work, a held
crash recovery, and a held task beside a retried one); the driver now checks
and records those outcomes.

## Earlier runs

Driver `94843f0c` recorded one scalar `diamond` run (`--rounds 3`) on a
host loaded to 13–20, with the same relationships between treatments. At
`20c49a96` three full object runs on a host loaded to 22–36 stopped when
non-owned PostgreSQL 1 MiB samples failed closed on an unconfirmed bounded
worker exchange; the later PostgreSQL exchange round-trip reduction removed
that failure in this run. Their evidence stays in the R32-M6-02
development evidence directories.
