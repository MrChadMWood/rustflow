# Installed placement modes: shared, affinity and owned domains

This R32-M6-02 driver compares the worker placement modes of
[worker policy §7](../docs/architecture/r3.2/WORKER-PLACEMENT.md#7-performance-contract)
(acceptance case WP16) on one installed wheel. Every treatment runs the same
16-task DAG under the same commit durability, with inline scalar results or
managed objects of two payload sizes and three codecs. The comparison covers
skew between two task groups, result representation and a mid-run takeover. It reports what one host
observed. It does not establish capacity, linear scaling, single-node
equivalence or a latency bound.

## Workload

`tools/ordinary_placement_measurement.py` generates one Python DAG with two
independent task groups:

| Group | Tasks | Shape | Requested body time |
| --- | ---: | --- | ---: |
| `hot` | 12 | 4 roots, 6 two-input consumers, 2 three-input joins | 1,370 ms (30–220 ms per task) |
| `cold` | 4 | 2 roots, 1 two-input consumer, 1 tail | 220 ms (30–90 ms per task) |

The hot group has three times as many tasks and about six times as much body
time as the cold group. Bodies sleep for the requested time and return an
inline scalar. Values include `False`, `None` and integers. Every consumer checks
the exact type and value of each predecessor. Each body appends one wall-clock
span (`time.time_ns()` start and end) to a private trace file. A second span for
any task fails the sample.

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
consuming edge. With 16 objects and 21 input edges, the 1 MiB workloads
write about 16 MiB and read about 21 MiB of managed bytes per sample.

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
| `shared+takeover` | `shared`. After four hot bodies end, a live `flow resume --placement` with `expected_revision: 1` installs fresh incarnations for both slots. The original cohort drains its admitted attempts and exits. |
| `owned+takeover` | `owned`. After four hot bodies end, the operator inspects and drains `hot`. The original cohort exits with the remaining hot work pending. Then `placement-domain handoff hot --worker-slot a` registers a fresh owner at generation 2, and `flow resume` continues with the new placement revision. |

SQLite runs `single`, `shared`, `affinity` and `shared+takeover`. PostgreSQL
runs all six. Owned domains require dedicated PostgreSQL. Every workload runs
under every treatment, with the same placement file. Owned domains admit
scalar and managed-object tasks through the same object, artifact and
acceptance path as shared placement. A round runs every selected
(workload, treatment) pair once. Each round starts at a different pair, so no
pair always runs first or last.

## Equal durability

Both stores use the installed writer's synchronous commit. Native SQLite
opens WAL with `synchronous=FULL`. The driver checks WAL mode after each sample.
The audited PostgreSQL write transaction sets `synchronous_commit` to `on`.
The fixture requires `fsync`, `synchronous_commit` and `full_page_writes` to be
`on`. PostgreSQL 16.4 runs from the cached image by ID with no network and a
private Unix socket. Its data lives on a persistent Docker volume, not tmpfs.
The driver requires that volume and the SQLite scratch directory to share the
same non-memory backing filesystem.

## Correctness oracle

A sample counts only if all of the following hold:

- The final report has the exact expected value for every task. For objects,
  the report holds one local artifact reference and the declared codec. The
  driver reads the retained bytes from the artifact root, checks their
  SHA-256 and length against the reference, and decodes them to the exact
  expected value.
- Each task has exactly one epoch-1 attempt in the accepted state, with a
  matching success receipt (`acceptance` on PostgreSQL, `accepted` on SQLite).
- Each task has exactly one body span.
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
  command. For takeover, this includes the operator commands and the
  replacement run.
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
- Per slot: tasks, body busy time, distinct incarnations, and utilization
  within the body window. Per group: completion after launch and
  ready-to-body distribution. Comparing cold-group completion across
  treatments shows how much the cold group waits behind the hot group.
- Takeover: tasks run by the original and replacement incarnations, time from
  the trigger to the first replacement body, the gap from the last original
  body to the first replacement body, operator command durations, and the
  superseded cohort's exit code.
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

## Reproduce

Use Linux x86-64, the stock CPython that matches the wheel (with `venv` and
`pip`), and the cached `postgres:16.4` image on the local Docker socket. The
driver builds and downloads nothing.

```sh
scratch=$(mktemp -d /tmp/opencode/rf-placement.XXXXXX)
python3.14 -B tools/ordinary_placement_measurement.py \
  --wheel "$WHEEL" --wheel-sha256 "$WHEEL_SHA256" --source-commit "$SOURCE_COMMIT" \
  --temp-parent "$scratch" --rounds 3 \
  >"$scratch/observations.json" 2>"$scratch/fixture.log"
```

Use `--treatment NAME` (repeatable) to select treatments, such as
`--treatment postgres/owned+takeover`, and `--workload NAME` (repeatable) to
select result workloads, such as `--workload pickle-1m`. Sample names
combine both, for example `postgres/owned@pickle-1m`; scalar samples keep the
bare treatment name. `--rounds 1` is a correctness smoke run.
Its timings are single observations.

## Interpreting results

Compare treatments within one report and one backend. The workload is skewed
on purpose. One owner must run all hot bodies in series, so `owned` is expected
to approach `single` on the hot group while the cold owner idles. `shared` and
`affinity` can spread hot work across both slots. Owned takeover is drain-first:
no new hot work is admitted between the drain and the replacement's start.
The live shared replacement can claim as soon as it publishes, while the
original cohort drains. These are relationships to check in the data, not
thresholds the driver enforces. Timing depends on host load, and the driver
does not flush caches.

## Object workloads: no complete recorded run yet

Driver `20c49a96` ran the full workload matrix (150 samples with
`--rounds 3`) on the exact wheel built from that commit. Three attempts ran
while other jobs held the shared host at a one-minute load of 22–36 on 32
CPUs. None completed, and the driver produced no report. Each attempt stopped on a
PostgreSQL configured, non-owned 1 MiB object sample (`single@json-1m`,
`affinity@custom-1m`, `affinity@json-1m`). The runner reported
`local worker authority could not be confirmed` or `local worker completion
not confirmed`. These runner refusals fail closed when a bounded control
exchange (900 ms per claim) is not confirmed. Before stopping, the
attempts completed 26–73 samples, including owned and owned-takeover samples of
every completed workload, and every one passed the oracle. The logs are kept with
the R32-M6-01 owned-objects development evidence. A recorded
object-workload comparison still needs a run on a quieter host. Until then,
the scalar record below is the only complete run.

## Recorded run on a shared, loaded host

Driver `94843f0c` ran the exact CPython 3.14.7 wheel built from the same commit
(wheel SHA-256 `7ed30ac0…a050`, native `355730a1…fb72`) with `--rounds 3`.
The host was Linux 6.18.48 x86-64/glibc 2.43 on an Intel i9-13900K (32 CPUs,
64 GiB). Both stores used Btrfs (`compress=zstd:3`), and the PostgreSQL
container had no CPU or memory limit. Other workers were building and
testing on the same host throughout. The one-minute load average was
13.2–20.0 before samples, so absolute times here are inflated and noisy. All
30 samples passed the oracle. Times are medians of three samples in
milliseconds. Ready-to-body percentiles pool 30 dependent-task values
(n = 30, so p99 is the maximum).

| Treatment | Makespan (min–max) | Before first body | Ready-to-body p50 / p95 / p99 | Hot done | Cold done | Busy share a / b |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite single | 3,194 (3,168–3,603) | 298 | 92 / 654 / 668 | 3,154 | 764 | 1.00 / – |
| SQLite shared | 2,217 (2,086–2,429) | 338 | 94 / 310 / 401 | 2,156 | 681 | 0.63 / 0.37 |
| SQLite affinity | 2,089 (1,975–2,157) | 320 | 87 / 409 / 504 | 2,034 | 799 | 0.54 / 0.46 |
| SQLite shared+takeover | 2,195 (2,182–2,208) | 384 | 95 / 352 / 353 | 2,139 | 729 | 0.37 / 0.63 |
| PostgreSQL single | 6,306 (5,075–6,325) | 2,130 | 143 / 1,121 / 1,201 | 6,216 | 2,736 | 1.00 / – |
| PostgreSQL shared | 4,575 (3,778–4,785) | 2,434 | 150 / 558 / 821 | 4,468 | 2,878 | 0.43 / 0.57 |
| PostgreSQL affinity | 4,620 (3,308–4,715) | 2,338 | 142 / 486 / 489 | 4,512 | 2,780 | 0.64 / 0.36 |
| PostgreSQL owned | 5,170 (4,182–5,310) | 2,114 | 137 / 815 / 953 | 5,079 | 2,684 | 0.86 / 0.14 |
| PostgreSQL shared+takeover | 4,506 (3,437–4,904) | 2,293 | 146 / 857 / 868 | 4,381 | 2,784 | 0.50 / 0.50 |
| PostgreSQL owned+takeover | 5,656 (4,925–5,744) | 2,175 | 148 / 868 / 957 | 5,564 | 2,953 | 0.86 / 0.14 |

Takeover medians, in milliseconds:

| Treatment | Trigger to first replacement body | Last original body to first replacement body | Trigger to end |
| --- | ---: | ---: | ---: |
| SQLite shared+takeover | 564 | 87 | 1,285 |
| PostgreSQL shared+takeover | 482 | 179 | 1,481 |
| PostgreSQL owned+takeover | 904 | 615 | 2,682 |

PostgreSQL medians per sample (target-database deltas; WAL and CPU are
cluster-wide):

| Treatment | Commits | Tuples inserted | WAL insert span (bytes) | Cluster CPU (ms) | Lock-wait samples |
| --- | ---: | ---: | ---: | ---: | ---: |
| single | 138 | 4,156 | 1,819,112 | 1,207 | 0% |
| shared | 201 | 4,157 | 1,730,896 | 1,510 | 0.27% |
| affinity | 234 | 4,157 | 1,819,664 | 1,524 | 0% |
| owned | 387 | 4,193 | 1,835,944 | 2,100 | 0% |
| shared+takeover | 222 | 4,160 | 1,731,144 | 1,806 | 0.89% |
| owned+takeover | 436 | 4,196 | 1,835,768 | 2,435 | 0% |

Observations from this run:

- **Skew.** Under owned domains, slot `a` ran every hot body, with a
  0.86/0.14 busy share against the idle cold owner. PostgreSQL owned took
  about 13% longer than shared, and about 18% less time than single. Shared
  and affinity split the hot work between both slots. The cold group finished
  at a similar time in every two-worker treatment. Most of the cold group's
  time on PostgreSQL was startup before the first body.
- **Takeover.** The live shared replacement started its first body about
  0.5 s after the trigger, while the original cohort drained (exit status 1).
  Owned takeover is drain-first. It added the drain, the original cohort's
  exit, `handoff` and a fresh `resume` startup before the next hot body. Its
  median replacement gap was 615 ms, against 179 ms for shared on
  PostgreSQL, and its makespan was about 0.5 s longer than plain owned. No
  task body ran twice, and every hot task's admission generation matched its
  owner incarnation.
- **Coordination cost.** On the same work, owned placement recorded about 1.9
  times the PostgreSQL commits of shared, and more cluster CPU. Both include
  domain-admission and grant work. Sampled lock waits were rare in every
  treatment.
- **Backends.** PostgreSQL took about 2 s from launch to the first body, which
  includes fresh native schema creation. SQLite took about 0.3 s. Compare
  treatments within one backend. The first PostgreSQL round was
  faster than later rounds (0.7–1.5 s), and host load varied throughout.

Startup probes, with the median of three: `flow --version` 60 ms, Python SDK
import 47 ms. Raw evidence, including every span, assignment and counter, is
in the R32-M6-02 development evidence directory as
`measure-94843f0c-r3.json` (SHA-256
`d9c335c98a50db5ab247bafd3e6ed2e564f012cb69f16d205142913fe65f8044`), with the
exact command and fixture log.
