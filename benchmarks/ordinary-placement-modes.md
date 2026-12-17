# Installed placement modes: shared, affinity and owned domains

This R32-M6-02 driver compares the worker placement modes of
[worker policy §7](../docs/architecture/r3.2/WORKER-PLACEMENT.md#7-performance-contract)
(acceptance case WP16) on one installed wheel. Every treatment runs the same
16-task scalar DAG under the same commit durability. The comparison covers
skew between two task groups and a mid-run takeover. It reports what one host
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

The ordinary-placement scalar route is the only installed route that supports
owned domains. Owned domains are scalar-only, so this comparison does not vary
payload size, codecs or managed artifacts. The [scalar and JSON
baselines](ordinary-scalar-durability.md) and the
[object workload](ordinary-object-workload.md) measure those costs without
placement.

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
runs all six. Owned domains require dedicated PostgreSQL. A round runs every
selected treatment once. Each round starts at a different treatment, so no
treatment always runs first or last.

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

- The final report has the exact expected value for every task.
- Each task has exactly one epoch-1 attempt in the accepted state, with a
  matching success receipt (`acceptance` on PostgreSQL, `accepted` on SQLite).
- Each task has exactly one body span.
- `single` used only slot `a`. `owned` ran hot tasks only on `a` and cold tasks
  only on `b`. `owned+takeover` admitted every hot task through generation 1
  of the original owner incarnation or generation 2 of the fresh one.
- `flow inspect` reproduces the final report after the source and placement
  file are removed, and leaves the attempts and receipts unchanged.

The driver does not retry a failed command. A failed check produces no report.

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
`--treatment postgres/owned+takeover`. `--rounds 1` is a correctness smoke run.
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
