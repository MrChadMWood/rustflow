# Installed scalar baseline: SQLite and local PostgreSQL

This is one bounded R32-M6-02 measurement on the retained `154b16d9` CPython
3.14 wheel. The same three dependent Python tasks run with one task worker on
both backends. Each task sleeps for either 5 or 150 ms, then returns an inline
scalar. The chain returns `False`, `42`, and `None`; the consumers check their
predecessors' values and types. No CAS, managed codecs, network or retry is
involved. The workload measures the CLI path for mostly waiting tasks, not
CPU-bound Python or a saturated task queue.

## Reproduce

Use Linux x86-64, stock CPython 3.14 with `venv`/`pip`, and the already cached
`postgres:16.4` image on the local Docker socket. The driver checks the selected
wheel digest, source revision, SQLite format, installed SDK/binary inventory,
cached image ID and server version. It accepts the retained `154b16d9` format-79
wheel and the retained `3017174b` format-80 wheel.
It downloads nothing, builds no wheel, uses a private Unix socket and starts
PostgreSQL with `--pull=never --network=none` on a disposable persistent volume.

```sh
set -eu
art=/absolute/path/to/r32-beta-reported-declaration-154b16d9/cp314
scratch=$(mktemp -d /tmp/opencode/r32-scalar.XXXXXX)
(cd "$art" && sha256sum -c SHA256SUMS)
python3.14 -B tools/ordinary_scalar_measurement.py \
  --wheel "$art"/*.whl \
  --wheel-sha256 "$(awk '$2 ~ /\.whl$/ {print $1}' "$art/SHA256SUMS")" \
  --source-commit 154b16d905e938f90b962c4d6b856af0985 \
  --sqlite-format 79 --temp-parent "$scratch" \
  >"$scratch/observations.json" 2>"$scratch/fixture.log"
```

The driver runs five pairs per duration, alternating backend order and also
reversing duration order on alternate pairs. Each run uses a fresh destination.
No caches are flushed. It checks every fresh result against the exact expected
values and checks the native database for one first-attempt acceptance per
task. Completed `resume` and source-free `inspect` must return the same report
and retain the same attempt and receipt identities. A failed check produces no
success report.

For a one-versus-two-worker comparison, use a verified wheel that supports
built-in JSON on both stores, pass its actual source commit and SQLite format,
and add `--json-objects --compare-worker-counts`. Each worker count receives
the same six-task fan-out/fan-in DAG at each configured body duration, with
the same JSON payloads and database durability. The driver alternates worker
count and backend order. It reports the configured worker count and how many
workers actually committed outcomes, without inferring simultaneous execution
from shared assignment. Add `--json-width 8` to measure a 24-task graph with
eight tasks per layer and eight inputs per non-root task. Above eight tasks
per layer, each non-root task still uses at most eight inputs. Compare
worker counts within each width: changing the width can also change the
dependency count. The two workers still run on one host; this does not measure a shared
deployment or tail latency.

Add `--trace-task-bodies` to an installed JSON run to separate wall-clock
intervals before the first body, with one or more bodies active, between
bodies with none active, and after the last body. Each span is joined to an
accepted native attempt and worker slot. Overlapping bodies count once in the
wall time, not once per worker. The trace adds a per-task write after the
recorded body ends. The intervals include several kinds of work: pre-body time
can include CLI startup, admission, spawn and input decoding; gaps can include
acceptance and dispatch; the final interval can include encoding, commit and
teardown. They do not isolate those costs or measure steady-state worker reuse.

Add `--measure-postgres-wal` to sample the disposable PostgreSQL cluster's
WAL insert position immediately before and after each `run`, completed
`resume`, and source-free `inspect`. Position probes sit outside the CLI
timings. The reported byte deltas include cluster background activity and
WAL page overhead; they are not per-task attribution, flushed-byte counts,
or directly comparable to the size of SQLite's reusable `-wal` file.
Database creation and the receipt verification queries sit outside the
sampled intervals; first-run native schema setup is inside `run`.

### PostgreSQL WAL on the format-87 development wheel

Driver `d076035a` used the exact maintained `f7330449` CPython 3.14.7 wheel
with `--json-objects --compare-worker-counts --json-width 8 --measure-postgres-wal`
and the cached PostgreSQL 16.4 fixture. All 40 SQLite and PostgreSQL runs of the
24-task graph preserved their original receipts through completed resume and
source-free inspection. Both slots accepted results in every two-worker run.

Median PostgreSQL WAL position deltas in bytes (five samples per group):

| Workers | Body sleep | Fresh run | Completed resume | Source-free inspect |
|---|---:|---:|---:|---:|
| 1 | 5 ms | 1,572,480 | 392 | 0 |
| 1 | 150 ms | 1,573,136 | 392 | 0 |
| 2 | 5 ms | 1,576,616 | 896 | 0 |
| 2 | 150 ms | 1,577,488 | 896 | 0 |

Nineteen of twenty PostgreSQL inspect intervals had zero position advance;
one advanced by 56 bytes. These cluster-wide observations cannot attribute
those bytes to inspection. Completed resume registered worker incarnations
even though the graph had already settled; it did not repeat a body or replace
a receipt. Fresh run includes schema creation, so the table does not isolate
steady-state per-task WAL.

The same 40-sample workload on exact `8519a086` CPython 3.14.7 repeated
the receipt and artifact checks after completed resume stopped registering
workers. The median completed-resume WAL advance was zero for all four
PostgreSQL groups. Eighteen of twenty intervals recorded zero advance; the
other two advanced by 128 and 79,592 bytes. All twenty inspect intervals
recorded zero advance. The installed worker-table regression independently
verified that completed resume registered no worker. The WAL probe is
cluster-wide, so the nonzero deltas cannot be attributed to the command.
Native qualification builds ran on the same host during this follow-up;
these observations are not a latency comparison.

### Recorded local JSON worker comparison

The `9b9b2ffe` driver ran the exact maintained `a41b75f3` CPython 3.14.7 wheel
(SQLite format 84, dedicated PostgreSQL 16.4). Both backends used synchronous
local commits on the same Btrfs backing filesystem. There were five fresh
runs per combination, with normal host caches:

| Backend | Body time per task | One worker, median | Two workers, median |
|---|---:|---:|---:|
| SQLite | 5 ms | 774 ms | 604 ms |
| SQLite | 150 ms | 1,737 ms | 1,072 ms |
| PostgreSQL | 5 ms | 1,742 ms | 1,529 ms |
| PostgreSQL | 150 ms | 2,729 ms | 2,040 ms |

Both worker slots committed accepted outcomes in all 20 two-worker runs.
Every run, completed resume, and source-free inspection preserved the expected
results and exact first-attempt receipts. For this graph, a second local worker
reduced fresh-run time most clearly when the task bodies had more time to do
independent work. The samples do not establish simultaneous execution,
production capacity, or a scaling curve.

### Recorded task-body timing on the maintained wheel

The `bfe8b087` driver used the exact maintained `23f34c80` CPython 3.14.7
wheel for 40 instrumented six-task JSON runs. The following values are
milliseconds from the run with the median fresh-run time in each group of
five, rounded independently:

| Backend | Workers | Body setting | Total | Before first body | Body active | Between bodies, idle | After last body |
|---|---:|---:|---:|---:|---:|---:|---:|
| SQLite | 1 | 5 ms | 777 | 267 | 31 | 449 | 31 |
| SQLite | 1 | 150 ms | 1,776 | 253 | 901 | 550 | 72 |
| SQLite | 2 | 5 ms | 600 | 261 | 23 | 243 | 73 |
| SQLite | 2 | 150 ms | 1,096 | 285 | 468 | 259 | 84 |
| PostgreSQL | 1 | 5 ms | 1,681 | 1,142 | 31 | 476 | 33 |
| PostgreSQL | 1 | 150 ms | 2,709 | 1,116 | 901 | 585 | 107 |
| PostgreSQL | 2 | 5 ms | 1,474 | 1,149 | 31 | 220 | 75 |
| PostgreSQL | 2 | 150 ms | 1,984 | 1,126 | 486 | 258 | 114 |

At least two task bodies overlapped in every 150 ms two-worker sample.
In the 5 ms groups, that happened in four of five samples on each backend. The long
before-first-body interval on PostgreSQL identifies a useful place to
investigate fresh-run latency. It does not identify which part of startup
caused the difference, and the run was not a warm-worker measurement.

### PostgreSQL fresh-run startup diagnosis

A separate diagnostic ran the same six-task JSON graph with one worker and
5 ms bodies using the exact `4889f798` CPython 3.14.7 wheel. It used a new
database for each run and alternated server duration logging on and off in a
disposable PostgreSQL 16.4 cluster. The fixture still verified the exact
outcomes, completed resume and source-free inspection.

With SQL timing enabled, the first body began **881–919 ms** after CLI launch
in three runs. The 14 native schema initialization batches accounted for
**686–702 ms** of each interval, roughly **76–78%**. The three runs without
server duration logging took **876–906 ms** to the first body. This diagnostic
includes schema creation on the fresh path; it does not attribute that cost
to recurring dispatch, prove the same numbers for another host, or measure a
pre-provisioned database.

### Six- and 24-task local worker comparison

The exact `6ea17f91` CPython 3.14.7 wheel ran 40 verified samples at each
width using driver `b16e3603`, SQLite format 84 and disposable PostgreSQL
16.4. The JSON DAGs have three layers; the two widths use two and eight
incoming edges per non-root task, respectively. Each row compares the
same DAG with one and two workers. Times are median fresh launch to
report, in milliseconds:

| Tasks | Sleep per body | SQLite 1 / 2 workers | PostgreSQL 1 / 2 workers |
| ---: | ---: | ---: | ---: |
| 6 | 5 ms | 722 / 601 | 1,669 / 1,421 |
| 6 | 150 ms | 1,766 / 1,078 | 2,698 / 1,968 |
| 24 | 5 ms | 2,333 / 1,429 | 3,104 / 2,147 |
| 24 | 150 ms | 6,334 / 3,453 | 7,241 / 4,078 |

Both worker slots accepted outcomes in all 40 two-worker samples. Every
sample preserved the original receipts through completed resume and
source-free inspection. The measurements include fresh store setup inside
the launch (including PostgreSQL schema creation), but exclude creation
of the empty database. They do not isolate dispatch and commit, and the
two widths are different graphs, not a bound on graph size or throughput.

### 48-task local worker comparison

The exact `d3488898` CPython 3.14.7 wheel ran the same three-layer JSON
workload at `--json-width 16`, with five samples per store, worker count, and
body duration (40 runs). SQLite used format 85; PostgreSQL 16.4 used a
dedicated local Unix socket. Both worker slots committed outcomes in every
two-worker sample. All runs verified exact values, first-attempt receipts,
completed resume, and source-free inspection.

| Store | Body sleep | Median run, one worker | Median run, two workers |
| --- | ---: | ---: | ---: |
| SQLite | 5 ms | 5.43 s | 3.00 s |
| SQLite | 150 ms | 12.42 s | 6.80 s |
| Local PostgreSQL | 5 ms | 6.80 s | 3.92 s |
| Local PostgreSQL | 150 ms | 13.07 s | 7.48 s |

These are end-to-end times for a waiting-heavy workload on one host.
They measure neither sustained throughput nor independently deployed workers.

### Installed ordinary plan task-count boundary

The exact `2a593c9d` wheels each ran a 64-task, four-layer ordinary
JSON graph with four inputs per non-root task, 4–16 KiB generated
payloads, 5 ms body sleeps, and two local worker slots. The fixture
used SQLite format 85 or dedicated-socket PostgreSQL 16.4. Both slots
accepted outcomes in every run; completed resume and source-free inspection
preserved all 64 original receipts. Adding a 65th task, while keeping the
source below 64 KiB, refused before the first body and left SQLite, SQL and
CAS state unchanged.

Single-run launch-to-report samples, in milliseconds:

| CPython | SQLite | PostgreSQL |
| --- | ---: | ---: |
| 3.13.15 | 3,961 | 4,811 |
| 3.14.7 | 4,095 | 4,790 |

These verify the plan-count boundary for the exercised graph. They do not
measure a latency distribution or qualify other payload, fan-in, or
shared deployment limits.

### Installed JSON output byte boundary

On the exact `32b37f84` wheels for CPython 3.13.15 and 3.14.7, a producer
declared a built-in JSON `max_bytes` of 4 MiB and returned a string whose
encoding was exactly 4,194,304 bytes. The consumer checked the whole
value on SQLite format 85 and dedicated-socket PostgreSQL 16.4. Completed
resume and source-free inspection preserved the original invocation,
attempts and receipts. The same producer returning one additional byte
recorded `size_limit`, published no object and did not run the consumer.
The limit counts encoded bytes, including the JSON quotation marks.

This was one run per case, interpreter and store. It verifies an
explicitly configured limit for this codec and payload, without
establishing a maximum supported object size or a throughput distribution.

## Paired layered JSON smoke and stop/resume

`--json-objects --json-width 4` uses the seeded graph generator and object
oracle from [the SQLite workload](ordinary-object-workload.md). The graph has
two four-task object-producing layers and four scalar sinks (12 tasks, four
inputs per non-root task). The eight generated payloads vary from 4 to 16 KiB
by seed; every consumer validates decoded predecessor values, including
`False` and `None` inside each object, and the four sinks alternate inline
`False` and `None`. Both backends run the same source for each body duration.
Each sample gets a fresh store and its own private local CAS.

Run from the repository root with stock CPython 3.14 and the cached Docker
image described above. For the recorded wheel, `art` is the directory
containing the `f6ffb4bb` wheel and `SHA256SUMS`:

```sh
set -eu
art=/absolute/path/to/r32-beta-inactive-placed-named-f6ffb4bb
scratch=$(mktemp -d /tmp/opencode/r32-json.XXXXXX)
(cd "$art" && sha256sum -c SHA256SUMS) >"$scratch/manifest.log"

python3.14 -B tools/ordinary_scalar_measurement.py \
  --wheel "$art"/*.whl \
  --wheel-sha256 "$(awk '$2 ~ /\.whl$/ {print $1}' "$art/SHA256SUMS")" \
  --source-commit f6ffb4bbb2a9112c5637322d89106894531872a2 \
  --sqlite-format 88 --temp-parent "$scratch" \
  --json-objects --json-width 4 --smoke \
  >"$scratch/layered-smoke.json" 2>"$scratch/layered-smoke.log"
```

`--smoke` runs one 5 ms sample per store with one worker and omits timing
summaries. Each sample checks exact CAS bytes against the logical results and
native first-attempt successes, then verifies that completed resume and
source-free inspection with the CAS moved aside leave the report, attempts
and receipts unchanged.

After the maintained gate and other heavy jobs finish, use a fresh scratch
directory on the same persistent filesystem and repeat the command without
`--smoke`. This runs five serial pairs at each of 5 and 150 ms per body,
alternating order under normal host caches. Keep raw JSON and fixture stderr;
compare within a duration using the recorded launch-to-report median and
range. Empty PostgreSQL database provisioning is outside that clock; native
schema creation is inside it. The [durability boundary](#durability-boundary)
applies to both commands. These are same-host observations with private
local CAS, not independent-worker, shared-storage, crash-durability, or tail
qualification.

### Exact clean stop on both local stores

With a wheel that includes the [unconfigured PostgreSQL attempt
bound](../docs/runbooks/postgres-preview.md#stop-and-resume-an-ordinary-json-graph),
use the same command with that wheel's exact digest, commit and SQLite format,
and add `--exact-resume` alongside `--smoke`. Keep `--json-width 4` for the
12-task graph. This uses the same payloads with exclusive body-marker files as
a check against body repetition. A bounded CLI `run` leaves one accepted
producer and 11 never-dispatched tasks. A bounded Python SDK `resume` accepts
exactly one more root. Unbounded CLI `resume` then finishes the graph.
The fixture checks both frontiers, the original incarnation and receipts,
logical outputs, completed resume, and source-free inspection with the CAS
moved aside. Before the first resume it verifies that a changed source or
missing CAS root refuses without changing the receipt or dispatching
pending tasks. This is a correctness smoke only.

The original `f6ffb4bb` wheel supports the layered cut on SQLite only and
refuses the PostgreSQL layered cut before SQL or CAS mutation. The original
named two-slot stop and resume remains a separate supported shape on both
stores.

The exact `64176d0690a0601daa585c379257e97a3a6c63b4` CPython 3.14.7 wheel
(SHA-256 `222ad7387b2071012d22c54b00031f3ca78413cfe6ace8a8e807aa0bf736de12`)
passed this smoke with SQLite format 88 and dedicated PostgreSQL 16.4 on
the same Btrfs filesystem. Each store progressed from one to two to twelve
epoch-one acceptances with the same deployment incarnation and unchanged
earlier receipts. Both stores ended with the same eight object digests.
The body-marker DAG SHA-256 was
`c1ce88623ce9a1ce2113cb368dcbff3ca9971db361dac69459717996936e678e`.
On that wheel the focused installed controls also passed named stop/resume,
unconfigured PostgreSQL runner-loss holds and CAS drift refusal, and
configured PostgreSQL retry eligibility, exhaustion and loss.
No timed batch was collected. Raw evidence:

| Log under `/tmp/opencode/r32-json-resume.cOHLkS` | SHA-256 |
| --- | --- |
| `manifest.log` | `0a9d7f2d083713e24510c34c0dea2fbf743cf76ae569df395db7f994bafbebf9` |
| `paired-final.json` | `b79a922a1c46eedbd7982e9f77b2e51df3c8b72b6b457c1014e0982c07bdfc17` |
| `paired-final.log` | `698971be91d943eb0b26fb7c10adbe59081eeabc5f6b202f94ba9f7d4bd181ce` |
| `regressions.log` | `d8f9b81f0c31ea807734755e9bc1b129ab506f8c4551ec1faa584962a629d9c6` |

### Recorded correctness smoke

On the exact `f6ffb4bb` wheel (SHA-256
`23f129bd1a3cda405393cc64e67e43711b20a19e4f773b473e714fd1277d5b57`),
CPython 3.14.7 on Linux 6.18.48 x86-64/glibc 2.43, SQLite format 88 and
socket-only PostgreSQL 16.4 each accepted 12 first-attempt successes. Both
produced identical eight blob digests and encoded sizes (5,435–15,774 bytes)
and passed the completed-resume and offline inspection oracles. The 5 ms DAG
SHA-256 was `1b59a12c8b185655e955d7de045efebda564e58504c5963900eecf70d4028486`.
Both stores used the same Btrfs filesystem. SQLite's bounded layered run
preserved its first producer receipt and object with one attempt before and
after resume. PostgreSQL's layered bounded run exited 2 with no report and left
the empty SQL destination and CAS unchanged. Both named checks passed with
their original producer receipts. The maintained gates ran concurrently; no
timing comparison was made.

Local logs in `/tmp/opencode/r32-json.E6GDkW`:

| Log | SHA-256 |
| --- | --- |
| `manifest.log` | `457cda91aca0d76e7b1230cbea1820e4993dec47ca5423d04dbff99c5a8d19ed` |
| `layered-smoke.json` | `ff52877ec24f53cab934e58a26238e20097be52f454fd0057d077e4e7ac14375` |
| `layered-smoke.log` | `698971be91d943eb0b26fb7c10adbe59081eeabc5f6b202f94ba9f7d4bd181ce` |
| `sqlite-layered-resume.json` | `fe5274fd32542dd462d6b70b015de0c5094260e11da106e8f86ef8a917ab3940` |
| `continuation.log` | `eeec1138b066a2267f53e673f54011bfb31a5dc655989d2d60b385af1116d779` |

### Recorded 12-task timing batch

Driver `0011ea582618e5c5b6b85feb6e4d8ed25077f8ca` ran the command above
without `--smoke` on the exact `64176d06` CPython 3.14.7 wheel. All 20
samples verified first-attempt success, exact artifacts, unchanged
receipts on completed resume, and source-free inspection. One worker ran
each sample. The batch used SQLite format 88 WAL with `synchronous=FULL`
and dedicated PostgreSQL 16.4 with synchronous commits, `fsync`, and
`full_page_writes`. Both stores used the same persistent Btrfs filesystem.
The maintained gate had finished; ordinary host load remained (one-minute
load average 1.71 before sampling and 1.67 afterward).

| Backend | Requested sleep per task | Fresh run median (range) | Completed resume median | Source-free inspect median |
| --- | ---: | ---: | ---: | ---: |
| SQLite | 5 ms | 1.38 s (1.28–1.46) | 137 ms | 72 ms |
| PostgreSQL | 5 ms | 2.46 s (2.35–2.52) | 150 ms | 82 ms |
| SQLite | 150 ms | 3.33 s (3.26–3.37) | 126 ms | 71 ms |
| PostgreSQL | 150 ms | 4.44 s (4.10–4.60) | 136 ms | 75 ms |

Raw `observations.json` SHA-256:
`dc41282e0f65137925c11556795f244871218162bbeecaec5b0ad7f79e6dc8a1`.
There are five samples per backend and sleep duration, with normal,
unflushed host caches. This batch times completed resume. The deliberate
partial-stop checks above are separate correctness evidence.

## What the clocks include

- **Setup:** offline venv/wheel installation plus help checks; disposable
  PostgreSQL bootstrap to ready, including version and listen-scope checks;
  and per-sample directory/DAG creation plus empty database provisioning and a
  freshness check on PostgreSQL. SQLite expects its target file to be absent;
  its database creation is part of `flow run`. PostgreSQL's RustFlow schema
  and plan enrollment are likewise inside `flow run`; `CREATE DATABASE` is not.
- **Fresh process probes:** `python -I -B -c 'from flow_sdk.local import task;
  print("ready")'` and installed `flow --version`, through exit. The latter is
  the Python console's version path. Neither starts a task or is subtracted
  from run time. These are fresh processes with normal host caches.
- **Fresh useful completion:** `flow run` invocation through exit, including
  Python/CLI startup, plan validation, database opens and initialization, task
  process setup, body waits, native durable acceptance, report and teardown.
  This is not isolated claim latency, commit latency or a timed body. Useful
  throughput is three new completions divided by this elapsed time.
- **Warm retained readback:** a new CLI process runs exact completed `resume`
  and then, with the authoring source removed, `inspect`. Retained history and
  caches are available, but the CLI process itself starts fresh. Neither adds
  a task completion; these are latencies, not useful throughput.

The paths differ even with equal inputs: the installed SQLite SDK collects a
launch environment report on a fresh run. The dedicated PostgreSQL scalar
runner reserves one launcher and four socket owners for the single configured
worker (commands, renewal, acceptance and readback). The experiment does not
apportion wall time among those phases.

## Durability boundary

The match is **synchronous local commit**, with no replicas. In the exact
wheel's source, `SqliteTaskStore` selects WAL and sets `synchronous=FULL`
on each writable native connection. The post-run observer checks persistent
WAL mode and the selected wheel's native format; its SQLite connection-local synchronous
setting is not evidence about the writer. PostgreSQL reports `fsync=on`,
`synchronous_commit=on`, `full_page_writes=on`, no synchronous standby, and
checks that the invocation, attempt and acceptance relations are WAL-logged.
The exact wheel source also sets `SET LOCAL synchronous_commit TO on` on
native writes, including owned control writes. The driver checks that SQLite
and the PostgreSQL data volume use the same non-memory backing filesystem.
This matches the requested commit persistence settings, not write volume,
physical I/O, checkpoint behavior, or measured power-loss guarantees.

## Recorded run

Driver `6a31108cb0e10d0353aba70e1e842395f21cd4c6`; wheel source
`154b16d905e938f90b962b1f96fd825e2a52bdf8`; installed release binary
SHA-256 `5d6e7d342737060a0ba2c1ec1c5dedc90e15cc89202d25788be957544220743a`.
The wheel and companion source archive matched `SHA256SUMS`. CPython 3.14.7,
Linux 6.18.48 x86-64/glibc 2.43, Intel i9-13900K, 32 CPUs in client
affinity, and 65,588,308 KiB host memory. Host one-minute load average was 1.91
before and after sampling; the machine was not reserved or CPU-pinned.
Both stores were on Btrfs device `0:27` with `compress=zstd:3`. PostgreSQL
16.4 (Debian `16.4-1.pgdg120+2`) used cached image
`sha256:e62fbf9d3e2b49816a32c400ed2dba83e3b361e6833e624024309c35d334b412`,
`wal_sync_method=fdatasync`, `wal_level=replica`, `wal_compression=off`,
`shared_buffers=128MB`, `max_connections=100`, and no explicit Docker CPU or
memory limit. One task worker and a 30 s command watchdog were used throughout.

Offline installation and help checks took **2.082 s**; cluster start-to-ready
took **6.825 s**. Per-sample SQLite setup took 0.077–0.414 ms (no database
yet), and PostgreSQL setup took 239–356 ms (including `CREATE DATABASE`
and the freshness probe). Separate Python startup/import was 41.1 ms median
(33.4–49.6 ms); `flow --version` was 43.9 ms (42.6–50.7 ms).

All 20 fresh runs completed exactly the three expected scalars; all 20
completed resumes and all 20 inspections preserved their native receipts.

| Backend | Requested sleep per task | Fresh run median (range), ms | Useful completions/s median | Completed resume median, ms | Source-free inspect median, ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite | 5 ms | 432 (401–443) | 6.94 | 156 | 65 |
| PostgreSQL | 5 ms | 1,442 (1,314–1,453) | 2.08 | 207 | 68 |
| SQLite | 150 ms | 920 (873–940) | 3.26 | 163 | 67 |
| PostgreSQL | 150 ms | 1,916 (1,861–1,946) | 1.57 | 230 | 77 |

Raw durations in nanoseconds, in collection order:

```text
sample pair backend  sleep_ms  setup_ns   fresh_run_ns  resume_ns  inspect_ns
1      1    sqlite   5            137911     432040373  145693446    54547811
2      1    postgres 5         255916591    1453306855  225285368    66373863
3      1    postgres 150       330841439    1946236895  263915298    68962957
4      1    sqlite   150          413626     923546279  165584768    76720046
5      2    sqlite   150          120871     873012003  156851990    71909651
6      2    postgres 150       355825989    1880534293  229579255    76739846
7      2    postgres 5         266588835    1443715546  189896251    76863567
8      2    sqlite   5            242628     400629569  162617879    64094252
9      3    sqlite   5            100476     436758768  149320034    70055465
10     3    postgres 5         301069651    1442202362  204251739    68252434
11     3    postgres 150       315018882    1860871282  223069192    90288073
12     3    sqlite   150          397082     939875164  170430051    55543431
13     4    sqlite   150           76904     904443637  156628815    65996150
14     4    postgres 150       238721054    1916494532  245499124    76869353
15     4    postgres 5         270885070    1399810408  216581384    81907879
16     4    sqlite   5            210325     442859135  156042040    65031974
17     5    sqlite   5             78298     416610413  158530702    73953241
18     5    postgres 5         258773973    1313507959  207243251    61225776
19     5    postgres 150       322955730    1935715248  220359688    83931806
20     5    sqlite   150          171740     920178473  162812409    66900509
```

Raw startup pairs (`Python import`, `flow --version`, ns):
`(45177788, 43097957)`, `(41087456, 45488360)`, `(49574729, 42551368)`,
`(33446011, 50730615)`, `(36336136, 43856172)`.
Full local JSON, including native evidence and input digests:
`/tmp/opencode/r32-scalar-final.kwl0WT/observations.json`, SHA-256
`bee28dad999f103731c577ebcf9b2810f8b6755a6c4f7438c2425c01cf53346f`.

The numbers are descriptive of this machine and fixture. With five runs per
backend/duration, the median and range are useful context; p95 and p99 would
essentially describe the last sample. No tail, scale or general backend
performance claim follows. This does not measure CPU use, WAL traffic, queue
fairness, shared workers, artifact I/O, fault recovery or full M6-02.

## Format-80 development wheel

Driver `18f04cbd53d4b08fb4f2547a7007751c6bfe18b5` ran the same protocol
on the exact `3017174b` CPython 3.14 wheel and reran the `154b16d9`
format-79 control separately. Each cut passed 20 fresh runs, 20 exact
completed resumes, and 20 source-free inspections. The driver also refused
an unpinned wheel before starting a measurement.

| Backend | Sleep per task | Format-80 fresh median (range), ms | Completed resume median, ms | Source-free inspect median, ms |
| --- | ---: | ---: | ---: | ---: |
| SQLite | 5 ms | 413 (403–458) | 161 | 62 |
| PostgreSQL | 5 ms | 1,361 (1,303–1,404) | 223 | 77 |
| SQLite | 150 ms | 922 (886–938) | 166 | 64 |
| PostgreSQL | 150 ms | 1,840 (1,803–1,939) | 235 | 73 |

Format-79 control medians were 418/1,352 ms at 5 ms and 933/1,891 ms at
150 ms for SQLite/PostgreSQL. Keep the two runs separate: neither was
CPU-pinned, and caches were not flushed. With five samples per condition,
these numbers describe this fixture and do not establish an effect of the
format change or a support bound.

Raw JSON SHA-256: format 80
`0f10e74e8667e997371d3f7e9054c97b926e2b8e293f9baa6f6bdefe259b7e66`;
format 79 `04cceb6745622ef3a6634dcbd57ed1aec1a08c754cb859a512a0fd45bb5e5b80`.

## Integrated format-79 reproduction

The driver at `8d61567614f7014b23380d963bbc3c5224ebfcb9` repeated the same
20-run protocol on the same wheel. All fresh, completed-resume and source-free
inspection checks passed again. Fresh run medians were 419 ms and 1,361 ms
(SQLite and PostgreSQL, respectively) at 5 ms per task, and 913 ms and
1,915 ms at 150 ms per task. Keep the runs separate: host load differed and
neither run flushed caches. Reproduction JSON SHA-256:
`cbabb4c4904268e582b4a5f17f6604b40091d1bcbb685685707d39516df04b3b`.

## Maintained format-87 run: 48 managed-JSON tasks

The exact `044b7025` CPython 3.14.7 wheel ran with `--json-objects
--compare-worker-counts --json-width 16 --measure-postgres-wal`. Both
backends used synchronous commits: SQLite WAL with `synchronous=FULL`, and
dedicated PostgreSQL 16.4 with `fsync`, `synchronous_commit`, and
`full_page_writes` enabled. SQLite and the PostgreSQL persistent volume
were on the same Btrfs filesystem. Each of the 40 fresh runs verified
48 first-attempt successes, exact objects, and unchanged receipts and
reports after completed resume and source-free inspection.

Median elapsed times from five runs per condition:

| Backend | Workers | Body sleep | Fresh run | Completed resume | Source-free inspect |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite | 1 | 5 ms | 5.36 s | 192 ms | 75 ms |
| SQLite | 2 | 5 ms | 3.03 s | 202 ms | 71 ms |
| SQLite | 1 | 150 ms | 13.12 s | 199 ms | 70 ms |
| SQLite | 2 | 150 ms | 7.14 s | 185 ms | 70 ms |
| PostgreSQL | 1 | 5 ms | 6.86 s | 205 ms | 81 ms |
| PostgreSQL | 2 | 5 ms | 3.94 s | 228 ms | 80 ms |
| PostgreSQL | 1 | 150 ms | 15.06 s | 205 ms | 72 ms |
| PostgreSQL | 2 | 150 ms | 8.09 s | 211 ms | 84 ms |

PostgreSQL cluster WAL position did not advance in 17 of 20
completed-resume intervals and 19 of 20 source-free inspect intervals.
Nonzero advances were 128, 6,560, and 120,720 bytes on resume and 408 bytes
on inspect. These cluster probes cannot attribute writes. The measurements
describe this local fixture with unflushed caches; they do not qualify
distributed operation or latency tails.
