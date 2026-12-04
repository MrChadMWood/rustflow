# Finite installed SQLite microbatch baseline

This opt-in observation for [the portable microbatch contract](../docs/architecture/initial-release.md#portable-microbatch-processing-and-reproducible-failure-testing-2-december-2026)
is a local baseline for R32-M6-02, not a qualification gate. The default is
observation-only; the [worker-count control](#one-vs-two-worker-control) is
separate and opt-in. Unlike the predecessor capacity budget sweep, both run the public
`flow run` and `flow inspect` entry points from an already qualified wheel.
It reuses the [object workload](ordinary-object-workload.md) DAG generator and
result oracles without using its tracing, resume or fault modes.

## Reproduce

Use Linux x86-64, stock CPython 3.14 with `venv`, `findmnt`, and a private
scratch parent on a supported local filesystem. Supply the existing qualified
CPython 3.14 release wheel for `41d6baa843cc3c7eeea44d9bfb38057193f5149a` and
its companion `SHA256SUMS`. From the checkout:

```sh
art=/absolute/path/to/qualified/python3.14
scratch=$(mktemp -d /tmp/opencode/rf-sqlite-microbatch.XXXXXX)
(cd "$art" && sha256sum -c SHA256SUMS) &&
  python3.14 -B tools/ordinary_sqlite_microbatch.py \
    --wheel "$art"/rustflow_local_preview-0.1.0.dev0+g41d6baa843cc3c7eeea44d9bfb38057193f5149a-cp314-none-linux_x86_64.whl \
    --manifest "$art/SHA256SUMS" --temp-parent "$scratch" > "$scratch/measurements.json"
```

The driver checks the wheel bytes independently against both the manifest
entry and the qualified digest
`f022b74086be19d064ec2a5184d6ba1d6d61bbcbacba907885912f341390c5fe`. It installs
offline into a fresh venv outside the checkout and checks the installed SDK
and native bytes against the wheel. It builds nothing and cleans its private
directories; preserve the JSON as evidence. A failed command or oracle yields
no timing report and is not retried. The command watchdog bounds each run and
inspect invocation; it is not a performance limit or a task deadline.

## Work and measurement boundary

Three serial repetitions each start with a fresh DB, local CAS and ordinary
run using two workers. There are 18 tasks in three layers of width six. The
two producer layers each return six structured JSON objects with payloads
from 4 KiB to 2 MiB; all twelve are managed CAS results, including the small
ones. Every non-root reads two predecessors and verifies their decoded
content. The six sinks retain alternating `False` and `None`. Task bodies mix
requested real sleeps of 7–130 ms with generating or hashing bytes; the JSON
retains the exact workload and settings. The deterministic ASCII payloads are
compressible fixture data, not a production byte distribution.

- `run_ns` is elapsed CLI time, including startup/import, graph submission,
  task processes, body work, codecs, artifact I/O, durable acceptance and
  teardown. `inspect_ns` is a separate fresh CLI process after run exits.
  Provisioning, snapshots and verification are outside both timings. No
  subprocess tracing, cache flushing or host isolation is used. The first
  repetition follows preflight; the later two may benefit from host caches.
- After run exits the driver snapshots file lengths. Fresh inspect must agree
  with run, and the oracles require one first-attempt success receipt per
  task in one revision, exact scalar types, and the correct referenced object
  lengths, digests and decoded bytes. The report accounts for managed input
  bytes once per graph edge, not physical reads. File lengths are not
  allocated blocks, WAL traffic, or bytes written to durable media. Absent
  WAL/SHM after exit does not mean no WAL traffic.
- Durability is **pinned by the exact wheel and audited source**. At that cut
  `crates/flow-store/src/native_task.rs` sets SQLite writer `synchronous=FULL`
  and WAL (format 70). `native_artifacts.rs` verifies and syncs staging,
  links without replacement, and syncs the object and namespace/root
  directories; `native_task/bundle.rs` performs durable artifact verification
  before SQLite acceptance. The read-only oracle observes persisted WAL
  mode; it does not use a reader's connection-local `synchronous` as
  evidence of writer policy. These are engine-stopped retention checks, not
  a power-loss test.

This baseline does not isolate claim, body, commit or codec times, estimate
tail percentiles, or test mixed-load fairness, renewal/loss recovery,
PostgreSQL, or another durability setting. Do not infer an optimization gain
from these samples. A comparison needs equivalent work and oracles, verified
equal writer and object durability, matched environments and a separate
sampling plan.

## Recorded run

CPython 3.14.7, Linux 6.18.48 x86-64, glibc 2.43, Intel i9-13900K (32
available logical CPUs), Btrfs with `compress=zstd:3`. The wheel and source
archive both passed the qualification artifact manifest check. The installed
native executable had SHA-256
`25180ab1ff91028ed9357e3ae548684d6b78703d171ed5ee0a1b17a5ff019221`.

| Repetition | `flow run` (ns) | `flow inspect` (ns) | First-attempt successes |
| --- | ---: | ---: | ---: |
| First | 1,604,856,542 | 61,429,566 | 18 |
| Second | 1,611,265,988 | 52,421,600 | 18 |
| Third | 1,564,583,312 | 60,908,623 | 18 |

Each repetition recorded nine accepted tasks on each worker, 7,774,880
retained managed bytes in 12 objects and 15,549,760 managed input bytes
counted by graph edge. After run exit, the SQLite file measured 434,176
bytes and neither the WAL nor SHM file was present.

## One vs. two worker control

Use the same 18-task graph, generated DAG bytes, result checks and installed
CLI as the baseline, but pin both arms to the qualified
`4cf3c53b62e56c694b6947f674584b3860bc2b05` wheel and stock CPython **3.14.7**
on Linux x86-64. This does not replace the default two-worker baseline or
change the fixture and constants used by the PostgreSQL comparisons.

```sh
art=/absolute/path/to/qualified/4cf3c53b/python3.14
scratch=$(mktemp -d /tmp/opencode/rf-sqlite-worker-control.XXXXXX)
(cd "$art" && sha256sum -c SHA256SUMS) &&
  python3.14 -B tools/ordinary_sqlite_microbatch.py --worker-control \
    --wheel "$art"/rustflow_local_preview-0.1.0.dev0+g4cf3c53b62e56c694b6947f674584b3860bc2b05-cp314-none-linux_x86_64.whl \
    --manifest "$art/SHA256SUMS" --temp-parent "$scratch" > "$scratch/measurements.json" &&
  (cd "$art" && sha256sum -c SHA256SUMS)
```

- One offline venv and eight fresh private DB/CAS pairs on the same filesystem.
  Four serial pairs alternate arm order (`1,2` / `2,1` / `1,2` / `2,1`).
  The only run setting changed between arms is `--workers`. No cache flush,
  host isolation or workload retries; first-in-batch is not a cold-start claim.
- Both arms take the same SQLite writer path at the pinned source: format 70,
  WAL with `synchronous=FULL` and a five-second busy timeout. They also take
  the same managed JSON CAS path (verified and synced staging, no-replace
  publication, object and directory sync before SQLite acceptance). Each
  stopped-runner DB independently shows WAL and format 70; writer
  `synchronous` is verified from the pinned source, not a reader pragma.
- `startup_import_ns` measures a separate fresh Python process importing the
  SDK task API, not worker readiness or an isolated phase of `flow run`.
  It runs before every sample, may warm file caches, and is not included
  in `run_ns`. Run still includes its own startup/import and teardown.
  `inspect_ns` measures a separate metadata-only CLI reopen after the runner
  exits. No task-body tracing; a read-only query after both CLI exits maps
  native accepted attempts to logical worker slots, outside the timings.
- The reopened report must exactly match its own run report. Each sample
  verifies one successful first-attempt receipt for each of 18 tasks in one
  revision. Comparison across samples uses logical results and retained blob
  digests/lengths, not run-scoped receipt IDs or CAS locators. The raw JSON
  preserves the per-task receipts and worker assignments, exact inline
  values, and per-task digests and lengths. The driver cleans temporary
  DBs/CAS after verification.

### Recorded control (4 December 2026)

Linux 6.18.48 x86-64, glibc 2.43, Intel i9-13900K (32 logical CPUs in the
affinity mask), Btrfs `compress=zstd:3`. Shared host: OS 1/5/15-minute load
averages were about `4.02/3.93/2.96` before and `3.85/3.90/2.98` after the
sample batch. Qualified wheel and source archive matched `SHA256SUMS` before
and after. DAG SHA-256:
`e62449d49d16b5e1f475168a6de3ec7cc48711f1888c7197b3c3332daa518031`.

| Pair / order | Workers | Startup/import (ns) | `flow run` (ns) | Stopped `flow inspect` (ns) | Accepted by slot 1 / 2 |
| --- | ---: | ---: | ---: | ---: | --- |
| 1 / 1 | 1 | 39,511,924 | 2,611,232,635 | 55,897,062 | 18 / — |
| 1 / 2 | 2 | 39,925,038 | 1,612,413,618 | 80,758,362 | 9 / 9 |
| 2 / 1 | 2 | 35,882,656 | 1,591,996,866 | 53,324,034 | 9 / 9 |
| 2 / 2 | 1 | 34,792,445 | 2,636,119,978 | 64,019,469 | 18 / — |
| 3 / 1 | 1 | 41,769,219 | 2,771,848,325 | 55,602,372 | 18 / — |
| 3 / 2 | 2 | 39,010,365 | 1,654,296,868 | 51,137,134 | 8 / 10 |
| 4 / 1 | 2 | 38,610,836 | 1,607,639,021 | 56,652,691 | 9 / 9 |
| 4 / 2 | 1 | 38,061,455 | 2,833,113,154 | 52,848,852 | 18 / — |

All eight runs had 18 first-attempt successes, the same 12 managed results
(7,774,880 exact encoded bytes, 15,549,760 bytes counted by incoming graph
edge) and identical alternating `False`/`None` sinks after reopen. Full local
evidence: `/tmp/opencode/r32-window3-sqlite-worker-baseline.dKHNN6/measurements.json`
(SHA-256 `0f68d226b127bd112f536719153adb7a49e6807b5399b85f18693db8bf9d3410`).

Both slots accepted work in every two-worker sample, and `flow run` took less
elapsed time with two workers in each of these four pairs. This is an
observation for this fixture and host, not a general speedup, scaling,
fairness, independent-host or power-loss result. It does not isolate startup
of native workers, commit, codec or tail costs, or compare with PostgreSQL.
