# Installed ordinary microbatch: same managed-JSON DAG

This is bounded R32-M6-02 workload evidence for the exact **`e996b11f`**
CPython 3.14 wheel. The earlier [PostgreSQL JSON refusal](ordinary-postgres-microbatch.md)
and [raw overlap](ordinary-raw-overlap.md) are historical results on older
artifacts, not observations for this cut. The earlier
[SQLite JSON microbatch](ordinary-sqlite-microbatch.md) supplies the workload,
not timings; neither the graph nor its payloads were reduced for PostgreSQL.

The installed `flow run` executes identical generated Python on each backend:
18 tasks, three layers of width six, and 24 edges. Lane `i` in each non-root
layer reads lanes `i` and `(i+1)%6` from the previous layer. The first two layers
each emit six strict JSON v1 objects, with a 16 MiB declared cap and actual
payloads of 4,096, 16,384, 65,536, 655,360, 1,048,576 and 2,097,152 bytes,
rotated by layer. These are deterministic, highly compressible ASCII strings,
not a model for all data. Every consumer validates both decoded predecessor
names, `False`/`None` markers and payload hashes before returning. The six
sinks alternate exact inline `False` and `None`. Requested body sleeps vary
from 7 to 130 ms. Both backends configure two local worker slots, no task
retry and no task deadline override.

## Reproduce

Use Linux x86-64, stock CPython 3.14 with `venv` and `pip`, `findmnt`,
and the local Unix Docker daemon with cached `postgres:16.4`. Do not run
against a shared qualification cluster. The reused installed recipe starts
its own short-lived container by local image ID with `--network=none
--pull=never`, no published ports, a private Unix socket and its own
disposable persistent local volume (not tmpfs). No download or build.

```sh
set -e
art=/tmp/opencode/r32-pg-resume-wheel.fCjKP8/artifacts
wheel=rustflow_local_preview-0.1.0.dev0+ge996b11f106188fd75e52e1137a1c0a8303e5269-cp314-none-linux_x86_64.whl
scratch=$(mktemp -d /tmp/opencode/r32-managed-json.XXXXXX)
(cd "$art" && sha256sum -c SHA256SUMS) > "$scratch/provenance-before.log"
python3.14 -EB tools/ordinary_json_overlap.py \
  --wheel "$art/$wheel" --manifest "$art/SHA256SUMS" --temp-parent "$scratch" \
  > "$scratch/observations.json" 2> "$scratch/fixture.log"
(cd "$art" && sha256sum -c SHA256SUMS) > "$scratch/provenance-after.log"
sha256sum "$scratch/observations.json"
```

The driver pins the manifest and wheel and verifies the installed SDK and
native binary against the wheel. Both serial batches use **one** offline venv.
Each of three repetitions per backend receives a fresh DB and empty private
CAS. SQLite runs first, then one already started PostgreSQL server serves
three distinct databases. The engine executes no tasks during inspection.

## Oracles and measurement boundaries

- The existing managed-result oracle verifies every CAS reference, length,
  digest and decoded value. The driver also checks the digest of the
  independently constructed exact JSON bytes and rejects extra blobs.
  Logical input bytes sum encoded predecessor lengths once per edge; they
  are not physical bytes read. Workers' receipt counts are not a concurrency
  trace or fairness statistic.
- Read-only native queries retain all 18 invocation, attempt and acceptance
  identities per sample, checking one successful first attempt per task in
  one revision, reconciled worker identity, no retries, and exact bundle
  hashes. PostgreSQL additionally verifies the tagged local-JSON plan bytes
  and invocation pins. The report and queried native rows must match across
  reopen within each sample. Across samples the logical byte/results evidence
  must match; backend-specific IDs are not compared.
- The run exits before a fresh `flow inspect`. The original source is removed
  and the configured CAS path is made unavailable; the driver verifies retained
  blob bytes separately. SQLite CLI inspection uses a read-only open; the SQL
  observer uses `mode=ro`. PostgreSQL must have no remaining run DB sessions;
  the fixture sets that database's default transactions read-only before
  inspection. This is application-stopped inspection, not recovery from a
  database crash, runner loss mid-attempt or host failure.
- SQLite observes format 70 and WAL. The writer's `synchronous=FULL` and
  5 s busy timeout are from the pinned source (`native_task.rs`), not reader
  PRAGMAs. PostgreSQL observes `fsync`, `synchronous_commit` and
  `full_page_writes` on, no synchronous standbys, and pins native transaction
  writes to `SET LOCAL synchronous_commit TO on` (`flow-store-postgres/src/lib.rs`).
  Both local-CAS routes verify and sync blobs and directories before accepting
  managed outcomes (`native_artifacts.rs` and the backend `bundle.rs`).
  These checks and settings establish comparable application persistence
  evidence, not equal physical durability.
- Raw elapsed nanoseconds separate offline install/help, interpreter metadata
  probe, PostgreSQL container/cluster startup and readiness, per-sample
  source/CAS setup (plus PostgreSQL DB creation and freshness check), CLI
  run and fresh CLI inspect. Native SQLite DB creation is **inside** `run`;
  PostgreSQL creates the empty DB **outside**, while its native schema
  initialization is **inside**. Both timed CLI calls include process start,
  exit and output capture/decoding. The run includes task imports, staging,
  codec work, CAS, native commits and teardown; the driver does not split
  these stages. Oracles, data-size queries and read-only preparation are
  outside the CLI timings. The 90 s command watchdog is not a task deadline.
- No cache flush, randomized ordering or controlled background load. First
  and later repetitions are labels, not cold/warm measurements. SQLite
  post-exit file lengths are not PostgreSQL catalog/TOAST sizes or cluster
  insert-LSN deltas; an LSN span can include PostgreSQL background activity
  and is not physical WAL I/O.

## Recorded observations

Wheel source `e996b11f106188fd75e52e1137a1c0a8303e5269`, release profile:

| Identity | SHA-256 |
| --- | --- |
| Wheel | `45052180aec81cf6cc123ed728eb961027972f8be23246f629d8e81ebf83b699` |
| Native executable | `44f276ae705b2397e285ee0fcc8ef11ff851f53922ec38d31fc15067fb882ef0` |
| Generated DAG | `e62449d49d16b5e1f475168a6de3ec7cc48711f1888c7197b3c3332daa518031` |
| Driver | `18c7f0578357955b1a04dc138a24fad74b35b13fac865f604bbf97f71155d1e6` |

CPython 3.14.7, pip 26.1.2, Linux 6.18.48-gentoo-dist-bin x86-64,
glibc 2.43, Intel Core i9-13900K, 32 CPUs in affinity. SQLite and CAS
were on Btrfs with `compress=zstd:3`. PostgreSQL 16.4 Debian
`16.4-1.pgdg120+2`, image
`sha256:e62fbf9d3e2b49816a32c400ed2dba83e3b361e6833e624024309c35d334b412`,
used a local Btrfs volume (its exact mount options were not measured),
`wal_sync_method=fdatasync`, `wal_level=replica`, `wal_compression=off`,
128 MiB shared buffers and 16 MiB WAL segments. Offline install/help took
2,087,703,880 ns, interpreter metadata probe 43,895,696 ns, and private
cluster/container creation through readiness 2,933,786,524 ns.

All six samples passed on the full graph. Each retained **18 first-attempt
acceptances**, **12 exact JSON blobs totaling 7,774,880 bytes**, and
**15,549,760 logical managed input bytes** by edge. Each encoded size
(4,152; 16,440; 65,592; 655,416; 1,048,632; 2,097,208 bytes) occurs twice.
Per-task retained bundle SHA-256 values also matched across the six recorded
samples; attempt and commit identities are execution-specific.
SQLite's post-run DB was 434,176 bytes with WAL/SHM paths absent.
PostgreSQL's pre-run DB was 7,664,099 bytes; post-run it was 9,826,787 bytes
including 1,286,144 bytes in native tables, indexes and TOAST, each repetition.

| Batch | Rep | Sample setup ns | Run ns | Inspect ns | Accepted slots 1 / 2 | PG insert-LSN span bytes |
| --- | ---: | ---: | ---: | ---: | --- | ---: |
| SQLite | 1 | 158,719 | 1,488,832,996 | 57,857,002 | 9 / 9 | — |
| SQLite | 2 | 86,182 | 1,413,481,546 | 53,035,867 | 10 / 8 | — |
| SQLite | 3 | 63,139 | 1,438,864,301 | 51,854,589 | 8 / 10 | — |
| PostgreSQL | 1 | 156,622,234 | 2,969,356,015 | 67,575,488 | 8 / 10 | 1,479,680 |
| PostgreSQL | 2 | 294,501,931 | 2,998,528,646 | 62,994,568 | 9 / 9 | 1,480,768 |
| PostgreSQL | 3 | 190,304,762 | 2,433,298,233 | 68,914,296 | 8 / 10 | 1,480,008 |

Raw local evidence: `/tmp/opencode/r32-managed-json.9aI2Zg/observations.json`
(SHA-256 `04c984c85df0f02b2d22ff6aca014381517fbb67eabfa392606bad1e4b4c43e5`).
It includes each task's exact artifact length and digest, first-attempt native
receipt and bundle hashes, worker and report identities, pre/post storage and
the full settings and driver-input hashes. The directory also holds fixture,
headroom and before/after artifact checksum logs.

An exploratory run with a mistakenly created `0755` CAS root received exit
2, empty stdout, and `flow-local: local artifacts require an exact artifact-enabled plan and verified bytes in a trusted root`.
The pinned CAS requires an owner-only `0700` root. The private-root retry
and all recorded runs used the **unchanged** graph; this was a setup refusal,
not a finite payload or topology limit.

These data support installed same-host managed-JSON logical parity and
stopped-runner reopen for this one graph, artifact and environment. They do
not establish speedup, equal durability, controlled startup/codec/stage/commit
costs, latency tails, worker-policy fairness/takeover or independent-host
behavior. They do not close R32-M6-02 or R32-WP16, and do not transfer to a
newer wheel or source cut.
