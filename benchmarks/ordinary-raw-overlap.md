# Installed ordinary microbatch: identical raw-artifact overlap

Opt-in R32-M6-02 evidence for the bounded intersection of the installed
SQLite and same-host PostgreSQL ordinary paths. This uses the raw graph from
the [PostgreSQL fixture](ordinary-postgres-microbatch.md) **on both backends**.
It does not reuse timings from that fixture or from the
[SQLite JSON fixture](ordinary-sqlite-microbatch.md). The earlier JSON and
raw workloads were not equivalent. This driver does not rerun the PostgreSQL
JSON refusal or establish support for that route.

The installed SDK runs byte-identical source from one generator: 18 tasks,
three layers of width six, two exact predecessor checks per non-root, requested
sleeps from 7 to 130 ms, and two configured local worker slots. Each consumer
checks both inputs are `bytes` with the expected SHA-256 before returning.
The first two layers emit twelve deterministic raw artifacts ranging from
64 to 2,048 bytes; the six sinks alternate exact `False` and `None`.
There are no task retries or task deadline overrides. Payloads are small and
repetitive by design: this is a raw-route calibration, not representative
bulk or scientific-object traffic.

## Reproduce

Use Linux x86-64, stock CPython 3.14 with `venv` and `pip`, and `findmnt`.
Provide the existing qualified CPython 3.14 `83816b9b` wheel and its exact
`SHA256SUMS`. Use a writable, owner-only scratch directory under `/tmp/opencode`.
No Cargo, release build, download, or registry is used.

```sh
art=/absolute/path/to/qualified/python3.14
wheel=rustflow_local_preview-0.1.0.dev0+g83816b9b2b087b5fc011152c9dfd87dc3ae5da06-cp314-none-linux_x86_64.whl
scratch=$(mktemp -d /tmp/opencode/rf-overlap.XXXXXX)

(cd "$art" && sha256sum -c SHA256SUMS) &&
  python3.14 -E -B tools/ordinary_raw_overlap.py \
    --wheel "$art/$wheel" --manifest "$art/SHA256SUMS" --temp-parent "$scratch" \
    > "$scratch/sqlite.json" 2> "$scratch/sqlite.log"
```

For the full overlap, run the same command with `--postgres` and separate
output paths (e.g. `paired.json` and `paired.log`). This runs a fresh SQLite
batch followed by a fresh PostgreSQL batch; it does not load the SQLite
calibration JSON. Only use `--postgres` when the host has headroom and a
cached `postgres:16.4` image on the local Unix Docker daemon. The driver
starts a separately named temporary container by cached image ID with
`--network=none --pull=never`, no published ports, a private Unix-socket bind
mount, and its own disposable persistent data volume (not tmpfs). It uses
and removes only its own cluster. SQLite-only does not access Docker.

Each backend installs into a fresh offline venv and verifies the installed SDK
and native executable against the pinned wheel. The driver verifies the wheel
and manifest before execution and after each backend. Each of three serial
repetitions per backend starts with a new DB and private empty CAS. No success
JSON is emitted if an oracle or fixture command fails; keep the command exit
status, JSON, and stderr log. Recheck `SHA256SUMS` afterwards if retaining the
source archive as provenance.

## What is comparable

- The same DAG, payloads, runtime and artifact are used in every sample.
  The driver checks one first-attempt successful acceptance, invocation and
  attempt per task in one run/revision, reconciles each worker with public
  reporting, and checks the exact local-CAS references, lengths, digests and
  bytes with no missing or extra blob. All observed samples must agree on
  semantic results and logical byte counts, not worker identities, receipt
  IDs, or scheduling order.
- The runner exits before a fresh inspect process. Source is removed and the
  CAS is moved away from the configured path. The reopened report and selected
  native rows, including bundle digests, must be unchanged. SQLite's pinned
  inspect opens read-only; its independent SQL probe opens `mode=ro`.
  PostgreSQL has no remaining runner connections to the sample database; the
  driver enforces its read-only transaction default before fresh inspect. This
  is application-stopped inspection, not a database crash or power-loss test.
- SQLite observes WAL and native format 70. Its writer connection uses
  `synchronous=FULL` and a 5 s busy timeout according to the exact pinned
  `crates/flow-store/src/native_task.rs`; a reader's connection-local setting
  is not evidence of writer durability. PostgreSQL checks observed
  `fsync`, `synchronous_commit`, and `full_page_writes` are on and records
  `wal_sync_method` and other settings. The pinned
  `crates/flow-store-postgres/src/lib.rs` forces `SET LOCAL synchronous_commit
  TO on` for native writes. Both bundle acceptance implementations call the
  shared `verify_durable` path in `crates/flow-store/src/native_artifacts.rs`
  to verify and sync the blob and its directories before acceptance.
  This records the durability settings and application persistence boundary;
  it does not assert equal physical media or failure behavior.
- Elapsed nanoseconds bracket the full CLI through exit (PostgreSQL's
  fixture also decodes captured command output). They exclude DB/container
  setup, offline install, probes and oracles, and combine startup/import,
  task work, CAS, durable commits and teardown. The 90 s command watchdog
  is not a task deadline. SQLite is embedded; PostgreSQL uses an already
  started same-host server. SQLite runs first, caches are not flushed, and
  first/later repetitions do not imply cold/warm equivalence. Other host
  activity was present. No ratios, speedup gates, or claims of tail latency
  or fairness are derived from the timings.
- SQLite's post-exit DB/WAL/SHM file lengths are not PostgreSQL's catalog
  sizes or cluster insert-LSN deltas. The latter can include server
  background activity, not just task transaction records, and do not measure
  allocated WAL or physical traffic. CAS counts file lengths; input counts
  logical bytes once per graph edge, not measured bytes read from media.

## Recorded overlap

Qualified wheel source `83816b9b2b087b5fc011152c9dfd87dc3ae5da06`,
wheel SHA-256 `a6690449a4e2d73db628ac9854ffbfedaafd341a371910bfcde277f9f5399bdd`,
native SHA-256 `af9b59ac20a19e0430392d1e391ad5a3f324b3b66f817732476c4c315f89ffae`.
DAG SHA-256 `a5374b05c9ee245f66001e1e09b85147189e4efcbb0fc980705fc9b99a58e36f`.
Driver SHA-256 `3a55198f2ab9d0d79565bc6ecb9103d3f3f2daf1f8ea33b46a8c83b52a401b97`.

CPython 3.14.7, Linux 6.18.48 x86-64/glibc 2.43, 32 available CPUs. SQLite
and CAS were on Btrfs with `compress=zstd:3`. PostgreSQL 16.4 Debian
`16.4-1.pgdg120+2` ran in image
`sha256:e62fbf9d3e2b49816a32c400ed2dba83e3b361e6833e624024309c35d334b412`,
with a local Btrfs data volume, `wal_sync_method=fdatasync`, `wal_level=replica`,
`wal_compression=off`, and no synchronous standbys. Data-volume mount options
were not separately inspected.

Each of the six measured runs passed: 18 first-attempt acceptances,
12 exact blobs totaling **8,320 bytes**, **16,640 logical input bytes** by
edge, and passive reopen with the same `False`/`None` sinks. SQLite's post-run
DB was 434,176 bytes with no remaining WAL/SHM files (not a WAL traffic
measurement). PostgreSQL's fresh DB was 7,664,099 bytes; after each run it was
9,810,403 bytes, including 1,269,760 bytes in native tables, indexes and TOAST.

| Batch | Repetition | Run ns | Inspect ns | Accepted by slot | PG insert-LSN span bytes |
| --- | ---: | ---: | ---: | --- | ---: |
| SQLite | 1 | 1,379,232,891 | 53,738,765 | 9 / 9 | — |
| SQLite | 2 | 1,378,965,925 | 67,721,006 | 8 / 10 | — |
| SQLite | 3 | 1,373,557,029 | 77,004,266 | 10 / 8 | — |
| PostgreSQL | 1 | 2,127,357,392 | 62,843,816 | 9 / 9 | 1,478,824 |
| PostgreSQL | 2 | 2,278,414,197 | 56,259,688 | 8 / 10 | 1,478,752 |
| PostgreSQL | 3 | 2,121,350,615 | 89,321,056 | 8 / 10 | 1,479,224 |

Raw local evidence: `/tmp/opencode/rf-overlap.rix103/paired.json` (SHA-256
`495a73b60fbabdd478fff700c09fe65c104f2e54e1b2400eafaeeddc2bb014e1`),
with `paired.log`, `provenance.log`, `headroom.log`, and separate SQLite-only
calibration in the same directory. The wheel and source archive verified
before and after. An invalid manifest refused before execution with no result.

This completes the bounded overlap, not R32-M6-02 or R32-WP16. The next
performance gate requires an equivalent representative payload set on
supported installed routes, controlled cache/load and durability, separate
startup/staging/commit/tail evidence, and same-durability worker-mode,
fairness and failure/takeover measurements. Neither an unsupported codec
route nor this small control can substitute for those observations.
