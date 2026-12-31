# Installed PostgreSQL microbatch: JSON parity refusal and raw-byte control

This opt-in R32-M6-02 fixture attempts the exact [SQLite baseline DAG](ordinary-sqlite-microbatch.md)
on the installed ordinary PostgreSQL route. On the qualified `83816b9b`
CPython 3.14 wheel, **the codec-managed JSON baseline is unsupported**. The
public CLI exits 2 with:

```text
rflow: output_codec requires unconfigured SQLite run or resume with --artifact-root
```

The fixture requires empty stdout, an unchanged logical dump of the fresh
database, and an empty CAS. This is the installed SDK's route check in
`python/flow_sdk/local.py` at that cut; the native `Args::Execute` path in
`crates/flow-cli/src/bin/local_preview/runner.rs` independently rejects an object
plan on PostgreSQL before opening the endpoint. Native/private object fixtures
do not establish installed support.

The same invocation path **does** run a smaller raw-`bytes` DAG with local CAS.
This positive control keeps the topology, task names, sleep schedule and sink
values: 18 tasks, width six, three layers, two checked inputs per non-root, and
7–130 ms requested sleeps. It uses the already-installed raw-artifact route,
with variable payloads from 64 to 2,048 bytes, **not** JSON objects from 4 KiB to
2 MiB. The two producer layers return bytes; the six sinks retain alternating
`False` and `None`. Every consumer checks the type and digest of both exact
predecessor byte strings. These repetitive ASCII payloads are deterministic
fixture data, not representative traffic. Neither data points nor failures
from these different workloads can establish a backend speed difference.

## Reproduce

Run from the checkout on Linux x86-64 with stock CPython 3.14 (`venv` and `pip`),
`findmnt`, a short private local scratch path, and an existing cached
`postgres:16.4` image on the local Unix Docker daemon. No build or download is
performed. Supply the existing qualified wheel and its companion manifest:

```sh
art=/absolute/path/to/qualified/python3.14
scratch=$(mktemp -d /tmp/opencode/rf-pg-microbatch.XXXXXX)
(cd "$art" && sha256sum -c SHA256SUMS) &&
  python3.14 -B tools/ordinary_postgres_microbatch.py \
    --wheel "$art"/rustflow_local_preview-0.1.0.dev0+g83816b9b2b087b5fc011152c9dfd87dc3ae5da06-cp314-none-linux_x86_64.whl \
    --manifest "$art/SHA256SUMS" --temp-parent "$scratch" \
    > "$scratch/observations.json" 2> "$scratch/fixture.log"
```

The driver checks the manifest and exact wheel SHA-256
`a6690449a4e2d73db628ac9854ffbfedaafd341a371910bfcde277f9f5399bdd`
before installation and again after collection. It uses the installed
PostgreSQL fixture's offline venv installer and verifies the installed SDK and
native executable against the wheel. It starts a fresh container by cached
image ID (`--pull=never`, `--network=none`), with a private socket bind mount
and its own anonymous Docker data volume, not tmpfs. Trust authentication is
restricted to this throwaway socket fixture. No host port or shared database
is used. A failed command or oracle emits no success JSON and is not retried.
The fixture removes only its own container, volume and temporary directories.
Keep the JSON and log; the command's exit status matters.

## Measurement and correctness boundary

- The refusal and each of three serial control repetitions have independently
  named fresh databases and empty private CAS roots. Each control uses two
  configured workers. `run_ns` and `inspect_ns` measure the separate CLI calls
  through exit, excluding setup, SQL probes and checks. Run covers startup,
  import, tasks, byte staging, acceptance and teardown together. The first
  control follows preflight; later controls may benefit from shared caches.
  No caches are flushed and the 90-second watchdog is not a task deadline or
  performance threshold.
- After each run exits, the oracle checks that no other session remains on its
  database. It removes the source, moves CAS away from its configured location,
  and runs fresh metadata-only inspect with the DB defaulting to read-only
  transactions. The report must match and the selected SQL rows must be
  unchanged. Read-only SQL independently records invocation, attempt, worker,
  and acceptance evidence: one epoch-1 completed attempt and successful
  receipt per task in a single run/revision, with the reported worker joined
  to its accepted attempt. The result oracle checks the scalar types, exact
  referenced blob paths, lengths, digests and bytes, with no extra blob files.
- The JSON records observed settings via PostgreSQL, including `fsync`,
  `synchronous_commit`, `full_page_writes`, `wal_sync_method`, and
  `synchronous_standby_names`. The audited native write transaction in
  `crates/flow-store-postgres/src/lib.rs` additionally sets
  `SET LOCAL synchronous_commit TO on`. PostgreSQL's bundle acceptance in
  `crates/flow-store-postgres/src/bundle.rs` calls durable local artifact
  verification: `crates/flow-store/src/native_artifacts.rs` verifies and syncs
  the blob and its namespace/root directories. This is an engine-stopped
  application reopen with the database service still running, not a
  PostgreSQL crash, power-loss, or independent-host recovery test.
- `database_bytes` is `pg_database_size`, including the fresh catalog baseline.
  `native_relation_total_bytes` sums `pg_total_relation_size` for native tables
  including their indexes and TOAST. `wal_insert_lsn_span_bytes` is the
  cluster-wide insertion LSN difference bracketing the run (including any
  concurrent PostgreSQL background activity), not allocated WAL files or
  measured durable-media traffic. CAS bytes are file lengths and input bytes
  are counted once per dependency edge, not physical reads.

This fixture does not establish equal durability across backends, phase or tail
latency, general fairness, recovery, a speedup, or broader installed object
support. It adds no CI gate.

## Recorded run

CPython 3.14.7, Linux 6.18.48 x86-64/glibc 2.43, Intel i9-13900K
(32 available CPUs), CAS on Btrfs with `compress=zstd:3`. The
qualified wheel and source archive both matched `SHA256SUMS` before and
after the run; installed native SHA-256 was
`af9b59ac20a19e0430392d1e391ad5a3f324b3b66f817732476c4c315f89ffae`.
PostgreSQL 16.4 (Debian 16.4-1.pgdg120+2) used image ID
`sha256:e62fbf9d3e2b49816a32c400ed2dba83e3b361e6833e624024309c35d334b412`.
The server reported `fsync=on`, `synchronous_commit=on`,
`full_page_writes=on`, `wal_sync_method=fdatasync`, `wal_level=replica`,
`wal_compression=off`, and no synchronous standbys.

The JSON graph refused as above. All three independent raw-byte controls
passed the read-only reopen and first-attempt oracles. Every control retained
8,320 bytes in 12 CAS blobs and consumed 16,640 logical input bytes by graph
edge. The fresh database size was 7,664,099 bytes in each control.

| Control | Run (ns) | Inspect (ns) | Accepted by slot | Post-run DB bytes | Native relation bytes | WAL LSN span (bytes) |
| --- | ---: | ---: | --- | ---: | ---: | ---: |
| First | 2,067,875,424 | 61,869,278 | 9 / 9 | 9,810,403 | 1,269,760 | 1,479,448 |
| Second | 2,143,742,197 | 55,414,922 | 9 / 9 | 9,851,363 | 1,310,720 | 1,478,824 |
| Third | 2,214,019,378 | 58,419,623 | 10 / 8 | 9,810,403 | 1,269,760 | 1,478,824 |

Raw local evidence: `/tmp/opencode/r32-pg-microbatch-83816b9b.JThkxX/observations.json`
(SHA-256 `959ee87b68bb49456ba50b0d19b2f1f32f5db8effe4c80ec9322887bfa2a020c`),
with `fixture.log` and `provenance.log` in the same directory. The JSON includes
the precise DAG and driver hashes, independent database identities, observed
server settings, and per-repetition retained rows and counts.

## Source-built strict JSON v1 successor boundary

R32-M2-02 adds a PostgreSQL/local-CAS input to the existing ordinary runner,
not another benchmark engine. `PostgresTasks::submit_local_json_plan` accepts a
fresh unconfigured graph using only built-in JSON v1 descriptors and inline
scalars. The existing immutable plan row stores the canonical descriptor
prefixed with `rustflow/pg-local-json/v1` and a NUL byte. Its SHA-256 digest
is pinned in the row and each invocation's output contract. Readback checks
both identities; the unprefixed S3 encoding and its descriptor digest
remain unchanged. This route does not authorize shared S3. Managed bytes are bounded by
the retained codec limit, not the raw control-frame bytes limit. Verified CAS
bytes and the native fence are both required for fresh acceptance; exact
receipt replay and passive inspection do not require the bytes.
The fixture is same-host and uses the existing bounded local PostgreSQL
attempt window and an operator-owned CAS. It is not a renewable-lease,
independent-host, restore, or crash-durability result.

To exercise the consumer boundary with a source-built engine and stock Python:

```sh
scratch=$(mktemp -d /tmp/opencode/rf-pg-json.XXXXXX)
export TMPDIR="$scratch" CARGO_TARGET_DIR="$scratch/target" CARGO_BUILD_JOBS=1
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
cargo build --locked --offline -p flow-cli --bin flow-local
cargo test --locked --offline -p flow-cli --bin flow-local --no-run \
  >"$scratch/build.log" 2>&1
# Use the exact test executable printed by Cargo, not target/debug/flow-local.
test_binary=$(sed -n 's/.*Executable unittests .* (\(.*\))/\1/p' "$scratch/build.log")
python3.14 -B tools/ordinary_postgres_json_fixture.py "$test_binary" \
  --source-native "$CARGO_TARGET_DIR/debug/flow-local" --temp-parent "$scratch"
```

The fixture runs the same generic ordinary worker loop in a two-worker
candidate, plus explicit attempt-boundary cases. The stock SDK decodes `False`
from the producer and returns an exact JSON value containing `null` and a 4 KiB
field. It checks pinned predecessor and accepted receipt metadata, removes CAS
from its configured location for read-only inspection after workers stop,
and demonstrates exact replay without the producer blob. Changed bytes of the
same length refuse before consumer execution; cancellation after staging
refuses the stale fence. Neither case fabricates a successful receipt. The
fixture removes the local tag and adds it to an untagged S3 plan, checking
that retained inspection and replay refuse both with the original digest
and with the substituted provider's digest. Fresh failure acceptance also
refuses a stripped tag. The fixture faults a disposable row as admin; the
normal immutability trigger remains in place.

The source-built CLI and SDK run the same public fresh selector
(`run --postgres --artifact-root`) over the existing engine and compare exact
accepted bytes, independently computed provider pins, and read-only reports
with the engine stopped. SDK and direct native refusal controls check the
unsupported execution routes before connecting or initializing CAS. Object
restore is also refused. This is not matching installed wheel evidence and
does not replace the historical installed refusal or qualify parity or
performance.

For continuation, the same fixture interrupts a real one-worker public run
while a barrier task is dispatched, after a JSON producer is durably accepted
and before the ready consumer is claimed. One database uses public cancellation
before runner loss; the other loses the runner with a live, unresolved attempt
and lets native expiry hold it. Fresh CLI and SDK processes resume the exact
source and verify the original producer receipt and bytes, one consumer
attempt, no repeated body, and no execution of the held task's dependent.
Changed source/descriptor, an exact-source shared-provider plan, and
missing or same-length corrupt local bytes are refused without durable state
changes. Passive inspection reproduces the exact resumed report after source and
CAS removal with no engine sessions and a read-only database. The positive
frontier is not seeded; only the wrong-provider control uses the native fixture.
Matching clean installed CLI/SDK qualification is still required.
