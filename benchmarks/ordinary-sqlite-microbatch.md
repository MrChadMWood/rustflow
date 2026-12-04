# Finite installed SQLite microbatch baseline

This opt-in observation for [the portable microbatch contract](../docs/architecture/initial-release.md#portable-microbatch-processing-and-reproducible-failure-testing-2-december-2026)
is a local baseline for R32-M6-02, not a qualification gate or an optimization
comparison. Unlike the predecessor capacity budget sweep, it runs the public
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
