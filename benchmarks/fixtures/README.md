# Prespecified performance fixtures — reference inputs, not acceptance results

PB-22's immutable `pb22-v7.json` contains a complete 100-unit definition, exact
baseline/current payload/result digests and source/method/reader bindings. Its
derived fixture identity excludes only the derived identity field itself. Current
draft V10 pins that identity and native checking verifies the actual artifact and
source bytes. Definition, cost or method changes require a new revision.

```sh
target/debug/xtask performance-fixture identity
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_pb22_fixture.py -v
```

Create-only preparation supports `tools/prepare_pb22_fixture.py --binary
target/debug/xtask --case-root target/<new-case-directory>` and then native
`performance-fixture check --input <case>/case.json --evidence-root <case>
--document-fixture`. It produces actual retained bytes with independently checked
Python/native SHA256 outputs and explicitly synthetic acceptance/check metadata.
There are no native worker/scheduler runs in this preparation.

The fixed 1/2/3/4 round cycle totals 250 rounds and 1,040,000 hash bytes; the 80
eligible tasks contain 200 rounds and 832,000 bytes. These are declared work
units, not measured CPU. No validation/IO/worker/coordinator cost is erased and
no work fraction becomes a 3x speedup claim. See [the exact fixture contract](pb22-v1.md)
and [scoped self-review](../../qualification/reviews/LF-T044/pb22-fixture-review.md).

The oracle reports WOULD_REUSE/WOULD_EXECUTE/WOULD_VALIDATE/WOULD_BLOCK and reasons
for all 100 slots. Changed checks do not rerun unchanged computation or pretend
validation passed. Missing/corrupt outputs, scope/input changes and opaque
dependencies cannot be hits; unknown effects/stale baseline/current failed checks
block. Only genuine ENOENT becomes unavailable output; unsafe paths, links and
FIFOs reject. It reads at most 4096 bytes per input/64 per output, with bounded
JSON and shared read work. No task body is invoked by checking.

Twelve native controls cover 80%, partial/all-miss, check/scope mutations,
availability/integrity, forged self-rehashed output, success-only records,
uncertain effects, stale selection, count/input mutation and unsafe output types.
Every result denies execution authority, native reuse and performance
qualification. Actual LF-T016 reuse, managed results/checks, matched forced-full/
reuse trials, final-output equality and all costs remain required. All eight
budget reference identities are pinned; real baseline/machine/target/seed approvals remain unresolved;
this definition does not close B01/B02 or PB-22.

## Startup budget component and cache probe

`startup-v2.json` pins the [startup contract](startup-v1.md), actual constant
bootstrap/counter sources, timing/trace code and read-only cache-preparation
implementation. Primary uninstrumented --help/--version are a proposed paired
two-fresh-process block whose maximum latency cannot hide a slow command in a
pooled population. JSON/profiling/alias diagnostics remain separate. This exact
primary/secondary boundary still needs prospective review and approval.

```sh
target/debug/xtask performance-fixture startup-identity
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_startup_cache.py -v
```

The candidate Python cache helper discovers executable/PT_INTERP and selected
regular-file startup inputs from a successful trace, then performs bounded reads,
SHA256 and real mmap/mincore snapshots. It owns/closes mappings and descriptors.
Snapshots are instantaneous, not locked residence. Nonowned readonly mappings can
have kernel-masked all-one page vectors; the helper conservatively marks their
residency UNVERIFIABLE. Discovery hashing/preparation costs are disclosed and no
input file bytes are modified. No global cache eviction/cold claim, ownership or
privilege changes, hidden service or tracer installation is used.

Seven real controls cover owned and nonowned files, wrong bytes, aliases/FIFOs,
limits/deadline, actual FD/mapping cleanup, invalid ELF/trace and actual native
interpreter/loader discovery. The helper always denies warm/cold qualification.
Existing uncontrolled-cache pilots retain their labels. Per-sample pre/post
regime validation, major/minor fault/IO retention and an approved confirmation
driver remain required; post-launch failures/misses/tails cannot be silently
filtered. Full PB-01 still needs LF-T008/LF-T042 and real target/install evidence.

## PB-02 planning reference

`planning-v5.json` pins the [exact graph and reference contract](planning-v1.md):
10,000 nodes, 20,000 sorted edges, version images and a cut-bound synthetic delta
index. A tail seed affects exactly 100 nodes; a root seed affects all 10,000.
Unchanged, sparse, dense and explicit controls compare native reference BFS with
full recomputation and an independently constructed Python parent oracle.

```sh
target/debug/xtask performance-fixture planning-identity
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_pb02_fixture.py -v
```

Create-only `tools/prepare_pb02_fixture.py --binary target/debug/xtask --case-root
target/<new-case-directory> --history-records 1000000` materializes actual history
bytes, not just a declared count. Native `performance-fixture planning-check
--input <case>/case.json --evidence-root <case> --document-fixture` verifies all
rows. Fixture admission reads and adjacency construction remain separately
reported: zero incremental reference history visits never means zero inclusive
query work. Ten controls cover corrupted history, stale cuts/projectors, omitted
seeds, mislabeled scenarios, graph mutation, bounds and unsafe paths. No command
implements a native plan, native fact cut, indexed-query efficiency or execution
authority. Prior source-pinned manifests and unapproved protocols remain retained.

## 100-node coordinator proposal and RSS observer

`coordinator-v5.json` pins the [100-node reference](coordinator-v1.md), native
definition, deterministic Python preparer and bounded Linux memory observer. Ten layers, 900 edges,
100 required payload/results/checks and proposed fresh-worker concurrency two
make the small workload concrete. Native lifecycle is NOT_RUN; this definition
is bound to draft V10 and does not qualify full PB-05 or the coordinator budget.
The original Python-only `coordinator-v1.json` remains retained.

```sh
target/debug/xtask performance-fixture coordinator-identity
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_memory_observer.py -v
```

`benchmarks/memory/linux_memory.py` samples explicit PID/start-tick inventories
through bounded Linux smaps-rollup reads, retains identity failures/raw windows,
reports coordinator/worker/helper/browser census memory and the observer's own
RSS/CPU separately. Nine controls include real touched/released memory witnesses,
stale/dead PIDs, missing-member gaps, noncoincident peaks and bounded reads/FD
cleanup. A census sum is skewed, shared-page-counting and incomplete; it never
becomes a simultaneous complete-tree peak. Between-scan peaks and transient
children require a separately qualified mechanism. The sampler denies budget
eligibility and performance qualification.

Native protocol validation checks the full compiled definition, fixture identity
and source bytes. Rehashing changed topology, omitted checks or a falsely
budget-eligible observer still rejects with STALE_COORDINATOR_FIXTURE_ARTIFACT.
Create-only `tools/prepare_native_coordinator_fixture.py --binary
target/debug/xtask --out benchmarks/fixtures/coordinator-v5.json` verifies native/
independent-Python agreement before writing; it refuses an existing artifact.

## PB-14 actual reference bytes

`handoff-v4.json` pins the [reference method](handoff-v1.md), native identity,
recorded full-file digests and bounded real-file generator/verifier. The original
Python-only v1 definition stays retained. Primary volumes are exactly 1 MiB and 5 GiB. The full-size
progress recorder physically writes both volumes, reopens and verifies all bytes,
then rereads with a distinct FileIO loop and observes owned-inode cleanup. The
separate reader shares the hashlib backend; all additional read/hash/CPU costs
are retained. The word-repetition pattern is compressible, so actual logical
bytes do not establish equal physical allocation or storage bandwidth.

```sh
target/debug/xtask performance-fixture handoff-identity
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_handoff_fixture.py -v
```

Twelve controls include a real final-writer mutator and two competing create-only
writers, independent exact pattern bytes, high block ordinals, size/digest/order
corruption, unsafe files, FD cleanup and changed-inode cleanup refusal. Ordinary
tests use small controls and 1 MiB; only the progress recorder performs the real
5 GiB reference pair. No skipped 5 GiB test is represented as a pass. Generation
and verification expose finite payload-buffer bounds, not measured RSS limits.

The reference definition is now V10-bound. Native validation reads the full small
artifact and source pins, not a hidden 5 GiB scan. Six governance controls reject
rehashed size/digest/provenance changes and false native qualification. Create-only
`tools/prepare_native_handoff_fixture.py --binary target/debug/xtask --out
benchmarks/fixtures/handoff-v4.json` checks method/source/reference evidence
agreement before writing and refuses an existing artifact.

Native LF-T007/LF-T015 immutable handoff,
supervisor quiescence, payload-sized IPC exclusion, RSS delta and full PB-14
durability/race oracles remain required. File/directory fsyncs in a reference
writer do not commit a native metadata reference or qualify single-pass identity.

## PB-05 finite million-key reference

`mapping-v3.json` pins the [finite ASCII-key spool contract](mapping-v1.md), native
reference identity, physical spool provenance/digests and bounded generator/
uniqueness oracle. The original Python-only v1 stays retained. One million eight-byte rows occupy an actual
8,000,000-byte file. A 125,000-byte finite-domain bitset and 65,536-byte buffer
check the full spool; a disclosed second read finds the first occurrence of a
duplicate while retaining original source ordinals. Neither index nor buffer
bounds prove process RSS.

```sh
target/debug/xtask performance-fixture mapping-identity
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_mapping_fixture.py -v
```

Twelve controls cover actual million rows, final/nonadjacent duplicates, independent
small/reversed order, retained empty input, cross-product preflight, forged keys/
counts/digests/scenarios, bounded strict UTF-8 JSON, unsafe files and FD/owned
cleanup. The progress recorder additionally runs ordered/final-duplicate/cross-
product million-row cases and observes cleanup. Large spools are reconstructible
from exact retained case bytes, digests and source-bound generator.

The reference is V10-bound. Seven native governance controls reject rehashed
cardinality/digest/provenance changes, late-duplicate success relabeling and
native-lifecycle/arbitrary-key scope promotion. Create-only
`tools/prepare_native_mapping_fixture.py --binary target/debug/xtask --out
benchmarks/fixtures/mapping-v3.json` verifies method/source/physical reference
agreement and refuses an existing artifact.

It covers one finite ASCII string-key stratum;
general typed/NFC keys, giant keys, graph fan-in/out, sealed expansion/trigger/
admission, native full worker lifecycle and RSS qualification remain required.
Every result denies dispatch authority, native mapping and performance
qualification. Physical key validation is not native million-task execution.

## Distribution inventory references

`distribution-native-v2.json` and `distribution-web-v2.json` pin the
[synthetic archive contract](distribution-v1.md) for native+SDK and browser-assets
variants. Both require browser capability; the web variant requires HTML/script/
style components. Real ZIP bytes are generated and passively checked against an
external inventory, including every member hash and encoded/decoded/container
overhead byte. Payloads are explicitly not executables, usable SDKs or functioning
browser assets; build metadata remains NOT_AVAILABLE.

```sh
target/debug/xtask performance-fixture distribution-native-identity
target/debug/xtask performance-fixture distribution-web-identity
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_distribution_fixture.py -v
```

Fifteen controls include omitted SDK/browser assets, false build/confirmation
claims, strict browser booleans, forged hashes, paths/case collisions/links,
bounded directory/decoded work and a forged short decoded length/prefix CRC/digest.
Raw DEFLATE is read to actual end so hidden remaining payload cannot be silently
omitted. No extraction, installation, payload execution or network access occurs.
The progress recorder retains both archive inventories/accounting and observed
owned cleanup; Python/zlib runtime facts accompany reference compression results.

Both reference definitions are V10-bound. Seven native governance controls reject
rehashed component omissions, cross-variant substitution, altered bytes/provenance
and false product/install/license qualification. Create-only
`tools/prepare_native_distribution_fixture.py` verifies independent definition,
source and reference-inventory agreement; select --binary, --variant and the
compiled --out path. Prior Python-only v1 definitions remain retained.

These references do not qualify actual product size or
LF-T042/Q31/AT-X17/PB-01. Real native/wheel/SDK/resources, clean approved install
images, offline functionality and source/license/advisory approvals remain open.
