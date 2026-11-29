> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# RF-A16 — bounded interpreter verification cost

The prepared ordinary-Python journey verifies the actual interpreter image for
environment binding, worker request preparation and the native gate. SDK package
construction also repeats. A full-path observer measured those operations before
selecting a correction: share the existing streaming BlobHasher across image
verification callers, retaining every read, cap, digest and authority check.

## Retained experiment

- [Baseline receipt](../../qualification/progress/LF-T008/verification-cost-v1/receipt.json)
  binds the accepted 260-file product cut `c5c2776f…5769a3`.
- [Postfix receipt](../../qualification/progress/LF-T008/verification-cost-v1/after-receipt.json)
  binds the 261-file cut `70f7d4d6…529c` (two changed runtime files, one test file).
- [Comparison](../../qualification/progress/LF-T008/verification-cost-v1/comparison.json)
  retains every observed task, generated helper/object/calibration hashes,
  additional Cargo inputs and reconstructed linker environment.
- Raw `qualification/raw/rf-a16-verification-cost-v{2,3}/` holds exact commands,
  results, product manifests, instrumentation patch/hashes, observer sources,
  allocator calibration and per-case events. Binary archives are SHA256-bound
  in the receipts. Each compile-only control has verification and zero dispatch.

The observer is temporary copied-source instrumentation, not production code.
Native linker wrappers intercept malloc/calloc/realloc/free and aligned allocator
entry points in both coordinator and gate. Rust allocation and C entry-point
calibrations, monotonic-clock agreement and sticky overflow checks constrain the
experiment. Gate PID1 is namespace-local: serial cases are keyed by role/task,
not a claim that PID is globally unique. The effective inherited build environment
was not captured; the explicit recipe/linker settings are reconstructed from the
executed source. The baseline unmodified binary is an archived timing reference,
not a source-attested build proved by this experiment. Postfix reference build
and both instrumented builds are recorded explicitly.

## Results and interpretation

Each version runs actual serial 1/2/4-task chains, a fresh four-task invocation,
and exact original-command replay. Every physically executed task reads three
complete 31,386,248-byte images (94,158,744 logical bytes) and builds two SDK
bundles (229,486 bytes). Fresh invocations repeat verification; exact replay has
zero observer events and does not execute work.

For the one-task observed case, coordinator dispatch intercepted allocation
requests drop from 363,384,435 to 229,166,843 bytes; the gate's image interval
drops from 67,109,149 to 221 bytes. The other samples and their individual deltas
are retained in the comparison. The baseline has a 33,554,432-byte Vec capacity
at each image pass. Postfix capacity zero explicitly labels removal of that Vec:
verification uses a fixed 65,536-byte stack buffer and still allocates a digest
string and surrounding runtime objects.

These are intercepted native allocation **requests**, including realloc sizes,
not simultaneous memory, RSS or Python allocation traffic. `getallocatedblocks`
is separately labelled as live Python blocks. Image read bytes are not physical
disk traffic. Single observer-on startup samples and separate whole-command
references do not calibrate observer overhead or establish a speedup; timings
are mixed. Repeated SDK construction remains measured. No cache was added.

## Affected controls

`tools/record_graph_progress.py --verification-cost --input-scopes --run-mode
developer` selects ordinary scalar/file execution, SOURCE replay, prepared
projects, sealed/installed SDK, interpreter/location substitution, stale-owner,
permission-before-execution, native runtime tests, fmt/Clippy and existing
governance checks. It does not inherit unrelated historical feature campaigns.
The exact source and consumed binaries are recorded by that packet. This is
bounded Linux development evidence; original-finding review and whole-task or
release qualification are separate decisions.

## Retained controller failures

Initial observer v1 failed a cross-device move; v2 uses an exclusive copy/unlink
and retains that failure. Comparison collection first used a mistaken
`crates/xtask` path (actual member is `xtask`), then an invalid assumption that
all coordinator allocation deltas must be identical. No comparison receipt was
written by either failed attempt. The successor checks each actual paired sample
and retains its individual reduction; existing generated bytes are compared
before reuse. The first affected recorder attempt passed all commands but failed
packaging the older gate's bare-list export; its failure note remains in
`qualification/progress/LF-T011/verification-cost-development-v1/README.md`.
