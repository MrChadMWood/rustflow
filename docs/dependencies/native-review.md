> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native candidate incorporation review

Scope: LF-T002, D02/D20; internal Linux x86_64 builds authorized by the user.
Reviewer: OpenCode implementation agent (not independent release review).

## Selection and minimized features

- serde 1.0.229 and serde_json 1.0.154: typed interchange with a custom
  duplicate-rejecting/bounded visitor and canonical writer to be qualified in
  LF-T003. No derive, remote resolver, preserve-order or unbounded-depth feature.
- sha2 0.11.1: specified SHA-256 identity primitive; default features disabled.
- unicode-normalization 0.1.25: specified NFC identifier normalization.
- rusqlite 0.40.2: candidate metadata binding; default features disabled,
  `bundled`, `backup`, `limits`, `extra_check` selected. No WASM adapter,
  load-extension API, SQLCipher, general function/plugin or calendar features.
- Transitives and exact feature graph are retained in candidate Cargo.lock and
  the inventory. The lock includes target-conditional/proc-macro packages that
  need not be linked on this host. Their presence is not runtime use.

Sources were resolved from crates.io and downloaded to repository-local
`.cargo-home`; every archive digest is compared with Cargo.lock. OSV batch
queries on 2026-10-16 reported no known advisories for the 33 exact crate
versions. This dated result is not a guarantee of no defects and does not cover
the bundled C library by implication.

## License/source disposition

Use the MIT option where offered and retain supplied copyright/license files.
memchr's `Unlicense OR MIT` and tinyvec's `Zlib OR Apache-2.0 OR MIT` were
initially blocked, then their actual MIT permission texts were inspected.
unicode-ident additionally requires the Unicode V3 notice; that file was
inspected and must accompany any later applicable redistribution. SQLite's
amalgamation declares copyright disclaimed; its header and source identity are
recorded separately from the wrapper's MIT license. The unused SQLCipher copy
is not selected for linking. No new public project license is granted here.

Original Rustflow code is being authored under the user's implementation
instruction; public ownership/license/name clearance remains LF-T045/B03.
Internal candidate compilation retains all downloaded notices in the local
cache. Release requires the actual distribution notice/SBOM inventory.

## Build-script review

`native-policy.json` binds inspected scripts by exact package/version/SHA-256.
serde/serde_core query rustc and generate a private module under OUT_DIR;
serde_json selects target-width cfgs; zmij and quote query compiler features;
proc-macro2 compiles bounded feature probes under OUT_DIR and removes its own
probe directory; libc queries compiler/target ABI (other-platform probes are
conditional). The selected libsqlite3-sys bundled branch copies pregenerated
bindings and invokes cc on the included SQLite C amalgamation. It neither
requires bindgen nor downloads SQLite. Its optional environment override can
select a system SQLite despite `bundled`; the probe checks actual source ID and
the qualification runner supplies a restricted build environment.

The default bundled C build enables extension support internally. Product
connections must explicitly disable loading and qualify defensive configuration
in LF-T005/LF-T036. A disabled Rust feature alone is not that proof.

The inventory lists lexical unsafe-token locations (including comments/tests
and unselected targets), not a claim that all unsafe paths are reachable or
audited. SQLite is native C; rusqlite, serialization, hashing/SIMD and other
transitives contain unsafe implementations. Original project code forbids unsafe.
Their required behavioral corpora and physical qualifications remain pending.

## Linked SQLite oracle and invalidation

The fetched header reports SQLite 3.53.2, source
`2026-06-03 19:12:13 d6e03d8c777cfa2d35e3b60d8ec3e0187f3e9f99d8e2ee9cac695fd6fcdf1a24`.
The executable must query `sqlite_source_id()` and compile options and match
this source; the rusqlite version alone cannot pass. Every functional compile
option must match exactly and in order. The `COMPILER=` option is toolchain
provenance: it must be present once, and any compiler building the pinned
source with those options is admitted (gcc for developer builds, zig's clang
for wheels).

Primary source inspected: <https://sqlite.org/wal.html>, 2026-10-16. It identifies
the WAL-reset fix in 3.51.3+ (and named older backports). This candidate is on
that fixed version line, but WAL concurrency/FULL/durability qualification is
still LF-T005/Q03. The LF-T002 probe opens only an in-memory database.

Any lock/source/script/features/compiler/linker/flags/native-library or relevant
advisory change invalidates affected eligibility and calls for a successor
inventory and probe. Missing source, license, advisory or script review blocks
the build gate. No automatic alternative is selected after a failure.
