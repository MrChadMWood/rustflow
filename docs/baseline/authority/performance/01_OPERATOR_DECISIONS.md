# Operator decisions: B01, B02, B03 and OpenLineage

**Source:** Operator message: “Proceed with B1-3 recommendations and the OpenLineage support,” following concrete recommendations. This is approval of the direction and targets—not evidence that those targets have been achieved, nor authorization to invent deployment-specific limits.

## RF-D01 — B01 numerical budgets (adopted design targets)

| Baseline metric | Release target | Stretch (not release-blocking) | Source mapping |
|---|---:|---:|---|
| Native `--help`/`--version` warm p95, fresh process, no Python/store mutation | <= 50 ms | <= 25 ms | LF-PER-002 / VT-PER-002 |
| Stored unchanged graph 10,000 nodes / 20,000 edges planning p95, fresh process | <= 250 ms | <= 100 ms | LF-PER-003 / VT-PER-003 |
| Coordinator peak RSS on specified 100-node fixture, excluding workers (accounted separately) | <= 50 MiB | <= 32 MiB | LF-PER-004 / VT-PER-004 |
| Coordinator peak RSS delta for 1 MiB vs 5 GiB artifact handoff | <= 16 MiB | <= 8 MiB | LF-PER-005 / VT-PER-005 |
| Coordinator peak RSS for 1,000,000 keyed/mapped units, accurate full lifecycle accounting | <= 512 MiB | <= 256 MiB | LF-PER-006 / VT-PER-006 |
| Compressed native executable + thin SDK; with included web UI | <= 40 MiB / <= 80 MiB | <= 25 MiB / <= 50 MiB | LF-PER-007 / VT-PER-007 |

Additional **secondary benchmark design objective**: at least 3x faster wall-clock end-to-end on a **preregistered** representative 100-task workflow with 80% independently established eligible result reuse compared with complete recomputation under matched guarantees. This is not a blanket claim against other orchestrators; selecting expensive/cheap tasks to manufacture 3x is prohibited. Freeze task-cost distribution, cache prep policy, data correctness, durability, process isolation, trial/randomization protocol and uncertainty margins prospectively. Until then this supplementary metric is directional rather than an achieved release requirement.

The six historically PROPOSED TRS records must be activated through a versioned **operator-approved PERF-1 amendment or successor profile**, preserving original record identity/history. Performance thresholds do not make LF-PER-001/013/014 or LF-VER-010 pass automatically. Exact benchmark machine/hardware, effects of thermals, OS/filesystem, repetitions and confidence protocol must be recorded *before* confirmation samples (TDD D17/D18; LF-T044/T046/T047). Exploratory results cannot be relabeled.

## RF-D02 — B02 platform support direction

**Tier 1 target families for qualification (not a claim of shipped coverage):** Linux x86-64 glibc, Linux ARM64 glibc, macOS ARM64, macOS x86-64, Windows x86-64. **Tier 2 candidate families:** Windows ARM64, Linux musl. BSD/other CPU architectures best effort, source-build-only until a dedicated profile passes.

**Python authoring/execution target:** CPython 3.11 through 3.15, separately qualified by minor/patch, architecture, wheel, interpreter path, process-tree containment and dependency compatibility. Python 3.15.0 was released 2026-10-09; its release does *not* prove every dependency or extension supports it.

**Filesystem evidence:** local ext4/APFS/NTFS are baseline examples on relevant hosts; other local filesystems qualify independently. Record actual mount/device, fsync and rename semantics, same-host SQLite WAL legality, locking, process termination and backup/restore semantics. No unsupported remote/NFS/SMB WAL mode. Existing LF-SEC-013 Linux witness remains mandatory until approved amendment PSC-001 is processed; do not replace it by an inferred generic platform permission rule.

**Install/packaging goal:** prebuilt native releases/wheels on approved hosts; no mandatory Rust compiler or Node on end-user systems. Native read-only archive inspection without installed task Python; running Python tasks requires an appropriate interpreter. Do not promise every family in the first shipping binary before qualification.

**Unresolved B02:** exact minimum OS/glibc/SDK versions, Python patch versions, linked SQLite build, actual processor/filesystem reference hardware, all finite operational default limits from `supporting/limit_catalog.json`, support maintenance policy and selected mandatory release profiles. These must be resolved as explicit approved profile records, never magic defaults.

## RF-D03 — B03 source license and public name

- **Intended original-source license:** MPL-2.0 (file-level copyleft) across the Rust orchestration engine and thin Python authoring SDK, subject to actual ownership rights and dependency-license/advisory review. Private pipelines and separately written integrations may remain proprietary under the license's terms. Avoid claiming public release permission before all source files/inventory are reviewed.
- **Working project name:** *Rustflow*. The existing RustFlow project and occupied `rustflow` package name create collisions. Do not assert CLI executable, crates.io package, PyPI import/dist or trademark clearance from a provisional document label. Independently clear final public identifiers and document a coordinated rename for any already-created local source/format names.
- **Dependency policy:** Pin only after resolving real sources/features/licenses; keep NOTICE/SPDX inventory, build provenance and legal review artifacts. No automatic acquisition of license-incompatible components.

Mozilla's MPL FAQ: https://www.mozilla.org/en-US/MPL/2.0/FAQ/ . Public naming collision evidence must be rechecked at release; examples in the preceding discussion are not trademark clearance.

## RF-D04 — OpenLineage scope

**Approved direction:** First-class optional observability ingestion correlated to each immutable Rustflow task attempt; file and authenticated loopback HTTP transport candidates; optional Rustflow event export; no required external service or runtime instrumentation for opaque tasks. Full design in `03_ADR_OPENLINEAGE.md`.

**Implementation/release interpretation:** The user approved adding this feature to the product plan. The source TRS has no independent OpenLineage-specific R1 acceptance rows. Create explicit additive requirement and acceptance IDs and obtain the documented scope amendment if formally adding it to mandatory first-release obligations. Runtime *use* remains optional; a task specifying `observe.required=true` fails its observability contract when required supported evidence is unavailable, without fabricating task failure or publication state.

## Source checks (not local implementation qualification)

- Python 3.15 release: https://www.python.org/downloads/release/python-3150/
- SQLite WAL constraints: https://www.sqlite.org/wal.html
- OpenLineage ParentRunFacet: https://openlineage.io/docs/spec/facets/run-facets/parent_run/
- OpenLineage clients/transports: https://openlineage.io/docs/client/java/configuration/ and https://openlineage.io/docs/client/python/configuration/
- DuckDB connection behavior: https://duckdb.org/docs/current/connect/concurrency
