# ADR RF-STORE-001 — Embedded authoritative history and separate immutable artifacts

**Status:** ARCHITECTURAL_DIRECTION_ACCEPTED; SQLite WAL/FULL SELECTED AS CANDIDATE, NOT QUALIFIED.  
**Date:** 2026-10-15.  
**Prior authority:** TRS §§6,14, LF-IDN-005/006/010/011, LF-ART-001/005/006/007/008/009/010, LF-SEC-015 (conditional), LF-VER-010; architecture §storage; TDD D07, D10, D11, D14, D15.  
**Decision:** Durable metadata is automatic and embedded, but no externally provisioned database, daemon, object store or cloud service is needed for normal local operation.

## Context

Ephemeral means the Rustflow coordinator and optional UI are finite processes. It does **not** mean disposable execution history. Explainable planning, cache validity, result identity, retained plans, repairs, stable mapping, check-bound promotion, conflict detection, OpenLineage observations, inspect/replay and reproducible archives require persistent state across invocations. A RAM-only or purely log-to-stdout tool would not meet the accepted TRS.

## Selection and responsibility split

- **Metadata authority — qualified embedded SQLite candidate:** A **single fenced workspace mutation owner** manages insert-once records, append-only facts and monotonic sequences, attempt/effect and plan records, indexes, qualified observation receipts, candidate revisions, current accepted-event head CAS, check outcomes, retention roots, deletion intents, and format/protocol versions. Read-only inspection sees validated consistent snapshots; no extension loading or arbitrary user SQL against untrusted stores.
- **Immutable managed artifacts — local filesystem:** Parent-supervised staged objects written with bounded buffers and content digests; verify and synchronize immutable files/directory installation **before** an acknowledged metadata reference. Retain artifact lineage and integrity/availability/check metadata separately. Never pass large blobs through coordinator IPC or bury Parquet datasets inside SQLite BLOB fields by default.
- **Workspace layout:** Retain the TDD's provisional `<selected-root>/.localflow/` workspace format contract until an explicitly approved public-name/format change. Proposed `format.json`, store files/sidecars, `objects/`, `staging/`, `logs/`, `snapshots/` and `tmp/` are design-derived, not evidence of created product directories. A branding rename does not silently change canonical IDs, old archive format, or disk paths.
- **Read-only CLI/bundled HTML/browser:** Use Rust-owned projections over verified facts and referenced artifacts. No original task package/Python or always-on Rustflow process required for supported offline inspection.

**SQLite candidate durability profile:** A verified fixed/build-recorded SQLite library; WAL if allowed by selected same-host filesystem; verified FULL synchronous mode and explicit transactions; bounded busy/checkpoint/reader policy; defense-in-depth parsing of potentially hostile stored content; tested proper sidecars and safe lock protocol. `BEGIN IMMEDIATE` for short writer transactions only. Never promote SQLite's documented capabilities to this product's real-durability PASS absent host kill/power-loss/fault tests. SQLite-WAL selection activates LF-SEC-015 and its library-specific qualification requirement.

### Durable operation ordering

1. Establish workspace owner generation and register a unique, content-bound execution intent before authorizing irreversible work.
2. Launch a supervised worker; stage managed output to private local paths. A worker cannot directly update metadata authority or accepted artifacts.
3. Stop/close relevant writers, independently verify the final bytes/digest, and durably install the immutable object.
4. In one short qualified metadata transaction append the Result/attempt/check facts and update current projections. Only then acknowledge completion and authorize dependent actions.
5. Stage candidate results independently, validate exact referenced versions, then atomically advance a **single** accepted-revision pointer by expected-head CAS under one metadata owner. Older revisions remain distinct facts; rollback is a new accepted event.
6. Failed process, missing/late ACK, crashed receiver, corrupt or unavailable referenced bytes, uncertain external effects, and partial publication each retain their own explicit state. Repair may link replacement results, never falsify old history.

Disk quota and retention remain bounded by the approved operational profile. **Audit facts are retained until an explicit policy/authorized removal**, subject to privacy/erasure requirements; **un-pinned historical payloads need not be retained indefinitely**. The history must report when missing artifacts remove replay/rollback capability. GC previews cannot authorize later deletion without rechecking current pins and roots; accepted outputs and guarded readers remain protected. No implicit history purge on coordinator exit or upgrade.

### Backup / restore

The metadata and artifacts must be exported at a **single logical cut**. Use a qualified SQLite Online Backup API or equivalent coordinated mechanism to obtain a stable metadata copy. Derive included artifact identities and retention pins **from the completed copied metadata snapshot**, not a live pre-copy listing. Verify hashes and completeness, write a sealed manifest, and restore into a new inactive workspace incarnation. Never `cp` only the active `.db` file, never copy WAL/SHM arbitrarily, and never equate uploading a database file with an application-consistent recovery archive.

## Alternative backends and scope

| Backend | R1 mandate | Architectural disposition | Requirement for changing disposition |
|---|---|---|---|
| SQLite WAL + local immutable objects | Embedded **core candidate** | No separately deployed service; one writer owner, concurrent qualified passive readers | Q03 selected-engine, Q04/Q05, Q22-Q27 and OS/filesystem/backup/security tests pass |
| SQLite rollback-journal variant | No | Named fallback profile only, never automatic loss of WAL guarantees | Separate Q03 branch, reader/durability contract and operator approval |
| redb | No | Retained architecture alternative; no assumption of independent-process opening; sealed-snapshot reader strategy must qualify | Q03 REDB_SNAPSHOT branch plus common store tests and ADR |
| PostgreSQL | No | Defer to shared/multi-host mutable-state product variant; may also serve as an external **task** destination today | Explicit multi-owner/distributed architecture, fencing, migrations, failure/ops/security and acceptance design |
| DuckDB (including prospective 2.x) | No | Transformation/query processor and optional analytical **read replica**, not authoritative transaction state | Evidence that it beats simpler history projection without breaking writer/passive-reader/transaction contracts |
| S3 or S3-compatible object store | No | Optional immutable result/archive/backup backend; never an unqualified live SQLite-file mount | Real provider semantics, object identity, conditional creation, version/retention, content/read verification, consistency and fault tests |
| No database / plain JSON only | No | Reject for full R1; can export portable JSON/HTML, but building atomic state/recovery/indexes from loose files merely reinvents a database | Formal scope reduction or proof of equivalent single-owner transactional behavior |

**S3 detail:** Amazon S3 provides strong GET/LIST after successful PUT and supports single-object conditional requests, but this does not create a cross-object transaction over a manifest, an artifact, and a DB head. Remote storage mode must upload/verify the object *before* a local metadata reference becomes authoritative; inaccessible remote data must become `UNAVAILABLE`, not reusable. S3-compatible clones can diverge; qualify each product/configuration. Live SQLite WAL on network/object-storage mounts is not a supported shortcut. For backup, send a sealed, verified application-consistent export to S3, not a hot DB-copy shortcut.

**PostgreSQL detail:** Do not create a generic SQL ORM or storage-backend plugin framework in R1. If multi-host writers are later approved, a separate state-authority architecture is needed (lease/fence semantics, reader freshness, cross-store atomicity, event identity, backup/recovery, authentication, migrations and conflicts). A simple connection-string switch cannot deliver those guarantees.

**DuckDB detail:** Data execution and metadata persistence are separate dimensions. DuckDB is optimized for analytical operations, while transaction-rich small updates and passive multi-process access have different requirements. Future Quack/DuckDB 2.x features require independent release qualification and should not be inferred from projected upstream roadmaps.

## User-visible behavior

- First eligible state-changing `run`/saved-plan operation creates or safely opens the selected local workspace under approved permissions. `--help`/`--version` and passive external inspection do not implicitly create it.
- `history` or `inspect` can reopen retained records after Rustflow exits, without contacting a remote database or reimporting task code.
- `resume` reconciles durable intents and uncertainties; it doesn't assume a task failed merely because the orchestrator previously exited.
- `export` yields a portable, integrity-checked archive with explicit inspectable/replay-input-complete/environment-reconstructable capability labels; remote backups are opt-in and preserve the same cut semantics.
- Users who choose external processors can still manage remote datasets there. Rustflow stores pointers and provenance; it does not pull all remote data into its local artifact store just for observability.

## Minimal qualification cases (NOT RUN)

- Q03: actual fixed-library SQLite binary/config/FS+WAL/FULL and required security behavior; fail fast on nonqualified mounts.
- Q04/Q05: process kill at content fsync, rename/directory fsync, metadata commit and response-ACK boundaries; preserve no phantom accepted references.
- Q22–Q27: reader pins, deletion races, WAL growth limits, copied-cut backup + restore, inert untrusted inspection, malformed DB content and format mismatch.
- NEW RF-ST-AT-01: run task; exit *all* Rustflow processes; reopen history and inspect attempt, plan, lineage, result, accepted revision without original Python imports.
- NEW RF-ST-AT-02: two same-host readers during writer commits; never observe partial accepted heads or get unbounded WAL retention.
- NEW RF-ST-AT-03: history facts persist while unpinned payload becomes GC-eligible; replay/rollback unavailable flags remain honest.
- NEW RF-ST-AT-04: disconnected environment completes local pipeline and export with **no** postgres/S3/OpenLineage server.
- NEW RF-ST-AT-05: HTTP remote storage outage/partial object upload cannot advance accepted head or authorize reuse.

## Primary documentation (source capabilities, not qualification receipts)

- https://www.sqlite.org/wal.html
- https://www.sqlite.org/backup.html
- https://www.sqlite.org/useovernet.html
- https://duckdb.org/docs/current/connect/concurrency
- https://sqlmesh.readthedocs.io/en/stable/guides/configuration/
- https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html
- https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html
