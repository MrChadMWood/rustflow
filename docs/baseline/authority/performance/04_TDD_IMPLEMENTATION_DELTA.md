# TDD / work-ledger delta — apply without rewriting historical authority

**Baseline:** TDD 1.0-final, 2026-10-15; TRS 1.1-final and finalized architecture retained unchanged. All additions are **planned work**, not product PASS. Do not overwrite the historical nine validated artifacts in place merely to imply their source checks covered this addendum.

## Design integration map

| Existing section/workstream | Precise integration |
|---|---|
| D00 / STATUS / LF-T001 | Add this signed operator-decision record as a new higher-priority authority; B04 source brief available, actual repository absent. Preserve PSC-001 unchanged. |
| D01–D02 / LF-T002 | Adopt distribution **targets**, B03 MPL-2.0 intent, Rustflow working name only; license inventory and qualified locks before shipping. Include local OpenLineage schema/client qualification in source catalog, no mandatory dependencies on worker runtimes or cloud. |
| D03 / LF-T013 | Introduce versioned observation/association/coverage records without changing existing canonical identity semantics. Record selected metadata store engine/profile in workspace header. |
| D05 / LF-T020+ planning/reuse slices | Distinguish producer-reported lineage edges from verified input-version and managed-result identities. Never authorize cache reuse solely on a COMPLETE event or parsed SQL. |
| D06 / worker protocol and platform supervision | Register observation scope/parent UUID **before launch** and hand emitter configuration only to intended worker. Keep HTTP handler separate from read-only browser routes/credentials. |
| D07 / Q03 selected backend | SQLite WAL/FULL approved **candidate** for baseline; selected binary/FS configuration and LF-SEC-015 conditional must qualify. No PostgreSQL/DuckDB/S3 service prerequisite. |
| D10–D11 / artifact/publication | Managed bytes installed and verified before DB references; OpenLineage COMPLETE and external query IDs do not change acceptance semantics. |
| D14 / archive, backup, retention | Local automated history persists across process exits; versioned OpenLineage observation receipts join archive cut. Metadata/artifact backup consistent and independent of remote S3. |
| D15 / security | Untrusted OpenLineage input boundary; authentication, attempt-scoped intake, redaction, DOS/SQL injection and no remote listener default. |
| D16 / native views | Present execution graph and dataset graph linked by attempt/result identities; display data-source evidence and coverage honestly; optional bidirectional OpenLineage export. |
| D17 / LF-T044–T047 | Operator performance budgets (six) + stretch + scoped 3x reuse objective. Freeze PERF-1 machine, workload, baseline, sampling/margins *before* real confirmation. Benchmark observation overhead separately. |
| D18–D19 / LF-T043 / qualification | Tiered host/CPython support **targets**; no platform PASS until real host tests. Add RF-OL and RF-ST scenarios without retroactively changing statuses of 282 existing acceptance rows. |
| D20–D21 / LF-T045 | Release needs public identifier clearance, MPL rights/inventory and reproducible notices; update `todo.md`/`STATUS.md` only in an actually initialized product repo. |

## New dependency-ordered implementation units (planned)

| ID | Prerequisite | Surface and vertical deliverable | Required tests/evidence | Exit state |
|---|---|---|---|---|
| RF-T001 | LF-T001, LF-T002 | Record approvals, target support tiers and build/license inventory. Freeze storage/store and observation protocol compatibility profiles, without inventing locks. | Decision/ownership map and rejected conflict checks | DESIGNED; not product complete |
| RF-T002 | Existing storage Q03 + D07/D10 implementation | Embedded local state auto-initialization only for mutating commands; passive history reopen after process exits; no required services. | RF-ST-AT-01..04 plus existing Q03/Q04/Q05 | PLANNED |
| RF-T003 | RF-T002, D03 identity seals, D06 IPC | Observation scope/receipt typed contracts and a synthetic, per-attempt file ingest to authoritative SQLite with bounded resource handling. | RF-OL-AT-01,02,03,06,08 | PLANNED |
| RF-T004 | RF-T003, D15 auth/profile | Authenticated loopback HTTP receiver with durable-ACK, bounded flush/timeout, event de-duplication and partial coverage reporting. | RF-OL-AT-04,05,07,10 | PLANNED |
| RF-T005 | RF-T004, qualified external toolchains | Spark OpenLineage real-child-job association; DuckLineage real-extension attempt-scoped capture with explicit gap/delivery outcomes. | RF-OL-AT-09 real integration receipts, exact source version/profile, raw events | PLANNED |
| RF-T006 | RF-T003, existing D16 read model | Linked task/dataset lineage native UI/CLI/history and sealed export capability, no running Python required for inspect. | Cross-run/retry graph tests; portable export/reopen tests | PLANNED |
| RF-T007 | RF-T005 + identity/reuse correctness | Optional Rustflow outbound OpenLineage event export, no mandatory catalog. | External format conformance, failure independence and bounded queues | PLANNED; may ship after R1 if scope permits |
| RF-T008 | LF-T044/LF-T046, operator PERF-1 preregistration | Benchmark core and optional observation profiles on separately qualified Tier 1 host families. | Pinned raw samples, p95/RSS/package math, 3x efficiency workload, observer effect and independent reviewer | PLANNED |
| RF-T009 | Future architecture approval only | Optional S3 managed objects or PostgreSQL shared state, each as *separate* feature branch/ADR, not R1 gating. | Real provider/storage faults, cross-store commit and security evaluation | DEFERRED |

All units follow red test -> observed expected failure -> minimal implementation -> targeted test -> whole suite -> real boundary qualification -> evidence record with revision/cmd/profile -> reviewed Git checkpoint. The only writable state ledger remains `todo.md` after importing these as discrete active tasks. Do not mark an entire TRS requirement complete from a synthetic OpenLineage fixture or an internal SQLite helper test.

## Acceptance class and release claims

- **Core mandatory:** Original 225 unconditional source requirements, selected conditional LF-SEC-015 when SQLite-WAL, and accepted B01/B02/B03 closure protocol; product qualification remains NOT_RUN.
- **OpenLineage new scope:** Feature approved in direction, but no source R1 requirement IDs originally existed. Create uniquely versioned RF-OL requirements and append acceptance cases before treating OpenLineage itself as a separately mandatory first-release release gate; run-time opt-in must remain optional. Never silently count absent events as PASS or FAIL for an unconfigured task.
- **Optional future providers:** S3, PostgreSQL, remote event relay, DuckDB analytics history replicas, legacy Blueprint imports, and reusable workers may not block the local-first baseline if not selected.
- **Measurement:** First-class OpenLineage coverage can add CPU/I/O/time; benchmark core baseline with OpenLineage disabled and a separate with-collector profile. Preserve exact durability and security obligations in both.
- **Documentation economy:** Include this addendum by manifest/hash in the future repo, link `STATUS.md` to it, retain immutable original TRS/architecture/TDD/historical checks, and generate registry indexes rather than copy every amended requirement into competing specifications.

## Stop conditions

1. Storage target cannot pass native corruption/passive-reader/backup/security behavior: stop selected store and evaluate bounded alternate; do not silently select a weaker backend.
2. OpenLineage emitter lacks reliable parent binding or guaranteed event delivery: retain `SCOPED_INGRESS_ONLY`/`INCOMPLETE` and narrow guarantee; do not infer lineage or publication from missing events.
3. MPL-2.0 ownership or a dependency license is incompatible: block incorporation/distribution and produce precise licensing ADR; no silent exception.
4. A requested Tier 1 host lacks required process/FS behavior: record explicit unsupported profile and open specification change; do not claim universal native support.
5. Proposed 3x advantage needs unfair baseline or unacceptable guarantee weakening: preserve negative result, simplify optimization and revise only through prospective decision.
