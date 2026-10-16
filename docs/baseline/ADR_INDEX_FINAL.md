# ADR index
**Status:** reconciled implementation baseline. Later supplied operator direction is recorded below; exact source/build/target qualification is NOT_RUN.
Accepted constraints are those in the authoritative TRS: finite local lifetime, one Rust semantic/mutation authority, equal YAML/Python authoring, fresh workers, result/effect/acceptance separation, passive inspection and nonwaiving qualification. Known approved direction and still-unqualified implementation profiles are distinguished; no library or platform is certified by this index.
## Inherited architecture decisions
Each link points to the unchanged decision matrix. All alternatives, including rejected/simpler choices, remain there; the table below is an index, not replacement authority. `DESIGN_RECOMMENDATION` means implementation direction, not product evidence or operator approval.
| ID | Decision | Inherited status | Recommended alternative | Qualification / revisit |
|---|---|---|---|---|
| AD-001 | Finite topology and shared control authority | DESIGN_RECOMMENDATION | AD-001.A | Q01;Q02 |
| AD-002 | Transactional metadata engine and durability profile | CONDITIONAL_DESIGN_RECOMMENDATION | AD-002.A | Q03;Q04;Q05;Q22 |
| AD-003 | Historical facts and current-state representation | DESIGN_RECOMMENDATION | AD-003.A | Q06;Q24 |
| AD-004 | Python and YAML authoring converge on Rust semantics | DESIGN_RECOMMENDATION | AD-004.A | Q07;Q08 |
| AD-005 | Strict bounded YAML parsing | CONDITIONAL_DESIGN_RECOMMENDATION | AD-005.A | Q08;Q09 |
| AD-006 | Portable schema validation without hidden resolvers | CONDITIONAL_DESIGN_RECOMMENDATION | AD-006.A | Q08;Q09 |
| AD-007 | Blueprint composition and dependency disclosure | DESIGN_RECOMMENDATION | AD-007.A | Q07;Q08;Q10;Q36 |
| AD-008 | Identity domains, canonical bytes and hashing | CONDITIONAL_DESIGN_RECOMMENDATION | AD-008.A | Q11 |
| AD-009 | Actual environment identity and optional preparation | DESIGN_RECOMMENDATION | AD-009.A | Q10;Q12 |
| AD-010 | Incremental planning and output-sensitive reuse | DESIGN_RECOMMENDATION | AD-010.A | Q06;Q13 |
| AD-011 | Binding fingerprints to bytes actually consumed | DESIGN_RECOMMENDATION | AD-011.A | Q14;Q15 |
| AD-012 | Scheduling, triggers, retries and deferral authority | DESIGN_RECOMMENDATION | AD-012.A | Q06;Q16;Q17 |
| AD-013 | Large mappings and stable expansion manifests | DESIGN_RECOMMENDATION | AD-013.A | Q16;Q18 |
| AD-014 | Calendar, partition and schedule interpretation | CONDITIONAL_DESIGN_RECOMMENDATION | AD-014.A | Q19 |
| AD-015 | Ownership, generation fencing and safe takeover | CONDITIONAL_DESIGN_RECOMMENDATION | AD-015.A | Q01;Q02;Q17 |
| AD-016 | Worker isolation, cancellation and descendant cleanup | CONDITIONAL_DESIGN_RECOMMENDATION | AD-016.A | Q02;Q17;Q20;Q35 |
| AD-017 | Worker transport, message authority and versioning | CONDITIONAL_DESIGN_RECOMMENDATION | AD-017.A | Q20;Q21 |
| AD-018 | Immutable data plane, codecs and durable installation | DESIGN_RECOMMENDATION | AD-018.A | Q04;Q14;Q15 |
| AD-019 | Candidate checks, atomic acceptance and publication idempotency | DESIGN_RECOMMENDATION | AD-019.A | Q05;Q22 |
| AD-020 | Reader-safe retention and reclamation | CONDITIONAL_DESIGN_RECOMMENDATION | AD-020.A | Q05;Q23 |
| AD-021 | External effects and destination-specific idempotency | DESIGN_RECOMMENDATION | AD-021.A | Q25 |
| AD-022 | Portable history, replay and independent reports | DESIGN_RECOMMENDATION | AD-022.A | Q24;Q26 |
| AD-023 | Passive input defense and hard execution boundaries | CONDITIONAL_DESIGN_RECOMMENDATION | AD-023.A | Q09;Q15;Q27 |
| AD-024 | Credentials, redaction and approval identity | DESIGN_RECOMMENDATION | AD-024.A | Q21;Q25;Q28 |
| AD-025 | Read-only browser architecture and accessible views | CONDITIONAL_DESIGN_RECOMMENDATION | AD-025.A | Q23;Q29 |
| AD-026 | Operational evidence, logs and report regeneration | DESIGN_RECOMMENDATION | AD-026.A | Q24;Q28;Q30 |
| AD-027 | Native plus Python distribution and environment preparation | CONDITIONAL_DESIGN_RECOMMENDATION | AD-027.A | Q12;Q31 |
| AD-028 | Backup, restore, migration and decommission | DESIGN_RECOMMENDATION | AD-028.A | Q22;Q23;Q26;Q32 |
| AD-029 | Aggregate capacity admission and backpressure | DESIGN_RECOMMENDATION | AD-029.A | Q09;Q18;Q20;Q23;Q33 |
| AD-030 | Qualification architecture and independent audit | DESIGN_RECOMMENDATION | AD-030.A | Q01;Q04;Q06;Q09;Q25;Q30;Q35;Q36 |
| AD-031 | Performance experiments, baselines and claims | OPERATOR_DECISION_REQUIRED | AD-031.A | Q33;Q34 |
| AD-032 | Repository boundaries, release governance and dependency discipline | DESIGN_RECOMMENDATION | AD-032.A | Q30;Q31;Q32 |
| AD-033 | Reuse boundaries, codecs and adjacent frameworks | DESIGN_RECOMMENDATION | AD-033.A | Q07;Q12;Q24;Q25 |
| AD-034 | Capability discovery, fallback and support declarations | OPERATOR_DECISION_REQUIRED | AD-034.A | Q01;Q03;Q12;Q30;Q31 |

Source: [architecture decision matrix](authority/architecture/architecture_decision_matrix_FINAL.csv). Conditions and reversal triggers stay binding. B01 controls AD-031; B02 controls target/default portions of AD-034 and dependent mechanisms; B03 controls incorporation/public release.

## TDD refinements to record before public freeze

### TD-ADR-01 — Seven-crate dependency/trust split

**Status:** DESIGN_BASELINE_REQUIRING_QUALIFICATION; not operator-accepted ADR. **Design:** D01. **Tasks:** LF-T001. **Gates:** Q31.

Enforce forbidden imports without fourteen services/crates. Start modules at named boundaries; split further only for measured ownership/build benefit.

**Alternatives retained:** One crate with private modules; one crate per component. Record actual candidate evidence and reviewer disposition in `docs/decisions/TD-ADR-01.md` before public format/profile freeze. On contradiction with the TRS, stop affected work for a specification-change request.

### TD-ADR-02 — Tagged values + domain-separated SHA-256/JCS

**Status:** DESIGN_BASELINE_REQUIRING_QUALIFICATION; not operator-accepted ADR. **Design:** D03. **Tasks:** LF-T003 LF-T013. **Gates:** Q11.

Preserve integer/f64/-0/null/absence and cross-language meaning. Golden corpus precedes format freeze; hash change requires version/migration.

**Alternatives retained:** Plain JSON numbers; alternative versioned binary canonical form. Record actual candidate evidence and reviewer disposition in `docs/decisions/TD-ADR-02.md` before public format/profile freeze. On contradiction with the TRS, stop affected work for a specification-change request.

### TD-ADR-03 — Bounded private length-framed JSON and numeric exit profile

**Status:** DESIGN_BASELINE_REQUIRING_QUALIFICATION; not operator-accepted ADR. **Design:** D06. **Tasks:** LF-T006. **Gates:** Q20 Q21.

Private inherited endpoint gives sender boundary; bounded tagged JSON eases diagnostics. No stdout authorization; exact major/minor/sequence semantics tested.

**Alternatives retained:** MessagePack/CBOR; stdout NDJSON. Record actual candidate evidence and reviewer disposition in `docs/decisions/TD-ADR-03.md` before public format/profile freeze. On contradiction with the TRS, stop affected work for a specification-change request.

### TD-ADR-04 — Coarse content read/exclusive-GC guard

**Status:** DESIGN_BASELINE_REQUIRING_QUALIFICATION; not operator-accepted ADR. **Design:** D10. **Tasks:** LF-T026 LF-T027. **Gates:** Q05 Q23.

Simplest reader correctness. Bounded reader stop precedes release; long transactions/TTL-only revocation rejected. Revisit only from measured contention.

**Alternatives retained:** Per-object leases; long-lived metadata read transactions. Record actual candidate evidence and reviewer disposition in `docs/decisions/TD-ADR-04.md` before public format/profile freeze. On contradiction with the TRS, stop affected work for a specification-change request.

### TD-ADR-05 — Uncompressed LFAR/1 logical portable archive

**Status:** DESIGN_BASELINE_REQUIRING_QUALIFICATION; not operator-accepted ADR. **Design:** D14. **Tasks:** LF-T032. **Gates:** Q24 Q26 Q32.

Small strict streaming framing without compression, links or executable schema. Requires truncation/path/overflow/seal corpus before public major freeze; interoperability tradeoff retained.

**Alternatives retained:** Constrained ZIP64 STORED; directory-only export. Record actual candidate evidence and reviewer disposition in `docs/decisions/TD-ADR-05.md` before public format/profile freeze. On contradiction with the TRS, stop affected work for a specification-change request.

### TD-ADR-06 — Private memory-only browser session capability

**Status:** DESIGN_BASELINE_REQUIRING_QUALIFICATION; not operator-accepted ADR. **Design:** D15. **Tasks:** LF-T037. **Gates:** Q29.

No URL/log/localStorage secret; exact Host/Origin and read-only routes. Token holder receives scoped read authority, not a malicious-local-user guarantee.

**Alternatives retained:** URL bearer token; authenticated cookie session. Record actual candidate evidence and reviewer disposition in `docs/decisions/TD-ADR-06.md` before public format/profile freeze. On contradiction with the TRS, stop affected work for a specification-change request.

### TD-ADR-07 — Oldest-feasible admission with scarce-dimension drain

**Status:** DESIGN_BASELINE_REQUIRING_QUALIFICATION; not operator-accepted ADR. **Design:** D09. **Tasks:** LF-T019. **Gates:** Q18.

Deterministic bounded anti-starvation while disjoint work continues. Measure throughput/interference before changing policy.

**Alternatives retained:** Strict FIFO head blocking; unrestricted feasible backfill. Record actual candidate evidence and reviewer disposition in `docs/decisions/TD-ADR-07.md` before public format/profile freeze. On contradiction with the TRS, stop affected work for a specification-change request.

### TD-ADR-08 — Terminal completion proposal then worker exit

**Status:** DESIGN_BASELINE_REQUIRING_QUALIFICATION; not operator-accepted ADR. **Design:** D06 D08 D10. **Tasks:** LF-T006 LF-T007. **Gates:** Q01 Q02 Q04.

Avoid ACK/quiescence cycle: fresh process tree stops before bytes finalize; terminal receipt reaches command caller. Intermediate effect intent ACK remains separate.

**Alternatives retained:** Worker waits for durable terminal ACK before exit. Record actual candidate evidence and reviewer disposition in `docs/decisions/TD-ADR-08.md` before public format/profile freeze. On contradiction with the TRS, stop affected work for a specification-change request.

## Blocked and future decisions

B01/B02/B03 remain operator decisions; B04 is narrowed only by receiving the reference brief. PSC-001 stays proposed and NOT_APPLIED. No target exclusion, numeric default, public identity or redistribution license is chosen here.

Future/deferred: reusable workers (LF-T050/Q35), legacy importer (LF-T051/Q36), redb alternate (LF-T052), in-process PyO3, BLAKE3 identity migration and Salsa planning. Only the first three have scoped ledger tracks; speculative embedding/hash/query-framework work needs measured need and an ADR before becoming implementation work. Do not let optional tracks block a baseline that does not ship them.

## Final review decisions and amendment boundaries

The later operator/performance input is authoritative for the recorded direction, not evidence of a tested implementation. [Amendments](supporting/amendments/AMENDMENTS_FINAL.md) preserve exact scope and precedence. [Machine-readable decision index](supporting/decision_register_FINAL.json) also validates risk/task/test references. Original architecture alternatives and candidate text remain in `inputs/`.

| ID | Disposition | Decision and boundary |
|---|---|---|
| REV-ADR-01 | `DIRECTION_RECORDED_PROFILE_UNQUALIFIED` | Source-approved performance/platform/license direction; exact registrations pending. No numerical target is a measured result; frozen source rows remain intact. Tasks: LF-T043, LF-T044, LF-T045, LF-T047; tests: PB-22. |
| REV-ADR-02 | `DIRECTION_RECORDED_SCOPE_REGISTRATION_PENDING` | Storage-mediated, read-only OpenLineage observation interchange. Supersedes only the live observation receiver, not the required local read-only UI or scheduler authority. Tasks: LF-T055, LF-T056, LF-T057; tests: AT-F05, PB-07, PB-08, PB-09, PB-10, PB-11, PB-12, PB-24. |
| REV-ADR-03 | `DESIGN_CORRECTION_REQUIRING_BROWSER_QUALIFICATION` | Public UI assets plus authenticated same-origin POST queries. POST is a read-only query transport; no mutation route. Missing/foreign Origin rejected on data routes; ordinary asset GETs need not carry Origin. Tasks: LF-T037, LF-T038; tests: AT-F04, Q29. |
| REV-ADR-04 | `DESIGN_CORRECTION_REQUIRING_PLATFORM_QUALIFICATION` | Native pre-import gate and isolated no-site Python bootstrap. -I alone does not imply -S; verified bootstrap must not load project/site customization before a durable execution permit. Tasks: LF-T006, LF-T008; tests: AT-F02, Q02, Q20. |
| REV-ADR-05 | `DESIGN_CORRECTION_REQUIRING_STORE_QUALIFICATION` | Versioned as-of projections and STRICT metadata counters. A filter on latest rows cannot reconstruct overwritten old values. Raw facts remain authoritative; versioned projections are rebuildable. Tasks: LF-T005, LF-T026, LF-T054; tests: AT-F03, Q06, PB-26. |
| REV-ADR-06 | `IMPLEMENTATION_COMPLETION_DETAIL` | Typed worker payload dispatch and explicit record hash preimage. Schema shapes do not establish authorization, state-machine, ID or integer-range validity; semantic predicates are mandatory. Tasks: LF-T003, LF-T006; tests: AT-F06, Q11, Q20. |
| REV-ADR-07 | `PROPOSED_ADR_CAPABILITY_GATE` | Independent job adapter, not detached local workers. Remote service owns lifecycle only after explicit launch-intent/permission protocol; optional and independently qualified. Tasks: LF-T058; tests: PB-19, Q25. |
| REV-ADR-08 | `BLOCKED_PROPOSED_ADR` | Portable continuation separate from passive backups. Backup remains inactive on restore. Cross-host resume needs explicit environment/data closure, scope and ownership protocol. Tasks: LF-T059; tests: PB-20. |
| REV-ADR-09 | `BLOCKED_PROPOSED_ADR` | Successor sparse-map identity format. No silent BLAKE3, hash-tree or map-ID change; current complete validation remains O(N). Tasks: LF-T060; tests: PB-15. |
| PSC-001 | `PROPOSED_TRS_AMENDMENT_NOT_APPLIED` | Preserve Linux permission witness. LF-SEC-013 stays binding; additional platform witnesses do not replace it. Tasks: LF-T036; tests: VT-SEC-013. |
