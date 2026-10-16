# Architecture Review Report — FINAL

**Assigned readiness:** `READY_WITH_SCOPED_BLOCKERS`. **Authority:** final TRS 1.1-final, unchanged. **Review basis:** exact supplied source ZIP, candidate ZIP and finalizer directive; current primary-source observations; no product implementation repository or runtime evidence.

## Outcome

Retain the finite Rust single-owner modular monolith, fresh supervised workers, immutable file data plane, common Python/YAML/blueprint semantics, isolated candidate checks, accepted-event CAS, coarse reader/GC guard and read-only on-demand browser. These were already defensible features of the candidate; this audit does not pretend to have invented them or discovered implementation failures in an unprovided repository.

The material repairs are selected-engine qualification and the redb reader boundary; online-backup metadata/content cut; crash-complete deletion ordering; explicit fake-service versus real-destination gates; optional feature activation gates; exact owner/requirement allocation; an incomplete native-backup public-interchange alternative; current-source/version/notice records; and allowed final readiness vocabulary. No authoritative requirement was rewritten, merged, waived or activated. PSC-001 remains a conditional proposed amendment, not applied.

Both supplied packages were independently rerun through their included structural validators with manifest checks. The TRS recheck passed 11 check groups; the candidate recheck passed 14,076 assertions. This is a useful integrity baseline, not evidence against the semantic/qualification issues found here. Final-package validation and adversarial document-test results are in [the validation report](ARCHITECTURE_VALIDATION_REPORT_FINAL.md), with raw logs and runnable checker included.

## Input and evidence boundary

The candidate's embedded TRS ZIP is byte-for-byte identical to the separately supplied final TRS ZIP. Original archives/directive remain unchanged in `inputs/`; the complete authoritative TRS is also extracted for direct handoff. The [input identity record](supporting/input_identity_FINAL.json) includes exact SHA-256 and member identities. Source compatibility and original-brief claims depending on unseen material remain B04-scoped, not inferred from prior conversations. Supporting source notes are context, not hidden operator approval.

Current verification used official upstream specifications, project documentation, release pages and published package metadata/source views. The final register contains 40 narrow observation records including failed exact-source fetches and the redb version-view mismatch. No repository was built, dependency graph locked, real device/process/service exercised, release signed or benchmark measured. No claim that a package has no vulnerabilities follows from reading its documentation. All technologies remain unqualified for LocalFlow, and all 36 product/compatibility spike entries remain NOT_RUN.

## Fourteen required audit passes

| Pass | Review and disposition | Residual boundary |
|---|---|---|
| 1. Requirements | Reconciled all 236 IDs, 225 unconditional and three conditional obligations, six proposals, two retired IDs and 78 profile units. Added exact primary accountable owners and bounded locators. | Structural joins are not proof of implemented acceptance. All source text and criteria remain unchanged. |
| 2. Boundaries/authority | Consolidated one mutable-datum owner inventory, process/trust/data/control/admin/evidence boundaries and fourteen interface contracts. | Actual owner fencing, process death and transactional behavior require real Q01/Q02/Q03 evidence. |
| 3. Alternatives | Retained 34 decisions/69 option rows across correctness, security, operations, cost/capacity, testability, portability and reversibility. Completed redb read strategy and native-backup/interchange comparison. | No operator choice is resolved by familiarity. Some options are complementary strategies; invalid out-of-scope comparators are not counted as compliant solutions. |
| 4. Tooling/protocol | Rechecked exact needed capabilities and current observations; separated source releases from actual linked builds, feature flags and licenses; added CPython. | Exact lock/source/checksum/advisory/notice inventory, timezone data, baselines and support matrix remain open at selection gates. |
| 5. Simplicity | Kept modular monolith, fresh workers and coarse guards; removed repeated decision narratives as competing reading obligations. No new services/frameworks. | Finite hard-bound helpers only where required; optional integrations never become default prerequisites. |
| 6. Identity/lifecycle | Verified separate content/event/attempt/intent domains, typed canonicalization, environment/consumed-input identity, retention and migration. Added deletion crash sequence. | Canonical vectors, actual source consumption and storage durability still need Q11/Q14/Q23. |
| 7. Correctness/failure | Reviewed invalid/stale/partial/corrupt/overloaded/unauthorized/canceled/unavailable states, retries/deferrals, ACK races, ABA and lost replies. Repaired backup cut. | No database/file or external-effect atomicity claim beyond explicitly qualified boundaries. |
| 8. Security/privacy | Retained trusted-code/passive-hostility distinction, credential scope, channel binding, defensive DB reads, actual path containment and read-only web controls. | No same-user hostile-code sandbox, transformed-secret detection or physical-erasure guarantee. PSC-001 still conditional. |
| 9. Performance/capacity/cost | Accounted coordinator/worker/helper/browser, input/hash/copy, queue/storage/WAL, logging, maintenance, preparation, service and operator costs. Preserved finite aggregate admission. | Numeric targets/defaults and baseline choice remain B01/B02 gated; no performance result. |
| 10. Observability/reproduction | Kept essential facts apart from optional profiling; predicted/observed/derived and report/replay/repeatability/statistical reproduction stay distinct. | Independent oracles/review and observer-effect measurements are future qualification. |
| 11. Testing/qualification | Repaired engine-sensitive prerequisite/receipt scope, Q25 core versus destination, and added Q35/Q36 activation tests. Retained real-system evidence requirements. | Documentation/mock results cannot substitute for storage/process/platform/destination evidence. |
| 12. Operations/evolution | Reviewed clean native/pip installs, offline prepared use, explicit upgrades, while-writes backup, inert restore, archive continuity, cleanup and incident context. | B02/B03 approvals and actual clean-install/restore tests remain unexecuted; no invented legacy compatibility. |
| 13. Handoff/economy | Added exact input binding, reading order, fixed/conditional/open decisions, freeze sequence, concrete spikes and a small context index. | Matrices are indexes, not parallel authorities; use source cases for acceptance. |
| 14. Adversarial outcomes | Challenged apparently plausible success subsidized by stale receipts, fake-service-as-real proof, hidden warm state, changed backup cut, unexecuted checks, retained old workers and optional-scope leakage. | Final E0 validator deliberately rejects structural counterexamples but cannot prove all semantic/failure properties. |

## Findings and applied changes

Severity describes possible consequence if the design gap were implemented, not a demonstrated product exploit. `REPAIRED` means the final document contract/test obligation is corrected; runtime effectiveness is not claimed. The machine-readable ledger is [audit_findings_FINAL.csv](supporting/audit_findings_FINAL.csv).

### AF-001 — QUALIFICATION_REPAIR / HIGH

**Observed:** Candidate Q04 and Q27 depend on Q03, which was defined specifically as actual SQLite/WAL qualification, despite a real redb alternative.

**Disposition:** Make Q03 a selected-store preflight with SQLITE_WAL, SQLITE_ROLLBACK and REDB_SNAPSHOT branches; downstream receipts bind the same store/build/profile. LF-SEC-015 stays conditional.

**Evidence:** Candidate supporting/qualification_spikes.csv Q03/Q04/Q27; final architecture A08/A15. **Decisions:** AD-002;AD-030. **Requirements:** LF-SEC-015;LF-ART-005;LF-SEC-018;LF-VER-010. **Gates:** Q03;Q04;Q27;Q30. **Status:** `REPAIRED_DOCUMENT_CONTRACT; PRODUCT_NOT_RUN`.

### AF-002 — ARCHITECTURE_CORRECTION / HIGH

**Observed:** The redb option did not resolve independent concurrent reader processes. Inspected upstream source/release material marks its multi-process route experimental.

**Disposition:** Require single database owner plus bounded sealed read snapshots as the baseline alternative; gate any exact experimental direct-sharing profile separately. Charge additional snapshot/transport/index cost.

**Evidence:** Candidate AD-002/AD-020; V007-V009 and V040. **Decisions:** AD-002;AD-020;AD-023. **Requirements:** LF-LIF-006;LF-ART-013;LF-RPR-001;LF-SEC-018;LF-OPS-005. **Gates:** Q03;Q05;Q27. **Status:** `REPAIRED_CONDITIONAL_ALTERNATIVE; EXACT_SOURCE_AND_RUNTIME_OPEN`.

### AF-003 — ARCHITECTURE_CORRECTION / HIGH

**Observed:** The candidate says snapshot then copy its references, but does not specify which snapshot determines the reference set when incremental online backup restarts.

**Disposition:** Enumerate references from the completed copied metadata snapshot; retain content guard throughout; interleave writer/GC and detect an intentionally wrong-cut copy in Q26.

**Evidence:** Candidate ARCHITECTURE_OPTIONS.md §7.4 / line 324 (online backup paragraph) and AD-028; V005. **Decisions:** AD-028;AD-020. **Requirements:** LF-OPS-005;LF-ART-008;LF-ART-013;LF-OPS-011. **Gates:** Q26. **Status:** `REPAIRED_ORDERING_CONTRACT; PRODUCT_NOT_RUN`.

### AF-004 — ARCHITECTURE_CORRECTION / MEDIUM

**Observed:** Candidate describes roots, deletion and payload tombstones but leaves crash ordering between availability metadata and physical unlink unspecified.

**Disposition:** Add durable deletion intent/conservative unavailability before unlink, directory-durability handling, idempotent completion and fresh verified availability on reinstallation.

**Evidence:** Candidate ARCHITECTURE_OPTIONS.md §7.2 and AD-020; no product implementation was inspected. **Decisions:** AD-020;AD-018. **Requirements:** LF-ART-006;LF-ART-007;LF-ART-010;LF-ART-013;LF-SEC-019;LF-VER-004. **Gates:** Q23. **Status:** `REPAIRED_LIFECYCLE_COMPLETION; PRODUCT_NOT_RUN`.

### AF-005 — TRACEABILITY_REPAIR / MEDIUM

**Observed:** Candidate already covers all 236 IDs, but many rows fan out across broad family-level responsibilities without a unique primary accountable role.

**Disposition:** Retain exact normative/pass/status/applicability text and all source profile units; assign one primary component/owner and bounded architecture locator per requirement, with explicit conditional/proposed/retired categories.

**Evidence:** Candidate architecture_coverage.csv and profile_clause_coverage.csv; final source-parity validator. **Decisions:** AD-030;AD-032. **Requirements:** LF-GOV-003;LF-GOV-007;LF-ENG-001;LF-VER-001. **Gates:** Q30. **Status:** `REPAIRED_INDEX; NOT_A_SEMANTIC_PROOF`.

### AF-006 — CURRENT_FACT_UPDATE / MEDIUM

**Observed:** Some candidate latest-version/licensing observations were stale or incomplete: redb, saphyr-parser, PyO3 and source-view chronology require separation.

**Disposition:** Recheck primary pages, record version-specific failed fetches/view mismatch, recover saphyr inherited notice-set requirement, and retain no source pin/qualification claim.

**Evidence:** V007-V014; V025; V039-V040. **Decisions:** AD-002;AD-005;AD-004;AD-032. **Requirements:** LF-SEC-014;LF-VER-009;LF-ENG-003. **Gates:** Q03;Q08;Q31. **Status:** `UPDATED_OBSERVATIONS; EXACT_LOCK_LICENSE_AND_BUILD_OPEN`.

### AF-007 — QUALIFICATION_REPAIR / MEDIUM

**Observed:** Candidate tooling uses ESTABLISHED_PRIMITIVE, which mixes upstream maturity language with the requested final qualification taxonomy. It does not establish product qualification.

**Disposition:** Use only explicit candidate/qualified/experimental/deferred/unsupported/current-blocked classifications and retain NOT_QUALIFIED on every technology. No previously qualified product is being downgraded.

**Evidence:** Candidate tooling.json and final tooling_FINAL.json. **Decisions:** AD-030;AD-034. **Requirements:** LF-ENG-009;LF-VER-009;LF-VER-010. **Gates:** Q30;Q31. **Status:** `REPAIRED_CLASSIFICATION`.

### AF-008 — QUALIFICATION_REPAIR / MEDIUM

**Observed:** Q25 combines core fake-service behavior and actual destination proof; Q26 depends on that combined index, allowing an overly broad reading of backup prerequisites.

**Disposition:** Separate mandatory Q25 core uncertainty receipt from separately activated destination receipts; Q26 requires only the core unless a specific real adapter is under test.

**Evidence:** Candidate Q25/Q26; final spike activation and receipt contracts. **Decisions:** AD-021;AD-028;AD-030. **Requirements:** LF-VER-005;LF-RUN-024;LF-OPS-005;LF-OPS-011. **Gates:** Q25;Q26;Q30. **Status:** `REPAIRED_BRANCH_SCOPE; NO_CORE_EFFECT_TEST_REMOVED`.

### AF-009 — QUALIFICATION_REPAIR / MEDIUM

**Observed:** Optional reusable workers and legacy import are disabled, but their later activation needs a precise isolated gate instead of an implicit broad test allocation.

**Disposition:** Add Q35/Q36 with concrete contamination/fidelity fixtures and negative controls; default profile excludes them explicitly. Required browser and first-class blueprints remain in core scope.

**Evidence:** Authoritative conditional requirements; final spike/profile registries. **Decisions:** AD-007;AD-016;AD-030. **Requirements:** LF-RUN-008;LF-BPT-008. **Gates:** Q35;Q36. **Status:** `REPAIRED_ACTIVATION_GATES; FEATURES_NOT_SHIPPED`.

### AF-010 — OPTION_COMPLETION / MEDIUM

**Observed:** AD-022 option B lists native DB snapshot plus objects. It is useful private backup but incomplete as an engine-independent public interchange alternative, although the leading option was already logical.

**Disposition:** Complete B with mandatory passive logical interchange companion or reject it for public interchange; do not describe native backup alone as equivalently meeting the requirement.

**Evidence:** Candidate AD-022 option table and reversal text; final matrix AD-022.B. **Decisions:** AD-022. **Requirements:** LF-ART-008;LF-INT-010;LF-RPR-001;LF-OPS-008. **Gates:** Q24;Q32. **Status:** `REPAIRED_ALTERNATIVE; LEADING_RECOMMENDATION_RETAINED`.

### AF-011 — QUALIFICATION_REPAIR / HIGH

**Observed:** A gate-name-only join can accept otherwise plausible evidence for a different engine, feature or destination. Candidate schemas do not make that sufficient as a source requirement, but architecture activation needs an explicit contract.

**Disposition:** Use exact profile/branch identity in existing evidence scope; add wrong-branch and fake-as-real controls. No new competing product evidence schema or release authority.

**Evidence:** EVIDENCE-1 plus repaired I11/A15 and E0 negative-test program. **Decisions:** AD-030;AD-034. **Requirements:** LF-VER-001;LF-VER-010;LF-VER-011. **Gates:** Q03;Q25;Q30. **Status:** `REPAIRED_SCOPE_BINDING; PRODUCT_GATE_NOT_IMPLEMENTED`.

### AF-012 — TRACEABILITY_REPAIR / MEDIUM

**Observed:** Component descriptions were sound but mutable metadata, file availability, live guards, external authority and administrative output ownership were spread over long narratives.

**Disposition:** Consolidate an explicit datum-owner/persistence inventory and minimum interface contracts; C08 policy is not a second finalizer, C12 uses the same source mutation lane, C13 is development-only.

**Evidence:** Candidate components/interface registry and sections 3–8; final A02/A03. **Decisions:** AD-001;AD-003;AD-019;AD-028. **Requirements:** LF-LIF-006;LF-ENG-001;LF-ENG-002. **Gates:** Q01;Q22;Q26. **Status:** `REPAIRED_HANDOFF_BOUNDARY; NO_DUPLICATE_IMPLEMENTATION_ASSERTED`.

### AF-013 — SIMPLIFICATION / LOW

**Observed:** Decision rationale was repeated across a very large options report, matrix and ADR narrative; optional infrastructure could be mistaken for mandatory components.

**Disposition:** Use one final contract narrative, a 34-decision seed index and structured matrices. Keep fourteen logical roles, not fourteen services; no new broker, plugin marketplace, permanent helper or framework dependency.

**Evidence:** Candidate main/ADR size and topology; final reading map. **Decisions:** AD-001;AD-032;AD-033. **Requirements:** LF-ENG-001;LF-ENG-004;LF-ENG-007. **Gates:** Q31. **Status:** `REPAIRED_DOCUMENT_ECONOMY`.

### AF-014 — ARCHITECTURE_CORRECTION / LOW

**Observed:** Candidate main header uses READY_FOR_TDD_WITH_SCOPED_CONDITIONS, which is not an allowed finalizer readiness token.

**Disposition:** Assign exactly READY_WITH_SCOPED_BLOCKERS and state exact B01-B04/conditional decision scope; preserve the candidate unchanged in the audit ZIP.

**Evidence:** Candidate ARCHITECTURE_OPTIONS.md line 4; finalizer readiness directive. **Decisions:** AD-031;AD-034. **Requirements:** LF-GOV-005;LF-ENG-009;LF-VER-010. **Gates:** Q30. **Status:** `REPAIRED_FINAL_STATUS`.

### AF-015 — PROPOSED_TRS_AMENDMENT / MEDIUM

**Observed:** LF-SEC-013 explicitly names Linux in its other-user access denial criterion while B02 has not chosen the target family. This is not yet a contradiction.

**Disposition:** Preserve PSC-001 NOT_APPLIED. Keep Linux as a required/retained qualification lane or obtain an approved equivalent criterion amendment if the approved platform excludes Linux. Never silently substitute another OS test.

**Evidence:** Authoritative criterion and inherited candidate PSC-001. **Decisions:** AD-023;AD-034. **Requirements:** LF-SEC-013;LF-OPS-012. **Gates:** Q15;Q21;Q31;Q33. **Status:** `OPEN_CONDITIONAL_OPERATOR_DECISION; NOT_APPLIED`.

### AF-016 — TRACEABILITY_REPAIR / MEDIUM

**Observed:** Actual CPython support/identity was spread over environment and packaging choices, with no dedicated technology entry in the candidate tooling register.

**Disposition:** Add T29 with current release observation distinct from B02-approved families, actual interpreter identity and callable/import/fresh-worker compatibility gates; do not add PyO3 or free-threaded support by implication.

**Evidence:** Candidate tooling inventory; V002 and final T29. **Decisions:** AD-004;AD-009;AD-016;AD-027;AD-034. **Requirements:** LF-AUT-009;LF-RUN-007;LF-OPS-001;LF-OPS-010. **Gates:** Q07;Q10;Q21;Q31. **Status:** `REPAIRED_REGISTER; SUPPORT_STILL_UNAPPROVED`.

## Removed bloat and preserved strengths

The candidate already correctly separated writer quiescence from hashing, short metadata snapshots from content guards, cancellation requests from confirmed stops, accepted-event identity from content identity, prepared execution from optional uv preparation, custom-validator NOT_RUN from PASS, and real runtime qualification from E0 document checks. These contracts are retained rather than characterized as new fixes.

No scheduler/service/plugin framework was added. Pure kernel modules, typed adapters and development-only evidence tools remain bounded. The full original candidate is preserved for audit, but not required as a second normative narrative for TDD. The browser capability is retained because it is required by R1; starting its runtime server is optional and explicit; its runtime server is explicit-start. Required narrow preparation/effect interfaces are retained even when a particular integration implementation is deferred. This is simplification of dependencies and authority, not removal of requirements.

## Proposed amendment and unresolved decisions

PSC-001 remains `PROPOSED_CONDITIONAL_CLARIFICATION; NOT_APPLIED`. LF-SEC-013 names a Linux permission witness while B02 is open. Choosing/retaining Linux needs no rewrite; excluding Linux requires operator-approved equivalent criterion with preserved history. This audit makes no other TRS amendment. All 236 normative text/pass-criterion/status/applicability fields and 78 clause texts are preserved byte-for-byte at the string level in the final indexes and source.

B01–B04 remain exactly scoped in the handoff. Architect-controlled exact engine/canonicalization/protocol/packaging selections remain conditional until their compatibility tests close. Current-source gaps block the affected dependency/feature freeze, not the entire portable architecture. No dependency is qualified or approved merely because the final report is ready for scoped TDD work.

## Adversarial challenge set to carry into implementation

Keep the independent oracle separate from captured implementation output. A “successful” run must fail qualification if it hides weaker durability, a warm persistent worker/coordinator, off-record input hashing, suppressed failed samples, unsupported optional flags, an unexecuted required validator, stale/ABA expected parent, forged completion, a live old worker, remote commit/lost reply treated as ordinary failure, database/source mutation on passive open, archived latest-data substitution, or available metadata for missing/deleted bytes. Each named boundary has a planned spike and negative control; no aggregate score may compensate for a failed mandatory case.
