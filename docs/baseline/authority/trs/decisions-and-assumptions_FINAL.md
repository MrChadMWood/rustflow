# LocalFlow — Final decisions and assumptions

**Revision:** 1.1-final · **Readiness:** READY_WITH_SCOPED_BLOCKERS

## Decision semantics

SOURCE_DIRECTION identifies a corroborated broad product direction. AUDITOR_DERIVED identifies a source-grounded operational interpretation adopted under the current finalization task, not a claim of prior operator sign-off. PROPOSED_AMENDMENT is not active until approved. A blocker limits the stated activity, not all work on every linked requirement. Architecture choices remain choices; ordinary downstream design is not blocked merely because code has not been written.

## Interpretations and retained decision IDs

| ID | Status | Decision and basis | Affected obligations |
|---|---|---|---|
| D01 | SOURCE_DIRECTION | Rust owns authoritative semantics; Python is authoring/user execution. A02 native-engine discussion and A04 contextual corroboration; detailed clauses remain operational interpretations. | LF-RUN-001; LF-ENG-001; LF-ENG-002 |
| D02 | SOURCE_DIRECTION | Python, YAML and both blueprint builder forms converge on one normalized model. A02 equal-frontends and blueprint discussion; no separate YAML scheduler. | LF-YAM-001; LF-BPT-001; LF-AUT-005 |
| D03 | AUDITOR_DERIVED / DEBLOAT | Require embedded durable metadata and immutable managed content; SQLite is a candidate, not the only viable engine. Source outcome is service-free durable state. A mandatory database implementation is unnecessary before architecture qualification. | LF-LIF-006; LF-ART-005; LF-PUB-004; LF-SEC-015 |
| D04 | PROPOSED_AMENDMENT | Q-LINUX-1 remains a possible first qualification family, not an approved support matrix. Exact platform exclusions and Python families lack operator approval; B02 applies. | LF-OPS-001; LF-OPS-010; LF-OPS-012 |
| D05 | AUDITOR_DERIVED | The requested browser is explicit-start, loopback/session-authorized and read-only in R1. Inspection need does not imply network mutation or multi-user administration. | LF-LIF-005; LF-SEC-008; LF-SEC-010 |
| D06 | AUDITOR_DERIVED | Fresh workers are the default; reusable workers require the conditional qualification gate. Source discusses startup costs but does not justify hidden state contamination or weaker cancellation. | LF-RUN-007; LF-RUN-008 |
| D07 | PROPOSED_AMENDMENT | Numeric performance budgets remain proposals until prospectively approved; efficiency and honest measurement stay mandatory. A02 labels targets illustrative/test-and-revise; candidate D07 is not operator approval. B01 blocks acceptance. | LF-PER-002–007; LF-PER-013 |
| D08 | AUDITOR_DERIVED | Strict bounded YAML; no executable tags, aliases/merge expansion or implicit remote resolution. Passive authoring path and resource-safety outcomes require an explicit supported subset. | LF-YAM-002; LF-YAM-003; LF-YAM-004; LF-YAM-013 |
| D09 | AUDITOR_DERIVED | Upstream frameworks/tools remain precedents or optional qualified integrations rather than mandatory core dependencies. Service-free native outcome and maintainability; no evidence for generalized framework coupling. | LF-ENG-004; LF-INT-007; LF-INT-008 |
| D10 | AUDITOR_DERIVED | Separate definition/computation/content/check/event identities; bind actual consumed inputs and environment. Value-sensitive reuse and honest provenance fail when these identities collapse. | LF-IDN-001; LF-IDN-011; LF-PLN-015; LF-PLN-016 |
| D11 | AUDITOR_DERIVED | Atomic-result-set claims apply to managed accepted revisions and participating pinned readers only. Arbitrary external destinations do not join the local transaction; reader pins matter during reclamation. | LF-PUB-004; LF-PUB-010; LF-ART-013 |
| D12 | SOURCE_LIMITATION | LocalFlow remains an internal label, not an approved brand/package/repository. No name, ownership or licensing decision was supplied. B03 applies. | LF-GOV-001; LF-ENG-009 |
| D13 | AUDITOR_DERIVED | Cancellation completion requires proven stop; stale-message fencing does not establish quiescence. Candidate RUN-010 conflicts with LIFE-1; counterexample is an old surviving worker. | LF-RUN-010; LF-RUN-011; LF-RUN-013 |
| D14 | AUDITOR_DERIVED | Rollback appends a fresh revision; publication intent retry deduplicates its original commit. Prevents stale-baseline ABA and duplicate history after lost acknowledgements. | LF-PUB-007; LF-PUB-011; LF-IDN-011 |
| D15 | AUDITOR_DERIVED | Restored workspaces are inactive new incarnations; external intent identity and approvals need explicit reconciliation. Copying recorded history must not copy live authority or automatically repeat external work. | LF-OPS-011; LF-RUN-024 |
| D16 | AUDITOR_DERIVED | Deletion can remove permitted payload while preserving nonsecret historical truth and capability-loss labels. Append-only history is not indefinite retention authority; no physical/remote erasure guarantee. | LF-IDN-005; LF-SEC-019 |
| D17 | AUDITOR_DERIVED | Six local trigger predicates have explicit C/B/U and data-readiness precedence; overall requested success is not a leaf exit code. Closes an operational omission without advertising full Airflow parity. A broader parity request requires an amendment. | LF-RUN-003; LF-RUN-022; LF-AUT-008 |
| D18 | AUDITOR_DERIVED | No schema-only, null/empty, synthetic or orphan PASS can qualify the product. Reproduced permissive candidate-schema counterexample; substantive evidence review remains necessary. | LF-VER-001; LF-VER-011; LF-VER-010 |

## Proposed numeric targets — not active acceptance

PA01 (B01) retains LF-PER-002–007 exactly as pending targets. Rejecting or replacing them requires an explicit prospective operator decision because they affect acceptance meaning. Their removal from the active mandatory set does not make performance acceptance pass; LF-PER-013 and LF-VER-010 keep that gate closed.

| Proposed ID / metric | Candidate number and fixture | Current disposition |
|---|---|---|
| LF-PER-002 native startup | Warm help/version p95 ≤50 ms; no Python startup/workspace mutation | Pending B01 |
| LF-PER-003 stored plan | 10,000 nodes / 20,000 forward edges, unchanged metadata; p95 ≤250 ms | Pending B01 |
| LF-PER-004 coordinator RSS | ≤50 MiB on 100-node, four-fresh-worker fixture; other processes reported separately | Pending B01 |
| LF-PER-005 handoff growth | RSS delta ≤16 MiB between 1 MiB and 5 GiB artifact fixtures | Pending B01 |
| LF-PER-006 large mapping | 1,000,000 keys; coordinator ≤512 MiB; simulation is not real task throughput | Pending B01 |
| LF-PER-007 distribution | Compressed native+SDK ≤40 MiB; with UI ≤80 MiB | Pending B01 |

PA02 (B02) retains Q-LINUX-1—Linux x86_64, same-host local ext4, CPython 3.12/3.13—as a proposed feasibility starting point only. These Python families are not described as latest versions. No exact kernel/libc/toolchain/SQLite/device build is selected or qualified.

PA03 (B02, and B01 where a number is a performance threshold) retains the author’s original operational defaults as candidate settings: source 8 MiB/64 nesting levels; blueprint depth 32; mapping 1,000,000 keys; dispatch queue 4,096; control frame 1 MiB; inline value 64 KiB; log buffer 8 MiB; archive metadata 32 MiB; archive 100,000 entries/16 GiB total/8 GiB per entry; UI page 1,000 entries; parser 128 MiB RSS; cancellation grace/reap observation 5 seconds each; idle wait 30 seconds. These do not prescribe approved release limits. Finite per-item AND aggregate bounds are mandatory; actual defaults are chosen, approved and qualified in QUAL-1.

The candidate warm-sampling proposal is 20 warmups plus 200 process samples. Its comparative proposal is 30 paired blocks, 95% bootstrap intervals with 10,000 resamples and a 10% practical improvement. These are retained hypotheses/protocol starting points, not universal statistical standards or an assertion of adequate precision. The final PERF-1 requires prospective unit/precision/stopping/multiplicity/invalidity decisions before comparative acceptance.

## Assumptions and qualification actions

| ID | Status | Assumption / limitation | Validation and owner | Claim consequence |
|---|---|---|---|
| A-01 | SUPPORTED_INPUT_OBSERVATION | No implementation/release benchmark is supplied. | Supply a specific repository/build before assessing actual migration, compatibility or runtime behavior. Owner: Requirements lead. | B04; no product PASS claim. |
| A-02 | ASSUMPTION_SUBJECT_TO_VALIDATION | Trusted tasks operate in one local user domain; passive data may be hostile. | Confirm risk posture at scope freeze; separate hostile-task/multi-user isolation requires approved scope. Owner: Security/product leads. | No arbitrary-Python sandbox claim. |
| A-03 | UNQUALIFIED_ENVIRONMENT_ASSUMPTION | Selected storage and devices honor the specified synchronization/locking contract. | Qualify exact filesystem/device/engine paths and fault model; distinguish process crash from power loss. Owner: Storage/release leads. | Durability only within qualified fault model. |
| A-04 | UNMEASURED_HYPOTHESIS | Proposed budgets may be achievable without weaker isolation/durability. | Approve B01 profile, run measurements, retain failures and simplify where justified. Owner: Performance lead. | No target achieved or superiority claim. |
| A-05 | CONDITIONAL_ASSUMPTION | Selected sources expose observations sufficient to bind consumed versions and completeness. | Qualify snapshot/versioned-read contract or mark unknown/noncacheable; test concurrent changes. Owner: Adapter/planner leads. | No implicit freshness/completeness or arbitrary remote repeatability. |
| A-06 | CONDITIONAL_ASSUMPTION | Relevant Python execution dependencies can be declared conservatively. | Record actual selected implementation/environment; untracked dynamics stay opaque unless explicitly trusted. Owner: SDK lead. | Declared contract is not a proof of arbitrary-code purity. |
| A-07 | DERIVED_SCOPE_INTERPRETATION | A bounded familiarity subset, not provider/namespace compatibility, serves the adoption goal. | Review explicit AF-FAMILIAR-1 exclusions at scope freeze; use approved amendment for broader compatibility. Owner: Product owner. | No silent operator/task/trigger approximation. |
| A-08 | CONDITIONAL_ASSUMPTION | Consumers seeking atomic-set consistency use valid revision pins. | Test pin acquisition/release/expiry and GC races; reject unsupported consumer models. Owner: Storage lead. | Arbitrary path readers do not inherit atomic publication. |
| A-09 | POINT_IN_TIME_LIMITATION | Primary-source observations remain appropriate until rechecked at consequential decisions. | Reopen exact official revision/advisories at dependency selection and release. Owner: Release lead. | Review is not continuous monitoring; no qualified latest dependency. |
| A-10 | INPUT_LIMITATION | Supplied design notes and secondary context corroborate direction but do not contain every operator approval. | Obtain explicit decisions for B01/B02/B03 and any disputed intent. Owner: Product/requirements leads. | No unseen approval is invented; unaffected greenfield work continues. |

## Open decisions

| ID | Decision | Owner | Gate | Boundary |
|---|---|---|---|
| O01 | Public name, repository owner and package/distribution identifiers | Product owner | Before public publication | B03 |
| O02 | Project license, source incorporation and dependency redistribution | Product owner / appropriate reviewer | Before incorporation/redistribution or release | B03 |
| O03 | Prospective budgets, workloads, margins, reference hardware and measurement protocol | Product/performance leads | Before acceptance sampling or numerical scope freeze | B01 |
| O04 | Required platform/interpreter/filesystem family and exact qualification builds | Product/release leads | Before platform-specific scope freeze/support claims | B02 |
| O05 | Embedded metadata engine, runtime crates, packaging and optional integration versions | Architecture/release leads | Before committing dependency/format interfaces and release qualification | Architecture decision; selected tools remain unqualified until evidence |
| O06 | Exact identity encoding, collision/version policy, protocol framing and public signatures | Architecture lead | Before cross-language persistence/interoperability qualification | Architecture decision; ID-1/IPC-1 invariants already fixed |
| O07 | Finite default source/aggregate/parser/log/pin/lifetime/worker limits and override policy | Product/runtime/release leads | Before freezing QUAL-1 operational defaults | B02; numeric performance acceptance also B01 |

## Scoped blockers and closure criteria

<a id="b01"></a>
### B01 — OPEN

**Owner:** Operator/product owner with performance lead. **Decision:** Approve numeric performance metrics, margins, reference workloads/hardware and prospective analysis; accept or replace the six retained proposals.

**Blocked scope:** Numeric performance acceptance, performance-sensitive scope freeze and release acceptance. Exploratory measurements and architecture analysis remain allowed.

**Affected IDs:** LF-PER-001, LF-PER-002, LF-PER-003, LF-PER-004, LF-PER-005, LF-PER-006, LF-PER-007, LF-PER-013, LF-PER-014, LF-VER-010.

**Closure:** Versioned approval dated before acceptance sampling, covering metric/workload/capacity/margins/machine/durability/isolation/costs and decision rules. A changed target becomes an approved successor baseline, never a retroactive PASS.

<a id="b02"></a>
### B02 — OPEN

**Owner:** Operator/product owner with release and storage/runtime leads. **Decision:** Approve the mandatory first-release platform/interpreter/filesystem family and finite operational defaults; then qualify exact builds.

**Blocked scope:** Declaring exact supported platform exclusions, freezing OS-specific acceptance and claiming platform-qualified storage/supervision/packaging. Portable core architecture and candidate feasibility work remain allowed.

**Affected IDs:** LF-OPS-001, LF-OPS-010, LF-OPS-012, LF-VER-010.

**Closure:** Versioned QUAL-1 decision naming required targets and finite LIM-1/LIFE-1 defaults, followed by actual per-target qualification. No assumption that Linux/ext4 or CPython 3.12/3.13 was already approved.

<a id="b03"></a>
### B03 — OPEN

**Owner:** Operator/product owner and appropriate license/redistribution reviewer. **Decision:** Set public name/repository ownership/distribution identifiers and approve project/dependency licensing before incorporation or redistribution.

**Blocked scope:** Public name/availability claims, unapproved source incorporation or redistribution, and public release. Requirements/architecture drafting are unaffected.

**Affected IDs:** LF-SEC-014, LF-ENG-003, LF-ENG-009, LF-VER-010.

**Closure:** Recorded ownership/naming decisions and actual dependency/license inventory/review for the chosen source/builds. No capability-document URL substitutes for permission.

<a id="b04"></a>
### B04 — OPEN_INPUT_LIMITATION

**Owner:** Operator/product owner and requirements lead. **Decision:** Supply the full original operator brief and any existing implementation when detailed approval, migration or compatibility with that implementation is asserted.

**Blocked scope:** Only claims depending on unseen approval or an existing implementation. Greenfield design, future format-upgrade requirements and all source-grounded work remain in scope.

**Affected IDs:** LF-GOV-003, LF-ENG-009, LF-OPS-006.

**Closure:** Either supply and review the specific missing authority/repository at the relevant gate, or explicitly confirm the greenfield-only assumption and required project direction; no retroactive runtime claim follows.

## Amendment and evidence rules

Preserve original and replacement text, stable IDs, changed acceptance meaning, rationale, approvals and timing. A new obligation receives a new ID; a merged ID remains a tombstone. A new acceptance target cannot retroactively convert a measured failure into PASS. Restored/deleted content cannot silently change prior outcome facts. Conditional applicability is recorded for shipped capabilities and cannot hide a mandatory failure.

All product checks remain NOT_EXECUTED_PRODUCT. There is no claim of implementation readiness, actual dependency qualification, achieved budgets, power-loss safety, arbitrary-code isolation, global exactly-once effects, complete replay or physical erasure. Document checks qualify the package only.
