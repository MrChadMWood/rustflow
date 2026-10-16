# ADR Seed Index — FINAL

**Readiness:** `READY_WITH_SCOPED_BLOCKERS`. These are 34 seeds to formalize in TDD, not 34 operator approvals. Fixed normative constraints come from the unchanged TRS. Exact alternatives, all comparison dimensions, risks, reversibility and closure tests live in [the decision matrix](architecture_decision_matrix_FINAL.csv). Do not copy its text into a rival specification.

## Freeze rules

For each seed record the decision owner, selected exact scope, alternatives/rejection reasons, why it is the smallest sufficient option, source/build/profile identities, empirical closure evidence, data/format migration consequences and requalification triggers. A CONDITIONAL_DESIGN_RECOMMENDATION can guide a spike but cannot be stamped accepted from a documentation review. An OPERATOR_DECISION_REQUIRED item is not resolved by architect preference. Canonical bytes, on-disk engine semantics, protocol major/framing, target/defaults and packaging require the named evidence before their irreversible boundary is frozen.

Q35 and Q36 activate only if the optional capability ships. Source B01/B02/B03 approvals remain independent; actual probes do not authorize incorporation/redistribution. A failed material gate triggers a recorded alternative/revision, never a silent fallback or weaker requirement.

## Seeds

<a id="ad-001"></a>
### AD-001 — Finite topology and shared control authority

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: one finite native control process, with bounded workers and explicit-start read-only UI.  
**Alternatives to preserve:** A — Modular finite executable; B — Finite coordinator plus finite storage/supervisor helper.  
**Affected requirements:** LF-ENG-001, LF-ENG-002, LF-INT-001, LF-INT-005, LF-LIF-001, LF-LIF-002, LF-LIF-003, LF-LIF-004, LF-LIF-005, LF-LIF-006, LF-LIF-007, LF-LIF-008, LF-LIF-009, LF-LIF-010.  
**Closure:** Q01, Q02; retain actual selected source/profile and negative controls.  
**Reopen when:** Revisit internal process split only after isolation or latency evidence, never by introducing a mandatory resident service.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A02](ARCHITECTURE_FINAL.md#a02); matrix rows AD-001.A–B; risks R01, R02.

<a id="ad-002"></a>
### AD-002 — Transactional metadata engine and durability profile

**State:** `CONDITIONAL_DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: SQLite WAL with FULL durability and actual fixed-library attestation; retain redb as real alternative and rollback journal as an explicit separately qualified profile.  
**Alternatives to preserve:** A — SQLite via rusqlite; B — redb transactional key-value store; C — SQLite rollback journal.  
**Affected requirements:** LF-ART-005, LF-ART-006, LF-ART-013, LF-LIF-001, LF-LIF-002, LF-LIF-003, LF-LIF-004, LF-LIF-005, LF-LIF-006, LF-LIF-007, LF-LIF-008, LF-LIF-009, LF-LIF-010, LF-OPS-004, LF-OPS-005, LF-OPS-006, LF-PUB-001, LF-PUB-002, LF-PUB-003, LF-PUB-004, LF-PUB-005, LF-PUB-006, LF-PUB-007, LF-PUB-008, LF-PUB-009, LF-PUB-010, LF-PUB-011, LF-RUN-021, LF-SEC-015, LF-SEC-018.  
**Closure:** Q03, Q04, Q05, Q22; retain actual selected source/profile and negative controls.  
**Reopen when:** Reverse if linked-build fix provenance, defensive reading, crash recovery or approved resource budgets fail. No silent switch of engine or sync mode.  
**Finalizer condition:** Selected-store gate Q03 is engine-neutral at its entry. SQLite WAL activates the exact LF-SEC-015 subcase; rollback does not. redb cannot inherit concurrent independent-process reader behavior: Q03 REDB_SNAPSHOT must prove owner-served sealed snapshots, or separately qualify the exact experimental multi-process feature. No engine is approved, pinned or qualified here.  
**Read:** [A08](ARCHITECTURE_FINAL.md#a08); matrix rows AD-002.A–C; risks R03, R04, R05, R34, R36.

<a id="ad-003"></a>
### AD-003 — Historical facts and current-state representation

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: append immutable domain facts and update bounded current indexes in the same transaction; avoid a separately authoritative event broker or projection engine.  
**Alternatives to preserve:** A — Transactional facts plus indexes; B — Append-only event sourcing with rebuilt projections.  
**Affected requirements:** LF-IDN-001, LF-IDN-002, LF-IDN-003, LF-IDN-004, LF-IDN-005, LF-IDN-006, LF-IDN-007, LF-IDN-008, LF-IDN-009, LF-IDN-010, LF-IDN-011, LF-LIF-002, LF-OBS-001, LF-OBS-003, LF-RPR-001, LF-RPR-003, LF-RPR-008, LF-RUN-018, LF-RUN-020, LF-RUN-025.  
**Closure:** Q06, Q24; retain actual selected source/profile and negative controls.  
**Reopen when:** Consider full event-replay projection only if a concrete recovery/audit gap cannot be closed with transactional facts.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A03](ARCHITECTURE_FINAL.md#a03); matrix rows AD-003.A–B; risks R06, R07.

<a id="ad-004"></a>
### AD-004 — Python and YAML authoring converge on Rust semantics

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: thin Python SDK and explicit construction subprocess emit a versioned normalized model to the same Rust kernel used by YAML.  
**Alternatives to preserve:** A — Subprocess authoring bridge; B — PyO3 frontend extension with same Rust kernel.  
**Affected requirements:** LF-AUT-001, LF-AUT-002, LF-AUT-003, LF-AUT-004, LF-AUT-005, LF-AUT-006, LF-AUT-007, LF-AUT-008, LF-AUT-009, LF-AUT-010, LF-AUT-011, LF-AUT-012, LF-AUT-013, LF-AUT-014, LF-AUT-015, LF-ENG-001, LF-ENG-002, LF-VER-002, LF-YAM-001, LF-YAM-002, LF-YAM-003, LF-YAM-004, LF-YAM-005, LF-YAM-006, LF-YAM-007, LF-YAM-008, LF-YAM-009, LF-YAM-010, LF-YAM-011, LF-YAM-012.  
**Closure:** Q07, Q08; retain actual selected source/profile and negative controls.  
**Reopen when:** Consider extension embedding only if measured bridge costs violate approved goals without compromising termination or passive inspection.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A04](ARCHITECTURE_FINAL.md#a04); matrix rows AD-004.A–B; risks R08, R09.

<a id="ad-005"></a>
### AD-005 — Strict bounded YAML parsing

**State:** `CONDITIONAL_DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: yaml-rust2 event-level policy gate; saphyr-parser is a replacement candidate. Never deserialize arbitrary YAML directly into executable objects.  
**Alternatives to preserve:** A — yaml-rust2 plus strict event gate; B — saphyr-parser plus same gate.  
**Affected requirements:** LF-BPT-001, LF-BPT-002, LF-BPT-003, LF-BPT-004, LF-BPT-005, LF-BPT-006, LF-BPT-007, LF-SEC-002, LF-SEC-003, LF-SEC-012, LF-SEC-016, LF-VER-002, LF-VER-006, LF-YAM-001, LF-YAM-002, LF-YAM-003, LF-YAM-004, LF-YAM-005, LF-YAM-006, LF-YAM-007, LF-YAM-008, LF-YAM-009, LF-YAM-010, LF-YAM-011, LF-YAM-012, LF-YAM-013.  
**Closure:** Q08, Q09; retain actual selected source/profile and negative controls.  
**Reopen when:** Choose the other parser if source spans, early duplicate/tag/alias rejection, UTF-8 or aggregate-budget tests fail.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A04](ARCHITECTURE_FINAL.md#a04); matrix rows AD-005.A–B; risks R09, R10.

<a id="ad-006"></a>
### AD-006 — Portable schema validation without hidden resolvers

**State:** `CONDITIONAL_DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: jsonschema with default resolver features disabled, deny-all external resolution and an explicit YAML-1 keyword/profile gate.  
**Alternatives to preserve:** A — Existing validator plus profile admission; B — Implement only the required schema subset.  
**Affected requirements:** LF-AUT-006, LF-AUT-007, LF-AUT-008, LF-SEC-003, LF-SEC-016, LF-VER-002, LF-YAM-001, LF-YAM-002, LF-YAM-003, LF-YAM-004, LF-YAM-005, LF-YAM-006, LF-YAM-007, LF-YAM-008, LF-YAM-009, LF-YAM-010, LF-YAM-012, LF-YAM-013.  
**Closure:** Q08, Q09; retain actual selected source/profile and negative controls.  
**Reopen when:** Use a purpose-built restricted validator only if the library cannot enforce the exact offline subset or capacity contract.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A04](ARCHITECTURE_FINAL.md#a04); matrix rows AD-006.A–B; risks R09, R11.

<a id="ad-007"></a>
### AD-007 — Blueprint composition and dependency disclosure

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: one narrow versioned manifest/registry for declarative expansion and explicitly trusted Python builders; exact resolution lock and expansion ancestry. Legacy importer disabled.  
**Alternatives to preserve:** A — Explicit local manifest resolution; B — Installed distribution entry-point catalog.  
**Affected requirements:** LF-AUT-001, LF-AUT-002, LF-AUT-003, LF-AUT-004, LF-AUT-005, LF-AUT-008, LF-AUT-010, LF-AUT-011, LF-AUT-012, LF-AUT-013, LF-BPT-001, LF-BPT-002, LF-BPT-003, LF-BPT-004, LF-BPT-005, LF-BPT-006, LF-BPT-007, LF-BPT-008, LF-YAM-006, LF-YAM-012.  
**Closure:** Q07, Q08, Q10, Q36; retain actual selected source/profile and negative controls.  
**Reopen when:** Revisit package discovery only when an approved compatibility requirement demands it; do not create a plugin marketplace.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A04](ARCHITECTURE_FINAL.md#a04); matrix rows AD-007.A–B; risks R08, R12.

<a id="ad-008"></a>
### AD-008 — Identity domains, canonical bytes and hashing

**State:** `CONDITIONAL_DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: versioned domain-separated typed envelope, RFC 8785 serialization and SHA-256. Preserve CBOR/BLAKE3 as explicit alternatives before public format freeze.  
**Alternatives to preserve:** A — Typed JCS envelope plus SHA-256; B — Deterministic CBOR envelope plus BLAKE3.  
**Affected requirements:** LF-ART-004, LF-AUT-001, LF-AUT-002, LF-AUT-003, LF-AUT-004, LF-AUT-005, LF-AUT-006, LF-AUT-007, LF-AUT-008, LF-AUT-009, LF-AUT-010, LF-AUT-011, LF-AUT-012, LF-IDN-001, LF-IDN-002, LF-IDN-003, LF-IDN-004, LF-IDN-005, LF-IDN-006, LF-IDN-007, LF-IDN-008, LF-IDN-009, LF-IDN-010, LF-IDN-011, LF-PLN-004, LF-PLN-006, LF-PLN-007, LF-PLN-008, LF-PLN-016, LF-PUB-007, LF-PUB-011, LF-RPR-002, LF-YAM-008.  
**Closure:** Q11; retain actual selected source/profile and negative controls.  
**Reopen when:** Reverse before format freeze if cross-language vectors or approved hashing/size goals fail; after release require versioned migration and dual readers.  
**Finalizer condition:** Keep deterministic encoding choice provisional until cross-language Q11 vectors pass. Separate domain/type/version/length boundaries; integers and finite float bits cannot pass through lossy untagged JSON. JCS does not normalize Unicode. Integrity is not authenticity. Freeze codecs/digest policy before public archives, not after.  
**Read:** [A05](ARCHITECTURE_FINAL.md#a05); matrix rows AD-008.A–B; risks R06, R13.

<a id="ad-009"></a>
### AD-009 — Actual environment identity and optional preparation

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: prepared explicit interpreter by default; capture actual code/dependency closure or mark noncacheable. Optional explicit uv CLI preparation is a separate operation.  
**Alternatives to preserve:** A — Prepared interpreter plus conservative capture; B — Tool-managed immutable environment per identity.  
**Affected requirements:** LF-AUT-009, LF-AUT-013, LF-AUT-015, LF-BPT-006, LF-INT-006, LF-INT-007, LF-OPS-003, LF-PLN-006, LF-PLN-007, LF-PLN-016, LF-RPR-002, LF-RUN-007.  
**Closure:** Q10, Q12; retain actual selected source/profile and negative controls.  
**Reopen when:** Select hermetic managed environments only when measured identity/operations benefits justify storage and packaging cost.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A05](ARCHITECTURE_FINAL.md#a05); matrix rows AD-009.A–B; risks R12, R14.

<a id="ad-010"></a>
### AD-010 — Incremental planning and output-sensitive reuse

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: explicit normalized DAG and persisted per-output identities with a deterministic planner; avoid embedding a second dependency/effect authority.  
**Alternatives to preserve:** A — Explicit DAG/fingerprints and deterministic plan; B — Salsa for pure derived queries.  
**Affected requirements:** LF-IDN-006, LF-PLN-001, LF-PLN-002, LF-PLN-003, LF-PLN-004, LF-PLN-005, LF-PLN-006, LF-PLN-007, LF-PLN-008, LF-PLN-009, LF-PLN-010, LF-PLN-011, LF-PLN-012, LF-PLN-013, LF-PLN-014, LF-PLN-015, LF-PLN-016, LF-PRT-001, LF-PRT-002, LF-PRT-003, LF-PRT-004, LF-PRT-005, LF-PRT-006, LF-PRT-007, LF-PRT-008, LF-PRT-009, LF-PRT-010, LF-PRT-011, LF-PRT-012, LF-RPR-006, LF-RUN-014.  
**Closure:** Q06, Q13; retain actual selected source/profile and negative controls.  
**Reopen when:** Consider Salsa only after a measured pure-query recomputation bottleneck, not as a workflow scheduler.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A06](ARCHITECTURE_FINAL.md#a06); matrix rows AD-010.A–B; risks R13, R15.

<a id="ad-011"></a>
### AD-011 — Binding fingerprints to bytes actually consumed

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: capture managed local inputs into immutable content before dispatch; use qualified pinned external versions only through explicit contracts. Mutable observations without such binding cannot justify reuse.  
**Alternatives to preserve:** A — Immutable capture; B — Qualified pinned version reads.  
**Affected requirements:** LF-ART-011, LF-ART-012, LF-PLN-001, LF-PLN-002, LF-PLN-003, LF-PLN-004, LF-PLN-005, LF-PLN-006, LF-PLN-007, LF-PLN-009, LF-PLN-013, LF-PLN-015, LF-PRT-009, LF-RPR-004, LF-RPR-005.  
**Closure:** Q14, Q15; retain actual selected source/profile and negative controls.  
**Reopen when:** Prefer version-pinned adapter reads where copying is prohibitively costly and exact consumed-version evidence is qualified.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A05](ARCHITECTURE_FINAL.md#a05); matrix rows AD-011.A–B; risks R14, R16.

<a id="ad-012"></a>
### AD-012 — Scheduling, triggers, retries and deferral authority

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: one owner-driven deterministic transition loop with bounded ready queues and explicit persisted retry/deferral eligibility.  
**Alternatives to preserve:** A — Single transition/admission loop; B — Internal actor-style task coordinators under one admission owner.  
**Affected requirements:** LF-AUT-014, LF-IDN-010, LF-LIF-003, LF-LIF-004, LF-LIF-008, LF-LIF-009, LF-PLN-009, LF-PLN-014, LF-RUN-001, LF-RUN-002, LF-RUN-003, LF-RUN-004, LF-RUN-005, LF-RUN-006, LF-RUN-007, LF-RUN-008, LF-RUN-009, LF-RUN-010, LF-RUN-011, LF-RUN-012, LF-RUN-013, LF-RUN-014, LF-RUN-015, LF-RUN-016, LF-RUN-017, LF-RUN-018, LF-RUN-019, LF-RUN-020, LF-RUN-021, LF-RUN-022, LF-RUN-023, LF-RUN-024, LF-RUN-025, LF-VER-003.  
**Closure:** Q06, Q16, Q17; retain actual selected source/profile and negative controls.  
**Reopen when:** Change queue realization after capacity measurements, never the trigger/barrier or attempt accounting semantics.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A07](ARCHITECTURE_FINAL.md#a07); matrix rows AD-012.A–B; risks R01, R17, R18.

<a id="ad-013"></a>
### AD-013 — Large mappings and stable expansion manifests

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: persisted expansion manifest with stable business keys and a paged dispatch frontier; no eager million-worker or million-Python-object expansion.  
**Alternatives to preserve:** A — Persisted keys with paged frontier; B — Compact bounded in-memory graph.  
**Affected requirements:** LF-AUT-004, LF-AUT-005, LF-AUT-014, LF-BPT-005, LF-IDN-002, LF-IDN-003, LF-IDN-004, LF-PER-006, LF-PER-010, LF-PER-015, LF-PLN-011, LF-PLN-012, LF-YAM-011.  
**Closure:** Q16, Q18; retain actual selected source/profile and negative controls.  
**Reopen when:** Use in-memory compact arrays for approved small graphs only if the same total limits and ordering semantics hold.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A06](ARCHITECTURE_FINAL.md#a06); matrix rows AD-013.A–B; risks R10, R19.

<a id="ad-014"></a>
### AD-014 — Calendar, partition and schedule interpretation

**State:** `CONDITIONAL_DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: Rust calendar implementation with pinned timezone-dataset identity and stored UTC boundaries; Jiff candidate versus chrono/chrono-tz.  
**Alternatives to preserve:** A — Jiff-backed authoritative calendar; B — chrono plus chrono-tz.  
**Affected requirements:** LF-IDN-010, LF-LIF-008, LF-LIF-009, LF-PLN-014, LF-PRT-001, LF-PRT-002, LF-PRT-003, LF-PRT-004, LF-PRT-005, LF-PRT-006, LF-PRT-007, LF-PRT-008, LF-PRT-009, LF-PRT-010, LF-PRT-011, LF-PRT-012.  
**Closure:** Q19; retain actual selected source/profile and negative controls.  
**Reopen when:** Switch time library before format freeze if ambiguity, historical timezone or boundary vectors fail; retain resolved identity across upgrades.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A06](ARCHITECTURE_FINAL.md#a06); matrix rows AD-014.A–B; risks R20.

<a id="ad-015"></a>
### AD-015 — Ownership, generation fencing and safe takeover

**State:** `CONDITIONAL_DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: qualified OS-held owner lock plus durable incarnation/generation and explicit liveness reconciliation before affected replacement. A timeout is not proof of death.  
**Alternatives to preserve:** A — OS ownership lock plus persisted generation; B — Explicit finite guardian retaining ownership.  
**Affected requirements:** LF-IDN-011, LF-LIF-001, LF-LIF-002, LF-LIF-003, LF-LIF-004, LF-LIF-006, LF-LIF-007, LF-OPS-005, LF-OPS-011, LF-RUN-010, LF-RUN-011, LF-RUN-012, LF-RUN-013, LF-RUN-020, LF-VER-003.  
**Closure:** Q01, Q02, Q17; retain actual selected source/profile and negative controls.  
**Reopen when:** Use explicit nonoverlap/fencing mechanisms only where target qualification proves equivalent safety; never infer takeover from expired heartbeats alone.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A07](ARCHITECTURE_FINAL.md#a07); matrix rows AD-015.A–B; risks R01, R02, R21.

<a id="ad-016"></a>
### AD-016 — Worker isolation, cancellation and descendant cleanup

**State:** `CONDITIONAL_DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: fresh supervised processes with qualified OS containment where available. Process-group-only lanes are conditional and must fail closed on unresolved escape. Reusable workers disabled.  
**Alternatives to preserve:** A — OS containment and process handles; B — Process groups plus finite reaper/guardian.  
**Affected requirements:** LF-PER-011, LF-RUN-001, LF-RUN-002, LF-RUN-003, LF-RUN-004, LF-RUN-005, LF-RUN-006, LF-RUN-007, LF-RUN-008, LF-RUN-009, LF-RUN-010, LF-RUN-011, LF-RUN-012, LF-RUN-013, LF-RUN-019, LF-RUN-023, LF-SEC-001, LF-SEC-013, LF-SEC-017.  
**Closure:** Q02, Q17, Q20, Q35; retain actual selected source/profile and negative controls.  
**Reopen when:** Choose a finite guardian or narrower support lane if ordinary-descendant termination cannot be qualified; do not impose containers or a hostile sandbox silently.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A07](ARCHITECTURE_FINAL.md#a07); matrix rows AD-016.A–B; risks R02, R18, R21.

<a id="ad-017"></a>
### AD-017 — Worker transport, message authority and versioning

**State:** `CONDITIONAL_DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: length-prefixed bounded typed JSON frames over private inherited local channels; stdout/stderr are logs, not control.  
**Alternatives to preserve:** A — Private framed JSON control; B — Local socket and binary envelope.  
**Affected requirements:** LF-ART-002, LF-INT-001, LF-INT-002, LF-INT-003, LF-INT-004, LF-INT-005, LF-INT-006, LF-INT-007, LF-INT-008, LF-INT-009, LF-INT-010, LF-INT-011, LF-RUN-020, LF-SEC-006, LF-VER-006.  
**Closure:** Q20, Q21; retain actual selected source/profile and negative controls.  
**Reopen when:** Consider deterministic binary frames only after measured protocol CPU/size bottlenecks; never relax sender binding or bounds.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A07](ARCHITECTURE_FINAL.md#a07); matrix rows AD-017.A–B; risks R22, R23.

<a id="ad-018"></a>
### AD-018 — Immutable data plane, codecs and durable installation

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: content-addressed immutable objects with versioned explicit codecs and bounded streaming, separate from metadata. No bulk payload relay through control IPC.  
**Alternatives to preserve:** A — Immutable filesystem objects plus metadata references; B — Transactional large-object storage.  
**Affected requirements:** LF-ART-001, LF-ART-002, LF-ART-003, LF-ART-004, LF-ART-005, LF-ART-006, LF-ART-007, LF-ART-008, LF-ART-009, LF-ART-010, LF-ART-011, LF-ART-012, LF-ART-013, LF-AUT-008, LF-INT-004, LF-PER-010, LF-PER-015, LF-PUB-001, LF-PUB-002, LF-PUB-003, LF-PUB-004, LF-PUB-005, LF-PUB-006, LF-PUB-007, LF-PUB-008, LF-PUB-009, LF-PUB-011, LF-RUN-014, LF-RUN-021, LF-VER-004.  
**Closure:** Q04, Q14, Q15; retain actual selected source/profile and negative controls.  
**Reopen when:** Use larger DB objects only after an approved workload demonstrates that they preserve reference-handoff, resource and portability requirements.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A08](ARCHITECTURE_FINAL.md#a08); matrix rows AD-018.A–B; risks R04, R16, R24, R37.

<a id="ad-019"></a>
### AD-019 — Candidate checks, atomic acceptance and publication idempotency

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: expected-parent metadata CAS, unique publication intent and fresh acceptance event over already durable reviewed bytes.  
**Alternatives to preserve:** A — Metadata CAS acceptance; B — Versioned acceptance manifest with durable journal.  
**Affected requirements:** LF-IDN-011, LF-PLN-001, LF-PLN-002, LF-PLN-003, LF-PLN-004, LF-PLN-005, LF-PLN-009, LF-PRT-012, LF-PUB-001, LF-PUB-002, LF-PUB-003, LF-PUB-004, LF-PUB-005, LF-PUB-006, LF-PUB-007, LF-PUB-008, LF-PUB-009, LF-PUB-010, LF-PUB-011, LF-RUN-022, LF-VER-004, LF-YAM-013.  
**Closure:** Q05, Q22; retain actual selected source/profile and negative controls.  
**Reopen when:** Alternative journaled acceptance manifest only if an approved non-database integration requires it and equivalent crash/read semantics pass.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A09](ARCHITECTURE_FINAL.md#a09); matrix rows AD-019.A–B; risks R05, R06, R25.

<a id="ad-020"></a>
### AD-020 — Reader-safe retention and reclamation

**State:** `CONDITIONAL_DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: coarse shared reader/GC guard plus short DB snapshots; GC takes exclusive guard under the mutation owner and rechecks roots. Fine-grained leases are a measured extension.  
**Alternatives to preserve:** A — Coarse qualified shared/exclusive guard; B — Per-revision pin registry or leases.  
**Affected requirements:** LF-ART-001, LF-ART-004, LF-ART-005, LF-ART-006, LF-ART-007, LF-ART-008, LF-ART-013, LF-OBS-004, LF-OBS-005, LF-OBS-006, LF-OBS-007, LF-OPS-005, LF-OPS-009, LF-PER-010, LF-PLN-009, LF-PUB-007, LF-SEC-019, LF-VER-003.  
**Closure:** Q05, Q23; retain actual selected source/profile and negative controls.  
**Reopen when:** Move to per-revision pins only if coarse guard causes unacceptable measured storage/latency pressure under approved profiles.  
**Finalizer condition:** GC uses a durable deletion-intent/unavailability transition before unlink; content guard and owner ordering remain mandatory. Recovered partial deletion is absent/deleting, not falsely available; interrupted intent is reconciled before reuse. Object reinstallation is a new verified availability fact, not an erased deletion.  
**Read:** [A10](ARCHITECTURE_FINAL.md#a10); matrix rows AD-020.A–B; risks R05, R26, R34, R35, R37.

<a id="ad-021"></a>
### AD-021 — External effects and destination-specific idempotency

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: explicit durable effect intent and qualified destination contract; UNCERTAIN blocks blind replay. Opaque effects remain disclosed and noncacheable.  
**Alternatives to preserve:** A — Intent plus destination reconciliation; B — Explicit at-least-once/opaque effect policy.  
**Affected requirements:** LF-OPS-005, LF-OPS-011, LF-PLN-010, LF-PUB-010, LF-RPR-003, LF-RUN-014, LF-RUN-015, LF-RUN-016, LF-RUN-017, LF-RUN-024, LF-SEC-004, LF-SEC-005, LF-SEC-006, LF-SEC-007, LF-VER-005.  
**Closure:** Q25; retain actual selected source/profile and negative controls.  
**Reopen when:** Broaden adapters only for approved concrete destination contracts with reconciliation evidence; no generic exactly-once claim.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A11](ARCHITECTURE_FINAL.md#a11); matrix rows AD-021.A–B; risks R17, R27, R36.

<a id="ad-022"></a>
### AD-022 — Portable history, replay and independent reports

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: engine-independent passive manifest/archive with explicit inspection, input-completeness and environment-reconstruction capabilities; native read-only reports never import project code.  
**Alternatives to preserve:** A — Logical portable archive; B — Native backup plus mandatory passive interchange companion.  
**Affected requirements:** LF-ART-003, LF-ART-008, LF-ART-009, LF-ART-012, LF-IDN-002, LF-IDN-003, LF-IDN-004, LF-OPS-006, LF-OPS-007, LF-OPS-008, LF-RPR-001, LF-RPR-002, LF-RPR-003, LF-RPR-004, LF-RPR-005, LF-RPR-006, LF-RPR-007, LF-RPR-008, LF-SEC-018, LF-SEC-019, LF-VER-012.  
**Closure:** Q24, Q26; retain actual selected source/profile and negative controls.  
**Reopen when:** Native database snapshots remain internal backup format; adopt them for portable exchange only after proving independent safe readers and compatibility benefits.  
**Finalizer condition:** Native database snapshot is a private backup companion, not by itself the engine-independent portable public interchange alternative. Complete alternative B with a passive logical interchange exporter/reader or reject it for LF-ART-008/LF-INT-010. Portable format freezes only after archive resource and continuity gates.  
**Read:** [A12](ARCHITECTURE_FINAL.md#a12); matrix rows AD-022.A–B; risks R07, R28.

<a id="ad-023"></a>
### AD-023 — Passive input defense and hard execution boundaries

**State:** `CONDITIONAL_DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: strict in-process passive readers with cooperative bounds plus a finite resource-limited inspector process wherever hard CPU/RSS termination requires it. No trusted Python execution in passive paths.  
**Alternatives to preserve:** A — Bounded readers plus targeted finite isolation; B — All passive loading in dedicated finite helper.  
**Affected requirements:** LF-ART-010, LF-ART-011, LF-AUT-010, LF-SEC-001, LF-SEC-002, LF-SEC-003, LF-SEC-012, LF-SEC-013, LF-SEC-016, LF-SEC-017, LF-SEC-018, LF-VER-006, LF-YAM-004.  
**Closure:** Q09, Q15, Q27; retain actual selected source/profile and negative controls.  
**Reopen when:** Select all-passive-input subprocess parsing if fuzzing/native-engine behavior cannot meet boundedness in process; keep single semantic authority.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A13](ARCHITECTURE_FINAL.md#a13); matrix rows AD-023.A–B; risks R09, R16, R29, R34.

<a id="ad-024"></a>
### AD-024 — Credentials, redaction and approval identity

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: late resolved task-scoped secret references and nonsecret scope/version identity; redact managed literal values before persistence across chunk boundaries.  
**Alternatives to preserve:** A — Local reference resolver with minimal task environment; B — Explicit external secret-manager adapter.  
**Affected requirements:** LF-AUT-006, LF-AUT-007, LF-INT-011, LF-PLN-006, LF-PLN-007, LF-PLN-013, LF-PLN-015, LF-PLN-016, LF-RUN-015, LF-RUN-016, LF-RUN-017, LF-RUN-024, LF-SEC-001, LF-SEC-002, LF-SEC-003, LF-SEC-004, LF-SEC-005, LF-SEC-006, LF-SEC-007, LF-SEC-011, LF-SEC-012, LF-SEC-016, LF-SEC-019.  
**Closure:** Q21, Q25, Q28; retain actual selected source/profile and negative controls.  
**Reopen when:** Add external secret-manager adapters only for an explicit approved provider requirement; no mandatory credential service.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A13](ARCHITECTURE_FINAL.md#a13); matrix rows AD-024.A–B; risks R22, R27, R30.

<a id="ad-025"></a>
### AD-025 — Read-only browser architecture and accessible views

**State:** `CONDITIONAL_DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: explicit-start loopback server with session authorization and small prebuilt browser assets; no mutating routes or runtime Node.  
**Alternatives to preserve:** A — Paged read API plus small client assets; B — Server-rendered bounded HTML with progressive enhancement.  
**Affected requirements:** LF-LIF-005, LF-OBS-001, LF-OBS-002, LF-OBS-003, LF-OBS-004, LF-OBS-005, LF-OBS-006, LF-OBS-007, LF-OPS-002, LF-SEC-008, LF-SEC-009, LF-SEC-010, LF-SEC-011, LF-VER-006.  
**Closure:** Q23, Q29; retain actual selected source/profile and negative controls.  
**Reopen when:** Use server-rendered progressive views if client-side graph rendering cannot meet approved accessibility/capacity goals; same read-only server contract.  
**Finalizer condition:** Small read-only paged client is recommended, not an installed frontend service. Server-rendered progressive enhancement remains credible. No architecture-specific JavaScript framework is selected; keyboard and textual statuses are mandatory either way.  
**Read:** [A13](ARCHITECTURE_FINAL.md#a13); matrix rows AD-025.A–B; risks R23, R26, R30.

<a id="ad-026"></a>
### AD-026 — Operational evidence, logs and report regeneration

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: durable typed domain decisions plus bounded managed logs, with optional profiling separate from correctness evidence.  
**Alternatives to preserve:** A — Local facts, logs and regenerated reports; B — Structured event export to optional collector.  
**Affected requirements:** LF-GOV-006, LF-OBS-001, LF-OBS-002, LF-OBS-003, LF-OBS-004, LF-OBS-005, LF-OBS-006, LF-OBS-007, LF-OBS-008, LF-RPR-007, LF-RPR-008, LF-SEC-004, LF-SEC-005, LF-SEC-006, LF-SEC-007, LF-SEC-011, LF-VER-001, LF-VER-011, LF-VER-012.  
**Closure:** Q24, Q28, Q30; retain actual selected source/profile and negative controls.  
**Reopen when:** Adopt external telemetry only as explicit optional export for a concrete operator requirement; never require it to understand a local run.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A14](ARCHITECTURE_FINAL.md#a14); matrix rows AD-026.A–B; risks R07, R24, R30.

<a id="ad-027"></a>
### AD-027 — Native plus Python distribution and environment preparation

**State:** `CONDITIONAL_DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: native release archives plus a platform wheel containing thin SDK and the same native engine, using Maturin binary bindings if clean-install qualification succeeds.  
**Alternatives to preserve:** A — Maturin binary wheel plus native archive; B — Native archive plus Python-specific wheel backend.  
**Affected requirements:** LF-AUT-015, LF-ENG-003, LF-ENG-004, LF-INT-006, LF-INT-007, LF-LIF-010, LF-OPS-001, LF-OPS-002, LF-OPS-003, LF-OPS-010, LF-SEC-011, LF-SEC-014, LF-VER-009.  
**Closure:** Q12, Q31; retain actual selected source/profile and negative controls.  
**Reopen when:** Switch packaging backend/layout if it cannot ship the same engine and SDK without end-user Rust/Node; do not remove one mandated distribution.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A16](ARCHITECTURE_FINAL.md#a16); matrix rows AD-027.A–B; risks R11, R31.

<a id="ad-028"></a>
### AD-028 — Backup, restore, migration and decommission

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: consistent database snapshot plus pinned content, explicit backup-before-upgrade, inert restore with new incarnation and explicit continuation.  
**Alternatives to preserve:** A — Online consistent snapshot and content guard; B — Coordinated copy-on-write filesystem snapshot.  
**Affected requirements:** LF-ART-006, LF-ART-007, LF-ART-008, LF-ART-009, LF-ART-013, LF-IDN-011, LF-OPS-001, LF-OPS-002, LF-OPS-003, LF-OPS-004, LF-OPS-005, LF-OPS-006, LF-OPS-007, LF-OPS-008, LF-OPS-009, LF-OPS-010, LF-OPS-011, LF-OPS-012, LF-SEC-019.  
**Closure:** Q22, Q23, Q26, Q32; retain actual selected source/profile and negative controls.  
**Reopen when:** Use coordinated filesystem snapshots only on explicitly qualified targets; quiescent-only backup is not sufficient for LF-OPS-005 while-writes acceptance.  
**Finalizer condition:** For incremental online backup, enumerate references from the COMPLETED COPIED metadata snapshot, not a pre-sampled live database view. Retain the content guard for the entire snapshot/copy/verify interval; restart/timeout gives incomplete backup. Restore has new inactive incarnation and preserved external intent lineage. Core fake-service uncertainty gate is mandatory; an unspecified production service is not a prerequisite.  
**Read:** [A12](ARCHITECTURE_FINAL.md#a12); matrix rows AD-028.A–B; risks R04, R06, R28, R32, R35, R36.

<a id="ad-029"></a>
### AD-029 — Aggregate capacity admission and backpressure

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: a finite multidimensional resource envelope enforced before allocation/admission, with separate per-item and aggregate accounting. Values stay B02-gated.  
**Alternatives to preserve:** A — Reservations and bounded queues; B — OS-enforced process limits plus local queue caps.  
**Affected requirements:** LF-ART-002, LF-BPT-005, LF-INT-003, LF-OBS-002, LF-OBS-007, LF-OPS-004, LF-OPS-010, LF-OPS-012, LF-PER-001, LF-PER-002, LF-PER-003, LF-PER-004, LF-PER-005, LF-PER-006, LF-PER-007, LF-PER-008, LF-PER-009, LF-PER-010, LF-PER-012, LF-PER-013, LF-PER-014, LF-PER-015, LF-PLN-011, LF-RUN-007, LF-RUN-008, LF-RUN-009, LF-RUN-010, LF-RUN-011, LF-RUN-012, LF-RUN-013, LF-RUN-021, LF-RUN-023, LF-YAM-004.  
**Closure:** Q09, Q18, Q20, Q23, Q33; retain actual selected source/profile and negative controls.  
**Reopen when:** Use stronger OS limits in addition to accounting where available; they cannot replace preallocation and logical-work budgets.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A14](ARCHITECTURE_FINAL.md#a14); matrix rows AD-029.A–B; risks R10, R19, R24, R26.

<a id="ad-030"></a>
### AD-030 — Qualification architecture and independent audit

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: deterministic reference model, real-system fault harness and independent evidence reader using the supplied final TRS evidence schema/case registry. No duplicate release gate engine.  
**Alternatives to preserve:** A — Layered corpus and independent evidence validation; B — Model-check a bounded abstract protocol plus execution tests.  
**Affected requirements:** LF-ENG-003, LF-ENG-004, LF-ENG-005, LF-ENG-006, LF-ENG-007, LF-ENG-008, LF-ENG-009, LF-ENG-010, LF-GOV-001, LF-GOV-002, LF-GOV-003, LF-GOV-004, LF-GOV-005, LF-GOV-006, LF-GOV-007, LF-IDN-009, LF-RPR-007, LF-RPR-008, LF-RUN-022, LF-VER-001, LF-VER-002, LF-VER-003, LF-VER-004, LF-VER-005, LF-VER-006, LF-VER-007, LF-VER-008, LF-VER-009, LF-VER-010, LF-VER-011, LF-VER-012.  
**Closure:** Q01, Q04, Q06, Q09, Q25, Q30, Q35, Q36; retain actual selected source/profile and negative controls.  
**Reopen when:** Add a formal model checker only for a precise residual safety question; never substitute simulation for real filesystem/process evidence.  
**Finalizer condition:** Qualification receipts bind the activated store/feature/platform branch, not just Q number. The original TRS case registry and evidence validator remain release authority. Q35/Q36 activate only if optional reusable workers/legacy import ship. No documentation validator can issue a product PASS.  
**Read:** [A15](ARCHITECTURE_FINAL.md#a15); matrix rows AD-030.A–B; risks R07, R29, R31, R36.

<a id="ad-031"></a>
### AD-031 — Performance experiments, baselines and claims

**State:** `OPERATOR_DECISION_REQUIRED`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: prospectively approved matched-contract experiment with direct-Python overhead and at least one competent local-runner baseline. B01 must close before acceptance sampling.  
**Alternatives to preserve:** A — Randomized paired/blocked matched workloads; B — Exploratory microbenchmarks then separately registered acceptance.  
**Affected requirements:** LF-GOV-002, LF-GOV-006, LF-OBS-008, LF-PER-001, LF-PER-002, LF-PER-003, LF-PER-004, LF-PER-005, LF-PER-006, LF-PER-007, LF-PER-008, LF-PER-009, LF-PER-010, LF-PER-011, LF-PER-012, LF-PER-013, LF-PER-014, LF-PER-015, LF-VER-007, LF-VER-008, LF-VER-009, LF-VER-010, LF-VER-012.  
**Closure:** Q33, Q34; retain actual selected source/profile and negative controls.  
**Reopen when:** Change baseline or estimator only by preregistered amendment; retain original results and distinguish exploratory pilots.  
**Finalizer condition:** B01 approval must precede acceptance samples. Direct Python is an overhead context reference; a competent local runner is also needed for orchestration-speed claims. Baseline build/configuration/advisories remain current-verification blocked until selected. Do not equate repeated processes on one host with independent machines.  
**Read:** [A15](ARCHITECTURE_FINAL.md#a15); matrix rows AD-031.A–B; risks R19, R31, R33.

<a id="ad-032"></a>
### AD-032 — Repository boundaries, release governance and dependency discipline

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: one repository with a small Rust workspace, thin Python SDK, local UI assets, schemas, conformance fixtures and one evidence gate; ADRs formalize consequential choices before TDD contract freeze.  
**Alternatives to preserve:** A — Small modular workspace; B — Separate core/SDK/UI repositories.  
**Affected requirements:** LF-ENG-001, LF-ENG-002, LF-ENG-003, LF-ENG-004, LF-ENG-005, LF-ENG-006, LF-ENG-007, LF-ENG-008, LF-ENG-009, LF-ENG-010, LF-GOV-001, LF-GOV-003, LF-GOV-004, LF-GOV-005, LF-GOV-006, LF-GOV-007, LF-INT-010, LF-LIF-010, LF-OPS-006, LF-OPS-007, LF-OPS-008, LF-SEC-014, LF-VER-009.  
**Closure:** Q30, Q31, Q32; retain actual selected source/profile and negative controls.  
**Reopen when:** Split repositories only after independent release/ownership needs arise; avoid one crate per conceptual noun.  
**Finalizer condition:** Retained after independent TRS/profile audit. This is a design recommendation, not operator approval, a dependency pin, or a runtime result.  
**Read:** [A16](ARCHITECTURE_FINAL.md#a16); matrix rows AD-032.A–B; risks R08, R11, R31, R32.

<a id="ad-033"></a>
### AD-033 — Reuse boundaries, codecs and adjacent frameworks

**State:** `DESIGN_RECOMMENDATION`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: reuse narrow mature primitives; first-release codecs are explicit passive data/files. No mandatory Airflow, Dagster, redun, DBOS, DuckDB, Arrow, cloud SDK or generalized callback registry.  
**Alternatives to preserve:** A — Narrow codecs and typed adapters; B — Standard table/data integration track.  
**Affected requirements:** LF-ART-003, LF-ART-009, LF-BPT-007, LF-BPT-008, LF-ENG-004, LF-GOV-001, LF-GOV-002, LF-GOV-004, LF-INT-006, LF-INT-007, LF-INT-009.  
**Closure:** Q07, Q12, Q24, Q25; retain actual selected source/profile and negative controls.  
**Reopen when:** Add a codec/integration only for an approved concrete contract and qualification case; external framework breadth alone is not justification.  
**Finalizer condition:** Keep required narrow environment/effect/codec interfaces; defer integration implementations not demanded by a concrete fixture. Binary file and bounded passive structured-data codecs are sufficient initial candidates; Arrow/DuckDB/AI/model/GPU infrastructure is not a first-release prerequisite.  
**Read:** [A16](ARCHITECTURE_FINAL.md#a16); matrix rows AD-033.A–B; risks R08, R12, R28.

<a id="ad-034"></a>
### AD-034 — Capability discovery, fallback and support declarations

**State:** `OPERATOR_DECISION_REQUIRED`. **Owner:** architecture lead plus the linked component/qualification owner; B01/B02/B03 items additionally require their named operator/reviewer.  
**Recommendation:** A: exact approved and qualified target capability profile; unavailable mechanisms fail closed. B02/B03 and applicable B04 stay open.  
**Alternatives to preserve:** A — Explicit closed support matrix; B — Explicit negotiated degraded profile.  
**Affected requirements:** LF-GOV-001, LF-GOV-003, LF-GOV-004, LF-GOV-005, LF-GOV-006, LF-GOV-007, LF-INT-001, LF-INT-002, LF-INT-003, LF-INT-004, LF-INT-005, LF-INT-008, LF-INT-009, LF-INT-010, LF-LIF-001, LF-LIF-002, LF-LIF-003, LF-LIF-004, LF-LIF-006, LF-LIF-007, LF-LIF-010, LF-OPS-001, LF-OPS-002, LF-OPS-003, LF-OPS-004, LF-OPS-010, LF-OPS-012, LF-PER-013, LF-SEC-001, LF-SEC-002, LF-SEC-003, LF-SEC-012, LF-SEC-013, LF-SEC-014, LF-SEC-015, LF-SEC-016, LF-VER-009, LF-VER-010.  
**Closure:** Q01, Q03, Q12, Q30, Q31; retain actual selected source/profile and negative controls.  
**Reopen when:** Expand support only after operator approval and full target evidence; changing engine, isolation, schema or durability is never an invisible fallback.  
**Finalizer condition:** READY_WITH_SCOPED_BLOCKERS is a design handoff state, not support approval. B01-B04 stay open. PSC-001 remains not applied: retaining Linux qualifies unchanged permission criterion; excluding Linux requires an approved criterion amendment.  
**Read:** [A01](ARCHITECTURE_FINAL.md#a01); matrix rows AD-034.A–B; risks R03, R11, R21, R31.
