# Architecture Handoff — FINAL

**Assigned readiness:** `READY_WITH_SCOPED_BLOCKERS`. **Next activity:** TDD and implementation planning only within the unblocked/conditional design boundaries below. **Authoritative requirement baseline:** TRS 1.1-final, unchanged. **Product evidence:** none executed. **Architecture revision:** architecture-final 1.0.

## 1. Exact reading order

1. This handoff, sections 1–5, and [the TRS handoff](inputs/TRS_FINAL/TRS_HANDOFF_FINAL.md), including B01–B04.
2. [TRS_FINAL.md](inputs/TRS_FINAL/TRS_FINAL.md) §§1–14 for goals, scope, all eighteen normative profiles and claim/evidence boundaries; then exact affected rows in [requirements_FINAL.csv](inputs/TRS_FINAL/requirements_FINAL.csv) and [verification-cases_FINAL.csv](inputs/TRS_FINAL/verification-cases_FINAL.csv). The 236-row registry remains source authority; conditional and retired IDs are not silently dropped.
3. [ARCHITECTURE_FINAL.md](ARCHITECTURE_FINAL.md) A01–A03, then the relevant bounded slice A04–A07, A08–A12 or A13–A16. Its A02 diagram is the complete topology; A03 is the datum-owner/interface inventory.
4. [ADR_SEED_INDEX_FINAL.md](ADR_SEED_INDEX_FINAL.md) and the corresponding rows in [architecture_decision_matrix_FINAL.csv](architecture_decision_matrix_FINAL.csv); retain alternatives, closure evidence, reversibility and finalizer notes.
5. [tooling_and_protocol_register_FINAL.md](tooling_and_protocol_register_FINAL.md), the [36 spike contracts](supporting/qualification_spikes_FINAL.csv), [coverage](architecture_coverage_FINAL.csv), [78 profile-clause allocations](supporting/profile_clause_coverage_FINAL.csv) and [risk register](architecture_risk_register_FINAL.csv) for the selected slice.
6. [Review report](ARCHITECTURE_REVIEW_REPORT.md), [validation report](ARCHITECTURE_VALIDATION_REPORT_FINAL.md), and [source identity](supporting/input_identity_FINAL.json). Inspect the original candidate only to audit a disputed change, not to reintroduce its superseded recommendation text.

The [TDD context packet](supporting/TDD_CONTEXT_PACKET.md) is an index for restarting a session, not an abbreviated substitute for these contracts. No prior conversation or hidden reasoning is necessary or authoritative.

## 2. Exact supplied identities

| Input | SHA-256 | Role |
|---|---|---|
| `04_Architecture_Finalizer_System_Prompt(4).md` | `75b7fc31a780083521ba421c96c6f0f44d1eb529c8e23985901d11eb5cb3d25a` | FINALIZER_DIRECTIVE |
| `LocalFlow_Architecture_2026-10-14(1).zip` | `d037d17fd254b38dc9a3e674dec11827912d381b426f38406361996141268a18` | CANDIDATE_NOT_AUTHORITY |
| `LocalFlow_TRS_FINAL_2026-10-14(3).zip` | `50ad2fdce5398e260239c8f3ec36169ceac70a55fa2a18780029520b794a0c8c` | AUTHORITATIVE_TRS |

`inputs/AUTHORITATIVE_TRS_ORIGINAL.zip` is the supplied final source, and is byte-for-byte equal to the candidate's embedded original-TRS ZIP. `inputs/CANDIDATE_ARCHITECTURE_ORIGINAL.zip` and `inputs/ARCHITECTURE_FINALIZER_DIRECTIVE.md` preserve the other original inputs. The extracted source under `inputs/TRS_FINAL/` is unchanged. Input/member identities and final artifact hashes are machine-checkable. No existing implementation, complete original operator brief or post-TRS decision record is inferred.

## 3. Recommended topology and exact boundaries

One finite Rust coordinator with C01 command service, C02 pure semantic kernel, C03 passive/explicit-execution authoring bridge, C04 **single metadata owner**, C05 scheduler/admission, C06 platform supervisor, C07 immutable/captured content, C08 checks/publication policy, C09 fresh worker adapters, C10 passive read/report projections, C11 explicit-start read-only browser, C12 administrative operations, C13 development-only qualification/release tools, and C14 narrow explicit environment/effect adapters. These are fourteen responsibilities, not fourteen crates/services. Spawn finite helpers only for a real execution/termination boundary.

Interfaces are I01 CommandIntent/ResultEnvelope; I02 NormalizedDefinition/SourceMap; I03 Plan/Observation/DecisionDelta; I04 WorkerProtocol; I05 ArtifactRef/CapturedInput; I06 StoreTransaction; I07 PublicationIntent/CheckEvidence; I08 ReadSnapshot/RetentionGuard; I09 PortableArchive; I10 EffectIntent/Reconciliation; I11 existing TRS QualificationEvidence; I12 BrowserReadAPI; I13 EnvironmentManifest; I14 OperationalProfile. A03 specifies minimum fields, authority and failure rules; [the component/interface JSON](supporting/components_and_interfaces_FINAL.json) is an index.

SQLite WAL/FULL via rusqlite is the leading unqualified engine recommendation. Q03 must attest the actual linked fixed library/settings and selected profile, not just the crate. redb remains a real alternative only with proven single-owner/sealed-reader behavior or a separately qualified exact experimental-sharing variant. Do not open an active redb file in multiple processes on an assumption of WAL-equivalent behavior. Engine-neutral Q04/Q27 dependencies are now selected-engine receipts.

The ordered core is: explicit preflight/authorization → common normalization and immutable reviewed plan → durable admission/launch intent → gated contained worker with durable process registration → captured-input execution → writer quiescence and durable content → metadata completion/check facts → expected-parent acceptance CAS + intent dedup → durable ACK. External intent precedes external call, and unknown remote outcome is never resolved by local process death. Online backup enumerates payloads from the completed copied metadata cut. GC marks deletion/unavailability durably before unlink. Restore is separate/new/inactive.

## 4. What is fixed, conditional and open

**Fixed:** unchanged TRS semantics, IDs and profiles; one semantic/mutation authority; finite local operation; strict passive YAML and explicit trusted Python; fresh default workers; exact data/environment/intent identities; immutable staged candidates and bound checks; durable-bytes-before-reference; accepted-event CAS; explicit uncertainty; safe reader/GC guards; code-free inspection; read-only browser capability; finite aggregate budgets; explicit backup/restore/upgrade; nonwaiving release evidence.

**Conditional architect selections:** metadata engine/read strategy AD-002; YAML/schema implementation AD-005/006; canonical encoding/digest AD-008; calendar/timezone source AD-014; ownership/containment/IPC implementation AD-015/016/017; reader representation AD-020; passive helper limits AD-023; browser implementation AD-025; packaging AD-027. Preferred implementations remain candidates pending their exact listed spikes. Public format signatures/container details must be formalized before public compatibility freeze.

**Operator decisions:** B01 metrics/workloads/margins/prospective statistical protocol; B02 platform/interpreter/filesystem and finite default profile; B03 public identifiers/project license/source and distribution approval; applicable B04 unseen-history claim boundary. AD-031/034 are not approved. PSC-001 is not applied and is triggered only by a platform choice that excludes the unchanged Linux permission witness.

**Deferred/disabled by recommendation:** reusable workers (LF-RUN-008/Q35), legacy Blueprint import (LF-BPT-008/Q36), PyO3 extension path, Salsa incremental-query infrastructure, a second digest default, broad table/data engines, collectors, external secret services and unrequested production destinations. Disabling a particular adapter does not disable the required narrow interface or fake-service core. SQLite WAL conditionally activates LF-SEC-015; non-WAL stores still satisfy every common storage/security obligation. The six LF-PER-002…007 numbers remain inactive proposals, not achieved/failed active requirements.

## 5. Exact scoped blockers and closure artifacts

### B01 — OPEN

**Owner:** Operator/product owner with performance lead. **Decision:** Approve numeric performance metrics, margins, reference workloads/hardware and prospective analysis; accept or replace the six retained proposals.

**Blocked scope:** Numeric performance acceptance, performance-sensitive scope freeze and release acceptance. Exploratory measurements and architecture analysis remain allowed.

**Exact requirements:** LF-PER-001, LF-PER-002, LF-PER-003, LF-PER-004, LF-PER-005, LF-PER-006, LF-PER-007, LF-PER-013, LF-PER-014, LF-VER-010.

**Required closure:** Versioned approval dated before acceptance sampling, covering metric/workload/capacity/margins/machine/durability/isolation/costs and decision rules. A changed target becomes an approved successor baseline, never a retroactive PASS.

### B02 — OPEN

**Owner:** Operator/product owner with release and storage/runtime leads. **Decision:** Approve the mandatory first-release platform/interpreter/filesystem family and finite operational defaults; then qualify exact builds.

**Blocked scope:** Declaring exact supported platform exclusions, freezing OS-specific acceptance and claiming platform-qualified storage/supervision/packaging. Portable core architecture and candidate feasibility work remain allowed.

**Exact requirements:** LF-OPS-001, LF-OPS-010, LF-OPS-012, LF-VER-010.

**Required closure:** Versioned QUAL-1 decision naming required targets and finite LIM-1/LIFE-1 defaults, followed by actual per-target qualification. No assumption that Linux/ext4 or CPython 3.12/3.13 was already approved.

### B03 — OPEN

**Owner:** Operator/product owner and appropriate license/redistribution reviewer. **Decision:** Set public name/repository ownership/distribution identifiers and approve project/dependency licensing before incorporation or redistribution.

**Blocked scope:** Public name/availability claims, unapproved source incorporation or redistribution, and public release. Requirements/architecture drafting are unaffected.

**Exact requirements:** LF-SEC-014, LF-ENG-003, LF-ENG-009, LF-VER-010.

**Required closure:** Recorded ownership/naming decisions and actual dependency/license inventory/review for the chosen source/builds. No capability-document URL substitutes for permission.

### B04 — OPEN_INPUT_LIMITATION

**Owner:** Operator/product owner and requirements lead. **Decision:** Supply the full original operator brief and any existing implementation when detailed approval, migration or compatibility with that implementation is asserted.

**Blocked scope:** Only claims depending on unseen approval or an existing implementation. Greenfield design, future format-upgrade requirements and all source-grounded work remain in scope.

**Exact requirements:** LF-GOV-003, LF-ENG-009, LF-OPS-006.

**Required closure:** Either supply and review the specific missing authority/repository at the relevant gate, or explicitly confirm the greenfield-only assumption and required project direction; no retroactive runtime claim follows.


### Conditional PSC-001

Affected requirement LF-SEC-013; decisions AD-023/034; Q15/Q21/Q31/Q33. Retain the explicit Linux other-user denial case or approve an equivalent source criterion amendment if B02 excludes Linux. Preserve original/replacement text, rationale, approval and date. Do not silently reinterpret the criterion, create a passing Windows substitution, or declare it not applicable. No amendment is applied by this package.

## 6. Required spikes and TDD order

First write testable contracts and independent expected outcomes for the semantic kernel, owner/launch protocol, typed identity and content/reference ordering. Design Q01/Q02/Q03/Q04/Q05/Q08/Q09/Q11/Q14/Q20/Q21/Q22/Q26 before committing to irreversible engine/format/platform choices. The remaining exact gate procedures are in the spike CSV; do not replace them with generic “unit tests.”

Q03 branches by selected store and binds receipts to the exact build/features/profile; Q04 and Q27 inherit that same branch, not a SQLite-only dependency. Q25 core uses the required independent fake service; each real destination guarantee is an additional explicit subcase. Q26 requires core uncertainty but no unspecified provider. Q12 always tests the preparation boundary/prepared offline path; uv-specific checks activate only if shipped. Q35 and Q36 activate only when their named optional capability ships. The twelve [gate-profile fixtures](supporting/gate_profiles_FINAL.json) exercise E0 applicability combinations, not actual supported targets.

Do not implement a second release gate or competing evidence schema. Use the unchanged source EVIDENCE-1 schema/cases/checker for product records; selected engine/feature scope belongs in the exact profile/identity relationship. Package structural validation is intentionally a separate **document-only** tool and may never issue product PASS. Keep release-critical reviewer independence and real storage/process/platform evidence.

A TDD slice must identify: exact source rows and clauses; single datum owners and relevant I-contracts; fixed versus conditional/open choices; owned acceptance/fault/negative cases; minimal implementation modules; actual resources/profile prerequisites; stale-plan/effect/reader failure handling; an explicit exit condition that does not waive blocked requirements. Numeric defaults need B02 approval and performance margins/protocol need B01; temporary developer feasibility parameters are not release defaults.

## 7. Prohibited reinterpretations

No latest package banner becomes a pin or approval; no kernel/package name proves installed capability; no library maturity label becomes product qualification. Do not add resident services, mandatory cloud/Airflow/Node/framework dependencies, hidden environment sync, arbitrary pickle, direct worker DB writes, a second finalizer/scheduler, hidden telemetry or mutating browser routes.

No hash of a mutable source substitutes for bytes actually consumed; a matching lockfile is not actual loaded code; content equality is not accepted-event equality; canceled/requested/confirmed/uncertain are distinct; old-worker message fencing is not process death; local process death is not remote-effect rollback. No required NOT_RUN validator or missing artifact becomes a cache hit/PASS. No plan silently rebases, publication reruns reviewed production, backup chooses an unrelated reference cut, TTL deletes under a live reader, or restore repeats effects automatically.

No proposed numeric threshold is activated; no simulated large map becomes task-throughput evidence; no warm hidden service/worker or weaker durability subsidizes a comparison; no unprovided legacy repository compatibility is invented. No physically erased-data or hostile-same-user sandbox claim is made. A structurally valid evidence file still needs substantive review.

## 8. Reproducible document validation

From the extracted final package directory:

```sh
python3 validation/validate_final_package.py . --verify-manifest
python3 validation/test_final_package.py .
```

These standard-library-only commands validate the trusted supplied package, not arbitrary hostile ZIP extraction and not a LocalFlow implementation. They do not fetch dependencies or project code. Raw final checks, negative-control output and inherited-baseline reruns are retained under `validation/`; exact counts and limitations are in the validation report. Input files and the manifest must not be edited to conceal a failed check.

The next session can begin portable TDD now. It must leave blocked freezes and all runtime/release claims pending until the exact approvals and evidence above exist.
