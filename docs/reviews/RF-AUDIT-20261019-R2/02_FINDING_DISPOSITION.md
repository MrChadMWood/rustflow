# Findings reconciled against the later snapshot
**Status register: read-only review cut, not the live progress ledger.** All 32 original IDs are retained. After adoption the coordinating agent records actual work status only in root `todo.md`. “Carried” means the relevant design/code was not substantively corrected by this delta; it does not claim a fresh exhaustive re-audit of every old line.

“Mechanism repaired”, “superseded” and “successor implemented” do not mean release qualification. No finding is marked fully remediated merely from a transcript summary. The referenced old evidence remains inside the historical audit ZIP. New N-anchors are in `evidence/source_excerpts.md`.

## RF-A01 — A transport byte ceiling drove source compaction; the ceiling is fixed, the readability debt is not
**P1 · OPEN_RESIDUAL · F01**

SDK is now 20,377 bytes; the old transport ceiling remains removed. Compact style and task(function=None, **options) remain. Do not redesign bundle transport again.

**Owning existing work:** LF-T011; LF-DX026. **Evidence:** SDK probe; N03/N19.

**Original closure obligation, still applicable unless explicitly superseded:** Installed/bundled APIs expose identical documented signatures; formatting cannot change semantic identity except where actual source identity intentionally changes; existing output, file, permission and replay controls pass.

## RF-A02 — Important internal Rust semantics remain string-keyed JSON rather than validated domain types
**P1 · OPEN_PARTLY_CHANGED · F02**

Explicit provider implementation schema is an improvement, not pervasive typed internal Rust. The new binder review demonstrates another dynamic-Value boundary risk.

**Owning existing work:** LF-T011; LF-T013; LF-DX005. **Evidence:** N06/N07; new transcript 4447–4523.

**Original closure obligation, still applicable unless explicitly superseded:** Wire goldens remain stable where semantics are unchanged; missing versus null tests are explicit; scheduler transitions consume validated types rather than raw untrusted Value; equivalent reason codes and outcomes are retained.

## RF-A03 — Critical store logic is difficult to review because large functions mix validation, identity, SQL and receipt construction
**P2 · OPEN_CARRIED · F02**

Critical store orchestration remains difficult to review; newer storage/completion edits increase the importance of cohesive transaction preparation, not mechanical function splitting.

**Owning existing work:** LF-T005; LF-T011. **Evidence:** N09/N10; prior E25/E27/E30.

**Original closure obligation, still applicable unless explicitly superseded:** A reviewer can identify prevalidation, side effects, commit and cleanup without tracing unrelated helpers; injected failure at each stage preserves the original transaction and fencing outcomes.

## RF-A04 — Failed Python task declaration mutates the graph and leaves a dangling dependency
**P1 · OPEN_REPRODUCED · F01**

Fresh SDK probe still leaves an orphan DATA edge and consumes the occurrence name after a rejected declaration; next valid task is consume_2.

**Owning existing work:** LF-T011. **Evidence:** evidence/sdk_probe_new.json.

**Original closure obligation, still applicable unless explicitly superseded:** A failing declaration leaves _calls, _edges, _paths, _occurrences and _output_names identical to their pre-call values; the next valid declaration has the expected name and compiles/runs natively.

## RF-A05 — Ordinary reusable multi-module Python tasks are rejected by the current capture model
**P1 · OPEN_REPRODUCED · F03**

Fresh SDK probe still rejects a task defined in a different module. Preserve supported-callable restrictions until prepared project closure support exists.

**Owning existing work:** LF-T011; LF-DX026. **Evidence:** evidence/sdk_probe_new.json; N03.

**Original closure obligation, still applicable unless explicitly superseded:** A clean project imports a task from a second module and a helper package, runs after preparation without network installation, detects changed closure identity and inspects results without Python.

## RF-A06 — Prepared interpreter paths and isolated startup do not yet provide a usable ordinary SDK environment
**P1 · OPEN_CARRIED · F03**

No prepared third-party/multi-module environment solution is added in the 49-file delta. Isolated bootstrap is not itself the defect; missing usable post-permission loading is.

**Owning existing work:** LF-T008; LF-T011; LF-DX026. **Evidence:** evidence/snapshot_delta.json; prior E22/E04.

**Original closure obligation, still applicable unless explicitly superseded:** An external pure-Python package and a representative native-extension package load from a prepared environment after authorization; ambient unrequested packages/sitecustomize do not load early; relocation and clean-install tests run on claimed targets.

## RF-A07 — Ordinary credential-bearing Python tasks cannot return useful data
**P0 · OPEN_REPRODUCED · F03**

Fresh SDK probe still rejects an ordinary credential-bearing task returning 42. Provider improvements do not satisfy SDK-first ordinary data work.

**Owning existing work:** LF-DX005; LF-T011. **Evidence:** evidence/sdk_probe_new.json; N19.

**Original closure obligation, still applicable unless explicitly superseded:** A credentialed SDK-style task returns allowed public data/file/reference output without changing any provider-specific Rust code; missing grants and malformed output fail; synthetic raw-secret leakage controls remain effective within the declared policy.

## RF-A08 — Runtime task failures discard actionable exception information
**P1 · OPEN_CARRIED · F02**

No general structured Python error-reporting solution is added; the provider worker still collapses exceptions into FAILED without details.

**Owning existing work:** LF-T011; LF-DX026. **Evidence:** python/rustflow_worker/provider_task.py:29–49; prior E08.

**Original closure obligation, still applicable unless explicitly superseded:** An ordinary nonsecret task failure identifies its task and source line and distinguishes a user exception from a protocol failure; credential-bearing exceptions do not persist secret text.

## RF-A09 — The adopted DataOps requirements mandate a provider product the user did not intend
**P0 · OPEN_DIRECTION · F00**

Root instructions/registry still use wholesale original adoption. SDK-first maintenance scope must be adopted explicitly, not inferred from passing provider tests.

**Owning existing work:** LF-DX002; LF-DX005; LF-DX019; LF-DX028. **Evidence:** N01/N02/N17.

**Original closure obligation, still applicable unless explicitly superseded:** The effective requirements/task lookup no longer requires a RustFlow provider implementation for a normal authenticated Python task. All retained asset/check/partition/recovery outcomes remain traceable to tests.

## RF-A10 — One HTTP metadata operation spreads across core product layers
**P1 · PARTIAL_REPAIRED · F00/F02**

Provider literals/scripts have left model/core/store, and two fresh architecture guards pass. Runtime still contains a closed two-operation catalogue. Preserve the clean boundary; do not grow it into the default integration product.

**Owning existing work:** LF-DX005. **Evidence:** N15/N17; evidence/architecture.stderr.txt.

**Original closure obligation, still applicable unless explicitly superseded:** Two different ordinary external operations run through unchanged model/store/scheduler code; the production pure model contains no provider script or endpoint-specific dispatch.

## RF-A11 — Provider work is disguised as an ordinary Python callable
**P1 · MECHANISM_REPAIRED_SCOPE_OPEN · F00/F02**

Provider work now has provider_operation identity instead of magic Python qualnames. Preserve it where justified; ordinary Python must remain sufficient for normal SDK calls.

**Owning existing work:** LF-DX005; LF-T013. **Evidence:** N07/N17; new transcript 2452–2454.

**Original closure obligation, still applicable unless explicitly superseded:** Inspect displays the actual execution mechanism and implementation artifact; malicious use of a reserved name cannot change authority; equivalent frontend declarations lower identically.

## RF-A12 — Unrelated workflows inherit provider artifact identity changes
**P1 · OPEN_CONFIRMED · F02**

Builder environment still includes all shipped provider artifacts through OPERATIONS. Semantic-ID separation does not remove unrelated environment invalidation.

**Owning existing work:** LF-DX003; LF-DX005. **Evidence:** N04; new transcript 4519.

**Original closure obligation, still applicable unless explicitly superseded:** Changing an unused optional integration does not change an unrelated task’s effective dependency identity; changing the used artifact does invalidate its consumer and cannot masquerade as the same implementation.

## RF-A13 — The supplied current archive contains an unwired provider-executor refactor
**P0 · OLD_DEFECT_SUPERSEDED · F02**

Native selector now chooses PROVIDER_TASK_SOURCE for driver tasks. First field gates agree with this split; transcript reports 20 integration cases passing before later edits. Retire the old unwired-executor claim, but require fresh native qualification.

**Owning existing work:** LF-DX005. **Evidence:** N05; evidence/executor_gate_new.json; new transcript 3887–3923.

**Original closure obligation, still applicable unless explicitly superseded:** The selected executor artifact, prepared environment, transmitted code, accepted task shape and tests agree; ordinary and driver paths have independent native regression outcomes and a fresh source-bound integration receipt.

## RF-A14 — Frontier computation repeatedly scans the full edge set
**P1 · OPEN_CARRIED · F04**

Repeated-edge frontier logic remains. Improve using measured, compact adjacency/worklists while keeping the simple algorithm as an oracle.

**Owning existing work:** LF-T014; LF-DX010; LF-DX027. **Evidence:** N20; prior E38.

**Original closure obligation, still applicable unless explicitly superseded:** Differential tests compare ready, blocked and reason results for chains, wide graphs, failure propagation and mixed DATA/CONTROL edges; operation counts and qualified timing scale with affected nodes/edges.

## RF-A15 — The live execution path selects one ready task and waits for it
**P1 · OPEN_CARRIED · F04**

No bounded parallel scheduler implementation is added in this delta. Reconcile the current native dispatch path before claiming concurrency.

**Owning existing work:** LF-T007; LF-DX010; LF-DX027. **Evidence:** evidence/snapshot_delta.json; prior E02.

**Original closure obligation, still applicable unless explicitly superseded:** Two independent tasks overlap when capacity allows, serialize when capacity is one, retain correct failure/cleanup behavior, and use the same scheduler for task-only and asset-backed graphs.

## RF-A16 — Interpreter and SDK verification appear on repeated per-task paths
**P2 · OPEN_CARRIED · F04**

No measurement-backed per-invocation reuse correction is supplied. Do not weaken permissions or identity checks merely to avoid repeat work.

**Owning existing work:** LF-T008; LF-DX003; LF-DX027. **Evidence:** prior audit RF-A16; delta.

**Original closure obligation, still applicable unless explicitly superseded:** Measure image bytes read, bundle builds, allocations and startup per task; substitution/stale-owner tests still fail; no cross-invocation cache is trusted without revalidation.

## RF-A17 — Fixed SDK graph limits obstruct the approved full-scale authoring journey
**P1 · OPEN_REPRODUCED · F04**

Fresh public-SDK construction again stops at 1,024 calls. Full-scale qualification must include actual authoring and definition transfer, not just an internal model.

**Owning existing work:** LF-T011; LF-DX027. **Evidence:** evidence/sdk_probe_new.json.

**Original closure obligation, still applicable unless explicitly superseded:** The declared full-scale public workflow is constructible under its selected profile; exact-fit/over-limit tests remain; dense output/frame/store limits are checked end to end rather than moved to the next bottleneck.

## RF-A18 — Asset identities, local checks and operator usability are behind the wrong critical path
**P0 · OPEN_DIRECTION · F00/F05**

Root active task remains DX005; DX006 is still not started. No native asset/check journey was added. Change priorities without inventing completion.

**Owning existing work:** LF-DX006; LF-DX007; LF-DX011; LF-DX022; LF-DX026. **Evidence:** N02; root todo.md DataOps rows.

**Original closure obligation, still applicable unless explicitly superseded:** The effective task graph admits a local asset/check/repair milestone without a shipped HTTP/SQL provider or PostgreSQL control store; every foundation closes a visible user journey or an identified blocking invariant.

## RF-A19 — Full-release adoption turns optional capabilities into an unnecessarily broad maintenance and release obligation
**P1 · OPEN_DIRECTION · F00**

Optional provider/shared-store scope is still not separated in effective release joins. Preserve previously explicit support selections; unknown selection is not automatic cancellation.

**Owning existing work:** LF-DX019; LF-DX024; LF-DX028. **Evidence:** N01; prior 76-row disposition.

**Original closure obligation, still applicable unless explicitly superseded:** The effective release gate enumerates the accepted product/distribution profile, not an unbounded provider wish list. Unsupported portable continuation is refused honestly and cannot be approximated by uploading a local snapshot at exit.

## RF-A20 — Algorithm choices are sometimes promoted to mandatory architecture before alternative measurements
**P2 · OPEN_WITH_NEW_COMMITMENT · F00/F02**

A DDL lexer and lf/2 are now live development code. Review and qualify them rather than prescribing an obsolete pre-implementation alternatives exercise or another rewrite.

**Owning existing work:** LF-DX012; LF-DX027; LF-T034. **Evidence:** N08/N10/N11/N18.

**Original closure obligation, still applicable unless explicitly superseded:** Competing implementations or an analytical bound demonstrate the chosen scale/cost trade-off; reference oracles cover shared-invariant conflicts, sparse repair and temporal UNKNOWN without changing correctness.

## RF-A21 — Current instructions still require agents to reconcile too many historical authority layers
**P1 · OPEN_CONFIRMED · F00**

AGENTS.md and todo.md are byte-identical to the old snapshot despite the new worker/resource/header changes. Stale active wording is now an immediate handoff risk.

**Owning existing work:** LF-DX002. **Evidence:** evidence/snapshot_delta.json; N01/N02/N12.

**Original closure obligation, still applicable unless explicitly superseded:** A fresh agent resolves SDK cap, provider scope, current task and license status correctly from the live entry/lookup without reading old conversations; historical material is clearly non-executable context.

## RF-A22 — Smallest-slice implementation was interpreted as repeated schema-constrained microfeatures
**P2 · OPEN_CARRIED · F00/F02**

Preserve coherent end-to-end boundaries. New bind/schema changes again traverse multiple dynamic validation seams; do not return to one-flag-per-schema micro-slices.

**Owning existing work:** LF-T011; LF-DX005. **Evidence:** new transcript 4447–5010; prior audit RF-A22.

**Original closure obligation, still applicable unless explicitly superseded:** Each slice has a complete caller map and one accepted end-to-end behavior; a later named/optional/multiple variant does not require parallel storage authority or replacement of a just-introduced one-slot schema.

## RF-A23 — Evidence preparation competed with product work; the current scope split improves but does not eliminate the cost
**P2 · IMPROVED_MONITOR · F00/F02**

Existing input-scope tooling is unchanged and its 13 tests pass here. Keep it; no replacement evidence framework or mandatory full-history rehash per edit.

**Owning existing work:** LF-DX002. **Evidence:** N13; evidence/input_scopes.stderr.txt.

**Original closure obligation, still applicable unless explicitly superseded:** Prose-only changes do not rebuild the product; new verification requirements rerun affected checks; product changes invalidate the right build. Record execution versus preparation time without setting an arbitrary evidence-to-code quota.

## RF-A24 — A permanently mixed main tree and archive-excluded checkpoint directories make handoff fragile
**P2 · OPEN_PRESERVATION · F00**

Mixed-tree/main-index precautions remain. Use a single writer and source checkpoint; excluded target/ and raw evidence are not part of a complete reader restore package.

**Owning existing work:** LF-DX002; LF-T040. **Evidence:** N02; new transcript 3217–3260.

**Original closure obligation, still applicable unless explicitly superseded:** A fresh extraction identifies source cut and last qualified cut without pruning worktrees, resetting the index or rebuilding stale branches; the running agent can checkpoint only its owned changes with an explicit path list.

## RF-A25 — Some negative tests initially passed at the wrong rejection layer
**P1 · IMPROVED_NOT_GLOBALLY_CLOSED · F02**

Updated transcript includes genuine boundary tests and later binder failures. In the binder red run, the first failure is an equality assertion after mutation, not an independently observed primitive-index panic. Preserve that distinction.

**Owning existing work:** LF-DX005; LF-T006. **Evidence:** new transcript 4723–4740.

**Original closure obligation, still applicable unless explicitly superseded:** Controls identify the intended gate, include a valid neighboring request, and still fail when upstream screening is bypassed in the fixture; the production implementation cannot serve as its own sole oracle.

## RF-A26 — Raw SQL text identity conflates source provenance, physical schema and semantic compatibility
**P1 · SUCCESSOR_IMPLEMENTED_UNQUALIFIED · F02**

lf/2 separates physical catalogue digest, semantic manifest and raw DDL provenance. Transcript reports five storage-layer tests and 24 store tests; no fresh complete receipt covers the final snapshot. Preserve lf/1 matched readers.

**Owning existing work:** LF-T005; LF-T034; LF-T040; LF-DX004. **Evidence:** N08/N09/N10/N18; new transcript 3112–3177.

**Original closure obligation, still applicable unless explicitly superseded:** A source-only comment edit does not claim a semantic/physical change in the successor format; an incompatible record version still refuses even when DDL matches; changed CHECK/FK/index semantics cannot bypass inspection.

## RF-A27 — The proposed storage correction risks becoming a custom SQL compatibility framework
**P2 · RISK_CHANGED_TO_IMPLEMENTED_REVIEW · F02**

Custom lexical catalogue normalization now exists. Audit its narrow supported grammar and actual catalog guard; do not remove it or write a second lexer solely to follow the older audit.

**Owning existing work:** LF-T034; LF-DX004. **Evidence:** N10/N11; new transcript 4004–4028.

**Original closure obligation, still applicable unless explicitly superseded:** The selected design names supported compatibility cases and rejects unsupported ones without mutation; a deliberate comparison shows why extra parsing is necessary, or the lexer is removed from the plan.

## RF-A28 — Credential screening threatens to become a general information-flow project
**P1 · OPEN_DIRECTION_WITH_USEFUL_FIXES · F00/F03**

Delivery-owned bounded screening remains useful. Additional provider metadata generalization does not justify a general information-flow engine or solve useful ordinary Python results.

**Owning existing work:** LF-DX005. **Evidence:** N19; prior RF-A28; new transcript 4070–4181.

**Original closure obligation, still applicable unless explicitly superseded:** Document guarantees and non-guarantees; preserve missing-grant/raw-leak/cleanup tests; public data is usable under an approved policy; no claim says known-pattern scanning proves outputs are secret-free.

## RF-A29 — Authoring frontends and the execution path still represent an intentionally restricted subset
**P1 · OPEN_IMPLEMENTATION_GAP · F05**

No core asset/parity/publication completion is added. Provider-reported PASS is explicitly not native checks/publication; preserve that honesty.

**Owning existing work:** LF-T011; LF-T012; LF-DX007; LF-DX009. **Evidence:** new transcript 2039/3415–3434; prior RF-A29.

**Original closure obligation, still applicable unless explicitly superseded:** Task-only, equivalent asset-backed and YAML/Python definitions produce the same normalized plans, dependencies, checks, failures and inspection explanations under the same profile.

## RF-A30 — Current source and retained passing evidence do not identify the same integrated capability cut
**P1 · OPEN_FRESHNESS · F02**

No added or changed qualification/ file exists in the extracted delta. Passing native runs appear in the new transcript, but final binder/descriptor edits occur afterward. Current full native qualification remains unestablished.

**Owning existing work:** LF-DX005; LF-T011. **Evidence:** evidence/snapshot_delta.json; new transcript 3473–5010.

**Original closure obligation, still applicable unless explicitly superseded:** A fresh complete affected native integration run has matching product inputs and no later semantic edits; missing binaries, interrupted runs and unsupported profiles remain explicit.

## RF-A31 — The live license instruction still contradicts the recorded later operator selection
**P2 · OPEN_CONFIRMED · F00**

Root AGENTS still says MPL-2.0 while current todo records later AGPL2 label with unresolved exact text. Repoint to the later owner decision; do not invent license text or claim clearance.

**Owning existing work:** LF-T045; LF-DX002. **Evidence:** N01/N02.

**Original closure obligation, still applicable unless explicitly superseded:** No active summary asserts the superseded license; no release license is manufactured; exact approved text and required distribution evidence are bound before release.

## RF-A32 — Python maintainability is not protected as clearly as Rust formatting and linting
**P2 · OPEN_CONFIRMED · F01**

Readable maintained Python, explicit signatures and a Python formatter gate still need adoption. No formatter is installed or run here.

**Owning existing work:** LF-T011; LF-DX026. **Evidence:** N03/N19; Cargo/tool configuration inspection.

**Original closure obligation, still applicable unless explicitly superseded:** New/changed SDK and worker code is formatted and type-checked under a pinned tool configuration; public API stubs or annotations support discovery; boundary tests remain readable and independent.
