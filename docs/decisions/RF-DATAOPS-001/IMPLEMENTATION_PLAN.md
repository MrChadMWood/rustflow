# Full-release DataOps integration implementation plan

This is the original adoption plan. Its execution and lookup instructions
below describe that cut, not current work selection. Use the [maintained
development workflow](../../development/WORKFLOW.md#start-or-recover) and
maintained contracts for current work. The engineering constraints remain
applicable unless explicitly superseded.

**Goal:** Introduce and implement the accepted full DataOps scope without discarding the existing native engine or in-flight LF-T011 work.  
**Architecture:** Extend one native semantic engine and one authoritative store. Resolve SDK/output/schema/credential seams before layering asset, policy, publication and provider capabilities.  
**Tech stack:** Existing Rust workspace, thin Python SDK/workers, SQLite local state, passive native frontends; optional qualified provider packages and PostgreSQL portable metadata. Do not change pinned toolchains or dependencies by guesswork.  
**Spec:** `ADOPTION.md`, `ENGINEERING_CONTRACTS.md`, the original report under `reference/`, and unchanged applicable baseline sections.  
**Execution:** The reinvoked agent implements this plan. No particular plugin or subagent framework is required. Use `WORKFLOW.md` and actual available reviewer capabilities.

## Global constraints

One native scheduler, one fenced writer per workspace, finite invocations, immutable managed outputs, independent affirmative acceptance, read-only producer-owned observation ingestion, conservative reuse and explicit uncertainty. Preserve all earlier source/identity bytes unless a new registered version is explicitly adopted. Preserve historical evidence and source ownership. No automatic external charges, remote pushes, destructive data reset or fabricated gate closure.

The 28 LF-DX tasks and 52 acceptance definitions in `registry.json` are the exact navigable work contract. The 60 original LF-T tasks remain. Use their shared joins to implement once and qualify the necessary exits separately. Number order is not a total ordering: for example LF-DX025's local retention contract is needed before LF-DX024's portable profile; the dependency graph, not numeric order, controls readiness.

## Review focus

The most dangerous transition failures are losing dirty named-output work; treating the archived last passing receipt as current qualification; admitting a changed SDK through an old unchecked loader; confusing credential secrecy with a blanket inability to report data; and changing persistent format semantics without retaining actual stored-data compatibility. Each is owned by LF-DX001, LF-DX003, LF-DX004 or LF-DX005 and has explicit acceptance witnesses.

## Phase A — Reconcile the existing work, then remove the architectural pinch points

### LF-DX001 — in-flight stabilization (first invocation)

**Existing files:** `tools/tests/test_named_outputs.py`, `tools/tests/test_secret_worker.py`, `tools/record_graph_progress.py`, SDK `authoring.py`, scalar model/store files and `schema.sql` listed in the review snapshot.  
**Consumes:** Current inspected root, original ledger, retained optional-output receipt and actual named-output WIP.  
**Produces:** A current, source-bound named-output disposition and a truthful concise ledger handoff—not full LF-T011 completion.

- [ ] Read current Git state and relevant working files. Compare live versions with `REVIEW_SNAPSHOT.json`; newer progress is evidence to retain, not a drift error to overwrite.
- [ ] Run `python3 -B tools/project.py verify`, `doctor`, and `task LF-DX001 --tests`. Distinguish developer-structure results from product evidence.
- [ ] Locate the prepared local interpreter and Rust tools already used by the project. Reuse the actual `.venv-dev`/`.cargo-home` when available. Missing excluded archive inputs are not a reason for automatic downloads or toolchain changes.
- [ ] Confirm whether the named-output suite and subsequent secret suite have since completed. Where incomplete, run the affected suites below to a terminal outcome. Preserve the interrupted run; do not create a false passing receipt for it.
- [ ] Update the named-output recorder's required case set from its current single named case to all eight current case identities, or to a single explicit test manifest that establishes the same required coverage. Do not count an old one-case packet as covering eight cases. Include the named credential acknowledgement and hostile completion witnesses in the affected security suite.
- [ ] Register/document the current schema change's old-store refusal behavior and the actual candidate digests. Do not relax exact schema validation or implement an unreviewed migration just to stabilize the WIP.
- [ ] Run the complete affected integration scope at the stable source cut. Record one new progress receipt using the current recording conventions; it remains `slice_complete:false` while the full LF-T011 exit is unmet. Close LF-DX001 with its own source-bound stabilization exit receipt under `qualification/tasks/LF-DX001/<build>/<profile>/receipt.json`, referencing that integrated evidence and its explicit narrow scope. This does not close LF-T011 or Q07; those retain their larger exits. Do not leave the transition permanently blocked waiting for all later authoring features.
- [ ] Update the live handoff with current SDK size, source scope, tests and next SDK-package action. Preserve old failures and all ten prior task exits.

Known live-machine targeted commands, from the project root:

```sh
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_named_outputs.py -v
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_secret_worker.py -v
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_optional_outputs.py -v
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_control_sequences.py -v
```

These paths exist in the supplied source, but this review did not execute their native dependencies. The existing focused recorder supports `--named-outputs`. Select a new evidence path; never overwrite `named-port-reproduction` or earlier failed/passing packets. Run `cargo fmt`, applicable Clippy/native checks and the managed-file/callable/context boundary suites when the stabilized changes touch those contracts. The existing full recorder remains available for the coherent integrated boundary, not for each tiny edit.

### LF-DX002 — effective contracts and verification boundaries

**Existing files:** `tools/project.py`, recorder/source snapshot tools, `todo.md`, and relevant helper/evidence tests.  
**Consumes:** Installed additive registry and original baseline tasks.  
**Produces:** Reliable joined task/acceptance navigation, concise live handoff and versioned verification input scopes.

- [ ] Verify all 88 tasks and 52 extension acceptance definitions are reachable through the existing helper and all original task rows retain their original contracts/evidence.
- [ ] Test absent/corrupt registry, unknown task/acceptance joins, dependency cycles and attempted NOT_SELECTED for selected full-release capabilities. The kit's helper patch/tests already implement the initial navigation change; verify and build on them rather than recreating them.
- [ ] Move long historical ledger narratives verbatim to a retained history file with source hash, keeping the same root task-state authority.
- [ ] Specify and implement the product/verification/control closure split and three run modes from `WORKFLOW.md`. Native embedded files and consumed historical evidence are real inputs. Unknown closure must be conservative.
- [ ] Record negative controls for changed embedded SDK/schema/profile/test fixture, added source, missing input and stale build reuse. Demonstrate that a prose-only handoff cannot masquerade as a changed binary or invalidate an otherwise exact build merely through historical receipt growth.
- [ ] Keep old manifests/receipts untouched; new receipt semantics use a new registered version. Qualification and independent approval obligations are not removed.

### LF-DX003 — the SDK package seam

**Files:** Current native/Python bundle sites in E02; split `python/flow_sdk/` into cohesive modules as the implementation needs.  
**Consumes:** Existing supervised workers, native content identity and environment manifest.  
**Produces:** `SdkBundleManifest`, versioned package access/verification and matching installed/builder/worker behavior.

- [ ] Pin the actual bootstrap trust/permission ordering and package content contract before code transport changes.
- [ ] Add native/public negative tests for wrong/missing/changed/oversized bundle modules and for author code that must not run before verification.
- [ ] Implement one build-time SDK bundle representation and one verified loader contract. Bound package bytes/work independently of bounded control messages.
- [ ] Preserve fresh workers and all existing Python authoring behavior, including the named/optional/secret completion contracts. Installed-package tests and native-worker tests must use the same sources.
- [ ] Verify source-free inspect without Python, ordinary worker execution and cross-platform abstraction points. Measure package load/startup/memory overhead in existing candidate profiles; do not claim the release performance targets are qualified.

### LF-DX004–006 — shared output, credential and identity foundations

LF-DX004 replaces single-port assumptions across model/store/worker/readback together. Its general output-set proposal is consumed by producer groups and checks; its store compatibility matrix is consumed by retention/import. LF-DX005 adds honest scoped credentialed reporting required by standard provider work, preserving the restrictive mode. LF-DX006 adds the native data identities independently of Python authoring and provider infrastructure.

The order is deliberate: do not author an asset surface that cannot represent several outputs, and do not ship a warehouse recipe whose credential mode prohibits its necessary result reference. Do not invent separate AssetResult IDs when an existing ResultId plus materialization provenance suffices.

## Phase B — Complete the common semantic engine

LF-DX007 normalizes all authoring modes and producer footprints into one IR. LF-DX008 implements sparse domain/mapping contracts with independent oracles. LF-DX009 makes dynamic work and lifecycle control use the same native reducer. LF-DX010 unifies planning/reuse/explanations, absorbing the current public Python workflow path rather than bypassing it.

LF-DX011 supplies independent/multi-subject checks. LF-DX012 introduces a registered canonical persistent map before full asset-publication machinery is built against O(N) rewrites. LF-DX013 layers asset/release acceptance into that one snapshot. LF-DX014 supplies full compositional policy semantics and atomic durable demands/outbox.

For these tasks, first establish straightforward full-recompute or exhaustive small-state oracles, then optimize against them. Compare exact references, decisions and reasons, not only end values. Test combined graph cycles, membership phantoms, cross-period events, UNKNOWN predicates, write skew, expired evidence and late expansion duplicates before marking the relevant contract complete.

## Phase C — Operational workflows and integrations

LF-DX015 captures campaign intent and repair scope. LF-DX016 persists resource/fairness/rate state and enforces local/remote release distinctions. LF-DX017 qualifies job/data/publisher capabilities against a durable independently owned test service and exact real providers. LF-DX018 preserves producer-owned observation ingestion.

LF-DX019 and LF-DX020 deliver actual shipped SQL/object/dbt components. Standard operations cannot require the user to implement the lifecycle protocol. Manifest imports must use executed run/test artifacts to determine real materializations. Provider qualification records exact APIs/versions/permission and snapshot-retention scope.

LF-DX021 separates freshness/completeness/health. LF-DX022 exposes the resulting stored facts in native and browser inspection. LF-DX023 delivers finite wakes/notifications and physically isolated branch workflows. LF-DX025 supplies local retention/read/export compatibility. LF-DX024 then qualifies portable transactional authority through the same contracts; it is optional to enable, not missing from the release.

## Phase D — User experience and final confirmation

Run LF-DX026 usability work while public terminology and errors can still be improved. A reader should be able to perform task-only execution, create a daily SQL asset, add a cross-table check, correlate events, repair one date and recover a remote job using shipped primitives.

LF-DX027 measures the full native semantics against independent oracles and the original numerical budgets. New functionality is not permission to weaken original targets. Qualify required platform/provider/store profiles in LF-DX028 along with the existing LF-T041/043/045/047 exits. Only then may LF-T048 consider the complete old-and-new release scope.

All phases belong to the same full release. The registry and `impact_matrix.csv` show exact shared baseline joins, failure oracles and implementation surfaces for each task. No phase is a promise to finish essential scope after release.

## Version and compatibility artifacts produced during implementation

Keep immutable old baseline inputs. Add reviewed successor records for the SDK bundle/bootstrap protocol, output-set/store schema, asset/external references, policy/partition/campaign contracts, publication-root encoding and portable transaction capabilities. Their golden vectors, supported readers, unsupported-version errors and evidence invalidations must travel with the implementation.

The installation is not itself a schema migration or runtime feature update. It creates no new workspace, publishes no data and does not mark any native capability qualified.
# Effective recovery ordering

[RF-SDK-FIRST-002](../RF-SDK-FIRST-002/DECISION.md) supersedes provider-catalogue
and provider-only result assumptions below. The owner's recovery directive stops
at G1. After separate resume authority, prioritize LF-DX006/007 local task+asset
identity/authoring with early native exact-version check and operational inspection
contributions from LF-DX011/022/026. Full task exits retain their broader joined
requirements; local increments do not wait for an optional shipped provider list
or the separately selected shared-authority deployment profile. The complete
76-row requirement/workload/task disposition is linked from the effective registry.
