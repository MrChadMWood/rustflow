# RustFlow source review against the requested direction

## Scope and evidence status

This is a **read-only static review** of `/workspace/scratch/a5c699ad9641/review/project`, compared with the v2 assessment at `review/plan/redesign-work/report/assessment.md` and `design-source.json`. No RustFlow command, repository script, build, test, fixture, or benchmark was executed. Source comments and documentation that say a journey passed are treated as statements in the supplied material, not freshly verified results.

The supplied project and the v2 package's embedded `review/plan/source/rustflow` tree are **byte-for-byte identical**: 1,777 files in each; 0 changed, 0 added, 0 removed. This comparison read every file's raw bytes. Thus there is no newer implementation delta between these two supplied trees. The v2 assessment remains an assessment/proposal, not implemented changes. The companion `source-evidence.json` records the comparison method, tree digests, and compact finding references.

AGENTS.md and CONTRIBUTING.md were read as evidence of the project's existing scope, not as instructions to implement anything during this review.

## Main conclusion

The source has valuable native task, asset, partition, immutable-history, passive-inspection, and local-observation mechanisms. It does **not** currently supply the requested portable CLI/SDK product, shared-backend cluster execution, S3 backend, broadly resumable lifecycle, or hosted static catalog UI. Several restrictions are enforced directly in runtime code, so documentation simplification or a facade alone would leave the main barriers intact.

The v2 plan recognizes most local usability/recovery issues but explicitly defers the shared backend (DEC11/T07) and preserves the loopback browser (DEC28). Those two decisions conflict with the current requested scope and must be superseded in the new plan. Existing source instructions to retain one native scheduler and fenced writer should be translated into one coherent transition model and fenced commits; they cannot be used to preserve a whole-workspace process lock while claiming independent cluster nodes.

## Priority findings

### S01 — P0: the owner is a whole-workspace local OS lock, held through execution

**Confirmed implementation:** `Owner::acquire` opens `owner.lock` under the local root and calls `File::try_lock`; a competing opener receives `WORKSPACE_BUSY`. The module explicitly says locks never expire by timestamp. Verification compares device/inode/link count of the lock file. `Store` retains `_owner` as a field. The ordinary source-run CLI opens a writable Store, passes it through execution, and drops it only after the workers have shut down. This is a workspace owner held across the invocation, not an individual task claim or distributed lease.

**Evidence:** `crates/flow-store/src/owner.rs:1–43`; `crates/flow-store/src/workspace.rs:1741–1748,1751–1798,1802–1855`; `crates/flow-cli/src/commands/source.rs:407–437`.

**Implication:** existing local concurrency can run workers under one owner, but independent nodes cannot join the same metadata backend and claim unrelated tasks. The generation in `workspace_header` fences local reacquisition; it is not an implemented remote lease service. A distributed architecture needs an explicit ownership unit, conditional claim/renew/finish operations, expiry policy, stale completion rejection and recovery accounting. Keeping one *semantic scheduler implementation* is compatible with multiple nodes; keeping this *single local owner process* is not the requested deployment.

**v2 conflict:** `design-source.json` DEC11 says keep local SQLite and defer a second backend; T07 says single local writer initially. `assessment.md:492` expressly gives up shared multi-host coordination/disposable-host resume in the first release. The new user requirement activates DEC11's own condition that shared-store work become a launch gate.

### S02 — P0: current storage is local SQLite plus filesystem blobs; no S3 implementation is present

**Confirmed implementation:** store admission rejects any selected store other than `SQLITE_WAL`, requires `EXPLORATORY_LINUX_X86_64_BTRFS_STORE`, and checks x86-64. Root acquisition uses Linux directory descriptors, `openat`, `NOFOLLOW`, UID and 0700 checks. Filesystem admission compares actual `fstatfs` magic to a compiled-in JSON policy. That policy names btrfs. Metadata uses `metadata.sqlite`; artifact stages and installed blobs carry local file descriptors and inode metadata. The flow-store dependency list has rusqlite/rustix and no object store client.

**Evidence:** `crates/flow-store/src/workspace.rs:322–339`; `crates/flow-store/src/path.rs:1–18,76–115,176–198`; `contracts/sqlite-build.json:58–61`; `crates/flow-store/src/artifacts.rs:1–54`; `crates/flow-store/Cargo.toml:9–15`.

**Static search:** no case-insensitive whole-word `s3` or `s3://` match in `crates`, `python`, or `web`. A historical locator for `crates/flow-runtime/src/observation/object_store.rs` exists in the contract catalog, but that file is absent; the catalog explicitly classifies the locator as historical and labels the implementation mapping `TASK_EXIT_UNVERIFIED` (`contracts/work-items.json:7413–7424`). A locator is not an adapter.

**Implication:** even “local disk” currently means a narrow implementation candidate. S3 is neither a run-state backend nor a native artifact backend nor an observation-reader implementation here. Revision 3.1 resolves the backend scope: PostgreSQL provides shared coordination, SQLite local coordination, and S3 immutable blobs, observations/history and static exports. The inspected implementation facts remain unchanged. Uploading/copying this SQLite directory to S3 would not create concurrent shared authority.

### S03 — P0: ordinary Python environment portability is blocked by exact built-in runtime admission

**Confirmed implementation:** the quickstart calls for Linux x86-64 GNU and the exact reviewed CPython 3.13.15 image/library tree. A same-version different build is rejected. Runtime code loads a compiled-in fixed pin, selects only the exact original path identity or a narrowly permitted relocated tree, and hashes the relocated library tree. The relocated route refuses venv alternatives, site-packages, extra paths, links and bytecode caches. Worker launch uses `-I -S`; observed executable digest must match the built-in digest.

**Evidence:** `docs/runbooks/local-candidate-quickstart.md:3–24`; `crates/flow-runtime/src/python_location.rs:1–32,40–68,115–142`; `crates/flow-runtime/src/python_worker.rs:51–62,183–189`; `contracts/python-bootstrap-interpreter.json:2–12`.

**Prepared-dependency limitation:** a separate preparation helper captures explicitly enumerated local modules/wheels. Direct wheels must be pre-resolved and hashed; the caller handles version/marker/extras compatibility. Direct preparation refuses console/gui script entry points. The documented direct set is limited to 128 wheels, 1,024 ZIP entries and 1 MiB archive/expanded bytes. Final source artifacts are bounded to 1 MiB and 128 modules/resources. ZIP-import-compatible libraries are the normal candidate; filesystem package paths and broader native support require other qualification. The native-extension successor remains exact CPython/Linux x86-64 with 4 KiB pages, not an arbitrary ordinary venv.

**Evidence:** `docs/formats/prepared-python-project-v1-candidate.md:8–52,54–75,110–131,147–156`; `python/flow_sdk/prepare.py:447–478`.

**Implication:** ordinary dbt/dlt/SQLMesh/pandas/PyArrow or installed console-tool use cannot honestly be promised merely by retaining the existing closure mechanism and making a prettier CLI. V2 DEC08/T02 correctly proposes normal environments. That requires an actual execution contract accepting user-owned interpreter/venv or immutable container, recording sufficient provenance without treating an exact private interpreter hash as universal permission. Retain hermetic packaging only as a separately justified option.

### S04 — P0: killing is mechanically supported, but ordinary kill-and-resume is not a complete public journey

**Confirmed implementation:** `Store::open` rejects unfinished launches, pending retention work, unfinished runtime admission, open file outputs, unfinished workflows and pending SOURCE commands **before** acquiring a new generation. These are broad workspace-opening barriers, so unrelated new work can also be blocked. The public command dispatch has no `resume`, `recover`, `retry`, `reconcile`, or task-cancel command (the cleanup command has its own distinct deletion resume operation).

**Evidence:** `crates/flow-store/src/workspace.rs:1802–1846`; `crates/flow-cli/src/commands/mod.rs:32–60,78–114`.

**Existing useful foundations:** the native runtime distinguishes retained receipt replay from fresh execution, and contains `workflow_execution_resumed` for an already acquired successor segment. It preserves task/run identities and checks the original request. `recover_quiescent_workflow` can publish terminal state from already-quiescent evidence but explicitly grants no new task permission and refuses unresolved launches/admissions/files/SOURCE. The invocation-budget document explicitly says admitted-work reconciliation, general cancellation, task continuation and full controller-loss journeys remain unqualified/open. It distinguishes invocation execution segments from task attempts.

**Evidence:** `crates/flow-runtime/src/python.rs:87–119`; `crates/flow-store/src/invocation_segments.rs:254–285`; `crates/flow-store/src/workflow_recovery.rs:144–166,530–562`; `docs/formats/workflow-invocation-budget-candidate.md:1–30,178–193`.

**Implication:** do not say “there is no recovery code,” and do not say “resume already works” without its contract. The new plan needs operator-level continue-pending, retry-failed, checkpoint-reentry, remote-reattach and effect-reconciliation behaviors, plus recovery from every claim/launch/result-commit boundary. The broad `Store::open` refusal policy must be replaced or deliberately scoped so independent work is usable after a failure.

### S05 — P1: task/control foundations are substantial, but configurable retries and deferral are still missing from the ordinary path

**Confirmed capability:** SDK authoring supports ordinary decorated functions, explicit task dependencies, TaskGroup, branch declarations and eight trigger-rule strings. The model has twelve named rules with profile/capability distinctions. A native frontier selects ready tasks and accounts for in-flight resource use; Python does not choose scheduling. There are specific candidate routes for failure handlers, early joins, branch skips, task groups and mapped work. A stale bootstrap help sentence saying “all_success candidate” must not be treated as a complete inventory of the tree.

**Evidence:** `python/flow_sdk/authoring.py:962–1006`; `crates/flow-model/src/control.rs:16–55,109–126`; `crates/flow-core/src/control.rs:1–7`; `crates/flow-runtime/src/python.rs:377–443`; `python/flow_sdk/__init__.py:44–80`.

**Confirmed gap:** the fresh-task execution policy explicitly rejects `profile.retry_count != 0` and emits `retry_count: "0"`. The public Task constructor has no ordinary retry/backoff/deadline/deferral parameters, and emitted task declarations set `continuation_contract_id=None`. Model states such as Waiting and an invocation-segment counter do not by themselves implement a task retry or checkpoint API.

**Evidence:** `crates/flow-model/src/execution_policy.rs:5–34`; `python/flow_sdk/authoring.py:988–1003,2321`; `docs/formats/workflow-invocation-budget-candidate.md:20–30,183–193`.

**Implication:** keep existing control semantics and explicit uncertain states; design one clear user task lifecycle covering retry policy, timeout, cancellation, deferred waits, resume and side effects. “Airflow task semantics” should become a concrete supported subset with named omissions rather than an equivalence claim based on decorator names.

### S06 — P1: ordinary tasks already succeed without asset publication

The source's two-task example reaches execution `SUCCEEDED` and returns data, then introduces checked publication as a separate later journey. `Task` can declare an empty outputs mapping, and the planner has a no-output unit path. The source separates result, check and acceptance records. Therefore optional publication is an existing conceptual strength, not something the redesign must invent.

**Evidence:** `docs/runbooks/local-candidate-quickstart.md:48–94,120–127`; `python/flow_sdk/authoring.py:1015–1027`; `crates/flow-model/src/workflow.rs:705–731`; `docs/architecture/engine.md:15–29`.

The new design should preserve straightforward inline assertions and no-asset maintenance jobs, simplify opt-in materialization/check/release APIs, and avoid turning every task into mandatory candidate/check/publish assembly.

### S07 — P1: per-task partition overrides exist, but independent per-input/output multi-slice bindings do not

**Confirmed implementation:** the common planner parses a global partition and optional task-path assignments. It selects one effective `partition_key` for the task and copies that same key to each output port. Zero-output tasks also receive that task selection. Mapped DATA annotations authorize exact directed relations over already-existing producer/consumer edges. The development route supports different producer-task and consumer-task coordinates and retains mapping provenance.

**Evidence:** `crates/flow-model/src/workflow.rs:633–733`; `docs/runbooks/mapped-data-invocation-candidate.md:15–33,35–82`.

**Limit:** a task override replaces the whole default; omission preserves default, and explicit null is refused. Sibling outputs do not get independent selections. Mapped/per-task invocations are conservatively nonreusable. Two mapped hours do not establish coverage of a required whole day. A mapping does not itself fetch historic accepted assets or generate an arbitrary task graph.

**Implication:** retain the partition-domain/calendar/mapping work and one planner, then introduce explicit named data bindings with zero/one/many coordinates per asset input/output. Test the requested 24-hour-to-one-day aggregation, unpartitioned side input, and one task producing three daily slices. Do not regress to “one global partition for the entire flow” in describing the source: v2 already corrected that oversimplification.

### S08 — P1: asset and lineage primitives exist, but a usable catalog/repair experience is incomplete

**Confirmed implementation:** the model has asset keys, definitions, producer/binding/materialization identities, managed/external/virtual assets, partition spaces/mappings/membership, owners, tags, input dependencies and optional automation policy identity. CLI actions include asset list/register/inspect, graph/view, published bindings, dependency/impact reads, completeness, repair evidence and freshness.

**Evidence:** `crates/flow-model/src/asset.rs:8–20,69–99`; `crates/flow-cli/src/commands/asset.rs:7–51`; `crates/flow-store/src/assets.rs:1–2`.

**Limits:** inverse impact uses directly observed registered-materialization consumers; it explicitly is not a repair plan or execution authority. The browser's materialization-dependency view shows the producing task's direct inputs, not transitive lineage, current upstream health or current asset resolution. Publication paging validates the full selected acceptance chain/map on each read rather than scaling only with the returned page.

**Evidence:** `crates/flow-store/src/asset_impact.rs:1–3,26–55`; `docs/runbooks/readonly-loopback-inspection.md:60–72,117–138`.

**Implication:** do not discard this semantic history, but add indexed discovery, stable per-asset pages, partition coverage, run/materialization drill-down, observed versus declared lineage, and explicit bounded repair campaigns. Exposing raw records and one direct edge query is not the requested catalog UX.

### S09 — P0 for hosted UI: current interactive UI depends on a finite native loopback server

**Confirmed implementation:** `Server::bind` rejects nonloopback addresses. App fetches POST `/session`, `/query`, and `/artifact` with an in-memory capability and same-origin assumptions. It needs the native process, exact local workspace and profile. The page asks users to enter known workflow IDs. The documentation explicitly says there is no workspace-wide workflow enumeration primitive, and full graph/control/history views remain unfinished.

**Evidence:** `crates/flow-inspect/src/server.rs:49–67,157–210`; `web/assets/app.js:40–47,80–92`; `web/assets/index.html:4–22`; `docs/runbooks/readonly-loopback-inspection.md:84–115,154–173`.

**Existing static output:** `flow archive report` already generates `report.html` with escaped retained data, tables and a complete exact-data section. It has no active content and can be viewed offline. Its input is a selected ordinary-workflow archive, and dynamic/reused/effectful/recovered archive scopes have documented refusals. This is useful existing static-export machinery, not a live hosted catalog.

**Evidence:** `crates/flow-cli/src/commands/archive.rs:11–18,78–112,133–139`; `crates/flow-inspect/src/report.rs:1–24,55–74,185–190`; `docs/runbooks/readonly-loopback-inspection.md:91–105`.

**Implication:** the target needs a versioned read model/manifest and update protocol for static hosting, stable indexes for run and asset discovery, and an explicit authentication/read-access story. Read-only does not require loopback. V2 DEC28's decision to preserve loopback is incompatible with static remotely hosted operation as the main UI. Existing DOM-safety/data-escaping protections can still be retained.

### S10 — P1: offline observation replay exists, but ordinary OpenLineage interoperability is not implemented

**Confirmed capability:** the source contains finite local file replay and indexed local observation ingestion, producer-side Python publication helpers, raw event retention, cursor/alias handling and per-context facet summaries. The command surface is under `flow observation`, separate from task execution. No live receiver or always-on service is required.

**Evidence:** `crates/flow-runtime/src/observation/mod.rs:1–8`; `python/flow_sdk/observations.py:101–159`; `docs/formats/local-observation-files-development-v1.md:75–91,147–175,200–210`; `docs/formats/indexed-observation-development-v1.md:16–30`.

**Confirmed incompatibility:** the event parser requires exact schemaURL `urn:rustflow:openlineage:run-event-dev:1`; other schemaURL values get `UNSUPPORTED_OBSERVATION_EVENT`. The documentation explicitly disclaims official OpenLineage conformance. The indexed parser marks only the private `rfStringFields`/exact private facet schema as known/qualified, preserving other facets as UNKNOWN raw content. This is a deliberately selected development wire, not acceptance of ordinary OpenLineage producer files as-is.

**Evidence:** `crates/flow-model/src/observation.rs:7–13`; `crates/flow-model/src/observation/event.rs:227–242,384–419`; `docs/formats/local-observation-files-development-v1.md:3–22`.

**S3/object limit:** indexed documentation says “No ... remote adapter” and assigns object access to LF-T057 (`docs/formats/indexed-observation-development-v1.md:26–30`). Source-bound root registrations use device/inode/mode/owner on the local-files route (`docs/formats/local-observation-files-development-v1.md:53–73`). Its exact-byte and physical-occurrence receipt semantics must be separated from logical event identity for standard OL updates.

**Implication:** retain raw bytes, occurrence provenance, duplicate/conflict accounting and the observation/authority distinction. Add standards-compatible file/NDJSON and S3 ingestion at a declared version range, multiple events per run, origin/time/correlation and dataset projection rules. Do not deduplicate by runId alone, do not rewrite schemaURL and call that interoperability, and do not make a COMPLETE event automatically authorize native success or publication.

### S11 — P1: CLI convenience and SDK convenience have different current gaps

The CLI quickstart requires an explicit workspace, profile, candidate flag, interpreter, trust flag and logical intent ID. The Python SDK is a thin native-process client and **already generates a command ID by default**. It still requires source/workspace/profile, passes requests to `flow`, and uses a bounded subprocess timeout. Installed SDK/general distribution is not claimed in STATUS.md; pyproject.toml packages contributor tools, not a normal public SDK distribution.

**Evidence:** `docs/runbooks/local-candidate-quickstart.md:66–79,101–104`; `python/flow_sdk/client.py:65–110,227–242`; `STATUS.md:8–18`; `pyproject.toml:1–21`.

The profile loader only admits `CANDIDATE_UNQUALIFIED` with explicit allow-candidate and null approval; there is no approved default profile path. The builder candidate has 4 KiB source, one worker, zero retries, 3-second task and 10-second invocation deadlines; these are that candidate's settings, **not universal product semantics**.

**Evidence:** `crates/flow-model/src/profile.rs:53–66`; `profiles/candidates/builder-linux.json:2–14,44–58`. V2 is right to propose normal initialization and configuration, but SDK identity generation should be counted as existing work.

### S12 — P1: restrictive old obligations remain active in source; they need an explicit superseding scope decision

AGENTS.md keeps a native scheduler and fenced writer and calls out immutable results, conservative reuse, inactive restore, unknown external effects, credentials, resource/deadline ownership and compatibility. Those contain useful safety goals. CONTRIBUTING.md already distinguishes structural checks from qualification, directs scoped test work and requires honest missing-evidence reporting; this is not evidence that all documentation is gratuitous bureaucracy.

**Evidence:** `AGENTS.md:1–13`; `CONTRIBUTING.md:1–41`; `docs/architecture/engine.md:3–37`.

However, the active work-item contract states Q01–Q34 are mandatory, full-release selections remain required, original task exit evidence and performance campaigns remain obligations, and restructuring does not close them. The exact prepared-runtime/store/reader restrictions are also embedded in code, not just historical prose. V2's desired deletions and relaxed environments cannot coexist with these old obligations unmodified while claiming the same product contract.

**Evidence:** `contracts/work-items-and-acceptance.md:9–31,106–109,127–145`; `contracts/work-items.json:8,27`; `crates/flow-model/src/profile.rs:56–60`; `crates/flow-runtime/src/python_location.rs:115–142`; `crates/flow-store/src/workspace.rs:322–339`.

**Implication:** document which guarantees survive, which become optional policy, and which are retired. Keep no false success, durable intent/evidence, scoped fencing, secret hygiene and useful crash tests. Reconsider exact private runtime hashes, one-host filesystem qualifications as execution prerequisites, unsupported experimental-reader ancestry and universal performance targets. The user has asked for a planning review, so no source contracts were altered here.

## What should be retained versus replaced

| Retain as a semantic foundation | Replace or substantially redesign |
|---|---|
| A common native task/control/asset model and native validation | A whole-workspace owner held through all task execution |
| Distinct task success, failure, unknown effects, observations, checks and accepted versions | Conflating a stopped process, a resumed invocation and safe repeated external effects |
| Exact consumed-input and producing-attempt provenance | Mandatory full-history reconstruction for each small read |
| Existing partition/calendar/mapping identity and per-task overrides | One effective coordinate shared by all ports of a task |
| TaskGroup, branch, trigger and no-output foundations | Missing normal task retry/timeout/deferred-wait interface |
| Normal Python function authoring and thin native client | Exact private interpreter/runtime tree as the only execution option |
| Immutable raw observation retention, cursor and duplicate/conflict principles | Private schema-only ingestion presented as general OpenLineage |
| Passive snapshot reads, escaped static report generation | Manual workflow-ID lookup and finite loopback as the only interactive UX |
| Safety-focused fault oracles and accurate evidence reporting | Carrying all old qualification/performance/experimental ancestry obligations into the new product by default |

## Suggested source-grounded acceptance journeys for the revised plan

These are proposed future checks, **not executed results**:

1. An unfamiliar user installs the CLI/SDK, runs a normal existing venv with a substantial native dependency, and inspects retained output without that interpreter.
2. Two nodes join the same configured backend without direct node-to-node traffic, claim different tasks, and concurrently finish; a killed or partitioned node's late result cannot overwrite the replacement owner's accepted result.
3. Kill after durable claim, after process launch, after remote submission, after external completion, and before/after result commit. Every outcome has an actionable pending/failed/succeeded/uncertain explanation; unrelated runs remain operable.
4. An ordinary task retries a declared transient failure under the original deadline and exposes attempt history; a deferred task reenters with a saved checkpoint; neither silently repeats an unqualified irreversible effect.
5. One task consumes 24 hourly slices plus an unpartitioned reference and produces one day; another task emits three days; a third emits no assets. Actual reported coverage remains distinguishable from requested coverage.
6. Generate or update hosted static run/asset/partition/lineage pages from a stable read manifest. Browse without the execution process or a local native HTTP server; snapshots clearly show their cut/update time.
7. Ingest ordinary OpenLineage file/NDJSON objects from local disk and S3, including multiple events per run, duplicates, conflicting keys, delayed files, unknown facets and partial writes. Inspect raw and normalized evidence without executing producer code.

## Limits of this review

Static code establishes implementation mechanisms and explicit refusal paths; it does not establish that a supported end-to-end journey passes. No timing, capacity, OS process-tree guarantee, publication-race behavior, S3 consistency behavior, compatibility artifact, release gate or UI interaction was dynamically tested. References to existing candidate evidence remain scoped as source claims.
