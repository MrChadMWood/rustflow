# Principal-architect corrective review — live LF-DX005

Authority: operator's Principal Architect Corrective Review and Engineering
Directive, 2026-10-19; RF-DATAOPS-001 E01–E09; TRS SECURITY-1/STORE-1/ID-1/LIM-1;
TDD D01, D03–D09, D11–D15, D17–D24. This records findings at the inspected
cut, not a live release queue. At that cut, root `todo.md` held status; use
the [maintained workflow](../../development/WORKFLOW.md#start-or-recover)
for current routing.

## Inspected state and qualification boundary

Main HEAD remains `8e85df0e…`; the live source is newer, mixed staged/unstaged/
untracked implementation. Index entries digest is
`858495bc393fd23d0aa991660a6cf0427dc3362114133deb2987c3a77441d512`.
Eight historical checkpoint worktrees remain, including `target/d4` at
`c5ab73bb7025f86e2454760225fa6d2b7507a681`. No index reset, worktree pruning,
baseline edits or workspace migration is authorized by this review.

Latest clean affected exits: LF-DX003 SDK (`91c0f956…`) and LF-DX004 local output
sets (`c5ab73bb…`, source `11fc1a8a…`, 121 Rust / 1,071 developer / 83 reference).
Their exact receipts remain under `qualification/tasks/`. They do not qualify
current LF-DX005 bytes. Its latest full integration is **FAILED**:
`qualification/progress/LF-T011/credential-driver-native-integrated/receipt.json`,
source `bbf0448a734cb6de35a8c382b0ad15332c2b7039ae9f99c6ce0529e757564983`.
All 1,094 developer cases ran; three partial-IPC controls failed. That packet and
all earlier component failures/reviews remain unchanged. LF-DX005 and LF-T011
remain IN_PROGRESS, with no clean credential-reporting exit.

## Material findings and dispositions

| ID | Classification / mechanism | Verified references and disposition |
|---|---|---|
| CR-01 | Earlier raw-screening API was an assurance/API-misuse weakness. The cited `seal_report(proposal,literals)` is no longer live. | `flow-runtime/src/driver_screening.rs` private resolved→delivered ownership; `flow-store/src/credential_reports.rs::attest_report`. Same owned state supplies transmission and screening. Public store callback is explicitly trusted-controller testimony, not proof against malicious native owners. Preserve independent writer checks; add direct native wrong-material/identity controls. No demonstrated CLI/Python escape. |
| CR-02 | Expanded pattern-state allocation was a confirmed resource defect; current fixed-buffer/streaming implementation removed it. Complete aggregate accounting remains qualification work. | `driver_screening.rs::admit/screen`, `secrets.rs::resolve`, TDD D15/D17 and limit catalog. Raw retained capacity plus 512 workspace is admitted; fixed SHA bytes and streaming encodings replace expanded vectors. Test many-small/long/failure/capacity state and delivery separately; do not claim whole-stack/IPC/RSS accounting from the threshold alone. |
| CR-03 | Confirmed architectural violation: pure model embeds executable HTTP source and physical URI policy. | `flow-model/src/credential_driver.rs:12–100`, E01. Move artifact selection and endpoint rules to runtime; retain generic typed metadata/contract validation in model. |
| CR-04 | Confirmed semantic ambiguity: provider execution disguised as captured Python callable. | `flow-model/src/task_context.rs::callable`, `flow-core/src/normalize.rs`, SDK `DAG.definition`, worker `task.py`. TDD D04.1's implementation union needs an explicit provider-operation amendment, not another magic module string. Reject unresolved/unregistered operations and keep Python callable rules intact. |
| CR-05 | Confirmed extensibility defect: HTTP names occur in 12 production files across all semantic/runtime/frontend layers. | Audited `rg -l 'http_version|HTTP_VERSION|rustflow_builtin|read_version' crates/*/src python -g '*.rs' -g '*.py'`. Includes model, core, store, runtime, CLI, SDK and worker. A second operation must require registry/artifact changes, not another sweep of conditionals. |
| CR-06 | Deliberate legacy protection with inappropriate identity coupling, not simply a broken hash. | `sqlite.rs::validate_schema`, `workspace.rs::header/Initializer`: raw complete SQL UTF-8 hash enters header, DB and init intent. Fresh in-memory expected catalog also checks all object SQL, including constraints. Leading comment alone changes `894174c0…` to `56d398e7…`. Keep legacy gates until a versioned successor separates DDL, semantic features and provenance. Never strip comments and silently admit old stores. |
| CR-07 | Confirmed product regression, not a passing negative control. | Failed `14-stderr.log:1097–1135`: generic task INIT now hits RESOURCE_LIMIT before authorized import under a 12,000-byte partial cap. HTTP execution branching enlarged the executor shipped to every literal worker. Separate provider executor transport; do not inflate the cap or remove import/deadline/EOF oracles. |
| CR-08 | Automatic publication criticism is not established; observation labeling/provenance is incomplete. | `task_completions.rs`: native checks remain NOT_RUN and publication NOT_PUBLISHED; accepted events are genesis-only here. JSON `data/check/metrics` are available metadata, not verified external datasets/check evidence. Add explicit provider-claim provenance/strength and tests that PASS cannot satisfy missing/failed/wrong-version native validation. Do not invent a publisher to manufacture a pass. |
| CR-09 | Confirmed configuration duplication. | SDK HTTP arguments, CLI six-tuple grant, runtime request/grant match repeat endpoint/account/resource/subject. Move toward logical resource references plus separately authorized operator definitions. Resource description itself is not permission. Keep late private secret resolution. |
| CR-10 | Known incompleteness, not a second scheduler or established platform lie. | `PythonWorkflow::step` uses `ready.first()`; LF-DX007–010 own shared planner expansion. Linux-only store/supervisor modules are explicitly selected candidate mechanisms; B02/platform jobs remain open. Preserve that scope and explicit failures. No parallel asset scheduler, live lineage receiver or detached job implementation exists. |

## Selected corrective direction

Compare A (hardcoded HTTP), B (small versioned operation descriptor plus closed
runtime registry), C (only existing task/command contracts). A has the smallest
immediate diff but scales privilege and ABI cases per endpoint and has already
regressed ordinary IPC. C preserves mechanics but cannot honestly describe
identified shipped implementation/report/resource authority as an importable
captured Python function. **Choose B narrowly over existing C execution units**:
an explicit provider-operation implementation descriptor, immutable semantic
contract ID, separate artifact/implementation/environment identities, and the
existing worker, scheduler, writer and outcome model. No arbitrary callback
loader, marketplace, new crate, resident agent or second registry authority.

Capabilities distinguish observation, bounded invocation, independently owned
job lifecycle and physical publication. Only actually implemented/qualified
capabilities can dispatch. HTTP metadata is an observation example, not a remote
job lifecycle, stable snapshot, validation or publisher. A structurally different
local conformance operation must traverse the same path without core name cases.

The versioned storage decision/test plan is in `STORAGE_IDENTITY_CORRECTION.md`.
Current legacy guard remains active until its replacement is implemented and
tested; diagnostic signatures alone do not expand store compatibility.

## Durable engineering practice

Consequential extension reviews must show (1) authority owner and dataflow,
(2) semantic/implementation/artifact/version identities and invalidation,
(3) caller audit across native/SDK/worker/fixtures, (4) real enforcement-layer
negative controls rather than upstream masked failures, (5) parent resource
admission including temporary states, (6) second-implementation change locality,
(7) Python/YAML normalized parity, and (8) exact evidence limitations.

Add executable dependency/embedding and identity-stability controls, not another
framework. New provider names in pure/core/store dispatch require architectural
review. A failed full suite blocks its claim even if all focused feature cases
pass. Task/helper PASS remains structure only. Keep review/checkpoint cadence at
coherent boundaries; no per-edit qualification bureaucracy or fabricated review.
