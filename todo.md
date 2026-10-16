# Rustflow — live implementation ledger

**Write authorization:** The user explicitly authorizes the agent to edit this file continuously to track progress. No approval is needed for ordinary status/handoff updates.

**Active milestone:** M01
**Active task:** LF-T006
**Next action:** Implement the native pre-exec gate tied to a real committed launch permit, using the verified IPC foundation and explicitly qualified containment adapter. Exercise owner death at spawn/registration/release before closing LF-T006.
**Repository binding:** `/home/developer/Projects/RustFlow/rustflow`; single Git root initialized after verifying no enclosing repository; imported source checkpoint `302d912`; branch `implement/lf-t006-supervisor`.
**Last product checkpoint:** `6f45771a7d7b`: clean locked build and E2 LF-T005 metadata lifecycle evidence; native binary retained by digest under `qualification/raw/builds/`. No workflow execution or release qualification yet.
**Last packaging evidence:** [PACKAGING_VALIDATION.md](PACKAGING_VALIDATION.md); this is not product evidence.
**Design verdict at import:** READY_WITH_SCOPED_BLOCKERS. Current release readiness must follow actual evidence, not this historical label.

## Update rules

This is the sole live task-status queue. The full immutable per-task contracts remain in [docs/baseline/todo_FINAL.md](docs/baseline/todo_FINAL.md) and [work_item_contracts.json](docs/baseline/supporting/work_item_contracts.json). Use `python3 -B tools/project.py task LF-T001 --tests` for the initial task, substituting the current task ID thereafter.

Edit State and evidence references as work advances; keep the static IDs, titles, milestones, scope flags, prerequisites and gate joins aligned with the reviewed contract. `NOT_STARTED` means no work begun; `IN_PROGRESS` means currently executing; `BLOCKED` means the exact scoped issue prevents the relevant next step; `DONE` has the original `[x]` evidence/review burden; `NOT_SELECTED` is only for a truly conditional capability with a recorded authorized scope decision. Optional does not mean approved for exclusion from a selected profile.

A task marked `DONE` needs its actual `qualification/tasks/TASK_ID/BUILD/PROFILE/receipt.json` file, with the capitalized path parts replaced by real identities. Follow the original receipt/qualification contracts. A file that merely exists is not proof of its claims. For `NOT_SELECTED`, put the local scope-decision path in the last column instead. Every joined acceptance case keeps its own actual disposition; completing a slice does not complete a larger case.

The table preserves the reviewed topological order, not an imposed single-threaded schedule. Independent ready work may proceed concurrently with clear ownership; one coordinating active milestone/task and one next action remain the fresh-session entry point. Serialize writes to this file. At a terminal or fully blocked handoff, `Active task`/`Active milestone` may both be `NONE` only when no row remains `NOT_STARTED` or `IN_PROGRESS`; keep the precise next operator action.

A gate's OPEN/CLOSED row is an aggregate summary. It is **not** a universal precondition that would prevent its own registration/qualification/closure tasks from running. Read the task-specific permitted work and retain scoped approvals/evidence; do not invent blanket closure to start an allowed pilot. The helper checks ledger structure, not approval authenticity or release eligibility.

Run `python3 -B tools/project.py check-progress` after edits. Run normal `verify` to keep the baseline/source checks current. `verify --delivery` is intentionally for an unchanged extraction and will fail after legitimate project edits. Never reseal the frozen baseline to accommodate a live progress update.

## Implementation tasks

| Task | Title | Milestone | State | Scope | Dependencies | Decision gates | Exit receipt |
|---|---|---|---|---|---|---|---|
| LF-T001 | Import the baseline and establish the actual repository | M00 | DONE | core | none | none | qualification/tasks/LF-T001/2f24efb65b35/local-bootstrap/receipt.json |
| LF-T002 | Resolve candidate builds and obtain incorporation clearance | M00 | DONE | core | LF-T001 | none | qualification/tasks/LF-T002/52fc1ce77f5e/linux-x86_64-inputs/receipt.json |
| LF-T044 | Approve prospective performance acceptance | M09 | NOT_STARTED | core | LF-T001 | none | — |
| LF-T003 | Native identity and passive manifest round trip | M01 | DONE | core | LF-T001; LF-T002 | none | qualification/tasks/LF-T003/2bcb3004d9a5/native-read-candidate/receipt.json |
| LF-T004 | Versioned command outcomes and offline history view | M01 | DONE | core | LF-T003 | none | qualification/tasks/LF-T004/b34f95bfd8f7/native-read-candidate/receipt.json |
| LF-T005 | Qualify one metadata owner and durable empty workspace | M01 | DONE | core | LF-T002; LF-T003; LF-T004 | none | qualification/tasks/LF-T005/6f45771a7d7b/linux-x86_64-btrfs-store/receipt.json |
| LF-T040 | Implement minimal source-bound receipts and fail-closed evidence joins | M01 | NOT_STARTED | core | LF-T003; LF-T004 | none | — |
| LF-T052 | Bounded redb alternate-store decision | M10 | NOT_STARTED | conditional | LF-T002; LF-T003; LF-T004 | none | — |
| LF-T053 | Measure lazy native startup and bounded operation counters | M01 | NOT_STARTED | core | LF-T003; LF-T004 | none | — |
| LF-T006 | Execute a gated argv task under a real supervisor | M01 | IN_PROGRESS | core | LF-T005 | none | — |
| LF-T046 | Run independently enabled exploratory benchmark scenarios | M09 | NOT_STARTED | core | LF-T040; LF-T053 | none | — |
| LF-T007 | Persist and reopen a managed file result | M01 | NOT_STARTED | core | LF-T005; LF-T006 | none | — |
| LF-T008 | Run the minimal two-task Python workflow offline | M01 | NOT_STARTED | core | LF-T006; LF-T007 | none | — |
| LF-T009 | Resolve effective configuration and binding phases | M02 | NOT_STARTED | core | LF-T003; LF-T008 | none | — |
| LF-T035 | Bound logs and redact across every chunk boundary | M04 | NOT_STARTED | core | LF-T005; LF-T008 | none | — |
| LF-T010 | Compile strict offline YAML and schema constraints | M02 | NOT_STARTED | core | LF-T002; LF-T009 | none | — |
| LF-T011 | Complete familiar Python graph semantics | M02 | NOT_STARTED | core | LF-T008; LF-T009 | none | — |
| LF-T055 | Replay completed local observation files without source mutation | M07 | NOT_STARTED | core | LF-T003; LF-T005; LF-T035 | none | — |
| LF-T012 | Lock and expand both blueprint forms | M02 | NOT_STARTED | core | LF-T010; LF-T011 | none | — |
| LF-T013 | Freeze the frontend/identity contract only after parity | M02 | NOT_STARTED | core | LF-T010; LF-T011; LF-T012 | none | — |
| LF-T014 | Save and apply a fully bound execution plan | M03 | NOT_STARTED | core | LF-T007; LF-T013 | none | — |
| LF-T015 | Bind planning identity to inputs actually consumed | M03 | NOT_STARTED | core | LF-T014 | none | — |
| LF-T017 | Persist stable bounded mapping manifests | M03 | NOT_STARTED | core | LF-T013; LF-T014 | none | — |
| LF-T016 | Reuse per-output values and validate changed checks | M03 | NOT_STARTED | core | LF-T014; LF-T015 | none | — |
| LF-T018 | Qualify trigger and branch transition semantics | M03 | NOT_STARTED | core | LF-T011; LF-T014; LF-T017 | none | — |
| LF-T019 | Reserve resources and bound admission fairly | M04 | NOT_STARTED | core | LF-T018 | none | — |
| LF-T028 | Qualify pinned calendar and partition meaning | M06 | NOT_STARTED | core | LF-T013; LF-T018 | none | — |
| LF-T054 | Resume from versioned active and dirty frontiers | M03 | NOT_STARTED | core | LF-T005; LF-T014; LF-T018 | none | — |
| LF-T020 | Enforce retry timing, deadlines and cancellation | M04 | NOT_STARTED | core | LF-T006; LF-T018; LF-T019 | none | — |
| LF-T043 | Approve and qualify exact support/default profiles | M09 | BLOCKED | core | LF-T002; LF-T019 | B02 | — |
| LF-T056 | Replay indexed generations with deterministic facets and fair continuation | M07 | NOT_STARTED | core | LF-T055; LF-T019; LF-T054 | none | — |
| LF-T021 | Persist deferral without a resident scheduler | M04 | NOT_STARTED | core | LF-T020 | none | — |
| LF-T022 | Journal external intent and prove uncertainty handling | M04 | NOT_STARTED | core | LF-T015; LF-T020 | none | — |
| LF-T047 | Run preregistered performance qualification | M09 | BLOCKED | core | LF-T043; LF-T044; LF-T046 | B01; B02 | — |
| LF-T050 | Optional reusable-worker restriction profile | M10 | NOT_STARTED | conditional | LF-T013; LF-T020; LF-T035; LF-T043 | none | — |
| LF-T057 | Qualify a bounded version-bound remote observation reader | M10 | NOT_STARTED | conditional | LF-T056 | none | — |
| LF-T023 | Recover ownership without overlapping old work | M04 | NOT_STARTED | core | LF-T005; LF-T020; LF-T021; LF-T022 | none | — |
| LF-T024 | Inspect candidate results and content-bound checks | M05 | NOT_STARTED | core | LF-T016; LF-T022 | none | — |
| LF-T025 | Publish reviewed bytes and roll back with fresh events | M05 | NOT_STARTED | core | LF-T023; LF-T024 | none | — |
| LF-T058 | Qualify independently owned job handoff and yielding | M10 | NOT_STARTED | conditional | LF-T021; LF-T022; LF-T023 | none | — |
| LF-T026 | Read a coherent revision while GC rechecks roots | M05 | NOT_STARTED | core | LF-T025 | none | — |
| LF-T029 | Repair only invalid coverage and required state closure | M06 | NOT_STARTED | core | LF-T016; LF-T017; LF-T025; LF-T028 | none | — |
| LF-T060 | Decide a successor sparse result-map identity from measured need | M10 | BLOCKED | conditional | LF-T025; LF-T046 | B06 | — |
| LF-T027 | Crash-complete deletion with capability tombstones | M05 | NOT_STARTED | core | LF-T026 | none | — |
| LF-T030 | Deduplicate finite ticks and bounded backfills | M06 | NOT_STARTED | core | LF-T021; LF-T028; LF-T029 | none | — |
| LF-T031 | Reopen, resume, repair and extract honest fixtures | M07 | NOT_STARTED | core | LF-T023; LF-T029 | none | — |
| LF-T032 | Export passive bounded archives and offline reports | M07 | NOT_STARTED | core | LF-T026; LF-T031 | none | — |
| LF-T033 | Back up a coherent cut and restore an inactive copy | M07 | NOT_STARTED | core | LF-T022; LF-T026; LF-T032 | none | — |
| LF-T036 | Harden native external metadata and access boundaries | M08 | NOT_STARTED | core | LF-T010; LF-T026; LF-T032; LF-T035 | none | — |
| LF-T051 | Optional declared-subset legacy Blueprint importer | M10 | NOT_STARTED | conditional | LF-T013; LF-T032 | none | — |
| LF-T034 | Upgrade explicitly and retain archive-major readers | M07 | NOT_STARTED | core | LF-T033 | none | — |
| LF-T037 | Serve authenticated read-only loopback inspection | M08 | NOT_STARTED | core | LF-T004; LF-T026; LF-T035; LF-T036 | none | — |
| LF-T059 | Select and qualify portable control continuation | M10 | BLOCKED | conditional | LF-T033; LF-T058 | B06 | — |
| LF-T038 | Make all core views accessible and bounded | M08 | NOT_STARTED | core | LF-T029; LF-T031; LF-T037 | none | — |
| LF-T039 | Exercise aggregate, generated and crash adversaries | M09 | NOT_STARTED | core | LF-T018; LF-T019; LF-T023; LF-T027; LF-T030; LF-T033; LF-T036; LF-T038 | none | — |
| LF-T041 | Independent walkthrough and critical-evidence review | M09 | NOT_STARTED | core | LF-T034; LF-T038; LF-T040 | none | — |
| LF-T042 | Build prebuilt native and Python distributions | M09 | NOT_STARTED | core | LF-T002; LF-T038; LF-T040 | none | — |
| LF-T045 | Resolve public identity and redistribution permissions | M09 | BLOCKED | core | LF-T002; LF-T042 | B03 | — |
| LF-T049 | Optional explicit uv preparation adapter | M10 | NOT_STARTED | conditional | LF-T002; LF-T008; LF-T042 | none | — |
| LF-T048 | Apply the nonwaiving release gate | M09 | BLOCKED | core | LF-T041; LF-T043; LF-T045; LF-T047 | B01; B02; B03 | — |

## Decision and qualification gates

Keep detailed meaning and affected IDs in [blocker_scope.json](docs/baseline/supporting/blocker_scope.json) and the [amendments register](docs/baseline/supporting/amendments/AMENDMENTS_FINAL.md). Record actual approved decisions under `docs/decisions/`; retain qualification receipts separately. A CLOSED row needs a real local decision/evidence reference and does not waive an original requirement. A PSC-001 closure must retain the Linux witness or reference an approved replacement amendment.

| Gate | State | Decision evidence |
|---|---|---|
| B01 | OPEN | — |
| B02 | OPEN | — |
| B03 | OPEN | — |
| B04 | OPEN | — |
| B05 | OPEN | — |
| B06 | OPEN | — |
| PSC-001 | OPEN | — |

## Current handoff — replace, do not append a daily journal

**Implemented in the product:** LF-T001–005 slices complete. Native `init --workspace` creates private WAL/FULL metadata with a fresh empty genesis and stable intent receipt. One OS-held owner fences typed appends; readers retain coherent cuts through versioned projections. Real process tests cover competing initialization, held locks, owner death, lost ACKs, stale generations, bounded WAL growth and an actual unreviewed SQLite build. Earlier identity, passive definition inspection, structured outcomes and logical-history pages remain verified. Workflow and browser execution are still unavailable; logical-history fixtures remain synthetic.

**Current scope:** Continue M01 with LF-T006 gated argv supervision. Ready independent tracks remain LF-T040 evidence joins, LF-T053 startup counters and LF-T044 prospective protocol registration. The remaining 55 tasks are not complete. Runtime/SDK/frontends, scheduling, artifact publication, recovery, browser, packaging and release qualification remain ahead.

**LF-T006 progress:** `flow-model::worker` now validates all twelve typed payloads, exact envelopes, bound identities, unsigned counters and direction/sequence-derived message IDs. `flow-runtime::ipc` uses real private Unix sockets with pre-allocation limits, cumulative byte grants, absolute frame deadlines and fail-closed channel shutdown. Tests force actual observation at every fragmentation boundary. Independent Python vectors and `profiles/candidates/ipc-boundary.json` bind fixture semantics. The current cgroup is not user-writable; an actual user/PID-namespace probe stopped and reaped init/ordinary/detached/grandchild identities after launcher death. This is a candidate mechanism, not a completed native gate or runtime dependency clearance. See `docs/formats/worker-ipc.md`.

**Active observations:** Bundled SQLite 3.53.2 matches the upstream fixed source and SHA3 digest; system SQLite 3.53.3 `...alt1` rejects before workspace creation. A pinned external reader caused admission to stop after 152 registrations at 12,607,232 WAL bytes, below the 16,777,216-byte candidate cap. Raw native observations include process IDs/reap results, actual modes, source identities and state receipts. The approved genesis-only null context is documented in `docs/decisions/genesis-candidate-null-context.md`. Frozen source remains unchanged. Untracked `.opencode/opencode-loop/` is user/harness state and is explicitly recorded/excluded, never committed or deleted.

**Commands and evidence:** Fresh locked/offline build at `b48fd81af39e` passes 26 Rust cases, 81 developer/native cases and 83 reference cases (zero skips), fmt, Clippy and source checks. Partial progress: `qualification/progress/LF-T006/b48fd81af39e/ipc-and-namespace-candidate/receipt.json` explicitly has `slice_complete: false`; it retains executed IPC/worker test binaries, source bindings and a checkpoint-bound namespace rerun. All four process identities were alive before launcher kill, then observed dead and absent. External graph remains 38 reviewed packages (`qualification/candidates/supervisor/workspace-inventory.json`). Initial exploratory probe and earlier LF-T005 receipts remain historical. Runbooks: `docs/runbooks/storage.md`, `docs/formats/worker-ipc.md`.

**Unresolved next dependency:** LF-T006 needs actual pre-execution containment and observed process-tree quiescence, not generation fencing alone. The current 38-package graph is source/feature/license/script-bound; changes require successor inventory. Full hostile-store CPU/RSS/VFS path-race coverage, worker takeover, power-loss durability and the joined full VT/Q/PB cases remain outstanding. B01 exact prospective protocol, B02 approved target/default profiles and actual target hosts, B03 ownership/distribution/name clearance, B05/B06 scoped amendments and independent review remain open. B04 repository absence is resolved only in its present-repository scope. PSC-001 still requires the Linux cross-user witness. Continue independent permitted work while affected claims remain gated.

**Next session reading:** AGENTS.md → this file → LF-T006 lookup → D06/D08/D09/D15 and exact acceptance rows. Prepared dev Python is `.venv-dev/bin/python` (3.13.15); dependencies use `.cargo-home`. Read `docs/runbooks/storage.md` for the actual store API/order/limits. `tools/record_slice.py` now tests fresh target directories and retains executed binary bytes; prior receipts remain historical source-bound evidence, not automatic qualification of later changes.
