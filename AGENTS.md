# RustFlow — current agent entry point

Use the **current** root `todo.md` for progress. This is an implemented, in-flight
project, not a starting scaffold. Ordinary local source/test/doc edits and
continuous updates of root todo are authorized.

## Start or recover
Read this entry, [the current workflow](docs/decisions/RF-DATAOPS-001/WORKFLOW.md)
and [the effective product decision](docs/decisions/RF-SDK-FIRST-002/DECISION.md).
Then read only root todo's headers and **Current handoff**, obtain the active
contract with `python3 -B tools/project.py task TASK_ID --tests`, and load the
applicable boundary notes below. For LF-DX009 repeat-use work also read
[its focused contract](docs/development/lf-dx009-repeat-use.md).

After recovery, follow WORKFLOW.md’s functional-breadth selection rule; the previous
helper or repeat-use repair is not automatically the next priority.
The November 16 owner direction prioritizes high-lift, high-value shared blockers
and complete capabilities; see `docs/development/implementation-priorities.md`.
Do not substitute easy diagnostic polish for the selected difficult outcome.

Reconcile actual source/capabilities and any recorded job before acting. After an
ordinary `proceed`, reuse unchanged context; re-read changed instructions and
reconcile outstanding jobs. Do not reread proof chronology on every loop.
Read adoption/architecture/engineering sections when the touched scope requires
them; a link alone does not load instructions. The workflow owns procedure, task
contracts own required outcomes, and todo alone owns live state. Historical
handoffs/reports are evidence at their original scope, not a competing action queue.

## Recoverable engineering communication
Write handoffs, documentation and delegated tasks in standard engineering language.
Compression must not change or hide meaning: name the component, operation, relevant
source version, precondition and expected result. Introduce project-specific terms
before using them; commit IDs, test counts and labels are references, not explanations.
Agent assignments must state their objective, allowed changes, dependencies, checks
and return condition without requiring access to arbitrary earlier conversation.
Keep the current handoff concise and current; preserve superseded detail as clearly
labelled history. Distinguish implementation progress, observed tests, independent
review, integration authority and release qualification. If context is uncertain,
consult the named contract or evidence rather than repeating ambiguous shorthand.

## Product boundary
Build the full finite local-first native task/data engine. Native assets, exact
data versions, checks, partitions, repair, reuse and useful inspection matter.
Ordinary prepared Python and existing SDKs are the default external integration
route. Python and YAML share one native scheduler and authoritative writer.

RF-SDK-FIRST-002 amends provider scope and credential-result policy in
RF-DATAOPS-001; retained core requirements and release gates apply. Effective
amendments supersede conflicting old prose; archived prompts are historical.
The management intervention changes procedure, not product guarantees.

## Explicitly load the relevant boundary before changes
| Touched area | Premise file |
|---|---|
| flow-model; schemas; record contracts | `docs/development/scopes/model.md` |
| flow-core; planning/frontier/policies | `docs/development/scopes/core.md` |
| flow-store; storage/publication | `docs/development/scopes/store.md` |
| flow-runtime; flow-cli execution | `docs/development/scopes/runtime.md` |
| SDK/workers; flow-frontends; authoring | `docs/development/scopes/python.md` |
| tools; tests; qualification; guidance | `docs/development/scopes/verification.md` |

Read both for cross-boundary work; links alone do not load instructions. Before
new core machinery explain the user journey and why ordinary task/resource/SDK
code is insufficient. Prefer removing unnecessary special cases. Preserve the
optional provider executor split and correct lf/2 work; inspect live source.

## Correctness and authority
Credentials are private runtime inputs, never stored provenance/fingerprints.
Implement explicit trusted ordinary-Python policy; retain restrictive mode.
Provider PASS is not native validation/publication. Preserve finite invocation,
producer-owned durable observations, immutable results, explicit acceptance,
conservative reuse and honest UNKNOWN recovery. No core live observation receiver,
second scheduler/writer or implicit remote cancellation. Backups restore inactive.

Use readable code, explicit public APIs and validated boundary types. Do not
compress source, weaken numerical limits, equate missing with null or mutate
public candidates before validation. Optimize measured full paths.

Frozen `docs/baseline/` seals and historical IDs/evidence remain unchanged.
Retain B01–B06 and PSC-001 with their scoped meanings. The later owner license
label is **AGPL2** (`docs/decisions/operator-directions-2026-10-17.md`); exact
text/version and redistribution clearance remain LF-T045 work.

## Work and verification
Root todo is the sole live ledger. Record actual source cut (HEAD plus staged/
unstaged/untracked scope), outcomes, blockers and one next user-visible step.
DONE needs actual task exit/review, not helper PASS. Replace stale handoff facts
at meaningful checkpoints; keep chronology in existing history. Run
`python3 -B tools/project.py check-progress` after ledger changes; this validates
structure only. Follow the startup route after restart/compaction.

Use the prepared toolchain. Focused tests per edit, affected integration per
coherent change, clean source-bound qualification at real exits. Formatting and
structure checks are not native qualification. Controls reach named gates.
Independent read-only review inspects actual code/evidence and challenges the
premise and simpler alternatives. Never invent approval.

Preserve user work, mixed index, readers/worktrees, failed evidence and baseline.
Do not reset/prune/reseal, overwrite newer work, put sole source under excluded
target/, change pins, incur charges, push or publish without separate authority.
One coordinator edits shared files/todo. No new plugin/service is required.
LF-T048 still requires source-bound release, profile, platform, legal,
distribution, operations and independent-review evidence; adoption is not release.
