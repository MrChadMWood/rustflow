# RustFlow — current agent entry point
Use the **current** root `todo.md` for progress. This is an implemented, in-flight project, not a starting scaffold.

## Product boundary
Build the full finite local-first native task/data engine. Native assets, exact data versions, checks, partitions, repair, reuse and useful inspection matter. Ordinary prepared Python and existing SDKs are the default external integration mechanism; do not turn RustFlow into a maintained catalogue of provider clients. Python and YAML share one native scheduler and one authoritative writer.

Read `docs/decisions/RF-SDK-FIRST-002/DECISION.md` once at session start or after compaction/restart. It explicitly amends provider scope and ordinary credential-result policy in RF-DATAOPS-001; other accepted core requirements still apply. Read the active task via `python3 -B tools/project.py task TASK_ID --tests`. When old prose conflicts, use the effective amendment and record the precise supersession; do not redesign from archived author prompts.

## Load the relevant boundary before changing code
Explicitly read the matching file below; a Markdown link alone is not proof the harness loaded it. Read both for cross-boundary work, not every scope for every edit.

| Touched area | Premise file |
|---|---|
| flow-model; schemas; native record contracts | `docs/development/scopes/model.md` |
| flow-core; planning/frontier/policies | `docs/development/scopes/core.md` |
| flow-store; storage formats/publication | `docs/development/scopes/store.md` |
| flow-runtime; flow-cli execution composition | `docs/development/scopes/runtime.md` |
| Python SDK/workers; flow-frontends; authoring | `docs/development/scopes/python.md` |
| tools; tests; qualification; agent guidance | `docs/development/scopes/verification.md` |

Before new core machinery, state the user journey and why ordinary task/resource/SDK code is insufficient. Prefer removing an unnecessary special case over generalizing it. Preserve the existing optional provider implementation and lf/2 work where correct; inspect newer source before acting on any audit.

## Non-negotiable correctness
Private credentials are runtime inputs, not stored provenance. Do not globally disable restrictive output rules; implement the approved trusted ordinary-Python successor explicitly. Provider PASS is not native validation or publication. Preserve finite invocation, durable observations pulled from producer-owned storage, immutable results, explicit acceptance, conservative reuse and honest UNKNOWN recovery. No core live observation receiver, second scheduler/writer or implicit remote cancellation.

Use readable code, explicit public APIs and validated Rust boundary types. Do not compress source, weaken numerical limits, infer missing values as null, or mutate public candidates before validation. Optimize measured full paths, not code-byte counts.

## Work and verification
Root `todo.md` is the only live status ledger; preserve existing LF-T/LF-DX IDs and evidence. At a meaningful boundary record source cut (HEAD plus staged/unstaged/untracked delta), tests and their scope, unresolved blocker, and one next user-visible step. After restart/compaction reload this entry, decision, short handoff and affected scope. Do not load full historical transcripts into every loop.

Use the prepared project toolchain. Focused tests per edit; affected integration per coherent change; full clean qualification at actual exits. Formatting and structure checks are not native qualification. Negative tests must reach the intended gate. An independent review must inspect actual code/evidence and challenge product value, not merely repeat the implementer's summary.

Preserve user work, main index, historical readers/worktrees and frozen `docs/baseline/`. Do not reset/prune/reseal, overwrite newer files from a review, place sole source under excluded target/, change pins, incur charges, push or publish without separate authority. One coordinator edits shared files and todo. The later recorded owner license label is AGPL2; exact text and redistribution clearance remain unresolved, not a choice to invent.
