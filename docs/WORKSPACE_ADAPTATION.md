# Workspace adaptation and source preservation

## Scope of this delivery

The user requested a self-contained project archive with `AGENTS.md` and an agent-write-authorized `todo.md`. This delivery wraps the already finalized design in an implementable agent workspace. It is **packaging and workflow adaptation**, not a second technical-design review, product implementation, release approval or new dependency qualification.

The attached `Rustflow_TDD_FINAL_2026-10-16_COMPLETE(1).zip` is the sole assembly source. It has 175 members and SHA-256 `8c87a6d0c1b87047add9c1a7df267ddb27e072b4abcc18d2c01f67eea86816e4`. Every member under its `Rustflow_TDD_FINAL_2026-10-16/` prefix is retained unchanged under `docs/baseline/`. The outer ZIP is not duplicated: all member bytes and the baseline's own seal remain available. The five earlier original uploads already retained inside it are still intact.

[PROJECT_SOURCE.json](../PROJECT_SOURCE.json) binds the input archive and retained baseline seal. `PROJECT_MANIFEST.sha256` at the project root covers the newly delivered file set except itself. `docs/baseline/MANIFEST.sha256` is the original baseline seal and was not regenerated. Input and artifact hashes are integrity checks, not digital signatures or proof of approval.

## One deliberate live-state relocation

The frozen TDD D21, handoff and static work-contract catalog refer to `todo_FINAL.md` as the only writable/live queue. For this project workspace, the user's latest explicit instruction instead assigns that role to root `todo.md`. This narrow operational adaptation is recorded here rather than silently changing the reviewed source.

| Frozen package role | Role in this implementation workspace |
|---|---|
| `todo_FINAL.md` live status | Root `todo.md` is the sole live, agent-writable ledger. The baseline copy is historical/static. |
| `STATUS_FINAL.md` resume status | Root `STATUS.md` points to the live ledger; it has no duplicate task state. |
| Paths relative to reviewed package root | Retained reference artifacts resolve relative to `docs/baseline/`. |
| Proposed product paths in D01/task contracts | Still relative to the **project** root. Create/adapt them in their task; never put product code inside the frozen baseline. |
| Design-derived schemas/examples | Immutable reference inputs under the baseline; implementation copies may be made at the proposed product locations with traceable parity. |
| Historical acceptance rows marked `NOT_RUN` | Preserved historical planning state. Current actual results belong in source-bound product evidence/derived indexes created by implementation. |
| Historical commands and environment paths | Records of the old review; not current executable locations, credentials or product evidence. |

The live ledger's `DONE` state has the same evidence burden as the original `[x]`. `NOT_STARTED`, `IN_PROGRESS`, `BLOCKED` and `NOT_SELECTED` make progress and scope explicit. Static titles, milestones, prerequisites, decision gates and task IDs are not writable spec waivers. A necessary contract revision needs an approved, traceable amendment; do not edit the frozen catalog to make a helper green.

## Preserved partial-view links

The supplied baseline includes selected unchanged architecture views rather than a second complete extracted TRS mirror. Four relative Markdown links in `authority/architecture/ARCHITECTURE_FINAL.md` point into an omitted mirror directory. The referenced content is present byte-for-byte elsewhere in the same baseline, and the original architecture ZIP is retained as well. Preserve the old bytes and use this exact local mapping:

| Relative link in the architecture view | Available current local file (relative to this document) |
|---|---|
| `inputs/TRS_FINAL/TRS_FINAL.md` | [baseline/authority/trs/TRS_FINAL.md](baseline/authority/trs/TRS_FINAL.md) |
| `inputs/TRS_FINAL/requirements_FINAL.csv` | [baseline/authority/trs/requirements_FINAL.csv](baseline/authority/trs/requirements_FINAL.csv) |
| `inputs/TRS_FINAL/verification-cases_FINAL.csv` | [baseline/authority/trs/verification-cases_FINAL.csv](baseline/authority/trs/verification-cases_FINAL.csv) |
| `inputs/TRS_FINAL/decisions-and-assumptions_FINAL.md` | [baseline/authority/trs/decisions-and-assumptions_FINAL.md](baseline/authority/trs/decisions-and-assumptions_FINAL.md) |

All new navigation links use available paths. Original archives and historical validators remain historical inputs; do not indiscriminately execute every archived script. The delivered root helper invokes only the final baseline's specified validators/reference suite after checking its seal.

## What is and is not new

Added: README/AGENTS/live ledger/status pointer; workspace/implementation navigation; source-binding metadata; owner-write permissions for the ledger; EditorConfig/Git text/ignore conventions; a small standard-library developer helper; tests and packaging evidence; a full delivery manifest.

Not added: a product implementation, Cargo manifests or lockfiles, guessed toolchain/action pins, product license clearance, new approved profiles, closure of B01–B06/PSC-001, a native qualification result, vendor dependencies, a persistent agent service, network calls, a fabricated Git repository/history, or a second design authority.

Existing review evidence is carried forward only as historical document/reference evidence. Current packaging checks are recorded separately in [PACKAGING_VALIDATION.md](../PACKAGING_VALIDATION.md). Neither evidence set demonstrates that the intended native product works.
