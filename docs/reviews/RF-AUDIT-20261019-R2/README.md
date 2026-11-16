# RustFlow refreshed audit and owner handoff — R2
**19 October 2026 · SDK-first full-core direction · no project-source overwrite**

## The answer in one paragraph
Stop the old autonomous loop and have it leave a safe current handoff. Extract this kit into `~/Projects/RustFlow/rustflow/docs/reviews/` so this directory becomes `docs/reviews/RF-AUDIT-20261019-R2/`. Start **one fresh agent session** in the existing project root and send `prompts/01_NEW_SESSION_RECOVERY.md`. That prompt explicitly adopts the corrected direction and authorizes the agent to merge the instruction/requirement artifacts and perform recovery. Resume normal development with `prompts/02_RESUME_DEVELOPMENT.md` **only after a genuine G1 READY recovery report**, not merely after the documents were copied. No new plugin is required.

## What changed since the first audit
The new snapshot improves provider executor wiring, introduces explicit provider-operation identity and logical resources, and implements an in-flight lf/2 storage successor. Preserve these improvements; the old “unwired executor first” diagnosis is superseded. But ordinary credentialed Python results, imported-task usability and declaration atomicity still fail the fresh SDK probes. Root guidance remains stale. The larger SDK-first scope correction still needs adoption.

This package reconciles **all 32 original findings** and retains the **76-row DataOps disposition**. It adds three immediate readiness concerns for the current patches and an explicit recovery gate, without adding another live status system. The full prior audit is included as historical reference.

## Read / send order
| Artifact | Purpose |
|---|---|
| `START_HERE.html` | Browser-readable owner procedure, review delta, gate and tool decision. |
| `03_OWNER_HANDOFF_PROCEDURE.md` | Exact steps, file placement, safe snapshot, session choice and resumption. |
| `prompts/00_PAUSE_OLD_SESSION.md` | Send to the old session after disabling future loop triggers. |
| `prompts/01_NEW_SESSION_RECOVERY.md` | Send to a fresh session; this is the owner-to-agent adoption directive. |
| `04_RECOVERY_GATE.md` | G0 adoption / G1 recovery / G2 complete-remediation distinction and real test obligations. |
| `prompts/02_RESUME_DEVELOPMENT.md` | Send after reviewing G1 READY; continues full native core, not the old provider backlog. |
| `prompts/03_LOOP_CONTINUATION.md` | Replacement loop text after the relevant authorization; optional. |
| `INSTALL_MAP.csv` and `templates/` | Agent-merged destinations for the decision, root instructions and six scoped premises. |
| `01_SNAPSHOT_DELTA.md` and `02_FINDING_DISPOSITION.md` | Updated evidence and per-finding disposition; not all issues are fixed. |
| `requirements_disposition.json/.csv` | All 24 requirements, 24 workloads and 28 DataOps tasks; static amendment input, not a new task database. |
| `06_TOOLS_ASSESSMENT.md` | Existing checks + Ruff policy; optional rust-analyzer trial; no new memory/compaction framework. |
| `05_VERIFICATION_AND_LIMITATIONS.md` and `evidence/` | Actual executed checks, source provenance, limitations and small excerpts. |
| `reference/PRIOR_AUDIT_REFERENCE_ONLY.zip` | Exact old audit; its handoff prompt is superseded. |

## Package versus project readiness
Run `python3 -B tools/verify_package.py` from this directory to verify this delivery. **Package PASS is not G1 READY.** No code is patched, installed or executed by extracting the ZIP. Source probes deliberately run trusted project Python when explicitly invoked; they perform no native qualification.

The owner stages the kit and sends the prompts. The coordinating agent—not a blind installer—reconciles newer work, merges the templates, updates effective joins and implements corrections. Keep all live progress in the existing root `todo.md`. Preserve historical workspaces/readers and the mixed index.
