# Owner-to-agent handoff procedure
**Recommended route: stop the old loop, stage this kit, start one fresh session, perform recovery, then resume development under the corrected direction.** A fresh conversation is not a repository reset. This kit contains no replacement project source.

## 1. Stop the running loop without destroying work
Disable the automatic continuation trigger using the controls of the loop mechanism actually installed. The exported project does not include that harness configuration, so this kit deliberately does not invent a `/loop stop` command. Stop future iterations first; otherwise a new “proceed” message can race the handoff.

Send `prompts/00_PAUSE_OLD_SESSION.md` to the old session. It directs that session to stop at the next safe work boundary, leave the latest state in root todo, account for any running command/worker and retain failures. Do not demand it finish the entire provider or storage subsystem first. Do not start the replacement writer until the old session is no longer editing/running project mutations. If a command must be interrupted, record the actual interruption and cleanup state; do not report a passing checkpoint.

No `git reset`, `git clean`, forced checkout, mass process kill, worktree prune or source replacement is part of this handoff.

## 2. Make a private source snapshot
From the project parent, the following copies source/Git/instruction state while omitting the same large disposable/evidence areas. It is a **source snapshot**, not a full backup of omitted runtime workspaces, raw qualification artifacts or matched native readers. Keep those originals in place and retain or separately back up anything required by the existing historical-reader mechanism. Preserve the loop configuration privately; do not upload credentials or environment values.

```bash
(
  set -eu
  cd "$HOME/Projects"
  umask 077
  stamp=$(date +%Y%m%d-%H%M%S)
  backup="$HOME/Projects/RustFlow-handoff-backups/$stamp"
  mkdir -p "$backup"
  tar -czf "$backup/RustFlow-source.tar.gz" \
    --exclude='RustFlow/rustflow/target' \
    --exclude='RustFlow/rustflow/qualification/raw' \
    --exclude='RustFlow/rustflow/.cargo-home' \
    --exclude='RustFlow/rustflow/.cache' \
    --exclude='RustFlow/rustflow/.venv-dev' \
    RustFlow
  tar -tzf "$backup/RustFlow-source.tar.gz" >/dev/null
  printf 'Private source snapshot: %s\n' "$backup/RustFlow-source.tar.gz"
)
```

The subshell stops if archive creation or listing fails; later text is not used to conceal an error. A quiet tree and tar exit status matter. An archive checksum by itself is not a source-consistency or restoration test. Existing checked-out worktrees in target/ remain excluded; this is not permission to delete them. No branch/index mutation is needed to make this snapshot.

## 3. Put the kit in one exact location
The project root is **`~/Projects/RustFlow/rustflow`**, the directory containing `Cargo.toml`, `AGENTS.md` and `todo.md`—not its parent `RustFlow` directory.

Download `RustFlow_Handoff_2026-10-19_v2.zip`. Its single top-level directory is `RF-AUDIT-20261019-R2`. Extract it beneath `docs/reviews/`:

```bash
cd "$HOME/Projects/RustFlow/rustflow"
mkdir -p docs/reviews
# Use the actual download path if your browser chose a different name/location.
unzip -n "$HOME/Downloads/RustFlow_Handoff_2026-10-19_v2.zip" -d docs/reviews
python3 -B docs/reviews/RF-AUDIT-20261019-R2/tools/verify_package.py
```

This stages review material only. It does **not** apply Rust/Python edits, change formats, replace AGENTS, install tools, alter the loop or mark tasks done. If the destination already exists, validate its manifest and compare rather than overlaying differing versions. `unzip -n` alone is not a reconciliation strategy.

Do not place the only handoff in target/, qualification/raw/, .cargo-home/, .cache/ or .opencode/. The current archive process can omit those. Do not dump the full audit into a global AGENTS file or the initial prompt. The prior audit is included as a clearly historical ZIP; no second download is needed.

## 4. Start one fresh agent session from the project root
Use OpenCode's actual **new session** action; do not resume/fork the old long conversation as the controlling context. Open the existing project directory—do not clone, initialize, regenerate or reset it. Keep only one coordinating writer. Other review agents may be read-only; any parallel implementation requires explicit disjoint ownership.

Paste **`prompts/01_NEW_SESSION_RECOVERY.md`** in full. This is the documented owner approval of RF-SDK-FIRST-002 and authorization for reconciliation plus bounded corrective implementation. It does not grant publishing, remote pushes, destructive cleanup, license selection or fabricated evidence.

The first session integrates the durable entry-point/scoped instructions into the existing project and then performs the recovery work. It need not stop after drafting another plan. It must stop at the recovery checkpoint before automatically resuming the old task queue. A new session alone does not fix scope; the adoption and positive tests are essential.

## 5. What the agent installs or edits
`INSTALL_MAP.csv` names exact destinations. The agent reads the live files first, then merges:

- `templates/DECISION.md` into `docs/decisions/RF-SDK-FIRST-002/DECISION.md` as the effective owner decision.
- `templates/AGENTS.md` into the existing root AGENTS, replacing superseded live wording while preserving applicable ownership/safety directions in a concise form.
- The six `templates/scopes/*.md` files into `docs/development/scopes/`, with explicit root instructions to read only relevant scopes.
- A short current handoff and issue-to-existing-task mapping in root todo, retaining all task IDs and historical receipts.

It also updates the **existing effective** RF-DATAOPS requirement/task/acceptance joins and active runbooks to match this decision. It preserves frozen baseline bytes and historical records. The template or audit CSV must not become a second live task database.

No OpenCode configuration, global memory, plugin or hook is automatically installed. If a local/global instruction conflict exists, report the relevant non-secret instruction and resolve it with the owner; do not inspect or print unrelated credentials. The current SDK bundle and provider/storage improvements must not be overwritten with earlier versions.

The current input classifier puts root AGENTS in control and docs in verification/control. Keeping scope documents under docs avoids unnecessarily making them product build inputs. Retain promotion of genuinely embedded files and existing input-scope tests. Do not broadly ignore arbitrary Markdown or new executable files.

## 6. Read the recovery report, not just “tests passed”
Use `04_RECOVERY_GATE.md`. The agent reports three separate states:

**G0 — Direction adopted.** The effective files and joins are integrated, all 32 findings and R2-N01–03 have live dispositions/owners, and a brief premise readback is correct.

**G1 — Recovery ready.** The final affected native source is coherent and reviewed; ordinary SDK usability/credential-result foundations and declaration atomicity have positive/negative witnesses; the in-flight provider/lf/2 changes have fresh relevant evidence; remaining work is assigned and the next milestone is a local task-plus-asset/check/inspection journey. G1 is not full product completion.

**G2 — Remediation complete.** Each finding has its own closure evidence or explicit accepted supersession. This may occur later during normal core development. “Assigned to a task” is not “fixed.”

If G1 is BLOCKED or NOT_RUN, keep the same session on the specifically blocked recovery work (or start a new recovery session from its latest todo). Do not send a generic “proceed” that returns it to the old provider backlog. Do not require every future native feature to be complete merely to acknowledge a coherent recovery checkpoint.

## 7. Resume normal development only after G1
After reviewing a genuine **G1 READY** report, send **`prompts/02_RESUME_DEVELOPMENT.md`**. The same recovery session may continue if its context is still clean. A fresh session is also safe: start from the project root and use that prompt, which reloads the decision and latest todo.

“Resume” means continue dependency-ordered full-core development **under RF-SDK-FIRST-002**, not restore the old provider-centric interpretation. The next product milestone is native local assets/checks/inspection, with remaining remediation integrated into the owning tasks.

If you re-enable an automatic loop, replace its old bare continuation text with `prompts/03_LOOP_CONTINUATION.md`. Do not reinstall a loop plugin to do this. Keep one coordinator. At subsequent coherent milestones, the short live handoff plus the durable scope files—not this entire archive—carry the premise.

## What you personally have to do
Stop the old loop/session safely; make the private source snapshot; extract this ZIP into the named reviews directory; start a new session and paste prompt 01; review the recovery gate report; then paste prompt 02 and optionally replace the loop's continuation text. **You do not manually copy source patches or individually install the six scope files. The agent performs that merge from inspected live state.**
