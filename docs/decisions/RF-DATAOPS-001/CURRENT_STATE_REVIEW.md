# Current project review and integration assessment

## Verdict

Introduce the change now as an additive, explicit architecture amendment. Preserve the implemented foundation and current named-output work. The right insertion point is the authoring/output contract boundary, not a rewrite of the process supervisor or a late catalog plugin.

The agent is making real engineering progress. Its tests exercise actual native worker/store paths, it preserves red runs, and it distinguishes a tested increment from a full task or release. The main workflow problems are avoidable byte-budget work, overlarge repeated verification boundaries, stale handoffs at interruption, and a growing mixture of historical evidence with build-input identity. These are specific correctable problems, not evidence that the agent is generally stuck.

## Evidence and limits

The review used the supplied tar archive, the 5,780-line session export, the reuploaded full-release research package, current code and retained logs/receipts. `REVIEW_SNAPSHOT.json` retains source hashes, archive identity and test-evidence checks. `REVIEW_LOCATIONS.json` contains precise code locations for follow-up inspection. All path references below are relative to `RustFlow/rustflow` in the archive; session references use `Pasted text(20261019-060114).txt` physical lines.

The owner created the archive with:

```sh
tar -czvf RustFlow.tar.gz \
  --exclude='RustFlow/rustflow/qualification/raw/builds' \
  --exclude='RustFlow/rustflow/qualification/raw' \
  --exclude='RustFlow/rustflow/target' \
  --exclude='RustFlow/rustflow/.opencode' \
  --exclude='RustFlow/rustflow/.cargo-home' RustFlow
```

Missing files under those prefixes are unavailable in this review snapshot, not demonstrated loss or failure on the live machine. The reviewer additionally did not restore archived `.cache`, `.venv-dev` or symlink/hardlink entries. In particular, the archived virtual environment references a prepared interpreter outside the archive.

This environment has Python 3.13.5 but no `cargo` or `rustc`. Native Rustflow tests were **not rerun here**. The project's pinned Rust 1.98.1 / prepared Python 3.13.15 and native binaries must be checked on the live machine. Native success figures below are retained source-bound observations, not newly executed runtime qualification.

The reviewer did run `tools/project.py verify` successfully and all 83 inherited reference tests successfully. The supplied progress receipts' 58 retained raw streams and eight manifest seals across four selected runs matched their recorded sizes and SHA-256 hashes. Sixteen referenced binaries were under the intentionally omitted `qualification/raw` prefix and could not be rehashed here. Those checks validate the included files' integrity, not the truth of every observation or current-source qualification.

## 1. Actual progress

The live ledger has 60 baseline rows: 10 DONE, three IN_PROGRESS, 40 NOT_STARTED and seven BLOCKED. LF-T001 through LF-T010 are DONE at their original scoped exits. LF-T011 is the active authoring task; LF-T040 and LF-T053 also remain in progress. No project completion percentage follows from this count.

There is real product source: seven native crates plus `xtask`, thin Python authoring/workers, actual SQLite storage and process supervision, source capture, data binding, passive YAML/schema handling and a large native/developer test corpus. The archive is not the earlier documentation-only starting point. Sources: root `todo.md:5–10,25–90`; `crates/*/src`; `docs/claims.json`.

The main worktree HEAD is `8e85df0eaf29c774be40232d5a191ea5404fda22`, on `implement/lf-t006-supervisor`. That old-looking HEAD does not mean later work is missing: the working tree and isolated checkpoint branches contain later work. The retained Git index-entry digest is `858495bc393fd23d0aa991660a6cf0427dc3362114133deb2987c3a77441d512`.

Five checkpoint branch refs remain in `.git`, including the LF-T010 frontend branch. Their linked directories are inside the excluded `target/`. A copied archive's `git worktree list` may therefore call them prunable. **Do not prune or repair them merely because this review copy cannot reach the original absolute paths.** Git documents the distinction between per-worktree state and shared refs [R1].

## 2. The last trustworthy boundary and the unfinished one

| Boundary | Included evidence | Correct interpretation |
|---|---|---|
| Sequence CONTROL wiring | Retained passing full run: 100 Rust, 962 developer/native, 83 reference tests | Qualified progress for that recorded source, not the whole LF-T011 task |
| Optional scalar output | Retained passing successor: 102 Rust, 974 developer/native, 83 reference tests | Explicit absence/null/empty-file distinctions implemented and tested at that source |
| Named scalar ports | Current source and eight passing named-output tests in session | Newer in-flight implementation, not a completed clean full-regression boundary |
| Secret-worker follow-on | Partial successful output, then `User aborted the command` | Interrupted, not a failed suite and not a completed passing suite |

Sources: `qualification/progress/LF-T011/control-sequences/`; `optional-scalar-output-validated/`; session lines 4186–4237, 4383–4396, 5714–5764. The named-port changes affect SDK, scalar contracts, workflow output selection, SQLite schema, output persistence and credential completion validation. See `REVIEW_LOCATIONS.json` and `tools/tests/test_named_outputs.py`.

Root `todo.md:8` still tells the next agent to begin named scalar work and cites a 16,325-byte SDK. Current `authoring.py` is 16,382 bytes. That handoff lag is understandable at an interrupted session, but mechanically following it would repeat work. The restart prompt explicitly requires live reconciliation first.

## 3. Findings that change introduction order

### 3.1 The whole-SDK source ceiling has become a harmful design constraint

The current bridge ships one complete `authoring.py` through four source fragments. Native and Python sides enforce the cap. At the archive cut only two bytes remain below 16,384. The session shows docstring shortening and whitespace removal to get from 16,387 to 16,382 bytes. This is not a product-performance measurement.

Sources: `crates/flow-runtime/src/python_builder.rs` around the SDK length/fragment loop; `crates/flow-runtime/src/python_worker.rs::authoring_fragments`; `python/rustflow_worker/builder.py` and `bootstrap.py` fragment admission; session 5044–5221.

**Action:** Approve a bounded package/loader redesign now. Preserve small control frames, aggregate admission and verification before code execution. Do not force the full DataOps SDK into the old one-file budget or simply enlarge all unrelated protocol ceilings. LF-DX003 owns this before more SDK functionality.

### 3.2 The native output model remains deliberately single-port

`scalar_output.rs::validate_contract` requires one scalar port; `task_output.rs::is_file` recognizes one required file named `result`. `task_scalar_outputs` uses `command_id` as its primary key. The named WIP changes naming, not cardinality. Asset producer groups and dbt need one computation with independently identified outputs.

**Action:** Generalize a single output-set contract across workers, native validation, staged files, persistence, inputs and replay. Avoid separate named-scalar, named-file and multi-asset implementations with diverging authority rules. Preserve ResultId content identity independently of port and attempt provenance.

### 3.3 Store compatibility is now a real issue, not hypothetical future migration work

The WIP changes the SQL constraint from `output_name='result'` to a bounded name. `sqlite.rs::validate_schema` compares both exact schema structure and schema digest; `workspace.rs` also binds schema identity. An old candidate workspace can consequently be refused by the newer binary even when record-domain IDs did not change.

That refusal is safer than silently weakening the guard. It also means the old report's preimplementation assumption must be retired. Preserve actual candidate workspaces and matching readers, define which versions are supported, and create explicit inactive import/upgrade paths when justified. Never erase a workspace to make a schema test pass. SQLite documents deliberate rebuild/migration procedures rather than magical general schema compatibility [R4].

### 3.4 Credentials currently impose an important DataOps restriction

The current secret-bearing Python path permits fixed null acknowledgement or failure, and rejects data/file output. `secrets.rs::validate_completion` enforces the native pre-digest policy; the SDK also checks secret-bearing returns. This is conservative prototype behavior, but standard credentialed SQL/dbt/data production must return permitted data references and check metadata.

**Action:** Keep the restrictive compatibility mode and add a reviewed, explicit trusted-provider reporting contract. Do not remove the pre-digest guard globally. Baseline D04/D15 requires scoped ephemeral credentials and secret minimization; it explicitly does not promise comprehensive detection of transformed secrets or malicious task exfiltration. LF-DX005 is required before provider recipes.

### 3.5 Shared planning must absorb the current Python workflow fast path

`flow-model/src/workflow.rs` and `flow-runtime/src/python.rs` already implement native finite workflow planning/frontier/execution. They are not a Python scheduler. They do, however, currently accept restricted contracts, choose `ready.first()` and use single-output assumptions.

**Action:** Treat this as the existing execution path to evolve and lower into the shared planner, not something to leave behind while introducing a second asset execution engine. The passive YAML frontend also needs convergence on the same Definition meaning through the existing parity work. LF-DX007–010 make this explicit.

### 3.6 The old task helper would reject an unregistered roadmap

`tools/project.py::read_tasks` loads only frozen baseline tasks, its row parser accepts only LF-T IDs, and `task --tests` reads only the baseline acceptance CSV. Merely appending new requirements or replacing `todo.md` would make navigation incomplete or invalid.

**Action:** The kit includes a small tested extension of that existing helper. It reads the additive register, preserves the original 60 contracts, recognizes LF-DX tasks and merges acceptance navigation. No second scheduling/task-status service is introduced.

## 4. Agent workflow assessment

### What is working

The agent writes meaningful boundary tests, verifies real public/native behavior and retains failed runs. Invalid batches are tested before mutation; source-free replay, optional absence and native hostile completion rejection receive direct tests. Self-review is identified as self-review. This is stronger evidence than an agent that only produces passing mocks or documentation.

The removed `_resolve` caller was a genuine implementation miss, discovered through a native worker failure and repaired. The later secret-attack failure was an outdated fixture targeting a removed private helper; the agent reproduced it and updated the attack while retaining the original rejection/non-persistence assertions. Sources: session 3198–3495 and 3777–4174. That is responsible repair, not proof of a newly discovered secret leak.

The interruption at the end is explicitly user-aborted. It must not be treated as the agent becoming stuck or a product timeout. The earlier permission-wait periods from other sessions are outside this export's evidence and are not counted as inefficiency.

### What to change

**Work at coherent boundaries.** Three included broad developer runs took 1,077.504, 1,087.617 and 1,090.351 seconds respectively—54.3 minutes combined for those developer test batches alone. One was repeated after the stale attack fixture. These are log timings, not the total session duration or a claimed percentage of wasted time. Use immediate affected-boundary tests during editing and one complete source-bound run at a stable checkpoint; do not waive clean qualification.

**Separate build inputs from historical evidence.** The passing optional-output source manifest contains 4,922 entries; 4,177 are under `qualification/` (84.9% by file count). `record_gate_progress.py::snapshot` hashes tracked and untracked nonignored files, not just the build closure. This establishes a dependency shape, not a measurement of its runtime cost. It creates needless source-scope churn when new receipts and handoffs appear. Record product, verification and control scopes separately; keep actual evidence fixtures in the verification closure where tests consume them. Do not rewrite old receipts.

**Keep the live handoff short.** Root `todo.md` is 145,858 bytes in 273 physical lines, many of them long historical summaries. Move those historical narratives verbatim into a retained history document during LF-DX002. Keep all task rows, one next action, concise current findings and evidence links in the live ledger. Do not remove historical evidence.

**Search callers across the boundary before deleting private helpers.** Include `crates/`, `python/`, active tests and fixture producers. Prefer protocol-level hostile completion fixtures to tests coupled to a private formatting helper. This should reduce both implementation misses and unnecessary long-suite repeats without weakening attack coverage.

**Stop treating source length as an optimization target.** New functionality should not require shortening docstrings by three characters. Measure the relevant startup, load, dispatch, memory and package costs; retain boundedness without equating a source-text cap with end-user performance.

**Do not overcorrect Git handling.** Preserve the main index and existing qualified worktrees. Keep the working implementation at the archived root; snapshot at logical exits using the existing helper after inspecting its assumptions. Blanket staging or cherry-picking all checkpoint branches is not a safe consolidation plan.

## 5. Why an additive package is preferable

Replacing the project with the earlier design archive would throw away real runtime work. Applying a giant runtime patch to this dirty WIP cut would conflate interrupted validation, schema evolution and new architecture. A standalone report without helper/ledger integration would leave the agent obeying stale instructions and an incomplete task catalog.

The chosen package instead adopts the scope explicitly, changes only navigation/entry materials initially, retains all code, and gives the agent a concrete first boundary. It then introduces package loading, output sets, identities, planning, policies, publication and provider work through named shared contracts. All full-release workloads remain obligations throughout.

## References for the workflow decisions

R1. Git worktree documentation: https://git-scm.com/docs/git-worktree — linked worktrees share refs but have separate indexes/HEAD; missing paths require interpretation, not blind pruning.

R2. Cargo build-cache documentation: https://doc.rust-lang.org/cargo/reference/build-cache.html — build artifacts and incremental caches can support fast iteration; their existence does not make a run clean qualification.

R3. Bazel remote-caching documentation: https://bazel.build/remote/caching — action/input/output identity illustrates why verification cache reuse needs explicit inputs and environment scope. Rustflow need not adopt Bazel or a remote cache.

R4. SQLite ALTER TABLE documentation: https://www.sqlite.org/lang_altertable.html — schema transitions need deliberate handling and validation; no automatic compatibility follows from a changed schema file.

These references were checked during this review. They inform the recommendations; they do not establish Rustflow test results or require new build-system dependencies.
