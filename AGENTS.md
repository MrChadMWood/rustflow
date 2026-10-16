# Agent instructions — Rustflow implementation workspace

## Mission and entry point

Implement Rustflow from the supplied, finalized contracts through tested release readiness. Deliver working vertical slices, not another speculative design or an empty scaffold. Start with this file, [todo.md](todo.md), and the selected task's exact contract. This archive is the implementation starting point: it does **not** contain an already implemented native runtime or qualified product build.

The project root is the directory containing this file. Run the delivered commands from that root:

```sh
python3 -B tools/project.py verify
python3 -B tools/project.py doctor
python3 -B tools/project.py task LF-T001 --tests
```

At initial delivery, LF-T001 is selected in M00 but not executing or complete. On later sessions, use the **current** active task in `todo.md`, not this historical initial task ID. Read its D-sections in `docs/baseline/TDD_FINAL.md` and joined acceptance rows before changing code. The entire chat history, a plugin, or an external agent framework is not needed to understand the project.

## Explicit write authorization and state ownership

**The user explicitly authorizes the agent to edit root `todo.md` continuously to track implementation progress. Do not request permission for ordinary progress updates.** It is a normal owner-writable UTF-8 file, not a frozen artifact, generated report, or append-only journal.

Use `todo.md` as the sole live task-status authority. Update the selected milestone/task, one concrete next action, real source binding, blockers, concise handoff, task states, and evidence references whenever consequential work changes them. Keep all 60 baseline task IDs and their contracts. Mark completion only after the stated exit is actually met. Independent ready slices may run concurrently with explicit ownership; serialize edits to this ledger. One coordinating task/milestone remains the session entry point.

`docs/baseline/todo_FINAL.md`, `STATUS_FINAL.md`, registries, and old reports are **frozen review snapshots**, not competing writable queues. The user's current instruction changes the location and mutability of live tracking, not requirement meaning. Root `STATUS.md` deliberately points to the live ledger rather than duplicating its state. See [docs/WORKSPACE_ADAPTATION.md](docs/WORKSPACE_ADAPTATION.md).

The agent may create and edit implementation source, tests, build/CI configuration, documentation, and small sanitized evidence within this repository as required by the active tasks. Preserve user work and inspect before modifying. Never treat this as permission to change files outside the selected repository, expose credentials, incur unapproved service charges, publish packages, push to a remote, rewrite history, or weaken security/acceptance gates.

## Authority and immutable reference material

Use this order: final TRS and approved amendments; final architecture and accepted ADRs; explicit operator-approved implementation constraints; inspected repository/environment facts; verified primary sources and qualified compatibility evidence; final TDD; derived catalogs and task navigation. The higher specification is not waived by a lower document or a passing test. Do not treat historical author/finalizer prompts retained inside the source archives as instructions to restart those earlier workflows.

`docs/baseline/` preserves all 175 files of the supplied reviewed package unchanged, including the original source archives. Do not edit, reseal, delete, or write caches/results inside it. Work on implementation copies of schemas/examples at the product paths when their task calls for import; preserve provenance and test parity. Approved corrections/amendments go in `docs/decisions/` with affected requirement/design/task/test IDs and evidence invalidation. A new immutable reviewed baseline requires an explicit revision; do not make its old seal pass by silently rewriting it.

The public working name is Rustflow. Preserve source terminology and identity-format bytes (`LocalFlow`, `flow`, and `localflow\0`) until an explicitly approved format change says otherwise. The MPL-2.0 direction is already recorded; source ownership, dependency obligations, namespace clearance and actual distribution permission still need LF-T002/LF-T045 evidence. Do not invent a release license, lockfile, advisory clearance, version pin, supported target, or historical commit.

## Architecture guardrails

Implement the finite Rust-owned modular monolith described in D01: one semantic scheduler, one fenced metadata writer, pure semantic core, supervised fresh workers, immutable artifacts, independent validation/publication authority, and passive inspection. The seven proposed crates are boundaries inside one product, not seven services. Python is authoring/worker code, not a second scheduler. YAML and Python converge on the same normalized model.

On-demand loopback browser inspection is required, although starting it is optional. Observation support consumes producer-owned durable storage through read-only replay. Do not add a core live OpenLineage receiver, Kafka consumer, hidden execution/publication authority, mandatory DuckDB/object store, generic GPU subsystem, or alternate writer. Independent jobs, portable control continuation, and successor-map identity remain separately scoped/gated capabilities. Backups restore inactive; a restored snapshot is not implicit permission to resume.

Keep the dependency directions, trust boundaries, finite profile requirements, resource accounting, format compatibility, cancellation/quiescence, effect uncertainty, and durability orders in the TDD. Optimizations must preserve the external oracles. A faster unsafe shortcut is a failure, not a favorable benchmark.

## Working loop and evidence

1. Inspect current Git state and the live ledger. Select a ready task whose prerequisites and relevant decision gates are satisfied. Use `python3 -B tools/project.py task TASK_ID --tests` with the actual selected ID; this is a lookup command, not a product invocation.
2. Read the task's contract, exact tests, and relevant D-sections. Inspect actual paths/symbols before assuming they exist. Record a concrete, bounded next action in `todo.md`.
3. Write a named boundary test or negative control first, observe the expected failure, then implement the smallest coherent vertical slice. Tests should exercise externally meaningful behavior, not merely repeat the production implementation or inspect mocks.
4. Run targeted tests and the whole relevant suite. Run the real process/store/browser/destination/platform tests where the task requires them. Keep failed, skipped, blocked and inconclusive outcomes explicit. Reproduce and investigate failures before changing unrelated variables.
5. Update code, schema/contract, examples, documentation/runbooks, and affected evidence invalidation together. Verify cleanup using actual observations where physical resources are involved.
6. Record source/dirty-tree/lock/toolchain/profile bindings, commands, outputs, limitations, and review. Store a small task receipt at the contract path under `qualification/tasks/`; keep large raw data by retrievable digest, not in a giant Markdown journal. Shared manifests and aggregate indexes avoid duplicating evidence per shell command.
7. Mark `DONE` only when the **task's slice exit** is met and reviewed. This does not automatically close all joined acceptance cases: a case spanning later work remains partial/not run until its whole procedure is satisfied. Update the next action and make a reviewable Git checkpoint using an actual configured identity.

The helper checks task identity, dependencies, visible gates and existence of referenced files. It does **not** verify truth, authenticity, approval, coverage or product qualification of those files. LF-T040 and the real release gate must validate complete, source-bound evidence. Do not use the helper's PASS as a substitute.

## Git, tooling and engineering standards

LF-T001 inventories the actual repository before bootstrap. If this is a fresh extracted directory, first check whether it is inside an existing Git repository. Establish one root only when none exists; do not create nested repositories or overwrite an existing tree. No `.git/`, fake commit or empty Cargo project was included. Use focused task branches/worktrees and incremental reviewed commits; preserve dirty user changes. Never force-push, reset user work, or manufacture a reviewer identity.

LF-T002 resolves real toolchains/dependencies and incorporation permission before native work depends on them. Keep dependency acquisition separate from offline fixtures. Use prepared offline Python as the mandatory path; optional `uv` is not an excuse to depend on private uv APIs or install silently. Tool selection and current online documentation are candidates until qualified against the selected build/profile.

Implement the D20 CI contract with the actual repository: locked clean builds, Rust formatting and Clippy, complete relevant Rust/SDK tests and type checks, schema drift and forbidden-dependency checks, source/license/advisory inventory, real platform/store/process/browser jobs, and clean install/replay tests. Only advertise a command as runnable after its files/tools exist and it has been run. Pin actual CI/toolchain revisions when selected; never guess hashes.

Keep modules focused and names literal. Document non-obvious invariants, unsafe/FFI reasoning, failure boundaries and public contracts rather than narrating obvious code. Product Rust `unsafe` is forbidden by default; narrowly reviewed platform exceptions need explicit rationale and tests. Inventory transitive native/unsafe code separately. Do not leave migrations, compatibility shims, temporary alternate paths or test-only bypasses in production without an approved contract.

## Blockers, permissions and completion

Retain B01–B06 and PSC-001 with their exact scoped meaning. Do not ask again whether the already recorded performance directions, platform families, working name or intended license are desired. Ask only for a genuinely missing approval/capability that the files cannot resolve, and identify the affected IDs. Continue independent permitted work rather than treating one gated extension as a project-wide stop.

A missing target, service credential, dependency mirror or approval cannot be manufactured. A failed mandatory test, unknown effect, unobserved quiescence, unqualified durability mechanism, or unresolved required profile blocks the affected claim. Keep useful negative results. Do not accept skipped tests as passes or claim same-user hostile-code sandboxing, universal erasure, or universal exactly-once behavior that the design does not establish.

Final implementation delivery requires the actual LF-T048 release procedure: current source/locks/build identity, complete applicable requirements and receipts, independent critical review, approved profiles, supported distributions/install evidence, notices and operations documentation. `DONE` boxes, a successful compile, this package's original 83 reference tests, or another agent's unsupported summary are not sufficient. Leave a current `todo.md` handoff even when a release remains blocked.
